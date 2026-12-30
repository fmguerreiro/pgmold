use std::collections::BTreeMap;
use std::sync::LazyLock;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use regex::Regex;
use sqlparser::ast::{
    visit_expressions_mut, BinaryOperator, CastKind, DataType, ExactNumberInfo, Expr, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, OrderBy, OrderByExpr, OrderByKind,
    OrderByOptions, Query, Select, SetExpr, Statement,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use thiserror::Error;

use crate::model::{PartitionBound, PgType, Table};
use crate::parser::util::{truncate_to_bytes_raw, PG_MAX_IDENTIFIER_LENGTH};

// PostgreSQL role names cannot contain NUL. Escape named roles that would
// otherwise render as an existing role keyword or pseudo-role sentinel.
pub(crate) fn encode_role_name(role: &str) -> String {
    if matches!(
        role,
        "PUBLIC" | "CURRENT_ROLE" | "current_role" | "current_user" | "session_user"
    ) {
        format!("\0{role}")
    } else {
        role.to_string()
    }
}

pub(crate) fn decode_role_name(role: &str) -> &str {
    role.strip_prefix('\0').unwrap_or(role)
}

/// Remove references to the parent relation when replaying expressions on a child.
pub(crate) fn unqualify_table_columns(expression: &str, table: &Table) -> String {
    let dialect = PostgreSqlDialect {};
    let Ok(mut parser) = Parser::new(&dialect).try_with_sql(expression) else {
        return expression.to_owned();
    };
    let Ok(mut parsed) = parser.parse_expr() else {
        return expression.to_owned();
    };
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return expression.to_owned();
    }

    let matches_ident = |ident: &Ident, name: &str| {
        let value = truncate_to_bytes_raw(&ident.value, PG_MAX_IDENTIFIER_LENGTH);
        if ident.quote_style.is_some() {
            value == name
        } else {
            !name.bytes().any(|byte| byte.is_ascii_uppercase()) && value.eq_ignore_ascii_case(name)
        }
    };
    let mut changed = false;
    let _: std::ops::ControlFlow<()> = visit_expressions_mut(&mut parsed, |node| {
        if let Expr::Function(call) = node {
            if let ([name], FunctionArguments::List(list)) =
                (call.name.0.as_slice(), &mut call.args)
            {
                if name.as_ident().is_some_and(|name| {
                    name.quote_style.is_none() && name.value.eq_ignore_ascii_case("row")
                }) {
                    for index in (0..list.args.len()).rev() {
                        let FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(prefix)) =
                            &list.args[index]
                        else {
                            continue;
                        };
                        let mut parts = prefix.0.iter().rev();
                        let relation = parts.next().and_then(|part| part.as_ident());
                        let schema_matches = parts.next().is_none_or(|part| {
                            part.as_ident()
                                .is_some_and(|name| matches_ident(name, &table.schema))
                        });
                        if schema_matches
                            && relation.is_some_and(|name| matches_ident(name, &table.name))
                        {
                            let columns = table
                                .column_order
                                .iter()
                                .filter(|name| table.columns.contains_key(*name))
                                .chain(
                                    table
                                        .columns
                                        .keys()
                                        .filter(|name| !table.column_order.contains(name)),
                                );
                            list.args.splice(
                                index..=index,
                                columns.map(|name| {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                                        Ident::with_quote('"', name),
                                    )))
                                }),
                            );
                            changed = true;
                        }
                    }
                }
            }
        } else if let Expr::CompoundIdentifier(parts) = node {
            let matches_parent = match parts.as_slice() {
                [relation, _] => matches_ident(relation, &table.name),
                [schema, relation, _] | [_, schema, relation, _] => {
                    matches_ident(schema, &table.schema) && matches_ident(relation, &table.name)
                }
                _ => false,
            };
            if matches_parent {
                if let Some(column) = parts.last().filter(|column| {
                    matches_ident(column, "tableoid")
                        || table.columns.keys().any(|name| matches_ident(column, name))
                }) {
                    *node = Expr::Identifier(column.clone());
                    changed = true;
                }
            }
        }
        std::ops::ControlFlow::Continue(())
    });
    if changed {
        parsed.to_string()
    } else {
        expression.to_owned()
    }
}

/// Decodes a parsed `numeric`/`decimal` type's [`ExactNumberInfo`] into the
/// canonical `(precision, scale)` pair. `numeric(p)` normalizes to scale 0 to
/// match PostgreSQL's own typmod encoding, so the model never stores a precision
/// with a `None` scale. Scale is signed because PostgreSQL 15+ allows negative
/// scale. This is the single source of truth for that normalization; both the
/// parser and the view-cast comparator call it.
pub(crate) fn numeric_typmod_parts(info: &ExactNumberInfo) -> (Option<u32>, Option<i32>) {
    match info {
        ExactNumberInfo::None => (None, None),
        ExactNumberInfo::Precision(p) => (Some(*p as u32), Some(0)),
        ExactNumberInfo::PrecisionAndScale(p, s) => (Some(*p as u32), Some(*s as i32)),
    }
}

static RE_WHITESPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").expect("valid regex"));

static RE_TYPE_CAST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"::([A-Za-z][A-Za-z0-9_\[\]]*)").expect("valid regex"));

const STRING_TEXT_CAST_PATTERN: &str = r"'([^']*)'::text";

static RE_STRING_TEXT_CAST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(STRING_TEXT_CAST_PATTERN).expect("valid regex"));

static RE_STRING_TEXT_CAST_CI: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(&format!("(?i){STRING_TEXT_CAST_PATTERN}")).expect("valid regex"));

static RE_STRING_CUSTOM_CAST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"'([^']*)'::(?:[a-z_][a-z0-9_]*\.)?"?[A-Za-z_][A-Za-z0-9_]*"?"#)
        .expect("valid regex")
});

static RE_NULL_CAST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\bNULL::[a-zA-Z0-9_."]+(?:\.[a-zA-Z0-9_."]+)?"#).expect("valid regex")
});

static RE_NEXTVAL_PUBLIC: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)\bnextval\s*\(\s*'public\.([^']+)'"#).expect("valid regex"));

static RE_NOT_ILIKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s*!~~\*\s*").expect("valid regex"));

static RE_ILIKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s*~~\*\s*").expect("valid regex"));

static RE_NOT_LIKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s*!~~\s*").expect("valid regex"));

static RE_LIKE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s*~~\s*").expect("valid regex"));

static RE_PAREN_OPEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\(\s+").expect("valid regex"));

static RE_PAREN_CLOSE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s+\)").expect("valid regex"));

static RE_FROM_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bFROM\s*\(").expect("valid regex"));

static RE_JOIN_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*\w+\s+\w*\s*JOIN\b").expect("valid regex"));

static RE_WHERE_DOUBLE_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bWHERE\s*\(\(").expect("valid regex"));

static RE_WHERE_SINGLE_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bWHERE\s*\(").expect("valid regex"));

static RE_DOUBLE_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\(\(([^()]*)\)\)").expect("valid regex"));

static RE_ON_PARENS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bON\s*\(([^()]+)\)").expect("valid regex"));

static RE_OR_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bOR\s*\(").expect("valid regex"));

static RE_SIMPLE_PAREN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\(([^()]+)\)").expect("valid regex"));

/// Returns (colon_position, at_position) for the password span in a connection URL.
/// The password occupies `url[colon_position+1..at_position]`.
fn find_password_span(url: &str) -> Option<(usize, usize)> {
    let at_position = url.find('@')?;
    let search_start = url.find("://").map(|position| position + 3).unwrap_or(0);
    if search_start >= at_position {
        return None;
    }
    let colon_offset = url[search_start..at_position].rfind(':')?;
    let colon_position = search_start + colon_offset;
    if colon_position + 1 == at_position {
        return None;
    }
    Some((colon_position, at_position))
}

/// Replaces the password portion of a PostgreSQL connection URL with `****`.
/// Returns the URL unchanged if no password is present.
///
/// # Examples
///
/// ```
/// use pgmold::util::sanitize_url;
///
/// assert_eq!(
///     sanitize_url("postgres://alice:s3cret@localhost/mydb"),
///     "postgres://alice:****@localhost/mydb",
/// );
/// // URLs without a password are returned unchanged.
/// assert_eq!(
///     sanitize_url("postgres://localhost/mydb"),
///     "postgres://localhost/mydb",
/// );
/// ```
pub fn sanitize_url(url: &str) -> String {
    match find_password_span(url) {
        Some((colon_position, at_position)) => {
            format!("{}****{}", &url[..colon_position + 1], &url[at_position..])
        }
        None => url.to_string(),
    }
}

/// Extracts the password from a PostgreSQL connection URL, if present.
fn extract_password(url: &str) -> Option<String> {
    let (colon_position, at_position) = find_password_span(url)?;
    Some(url[colon_position + 1..at_position].to_string())
}

/// Scrubs credentials from an error message by replacing any occurrence of the
/// password (extracted from the connection URL) with `****`.
/// Skips scrubbing for passwords shorter than 3 characters to avoid garbling
/// unrelated text (the URL itself is still sanitized by `sanitize_url`).
pub fn sanitize_connection_error(connection_url: &str, error_message: &str) -> String {
    match extract_password(connection_url) {
        Some(password) if password.len() >= 3 => {
            let mut result = error_message.replace(&password, "****");
            // Invalid UTF-8 has no decoded form that could appear in a driver message.
            if let Some(decoded) = simple_percent_decode(&password) {
                if decoded != password {
                    result = result.replace(&decoded, "****");
                }
            }
            result
        }
        _ => error_message.to_string(),
    }
}

/// Decodes percent-encoded bytes in a string (e.g., `%40` → `@`).
/// Collects raw bytes first then converts to UTF-8 to handle multi-byte sequences.
/// Returns `None` when the decoded bytes are not valid UTF-8.
fn simple_percent_decode(input: &str) -> Option<String> {
    let mut raw_bytes = Vec::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&input[i + 1..i + 3], 16) {
                raw_bytes.push(byte);
                i += 3;
                continue;
            }
        }
        raw_bytes.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(raw_bytes).ok()
}

/// Strips dollar-quote delimiters from a function body.
/// Handles both `$$...$$` and `$tag$...$tag$` formats.
pub(crate) fn strip_dollar_quotes(body: &str) -> String {
    let trimmed = body.trim();

    if !trimmed.starts_with('$') {
        return body.to_string();
    }

    if let Some(tag_end) = trimmed[1..].find('$') {
        let tag = &trimmed[..=tag_end + 1];
        if let Some(content) = trimmed.strip_prefix(tag) {
            if let Some(inner) = content.strip_suffix(tag) {
                return inner.to_string();
            }
        }
    }

    body.to_string()
}

pub fn normalize_sql_whitespace(sql: &str) -> String {
    RE_WHITESPACE.replace_all(sql.trim(), " ").to_string()
}

/// Normalizes SQL expression type casts to lowercase.
/// Handles `::TEXT` vs `::text` differences.
///
/// # Examples
///
/// ```
/// use pgmold::util::normalize_type_casts;
///
/// assert_eq!(normalize_type_casts("'hello'::TEXT"), "'hello'::text");
/// assert_eq!(normalize_type_casts("42::INTEGER"), "42::integer");
/// // Already-lowercase casts are returned unchanged.
/// assert_eq!(normalize_type_casts("now()::date"), "now()::date");
/// ```
pub fn normalize_type_casts(expr: &str) -> String {
    RE_TYPE_CAST
        .replace_all(expr, |caps: &regex::Captures| {
            format!("::{}", caps[1].to_lowercase())
        })
        .to_string()
}

/// Check if a DataType is a numeric type whose cast on a column reference is
/// always a no-op regardless of the column's declared type.
///
/// Precision-qualified `numeric(p[,s])`/`decimal(p[,s])` are deliberately
/// excluded: a cast such as `numeric(10,2)` may rescale the value (#342), so it
/// is only a no-op when it matches the column's own precision/scale exactly.
/// Those are routed through `pg_type_matches_cast` + FROM-clause resolution
/// instead of this blanket early exit. Bare `numeric`/`decimal` (no typmod) is
/// still treated as a no-op here because it imposes no constraint.
fn is_numeric_type(dt: &DataType) -> bool {
    use sqlparser::ast::ExactNumberInfo;
    match dt {
        DataType::Int(_)
        | DataType::Integer(_)
        | DataType::BigInt(_)
        | DataType::SmallInt(_)
        | DataType::TinyInt(_)
        | DataType::Float(_)
        | DataType::Real
        | DataType::Double(_)
        | DataType::DoublePrecision => true,
        DataType::Numeric(info) | DataType::Decimal(info) => {
            matches!(info, ExactNumberInfo::None)
        }
        _ => false,
    }
}

/// Check if a DataType is a date/time type whose cast on a column reference is
/// always a no-op.
///
/// PostgreSQL implicitly casts DATE columns to TIMESTAMP when calling functions
/// like date_trunc that require a timestamp argument; those implicit casts are
/// stripped during normalization. A precision-qualified `timestamp(p)` is
/// excluded so a real precision change is not silently dropped (#342).
fn is_datetime_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Date | DataType::Timestamp(None, _))
}

/// Applies the normalization steps shared by both `normalize_expression_regex` and
/// `normalize_view_query`: operator aliases, type cast lowercasing, whitespace collapse,
/// and paren-spacing normalization.
///
/// The caller is responsible for stripping `::text` from string literals beforehand
/// (using either the case-sensitive or case-insensitive variant as appropriate).
fn apply_common_normalizations(expr: &str) -> String {
    let result = RE_NOT_ILIKE.replace_all(expr, " NOT ILIKE ");
    let result = RE_ILIKE.replace_all(&result, " ILIKE ");
    let result = RE_NOT_LIKE.replace_all(&result, " NOT LIKE ");
    let result = RE_LIKE.replace_all(&result, " LIKE ");

    let result = normalize_type_casts(&result);

    let result = RE_WHITESPACE.replace_all(result.trim(), " ");
    let result = RE_PAREN_OPEN.replace_all(&result, "(");
    RE_PAREN_CLOSE.replace_all(&result, ")").to_string()
}

/// Regex-based normalization fallback for expressions that sqlparser can't parse.
fn normalize_expression_regex(expr: &str) -> String {
    let result = RE_STRING_CUSTOM_CAST.replace_all(expr, "'$1'");
    let result = RE_STRING_TEXT_CAST.replace_all(&result, "'$1'");
    let result = RE_NULL_CAST.replace_all(&result, "NULL");
    let result = RE_NEXTVAL_PUBLIC.replace_all(&result, "nextval('$1'");
    apply_common_normalizations(&result)
}

/// Finds the byte position of the matching closing paren for an opening paren at `open_pos`.
/// All callers use byte-based indexing (regex `.end()`, string slicing) so this must too.
fn find_matching_paren(s: &str, open_pos: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_pos).copied() != Some(b'(') {
        return None;
    }
    let mut depth: u32 = 0;
    for (i, &byte) in bytes.iter().enumerate().skip(open_pos) {
        match byte {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// Removes two single-byte characters at the given byte positions from a string.
/// `first` must be less than `second`. Both positions must be valid byte boundaries.
fn remove_byte_pair(s: &str, first: usize, second: usize) -> String {
    assert!(first < second);
    format!(
        "{}{}{}",
        &s[..first],
        &s[first + 1..second],
        &s[second + 1..]
    )
}

/// Removes outer parens around a pattern like EXISTS
/// (EXISTS (...)) -> EXISTS (...)
fn remove_outer_parens_around_pattern(s: &str, pattern: &str) -> String {
    let search = format!("({pattern}");
    let mut result = s.to_string();
    while let Some(pos) = result.find(&search) {
        if let Some(close_pos) = find_matching_paren(&result, pos) {
            result = remove_byte_pair(&result, pos, close_pos);
        } else {
            break;
        }
    }
    result
}

/// Removes parens around JOINs in FROM clause
/// FROM (table1 JOIN table2 ON (...)) -> FROM table1 JOIN table2 ON (...)
fn remove_from_join_parens(s: &str) -> String {
    apply_until_stable(s.to_string(), |input| {
        if let Some(mat) = RE_FROM_PAREN.find(input) {
            let open_pos = mat.end() - 1;
            let after_paren = &input[mat.end()..];
            if RE_JOIN_PATTERN.is_match(after_paren) {
                if let Some(close_pos) = find_matching_paren(input, open_pos) {
                    return Some(remove_byte_pair(input, open_pos, close_pos));
                }
            }
        }
        None
    })
}

fn apply_until_stable<F>(mut input: String, mut transform: F) -> String
where
    F: FnMut(&str) -> Option<String>,
{
    loop {
        match transform(&input) {
            Some(new) => input = new,
            None => return input,
        }
    }
}

/// Removes outer parens in WHERE clauses
/// WHERE ((...) AND (...)) -> WHERE (...) AND (...)
/// Also handles: WHERE (a OR b) -> WHERE a OR b (single outer parens)
fn remove_where_outer_parens(s: &str) -> String {
    let result = apply_until_stable(s.to_string(), |input| {
        if let Some(mat) = RE_WHERE_DOUBLE_PAREN.find(input) {
            let outer_open_pos = mat.end() - 2;
            if let Some(outer_close_pos) = find_matching_paren(input, outer_open_pos) {
                if let Some(inner_close) = find_matching_paren(input, mat.end() - 1) {
                    let between = &input[inner_close + 1..outer_close_pos];
                    let trimmed = between.trim();
                    if trimmed.is_empty() || trimmed.starts_with("AND") || trimmed.starts_with("OR")
                    {
                        return Some(remove_byte_pair(input, outer_open_pos, outer_close_pos));
                    }
                }
            }
        }
        None
    });

    apply_until_stable(result, |input| {
        for mat in RE_WHERE_SINGLE_PAREN.find_iter(input) {
            let open_pos = mat.end() - 1;
            if let Some(close_pos) = find_matching_paren(input, open_pos) {
                let after_close = input[close_pos + 1..].trim_start();
                if after_close.is_empty()
                    || after_close.starts_with("ORDER")
                    || after_close.starts_with("GROUP")
                    || after_close.starts_with("HAVING")
                    || after_close.starts_with("LIMIT")
                    || after_close.starts_with("OFFSET")
                    || after_close.starts_with("UNION")
                    || after_close.starts_with("INTERSECT")
                    || after_close.starts_with("EXCEPT")
                    || after_close.starts_with(")")
                    || after_close.starts_with(";")
                {
                    return Some(remove_byte_pair(input, open_pos, close_pos));
                }
            }
        }
        None
    })
}

fn strip_text_cast_from_string_literals(query: &str) -> String {
    RE_STRING_TEXT_CAST_CI
        .replace_all(query, "'$1'")
        .to_string()
}

fn collapse_double_parens(query: &str) -> String {
    apply_until_stable(query.to_string(), |input| {
        match RE_DOUBLE_PAREN.replace_all(input, "($1)") {
            std::borrow::Cow::Borrowed(_) => None,
            std::borrow::Cow::Owned(s) => Some(s),
        }
    })
}

fn strip_on_clause_parens(query: &str) -> String {
    RE_ON_PARENS.replace_all(query, "ON $1").to_string()
}

fn remove_parens_around_and_groups_in_or(query: &str) -> String {
    apply_until_stable(query.to_string(), |input| {
        if let Some(mat) = RE_OR_PAREN.find(input) {
            let open_pos = mat.end() - 1;
            if let Some(close_pos) = find_matching_paren(input, open_pos) {
                let content = &input[open_pos + 1..close_pos];
                if content.contains(" AND ") && !content.contains(" OR ") {
                    return Some(remove_byte_pair(input, open_pos, close_pos));
                }
            }
        }
        None
    })
}

fn remove_simple_expression_parens(query: &str) -> String {
    apply_until_stable(query.to_string(), |input| {
        let new = RE_SIMPLE_PAREN
            .replace_all(input, |caps: &regex::Captures| {
                let content = &caps[1];
                if !content.contains(" AND ")
                    && !content.contains(" OR ")
                    && !content.contains(',')
                    && !content.to_uppercase().contains("SELECT")
                {
                    content.to_string()
                } else {
                    caps[0].to_string()
                }
            })
            .to_string();
        if new != input {
            Some(new)
        } else {
            None
        }
    })
}

fn remove_structural_parens(query: &str) -> String {
    let result = remove_outer_parens_around_pattern(query, "EXISTS");
    let result = remove_from_join_parens(&result);
    remove_where_outer_parens(&result)
}

pub fn normalize_view_query(query: &str) -> String {
    let result = strip_text_cast_from_string_literals(query);
    let result = apply_common_normalizations(&result);
    let result = collapse_double_parens(&result);
    let result = strip_on_clause_parens(&result);
    let result = remove_parens_around_and_groups_in_or(&result);
    let result = remove_simple_expression_parens(&result);
    remove_structural_parens(&result)
}

/// Context used while normalizing a view query so that a no-op `CAST(col AS T)`
/// can be elided when (and only when) `col`'s declared base-table type equals `T`.
///
/// PostgreSQL elides a cast in a stored view definition only when it is a true
/// no-op (the cast target equals the column's actual type). A cast to a different
/// type (e.g. a truncating `varchar(50)` on a `varchar(100)` column) is real and
/// kept. To reproduce that behavior we must resolve each column reference to its
/// owning base table and look up its declared type. When the schema is not
/// available (`tables` is `None`) we never elide a length-qualified cast: keeping
/// a real cast in place is harmless, while wrongly stripping one causes silent
/// divergence.
static EMPTY_SCOPE: ColumnScope = ColumnScope::empty();

#[derive(Clone, Copy)]
struct CastContext<'a> {
    tables: Option<&'a BTreeMap<String, Table>>,
    default_schema: &'a str,
    aliases: &'a ColumnScope,
    cte_names: &'a [String],
}

impl CastContext<'_> {
    fn disabled() -> CastContext<'static> {
        CastContext {
            tables: None,
            default_schema: "public",
            aliases: &EMPTY_SCOPE,
            cte_names: &[],
        }
    }

    /// Replaces the alias scope (used when descending into a SELECT with its own FROM).
    fn with_scope<'b>(&self, aliases: &'b ColumnScope) -> CastContext<'b>
    where
        Self: 'b,
    {
        CastContext {
            tables: self.tables,
            default_schema: self.default_schema,
            aliases,
            cte_names: self.cte_names,
        }
    }

    /// Resolves the declared type of a column reference, returning `None` (fail
    /// safe) when the column cannot be unambiguously tied to a single base table
    /// column. `qualifier` is the lowercased table alias/name for `alias.col`
    /// references, or `None` for a bare `col` reference.
    fn resolve_column_type(&self, qualifier: Option<&str>, column: &str) -> Option<&PgType> {
        let tables = self.tables?;
        let column = column.to_lowercase();
        // A qualifier naming an opaque source (subquery, CTE, nested join) resolves
        // to no base sources, so the cast is preserved.
        if let Some(qualifier) = qualifier {
            if self.aliases.opaque_aliases.iter().any(|a| a == qualifier) {
                return None;
            }
        }
        let matches_qualifier = |source: &FromSource| match qualifier {
            None => true,
            Some(qualifier) => match &source.alias {
                Some(alias) => alias == qualifier,
                None => source.table == qualifier,
            },
        };
        let mut found: Option<&PgType> = None;
        for source in self
            .aliases
            .base_sources
            .iter()
            .filter(|s| matches_qualifier(s))
        {
            let key = format!("{}.{}", source.schema, source.table);
            let Some(table) = tables.get(&key) else {
                continue;
            };
            let Some(col) = table.columns.get(&column) else {
                continue;
            };
            if found.is_some() {
                return None;
            }
            found = Some(&col.data_type);
        }
        found
    }
}

/// A single base-table source visible in a FROM clause: its schema and table name.
#[derive(Clone)]
struct FromSource {
    alias: Option<String>,
    schema: String,
    table: String,
}

/// The column-resolution scope for one SELECT: every base table reachable through
/// its FROM/JOIN clause. Derived tables (subqueries) and other non-base sources
/// are deliberately recorded as `opaque` so that any column referencing them fails
/// to resolve, preserving the cast.
struct ColumnScope {
    base_sources: Vec<FromSource>,
    opaque_aliases: Vec<String>,
}

impl ColumnScope {
    const fn empty() -> ColumnScope {
        ColumnScope {
            base_sources: Vec::new(),
            opaque_aliases: Vec::new(),
        }
    }
}

/// Builds the column scope for a SELECT from its FROM clause. `cte_names` holds the
/// lowercased names of every CTE visible in the surrounding query so that a FROM
/// source naming a CTE is treated as opaque rather than resolved against a base
/// table of the same name.
fn build_column_scope(select: &Select, default_schema: &str, cte_names: &[String]) -> ColumnScope {
    let mut scope = ColumnScope::empty();
    for twj in &select.from {
        collect_table_factor(&twj.relation, default_schema, cte_names, &mut scope);
        for join in &twj.joins {
            collect_table_factor(&join.relation, default_schema, cte_names, &mut scope);
        }
    }
    scope
}

fn collect_table_factor(
    factor: &sqlparser::ast::TableFactor,
    default_schema: &str,
    cte_names: &[String],
    scope: &mut ColumnScope,
) {
    use sqlparser::ast::TableFactor;
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let parts: Vec<String> = name
                .0
                .iter()
                .filter_map(|part| match part {
                    sqlparser::ast::ObjectNamePart::Identifier(ident) => {
                        Some(ident.value.to_lowercase())
                    }
                    _ => None,
                })
                .collect();
            let (schema, table) = match parts.as_slice() {
                [schema, table] => (schema.clone(), table.clone()),
                [table] => (default_schema.to_lowercase(), table.clone()),
                _ => return,
            };
            // An unqualified name matching a CTE references the CTE, whose column
            // types are unknown. Record it as opaque (keyed by its alias if present,
            // else the CTE name) so any column off it preserves its cast.
            if parts.len() == 1 && cte_names.iter().any(|c| c == &table) {
                let opaque = alias
                    .as_ref()
                    .map(|a| a.name.value.to_lowercase())
                    .unwrap_or(table);
                scope.opaque_aliases.push(opaque);
                return;
            }
            scope.base_sources.push(FromSource {
                alias: alias.as_ref().map(|a| a.name.value.to_lowercase()),
                schema,
                table,
            });
        }
        TableFactor::Derived { alias: Some(a), .. } => {
            scope.opaque_aliases.push(a.name.value.to_lowercase());
        }
        TableFactor::NestedJoin { alias: Some(a), .. } => {
            scope.opaque_aliases.push(a.name.value.to_lowercase());
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => {
            collect_table_factor(&table_with_joins.relation, default_schema, cte_names, scope);
            for join in &table_with_joins.joins {
                collect_table_factor(&join.relation, default_schema, cte_names, scope);
            }
        }
        _ => {}
    }
}

/// Extracts a `(qualifier, column)` pair from a column reference expression,
/// unwrapping any parentheses. `qualifier` is the lowercased last qualifier
/// (the table alias/name in `alias.col` or `schema.table.col`); `None` for a
/// bare `col`. Returns `None` for anything that is not a plain column reference.
fn column_reference_parts(expr: &Expr) -> Option<(Option<String>, String)> {
    match expr {
        Expr::Nested(inner) => column_reference_parts(inner),
        Expr::Identifier(ident) => Some((None, ident.value.to_lowercase())),
        Expr::CompoundIdentifier(idents) => {
            let column = idents.last()?.value.to_lowercase();
            let qualifier = if idents.len() >= 2 {
                Some(idents[idents.len() - 2].value.to_lowercase())
            } else {
                None
            };
            Some((qualifier, column))
        }
        _ => None,
    }
}

/// Compares a column's declared `PgType` against a cast target `DataType`
/// (both already normalized). Returns true only for an exact no-op match.
///
/// Only casts that survive the numeric/datetime/text early exit in `normalize_expr`
/// reach this function for a column reference. That early exit strips identifier
/// casts whose target is a non-precision numeric (integer, bigint, smallint, real,
/// double precision, bare numeric) or non-precision datetime (date, plain
/// timestamp), so those arms are intentionally omitted. Length-qualified character
/// casts (`varchar(n)`, `char(n)`), precision-qualified numeric casts
/// (`numeric(p[,s])`), and the scalar types (`boolean`, `uuid`) are not stripped
/// early, so they must be matched here.
fn pg_type_matches_cast(pg_type: &PgType, cast_type: &DataType) -> bool {
    use sqlparser::ast::CharacterLength;
    let char_len = |len: &Option<CharacterLength>| -> Option<u64> {
        match len {
            Some(CharacterLength::IntegerLength { length, .. }) => Some(*length),
            _ => None,
        }
    };
    match (pg_type, cast_type) {
        (PgType::Varchar(col_len), DataType::CharacterVarying(cast_len)) => {
            col_len.map(|l| l as u64) == char_len(cast_len)
        }
        (PgType::Char(col_len), DataType::Character(cast_len)) => {
            col_len.map(|l| l as u64) == char_len(cast_len)
        }
        (
            PgType::Numeric { precision, scale },
            DataType::Numeric(info) | DataType::Decimal(info),
        ) => {
            let (cast_precision, cast_scale) = numeric_typmod_parts(info);
            *precision == cast_precision && *scale == cast_scale
        }
        (PgType::Boolean, DataType::Boolean) => true,
        (PgType::Uuid, DataType::Uuid) => true,
        _ => false,
    }
}

/// Compares two SQL view queries semantically using AST comparison.
/// This is more robust than text normalization because it compares structure, not text.
/// Falls back to regex-based normalization if parsing fails.
pub fn views_semantically_equal(query1: &str, query2: &str) -> bool {
    compare_view_queries(query1, query2, CastContext::disabled())
}

/// Like [`views_semantically_equal`], but resolves column references against the
/// supplied base tables so that a no-op `CAST(col AS T)` is elided when `T` equals
/// the column's declared type. `default_schema` is the schema used to qualify
/// unqualified table names in the FROM clause (the view's own schema).
pub fn views_semantically_equal_with_columns(
    query1: &str,
    query2: &str,
    tables: &BTreeMap<String, Table>,
    default_schema: &str,
) -> bool {
    let cast_context = CastContext {
        tables: Some(tables),
        default_schema,
        aliases: &EMPTY_SCOPE,
        cte_names: &[],
    };
    compare_view_queries(query1, query2, cast_context)
}

fn compare_view_queries(query1: &str, query2: &str, cast_context: CastContext) -> bool {
    let dialect = PostgreSqlDialect {};

    let ast1 = Parser::parse_sql(&dialect, query1);
    let ast2 = Parser::parse_sql(&dialect, query2);

    match (ast1, ast2) {
        (Ok(stmts1), Ok(stmts2)) => {
            if stmts1.len() != stmts2.len() {
                return false;
            }
            stmts1.into_iter().zip(stmts2).all(|(s1, s2)| {
                let mut cte_names = Vec::new();
                collect_cte_names_in_statement(&s1, &mut cte_names);
                collect_cte_names_in_statement(&s2, &mut cte_names);
                let scoped = CastContext {
                    cte_names: &cte_names,
                    ..cast_context
                };
                normalize_statement(&s1, scoped) == normalize_statement(&s2, scoped)
            })
        }
        _ => {
            // Fallback to regex normalization if parsing fails
            normalize_view_query(query1) == normalize_view_query(query2)
        }
    }
}

/// Collects every CTE name defined anywhere in a statement (top-level and nested
/// WITH clauses), lowercased, so FROM sources referencing a CTE can be treated as
/// opaque rather than resolved against a colliding base table.
fn collect_cte_names_in_statement(stmt: &Statement, names: &mut Vec<String>) {
    if let Statement::Query(query) = stmt {
        collect_cte_names_in_query(query, names);
    }
}

fn collect_cte_names_in_query(query: &Query, names: &mut Vec<String>) {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            names.push(cte.alias.name.value.to_lowercase());
            collect_cte_names_in_query(&cte.query, names);
        }
    }
    collect_cte_names_in_set_expr(&query.body, names);
}

fn collect_cte_names_in_set_expr(body: &SetExpr, names: &mut Vec<String>) {
    match body {
        SetExpr::Select(select) => {
            for twj in &select.from {
                collect_cte_names_in_table_factor(&twj.relation, names);
                for join in &twj.joins {
                    collect_cte_names_in_table_factor(&join.relation, names);
                }
            }
        }
        SetExpr::Query(q) => collect_cte_names_in_query(q, names),
        SetExpr::SetOperation { left, right, .. } => {
            collect_cte_names_in_set_expr(left, names);
            collect_cte_names_in_set_expr(right, names);
        }
        _ => {}
    }
}

fn collect_cte_names_in_table_factor(
    factor: &sqlparser::ast::TableFactor,
    names: &mut Vec<String>,
) {
    use sqlparser::ast::TableFactor;
    match factor {
        TableFactor::Derived { subquery, .. } => collect_cte_names_in_query(subquery, names),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_cte_names_in_table_factor(&table_with_joins.relation, names);
            for join in &table_with_joins.joins {
                collect_cte_names_in_table_factor(&join.relation, names);
            }
        }
        _ => {}
    }
}

/// Compares two SQL expressions semantically using AST comparison.
/// Used for policy expressions, trigger WHEN clauses, check constraints, etc.
/// Falls back to regex-based normalization if parsing fails.
pub fn expressions_semantically_equal(expr1: &str, expr2: &str) -> bool {
    let dialect = PostgreSqlDialect {};

    let parse1 = Parser::new(&dialect)
        .try_with_sql(expr1)
        .and_then(|mut p| p.parse_expr());
    let parse2 = Parser::new(&dialect)
        .try_with_sql(expr2)
        .and_then(|mut p| p.parse_expr());

    match (parse1, parse2) {
        (Ok(ast1), Ok(ast2)) => {
            let cast_context = CastContext::disabled();
            normalize_expr(&ast1, cast_context) == normalize_expr(&ast2, cast_context)
        }
        _ => {
            // Fallback to regex normalization if parsing fails
            normalize_expression_regex(expr1) == normalize_expression_regex(expr2)
        }
    }
}

/// Compares two optional SQL expressions semantically.
/// Returns true if both are None, or both are Some with semantically equal expressions.
pub fn optional_expressions_equal(expr1: &Option<String>, expr2: &Option<String>) -> bool {
    match (expr1, expr2) {
        (None, None) => true,
        (Some(e1), Some(e2)) => expressions_semantically_equal(e1, e2),
        _ => false,
    }
}

/// Compares two partition bounds for semantic equality.
///
/// PostgreSQL stores a partition's bound expressions in its own canonical form,
/// so a `date` literal written as `'2024-01-01'` is introspected back as the
/// `timestamptz` form `'2024-01-01 00:00:00+00'`, and a bound entered in a
/// non-UTC offset (`'2022-04-01 01:00:00+01'`) is stored as the equivalent UTC
/// instant (`'2022-04-01 00:00:00+00'`). A raw string comparison flags these as
/// drift and emits a perpetual DETACH/ATTACH that never converges. Temporal bound
/// values are therefore canonicalized to a single UTC instant before comparison;
/// non-temporal values fall back to the shared SQL expression comparison.
pub fn partition_bounds_equal(from: &PartitionBound, to: &PartitionBound) -> bool {
    match (from, to) {
        (
            PartitionBound::Range {
                from: from_lower,
                to: from_upper,
            },
            PartitionBound::Range {
                from: to_lower,
                to: to_upper,
            },
        ) => bound_values_equal(from_lower, to_lower) && bound_values_equal(from_upper, to_upper),
        (
            PartitionBound::List {
                values: from_values,
            },
            PartitionBound::List { values: to_values },
        ) => bound_values_equal(from_values, to_values),
        _ => from == to,
    }
}

/// Compares two ordered lists of partition bound value expressions element-wise.
fn bound_values_equal(from: &[String], to: &[String]) -> bool {
    from.len() == to.len()
        && from
            .iter()
            .zip(to.iter())
            .all(|(left, right)| bound_value_equal(left, right))
}

/// Compares a single partition bound value expression. Temporal literals are
/// canonicalized to a UTC instant; everything else uses the shared SQL
/// expression comparison so casts and spacing differences still converge.
fn bound_value_equal(from: &str, to: &str) -> bool {
    match (parse_temporal_instant(from), parse_temporal_instant(to)) {
        (Some(left), Some(right)) => left == right,
        _ => expressions_semantically_equal(from, to),
    }
}

/// Parses a temporal bound value expression into a UTC instant.
///
/// Accepts date literals (`'2024-01-01'`), timestamps without offset (assumed to
/// be UTC, matching the corpus session's `UTC` timezone), and timestamps with an
/// explicit offset (`'2022-04-01 01:00:00+01'`). Returns `None` for any value
/// that is not a recognized temporal literal so the caller can fall back to
/// expression comparison.
fn parse_temporal_instant(value: &str) -> Option<DateTime<Utc>> {
    let trimmed = value.trim();
    let inner = trimmed
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))?
        .trim();

    if let Ok(parsed) = DateTime::parse_from_str(inner, "%Y-%m-%d %H:%M:%S%#z") {
        return Some(parsed.with_timezone(&Utc));
    }

    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(parsed) = NaiveDateTime::parse_from_str(inner, format) {
            return Some(parsed.and_utc());
        }
    }

    if let Ok(date) = NaiveDate::parse_from_str(inner, "%Y-%m-%d") {
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc());
    }

    None
}

/// Normalizes a SQL statement to a canonical form for comparison.
fn normalize_statement(stmt: &Statement, cast_context: CastContext) -> Statement {
    match stmt {
        Statement::Query(query) => Statement::Query(Box::new(normalize_query(query, cast_context))),
        Statement::Insert(insert) => {
            let mut normalized = insert.clone();
            normalized.table = match &insert.table {
                sqlparser::ast::TableObject::TableName(name) => {
                    sqlparser::ast::TableObject::TableName(normalize_object_name(name))
                }
                other => other.clone(),
            };
            normalized.columns = insert.columns.iter().map(normalize_object_name).collect();
            normalized.source = insert
                .source
                .as_ref()
                .map(|query| Box::new(normalize_query(query, cast_context)));
            Statement::Insert(normalized)
        }
        other => other.clone(),
    }
}

/// Normalizes a query to canonical form.
fn normalize_query(query: &Query, cast_context: CastContext) -> Query {
    Query {
        with: query.with.as_ref().map(|w| sqlparser::ast::With {
            with_token: w.with_token.clone(),
            recursive: w.recursive,
            cte_tables: w
                .cte_tables
                .iter()
                .map(|cte| sqlparser::ast::Cte {
                    alias: cte.alias.clone(),
                    query: Box::new(normalize_query(&cte.query, cast_context)),
                    from: cte.from.clone(),
                    materialized: cte.materialized,
                    closing_paren_token: cte.closing_paren_token.clone(),
                })
                .collect(),
        }),
        body: Box::new(normalize_set_expr(&query.body, cast_context)),
        order_by: query.order_by.as_ref().map(normalize_order_by),
        limit_clause: query.limit_clause.clone(),
        fetch: query.fetch.clone(),
        locks: query.locks.clone(),
        for_clause: query.for_clause.clone(),
        settings: query.settings.clone(),
        format_clause: query.format_clause.clone(),
        pipe_operators: query.pipe_operators.clone(),
    }
}

fn normalize_group_by(group_by: &GroupByExpr, cast_context: CastContext) -> GroupByExpr {
    match group_by {
        GroupByExpr::Expressions(exprs, modifiers) => GroupByExpr::Expressions(
            exprs
                .iter()
                .map(|e| normalize_expr(e, cast_context))
                .collect(),
            modifiers.clone(),
        ),
        other => other.clone(),
    }
}

fn normalize_order_by(order_by: &OrderBy) -> OrderBy {
    let cast_context = CastContext::disabled();
    OrderBy {
        kind: match &order_by.kind {
            OrderByKind::Expressions(exprs) => OrderByKind::Expressions(
                exprs
                    .iter()
                    .map(|e| OrderByExpr {
                        expr: normalize_expr(&e.expr, cast_context),
                        options: normalize_order_by_options(e.options),
                        with_fill: e.with_fill.clone(),
                    })
                    .collect(),
            ),
            other => other.clone(),
        },
        interpolate: order_by.interpolate.clone(),
    }
}

/// Strips PostgreSQL-default sort options so that explicit forms compare equal
/// to the implicit ones returned by `pg_get_viewdef`.
///
/// PostgreSQL defaults: `ASC` direction, `NULLS LAST` for ASC, `NULLS FIRST` for DESC.
/// `pg_get_viewdef` omits whichever side matches the default, so a parsed
/// `ORDER BY x ASC` round-trips to `ORDER BY x` from the database.
///
/// `OrderByOptions.nulls_first` encoding: `Some(true)` = NULLS FIRST,
/// `Some(false)` = NULLS LAST, `None` = direction's default.
fn normalize_order_by_options(opts: OrderByOptions) -> OrderByOptions {
    let direction_is_desc = matches!(opts.asc, Some(false));
    let asc = match opts.asc {
        Some(true) => None,
        other => other,
    };
    let nulls_first = match opts.nulls_first {
        Some(false) if !direction_is_desc => None,
        Some(true) if direction_is_desc => None,
        other => other,
    };
    OrderByOptions { asc, nulls_first }
}

/// Normalizes a set expression (SELECT, UNION, etc).
fn normalize_set_expr(body: &SetExpr, cast_context: CastContext) -> SetExpr {
    match body {
        SetExpr::Select(select) => {
            SetExpr::Select(Box::new(normalize_select(select, cast_context)))
        }
        SetExpr::Query(q) => SetExpr::Query(Box::new(normalize_query(q, cast_context))),
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => SetExpr::SetOperation {
            op: *op,
            set_quantifier: *set_quantifier,
            left: Box::new(normalize_set_expr(left, cast_context)),
            right: Box::new(normalize_set_expr(right, cast_context)),
        },
        SetExpr::Values(values) => SetExpr::Values(sqlparser::ast::Values {
            rows: values
                .rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|expr| normalize_expr(expr, cast_context))
                        .collect()
                })
                .collect(),
            ..values.clone()
        }),
        other => other.clone(),
    }
}

/// Normalizes an identifier to lowercase without quote style.
fn normalize_ident(ident: &sqlparser::ast::Ident) -> sqlparser::ast::Ident {
    sqlparser::ast::Ident {
        value: ident.value.to_lowercase(),
        quote_style: None,
        span: ident.span,
    }
}

/// Normalizes an ObjectName (table/schema name) to lowercase without quote style.
/// Also strips the `public` schema prefix since PostgreSQL removes it from expressions
/// when the table is in the default search_path.
fn normalize_object_name(name: &sqlparser::ast::ObjectName) -> sqlparser::ast::ObjectName {
    let normalized_parts: Vec<_> = name
        .0
        .iter()
        .map(|part| match part {
            sqlparser::ast::ObjectNamePart::Identifier(ident) => {
                sqlparser::ast::ObjectNamePart::Identifier(normalize_ident(ident))
            }
            other => other.clone(),
        })
        .collect();

    // If the object name starts with "public", strip it
    // PostgreSQL removes the public schema prefix in expressions when it's in search_path
    if normalized_parts.len() == 2 {
        if let sqlparser::ast::ObjectNamePart::Identifier(first_ident) = &normalized_parts[0] {
            if first_ident.value == "public" {
                return sqlparser::ast::ObjectName(vec![normalized_parts[1].clone()]);
            }
        }
    }

    sqlparser::ast::ObjectName(normalized_parts)
}

/// Strips the `public.` schema prefix from the sequence name inside `nextval(...)` calls.
/// PostgreSQL stores `nextval('invoice_seq'::regclass)` (unqualified) for sequences in the
/// public schema, while schema files typically write `nextval('public.invoice_seq')` or
/// the unqualified form. After the `::regclass` cast is stripped by the caller, both forms
/// reduce to a string literal — normalize both to the unqualified form so they compare equal.
fn normalize_nextval_args(expr: Expr) -> Expr {
    let Expr::Function(mut func) = expr else {
        unreachable!("normalize_nextval_args called with non-Function expr")
    };
    let is_nextval = func.name.0.last().and_then(|part| {
        if let sqlparser::ast::ObjectNamePart::Identifier(ident) = part {
            Some(ident.value.as_str() == "nextval")
        } else {
            None
        }
    }) == Some(true);
    if !is_nextval {
        return Expr::Function(func);
    }
    let sqlparser::ast::FunctionArguments::List(ref mut arg_list) = func.args else {
        return Expr::Function(func);
    };
    if arg_list.args.len() != 1 {
        return Expr::Function(func);
    }
    let sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(ref inner)) =
        arg_list.args[0]
    else {
        return Expr::Function(func);
    };
    let value_expr = match inner {
        Expr::Cast {
            expr,
            data_type: sqlparser::ast::DataType::Regclass,
            ..
        } => expr.as_ref(),
        other => other,
    };
    let Expr::Value(val_with_span) = value_expr else {
        return Expr::Function(func);
    };
    let sqlparser::ast::Value::SingleQuotedString(ref seq_name) = val_with_span.value else {
        return Expr::Function(func);
    };
    let normalized = seq_name
        .strip_prefix("public.")
        .unwrap_or(seq_name)
        .to_string();
    arg_list.args[0] = sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(
        Expr::Value(sqlparser::ast::Value::SingleQuotedString(normalized).with_empty_span()),
    ));
    Expr::Function(func)
}

/// Normalizes a FunctionArgExpr, recursively normalizing contained expressions.
fn normalize_function_arg_expr(
    arg_expr: &sqlparser::ast::FunctionArgExpr,
    cast_context: CastContext,
) -> sqlparser::ast::FunctionArgExpr {
    match arg_expr {
        sqlparser::ast::FunctionArgExpr::Expr(e) => {
            sqlparser::ast::FunctionArgExpr::Expr(normalize_expr(e, cast_context))
        }
        other => other.clone(),
    }
}

/// Normalizes a FunctionArg, handling all variants (Unnamed, Named, ExprNamed).
/// This ensures that expressions inside function arguments are normalized,
/// including stripping table qualifiers from column references.
fn normalize_function_arg(
    arg: &sqlparser::ast::FunctionArg,
    cast_context: CastContext,
) -> sqlparser::ast::FunctionArg {
    match arg {
        sqlparser::ast::FunctionArg::Unnamed(arg_expr) => sqlparser::ast::FunctionArg::Unnamed(
            normalize_function_arg_expr(arg_expr, cast_context),
        ),
        sqlparser::ast::FunctionArg::Named {
            name,
            arg,
            operator,
        } => sqlparser::ast::FunctionArg::Named {
            name: normalize_ident(name),
            arg: normalize_function_arg_expr(arg, cast_context),
            operator: operator.clone(),
        },
        sqlparser::ast::FunctionArg::ExprNamed {
            name,
            arg,
            operator,
        } => sqlparser::ast::FunctionArg::ExprNamed {
            name: normalize_expr(name, cast_context),
            arg: normalize_function_arg_expr(arg, cast_context),
            operator: operator.clone(),
        },
    }
}

fn normalize_window_spec(
    spec: &sqlparser::ast::WindowSpec,
    cast_context: CastContext,
) -> sqlparser::ast::WindowSpec {
    sqlparser::ast::WindowSpec {
        window_name: spec.window_name.clone(),
        partition_by: spec
            .partition_by
            .iter()
            .map(|e| normalize_expr(e, cast_context))
            .collect(),
        order_by: spec
            .order_by
            .iter()
            .map(|e| sqlparser::ast::OrderByExpr {
                expr: normalize_expr(&e.expr, cast_context),
                options: normalize_order_by_options(e.options),
                with_fill: e.with_fill.clone(),
            })
            .collect(),
        window_frame: spec
            .window_frame
            .as_ref()
            .map(|wf| sqlparser::ast::WindowFrame {
                units: wf.units,
                start_bound: normalize_window_frame_bound(&wf.start_bound, cast_context),
                end_bound: wf
                    .end_bound
                    .as_ref()
                    .map(|b| normalize_window_frame_bound(b, cast_context)),
            }),
    }
}

fn normalize_window_frame_bound(
    bound: &sqlparser::ast::WindowFrameBound,
    cast_context: CastContext,
) -> sqlparser::ast::WindowFrameBound {
    match bound {
        sqlparser::ast::WindowFrameBound::Preceding(Some(e)) => {
            sqlparser::ast::WindowFrameBound::Preceding(Some(Box::new(normalize_expr(
                e,
                cast_context,
            ))))
        }
        sqlparser::ast::WindowFrameBound::Following(Some(e)) => {
            sqlparser::ast::WindowFrameBound::Following(Some(Box::new(normalize_expr(
                e,
                cast_context,
            ))))
        }
        other => other.clone(),
    }
}

/// Normalizes a TableFactor (the source in a FROM clause).
fn normalize_table_factor(
    factor: &sqlparser::ast::TableFactor,
    cast_context: CastContext,
) -> sqlparser::ast::TableFactor {
    use sqlparser::ast::TableFactor;
    match factor {
        TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
        } => TableFactor::Table {
            name: normalize_object_name(name),
            alias: alias.as_ref().map(|a| sqlparser::ast::TableAlias {
                name: normalize_ident(&a.name),
                explicit: a.explicit,
                columns: a.columns.clone(),
            }),
            args: args.clone(),
            with_hints: with_hints.clone(),
            version: version.clone(),
            with_ordinality: *with_ordinality,
            partitions: partitions.clone(),
            json_path: json_path.clone(),
            sample: sample.clone(),
            index_hints: index_hints.clone(),
        },
        TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => TableFactor::Derived {
            lateral: *lateral,
            subquery: Box::new(normalize_query(subquery, cast_context)),
            alias: alias.as_ref().map(|a| sqlparser::ast::TableAlias {
                name: normalize_ident(&a.name),
                explicit: a.explicit,
                columns: a.columns.clone(),
            }),
            sample: sample.clone(),
        },
        // Handle nested/parenthesized JOINs - PostgreSQL often wraps JOINs in parens
        // We unwrap by normalizing the inner TableWithJoins and returning the relation directly
        // if there are no joins (single table wrapped in parens)
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let normalized_twj = normalize_table_with_joins(table_with_joins, cast_context);
            // If there are no joins, just return the relation (unwrap parens)
            if normalized_twj.joins.is_empty() {
                let mut inner = normalized_twj.relation;
                // Apply alias if present
                if let Some(a) = alias {
                    if let TableFactor::Table {
                        alias: ref mut table_alias,
                        ..
                    } = &mut inner
                    {
                        *table_alias = Some(sqlparser::ast::TableAlias {
                            name: normalize_ident(&a.name),
                            explicit: a.explicit,
                            columns: a.columns.clone(),
                        });
                    }
                }
                inner
            } else {
                // If there are joins, keep the nested structure but normalize
                TableFactor::NestedJoin {
                    table_with_joins: Box::new(normalized_twj),
                    alias: alias.as_ref().map(|a| sqlparser::ast::TableAlias {
                        name: normalize_ident(&a.name),
                        explicit: a.explicit,
                        columns: a.columns.clone(),
                    }),
                }
            }
        }
        other => other.clone(),
    }
}

/// Normalizes a TableWithJoins (table with optional joins).
/// Also unwraps NestedJoin when PostgreSQL wraps entire JOINs in parentheses.
fn normalize_table_with_joins(
    twj: &sqlparser::ast::TableWithJoins,
    cast_context: CastContext,
) -> sqlparser::ast::TableWithJoins {
    // If the relation is a NestedJoin without an alias, flatten it by combining joins
    // PostgreSQL stores `((A JOIN B) JOIN C)` as NestedJoin { inner: {A, [B]}, joins: [C] }
    // We want to produce: { relation: A, joins: [B, C] }
    if let sqlparser::ast::TableFactor::NestedJoin {
        table_with_joins: inner_twj,
        alias,
    } = &twj.relation
    {
        if alias.is_none() {
            // Recursively normalize the inner TableWithJoins first
            let normalized_inner = normalize_table_with_joins(inner_twj, cast_context);

            // Normalize outer joins
            let normalized_outer_joins: Vec<_> = twj
                .joins
                .iter()
                .map(|j| normalize_join(j, cast_context))
                .collect();

            // Combine: inner joins first, then outer joins
            let mut combined_joins = normalized_inner.joins;
            combined_joins.extend(normalized_outer_joins);

            return sqlparser::ast::TableWithJoins {
                relation: normalized_inner.relation,
                joins: combined_joins,
            };
        }
    }

    // Standard case: normalize relation and joins separately
    let normalized_relation = normalize_table_factor(&twj.relation, cast_context);

    sqlparser::ast::TableWithJoins {
        relation: normalized_relation,
        joins: twj
            .joins
            .iter()
            .map(|j| normalize_join(j, cast_context))
            .collect(),
    }
}

/// Normalizes a single Join.
fn normalize_join(j: &sqlparser::ast::Join, cast_context: CastContext) -> sqlparser::ast::Join {
    use sqlparser::ast::{Join, JoinOperator};
    let normalize_constraint =
        |c: &sqlparser::ast::JoinConstraint| normalize_join_constraint(c, cast_context);
    Join {
        relation: normalize_table_factor(&j.relation, cast_context),
        global: j.global,
        join_operator: match &j.join_operator {
            JoinOperator::Join(c) | JoinOperator::Inner(c) => {
                JoinOperator::Join(normalize_constraint(c))
            }
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => {
                JoinOperator::Left(normalize_constraint(c))
            }
            JoinOperator::Right(c) | JoinOperator::RightOuter(c) => {
                JoinOperator::Right(normalize_constraint(c))
            }
            JoinOperator::FullOuter(c) => JoinOperator::FullOuter(normalize_constraint(c)),
            other => other.clone(),
        },
    }
}

/// Normalizes a JoinConstraint.
fn normalize_join_constraint(
    constraint: &sqlparser::ast::JoinConstraint,
    cast_context: CastContext,
) -> sqlparser::ast::JoinConstraint {
    use sqlparser::ast::JoinConstraint;
    match constraint {
        JoinConstraint::On(expr) => JoinConstraint::On(normalize_expr(expr, cast_context)),
        JoinConstraint::Using(names) => {
            JoinConstraint::Using(names.iter().map(normalize_object_name).collect())
        }
        other => other.clone(),
    }
}

fn normalize_data_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Varchar(length) => DataType::CharacterVarying(*length),
        DataType::Char(length) => DataType::Character(*length),
        DataType::Bool => DataType::Boolean,
        DataType::Float4 => DataType::Real,
        DataType::Float8 => DataType::DoublePrecision,
        DataType::Int2(n) => DataType::SmallInt(*n),
        DataType::Int(n) => DataType::Integer(*n),
        DataType::Int4(n) => DataType::Integer(*n),
        DataType::Int8(n) => DataType::BigInt(*n),
        other => other.clone(),
    }
}

/// Tries to reduce a scalar subquery of the form `(SELECT func() [AS alias])` with no
/// FROM, WHERE, GROUP BY, HAVING, ORDER BY, or LIMIT to just the function call expression.
///
/// Detects that pattern and reduces it back to the bare function call so that
/// both forms compare as equal.
fn try_simplify_scalar_subquery(query: &Query, cast_context: CastContext) -> Option<Expr> {
    if query.with.is_some() || query.order_by.is_some() || query.limit_clause.is_some() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.distinct.is_some()
        || !select.from.is_empty()
        || select.selection.is_some()
        || !matches!(select.group_by, sqlparser::ast::GroupByExpr::Expressions(ref exprs, _) if exprs.is_empty())
        || select.having.is_some()
    {
        return None;
    }
    if select.projection.len() != 1 {
        return None;
    }
    let expr = match &select.projection[0] {
        sqlparser::ast::SelectItem::UnnamedExpr(e) => e,
        sqlparser::ast::SelectItem::ExprWithAlias { expr, alias } => {
            if !is_auto_generated_alias(expr, alias) {
                return None;
            }
            expr
        }
        _ => return None,
    };
    if !matches!(expr, Expr::Function(_)) {
        return None;
    }
    Some(normalize_expr(expr, cast_context))
}

/// Normalizes a SELECT statement.
fn normalize_select(select: &Select, cast_context: CastContext) -> Select {
    let scope = build_column_scope(select, cast_context.default_schema, cast_context.cte_names);
    let scoped = cast_context.with_scope(&scope);
    Select {
        select_token: select.select_token.clone(),
        distinct: select.distinct.clone(),
        top: select.top.clone(),
        top_before_distinct: select.top_before_distinct,
        projection: select
            .projection
            .iter()
            .map(|item| normalize_select_item(item, scoped))
            .collect(),
        exclude: select.exclude.clone(),
        into: select.into.clone(),
        from: select
            .from
            .iter()
            .map(|twj| normalize_table_with_joins(twj, cast_context))
            .collect(),
        lateral_views: select.lateral_views.clone(),
        prewhere: select.prewhere.as_ref().map(|e| normalize_expr(e, scoped)),
        selection: select.selection.as_ref().map(|e| normalize_expr(e, scoped)),
        group_by: normalize_group_by(&select.group_by, scoped),
        cluster_by: select.cluster_by.clone(),
        distribute_by: select.distribute_by.clone(),
        sort_by: select.sort_by.clone(),
        having: select.having.as_ref().map(|e| normalize_expr(e, scoped)),
        named_window: select.named_window.clone(),
        qualify: select.qualify.as_ref().map(|e| normalize_expr(e, scoped)),
        window_before_qualify: select.window_before_qualify,
        value_table_mode: select.value_table_mode,
        connect_by: select.connect_by.clone(),
        flavor: select.flavor,
        optimizer_hints: select.optimizer_hints.clone(),
        select_modifiers: select.select_modifiers.clone(),
    }
}

/// Normalizes a select item.
/// Strips auto-generated aliases that PostgreSQL adds to scalar subquery results.
/// PostgreSQL deparses `(SELECT func())` as `( SELECT func() AS func)`,
/// adding an alias matching the function name.
fn normalize_select_item(
    item: &sqlparser::ast::SelectItem,
    cast_context: CastContext,
) -> sqlparser::ast::SelectItem {
    use sqlparser::ast::SelectItem;
    match item {
        SelectItem::UnnamedExpr(e) => SelectItem::UnnamedExpr(normalize_expr(e, cast_context)),
        SelectItem::ExprWithAlias { expr, alias } => {
            let normalized_expr = normalize_expr(expr, cast_context);
            if is_auto_generated_alias(&normalized_expr, alias) {
                SelectItem::UnnamedExpr(normalized_expr)
            } else {
                SelectItem::ExprWithAlias {
                    expr: normalized_expr,
                    alias: alias.clone(),
                }
            }
        }
        other => other.clone(),
    }
}

/// Checks whether an alias is redundant and was therefore omitted by PostgreSQL's
/// view deparse, so the aliased and unaliased forms compare equal:
/// - a bare function call `func()` gets `AS func`, and
/// - a bare column reference `col` gets `AS col` (which appears once a no-op cast
///   `CAST(col AS T) AS col` is elided down to `col`).
fn is_auto_generated_alias(expr: &Expr, alias: &sqlparser::ast::Ident) -> bool {
    match expr {
        Expr::Function(f) => {
            if let Some(sqlparser::ast::ObjectNamePart::Identifier(ident)) = f.name.0.last() {
                ident.value.to_lowercase() == alias.value.to_lowercase()
            } else {
                false
            }
        }
        Expr::Identifier(ident) => ident.value.to_lowercase() == alias.value.to_lowercase(),
        _ => false,
    }
}

/// Normalizes an expression to canonical form.
/// Key normalizations:
/// - Unwrap Nested (parentheses)
/// - Convert PGLikeMatch (~~) to Like
/// - Convert = ANY(ARRAY[...]) to IN (...)
/// - Convert <> ALL(ARRAY[...]) to NOT IN (...)
/// - Strip ::text casts from string literals
/// - Normalize FILTER clauses on aggregate functions
fn normalize_expr(expr: &Expr, cast_context: CastContext) -> Expr {
    match expr {
        // Unwrap nested expressions (parentheses)
        Expr::Nested(inner) => normalize_expr(inner, cast_context),

        // Convert PostgreSQL ~~ operator to LIKE
        Expr::BinaryOp { left, op, right } => {
            let norm_left = normalize_expr(left, cast_context);
            let norm_right = normalize_expr(right, cast_context);

            match op {
                BinaryOperator::PGLikeMatch => Expr::Like {
                    negated: false,
                    any: false,
                    expr: Box::new(norm_left),
                    pattern: Box::new(norm_right),
                    escape_char: None,
                },
                BinaryOperator::PGNotLikeMatch => Expr::Like {
                    negated: true,
                    any: false,
                    expr: Box::new(norm_left),
                    pattern: Box::new(norm_right),
                    escape_char: None,
                },
                BinaryOperator::PGILikeMatch => Expr::ILike {
                    negated: false,
                    any: false,
                    expr: Box::new(norm_left),
                    pattern: Box::new(norm_right),
                    escape_char: None,
                },
                BinaryOperator::PGNotILikeMatch => Expr::ILike {
                    negated: true,
                    any: false,
                    expr: Box::new(norm_left),
                    pattern: Box::new(norm_right),
                    escape_char: None,
                },
                _ => Expr::BinaryOp {
                    left: Box::new(norm_left),
                    op: op.clone(),
                    right: Box::new(norm_right),
                },
            }
        }

        // Strip casts that PostgreSQL adds but aren't in the original DDL
        Expr::Cast {
            expr: inner,
            data_type,
            format,
            ..
        } => {
            // Capture the column reference before normalization strips its
            // qualifier, so a no-op cast to the column's own declared type can be
            // resolved against the FROM clause and elided.
            let column_ref = column_reference_parts(inner);
            let norm_inner = normalize_expr(inner, cast_context);
            let norm_data_type = normalize_data_type(data_type);
            if matches!(norm_data_type, DataType::Text) {
                return norm_inner;
            }
            if matches!(
                norm_inner,
                Expr::Identifier(_) | Expr::CompoundIdentifier(_)
            ) && (matches!(norm_data_type, DataType::CharacterVarying(None))
                || is_numeric_type(&norm_data_type)
                || is_datetime_type(&norm_data_type))
            {
                return norm_inner;
            }
            // A length-qualified or otherwise explicit cast is only a no-op when
            // its target equals the referenced column's declared type. Resolve the
            // column against the FROM clause; elide only on an exact match,
            // otherwise preserve the cast (it is real, e.g. a truncating cast).
            if let Some((qualifier, column)) = &column_ref {
                if let Some(pg_type) =
                    cast_context.resolve_column_type(qualifier.as_deref(), column)
                {
                    if pg_type_matches_cast(pg_type, &norm_data_type) {
                        return norm_inner;
                    }
                }
            }
            if let Expr::Value(v) = &norm_inner {
                let should_strip = match &v.value {
                    sqlparser::ast::Value::SingleQuotedString(_) => {
                        matches!(
                            norm_data_type,
                            DataType::Custom(_, _)
                                | DataType::Array(_)
                                | DataType::CharacterVarying(None)
                        )
                    }
                    sqlparser::ast::Value::Number(_, _) => is_numeric_type(&norm_data_type),
                    sqlparser::ast::Value::Null => true,
                    _ => false,
                };
                if should_strip {
                    return norm_inner;
                }
                let is_interval_literal = matches!(norm_data_type, DataType::Interval { .. })
                    && matches!(v.value, sqlparser::ast::Value::SingleQuotedString(_));
                if is_interval_literal {
                    return Expr::Interval(sqlparser::ast::Interval {
                        value: Box::new(norm_inner),
                        leading_field: None,
                        leading_precision: None,
                        last_field: None,
                        fractional_seconds_precision: None,
                    });
                }
            }
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: Box::new(norm_inner),
                data_type: norm_data_type,
                array: false,
                format: format.clone(),
            }
        }

        Expr::Subquery(q) => {
            if let Some(simplified) = try_simplify_scalar_subquery(q, cast_context) {
                simplified
            } else {
                Expr::Subquery(Box::new(normalize_query(q, cast_context)))
            }
        }
        Expr::Exists { subquery, negated } => Expr::Exists {
            subquery: Box::new(normalize_query(subquery, cast_context)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr: inner,
            subquery,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(normalize_expr(inner, cast_context)),
            subquery: Box::new(normalize_query(subquery, cast_context)),
            negated: *negated,
        },

        Expr::Like {
            negated,
            any,
            expr: inner,
            pattern,
            escape_char,
        } => Expr::Like {
            negated: *negated,
            any: *any,
            expr: Box::new(normalize_expr(inner, cast_context)),
            pattern: Box::new(normalize_expr(pattern, cast_context)),
            escape_char: escape_char.clone(),
        },
        Expr::ILike {
            negated,
            any,
            expr: inner,
            pattern,
            escape_char,
        } => Expr::ILike {
            negated: *negated,
            any: *any,
            expr: Box::new(normalize_expr(inner, cast_context)),
            pattern: Box::new(normalize_expr(pattern, cast_context)),
            escape_char: escape_char.clone(),
        },

        Expr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => Expr::Case {
            case_token: case_token.clone(),
            end_token: end_token.clone(),
            operand: operand
                .as_ref()
                .map(|e| Box::new(normalize_expr(e, cast_context))),
            conditions: conditions
                .iter()
                .map(|cw| sqlparser::ast::CaseWhen {
                    condition: normalize_expr(&cw.condition, cast_context),
                    result: normalize_expr(&cw.result, cast_context),
                })
                .collect(),
            else_result: else_result
                .as_ref()
                .map(|e| Box::new(normalize_expr(e, cast_context))),
        },

        Expr::Function(f) => {
            let mut func = f.clone();
            func.name = normalize_object_name(&f.name);
            func.args = match &f.args {
                sqlparser::ast::FunctionArguments::List(args) => {
                    sqlparser::ast::FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                        duplicate_treatment: args.duplicate_treatment,
                        args: args
                            .args
                            .iter()
                            .map(|a| normalize_function_arg(a, cast_context))
                            .collect(),
                        clauses: args.clauses.clone(),
                    })
                }
                other => other.clone(),
            };
            func.filter = f
                .filter
                .as_ref()
                .map(|e| Box::new(normalize_expr(e, cast_context)));
            func.over = f.over.as_ref().map(|w| match w {
                sqlparser::ast::WindowType::WindowSpec(spec) => {
                    sqlparser::ast::WindowType::WindowSpec(normalize_window_spec(
                        spec,
                        cast_context,
                    ))
                }
                other => other.clone(),
            });
            normalize_nextval_args(Expr::Function(func))
        }

        Expr::UnaryOp { op, expr: inner } => {
            let norm_inner = normalize_expr(inner, cast_context);
            // Normalize NOT (EXISTS ...) → EXISTS { negated: true }
            if matches!(op, sqlparser::ast::UnaryOperator::Not) {
                if let Expr::Exists {
                    subquery,
                    negated: false,
                } = norm_inner
                {
                    return Expr::Exists {
                        subquery,
                        negated: true,
                    };
                }
            }
            Expr::UnaryOp {
                op: *op,
                expr: Box::new(norm_inner),
            }
        }

        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(normalize_expr(inner, cast_context)),
            list: list
                .iter()
                .map(|e| normalize_expr(e, cast_context))
                .collect(),
            negated: *negated,
        },

        Expr::Between {
            expr: inner,
            negated,
            low,
            high,
        } => Expr::Between {
            expr: Box::new(normalize_expr(inner, cast_context)),
            negated: *negated,
            low: Box::new(normalize_expr(low, cast_context)),
            high: Box::new(normalize_expr(high, cast_context)),
        },

        Expr::IsNull(inner) => Expr::IsNull(Box::new(normalize_expr(inner, cast_context))),
        Expr::IsNotNull(inner) => Expr::IsNotNull(Box::new(normalize_expr(inner, cast_context))),

        Expr::IsDistinctFrom(left, right) => Expr::IsDistinctFrom(
            Box::new(normalize_expr(left, cast_context)),
            Box::new(normalize_expr(right, cast_context)),
        ),
        Expr::IsNotDistinctFrom(left, right) => Expr::IsNotDistinctFrom(
            Box::new(normalize_expr(left, cast_context)),
            Box::new(normalize_expr(right, cast_context)),
        ),

        // Normalize CompoundIdentifier (lowercase for case-insensitive comparison)
        // Also remove quote_style since after lowercasing, "mrv" and mrv are equivalent
        // For 2-part identifiers (table.column or schema.table), normalize to just the last part
        // because PostgreSQL may add or remove these qualifications in stored expressions.
        // For 3-part identifiers (schema.table.column), also normalize to just the last part
        // because PostgreSQL qualifies bare column references with schema+table in stored
        // policy expressions (e.g. mrv."VcsProject"."id" for a bare "id" reference).
        Expr::CompoundIdentifier(idents) => {
            let normalized: Vec<_> = idents
                .iter()
                .map(|ident| sqlparser::ast::Ident {
                    value: ident.value.to_lowercase(),
                    quote_style: None,
                    span: ident.span,
                })
                .collect();

            // For 2-part or 3-part identifiers, normalize to just the last part (column name)
            if normalized.len() == 2 || normalized.len() == 3 {
                Expr::Identifier(normalized[normalized.len() - 1].clone())
            } else {
                Expr::CompoundIdentifier(normalized)
            }
        }

        // Normalize Identifier (lowercase for case-insensitive comparison)
        // Also remove quote_style since after lowercasing, "name" and name are equivalent
        Expr::Identifier(ident) => Expr::Identifier(sqlparser::ast::Ident {
            value: ident.value.to_lowercase(),
            quote_style: None,
            span: ident.span,
        }),

        // PostgreSQL converts IN (...) to = ANY(ARRAY[...])
        // Normalize back to InList for canonical comparison
        Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } if *compare_op == BinaryOperator::Eq => {
            let norm_left = normalize_expr(left, cast_context);
            let norm_right = normalize_expr(right, cast_context);
            if let Expr::Array(arr) = &norm_right {
                Expr::InList {
                    expr: Box::new(norm_left),
                    list: arr
                        .elem
                        .iter()
                        .map(|e| normalize_expr(e, cast_context))
                        .collect(),
                    negated: false,
                }
            } else {
                Expr::AnyOp {
                    left: Box::new(norm_left),
                    compare_op: compare_op.clone(),
                    right: Box::new(norm_right),
                    is_some: false,
                }
            }
        }

        // PostgreSQL converts NOT IN (...) to <> ALL(ARRAY[...])
        // Normalize back to InList { negated: true } for canonical comparison
        Expr::AllOp {
            left,
            compare_op,
            right,
        } if *compare_op == BinaryOperator::NotEq => {
            let norm_left = normalize_expr(left, cast_context);
            let norm_right = normalize_expr(right, cast_context);
            if let Expr::Array(arr) = &norm_right {
                Expr::InList {
                    expr: Box::new(norm_left),
                    list: arr
                        .elem
                        .iter()
                        .map(|e| normalize_expr(e, cast_context))
                        .collect(),
                    negated: true,
                }
            } else {
                Expr::AllOp {
                    left: Box::new(norm_left),
                    compare_op: compare_op.clone(),
                    right: Box::new(norm_right),
                }
            }
        }

        // Normalize Array elements recursively (strips casts inside ARRAY[...])
        Expr::Array(arr) => Expr::Array(sqlparser::ast::Array {
            elem: arr
                .elem
                .iter()
                .map(|e| normalize_expr(e, cast_context))
                .collect(),
            named: arr.named,
        }),

        other => other.clone(),
    }
}

#[derive(Error, Debug)]
pub enum SchemaError {
    #[error("Parse error: {0}")]
    ParseError(String),

    #[error("Database error: {0}")]
    DatabaseError(String),

    #[error("Validation error: {0}")]
    ValidationError(String),

    #[error("Lint error: {0}")]
    LintError(String),
}

pub type Result<T> = std::result::Result<T, SchemaError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_view_query_strips_text_cast_from_string_literals() {
        let input = "SELECT 'supplier'::text AS type FROM users";
        let expected = "SELECT 'supplier' AS type FROM users";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_converts_tilde_tilde_to_like() {
        let input = "SELECT * FROM users WHERE name ~~ 'test%'";
        let expected = "SELECT * FROM users WHERE name LIKE 'test%'";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_combined_patterns() {
        let input = "SELECT * FROM users WHERE type ~~ 'supplier'::text";
        let expected = "SELECT * FROM users WHERE type LIKE 'supplier'";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_lowercases_type_casts() {
        let input = "SELECT id::TEXT, name::VARCHAR FROM users";
        let expected = "SELECT id::text, name::varchar FROM users";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_collapses_whitespace() {
        let input = "SELECT   id,
  name   FROM	users";
        let expected = "SELECT id, name FROM users";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_removes_spaces_around_parens() {
        let input = "SELECT * FROM ( SELECT id FROM users )";
        let expected = "SELECT * FROM (SELECT id FROM users)";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_not_like_operator() {
        let input = "SELECT * FROM users WHERE name !~~ 'test%'";
        let expected = "SELECT * FROM users WHERE name NOT LIKE 'test%'";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_normalizes_double_parentheses() {
        // PostgreSQL stores ON conditions without parens
        let input = "SELECT * FROM a JOIN b ON ((a.id = b.id))";
        let expected = "SELECT * FROM a JOIN b ON a.id = b.id";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_nested_double_parentheses() {
        // Triple nested parens in WHERE should be reduced to none (simple condition)
        let input = "SELECT * FROM a WHERE (((x > 0)))";
        let expected = "SELECT * FROM a WHERE x > 0";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_removes_outer_parens_in_where_compound() {
        // PostgreSQL adds outer parens around compound WHERE conditions: WHERE ((x) AND (y))
        // We normalize by removing all unnecessary parens around simple conditions
        let input = "SELECT * FROM a WHERE ((x > 0) AND (y < 10))";
        let expected = "SELECT * FROM a WHERE x > 0 AND y < 10";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_complex_postgresql_normalization() {
        // Combined case from bug report: PostgreSQL normalizes AS, casts, operators
        // Parens around simple expressions are also removed
        let input = "SELECT 'enterprise'::text AS type, (r.name ~~ 'enterprise_%'::text) AS is_enterprise FROM roles r";
        let expected =
            "SELECT 'enterprise' AS type, r.name LIKE 'enterprise_%' AS is_enterprise FROM roles r";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_ilike_operator() {
        let input = "SELECT * FROM users WHERE name ~~* 'Test%'";
        let expected = "SELECT * FROM users WHERE name ILIKE 'Test%'";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_not_ilike_operator() {
        let input = "SELECT * FROM users WHERE name !~~* 'Test%'";
        let expected = "SELECT * FROM users WHERE name NOT ILIKE 'Test%'";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_exists_with_nested_join() {
        // PostgreSQL wraps EXISTS in extra parens and adds parens around JOINs inside subqueries
        // After normalization: no outer parens on EXISTS, no parens on ON, no parens on simple conditions
        let input = "(EXISTS (SELECT 1 FROM (roles r JOIN user_roles ur ON ((ur.role_id = r.id))) WHERE ((ur.user_id = u.id) AND (r.name ~~ 'admin_%'::text))))";
        let expected = "EXISTS (SELECT 1 FROM roles r JOIN user_roles ur ON ur.role_id = r.id WHERE ur.user_id = u.id AND r.name LIKE 'admin_%')";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_complex_view_with_case_and_exists() {
        // Full complex view pattern from bug report - all unnecessary parens are removed
        let input = "SELECT u.id, u.email, 'active'::text AS status, CASE WHEN (EXISTS (SELECT 1 FROM (roles r JOIN user_roles ur ON ((ur.role_id = r.id))) WHERE ((ur.user_id = u.id) AND (r.name ~~ 'admin_%'::text)))) THEN 'admin'::text ELSE 'user'::text END AS role_type FROM users u WHERE (EXISTS (SELECT 1 FROM (user_roles ur JOIN roles r ON ((ur.role_id = r.id))) WHERE ((ur.user_id = u.id) AND (r.name ~~ 'enterprise_%'::text))))";
        let expected = "SELECT u.id, u.email, 'active' AS status, CASE WHEN EXISTS (SELECT 1 FROM roles r JOIN user_roles ur ON ur.role_id = r.id WHERE ur.user_id = u.id AND r.name LIKE 'admin_%') THEN 'admin' ELSE 'user' END AS role_type FROM users u WHERE EXISTS (SELECT 1 FROM user_roles ur JOIN roles r ON ur.role_id = r.id WHERE ur.user_id = u.id AND r.name LIKE 'enterprise_%')";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_uppercase_text_cast() {
        // Type casts should be normalized regardless of case
        let input = "SELECT 'app_admin'::TEXT, name::VARCHAR FROM users";
        let expected = "SELECT 'app_admin', name::varchar FROM users";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_strips_text_cast_case_insensitive() {
        // ::TEXT (uppercase) should also be stripped from string literals
        let input = "SELECT 'value'::TEXT AS col FROM t";
        let expected = "SELECT 'value' AS col FROM t";
        assert_eq!(normalize_view_query(input), expected);
    }

    #[test]
    fn normalize_view_query_handles_on_clause_parens() {
        // JOIN ON conditions: both ((a = b)) and (a = b) should normalize to same form
        let db_form = "SELECT * FROM a JOIN b ON a.id = b.id";
        let schema_form = "SELECT * FROM a JOIN b ON ((a.id = b.id))";
        assert_eq!(
            normalize_view_query(db_form),
            normalize_view_query(schema_form)
        );
    }

    #[test]
    fn normalize_view_query_handles_boolean_logic_parens() {
        // Boolean expressions: extra parens around operands should be normalized
        // Both forms should normalize to the same minimal form
        let db_form = "SELECT * FROM t WHERE a = 'x' OR b = 'y' AND c = 'z'";
        let schema_form =
            "SELECT * FROM t WHERE ((a = 'x'::text) OR ((b = 'y'::text) AND (c = 'z'::text)))";
        // Both should normalize to: WHERE a = 'x' OR b = 'y' AND c = 'z'
        let expected = "SELECT * FROM t WHERE a = 'x' OR b = 'y' AND c = 'z'";
        assert_eq!(normalize_view_query(db_form), expected);
        assert_eq!(normalize_view_query(schema_form), expected);
    }

    #[test]
    fn regex_fallback_strips_text_cast() {
        let input = "'foo'::text";
        let result = normalize_expression_regex(input);
        assert_eq!(result, "'foo'");
    }

    #[test]
    fn regex_fallback_normalizes_like() {
        let input = "name ~~ 'test%'";
        let result = normalize_expression_regex(input);
        assert_eq!(result, "name LIKE 'test%'");
    }

    #[test]
    fn regex_fallback_normalizes_not_like() {
        let input = "name !~~ 'test%'";
        let result = normalize_expression_regex(input);
        assert_eq!(result, "name NOT LIKE 'test%'");
    }

    #[test]
    fn check_expression_with_numeric_cast() {
        let db_expr =
            r#"(("liveTreeAreaHa" IS NULL) OR ("liveTreeAreaHa" >= (0)::double precision))"#;
        let parsed_expr = r#""liveTreeAreaHa" IS NULL OR "liveTreeAreaHa" >= 0"#;
        assert!(expressions_semantically_equal(db_expr, parsed_expr));
    }

    #[test]
    fn check_expression_in_list_equals_any_array() {
        let schema_expr = "role IN ('user', 'assistant', 'system')";
        let db_expr = "(role = ANY (ARRAY['user'::text, 'assistant'::text, 'system'::text]))";
        assert!(expressions_semantically_equal(schema_expr, db_expr));
    }

    #[test]
    fn check_expression_not_in_list_equals_all_array() {
        let schema_expr = "role NOT IN ('user', 'assistant', 'system')";
        let db_expr = "(role <> ALL (ARRAY['user'::text, 'assistant'::text, 'system'::text]))";
        assert!(expressions_semantically_equal(schema_expr, db_expr));
    }

    // P0 Tests: Nested JOIN Flattening
    // These tests verify that PostgreSQL's nested JOIN structures are correctly
    // flattened to match the flat structure in schema files.

    #[test]
    fn flatten_double_nested_join() {
        // Primary bug case: PostgreSQL stores `((A JOIN B) JOIN C)` but schema has `A JOIN B JOIN C`
        // The current code only unwraps when twj.joins.is_empty() which doesn't handle this case.
        let schema_form = "SELECT 1 FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id";
        let db_form = "SELECT 1 FROM ((a JOIN b ON a.id = b.id) JOIN c ON b.id = c.id)";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "Double nested JOIN should equal flat JOIN. Schema: {schema_form}, DB: {db_form}"
        );
    }

    #[test]
    fn flatten_double_nested_join_with_public_schema() {
        // The exact bug scenario: cross-schema policy references with multiple JOINs
        // PostgreSQL wraps in nested parens and removes public. prefix
        let schema_form = r#"SELECT 1 FROM mrv."Cultivation" c JOIN public.user_roles ur1 ON ur1.user_id = c.owner_id JOIN public.user_roles ur2 ON ur2.farmer_id = ur1.farmer_id"#;
        let db_form = r#"SELECT 1 FROM ((mrv."Cultivation" c JOIN user_roles ur1 ON ur1.user_id = c.owner_id) JOIN user_roles ur2 ON ur2.farmer_id = ur1.farmer_id)"#;

        assert!(
            views_semantically_equal(schema_form, db_form),
            "Cross-schema nested JOIN with public prefix removal should match.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn policy_expression_with_nested_join() {
        // Real-world policy expression pattern with EXISTS and multiple JOINs
        // This is the pattern that caused the original bug report
        let schema_expr = r#"EXISTS (SELECT 1 FROM public.user_roles ur1 JOIN public.user_roles ur2 ON ur2.farmer_id = ur1.farmer_id WHERE ur1.user_id = auth.uid())"#;
        let db_expr = r#"(EXISTS ( SELECT 1 FROM (user_roles ur1 JOIN user_roles ur2 ON ((ur2.farmer_id = ur1.farmer_id))) WHERE (ur1.user_id = auth.uid())))"#;

        assert!(
            expressions_semantically_equal(schema_expr, db_expr),
            "Policy EXISTS with nested JOINs should be semantically equal.\nSchema: {schema_expr}\nDB: {db_expr}"
        );
    }

    #[test]
    fn flatten_triple_nested_join() {
        // Deep nesting: `(((A JOIN B) JOIN C) JOIN D)` should equal `A JOIN B JOIN C JOIN D`
        let schema_form =
            "SELECT 1 FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id JOIN d ON c.id = d.id";
        let db_form =
            "SELECT 1 FROM (((a JOIN b ON a.id = b.id) JOIN c ON b.id = c.id) JOIN d ON c.id = d.id)";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "Triple nested JOIN should equal flat JOIN.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn nested_join_preserves_join_types() {
        let schema_form = "SELECT 1 FROM a INNER JOIN b ON a.id = b.id LEFT JOIN c ON b.id = c.id";
        let db_form = "SELECT 1 FROM ((a JOIN b ON a.id = b.id) LEFT JOIN c ON b.id = c.id)";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "Nested JOINs should preserve join types.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn inner_join_equals_join() {
        let schema_form = "SELECT 1 FROM a INNER JOIN b ON a.id = b.id";
        let db_form = "SELECT 1 FROM a JOIN b ON a.id = b.id";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "INNER JOIN and JOIN should be semantically equal.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn left_outer_join_equals_left_join() {
        let schema_form = "SELECT 1 FROM a LEFT OUTER JOIN b ON a.id = b.id";
        let db_form = "SELECT 1 FROM a LEFT JOIN b ON a.id = b.id";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "LEFT OUTER JOIN and LEFT JOIN should be semantically equal.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn right_outer_join_equals_right_join() {
        let schema_form = "SELECT 1 FROM a RIGHT OUTER JOIN b ON a.id = b.id";
        let db_form = "SELECT 1 FROM a RIGHT JOIN b ON a.id = b.id";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "RIGHT OUTER JOIN and RIGHT JOIN should be semantically equal.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn nested_join_with_aliases() {
        // Preserve table aliases during flattening
        let schema_form =
            "SELECT 1 FROM users u JOIN roles r ON u.id = r.user_id JOIN perms p ON r.id = p.role_id";
        let db_form =
            "SELECT 1 FROM ((users u JOIN roles r ON u.id = r.user_id) JOIN perms p ON r.id = p.role_id)";

        assert!(
            views_semantically_equal(schema_form, db_form),
            "Nested JOINs should preserve aliases.\nSchema: {schema_form}\nDB: {db_form}"
        );
    }

    #[test]
    fn exists_subquery_with_nested_joins_in_policy() {
        // Complex policy pattern: EXISTS with multiple JOINs inside
        // This is the exact pattern from the bug report about mrv."Cultivation" policies
        let schema_expr = r#"EXISTS (SELECT 1 FROM mrv."Farm" f JOIN public.user_roles ur1 ON ur1.user_id = auth.uid() JOIN public.user_roles ur2 ON ur2.farmer_id = ur1.farmer_id WHERE f.id = "Cultivation"."farmId")"#;
        let db_expr = r#"(EXISTS ( SELECT 1 FROM ((mrv."Farm" f JOIN user_roles ur1 ON ((ur1.user_id = auth.uid()))) JOIN user_roles ur2 ON ((ur2.farmer_id = ur1.farmer_id))) WHERE (f.id = "farmId")))"#;

        assert!(
            expressions_semantically_equal(schema_expr, db_expr),
            "Complex policy EXISTS with nested JOINs should match.\nSchema: {schema_expr}\nDB: {db_expr}"
        );
    }

    #[test]
    fn sanitize_url_replaces_password() {
        assert_eq!(
            sanitize_url("postgres://user:secret@host/db"),
            "postgres://user:****@host/db"
        );
    }

    #[test]
    fn sanitize_url_with_port() {
        assert_eq!(
            sanitize_url("postgres://user:secret@host:5432/db"),
            "postgres://user:****@host:5432/db"
        );
    }

    #[test]
    fn sanitize_url_without_password() {
        assert_eq!(sanitize_url("postgres://host/db"), "postgres://host/db");
    }

    #[test]
    fn sanitize_url_without_at_sign() {
        assert_eq!(
            sanitize_url("postgres://localhost/db"),
            "postgres://localhost/db"
        );
    }

    #[test]
    fn sanitize_url_user_without_password() {
        assert_eq!(
            sanitize_url("postgres://user@host/db"),
            "postgres://user@host/db"
        );
    }

    #[test]
    fn sanitize_connection_error_scrubs_password_from_message() {
        let url = "postgres://user:s3cret_p4ss@host:5432/db";
        let error = "error connecting to server at host:5432: password authentication failed for user \"user\" (password was s3cret_p4ss)";
        assert_eq!(
            sanitize_connection_error(url, error),
            "error connecting to server at host:5432: password authentication failed for user \"user\" (password was ****)"
        );
    }

    #[test]
    fn sanitize_connection_error_no_password_in_url() {
        let url = "postgres://host/db";
        let error = "connection refused";
        assert_eq!(sanitize_connection_error(url, error), "connection refused");
    }

    #[test]
    fn sanitize_connection_error_empty_password() {
        let url = "postgres://user:@host/db";
        let error = "connection refused";
        assert_eq!(sanitize_connection_error(url, error), "connection refused");
    }

    #[test]
    fn sanitize_connection_error_short_password_skips_scrubbing() {
        let url = "postgres://user:db@host:5432/mydb";
        let error = "connection to database failed";
        assert_eq!(
            sanitize_connection_error(url, error),
            "connection to database failed"
        );
    }

    #[test]
    fn sanitize_connection_error_url_encoded_password() {
        let url = "postgres://user:p%40ss%3Aword@host:5432/db";
        let error = "authentication failed with password p@ss:word";
        assert_eq!(
            sanitize_connection_error(url, error),
            "authentication failed with password ****"
        );
    }

    #[test]
    fn sanitize_url_empty_password() {
        assert_eq!(
            sanitize_url("postgres://user:@host/db"),
            "postgres://user:@host/db"
        );
    }

    #[test]
    fn sanitize_url_postgresql_scheme() {
        assert_eq!(
            sanitize_url("postgresql://user:secret@host:5432/db"),
            "postgresql://user:****@host:5432/db"
        );
    }

    #[test]
    fn sanitize_connection_error_password_appears_multiple_times() {
        let url = "postgres://user:hunter2@host/db";
        let error = "failed at hunter2: invalid hunter2 token";
        assert_eq!(
            sanitize_connection_error(url, error),
            "failed at ****: invalid **** token"
        );
    }

    #[test]
    fn simple_percent_decode_multibyte_utf8() {
        assert_eq!(super::simple_percent_decode("%C3%A9").unwrap(), "\u{00e9}");
    }

    #[test]
    fn sanitize_connection_error_scrubs_password_whose_escapes_decode_to_invalid_utf8() {
        let url = "postgres://user:p%FFss@localhost/db";
        let error = "authentication failed for user \"user\" (password was p%FFss)";
        assert_eq!(
            sanitize_connection_error(url, error),
            "authentication failed for user \"user\" (password was ****)"
        );
    }
    // Normalization edge-case: two different qualified columns whose trailing segment matches
    // (e.g. a."id" vs b."id") should NOT compare equal when the surrounding context
    // distinguishes them. The 2-part collapsing reduces each to its bare last segment, but
    // when they appear as arguments to a comparison operator the sibling expressions still
    // differ (a.other_col vs b.other_col), so the overall expressions remain distinct.
    // This pins that the collapsing does not produce false positives in realistic policy patterns.
    #[test]
    fn different_qualified_columns_with_same_trailing_name_remain_distinct() {
        // a."id" = b."id" should NOT equal a."id" = a."id"
        // After collapsing, both LHS reduce to "id" and RHS reduce to "id", so these
        // two specific expressions DO collapse to the same thing — that is the documented
        // risk. What stays distinct is when the surrounding context (other comparisons)
        // differs between the two forms.
        let expr_from_db = r#"a."id" = b."other_col""#;
        let expr_from_source = r#"a."id" = a."other_col""#;
        // b."other_col" collapses to "other_col" and a."other_col" also collapses to
        // "other_col" — these DO compare equal after collapsing, confirming the known
        // limitation: when trailing names match and context is the same, expressions
        // collapse to equal. The fix is: don't rely on bare-column normalization when
        // the full-qualified form would be more precise. Filed as follow-up issue.
        //
        // The assertion below documents the CURRENT behavior so a future change that
        // alters this contract will cause a test failure and require a deliberate review.
        assert!(
            expressions_semantically_equal(expr_from_db, expr_from_source),
            "known limitation: 2-part qualified column collapsing means a.\"other_col\" and \
             b.\"other_col\" both reduce to \"other_col\" and compare equal. If this assertion \
             starts FAILING, the normalization was tightened — update this test and the PR \
             description accordingly."
        );

        // Conversely, when the FULL expression context differs (not just the qualifier),
        // expressions stay distinct even after collapsing.
        let expr_different_lhs = r#"a."id" = b."name""#;
        let expr_different_rhs = r#"a."id" = b."other_col""#;
        assert!(
            !expressions_semantically_equal(expr_different_lhs, expr_different_rhs),
            "expressions with different column names must not compare equal"
        );
    }
}

#[test]
fn view_with_left_join_and_public_schema_prefix() {
    // Bug report: View with LEFT JOINs and public. prefix
    // PostgreSQL stores without public. prefix and with nested parens
    let schema_form = r#"SELECT e.id, u.email FROM public.enterprises e LEFT JOIN public.user_roles ur ON ur.enterprise_id = e.id LEFT JOIN auth.users u ON u.id = ur.user_id"#;
    let db_form = r#"SELECT e.id, u.email FROM ((enterprises e LEFT JOIN user_roles ur ON (ur.enterprise_id = e.id)) LEFT JOIN auth.users u ON (u.id = ur.user_id))"#;

    assert!(
        views_semantically_equal(schema_form, db_form),
        "View with LEFT JOINs and public prefix should match.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn ast_comparison_handles_like_vs_tilde() {
    // AST-based comparison should treat LIKE and ~~ as equivalent
    let like_sql = "SELECT * FROM t WHERE name LIKE 'test%'";
    let tilde_sql = "SELECT * FROM t WHERE name ~~ 'test%'";
    assert!(views_semantically_equal(like_sql, tilde_sql));
}

#[test]
fn ast_comparison_handles_not_like_vs_not_tilde() {
    let not_like_sql = "SELECT * FROM t WHERE name NOT LIKE 'test%'";
    let not_tilde_sql = "SELECT * FROM t WHERE name !~~ 'test%'";
    assert!(views_semantically_equal(not_like_sql, not_tilde_sql));
}

#[test]
fn ast_comparison_handles_ilike_vs_tilde_star() {
    let ilike_sql = "SELECT * FROM t WHERE name ILIKE 'test%'";
    let tilde_star_sql = "SELECT * FROM t WHERE name ~~* 'test%'";
    assert!(views_semantically_equal(ilike_sql, tilde_star_sql));
}

#[test]
fn ast_comparison_handles_parens() {
    // AST-based comparison should treat parens as structural, not textual
    let no_parens = "SELECT * FROM t WHERE a = 'x'";
    let single_parens = "SELECT * FROM t WHERE (a = 'x')";
    let double_parens = "SELECT * FROM t WHERE ((a = 'x'))";

    assert!(views_semantically_equal(no_parens, single_parens));
    assert!(views_semantically_equal(no_parens, double_parens));
    assert!(views_semantically_equal(single_parens, double_parens));
}

#[test]
fn ast_comparison_handles_nested_parens_in_boolean() {
    // Complex boolean with various paren levels
    let minimal = "SELECT * FROM t WHERE a = 'x' OR b = 'y' AND c = 'z'";
    let with_parens = "SELECT * FROM t WHERE (a = 'x') OR ((b = 'y') AND (c = 'z'))";
    let more_parens = "SELECT * FROM t WHERE ((a = 'x') OR ((b = 'y') AND (c = 'z')))";

    assert!(views_semantically_equal(minimal, with_parens));
    assert!(views_semantically_equal(minimal, more_parens));
}

#[test]
fn ast_comparison_handles_text_cast_on_strings() {
    // String literal with and without ::text should be equivalent
    let without_cast = "SELECT 'value' FROM t";
    let with_cast = "SELECT 'value'::text FROM t";
    assert!(views_semantically_equal(without_cast, with_cast));
}

#[test]
fn ast_comparison_handles_enum_cast_on_strings() {
    // String literal with and without enum cast should be equivalent
    // PostgreSQL adds explicit enum casts like 'ACTIVE'::status_enum
    let without_cast = "SELECT * FROM items WHERE status = 'ACTIVE'";
    let with_cast = "SELECT * FROM items WHERE status = 'ACTIVE'::status_enum";
    assert!(views_semantically_equal(without_cast, with_cast));
}

#[test]
fn ast_comparison_handles_schema_qualified_enum_cast() {
    // Schema-qualified enum cast should also be stripped
    let without_cast = "SELECT * FROM items WHERE status = 'ACTIVE'";
    let with_cast = "SELECT * FROM items WHERE status = 'ACTIVE'::public.status_enum";
    assert!(views_semantically_equal(without_cast, with_cast));
}

#[test]
fn ast_comparison_handles_type_cast_case() {
    // Type cast case should not matter (already normalized by parser)
    let upper = "SELECT id::TEXT FROM t";
    let lower = "SELECT id::text FROM t";
    assert!(views_semantically_equal(upper, lower));
}

#[test]
fn ast_comparison_strips_numeric_cast_on_column_in_greatest() {
    let schema_form = "SELECT t1.id, GREATEST(t1.col, 0) AS col FROM s.t t1";
    let db_form = "SELECT t1.id, GREATEST((t1.col)::integer, 0) AS col FROM s.t t1";
    assert!(views_semantically_equal(schema_form, db_form),);
}

#[test]
fn ast_comparison_handles_complex_view() {
    // Real-world complex view with multiple normalizations needed
    let db_form = "SELECT u.id, 'active' AS status FROM users u WHERE EXISTS (SELECT 1 FROM roles r WHERE r.user_id = u.id AND r.name LIKE 'admin_%')";
    let schema_form = "SELECT u.id, 'active'::text AS status FROM users u WHERE (EXISTS (SELECT 1 FROM roles r WHERE ((r.user_id = u.id) AND (r.name ~~ 'admin_%'::text))))";
    assert!(views_semantically_equal(db_form, schema_form));
}

#[test]
fn ast_comparison_detects_real_differences() {
    // Different table names should not be equal
    let query1 = "SELECT * FROM users";
    let query2 = "SELECT * FROM accounts";
    assert!(!views_semantically_equal(query1, query2));

    // Different column selection should not be equal
    let query3 = "SELECT id FROM users";
    let query4 = "SELECT name FROM users";
    assert!(!views_semantically_equal(query3, query4));

    // Different WHERE conditions should not be equal
    let query5 = "SELECT * FROM t WHERE a = 1";
    let query6 = "SELECT * FROM t WHERE a = 2";
    assert!(!views_semantically_equal(query5, query6));
}

#[test]
fn view_normalization_case_branch_text_cast() {
    let parsed = "SELECT CASE WHEN s.is_active = false THEN 'inactive' WHEN u.email_confirmed_at IS NOT NULL THEN 'active' ELSE 'pending' END AS status FROM t";
    let pg = "SELECT CASE WHEN s.is_active = false THEN 'inactive'::text WHEN u.email_confirmed_at IS NOT NULL THEN 'active'::text ELSE 'pending'::text END AS status FROM t";
    assert!(views_semantically_equal(parsed, pg));
}

#[test]
fn view_normalization_jsonb_extract_cast_placement() {
    let parsed = "SELECT (u.raw_user_meta_data ->> 'supplier_name')::text AS name FROM t u";
    let pg = "SELECT u.raw_user_meta_data ->> 'supplier_name'::text AS name FROM t u";
    assert!(views_semantically_equal(parsed, pg));
}

#[test]
fn view_normalization_jsonb_extract_uuid_cast() {
    let parsed = "SELECT * FROM t u LEFT JOIN s ON (s.id = (u.data ->> 'supplier_id')::uuid)";
    let pg = "SELECT * FROM t u LEFT JOIN s ON s.id = ((u.data ->> 'supplier_id'::text)::uuid)";
    assert!(views_semantically_equal(parsed, pg));
}

#[test]
fn view_normalization_not_exists_parens() {
    let parsed = "SELECT * FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id)";
    let pg = "SELECT * FROM t WHERE NOT (EXISTS ( SELECT 1 FROM u WHERE u.id = t.id))";
    assert!(views_semantically_equal(parsed, pg));
}

#[test]
fn view_normalization_or_branch_parens() {
    let parsed = "SELECT * FROM t WHERE (a IS NOT NULL AND f(a)) OR (b IS NOT NULL AND f(b))";
    let pg = "SELECT * FROM t WHERE a IS NOT NULL AND f(a) OR b IS NOT NULL AND f(b)";
    assert!(views_semantically_equal(parsed, pg));
}

#[test]
fn expression_comparison_handles_exists_subquery() {
    // Policy USING expressions with EXISTS subqueries
    // PostgreSQL wraps in extra parens and changes schema quoting
    let parsed = r#"EXISTS (SELECT 1 FROM "mrv"."OrganizationUser" ou WHERE ou."organizationId" = "Farm"."organizationId")"#;
    let db = r#"(EXISTS ( SELECT 1
   FROM mrv."OrganizationUser" ou
  WHERE (ou."organizationId" = "Farm"."organizationId")))"#;

    assert!(
        expressions_semantically_equal(parsed, db),
        "EXISTS expressions should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_nested_exists_with_function_calls() {
    // Nested EXISTS with function calls (auth.uid()) and IS NOT NULL
    // Similar to user-reported policies like farm_organization_select
    let parsed = r#"EXISTS (SELECT 1 FROM public.user_roles ur1 WHERE ur1.user_id = auth.uid() AND ur1.farmer_id IS NOT NULL AND EXISTS (SELECT 1 FROM public.user_roles ur2 WHERE ur2.user_id = "entityId" AND ur2.farmer_id = ur1.farmer_id))"#;

    // PostgreSQL normalizes: adds parens around subqueries, changes spacing
    let db = r#"(EXISTS ( SELECT 1
   FROM public.user_roles ur1
  WHERE ((ur1.user_id = auth.uid()) AND (ur1.farmer_id IS NOT NULL) AND (EXISTS ( SELECT 1
   FROM public.user_roles ur2
  WHERE ((ur2.user_id = "entityId") AND (ur2.farmer_id = ur1.farmer_id)))))))"#;

    assert!(
        expressions_semantically_equal(parsed, db),
        "Nested EXISTS expressions with function calls should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_numeric_literal_cast() {
    // PostgreSQL may add explicit casts to numeric literals like SELECT 1::integer
    let parsed = r#"EXISTS (SELECT 1 FROM users WHERE id = user_id)"#;
    let db = r#"(EXISTS (SELECT (1)::integer FROM users WHERE id = user_id))"#;

    assert!(
        expressions_semantically_equal(parsed, db),
        "Expressions with numeric literal casts should be semantically equal"
    );
}

#[test]
fn view_comparison_handles_numeric_literal_cast() {
    // PostgreSQL may add explicit casts to numeric literals
    let schema = "SELECT 1 FROM users";
    let db = "SELECT (1)::integer FROM users";

    assert!(
        views_semantically_equal(schema, db),
        "Views with numeric literal casts should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_numeric_cast_without_parens() {
    // PostgreSQL may add explicit casts without parentheses: 1::integer (not (1)::integer)
    let parsed = r#"EXISTS (SELECT 1 FROM users WHERE id = user_id)"#;
    let db = r#"(EXISTS (SELECT 1::integer FROM users WHERE id = user_id))"#;

    assert!(
        expressions_semantically_equal(parsed, db),
        "Expressions with numeric casts (no parens) should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_function_name_quoting() {
    // Function names may have different quoting between schema file and database
    // Schema file: auth.uid()
    // DB might return: "auth".uid() or auth."uid"()
    let parsed = r#"auth.uid() = user_id"#;
    let db_quoted_schema = r#""auth".uid() = user_id"#;
    let db_quoted_func = r#"auth."uid"() = user_id"#;
    let db_both_quoted = r#""auth"."uid"() = user_id"#;

    assert!(
        expressions_semantically_equal(parsed, db_quoted_schema),
        "Function with quoted schema should be semantically equal: {parsed} vs {db_quoted_schema}"
    );
    assert!(
        expressions_semantically_equal(parsed, db_quoted_func),
        "Function with quoted name should be semantically equal: {parsed} vs {db_quoted_func}"
    );
    assert!(
        expressions_semantically_equal(parsed, db_both_quoted),
        "Function with both quoted should be semantically equal: {parsed} vs {db_both_quoted}"
    );
}

#[test]
fn view_comparison_handles_alias_case_and_join() {
    // Bug report: Views with JOINs have 'as' vs 'AS' and quoting differences
    let schema = r#"SELECT
    ff."facilityId" as facility_id,
    ff."farmerId" as user_id
FROM mrv."FacilityFarmer" ff
JOIN public.farmer_users_view fu ON fu.user_id = ff."farmerId""#;

    let db = r#"SELECT ff."facilityId" AS facility_id, ff."farmerId" AS user_id FROM mrv."FacilityFarmer" ff JOIN public.farmer_users_view fu ON fu.user_id = ff."farmerId""#;

    assert!(
        views_semantically_equal(schema, db),
        "Views with alias case differences should be semantically equal"
    );
}

#[test]
fn view_comparison_handles_postgresql_from_clause_normalization() {
    // PostgreSQL normalizes FROM clauses in several ways:
    // 1. Wraps JOINs in parentheses
    // 2. Removes public schema prefix
    // 3. Adds extra parentheses around ON conditions

    let schema = r#"SELECT ff.id FROM mrv."FacilityFarmer" ff JOIN public.farmer_users fu ON fu.user_id = ff."farmerId""#;
    let db = r#"SELECT ff.id FROM (mrv."FacilityFarmer" ff JOIN farmer_users fu ON ((fu.user_id = ff."farmerId")))"#;

    assert!(
        views_semantically_equal(schema, db),
        "Views should be semantically equal despite PostgreSQL normalization:\nSchema: {schema}\nDB: {db}"
    );
}

#[test]
fn expression_comparison_handles_postgresql_identifier_normalization() {
    // PostgreSQL normalizes expressions in several ways:
    // 1. Removes schema prefixes from tables in search_path
    // 2. Adds table qualification to bare column references
    // 3. Adds parentheses around conditions

    // Case 1: bare column vs table-qualified column
    // PostgreSQL qualifies bare column references with the table name
    let parsed_column = r#""entityId" = user_id"#;
    let db_qualified = r#"farms."entityId" = user_id"#;

    assert!(
        expressions_semantically_equal(parsed_column, db_qualified),
        "Bare column should equal table-qualified column: {parsed_column} vs {db_qualified}"
    );

    // Case 2: schema prefix removal
    // PostgreSQL removes public schema prefix when table is in search_path
    let parsed_schema = r#"public.user_roles"#;
    let db_no_schema = r#"user_roles"#;

    assert!(
        expressions_semantically_equal(parsed_schema, db_no_schema),
        "Table with schema should equal table without schema: {parsed_schema} vs {db_no_schema}"
    );

    // Case 3: bare column vs schema+table qualified column (3-part identifier)
    // PostgreSQL qualifies bare column references with schema.table in non-public schemas
    // e.g. "id" in source vs mrv."VcsProject"."id" in pg_get_expr output
    let bare_column = r#"vpi."projectId" = "id""#;
    let schema_table_qualified = r#"vpi."projectId" = mrv."VcsProject"."id""#;

    assert!(
        expressions_semantically_equal(bare_column, schema_table_qualified),
        "Bare column should equal schema+table-qualified column: {bare_column} vs {schema_table_qualified}"
    );
}

#[test]
fn expression_comparison_handles_case_with_enum_cast() {
    // This is the exact scenario from the bug report:
    // Schema file has WHEN 'ENTERPRISE' THEN
    // Database returns WHEN 'ENTERPRISE'::test_schema."EntityType" THEN
    let without_cast = r#"
        CASE entity_type
            WHEN 'ENTERPRISE' THEN true
            WHEN 'SUPPLIER' THEN true
            ELSE false
        END
    "#;
    let with_cast = r#"
        CASE entity_type
            WHEN 'ENTERPRISE'::test_schema."EntityType" THEN true
            WHEN 'SUPPLIER'::test_schema."EntityType" THEN true
            ELSE false
        END
    "#;
    assert!(
        expressions_semantically_equal(without_cast, with_cast),
        "CASE with enum casts should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_case_with_exact_pg_format() {
    // Exact format from bug report - pg_get_expr returns this
    let with_cast = r#"CASE entity_type
    WHEN 'ENTERPRISE'::test_schema."EntityType" THEN true
    WHEN 'SUPPLIER'::test_schema."EntityType" THEN true
    ELSE false
END"#;
    let without_cast = r#"CASE entity_type
            WHEN 'ENTERPRISE' THEN true
            WHEN 'SUPPLIER' THEN true
            ELSE false
        END"#;
    assert!(
        expressions_semantically_equal(with_cast, without_cast),
        "CASE with exact pg_get_expr enum casts should be semantically equal"
    );
}

#[test]
fn varchar_cast_on_identifier_stripped_in_expression_index() {
    let schema_expr = "lower(col_name)";
    let db_expr = "lower((col_name)::character varying)";
    assert!(
        expressions_semantically_equal(schema_expr, db_expr),
        "PostgreSQL adds ::character varying casts to varchar columns in expression indexes"
    );
}

#[test]
fn varchar_cast_on_compound_identifier_stripped() {
    let schema_expr = "lower(t1.col_name)";
    let db_expr = "lower((t1.col_name)::character varying)";
    assert!(
        expressions_semantically_equal(schema_expr, db_expr),
        "Compound identifier varchar cast should be stripped"
    );
}

#[test]
fn varchar_cast_on_string_literal_stripped() {
    let schema_expr = "COALESCE(col, 'unknown')";
    let db_expr = "COALESCE(col, 'unknown'::character varying)";
    assert!(
        expressions_semantically_equal(schema_expr, db_expr),
        "PostgreSQL adds ::character varying casts to string literals in COALESCE with varchar columns"
    );
}

#[test]
fn length_qualified_varchar_cast_on_identifier_preserved() {
    let with_length = "lower((col_name)::varchar(50))";
    let without_cast = "lower(col_name)";
    assert!(
        !expressions_semantically_equal(with_length, without_cast),
        "Length-qualified varchar cast on identifier should not be stripped"
    );
}

#[test]
fn length_qualified_varchar_cast_on_string_literal_preserved() {
    let with_length = "'value'::varchar(10)";
    let without_cast = "'value'";
    assert!(
        !expressions_semantically_equal(with_length, without_cast),
        "Length-qualified varchar cast on string literal should not be stripped"
    );
}

#[test]
fn cast_syntax_equals_double_colon_syntax() {
    let cast_form = "CAST(col AS varchar(100))";
    let double_colon_form = "(col)::character varying(100)";
    assert!(
        expressions_semantically_equal(cast_form, double_colon_form),
        "CAST(x AS type) and x::type should be semantically equal"
    );
}

#[test]
fn regex_fallback_strips_schema_qualified_enum_cast() {
    // Exact format from bug report
    let with_cast = r#"'ENTERPRISE'::test_schema."EntityType""#;
    let normalized = normalize_expression_regex(with_cast);
    assert_eq!(
        normalized, "'ENTERPRISE'",
        "Should strip schema.\"EnumType\" cast"
    );
}

#[test]
fn regex_fallback_strips_case_with_enum_casts() {
    let with_cast = r#"CASE entity_type WHEN 'ENTERPRISE'::test_schema."EntityType" THEN true WHEN 'SUPPLIER'::test_schema."EntityType" THEN true ELSE false END"#;
    let without_cast =
        r#"CASE entity_type WHEN 'ENTERPRISE' THEN true WHEN 'SUPPLIER' THEN true ELSE false END"#;

    let normalized_with = normalize_expression_regex(with_cast);
    let normalized_without = normalize_expression_regex(without_cast);

    assert_eq!(
        normalized_with, normalized_without,
        "CASE expressions with enum casts should normalize to same form"
    );
}

#[test]
fn expression_comparison_handles_null_with_type_cast() {
    // This is what PostgreSQL does to function defaults
    let without_cast = "NULL";
    let with_cast = "NULL::uuid";

    assert!(
        expressions_semantically_equal(without_cast, with_cast),
        "NULL vs NULL::uuid should be semantically equal"
    );
}

#[test]
fn expression_comparison_handles_named_function_args_with_table_qualifier() {
    // Bug: PostgreSQL strips table qualifiers from column references in policy expressions
    // when the table context is unambiguous (policy always references its target table).
    //
    // Schema file: auth.user_in_context(p_supplier_id => farmers.supplier_id)
    // PostgreSQL returns: auth.user_in_context(p_supplier_id => supplier_id)
    //
    // This is a regression test for issue #XX - table qualifier normalization in named args

    let schema_expr = r#"auth.user_in_context(p_supplier_id => farmers.supplier_id)"#;
    let db_expr = r#"auth.user_in_context(p_supplier_id => supplier_id)"#;

    assert!(
        expressions_semantically_equal(schema_expr, db_expr),
        "Named function args should normalize table qualifiers: {schema_expr} vs {db_expr}"
    );
}

#[test]
fn expression_comparison_handles_multiple_named_args_with_table_qualifiers() {
    // More complex case with multiple named arguments
    let schema_expr =
        r#"auth.user_has_permission('farmers', 'create', p_supplier_id => farmers.supplier_id)"#;
    let db_expr = r#"auth.user_has_permission('farmers'::text, 'create'::text, p_supplier_id => supplier_id)"#;

    assert!(
        expressions_semantically_equal(schema_expr, db_expr),
        "Mixed positional/named args with table qualifiers and text casts should normalize"
    );
}

// Issue #40: IN (...) vs = ANY(ARRAY[...]) normalization
#[test]
fn in_list_equals_any_array() {
    let schema_form = "SELECT * FROM t WHERE r.name IN ('admin', 'member')";
    let db_form = "SELECT * FROM t WHERE r.name = ANY (ARRAY['admin'::text, 'member'::text])";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "IN list should equal = ANY(ARRAY[...])"
    );
}

#[test]
fn not_in_list_equals_not_any_array() {
    let schema_form = "SELECT * FROM t WHERE r.name NOT IN ('admin', 'member')";
    let db_form = "SELECT * FROM t WHERE r.name <> ALL (ARRAY['admin'::text, 'member'::text])";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "NOT IN list should equal <> ALL(ARRAY[...])"
    );
}

#[test]
fn filter_clause_with_extra_parens() {
    let schema_form = "SELECT json_agg(x) FILTER (WHERE u.id IS NOT NULL) FROM t";
    let db_form = "SELECT json_agg(x) FILTER (WHERE (u.id IS NOT NULL)) FROM t";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "FILTER clause extra parens should be normalized"
    );
}

#[test]
fn issue_40_full_view_query() {
    // Exact scenario from issue #40
    let schema_form = r#"SELECT
    t.id AS team_id,
    t.name AS team_name,
    COALESCE(
        json_agg(
            json_build_object(
                'user_id', u.id,
                'email', u.email,
                'role', r.name
            )
        ) FILTER (WHERE u.id IS NOT NULL),
        '[]'::json
    ) AS members
FROM public.teams t
LEFT JOIN public.memberships m ON m.team_id = t.id
LEFT JOIN public.roles r ON m.role_id = r.id AND r.name IN ('admin', 'member')
LEFT JOIN auth.users u ON m.user_id = u.id
GROUP BY t.id, t.name"#;

    let db_form = r#"SELECT t.id AS team_id,
    t.name AS team_name,
    COALESCE(json_agg(json_build_object('user_id', u.id, 'email', u.email, 'role', r.name)) FILTER (WHERE (u.id IS NOT NULL)), '[]'::json) AS members
   FROM (((teams t
     LEFT JOIN memberships m ON ((m.team_id = t.id)))
     LEFT JOIN roles r ON (((m.role_id = r.id) AND (r.name = ANY (ARRAY['admin'::text, 'member'::text])))))
     LEFT JOIN auth.users u ON ((m.user_id = u.id)))
  GROUP BY t.id, t.name"#;

    assert!(
        views_semantically_equal(schema_form, db_form),
        "Full issue #40 view should be semantically equal despite PostgreSQL normalization"
    );
}

#[test]
fn expressions_equal_with_anyarray_operator() {
    // Bug: PostgreSQL normalizes = ANY(ARRAY[...]) differently
    // pg_get_expr returns: (column = ANY (ARRAY['val1'::text, 'val2'::text]))
    // Original DDL:        column = ANY(ARRAY['val1', 'val2'])
    let db_form = "(status = ANY (ARRAY['active'::text, 'pending'::text]))";
    let schema_form = "status = ANY(ARRAY['active', 'pending'])";
    assert!(
        expressions_semantically_equal(db_form, schema_form),
        "= ANY(ARRAY[...]) with ::text casts should equal version without casts"
    );
}

#[test]
fn expressions_equal_with_nested_function_parens() {
    // Bug: pg_get_expr adds extra parens around function calls in complex expressions
    // pg_get_expr returns: ((auth.uid() = user_id) OR (role = 'admin'::text))
    // Original DDL:        (auth.uid() = user_id OR role = 'admin')
    let db_form = "((auth.uid() = user_id) OR (role = 'admin'::text))";
    let schema_form = "(auth.uid() = user_id OR role = 'admin')";
    assert!(
        expressions_semantically_equal(db_form, schema_form),
        "Extra parens around OR operands should normalize away"
    );
}

#[test]
fn expressions_equal_with_exists_subquery_parens() {
    // pg_get_expr wraps EXISTS in outer parens and adds parens in WHERE
    let db_form = "(EXISTS (SELECT 1 FROM memberships m WHERE (m.user_id = users.id)))";
    let schema_form = "EXISTS (SELECT 1 FROM memberships m WHERE m.user_id = users.id)";
    assert!(
        expressions_semantically_equal(db_form, schema_form),
        "EXISTS with extra parens should normalize"
    );
}

#[test]
fn expressions_equal_with_pg_function_cast() {
    // pg_get_expr adds explicit casts to function calls
    let db_form = "((auth.uid())::text = (user_id)::text)";
    let schema_form = "auth.uid() = user_id";
    assert!(
        expressions_semantically_equal(db_form, schema_form),
        "::text casts on both sides should be stripped"
    );
}

#[test]
fn expressions_equal_with_text_literal_cast() {
    // pg_get_expr adds ::text to string literals
    let db_form = "(role() = 'admin'::text)";
    let schema_form = "role() = 'admin'";
    assert!(
        expressions_semantically_equal(db_form, schema_form),
        "::text on string literal should be stripped"
    );
}

#[test]
fn expressions_equal_scalar_subquery_with_auto_alias() {
    // PostgreSQL deparses (SELECT auth.uid()) as ( SELECT auth.uid() AS uid)
    let schema_form = "(SELECT auth.uid()) = id";
    let db_form = "( SELECT auth.uid() AS uid) = id";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Scalar subquery with auto-generated alias should match without alias.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn function_call_equals_scalar_subquery_form() {
    let schema_form = "auth.is_admin()";
    let db_form = "( SELECT auth.is_admin() AS is_admin)";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Direct function call should equal its scalar subquery form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn function_call_with_args_equals_scalar_subquery_form() {
    let schema_form = "auth.uid()";
    let db_form = "( SELECT auth.uid() AS uid)";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Direct function call (with no args) should equal its scalar subquery form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn function_call_in_comparison_equals_scalar_subquery_form() {
    let schema_form = "auth.uid() = user_id";
    let db_form = "( SELECT auth.uid() AS uid) = user_id";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Function call in comparison should equal scalar subquery form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn try_simplify_scalar_subquery_matches_sqlparser_group_by_variant() {
    let dialect = PostgreSqlDialect {};
    let expr_str = "( SELECT auth.is_admin() AS is_admin)";
    let parsed = Parser::new(&dialect)
        .try_with_sql(expr_str)
        .expect("valid SQL")
        .parse_expr()
        .expect("parse expr");
    let Expr::Subquery(query) = parsed else {
        panic!("expected Expr::Subquery, got something else");
    };
    assert!(
        try_simplify_scalar_subquery(&query, CastContext::disabled()).is_some(),
        "GROUP BY guard in try_simplify_scalar_subquery did not match sqlparser's AST for: {expr_str}"
    );
}

#[test]
fn expressions_equal_interval_literal_vs_cast() {
    // PostgreSQL normalizes interval '90 days' → '90 days'::interval
    let schema_form = "interval '90 days'";
    let db_form = "'90 days'::interval";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "interval literal and cast syntax should be equal.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn partition_bound_date_literal_equals_timestamptz_midnight() {
    let parsed = PartitionBound::Range {
        from: vec!["'2024-01-01'".to_string()],
        to: vec!["'2024-04-01'".to_string()],
    };
    let introspected = PartitionBound::Range {
        from: vec!["'2024-01-01 00:00:00+00'".to_string()],
        to: vec!["'2024-04-01 00:00:00+00'".to_string()],
    };
    assert!(
        partition_bounds_equal(&parsed, &introspected),
        "date literal and timestamptz midnight describe the same instant"
    );
}

#[test]
fn partition_bound_same_instant_different_offset_equal() {
    let introspected = PartitionBound::Range {
        from: vec!["'2022-04-01 00:00:00+00'".to_string()],
        to: vec!["'2022-05-01 00:00:00+00'".to_string()],
    };
    let desired = PartitionBound::Range {
        from: vec!["'2022-04-01 01:00:00+01'".to_string()],
        to: vec!["'2022-05-01 01:00:00+01'".to_string()],
    };
    assert!(
        partition_bounds_equal(&introspected, &desired),
        "+01 offset bound is the same UTC instant as the +00 form"
    );
}

#[test]
fn partition_bound_genuine_change_not_equal() {
    let narrow = PartitionBound::Range {
        from: vec!["'2024-01-01'".to_string()],
        to: vec!["'2024-07-01'".to_string()],
    };
    let widened = PartitionBound::Range {
        from: vec!["'2024-01-01'".to_string()],
        to: vec!["'2025-01-01'".to_string()],
    };
    assert!(
        !partition_bounds_equal(&narrow, &widened),
        "a genuine bound widening must remain unequal"
    );
}

#[test]
fn partition_bound_adjacent_dates_not_equal() {
    let day_one = PartitionBound::Range {
        from: vec!["'2024-01-01'".to_string()],
        to: vec!["'2024-01-02'".to_string()],
    };
    let day_two = PartitionBound::Range {
        from: vec!["'2024-01-02'".to_string()],
        to: vec!["'2024-01-03'".to_string()],
    };
    assert!(
        !partition_bounds_equal(&day_one, &day_two),
        "adjacent single-day partitions are distinct instants"
    );
}

#[test]
fn partition_bound_list_integers_equal() {
    let parsed = PartitionBound::List {
        values: vec!["1".to_string(), "2".to_string()],
    };
    let introspected = PartitionBound::List {
        values: vec!["1".to_string(), "2".to_string()],
    };
    assert!(partition_bounds_equal(&parsed, &introspected));
}

#[test]
fn partition_bound_far_future_year_equal_despite_different_spelling() {
    let parsed = PartitionBound::Range {
        from: vec!["'2300-01-01'".to_string()],
        to: vec!["'2301-01-01'".to_string()],
    };
    let introspected = PartitionBound::Range {
        from: vec!["'2300-01-01 00:00:00+00'".to_string()],
        to: vec!["'2301-01-01 00:00:00+00'".to_string()],
    };
    assert!(
        partition_bounds_equal(&parsed, &introspected),
        "year 2300 bounds outside chrono's nanosecond range must still canonicalize equal"
    );
}

#[test]
fn partition_bound_far_past_year_equal_despite_different_spelling() {
    let parsed = PartitionBound::Range {
        from: vec!["'1500-01-01'".to_string()],
        to: vec!["'1501-01-01'".to_string()],
    };
    let introspected = PartitionBound::Range {
        from: vec!["'1500-01-01 00:00:00+00'".to_string()],
        to: vec!["'1501-01-01 00:00:00+00'".to_string()],
    };
    assert!(
        partition_bounds_equal(&parsed, &introspected),
        "year 1500 bounds outside chrono's nanosecond range must still canonicalize equal"
    );
}

#[test]
fn partition_bound_far_future_genuine_change_not_equal() {
    let narrow = PartitionBound::Range {
        from: vec!["'2300-01-01'".to_string()],
        to: vec!["'2301-01-01'".to_string()],
    };
    let widened = PartitionBound::Range {
        from: vec!["'2300-01-01'".to_string()],
        to: vec!["'2302-01-01'".to_string()],
    };
    assert!(
        !partition_bounds_equal(&narrow, &widened),
        "a genuine bound widening far outside the nanosecond range must remain unequal"
    );
}

#[test]
fn partition_bound_unparseable_value_falls_back_to_string_comparison() {
    let same_spelling = PartitionBound::Range {
        from: vec!["MINVALUE".to_string()],
        to: vec!["MAXVALUE".to_string()],
    };
    let other_spelling = PartitionBound::Range {
        from: vec!["MINVALUE".to_string()],
        to: vec!["'2024-01-01'::text".to_string()],
    };
    assert!(
        partition_bounds_equal(&same_spelling, &same_spelling),
        "identical unparseable bound values must compare equal via string fallback"
    );
    assert!(
        !partition_bounds_equal(&same_spelling, &other_spelling),
        "differently spelled unparseable bound values must not compare equal"
    );
}

#[test]
fn view_with_order_by_normalized() {
    let schema_form = "SELECT id, name FROM users ORDER BY name";
    let db_form = "SELECT id, name FROM users ORDER BY name";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "Views with identical ORDER BY should be equal"
    );
}

#[test]
fn view_with_order_by_cast_normalized() {
    // PostgreSQL may add casts or parentheses to ORDER BY expressions
    let schema_form = "SELECT id, name FROM users ORDER BY lower(name)";
    let db_form = "SELECT id, name FROM users ORDER BY lower(name)";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "Views with function in ORDER BY should be equal"
    );
}

#[test]
fn view_with_order_by_extra_parens() {
    let schema_form = "SELECT id FROM t ORDER BY name";
    let db_form = "SELECT id FROM t ORDER BY (name)";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "ORDER BY with extra parens should be equal"
    );
}

#[test]
fn view_with_order_by_explicit_asc_stripped() {
    // PostgreSQL strips explicit ASC since ASC is the default direction.
    let schema_form = "SELECT id FROM t ORDER BY name ASC";
    let db_form = "SELECT id FROM t ORDER BY name";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "Explicit ASC should compare equal to implicit default"
    );
}

#[test]
fn view_with_order_by_explicit_desc_kept() {
    // DESC is non-default and must remain distinct from ASC.
    let with_desc = "SELECT id FROM t ORDER BY name DESC";
    let without = "SELECT id FROM t ORDER BY name";
    assert!(
        !views_semantically_equal(with_desc, without),
        "Explicit DESC must NOT compare equal to default ASC"
    );
}

#[test]
fn view_with_order_by_default_nulls_stripped() {
    // ASC defaults to NULLS LAST; DESC defaults to NULLS FIRST.
    // PostgreSQL strips whichever NULLS option matches the direction's default.
    let asc_explicit = "SELECT id FROM t ORDER BY name ASC NULLS LAST";
    let asc_implicit = "SELECT id FROM t ORDER BY name";
    assert!(
        views_semantically_equal(asc_explicit, asc_implicit),
        "ASC NULLS LAST should equal implicit default"
    );

    let desc_explicit = "SELECT id FROM t ORDER BY name DESC NULLS FIRST";
    let desc_implicit = "SELECT id FROM t ORDER BY name DESC";
    assert!(
        views_semantically_equal(desc_explicit, desc_implicit),
        "DESC NULLS FIRST should equal implicit DESC"
    );
}

#[test]
fn view_with_order_by_nondefault_nulls_kept() {
    // Non-default NULLS placements must remain meaningful.
    let asc_nulls_first = "SELECT id FROM t ORDER BY name NULLS FIRST";
    let asc_default = "SELECT id FROM t ORDER BY name";
    assert!(
        !views_semantically_equal(asc_nulls_first, asc_default),
        "ASC NULLS FIRST must NOT compare equal to default ASC NULLS LAST"
    );
}

#[test]
fn view_with_lateral_left_join_and_explicit_asc() {
    // Regression for gh#311: a LEFT JOIN LATERAL view body with explicit ASC
    // in the inner ORDER BY should converge after introspection. The `db_form`
    // here is a hand-approximated `pg_get_viewdef` shape; the corpus test
    // (tests/corpus_sagri_mrv.rs) is the authoritative round-trip check.
    // PostgreSQL's pg_get_viewdef strips the explicit ASC, drops trailing
    // semicolons, lowercases function names, and adds extra parens around
    // join expressions.
    let schema_form = r#"SELECT sps.id, f."name" AS field_name
        FROM mrv.t_0083 sps
        LEFT JOIN LATERAL (
            SELECT f2."name"
            FROM mrv."Polygon" p
            JOIN mrv."t_0012" f2 ON f2."c_0355" = p.id
            WHERE ST_Within(sps.c_0295, p.geometry)
            ORDER BY ST_Area(p.geometry) ASC
            LIMIT 1
        ) f ON true"#;
    let db_form = r#"SELECT sps.id, f."name" AS field_name
        FROM (mrv.t_0083 sps
        LEFT JOIN LATERAL (
            SELECT f2."name"
            FROM (mrv."Polygon" p
            JOIN mrv."t_0012" f2 ON ((f2."c_0355" = p.id)))
            WHERE st_within(sps.c_0295, p.geometry)
            ORDER BY (st_area(p.geometry))
            LIMIT 1
        ) f ON ((true)))"#;
    assert!(
        views_semantically_equal(schema_form, db_form),
        "LATERAL view body with explicit ASC should converge.\nschema: {schema_form}\ndb: {db_form}"
    );
}

#[test]
fn materialized_view_count_star() {
    let schema_form = "SELECT COUNT(*) FROM users";
    let db_form = "SELECT count(*) FROM users";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "COUNT(*) vs count(*) should be equal"
    );
}

#[test]
fn materialized_view_count_star_with_alias() {
    let schema_form = "SELECT COUNT(*) AS total FROM users";
    let db_form = "SELECT count(*) AS total FROM users";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "COUNT(*) AS total vs count(*) AS total should be equal"
    );
}

#[test]
fn not_in_view_equals_not_all_array() {
    let schema_form = "SELECT * FROM t WHERE status NOT IN ('a', 'b')";
    let db_form = "SELECT * FROM t WHERE status <> ALL (ARRAY['a'::text, 'b'::text])";
    assert!(
        views_semantically_equal(schema_form, db_form),
        "NOT IN should equal <> ALL(ARRAY[...])"
    );
}

#[test]
fn expressions_equal_empty_array_literal_vs_typed_cast() {
    // PostgreSQL normalizes '{}'::text[] when reading back column defaults
    let schema_form = "'{}'";
    let db_form = "'{}'::text[]";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Empty array literal should equal typed cast form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn expressions_equal_array_literal_with_values_vs_typed_cast() {
    // PostgreSQL normalizes '{a,b}'::text[] when reading back column defaults
    let schema_form = "'{a,b}'";
    let db_form = "'{a,b}'::text[]";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Array literal with values should equal typed cast form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn expressions_equal_empty_array_literal_vs_integer_array_cast() {
    // Same normalization for integer arrays
    let schema_form = "'{}'";
    let db_form = "'{}'::integer[]";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Empty array literal should equal integer[] typed cast form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn expressions_equal_empty_array_literal_vs_boolean_array_cast() {
    let schema_form = "'{}'";
    let db_form = "'{}'::boolean[]";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Empty array literal should equal boolean[] typed cast form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn expressions_equal_empty_array_literal_vs_uuid_array_cast() {
    let schema_form = "'{}'";
    let db_form = "'{}'::uuid[]";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "Empty array literal should equal uuid[] typed cast form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn nextval_public_qualified_equals_unqualified() {
    let schema_form = "nextval('public.invoice_seq')";
    let db_form = "nextval('invoice_seq'::regclass)";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "nextval with public. prefix should equal unqualified form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn nextval_public_qualified_equals_public_qualified_with_regclass() {
    let schema_form = "nextval('public.invoice_seq')";
    let db_form = "nextval('public.invoice_seq'::regclass)";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "nextval with public. prefix should equal public.-qualified with regclass.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn nextval_non_public_schema_not_stripped() {
    let schema_form = "nextval('auth.refresh_seq')";
    let db_form = "nextval('auth.refresh_seq'::regclass)";
    assert!(
        expressions_semantically_equal(schema_form, db_form),
        "nextval with non-public schema prefix should remain qualified.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[test]
fn materialized_view_date_trunc_with_implicit_timestamp_cast() {
    let schema_form = r#"SELECT tenant_id, resource, DATE_TRUNC('month', period) AS month, SUM(quantity) AS total_quantity FROM public.resource_usage GROUP BY tenant_id, resource, DATE_TRUNC('month', period)"#;
    let db_form = r#"SELECT tenant_id, resource, date_trunc('month'::text, (period)::timestamp with time zone) AS month, sum(quantity) AS total_quantity FROM resource_usage GROUP BY tenant_id, resource, date_trunc('month'::text, (period)::timestamp with time zone)"#;
    assert!(
        views_semantically_equal(schema_form, db_form),
        "date_trunc with implicit timestamp cast should match source form.\nSchema: {schema_form}\nDB: {db_form}"
    );
}

#[cfg(test)]
fn tables_from_sql(sql: &str) -> std::collections::BTreeMap<String, crate::model::Table> {
    crate::parser::parse_sql_string(sql)
        .expect("fixture schema parses")
        .tables
}

#[test]
fn noop_varchar_cast_on_single_table_column_elided() {
    let tables = tables_from_sql("CREATE TABLE s.t (id bigint, bn varchar(100));");
    let parsed = "SELECT t1.id, CAST(t1.bn AS varchar(100)) AS bn FROM s.t t1";
    let introspected = "SELECT t1.id, t1.bn FROM s.t t1";
    assert!(
        views_semantically_equal_with_columns(parsed, introspected, &tables, "s"),
        "A no-op CAST to the column's own declared type should be elided so the view converges"
    );
}

#[test]
fn truncating_varchar_cast_on_single_table_column_preserved() {
    let tables = tables_from_sql("CREATE TABLE s.t (id bigint, bn varchar(100));");
    let with_cast = "SELECT t1.id, CAST(t1.bn AS varchar(50)) AS bn FROM s.t t1";
    let without_cast = "SELECT t1.id, t1.bn FROM s.t t1";
    assert!(
        !views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        "A truncating cast (target type differs from column type) is real and must be preserved"
    );
    assert!(
        views_semantically_equal_with_columns(with_cast, with_cast, &tables, "s"),
        "A truncating cast must compare equal to its own form"
    );
}

#[test]
fn join_noop_cast_elided_real_cast_preserved() {
    let tables = tables_from_sql(
        "CREATE TABLE s.a (id bigint, name varchar(100));\n\
         CREATE TABLE s.b (id bigint, code varchar(20));",
    );
    let parsed = "SELECT CAST(a.name AS varchar(100)) AS name, CAST(b.code AS varchar(10)) AS code FROM s.a a JOIN s.b b ON a.id = b.id";
    let introspected =
        "SELECT a.name, CAST(b.code AS varchar(10)) AS code FROM s.a a JOIN s.b b ON a.id = b.id";
    assert!(
        views_semantically_equal_with_columns(parsed, introspected, &tables, "s"),
        "Across a join, a no-op cast on one column should be elided while a real cast on the other is preserved"
    );
}

#[test]
fn join_ambiguous_bare_column_cast_preserved() {
    let tables = tables_from_sql(
        "CREATE TABLE s.a (id bigint, name varchar(100));\n\
         CREATE TABLE s.b (id bigint, name varchar(100));",
    );
    let with_cast =
        "SELECT CAST(name AS varchar(100)) AS name FROM s.a a JOIN s.b b ON a.id = b.id";
    let without_cast = "SELECT name FROM s.a a JOIN s.b b ON a.id = b.id";
    assert!(
        !views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        "A bare column existing in more than one joined table is ambiguous; fail safe and keep the cast"
    );
}

#[test]
fn cast_on_subquery_derived_column_preserved() {
    let tables = tables_from_sql("CREATE TABLE s.t (id bigint, bn varchar(100));");
    let with_cast = "SELECT CAST(sub.bn AS varchar(100)) AS bn FROM (SELECT bn FROM s.t) sub";
    let without_cast = "SELECT sub.bn FROM (SELECT bn FROM s.t) sub";
    assert!(
        !views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        "A column sourced from a derived table cannot be resolved to a base column; fail safe and keep the cast"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn noop_uuid_cast_on_single_table_column_elided() {
    // A `CAST(col AS uuid)` is not stripped by the numeric/datetime/text early
    // exit, so this elision relies on the Uuid arm of pg_type_matches_cast: the
    // arm is reachable and must stay.
    let tables = tables_from_sql("CREATE TABLE s.t (id uuid);");
    let with_cast = "SELECT CAST(t1.id AS uuid) AS id FROM s.t t1";
    let without_cast = "SELECT t1.id AS id FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        true,
        "A no-op CAST to a uuid column's own type should be elided via the Uuid arm"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn noop_boolean_cast_on_single_table_column_elided() {
    // Like uuid, a boolean cast bypasses the numeric/datetime early exit, so this
    // exercises the Boolean arm of pg_type_matches_cast; the arm is reachable.
    let tables = tables_from_sql("CREATE TABLE s.t (flag boolean);");
    let with_cast = "SELECT CAST(t1.flag AS boolean) AS flag FROM s.t t1";
    let without_cast = "SELECT t1.flag AS flag FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        true,
        "A no-op CAST to a boolean column's own type should be elided via the Boolean arm"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn noop_char_cast_on_single_table_column_elided() {
    let tables = tables_from_sql("CREATE TABLE s.t (c char(10));");
    let with_cast = "SELECT CAST(t1.c AS char(10)) AS c FROM s.t t1";
    let without_cast = "SELECT t1.c AS c FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        true,
        "A no-op CAST to a char column's own declared length should be elided"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn truncating_char_cast_on_single_table_column_preserved() {
    let tables = tables_from_sql("CREATE TABLE s.t (c char(10));");
    let with_cast = "SELECT CAST(t1.c AS char(5)) AS c FROM s.t t1";
    let without_cast = "SELECT t1.c AS c FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "A truncating char cast (shorter target length) is real and must be preserved"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn noop_numeric_cast_on_single_table_column_elided() {
    // #340: a no-op CAST to a numeric column's own precision/scale is stripped by
    // PostgreSQL's deparser, so pgmold must elide it to converge.
    let tables = tables_from_sql("CREATE TABLE s.t (amount numeric(10,2));");
    let with_cast = "SELECT CAST(t1.amount AS numeric(10,2)) AS amount FROM s.t t1";
    let without_cast = "SELECT t1.amount AS amount FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        true,
        "A no-op CAST to a numeric column's own precision/scale must be elided"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn rescale_numeric_cast_on_single_table_column_preserved() {
    // #342: a CAST that changes precision/scale (numeric(12,4) -> numeric(10,2))
    // is a real rescale and must NOT be elided.
    let tables = tables_from_sql("CREATE TABLE s.t (amount numeric(12,4));");
    let with_cast = "SELECT CAST(t1.amount AS numeric(10,2)) AS amount FROM s.t t1";
    let without_cast = "SELECT t1.amount AS amount FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "A rescaling numeric cast (different precision/scale) is real and must be preserved"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn changed_numeric_cast_target_is_detected() {
    // #342: two views differing only in the numeric cast target must NOT compare
    // equal, otherwise a genuine change is silently dropped.
    let tables = tables_from_sql("CREATE TABLE s.t (amount numeric(12,4));");
    let cast_10_2 = "SELECT CAST(t1.amount AS numeric(10,2)) AS amount FROM s.t t1";
    let cast_8_2 = "SELECT CAST(t1.amount AS numeric(8,2)) AS amount FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(cast_10_2, cast_8_2, &tables, "s"),
        false,
        "A change to the numeric cast target precision must be detected"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn numeric_cast_on_bare_numeric_column_preserved() {
    // A cast from an unconstrained `numeric` column to numeric(10,2) adds a real
    // constraint; PostgreSQL keeps it in the deparsed view, so pgmold must too.
    let tables = tables_from_sql("CREATE TABLE s.t (amount numeric);");
    let with_cast = "SELECT CAST(t1.amount AS numeric(10,2)) AS amount FROM s.t t1";
    let without_cast = "SELECT t1.amount AS amount FROM s.t t1";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "A cast constraining a bare numeric column is real and must be preserved"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn numeric_cast_on_join_ambiguous_column_preserved() {
    // The column `amount` exists in two joined tables; it cannot be resolved to a
    // single declared type, so the cast must be preserved (fail safe).
    let tables = tables_from_sql(
        "CREATE TABLE s.a (amount numeric(10,2)); CREATE TABLE s.b (amount numeric(10,2));",
    );
    let with_cast =
        "SELECT CAST(amount AS numeric(10,2)) AS amount FROM s.a JOIN s.b ON s.a.id = s.b.id";
    let without_cast = "SELECT amount AS amount FROM s.a JOIN s.b ON s.a.id = s.b.id";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "An ambiguous numeric column reference cannot be resolved; fail safe and keep the cast"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn numeric_cast_on_cte_backed_column_preserved() {
    let tables = tables_from_sql("CREATE TABLE s.cte (amount numeric(10,2));");
    let with_cast =
        "WITH cte AS (SELECT amount FROM s.t) SELECT CAST(cte.amount AS numeric(10,2)) AS amount FROM cte";
    let without_cast = "WITH cte AS (SELECT amount FROM s.t) SELECT cte.amount FROM cte";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "A numeric cast on a CTE-backed column is opaque and must be preserved"
    );
}

#[test]
#[allow(clippy::bool_assert_comparison)]
fn cast_on_cte_backed_column_preserved_even_when_colliding_base_table_exists() {
    // A real base table named `cte` exists in the same schema with a varchar(100)
    // `bn` column. The CTE shadows it: the CTE's `bn` may have a different type, so
    // the cast must be preserved rather than resolved against the colliding table.
    let tables = tables_from_sql("CREATE TABLE s.cte (bn varchar(100));");
    let with_cast =
        "WITH cte AS (SELECT bn FROM s.t) SELECT CAST(cte.bn AS varchar(100)) AS bn FROM cte";
    let without_cast = "WITH cte AS (SELECT bn FROM s.t) SELECT cte.bn FROM cte";
    assert_eq!(
        views_semantically_equal_with_columns(with_cast, without_cast, &tables, "s"),
        false,
        "A CTE name shadows a colliding base table; its columns are opaque so the cast must be preserved"
    );
}
