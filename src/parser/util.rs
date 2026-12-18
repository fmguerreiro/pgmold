// TODO: replace the `other =>` wildcard on `DataType` in this file with an
// explicit variant listing (see tables.rs / mod.rs for the pattern). Out of
// scope for the initial ban-wildcards pass; tracked as follow-up.
#![allow(clippy::wildcard_enum_match_arm)]

use crate::model::*;
use crate::util::{normalize_type_casts, numeric_typmod_parts, Result, SchemaError};
use sqlparser::ast::{
    visit_expressions_mut, ArrayElemTypeDef, CharacterLength, CreatePolicyCommand, DataType, Expr,
    ForValues, Ident, IndexColumn, ObjectName, PartitionBoundValue, RuleEvent as SqlRuleEvent,
    TimezoneInfo,
};

use std::cell::RefCell;
use std::ops::ControlFlow;

/// PostgreSQL's NAMEDATALEN is 64, so identifiers are truncated to 63 bytes.
pub(crate) const PG_MAX_IDENTIFIER_LENGTH: usize = 63;

thread_local! {
    /// Original (pre-truncation) declared identifiers seen during a single parse.
    /// `truncate_to_bytes` is the single chokepoint every truncating call site
    /// funnels through (both `truncate_identifier` and `truncated_ident` reach it,
    /// as does any direct caller), so recording there captures the original length
    /// the model would otherwise lose regardless of which wrapper the site uses.
    /// Drained by `take_overlong_identifiers` after each parse.
    static OVERLONG_IDENTIFIERS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Removes and returns the originals of every identifier that was truncated
/// during the parse on this thread, clearing the recorder for the next parse.
pub(super) fn take_overlong_identifiers() -> Vec<String> {
    OVERLONG_IDENTIFIERS.with(|cell| std::mem::take(&mut *cell.borrow_mut()))
}

pub(super) fn truncate_identifier(s: &str) -> String {
    truncate_to_bytes(s, PG_MAX_IDENTIFIER_LENGTH).to_string()
}

/// Truncate an identifier that *references* an object or column declared
/// elsewhere (a foreign-key target, a partition parent, an index column) to
/// PG's NAMEDATALEN-1. PostgreSQL truncates these the same as the declaration,
/// so a reference to a >63-byte name must match the truncated form the catalog
/// actually holds; otherwise it points at a name PG never has, reintroducing
/// drift. Unlike `truncate_identifier`, this does NOT feed the
/// overlong-identifier lint: the name is reported at its declaration site, not
/// at every place it is referenced.
pub(super) fn truncate_referenced_identifier(s: &str) -> String {
    truncate_to_bytes_raw(s, PG_MAX_IDENTIFIER_LENGTH).to_string()
}

/// Truncate a list of referenced column identifiers (FK local or referenced
/// columns) to the PG-truncated form the catalog holds. See
/// [`truncate_referenced_identifier`].
pub(super) fn truncate_referenced_columns(columns: &[Ident]) -> Vec<String> {
    columns
        .iter()
        .map(|column| truncate_referenced_identifier(&column.value))
        .collect()
}

/// Resolve an index column entry to its stored form. A bare-column entry
/// references a column PG truncates at declaration, so the reference is
/// truncated to match (see [`truncate_referenced_identifier`]). Expression
/// entries (e.g. `lower(x)`) are kept verbatim: introspection renders those via
/// `pg_get_indexdef`, not `attname`.
pub(super) fn truncate_index_column(column: &IndexColumn) -> String {
    let mut expr = &column.column.expr;
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    if let Expr::Identifier(ident) = expr {
        return truncate_referenced_identifier(&ident.value);
    }
    let mut expr = column.column.expr.clone();
    truncate_identifiers_in_expression(&mut expr);
    unquote_ident(&expr.to_string()).to_string()
}

/// Truncate every identifier *reference* inside an index expression (e.g. the
/// `x` in `lower(x)`) to PG's NAMEDATALEN-1. PostgreSQL truncates the column at
/// declaration, and `pg_get_indexdef` renders the expression with the truncated
/// name; a parsed expression over a >63-byte column must match that truncated
/// form or it drifts forever (perpetual DROP + CREATE INDEX). Only identifier
/// components are touched; the rest of the expression is left as written.
fn truncate_identifiers_in_expression(expr: &mut Expr) {
    let _: ControlFlow<()> = visit_expressions_mut(expr, |node| {
        match node {
            Expr::Identifier(ident) => truncate_ident_in_place(ident),
            Expr::CompoundIdentifier(idents) => {
                for ident in idents.iter_mut() {
                    truncate_ident_in_place(ident);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    });
}

fn truncate_ident_in_place(ident: &mut Ident) {
    let truncated = truncate_referenced_identifier(&ident.value);
    if truncated.len() != ident.value.len() {
        ident.value = truncated;
    }
}

/// Truncate `s` to at most `max_bytes` bytes, backing off to the nearest UTF-8 char
/// boundary at or below the cap. Mirrors PG's `pg_mbcliplen`: never split a codepoint.
///
/// This is the single chokepoint for identifier truncation: whenever truncation at
/// the PG identifier cap actually shortens the input, the original is recorded for the
/// overlong-identifier lint. Callers that truncate something that is NOT a declared
/// identifier (display-only formatting, model-side suppression lookups, suffix
/// disambiguation against an already-recorded base) must use `truncate_to_bytes_raw`
/// to avoid polluting the recorder.
pub(crate) fn truncate_to_bytes(s: &str, max_bytes: usize) -> &str {
    if max_bytes == PG_MAX_IDENTIFIER_LENGTH && s.len() > PG_MAX_IDENTIFIER_LENGTH {
        OVERLONG_IDENTIFIERS.with(|cell| cell.borrow_mut().push(s.to_string()));
    }
    truncate_to_bytes_raw(s, max_bytes)
}

/// Byte-safe truncation without recording. Use for non-identifier truncation and
/// for lookups against names that were already recorded at declaration time.
pub(crate) fn truncate_to_bytes_raw(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

pub(super) fn unquote_ident(s: &str) -> &str {
    s.trim_matches('"')
}

pub(super) fn truncated_ident(name: &impl std::fmt::Display) -> String {
    truncate_identifier(unquote_ident(&name.to_string()))
}

pub(super) fn normalize_expr(expr: &str) -> String {
    normalize_type_casts(expr)
}

pub(super) fn extract_qualified_name(name: &ObjectName) -> (String, String) {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|part| unquote_ident(&part.to_string()).to_string())
        .collect();
    match parts.as_slice() {
        [schema, table] => (schema.clone(), table.clone()),
        [table] => ("public".to_string(), table.clone()),
        _ => panic!("Unexpected object name format: {name:?}"),
    }
}

/// Like [`extract_qualified_name`], but truncates the name part to the form the
/// catalog holds, for use at sites that *reference* or *look up* an object
/// declared elsewhere (see [`truncate_referenced_identifier`]). The schema part
/// is left untruncated, matching declaration sites.
pub(super) fn extract_qualified_name_truncated(name: &ObjectName) -> (String, String) {
    let (schema, object_name) = extract_qualified_name(name);
    (schema, truncate_referenced_identifier(&object_name))
}

pub(super) fn parse_policy_command(cmd: &Option<CreatePolicyCommand>) -> PolicyCommand {
    match cmd {
        Some(CreatePolicyCommand::All) => PolicyCommand::All,
        Some(CreatePolicyCommand::Select) => PolicyCommand::Select,
        Some(CreatePolicyCommand::Insert) => PolicyCommand::Insert,
        Some(CreatePolicyCommand::Update) => PolicyCommand::Update,
        Some(CreatePolicyCommand::Delete) => PolicyCommand::Delete,
        None => PolicyCommand::All,
    }
}

pub(super) fn parse_rule_event(event: &SqlRuleEvent) -> RuleEvent {
    match event {
        SqlRuleEvent::Select => RuleEvent::Select,
        SqlRuleEvent::Insert => RuleEvent::Insert,
        SqlRuleEvent::Update => RuleEvent::Update,
        SqlRuleEvent::Delete => RuleEvent::Delete,
    }
}

pub(super) fn parse_for_values(for_values: &Option<ForValues>) -> Result<PartitionBound> {
    match for_values {
        Some(bound) => parse_for_values_required(bound),
        None => Err(SchemaError::ParseError(
            "PARTITION OF requires FOR VALUES clause".into(),
        )),
    }
}

pub(super) fn parse_for_values_required(for_values: &ForValues) -> Result<PartitionBound> {
    match for_values {
        ForValues::In(values) => Ok(PartitionBound::List {
            values: values
                .iter()
                .map(|e| normalize_expr(&e.to_string()))
                .collect(),
        }),
        ForValues::From { from, to } => Ok(PartitionBound::Range {
            from: from.iter().map(partition_bound_value_to_string).collect(),
            to: to.iter().map(partition_bound_value_to_string).collect(),
        }),
        ForValues::With { modulus, remainder } => Ok(PartitionBound::Hash {
            modulus: *modulus as u32,
            remainder: *remainder as u32,
        }),
        ForValues::Default => Ok(PartitionBound::Default),
    }
}

fn partition_bound_value_to_string(v: &PartitionBoundValue) -> String {
    match v {
        PartitionBoundValue::Expr(e) => normalize_expr(&e.to_string()),
        PartitionBoundValue::MinValue => "MINVALUE".to_string(),
        PartitionBoundValue::MaxValue => "MAXVALUE".to_string(),
    }
}

pub(super) fn parse_data_type(dt: &DataType) -> Result<PgType> {
    match dt {
        DataType::Integer(_) | DataType::Int(_) => Ok(PgType::Integer),
        DataType::BigInt(_) => Ok(PgType::BigInt),
        DataType::SmallInt(_) => Ok(PgType::SmallInt),
        DataType::Real | DataType::Float4 => Ok(PgType::Real),
        DataType::DoublePrecision | DataType::Float8 => Ok(PgType::DoublePrecision),
        DataType::Numeric(info) | DataType::Decimal(info) => {
            let (precision, scale) = numeric_typmod_parts(info);
            Ok(PgType::Numeric { precision, scale })
        }
        DataType::Varchar(len) => {
            let size = len.as_ref().and_then(|l| match l {
                CharacterLength::IntegerLength { length, .. } => Some(*length as u32),
                CharacterLength::Max => None,
            });
            Ok(PgType::Varchar(size))
        }
        DataType::Char(len) | DataType::Character(len) => {
            if let Some(CharacterLength::Max) = len.as_ref() {
                return Err(SchemaError::ParseError(
                    "CHAR(MAX) is not valid PostgreSQL syntax".into(),
                ));
            }
            let size = len.as_ref().and_then(|l| match l {
                CharacterLength::IntegerLength { length, .. } => Some(*length as u32),
                CharacterLength::Max => unreachable!(),
            });
            Ok(PgType::Char(size))
        }
        DataType::Text => Ok(PgType::Text),
        DataType::Bool | DataType::Boolean => Ok(PgType::Boolean),
        DataType::Timestamp(_, tz) => {
            if *tz == TimezoneInfo::WithTimeZone || *tz == TimezoneInfo::Tz {
                Ok(PgType::TimestampTz)
            } else {
                Ok(PgType::Timestamp)
            }
        }
        DataType::Time(_, tz) => {
            if *tz == TimezoneInfo::WithTimeZone || *tz == TimezoneInfo::Tz {
                Ok(PgType::TimeTz)
            } else {
                Ok(PgType::Time)
            }
        }
        DataType::Interval { .. } => Ok(PgType::Interval),
        DataType::Bytea => Ok(PgType::Bytea),
        DataType::Date => Ok(PgType::Date),
        DataType::Uuid => Ok(PgType::Uuid),
        DataType::JSON => Ok(PgType::Json),
        DataType::JSONB => Ok(PgType::Jsonb),
        DataType::TsVector => Ok(PgType::BuiltinNamed("tsvector".to_string())),
        DataType::TsQuery => Ok(PgType::BuiltinNamed("tsquery".to_string())),
        DataType::Custom(name, modifiers) => {
            let parts: Vec<String> = name
                .0
                .iter()
                .map(|part| unquote_ident(&part.to_string()).to_string())
                .collect();

            let type_name_raw = parts.last().map(|s| s.as_str()).unwrap_or("");
            let type_name_lower = type_name_raw.to_lowercase();

            match type_name_lower.as_str() {
                "vector" => {
                    let dimension = modifiers.first().and_then(|m| m.parse::<u32>().ok());
                    return Ok(PgType::Vector(dimension));
                }
                "geometry" | "geography" => {
                    let (subtype, srid) = parse_postgis_modifiers(modifiers);
                    return Ok(if type_name_lower == "geometry" {
                        PgType::Geometry(subtype, srid)
                    } else {
                        PgType::Geography(subtype, srid)
                    });
                }
                "inet" => return Ok(PgType::Inet),
                "cidr" => return Ok(PgType::Cidr),
                "macaddr" => return Ok(PgType::Macaddr),
                "macaddr8" => return Ok(PgType::Macaddr8),
                "point" => return Ok(PgType::Point),
                "xml" => return Ok(PgType::Xml),
                "int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange"
                | "int4multirange" | "int8multirange" | "nummultirange" | "tsmultirange"
                | "tstzmultirange" | "datemultirange" => {
                    return Ok(PgType::BuiltinNamed(type_name_lower));
                }
                _ => {}
            }

            let qualified = match parts.as_slice() {
                [schema, type_name] => format!("{schema}.{type_name}"),
                [type_name] => format!("public.{type_name}"),
                _ => name.to_string(),
            };
            Ok(PgType::UserDefined(qualified))
        }
        DataType::Array(elem_type_def) => {
            let inner = match elem_type_def {
                ArrayElemTypeDef::SquareBracket(inner_dt, _)
                | ArrayElemTypeDef::AngleBracket(inner_dt)
                | ArrayElemTypeDef::Parenthesis(inner_dt) => parse_data_type(inner_dt)?,
                ArrayElemTypeDef::None => {
                    return Err(SchemaError::ParseError(
                        "ARRAY type without element type specification".into(),
                    ));
                }
            };
            Ok(PgType::Array(Box::new(inner)))
        }
        other => Err(SchemaError::ParseError(format!(
            "unsupported column type: {other:?}"
        ))),
    }
}

/// Parse PostGIS `geometry`/`geography` modifiers from sqlparser into
/// `(subtype, srid)`. Accepts `()`, `(<srid>)`, `(<subtype>)`, or
/// `(<subtype>, <srid>)`. Subtype casing is preserved as written for
/// round-trip stability with Postgres' `format_type` output.
fn parse_postgis_modifiers(modifiers: &[String]) -> (Option<String>, Option<i32>) {
    let cleaned: Vec<String> = modifiers
        .iter()
        .map(|m| m.trim().trim_matches('\'').to_string())
        .filter(|m| !m.is_empty())
        .collect();
    match cleaned.as_slice() {
        [] => (None, None),
        [single] => match single.parse::<i32>() {
            Ok(srid) => (None, Some(srid)),
            Err(_) => (Some(single.clone()), None),
        },
        [subtype, srid_text, ..] => {
            let srid = srid_text.parse::<i32>().ok();
            (Some(subtype.clone()), srid)
        }
    }
}
