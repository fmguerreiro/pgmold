use regex::Regex;
use std::borrow::Cow;
use std::sync::LazyLock;

enum QuotedKind {
    SingleQuotedString,
    DoubleQuotedIdentifier,
    DollarQuotedBlock,
}

struct QuotedRun {
    kind: QuotedKind,
    end: usize,
}

/// Returns `None` when `index` does not open a quoted run, which is how `$1`
/// stays a positional parameter. An unterminated run extends to end of input.
fn scan_quoted(sql: &str, index: usize) -> Option<QuotedRun> {
    let bytes = sql.as_bytes();
    let length = bytes.len();

    match bytes[index] {
        b'\'' => {
            let escape = index > 0
                && matches!(bytes[index - 1], b'e' | b'E')
                && (index == 1 || {
                    let preceding = bytes[index - 2];
                    !preceding.is_ascii_alphanumeric()
                        && !matches!(preceding, b'_' | b'$')
                        && preceding.is_ascii()
                });
            let mut index = index + 1;
            while index < length {
                if escape && bytes[index] == b'\\' {
                    index = (index + 2).min(length);
                } else if bytes[index] == b'\'' {
                    index += 1;
                    if index < length && bytes[index] == b'\'' {
                        index += 1;
                    } else {
                        break;
                    }
                } else {
                    index += 1;
                }
            }
            Some(QuotedRun {
                kind: QuotedKind::SingleQuotedString,
                end: index,
            })
        }
        b'"' => {
            let mut index = index + 1;
            while index < length && bytes[index] != b'"' {
                index += 1;
            }
            if index < length {
                index += 1;
            }
            Some(QuotedRun {
                kind: QuotedKind::DoubleQuotedIdentifier,
                end: index,
            })
        }
        b'$' => {
            // Dollar quotes following an identifier need whitespace; otherwise
            // the dollar sign is part of the unquoted identifier.
            if index > 0 {
                let preceding = bytes[index - 1];
                if preceding.is_ascii_alphanumeric()
                    || matches!(preceding, b'_' | b'$')
                    || !preceding.is_ascii()
                {
                    return None;
                }
            }
            let mut tag_end = index + 1;
            while tag_end < length
                && (bytes[tag_end].is_ascii_alphanumeric() || bytes[tag_end] == b'_')
            {
                tag_end += 1;
            }
            if tag_end < length && bytes[tag_end] == b'$' {
                let tag_close = tag_end + 1;
                let tag = &sql[index..tag_close];
                let end = match sql[tag_close..].find(tag) {
                    Some(close_offset) => tag_close + close_offset + tag.len(),
                    None => length,
                };
                Some(QuotedRun {
                    kind: QuotedKind::DollarQuotedBlock,
                    end,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

pub(super) fn strip_comments(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let length = bytes.len();
    let mut result = String::with_capacity(length);
    let mut index = 0;

    while index < length {
        match bytes[index] {
            b'\'' | b'"' | b'$' => match scan_quoted(sql, index) {
                Some(run) => {
                    result.push_str(&sql[index..run.end]);
                    index = run.end;
                }
                None => {
                    result.push('$');
                    index += 1;
                }
            },
            b'-' if index + 1 < length && bytes[index + 1] == b'-' => {
                while index < length && bytes[index] != b'\n' {
                    index += 1;
                }
                if index < length {
                    result.push('\n');
                    index += 1;
                }
            }
            b'/' if index + 1 < length && bytes[index + 1] == b'*' => {
                index += 2;
                let mut depth: usize = 1;
                while depth > 0 {
                    if index + 1 >= length {
                        index = length;
                        break;
                    }
                    if bytes[index] == b'/' && bytes[index + 1] == b'*' {
                        depth += 1;
                        index += 2;
                    } else if bytes[index] == b'*' && bytes[index + 1] == b'/' {
                        depth -= 1;
                        index += 2;
                    } else {
                        index += 1;
                    }
                }
                result.push(' ');
            }
            _ => {
                let start = index;
                index += 1;
                while index < length && !matches!(bytes[index], b'\'' | b'"' | b'$' | b'-' | b'/') {
                    index += 1;
                }
                result.push_str(&sql[start..index]);
            }
        }
    }

    result
}

fn strip_do_blocks(sql: &str) -> String {
    let do_start_re = Regex::new(r"(?i)\bDO\s+(?:LANGUAGE\s+\w+\s+)?(\$[^$]*\$)").unwrap();

    let mut result = String::with_capacity(sql.len());
    let mut pos = 0;

    while pos < sql.len() {
        let Some(tag_capture) = do_start_re.captures(&sql[pos..]) else {
            result.push_str(&sql[pos..]);
            break;
        };

        let full_match = tag_capture.get(0).unwrap();
        result.push_str(&sql[pos..pos + full_match.start()]);

        let tag = tag_capture.get(1).unwrap().as_str();
        let after_open_tag = pos + full_match.end();

        if let Some(close_offset) = sql[after_open_tag..].find(tag) {
            let after_close = after_open_tag + close_offset + tag.len();
            let rest = sql[after_close..].trim_start();
            if let Some(stripped) = rest.strip_prefix(';') {
                pos = sql.len() - stripped.len();
            } else {
                pos = after_close;
            }
        } else {
            result.push_str(&sql[pos..pos + full_match.end()]);
            pos += full_match.end();
        }
    }

    result
}

/// Reorders CREATE SEQUENCE options to the order sqlparser expects:
/// AS type, INCREMENT BY, MINVALUE, MAXVALUE, START WITH, CACHE, CYCLE, OWNED BY
fn reorder_sequence_options(sql: &str) -> String {
    let seq_re =
        Regex::new(r"(?i)(CREATE\s+SEQUENCE\s+(?:IF\s+NOT\s+EXISTS\s+)?[^\s;]+)\s+([^;]+);")
            .unwrap();

    let option_patterns = [
        Regex::new(r"(?i)\bAS\s+\w+").unwrap(),
        Regex::new(r"(?i)\bINCREMENT\s+BY\s+-?\d+").unwrap(),
        Regex::new(r"(?i)\b(?:NO\s+)?MINVALUE(?:\s+-?\d+)?").unwrap(),
        Regex::new(r"(?i)\b(?:NO\s+)?MAXVALUE(?:\s+-?\d+)?").unwrap(),
        Regex::new(r"(?i)\bSTART\s+WITH\s+-?\d+").unwrap(),
        Regex::new(r"(?i)\bCACHE\s+-?\d+").unwrap(),
        Regex::new(r"(?i)\b(?:NO\s+)?CYCLE\b").unwrap(),
        Regex::new(r"(?i)\bOWNED\s+BY\s+\S+").unwrap(),
    ];

    seq_re
        .replace_all(sql, |caps: &regex::Captures| {
            let prefix = &caps[1];
            let options_str = &caps[2];

            let mut matched_spans: Vec<(usize, usize)> = Vec::new();
            let mut ordered_options = Vec::new();
            for pattern in &option_patterns {
                if let Some(m) = pattern.find(options_str) {
                    ordered_options.push(m.as_str().to_string());
                    matched_spans.push((m.start(), m.end()));
                }
            }

            if ordered_options.is_empty() {
                return format!("{} {};", prefix, options_str);
            }

            // Preserve any unrecognized tokens not matched by known patterns
            matched_spans.sort_by_key(|s| s.0);
            let mut pos = 0;
            let mut unrecognized = Vec::new();
            for (start, end) in &matched_spans {
                let gap = options_str[pos..*start].trim();
                if !gap.is_empty() {
                    unrecognized.push(gap.to_string());
                }
                pos = *end;
            }
            let trailing = options_str[pos..].trim();
            if !trailing.is_empty() {
                unrecognized.push(trailing.to_string());
            }

            ordered_options.extend(unrecognized);
            format!("{} {};", prefix, ordered_options.join(" "))
        })
        .into_owned()
}

/// Replaces quoted content (single-quoted strings, double-quoted identifiers,
/// dollar-quoted blocks) with safe placeholders so that regex-based strip
/// patterns cannot match keywords inside quoted text.
pub(super) fn protect_quoted_content(sql: &str) -> (String, Vec<(String, String)>) {
    let bytes = sql.as_bytes();
    let length = bytes.len();
    let mut result = String::with_capacity(length);
    let mut replacements: Vec<(String, String)> = Vec::new();
    let mut index = 0;

    while index < length {
        match bytes[index] {
            b'"' | b'\'' | b'$' => match scan_quoted(sql, index) {
                Some(run) => {
                    let original = &sql[index..run.end];
                    let sequence = replacements.len();
                    let placeholder = match run.kind {
                        QuotedKind::SingleQuotedString => format!("'_PQ{sequence}_'"),
                        QuotedKind::DoubleQuotedIdentifier => format!("\"_PQ{sequence}_\""),
                        QuotedKind::DollarQuotedBlock => format!("$$_PQ{sequence}_$$"),
                    };
                    replacements.push((placeholder.clone(), original.to_string()));
                    result.push_str(&placeholder);
                    index = run.end;
                }
                None => {
                    result.push('$');
                    index += 1;
                }
            },
            _ => {
                let start = index;
                index += 1;
                while index < length && !matches!(bytes[index], b'"' | b'\'' | b'$') {
                    index += 1;
                }
                result.push_str(&sql[start..index]);
            }
        }
    }

    (result, replacements)
}

pub(super) fn restore_quoted_content<'a>(
    sql: &'a str,
    replacements: &[(String, String)],
) -> Cow<'a, str> {
    static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?:"_PQ([0-9]+)_"|'_PQ([0-9]+)_'|\$\$_PQ([0-9]+)_\$\$)"#).unwrap()
    });
    let mut matches = PLACEHOLDER.captures_iter(sql).peekable();
    if matches.peek().is_none() {
        return Cow::Borrowed(sql);
    }
    let mut restored = String::with_capacity(sql.len());
    let mut end = 0;
    for capture in matches {
        let token = capture.get(0).unwrap();
        let index = capture.iter().skip(1).flatten().next().unwrap().as_str();
        let original = index
            .parse::<usize>()
            .ok()
            .and_then(|i| replacements.get(i))
            .filter(|(placeholder, _)| placeholder == token.as_str())
            .map_or(token.as_str(), |(_, text)| text.as_str());
        restored.push_str(&sql[end..token.start()]);
        restored.push_str(original);
        end = token.end();
    }
    restored.push_str(&sql[end..]);
    Cow::Owned(restored)
}

/// Replaces complete `ALTER DEFAULT PRIVILEGES ... ;` statements with
/// identifier-style placeholders so the GRANT/REVOKE strip patterns below
/// don't shred the inline GRANT/REVOKE body. Restored alongside quoted
/// content via [`restore_quoted_content`].
pub(super) fn protect_alter_default_privileges(
    sql: String,
    replacements: &mut Vec<(String, String)>,
) -> String {
    static ADP_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?is)\bALTER\s+DEFAULT\s+PRIVILEGES\s+[^;]+;").unwrap());

    let mut result = String::with_capacity(sql.len());
    let mut last_end = 0;
    let mut sequence = 0;
    for matched in ADP_RE.find_iter(&sql) {
        result.push_str(&sql[last_end..matched.start()]);
        let placeholder = loop {
            let candidate = format!("__pgmold_adp_{sequence}__");
            sequence += 1;
            if !sql.contains(&candidate) {
                break candidate;
            }
        };
        replacements.push((placeholder.clone(), matched.as_str().to_string()));
        result.push_str(&placeholder);
        last_end = matched.end();
    }
    result.push_str(&sql[last_end..]);
    result
}

/// Strips syntax not handled by the sqlparser AST.
/// `GRANT` / `REVOKE` are reparsed in `grants.rs`. `ALTER` of `FUNCTION`,
/// `MATERIALIZED VIEW`, `VIEW`, `SEQUENCE`, and `DOMAIN` is reparsed in
/// `ownership.rs`. `SET search_path` is discarded outright.
pub(super) fn preprocess_sql(sql: &str) -> String {
    let sql = strip_comments(sql);
    let sql = strip_do_blocks(&sql);
    let sql = reorder_sequence_options(&sql);

    let (protected, mut replacements) = protect_quoted_content(&sql);
    let quote_count = replacements.len();
    let protected = protect_alter_default_privileges(protected, &mut replacements);

    let strip_patterns = [
        r"(?i)\bSET\s+search_path\s+TO\s+'[^']*'(?:\s*,\s*'[^']*')*",
        r"(?i)ALTER\s+FUNCTION\s+[^;]+;",
        r"(?i)ALTER\s+MATERIALIZED\s+VIEW\s+[^;]+;",
        r"(?i)ALTER\s+VIEW\s+[^;]+;",
        r"(?i)ALTER\s+SEQUENCE\s+[^;]+;",
        r"(?i)ALTER\s+DOMAIN\s+[^;]+;",
        // COMMENT ON statements are now handled via the sqlparser AST; see
        // `comments::apply_comment_statement` (pgmold-273).
        // ALTER TYPE OWNER TO / SET SCHEMA / *_ATTRIBUTE and ALTER DEFAULT
        // PRIVILEGES are now handled via the sqlparser AST; see the
        // `Statement::AlterType` and `Statement::AlterDefaultPrivileges`
        // arms in parser/mod.rs (pgmold-289).
        r"(?i)REVOKE\s+[^;]+;",
        r"(?i)GRANT\s+[^;]+;",
    ];

    let mut processed = protected;
    for pattern in strip_patterns {
        let regex = Regex::new(pattern).unwrap();
        processed = regex.replace_all(&processed, "").into_owned();
    }

    for (placeholder, original) in &replacements[quote_count..] {
        processed = processed.replace(placeholder.as_str(), original.as_str());
    }
    match restore_quoted_content(&processed, &replacements[..quote_count]) {
        Cow::Borrowed(_) => processed,
        Cow::Owned(restored) => restored,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_comments_removes_simple_comments() {
        let sql = "SELECT 1; -- this is a comment\nSELECT 2;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 1; \nSELECT 2;");
    }

    #[test]
    fn strip_comments_preserves_single_quoted_strings() {
        let sql = "SELECT '-- not a comment';";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT '-- not a comment';");
    }

    #[test]
    fn strip_comments_preserves_escaped_quotes() {
        let sql = "SELECT 'it''s -- fine';";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 'it''s -- fine';");
    }

    #[test]
    fn strip_comments_preserves_dollar_quoted_strings() {
        let sql = "AS $$\n-- comment inside body\nEND;\n$$;";
        let result = strip_comments(sql);
        assert_eq!(result, "AS $$\n-- comment inside body\nEND;\n$$;");
    }

    #[test]
    fn strip_comments_preserves_custom_dollar_tags() {
        let sql = "AS $fn$\n-- comment inside body\nEND;\n$fn$;";
        let result = strip_comments(sql);
        assert_eq!(result, "AS $fn$\n-- comment inside body\nEND;\n$fn$;");
    }

    #[test]
    fn apostrophe_in_comment_before_dollar_quoted_function() {
        let sql = "\
-- The verifier_user_id must already have the 'verifier' role.

CREATE OR REPLACE FUNCTION mrv.example_function()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'hello';
END;
$$;";
        let result = strip_comments(sql);
        assert_eq!(
            result,
            "\
\n
CREATE OR REPLACE FUNCTION mrv.example_function()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'hello';
END;
$$;"
        );
    }

    #[test]
    fn preprocess_apostrophe_in_comment_before_function() {
        let sql = "\
-- Auth: caller must be enterprise_admin for the grant's enterprise.
-- The verifier_user_id must already have the 'verifier' role.

CREATE OR REPLACE FUNCTION mrv.example_function()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'hello';
END;
$$;";
        let result = preprocess_sql(sql);
        assert_eq!(
            result,
            "\
\n\n
CREATE OR REPLACE FUNCTION mrv.example_function()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'hello';
END;
$$;"
        );
    }

    #[test]
    fn strip_comments_preserves_non_ascii() {
        let sql = "SELECT 'resume' -- Resultat de l'utilisateur\nFROM users;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 'resume' \nFROM users;");
    }

    #[test]
    fn strip_comments_preserves_non_ascii_in_strings() {
        let sql = "SELECT 'naive value -- still inside';";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 'naive value -- still inside';");
    }

    #[test]
    fn strip_comments_removes_block_comments() {
        let sql = "SELECT 1; /* block comment */ SELECT 2;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 1;   SELECT 2;");
    }

    #[test]
    fn strip_comments_removes_nested_block_comments() {
        let sql = "SELECT /* outer /* inner */ still outer */ 1;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT   1;");
    }

    #[test]
    fn strip_comments_block_with_keywords() {
        let sql = "/* GRANT ALL; REVOKE everything; ALTER TABLE too */\nSELECT 1;";
        let result = strip_comments(sql);
        assert_eq!(result, " \nSELECT 1;");
    }

    #[test]
    fn preprocess_block_comment_with_grant_before_function() {
        let sql = "\
/* GRANT ALL to everyone; */

CREATE OR REPLACE FUNCTION example()
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    NULL;
END;
$$;";
        let result = preprocess_sql(sql);
        assert!(
            result.contains("CREATE OR REPLACE FUNCTION"),
            "function should be preserved: {result}"
        );
        assert!(
            result.contains("$$"),
            "dollar-quoted body should be preserved: {result}"
        );
        assert!(
            !result.contains("GRANT"),
            "block comment should be stripped: {result}"
        );
    }

    #[test]
    fn strip_comments_preserves_block_comment_syntax_in_string() {
        let sql = "SELECT '/* not a block comment */' FROM t;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT '/* not a block comment */' FROM t;");
    }

    #[test]
    fn strip_comments_preserves_double_quoted_identifiers() {
        let sql = r#"SELECT "col--name" FROM t;"#;
        let result = strip_comments(sql);
        assert_eq!(result, r#"SELECT "col--name" FROM t;"#);
    }

    #[test]
    fn strip_comments_preserves_double_quoted_with_block_comment_syntax() {
        let sql = r#"SELECT "schema/*weird*/name" FROM t;"#;
        let result = strip_comments(sql);
        assert_eq!(result, r#"SELECT "schema/*weird*/name" FROM t;"#);
    }

    #[test]
    fn strip_comments_line_comment_at_end_of_input() {
        let sql = "SELECT 1; -- no newline at end";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 1; ");
    }

    #[test]
    fn strip_comments_block_comment_marker_inside_line_comment() {
        let sql = "SELECT 1; -- ignore /* this\nSELECT 2;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT 1; \nSELECT 2;");
    }

    #[test]
    fn strip_comments_line_comment_marker_inside_block_comment() {
        let sql = "SELECT /* see -- not a comment */ 1;";
        let result = strip_comments(sql);
        assert_eq!(result, "SELECT   1;");
    }

    #[test]
    fn strip_comments_em_dash_in_line_comment() {
        let sql = "-- This has an em\u{2014}dash\nSELECT 1;";
        let result = strip_comments(sql);
        assert_eq!(result, "\nSELECT 1;");
    }

    #[test]
    fn em_dash_in_comment_before_dollar_quoted_function() {
        let sql = "\
-- Synchronous audit trigger \u{2014} logs changes
CREATE OR REPLACE FUNCTION audit.log_change()
RETURNS TRIGGER AS $$
BEGIN
    RETURN NEW;
END;
$$;";
        let result = strip_comments(sql);
        assert_eq!(
            result,
            "\
\n\
CREATE OR REPLACE FUNCTION audit.log_change()
RETURNS TRIGGER AS $$
BEGIN
    RETURN NEW;
END;
$$;"
        );
    }

    #[test]
    fn multibyte_chars_inside_dollar_quoted_body() {
        let sql = "CREATE FUNCTION f() RETURNS void AS $$\n-- em\u{2014}dash inside body\n$$;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn multibyte_chars_in_plain_sql() {
        let sql = "SELECT '\u{2014}' AS dash;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn multibyte_in_custom_dollar_tag_body() {
        let sql = "AS $fn$\nRETURN '\u{2014}em\u{2013}dash';\n$fn$;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn multibyte_char_adjacent_to_dollar_tag() {
        let sql =
            "SELECT '\u{2014}';\nCREATE FUNCTION f() RETURNS void AS $$\nBEGIN NULL; END;\n$$;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_revoke_in_quoted_identifier() {
        let sql = r#"CREATE POLICY "Users can revoke their own API keys" ON "public"."api_keys"
  FOR SELECT TO "authenticated" USING (true);"#;
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_grant_in_quoted_identifier() {
        let sql =
            r#"CREATE POLICY "grant access to users" ON "public"."t" FOR SELECT USING (true);"#;
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_in_quoted_identifier() {
        let sql = r#"CREATE TABLE "alter table test" (id integer);"#;
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn dollar_signs_in_identifiers_do_not_hide_grants() {
        let sql = "CREATE TABLE items (id integer); \
                   CREATE VIEW app$x$worker AS SELECT 1 AS id; \
                   GRANT SELECT ON items TO load_old;";
        let schema = super::super::parse_sql_string_with_strict(sql, true).unwrap();
        let table = schema.tables.get("public.items").unwrap();
        let grant = table
            .grants
            .iter()
            .find(|g| g.grantee == "load_old")
            .unwrap();
        assert!(grant.privileges.contains(&crate::model::Privilege::Select));
    }

    #[test]
    fn embedded_dollar_tags_do_not_start_quoted_runs() {
        for identifier in [
            "app$x$worker",
            "app_$x$worker",
            "app1$x$worker",
            "café$x$worker",
        ] {
            let sql = format!("SELECT {identifier}; -- comment\nSELECT 1;");
            assert_eq!(
                strip_comments(&sql),
                format!("SELECT {identifier}; \nSELECT 1;")
            );
            assert_eq!(
                preprocess_sql(&sql),
                format!("SELECT {identifier}; \nSELECT 1;")
            );
        }
    }

    #[test]
    fn preprocess_still_strips_real_grant_statements() {
        let sql = "GRANT SELECT ON \"public\".\"users\" TO \"app_role\";\nSELECT 1;";
        let result = preprocess_sql(sql);
        assert_eq!(result, "\nSELECT 1;");
    }

    #[test]
    fn preprocess_still_strips_real_revoke_statements() {
        let sql = "REVOKE ALL ON \"public\".\"users\" FROM \"old_role\";\nSELECT 1;";
        let result = preprocess_sql(sql);
        assert_eq!(result, "\nSELECT 1;");
    }

    #[test]
    fn preprocess_keyword_in_single_quoted_string_preserved() {
        let sql = "SELECT 'REVOKE access' AS label;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_keyword_in_dollar_quoted_body_preserved() {
        let sql = "CREATE FUNCTION f() RETURNS void AS $$\nGRANT SELECT ON t TO r;\n$$;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_type_rename_attribute() {
        let sql = "ALTER TYPE composite_t RENAME ATTRIBUTE a TO aa;\nSELECT 1;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_type_owner_to() {
        let sql = "ALTER TYPE user_role OWNER TO admin;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_type_set_schema() {
        let sql = "ALTER TYPE user_role SET SCHEMA staging;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_default_privileges() {
        let sql = "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_alter_default_privileges_revoke() {
        let sql =
            "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT ON TABLES FROM readonly;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn preprocess_preserves_multiple_alter_default_privileges() {
        let sql = "\
ALTER DEFAULT PRIVILEGES IN SCHEMA api GRANT SELECT ON TABLES TO reporter;
ALTER DEFAULT PRIVILEGES IN SCHEMA api REVOKE INSERT ON TABLES FROM reporter;
GRANT SELECT ON public.users TO readonly;
";
        let result = preprocess_sql(sql);
        assert!(result.contains("ALTER DEFAULT PRIVILEGES IN SCHEMA api GRANT SELECT"));
        assert!(result.contains("ALTER DEFAULT PRIVILEGES IN SCHEMA api REVOKE INSERT"));
        assert!(!result.contains("GRANT SELECT ON public.users"));
    }

    #[test]
    fn preprocess_preserves_alter_type_rename_to() {
        let sql = "ALTER TYPE old_name RENAME TO new_name;";
        let result = preprocess_sql(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn strip_comments_preserves_unterminated_dollar_tag_body() {
        let sql = "CREATE FUNCTION f() AS $body$ SELECT 1; -- GRANT ALL ON t TO public;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn protect_quoted_content_protects_unterminated_dollar_tag_to_end_of_input() {
        let sql = "CREATE FUNCTION f() AS $body$ SELECT 1; -- GRANT ALL ON t TO public;";
        let (result, replacements) = protect_quoted_content(sql);
        assert_eq!(result, "CREATE FUNCTION f() AS $$_PQ0_$$");
        assert_eq!(
            replacements,
            vec![(
                "$$_PQ0_$$".to_string(),
                "$body$ SELECT 1; -- GRANT ALL ON t TO public;".to_string()
            )]
        );
    }

    #[test]
    fn strip_comments_preserves_positional_parameters() {
        let sql = "SELECT $1 WHERE id = $2;";
        let result = strip_comments(sql);
        assert_eq!(result, sql);
    }

    #[test]
    fn protect_quoted_content_preserves_positional_parameters() {
        let sql = "SELECT $1 WHERE id = $2;";
        let (result, replacements) = protect_quoted_content(sql);
        assert_eq!(result, sql);
        assert_eq!(replacements, Vec::new());
    }
}
