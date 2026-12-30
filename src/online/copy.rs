use anyhow::{ensure, Context as _, Result};
use sqlx::Row;

use super::{index, lit, q, qi, views, Context, Kind, Plan, RollbackUntil};
use crate::diff::MigrationOp;
use crate::model::{Column, PgType, QualifiedName, Table};

fn expression(rule: Option<&String>, name: &str, value: Option<&str>) -> Result<String> {
    let rule = rule
        .with_context(|| format!("{name} expression is required"))?
        .trim();
    if let Some(value) = value {
        let compact: String = rule.chars().filter(|c| !c.is_ascii_whitespace()).collect();
        let ty = if name == "forward" { "uuid" } else { "text" };
        ensure!(
            compact.eq_ignore_ascii_case(&format!("$value::{ty}"))
                || compact.eq_ignore_ascii_case(&format!("($value)::{ty}")),
            "{name} must be $value::{ty}"
        );
        return Ok(format!("({value})::{ty}"));
    }

    let bytes = rule.as_bytes();
    let end = if bytes.first() == Some(&b'\'') {
        let mut i = 1;
        let mut end = None;
        while i < bytes.len() {
            ensure!(
                bytes[i] != b'\\',
                "backslashes are not supported in population literals"
            );
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                end = Some(i + 1);
                break;
            }
            i += 1;
        }
        end.context("unterminated population literal")?
    } else {
        rule.find(|c: char| c.is_ascii_whitespace() || c == ':')
            .unwrap_or(rule.len())
    };
    let literal = &rule[..end];
    let number = literal
        .strip_prefix('-')
        .or_else(|| literal.strip_prefix('+'))
        .unwrap_or(literal);
    let numeric = number.bytes().any(|b| b.is_ascii_digit())
        && number.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && number.bytes().filter(|b| *b == b'.').count() <= 1;
    ensure!(
        literal.starts_with('\'')
            || numeric
            || literal.eq_ignore_ascii_case("true")
            || literal.eq_ignore_ascii_case("false"),
        "population must be a non-NULL SQL literal"
    );
    let suffix = rule[end..].trim();
    if !suffix.is_empty() {
        let cast = suffix
            .strip_prefix("::")
            .context("population must be a literal")?
            .trim();
        ensure!(
            [
                "text",
                "uuid",
                "integer",
                "int",
                "bigint",
                "smallint",
                "boolean",
                "numeric",
                "date",
                "timestamp",
                "timestamptz"
            ]
            .iter()
            .any(|ty| cast.eq_ignore_ascii_case(ty)),
            "unsupported population literal cast"
        );
    }
    Ok(rule.to_owned())
}

fn table<'a>(
    tables: &'a std::collections::BTreeMap<String, Table>,
    name: &QualifiedName,
) -> Result<&'a Table> {
    tables
        .values()
        .find(|t| t.schema == name.schema && t.name == name.name)
        .context("table not found in schema")
}

async fn check_expression(db: &mut sqlx::PgConnection, expr: &str, ty: &str) -> Result<()> {
    let sql = format!("EXPLAIN SELECT ({expr})::{ty}");
    sqlx::query(&sql)
        .execute(db)
        .await
        .context("invalid copy expression")?;
    Ok(())
}

fn add_column(table: &QualifiedName, mut column: Column) -> String {
    column.nullable = true;
    column.default = None;
    column.comment = None;
    crate::pg::sqlgen::generate_sql(&[MigrationOp::AddColumn {
        table: table.clone(),
        column,
    }])
    .remove(0)
}

async fn check_table(
    ctx: &mut Context<'_>,
    name: &QualifiedName,
    source: Option<&str>,
) -> Result<Vec<String>> {
    let t = table(&ctx.migration.current_schema.tables, name)?;
    ensure!(
        !t.row_level_security
            && !t.force_row_level_security
            && t.policies.is_empty()
            && t.rules.is_empty(),
        "copy does not support row security or rules"
    );
    let key = t
        .primary_key
        .as_ref()
        .context("copy requires a stable primary key")?;
    ensure!(
        !key.columns.is_empty() && source.is_none_or(|c| !key.columns.iter().any(|k| k == c)),
        "copy cannot change a batching key"
    );
    let relation = q(&name.schema, &name.name);
    let triggers: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgrelid = $1::pg_catalog.regclass AND NOT tgisinternal").bind(&relation).fetch_one(&mut *ctx.db).await?;
    ensure!(triggers == 0, "copy does not support existing triggers");
    if let Some(column) = source {
        views::check_functions(ctx.db, &[&name.name, column]).await?;
        let deps: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_attribute a ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid WHERE d.refclassid='pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjid=$1::pg_catalog.regclass AND a.attname=$2 AND NOT (d.classid='pg_catalog.pg_class'::pg_catalog.regclass AND EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid=d.objid AND c.relkind='i')) AND NOT (d.classid='pg_catalog.pg_attrdef'::pg_catalog.regclass AND EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef ad WHERE ad.oid=d.objid AND ad.adrelid=a.attrelid AND ad.adnum=a.attnum))")
            .bind(&relation).bind(column).fetch_one(&mut *ctx.db).await?;
        let views: bool = sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_catalog.pg_depend d WHERE d.refclassid='pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjid=$1::pg_catalog.regclass AND d.classid='pg_catalog.pg_rewrite'::pg_catalog.regclass)")
            .bind(&relation).fetch_one(&mut *ctx.db).await?;
        ensure!(!views, "copy does not support dependent views");
        ensure!(
            deps == 0,
            "copy column {name}.{column} has unsupported dependencies"
        );
        let row = sqlx::query("SELECT a.attgenerated::text AS attgenerated, COALESCE(c.collisdeterministic, true) AS deterministic FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation WHERE a.attrelid=$1::pg_catalog.regclass AND a.attname=$2 AND NOT a.attisdropped")
            .bind(&relation).bind(column).fetch_one(&mut *ctx.db).await?;
        let generated: String = row.try_get("attgenerated")?;
        let deterministic: bool = row.try_get("deterministic")?;
        ensure!(
            generated.is_empty() && deterministic,
            "copy does not support generated columns or nondeterministic collations"
        );
    }
    Ok(key.columns.iter().map(|k| qi(k)).collect())
}

fn batch_sql(relation: &str, key: &[String], marker: &str, size: i64) -> String {
    let keys = key.join(", ");
    let qualified = |alias: &str| {
        key.iter()
            .map(|k| format!("{alias}.{k}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let marker = qi(marker);
    format!(
        "WITH todo AS (
            SELECT {keys} FROM {relation}
            WHERE NOT {marker} AND ($1::text IS NULL OR
                ROW({keys}) > (SELECT {keys} FROM jsonb_populate_record(NULL::{relation}, $1::jsonb)))
            ORDER BY {keys} LIMIT {size} FOR UPDATE
        ), copied AS (
            UPDATE {relation} AS dst SET {marker} = true FROM todo
            WHERE ROW({dst}) = ROW({todo}) RETURNING {dst}
        )
        SELECT count(*), (SELECT row_to_json(copied)::text FROM copied ORDER BY {desc} LIMIT 1)
        FROM copied",
        dst = qualified("dst"),
        todo = qualified("todo"),
        desc = key.join(" DESC, ") + " DESC",
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CopyKind {
    Required,
    Convert,
}

struct CopyRule {
    body: String,
    validation: String,
    handler: &'static str,
}

async fn required_rule(
    db: &mut sqlx::PgConnection,
    populate: Option<&String>,
    result: &mut Plan,
    column: &str,
    added: &Column,
    marker: &str,
) -> Result<CopyRule> {
    let populate = expression(populate, "populate", None)?;
    check_expression(db, &populate, &column_type_sql(added)).await?;
    let body = format!("IF NEW.{v} IS NULL THEN NEW.{v} := ({populate}); END IF; IF NEW.{v} IS NULL THEN RAISE EXCEPTION 'population produced NULL'; END IF; NEW.{m} := true; RETURN NEW;", v=qi(column), m=qi(marker));
    result.details.push(format!(
        "populate {column} using {populate}; validation: NOT NULL; rollback before ready"
    ));
    Ok(CopyRule {
        body,
        validation: format!("NOT {} OR {} IS NULL", qi(marker), qi(column)),
        handler: "",
    })
}

fn conversion_rule(
    ctx: &Context<'_>,
    result: &mut Plan,
    current: &Table,
    desired: &Column,
    column: &str,
    shadow: &str,
    marker: &str,
) -> Result<CopyRule> {
    let old = current
        .columns
        .get(column)
        .context("source column missing")?;
    ensure!(
        old.data_type == PgType::Text && desired.data_type == PgType::Uuid,
        "only text to uuid conversion is supported"
    );
    ensure!(
        old.generated.is_none(),
        "copy does not support generated columns"
    );
    ensure!(
        old.nullable == desired.nullable,
        "convert nullability separately"
    );
    ensure!(
        old.default.is_none(),
        "conversion of a column with a default is unsupported"
    );
    let f = expression(
        ctx.options.forward.as_ref(),
        "forward",
        Some(&format!("NEW.{}", qi(column))),
    )?;
    let r = expression(
        ctx.options.reverse.as_ref(),
        "reverse",
        Some(&format!("NEW.{}", qi(shadow))),
    )?;
    result.changed_columns.push(column.to_owned());
    let a = qi(column);
    let b = qi(shadow);
    let m = qi(marker);
    let body = format!("IF TG_OP = 'INSERT' THEN IF NEW.{a} IS NULL AND NEW.{b} IS NOT NULL THEN NEW.{a} := ({r}); ELSIF NEW.{b} IS NULL THEN NEW.{b} := ({f}); END IF; ELSIF NEW.{a} IS DISTINCT FROM OLD.{a} AND NEW.{b} IS DISTINCT FROM OLD.{b} THEN NULL; ELSIF NEW.{a} IS DISTINCT FROM OLD.{a} THEN NEW.{b} := ({f}); ELSIF NEW.{b} IS DISTINCT FROM OLD.{b} THEN NEW.{a} := ({r}); ELSIF NOT OLD.{m} THEN NEW.{b} := ({f}); END IF; IF NEW.{a} IS DISTINCT FROM ({r}) OR NEW.{b} IS DISTINCT FROM ({f}) THEN RAISE EXCEPTION 'conversion does not round trip'; END IF; NEW.{m} := true; RETURN NEW;");
    result.details.push(format!("{}: text -> uuid; forward {}; reverse {}; validate both directions; rollback before complete", column, ctx.options.forward.as_ref().unwrap(), ctx.options.reverse.as_ref().unwrap()));
    Ok(CopyRule {
        body,
        validation: format!("NOT t.{m} OR t.{a} IS DISTINCT FROM t.{b}::text OR t.{b} IS DISTINCT FROM t.{a}::uuid"),
        handler: " EXCEPTION WHEN data_exception THEN RAISE EXCEPTION USING ERRCODE = '22000', MESSAGE = 'conversion failed';",
    })
}

pub(super) async fn plan(ctx: &mut Context<'_>) -> Result<Plan> {
    let mut candidates = ctx.migration.ops.iter().filter_map(|op| match op {
        MigrationOp::AlterColumn {
            table,
            column,
            changes,
        } if changes.data_type.is_some() => {
            Some((table.clone(), column.clone(), CopyKind::Convert))
        }
        MigrationOp::AddColumn { table, column } if !column.nullable => {
            Some((table.clone(), column.name.clone(), CopyKind::Required))
        }
        _ => None,
    });
    let Some(candidate) = candidates.next().filter(|_| candidates.next().is_none()) else {
        anyhow::bail!("copy requires exactly one conversion or required-column addition")
    };
    let (name, column, kind) = &candidate;
    let key = check_table(
        ctx,
        name,
        match kind {
            CopyKind::Required => None,
            CopyKind::Convert => Some(column),
        },
    )
    .await?;
    ensure!(
        ctx.migration.ops.iter().all(|op| match op {
            MigrationOp::AlterColumn {
                table, column: c, ..
            } => *kind == CopyKind::Convert && table == name && c == column,
            MigrationOp::AddColumn { table, column: c } =>
                *kind == CopyKind::Required && table == name && c.name == *column,
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Column,
                schema,
                name: t,
                column: Some(c),
                ..
            } => schema == &name.schema && t == &name.name && c == column,
            _ => false,
        }),
        "copy must be the only schema change; split these operations: {:?}",
        ctx.migration.ops
    );
    match kind {
        CopyKind::Required => ensure!(
            ctx.options.forward.is_none() && ctx.options.reverse.is_none(),
            "conversion rules are not used for required columns"
        ),
        CopyKind::Convert => ensure!(
            ctx.options.populate.is_none(),
            "populate is not used for conversions"
        ),
    }
    let current = table(&ctx.migration.current_schema.tables, name)?;
    let target = table(&ctx.migration.target_schema.tables, name)?;
    let desired = target
        .columns
        .get(column)
        .context("target column missing")?
        .clone();
    ensure!(
        desired.generated.is_none(),
        "copy does not support generated columns"
    );
    let relation = q(&name.schema, &name.name);
    let short = ctx.version.strip_prefix("pgmold_v_").unwrap_or(ctx.version);
    let shadow = format!("pgmold_{short}_value");
    let marker = format!("pgmold_{short}_copied");
    let trigger = format!("pgmold_{short}_sync");
    let function = q("_pgmold", &trigger);
    let constraint = format!("pgmold_{short}_required");
    ensure!(
        !current.columns.contains_key(&shadow) && !current.columns.contains_key(&marker),
        "copy column name already exists"
    );
    let mut result = Plan {
        kind: match kind {
            CopyKind::Required => Kind::Required,
            CopyKind::Convert => Kind::Convert,
        },
        schema: name.schema.clone(),
        table: name.name.clone(),
        rollback_until: match kind {
            CopyKind::Required => RollbackUntil::Ready,
            CopyKind::Convert => RollbackUntil::Complete,
        },
        ..Default::default()
    };
    let value_column = match kind {
        CopyKind::Required => column.clone(),
        CopyKind::Convert => shadow.clone(),
    };
    let mut added = desired.clone();
    added.name = value_column.clone();
    if let Some(default) = &desired.default {
        check_expression(ctx.db, default, &column_type_sql(&added))
            .await
            .context("invalid target default")?;
    }
    result.internal_columns.push(marker.clone());
    if *kind == CopyKind::Convert {
        result.internal_columns.push(shadow.clone());
    }
    result.internal_triggers.push(trigger.clone());
    let rule = match kind {
        CopyKind::Required => {
            required_rule(
                ctx.db,
                ctx.options.populate.as_ref(),
                &mut result,
                column,
                &added,
                &marker,
            )
            .await?
        }
        CopyKind::Convert => conversion_rule(
            ctx,
            &mut result,
            current,
            &desired,
            column,
            &shadow,
            &marker,
        )?,
    };
    let body = lit(&format!("BEGIN {}{} END;", rule.body, rule.handler));
    result.install.push(format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS {body}"
    ));
    result.install.push(format!(
        "{}, ADD COLUMN {} boolean NOT NULL DEFAULT false",
        add_column(name, added).trim_end_matches(';'),
        qi(&marker)
    ));
    result.install.push(format!("CREATE TRIGGER {} BEFORE INSERT OR UPDATE ON {relation} FOR EACH ROW EXECUTE FUNCTION {function}()", qi(&trigger)));
    if *kind == CopyKind::Convert {
        copy_grants(ctx.db, &mut result, &relation, column, &shadow).await?;
    }
    if !desired.nullable {
        result.install.push(format!(
            "ALTER TABLE {relation} ADD CONSTRAINT {} CHECK ({} IS NOT NULL) NOT VALID",
            qi(&constraint),
            qi(&value_column)
        ));
        result.internal_constraints.push(constraint.clone());
        result.validate.push(format!(
            "ALTER TABLE {relation} VALIDATE CONSTRAINT {}",
            qi(&constraint)
        ));
    }
    result.batch = Some(batch_sql(&relation, &key, &marker, ctx.options.batch_size));
    let validation = lit(&format!("BEGIN IF EXISTS (SELECT 1 FROM {relation} AS t WHERE {}) THEN RAISE EXCEPTION 'copy validation failed'; END IF; END;", rule.validation));
    result.validate.push(format!("DO {validation}"));
    let mut columns = Vec::new();
    let order = if target.column_order.is_empty() {
        target.columns.keys().cloned().collect::<Vec<_>>()
    } else {
        target.column_order.clone()
    };
    for col in order {
        columns.push((
            if *kind == CopyKind::Convert && col == *column {
                shadow.clone()
            } else {
                col.clone()
            },
            col,
        ));
    }
    let views = views::plan(
        ctx,
        name,
        &name.name,
        &columns,
        desired.default.as_deref().map(|d| (column.as_str(), d)),
    )
    .await?;
    result.version_schemas = views.schemas;
    result.expose = views.expose;
    let drop_views = views.cleanup;
    match kind {
        CopyKind::Required => {
            complete_required(&mut result, &relation, column, &constraint, &desired)
        }
        CopyKind::Convert => {
            let current = table(&ctx.migration.current_schema.tables, name)?;
            let target = table(&ctx.migration.target_schema.tables, name)?;
            let conversion = Conversion {
                name,
                current,
                target,
                desired: &desired,
                shadow: &shadow,
                constraint: &constraint,
                short,
            };
            complete_conversion(ctx.db, &mut result, conversion).await?;
        }
    }
    if let Some(comment) = &desired.comment {
        result.complete.push(format!(
            "COMMENT ON COLUMN {}.{} IS {}",
            relation,
            qi(column),
            lit(comment)
        ));
    }
    result
        .complete
        .push(format!("DROP TRIGGER {} ON {relation}", qi(&trigger)));
    result.complete.push(format!("DROP FUNCTION {function}()"));
    result.complete.push(format!(
        "ALTER TABLE {relation} DROP COLUMN {}",
        qi(&marker)
    ));
    result.rollback.extend(drop_views.clone());
    result.rollback.push(format!(
        "DROP TRIGGER IF EXISTS {} ON {relation}",
        qi(&trigger)
    ));
    result
        .rollback
        .push(format!("DROP FUNCTION IF EXISTS {function}()"));
    result.rollback.push(format!(
        "ALTER TABLE {relation} DROP COLUMN IF EXISTS {}",
        qi(&value_column)
    ));
    result.rollback.push(format!(
        "ALTER TABLE {relation} DROP COLUMN IF EXISTS {}",
        qi(&marker)
    ));
    result.cleanup = drop_views;
    Ok(result)
}

async fn copy_grants(
    db: &mut sqlx::PgConnection,
    result: &mut Plan,
    relation: &str,
    column: &str,
    shadow: &str,
) -> Result<()> {
    let acl = sqlx::query("SELECT CASE WHEN x.grantee = 0 THEN NULL ELSE r.rolname::text END AS grantee, x.privilege_type::text AS privilege, x.is_grantable, x.grantor = current_user::pg_catalog.regrole AS own_grant FROM pg_catalog.pg_attribute a CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x LEFT JOIN pg_catalog.pg_roles r ON r.oid=x.grantee WHERE a.attrelid=$1::pg_catalog.regclass AND a.attname=$2")
        .bind(relation).bind(column).fetch_all(db).await?;
    for grant in acl {
        let role: Option<String> = grant.try_get("grantee")?;
        let privilege: String = grant.try_get("privilege")?;
        let grantable: bool = grant.try_get("is_grantable")?;
        let own_grant: bool = grant.try_get("own_grant")?;
        ensure!(
            own_grant,
            "copy cannot preserve column grants made by another grantor"
        );
        result.install.push(format!(
            "GRANT {privilege} ({}) ON TABLE {relation} TO {}{}",
            qi(shadow),
            role.as_deref().map(qi).unwrap_or_else(|| "PUBLIC".into()),
            if grantable { " WITH GRANT OPTION" } else { "" }
        ));
    }
    Ok(())
}

fn complete_required(
    result: &mut Plan,
    relation: &str,
    column: &str,
    constraint: &str,
    desired: &Column,
) {
    if let Some(default) = &desired.default {
        result.expose.push(format!(
            "ALTER TABLE {relation} ALTER COLUMN {} SET DEFAULT {default}",
            qi(column)
        ));
    }
    result.complete.push(format!(
        "ALTER TABLE {relation} ALTER COLUMN {} SET NOT NULL",
        qi(column)
    ));
    result.complete.push(format!(
        "ALTER TABLE {relation} DROP CONSTRAINT {}",
        qi(constraint)
    ));
}

struct Conversion<'a> {
    name: &'a QualifiedName,
    current: &'a Table,
    target: &'a Table,
    desired: &'a Column,
    shadow: &'a str,
    constraint: &'a str,
    short: &'a str,
}

async fn complete_conversion(
    db: &mut sqlx::PgConnection,
    result: &mut Plan,
    conversion: Conversion<'_>,
) -> Result<()> {
    let Conversion {
        name,
        current,
        target,
        desired,
        shadow,
        constraint,
        short,
    } = conversion;
    let column = desired.name.as_str();
    let relation = q(&name.schema, &name.name);
    let dependent_indexes: Vec<String> = sqlx::query_scalar("SELECT DISTINCT c.relname::text FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_attribute a ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid JOIN pg_catalog.pg_class c ON c.oid=d.objid AND c.relkind='i' WHERE d.classid='pg_catalog.pg_class'::pg_catalog.regclass AND d.refclassid='pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjid=$1::pg_catalog.regclass AND a.attname=$2")
        .bind(&relation).bind(column).fetch_all(&mut *db).await?;
    for dependent in &dependent_indexes {
        ensure!(
            current
                .indexes
                .iter()
                .any(|i| &i.name == dependent && i.columns.iter().any(|c| c == column)),
            "copy does not support expression or predicate index dependencies"
        );
    }
    let mut replacements = Vec::new();
    for old_index in &current.indexes {
        if !old_index.columns.iter().any(|c| c == column) {
            continue;
        }
        ensure!(
            !old_index.is_constraint
                && old_index.predicate.is_none()
                && old_index
                    .columns
                    .iter()
                    .all(|c| current.columns.contains_key(c)),
            "copy supports only simple non-constraint indexes"
        );
        let target_index = target
            .indexes
            .iter()
            .find(|i| i.name == old_index.name)
            .context("index changed during conversion")?;
        ensure!(target_index == old_index, "index changed during conversion");
        index::verify_simple(db, name, old_index).await?;
        let mut replacement = old_index.clone();
        replacement.name = format!("pgmold_{}_idx_{}", short, replacements.len());
        let available: bool = sqlx::query_scalar("SELECT pg_catalog.to_regclass($1) IS NULL")
            .bind(q(&name.schema, &replacement.name))
            .fetch_one(&mut *db)
            .await?;
        ensure!(available, "replacement index name already exists");
        for key in &mut replacement.columns {
            if key == column {
                shadow.clone_into(key);
            }
        }
        result.indexes.push(index::build(name, &replacement)?);
        replacements.push((replacement.name, old_index.name.clone()));
    }
    result
        .complete
        .push(format!("ALTER TABLE {relation} DROP COLUMN {}", qi(column)));
    result.complete.push(format!(
        "ALTER TABLE {relation} RENAME COLUMN {} TO {}",
        qi(shadow),
        qi(column)
    ));
    for (new, old) in replacements {
        result.complete.push(format!(
            "ALTER INDEX {} RENAME TO {}",
            q(&name.schema, &new),
            qi(&old)
        ));
    }
    if !desired.nullable {
        result.complete.push(format!(
            "ALTER TABLE {relation} ALTER COLUMN {} SET NOT NULL",
            qi(column)
        ));
        result.complete.push(format!(
            "ALTER TABLE {relation} DROP CONSTRAINT {}",
            qi(constraint)
        ));
    }
    if let Some(default) = &desired.default {
        result.complete.push(format!(
            "ALTER TABLE {relation} ALTER COLUMN {} SET DEFAULT {default}",
            qi(column)
        ));
    }
    Ok(())
}

fn column_type_sql(column: &Column) -> String {
    crate::pg::sqlgen::format_pg_type(&column.data_type)
}
