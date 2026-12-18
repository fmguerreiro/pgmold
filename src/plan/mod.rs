use std::collections::{BTreeMap, HashMap, HashSet};

use crate::diff::{
    diff_with_renames, planner::plan_migration_checked, validate_rename_destinations, DiffOptions,
    MigrationOp, Rename,
};
use crate::filter::{filter_by_target_schemas, filter_schema, Filter};
use crate::lint::LintResult;
use crate::model::{QualifiedName, Schema};
use crate::pg::connection::PgConnection;
use crate::pg::introspect::introspect_schema;
use crate::provider::load_schema_from_sources;
use crate::util::{Result, SchemaError};

/// The resolved schemas and computed migration operations from a plan pass.
///
/// Carries both the ops and the filtered schemas so callers can pass them
/// directly to validation or apply steps without re-introspecting.
#[derive(Debug)]
pub struct MigrationPlan {
    pub ops: Vec<MigrationOp>,
    pub rename_warnings: Vec<LintResult>,
    /// The filtered current database schema.
    pub current_schema: Schema,
    /// The filtered target (desired) schema.
    pub target_schema: Schema,
}

/// Options that control how the diff is computed.
#[derive(Debug, Default)]
pub struct PlanOptions {
    pub manage_ownership: bool,
    pub manage_grants: bool,
    pub excluded_grant_roles: HashSet<String>,
    pub include_extension_objects: bool,
    pub exclude_unmanaged_partitions: bool,
    pub renames: Vec<Rename>,
    pub reverse: bool,
}

/// Load the desired schema from `schema_sources`, introspect the current
/// database state, apply the given `filter` and `target_schemas` constraints,
/// then compute and return the ordered migration operations.
///
/// This covers the shared sequence used by both `plan` and `apply` CLI commands.
pub async fn compute_migration_plan(
    schema_sources: &[String],
    connection: &PgConnection,
    target_schemas: &[String],
    filter: &Filter,
    options: &PlanOptions,
) -> Result<MigrationPlan> {
    let raw_target = load_schema_from_sources(schema_sources)?;
    let target_schema = filter_schema(
        &filter_by_target_schemas(&raw_target, target_schemas),
        filter,
    );

    let raw_current = introspect_schema(
        connection,
        target_schemas,
        options.include_extension_objects,
    )
    .await?;
    let mut current_schema = filter_schema(&raw_current, filter);
    if options.exclude_unmanaged_partitions {
        let renamed: HashMap<_, _> = options
            .renames
            .iter()
            .filter_map(Rename::table_names)
            .collect();
        crate::filter::retain_managed_partitions(
            &mut current_schema,
            &target_schema,
            |schema, name| renamed.get(&(schema, name)).copied(),
        );
    }

    let diff_options = DiffOptions {
        manage_ownership: options.manage_ownership,
        manage_grants: options.manage_grants,
        excluded_grant_roles: &options.excluded_grant_roles,
    };
    let live_relations = if options.renames.is_empty() {
        None
    } else {
        Some(read_rename_namespace(connection, &current_schema, &options.renames).await?)
    };
    let (ops, rename_warnings) = diff_with_renames(
        &current_schema,
        &target_schema,
        &options.renames,
        &diff_options,
        options.reverse,
        live_relations.as_ref(),
    )?;
    if options.reverse {
        validate_rename_destinations(&raw_target, &ops)?;
    }
    let ops =
        plan_migration_checked(ops).map_err(|e| SchemaError::ValidationError(e.to_string()))?;

    let (current_schema, target_schema) = if options.reverse {
        (target_schema, current_schema)
    } else {
        (current_schema, target_schema)
    };
    Ok(MigrationPlan {
        ops,
        rename_warnings,
        current_schema,
        target_schema,
    })
}

async fn read_rename_namespace(
    connection: &PgConnection,
    current: &Schema,
    renames: &[Rename],
) -> Result<BTreeMap<QualifiedName, bool>> {
    let mut names = HashSet::new();
    let mut renames_columns = false;
    for rename in renames {
        let (from, to) = rename.catalog_names();
        names.insert(from);
        if let Some(to) = to {
            names.insert(to);
        } else {
            renames_columns = true;
        }
    }
    if renames_columns && !current.views.is_empty() {
        names.extend(
            current
                .partitions
                .values()
                .map(|partition| partition.name.as_str()),
        );
    }
    let names: Vec<_> = names.into_iter().collect();
    // The deparser only omits a schema if this relation is visible on the search path.
    let rows: Vec<(String, String, Option<bool>)> = sqlx::query_as(
        "SELECT n.nspname::text, c.relname::text, pg_catalog.pg_table_is_visible(c.oid)
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relname = ANY($1::name[])
         UNION ALL
         SELECT n.nspname::text, t.typname::text, NULL
         FROM pg_catalog.pg_type t
         JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
         WHERE t.typname = ANY($1::name[])
           AND t.typrelid = 0
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type base WHERE base.typarray = t.oid)",
    )
    .bind(names)
    .fetch_all(connection.pool())
    .await
    .map_err(|e| SchemaError::DatabaseError(format!("Failed to check rename names: {e}")))?;
    let mut relations = BTreeMap::new();
    for (schema, name, visible) in rows {
        if let Some(visible) = visible {
            relations.insert(QualifiedName { schema, name }, visible);
        } else if renames
            .iter()
            .filter_map(Rename::table_names)
            .any(|((ns, _), to)| ns == schema && to == name)
        {
            return Err(SchemaError::ValidationError(format!(
                "Invalid rename destination {schema}.{name} is already occupied by a type"
            )));
        }
    }
    Ok(relations)
}

#[cfg(test)]
mod tests {
    use crate::diff::MigrationOp;

    use super::*;

    #[test]
    fn migration_plan_exposes_ops_and_schemas() {
        let plan = MigrationPlan {
            ops: vec![MigrationOp::DropTable("t".to_string())],
            rename_warnings: Vec::new(),
            current_schema: Schema::default(),
            target_schema: Schema::default(),
        };
        assert_eq!(plan.ops.len(), 1);
        assert!(matches!(plan.ops[0], MigrationOp::DropTable(_)));
    }

    #[test]
    fn plan_options_default_disables_ownership_and_grants() {
        let options = PlanOptions::default();
        assert!(!options.manage_ownership);
        assert!(!options.manage_grants);
        assert!(options.excluded_grant_roles.is_empty());
        assert!(!options.include_extension_objects);
    }
}
