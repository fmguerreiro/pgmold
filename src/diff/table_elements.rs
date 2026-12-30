use crate::model::{CheckConstraint, Column, Index, Policy, QualifiedName, Rule, Table};
use crate::util::{
    expressions_semantically_equal, optional_expressions_equal, views_semantically_equal,
};

use super::{ColumnChanges, MigrationOp, PolicyChanges};

pub(super) fn diff_exclusion_constraints(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    for to_constraint in &to_table.exclusion_constraints {
        let matching_from = from_table
            .exclusion_constraints
            .iter()
            .find(|ec| ec.name == to_constraint.name);

        match matching_from {
            Some(from_constraint) => {
                if from_constraint != to_constraint {
                    ops.push(MigrationOp::DropExclusionConstraint {
                        table: qualified_table_name.clone(),
                        constraint_name: from_constraint.name.clone(),
                    });
                    ops.push(MigrationOp::AddExclusionConstraint {
                        table: qualified_table_name.clone(),
                        exclusion_constraint: to_constraint.clone(),
                    });
                }
            }
            None => {
                ops.push(MigrationOp::AddExclusionConstraint {
                    table: qualified_table_name.clone(),
                    exclusion_constraint: to_constraint.clone(),
                });
            }
        }
    }

    for from_constraint in &from_table.exclusion_constraints {
        if !to_table
            .exclusion_constraints
            .iter()
            .any(|ec| ec.name == from_constraint.name)
        {
            ops.push(MigrationOp::DropExclusionConstraint {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
                constraint_name: from_constraint.name.clone(),
            });
        }
    }

    ops
}

pub(super) fn diff_columns(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    for (name, column) in &to_table.columns {
        if let Some(from_column) = from_table.columns.get(name) {
            if is_unmanaged_generated_column(from_column, column) {
                continue;
            }
            if generated_expression_changed(from_column, column) {
                ops.push(MigrationOp::DropColumn {
                    table: QualifiedName::new(&from_table.schema, &from_table.name),
                    column: name.clone(),
                });
                ops.push(MigrationOp::AddColumn {
                    table: qualified_table_name.clone(),
                    column: column.clone(),
                });
            } else {
                let changes = compute_column_changes(from_column, column);
                if changes.has_changes() {
                    ops.push(MigrationOp::AlterColumn {
                        table: qualified_table_name.clone(),
                        column: name.clone(),
                        changes,
                    });
                }
            }
        } else {
            ops.push(MigrationOp::AddColumn {
                table: qualified_table_name.clone(),
                column: column.clone(),
            });
        }
    }

    for name in from_table.columns.keys() {
        if !to_table.columns.contains_key(name) {
            ops.push(MigrationOp::DropColumn {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
                column: name.clone(),
            });
        }
    }

    ops
}

fn generated_expression_changed(from: &Column, to: &Column) -> bool {
    !optional_expressions_equal(&from.generated, &to.generated)
}

// Source-silent means the column's generation aspect is unmanaged: never emit
// destructive DDL (DROP+ADD) or ALTER COLUMN ops against a DB-side generated
// column just because the source doesn't repeat the GENERATED clause.
// PostgreSQL rejects ALTER COLUMN TYPE/SET NOT NULL/SET DEFAULT on generated
// columns anyway, so any emission here is unsafe.
// TODO: if a user genuinely needs to convert a generated column back to plain,
// they have no way to express that intent through the source schema today.
fn is_unmanaged_generated_column(from: &Column, to: &Column) -> bool {
    from.generated.is_some() && to.generated.is_none()
}

pub(super) fn compute_column_changes(from: &Column, to: &Column) -> ColumnChanges {
    ColumnChanges {
        data_type: (from.data_type != to.data_type).then(|| to.data_type.clone()),
        nullable: (from.nullable != to.nullable).then_some(to.nullable),
        default: (!optional_expressions_equal(&from.default, &to.default))
            .then(|| to.default.clone()),
    }
}

pub(super) fn diff_primary_keys(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    match (&from_table.primary_key, &to_table.primary_key) {
        (None, Some(pk)) => {
            ops.push(MigrationOp::AddPrimaryKey {
                table: qualified_table_name,
                primary_key: pk.clone(),
            });
        }
        (Some(_), None) => {
            ops.push(MigrationOp::DropPrimaryKey {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
            });
        }
        (Some(from_pk), Some(to_pk)) if from_pk != to_pk => {
            ops.push(MigrationOp::DropPrimaryKey {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
            });
            ops.push(MigrationOp::AddPrimaryKey {
                table: qualified_table_name,
                primary_key: to_pk.clone(),
            });
        }
        _ => {}
    }

    ops
}

/// Canonical equality check for indexes — use this instead of derived `==`.
/// Uses AST-based comparison for columns and predicates to handle PostgreSQL's
/// normalization (e.g., adding ::character varying casts, explicit enum casts).
pub(super) fn indexes_semantically_equal(from: &Index, to: &Index) -> bool {
    from.name == to.name
        && from.columns.len() == to.columns.len()
        && from
            .columns
            .iter()
            .zip(to.columns.iter())
            .all(|(a, b)| a == b || expressions_semantically_equal(a, b))
        && from.unique == to.unique
        && from.index_type == to.index_type
        && from.is_constraint == to.is_constraint
        && optional_expressions_equal(&from.predicate, &to.predicate)
}

pub(super) fn diff_indexes(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    diff_index_lists(
        &QualifiedName::new(&from_table.schema, &from_table.name),
        &QualifiedName::new(&to_table.schema, &to_table.name),
        &from_table.indexes,
        &to_table.indexes,
    )
}

/// Diffs two index lists belonging to the same relation (a table or a partition
/// child). Adds target the `to` relation; drops target the `from` relation,
/// matching `diff_indexes`. Shared so partition children get the same index
/// reconciliation as tables.
pub(super) fn diff_index_lists(
    from_name: &QualifiedName,
    to_name: &QualifiedName,
    from_indexes: &[Index],
    to_indexes: &[Index],
) -> Vec<MigrationOp> {
    let mut ops = Vec::new();

    for index in to_indexes {
        let existing = from_indexes.iter().find(|i| i.name == index.name);
        match existing {
            None => {
                ops.push(MigrationOp::AddIndex {
                    table: to_name.clone(),
                    index: index.clone(),
                });
            }
            Some(from_index) if !indexes_semantically_equal(from_index, index) => {
                ops.push(drop_index_op(from_name.clone(), from_index));
                ops.push(MigrationOp::AddIndex {
                    table: to_name.clone(),
                    index: index.clone(),
                });
            }
            _ => {}
        }
    }

    for index in from_indexes {
        if !to_indexes.iter().any(|i| i.name == index.name) {
            ops.push(drop_index_op(from_name.clone(), index));
        }
    }

    ops
}

fn drop_index_op(table: QualifiedName, index: &Index) -> MigrationOp {
    if index.is_constraint {
        MigrationOp::DropUniqueConstraint {
            table,
            constraint_name: index.name.clone(),
        }
    } else {
        MigrationOp::DropIndex {
            table,
            index_name: index.name.clone(),
        }
    }
}

pub(super) fn diff_foreign_keys(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    for foreign_key in &to_table.foreign_keys {
        match from_table
            .foreign_keys
            .iter()
            .find(|fk| fk.name == foreign_key.name)
        {
            Some(from_fk) => {
                // PostgreSQL has no ALTER for a foreign key's shape, so a changed
                // target, column list, or referential action is a drop then an add.
                // Raw equality is safe here (unlike check constraints, which need
                // semantically_equals): referential actions are the same enum on
                // both sides, the column lists are plain identifiers with no
                // expression folding, and referenced_schema defaults to "public"
                // to match introspection.
                if from_fk != foreign_key {
                    ops.push(MigrationOp::DropForeignKey {
                        table: qualified_table_name.clone(),
                        foreign_key_name: from_fk.name.clone(),
                    });
                    ops.push(MigrationOp::AddForeignKey {
                        table: qualified_table_name.clone(),
                        foreign_key: foreign_key.clone(),
                    });
                }
            }
            None => {
                ops.push(MigrationOp::AddForeignKey {
                    table: qualified_table_name.clone(),
                    foreign_key: foreign_key.clone(),
                });
            }
        }
    }

    for foreign_key in &from_table.foreign_keys {
        if !to_table
            .foreign_keys
            .iter()
            .any(|fk| fk.name == foreign_key.name)
        {
            ops.push(MigrationOp::DropForeignKey {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
                foreign_key_name: foreign_key.name.clone(),
            });
        }
    }

    ops
}

pub(super) fn diff_check_constraints(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    diff_check_constraint_lists(
        &QualifiedName::new(&from_table.schema, &from_table.name),
        &QualifiedName::new(&to_table.schema, &to_table.name),
        &from_table.check_constraints,
        &to_table.check_constraints,
    )
}

/// Diffs two check-constraint lists belonging to the same relation (a table or
/// a partition child). A changed constraint becomes a drop then an add because
/// PostgreSQL has no in-place ALTER for a CHECK expression. Shared so partition
/// children get the same reconciliation as tables.
pub(super) fn diff_check_constraint_lists(
    from_name: &QualifiedName,
    to_name: &QualifiedName,
    from_checks: &[CheckConstraint],
    to_checks: &[CheckConstraint],
) -> Vec<MigrationOp> {
    let mut ops = Vec::new();

    for to_constraint in to_checks {
        let matching_from = from_checks.iter().find(|cc| cc.name == to_constraint.name);

        match matching_from {
            Some(from_constraint) => {
                if !from_constraint.semantically_equals(to_constraint) {
                    ops.push(MigrationOp::DropCheckConstraint {
                        table: from_name.clone(),
                        constraint_name: from_constraint.name.clone(),
                    });
                    ops.push(MigrationOp::AddCheckConstraint {
                        table: to_name.clone(),
                        check_constraint: to_constraint.clone(),
                    });
                }
            }
            None => {
                ops.push(MigrationOp::AddCheckConstraint {
                    table: to_name.clone(),
                    check_constraint: to_constraint.clone(),
                });
            }
        }
    }

    for from_constraint in from_checks {
        if !to_checks.iter().any(|cc| cc.name == from_constraint.name) {
            ops.push(MigrationOp::DropCheckConstraint {
                table: from_name.clone(),
                constraint_name: from_constraint.name.clone(),
            });
        }
    }

    ops
}

pub(super) fn diff_rls(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    if !from_table.row_level_security && to_table.row_level_security {
        ops.push(MigrationOp::EnableRls {
            table: qualified_table_name,
        });
    } else if from_table.row_level_security && !to_table.row_level_security {
        ops.push(MigrationOp::DisableRls {
            table: qualified_table_name,
        });
    }

    ops
}

pub(super) fn diff_force_rls(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    if !from_table.force_row_level_security && to_table.force_row_level_security {
        ops.push(MigrationOp::ForceRls {
            table: qualified_table_name,
        });
    } else if from_table.force_row_level_security && !to_table.force_row_level_security {
        ops.push(MigrationOp::NoForceRls {
            table: qualified_table_name,
        });
    }

    ops
}

pub(super) fn diff_policies(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    for policy in &to_table.policies {
        if let Some(from_policy) = from_table.policies.iter().find(|p| p.name == policy.name) {
            let changes = compute_policy_changes(from_policy, policy);
            if changes.has_changes() {
                ops.push(MigrationOp::AlterPolicy {
                    table: qualified_table_name.clone(),
                    name: policy.name.clone(),
                    changes,
                });
            }
        } else {
            ops.push(MigrationOp::CreatePolicy(policy.clone()));
        }
    }

    for policy in &from_table.policies {
        if !to_table.policies.iter().any(|p| p.name == policy.name) {
            ops.push(MigrationOp::DropPolicy {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
                name: policy.name.clone(),
            });
        }
    }

    ops
}

pub(super) fn compute_policy_changes(from: &Policy, to: &Policy) -> PolicyChanges {
    let roles_changed = from.roles != to.roles
        && (from.roles.iter().any(|role| !to.roles.contains(role))
            || to.roles.iter().any(|role| !from.roles.contains(role)));
    PolicyChanges {
        roles: roles_changed.then(|| to.roles.clone()),
        using_expr: (!optional_expressions_equal(&from.using_expr, &to.using_expr))
            .then(|| to.using_expr.clone()),
        check_expr: (!optional_expressions_equal(&from.check_expr, &to.check_expr))
            .then(|| to.check_expr.clone()),
    }
}

/// PostgreSQL only supports `ALTER RULE ... RENAME TO`; a rule's event,
/// condition, or action can only change via drop and recreate. A rule is
/// therefore either unchanged or replaced wholesale, never altered in place.
pub(super) fn diff_rules(from_table: &Table, to_table: &Table) -> Vec<MigrationOp> {
    let mut ops = Vec::new();
    let qualified_table_name = QualifiedName::new(&to_table.schema, &to_table.name);

    for rule in &to_table.rules {
        match from_table.rules.iter().find(|r| r.name == rule.name) {
            Some(from_rule) if rules_semantically_equal(from_rule, rule) => {}
            Some(_) => {
                ops.push(MigrationOp::DropRule {
                    table: qualified_table_name.clone(),
                    name: rule.name.clone(),
                });
                ops.push(MigrationOp::CreateRule(rule.clone()));
            }
            None => {
                ops.push(MigrationOp::CreateRule(rule.clone()));
            }
        }
    }

    for rule in &from_table.rules {
        if !to_table.rules.iter().any(|r| r.name == rule.name) {
            ops.push(MigrationOp::DropRule {
                table: QualifiedName::new(&from_table.schema, &from_table.name),
                name: rule.name.clone(),
            });
        }
    }

    ops
}

fn rules_semantically_equal(from: &Rule, to: &Rule) -> bool {
    from.event == to.event
        && from.instead == to.instead
        && optional_expressions_equal(&from.condition, &to.condition)
        && rule_actions_semantically_equal(&from.actions, &to.actions)
}

/// Compares two rule action bodies by joining each into a single `;`-terminated
/// statement sequence and reusing the multi-statement comparison view
/// definitions already rely on (`views_semantically_equal`), rather than
/// writing a second SQL-statement normalizer.
fn rule_actions_semantically_equal(from: &[String], to: &[String]) -> bool {
    if from.is_empty() || to.is_empty() {
        return from.is_empty() == to.is_empty();
    }
    let from_sql = join_rule_actions(from);
    let to_sql = join_rule_actions(to);
    views_semantically_equal(&from_sql, &to_sql)
}

fn join_rule_actions(actions: &[String]) -> String {
    actions
        .iter()
        .map(|action| {
            if action.trim_end().ends_with(';') {
                action.clone()
            } else {
                format!("{action};")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}
