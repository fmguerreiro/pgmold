use crate::diff::MigrationOp;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockLevel {
    AccessExclusive,
    ShareRowExclusive,
    ShareUpdateExclusive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockWarning {
    pub operation: String,
    pub table: String,
    pub lock_level: LockLevel,
    pub message: String,
}

pub fn detect_lock_hazards(ops: &[MigrationOp]) -> Vec<LockWarning> {
    let mut warnings = Vec::new();

    for op in ops {
        match op {
            MigrationOp::DropTable(table) => {
                warnings.push(LockWarning {
                    operation: "DropTable".to_string(),
                    table: table.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!("DROP TABLE acquires ACCESS EXCLUSIVE lock on table {table}"),
                });
            }
            MigrationOp::RenameTable { schema, from, .. } => {
                let table = format!("{schema}.{from}");
                warnings.push(LockWarning {
                    operation: "RenameTable".to_string(),
                    message: format!(
                        "ALTER TABLE RENAME acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                    table,
                    lock_level: LockLevel::AccessExclusive,
                });
            }
            MigrationOp::RenameColumn { table, from, .. } => {
                warnings.push(LockWarning {
                    operation: "RenameColumn".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!("RENAME COLUMN acquires ACCESS EXCLUSIVE lock on table {table} (column {from})"),
                });
            }
            MigrationOp::RenameIndex { table, from, .. } => {
                warnings.push(LockWarning {
                    operation: "RenameIndex".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::ShareUpdateExclusive,
                    message: format!("ALTER INDEX RENAME acquires SHARE UPDATE EXCLUSIVE lock on index {}.{from}", table.schema),
                });
            }
            MigrationOp::DropColumn { table, column } => {
                warnings.push(LockWarning {
                    operation: "DropColumn".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP COLUMN acquires ACCESS EXCLUSIVE lock on table {table} (column {column})"
                    ),
                });
            }
            MigrationOp::AlterColumn {
                table,
                column,
                changes,
            } if changes.data_type.is_some() || changes.nullable == Some(false) => {
                warnings.push(LockWarning {
                    operation: "AlterColumn".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER COLUMN acquires ACCESS EXCLUSIVE lock on table {table} (column {column})"
                    ),
                });
            }
            MigrationOp::DetachColumnDomain { table, column, .. } => {
                warnings.push(LockWarning {
                    operation: "DetachColumnDomain".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER COLUMN TYPE acquires ACCESS EXCLUSIVE lock on table {table} (column {column}, detaching from domain for recreate)"
                    ),
                });
            }
            MigrationOp::ReattachColumnDomain { table, column, .. } => {
                warnings.push(LockWarning {
                    operation: "ReattachColumnDomain".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER COLUMN TYPE acquires ACCESS EXCLUSIVE lock on table {table} (column {column}, reattaching recreated domain)"
                    ),
                });
            }
            MigrationOp::AddIndex { table, .. } => {
                warnings.push(LockWarning {
                    operation: "AddIndex".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "CREATE INDEX acquires ACCESS EXCLUSIVE lock on table {table} (use CREATE INDEX CONCURRENTLY to avoid blocking)"
                    ),
                });
            }
            MigrationOp::AddPrimaryKey { table, .. } => {
                warnings.push(LockWarning {
                    operation: "AddPrimaryKey".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ADD PRIMARY KEY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DropPrimaryKey { table } => {
                warnings.push(LockWarning {
                    operation: "DropPrimaryKey".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP PRIMARY KEY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::AddForeignKey { table, .. } => {
                warnings.push(LockWarning {
                    operation: "AddForeignKey".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ADD FOREIGN KEY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DropForeignKey { table, .. } => {
                warnings.push(LockWarning {
                    operation: "DropForeignKey".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP FOREIGN KEY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::AddCheckConstraint { table, .. } => {
                warnings.push(LockWarning {
                    operation: "AddCheckConstraint".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ADD CHECK CONSTRAINT acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DropCheckConstraint { table, .. } => {
                warnings.push(LockWarning {
                    operation: "DropCheckConstraint".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP CHECK CONSTRAINT acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::AddExclusionConstraint { table, .. } => {
                warnings.push(LockWarning {
                    operation: "AddExclusionConstraint".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ADD EXCLUDE CONSTRAINT acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DropExclusionConstraint { table, .. } => {
                warnings.push(LockWarning {
                    operation: "DropExclusionConstraint".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP EXCLUDE CONSTRAINT acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DropIndex { table, index_name } => {
                warnings.push(LockWarning {
                    operation: "DropIndex".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP INDEX acquires ACCESS EXCLUSIVE lock on table {table} (index {index_name})"
                    ),
                });
            }
            MigrationOp::DropUniqueConstraint {
                table,
                constraint_name,
            } => {
                warnings.push(LockWarning {
                    operation: "DropUniqueConstraint".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP CONSTRAINT acquires ACCESS EXCLUSIVE lock on table {table} (constraint {constraint_name})"
                    ),
                });
            }
            MigrationOp::EnableRls { table } => {
                warnings.push(LockWarning {
                    operation: "EnableRls".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ENABLE ROW LEVEL SECURITY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::DisableRls { table } => {
                warnings.push(LockWarning {
                    operation: "DisableRls".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DISABLE ROW LEVEL SECURITY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::ForceRls { table } => {
                warnings.push(LockWarning {
                    operation: "ForceRls".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "FORCE ROW LEVEL SECURITY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::NoForceRls { table } => {
                warnings.push(LockWarning {
                    operation: "NoForceRls".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "NO FORCE ROW LEVEL SECURITY acquires ACCESS EXCLUSIVE lock on table {table}"
                    ),
                });
            }
            MigrationOp::CreatePolicy(policy) => {
                warnings.push(LockWarning {
                    operation: "CreatePolicy".to_string(),
                    table: format!("{}.{}", policy.table_schema, policy.table),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "CREATE POLICY acquires ACCESS EXCLUSIVE lock on table {}.{}",
                        policy.table_schema, policy.table
                    ),
                });
            }
            MigrationOp::DropPolicy { table, name } => {
                warnings.push(LockWarning {
                    operation: "DropPolicy".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP POLICY acquires ACCESS EXCLUSIVE lock on table {table} (policy {name})"
                    ),
                });
            }
            MigrationOp::AlterPolicy { table, name, .. } => {
                warnings.push(LockWarning {
                    operation: "AlterPolicy".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER POLICY acquires ACCESS EXCLUSIVE lock on table {table} (policy {name})"
                    ),
                });
            }
            MigrationOp::CreateRule(rule) => {
                warnings.push(LockWarning {
                    operation: "CreateRule".to_string(),
                    table: format!("{}.{}", rule.table_schema, rule.table),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "CREATE RULE acquires ACCESS EXCLUSIVE lock on table {}.{}",
                        rule.table_schema, rule.table
                    ),
                });
            }
            MigrationOp::DropRule { table, name } => {
                warnings.push(LockWarning {
                    operation: "DropRule".to_string(),
                    table: table.to_string(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP RULE acquires ACCESS EXCLUSIVE lock on table {table} (rule {name})"
                    ),
                });
            }
            MigrationOp::CreateTrigger(trigger) => {
                use crate::model::qualified_name;
                let table = qualified_name(&trigger.target_schema, &trigger.target_name);
                warnings.push(LockWarning {
                    operation: "CreateTrigger".to_string(),
                    table,
                    lock_level: LockLevel::ShareRowExclusive,
                    message: format!(
                        "CREATE TRIGGER acquires SHARE ROW EXCLUSIVE lock on table {}.{}",
                        trigger.target_schema, trigger.target_name
                    ),
                });
            }
            MigrationOp::DropTrigger {
                target_schema,
                target_name,
                name,
            } => {
                use crate::model::qualified_name;
                let table = qualified_name(target_schema, target_name);
                warnings.push(LockWarning {
                    operation: "DropTrigger".to_string(),
                    table,
                    lock_level: LockLevel::ShareRowExclusive,
                    message: format!(
                        "DROP TRIGGER acquires SHARE ROW EXCLUSIVE lock on table {target_schema}.{target_name} (trigger {name})"
                    ),
                });
            }
            MigrationOp::AlterTriggerEnabled {
                target_schema,
                target_name,
                name,
                ..
            } => {
                use crate::model::qualified_name;
                let table = qualified_name(target_schema, target_name);
                warnings.push(LockWarning {
                    operation: "AlterTriggerEnabled".to_string(),
                    table,
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER TRIGGER ENABLE/DISABLE acquires ACCESS EXCLUSIVE lock on table {target_schema}.{target_name} (trigger {name})"
                    ),
                });
            }
            MigrationOp::DropView { name, .. } => {
                warnings.push(LockWarning {
                    operation: "DropView".to_string(),
                    table: name.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!("DROP VIEW acquires ACCESS EXCLUSIVE lock on view {name}"),
                });
            }
            MigrationOp::AlterView { name, .. } => {
                warnings.push(LockWarning {
                    operation: "AlterView".to_string(),
                    table: name.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!("ALTER VIEW acquires ACCESS EXCLUSIVE lock on view {name}"),
                });
            }
            MigrationOp::DropSequence(name) => {
                warnings.push(LockWarning {
                    operation: "DropSequence".to_string(),
                    table: name.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DROP SEQUENCE acquires ACCESS EXCLUSIVE lock on sequence {name}"
                    ),
                });
            }
            MigrationOp::AlterSequence { name, .. } => {
                warnings.push(LockWarning {
                    operation: "AlterSequence".to_string(),
                    table: name.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "ALTER SEQUENCE acquires ACCESS EXCLUSIVE lock on sequence {name}"
                    ),
                });
            }
            MigrationOp::DetachPartition(partition) => {
                use crate::model::qualified_name;
                let parent = qualified_name(&partition.parent_schema, &partition.parent_name);
                warnings.push(LockWarning {
                    operation: "DetachPartition".to_string(),
                    table: parent.clone(),
                    lock_level: LockLevel::AccessExclusive,
                    message: format!(
                        "DETACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table {parent} (partition {}.{})",
                        partition.schema, partition.name
                    ),
                });
            }
            MigrationOp::AttachPartition(partition) => {
                use crate::model::qualified_name;
                let parent = qualified_name(&partition.parent_schema, &partition.parent_name);
                let child = qualified_name(&partition.schema, &partition.name);
                let message = if partition.check_constraints.is_empty() {
                    format!(
                        "ATTACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table {parent} and SHARE UPDATE EXCLUSIVE lock on partition {child}, which is scanned in full to validate the partition bound"
                    )
                } else {
                    format!(
                        "ATTACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table {parent} and SHARE UPDATE EXCLUSIVE lock on partition {child}; an existing CHECK constraint on {child} may let PostgreSQL skip the full validation scan"
                    )
                };
                warnings.push(LockWarning {
                    operation: "AttachPartition".to_string(),
                    table: parent,
                    lock_level: LockLevel::AccessExclusive,
                    message,
                });
            }
            MigrationOp::CreateSchema(_)
            | MigrationOp::DropSchema(_)
            | MigrationOp::CreateExtension(_)
            | MigrationOp::DropExtension(_)
            | MigrationOp::AlterExtensionSetSchema { .. }
            | MigrationOp::CreateServer(_)
            | MigrationOp::DropServer(_)
            | MigrationOp::AlterServer { .. }
            | MigrationOp::CreateEnum(_)
            | MigrationOp::DropEnum(_)
            | MigrationOp::AddEnumValue { .. }
            | MigrationOp::CreateDomain(_)
            | MigrationOp::DropDomain(_)
            | MigrationOp::AlterDomain { .. }
            | MigrationOp::CreateTable(_)
            | MigrationOp::CreatePartition(_)
            | MigrationOp::DropPartition(_)
            | MigrationOp::AddColumn { .. }
            | MigrationOp::AlterColumn { .. }
            | MigrationOp::CreateFunction(_)
            | MigrationOp::DropFunction { .. }
            | MigrationOp::AlterFunction { .. }
            | MigrationOp::CreateAggregate(_)
            | MigrationOp::DropAggregate { .. }
            | MigrationOp::CreateOperator(_)
            | MigrationOp::DropOperator { .. }
            | MigrationOp::CreateView(_)
            | MigrationOp::CreateSequence(_)
            | MigrationOp::AlterOwner { .. }
            | MigrationOp::BackfillHint { .. }
            | MigrationOp::SetColumnNotNull { .. }
            | MigrationOp::GrantPrivileges { .. }
            | MigrationOp::RevokePrivileges { .. }
            | MigrationOp::AlterDefaultPrivileges { .. }
            | MigrationOp::SetComment { .. }
            | MigrationOp::CreateVersionSchema { .. }
            | MigrationOp::DropVersionSchema { .. }
            | MigrationOp::CreateVersionView { .. }
            | MigrationOp::DropVersionView { .. } => {}
        }
    }

    warnings
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::ColumnChanges;
    use crate::model::{
        CheckConstraint, Column, ForeignKey, Index, IndexType, Partition, PartitionBound, PgType,
        PrimaryKey, QualifiedName, ReferentialAction,
    };

    #[test]
    fn detects_drop_table_lock() {
        let ops = vec![MigrationOp::DropTable("users".to_string())];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropTable");
        assert_eq!(warnings[0].table, "users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_column_lock() {
        let ops = vec![MigrationOp::DropColumn {
            table: QualifiedName::new("public", "users"),
            column: "email".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropColumn");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_alter_column_type_change_lock() {
        let ops = vec![MigrationOp::AlterColumn {
            table: QualifiedName::new("public", "users"),
            column: "age".to_string(),
            changes: ColumnChanges {
                data_type: Some(PgType::BigInt),
                nullable: None,
                default: None,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterColumn");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_alter_column_set_not_null_lock() {
        let ops = vec![MigrationOp::AlterColumn {
            table: QualifiedName::new("public", "users"),
            column: "bio".to_string(),
            changes: ColumnChanges {
                data_type: None,
                nullable: Some(false),
                default: None,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterColumn");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_add_index_lock() {
        let ops = vec![MigrationOp::AddIndex {
            table: QualifiedName::new("public", "users"),
            index: Index {
                name: "users_email_idx".to_string(),
                columns: vec!["email".to_string()],
                unique: false,
                index_type: IndexType::BTree,
                predicate: None,
                is_constraint: false,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AddIndex");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_add_primary_key_lock() {
        let ops = vec![MigrationOp::AddPrimaryKey {
            table: QualifiedName::new("public", "users"),
            primary_key: PrimaryKey {
                columns: vec!["id".to_string()],
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AddPrimaryKey");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_primary_key_lock() {
        let ops = vec![MigrationOp::DropPrimaryKey {
            table: QualifiedName::new("public", "users"),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropPrimaryKey");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_add_foreign_key_lock() {
        let ops = vec![MigrationOp::AddForeignKey {
            table: QualifiedName::new("public", "posts"),
            foreign_key: ForeignKey {
                name: "posts_user_id_fkey".to_string(),
                columns: vec!["user_id".to_string()],
                referenced_table: "users".to_string(),
                referenced_schema: "public".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: ReferentialAction::Cascade,
                on_update: ReferentialAction::NoAction,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AddForeignKey");
        assert_eq!(warnings[0].table, "public.posts");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_foreign_key_lock() {
        let ops = vec![MigrationOp::DropForeignKey {
            table: QualifiedName::new("public", "posts"),
            foreign_key_name: "posts_user_id_fkey".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropForeignKey");
        assert_eq!(warnings[0].table, "public.posts");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_add_check_constraint_lock() {
        let ops = vec![MigrationOp::AddCheckConstraint {
            table: QualifiedName::new("public", "products"),
            check_constraint: CheckConstraint {
                name: "price_positive".to_string(),
                expression: "price > 0".to_string(),
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AddCheckConstraint");
        assert_eq!(warnings[0].table, "public.products");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_check_constraint_lock() {
        let ops = vec![MigrationOp::DropCheckConstraint {
            table: QualifiedName::new("public", "products"),
            constraint_name: "price_positive".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropCheckConstraint");
        assert_eq!(warnings[0].table, "public.products");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn ignores_safe_operations() {
        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: Column {
                    name: "new_col".to_string(),
                    data_type: PgType::Text,
                    nullable: true,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "users"),
                column: "bio".to_string(),
                changes: ColumnChanges {
                    data_type: None,
                    nullable: None,
                    default: Some(Some("'default'".to_string())),
                },
            },
        ];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 0);
    }

    #[test]
    fn detects_multiple_lock_hazards() {
        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "old_col".to_string(),
            },
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "posts"),
                index: Index {
                    name: "posts_idx".to_string(),
                    columns: vec!["title".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: None,
                    is_constraint: false,
                },
            },
        ];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 2);
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[1].table, "public.posts");
    }

    #[test]
    fn detects_drop_index_lock() {
        let ops = vec![MigrationOp::DropIndex {
            table: QualifiedName::new("public", "users"),
            index_name: "users_email_idx".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropIndex");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_enable_rls_lock() {
        let ops = vec![MigrationOp::EnableRls {
            table: QualifiedName::new("public", "users"),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "EnableRls");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_disable_rls_lock() {
        let ops = vec![MigrationOp::DisableRls {
            table: QualifiedName::new("public", "users"),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DisableRls");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_create_policy_lock() {
        use crate::model::{Policy, PolicyCommand};

        let ops = vec![MigrationOp::CreatePolicy(Policy {
            name: "user_policy".to_string(),
            table_schema: "public".to_string(),
            table: "users".to_string(),
            command: PolicyCommand::All,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("user_id = current_user_id()".to_string()),
            check_expr: None,
            comment: None,
        })];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "CreatePolicy");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_policy_lock() {
        let ops = vec![MigrationOp::DropPolicy {
            table: QualifiedName::new("public", "users"),
            name: "user_policy".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropPolicy");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_alter_policy_lock() {
        use crate::diff::PolicyChanges;

        let ops = vec![MigrationOp::AlterPolicy {
            table: QualifiedName::new("public", "users"),
            name: "user_policy".to_string(),
            changes: PolicyChanges {
                roles: Some(vec!["admin".to_string()]),
                using_expr: None,
                check_expr: None,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterPolicy");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_create_trigger_lock() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let ops = vec![MigrationOp::CreateTrigger(Trigger {
            name: "audit_trigger".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "audit_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        })];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "CreateTrigger");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::ShareRowExclusive);
    }

    #[test]
    fn detects_drop_trigger_lock() {
        let ops = vec![MigrationOp::DropTrigger {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropTrigger");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::ShareRowExclusive);
    }

    #[test]
    fn detects_alter_trigger_enabled_lock() {
        use crate::model::TriggerEnabled;

        let ops = vec![MigrationOp::AlterTriggerEnabled {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
            enabled: TriggerEnabled::Disabled,
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterTriggerEnabled");
        assert_eq!(warnings[0].table, "public.users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_view_lock() {
        let ops = vec![MigrationOp::DropView {
            name: "active_users".to_string(),
            materialized: false,
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropView");
        assert_eq!(warnings[0].table, "active_users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_alter_view_lock() {
        use crate::model::View;

        let ops = vec![MigrationOp::AlterView {
            name: "active_users".to_string(),
            new_view: View {
                name: "active_users".to_string(),
                schema: "public".to_string(),
                query: "SELECT * FROM users WHERE active = true".to_string(),
                materialized: false,

                owner: None,
                grants: Vec::new(),
                comment: None,
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterView");
        assert_eq!(warnings[0].table, "active_users");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_drop_sequence_lock() {
        let ops = vec![MigrationOp::DropSequence("users_id_seq".to_string())];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DropSequence");
        assert_eq!(warnings[0].table, "users_id_seq");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    #[test]
    fn detects_alter_sequence_lock() {
        use crate::diff::SequenceChanges;

        let ops = vec![MigrationOp::AlterSequence {
            name: "users_id_seq".to_string(),
            changes: SequenceChanges {
                increment: Some(5),
                ..Default::default()
            },
        }];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AlterSequence");
        assert_eq!(warnings[0].table, "users_id_seq");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
    }

    fn sample_partition(check_constraints: Vec<CheckConstraint>) -> Partition {
        Partition {
            schema: "public".to_string(),
            name: "orders_2024".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "orders".to_string(),
            bound: PartitionBound::Range {
                from: vec!["2024-01-01".to_string()],
                to: vec!["2025-01-01".to_string()],
            },
            indexes: Vec::new(),
            check_constraints,
            owner: None,
        }
    }

    #[test]
    fn detects_detach_partition_lock() {
        let ops = vec![MigrationOp::DetachPartition(sample_partition(Vec::new()))];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "DetachPartition");
        assert_eq!(warnings[0].table, "public.orders");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
        assert_eq!(
            warnings[0].message,
            "DETACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table public.orders (partition public.orders_2024)"
        );
    }

    #[test]
    fn detects_attach_partition_lock_without_check_constraint() {
        let ops = vec![MigrationOp::AttachPartition(sample_partition(Vec::new()))];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AttachPartition");
        assert_eq!(warnings[0].table, "public.orders");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
        assert_eq!(
            warnings[0].message,
            "ATTACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table public.orders and SHARE UPDATE EXCLUSIVE lock on partition public.orders_2024, which is scanned in full to validate the partition bound"
        );
    }

    #[test]
    fn attach_partition_notes_validation_scan_may_be_skipped_with_check_constraint() {
        let ops = vec![MigrationOp::AttachPartition(sample_partition(vec![
            CheckConstraint {
                name: "orders_2024_check".to_string(),
                expression: "created_at >= '2024-01-01' AND created_at < '2025-01-01'".to_string(),
            },
        ]))];
        let warnings = detect_lock_hazards(&ops);

        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].operation, "AttachPartition");
        assert_eq!(warnings[0].lock_level, LockLevel::AccessExclusive);
        assert_eq!(
            warnings[0].message,
            "ATTACH PARTITION acquires ACCESS EXCLUSIVE lock on parent table public.orders and SHARE UPDATE EXCLUSIVE lock on partition public.orders_2024; an existing CHECK constraint on public.orders_2024 may let PostgreSQL skip the full validation scan"
        );
    }
}
