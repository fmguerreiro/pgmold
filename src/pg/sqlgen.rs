use crate::diff::{
    ColumnChanges, CommentObjectType, DomainChanges, EnumValuePosition, GrantObjectKind,
    MigrationOp, OwnerObjectKind, PolicyChanges, SequenceChanges,
};
use crate::model::{
    parse_qualified_name, versioned_schema_name, Aggregate, AggregateParallel, ArgMode,
    CheckConstraint, Column, Domain, ExclusionConstraint, ForeignKey, Function, Index, IndexType,
    Operator, Partition, PartitionBound, PartitionReplay, PartitionStrategy, PgType, Policy,
    PolicyCommand, Privilege, QualifiedName, ReferentialAction, Rule, RuleEvent, SecurityType,
    Sequence, SequenceDataType, Table, Trigger, TriggerEnabled, TriggerEvent, TriggerTiming,
    VersionView, View, Volatility,
};

pub fn generate_sql(ops: &[MigrationOp]) -> Vec<String> {
    ops.iter().flat_map(generate_op_sql).collect()
}

fn generate_op_sql(op: &MigrationOp) -> Vec<String> {
    match op {
        MigrationOp::CreateSchema(pg_schema) => {
            vec![format!(
                "CREATE SCHEMA IF NOT EXISTS {};",
                quote_ident(&pg_schema.name)
            )]
        }
        MigrationOp::DropSchema(name) => {
            vec![format!(
                "DROP SCHEMA IF EXISTS {} CASCADE;",
                quote_ident(name)
            )]
        }

        MigrationOp::CreateExtension(ext) => {
            let mut sql = format!("CREATE EXTENSION IF NOT EXISTS {}", quote_ident(&ext.name));
            if let Some(ref schema) = ext.schema {
                sql.push_str(&format!(" SCHEMA {}", quote_ident(schema)));
            }
            if let Some(ref version) = ext.version {
                sql.push_str(&format!(" VERSION '{}'", escape_string(version)));
            }
            sql.push(';');
            vec![sql]
        }

        MigrationOp::DropExtension(name) => {
            vec![format!("DROP EXTENSION IF EXISTS {};", quote_ident(name))]
        }

        MigrationOp::AlterExtensionSetSchema { name, new_schema } => {
            vec![format!(
                "ALTER EXTENSION {} SET SCHEMA {};",
                quote_ident(name),
                quote_ident(new_schema)
            )]
        }

        MigrationOp::CreateServer(server) => {
            vec![generate_create_server(server)]
        }

        MigrationOp::DropServer(name) => {
            vec![format!("DROP SERVER IF EXISTS {};", quote_ident(name))]
        }

        MigrationOp::AlterServer { new_server, .. } => {
            vec![generate_alter_server(new_server)]
        }

        MigrationOp::CreateEnum(enum_type) => vec![format!(
            "CREATE TYPE {} AS ENUM ({});",
            quote_qualified(&enum_type.schema, &enum_type.name),
            enum_type
                .values
                .iter()
                .map(|v| format!("'{}'", escape_string(v)))
                .collect::<Vec<_>>()
                .join(", ")
        )],

        MigrationOp::DropEnum(name) => {
            let (schema, enum_name) = parse_qualified_name(name);
            vec![format!(
                "DROP TYPE {};",
                quote_qualified(&schema, &enum_name)
            )]
        }

        MigrationOp::AddEnumValue {
            enum_name,
            value,
            position,
        } => {
            let (schema, name) = parse_qualified_name(enum_name);
            let mut sql = format!(
                "ALTER TYPE {} ADD VALUE '{}'",
                quote_qualified(&schema, &name),
                escape_string(value)
            );

            if let Some(pos) = position {
                match pos {
                    EnumValuePosition::Before(ref v) => {
                        sql.push_str(&format!(" BEFORE '{}'", escape_string(v)));
                    }
                    EnumValuePosition::After(ref v) => {
                        sql.push_str(&format!(" AFTER '{}'", escape_string(v)));
                    }
                }
            }

            sql.push(';');
            vec![sql]
        }

        MigrationOp::CreateTable(table) => generate_create_table(table),

        MigrationOp::DropTable(name) => {
            let (schema, table_name) = parse_qualified_name(name);
            vec![format!(
                "DROP TABLE {};",
                quote_qualified(&schema, &table_name)
            )]
        }

        MigrationOp::RenameTable { schema, from, to } => vec![format!(
            "ALTER TABLE {} RENAME TO {};",
            quote_qualified(schema, from),
            quote_ident(to)
        )],

        MigrationOp::RenameColumn { table, from, to } => vec![format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {};",
            quote_qualified(&table.schema, &table.name),
            quote_ident(from),
            quote_ident(to)
        )],

        MigrationOp::RenameIndex { table, from, to } => vec![format!(
            "ALTER INDEX {} RENAME TO {};",
            quote_qualified(&table.schema, from),
            quote_ident(to)
        )],

        MigrationOp::CreatePartition(partition) => generate_create_partition(partition),

        MigrationOp::DropPartition(name) => {
            let (schema, partition_name) = parse_qualified_name(name);
            vec![format!(
                "DROP TABLE {};",
                quote_qualified(&schema, &partition_name)
            )]
        }

        MigrationOp::DetachPartition(partition) => {
            vec![format!(
                "ALTER TABLE {} DETACH PARTITION {};",
                quote_qualified(&partition.parent_schema, &partition.parent_name),
                quote_qualified(&partition.schema, &partition.name),
            )]
        }

        MigrationOp::AttachPartition(partition) => vec![generate_attach_partition(partition)],

        MigrationOp::AddColumn { table, column } => {
            vec![format!(
                "ALTER TABLE {} ADD COLUMN {};",
                quote_qualified(&table.schema, &table.name),
                format_column(column)
            )]
        }

        MigrationOp::DropColumn { table, column } => {
            vec![format!(
                "ALTER TABLE {} DROP COLUMN {} CASCADE;",
                quote_qualified(&table.schema, &table.name),
                quote_ident(column)
            )]
        }

        MigrationOp::AlterColumn {
            table,
            column,
            changes,
        } => generate_alter_column(table, column, changes),

        MigrationOp::DetachColumnDomain {
            table,
            column,
            data_type,
        } => generate_alter_column(
            table,
            column,
            &ColumnChanges {
                data_type: Some(data_type.clone()),
                nullable: None,
                default: None,
            },
        ),

        MigrationOp::ReattachColumnDomain {
            table,
            column,
            domain_type,
        } => generate_alter_column(
            table,
            column,
            &ColumnChanges {
                data_type: Some(domain_type.clone()),
                nullable: None,
                default: None,
            },
        ),

        MigrationOp::AddPrimaryKey { table, primary_key } => {
            vec![format!(
                "ALTER TABLE {} ADD PRIMARY KEY ({});",
                quote_qualified(&table.schema, &table.name),
                format_column_list(&primary_key.columns)
            )]
        }

        MigrationOp::DropPrimaryKey { table } => {
            vec![format!(
                "ALTER TABLE {} DROP CONSTRAINT {}_pkey;",
                quote_qualified(&table.schema, &table.name),
                quote_ident(&table.name)
            )]
        }

        MigrationOp::AddIndex { table, index } => {
            if index.is_constraint {
                vec![generate_add_unique_constraint(
                    &table.schema,
                    &table.name,
                    index,
                )]
            } else {
                vec![generate_create_index(&table.schema, &table.name, index)]
            }
        }

        MigrationOp::DropIndex { table, index_name } => {
            vec![format!(
                "DROP INDEX {};",
                quote_qualified(&table.schema, index_name)
            )]
        }

        MigrationOp::DropUniqueConstraint {
            table,
            constraint_name,
        } => {
            vec![format!(
                "ALTER TABLE {} DROP CONSTRAINT {};",
                quote_qualified(&table.schema, &table.name),
                quote_ident(constraint_name)
            )]
        }

        MigrationOp::AddForeignKey { table, foreign_key } => {
            vec![generate_add_foreign_key(
                &table.schema,
                &table.name,
                foreign_key,
            )]
        }

        MigrationOp::DropForeignKey {
            table,
            foreign_key_name,
        } => {
            vec![format!(
                "ALTER TABLE {} DROP CONSTRAINT {};",
                quote_qualified(&table.schema, &table.name),
                quote_ident(foreign_key_name)
            )]
        }

        MigrationOp::AddCheckConstraint {
            table,
            check_constraint,
        } => {
            vec![generate_add_check_constraint(
                &table.schema,
                &table.name,
                check_constraint,
            )]
        }

        MigrationOp::DropCheckConstraint {
            table,
            constraint_name,
        } => {
            vec![format!(
                "ALTER TABLE {} DROP CONSTRAINT {};",
                quote_qualified(&table.schema, &table.name),
                quote_ident(constraint_name)
            )]
        }

        MigrationOp::AddExclusionConstraint {
            table,
            exclusion_constraint,
        } => {
            vec![generate_add_exclusion_constraint(
                &table.schema,
                &table.name,
                exclusion_constraint,
            )]
        }

        MigrationOp::DropExclusionConstraint {
            table,
            constraint_name,
        } => {
            vec![format!(
                "ALTER TABLE {} DROP CONSTRAINT {};",
                quote_qualified(&table.schema, &table.name),
                quote_ident(constraint_name)
            )]
        }

        MigrationOp::EnableRls { table } => {
            vec![format!(
                "ALTER TABLE {} ENABLE ROW LEVEL SECURITY;",
                quote_qualified(&table.schema, &table.name)
            )]
        }

        MigrationOp::DisableRls { table } => {
            vec![format!(
                "ALTER TABLE {} DISABLE ROW LEVEL SECURITY;",
                quote_qualified(&table.schema, &table.name)
            )]
        }

        MigrationOp::ForceRls { table } => {
            vec![format!(
                "ALTER TABLE {} FORCE ROW LEVEL SECURITY;",
                quote_qualified(&table.schema, &table.name)
            )]
        }

        MigrationOp::NoForceRls { table } => {
            vec![format!(
                "ALTER TABLE {} NO FORCE ROW LEVEL SECURITY;",
                quote_qualified(&table.schema, &table.name)
            )]
        }

        MigrationOp::CreatePolicy(policy) => vec![generate_create_policy(policy)],

        MigrationOp::DropPolicy { table, name } => {
            vec![format!(
                "DROP POLICY IF EXISTS {} ON {};",
                quote_ident(name),
                quote_qualified(&table.schema, &table.name)
            )]
        }

        MigrationOp::AlterPolicy {
            table,
            name,
            changes,
        } => generate_alter_policy(table, name, changes),

        MigrationOp::CreateRule(rule) => vec![generate_create_rule(rule)],

        MigrationOp::DropRule { table, name } => {
            vec![format!(
                "DROP RULE IF EXISTS {} ON {};",
                quote_ident(name),
                quote_qualified(&table.schema, &table.name)
            )]
        }

        // Note: We don't generate ALTER FUNCTION ... OWNER TO for new functions.
        // PostgreSQL automatically sets the owner to the creating user.
        // Changing ownership requires schema ownership which the user may not have.
        MigrationOp::CreateFunction(func) => vec![generate_function_ddl(func, false)],

        MigrationOp::DropFunction { name, args } => {
            let (schema, func_name) = parse_qualified_name(name);
            vec![format!(
                "DROP FUNCTION {}({});",
                quote_qualified(&schema, &func_name),
                args
            )]
        }

        MigrationOp::AlterFunction { new_function, .. } => {
            vec![generate_function_ddl(new_function, true)]
        }

        MigrationOp::CreateAggregate(agg) => vec![generate_aggregate_ddl(agg)],

        MigrationOp::DropAggregate { name, args } => {
            let (schema, agg_name) = parse_qualified_name(name);
            vec![format!(
                "DROP AGGREGATE {}({});",
                quote_qualified(&schema, &agg_name),
                args
            )]
        }

        MigrationOp::CreateOperator(op) => vec![generate_operator_ddl(op)],

        MigrationOp::DropOperator { name, args } => {
            let (schema, op_name) = parse_qualified_name(name);
            vec![format!(
                "DROP OPERATOR {} ({});",
                quote_qualified_operator(&schema, &op_name),
                args
            )]
        }

        MigrationOp::CreateView(view) => generate_view_ddl(view, false),

        MigrationOp::DropView { name, materialized } => {
            let (schema, view_name) = parse_qualified_name(name);
            let view_type = if *materialized {
                "MATERIALIZED VIEW"
            } else {
                "VIEW"
            };
            vec![format!(
                "DROP {} {};",
                view_type,
                quote_qualified(&schema, &view_name)
            )]
        }

        MigrationOp::AlterView { new_view, .. } => generate_view_ddl(new_view, true),

        MigrationOp::CreateTrigger(trigger) => {
            let mut statements = vec![generate_create_trigger(trigger)];
            if trigger.enabled != TriggerEnabled::Origin {
                statements.push(generate_alter_trigger_enabled(
                    &trigger.target_schema,
                    &trigger.target_name,
                    &trigger.name,
                    trigger.enabled,
                ));
            }
            statements
        }

        MigrationOp::DropTrigger {
            target_schema,
            target_name,
            name,
        } => {
            vec![format!(
                "DROP TRIGGER {} ON {};",
                quote_ident(name),
                quote_qualified(target_schema, target_name)
            )]
        }

        MigrationOp::AlterTriggerEnabled {
            target_schema,
            target_name,
            name,
            enabled,
        } => {
            vec![generate_alter_trigger_enabled(
                target_schema,
                target_name,
                name,
                *enabled,
            )]
        }

        MigrationOp::CreateSequence(seq) => vec![generate_create_sequence(seq)],

        MigrationOp::DropSequence(name) => {
            let (schema, seq_name) = parse_qualified_name(name);
            vec![format!(
                "DROP SEQUENCE {};",
                quote_qualified(&schema, &seq_name)
            )]
        }

        MigrationOp::AlterSequence { name, changes } => {
            vec![generate_alter_sequence(name, changes)]
        }

        MigrationOp::AlterOwner {
            object_kind,
            schema,
            name,
            args,
            new_owner,
        } => vec![generate_alter_owner(
            object_kind,
            schema,
            name,
            args,
            new_owner,
        )],

        MigrationOp::CreateDomain(domain) => {
            vec![generate_create_domain(domain)]
        }

        MigrationOp::DropDomain(name) => {
            let (schema, domain_name) = parse_qualified_name(name);
            vec![format!(
                "DROP DOMAIN {};",
                quote_qualified(&schema, &domain_name)
            )]
        }

        MigrationOp::AlterDomain { name, changes } => generate_alter_domain(name, changes),

        MigrationOp::BackfillHint { hint, .. } => {
            vec![format!("-- Backfill required: {}", hint)]
        }

        MigrationOp::SetColumnNotNull { table, column } => {
            vec![format!(
                "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL;",
                quote_qualified(&table.schema, &table.name),
                quote_ident(column)
            )]
        }

        MigrationOp::GrantPrivileges {
            object_kind,
            schema,
            name,
            args,
            grantee,
            privileges,
            with_grant_option,
        } => {
            vec![format!(
                "GRANT {} ON {} {}{} TO {}{};",
                privileges
                    .iter()
                    .map(privilege_to_sql)
                    .collect::<Vec<_>>()
                    .join(", "),
                grant_object_kind_to_sql(object_kind),
                format_grant_object_name(object_kind, schema, name),
                args.as_ref().map(|a| format!("({a})")).unwrap_or_default(),
                format_role_name(grantee),
                if *with_grant_option {
                    " WITH GRANT OPTION"
                } else {
                    ""
                }
            )]
        }

        MigrationOp::RevokePrivileges {
            object_kind,
            schema,
            name,
            args,
            grantee,
            privileges,
            revoke_grant_option,
        } => {
            vec![format!(
                "REVOKE {}{} ON {} {}{} FROM {};",
                if *revoke_grant_option {
                    "GRANT OPTION FOR "
                } else {
                    ""
                },
                privileges
                    .iter()
                    .map(privilege_to_sql)
                    .collect::<Vec<_>>()
                    .join(", "),
                grant_object_kind_to_sql(object_kind),
                format_grant_object_name(object_kind, schema, name),
                args.as_ref().map(|a| format!("({a})")).unwrap_or_default(),
                format_role_name(grantee)
            )]
        }

        MigrationOp::AlterDefaultPrivileges {
            target_role,
            schema,
            object_type,
            grantee,
            privileges,
            with_grant_option,
            revoke,
        } => {
            let object_type_sql = object_type.as_sql_str();

            let privs_sql = privileges
                .iter()
                .map(privilege_to_sql)
                .collect::<Vec<_>>()
                .join(", ");

            let schema_clause = schema
                .as_ref()
                .map(|s| format!(" IN SCHEMA {}", quote_ident(s)))
                .unwrap_or_default();

            let grantee_sql = format_role_name(grantee);
            let target_role_sql = format_role_name(target_role);

            if *revoke {
                let grant_option = if *with_grant_option {
                    "GRANT OPTION FOR "
                } else {
                    ""
                };
                vec![format!(
                    "ALTER DEFAULT PRIVILEGES FOR ROLE {}{} REVOKE {}{} ON {} FROM {};",
                    target_role_sql,
                    schema_clause,
                    grant_option,
                    privs_sql,
                    object_type_sql,
                    grantee_sql
                )]
            } else {
                let grant_option = if *with_grant_option {
                    " WITH GRANT OPTION"
                } else {
                    ""
                };
                vec![format!(
                    "ALTER DEFAULT PRIVILEGES FOR ROLE {}{} GRANT {} ON {} TO {}{};",
                    target_role_sql,
                    schema_clause,
                    privs_sql,
                    object_type_sql,
                    grantee_sql,
                    grant_option
                )]
            }
        }

        MigrationOp::SetComment {
            object_type,
            schema,
            name,
            arguments,
            column,
            target,
            on_domain,
            comment,
        } => {
            let object_sql = match object_type {
                CommentObjectType::Table => {
                    format!("TABLE {}", quote_qualified(schema, name))
                }
                CommentObjectType::Column => {
                    let col = column.as_deref().unwrap_or("");
                    format!(
                        "COLUMN {}.{}",
                        quote_qualified(schema, name),
                        quote_ident(col)
                    )
                }
                CommentObjectType::Function => {
                    let args = arguments.as_deref().unwrap_or("");
                    format!("FUNCTION {}({})", quote_qualified(schema, name), args)
                }
                CommentObjectType::Aggregate => {
                    let args = arguments.as_deref().unwrap_or("");
                    format!("AGGREGATE {}({})", quote_qualified(schema, name), args)
                }
                CommentObjectType::View => {
                    format!("VIEW {}", quote_qualified(schema, name))
                }
                CommentObjectType::MaterializedView => {
                    format!("MATERIALIZED VIEW {}", quote_qualified(schema, name))
                }
                CommentObjectType::Type => {
                    format!("TYPE {}", quote_qualified(schema, name))
                }
                CommentObjectType::Domain => {
                    format!("DOMAIN {}", quote_qualified(schema, name))
                }
                CommentObjectType::Schema => {
                    format!("SCHEMA {}", quote_ident(name))
                }
                CommentObjectType::Sequence => {
                    format!("SEQUENCE {}", quote_qualified(schema, name))
                }
                CommentObjectType::Trigger => {
                    let target_name = target.as_deref().unwrap_or("");
                    format!(
                        "TRIGGER {} ON {}",
                        quote_ident(name),
                        quote_qualified(schema, target_name)
                    )
                }
                CommentObjectType::Extension => {
                    format!("EXTENSION {}", quote_ident(name))
                }
                CommentObjectType::Policy => {
                    let target_name = target.as_deref().unwrap_or("");
                    format!(
                        "POLICY {} ON {}",
                        quote_ident(name),
                        quote_qualified(schema, target_name)
                    )
                }
                CommentObjectType::Rule => {
                    let target_name = target.as_deref().unwrap_or("");
                    format!(
                        "RULE {} ON {}",
                        quote_ident(name),
                        quote_qualified(schema, target_name)
                    )
                }
                CommentObjectType::Constraint => {
                    let target_name = target.as_deref().unwrap_or_else(|| {
                        panic!(
                            "SetComment(Constraint) requires `target` (parent table or domain), got None for {schema}.{name}"
                        )
                    });
                    let relation_kind = if *on_domain { "DOMAIN " } else { "" };
                    format!(
                        "CONSTRAINT {} ON {}{}",
                        quote_ident(name),
                        relation_kind,
                        quote_qualified(schema, target_name)
                    )
                }
                CommentObjectType::Operator => {
                    let args = arguments.as_deref().unwrap_or("");
                    format!(
                        "OPERATOR {} ({})",
                        quote_qualified_operator(schema, name),
                        args
                    )
                }
            };
            let comment_sql = match comment {
                Some(text) => format!("'{}'", escape_string(text)),
                None => "NULL".to_string(),
            };
            vec![format!("COMMENT ON {} IS {};", object_sql, comment_sql)]
        }

        MigrationOp::CreateVersionSchema {
            base_schema,
            version,
        } => {
            let schema_name = versioned_schema_name(base_schema, version);
            vec![format!(
                "CREATE SCHEMA IF NOT EXISTS {};",
                quote_ident(&schema_name)
            )]
        }

        MigrationOp::DropVersionSchema {
            base_schema,
            version,
        } => {
            let schema_name = versioned_schema_name(base_schema, version);
            vec![format!(
                "DROP SCHEMA IF EXISTS {} CASCADE;",
                quote_ident(&schema_name)
            )]
        }

        MigrationOp::CreateVersionView { view } => {
            let mut stmts = vec![generate_version_view_ddl(view)];
            if let Some(owner) = &view.owner {
                stmts.push(format!(
                    "ALTER VIEW {} OWNER TO {};",
                    quote_qualified(&view.version_schema, &view.name),
                    format_owner_name(owner)
                ));
            }
            stmts
        }

        MigrationOp::DropVersionView {
            version_schema,
            name,
        } => {
            vec![format!(
                "DROP VIEW IF EXISTS {};",
                quote_qualified(version_schema, name)
            )]
        }
    }
}

fn generate_create_server(server: &crate::model::Server) -> String {
    let mut sql = format!("CREATE SERVER {}", quote_ident(&server.name));
    if let Some(ref server_type) = server.server_type {
        sql.push_str(&format!(" TYPE '{}'", escape_string(server_type)));
    }
    if let Some(ref version) = server.server_version {
        sql.push_str(&format!(" VERSION '{}'", escape_string(version)));
    }
    sql.push_str(&format!(
        " FOREIGN DATA WRAPPER {}",
        quote_ident(&server.foreign_data_wrapper)
    ));
    if !server.options.is_empty() {
        let opts: Vec<String> = server
            .options
            .iter()
            .map(|(k, v)| format!("{} '{}'", quote_ident(k), escape_string(v)))
            .collect();
        sql.push_str(&format!(" OPTIONS ({})", opts.join(", ")));
    }
    sql.push(';');
    sql
}

fn generate_alter_server(server: &crate::model::Server) -> String {
    let mut sql = format!("ALTER SERVER {}", quote_ident(&server.name));
    if server.options.is_empty() {
        sql.push_str(" OPTIONS ()");
    } else {
        let opts: Vec<String> = server
            .options
            .iter()
            .map(|(k, v)| format!("SET {} '{}'", quote_ident(k), escape_string(v)))
            .collect();
        sql.push_str(&format!(" OPTIONS ({})", opts.join(", ")));
    }
    sql.push(';');
    sql
}

fn generate_create_table(table: &Table) -> Vec<String> {
    let mut statements = Vec::new();

    let mut column_defs: Vec<String> = if table.column_order.is_empty() {
        table.columns.values().map(format_column).collect()
    } else {
        let mut definitions: Vec<String> = table
            .column_order
            .iter()
            .filter_map(|name| table.columns.get(name))
            .map(format_column)
            .collect();
        if definitions.len() != table.columns.len() {
            definitions.extend(
                table
                    .columns
                    .iter()
                    .filter(|(name, _)| !table.column_order.contains(name))
                    .map(|(_, column)| format_column(column)),
            );
        }
        definitions
    };

    if let Some(ref primary_key) = table.primary_key {
        column_defs.push(format!(
            "PRIMARY KEY ({})",
            format_column_list(&primary_key.columns)
        ));
    }

    let qualified_name = quote_qualified(&table.schema, &table.name);

    // Add PARTITION BY clause if present
    let partition_clause = table.partition_by.as_ref().map_or(String::new(), |pk| {
        let strategy = match pk.strategy {
            PartitionStrategy::Range => "RANGE",
            PartitionStrategy::List => "LIST",
            PartitionStrategy::Hash => "HASH",
        };
        format!(" PARTITION BY {} ({})", strategy, pk.columns.join(", "))
    });

    statements.push(format!(
        "CREATE TABLE {} (\n    {}\n){};",
        qualified_name,
        column_defs.join(",\n    "),
        partition_clause
    ));

    for index in &table.indexes {
        if index.is_constraint {
            statements.push(generate_add_unique_constraint(
                &table.schema,
                &table.name,
                index,
            ));
        } else {
            statements.push(generate_create_index(&table.schema, &table.name, index));
        }
    }

    for foreign_key in &table.foreign_keys {
        statements.push(generate_add_foreign_key(
            &table.schema,
            &table.name,
            foreign_key,
        ));
    }

    for check_constraint in &table.check_constraints {
        statements.push(generate_add_check_constraint(
            &table.schema,
            &table.name,
            check_constraint,
        ));
    }

    for exclusion_constraint in &table.exclusion_constraints {
        statements.push(generate_add_exclusion_constraint(
            &table.schema,
            &table.name,
            exclusion_constraint,
        ));
    }

    statements
}

fn format_partition_bound(bound: &PartitionBound) -> String {
    match bound {
        PartitionBound::Range { from, to } => {
            format!(
                "FOR VALUES FROM ({}) TO ({})",
                from.join(", "),
                to.join(", ")
            )
        }
        PartitionBound::List { values } => {
            format!("FOR VALUES IN ({})", values.join(", "))
        }
        PartitionBound::Hash { modulus, remainder } => {
            format!("FOR VALUES WITH (MODULUS {modulus}, REMAINDER {remainder})")
        }
        PartitionBound::Default => "DEFAULT".to_string(),
    }
}

fn generate_attach_partition(partition: &Partition) -> String {
    format!(
        "ALTER TABLE {} ATTACH PARTITION {} {};",
        quote_qualified(&partition.parent_schema, &partition.parent_name),
        quote_qualified(&partition.schema, &partition.name),
        format_partition_bound(&partition.bound),
    )
}

fn generate_create_partition(partition: &Partition) -> Vec<String> {
    let partition_name = quote_qualified(&partition.schema, &partition.name);
    let parent_name = quote_qualified(&partition.parent_schema, &partition.parent_name);
    let bound_clause = format_partition_bound(&partition.bound);

    let mut statements = if let Some(PartitionReplay::Ready(table)) = &partition.replay_table {
        let mut statements = generate_create_table(table);
        statements.push(generate_attach_partition(partition));
        statements
    } else {
        vec![format!(
            "CREATE TABLE {partition_name} PARTITION OF {parent_name} {bound_clause};"
        )]
    };

    for index in &partition.indexes {
        if index.is_constraint {
            statements.push(generate_add_unique_constraint(
                &partition.schema,
                &partition.name,
                index,
            ));
        } else {
            statements.push(generate_create_index(
                &partition.schema,
                &partition.name,
                index,
            ));
        }
    }

    for check_constraint in &partition.check_constraints {
        statements.push(generate_add_check_constraint(
            &partition.schema,
            &partition.name,
            check_constraint,
        ));
    }

    statements
}

fn generate_create_index(schema: &str, table: &str, index: &Index) -> String {
    let unique = if index.unique { "UNIQUE " } else { "" };
    let index_type = match index.index_type {
        IndexType::BTree => "",
        IndexType::Hash => " USING hash",
        IndexType::Gin => " USING gin",
        IndexType::Gist => " USING gist",
        IndexType::Brin => " USING brin",
        IndexType::SpGist => " USING spgist",
    };

    let where_clause = index
        .predicate
        .as_ref()
        .map(|p| format!(" WHERE ({p})"))
        .unwrap_or_default();

    format!(
        "CREATE {}INDEX {} ON {}{} ({}){};",
        unique,
        quote_ident(&index.name),
        quote_qualified(schema, table),
        index_type,
        format_index_column_list(&index.columns),
        where_clause
    )
}

fn generate_add_unique_constraint(schema: &str, table: &str, index: &Index) -> String {
    debug_assert!(
        index.predicate.is_none(),
        "unique constraints cannot have a WHERE predicate — use CREATE UNIQUE INDEX instead"
    );
    format!(
        "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({});",
        quote_qualified(schema, table),
        quote_ident(&index.name),
        format_column_list(&index.columns)
    )
}

fn generate_add_foreign_key(schema: &str, table: &str, foreign_key: &ForeignKey) -> String {
    format!(
        "ALTER TABLE {} ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}) ON DELETE {} ON UPDATE {};",
        quote_qualified(schema, table),
        quote_ident(&foreign_key.name),
        format_column_list(&foreign_key.columns),
        quote_qualified(&foreign_key.referenced_schema, &foreign_key.referenced_table),
        format_column_list(&foreign_key.referenced_columns),
        format_referential_action(&foreign_key.on_delete),
        format_referential_action(&foreign_key.on_update)
    )
}

fn generate_add_check_constraint(
    schema: &str,
    table: &str,
    check_constraint: &CheckConstraint,
) -> String {
    format!(
        "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({});",
        quote_qualified(schema, table),
        quote_ident(&check_constraint.name),
        check_constraint.expression
    )
}

fn generate_add_exclusion_constraint(
    schema: &str,
    table: &str,
    exclusion_constraint: &ExclusionConstraint,
) -> String {
    let elements: Vec<String> = exclusion_constraint
        .elements
        .iter()
        .map(|el| format!("{} WITH {}", el.column_or_expression, el.operator))
        .collect();

    let where_clause = exclusion_constraint
        .where_clause
        .as_ref()
        .map(|w| format!(" WHERE ({w})"))
        .unwrap_or_default();

    let deferrable_clause = if exclusion_constraint.deferrable {
        if exclusion_constraint.initially_deferred {
            " DEFERRABLE INITIALLY DEFERRED"
        } else {
            " DEFERRABLE INITIALLY IMMEDIATE"
        }
    } else {
        ""
    };

    format!(
        "ALTER TABLE {} ADD CONSTRAINT {} EXCLUDE USING {} ({}){}{};",
        quote_qualified(schema, table),
        quote_ident(&exclusion_constraint.name),
        exclusion_constraint.index_method,
        elements.join(", "),
        where_clause,
        deferrable_clause,
    )
}

fn generate_alter_column(
    table: &QualifiedName,
    column: &str,
    changes: &ColumnChanges,
) -> Vec<String> {
    let qualified = quote_qualified(&table.schema, &table.name);
    let mut statements = Vec::new();

    if let Some(ref data_type) = changes.data_type {
        let type_str = format_pg_type(data_type);
        statements.push(format!(
            "ALTER TABLE {} ALTER COLUMN {} TYPE {} USING {}::{};",
            qualified,
            quote_ident(column),
            type_str,
            quote_ident(column),
            type_str
        ));
    }

    if let Some(nullable) = changes.nullable {
        if nullable {
            statements.push(format!(
                "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL;",
                qualified,
                quote_ident(column)
            ));
        } else {
            statements.push(format!(
                "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL;",
                qualified,
                quote_ident(column)
            ));
        }
    }

    if let Some(ref default) = changes.default {
        match default {
            Some(value) => {
                statements.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {};",
                    qualified,
                    quote_ident(column),
                    value
                ));
            }
            None => {
                statements.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT;",
                    qualified,
                    quote_ident(column)
                ));
            }
        }
    }

    statements
}

fn format_column(column: &Column) -> String {
    let mut parts = vec![quote_ident(&column.name), format_pg_type(&column.data_type)];

    if !column.nullable {
        parts.push("NOT NULL".to_string());
    }

    if let Some(ref expr) = column.generated {
        parts.push(format!("GENERATED ALWAYS AS ({expr}) STORED"));
    } else if let Some(ref default) = column.default {
        parts.push(format!("DEFAULT {default}"));
    }

    parts.join(" ")
}

pub(crate) fn format_pg_type(pg_type: &PgType) -> String {
    match pg_type {
        PgType::Integer => "INTEGER".to_string(),
        PgType::BigInt => "BIGINT".to_string(),
        PgType::SmallInt => "SMALLINT".to_string(),
        PgType::Real => "REAL".to_string(),
        PgType::DoublePrecision => "DOUBLE PRECISION".to_string(),
        PgType::Varchar(Some(len)) => format!("VARCHAR({len})"),
        PgType::Varchar(None) => "VARCHAR".to_string(),
        PgType::Char(Some(len)) => format!("CHAR({len})"),
        PgType::Char(None) => "CHAR(1)".to_string(),
        PgType::Numeric {
            precision: Some(precision),
            scale: Some(scale),
        } => format!("NUMERIC({precision},{scale})"),
        PgType::Numeric {
            precision: Some(_),
            scale: None,
        } => unreachable!(
            "Numeric {{ precision: Some, scale: None }} is a forbidden IR state; \
             numeric(p) normalizes to scale 0 at construction"
        ),
        PgType::Numeric {
            precision: None,
            scale: None,
        } => "NUMERIC".to_string(),
        PgType::Numeric {
            precision: None,
            scale: Some(_),
        } => unreachable!(
            "Numeric {{ precision: None, scale: Some }} is a forbidden IR state; \
             scale without precision cannot exist"
        ),
        PgType::Text => "TEXT".to_string(),
        PgType::Boolean => "BOOLEAN".to_string(),
        PgType::TimestampTz => "TIMESTAMP WITH TIME ZONE".to_string(),
        PgType::Timestamp => "TIMESTAMP".to_string(),
        PgType::TimeTz => "TIME WITH TIME ZONE".to_string(),
        PgType::Time => "TIME".to_string(),
        PgType::Date => "DATE".to_string(),
        PgType::Interval => "INTERVAL".to_string(),
        PgType::Bytea => "BYTEA".to_string(),
        PgType::Uuid => "UUID".to_string(),
        PgType::Json => "JSON".to_string(),
        PgType::Jsonb => "JSONB".to_string(),
        PgType::Inet => "INET".to_string(),
        PgType::Cidr => "CIDR".to_string(),
        PgType::Macaddr => "MACADDR".to_string(),
        PgType::Macaddr8 => "MACADDR8".to_string(),
        PgType::Point => "POINT".to_string(),
        PgType::Xml => "XML".to_string(),
        PgType::Vector(Some(dim)) => format!("vector({dim})"),
        PgType::Vector(None) => "vector".to_string(),
        PgType::Geometry(subtype, srid) => format_postgis("geometry", subtype.as_deref(), *srid),
        PgType::Geography(subtype, srid) => format_postgis("geography", subtype.as_deref(), *srid),
        PgType::Array(inner) => format!("{}[]", format_pg_type(inner)),
        PgType::UserDefined(name) => {
            let (schema, enum_name) = parse_qualified_name(name);
            quote_qualified(&schema, &enum_name)
        }
        PgType::BuiltinNamed(name) => {
            if name.contains('.') {
                let (schema, type_name) = parse_qualified_name(name);
                quote_qualified(&schema, &type_name)
            } else {
                name.to_uppercase()
            }
        }
    }
}

fn format_postgis(name: &str, subtype: Option<&str>, srid: Option<i32>) -> String {
    match (subtype, srid) {
        (None, None) => name.to_string(),
        (Some(s), None) => format!("{name}({s})"),
        (None, Some(srid)) => format!("{name}({srid})"),
        (Some(s), Some(srid)) => format!("{name}({s}, {srid})"),
    }
}

fn format_referential_action(action: &ReferentialAction) -> &'static str {
    match action {
        ReferentialAction::NoAction => "NO ACTION",
        ReferentialAction::Restrict => "RESTRICT",
        ReferentialAction::Cascade => "CASCADE",
        ReferentialAction::SetNull => "SET NULL",
        ReferentialAction::SetDefault => "SET DEFAULT",
    }
}

fn format_column_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ")
}

fn is_expression_column(column: &str) -> bool {
    column.contains('(')
}

fn format_index_column_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| {
            if is_expression_column(c) {
                c.clone()
            } else {
                quote_ident(c)
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Strips surrounding double quotes from an identifier and unescapes internal quotes.
/// Handles both quoted ("name") and unquoted (name) identifiers.
pub fn strip_ident_quotes(identifier: &str) -> String {
    let trimmed = identifier.trim();
    if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        trimmed[1..trimmed.len() - 1].replace("\"\"", "\"")
    } else {
        trimmed.to_string()
    }
}

fn quote_qualified(schema: &str, name: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}

/// Qualifies an operator symbol (`+`, `<=>`, ...) with its schema. Unlike
/// `quote_qualified`, the operator part is never quoted: it is a sequence of
/// operator characters, not an identifier, and PostgreSQL's `any_operator`
/// grammar production does not accept a quoted form.
fn quote_qualified_operator(schema: &str, symbol: &str) -> String {
    format!("{}.{}", quote_ident(schema), symbol)
}

/// Wraps a schema-qualified operator for a `CREATE OPERATOR` definition-list
/// slot such as `COMMUTATOR`, whose `def_arg` production accepts a qualified
/// operator only as `OPERATOR(schema.symbol)`.
fn operator_def_arg(schema: &str, symbol: &str) -> String {
    format!("OPERATOR({})", quote_qualified_operator(schema, symbol))
}

fn escape_string(value: &str) -> String {
    value.replace('\'', "''")
}

fn format_role_name(role: &str) -> String {
    match role {
        "PUBLIC" | "public" => "public".into(),
        "CURRENT_ROLE" | "current_role" => "CURRENT_USER".into(),
        "current_user" | "session_user" => role.into(),
        _ => quote_ident(crate::util::decode_role_name(role)),
    }
}

fn format_owner_name(role: &str) -> String {
    if role.eq_ignore_ascii_case("public") {
        return "public".to_string();
    }

    let mut chars = role.chars();
    let is_simple_identifier = match chars.next() {
        None => false,
        Some(first) => {
            (first.is_ascii_alphabetic() || first == '_')
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
    };

    if is_simple_identifier {
        role.to_string()
    } else {
        quote_ident(role)
    }
}

fn generate_create_policy(policy: &Policy) -> String {
    let mut sql = format!(
        "CREATE POLICY {} ON {}",
        quote_ident(&policy.name),
        quote_qualified(&policy.table_schema, &policy.table)
    );

    sql.push_str(&format!(" FOR {}", format_policy_command(&policy.command)));

    if !policy.roles.is_empty() {
        sql.push_str(&format!(
            " TO {}",
            policy
                .roles
                .iter()
                .map(|r| format_role_name(r))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    if let Some(ref using_expr) = policy.using_expr {
        sql.push_str(&format!(" USING ({using_expr})"));
    }

    if let Some(ref check_expr) = policy.check_expr {
        sql.push_str(&format!(" WITH CHECK ({check_expr})"));
    }

    sql.push(';');
    sql
}

fn generate_alter_policy(
    table: &QualifiedName,
    name: &str,
    changes: &PolicyChanges,
) -> Vec<String> {
    let qualified = quote_qualified(&table.schema, &table.name);
    let mut statements = Vec::new();

    if let Some(ref roles) = changes.roles {
        // Only generate TO clause if roles is non-empty (empty roles would generate invalid SQL)
        if !roles.is_empty() {
            statements.push(format!(
                "ALTER POLICY {} ON {} TO {};",
                quote_ident(name),
                qualified,
                roles
                    .iter()
                    .map(|r| format_role_name(r))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }

    if let Some(Some(expr)) = &changes.using_expr {
        statements.push(format!(
            "ALTER POLICY {} ON {} USING ({});",
            quote_ident(name),
            qualified,
            expr
        ))
    }

    if let Some(Some(expr)) = &changes.check_expr {
        statements.push(format!(
            "ALTER POLICY {} ON {} WITH CHECK ({});",
            quote_ident(name),
            qualified,
            expr
        ))
    }

    statements
}

fn format_policy_command(command: &PolicyCommand) -> &'static str {
    match command {
        PolicyCommand::All => "ALL",
        PolicyCommand::Select => "SELECT",
        PolicyCommand::Insert => "INSERT",
        PolicyCommand::Update => "UPDATE",
        PolicyCommand::Delete => "DELETE",
    }
}

fn generate_create_rule(rule: &Rule) -> String {
    let mut sql = format!(
        "CREATE RULE {} AS ON {} TO {}",
        quote_ident(&rule.name),
        format_rule_event(&rule.event),
        quote_qualified(&rule.table_schema, &rule.table)
    );

    if let Some(ref condition) = rule.condition {
        sql.push_str(&format!(" WHERE {condition}"));
    }

    sql.push_str(" DO ");
    if rule.instead {
        sql.push_str("INSTEAD ");
    }

    if rule.actions.is_empty() {
        sql.push_str("NOTHING");
    } else if rule.actions.len() == 1 {
        sql.push_str(&rule.actions[0]);
    } else {
        sql.push('(');
        sql.push_str(&rule.actions.join("; "));
        sql.push(')');
    }

    sql.push(';');
    sql
}

fn format_rule_event(event: &RuleEvent) -> &'static str {
    match event {
        RuleEvent::Select => "SELECT",
        RuleEvent::Insert => "INSERT",
        RuleEvent::Update => "UPDATE",
        RuleEvent::Delete => "DELETE",
    }
}

fn generate_function_ddl(func: &Function, replace: bool) -> String {
    let create_stmt = if replace {
        "CREATE OR REPLACE FUNCTION"
    } else {
        "CREATE FUNCTION"
    };

    let args = func
        .arguments
        .iter()
        .map(|arg| {
            let mut parts = Vec::new();
            match arg.mode {
                ArgMode::Out => parts.push("OUT".to_string()),
                ArgMode::InOut => parts.push("INOUT".to_string()),
                ArgMode::Variadic => parts.push("VARIADIC".to_string()),
                ArgMode::In => {}
            }
            if let Some(ref name) = arg.name {
                parts.push(quote_ident(name));
            }
            parts.push(arg.data_type.clone());
            if let Some(ref default) = arg.default {
                parts.push(format!("DEFAULT {default}"));
            }
            parts.join(" ")
        })
        .collect::<Vec<_>>()
        .join(", ");

    let volatility = match func.volatility {
        Volatility::Immutable => "IMMUTABLE",
        Volatility::Stable => "STABLE",
        Volatility::Volatile => "VOLATILE",
    };

    let mut parts = vec![format!(
        "{} {}({}) RETURNS {} LANGUAGE {} {}",
        create_stmt,
        quote_qualified(&func.schema, &func.name),
        args,
        func.return_type,
        func.language,
        volatility,
    )];

    if matches!(func.security, SecurityType::Definer) {
        parts.push("SECURITY DEFINER".to_string());
    }

    for (k, v) in &func.config_params {
        parts.push(format!("SET {k} = {v}"));
    }

    parts.push(format!("AS $${}$$;", func.body));

    parts.join(" ")
}

fn generate_aggregate_ddl(agg: &Aggregate) -> String {
    let args = if agg.args.is_empty() {
        "*".to_string()
    } else {
        agg.args
            .iter()
            .map(|a| a.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };

    let mut options = vec![format!(
        "SFUNC = {}",
        quote_qualified(&agg.sfunc_schema, &agg.sfunc_name)
    )];
    options.push(format!("STYPE = {}", agg.stype));

    if let (Some(sch), Some(n)) = (&agg.finalfunc_schema, &agg.finalfunc_name) {
        options.push(format!("FINALFUNC = {}", quote_qualified(sch, n)));
    }

    if let Some(cond) = &agg.initcond {
        options.push(format!("INITCOND = '{}'", escape_string(cond)));
    }

    if let Some(parallel) = &agg.parallel {
        let label = match parallel {
            AggregateParallel::Safe => "SAFE",
            AggregateParallel::Restricted => "RESTRICTED",
            AggregateParallel::Unsafe => "UNSAFE",
        };
        options.push(format!("PARALLEL = {label}"));
    }

    format!(
        "CREATE AGGREGATE {}({}) ({});",
        quote_qualified(&agg.schema, &agg.name),
        args,
        options.join(", ")
    )
}

fn generate_operator_ddl(op: &Operator) -> String {
    let mut params = vec![format!(
        "FUNCTION = {}",
        quote_qualified(&op.function_schema, &op.function_name)
    )];

    if let Some(left) = &op.left_type {
        params.push(format!("LEFTARG = {left}"));
    }
    if let Some(right) = &op.right_type {
        params.push(format!("RIGHTARG = {right}"));
    }
    if let Some(commutator) = &op.commutator {
        let (schema, symbol) = parse_qualified_name(commutator);
        params.push(format!(
            "COMMUTATOR = {}",
            operator_def_arg(&schema, &symbol)
        ));
    }
    if let Some(negator) = &op.negator {
        let (schema, symbol) = parse_qualified_name(negator);
        params.push(format!("NEGATOR = {}", operator_def_arg(&schema, &symbol)));
    }
    if let Some(restrict) = &op.restrict {
        let (schema, name) = parse_qualified_name(restrict);
        params.push(format!("RESTRICT = {}", quote_qualified(&schema, &name)));
    }
    if let Some(join) = &op.join {
        let (schema, name) = parse_qualified_name(join);
        params.push(format!("JOIN = {}", quote_qualified(&schema, &name)));
    }
    if op.hashes {
        params.push("HASHES".to_string());
    }
    if op.merges {
        params.push("MERGES".to_string());
    }

    format!(
        "CREATE OPERATOR {} ({});",
        quote_qualified_operator(&op.schema, &op.name),
        params.join(", ")
    )
}

fn generate_view_ddl(view: &View, replace: bool) -> Vec<String> {
    let qualified_name = quote_qualified(&view.schema, &view.name);
    if view.materialized {
        if replace {
            vec![
                format!("DROP MATERIALIZED VIEW IF EXISTS {};", qualified_name),
                format!(
                    "CREATE MATERIALIZED VIEW {} AS {};",
                    qualified_name, view.query
                ),
            ]
        } else {
            vec![format!(
                "CREATE MATERIALIZED VIEW {} AS {};",
                qualified_name, view.query
            )]
        }
    } else {
        let create_stmt = if replace {
            "CREATE OR REPLACE VIEW"
        } else {
            "CREATE VIEW"
        };
        vec![format!(
            "{} {} AS {};",
            create_stmt, qualified_name, view.query
        )]
    }
}

/// Generate DDL for a version view with column mappings.
/// Version views are used in expand/contract migrations to expose multiple schema versions.
fn generate_version_view_ddl(view: &VersionView) -> String {
    let qualified_name = quote_qualified(&view.version_schema, &view.name);
    let base_table = quote_qualified(&view.base_schema, &view.base_table);

    // Build column select list: "physical_col" AS "virtual_col"
    let columns: Vec<String> = view
        .column_mappings
        .iter()
        .map(|m| {
            format!(
                "{} AS {}",
                quote_ident(&m.physical_name),
                quote_ident(&m.virtual_name)
            )
        })
        .collect();

    let column_list = columns.join(", ");

    // Security invoker option for PG 15+ (required for RLS to work through views)
    let with_options = if view.security_invoker {
        " WITH (security_invoker = true)"
    } else {
        ""
    };

    format!("CREATE OR REPLACE VIEW {qualified_name}{with_options} AS SELECT {column_list} FROM {base_table};")
}

fn generate_create_sequence(seq: &Sequence) -> String {
    let mut parts = vec![
        "CREATE SEQUENCE".to_string(),
        quote_qualified(&seq.schema, &seq.name),
    ];

    let data_type_str = match seq.data_type {
        SequenceDataType::SmallInt => "smallint",
        SequenceDataType::Integer => "integer",
        SequenceDataType::BigInt => "bigint",
    };
    parts.push(format!("AS {data_type_str}"));

    // PostgreSQL sequence options order:
    // INCREMENT BY, MINVALUE, MAXVALUE, START WITH, CACHE, CYCLE, OWNED BY
    if let Some(increment) = seq.increment {
        parts.push(format!("INCREMENT BY {increment}"));
    }

    if let Some(min_value) = seq.min_value {
        parts.push(format!("MINVALUE {min_value}"));
    }

    if let Some(max_value) = seq.max_value {
        parts.push(format!("MAXVALUE {max_value}"));
    }

    if let Some(start) = seq.start {
        parts.push(format!("START WITH {start}"));
    }

    if let Some(cache) = seq.cache {
        parts.push(format!("CACHE {cache}"));
    }

    if seq.cycle {
        parts.push("CYCLE".to_string());
    }

    if let Some(ref owner) = seq.owned_by {
        parts.push(format!(
            "OWNED BY {}.{}.{}",
            quote_ident(&owner.table_schema),
            quote_ident(&owner.table_name),
            quote_ident(&owner.column_name)
        ));
    }

    format!("{};", parts.join(" "))
}

fn generate_alter_sequence(name: &str, changes: &SequenceChanges) -> String {
    let (schema, seq_name) = parse_qualified_name(name);
    let mut parts = vec![
        "ALTER SEQUENCE".to_string(),
        quote_qualified(&schema, &seq_name),
    ];

    if let Some(ref data_type) = changes.data_type {
        let data_type_str = match data_type {
            SequenceDataType::SmallInt => "smallint",
            SequenceDataType::Integer => "integer",
            SequenceDataType::BigInt => "bigint",
        };
        parts.push(format!("AS {data_type_str}"));
    }

    if let Some(increment) = changes.increment {
        parts.push(format!("INCREMENT BY {increment}"));
    }

    if let Some(ref min_value) = changes.min_value {
        match min_value {
            Some(val) => parts.push(format!("MINVALUE {val}")),
            None => parts.push("NO MINVALUE".to_string()),
        }
    }

    if let Some(ref max_value) = changes.max_value {
        match max_value {
            Some(val) => parts.push(format!("MAXVALUE {val}")),
            None => parts.push("NO MAXVALUE".to_string()),
        }
    }

    if let Some(restart) = changes.restart {
        parts.push(format!("RESTART WITH {restart}"));
    }

    if let Some(cache) = changes.cache {
        parts.push(format!("CACHE {cache}"));
    }

    if let Some(cycle) = changes.cycle {
        if cycle {
            parts.push("CYCLE".to_string());
        } else {
            parts.push("NO CYCLE".to_string());
        }
    }

    if let Some(ref owned_by) = changes.owned_by {
        match owned_by {
            Some(owner) => {
                parts.push(format!(
                    "OWNED BY {}.{}.{}",
                    quote_ident(&owner.table_schema),
                    quote_ident(&owner.table_name),
                    quote_ident(&owner.column_name)
                ));
            }
            None => parts.push("OWNED BY NONE".to_string()),
        }
    }

    format!("{};", parts.join(" "))
}

fn generate_alter_owner(
    object_kind: &OwnerObjectKind,
    schema: &str,
    name: &str,
    args: &Option<String>,
    new_owner: &str,
) -> String {
    let object_type = match object_kind {
        OwnerObjectKind::Table | OwnerObjectKind::Partition => "TABLE",
        OwnerObjectKind::View => "VIEW",
        OwnerObjectKind::MaterializedView => "MATERIALIZED VIEW",
        OwnerObjectKind::Sequence => "SEQUENCE",
        OwnerObjectKind::Function => "FUNCTION",
        OwnerObjectKind::Aggregate => "AGGREGATE",
        OwnerObjectKind::Type => "TYPE",
        OwnerObjectKind::Domain => "DOMAIN",
    };

    let qualified_name = quote_qualified(schema, name);

    let full_name = if let Some(function_args) = args {
        format!("{qualified_name}({function_args})")
    } else {
        qualified_name
    };

    format!(
        "ALTER {} {} OWNER TO {};",
        object_type,
        full_name,
        format_owner_name(new_owner)
    )
}

fn generate_create_domain(domain: &Domain) -> String {
    let mut parts = vec![format!(
        "CREATE DOMAIN {} AS {}",
        quote_qualified(&domain.schema, &domain.name),
        format_pg_type(&domain.data_type)
    )];

    if let Some(ref collation) = domain.collation {
        parts.push(format!("COLLATE {collation}"));
    }

    if let Some(ref default) = domain.default {
        parts.push(format!("DEFAULT {default}"));
    }

    if domain.not_null {
        parts.push("NOT NULL".to_string());
    }

    for constraint in &domain.check_constraints {
        let constraint_sql = match &constraint.name {
            Some(name) => format!(
                "CONSTRAINT {} CHECK ({})",
                quote_ident(name),
                constraint.expression
            ),
            None => format!("CHECK ({})", constraint.expression),
        };
        parts.push(constraint_sql);
    }

    format!("{};", parts.join(" "))
}

fn generate_alter_domain(name: &str, changes: &DomainChanges) -> Vec<String> {
    let (schema, domain_name) = parse_qualified_name(name);
    let qualified = quote_qualified(&schema, &domain_name);
    let mut statements = Vec::new();

    if let Some(ref default_change) = changes.default {
        match default_change {
            Some(new_default) => {
                statements.push(format!(
                    "ALTER DOMAIN {qualified} SET DEFAULT {new_default};"
                ));
            }
            None => {
                statements.push(format!("ALTER DOMAIN {qualified} DROP DEFAULT;"));
            }
        }
    }

    if let Some(not_null) = changes.not_null {
        if not_null {
            statements.push(format!("ALTER DOMAIN {qualified} SET NOT NULL;"));
        } else {
            statements.push(format!("ALTER DOMAIN {qualified} DROP NOT NULL;"));
        }
    }

    statements
}

fn trigger_timing_and_events(trigger: &Trigger) -> String {
    let timing = match trigger.timing {
        TriggerTiming::Before => "BEFORE",
        TriggerTiming::After => "AFTER",
        TriggerTiming::InsteadOf => "INSTEAD OF",
    };

    let events: Vec<String> = trigger
        .events
        .iter()
        .map(|e| match e {
            TriggerEvent::Insert => "INSERT".to_string(),
            TriggerEvent::Update => {
                if trigger.update_columns.is_empty() {
                    "UPDATE".to_string()
                } else {
                    format!(
                        "UPDATE OF {}",
                        trigger
                            .update_columns
                            .iter()
                            .map(|c| quote_ident(c))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }
            }
            TriggerEvent::Delete => "DELETE".to_string(),
            TriggerEvent::Truncate => "TRUNCATE".to_string(),
        })
        .collect();

    format!("{} {}", timing, events.join(" OR "))
}

fn trigger_referencing_clause(trigger: &Trigger) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(ref name) = trigger.old_table_name {
        parts.push(format!("OLD TABLE AS {}", quote_ident(name)));
    }
    if let Some(ref name) = trigger.new_table_name {
        parts.push(format!("NEW TABLE AS {}", quote_ident(name)));
    }
    if parts.is_empty() {
        None
    } else {
        Some(format!("REFERENCING {}", parts.join(" ")))
    }
}

fn trigger_execute_clause(trigger: &Trigger) -> String {
    let mut sql = String::new();
    if let Some(ref when_clause) = trigger.when_clause {
        sql.push_str(&format!(" WHEN ({when_clause})"));
    }
    sql.push_str(&format!(
        " EXECUTE FUNCTION {}",
        quote_qualified(&trigger.function_schema, &trigger.function_name)
    ));
    if trigger.function_args.is_empty() {
        sql.push_str("();");
    } else {
        sql.push_str(&format!("({});", trigger.function_args.join(", ")));
    }
    sql
}

fn generate_create_trigger(trigger: &Trigger) -> String {
    let mut sql = if trigger.is_constraint {
        format!("CREATE CONSTRAINT TRIGGER {}", quote_ident(&trigger.name))
    } else {
        format!("CREATE TRIGGER {}", quote_ident(&trigger.name))
    };

    sql.push_str(&format!(
        " {} ON {}",
        trigger_timing_and_events(trigger),
        quote_qualified(&trigger.target_schema, &trigger.target_name)
    ));

    if trigger.deferrable {
        if trigger.initially_deferred {
            sql.push_str(" DEFERRABLE INITIALLY DEFERRED");
        } else {
            sql.push_str(" DEFERRABLE INITIALLY IMMEDIATE");
        }
    } else if trigger.is_constraint {
        sql.push_str(" NOT DEFERRABLE");
    }

    if trigger.for_each_row {
        sql.push_str(" FOR EACH ROW");
    } else {
        sql.push_str(" FOR EACH STATEMENT");
    }

    if let Some(referencing) = trigger_referencing_clause(trigger) {
        sql.push_str(&format!(" {referencing}"));
    }

    sql.push_str(&trigger_execute_clause(trigger));

    sql
}

fn generate_alter_trigger_enabled(
    target_schema: &str,
    target_name: &str,
    trigger_name: &str,
    enabled: TriggerEnabled,
) -> String {
    let action = match enabled {
        TriggerEnabled::Origin => "ENABLE TRIGGER",
        TriggerEnabled::Disabled => "DISABLE TRIGGER",
        TriggerEnabled::Replica => "ENABLE REPLICA TRIGGER",
        TriggerEnabled::Always => "ENABLE ALWAYS TRIGGER",
    };
    format!(
        "ALTER TABLE {} {} {};",
        quote_qualified(target_schema, target_name),
        action,
        quote_ident(trigger_name)
    )
}

fn privilege_to_sql(privilege: &Privilege) -> &'static str {
    match privilege {
        Privilege::Select => "SELECT",
        Privilege::Insert => "INSERT",
        Privilege::Update => "UPDATE",
        Privilege::Delete => "DELETE",
        Privilege::Truncate => "TRUNCATE",
        Privilege::References => "REFERENCES",
        Privilege::Trigger => "TRIGGER",
        Privilege::Usage => "USAGE",
        Privilege::Execute => "EXECUTE",
        Privilege::Create => "CREATE",
    }
}

fn grant_object_kind_to_sql(kind: &GrantObjectKind) -> &'static str {
    match kind {
        GrantObjectKind::Table => "TABLE",
        // PostgreSQL GRANT/REVOKE syntax uses TABLE for views, not VIEW
        GrantObjectKind::View => "TABLE",
        GrantObjectKind::Sequence => "SEQUENCE",
        GrantObjectKind::Function => "FUNCTION",
        // Aggregates share GRANT namespace with functions in PostgreSQL
        GrantObjectKind::Aggregate => "FUNCTION",
        GrantObjectKind::Schema => "SCHEMA",
        GrantObjectKind::Type => "TYPE",
        GrantObjectKind::Domain => "DOMAIN",
    }
}

fn format_grant_object_name(kind: &GrantObjectKind, schema: &str, name: &str) -> String {
    match kind {
        GrantObjectKind::Schema => quote_ident(name),
        _ => quote_qualified(schema, name),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{EnumType, PrimaryKey, QualifiedName};
    use std::collections::BTreeMap;

    #[test]
    fn format_pg_type_postgis_geometry_emits_typmod() {
        assert_eq!(
            format_pg_type(&PgType::Geometry(Some("Polygon".into()), Some(4326))),
            "geometry(Polygon, 4326)"
        );
        assert_eq!(format_pg_type(&PgType::Geometry(None, None)), "geometry");
        assert_eq!(
            format_pg_type(&PgType::Geometry(Some("Point".into()), None)),
            "geometry(Point)"
        );
        assert_eq!(
            format_pg_type(&PgType::Geometry(None, Some(4326))),
            "geometry(4326)"
        );
        assert_eq!(
            format_pg_type(&PgType::Geography(Some("Point".into()), Some(4326))),
            "geography(Point, 4326)"
        );
    }

    #[test]
    fn format_pg_type_numeric_emits_precision_and_scale() {
        assert_eq!(
            format_pg_type(&PgType::Numeric {
                precision: Some(10),
                scale: Some(2)
            }),
            "NUMERIC(10,2)"
        );
        assert_eq!(
            format_pg_type(&PgType::Numeric {
                precision: Some(10),
                scale: Some(0)
            }),
            "NUMERIC(10,0)"
        );
        assert_eq!(
            format_pg_type(&PgType::Numeric {
                precision: None,
                scale: None
            }),
            "NUMERIC"
        );
    }

    #[test]
    fn format_pg_type_numeric_emits_negative_scale() {
        assert_eq!(
            format_pg_type(&PgType::Numeric {
                precision: Some(5),
                scale: Some(-2)
            }),
            "NUMERIC(5,-2)"
        );
    }

    #[test]
    fn create_enum_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateEnum(EnumType {
            name: "user_role".to_string(),
            schema: "public".to_string(),
            values: vec!["admin".to_string(), "user".to_string(), "guest".to_string()],

            owner: None,
            grants: Vec::new(),
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE TYPE \"public\".\"user_role\" AS ENUM ('admin', 'user', 'guest');"
        );
    }

    #[test]
    fn drop_enum_generates_valid_sql() {
        let ops = vec![MigrationOp::DropEnum("public.user_role".to_string())];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP TYPE \"public\".\"user_role\";");
    }

    #[test]
    fn add_column_generates_valid_sql() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "users"),
            column: Column {
                name: "email".to_string(),
                data_type: PgType::Varchar(Some(255)),
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" ADD COLUMN \"email\" VARCHAR(255) NOT NULL;"
        );
    }

    #[test]
    fn drop_column_generates_valid_sql() {
        let ops = vec![MigrationOp::DropColumn {
            table: QualifiedName::new("public", "users"),
            column: "email".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" DROP COLUMN \"email\" CASCADE;"
        );
    }

    #[test]
    fn create_table_generates_valid_sql() {
        let mut columns = BTreeMap::new();
        columns.insert(
            "id".to_string(),
            Column {
                name: "id".to_string(),
                data_type: PgType::BigInt,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        );
        columns.insert(
            "name".to_string(),
            Column {
                name: "name".to_string(),
                data_type: PgType::Text,
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        );

        let ops = vec![MigrationOp::CreateTable(Table {
            name: "users".to_string(),
            schema: "public".to_string(),
            columns,
            column_order: Vec::new(),
            indexes: vec![],
            primary_key: Some(PrimaryKey {
                columns: vec!["id".to_string()],
            }),
            foreign_keys: vec![],
            check_constraints: vec![],
            exclusion_constraints: vec![],
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: vec![],
            rules: vec![],
            partition_by: None,

            owner: None,
            grants: Vec::new(),
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("CREATE TABLE \"public\".\"users\""));
        assert!(sql[0].contains("\"id\" BIGINT NOT NULL"));
        assert!(sql[0].contains("\"name\" TEXT"));
        assert!(sql[0].contains("PRIMARY KEY (\"id\")"));
    }

    #[test]
    fn quote_ident_escapes_quotes() {
        assert_eq!(quote_ident("simple"), "\"simple\"");
        assert_eq!(quote_ident("has\"quote"), "\"has\"\"quote\"");
    }

    #[test]
    fn add_index_generates_valid_sql() {
        let ops = vec![MigrationOp::AddIndex {
            table: QualifiedName::new("public", "users"),
            index: Index {
                name: "users_email_idx".to_string(),
                columns: vec!["email".to_string()],
                unique: true,
                index_type: IndexType::BTree,
                predicate: None,
                is_constraint: false,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE UNIQUE INDEX \"users_email_idx\" ON \"public\".\"users\" (\"email\");"
        );
    }

    #[test]
    fn add_unique_constraint_generates_alter_table() {
        let ops = vec![MigrationOp::AddIndex {
            table: QualifiedName::new("auth", "mfa_amr_claims"),
            index: Index {
                name: "mfa_amr_claims_session_id_authentication_method_pkey".to_string(),
                columns: vec![
                    "session_id".to_string(),
                    "authentication_method".to_string(),
                ],
                unique: true,
                index_type: IndexType::BTree,
                predicate: None,
                is_constraint: true,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"auth\".\"mfa_amr_claims\" ADD CONSTRAINT \"mfa_amr_claims_session_id_authentication_method_pkey\" UNIQUE (\"session_id\", \"authentication_method\");"
        );
    }

    #[test]
    fn drop_unique_constraint_generates_alter_table() {
        let ops = vec![MigrationOp::DropUniqueConstraint {
            table: QualifiedName::new("auth", "mfa_amr_claims"),
            constraint_name: "mfa_amr_claims_session_id_authentication_method_pkey".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"auth\".\"mfa_amr_claims\" DROP CONSTRAINT \"mfa_amr_claims_session_id_authentication_method_pkey\";"
        );
    }

    #[test]
    fn drop_index_generates_schema_qualified_sql() {
        let ops = vec![MigrationOp::DropIndex {
            table: QualifiedName::new("auth", "mfa_factors"),
            index_name: "mfa_factors_user_friendly_name_unique".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "DROP INDEX \"auth\".\"mfa_factors_user_friendly_name_unique\";"
        );
    }

    #[test]
    fn alter_column_type_generates_valid_sql_with_using_clause() {
        let ops = vec![MigrationOp::AlterColumn {
            table: QualifiedName::new("public", "users"),
            column: "name".to_string(),
            changes: ColumnChanges {
                data_type: Some(PgType::Varchar(Some(100))),
                nullable: None,
                default: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"name\" TYPE VARCHAR(100) USING \"name\"::VARCHAR(100);"
        );
    }

    #[test]
    fn alter_column_text_to_uuid_generates_using_clause() {
        let ops = vec![MigrationOp::AlterColumn {
            table: QualifiedName::new("public", "users"),
            column: "id".to_string(),
            changes: ColumnChanges {
                data_type: Some(PgType::Uuid),
                nullable: None,
                default: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"id\" TYPE UUID USING \"id\"::UUID;"
        );
    }

    #[test]
    fn create_view_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateView(View {
            name: "active_users".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users WHERE active = true".to_string(),
            materialized: false,

            owner: None,
            grants: Vec::new(),
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE VIEW \"public\".\"active_users\" AS SELECT * FROM users WHERE active = true;"
        );
    }

    #[test]
    fn create_materialized_view_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateView(View {
            name: "user_stats".to_string(),
            schema: "public".to_string(),
            query: "SELECT COUNT(*) FROM users".to_string(),
            materialized: true,

            owner: None,
            grants: Vec::new(),
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE MATERIALIZED VIEW \"public\".\"user_stats\" AS SELECT COUNT(*) FROM users;"
        );
    }

    #[test]
    fn drop_view_generates_valid_sql() {
        let ops = vec![MigrationOp::DropView {
            name: "public.active_users".to_string(),
            materialized: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP VIEW \"public\".\"active_users\";");
    }

    #[test]
    fn drop_materialized_view_generates_valid_sql() {
        let ops = vec![MigrationOp::DropView {
            name: "public.user_stats".to_string(),
            materialized: true,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP MATERIALIZED VIEW \"public\".\"user_stats\";");
    }

    #[test]
    fn add_foreign_key_generates_valid_sql() {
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

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0]
            .contains("ALTER TABLE \"public\".\"posts\" ADD CONSTRAINT \"posts_user_id_fkey\""));
        assert!(sql[0].contains("FOREIGN KEY (\"user_id\")"));
        assert!(sql[0].contains("REFERENCES \"public\".\"users\" (\"id\")"));
        assert!(sql[0].contains("ON DELETE CASCADE"));
        assert!(sql[0].contains("ON UPDATE NO ACTION"));
    }

    #[test]
    fn add_check_constraint_generates_valid_sql() {
        let ops = vec![MigrationOp::AddCheckConstraint {
            table: QualifiedName::new("public", "products"),
            check_constraint: CheckConstraint {
                name: "price_positive".to_string(),
                expression: "price > 0".to_string(),
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"products\" ADD CONSTRAINT \"price_positive\" CHECK (price > 0);"
        );
    }

    #[test]
    fn drop_check_constraint_generates_valid_sql() {
        let ops = vec![MigrationOp::DropCheckConstraint {
            table: QualifiedName::new("public", "products"),
            constraint_name: "price_positive".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"products\" DROP CONSTRAINT \"price_positive\";"
        );
    }

    #[test]
    fn add_enum_value_generates_valid_sql() {
        let ops = vec![MigrationOp::AddEnumValue {
            enum_name: "public.status".to_string(),
            value: "pending".to_string(),
            position: None,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'pending';"
        );
    }

    #[test]
    fn add_enum_value_with_after_position() {
        let ops = vec![MigrationOp::AddEnumValue {
            enum_name: "public.status".to_string(),
            value: "pending".to_string(),
            position: Some(EnumValuePosition::After("active".to_string())),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'pending' AFTER 'active';"
        );
    }

    #[test]
    fn add_enum_value_with_before_position() {
        let ops = vec![MigrationOp::AddEnumValue {
            enum_name: "public.status".to_string(),
            value: "pending".to_string(),
            position: Some(EnumValuePosition::Before("active".to_string())),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'pending' BEFORE 'active';"
        );
    }

    #[test]
    fn add_enum_value_escapes_quotes() {
        let ops = vec![MigrationOp::AddEnumValue {
            enum_name: "public.status".to_string(),
            value: "it's pending".to_string(),
            position: None,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TYPE \"public\".\"status\" ADD VALUE 'it''s pending';"
        );
    }

    #[test]
    fn create_extension_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateExtension(crate::model::Extension {
            name: "uuid-ossp".to_string(),
            version: None,
            schema: None,
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\";");
    }

    #[test]
    fn create_extension_with_version_and_schema() {
        let ops = vec![MigrationOp::CreateExtension(crate::model::Extension {
            name: "pgcrypto".to_string(),
            version: Some("1.3".to_string()),
            schema: Some("crypto".to_string()),
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE EXTENSION IF NOT EXISTS \"pgcrypto\" SCHEMA \"crypto\" VERSION '1.3';"
        );
    }

    #[test]
    fn drop_extension_generates_valid_sql() {
        let ops = vec![MigrationOp::DropExtension("uuid-ossp".to_string())];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP EXTENSION IF EXISTS \"uuid-ossp\";");
    }

    #[test]
    fn alter_extension_set_schema_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterExtensionSetSchema {
            name: "pgcrypto".to_string(),
            new_schema: "extensions".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER EXTENSION \"pgcrypto\" SET SCHEMA \"extensions\";"
        );
    }

    #[test]
    fn set_comment_policy_generates_valid_sql() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Policy,
            schema: "public".to_string(),
            name: "p_self".to_string(),
            arguments: None,
            column: None,
            target: Some("users".to_string()),
            on_domain: false,
            comment: Some("self-access only".to_string()),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON POLICY \"p_self\" ON \"public\".\"users\" IS 'self-access only';"
        );
    }

    #[test]
    fn set_comment_policy_null_clears() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Policy,
            schema: "public".to_string(),
            name: "p_self".to_string(),
            arguments: None,
            column: None,
            target: Some("users".to_string()),
            on_domain: false,
            comment: None,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON POLICY \"p_self\" ON \"public\".\"users\" IS NULL;"
        );
    }

    #[test]
    fn set_comment_extension_generates_valid_sql() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Extension,
            schema: String::new(),
            name: "uuid-ossp".to_string(),
            arguments: None,
            column: None,
            target: None,
            on_domain: false,
            comment: Some("UUID helpers".to_string()),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON EXTENSION \"uuid-ossp\" IS 'UUID helpers';"
        );
    }

    #[test]
    fn set_comment_extension_null_clears() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Extension,
            schema: String::new(),
            name: "hstore".to_string(),
            arguments: None,
            column: None,
            target: None,
            on_domain: false,
            comment: None,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "COMMENT ON EXTENSION \"hstore\" IS NULL;");
    }

    #[test]
    fn set_comment_constraint_on_table_generates_valid_sql() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Constraint,
            schema: "public".to_string(),
            name: "users_pkey".to_string(),
            arguments: None,
            column: None,
            target: Some("users".to_string()),
            on_domain: false,
            comment: Some("primary key".to_string()),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON CONSTRAINT \"users_pkey\" ON \"public\".\"users\" IS 'primary key';"
        );
    }

    #[test]
    fn set_comment_constraint_on_domain_generates_valid_sql() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Constraint,
            schema: "public".to_string(),
            name: "positive".to_string(),
            arguments: None,
            column: None,
            target: Some("amount".to_string()),
            on_domain: true,
            comment: Some("amount > 0".to_string()),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON CONSTRAINT \"positive\" ON DOMAIN \"public\".\"amount\" IS 'amount > 0';"
        );
    }

    #[test]
    fn set_comment_constraint_null_clears() {
        let ops = vec![MigrationOp::SetComment {
            object_type: CommentObjectType::Constraint,
            schema: "public".to_string(),
            name: "users_pkey".to_string(),
            arguments: None,
            column: None,
            target: Some("users".to_string()),
            on_domain: false,
            comment: None,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "COMMENT ON CONSTRAINT \"users_pkey\" ON \"public\".\"users\" IS NULL;"
        );
    }

    #[test]
    fn create_schema_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateSchema(crate::model::PgSchema {
            name: "auth".to_string(),
            grants: Vec::new(),
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "CREATE SCHEMA IF NOT EXISTS \"auth\";");
    }

    #[test]
    fn drop_schema_generates_valid_sql() {
        let ops = vec![MigrationOp::DropSchema("old_schema".to_string())];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP SCHEMA IF EXISTS \"old_schema\" CASCADE;");
    }

    #[test]
    fn generates_qualified_create_table() {
        let mut columns = BTreeMap::new();
        columns.insert(
            "id".to_string(),
            Column {
                name: "id".to_string(),
                data_type: PgType::BigInt,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        );

        let table = Table {
            schema: "auth".to_string(),
            name: "users".to_string(),
            columns,
            column_order: Vec::new(),
            indexes: vec![],
            primary_key: Some(PrimaryKey {
                columns: vec!["id".to_string()],
            }),
            foreign_keys: vec![],
            check_constraints: vec![],
            exclusion_constraints: vec![],
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: vec![],
            rules: vec![],
            partition_by: None,

            owner: None,
            grants: Vec::new(),
        };

        let op = MigrationOp::CreateTable(table);
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains(r#"CREATE TABLE "auth"."users""#));
    }

    #[test]
    fn create_simple_trigger() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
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
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("CREATE TRIGGER"));
        assert!(sql[0].contains("\"audit_trigger\""));
        assert!(sql[0].contains("AFTER INSERT"));
        assert!(sql[0].contains("ON \"public\".\"users\""));
        assert!(sql[0].contains("FOR EACH ROW"));
        assert!(sql[0].contains("EXECUTE FUNCTION"));
        assert!(sql[0].contains("\"audit_fn\""));
    }

    #[test]
    fn create_trigger_qualifies_pg_catalog_function() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "film_fulltext_trigger".to_string(),
            target_schema: "public".to_string(),
            target_name: "film".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Insert, TriggerEvent::Update],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "pg_catalog".to_string(),
            function_name: "tsvector_update_trigger".to_string(),
            function_args: vec![
                "'fulltext'".to_string(),
                "'pg_catalog.english'".to_string(),
                "'title'".to_string(),
                "'description'".to_string(),
            ],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let sql = generate_sql(&[MigrationOp::CreateTrigger(trigger)]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains(
            "EXECUTE FUNCTION \"pg_catalog\".\"tsvector_update_trigger\"('fulltext', 'pg_catalog.english', 'title', 'description');"
        ));
    }

    #[test]
    fn create_trigger_with_update_of_columns() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "notify_change".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Update],
            update_columns: vec!["email".to_string(), "name".to_string()],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "notify_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("BEFORE UPDATE OF"));
        assert!(sql[0].contains("\"email\""));
        assert!(sql[0].contains("\"name\""));
    }

    #[test]
    fn create_trigger_with_multiple_events() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "log_changes".to_string(),
            target_schema: "public".to_string(),
            target_name: "orders".to_string(),
            timing: TriggerTiming::After,
            events: vec![
                TriggerEvent::Insert,
                TriggerEvent::Update,
                TriggerEvent::Delete,
            ],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "log_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("INSERT OR UPDATE OR DELETE"));
    }

    #[test]
    fn create_trigger_with_when_clause() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "check_amount".to_string(),
            target_schema: "public".to_string(),
            target_name: "orders".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: Some("NEW.amount > 1000".to_string()),
            function_schema: "public".to_string(),
            function_name: "check_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("WHEN (NEW.amount > 1000)"));
    }

    #[test]
    fn drop_trigger() {
        let ops = vec![MigrationOp::DropTrigger {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"DROP TRIGGER "audit_trigger" ON "public"."users";"#
        );
    }

    #[test]
    fn create_constraint_trigger_deferrable_initially_deferred() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "on_farmer_insert_require_junction".to_string(),
            target_schema: "public".to_string(),
            target_name: "farmers".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "check_farmer_junction_link".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: true,
            deferrable: true,
            initially_deferred: true,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"CREATE CONSTRAINT TRIGGER "on_farmer_insert_require_junction" AFTER INSERT ON "public"."farmers" DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "public"."check_farmer_junction_link"();"#
        );
    }

    #[test]
    fn create_constraint_trigger_initially_immediate() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "c".to_string(),
            target_schema: "public".to_string(),
            target_name: "t".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "f".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: true,
            deferrable: true,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("CREATE CONSTRAINT TRIGGER"));
        assert!(sql[0].contains("DEFERRABLE INITIALLY IMMEDIATE"));
    }

    #[test]
    fn create_constraint_trigger_not_deferrable() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "c".to_string(),
            target_schema: "public".to_string(),
            target_name: "t".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "f".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: true,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("CREATE CONSTRAINT TRIGGER"));
        assert!(sql[0].contains("NOT DEFERRABLE"));
    }

    #[test]
    fn alter_trigger_disable() {
        use crate::model::TriggerEnabled;

        let ops = vec![MigrationOp::AlterTriggerEnabled {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
            enabled: TriggerEnabled::Disabled,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"ALTER TABLE "public"."users" DISABLE TRIGGER "audit_trigger";"#
        );
    }

    #[test]
    fn alter_trigger_enable_origin() {
        use crate::model::TriggerEnabled;

        let ops = vec![MigrationOp::AlterTriggerEnabled {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
            enabled: TriggerEnabled::Origin,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"ALTER TABLE "public"."users" ENABLE TRIGGER "audit_trigger";"#
        );
    }

    #[test]
    fn alter_trigger_enable_replica() {
        use crate::model::TriggerEnabled;

        let ops = vec![MigrationOp::AlterTriggerEnabled {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
            enabled: TriggerEnabled::Replica,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"ALTER TABLE "public"."users" ENABLE REPLICA TRIGGER "audit_trigger";"#
        );
    }

    #[test]
    fn alter_trigger_enable_always() {
        use crate::model::TriggerEnabled;

        let ops = vec![MigrationOp::AlterTriggerEnabled {
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            name: "audit_trigger".to_string(),
            enabled: TriggerEnabled::Always,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"ALTER TABLE "public"."users" ENABLE ALWAYS TRIGGER "audit_trigger";"#
        );
    }

    #[test]
    fn create_disabled_trigger_emits_alter() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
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
            enabled: TriggerEnabled::Disabled,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 2);
        assert!(sql[0].contains("CREATE TRIGGER"));
        assert_eq!(
            sql[1],
            r#"ALTER TABLE "public"."users" DISABLE TRIGGER "audit_trigger";"#
        );
    }

    #[test]
    fn sqlgen_create_sequence_minimal() {
        use crate::model::{Sequence, SequenceDataType};

        let seq = Sequence {
            name: "users_id_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: None,
            increment: None,
            min_value: None,
            max_value: None,
            cycle: false,
            cache: None,
            owned_by: None,

            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        let op = MigrationOp::CreateSequence(seq);
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE SEQUENCE \"public\".\"users_id_seq\" AS bigint;"
        );
    }

    #[test]
    fn sqlgen_create_sequence_full() {
        use crate::model::{Sequence, SequenceDataType, SequenceOwner};

        let seq = Sequence {
            name: "counter_seq".to_string(),
            schema: "auth".to_string(),
            data_type: SequenceDataType::Integer,
            start: Some(100),
            increment: Some(5),
            min_value: Some(1),
            max_value: Some(1000),
            cycle: true,
            owner: None,
            grants: Vec::new(),
            cache: Some(10),
            owned_by: Some(SequenceOwner {
                table_schema: "auth".to_string(),
                table_name: "users".to_string(),
                column_name: "id".to_string(),
            }),
            comment: None,
        };
        let op = MigrationOp::CreateSequence(seq);
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("CREATE SEQUENCE \"auth\".\"counter_seq\""));
        assert!(sql[0].contains("AS integer"));
        // PostgreSQL order: INCREMENT BY before START WITH
        assert!(sql[0].contains("INCREMENT BY 5"));
        assert!(sql[0].contains("MINVALUE 1"));
        assert!(sql[0].contains("MAXVALUE 1000"));
        assert!(sql[0].contains("START WITH 100"));
        assert!(sql[0].contains("CACHE 10"));
        assert!(sql[0].contains("CYCLE"));
        assert!(sql[0].contains("OWNED BY \"auth\".\"users\".\"id\""));
    }

    #[test]
    fn sqlgen_drop_sequence() {
        let op = MigrationOp::DropSequence("public.users_id_seq".to_string());
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP SEQUENCE \"public\".\"users_id_seq\";");
    }

    #[test]
    fn sqlgen_alter_sequence_increment() {
        use crate::diff::SequenceChanges;

        let changes = SequenceChanges {
            increment: Some(10),
            ..Default::default()
        };
        let op = MigrationOp::AlterSequence {
            name: "public.counter_seq".to_string(),
            changes,
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("ALTER SEQUENCE \"public\".\"counter_seq\""));
        assert!(sql[0].contains("INCREMENT BY 10"));
    }

    #[test]
    fn sqlgen_alter_sequence_multiple_changes() {
        use crate::diff::SequenceChanges;
        use crate::model::SequenceDataType;

        let changes = SequenceChanges {
            data_type: Some(SequenceDataType::BigInt),
            increment: Some(2),
            min_value: Some(Some(10)),
            max_value: Some(None),
            restart: Some(50),
            cache: Some(20),
            cycle: Some(true),
            owned_by: None,
        };
        let op = MigrationOp::AlterSequence {
            name: "public.my_seq".to_string(),
            changes,
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("ALTER SEQUENCE \"public\".\"my_seq\""));
        assert!(sql[0].contains("AS bigint"));
        assert!(sql[0].contains("INCREMENT BY 2"));
        assert!(sql[0].contains("MINVALUE 10"));
        assert!(sql[0].contains("NO MAXVALUE"));
        assert!(sql[0].contains("RESTART WITH 50"));
        assert!(sql[0].contains("CACHE 20"));
        assert!(sql[0].contains("CYCLE"));
    }

    #[test]
    fn sqlgen_alter_sequence_no_minvalue() {
        use crate::diff::SequenceChanges;

        let changes = SequenceChanges {
            min_value: Some(None),
            ..Default::default()
        };
        let op = MigrationOp::AlterSequence {
            name: "public.seq".to_string(),
            changes,
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("NO MINVALUE"));
    }

    #[test]
    fn sqlgen_alter_sequence_owned_by_none() {
        use crate::diff::SequenceChanges;

        let changes = SequenceChanges {
            owned_by: Some(None),
            ..Default::default()
        };
        let op = MigrationOp::AlterSequence {
            name: "public.seq".to_string(),
            changes,
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("OWNED BY NONE"));
    }

    #[test]
    fn sqlgen_trigger_with_old_table() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "audit_deletes".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Delete],
            update_columns: vec![],
            for_each_row: false,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "audit_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: Some("deleted_rows".to_string()),
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("REFERENCING OLD TABLE AS \"deleted_rows\""));
        assert!(!sql[0].contains("NEW TABLE"));
    }

    #[test]
    fn sqlgen_trigger_with_new_table() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "audit_inserts".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: false,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "audit_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: Some("inserted_rows".to_string()),
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("REFERENCING NEW TABLE AS \"inserted_rows\""));
        assert!(!sql[0].contains("OLD TABLE"));
    }

    #[test]
    fn sqlgen_trigger_with_both_transition_tables() {
        use crate::model::{Trigger, TriggerEnabled, TriggerEvent, TriggerTiming};

        let trigger = Trigger {
            name: "audit_updates".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Update],
            update_columns: vec![],
            for_each_row: false,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "audit_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: Some("old_rows".to_string()),
            new_table_name: Some("new_rows".to_string()),
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![MigrationOp::CreateTrigger(trigger)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(sql[0].contains("REFERENCING OLD TABLE AS \"old_rows\" NEW TABLE AS \"new_rows\""));
    }

    #[test]
    fn sqlgen_create_domain_simple() {
        use crate::model::Domain;

        let domain = Domain {
            schema: "public".to_string(),
            name: "email".to_string(),
            data_type: PgType::Varchar(Some(255)),
            default: None,
            not_null: false,
            collation: None,
            check_constraints: vec![],

            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![MigrationOp::CreateDomain(domain)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE DOMAIN \"public\".\"email\" AS VARCHAR(255);"
        );
    }

    #[test]
    fn sqlgen_create_domain_with_default_and_not_null() {
        use crate::model::Domain;

        let domain = Domain {
            schema: "public".to_string(),
            name: "positive_int".to_string(),
            data_type: PgType::Integer,
            default: Some("0".to_string()),
            not_null: true,
            collation: None,
            check_constraints: vec![],

            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![MigrationOp::CreateDomain(domain)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE DOMAIN \"public\".\"positive_int\" AS INTEGER DEFAULT 0 NOT NULL;"
        );
    }

    #[test]
    fn sqlgen_create_domain_with_check_constraint() {
        use crate::model::{Domain, DomainConstraint};

        let domain = Domain {
            schema: "public".to_string(),
            name: "positive_int".to_string(),
            data_type: PgType::Integer,
            default: None,
            not_null: false,
            collation: None,
            check_constraints: vec![DomainConstraint {
                name: Some("positive_check".to_string()),
                expression: "VALUE > 0".to_string(),
            }],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![MigrationOp::CreateDomain(domain)];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE DOMAIN \"public\".\"positive_int\" AS INTEGER CONSTRAINT \"positive_check\" CHECK (VALUE > 0);"
        );
    }

    #[test]
    fn sqlgen_drop_domain() {
        let ops = vec![MigrationOp::DropDomain("public.email".to_string())];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP DOMAIN \"public\".\"email\";");
    }

    #[test]
    fn sqlgen_alter_domain_set_default() {
        let changes = DomainChanges {
            default: Some(Some("'unknown'".to_string())),
            not_null: None,
        };
        let ops = vec![MigrationOp::AlterDomain {
            name: "public.email".to_string(),
            changes,
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER DOMAIN \"public\".\"email\" SET DEFAULT 'unknown';"
        );
    }

    #[test]
    fn sqlgen_alter_domain_drop_default() {
        let changes = DomainChanges {
            default: Some(None),
            not_null: None,
        };
        let ops = vec![MigrationOp::AlterDomain {
            name: "public.email".to_string(),
            changes,
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "ALTER DOMAIN \"public\".\"email\" DROP DEFAULT;");
    }

    #[test]
    fn sqlgen_alter_domain_set_not_null() {
        let changes = DomainChanges {
            default: None,
            not_null: Some(true),
        };
        let ops = vec![MigrationOp::AlterDomain {
            name: "public.email".to_string(),
            changes,
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "ALTER DOMAIN \"public\".\"email\" SET NOT NULL;");
    }

    #[test]
    fn sqlgen_alter_domain_drop_not_null() {
        let changes = DomainChanges {
            default: None,
            not_null: Some(false),
        };
        let ops = vec![MigrationOp::AlterDomain {
            name: "public.email".to_string(),
            changes,
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "ALTER DOMAIN \"public\".\"email\" DROP NOT NULL;");
    }

    #[test]
    fn strip_ident_quotes_removes_surrounding_quotes() {
        assert_eq!(strip_ident_quotes("\"p_role_name\""), "p_role_name");
        assert_eq!(strip_ident_quotes("p_role_name"), "p_role_name");
        assert_eq!(strip_ident_quotes("\"\"\"triple\"\"\""), "\"triple\"");
        assert_eq!(strip_ident_quotes("\"has\"\"escaped\""), "has\"escaped");
    }

    #[test]
    fn generate_function_ddl_quotes_parameter_names_correctly() {
        use crate::model::{ArgMode, Function, FunctionArg, SecurityType, Volatility};

        let func = Function {
            name: "is_org_admin".to_string(),
            schema: "auth".to_string(),
            arguments: vec![
                FunctionArg {
                    name: Some("p_role_name".to_string()),
                    data_type: "text".to_string(),
                    mode: ArgMode::In,
                    default: None,
                },
                FunctionArg {
                    name: Some("p_enterprise_id".to_string()),
                    data_type: "uuid".to_string(),
                    mode: ArgMode::In,
                    default: Some("null::uuid".to_string()),
                },
            ],
            return_type: "boolean".to_string(),
            language: "sql".to_string(),
            body: "SELECT true".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Definer,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ddl = generate_function_ddl(&func, false);

        assert!(
            ddl.contains("\"p_role_name\" text"),
            "Expected single-quoted param name, got: {ddl}"
        );
        assert!(
            ddl.contains("\"p_enterprise_id\" uuid DEFAULT null::uuid"),
            "Expected single-quoted param with default, got: {ddl}"
        );
        assert!(
            !ddl.contains("\"\"\""),
            "Should not have triple quotes in: {ddl}"
        );
    }

    #[test]
    fn sqlgen_backfill_hint() {
        let op = MigrationOp::BackfillHint {
            table: QualifiedName::new("public", "users"),
            column: "email".to_string(),
            hint: "UPDATE users SET email = <value> WHERE email IS NULL;".to_string(),
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "-- Backfill required: UPDATE users SET email = <value> WHERE email IS NULL;"
        );
    }

    #[test]
    fn sqlgen_set_column_not_null() {
        let op = MigrationOp::SetColumnNotNull {
            table: QualifiedName::new("public", "users"),
            column: "email".to_string(),
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"email\" SET NOT NULL;"
        );
    }

    #[test]
    fn sqlgen_set_column_not_null_with_schema() {
        let op = MigrationOp::SetColumnNotNull {
            table: QualifiedName::new("auth", "users"),
            column: "email".to_string(),
        };
        let sql = generate_sql(&[op]);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"auth\".\"users\" ALTER COLUMN \"email\" SET NOT NULL;"
        );
    }

    #[test]
    fn generate_function_ddl_with_config_params() {
        use crate::model::{Function, SecurityType, Volatility};

        let func = Function {
            name: "test_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Definer,
            config_params: vec![("search_path".to_string(), "public".to_string())],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ddl = generate_function_ddl(&func, false);

        assert!(
            ddl.contains("SET search_path = public"),
            "Expected SET clause in: {ddl}"
        );
    }

    #[test]
    fn generate_function_ddl_with_empty_search_path() {
        use crate::model::{Function, SecurityType, Volatility};

        let func = Function {
            name: "secure_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN END;".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Definer,
            config_params: vec![("search_path".to_string(), "''".to_string())],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ddl = generate_function_ddl(&func, false);

        assert!(
            ddl.contains("SET search_path = ''"),
            "Expected SET search_path = '' in: {ddl}"
        );
    }

    #[test]
    fn generate_function_ddl_with_multiple_config_params() {
        use crate::model::{Function, SecurityType, Volatility};

        let func = Function {
            name: "test_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Definer,
            config_params: vec![
                ("search_path".to_string(), "public".to_string()),
                ("work_mem".to_string(), "'64MB'".to_string()),
            ],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ddl = generate_function_ddl(&func, false);

        assert!(
            ddl.contains("SET search_path = public SET work_mem = '64MB'"),
            "Expected multiple SET clauses in: {ddl}"
        );
    }

    #[test]
    fn create_function_does_not_generate_owner_to() {
        use crate::model::{Function, SecurityType, Volatility};

        // Function with owner set (e.g., from introspection or schema file)
        let func = Function {
            name: "my_func".to_string(),
            schema: "auth".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: Some("supabase_auth_admin".to_string()),
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![MigrationOp::CreateFunction(func)];
        let sql = generate_sql(&ops);

        // Should only generate CREATE FUNCTION, not ALTER FUNCTION ... OWNER TO
        assert_eq!(sql.len(), 1, "Expected 1 SQL statement, got {}", sql.len());
        assert!(
            sql[0].starts_with("CREATE FUNCTION"),
            "Expected CREATE FUNCTION, got: {}",
            sql[0]
        );
        assert!(
            !sql[0].contains("OWNER TO"),
            "Should not contain OWNER TO: {}",
            sql[0]
        );
    }

    #[test]
    fn alter_owner_table_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Table,
            schema: "public".to_string(),
            name: "users".to_string(),
            args: None,
            new_owner: "new_owner".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"users\" OWNER TO new_owner;"
        );
    }

    #[test]
    fn owner_formatting_preserves_existing_behavior() {
        for (owner, expected) in [
            ("Load_Old", "Load_Old"),
            ("load_old", "load_old"),
            ("PuBLiC", "public"),
            ("my-role", "\"my-role\""),
            ("a\"b", "\"a\"\"b\""),
        ] {
            let op = MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Table,
                schema: "public".to_string(),
                name: "items".to_string(),
                args: None,
                new_owner: owner.to_string(),
            };
            assert_eq!(
                generate_sql(&[op])[0],
                format!("ALTER TABLE \"public\".\"items\" OWNER TO {expected};")
            );
        }
    }

    #[test]
    fn alter_owner_view_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::View,
            schema: "public".to_string(),
            name: "active_users".to_string(),
            args: None,
            new_owner: "app_user".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER VIEW \"public\".\"active_users\" OWNER TO app_user;"
        );
    }

    #[test]
    fn alter_owner_sequence_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Sequence,
            schema: "public".to_string(),
            name: "users_id_seq".to_string(),
            args: None,
            new_owner: "db_admin".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER SEQUENCE \"public\".\"users_id_seq\" OWNER TO db_admin;"
        );
    }

    #[test]
    fn alter_owner_function_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Function,
            schema: "auth".to_string(),
            name: "check_user".to_string(),
            args: Some("text, uuid".to_string()),
            new_owner: "supabase_auth_admin".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER FUNCTION \"auth\".\"check_user\"(text, uuid) OWNER TO supabase_auth_admin;"
        );
    }

    #[test]
    fn alter_owner_function_no_args_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Function,
            schema: "public".to_string(),
            name: "get_timestamp".to_string(),
            args: Some("".to_string()),
            new_owner: "app_owner".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER FUNCTION \"public\".\"get_timestamp\"() OWNER TO app_owner;"
        );
    }

    #[test]
    fn alter_owner_type_enum_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Type,
            schema: "public".to_string(),
            name: "user_role".to_string(),
            args: None,
            new_owner: "role_admin".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TYPE \"public\".\"user_role\" OWNER TO role_admin;"
        );
    }

    #[test]
    fn alter_owner_domain_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Domain,
            schema: "public".to_string(),
            name: "email".to_string(),
            args: None,
            new_owner: "domain_owner".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER DOMAIN \"public\".\"email\" OWNER TO domain_owner;"
        );
    }

    #[test]
    fn grant_privileges_table_generates_valid_sql() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Table,
            schema: "public".to_string(),
            name: "users".to_string(),
            args: None,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Select, Privilege::Insert],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"GRANT SELECT, INSERT ON TABLE "public"."users" TO "app_user";"#
        );
    }

    #[test]
    fn grant_and_revoke_privileges_preserve_mixed_case_role() {
        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Table,
                schema: "public".to_string(),
                name: "users".to_string(),
                args: None,
                grantee: "Admin".to_string(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
            },
            MigrationOp::RevokePrivileges {
                object_kind: GrantObjectKind::Table,
                schema: "public".to_string(),
                name: "users".to_string(),
                args: None,
                grantee: "Admin".to_string(),
                privileges: vec![Privilege::Select],
                revoke_grant_option: true,
            },
        ];

        assert_eq!(
            generate_sql(&ops),
            vec![
                "GRANT SELECT ON TABLE \"public\".\"users\" TO \"Admin\";",
                "REVOKE GRANT OPTION FOR SELECT ON TABLE \"public\".\"users\" FROM \"Admin\";",
            ]
        );
    }

    #[test]
    fn grant_privileges_with_grant_option() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Table,
            schema: "public".to_string(),
            name: "users".to_string(),
            args: None,
            grantee: "admin_user".to_string(),
            privileges: vec![Privilege::Select],
            with_grant_option: true,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"GRANT SELECT ON TABLE "public"."users" TO "admin_user" WITH GRANT OPTION;"#
        );
    }

    #[test]
    fn grant_privileges_to_public() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Sequence,
            schema: "public".to_string(),
            name: "user_id_seq".to_string(),
            args: None,
            grantee: "PUBLIC".to_string(),
            privileges: vec![Privilege::Usage],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "GRANT USAGE ON SEQUENCE \"public\".\"user_id_seq\" TO public;"
        );
    }

    #[test]
    fn grant_privileges_function_generates_valid_sql() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Function,
            schema: "public".to_string(),
            name: "calculate".to_string(),
            args: Some("integer, text".to_string()),
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Execute],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"GRANT EXECUTE ON FUNCTION "public"."calculate"(integer, text) TO "app_user";"#
        );
    }

    #[test]
    fn revoke_privileges_generates_valid_sql() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::RevokePrivileges {
            object_kind: GrantObjectKind::Table,
            schema: "public".to_string(),
            name: "users".to_string(),
            args: None,
            grantee: "old_user".to_string(),
            privileges: vec![Privilege::Delete],
            revoke_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"REVOKE DELETE ON TABLE "public"."users" FROM "old_user";"#
        );
    }

    #[test]
    fn revoke_grant_option_generates_valid_sql() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::RevokePrivileges {
            object_kind: GrantObjectKind::View,
            schema: "public".to_string(),
            name: "user_view".to_string(),
            args: None,
            grantee: "viewer".to_string(),
            privileges: vec![Privilege::Select],
            revoke_grant_option: true,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"REVOKE GRANT OPTION FOR SELECT ON TABLE "public"."user_view" FROM "viewer";"#
        );
    }

    #[test]
    fn revoke_privileges_from_public() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::RevokePrivileges {
            object_kind: GrantObjectKind::View,
            schema: "public".to_string(),
            name: "test_view".to_string(),
            args: None,
            grantee: "PUBLIC".to_string(),
            privileges: vec![
                Privilege::Select,
                Privilege::Insert,
                Privilege::Update,
                Privilege::Delete,
                Privilege::Truncate,
                Privilege::References,
                Privilege::Trigger,
            ],
            revoke_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        // PUBLIC should be unquoted lowercase 'public', not ""public"" or "PUBLIC"
        // Note: Views use TABLE keyword in GRANT/REVOKE syntax, not VIEW
        assert_eq!(
            sql[0],
            "REVOKE SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLE \"public\".\"test_view\" FROM public;"
        );
    }

    #[test]
    fn grant_all_privilege_types() {
        use crate::model::Privilege;

        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Table,
            schema: "public".to_string(),
            name: "users".to_string(),
            args: None,
            grantee: "power_user".to_string(),
            privileges: vec![
                Privilege::Select,
                Privilege::Insert,
                Privilege::Update,
                Privilege::Delete,
                Privilege::Truncate,
                Privilege::References,
                Privilege::Trigger,
            ],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(
            sql[0].contains("GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER")
        );
    }

    #[test]
    fn create_version_schema_generates_valid_sql() {
        let ops = vec![MigrationOp::CreateVersionSchema {
            base_schema: "public".to_string(),
            version: "v0001".to_string(),
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "CREATE SCHEMA IF NOT EXISTS \"public_v0001\";");
    }

    #[test]
    fn drop_version_schema_generates_valid_sql() {
        let ops = vec![MigrationOp::DropVersionSchema {
            base_schema: "public".to_string(),
            version: "v0001".to_string(),
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP SCHEMA IF EXISTS \"public_v0001\" CASCADE;");
    }

    #[test]
    fn create_version_view_basic_generates_valid_sql() {
        use crate::model::{ColumnMapping, VersionView};
        let view = VersionView {
            name: "users".to_string(),
            base_schema: "public".to_string(),
            version_schema: "public_v0001".to_string(),
            base_table: "users".to_string(),
            column_mappings: vec![
                ColumnMapping {
                    virtual_name: "id".to_string(),
                    physical_name: "id".to_string(),
                },
                ColumnMapping {
                    virtual_name: "name".to_string(),
                    physical_name: "name".to_string(),
                },
            ],
            security_invoker: false,
            owner: None,
        };
        let ops = vec![MigrationOp::CreateVersionView { view }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE OR REPLACE VIEW \"public_v0001\".\"users\" AS SELECT \"id\" AS \"id\", \"name\" AS \"name\" FROM \"public\".\"users\";"
        );
    }

    #[test]
    fn create_version_view_owner_uses_owner_formatting() {
        use crate::model::{ColumnMapping, VersionView};
        let view = VersionView {
            name: "items".to_string(),
            base_schema: "public".to_string(),
            version_schema: "public_v0001".to_string(),
            base_table: "items".to_string(),
            column_mappings: vec![ColumnMapping {
                virtual_name: "id".to_string(),
                physical_name: "id".to_string(),
            }],
            security_invoker: false,
            owner: Some("Load_Old".to_string()),
        };
        let sql = generate_sql(&[MigrationOp::CreateVersionView { view }]);
        assert_eq!(
            sql[1],
            "ALTER VIEW \"public_v0001\".\"items\" OWNER TO Load_Old;"
        );
    }

    #[test]
    fn create_version_view_with_security_invoker_generates_valid_sql() {
        use crate::model::{ColumnMapping, VersionView};
        let view = VersionView {
            name: "users".to_string(),
            base_schema: "public".to_string(),
            version_schema: "public_v0002".to_string(),
            base_table: "users".to_string(),
            column_mappings: vec![ColumnMapping {
                virtual_name: "id".to_string(),
                physical_name: "id".to_string(),
            }],
            security_invoker: true,
            owner: None,
        };
        let ops = vec![MigrationOp::CreateVersionView { view }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE OR REPLACE VIEW \"public_v0002\".\"users\" WITH (security_invoker = true) AS SELECT \"id\" AS \"id\" FROM \"public\".\"users\";"
        );
    }

    #[test]
    fn create_version_view_with_renamed_column_generates_valid_sql() {
        use crate::model::{ColumnMapping, VersionView};
        let view = VersionView {
            name: "users".to_string(),
            base_schema: "public".to_string(),
            version_schema: "public_v0002".to_string(),
            base_table: "users".to_string(),
            column_mappings: vec![
                ColumnMapping {
                    virtual_name: "id".to_string(),
                    physical_name: "id".to_string(),
                },
                ColumnMapping {
                    virtual_name: "description".to_string(),
                    physical_name: "_pgroll_new_description".to_string(),
                },
            ],
            security_invoker: true,
            owner: None,
        };
        let ops = vec![MigrationOp::CreateVersionView { view }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "CREATE OR REPLACE VIEW \"public_v0002\".\"users\" WITH (security_invoker = true) AS SELECT \"id\" AS \"id\", \"_pgroll_new_description\" AS \"description\" FROM \"public\".\"users\";"
        );
    }

    #[test]
    fn drop_version_view_generates_valid_sql() {
        let ops = vec![MigrationOp::DropVersionView {
            version_schema: "public_v0001".to_string(),
            name: "users".to_string(),
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(sql[0], "DROP VIEW IF EXISTS \"public_v0001\".\"users\";");
    }

    #[test]
    fn alter_default_privileges_grant_generates_valid_sql() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "admin".to_string(),
            schema: Some("public".to_string()),
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Select, Privilege::Insert],
            with_grant_option: false,
            revoke: false,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql.contains(&r#"ALTER DEFAULT PRIVILEGES FOR ROLE "admin" IN SCHEMA "public" GRANT SELECT, INSERT ON TABLES TO "app_user";"#.to_string()),
            "Should generate correct ALTER DEFAULT PRIVILEGES SQL. SQL: {sql:?}"
        );
    }

    #[test]
    fn alter_default_privileges_preserves_current_role_sentinel() {
        use crate::model::DefaultPrivilegeObjectType;

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "CURRENT_ROLE".to_string(),
            schema: None,
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "Admin".to_string(),
            privileges: vec![Privilege::Select],
            with_grant_option: false,
            revoke: false,
        }];

        assert_eq!(
            generate_sql(&ops),
            vec!["ALTER DEFAULT PRIVILEGES FOR ROLE CURRENT_USER GRANT SELECT ON TABLES TO \"Admin\";"]
        );
    }

    #[test]
    fn alter_default_privileges_revoke_generates_valid_sql() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "admin".to_string(),
            schema: None,
            object_type: DefaultPrivilegeObjectType::Functions,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Execute],
            with_grant_option: false,
            revoke: true,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql.contains(&r#"ALTER DEFAULT PRIVILEGES FOR ROLE "admin" REVOKE EXECUTE ON FUNCTIONS FROM "app_user";"#.to_string()),
            "Should generate correct REVOKE SQL without IN SCHEMA. SQL: {sql:?}"
        );
    }

    #[test]
    fn alter_default_privileges_with_grant_option() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "admin".to_string(),
            schema: Some("api".to_string()),
            object_type: DefaultPrivilegeObjectType::Sequences,
            grantee: "service_role".to_string(),
            privileges: vec![Privilege::Usage],
            with_grant_option: true,
            revoke: false,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql.contains(&r#"ALTER DEFAULT PRIVILEGES FOR ROLE "admin" IN SCHEMA "api" GRANT USAGE ON SEQUENCES TO "service_role" WITH GRANT OPTION;"#.to_string()),
            "Should generate SQL WITH GRANT OPTION. SQL: {sql:?}"
        );
    }

    #[test]
    fn alter_default_privileges_public_grantee() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "admin".to_string(),
            schema: Some("public".to_string()),
            object_type: DefaultPrivilegeObjectType::Types,
            grantee: "PUBLIC".to_string(),
            privileges: vec![Privilege::Usage],
            with_grant_option: false,
            revoke: false,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql.contains(&r#"ALTER DEFAULT PRIVILEGES FOR ROLE "admin" IN SCHEMA "public" GRANT USAGE ON TYPES TO public;"#.to_string()),
            "Should not quote PUBLIC grantee. SQL: {sql:?}"
        );
    }

    #[test]
    fn alter_default_privileges_public_target_role_not_quoted() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "public".to_string(),
            schema: Some("api".to_string()),
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Select],
            with_grant_option: false,
            revoke: false,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql[0].contains("FOR ROLE public IN"),
            "target_role 'public' should NOT be quoted. Got: {}",
            sql[0]
        );
        assert!(
            !sql[0].contains(r#"FOR ROLE "public""#),
            "target_role should NOT be double-quoted. Got: {}",
            sql[0]
        );
    }

    #[test]
    fn alter_default_privileges_revoke_named_public_target_role_quoted() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "\0PUBLIC".to_string(),
            schema: None,
            object_type: DefaultPrivilegeObjectType::Functions,
            grantee: "service_role".to_string(),
            privileges: vec![Privilege::Execute],
            with_grant_option: false,
            revoke: true,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql[0].contains("FOR ROLE \"PUBLIC\" REVOKE"),
            "named target_role 'PUBLIC' should be quoted. Got: {}",
            sql[0]
        );
    }

    #[test]
    fn alter_default_privileges_special_char_role_is_quoted() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let ops = vec![MigrationOp::AlterDefaultPrivileges {
            target_role: "my-admin-role".to_string(),
            schema: Some("api".to_string()),
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "app-user".to_string(),
            privileges: vec![Privilege::Select],
            with_grant_option: false,
            revoke: false,
        }];

        let sql = generate_sql(&ops);

        assert!(
            sql[0].contains(r#"FOR ROLE "my-admin-role""#),
            "target_role with hyphen should be quoted. Got: {}",
            sql[0]
        );
        assert!(
            sql[0].contains(r#"TO "app-user""#),
            "grantee with hyphen should be quoted. Got: {}",
            sql[0]
        );
    }

    #[test]
    fn create_policy_keeps_public_as_a_keyword() {
        use crate::model::{Policy, PolicyCommand};

        let ops = vec![MigrationOp::CreatePolicy(Policy {
            name: "admin_policy".to_string(),
            table_schema: "mrv".to_string(),
            table: "TableName".to_string(),
            command: PolicyCommand::All,
            roles: vec!["public".to_string()],
            using_expr: Some("true".to_string()),
            check_expr: None,
            comment: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert!(
            sql[0].contains("TO public"),
            "Role name 'public' should NOT be quoted. Got: {}",
            sql[0]
        );
        assert!(
            !sql[0].contains(r#"TO "public""#),
            "Role name should NOT be double-quoted. Got: {}",
            sql[0]
        );
    }

    #[test]
    fn public_and_named_public_render_distinctly() {
        let policy = Policy {
            name: "p".into(),
            table_schema: "public".into(),
            table: "items".into(),
            command: PolicyCommand::All,
            roles: vec!["public".into(), "\0PUBLIC".into()],
            using_expr: Some("true".into()),
            check_expr: None,
            comment: None,
        };
        let sql = generate_create_policy(&policy);
        assert!(sql.contains(r#"TO public, "PUBLIC""#));

        for grantee in ["PUBLIC", "\0PUBLIC"] {
            let op = MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Table,
                schema: "public".into(),
                name: "items".into(),
                args: None,
                grantee: grantee.into(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
            };
            let expected = if grantee == "PUBLIC" {
                "TO public;"
            } else {
                "TO \"PUBLIC\";"
            };
            assert!(generate_sql(&[op])[0].ends_with(expected));
        }
    }

    #[test]
    fn format_role_name_edge_cases() {
        assert_eq!(format_role_name("public"), "public");
        assert_eq!(format_role_name("PUBLIC"), "public");
        assert_eq!(format_role_name("\0PUBLIC"), "\"PUBLIC\"");
        assert_eq!(format_role_name("Public"), "\"Public\"");
        assert_eq!(format_role_name("CURRENT_ROLE"), "CURRENT_USER");
        assert_eq!(format_role_name("current_role"), "CURRENT_USER");
        assert_eq!(format_role_name("\0CURRENT_ROLE"), "\"CURRENT_ROLE\"");
        assert_eq!(format_role_name("\0current_role"), "\"current_role\"");
        assert_eq!(format_role_name("current_user"), "current_user");
        assert_eq!(format_role_name("\0current_user"), "\"current_user\"");

        assert_eq!(format_role_name("select"), "\"select\"");
        assert_eq!(format_role_name("Admin"), "\"Admin\"");
        assert_eq!(format_role_name("aDmin"), "\"aDmin\"");
        assert_eq!(format_role_name("a\"b"), "\"a\"\"b\"");
        assert_eq!(format_role_name("my-role"), "\"my-role\""); // hyphen
        assert_eq!(format_role_name("my role"), "\"my role\""); // space
        assert_eq!(format_role_name("123role"), "\"123role\""); // starts with digit
        assert_eq!(format_role_name(""), "\"\""); // empty string
    }

    #[test]
    fn grant_on_schema_uses_unqualified_name() {
        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Schema,
            schema: "auth".to_string(),
            name: "auth".to_string(),
            args: None,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Usage, Privilege::Create],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"GRANT USAGE, CREATE ON SCHEMA "auth" TO "app_user";"#
        );
    }

    #[test]
    fn revoke_on_schema_uses_unqualified_name() {
        let ops = vec![MigrationOp::RevokePrivileges {
            object_kind: GrantObjectKind::Schema,
            schema: "auth".to_string(),
            name: "auth".to_string(),
            args: None,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Usage, Privilege::Create],
            revoke_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"REVOKE USAGE, CREATE ON SCHEMA "auth" FROM "app_user";"#
        );
    }

    #[test]
    fn grant_on_type_uses_qualified_name() {
        let ops = vec![MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Type,
            schema: "public".to_string(),
            name: "user_role".to_string(),
            args: None,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Usage],
            with_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"GRANT USAGE ON TYPE "public"."user_role" TO "app_user";"#
        );
    }

    #[test]
    fn revoke_on_domain_uses_qualified_name() {
        let ops = vec![MigrationOp::RevokePrivileges {
            object_kind: GrantObjectKind::Domain,
            schema: "public".to_string(),
            name: "email".to_string(),
            args: None,
            grantee: "app_user".to_string(),
            privileges: vec![Privilege::Usage],
            revoke_grant_option: false,
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"REVOKE USAGE ON DOMAIN "public"."email" FROM "app_user";"#
        );
    }

    #[test]
    fn drop_policy_uses_if_exists() {
        let ops = vec![MigrationOp::DropPolicy {
            table: QualifiedName::new("mrv", "Season"),
            name: "season_owner_update".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            r#"DROP POLICY IF EXISTS "season_owner_update" ON "mrv"."Season";"#
        );
    }

    #[test]
    fn add_boolean_array_column() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "settings"),
            column: Column {
                name: "flags".to_string(),
                data_type: PgType::Array(Box::new(PgType::Boolean)),
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"settings\" ADD COLUMN \"flags\" BOOLEAN[] NOT NULL;"
        );
    }

    #[test]
    fn add_varchar_array_column() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "data"),
            column: Column {
                name: "names".to_string(),
                data_type: PgType::Array(Box::new(PgType::Varchar(Some(100)))),
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"data\" ADD COLUMN \"names\" VARCHAR(100)[];"
        );
    }

    #[test]
    fn add_integer_array_column() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "data"),
            column: Column {
                name: "scores".to_string(),
                data_type: PgType::Array(Box::new(PgType::Integer)),
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"data\" ADD COLUMN \"scores\" INTEGER[];"
        );
    }

    #[test]
    fn alter_owner_partition_generates_alter_table_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::Partition,
            schema: "public".to_string(),
            name: "orders_2024".to_string(),
            args: None,
            new_owner: "analytics_user".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"orders_2024\" OWNER TO analytics_user;"
        );
    }

    #[test]
    fn detach_partition_generates_alter_table_detach_sql() {
        use crate::model::{Partition, PartitionBound};

        let ops = vec![MigrationOp::DetachPartition(Partition {
            name: "events_2024".to_string(),
            schema: "public".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "events".to_string(),
            bound: PartitionBound::Range {
                from: vec!["'2024-01-01'".to_string()],
                to: vec!["'2024-07-01'".to_string()],
            },
            indexes: Vec::new(),
            check_constraints: Vec::new(),
            owner: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"events\" DETACH PARTITION \"public\".\"events_2024\";"
        );
    }

    #[test]
    fn attach_partition_generates_alter_table_attach_for_values_sql() {
        use crate::model::{Partition, PartitionBound};

        let ops = vec![MigrationOp::AttachPartition(Partition {
            name: "events_2024".to_string(),
            schema: "public".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "events".to_string(),
            bound: PartitionBound::Range {
                from: vec!["'2024-01-01'".to_string()],
                to: vec!["'2025-01-01'".to_string()],
            },
            indexes: Vec::new(),
            check_constraints: Vec::new(),
            owner: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"events\" ATTACH PARTITION \"public\".\"events_2024\" FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');"
        );
    }

    #[test]
    fn attach_default_partition_generates_alter_table_attach_default_sql() {
        use crate::model::{Partition, PartitionBound};

        let ops = vec![MigrationOp::AttachPartition(Partition {
            name: "events_other".to_string(),
            schema: "public".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "events".to_string(),
            bound: PartitionBound::Default,
            indexes: Vec::new(),
            check_constraints: Vec::new(),
            owner: None,
        })];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"events\" ATTACH PARTITION \"public\".\"events_other\" DEFAULT;"
        );
    }

    #[test]
    fn alter_owner_materialized_view_generates_valid_sql() {
        let ops = vec![MigrationOp::AlterOwner {
            object_kind: OwnerObjectKind::MaterializedView,
            schema: "public".to_string(),
            name: "summary".to_string(),
            args: None,
            new_owner: "analytics_user".to_string(),
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER MATERIALIZED VIEW \"public\".\"summary\" OWNER TO analytics_user;"
        );
    }

    #[test]
    fn alter_materialized_view_emits_separate_drop_and_create() {
        let ops = vec![MigrationOp::AlterView {
            name: "public.summary".to_string(),
            new_view: View {
                name: "summary".to_string(),
                schema: "public".to_string(),
                query: "SELECT count(*) FROM orders".to_string(),
                materialized: true,
                owner: None,
                grants: vec![],
                comment: None,
            },
        }];

        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 2);
        assert_eq!(
            sql[0],
            "DROP MATERIALIZED VIEW IF EXISTS \"public\".\"summary\";"
        );
        assert_eq!(
            sql[1],
            "CREATE MATERIALIZED VIEW \"public\".\"summary\" AS SELECT count(*) FROM orders;"
        );
    }

    #[test]
    fn add_column_with_time_type_generates_valid_sql() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "events"),
            column: Column {
                name: "start_time".to_string(),
                data_type: PgType::Time,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"events\" ADD COLUMN \"start_time\" TIME NOT NULL;"
        );
    }

    #[test]
    fn add_column_with_time_tz_type_generates_valid_sql() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "events"),
            column: Column {
                name: "end_time".to_string(),
                data_type: PgType::TimeTz,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"events\" ADD COLUMN \"end_time\" TIME WITH TIME ZONE NOT NULL;"
        );
    }

    #[test]
    fn add_column_with_interval_type_generates_valid_sql() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "schedules"),
            column: Column {
                name: "duration".to_string(),
                data_type: PgType::Interval,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"schedules\" ADD COLUMN \"duration\" INTERVAL NOT NULL;"
        );
    }

    #[test]
    fn add_column_with_bytea_type_generates_valid_sql() {
        let ops = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "blobs"),
            column: Column {
                name: "data".to_string(),
                data_type: PgType::Bytea,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        }];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 1);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"blobs\" ADD COLUMN \"data\" BYTEA NOT NULL;"
        );
    }

    #[test]
    fn add_column_with_char_type_generates_valid_sql() {
        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "codes"),
                column: Column {
                    name: "code".to_string(),
                    data_type: PgType::Char(Some(10)),
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "codes"),
                column: Column {
                    name: "flag".to_string(),
                    data_type: PgType::Char(None),
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
        ];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 2);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"codes\" ADD COLUMN \"code\" CHAR(10) NOT NULL;"
        );
        assert_eq!(
            sql[1],
            "ALTER TABLE \"public\".\"codes\" ADD COLUMN \"flag\" CHAR(1) NOT NULL;"
        );
    }

    #[test]
    fn add_column_with_point_and_xml_types_generates_valid_sql() {
        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "misc"),
                column: Column {
                    name: "coordinates".to_string(),
                    data_type: PgType::Point,
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "misc"),
                column: Column {
                    name: "content".to_string(),
                    data_type: PgType::Xml,
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
        ];
        let sql = generate_sql(&ops);
        assert_eq!(sql.len(), 2);
        assert_eq!(
            sql[0],
            "ALTER TABLE \"public\".\"misc\" ADD COLUMN \"coordinates\" POINT NOT NULL;"
        );
        assert_eq!(
            sql[1],
            "ALTER TABLE \"public\".\"misc\" ADD COLUMN \"content\" XML NOT NULL;"
        );
    }

    #[test]
    fn expression_index_generates_unquoted_expression() {
        let index = Index {
            name: "idx_users_lower_email".to_string(),
            columns: vec!["lower(email)".to_string()],
            unique: false,
            index_type: IndexType::BTree,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "users", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"idx_users_lower_email\" ON \"public\".\"users\" (lower(email));"
        );
    }

    #[test]
    fn mixed_expression_and_regular_columns_in_index() {
        let index = Index {
            name: "idx_mixed".to_string(),
            columns: vec!["name".to_string(), "lower(email)".to_string()],
            unique: true,
            index_type: IndexType::BTree,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "users", &index);
        assert_eq!(
            sql,
            "CREATE UNIQUE INDEX \"idx_mixed\" ON \"public\".\"users\" (\"name\", lower(email));"
        );
    }

    #[test]
    fn cast_expression_in_index_not_quoted() {
        let index = Index {
            name: "idx_cast".to_string(),
            columns: vec!["(created_at::date)".to_string()],
            unique: false,
            index_type: IndexType::BTree,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "events", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"idx_cast\" ON \"public\".\"events\" ((created_at::date));"
        );
    }

    #[test]
    fn gist_index_generates_using_gist_clause() {
        let index = Index {
            name: "polygon_geometry_idx".to_string(),
            columns: vec!["(geometry::geography)".to_string()],
            unique: false,
            index_type: IndexType::Gist,
            predicate: Some("geometry IS NOT NULL".to_string()),
            is_constraint: false,
        };
        let sql = generate_create_index("mrv", "Polygon", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"polygon_geometry_idx\" ON \"mrv\".\"Polygon\" USING gist ((geometry::geography)) WHERE (geometry IS NOT NULL);"
        );
    }

    #[test]
    fn gin_index_generates_using_gin_clause() {
        let index = Index {
            name: "documents_content_idx".to_string(),
            columns: vec!["content".to_string()],
            unique: false,
            index_type: IndexType::Gin,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "documents", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"documents_content_idx\" ON \"public\".\"documents\" USING gin (\"content\");"
        );
    }

    #[test]
    fn hash_index_generates_using_hash_clause() {
        let index = Index {
            name: "users_session_idx".to_string(),
            columns: vec!["session_token".to_string()],
            unique: false,
            index_type: IndexType::Hash,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "users", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"users_session_idx\" ON \"public\".\"users\" USING hash (\"session_token\");"
        );
    }

    #[test]
    fn btree_index_generates_without_using_clause() {
        let index = Index {
            name: "users_email_idx".to_string(),
            columns: vec!["email".to_string()],
            unique: false,
            index_type: IndexType::BTree,
            predicate: None,
            is_constraint: false,
        };
        let sql = generate_create_index("public", "users", &index);
        assert_eq!(
            sql,
            "CREATE INDEX \"users_email_idx\" ON \"public\".\"users\" (\"email\");"
        );
    }
}
