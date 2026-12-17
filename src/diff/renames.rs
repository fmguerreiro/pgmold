use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use sqlparser::{ast::Ident, dialect::PostgreSqlDialect, parser::Parser, tokenizer::Token};

use super::rename_references::{rename_column_references, rename_table_references};
use super::table_elements::indexes_semantically_equal;
use super::{compute_diff_with_flags, diff_table_elements, DiffOptions, MigrationOp};
use crate::lint::{LintResult, LintSeverity};
use crate::model::{
    qualified_name, Column, ConstraintCommentKey, Index, Partition, QualifiedName, Schema,
    SequenceOwner, Table,
};
use crate::pg::sqlgen::strip_ident_quotes;
use crate::util::{optional_expressions_equal, Result, SchemaError};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone)]
pub struct Rename(MigrationOp);

impl Rename {
    pub(crate) fn table_names(&self) -> Option<((&str, &str), &str)> {
        match &self.0 {
            MigrationOp::RenameTable { schema, from, to } => Some(((schema, from), to)),
            _ => None,
        }
    }

    pub(crate) fn catalog_names(&self) -> (&str, Option<&str>) {
        match &self.0 {
            MigrationOp::RenameTable { from, to, .. }
            | MigrationOp::RenameIndex { from, to, .. } => (from, Some(to)),
            MigrationOp::RenameColumn { table, .. } => (&table.name, None),
            _ => unreachable!("a directive contains only a rename"),
        }
    }

    fn relation_names(&self) -> Option<(&str, &str, &str)> {
        match &self.0 {
            MigrationOp::RenameTable { schema, from, to } => Some((schema, from, to)),
            MigrationOp::RenameIndex { table, from, to } => Some((&table.schema, from, to)),
            _ => None,
        }
    }
}

impl FromStr for Rename {
    type Err = SchemaError;

    fn from_str(input: &str) -> Result<Self> {
        let invalid = || {
            invalid_rename(format!(
                "{input:?}: expected schema.old:new, schema.table.old:new, or index:schema.table.old:new"
            ))
        };
        let (is_index, names) = match input.strip_prefix("index:") {
            Some(names) => (true, names),
            None => (false, input),
        };
        let mut parser = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(names)
            .map_err(|_| invalid())?;
        let schema = parse_ident(&mut parser).ok_or_else(invalid)?;
        parser.expect_token(&Token::Period).map_err(|_| invalid())?;
        let relation = parse_ident(&mut parser).ok_or_else(invalid)?;
        let member = if parser.consume_token(&Token::Period) {
            Some(parse_ident(&mut parser).ok_or_else(invalid)?)
        } else {
            None
        };
        parser.expect_token(&Token::Colon).map_err(|_| invalid())?;
        let to = parse_ident(&mut parser).ok_or_else(invalid)?;
        parser.expect_token(&Token::EOF).map_err(|_| invalid())?;
        // The model uses dot-joined keys and cannot represent a dotted schema unambiguously.
        if schema.contains('.') {
            return Err(invalid_rename(
                "schema names containing dots are not supported",
            ));
        }
        Ok(Self(match (is_index, member) {
            (false, None) => MigrationOp::RenameTable {
                schema,
                from: relation,
                to,
            },
            (false, Some(from)) => MigrationOp::RenameColumn {
                table: QualifiedName::new(&schema, &relation),
                from,
                to,
            },
            (true, Some(from)) => MigrationOp::RenameIndex {
                table: QualifiedName::new(&schema, &relation),
                from,
                to,
            },
            (true, None) => return Err(invalid()),
        }))
    }
}

fn parse_ident(parser: &mut Parser<'_>) -> Option<String> {
    let Ident {
        value, quote_style, ..
    } = parser.parse_identifier().ok()?;
    if value.is_empty() || value.len() > 63 || value.contains('\0') {
        return None;
    }
    match quote_style {
        None => Some(value.to_ascii_lowercase()),
        Some('"') => Some(value),
        _ => None,
    }
}

fn invalid_rename(message: impl std::fmt::Display) -> SchemaError {
    SchemaError::ValidationError(format!("Invalid rename {message}"))
}

pub(crate) fn diff_with_renames(
    current: &Schema,
    target: &Schema,
    renames: &[Rename],
    options: &DiffOptions<'_>,
    reverse: bool,
    live_relations: Option<&BTreeMap<QualifiedName, bool>>,
) -> Result<(Vec<MigrationOp>, Vec<LintResult>)> {
    let diff = |from, to| {
        compute_diff_with_flags(
            from,
            to,
            options.manage_ownership,
            options.manage_grants,
            options.excluded_grant_roles,
        )
    };
    if renames.is_empty() {
        return Ok((
            if reverse {
                diff(target, current)
            } else {
                diff(current, target)
            },
            Vec::new(),
        ));
    }

    let is_visible = |name: &QualifiedName| {
        live_relations.map_or(name.schema == "public", |relations| {
            relations.get(name).copied().unwrap_or(false)
        })
    };
    let mut forward = Prepared::new(current, target, renames, &is_visible)?;
    if let Some(relations) = live_relations {
        forward.check_live_namespace(renames, relations)?;
    }
    let warnings = std::mem::take(&mut forward.warnings);
    let (mut prepared, target) = if reverse {
        (
            Prepared::new(target, current, &forward.inverse(), &|name| {
                name.schema == "public"
            })?,
            current,
        )
    } else {
        (forward, target)
    };
    let remaining = diff(&prepared.source, target);
    prepared.check_remaining_ops(&remaining, target)?;
    prepared.ops.extend(remaining);
    Ok((prepared.ops, warnings))
}

struct Prepared {
    source: Schema,
    ops: Vec<MigrationOp>,
    warnings: Vec<LintResult>,
}

impl Prepared {
    fn new(
        source: &Schema,
        target: &Schema,
        renames: &[Rename],
        is_visible: &dyn Fn(&QualifiedName) -> bool,
    ) -> Result<Self> {
        let mut prepared = Self {
            source: source.clone(),
            ops: Vec::new(),
            warnings: Vec::new(),
        };
        let mut relations = BTreeSet::new();
        let mut table_names = BTreeMap::new();
        let mut already_tables = Vec::new();
        // Member directives name the table as it was before the migration.
        for Rename(op) in renames {
            if let MigrationOp::RenameTable { schema, from, to } = op {
                let old = QualifiedName::new(schema, from);
                let new = QualifiedName::new(schema, to);
                claim_names(&mut relations, old.clone(), new.clone())?;
                if prepared.rename_table(target, &old, &new, is_visible)? {
                    prepared.ops.push(op.clone());
                } else {
                    already_tables.push((old.clone(), new.clone()));
                }
                table_names.insert(old, new);
            }
        }
        let mut columns = BTreeSet::new();
        let mut column_checks = Vec::new();
        for Rename(op) in renames {
            if let MigrationOp::RenameColumn { table, from, to } = op {
                let table = table_names.get(table).unwrap_or(table);
                claim_names(&mut columns, (table, from), (table, to))?;
                // The table-rename projection schema-qualifies its rewritten view references.
                let table_was_renamed = prepared.ops.iter().any(|op| {
                    matches!(op, MigrationOp::RenameTable { schema, to, .. }
                        if schema == &table.schema && to == &table.name)
                });
                let pending = prepared.rename_column(target, table, from, to, &|name| {
                    !(table_was_renamed && name == table) && is_visible(name)
                })?;
                column_checks.push((table, from, to, pending));
            }
        }
        for (table, from, to, pending) in column_checks {
            let key = table.to_string();
            let actual = &prepared.source.tables[&key].columns[to];
            let desired = &target.tables[&key].columns[to];
            let label = format!("column {table}.{from} to {to}");
            let same_generation = optional_expressions_equal(&actual.generated, &desired.generated);
            if pending {
                if !same_partition_key(&prepared.source.tables[&key], &target.tables[&key]) {
                    return Err(invalid_rename(format!(
                        "{label}: cannot change the partition key in the same plan"
                    )));
                }
                if desired.generated.is_some() && !same_generation {
                    return Err(invalid_rename(format!(
                        "{label}: cannot rename and replace a generated column in the same plan"
                    )));
                }
            } else if same_generation && same_column_definition(actual, desired) {
                prepared.already_applied(label);
            } else {
                return Err(source_error(&label, false));
            }
        }
        for Rename(op) in renames {
            if let MigrationOp::RenameIndex { table, from, to } = op {
                let table = table_names.get(table).unwrap_or(table);
                claim_names(
                    &mut relations,
                    QualifiedName::new(&table.schema, from),
                    QualifiedName::new(&table.schema, to),
                )?;
                prepared.rename_index(target, table, from, to)?;
            }
        }
        for name in table_names.values() {
            let key = name.to_string();
            if !same_partition_key(&prepared.source.tables[&key], &target.tables[&key]) {
                return Err(invalid_rename(format!(
                    "table {name}: cannot change the partition key in the same plan"
                )));
            }
        }
        for (old, new) in already_tables {
            let from = &prepared.source.tables[&new.to_string()];
            let to = &target.tables[&new.to_string()];
            let mut differences = Vec::new();
            diff_table_elements(from, to, &mut differences);
            if !differences.is_empty()
                || to.columns.iter().any(|(name, column)| {
                    let actual = &from.columns[name];
                    !same_column_definition(actual, column)
                        || !optional_expressions_equal(&actual.generated, &column.generated)
                })
            {
                return Err(invalid_rename(format!("table {old} to {new}: source is missing and destination does not match the target table")));
            }
            prepared.already_applied(format_args!("table {old} to {new}"));
        }
        Ok(prepared)
    }

    fn rename_table(
        &mut self,
        target: &Schema,
        old: &QualifiedName,
        new: &QualifiedName,
        is_visible: &dyn Fn(&QualifiedName) -> bool,
    ) -> Result<bool> {
        let old_key = old.to_string();
        let new_key = new.to_string();
        let label = format!("table {old} to {new}");
        require_target(
            target.tables.contains_key(&old_key),
            target.tables.contains_key(&new_key),
            &label,
        )?;
        let exists = self.source.tables.contains_key(&old_key);
        let occupied = relation_exists(&self.source, new);
        match (exists, occupied) {
            (true, false) => {
                rename_table_references(&mut self.source, old, new, is_visible(old));
                let mut table = self.source.tables.remove(&old_key).unwrap();
                table.name.clone_from(&new.name);
                self.source.tables.insert(new_key, table);
                Ok(true)
            }
            (false, true) if self.source.tables.contains_key(&new_key) => Ok(false),
            _ => Err(source_error(&label, exists)),
        }
    }

    fn rename_column(
        &mut self,
        target: &Schema,
        table: &QualifiedName,
        from: &str,
        to: &str,
        is_visible: &dyn Fn(&QualifiedName) -> bool,
    ) -> Result<bool> {
        let key = table.to_string();
        let label = format!("column {table}.{from} to {to}");
        let target_table = target
            .tables
            .get(&key)
            .ok_or_else(|| invalid_rename(format!("{label}: target table is missing")))?;
        require_target(
            target_table.columns.contains_key(from),
            target_table.columns.contains_key(to),
            &label,
        )?;
        let source_table = self
            .source
            .tables
            .get_mut(&key)
            .ok_or_else(|| invalid_rename(format!("{label}: source table is missing")))?;
        let occupied = source_table.columns.contains_key(to);
        if source_table.partition_by.iter().any(|partition| {
            partition.columns.iter().any(|key| {
                partition_column(key, |name| source_table.columns.contains_key(name)).is_none()
            })
        }) {
            return Err(invalid_rename(format!(
                "{label}: cannot resolve the quoted partition key unambiguously"
            )));
        }
        match (source_table.columns.remove(from), occupied) {
            (Some(mut column), false) => {
                column.name = to.to_owned();
                source_table.columns.insert(to.to_owned(), column);
                rename_column_references(&mut self.source, table, from, to, is_visible)?;
                self.ops.push(MigrationOp::RenameColumn {
                    table: table.clone(),
                    from: from.to_owned(),
                    to: to.to_owned(),
                });
                Ok(true)
            }
            (None, true) => Ok(false),
            (old, _) => Err(source_error(&label, old.is_some())),
        }
    }

    fn rename_index(
        &mut self,
        target: &Schema,
        table: &QualifiedName,
        from: &str,
        to: &str,
    ) -> Result<()> {
        let key = table.to_string();
        let label = format!("index {table}.{from} to {to}");
        let target_indexes = indexes(target, &key);
        let desired = target_indexes.iter().find(|index| index.name == to);
        require_target(
            target_indexes.iter().any(|index| index.name == from),
            desired.is_some(),
            &label,
        )?;
        let desired = desired.unwrap();
        let occupied = relation_exists(&self.source, &QualifiedName::new(&table.schema, to));
        let source_indexes = indexes(&self.source, &key);
        if let Some(position) = source_indexes.iter().position(|index| index.name == from) {
            if occupied {
                return Err(source_error(&label, true));
            }
            let source_indexes = if let Some(table) = self.source.tables.get_mut(&key) {
                &mut table.indexes
            } else {
                &mut self.source.partitions.get_mut(&key).unwrap().indexes
            };
            let index = &mut source_indexes[position];
            index.name = to.to_owned();
            if !same_index_definition(index, desired) {
                return Err(invalid_rename(format!(
                    "{label}: renaming an index cannot change its definition"
                )));
            }
            if index.is_constraint {
                let previous = ConstraintCommentKey::new(&key, from);
                if let Some(comment) = self.source.table_constraint_comments.remove(&previous) {
                    self.source
                        .table_constraint_comments
                        .insert(ConstraintCommentKey::new(&key, to), comment);
                }
            }
            self.ops.push(MigrationOp::RenameIndex {
                table: table.clone(),
                from: from.to_owned(),
                to: to.to_owned(),
            });
        } else if source_indexes
            .iter()
            .any(|index| same_index_definition(index, desired))
        {
            self.already_applied(label);
        } else {
            return Err(source_error(&label, false));
        }
        Ok(())
    }

    fn already_applied(&mut self, label: impl std::fmt::Display) {
        self.warnings.push(LintResult {
            rule: "warn_rename_already_applied",
            severity: LintSeverity::Warning,
            message: format!("Rename {label} is already applied; remove the directive"),
        });
    }

    fn inverse(&self) -> Vec<Rename> {
        self.ops
            .iter()
            .map(|op| {
                Rename(match op {
                    MigrationOp::RenameTable { schema, from, to } => MigrationOp::RenameTable {
                        schema: schema.clone(),
                        from: to.clone(),
                        to: from.clone(),
                    },
                    MigrationOp::RenameColumn { table, from, to } => MigrationOp::RenameColumn {
                        table: table.clone(),
                        from: to.clone(),
                        to: from.clone(),
                    },
                    MigrationOp::RenameIndex { table, from, to } => MigrationOp::RenameIndex {
                        table: table.clone(),
                        from: to.clone(),
                        to: from.clone(),
                    },
                    _ => unreachable!("only rename operations are prepared"),
                })
            })
            .collect()
    }

    fn check_live_namespace(
        &self,
        renames: &[Rename],
        relations: &BTreeMap<QualifiedName, bool>,
    ) -> Result<()> {
        for (schema, from, to) in renames.iter().filter_map(Rename::relation_names) {
            let old = QualifiedName::new(schema, from);
            let pending = self.ops.iter().any(|op| match op {
                MigrationOp::RenameTable {
                    schema: ns,
                    from: name,
                    ..
                } => ns == schema && name == from,
                MigrationOp::RenameIndex {
                    table, from: name, ..
                } => table.schema == schema && name == from,
                _ => false,
            });
            let exists = relations.contains_key(&old);
            let new = QualifiedName::new(schema, to);
            if (exists || pending) && relations.contains_key(&new) {
                return Err(invalid_rename(format!(
                    "destination {new} is already occupied"
                )));
            }
            match (exists, pending) {
                (true, false) => {
                    return Err(invalid_rename(format!(
                        "source {old} exists but is not the declared table or index"
                    )))
                }
                (false, true) => {
                    return Err(invalid_rename(format!("source {old} no longer exists")))
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn check_remaining_ops(&self, remaining: &[MigrationOp], target: &Schema) -> Result<()> {
        for op in remaining {
            match op {
                MigrationOp::AlterView { name, new_view }
                    if new_view.materialized
                        && self.ops.iter().any(|op| {
                            matches!(
                                op,
                                MigrationOp::RenameTable { .. } | MigrationOp::RenameColumn { .. }
                            )
                        }) =>
                {
                    return Err(invalid_rename(format!("would rebuild materialized view {name} in the same plan; separate the rename and view changes")));
                }
                MigrationOp::DropSequence(name)
                    if self.source.sequences[name]
                        .owned_by
                        .as_ref()
                        .is_some_and(|owner| self.renames_sequence_owner(owner)) =>
                {
                    return Err(invalid_rename(format!("would drop owned sequence {name}; declare the existing sequence and column default explicitly to preserve its counter")));
                }
                MigrationOp::DetachPartition(partition) => {
                    let name = qualified_name(&partition.schema, &partition.name);
                    let moves = target.partitions.get(&name).is_some_and(|desired| {
                        desired.parent_schema != partition.parent_schema
                            || desired.parent_name != partition.parent_name
                    });
                    if moves && self.ops.iter().any(|rename| {
                        matches!(rename, MigrationOp::RenameColumn { table, .. } if has_parent(&self.source, partition, table))
                    }) {
                        return Err(invalid_rename(format!("cannot rename an inherited column and move partition {name} in the same plan")));
                    }
                }
                MigrationOp::DropFunction { name, args }
                | MigrationOp::DropAggregate { name, args }
                | MigrationOp::DropOperator { name, args }
                    if self.drops_renamed_signature(name, args) =>
                {
                    return Err(invalid_rename(format!("{name}({args}) uses a renamed table's row type; change the signature separately")));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn renames_sequence_owner(&self, owner: &SequenceOwner) -> bool {
        self.ops.iter().any(|op| match op {
            MigrationOp::RenameTable { schema, to, .. } => {
                schema == &owner.table_schema && to == &owner.table_name
            }
            MigrationOp::RenameColumn { table, to, .. } => {
                table.schema == owner.table_schema
                    && table.name == owner.table_name
                    && to == &owner.column_name
            }
            _ => false,
        })
    }

    fn drops_renamed_signature(&self, name: &str, args: &str) -> bool {
        if !self
            .ops
            .iter()
            .any(|op| matches!(op, MigrationOp::RenameTable { .. }))
        {
            return false;
        }
        let matches_type = |data_type: &str| {
            let Some((schema, name)) = row_type_name(data_type) else {
                return false;
            };
            self.ops.iter().any(|op| {
                matches!(op,
                    MigrationOp::RenameTable { schema: ns, from, .. }
                        if schema.as_ref().is_none_or(|s| s == ns) && &name == from
                )
            })
        };
        self.source.functions.values().any(|function| {
            qualified_name(&function.schema, &function.name) == name
                && function.args_string() == args
                && function
                    .arguments
                    .iter()
                    .any(|arg| matches_type(&arg.data_type))
        }) || self.source.aggregates.values().any(|aggregate| {
            qualified_name(&aggregate.schema, &aggregate.name) == name
                && aggregate.args_string() == args
                && aggregate.args.iter().any(|arg| matches_type(arg))
        }) || self.source.operators.values().any(|operator| {
            qualified_name(&operator.schema, &operator.name) == name
                && operator.args_string() == args
                && operator
                    .left_type
                    .iter()
                    .chain(&operator.right_type)
                    .any(|arg| matches_type(arg))
        })
    }
}

fn row_type_name(data_type: &str) -> Option<(Option<String>, String)> {
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(data_type.trim_end_matches("[]"))
        .ok()?;
    let first = parse_ident(&mut parser)?;
    let name = if parser.consume_token(&Token::Period) {
        (Some(first), parse_ident(&mut parser)?)
    } else {
        (None, first)
    };
    parser.expect_token(&Token::EOF).ok()?;
    Some(name)
}

fn has_parent<'a>(schema: &'a Schema, mut partition: &'a Partition, table: &QualifiedName) -> bool {
    while partition.parent_schema != table.schema || partition.parent_name != table.name {
        let key = qualified_name(&partition.parent_schema, &partition.parent_name);
        let Some(parent) = schema.partitions.get(&key) else {
            return false;
        };
        partition = parent;
    }
    true
}

fn same_partition_key(actual: &Table, desired: &Table) -> bool {
    let (left, right) = match (&actual.partition_by, &desired.partition_by) {
        (None, None) => return true,
        (Some(a), Some(b)) => (a, b),
        _ => return false,
    };
    let has_column =
        |name: &str| actual.columns.contains_key(name) || desired.columns.contains_key(name);
    left.strategy == right.strategy
        && left.expressions == right.expressions
        && left.columns.len() == right.columns.len()
        && left.columns.iter().zip(&right.columns).all(|(a, b)| {
            partition_column(a, has_column)
                .is_some_and(|a| partition_column(b, has_column).is_some_and(|b| a == b))
        })
}

// Live keys are SQL text; parsed keys can be raw column names that contain quotes.
fn partition_column(key: &str, has_column: impl Fn(&str) -> bool) -> Option<Cow<'_, str>> {
    if key.starts_with('"') && key.ends_with('"') {
        let unquoted = strip_ident_quotes(key);
        if unquoted != key && has_column(&unquoted) {
            return (!has_column(key)).then_some(Cow::Owned(unquoted));
        }
    }
    Some(Cow::Borrowed(key))
}

fn same_column_definition(actual: &Column, desired: &Column) -> bool {
    actual.data_type == desired.data_type
        && actual.nullable == desired.nullable
        && optional_expressions_equal(&actual.default, &desired.default)
}

pub(crate) fn validate_rename_destinations(namespace: &Schema, ops: &[MigrationOp]) -> Result<()> {
    for op in ops {
        let (schema, to) = match op {
            MigrationOp::RenameTable { schema, to, .. } => (schema, to),
            MigrationOp::RenameIndex { table, to, .. } => (&table.schema, to),
            _ => continue,
        };
        let name = QualifiedName::new(schema, to);
        let key = name.to_string();
        if relation_exists(namespace, &name)
            || (matches!(op, MigrationOp::RenameTable { .. })
                && (namespace.enums.contains_key(&key) || namespace.domains.contains_key(&key)))
        {
            return Err(invalid_rename(format!(
                "destination {name} is already occupied"
            )));
        }
    }
    Ok(())
}

fn claim_names<T: Ord + std::fmt::Debug>(used: &mut BTreeSet<T>, from: T, to: T) -> Result<()> {
    for name in [from, to] {
        if used.contains(&name) {
            return Err(invalid_rename(format!(
                "overlapping directives for {name:?}"
            )));
        }
        used.insert(name);
    }
    Ok(())
}

fn require_target(old_exists: bool, new_exists: bool, label: &str) -> Result<()> {
    if old_exists || !new_exists {
        return Err(invalid_rename(format!(
            "{label}: the target must declare the new name and not the old name"
        )));
    }
    Ok(())
}

fn source_error(label: &str, old_exists: bool) -> SchemaError {
    let cause = if old_exists {
        "destination name is already occupied"
    } else {
        "source is missing and destination does not match the target"
    };
    invalid_rename(format!("{label}: {cause}"))
}

fn same_index_definition(actual: &Index, desired: &Index) -> bool {
    actual
        .columns
        .iter()
        .zip(&desired.columns)
        .all(|(a, b)| a == b || (a.contains('(') && b.contains('(')))
        && indexes_semantically_equal(actual, desired)
}

fn indexes<'a>(schema: &'a Schema, table: &str) -> &'a [Index] {
    if let Some(table) = schema.tables.get(table) {
        &table.indexes
    } else if let Some(partition) = schema.partitions.get(table) {
        &partition.indexes
    } else {
        &[]
    }
}

fn relation_exists(schema: &Schema, name: &QualifiedName) -> bool {
    let key = qualified_name(&name.schema, &name.name);
    schema.tables.contains_key(&key)
        || schema.partitions.contains_key(&key)
        || schema.views.contains_key(&key)
        || schema.sequences.contains_key(&key)
        || schema
            .tables
            .values()
            .filter(|table| table.schema == name.schema)
            .flat_map(|table| &table.indexes)
            .any(|index| index.name == name.name)
        || schema
            .partitions
            .values()
            .filter(|partition| partition.schema == name.schema)
            .flat_map(|partition| &partition.indexes)
            .any(|index| index.name == name.name)
}
