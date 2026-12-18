use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, Ident, ObjectName, ObjectNamePart, Query, SelectItem, SetExpr, Statement, TableFactor,
    VisitMut, VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::model::{CheckConstraint, Index, QualifiedName, Schema};

pub(super) fn rename_table_references(
    schema: &mut Schema,
    old: &QualifiedName,
    new: &QualifiedName,
    is_visible: bool,
) {
    for table in schema.tables.values_mut() {
        for fk in &mut table.foreign_keys {
            if fk.referenced_schema == old.schema && fk.referenced_table == old.name {
                fk.referenced_table.clone_from(&new.name);
            }
        }
    }
    let old_key = old.to_string();
    let table = schema.tables.get_mut(&old_key).unwrap();
    for policy in &mut table.policies {
        policy.table.clone_from(&new.name);
    }
    for rule in &mut table.rules {
        rule.table.clone_from(&new.name);
    }
    for partition in schema.partitions.values_mut() {
        if partition.parent_schema == old.schema && partition.parent_name == old.name {
            partition.parent_name.clone_from(&new.name);
        }
    }
    for sequence in schema.sequences.values_mut() {
        if let Some(owner) = &mut sequence.owned_by {
            if owner.table_schema == old.schema && owner.table_name == old.name {
                owner.table_name.clone_from(&new.name);
            }
        }
    }
    let replaced_key = new.to_string();
    for (mut key, mut trigger) in std::mem::take(&mut schema.triggers) {
        if trigger.target_schema == old.schema && trigger.target_name == old.name {
            trigger.target_name.clone_from(&new.name);
            key = format!("{replaced_key}.{}", trigger.name);
        }
        schema.triggers.insert(key, trigger);
    }
    for (mut key, comment) in std::mem::take(&mut schema.table_constraint_comments) {
        if key.parent_key == old_key {
            key.parent_key.clone_from(&replaced_key);
        }
        schema.table_constraint_comments.insert(key, comment);
    }
    rewrite_views(schema, old, Change::Table(&new.name), is_visible);
}

pub(super) fn rename_column_references(
    schema: &mut Schema,
    table: &QualifiedName,
    old: &str,
    new: &str,
    is_visible: &dyn Fn(&QualifiedName) -> bool,
) -> crate::util::Result<()> {
    let key = table.to_string();
    let relation = schema.tables.get_mut(&key).unwrap();
    let change = Change::Column { old, new };
    let local = |expression: &mut String| rewrite_local(expression, table, change);
    if let Some(pk) = &mut relation.primary_key {
        replace_names(&mut pk.columns, old, new);
    }
    for fk in &mut relation.foreign_keys {
        replace_names(&mut fk.columns, old, new);
    }
    for constraint in &mut relation.exclusion_constraints {
        for element in &mut constraint.elements {
            rewrite_index_column(&mut element.column_or_expression, table, old, new)?;
        }
        constraint.where_clause.iter_mut().for_each(local);
    }
    rewrite_table_expressions(
        &mut relation.indexes,
        &mut relation.check_constraints,
        table,
        old,
        new,
    )?;
    for column in relation.columns.values_mut() {
        column.generated.iter_mut().for_each(local);
    }
    for policy in &mut relation.policies {
        policy
            .using_expr
            .iter_mut()
            .chain(&mut policy.check_expr)
            .for_each(local);
    }
    if let Some(partition) = &mut relation.partition_by {
        let quoted_old = quoted(old).to_string();
        for key in &mut partition.columns {
            if key == old || key == &quoted_old {
                new.clone_into(key);
            }
        }
        partition.expressions.iter_mut().for_each(local);
    }

    let mut tables = vec![table.clone()];
    let mut next = 0;
    while next < tables.len() {
        let parent = tables[next].clone();
        next += 1;
        for partition in schema.partitions.values_mut() {
            if partition.parent_schema == parent.schema && partition.parent_name == parent.name {
                let name = QualifiedName::new(&partition.schema, &partition.name);
                rewrite_table_expressions(
                    &mut partition.indexes,
                    &mut partition.check_constraints,
                    &name,
                    old,
                    new,
                )?;
                tables.push(name);
            }
        }
    }
    for fk in schema
        .tables
        .values_mut()
        .flat_map(|table| &mut table.foreign_keys)
    {
        if tables
            .iter()
            .any(|table| table.schema == fk.referenced_schema && table.name == fk.referenced_table)
        {
            replace_names(&mut fk.referenced_columns, old, new);
        }
    }
    for sequence in schema.sequences.values_mut() {
        if let Some(owner) = &mut sequence.owned_by {
            if owner.table_schema == table.schema
                && owner.table_name == table.name
                && owner.column_name == old
            {
                owner.column_name = new.to_owned();
            }
        }
    }
    for trigger in schema.triggers.values_mut() {
        if tables
            .iter()
            .any(|table| table.schema == trigger.target_schema && table.name == trigger.target_name)
        {
            replace_names(&mut trigger.update_columns, old, new);
            trigger.when_clause.iter_mut().for_each(local);
        }
    }
    for table in tables {
        rewrite_views(schema, &table, change, is_visible(&table));
    }
    Ok(())
}

fn replace_names(names: &mut [String], old: &str, new: &str) {
    for name in names {
        if name == old {
            new.clone_into(name);
        }
    }
}

fn rewrite_table_expressions(
    indexes: &mut [Index],
    checks: &mut [CheckConstraint],
    table: &QualifiedName,
    old: &str,
    new: &str,
) -> crate::util::Result<()> {
    for index in indexes {
        for column in &mut index.columns {
            rewrite_index_column(column, table, old, new)?;
        }
        if let Some(predicate) = &mut index.predicate {
            rewrite_local(predicate, table, Change::Column { old, new });
        }
    }
    for check in checks {
        rewrite_local(&mut check.expression, table, Change::Column { old, new });
    }
    Ok(())
}

fn rewrite_index_column(
    column: &mut String,
    table: &QualifiedName,
    old: &str,
    new: &str,
) -> crate::util::Result<()> {
    if (column == old && old.contains('('))
        || (new.contains('(') && (column == old || column == new))
    {
        return Err(crate::util::SchemaError::ValidationError(format!(
            "Invalid rename column {table}.{old} to {new}: cannot distinguish an index column from an expression; apply the rename in PostgreSQL"
        )));
    }
    if column == old {
        new.clone_into(column);
    } else if column.contains('(') {
        rewrite_local(column, table, Change::Column { old, new });
    }
    Ok(())
}

fn rewrite_local(sql: &mut String, table: &QualifiedName, change: Change<'_>) {
    let dialect = PostgreSqlDialect {};
    let Ok(mut parser) = Parser::new(&dialect).try_with_sql(sql) else {
        return;
    };
    let Ok(mut expression) = parser.parse_expr() else {
        return;
    };
    if parser.peek_token().token != Token::EOF {
        return;
    }
    let mut rewrite = Rewrite {
        table,
        change,
        qualifiers: Vec::new(),
        bare: true,
        changed: false,
    };
    if expression.visit(&mut rewrite).is_continue() && rewrite.changed {
        *sql = expression.to_string();
    }
}

fn rewrite_views(schema: &mut Schema, table: &QualifiedName, change: Change<'_>, is_visible: bool) {
    for view in schema.views.values_mut() {
        // Avoid reparsing views that cannot reference this name.
        if !view
            .query
            .to_ascii_lowercase()
            .contains(&table.name.to_ascii_lowercase())
        {
            continue;
        }
        let Ok(mut statements) = Parser::parse_sql(&PostgreSqlDialect {}, &view.query) else {
            continue;
        };
        let [Statement::Query(query)] = &mut statements[..] else {
            continue;
        };
        if rewrite_view(query, table, change, is_visible) {
            view.query = query.to_string();
        }
    }
}

#[derive(Clone, Copy)]
enum Change<'a> {
    Table(&'a str),
    Column { old: &'a str, new: &'a str },
}

fn rewrite_view(
    query: &mut Query,
    table: &QualifiedName,
    change: Change<'_>,
    is_visible: bool,
) -> bool {
    // Do not guess bindings in a nested query, joined derived table, or CTE.
    let SetExpr::Select(select) = query.body.as_mut() else {
        return false;
    };
    if query.with.is_some() {
        return false;
    }
    let mut qualifiers = Vec::new();
    let mut relation_count = 0;
    for from in &mut select.from {
        for factor in std::iter::once(&mut from.relation)
            .chain(from.joins.iter_mut().map(|join| &mut join.relation))
        {
            let TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } = factor
            else {
                return false;
            };
            relation_count += 1;
            if !matches_table(name, table, is_visible) {
                continue;
            }
            if matches!(change, Change::Column { .. })
                && alias
                    .as_ref()
                    .is_some_and(|alias| !alias.columns.is_empty())
            {
                return false;
            }
            qualifiers.push((
                alias
                    .as_ref()
                    .map_or_else(|| table.name.clone(), |alias| alias.name.value.clone()),
                alias.is_some(),
            ));
            if let Change::Table(to) = change {
                if let [part] = name.0.as_mut_slice() {
                    *part = ObjectNamePart::Identifier(quoted(&table.schema));
                    name.0.push(ObjectNamePart::Identifier(quoted(to)));
                } else {
                    name.0[1] = ObjectNamePart::Identifier(quoted(to));
                }
            }
        }
    }
    if qualifiers.is_empty() {
        return false;
    }
    let mut rewrite = Rewrite {
        table,
        change,
        qualifiers,
        bare: relation_count == 1,
        changed: matches!(change, Change::Table(_)),
    };
    if let Change::Column { old, .. } = change {
        for projection in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) = projection {
                if let Some(alias) = rewrite
                    .column_ident(expr)
                    .filter(|ident| ident_matches(ident, old))
                    .cloned()
                {
                    *projection = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias,
                    };
                }
            }
        }
    }
    if select.visit(&mut rewrite).is_break() {
        return false;
    }
    // A bare ORDER BY name may resolve to an output alias instead of the table.
    rewrite.bare = false;
    query.order_by.visit(&mut rewrite).is_continue() && rewrite.changed
}

fn matches_table(name: &ObjectName, table: &QualifiedName, is_visible: bool) -> bool {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(name)] => is_visible && ident_matches(name, &table.name),
        [ObjectNamePart::Identifier(schema), ObjectNamePart::Identifier(name)] => {
            ident_matches(schema, &table.schema) && ident_matches(name, &table.name)
        }
        _ => false,
    }
}

struct Rewrite<'a> {
    table: &'a QualifiedName,
    change: Change<'a>,
    qualifiers: Vec<(String, bool)>,
    bare: bool,
    changed: bool,
}

impl Rewrite<'_> {
    fn column_ident<'e>(&self, expr: &'e mut Expr) -> Option<&'e mut Ident> {
        match expr {
            Expr::Identifier(ident) if self.bare => Some(ident),
            Expr::CompoundIdentifier(parts) => {
                let (ident, prefix) = parts.split_last_mut()?;
                let matches = match prefix {
                    [alias] if self.qualifiers.is_empty() => ["old", "new", &self.table.name]
                        .into_iter()
                        .any(|name| ident_matches(alias, name)),
                    [alias] => self
                        .qualifiers
                        .iter()
                        .any(|(name, _)| ident_matches(alias, name)),
                    [schema, table] => {
                        ident_matches(schema, &self.table.schema)
                            && ident_matches(table, &self.table.name)
                    }
                    _ => false,
                };
                matches.then_some(ident)
            }
            _ => None,
        }
    }
}

impl VisitorMut for Rewrite<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match self.change {
            Change::Column { old, new } => {
                if let Some(ident) = self.column_ident(expr) {
                    if ident_matches(ident, old) {
                        *ident = quoted(new);
                        self.changed = true;
                    }
                }
            }
            Change::Table(new) => {
                if let Expr::CompoundIdentifier(parts) = expr {
                    let qualifier = match parts.as_mut_slice() {
                        [qualifier, _]
                            if self.qualifiers.iter().any(|(alias, explicit)| {
                                !explicit && ident_matches(qualifier, alias)
                            }) =>
                        {
                            Some(qualifier)
                        }
                        [schema, table, _]
                            if ident_matches(schema, &self.table.schema)
                                && ident_matches(table, &self.table.name) =>
                        {
                            Some(table)
                        }
                        _ => None,
                    };
                    if let Some(ident) = qualifier {
                        *ident = quoted(new);
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn ident_matches(ident: &Ident, name: &str) -> bool {
    if ident.quote_style.is_none() && ident.value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        ident.value.to_ascii_lowercase() == name
    } else {
        ident.value == name
    }
}

fn quoted(name: &str) -> Ident {
    Ident::with_quote('"', name)
}
