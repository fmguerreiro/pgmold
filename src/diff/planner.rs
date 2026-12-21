use super::op_key::{
    add_privilege_dependency_edge, extract_relation_references, extract_setof_type_ref,
    parse_type_ref, OpKey,
};
use super::{MigrationOp, OwnerObjectKind};
use crate::model::{parse_qualified_name, qualified_name, Function, QualifiedName};
use crate::parser::{
    extract_function_references, extract_rowtype_references, extract_table_references,
};
use petgraph::algo::{tarjan_scc, toposort};
use petgraph::graph::{DiGraph, NodeIndex};
use std::collections::{HashMap, HashSet};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PlanError {
    #[error("Circular dependency detected involving: {0}")]
    CyclicDependency(String),
}

/// Pre-collected node sets used across multiple edge-building methods.
/// Built once in `add_type_level_edges` to avoid repeated traversals.
///
/// ⚠️ When adding a new `OpKey` variant to the planner, add a corresponding field here
/// and populate it in `NodeSets::new`.
struct NodeSets {
    schemas: Vec<NodeIndex>,
    version_schemas: Vec<NodeIndex>,
    extensions: Vec<NodeIndex>,
    alter_extension_set_schemas: Vec<NodeIndex>,
    servers: Vec<NodeIndex>,
    enums: Vec<NodeIndex>,
    add_enum_values: Vec<NodeIndex>,
    domains: Vec<NodeIndex>,
    sequences: Vec<NodeIndex>,
    functions: Vec<NodeIndex>,
    alter_functions: Vec<NodeIndex>,
    aggregates: Vec<NodeIndex>,
    drop_aggregates: Vec<NodeIndex>,
    operators: Vec<NodeIndex>,
    drop_operators: Vec<NodeIndex>,
    tables: Vec<NodeIndex>,
    partitions: Vec<NodeIndex>,
    detach_partitions: Vec<NodeIndex>,
    attach_partitions: Vec<NodeIndex>,
    add_columns: Vec<NodeIndex>,
    add_pks: Vec<NodeIndex>,
    add_indexes: Vec<NodeIndex>,
    add_fks: Vec<NodeIndex>,
    add_checks: Vec<NodeIndex>,
    add_exclusions: Vec<NodeIndex>,
    enable_rls: Vec<NodeIndex>,
    force_rls: Vec<NodeIndex>,
    policies: Vec<NodeIndex>,
    alter_policies: Vec<NodeIndex>,
    rules: Vec<NodeIndex>,
    triggers: Vec<NodeIndex>,
    views: Vec<NodeIndex>,
    version_views: Vec<NodeIndex>,
    alter_columns: Vec<NodeIndex>,
    detach_column_domains: Vec<NodeIndex>,
    reattach_column_domains: Vec<NodeIndex>,
    alter_views: Vec<NodeIndex>,
    alter_sequences: Vec<NodeIndex>,
    drop_functions: Vec<NodeIndex>,
    drop_fks: Vec<NodeIndex>,
    drop_indexes: Vec<NodeIndex>,
    drop_checks: Vec<NodeIndex>,
    drop_exclusions: Vec<NodeIndex>,
    drop_policies: Vec<NodeIndex>,
    drop_rules: Vec<NodeIndex>,
    drop_triggers: Vec<NodeIndex>,
    drop_views: Vec<NodeIndex>,
    drop_columns: Vec<NodeIndex>,
    drop_pks: Vec<NodeIndex>,
    drop_tables: Vec<NodeIndex>,
    drop_partitions: Vec<NodeIndex>,
    drop_sequences: Vec<NodeIndex>,
    drop_domains: Vec<NodeIndex>,
    drop_enums: Vec<NodeIndex>,
    drop_extensions: Vec<NodeIndex>,
    drop_servers: Vec<NodeIndex>,
    drop_version_schemas: Vec<NodeIndex>,
    drop_schemas: Vec<NodeIndex>,
    drop_version_views: Vec<NodeIndex>,
}

impl NodeSets {
    fn new(graph: &MigrationGraph) -> Self {
        Self {
            schemas: graph.nodes_matching(|k| matches!(k, OpKey::CreateSchema(_))),
            version_schemas: graph
                .nodes_matching(|k| matches!(k, OpKey::CreateVersionSchema { .. })),
            extensions: graph.nodes_matching(|k| matches!(k, OpKey::CreateExtension(_))),
            alter_extension_set_schemas: graph
                .nodes_matching(|k| matches!(k, OpKey::AlterExtensionSetSchema(_))),
            servers: graph.nodes_matching(|k| matches!(k, OpKey::CreateServer(_))),
            enums: graph.nodes_matching(|k| matches!(k, OpKey::CreateEnum(_))),
            add_enum_values: graph.nodes_matching(|k| matches!(k, OpKey::AddEnumValue { .. })),
            domains: graph.nodes_matching(|k| matches!(k, OpKey::CreateDomain(_))),
            sequences: graph.nodes_matching(|k| matches!(k, OpKey::CreateSequence(_))),
            functions: graph.nodes_matching(|k| matches!(k, OpKey::CreateFunction { .. })),
            alter_functions: graph.nodes_matching(|k| matches!(k, OpKey::AlterFunction { .. })),
            aggregates: graph.nodes_matching(|k| matches!(k, OpKey::CreateAggregate { .. })),
            drop_aggregates: graph.nodes_matching(|k| matches!(k, OpKey::DropAggregate { .. })),
            operators: graph.nodes_matching(|k| matches!(k, OpKey::CreateOperator { .. })),
            drop_operators: graph.nodes_matching(|k| matches!(k, OpKey::DropOperator { .. })),
            tables: graph.nodes_matching(|k| matches!(k, OpKey::CreateTable(_))),
            partitions: graph.nodes_matching(|k| matches!(k, OpKey::CreatePartition(_))),
            detach_partitions: graph.nodes_matching(|k| matches!(k, OpKey::DetachPartition(_))),
            attach_partitions: graph.nodes_matching(|k| matches!(k, OpKey::AttachPartition(_))),
            add_columns: graph.nodes_matching(|k| matches!(k, OpKey::AddColumn { .. })),
            add_pks: graph.nodes_matching(|k| matches!(k, OpKey::AddPrimaryKey { .. })),
            add_indexes: graph.nodes_matching(|k| matches!(k, OpKey::AddIndex { .. })),
            add_fks: graph.nodes_matching(|k| matches!(k, OpKey::AddForeignKey { .. })),
            add_checks: graph.nodes_matching(|k| matches!(k, OpKey::AddCheckConstraint { .. })),
            add_exclusions: graph
                .nodes_matching(|k| matches!(k, OpKey::AddExclusionConstraint { .. })),
            enable_rls: graph.nodes_matching(|k| matches!(k, OpKey::EnableRls { .. })),
            force_rls: graph
                .nodes_matching(|k| matches!(k, OpKey::ForceRls { .. } | OpKey::NoForceRls { .. })),
            policies: graph.nodes_matching(|k| matches!(k, OpKey::CreatePolicy { .. })),
            alter_policies: graph.nodes_matching(|k| matches!(k, OpKey::AlterPolicy { .. })),
            rules: graph.nodes_matching(|k| matches!(k, OpKey::CreateRule { .. })),
            triggers: graph.nodes_matching(|k| matches!(k, OpKey::CreateTrigger { .. })),
            views: graph.nodes_matching(|k| matches!(k, OpKey::CreateView(_))),
            version_views: graph.nodes_matching(|k| matches!(k, OpKey::CreateVersionView { .. })),
            alter_columns: graph.nodes_matching(|k| matches!(k, OpKey::AlterColumn { .. })),
            detach_column_domains: graph
                .nodes_matching(|k| matches!(k, OpKey::DetachColumnDomain { .. })),
            reattach_column_domains: graph
                .nodes_matching(|k| matches!(k, OpKey::ReattachColumnDomain { .. })),
            alter_views: graph.nodes_matching(|k| matches!(k, OpKey::AlterView(_))),
            alter_sequences: graph.nodes_matching(|k| matches!(k, OpKey::AlterSequence(_))),
            drop_functions: graph.nodes_matching(|k| matches!(k, OpKey::DropFunction { .. })),
            drop_fks: graph.nodes_matching(|k| matches!(k, OpKey::DropForeignKey { .. })),
            drop_indexes: graph.nodes_matching(|k| matches!(k, OpKey::DropIndex { .. })),
            drop_checks: graph.nodes_matching(|k| matches!(k, OpKey::DropCheckConstraint { .. })),
            drop_exclusions: graph
                .nodes_matching(|k| matches!(k, OpKey::DropExclusionConstraint { .. })),
            drop_policies: graph.nodes_matching(|k| matches!(k, OpKey::DropPolicy { .. })),
            drop_rules: graph.nodes_matching(|k| matches!(k, OpKey::DropRule { .. })),
            drop_triggers: graph.nodes_matching(|k| matches!(k, OpKey::DropTrigger { .. })),
            drop_views: graph.nodes_matching(|k| matches!(k, OpKey::DropView(_))),
            drop_columns: graph.nodes_matching(|k| matches!(k, OpKey::DropColumn { .. })),
            drop_pks: graph.nodes_matching(|k| matches!(k, OpKey::DropPrimaryKey { .. })),
            drop_tables: graph.nodes_matching(|k| matches!(k, OpKey::DropTable(_))),
            drop_partitions: graph.nodes_matching(|k| matches!(k, OpKey::DropPartition(_))),
            drop_sequences: graph.nodes_matching(|k| matches!(k, OpKey::DropSequence(_))),
            drop_domains: graph.nodes_matching(|k| matches!(k, OpKey::DropDomain(_))),
            drop_enums: graph.nodes_matching(|k| matches!(k, OpKey::DropEnum(_))),
            drop_extensions: graph.nodes_matching(|k| matches!(k, OpKey::DropExtension(_))),
            drop_servers: graph.nodes_matching(|k| matches!(k, OpKey::DropServer(_))),
            drop_version_schemas: graph
                .nodes_matching(|k| matches!(k, OpKey::DropVersionSchema { .. })),
            drop_schemas: graph.nodes_matching(|k| matches!(k, OpKey::DropSchema(_))),
            drop_version_views: graph
                .nodes_matching(|k| matches!(k, OpKey::DropVersionView { .. })),
        }
    }
}

/// Graph-based migration planner using explicit dependency edges.
pub(crate) struct MigrationGraph {
    graph: DiGraph<MigrationOp, ()>,
    nodes: HashMap<OpKey, NodeIndex>,
}

impl MigrationGraph {
    pub fn new() -> Self {
        Self {
            graph: DiGraph::new(),
            nodes: HashMap::new(),
        }
    }

    pub fn add_vertex(&mut self, op: MigrationOp) -> NodeIndex {
        let key = OpKey::from_op(&op);
        assert!(!self.nodes.contains_key(&key), "duplicate OpKey: {key:?}");
        let node = self.graph.add_node(op);
        self.nodes.insert(key, node);
        node
    }

    /// Returns true if both nodes exist and the edge was added (from runs before to).
    pub fn add_edge(&mut self, from: &OpKey, to: &OpKey) -> bool {
        if let (Some(&from_node), Some(&to_node)) = (self.nodes.get(from), self.nodes.get(to)) {
            self.graph.add_edge(from_node, to_node, ());
            true
        } else {
            false
        }
    }

    fn nodes_matching<F>(&self, predicate: F) -> Vec<NodeIndex>
    where
        F: Fn(&OpKey) -> bool,
    {
        self.nodes
            .iter()
            .filter(|(key, _)| predicate(key))
            .map(|(_, &node)| node)
            .collect()
    }

    fn edges_all_to_all(&mut self, from: &[NodeIndex], to: &[NodeIndex]) {
        for &f in from {
            for &t in to {
                if f != t {
                    self.graph.add_edge(f, t, ());
                }
            }
        }
    }

    pub fn add_type_level_edges(&mut self) {
        let ns = NodeSets::new(self);
        self.add_schema_infrastructure_edges(&ns);
        self.add_type_system_edges(&ns);
        self.add_function_edges(&ns);
        self.add_table_and_partition_edges(&ns);
        self.add_table_element_edges(&ns);
        self.add_rls_policy_trigger_view_edges(&ns);
        self.add_drop_edges(&ns);
        self.add_alter_column_edges(&ns);
        self.add_domain_recreate_edges(&ns);
        self.add_drop_column_edges(&ns);
        self.add_modification_pattern_edges(&ns);
        self.add_creates_before_final_drops_edges(&ns);
    }

    /// Tier 1: Schema infrastructure — schemas and version schemas before everything.
    fn add_schema_infrastructure_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.schemas, &ns.tables);
        self.edges_all_to_all(&ns.schemas, &ns.enums);
        self.edges_all_to_all(&ns.schemas, &ns.domains);
        self.edges_all_to_all(&ns.schemas, &ns.sequences);
        self.edges_all_to_all(&ns.schemas, &ns.functions);
        self.edges_all_to_all(&ns.schemas, &ns.aggregates);
        self.edges_all_to_all(&ns.schemas, &ns.operators);
        self.edges_all_to_all(&ns.schemas, &ns.views);
        self.edges_all_to_all(&ns.version_schemas, &ns.version_views);

        self.edges_all_to_all(&ns.extensions, &ns.enums);
        self.edges_all_to_all(&ns.extensions, &ns.domains);
        self.edges_all_to_all(&ns.extensions, &ns.tables);
        self.edges_all_to_all(&ns.extensions, &ns.servers);

        // Relocating an existing extension must wait until its destination
        // schema exists, and must finish before any new object that resolves
        // a type through the extension via its post-move schema.
        self.edges_all_to_all(&ns.schemas, &ns.alter_extension_set_schemas);
        self.edges_all_to_all(&ns.alter_extension_set_schemas, &ns.enums);
        self.edges_all_to_all(&ns.alter_extension_set_schemas, &ns.domains);
        self.edges_all_to_all(&ns.alter_extension_set_schemas, &ns.tables);
        self.edges_all_to_all(&ns.alter_extension_set_schemas, &ns.servers);
    }

    /// Tier 2: Type system — enums, enum values, and domains before tables and columns.
    fn add_type_system_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.enums, &ns.tables);
        self.edges_all_to_all(&ns.enums, &ns.add_columns);
        self.edges_all_to_all(&ns.enums, &ns.add_enum_values);
        self.edges_all_to_all(&ns.add_enum_values, &ns.tables);
        self.edges_all_to_all(&ns.add_enum_values, &ns.add_columns);
        self.edges_all_to_all(&ns.domains, &ns.tables);
        self.edges_all_to_all(&ns.domains, &ns.add_columns);

        self.edges_all_to_all(&ns.enums, &ns.functions);
        self.edges_all_to_all(&ns.domains, &ns.functions);
        self.edges_all_to_all(&ns.add_enum_values, &ns.functions);
        self.edges_all_to_all(&ns.enums, &ns.alter_functions);
        self.edges_all_to_all(&ns.domains, &ns.alter_functions);
        self.edges_all_to_all(&ns.add_enum_values, &ns.alter_functions);
        self.edges_all_to_all(&ns.enums, &ns.aggregates);
        self.edges_all_to_all(&ns.domains, &ns.aggregates);
        self.edges_all_to_all(&ns.add_enum_values, &ns.aggregates);
        self.edges_all_to_all(&ns.enums, &ns.operators);
        self.edges_all_to_all(&ns.domains, &ns.operators);
        self.edges_all_to_all(&ns.add_enum_values, &ns.operators);
    }

    /// Tier 3: Sequences and functions before tables.
    /// Functions with RETURNS SETOF <table> or %ROWTYPE references are handled per-table
    /// to avoid introducing cycles.
    fn add_function_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.sequences, &ns.tables);
        // OWNED BY metadata alone misses nextval() defaults on existing tables.
        self.edges_all_to_all(&ns.sequences, &ns.add_columns);
        self.edges_all_to_all(&ns.sequences, &ns.alter_sequences);

        // Pre-compute each table's direct FK dependencies, used to expand the skip set
        // through transitive FK closure. If a function depends on table T (via SETOF or
        // %ROWTYPE) and T has a FK to U, then the function transitively depends on U:
        // U must be created before T, and T before the function — so the function cannot
        // precede U either, or the graph cycles through U → T → function.
        let mut table_fk_deps: HashMap<String, HashSet<String>> = HashMap::new();
        for &table_idx in &ns.tables {
            if let MigrationOp::CreateTable(t) = &self.graph[table_idx] {
                let qn = qualified_name(&t.schema, &t.name);
                let deps: HashSet<String> = t
                    .foreign_keys
                    .iter()
                    .map(|fk| qualified_name(&fk.referenced_schema, &fk.referenced_table))
                    .filter(|ref_qn| *ref_qn != qn)
                    .collect();
                table_fk_deps.insert(qn, deps);
            }
        }

        // Functions before tables (used in defaults/checks),
        // except functions with a concrete table dependency — RETURNS SETOF <table>,
        // %ROWTYPE references, or LANGUAGE sql body table refs. Any function with a
        // concrete table dep is pinned AFTER that table (and, transitively, after every
        // table it FK-depends on). In that case the blanket "function → table" tier
        // edge must be dropped entirely: it would otherwise close cycles of the form
        // `func_A → table_T → func_B (body-dep on T) → other_table → func_A` through
        // the FK graph. Content-aware edges (column defaults, generated expressions,
        // inline CHECK constraints, etc.) still pin functions ahead of the specific
        // tables that actually use them.
        // AlterFunction carries no body, so %ROWTYPE/SETOF detection is not needed for it.
        for &func_idx in &ns.functions {
            if let MigrationOp::CreateFunction(f) = &self.graph[func_idx] {
                let mut skip_tables = hard_body_relation_deps(f);
                let mut stack: Vec<String> = skip_tables.iter().cloned().collect();
                while let Some(table) = stack.pop() {
                    if let Some(deps) = table_fk_deps.get(&table) {
                        for dep in deps {
                            if skip_tables.insert(dep.clone()) {
                                stack.push(dep.clone());
                            }
                        }
                    }
                }

                // `table_fk_deps` keys are exactly the qualified names of CreateTable
                // nodes in this batch — so a skip entry that matches one means the
                // function concretely depends on a table in this plan, and the tier
                // blanket must be dropped (see rationale comment above).
                if skip_tables.iter().any(|t| table_fk_deps.contains_key(t)) {
                    continue;
                }

                for &table_idx in &ns.tables {
                    if func_idx == table_idx {
                        continue;
                    }
                    let table_qualified = match &self.graph[table_idx] {
                        MigrationOp::CreateTable(t) => qualified_name(&t.schema, &t.name),
                        _ => continue,
                    };
                    if !skip_tables.contains(&table_qualified) {
                        self.graph.add_edge(func_idx, table_idx, ());
                    }
                }
            } else {
                for &table_idx in &ns.tables {
                    if func_idx != table_idx {
                        self.graph.add_edge(func_idx, table_idx, ());
                    }
                }
            }
        }

        self.edges_all_to_all(&ns.functions, &ns.add_columns);
        self.edges_all_to_all(&ns.functions, &ns.triggers);
        self.edges_all_to_all(&ns.functions, &ns.policies);

        // Aggregate ordering is handled entirely by content-aware edges:
        //   - aggregate → view / policy / trigger when those bodies call the aggregate
        //     (via `push_function_edges`, which now matches `CreateAggregate` too)
        //   - SFUNC/FINALFUNC function → aggregate in the `CreateAggregate` arm of
        //     `add_content_aware_edges`
        // Blanket tier edges would create spurious cycles when an aggregate's SFUNC
        // body indirectly references a view / policy / trigger that uses the aggregate.
    }

    /// Tier 4: Tables before partitions, and tables before all table-level objects.
    fn add_table_and_partition_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.tables, &ns.partitions);

        // A changed bound/parent is DETACH then re-ATTACH. The child must be
        // detached from its old parent before it can be attached to the new one,
        // and the (possibly newly created) parent table must exist before ATTACH.
        self.edges_all_to_all(&ns.detach_partitions, &ns.attach_partitions);
        self.edges_all_to_all(&ns.tables, &ns.detach_partitions);
        self.edges_all_to_all(&ns.tables, &ns.attach_partitions);
        self.edges_all_to_all(&ns.add_columns, &ns.attach_partitions);

        // A partition's own index/check changes are independent of a simultaneous
        // bound/parent change on the same partition, but still need an explicit
        // edge: DROP an index/check that predates a DETACH before the DETACH, and
        // an ADD that targets the re-ATTACHed partition after the ATTACH.
        self.edges_all_to_all(&ns.drop_indexes, &ns.detach_partitions);
        self.edges_all_to_all(&ns.drop_checks, &ns.detach_partitions);
        self.edges_all_to_all(&ns.attach_partitions, &ns.add_indexes);
        self.edges_all_to_all(&ns.attach_partitions, &ns.add_checks);

        self.edges_all_to_all(&ns.tables, &ns.add_columns);
        self.edges_all_to_all(&ns.tables, &ns.add_pks);
        self.edges_all_to_all(&ns.tables, &ns.add_indexes);
        self.edges_all_to_all(&ns.tables, &ns.add_fks);
        self.edges_all_to_all(&ns.tables, &ns.add_checks);
        self.edges_all_to_all(&ns.tables, &ns.add_exclusions);
        self.edges_all_to_all(&ns.tables, &ns.enable_rls);
        self.edges_all_to_all(&ns.tables, &ns.force_rls);
        self.edges_all_to_all(&ns.tables, &ns.policies);
        self.edges_all_to_all(&ns.tables, &ns.rules);
        self.edges_all_to_all(&ns.tables, &ns.triggers);
        self.edges_all_to_all(&ns.tables, &ns.views);
        self.edges_all_to_all(&ns.tables, &ns.alter_sequences);
        // ALTER SEQUENCE ... OWNED BY needs the target column to already exist.
        self.edges_all_to_all(&ns.add_columns, &ns.alter_sequences);
    }

    /// Tier 5: Table elements — columns before indexes, FKs, checks, views, policies, triggers.
    fn add_table_element_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.add_columns, &ns.add_indexes);
        self.edges_all_to_all(&ns.add_columns, &ns.add_fks);
        self.edges_all_to_all(&ns.add_columns, &ns.add_checks);
        self.edges_all_to_all(&ns.add_columns, &ns.add_exclusions);

        self.edges_all_to_all(&ns.add_columns, &ns.views);
        self.edges_all_to_all(&ns.add_columns, &ns.alter_views);
        self.edges_all_to_all(&ns.add_columns, &ns.policies);
        // gh#327: AlterPolicy USING/CHECK may reference an AddColumn on another table.
        self.edges_all_to_all(&ns.add_columns, &ns.alter_policies);
        self.edges_all_to_all(&ns.add_columns, &ns.triggers);
    }

    /// Tier 6: RLS, policies, triggers, and views — RLS before policies, FORCE RLS after RLS.
    fn add_rls_policy_trigger_view_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.enable_rls, &ns.policies);
        self.edges_all_to_all(&ns.enable_rls, &ns.force_rls);
        self.edges_all_to_all(&ns.force_rls, &ns.policies);
    }

    /// Tier 8 (reverse): Drop operations in reverse creation order.
    fn add_drop_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.drop_fks, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_indexes, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_checks, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_exclusions, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_policies, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_rules, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_triggers, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_pks, &ns.drop_tables);
        self.edges_all_to_all(&ns.drop_columns, &ns.drop_tables);

        self.edges_all_to_all(&ns.drop_partitions, &ns.drop_tables);

        self.edges_all_to_all(&ns.drop_views, &ns.drop_tables);

        // Aggregates depend on their SFUNC function, so drop aggregates before dropping functions.
        self.edges_all_to_all(&ns.drop_aggregates, &ns.drop_functions);
        // Operators depend on their backing function, so drop operators before
        // dropping functions.
        self.edges_all_to_all(&ns.drop_operators, &ns.drop_functions);
        // Views can reference aggregates; drop views before aggregates they consumed.
        self.edges_all_to_all(&ns.drop_views, &ns.drop_aggregates);

        self.edges_all_to_all(&ns.drop_version_views, &ns.drop_version_schemas);

        self.edges_all_to_all(&ns.drop_tables, &ns.drop_schemas);
        self.edges_all_to_all(&ns.drop_tables, &ns.drop_enums);
        self.edges_all_to_all(&ns.drop_tables, &ns.drop_domains);
        self.edges_all_to_all(&ns.drop_tables, &ns.drop_sequences);

        self.edges_all_to_all(&ns.drop_sequences, &ns.drop_extensions);

        self.edges_all_to_all(&ns.drop_enums, &ns.drop_extensions);
        self.edges_all_to_all(&ns.drop_domains, &ns.drop_extensions);
        self.edges_all_to_all(&ns.drop_servers, &ns.drop_extensions);

        self.edges_all_to_all(&ns.drop_extensions, &ns.drop_schemas);
    }

    /// ALTER column dependencies: drop constraints before alter, recreate after.
    fn add_alter_column_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.drop_fks, &ns.alter_columns);
        self.edges_all_to_all(&ns.drop_indexes, &ns.alter_columns);
        self.edges_all_to_all(&ns.drop_policies, &ns.alter_columns);
        self.edges_all_to_all(&ns.drop_triggers, &ns.alter_columns);
        self.edges_all_to_all(&ns.drop_views, &ns.alter_columns);

        // Pattern: DropX → AlterColumn → CreateX
        self.edges_all_to_all(&ns.alter_columns, &ns.add_fks);
        self.edges_all_to_all(&ns.alter_columns, &ns.add_indexes);
        self.edges_all_to_all(&ns.alter_columns, &ns.policies);
        self.edges_all_to_all(&ns.alter_columns, &ns.alter_policies);
        self.edges_all_to_all(&ns.alter_columns, &ns.triggers);
        self.edges_all_to_all(&ns.alter_columns, &ns.views);
        self.edges_all_to_all(&ns.alter_columns, &ns.alter_views);

        // DetachColumnDomain/ReattachColumnDomain are ALTER COLUMN TYPE under
        // the hood (see add_domain_recreate_edges for the domain-specific
        // ordering), so they carry the same FK/index/policy/trigger/view
        // dependency shape as a regular AlterColumn.
        self.edges_all_to_all(&ns.drop_fks, &ns.detach_column_domains);
        self.edges_all_to_all(&ns.drop_indexes, &ns.detach_column_domains);
        self.edges_all_to_all(&ns.drop_policies, &ns.detach_column_domains);
        self.edges_all_to_all(&ns.drop_triggers, &ns.detach_column_domains);
        self.edges_all_to_all(&ns.drop_views, &ns.detach_column_domains);

        self.edges_all_to_all(&ns.reattach_column_domains, &ns.add_fks);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.add_indexes);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.policies);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.alter_policies);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.triggers);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.views);
        self.edges_all_to_all(&ns.reattach_column_domains, &ns.alter_views);
    }

    /// Domain base-type recreate: a dependent column must be detached from
    /// the domain before it is dropped, and reattached only after it has
    /// been recreated. Also orders `DropDomain` before `CreateDomain` for a
    /// same-name recreate, mirroring the DropFunction → CreateFunction
    /// modification pattern (domains are otherwise unordered relative to
    /// their own recreate, since `add_creates_before_final_drops_edges`
    /// only constrains domains against *other* objects' final drops).
    fn add_domain_recreate_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.detach_column_domains, &ns.drop_domains);
        self.edges_all_to_all(&ns.domains, &ns.reattach_column_domains);
        self.edges_all_to_all(&ns.drop_domains, &ns.domains);
    }

    /// DROP COLUMN dependencies: drop dependent objects before dropping column, recreate after.
    fn add_drop_column_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.drop_policies, &ns.drop_columns);
        self.edges_all_to_all(&ns.drop_triggers, &ns.drop_columns);
        self.edges_all_to_all(&ns.drop_views, &ns.drop_columns);

        self.edges_all_to_all(&ns.drop_columns, &ns.policies);
        self.edges_all_to_all(&ns.drop_columns, &ns.alter_policies);
        self.edges_all_to_all(&ns.drop_columns, &ns.triggers);
        self.edges_all_to_all(&ns.drop_columns, &ns.views);
        self.edges_all_to_all(&ns.drop_columns, &ns.alter_views);
    }

    /// Modification patterns: when objects are dropped and recreated, drop before create.
    fn add_modification_pattern_edges(&mut self, ns: &NodeSets) {
        self.edges_all_to_all(&ns.drop_functions, &ns.functions);
        self.edges_all_to_all(&ns.drop_indexes, &ns.add_indexes);
        self.edges_all_to_all(&ns.drop_fks, &ns.add_fks);
        self.edges_all_to_all(&ns.drop_checks, &ns.add_checks);
        self.edges_all_to_all(&ns.drop_policies, &ns.policies);
        self.edges_all_to_all(&ns.drop_triggers, &ns.triggers);
        self.edges_all_to_all(&ns.drop_views, &ns.views);
    }

    /// All create/alter operations must complete before final drop operations.
    /// Excludes drops that must precede creates/alters (DropFunction, DropFK, etc.).
    fn add_creates_before_final_drops_edges(&mut self, ns: &NodeSets) {
        // Create operations that should complete before final drops.
        //
        // policies, triggers, and views are excluded: when columns are dropped,
        // these objects are dropped before the column and recreated after
        // (add_drop_column_edges: drop_columns -> policies/triggers/views).
        // Including them here would create a cycle because drop_columns is in
        // final_drops (policies -> drop_columns -> policies).
        //
        // This is safe because policies/triggers/views never need to precede
        // unrelated final drops — their dependencies are on the tables they
        // belong to, which ARE in all_creates.
        let all_creates: Vec<NodeIndex> = [
            &ns.schemas,
            &ns.version_schemas,
            &ns.extensions,
            &ns.alter_extension_set_schemas,
            &ns.servers,
            &ns.enums,
            &ns.add_enum_values,
            &ns.domains,
            &ns.sequences,
            &ns.functions,
            &ns.tables,
            &ns.partitions,
            &ns.detach_partitions,
            &ns.attach_partitions,
            &ns.add_columns,
            &ns.add_pks,
            &ns.add_indexes,
            &ns.add_fks,
            &ns.add_checks,
            &ns.enable_rls,
            &ns.force_rls,
            &ns.version_views,
            &ns.alter_columns,
            &ns.detach_column_domains,
            &ns.reattach_column_domains,
            &ns.alter_sequences,
        ]
        .into_iter()
        .flatten()
        .copied()
        .collect();

        // Final drops (not temporary drops for modifications)
        // Note: DropFK, DropIndex, DropPolicy, DropTrigger, DropView, DropFunction,
        // and DropDomain are excluded because they may need to happen before
        // alters/creates. DropDomain in particular must precede the matching
        // CreateDomain on a base-type-change recreate (add_domain_recreate_edges);
        // its remaining ordering against unrelated final drops still holds via
        // add_drop_edges (drop_tables -> drop_domains -> drop_extensions).
        let final_drops: Vec<NodeIndex> = [
            &ns.drop_columns,
            &ns.drop_pks,
            &ns.drop_tables,
            &ns.drop_partitions,
            &ns.drop_sequences,
            &ns.drop_enums,
            &ns.drop_servers,
            &ns.drop_extensions,
            &ns.drop_version_schemas,
            &ns.drop_schemas,
            &ns.drop_version_views,
        ]
        .into_iter()
        .flatten()
        .copied()
        .collect();

        self.edges_all_to_all(&all_creates, &final_drops);
    }

    fn get_op(&self, key: &OpKey) -> Option<&MigrationOp> {
        self.nodes.get(key).map(|&idx| &self.graph[idx])
    }

    pub fn add_content_aware_edges(&mut self) {
        let keys: Vec<_> = self.nodes.keys().cloned().collect();
        let mut edges_to_add: Vec<(OpKey, OpKey)> = Vec::new();

        for key in &keys {
            match key {
                // CreateTable with FKs depends on referenced tables existing, and
                // column defaults / generated expressions / inline CHECK constraints
                // may reference functions that must be created first. These edges are
                // required even when the tier-level function→table blanket is dropped
                // (see `add_function_edges`).
                OpKey::CreateTable(table_name) => {
                    if let Some(MigrationOp::CreateTable(table)) = self.get_op(key) {
                        for fk in &table.foreign_keys {
                            let ref_qualified =
                                qualified_name(&fk.referenced_schema, &fk.referenced_table);
                            // Self-referencing FKs are resolved inline by PostgreSQL.
                            if ref_qualified != *table_name {
                                edges_to_add.push((OpKey::CreateTable(ref_qualified), key.clone()));
                            }
                        }

                        for column in table.columns.values() {
                            if let Some(default) = &column.default {
                                push_function_ref_edges(
                                    &mut edges_to_add,
                                    &keys,
                                    default,
                                    &table.schema,
                                    key,
                                );
                            }
                            if let Some(generated) = &column.generated {
                                push_function_ref_edges(
                                    &mut edges_to_add,
                                    &keys,
                                    generated,
                                    &table.schema,
                                    key,
                                );
                            }
                        }

                        for check in &table.check_constraints {
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                &check.expression,
                                &table.schema,
                                key,
                            );
                        }
                    }
                }

                // FK depends on referenced table existing (for separate AddForeignKey ops)
                OpKey::AddForeignKey { .. } => {
                    if let Some(MigrationOp::AddForeignKey { foreign_key, .. }) = self.get_op(key) {
                        let ref_table = foreign_key.referenced_table.clone();
                        let ref_schema = foreign_key.referenced_schema.clone();
                        let qualified = qualified_name(&ref_schema, &ref_table);
                        edges_to_add.push((OpKey::CreateTable(qualified), key.clone()));
                    }
                }

                // DropView of a derived view must happen before DropView of its base view.
                // We look up the corresponding CreateView op to find the view's references.
                OpKey::DropView(view_name) => {
                    if let Some(MigrationOp::CreateView(view)) =
                        self.get_op(&OpKey::CreateView(view_name.clone()))
                    {
                        let refs = extract_relation_references(&view.query);
                        for ref_name in refs {
                            if ref_name != *view_name {
                                edges_to_add.push((key.clone(), OpKey::DropView(ref_name)));
                            }
                        }
                    }
                }

                // CreateView depends on tables/views/functions it references in its query
                OpKey::CreateView(view_name) => {
                    if let Some(MigrationOp::CreateView(view)) = self.get_op(key) {
                        let refs = extract_relation_references(&view.query);
                        for ref_name in refs {
                            if ref_name != *view_name {
                                edges_to_add
                                    .push((OpKey::CreateTable(ref_name.clone()), key.clone()));
                                edges_to_add.push((OpKey::CreateView(ref_name), key.clone()));
                            }
                        }

                        push_function_ref_edges(
                            &mut edges_to_add,
                            &keys,
                            &view.query,
                            &view.schema,
                            key,
                        );
                    }
                }

                // CreateFunction depends on other functions it calls in its body, and
                // on every relation the function resolves at CREATE time (SETOF target,
                // %ROWTYPE refs, and — for LANGUAGE sql — body relation refs). The
                // tier-skip set in `add_function_edges` is seeded from the same helper,
                // so the two sites stay in lockstep.
                OpKey::CreateFunction {
                    name: func_name, ..
                } => {
                    if let Some(MigrationOp::CreateFunction(func)) = self.get_op(key) {
                        for ref_obj in extract_function_references(&func.body, &func.schema) {
                            let ref_qualified = qualified_name(&ref_obj.schema, &ref_obj.name);
                            if ref_qualified != *func_name {
                                push_function_edges(&mut edges_to_add, &keys, &ref_qualified, key);
                            }
                        }

                        for ref_qualified in hard_body_relation_deps(func) {
                            edges_to_add
                                .push((OpKey::CreateTable(ref_qualified.clone()), key.clone()));
                            edges_to_add.push((OpKey::CreateView(ref_qualified), key.clone()));
                        }
                    }
                }

                // CreateAggregate depends on its SFUNC and FINALFUNC functions.
                // The aggregate's own OpKey::CreateAggregate is the consumer; the
                // referenced function's CreateFunction op (if any matches by qualified name)
                // is the producer.
                OpKey::CreateAggregate { .. } => {
                    if let Some(MigrationOp::CreateAggregate(agg)) = self.get_op(key) {
                        let sfunc = qualified_name(&agg.sfunc_schema, &agg.sfunc_name);
                        for other_key in &keys {
                            if let OpKey::CreateFunction {
                                name: other_name, ..
                            } = other_key
                            {
                                if *other_name == sfunc {
                                    edges_to_add.push((other_key.clone(), key.clone()));
                                }
                            }
                        }
                        if let (Some(sch), Some(n)) = (&agg.finalfunc_schema, &agg.finalfunc_name) {
                            let finalfunc = qualified_name(sch, n);
                            for other_key in &keys {
                                if let OpKey::CreateFunction {
                                    name: other_name, ..
                                } = other_key
                                {
                                    if *other_name == finalfunc {
                                        edges_to_add.push((other_key.clone(), key.clone()));
                                    }
                                }
                            }
                        }
                    }
                }

                // CreateOperator depends on the function implementing it. The
                // operator's own OpKey::CreateOperator is the consumer; the
                // referenced function's CreateFunction op (if any matches by
                // qualified name) is the producer.
                OpKey::CreateOperator { .. } => {
                    if let Some(MigrationOp::CreateOperator(op)) = self.get_op(key) {
                        let function = qualified_name(&op.function_schema, &op.function_name);
                        for other_key in &keys {
                            if let OpKey::CreateFunction {
                                name: other_name, ..
                            } = other_key
                            {
                                if *other_name == function {
                                    edges_to_add.push((other_key.clone(), key.clone()));
                                }
                            }
                        }
                    }
                }

                // Trigger depends on its target table and its trigger function
                OpKey::CreateTrigger { target, .. } => {
                    edges_to_add.push((OpKey::CreateTable(target.to_string()), key.clone()));

                    if let Some(MigrationOp::CreateTrigger(trigger)) = self.get_op(key) {
                        let func_qualified =
                            qualified_name(&trigger.function_schema, &trigger.function_name);
                        push_function_edges(&mut edges_to_add, &keys, &func_qualified, key);
                    }
                }

                // Policy depends on its table, tables/views referenced in expressions, and functions
                OpKey::CreatePolicy { table, .. } => {
                    edges_to_add.push((OpKey::CreateTable(table.to_string()), key.clone()));

                    if let Some(MigrationOp::CreatePolicy(policy)) = self.get_op(key) {
                        let schema = &policy.table_schema;
                        for expr in [&policy.using_expr, &policy.check_expr]
                            .into_iter()
                            .flatten()
                        {
                            push_expression_ref_edges(&mut edges_to_add, &keys, expr, schema, key);
                        }
                    }
                }

                // Index depends on its table and functions in expressions/predicates
                OpKey::AddIndex { table, .. } => {
                    edges_to_add.push((OpKey::CreateTable(table.to_string()), key.clone()));

                    if let Some(MigrationOp::AddIndex { table, index }) = self.get_op(key) {
                        let schema = &table.schema;
                        for col in &index.columns {
                            push_function_ref_edges(&mut edges_to_add, &keys, col, schema, key);
                        }
                        if let Some(predicate) = &index.predicate {
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                predicate,
                                schema,
                                key,
                            );
                        }
                    }
                }

                // AddColumn depends on table and on functions referenced in the column's
                // default or generated expression. Must stay in lockstep with the
                // CreateTable arm, which walks both expressions too.
                OpKey::AddColumn { table, .. } => {
                    edges_to_add.push((OpKey::CreateTable(table.to_string()), key.clone()));

                    if let Some(MigrationOp::AddColumn { table, column }) = self.get_op(key) {
                        let schema = &table.schema;
                        if let Some(default) = &column.default {
                            push_function_ref_edges(&mut edges_to_add, &keys, default, schema, key);
                        }
                        if let Some(generated) = &column.generated {
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                generated,
                                schema,
                                key,
                            );
                        }
                    }
                }

                // AddCheckConstraint depends on table and functions in expression
                OpKey::AddCheckConstraint { table, .. } => {
                    edges_to_add.push((OpKey::CreateTable(table.to_string()), key.clone()));

                    if let Some(MigrationOp::AddCheckConstraint {
                        table,
                        check_constraint,
                    }) = self.get_op(key)
                    {
                        let schema = &table.schema;
                        push_function_ref_edges(
                            &mut edges_to_add,
                            &keys,
                            &check_constraint.expression,
                            schema,
                            key,
                        );
                    }
                }

                // AddExclusionConstraint depends on table and functions in element
                // expressions / WHERE clause. Mirrors AddCheckConstraint — if the
                // referenced function has a concrete table dep, its tier blanket
                // (function→table) is suppressed, so this walk is the only edge
                // ordering the function ahead of the constraint.
                OpKey::AddExclusionConstraint { table, .. } => {
                    edges_to_add.push((OpKey::CreateTable(table.to_string()), key.clone()));

                    if let Some(MigrationOp::AddExclusionConstraint {
                        table,
                        exclusion_constraint,
                    }) = self.get_op(key)
                    {
                        let schema = &table.schema;
                        for element in &exclusion_constraint.elements {
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                &element.column_or_expression,
                                schema,
                                key,
                            );
                        }
                        if let Some(where_clause) = &exclusion_constraint.where_clause {
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                where_clause,
                                schema,
                                key,
                            );
                        }
                    }
                }

                // NOTE: CreateDomain can reference functions in CHECK constraints and
                // defaults, but adding function→domain edges would conflict with the
                // phase-level domain→function ordering (domains are types used in function
                // signatures). PostgreSQL resolves this naturally: the domain is created
                // first, then the function, and the CHECK is validated lazily.

                // DropColumn must happen after DropFK/DropIndex/DropCheck/DropPolicy/DropTrigger on that table
                OpKey::DropColumn { table, .. } => {
                    for other in &keys {
                        if drop_targets_table(other, table)
                            && matches!(
                                other,
                                OpKey::DropForeignKey { .. }
                                    | OpKey::DropIndex { .. }
                                    | OpKey::DropCheckConstraint { .. }
                                    | OpKey::DropPolicy { .. }
                                    | OpKey::DropTrigger { .. }
                            )
                        {
                            edges_to_add.push((other.clone(), key.clone()));
                        }
                    }
                }

                // DropTable must happen after dropping all table objects
                OpKey::DropTable(table) => {
                    let (schema, name) = parse_qualified_name(table);
                    let qualified = QualifiedName::new(&schema, &name);
                    for other in &keys {
                        if drop_targets_table(other, &qualified) {
                            edges_to_add.push((other.clone(), key.clone()));
                        }
                    }
                }

                // AlterPolicy depends on tables/views and functions in new expressions
                OpKey::AlterPolicy { table, .. } => {
                    if let Some(MigrationOp::AlterPolicy { changes, .. }) = self.get_op(key) {
                        let schema = &table.schema;
                        for expr in [&changes.using_expr, &changes.check_expr]
                            .into_iter()
                            .flatten()
                            .flatten()
                        {
                            push_expression_ref_edges(&mut edges_to_add, &keys, expr, schema, key);
                        }
                    }
                }

                // AlterView depends on functions in replacement query
                OpKey::AlterView(view_name) => {
                    if let Some(MigrationOp::AlterView { new_view, .. }) = self.get_op(key) {
                        let refs = extract_relation_references(&new_view.query);
                        for ref_name in refs {
                            if ref_name != *view_name {
                                edges_to_add
                                    .push((OpKey::CreateTable(ref_name.clone()), key.clone()));
                                edges_to_add.push((OpKey::CreateView(ref_name), key.clone()));
                            }
                        }
                        push_function_ref_edges(
                            &mut edges_to_add,
                            &keys,
                            &new_view.query,
                            &new_view.schema,
                            key,
                        );
                    }
                }

                // AlterColumn must happen after dropping dependent objects,
                // and new defaults may reference functions
                OpKey::AlterColumn { table, .. } => {
                    for other in &keys {
                        if drop_targets_table(other, table)
                            && matches!(
                                other,
                                OpKey::DropForeignKey { .. }
                                    | OpKey::DropIndex { .. }
                                    | OpKey::DropPolicy { .. }
                                    | OpKey::DropTrigger { .. }
                            )
                        {
                            edges_to_add.push((other.clone(), key.clone()));
                        }
                    }

                    if let Some(MigrationOp::AlterColumn { table, changes, .. }) = self.get_op(key)
                    {
                        if let Some(Some(default_expr)) = &changes.default {
                            let schema = &table.schema;
                            push_function_ref_edges(
                                &mut edges_to_add,
                                &keys,
                                default_expr,
                                schema,
                                key,
                            );
                        }
                    }
                }

                // BackfillHint depends on column existing
                OpKey::BackfillHint { table, column } => {
                    edges_to_add.push((
                        OpKey::AddColumn {
                            table: table.clone(),
                            column: column.clone(),
                        },
                        key.clone(),
                    ));
                }

                // SetColumnNotNull depends on backfill completing and column existing
                OpKey::SetColumnNotNull { table, column } => {
                    // Depends on backfill (if present)
                    edges_to_add.push((
                        OpKey::BackfillHint {
                            table: table.clone(),
                            column: column.clone(),
                        },
                        key.clone(),
                    ));
                    // Depends on column existing
                    edges_to_add.push((
                        OpKey::AddColumn {
                            table: table.clone(),
                            column: column.clone(),
                        },
                        key.clone(),
                    ));
                }

                // AlterOwner depends on the object existing
                OpKey::AlterOwner {
                    object_kind,
                    schema,
                    name,
                } => {
                    let qualified = qualified_name(schema, name);
                    match object_kind {
                        OwnerObjectKind::Table => {
                            edges_to_add.push((OpKey::CreateTable(qualified), key.clone()));
                        }
                        OwnerObjectKind::Partition => {
                            edges_to_add.push((OpKey::CreatePartition(qualified), key.clone()));
                        }
                        OwnerObjectKind::View | OwnerObjectKind::MaterializedView => {
                            edges_to_add.push((OpKey::CreateView(qualified), key.clone()));
                        }
                        OwnerObjectKind::Sequence => {
                            edges_to_add.push((OpKey::CreateSequence(qualified), key.clone()));
                        }
                        OwnerObjectKind::Type => {
                            edges_to_add.push((OpKey::CreateEnum(qualified), key.clone()));
                        }
                        OwnerObjectKind::Domain => {
                            edges_to_add.push((OpKey::CreateDomain(qualified), key.clone()));
                        }
                        OwnerObjectKind::Function => {
                            if let Some(MigrationOp::AlterOwner {
                                args: Some(args), ..
                            }) = self.get_op(key)
                            {
                                edges_to_add.push((
                                    OpKey::CreateFunction {
                                        name: qualified,
                                        args: args.clone(),
                                    },
                                    key.clone(),
                                ));
                            }
                        }
                        OwnerObjectKind::Aggregate => {
                            if let Some(MigrationOp::AlterOwner {
                                args: Some(args), ..
                            }) = self.get_op(key)
                            {
                                edges_to_add.push((
                                    OpKey::CreateAggregate {
                                        name: qualified,
                                        args: args.clone(),
                                    },
                                    key.clone(),
                                ));
                            }
                        }
                    }
                }

                OpKey::GrantPrivileges {
                    object_kind,
                    schema,
                    name,
                    args,
                    ..
                }
                | OpKey::RevokePrivileges {
                    object_kind,
                    schema,
                    name,
                    args,
                    ..
                } => {
                    add_privilege_dependency_edge(
                        &mut edges_to_add,
                        object_kind,
                        schema,
                        name,
                        args.as_ref(),
                        key,
                    );
                }

                OpKey::AlterDefaultPrivileges {
                    schema: Some(schema_name),
                    ..
                } => {
                    edges_to_add.push((OpKey::CreateSchema(schema_name.clone()), key.clone()));
                    edges_to_add.push((key.clone(), OpKey::DropSchema(schema_name.clone())));
                }

                // SetComment has no tier edges; without content-aware edges
                // topological sort may place COMMENT ON before the CREATE it
                // targets. Each variant maps to the producer op for its target.
                OpKey::SetComment {
                    object_type,
                    schema,
                    name,
                    arguments,
                    column,
                    target,
                    on_domain,
                } => {
                    use crate::diff::CommentObjectType;
                    let require = |opt: &Option<String>, kind: &str, field: &str| -> String {
                        opt.clone().unwrap_or_else(|| {
                            panic!(
                                "invariant violated: SetComment for {kind} {schema}.{name} has {field}=None"
                            )
                        })
                    };
                    let qualified = qualified_name(schema, name);
                    match object_type {
                        CommentObjectType::Schema => {
                            // Schema comments carry `schema: ""` and `name: <schema>`.
                            edges_to_add.push((OpKey::CreateSchema(name.clone()), key.clone()));
                        }
                        CommentObjectType::Table => {
                            edges_to_add.push((OpKey::CreateTable(qualified), key.clone()));
                        }
                        CommentObjectType::Column => {
                            // Column comments target a column on a table. The
                            // parent table may be freshly created (columns inline)
                            // or already exist (column added via AddColumn). Emit
                            // both edges; only the one matching an op actually in
                            // the graph takes effect (`add_edge` skips unknown keys).
                            edges_to_add.push((OpKey::CreateTable(qualified.clone()), key.clone()));
                            if let Some(column_name) = column {
                                edges_to_add.push((
                                    OpKey::AddColumn {
                                        table: QualifiedName::new(schema, name),
                                        column: column_name.clone(),
                                    },
                                    key.clone(),
                                ));
                            }
                        }
                        CommentObjectType::View | CommentObjectType::MaterializedView => {
                            edges_to_add.push((OpKey::CreateView(qualified), key.clone()));
                        }
                        CommentObjectType::Function => {
                            let args = require(arguments, "Function", "arguments");
                            edges_to_add.push((
                                OpKey::CreateFunction {
                                    name: qualified,
                                    args,
                                },
                                key.clone(),
                            ));
                        }
                        CommentObjectType::Aggregate => {
                            let args = require(arguments, "Aggregate", "arguments");
                            edges_to_add.push((
                                OpKey::CreateAggregate {
                                    name: qualified,
                                    args,
                                },
                                key.clone(),
                            ));
                        }
                        CommentObjectType::Operator => {
                            let args = require(arguments, "Operator", "arguments");
                            edges_to_add.push((
                                OpKey::CreateOperator {
                                    name: qualified,
                                    args,
                                },
                                key.clone(),
                            ));
                        }
                        // pgmold currently models every user-defined type under
                        // `OpKey::CreateEnum`. Range/composite/base types are not
                        // in the model yet; if they arrive, add a matching op kind.
                        CommentObjectType::Type => {
                            edges_to_add.push((OpKey::CreateEnum(qualified), key.clone()));
                        }
                        CommentObjectType::Domain => {
                            edges_to_add.push((OpKey::CreateDomain(qualified), key.clone()));
                        }
                        CommentObjectType::Sequence => {
                            edges_to_add.push((OpKey::CreateSequence(qualified), key.clone()));
                        }
                        CommentObjectType::Trigger => {
                            let target_name = require(target, "Trigger", "target");
                            edges_to_add.push((
                                OpKey::CreateTrigger {
                                    target: QualifiedName::new(schema, &target_name),
                                    name: name.clone(),
                                },
                                key.clone(),
                            ));
                        }
                        CommentObjectType::Extension => {
                            edges_to_add.push((OpKey::CreateExtension(name.clone()), key.clone()));
                        }
                        CommentObjectType::Policy => {
                            let target_name = require(target, "Policy", "target");
                            edges_to_add.push((
                                OpKey::CreatePolicy {
                                    table: QualifiedName::new(schema, &target_name),
                                    name: name.clone(),
                                },
                                key.clone(),
                            ));
                        }
                        CommentObjectType::Rule => {
                            let target_name = require(target, "Rule", "target");
                            edges_to_add.push((
                                OpKey::CreateRule {
                                    table: QualifiedName::new(schema, &target_name),
                                    name: name.clone(),
                                },
                                key.clone(),
                            ));
                        }
                        CommentObjectType::Constraint => {
                            // Each `COMMENT ON CONSTRAINT name ON [DOMAIN] tgt`
                            // depends on the constraint existing. The
                            // constraint kind is unknown at this point —
                            // pgmold only retains "name + on which relation",
                            // not "PK / FK / CHECK / UNIQUE / EXCLUDE".
                            // `add_edge` silently skips unknown source keys,
                            // so emit an edge for every plausible producer
                            // and let the actual one bind. Inline forms are
                            // subsumed under `CreateTable` / `CreateDomain`;
                            // ALTER ADD forms get their own edges.
                            let target_name = require(target, "Constraint", "target");
                            let parent = QualifiedName::new(schema, &target_name);
                            let parent_qualified = qualified_name(schema, &target_name);
                            let candidates: Vec<OpKey> = if *on_domain {
                                vec![OpKey::CreateDomain(parent_qualified)]
                            } else {
                                vec![
                                    OpKey::CreateTable(parent_qualified.clone()),
                                    OpKey::CreatePartition(parent_qualified),
                                    OpKey::AddPrimaryKey {
                                        table: parent.clone(),
                                    },
                                    OpKey::AddIndex {
                                        table: parent.clone(),
                                        name: name.clone(),
                                    },
                                    OpKey::AddForeignKey {
                                        table: parent.clone(),
                                        name: name.clone(),
                                    },
                                    OpKey::AddCheckConstraint {
                                        table: parent.clone(),
                                        name: name.clone(),
                                    },
                                    OpKey::AddExclusionConstraint {
                                        table: parent,
                                        name: name.clone(),
                                    },
                                ]
                            };
                            for candidate in candidates {
                                edges_to_add.push((candidate, key.clone()));
                            }
                        }
                    }
                }

                _ => {}
            }
        }

        // Add all collected edges
        for (from, to) in edges_to_add {
            self.add_edge(&from, &to);
        }
    }

    pub fn topological_sort(&self) -> Result<Vec<MigrationOp>, PlanError> {
        let sorted = toposort(&self.graph, None).map_err(|cycle| {
            let node = cycle.node_id();
            let op = &self.graph[node];
            PlanError::CyclicDependency(format!("{op:?}"))
        })?;

        Ok(sorted
            .into_iter()
            .map(|node| self.graph[node].clone())
            .collect())
    }
}

impl Default for MigrationGraph {
    fn default() -> Self {
        Self::new()
    }
}

fn push_function_edges(
    edges: &mut Vec<(OpKey, OpKey)>,
    keys: &[OpKey],
    ref_qualified: &str,
    consumer_key: &OpKey,
) {
    for other_key in keys {
        match other_key {
            OpKey::CreateFunction {
                name: other_name, ..
            }
            | OpKey::CreateAggregate {
                name: other_name, ..
            } if *other_name == ref_qualified => {
                edges.push((other_key.clone(), consumer_key.clone()));
            }
            _ => {}
        }
    }
}

fn push_function_ref_edges(
    edges: &mut Vec<(OpKey, OpKey)>,
    keys: &[OpKey],
    expression: &str,
    default_schema: &str,
    consumer_key: &OpKey,
) {
    for ref_obj in extract_function_references(expression, default_schema) {
        let ref_qualified = qualified_name(&ref_obj.schema, &ref_obj.name);
        push_function_edges(edges, keys, &ref_qualified, consumer_key);
    }
}

fn push_relation_ref_edges(
    edges: &mut Vec<(OpKey, OpKey)>,
    expression: &str,
    consumer_key: &OpKey,
) {
    for ref_name in extract_relation_references(expression) {
        edges.push((OpKey::CreateTable(ref_name.clone()), consumer_key.clone()));
        edges.push((OpKey::CreateView(ref_name), consumer_key.clone()));
    }
}

fn push_expression_ref_edges(
    edges: &mut Vec<(OpKey, OpKey)>,
    keys: &[OpKey],
    expression: &str,
    default_schema: &str,
    consumer_key: &OpKey,
) {
    push_relation_ref_edges(edges, expression, consumer_key);
    push_function_ref_edges(edges, keys, expression, default_schema, consumer_key);
}

/// Qualified names of relations a function concretely depends on AT CREATE TIME —
/// tables and views PostgreSQL resolves when the function is created, not when it
/// runs. Two call sites share this: `add_function_edges` seeds its tier-skip set,
/// and `add_content_aware_edges`'s `CreateFunction` arm emits `relation → func`
/// edges (as both `CreateTable` and `CreateView` keys — whichever exists in the
/// graph takes the edge). Keeping the sites aligned is load-bearing — if they
/// drift (e.g. one adds a new kind of body dep, the other doesn't), FK-graph
/// cycles silently return.
///
/// Includes:
/// - `RETURNS SETOF <relation>` (early-bound in the function signature);
/// - `%ROWTYPE` references in the body;
/// - For `LANGUAGE sql` only, every relation referenced in the body — PostgreSQL
///   parses and validates the SQL at CREATE time. `LANGUAGE plpgsql` resolves
///   references lazily at call time, so its body is intentionally not walked.
fn hard_body_relation_deps(func: &Function) -> HashSet<String> {
    let mut deps: HashSet<String> = HashSet::new();
    if let Some(type_ref) = extract_setof_type_ref(&func.return_type) {
        let (schema, name) = parse_type_ref(type_ref, &func.schema);
        deps.insert(qualified_name(&schema, &name));
    }
    for r in extract_rowtype_references(&func.body, &func.schema) {
        deps.insert(qualified_name(&r.schema, &r.name));
    }
    if func.language.eq_ignore_ascii_case("sql") {
        for r in extract_table_references(&func.body, &func.schema) {
            deps.insert(qualified_name(&r.schema, &r.name));
        }
    }
    deps
}

fn drop_targets_table(other: &OpKey, table: &QualifiedName) -> bool {
    match other {
        OpKey::DropForeignKey { table: t, .. }
        | OpKey::DropIndex { table: t, .. }
        | OpKey::DropCheckConstraint { table: t, .. }
        | OpKey::DropColumn { table: t, .. }
        | OpKey::DropPolicy { table: t, .. }
        | OpKey::DropRule { table: t, .. } => t == table,
        OpKey::DropTrigger { target: t, .. } => t == table,
        _ => false,
    }
}

pub fn plan_migration_checked(mut ops: Vec<MigrationOp>) -> Result<Vec<MigrationOp>, PlanError> {
    let mut rename_tables = Vec::new();
    let mut rename_members = Vec::new();
    // The rest of the plan is computed against the source with its final names.
    if let Some(start) = ops.iter().position(|op| {
        matches!(
            op,
            MigrationOp::RenameTable { .. }
                | MigrationOp::RenameColumn { .. }
                | MigrationOp::RenameIndex { .. }
        )
    }) {
        for op in ops.split_off(start) {
            match op {
                MigrationOp::RenameTable { .. } => rename_tables.push(op),
                MigrationOp::RenameColumn { .. } | MigrationOp::RenameIndex { .. } => {
                    rename_members.push(op)
                }
                _ => ops.push(op),
            }
        }
    }
    let processed_ops = split_sequence_owned_by_ops(ops);
    let processed_ops = split_cyclic_foreign_keys(processed_ops);

    let mut graph = MigrationGraph::new();
    for op in processed_ops {
        graph.add_vertex(op);
    }
    graph.add_type_level_edges();
    graph.add_content_aware_edges();

    let ordered = graph.topological_sort()?;
    if rename_tables.is_empty() && rename_members.is_empty() {
        return Ok(ordered);
    }
    rename_tables.extend(rename_members);
    rename_tables.extend(ordered);
    Ok(rename_tables)
}

/// Detects cycles in the inline foreign-key graph among `CreateTable` ops and breaks
/// them by extracting the cycle-forming FKs into separate `AddForeignKey` ops. Mutual
/// references (A → B and B → A) and longer FK rings would otherwise produce unplannable
/// `CreateTable → CreateTable` cycles; splitting to `AddForeignKey` lets both tables be
/// created first and constrained afterwards — the same shape PostgreSQL's pg_dump emits.
fn split_cyclic_foreign_keys(ops: Vec<MigrationOp>) -> Vec<MigrationOp> {
    let mut graph = DiGraph::<String, ()>::new();
    let mut node_map: HashMap<String, NodeIndex> = HashMap::new();

    for op in &ops {
        if let MigrationOp::CreateTable(t) = op {
            let qn = qualified_name(&t.schema, &t.name);
            let node = graph.add_node(qn.clone());
            node_map.insert(qn, node);
        }
    }

    for op in &ops {
        if let MigrationOp::CreateTable(t) = op {
            let qn = qualified_name(&t.schema, &t.name);
            let Some(&src) = node_map.get(&qn) else {
                continue;
            };
            for fk in &t.foreign_keys {
                let ref_qn = qualified_name(&fk.referenced_schema, &fk.referenced_table);
                if ref_qn == qn {
                    continue;
                }
                if let Some(&dst) = node_map.get(&ref_qn) {
                    graph.add_edge(src, dst, ());
                }
            }
        }
    }

    let mut cyclic_members: HashMap<String, HashSet<String>> = HashMap::new();
    for scc in tarjan_scc(&graph) {
        if scc.len() > 1 {
            let members: HashSet<String> = scc.iter().map(|&n| graph[n].clone()).collect();
            for member in &members {
                cyclic_members.insert(member.clone(), members.clone());
            }
        }
    }

    if cyclic_members.is_empty() {
        return ops;
    }

    let mut result = Vec::with_capacity(ops.len());
    for op in ops {
        match op {
            MigrationOp::CreateTable(mut table) => {
                let qn = qualified_name(&table.schema, &table.name);
                if let Some(members) = cyclic_members.get(&qn) {
                    let table_key = QualifiedName::new(&table.schema, &table.name);
                    let mut kept = Vec::with_capacity(table.foreign_keys.len());
                    let mut split = Vec::new();
                    for fk in table.foreign_keys.drain(..) {
                        let ref_qn = qualified_name(&fk.referenced_schema, &fk.referenced_table);
                        if ref_qn != qn && members.contains(&ref_qn) {
                            split.push(fk);
                        } else {
                            kept.push(fk);
                        }
                    }
                    table.foreign_keys = kept;
                    result.push(MigrationOp::CreateTable(table));
                    for fk in split {
                        result.push(MigrationOp::AddForeignKey {
                            table: table_key.clone(),
                            foreign_key: fk,
                        });
                    }
                } else {
                    result.push(MigrationOp::CreateTable(table));
                }
            }
            other => result.push(other),
        }
    }
    result
}

fn split_sequence_owned_by_ops(ops: Vec<MigrationOp>) -> Vec<MigrationOp> {
    let mut result = Vec::new();

    for op in ops {
        match op {
            MigrationOp::CreateSequence(ref seq) if seq.owned_by.is_some() => {
                let mut seq_without_owner = seq.clone();
                let owned_by = seq_without_owner.owned_by.take();
                result.push(MigrationOp::CreateSequence(seq_without_owner));
                result.push(MigrationOp::AlterSequence {
                    name: qualified_name(&seq.schema, &seq.name),
                    changes: super::SequenceChanges {
                        owned_by: Some(owned_by),
                        ..Default::default()
                    },
                });
            }
            _ => result.push(op),
        }
    }

    result
}

/// Test-only convenience wrapper that panics on circular dependencies.
/// Production code should use [`plan_migration_checked`] instead.
pub fn plan_migration(ops: Vec<MigrationOp>) -> Vec<MigrationOp> {
    plan_migration_checked(ops).expect("Circular dependency detected in migration operations")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::test_helpers::simple_table_with_fks;
    use crate::diff::{ColumnChanges, OwnerObjectKind, PolicyChanges, SequenceChanges};
    use crate::model::*;
    use std::collections::BTreeMap;

    fn make_fk(referenced_table: &str) -> ForeignKey {
        ForeignKey {
            name: format!("fk_{referenced_table}"),
            columns: vec!["id".to_string()],
            referenced_table: referenced_table.to_string(),
            referenced_schema: "public".to_string(),
            referenced_columns: vec!["id".to_string()],
            on_delete: ReferentialAction::NoAction,
            on_update: ReferentialAction::NoAction,
        }
    }

    #[test]
    fn create_tables_ordered_by_fk_dependencies() {
        let posts = simple_table_with_fks("posts", vec![make_fk("users")]);
        let users = simple_table_with_fks("users", vec![]);
        let comments = simple_table_with_fks("comments", vec![make_fk("posts"), make_fk("users")]);

        let ops = vec![
            MigrationOp::CreateTable(comments),
            MigrationOp::CreateTable(posts),
            MigrationOp::CreateTable(users),
        ];

        let planned = plan_migration(ops);

        let table_order: Vec<String> = planned
            .iter()
            .filter_map(|op| {
                if let MigrationOp::CreateTable(t) = op {
                    Some(t.name.clone())
                } else {
                    None
                }
            })
            .collect();

        let users_pos = table_order.iter().position(|n| n == "users").unwrap();
        let posts_pos = table_order.iter().position(|n| n == "posts").unwrap();
        let comments_pos = table_order.iter().position(|n| n == "comments").unwrap();

        assert!(users_pos < posts_pos, "users must be created before posts");
        assert!(
            posts_pos < comments_pos,
            "posts must be created before comments"
        );
        assert!(
            users_pos < comments_pos,
            "users must be created before comments"
        );
    }

    #[test]
    fn creates_before_drops() {
        let users = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::DropTable("old_table".to_string()),
            MigrationOp::CreateTable(users),
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "foo"),
                column: "bar".to_string(),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "foo"),
                column: Column {
                    name: "baz".to_string(),
                    data_type: PgType::Text,
                    nullable: true,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
        ];

        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let drop_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTable(_)))
            .unwrap();
        let add_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .unwrap();
        let drop_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropColumn { .. }))
            .unwrap();

        assert!(
            create_table_pos < drop_table_pos,
            "CreateTable must come before DropTable"
        );
        assert!(
            add_column_pos < drop_column_pos,
            "AddColumn must come before DropColumn"
        );
    }

    #[test]
    fn drop_foreign_key_before_drop_column() {
        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "posts"),
                column: "user_id".to_string(),
            },
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key_name: "posts_user_id_fkey".to_string(),
            },
        ];

        let planned = plan_migration(ops);

        let drop_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropForeignKey { .. }))
            .unwrap();
        let drop_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropColumn { .. }))
            .unwrap();

        assert!(
            drop_fk_pos < drop_column_pos,
            "DropForeignKey must come before DropColumn"
        );
    }

    #[test]
    fn add_column_before_add_index() {
        let ops = vec![
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "users"),
                index: Index {
                    name: "users_email_idx".to_string(),
                    columns: vec!["email".to_string()],
                    unique: true,
                    index_type: IndexType::BTree,
                    predicate: None,
                    is_constraint: false,
                },
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: Column {
                    name: "email".to_string(),
                    data_type: PgType::Text,
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
        ];

        let planned = plan_migration(ops);

        let add_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .unwrap();
        let add_index_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddIndex { .. }))
            .unwrap();

        assert!(
            add_column_pos < add_index_pos,
            "AddColumn must come before AddIndex"
        );
    }

    #[test]
    fn enums_created_before_tables() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateEnum(EnumType {
                name: "user_role".to_string(),
                schema: "public".to_string(),
                values: vec!["admin".to_string(), "user".to_string()],

                owner: None,
                grants: Vec::new(),
                comment: None,
            }),
        ];

        let planned = plan_migration(ops);

        let create_enum_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)))
            .unwrap();
        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();

        assert!(
            create_enum_pos < create_table_pos,
            "CreateEnum must come before CreateTable"
        );
    }

    #[test]
    fn empty_ops_returns_empty() {
        let ops: Vec<MigrationOp> = vec![];
        let planned = plan_migration(ops);
        assert!(planned.is_empty());
    }

    #[test]
    fn add_enum_value_ordered_after_create_enum_before_tables() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::AddEnumValue {
                enum_name: "user_role".to_string(),
                value: "guest".to_string(),
                position: None,
            },
            MigrationOp::CreateEnum(EnumType {
                name: "user_role".to_string(),
                schema: "public".to_string(),
                values: vec!["admin".to_string(), "user".to_string()],

                owner: None,
                grants: Vec::new(),
                comment: None,
            }),
        ];

        let planned = plan_migration(ops);

        let create_enum_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)))
            .unwrap();
        let add_enum_value_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddEnumValue { .. }))
            .unwrap();
        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();

        assert!(
            create_enum_pos < add_enum_value_pos,
            "CreateEnum must come before AddEnumValue"
        );
        assert!(
            add_enum_value_pos < create_table_pos,
            "AddEnumValue must come before CreateTable"
        );
    }

    #[test]
    fn create_views_ordered_by_view_dependencies() {
        // view_c depends on view_b which depends on view_a
        let view_a = View {
            name: "view_a".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users".to_string(),
            materialized: false,

            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        let view_b = View {
            name: "view_b".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM public.view_a".to_string(),
            materialized: false,

            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        let view_c = View {
            name: "view_c".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM public.view_b JOIN public.view_a ON true".to_string(),
            materialized: false,

            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateView(view_c),
            MigrationOp::CreateView(view_a),
            MigrationOp::CreateView(view_b),
        ];

        let planned = plan_migration(ops);

        let view_order: Vec<String> = planned
            .iter()
            .filter_map(|op| {
                if let MigrationOp::CreateView(v) = op {
                    Some(v.name.clone())
                } else {
                    None
                }
            })
            .collect();

        let view_a_pos = view_order.iter().position(|n| n == "view_a").unwrap();
        let view_b_pos = view_order.iter().position(|n| n == "view_b").unwrap();
        let view_c_pos = view_order.iter().position(|n| n == "view_c").unwrap();

        assert!(
            view_a_pos < view_b_pos,
            "view_a must be created before view_b"
        );
        assert!(
            view_b_pos < view_c_pos,
            "view_b must be created before view_c"
        );
        assert!(
            view_a_pos < view_c_pos,
            "view_a must be created before view_c"
        );
    }

    #[test]
    fn extract_relation_references_from_view_query() {
        let refs = extract_relation_references(
            "SELECT * FROM users JOIN orders ON users.id = orders.user_id",
        );
        assert!(refs.contains("public.users"));
        assert!(refs.contains("public.orders"));
    }

    #[test]
    fn extract_relation_references_with_schema() {
        let refs = extract_relation_references(
            "SELECT * FROM auth.users JOIN public.orders ON auth.users.id = public.orders.user_id",
        );
        assert!(refs.contains("auth.users"));
        assert!(refs.contains("public.orders"));
    }

    #[test]
    fn extract_relation_references_from_subquery() {
        let refs = extract_relation_references("SELECT * FROM (SELECT * FROM inner_table) AS sub");
        assert!(refs.contains("public.inner_table"));
    }

    #[test]
    fn sequences_with_owned_by_after_tables() {
        let seq = Sequence {
            name: "users_id_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: Some(SequenceOwner {
                table_schema: "public".to_string(),
                table_name: "users".to_string(),
                column_name: "id".to_string(),
            }),
            comment: None,
        };
        let table = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::CreateSequence(seq.clone()),
            MigrationOp::CreateTable(table),
        ];
        let result = plan_migration(ops);

        let create_seq_pos = result
            .iter()
            .position(|op| {
                matches!(op, MigrationOp::CreateSequence(s) if s.name == "users_id_seq" && s.owned_by.is_none())
            })
            .expect("CreateSequence without OWNED BY should exist");
        let create_table_pos = result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"))
            .expect("CreateTable should exist");
        let alter_seq_pos = result
            .iter()
            .position(|op| {
                matches!(op, MigrationOp::AlterSequence { name, changes } if name == "public.users_id_seq" && changes.owned_by.is_some())
            })
            .expect("AlterSequence to set OWNED BY should exist");

        assert!(
            create_seq_pos < create_table_pos,
            "CreateSequence (without OWNED BY) must come before CreateTable"
        );
        assert!(
            create_table_pos < alter_seq_pos,
            "AlterSequence (setting OWNED BY) must come after CreateTable"
        );
    }

    #[test]
    fn sequence_created_before_serial_column_added_to_existing_table() {
        let sequence = Sequence {
            name: "test_outbox_seq_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: Some(SequenceOwner {
                table_schema: "public".to_string(),
                table_name: "test_outbox".to_string(),
                column_name: "seq".to_string(),
            }),
            comment: None,
        };
        let table = QualifiedName::new("public", "test_outbox");
        let ops = vec![
            MigrationOp::AddIndex {
                table: table.clone(),
                index: Index {
                    name: "idx_test_outbox_unprocessed".to_string(),
                    columns: vec!["seq".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: Some("processed_at IS NULL".to_string()),
                    is_constraint: false,
                },
            },
            MigrationOp::AddColumn {
                table,
                column: Column {
                    name: "seq".to_string(),
                    data_type: PgType::BigInt,
                    nullable: true,
                    default: Some("nextval('test_outbox_seq_seq'::regclass)".to_string()),
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::CreateSequence(sequence),
        ];

        let result = plan_migration(ops);

        let create_sequence_pos = result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateSequence(_)))
            .expect("CreateSequence should exist");
        let add_column_pos = result
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .expect("AddColumn should exist");
        let alter_sequence_pos = result
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterSequence { .. }))
            .expect("AlterSequence should exist");
        let add_index_pos = result
            .iter()
            .position(|op| matches!(op, MigrationOp::AddIndex { .. }))
            .expect("AddIndex should exist");

        assert!(
            create_sequence_pos < add_column_pos,
            "CreateSequence must come before AddColumn using its nextval default"
        );
        assert!(
            add_column_pos < alter_sequence_pos,
            "AddColumn must come before AlterSequence sets OWNED BY"
        );
        assert!(
            add_column_pos < add_index_pos,
            "AddColumn must come before AddIndex using the column"
        );
    }

    #[test]
    fn create_sequence_before_add_column_referencing_nextval() {
        let seq = Sequence {
            name: "s".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: None,
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateSequence(seq),
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "t"),
                column: Column {
                    name: "c".to_string(),
                    data_type: PgType::BigInt,
                    nullable: true,
                    default: Some("nextval('public.s'::regclass)".to_string()),
                    comment: None,
                    generated: None,
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSequence",
            "AddColumn",
            |op| matches!(op, MigrationOp::CreateSequence(_)),
            |op| matches!(op, MigrationOp::AddColumn { .. }),
        );
    }

    #[test]
    fn create_sequence_before_alter_sequence_owned_by_existing_column() {
        let seq = Sequence {
            name: "s".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: None,
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateSequence(seq),
            MigrationOp::AlterSequence {
                name: "public.s".to_string(),
                changes: SequenceChanges {
                    owned_by: Some(Some(SequenceOwner {
                        table_schema: "public".to_string(),
                        table_name: "t".to_string(),
                        column_name: "c".to_string(),
                    })),
                    ..Default::default()
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSequence",
            "AlterSequence",
            |op| matches!(op, MigrationOp::CreateSequence(_)),
            |op| matches!(op, MigrationOp::AlterSequence { .. }),
        );
    }

    #[test]
    fn drop_function_before_create_function() {
        // When a function requires DROP + CREATE (e.g., parameter name change),
        // DROP must come before CREATE to avoid "already exists" error
        let func = Function {
            name: "my_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN END;".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::DropFunction {
                name: "public.my_func".to_string(),
                args: "".to_string(),
            },
            MigrationOp::CreateFunction(func),
        ];

        let planned = plan_migration(ops);

        let drop_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropFunction { .. }))
            .unwrap();
        let create_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            drop_pos < create_pos,
            "DropFunction must come before CreateFunction. DROP at {drop_pos}, CREATE at {create_pos}"
        );
    }

    #[test]
    fn drop_index_before_add_index() {
        // When an index requires DROP + CREATE (e.g., predicate or column changes),
        // DROP must come before CREATE to avoid "already exists" error
        let index = Index {
            name: "users_email_idx".to_string(),
            columns: vec!["email".to_string()],
            unique: true,
            index_type: IndexType::BTree,
            predicate: Some("active = true".to_string()),
            is_constraint: false,
        };

        let ops = vec![
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "users"),
                index: index.clone(),
            },
            MigrationOp::DropIndex {
                table: QualifiedName::new("public", "users"),
                index_name: "users_email_idx".to_string(),
            },
        ];

        let planned = plan_migration(ops);

        let drop_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropIndex { .. }))
            .unwrap();
        let add_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddIndex { .. }))
            .unwrap();

        assert!(
            drop_pos < add_pos,
            "DropIndex must come before AddIndex. DROP at {drop_pos}, ADD at {add_pos}"
        );
    }

    #[test]
    fn drop_fk_before_alter_column_type() {
        // When altering a column's type that is involved in a FK,
        // the FK must be dropped before the ALTER and re-added after.
        // This test verifies: DropForeignKey → AlterColumn → AddForeignKey
        let fk = ForeignKey {
            name: "posts_user_id_fkey".to_string(),
            columns: vec!["user_id".to_string()],
            referenced_table: "users".to_string(),
            referenced_schema: "public".to_string(),
            referenced_columns: vec!["id".to_string()],
            on_delete: ReferentialAction::NoAction,
            on_update: ReferentialAction::NoAction,
        };

        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "posts"),
                column: "user_id".to_string(),
                changes: crate::diff::ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key_name: "posts_user_id_fkey".to_string(),
            },
            MigrationOp::AddForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key: fk,
            },
        ];

        let planned = plan_migration(ops);

        let drop_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropForeignKey { .. }))
            .unwrap();
        let alter_col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();
        let add_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddForeignKey { .. }))
            .unwrap();

        assert!(
            drop_fk_pos < alter_col_pos,
            "DropForeignKey must come before AlterColumn. DROP_FK at {drop_fk_pos}, ALTER at {alter_col_pos}"
        );
        assert!(
            alter_col_pos < add_fk_pos,
            "AlterColumn must come before AddForeignKey. ALTER at {alter_col_pos}, ADD_FK at {add_fk_pos}"
        );
    }

    #[test]
    fn drop_policy_before_alter_column_type() {
        // When altering a column's type that is referenced by a policy,
        // the policy must be dropped before the ALTER and re-created after.
        // This test verifies: DropPolicy → AlterColumn → CreatePolicy
        let policy = Policy {
            name: "users_select_policy".to_string(),
            table_schema: "public".to_string(),
            table: "users".to_string(),
            command: PolicyCommand::Select,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("id = current_user_id()".to_string()),
            check_expr: None,
            comment: None,
        };

        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "users"),
                column: "id".to_string(),
                changes: crate::diff::ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropPolicy {
                table: QualifiedName::new("public", "users"),
                name: "users_select_policy".to_string(),
            },
            MigrationOp::CreatePolicy(policy),
        ];

        let planned = plan_migration(ops);

        let drop_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropPolicy { .. }))
            .unwrap();
        let alter_col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();
        let create_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .unwrap();

        assert!(
            drop_policy_pos < alter_col_pos,
            "DropPolicy must come before AlterColumn. DROP_POLICY at {drop_policy_pos}, ALTER at {alter_col_pos}"
        );
        assert!(
            alter_col_pos < create_policy_pos,
            "AlterColumn must come before CreatePolicy. ALTER at {alter_col_pos}, CREATE_POLICY at {create_policy_pos}"
        );
    }

    #[test]
    fn drop_trigger_before_alter_column_type() {
        // When altering a column's type that is referenced by a trigger,
        // the trigger must be dropped before the ALTER and re-created after.
        // This test verifies: DropTrigger → AlterColumn → CreateTrigger
        let trigger = Trigger {
            name: "users_update_trigger".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Update],
            update_columns: vec!["id".to_string()],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "update_timestamp".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "users"),
                column: "id".to_string(),
                changes: crate::diff::ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropTrigger {
                target_schema: "public".to_string(),
                target_name: "users".to_string(),
                name: "users_update_trigger".to_string(),
            },
            MigrationOp::CreateTrigger(trigger),
        ];

        let planned = plan_migration(ops);

        let drop_trigger_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTrigger { .. }))
            .unwrap();
        let alter_col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();
        let create_trigger_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTrigger(_)))
            .unwrap();

        assert!(
            drop_trigger_pos < alter_col_pos,
            "DropTrigger must come before AlterColumn. DROP_TRIGGER at {drop_trigger_pos}, ALTER at {alter_col_pos}"
        );
        assert!(
            alter_col_pos < create_trigger_pos,
            "AlterColumn must come before CreateTrigger. ALTER at {alter_col_pos}, CREATE_TRIGGER at {create_trigger_pos}"
        );
    }

    #[test]
    fn drop_view_before_alter_column_type() {
        // When altering a column's type that is referenced by a view,
        // the view must be dropped before the ALTER and re-created after.
        // This test verifies: DropView → AlterColumn → CreateView
        let view = View {
            name: "users_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id, name FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "users"),
                column: "id".to_string(),
                changes: crate::diff::ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropView {
                name: "public.users_view".to_string(),
                materialized: false,
            },
            MigrationOp::CreateView(view),
        ];

        let planned = plan_migration(ops);

        let drop_view_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropView { .. }))
            .unwrap();
        let alter_col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();
        let create_view_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateView(_)))
            .unwrap();

        assert!(
            drop_view_pos < alter_col_pos,
            "DropView must come before AlterColumn. DROP_VIEW at {drop_view_pos}, ALTER at {alter_col_pos}"
        );
        assert!(
            alter_col_pos < create_view_pos,
            "AlterColumn must come before CreateView. ALTER at {alter_col_pos}, CREATE_VIEW at {create_view_pos}"
        );
    }

    #[test]
    fn drop_policy_before_drop_column() {
        let policy = Policy {
            name: "users_select_policy".to_string(),
            table_schema: "public".to_string(),
            table: "users".to_string(),
            command: PolicyCommand::Select,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("enterprise_id = current_enterprise_id()".to_string()),
            check_expr: None,
            comment: None,
        };

        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "enterprise_id".to_string(),
            },
            MigrationOp::DropPolicy {
                table: QualifiedName::new("public", "users"),
                name: "users_select_policy".to_string(),
            },
            MigrationOp::CreatePolicy(policy),
        ];

        let planned = plan_migration(ops);

        let drop_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropPolicy { .. }))
            .unwrap();
        let drop_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropColumn { .. }))
            .unwrap();
        let create_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .unwrap();

        assert!(
            drop_policy_pos < drop_column_pos,
            "DropPolicy must come before DropColumn. DROP_POLICY at {drop_policy_pos}, DROP_COLUMN at {drop_column_pos}"
        );
        assert!(
            drop_column_pos < create_policy_pos,
            "DropColumn must come before CreatePolicy. DROP_COLUMN at {drop_column_pos}, CREATE_POLICY at {create_policy_pos}"
        );
    }

    #[test]
    fn drop_trigger_before_drop_column() {
        let trigger = Trigger {
            name: "audit_trigger".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Update],
            update_columns: vec!["enterprise_id".to_string()],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "audit_changes".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "enterprise_id".to_string(),
            },
            MigrationOp::DropTrigger {
                target_schema: "public".to_string(),
                target_name: "users".to_string(),
                name: "audit_trigger".to_string(),
            },
            MigrationOp::CreateTrigger(trigger),
        ];

        let planned = plan_migration(ops);

        let drop_trigger_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTrigger { .. }))
            .unwrap();
        let drop_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropColumn { .. }))
            .unwrap();

        assert!(
            drop_trigger_pos < drop_column_pos,
            "DropTrigger must come before DropColumn. DROP_TRIGGER at {drop_trigger_pos}, DROP_COLUMN at {drop_column_pos}"
        );
    }

    #[test]
    fn drop_view_before_drop_column() {
        let view = View {
            name: "users_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id, name FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "enterprise_id".to_string(),
            },
            MigrationOp::DropView {
                name: "public.users_view".to_string(),
                materialized: false,
            },
            MigrationOp::CreateView(view),
        ];

        let planned = plan_migration(ops);

        let drop_view_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropView { .. }))
            .unwrap();
        let drop_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropColumn { .. }))
            .unwrap();

        assert!(
            drop_view_pos < drop_column_pos,
            "DropView must come before DropColumn. DROP_VIEW at {drop_view_pos}, DROP_COLUMN at {drop_column_pos}"
        );
    }

    // === Graph planner v2 tests ===

    #[test]
    fn v2_basic_create_table() {
        let users = simple_table_with_fks("users", vec![]);
        let ops = vec![MigrationOp::CreateTable(users)];

        let v2_result = plan_migration_checked(ops.clone()).unwrap();
        let bucket_result = plan_migration(ops);

        assert_eq!(v2_result.len(), bucket_result.len());
    }

    #[test]
    fn v2_fk_dependencies() {
        let posts = simple_table_with_fks("posts", vec![make_fk("users")]);
        let users = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::CreateTable(posts),
            MigrationOp::CreateTable(users),
        ];

        let v2_result = plan_migration_checked(ops).unwrap();

        // Users should come before posts due to FK dependency
        let users_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"))
            .unwrap();
        let posts_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "posts"))
            .unwrap();

        assert!(
            users_pos < posts_pos,
            "users should be created before posts (FK dependency)"
        );
    }

    #[test]
    fn v2_enum_before_table() {
        let my_enum = EnumType {
            name: "status".to_string(),
            schema: "public".to_string(),
            values: vec!["active".to_string(), "inactive".to_string()],
            owner: None,
            grants: vec![],
            comment: None,
        };
        let users = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::CreateTable(users),
            MigrationOp::CreateEnum(my_enum),
        ];

        let v2_result = plan_migration_checked(ops).unwrap();

        let enum_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)))
            .unwrap();
        let table_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();

        assert!(enum_pos < table_pos, "enum should be created before table");
    }

    #[test]
    fn v2_drop_fk_before_alter_column() {
        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "users"),
                column: "id".to_string(),
                changes: ColumnChanges {
                    data_type: Some(PgType::Text),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "users"),
                foreign_key_name: "fk_id".to_string(),
            },
        ];

        let v2_result = plan_migration_checked(ops).unwrap();

        let drop_fk_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::DropForeignKey { .. }))
            .unwrap();
        let alter_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();

        assert!(
            drop_fk_pos < alter_pos,
            "DropForeignKey should come before AlterColumn"
        );
    }

    #[test]
    fn v2_no_cycle_for_simple_ops() {
        let users = simple_table_with_fks("users", vec![]);
        let posts = simple_table_with_fks("posts", vec![make_fk("users")]);

        let ops = vec![
            MigrationOp::CreateTable(users),
            MigrationOp::CreateTable(posts),
        ];

        // Should not return an error
        let result = plan_migration_checked(ops);
        assert!(result.is_ok(), "Simple ops should not have cycles");
    }

    #[test]
    fn v2_equivalence_complex_schema() {
        // Build a complex set of operations
        let my_enum = EnumType {
            name: "status".to_string(),
            schema: "public".to_string(),
            values: vec!["active".to_string()],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let users = simple_table_with_fks("users", vec![]);
        let posts = simple_table_with_fks("posts", vec![make_fk("users")]);
        let comments = simple_table_with_fks("comments", vec![make_fk("posts"), make_fk("users")]);

        let ops = vec![
            MigrationOp::CreateEnum(my_enum),
            MigrationOp::CreateTable(comments.clone()),
            MigrationOp::CreateTable(posts.clone()),
            MigrationOp::CreateTable(users.clone()),
            MigrationOp::DropTable("public.old_table".to_string()),
        ];

        let bucket_result = plan_migration(ops.clone());
        let v2_result = plan_migration_checked(ops).unwrap();

        // Both should have same length
        assert_eq!(
            bucket_result.len(),
            v2_result.len(),
            "Both implementations should return same number of ops"
        );

        // Key ordering constraints should be preserved in both:
        // 1. Enum before tables
        let bucket_enum_pos = bucket_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)));
        let bucket_first_table_pos = bucket_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)));

        let v2_enum_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)));
        let v2_first_table_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)));

        if let (Some(e), Some(t)) = (bucket_enum_pos, bucket_first_table_pos) {
            assert!(e < t, "bucket: enum should be before first table");
        }
        if let (Some(e), Some(t)) = (v2_enum_pos, v2_first_table_pos) {
            assert!(e < t, "v2: enum should be before first table");
        }

        // 2. Users before posts (FK dependency)
        let bucket_users_pos = bucket_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"));
        let bucket_posts_pos = bucket_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "posts"));

        let v2_users_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"));
        let v2_posts_pos = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "posts"));

        if let (Some(u), Some(p)) = (bucket_users_pos, bucket_posts_pos) {
            assert!(u < p, "bucket: users should be before posts");
        }
        if let (Some(u), Some(p)) = (v2_users_pos, v2_posts_pos) {
            assert!(u < p, "v2: users should be before posts");
        }

        // 3. Creates before drops
        let bucket_last_create = bucket_result
            .iter()
            .rposition(|op| matches!(op, MigrationOp::CreateTable(_) | MigrationOp::CreateEnum(_)));
        let bucket_first_drop = bucket_result
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTable(_)));

        let v2_last_create = v2_result
            .iter()
            .rposition(|op| matches!(op, MigrationOp::CreateTable(_) | MigrationOp::CreateEnum(_)));
        let v2_first_drop = v2_result
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTable(_)));

        if let (Some(c), Some(d)) = (bucket_last_create, bucket_first_drop) {
            assert!(c < d, "bucket: creates should be before drops");
        }
        if let (Some(c), Some(d)) = (v2_last_create, v2_first_drop) {
            assert!(c < d, "v2: creates should be before drops");
        }
    }

    #[test]
    fn planner_orders_default_privileges_at_end() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let table = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::AlterDefaultPrivileges {
                target_role: "admin".to_string(),
                schema: Some("public".to_string()),
                object_type: DefaultPrivilegeObjectType::Tables,
                grantee: "app_user".to_string(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
                revoke: false,
            },
            MigrationOp::CreateTable(table),
        ];

        let ordered = plan_migration(ops);

        let create_idx = ordered
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)));
        let adp_idx = ordered
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterDefaultPrivileges { .. }));

        assert!(
            create_idx.unwrap() < adp_idx.unwrap(),
            "CreateTable should come before AlterDefaultPrivileges"
        );
    }

    #[test]
    fn create_schema_before_alter_default_privileges() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        let alter = MigrationOp::AlterDefaultPrivileges {
            target_role: "current_role".to_string(),
            schema: Some("api".to_string()),
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "public".to_string(),
            privileges: vec![Privilege::Select],
            with_grant_option: false,
            revoke: false,
        };
        let create = MigrationOp::CreateSchema(make_schema("api"));

        for ops in [
            vec![create.clone(), alter.clone()],
            vec![alter.clone(), create.clone()],
        ] {
            assert_op_position(
                &plan_migration(ops),
                "CreateSchema",
                "AlterDefaultPrivileges",
                |op| matches!(op, MigrationOp::CreateSchema(_)),
                |op| matches!(op, MigrationOp::AlterDefaultPrivileges { .. }),
            );
        }
    }

    #[test]
    fn alter_default_privileges_before_drop_schema() {
        use crate::model::{DefaultPrivilegeObjectType, Privilege};

        for revoke in [false, true] {
            let alter = MigrationOp::AlterDefaultPrivileges {
                target_role: "current_role".to_string(),
                schema: Some("api".to_string()),
                object_type: DefaultPrivilegeObjectType::Tables,
                grantee: "public".to_string(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
                revoke,
            };
            let drop = MigrationOp::DropSchema("api".to_string());

            for ops in [
                vec![alter.clone(), drop.clone()],
                vec![drop.clone(), alter.clone()],
            ] {
                assert_op_position(
                    &plan_migration(ops),
                    "AlterDefaultPrivileges",
                    "DropSchema",
                    |op| matches!(op, MigrationOp::AlterDefaultPrivileges { .. }),
                    |op| matches!(op, MigrationOp::DropSchema(_)),
                );
            }
        }
    }

    #[test]
    fn grant_privileges_on_sequence_after_create_sequence() {
        // Grant on a sequence must come after the sequence is created
        // Bug report: pgmold executes GRANT before CREATE SEQUENCE
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let seq = Sequence {
            name: "refresh_tokens_id_seq".to_string(),
            schema: "auth".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: None,
            comment: None,
        };

        // Create table that uses the sequence (like in the bug report)
        let mut columns = BTreeMap::new();
        columns.insert(
            "id".to_string(),
            Column {
                name: "id".to_string(),
                data_type: PgType::BigInt,
                nullable: false,
                default: Some("nextval('auth.refresh_tokens_id_seq'::regclass)".to_string()),
                comment: None,
                generated: None,
            },
        );
        columns.insert(
            "token".to_string(),
            Column {
                name: "token".to_string(),
                data_type: PgType::Text,
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        );

        let table = Table {
            name: "refresh_tokens".to_string(),
            schema: "auth".to_string(),
            columns,
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: Some(PrimaryKey {
                columns: vec!["id".to_string()],
            }),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: None,
            grants: Vec::new(),
        };

        // Input ops in wrong order (grant first, then sequence and table)
        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Sequence,
                schema: "auth".to_string(),
                name: "refresh_tokens_id_seq".to_string(),
                args: None,
                grantee: "supabase_auth_admin".to_string(),
                privileges: vec![Privilege::Select, Privilege::Update, Privilege::Usage],
                with_grant_option: false,
            },
            MigrationOp::CreateTable(table),
            MigrationOp::CreateSequence(seq),
        ];

        let planned = plan_migration(ops);

        let create_seq_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateSequence(_)))
            .expect("CreateSequence should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_seq_pos < grant_pos,
            "CreateSequence must come before GrantPrivileges. CREATE at {create_seq_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_table_after_create_table() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let table = simple_table_with_fks("users", vec![]);

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Table,
                schema: "public".to_string(),
                name: "users".to_string(),
                args: None,
                grantee: "reader".to_string(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
            },
            MigrationOp::CreateTable(table),
        ];

        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .expect("CreateTable should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_table_pos < grant_pos,
            "CreateTable must come before GrantPrivileges. CREATE at {create_table_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_view_after_create_view() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let view = View {
            name: "active_users".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users WHERE active = true".to_string(),
            materialized: false,
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::View,
                schema: "public".to_string(),
                name: "active_users".to_string(),
                args: None,
                grantee: "reader".to_string(),
                privileges: vec![Privilege::Select],
                with_grant_option: false,
            },
            MigrationOp::CreateView(view),
        ];

        let planned = plan_migration(ops);

        let create_view_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateView(_)))
            .expect("CreateView should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_view_pos < grant_pos,
            "CreateView must come before GrantPrivileges. CREATE at {create_view_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_function_after_create_function() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let func = Function {
            name: "add_numbers".to_string(),
            schema: "public".to_string(),
            arguments: vec![
                FunctionArg {
                    name: Some("a".to_string()),
                    data_type: "integer".to_string(),
                    default: None,
                    mode: ArgMode::In,
                },
                FunctionArg {
                    name: Some("b".to_string()),
                    data_type: "integer".to_string(),
                    default: None,
                    mode: ArgMode::In,
                },
            ],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT a + b".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Function,
                schema: "public".to_string(),
                name: "add_numbers".to_string(),
                args: Some("integer, integer".to_string()),
                grantee: "app_user".to_string(),
                privileges: vec![Privilege::Execute],
                with_grant_option: false,
            },
            MigrationOp::CreateFunction(func),
        ];

        let planned = plan_migration(ops);

        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_func_pos < grant_pos,
            "CreateFunction must come before GrantPrivileges. CREATE at {create_func_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn revoke_privileges_on_sequence_after_create_sequence() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let seq = Sequence {
            name: "counter_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: None,
            comment: None,
        };

        let ops = vec![
            MigrationOp::RevokePrivileges {
                object_kind: GrantObjectKind::Sequence,
                schema: "public".to_string(),
                name: "counter_seq".to_string(),
                args: None,
                grantee: "public".to_string(),
                privileges: vec![Privilege::Usage],
                revoke_grant_option: false,
            },
            MigrationOp::CreateSequence(seq),
        ];

        let planned = plan_migration(ops);

        let create_seq_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateSequence(_)))
            .expect("CreateSequence should exist");
        let revoke_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::RevokePrivileges { .. }))
            .expect("RevokePrivileges should exist");

        assert!(
            create_seq_pos < revoke_pos,
            "CreateSequence must come before RevokePrivileges. CREATE at {create_seq_pos}, REVOKE at {revoke_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_enum_after_create_enum() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let my_enum = EnumType {
            name: "status".to_string(),
            schema: "public".to_string(),
            values: vec!["active".to_string(), "inactive".to_string()],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Type,
                schema: "public".to_string(),
                name: "status".to_string(),
                args: None,
                grantee: "app_user".to_string(),
                privileges: vec![Privilege::Usage],
                with_grant_option: false,
            },
            MigrationOp::CreateEnum(my_enum),
        ];

        let planned = plan_migration(ops);

        let create_enum_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)))
            .expect("CreateEnum should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_enum_pos < grant_pos,
            "CreateEnum must come before GrantPrivileges. CREATE at {create_enum_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_domain_after_create_domain() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let domain = Domain {
            name: "email".to_string(),
            schema: "public".to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            collation: None,
            check_constraints: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Domain,
                schema: "public".to_string(),
                name: "email".to_string(),
                args: None,
                grantee: "app_user".to_string(),
                privileges: vec![Privilege::Usage],
                with_grant_option: false,
            },
            MigrationOp::CreateDomain(domain),
        ];

        let planned = plan_migration(ops);

        let create_domain_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateDomain(_)))
            .expect("CreateDomain should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_domain_pos < grant_pos,
            "CreateDomain must come before GrantPrivileges. CREATE at {create_domain_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn grant_privileges_on_schema_after_create_schema() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;

        let schema = PgSchema {
            name: "api".to_string(),
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::GrantPrivileges {
                object_kind: GrantObjectKind::Schema,
                schema: "api".to_string(),
                name: "api".to_string(),
                args: None,
                grantee: "app_user".to_string(),
                privileges: vec![Privilege::Usage],
                with_grant_option: false,
            },
            MigrationOp::CreateSchema(schema),
        ];

        let planned = plan_migration(ops);

        let create_schema_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateSchema(_)))
            .expect("CreateSchema should exist");
        let grant_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
            .expect("GrantPrivileges should exist");

        assert!(
            create_schema_pos < grant_pos,
            "CreateSchema must come before GrantPrivileges. CREATE at {create_schema_pos}, GRANT at {grant_pos}"
        );
    }

    #[test]
    fn self_referencing_fk_does_not_create_cycle() {
        // A table with a self-referencing FK (e.g., employees.manager_id -> employees.id)
        // should not create a cycle in the dependency graph. PostgreSQL handles these
        // correctly when the FK is defined inline with CREATE TABLE.
        use crate::model::{Column, ForeignKey, PgType, PrimaryKey, ReferentialAction, Table};
        use std::collections::BTreeMap;

        let mut columns = BTreeMap::new();
        columns.insert(
            "id".to_string(),
            Column {
                name: "id".to_string(),
                data_type: PgType::Integer,
                nullable: false,
                default: None,
                comment: None,
                generated: None,
            },
        );
        columns.insert(
            "manager_id".to_string(),
            Column {
                name: "manager_id".to_string(),
                data_type: PgType::Integer,
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        );

        let table = Table {
            schema: "public".to_string(),
            name: "employees".to_string(),
            columns,
            column_order: Vec::new(),
            indexes: vec![],
            primary_key: Some(PrimaryKey {
                columns: vec!["id".to_string()],
            }),
            foreign_keys: vec![ForeignKey {
                name: "employees_manager_fkey".to_string(),
                columns: vec!["manager_id".to_string()],
                referenced_schema: "public".to_string(),
                referenced_table: "employees".to_string(), // Self-reference
                referenced_columns: vec!["id".to_string()],
                on_delete: ReferentialAction::NoAction,
                on_update: ReferentialAction::NoAction,
            }],
            check_constraints: vec![],
            exclusion_constraints: vec![],
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: vec![],
            rules: vec![],
            partition_by: None,
            owner: None,
            grants: vec![],
        };

        let ops = vec![MigrationOp::CreateTable(table)];

        // This should not panic with a cycle error
        let result = plan_migration_checked(ops);
        assert!(
            result.is_ok(),
            "Self-referencing FK should not cause a cycle"
        );

        let planned = result.unwrap();
        assert_eq!(planned.len(), 1);
        assert!(matches!(planned[0], MigrationOp::CreateTable(_)));
    }

    #[test]
    fn create_functions_ordered_by_function_dependencies() {
        // Chain: func_c calls func_b, func_b calls func_a
        // Expected order: func_a -> func_b -> func_c
        // Input order: [func_c, func_a, func_b] - completely scrambled

        let func_a = Function {
            name: "base_helper".to_string(),
            schema: "public".to_string(),
            arguments: vec![FunctionArg {
                name: Some("x".to_string()),
                data_type: "integer".to_string(),
                default: None,
                mode: ArgMode::In,
            }],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT x * 2".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let func_b = Function {
            name: "middle_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![FunctionArg {
                name: Some("n".to_string()),
                data_type: "integer".to_string(),
                default: None,
                mode: ArgMode::In,
            }],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT public.base_helper(n) + 1".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let func_c = Function {
            name: "top_func".to_string(),
            schema: "public".to_string(),
            arguments: vec![FunctionArg {
                name: Some("m".to_string()),
                data_type: "integer".to_string(),
                default: None,
                mode: ArgMode::In,
            }],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT public.middle_func(m) + 10".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        // Input ops in scrambled order: [top, base, middle]
        let ops = vec![
            MigrationOp::CreateFunction(func_c.clone()),
            MigrationOp::CreateFunction(func_a.clone()),
            MigrationOp::CreateFunction(func_b.clone()),
        ];

        let planned = plan_migration(ops);

        let func_order: Vec<String> = planned
            .iter()
            .filter_map(|op| {
                if let MigrationOp::CreateFunction(f) = op {
                    Some(f.name.clone())
                } else {
                    None
                }
            })
            .collect();

        let base_pos = func_order
            .iter()
            .position(|n| n == "base_helper")
            .expect("base_helper should exist");
        let middle_pos = func_order
            .iter()
            .position(|n| n == "middle_func")
            .expect("middle_func should exist");
        let top_pos = func_order
            .iter()
            .position(|n| n == "top_func")
            .expect("top_func should exist");

        assert!(
            base_pos < middle_pos,
            "base_helper must be created before middle_func. base at {base_pos}, middle at {middle_pos}. Order: {func_order:?}"
        );
        assert!(
            middle_pos < top_pos,
            "middle_func must be created before top_func. middle at {middle_pos}, top at {top_pos}. Order: {func_order:?}"
        );
    }

    #[test]
    fn enums_created_before_functions() {
        let func = Function {
            name: "get_entities".to_string(),
            schema: "mrv".to_string(),
            arguments: vec![],
            return_type: "TABLE(\"entityType\" mrv.\"EntityType\")".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateEnum(EnumType {
                name: "EntityType".to_string(),
                schema: "mrv".to_string(),
                values: vec!["project".to_string(), "field".to_string()],
                owner: None,
                grants: Vec::new(),
                comment: None,
            }),
        ];

        let planned = plan_migration(ops);

        let create_enum_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateEnum(_)))
            .unwrap();
        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            create_enum_pos < create_func_pos,
            "CreateEnum must come before CreateFunction. ENUM at {create_enum_pos}, FUNC at {create_func_pos}"
        );
    }

    #[test]
    fn domains_created_before_functions() {
        let func = Function {
            name: "validate_email".to_string(),
            schema: "public".to_string(),
            arguments: vec![FunctionArg {
                name: Some("input".to_string()),
                data_type: "email_address".to_string(),
                mode: ArgMode::In,
                default: None,
            }],
            return_type: "boolean".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN true; END;".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let domain = Domain {
            name: "email_address".to_string(),
            schema: "public".to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            collation: None,
            check_constraints: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateDomain(domain),
        ];

        let planned = plan_migration(ops);

        let create_domain_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateDomain(_)))
            .unwrap();
        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            create_domain_pos < create_func_pos,
            "CreateDomain must come before CreateFunction. DOMAIN at {create_domain_pos}, FUNC at {create_func_pos}"
        );
    }

    #[test]
    fn add_enum_value_before_functions() {
        let func = Function {
            name: "get_entities".to_string(),
            schema: "mrv".to_string(),
            arguments: vec![],
            return_type: "TABLE(\"entityType\" mrv.\"EntityType\")".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::AddEnumValue {
                enum_name: "mrv.EntityType".to_string(),
                value: "monitoring_plot".to_string(),
                position: None,
            },
        ];

        let planned = plan_migration(ops);

        let add_enum_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddEnumValue { .. }))
            .unwrap();
        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            add_enum_pos < create_func_pos,
            "AddEnumValue must come before CreateFunction. ENUM at {add_enum_pos}, FUNC at {create_func_pos}"
        );
    }

    #[test]
    fn returns_setof_table_ordered_after_table() {
        let func = Function {
            name: "get_facilities".to_string(),
            schema: "mrv".to_string(),
            arguments: vec![],
            return_type: "SETOF mrv.\"ProcurementFacility\"".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN QUERY SELECT * FROM mrv.\"ProcurementFacility\"; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let mut table = simple_table_with_fks("ProcurementFacility", vec![]);
        table.schema = "mrv".to_string();

        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(table),
        ];

        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            create_table_pos < create_func_pos,
            "CreateTable must come before CreateFunction with RETURNS SETOF. TABLE at {create_table_pos}, FUNC at {create_func_pos}"
        );
    }

    #[test]
    fn returns_setof_unqualified_table_ordered_after_table() {
        let func = Function {
            name: "get_users".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF \"Users\"".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN QUERY SELECT * FROM \"Users\"; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let table = simple_table_with_fks("Users", vec![]);

        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(table),
        ];

        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();

        assert!(
            create_table_pos < create_func_pos,
            "CreateTable must come before CreateFunction with RETURNS SETOF (unqualified). TABLE at {create_table_pos}, FUNC at {create_func_pos}"
        );
    }

    #[test]
    fn returns_setof_enum_still_before_tables() {
        // A function returning SETOF <enum> should NOT lose its blanket "function before table"
        // edge, because the SETOF target is an enum, not a table in this migration.
        let func = Function {
            name: "get_entity_types".to_string(),
            schema: "mrv".to_string(),
            arguments: vec![],
            return_type: "SETOF mrv.\"EntityType\"".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN QUERY SELECT unnest(ARRAY['project','field']::mrv.\"EntityType\"[]); END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let mut unrelated_table = simple_table_with_fks("Parcel", vec![]);
        unrelated_table.schema = "mrv".to_string();

        let ops = vec![
            MigrationOp::CreateEnum(EnumType {
                name: "EntityType".to_string(),
                schema: "mrv".to_string(),
                values: vec!["project".to_string(), "field".to_string()],
                owner: None,
                grants: Vec::new(),
                comment: None,
            }),
            MigrationOp::CreateTable(unrelated_table),
            MigrationOp::CreateFunction(func),
        ];

        let planned = plan_migration(ops);

        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();
        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();

        assert!(
            create_func_pos < create_table_pos,
            "CreateFunction returning SETOF enum must still come before unrelated CreateTable. FUNC at {create_func_pos}, TABLE at {create_table_pos}"
        );
    }

    #[test]
    fn regular_function_still_before_tables() {
        let func = Function {
            name: "compute_total".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "integer".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN 42; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let table = simple_table_with_fks("orders", vec![]);

        let ops = vec![
            MigrationOp::CreateTable(table),
            MigrationOp::CreateFunction(func),
        ];

        let planned = plan_migration(ops);

        let create_func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();
        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();

        assert!(
            create_func_pos < create_table_pos,
            "Regular CreateFunction must come before CreateTable. FUNC at {create_func_pos}, TABLE at {create_table_pos}"
        );
    }

    // =========================================================================
    // Dependency ordering harness (#84)
    //
    // Systematic coverage of all ordering invariants the planner must enforce.
    // Each test feeds ops in REVERSE of expected order — if the planner doesn't
    // reorder them, the test fails.
    // =========================================================================

    fn make_function_with_body(
        name: &str,
        schema: &str,
        body: &str,
        return_type: &str,
    ) -> Function {
        Function {
            name: name.to_string(),
            schema: schema.to_string(),
            arguments: vec![],
            return_type: return_type.to_string(),
            language: "plpgsql".to_string(),
            body: body.to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        }
    }

    fn make_simple_function(name: &str, schema: &str) -> Function {
        make_function_with_body(name, schema, "BEGIN RETURN 1; END;", "integer")
    }

    fn make_trigger(
        name: &str,
        target_schema: &str,
        target_name: &str,
        function_name: &str,
    ) -> Trigger {
        Trigger {
            name: name.to_string(),
            target_schema: target_schema.to_string(),
            target_name: target_name.to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Insert],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: target_schema.to_string(),
            function_name: function_name.to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        }
    }

    fn make_view(name: &str, schema: &str, query: &str) -> View {
        View {
            name: name.to_string(),
            schema: schema.to_string(),
            query: query.to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        }
    }

    fn make_policy(name: &str, table_schema: &str, table: &str) -> Policy {
        Policy {
            name: name.to_string(),
            table_schema: table_schema.to_string(),
            table: table.to_string(),
            command: PolicyCommand::Select,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("true".to_string()),
            check_expr: None,
            comment: None,
        }
    }

    fn make_schema(name: &str) -> PgSchema {
        PgSchema {
            name: name.to_string(),
            grants: vec![],
            comment: None,
        }
    }

    fn make_extension(name: &str) -> Extension {
        Extension {
            name: name.to_string(),
            version: None,
            schema: None,
            comment: None,
        }
    }

    fn make_enum(name: &str, schema: &str) -> EnumType {
        EnumType {
            name: name.to_string(),
            schema: schema.to_string(),
            values: vec!["active".to_string()],
            owner: None,
            grants: Vec::new(),
            comment: None,
        }
    }

    fn make_domain(name: &str, schema: &str) -> Domain {
        Domain {
            name: name.to_string(),
            schema: schema.to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            collation: None,
            check_constraints: vec![],
            owner: None,
            grants: vec![],
            comment: None,
        }
    }

    fn make_sequence(name: &str, schema: &str) -> Sequence {
        Sequence {
            name: name.to_string(),
            schema: schema.to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            owner: None,
            grants: Vec::new(),
            cache: Some(1),
            owned_by: None,
            comment: None,
        }
    }

    fn make_column(name: &str) -> Column {
        Column {
            name: name.to_string(),
            data_type: PgType::Text,
            nullable: true,
            default: None,
            comment: None,
            generated: None,
        }
    }

    /// Asserts that the single op matching `before_finder` appears before
    /// the single op matching `after_finder` in the planned output.
    /// Panics if either predicate matches zero or more than one op.
    fn assert_op_position(
        planned: &[MigrationOp],
        before_name: &str,
        after_name: &str,
        before_finder: impl Fn(&MigrationOp) -> bool,
        after_finder: impl Fn(&MigrationOp) -> bool,
    ) {
        let before_matches: Vec<usize> = planned
            .iter()
            .enumerate()
            .filter(|(_, op)| before_finder(op))
            .map(|(i, _)| i)
            .collect();
        let after_matches: Vec<usize> = planned
            .iter()
            .enumerate()
            .filter(|(_, op)| after_finder(op))
            .map(|(i, _)| i)
            .collect();

        assert_eq!(
            before_matches.len(),
            1,
            "{before_name}: expected exactly 1 match, found {} at positions {before_matches:?}\nPlan: {planned:#?}",
            before_matches.len()
        );
        assert_eq!(
            after_matches.len(),
            1,
            "{after_name}: expected exactly 1 match, found {} at positions {after_matches:?}\nPlan: {planned:#?}",
            after_matches.len()
        );

        let before_pos = before_matches[0];
        let after_pos = after_matches[0];
        assert!(
            before_pos < after_pos,
            "{before_name} (at {before_pos}) must come before {after_name} (at {after_pos})"
        );
    }

    // --- Schema infrastructure ordering ---

    #[test]
    fn schema_before_enum() {
        let ops = vec![
            MigrationOp::CreateEnum(make_enum("status", "api")),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateEnum",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateEnum(_)),
        );
    }

    #[test]
    fn schema_before_domain() {
        let ops = vec![
            MigrationOp::CreateDomain(make_domain("email", "api")),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateDomain",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateDomain(_)),
        );
    }

    #[test]
    fn schema_before_sequence() {
        let ops = vec![
            MigrationOp::CreateSequence(make_sequence("counter", "api")),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateSequence",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateSequence(_)),
        );
    }

    #[test]
    fn schema_before_function() {
        let ops = vec![
            MigrationOp::CreateFunction(make_simple_function("helper", "api")),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateFunction",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateFunction(_)),
        );
    }

    #[test]
    fn schema_before_table() {
        let mut table = simple_table_with_fks("users", vec![]);
        table.schema = "api".to_string();
        let ops = vec![
            MigrationOp::CreateTable(table),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn schema_before_view() {
        let ops = vec![
            MigrationOp::CreateView(make_view("dashboard", "api", "SELECT 1")),
            MigrationOp::CreateSchema(make_schema("api")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "CreateView",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::CreateView(_)),
        );
    }

    // --- Extension ordering ---

    #[test]
    fn extension_before_enum() {
        let ops = vec![
            MigrationOp::CreateEnum(make_enum("status", "public")),
            MigrationOp::CreateExtension(make_extension("uuid-ossp")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateExtension",
            "CreateEnum",
            |op| matches!(op, MigrationOp::CreateExtension(_)),
            |op| matches!(op, MigrationOp::CreateEnum(_)),
        );
    }

    #[test]
    fn extension_before_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateExtension(make_extension("uuid-ossp")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateExtension",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateExtension(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn create_schema_before_alter_extension_set_schema() {
        let ops = vec![
            MigrationOp::AlterExtensionSetSchema {
                name: "pgcrypto".to_string(),
                new_schema: "extensions".to_string(),
            },
            MigrationOp::CreateSchema(make_schema("extensions")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSchema",
            "AlterExtensionSetSchema",
            |op| matches!(op, MigrationOp::CreateSchema(_)),
            |op| matches!(op, MigrationOp::AlterExtensionSetSchema { .. }),
        );
    }

    #[test]
    fn alter_extension_set_schema_before_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("orders", vec![])),
            MigrationOp::AlterExtensionSetSchema {
                name: "pgcrypto".to_string(),
                new_schema: "extensions".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AlterExtensionSetSchema",
            "CreateTable",
            |op| matches!(op, MigrationOp::AlterExtensionSetSchema { .. }),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn create_schema_then_alter_extension_then_create_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("orders", vec![])),
            MigrationOp::AlterExtensionSetSchema {
                name: "pgcrypto".to_string(),
                new_schema: "extensions".to_string(),
            },
            MigrationOp::CreateSchema(make_schema("extensions")),
        ];
        let planned = plan_migration(ops);
        let schema_idx = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateSchema(_)))
            .expect("CreateSchema must appear in plan");
        let alter_idx = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterExtensionSetSchema { .. }))
            .expect("AlterExtensionSetSchema must appear in plan");
        let table_idx = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .expect("CreateTable must appear in plan");
        assert!(
            schema_idx < alter_idx,
            "CreateSchema must precede AlterExtensionSetSchema (got {schema_idx} vs {alter_idx})"
        );
        assert!(
            alter_idx < table_idx,
            "AlterExtensionSetSchema must precede CreateTable (got {alter_idx} vs {table_idx})"
        );
    }

    // --- Type ordering (enums, domains) ---

    #[test]
    fn enum_before_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateEnum(make_enum("role", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateEnum",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateEnum(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn domain_before_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateDomain(make_domain("email", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateDomain",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateDomain(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn sequence_before_table() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateSequence(make_sequence("users_id_seq", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSequence",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateSequence(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    // --- Function ↔ table ordering ---

    #[test]
    fn function_before_table_default() {
        let ops = vec![
            MigrationOp::CreateTable(simple_table_with_fks("orders", vec![])),
            MigrationOp::CreateFunction(make_simple_function("gen_id", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateFunction",
            "CreateTable",
            |op| matches!(op, MigrationOp::CreateFunction(_)),
            |op| matches!(op, MigrationOp::CreateTable(_)),
        );
    }

    #[test]
    fn function_with_returns_setof_after_table() {
        let func = make_function_with_body(
            "get_all",
            "public",
            "BEGIN RETURN QUERY SELECT * FROM items; END;",
            "SETOF public.\"items\"",
        );
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "CreateFunction",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::CreateFunction(_)),
        );
    }

    // --- %ROWTYPE table dependencies (#112) ---

    #[test]
    fn function_with_rowtype_after_referenced_table() {
        let func = make_function_with_body(
            "process_user",
            "public",
            r#"
            DECLARE
                r public."users"%ROWTYPE;
            BEGIN
                SELECT * INTO r FROM public."users" LIMIT 1;
                RETURN r.id;
            END;
            "#,
            "integer",
        );
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(users)",
            "CreateFunction(process_user)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_user"),
        );
    }

    #[test]
    fn function_with_rowtype_quoted_table_name() {
        let func = make_function_with_body(
            "process_item",
            "myschema",
            r#"
            DECLARE
                r myschema."MyTable"%ROWTYPE;
            BEGIN
                RETURN r.id;
            END;
            "#,
            "integer",
        );
        let mut table = simple_table_with_fks("MyTable", vec![]);
        table.schema = "myschema".to_string();
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(table),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(MyTable)",
            "CreateFunction(process_item)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "MyTable"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_item"),
        );
    }

    #[test]
    fn function_with_rowtype_unqualified_uses_function_schema() {
        let func = make_function_with_body(
            "process_order",
            "public",
            r#"
            DECLARE
                r orders%ROWTYPE;
            BEGIN
                RETURN r.id;
            END;
            "#,
            "integer",
        );
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(simple_table_with_fks("orders", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(orders)",
            "CreateFunction(process_order)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "orders"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_order"),
        );
    }

    #[test]
    fn function_with_multiple_rowtype_references() {
        let func = make_function_with_body(
            "process_both",
            "public",
            r#"
            DECLARE
                u public.users%ROWTYPE;
                p public.posts%ROWTYPE;
            BEGIN
                RETURN u.id;
            END;
            "#,
            "integer",
        );
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateTable(simple_table_with_fks("posts", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(users)",
            "CreateFunction(process_both)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_both"),
        );
        assert_op_position(
            &planned,
            "CreateTable(posts)",
            "CreateFunction(process_both)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "posts"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_both"),
        );
    }

    #[test]
    fn function_with_rowtype_case_insensitive() {
        let func = make_function_with_body(
            "process_item",
            "public",
            r#"
            DECLARE
                r public.items%rowtype;
            BEGIN
                RETURN r.id;
            END;
            "#,
            "integer",
        );
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(items)",
            "CreateFunction(process_item)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "items"),
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "process_item"),
        );
    }

    #[test]
    fn function_with_rowtype_ref_to_table_not_in_migration() {
        let func = make_function_with_body(
            "lookup",
            "public",
            r#"
            DECLARE
                r public.external_table%ROWTYPE;
            BEGIN
                RETURN 1;
            END;
            "#,
            "integer",
        );
        let table = simple_table_with_fks("unrelated", vec![]);
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateTable(table),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateFunction(lookup)",
            "CreateTable(unrelated)",
            |op| matches!(op, MigrationOp::CreateFunction(f) if f.name == "lookup"),
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "unrelated"),
        );
    }

    // --- Table-level object ordering ---

    #[test]
    fn table_before_partition() {
        let parent = simple_table_with_fks("events", vec![]);
        let partition = crate::model::Partition {
            name: "events_2024".to_string(),
            schema: "public".to_string(),
            parent_name: "events".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            bound: crate::model::PartitionBound::Range {
                from: vec!["'2024-01-01'".to_string()],
                to: vec!["'2025-01-01'".to_string()],
            },
            indexes: vec![],
            check_constraints: vec![],

            owner: None,
        };
        let ops = vec![
            MigrationOp::CreatePartition(partition),
            MigrationOp::CreateTable(parent),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "CreatePartition",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::CreatePartition(_)),
        );
    }

    #[test]
    fn table_before_add_column() {
        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: make_column("email"),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "AddColumn",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::AddColumn { .. }),
        );
    }

    #[test]
    fn table_before_add_index() {
        let ops = vec![
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "users"),
                index: Index {
                    name: "users_email_idx".to_string(),
                    columns: vec!["email".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: None,
                    is_constraint: false,
                },
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "AddIndex",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::AddIndex { .. }),
        );
    }

    #[test]
    fn table_before_enable_rls() {
        let ops = vec![
            MigrationOp::EnableRls {
                table: QualifiedName::new("public", "users"),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "EnableRls",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::EnableRls { .. }),
        );
    }

    #[test]
    fn enable_rls_before_policy() {
        let ops = vec![
            MigrationOp::CreatePolicy(make_policy("read_all", "public", "users")),
            MigrationOp::EnableRls {
                table: QualifiedName::new("public", "users"),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);

        let table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let rls_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::EnableRls { .. }))
            .unwrap();
        let policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .unwrap();

        assert!(table_pos < rls_pos, "CreateTable before EnableRls");
        assert!(rls_pos < policy_pos, "EnableRls before CreatePolicy");
    }

    #[test]
    fn table_before_trigger() {
        let ops = vec![
            MigrationOp::CreateTrigger(make_trigger("audit_insert", "public", "users", "audit_fn")),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "CreateTrigger",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::CreateTrigger(_)),
        );
    }

    #[test]
    fn function_before_trigger() {
        let ops = vec![
            MigrationOp::CreateTrigger(make_trigger("audit_insert", "public", "users", "audit_fn")),
            MigrationOp::CreateFunction(make_simple_function("audit_fn", "public")),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);

        let table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .expect("CreateTable not found");
        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let trigger_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTrigger(_)))
            .expect("CreateTrigger not found");

        assert!(
            func_pos < trigger_pos,
            "CreateFunction ({func_pos}) before CreateTrigger ({trigger_pos})"
        );
        assert!(
            table_pos < trigger_pos,
            "CreateTable ({table_pos}) before CreateTrigger ({trigger_pos})"
        );
    }

    #[test]
    fn function_before_policy() {
        let ops = vec![
            MigrationOp::CreatePolicy(make_policy("read_own", "public", "users")),
            MigrationOp::CreateFunction(make_simple_function("auth_uid", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateFunction",
            "CreatePolicy",
            |op| matches!(op, MigrationOp::CreateFunction(_)),
            |op| matches!(op, MigrationOp::CreatePolicy(_)),
        );
    }

    #[test]
    fn policy_with_function_reference_in_using_expr() {
        let mut policy = make_policy("entity_owner", "public", "items");
        policy.using_expr = Some("auth.user_owns_entity(entity_id, 'items'::text)".to_string());
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::CreateFunction(make_simple_function("user_owns_entity", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .expect("CreatePolicy not found");

        assert!(
            func_pos < policy_pos,
            "CreateFunction ({func_pos}) before CreatePolicy ({policy_pos})"
        );
    }

    #[test]
    fn policy_with_function_reference_in_check_expr() {
        let mut policy = make_policy("entity_insert", "public", "items");
        policy.using_expr = None;
        policy.check_expr = Some("auth.can_insert('items'::text)".to_string());
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::CreateFunction(make_simple_function("can_insert", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .expect("CreatePolicy not found");

        assert!(
            func_pos < policy_pos,
            "CreateFunction ({func_pos}) before CreatePolicy ({policy_pos})"
        );
    }

    #[test]
    fn trigger_cross_schema_function_dependency() {
        let mut trigger = make_trigger("audit_insert", "public", "users", "log_changes");
        trigger.function_schema = "audit".to_string();
        let ops = vec![
            MigrationOp::CreateTrigger(trigger),
            MigrationOp::CreateFunction(make_simple_function("log_changes", "audit")),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let trigger_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTrigger(_)))
            .expect("CreateTrigger not found");

        assert!(
            func_pos < trigger_pos,
            "CreateFunction ({func_pos}) before CreateTrigger ({trigger_pos})"
        );
    }

    #[test]
    fn view_with_function_reference() {
        let ops = vec![
            MigrationOp::CreateView(make_view(
                "active_users",
                "public",
                "SELECT auth.is_active(id) FROM public.users",
            )),
            MigrationOp::CreateFunction(make_simple_function("is_active", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let view_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateView(_)))
            .expect("CreateView not found");

        assert!(
            func_pos < view_pos,
            "CreateFunction ({func_pos}) before CreateView ({view_pos})"
        );
    }

    #[test]
    fn check_constraint_with_function_reference() {
        let ops = vec![
            MigrationOp::AddCheckConstraint {
                table: QualifiedName::new("public", "items"),
                check_constraint: CheckConstraint {
                    name: "items_valid".to_string(),
                    expression: "auth.validate_item(price, quantity)".to_string(),
                },
            },
            MigrationOp::CreateFunction(make_simple_function("validate_item", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let check_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddCheckConstraint { .. }))
            .expect("AddCheckConstraint not found");

        assert!(
            func_pos < check_pos,
            "CreateFunction ({func_pos}) before AddCheckConstraint ({check_pos})"
        );
    }

    #[test]
    fn index_with_function_expression() {
        let ops = vec![
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "items"),
                index: Index {
                    name: "items_normalized_idx".to_string(),
                    columns: vec!["auth.normalize_name(name)".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: None,
                    is_constraint: false,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("normalize_name", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let index_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddIndex { .. }))
            .expect("AddIndex not found");

        assert!(
            func_pos < index_pos,
            "CreateFunction ({func_pos}) before AddIndex ({index_pos})"
        );
    }

    #[test]
    fn index_with_function_predicate() {
        let ops = vec![
            MigrationOp::AddIndex {
                table: QualifiedName::new("public", "items"),
                index: Index {
                    name: "items_active_idx".to_string(),
                    columns: vec!["id".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: Some("auth.is_active(status)".to_string()),
                    is_constraint: false,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("is_active", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let index_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddIndex { .. }))
            .expect("AddIndex not found");

        assert!(
            func_pos < index_pos,
            "CreateFunction ({func_pos}) before AddIndex ({index_pos})"
        );
    }

    #[test]
    fn column_default_with_function_reference() {
        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "items"),
                column: Column {
                    name: "tracking_id".to_string(),
                    data_type: PgType::Text,
                    nullable: true,
                    default: Some("auth.generate_tracking_id()".to_string()),
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("generate_tracking_id", "auth")),
            MigrationOp::CreateTable(simple_table_with_fks("items", vec![])),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .expect("AddColumn not found");

        assert!(
            func_pos < col_pos,
            "CreateFunction ({func_pos}) before AddColumn ({col_pos})"
        );
    }

    #[test]
    fn alter_policy_with_function_reference() {
        let ops = vec![
            MigrationOp::AlterPolicy {
                table: QualifiedName::new("public", "items"),
                name: "entity_owner".to_string(),
                changes: PolicyChanges {
                    roles: None,
                    using_expr: Some(Some(
                        "auth.user_owns_entity(entity_id, 'items'::text)".to_string(),
                    )),
                    check_expr: None,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("user_owns_entity", "auth")),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let alter_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterPolicy { .. }))
            .expect("AlterPolicy not found");

        assert!(
            func_pos < alter_pos,
            "CreateFunction ({func_pos}) before AlterPolicy ({alter_pos})"
        );
    }

    #[test]
    fn alter_view_with_function_reference() {
        let ops = vec![
            MigrationOp::AlterView {
                name: "public.active_users".to_string(),
                new_view: View {
                    name: "active_users".to_string(),
                    schema: "public".to_string(),
                    query: "SELECT auth.is_active(id) FROM public.users".to_string(),
                    materialized: false,
                    owner: None,
                    grants: Vec::new(),
                    comment: None,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("is_active", "auth")),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let alter_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterView { .. }))
            .expect("AlterView not found");

        assert!(
            func_pos < alter_pos,
            "CreateFunction ({func_pos}) before AlterView ({alter_pos})"
        );
    }

    #[test]
    fn alter_column_default_with_function_reference() {
        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "items"),
                column: "tracking_id".to_string(),
                changes: ColumnChanges {
                    data_type: None,
                    nullable: None,
                    default: Some(Some("auth.generate_tracking_id()".to_string())),
                },
            },
            MigrationOp::CreateFunction(make_simple_function("generate_tracking_id", "auth")),
        ];
        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .expect("CreateFunction not found");
        let alter_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .expect("AlterColumn not found");

        assert!(
            func_pos < alter_pos,
            "CreateFunction ({func_pos}) before AlterColumn ({alter_pos})"
        );
    }

    #[test]
    fn table_before_view() {
        let ops = vec![
            MigrationOp::CreateView(make_view(
                "active_users",
                "public",
                "SELECT * FROM public.users WHERE active",
            )),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "CreateView",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::CreateView(_)),
        );
    }

    #[test]
    fn add_column_before_create_view_referencing_column() {
        // Reproduces #126: functions→add_columns pushes AddColumn later, while
        // CreateFunction→CreateView pulls the view earlier. Without add_columns→views,
        // the view can appear before AddColumn.
        let ops = vec![
            MigrationOp::CreateView(make_view(
                "supplier_users_view",
                "public",
                "SELECT public.some_func(s.is_active) FROM public.suppliers s",
            )),
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "suppliers"),
                column: Column {
                    name: "is_active".to_string(),
                    data_type: PgType::Boolean,
                    nullable: false,
                    default: Some("true".to_string()),
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("some_func", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "CreateView",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::CreateView(_)),
        );
    }

    #[test]
    fn add_column_before_alter_view_referencing_column() {
        let ops = vec![
            MigrationOp::AlterView {
                name: "public.supplier_users_view".to_string(),
                new_view: make_view(
                    "supplier_users_view",
                    "public",
                    "SELECT public.some_func(s.is_active) FROM public.suppliers s",
                ),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "suppliers"),
                column: Column {
                    name: "is_active".to_string(),
                    data_type: PgType::Boolean,
                    nullable: false,
                    default: Some("true".to_string()),
                    comment: None,
                    generated: None,
                },
            },
            MigrationOp::CreateFunction(make_simple_function("some_func", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "AlterView",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::AlterView { .. }),
        );
    }

    #[test]
    fn add_column_before_policy_referencing_column() {
        let mut policy = make_policy("active_only", "public", "suppliers");
        policy.using_expr = Some("is_active = true".to_string());
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "suppliers"),
                column: Column {
                    name: "is_active".to_string(),
                    data_type: PgType::Boolean,
                    nullable: false,
                    default: Some("true".to_string()),
                    comment: None,
                    generated: None,
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "CreatePolicy",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::CreatePolicy(_)),
        );
    }

    #[test]
    fn add_column_before_trigger_referencing_column() {
        let ops = vec![
            MigrationOp::CreateTrigger(make_trigger(
                "check_active",
                "public",
                "suppliers",
                "check_fn",
            )),
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "suppliers"),
                column: Column {
                    name: "is_active".to_string(),
                    data_type: PgType::Boolean,
                    nullable: false,
                    default: Some("true".to_string()),
                    comment: None,
                    generated: None,
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "CreateTrigger",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::CreateTrigger(_)),
        );
    }

    #[test]
    fn add_column_before_add_fk() {
        let ops = vec![
            MigrationOp::AddForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key: make_fk("users"),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "posts"),
                column: Column {
                    name: "user_id".to_string(),
                    data_type: PgType::Integer,
                    nullable: true,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "AddForeignKey",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::AddForeignKey { .. }),
        );
    }

    #[test]
    fn add_column_before_add_check() {
        let ops = vec![
            MigrationOp::AddCheckConstraint {
                table: QualifiedName::new("public", "users"),
                check_constraint: CheckConstraint {
                    name: "email_check".to_string(),
                    expression: "email LIKE '%@%'".to_string(),
                },
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: make_column("email"),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "AddCheckConstraint",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::AddCheckConstraint { .. }),
        );
    }

    // --- DROP ordering ---

    #[test]
    fn drop_fk_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.posts".to_string()),
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key_name: "posts_user_fkey".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropForeignKey",
            "DropTable",
            |op| matches!(op, MigrationOp::DropForeignKey { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn drop_index_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.users".to_string()),
            MigrationOp::DropIndex {
                table: QualifiedName::new("public", "users"),
                index_name: "users_email_idx".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropIndex",
            "DropTable",
            |op| matches!(op, MigrationOp::DropIndex { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn drop_policy_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.users".to_string()),
            MigrationOp::DropPolicy {
                table: QualifiedName::new("public", "users"),
                name: "users_policy".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropPolicy",
            "DropTable",
            |op| matches!(op, MigrationOp::DropPolicy { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn drop_trigger_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.users".to_string()),
            MigrationOp::DropTrigger {
                target_schema: "public".to_string(),
                target_name: "users".to_string(),
                name: "audit_trigger".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropTrigger",
            "DropTable",
            |op| matches!(op, MigrationOp::DropTrigger { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn drop_partition_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.events".to_string()),
            MigrationOp::DropPartition("public.events_2024".to_string()),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropPartition",
            "DropTable",
            |op| matches!(op, MigrationOp::DropPartition(_)),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn partition_bound_change_orders_around_own_index_and_check_changes() {
        let from_partition = crate::model::Partition {
            name: "events_2024".to_string(),
            schema: "public".to_string(),
            parent_name: "events".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            bound: crate::model::PartitionBound::Range {
                from: vec!["'2024-01-01'".to_string()],
                to: vec!["'2024-06-01'".to_string()],
            },
            indexes: vec![],
            check_constraints: vec![],
            owner: None,
        };
        let to_partition = crate::model::Partition {
            bound: crate::model::PartitionBound::Range {
                from: vec!["'2024-01-01'".to_string()],
                to: vec!["'2025-01-01'".to_string()],
            },
            ..from_partition.clone()
        };
        let table = QualifiedName::new("public", "events_2024");
        let ops = vec![
            MigrationOp::AddIndex {
                table: table.clone(),
                index: Index {
                    name: "events_2024_created_idx".to_string(),
                    columns: vec!["created_at".to_string()],
                    unique: false,
                    index_type: IndexType::BTree,
                    predicate: None,
                    is_constraint: false,
                },
            },
            MigrationOp::DropIndex {
                table: table.clone(),
                index_name: "events_2024_stale_idx".to_string(),
            },
            MigrationOp::AddCheckConstraint {
                table: table.clone(),
                check_constraint: CheckConstraint {
                    name: "events_2024_amount_check".to_string(),
                    expression: "amount > 0".to_string(),
                },
            },
            MigrationOp::DropCheckConstraint {
                table: table.clone(),
                constraint_name: "events_2024_stale_check".to_string(),
            },
            MigrationOp::AttachPartition(to_partition),
            MigrationOp::DetachPartition(from_partition),
        ];
        let planned = plan_migration(ops);

        assert_op_position(
            &planned,
            "DropIndex",
            "DetachPartition",
            |op| matches!(op, MigrationOp::DropIndex { .. }),
            |op| matches!(op, MigrationOp::DetachPartition(_)),
        );
        assert_op_position(
            &planned,
            "DropCheckConstraint",
            "DetachPartition",
            |op| matches!(op, MigrationOp::DropCheckConstraint { .. }),
            |op| matches!(op, MigrationOp::DetachPartition(_)),
        );
        assert_op_position(
            &planned,
            "AttachPartition",
            "AddIndex",
            |op| matches!(op, MigrationOp::AttachPartition(_)),
            |op| matches!(op, MigrationOp::AddIndex { .. }),
        );
        assert_op_position(
            &planned,
            "AttachPartition",
            "AddCheckConstraint",
            |op| matches!(op, MigrationOp::AttachPartition(_)),
            |op| matches!(op, MigrationOp::AddCheckConstraint { .. }),
        );
    }

    #[test]
    fn drop_view_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.users".to_string()),
            MigrationOp::DropView {
                name: "public.active_users".to_string(),
                materialized: false,
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropView",
            "DropTable",
            |op| matches!(op, MigrationOp::DropView { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    #[test]
    fn drop_table_before_drop_enum() {
        let ops = vec![
            MigrationOp::DropEnum("public.status".to_string()),
            MigrationOp::DropTable("public.users".to_string()),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropTable",
            "DropEnum",
            |op| matches!(op, MigrationOp::DropTable(_)),
            |op| matches!(op, MigrationOp::DropEnum(_)),
        );
    }

    #[test]
    fn drop_table_before_drop_domain() {
        let ops = vec![
            MigrationOp::DropDomain("public.email".to_string()),
            MigrationOp::DropTable("public.users".to_string()),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropTable",
            "DropDomain",
            |op| matches!(op, MigrationOp::DropTable(_)),
            |op| matches!(op, MigrationOp::DropDomain(_)),
        );
    }

    #[test]
    fn drop_table_before_drop_schema() {
        let ops = vec![
            MigrationOp::DropSchema("api".to_string()),
            MigrationOp::DropTable("api.users".to_string()),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropTable",
            "DropSchema",
            |op| matches!(op, MigrationOp::DropTable(_)),
            |op| matches!(op, MigrationOp::DropSchema(_)),
        );
    }

    // --- ALTER column ordering ---

    #[test]
    fn drop_fk_before_alter_column() {
        let ops = vec![
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "posts"),
                column: "user_id".to_string(),
                changes: ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key_name: "posts_user_fkey".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropForeignKey",
            "AlterColumn",
            |op| matches!(op, MigrationOp::DropForeignKey { .. }),
            |op| matches!(op, MigrationOp::AlterColumn { .. }),
        );
    }

    #[test]
    fn alter_column_before_add_fk() {
        let ops = vec![
            MigrationOp::AddForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key: make_fk("users"),
            },
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "posts"),
                column: "user_id".to_string(),
                changes: ColumnChanges {
                    data_type: Some(PgType::Uuid),
                    nullable: None,
                    default: None,
                },
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AlterColumn",
            "AddForeignKey",
            |op| matches!(op, MigrationOp::AlterColumn { .. }),
            |op| matches!(op, MigrationOp::AddForeignKey { .. }),
        );
    }

    // --- Modification patterns (drop before recreate) ---

    #[test]
    fn drop_function_before_recreate_function() {
        let func = make_simple_function("my_func", "public");
        let ops = vec![
            MigrationOp::CreateFunction(func),
            MigrationOp::DropFunction {
                name: "public.my_func".to_string(),
                args: "".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropFunction",
            "CreateFunction",
            |op| matches!(op, MigrationOp::DropFunction { .. }),
            |op| matches!(op, MigrationOp::CreateFunction(_)),
        );
    }

    #[test]
    fn drop_view_before_create_view() {
        let ops = vec![
            MigrationOp::CreateView(make_view("dashboard", "public", "SELECT 1")),
            MigrationOp::DropView {
                name: "public.dashboard".to_string(),
                materialized: false,
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropView",
            "CreateView",
            |op| matches!(op, MigrationOp::DropView { .. }),
            |op| matches!(op, MigrationOp::CreateView(_)),
        );
    }

    #[test]
    fn domain_recreate_detaches_and_reattaches_dependent_column_around_drop() {
        // A base-type change on "price" recreates the domain (Drop + Create)
        // while "orders.amount" still depends on it. The dependent column
        // must be switched off the domain before DropDomain runs, and only
        // switched back once CreateDomain has landed, so DROP DOMAIN never
        // executes while a column still references it.
        let table = QualifiedName::new("public", "orders");
        let old_domain = Domain {
            data_type: PgType::Numeric {
                precision: Some(10),
                scale: Some(2),
            },
            ..make_domain("price", "public")
        };
        let new_domain = Domain {
            data_type: PgType::Numeric {
                precision: Some(12),
                scale: Some(4),
            },
            ..make_domain("price", "public")
        };

        let ops = vec![
            MigrationOp::ReattachColumnDomain {
                table: table.clone(),
                column: "amount".to_string(),
                domain_type: PgType::UserDefined("public.price".to_string()),
            },
            MigrationOp::CreateDomain(new_domain),
            MigrationOp::DropDomain("public.price".to_string()),
            MigrationOp::DetachColumnDomain {
                table: table.clone(),
                column: "amount".to_string(),
                data_type: old_domain.data_type.clone(),
            },
        ];

        let planned = plan_migration(ops);

        let detach_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DetachColumnDomain { .. }))
            .expect("DetachColumnDomain must appear in plan");
        let drop_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropDomain(_)))
            .expect("DropDomain must appear in plan");
        let create_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateDomain(_)))
            .expect("CreateDomain must appear in plan");
        let reattach_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::ReattachColumnDomain { .. }))
            .expect("ReattachColumnDomain must appear in plan");

        assert!(
            detach_pos < drop_pos,
            "DetachColumnDomain (at {detach_pos}) must precede DropDomain (at {drop_pos}): the column must no longer reference the domain when it is dropped.\nPlan: {planned:#?}"
        );
        assert!(
            drop_pos < create_pos,
            "DropDomain (at {drop_pos}) must precede CreateDomain (at {create_pos}) on a recreate.\nPlan: {planned:#?}"
        );
        assert!(
            create_pos < reattach_pos,
            "CreateDomain (at {create_pos}) must precede ReattachColumnDomain (at {reattach_pos}).\nPlan: {planned:#?}"
        );
    }

    // --- Complex multi-object scenarios ---

    #[test]
    fn full_stack_schema_enum_table_view_trigger_policy() {
        let schema = make_schema("api");
        let my_enum = make_enum("status", "api");
        let func = make_simple_function("auth_check", "api");
        let mut table = simple_table_with_fks("users", vec![]);
        table.schema = "api".to_string();
        let view = make_view("user_view", "api", "SELECT * FROM api.users");
        let trigger = make_trigger("audit", "api", "users", "auth_check");
        let policy = make_policy("read_policy", "api", "users");

        // Input in reverse order
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::CreateTrigger(trigger),
            MigrationOp::CreateView(view),
            MigrationOp::CreateTable(table),
            MigrationOp::CreateFunction(func),
            MigrationOp::CreateEnum(my_enum),
            MigrationOp::CreateSchema(schema),
        ];

        let planned = plan_migration(ops);

        let find_pos = |name: &str, finder: &dyn Fn(&MigrationOp) -> bool| -> usize {
            planned
                .iter()
                .position(finder)
                .unwrap_or_else(|| panic!("{name} not found"))
        };

        let schema_pos = find_pos("schema", &|op| matches!(op, MigrationOp::CreateSchema(_)));
        let enum_pos = find_pos("enum", &|op| matches!(op, MigrationOp::CreateEnum(_)));
        let func_pos = find_pos("function", &|op| {
            matches!(op, MigrationOp::CreateFunction(_))
        });
        let table_pos = find_pos("table", &|op| matches!(op, MigrationOp::CreateTable(_)));
        let view_pos = find_pos("view", &|op| matches!(op, MigrationOp::CreateView(_)));
        let trigger_pos = find_pos("trigger", &|op| matches!(op, MigrationOp::CreateTrigger(_)));
        let policy_pos = find_pos("policy", &|op| matches!(op, MigrationOp::CreatePolicy(_)));

        assert!(schema_pos < enum_pos, "schema before enum");
        assert!(schema_pos < func_pos, "schema before function");
        assert!(schema_pos < table_pos, "schema before table");
        assert!(enum_pos < func_pos, "enum before function");
        assert!(enum_pos < table_pos, "enum before table");
        assert!(func_pos < table_pos, "function before table");
        assert!(table_pos < view_pos, "table before view");
        assert!(table_pos < trigger_pos, "table before trigger");
        assert!(table_pos < policy_pos, "table before policy");
        assert!(func_pos < trigger_pos, "function before trigger");
        assert!(func_pos < policy_pos, "function before policy");
    }

    #[test]
    fn cross_schema_fk_ordering() {
        let mut users = simple_table_with_fks("users", vec![]);
        users.schema = "auth".to_string();

        let mut fk = make_fk("users");
        fk.name = "posts_author_fkey".to_string();
        fk.columns = vec!["author_id".to_string()];
        fk.referenced_schema = "auth".to_string();

        let mut posts = simple_table_with_fks("posts", vec![fk]);
        posts.schema = "api".to_string();

        let ops = vec![
            MigrationOp::CreateTable(posts),
            MigrationOp::CreateTable(users),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable(auth.users)",
            "CreateTable(api.posts)",
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "users"),
            |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "posts"),
        );
    }

    #[test]
    fn view_depends_on_another_view() {
        let base_view = make_view("base", "public", "SELECT 1 AS x");
        let derived_view = make_view("derived", "public", "SELECT x FROM public.base");

        let ops = vec![
            MigrationOp::CreateView(derived_view),
            MigrationOp::CreateView(base_view),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateView(base)",
            "CreateView(derived)",
            |op| matches!(op, MigrationOp::CreateView(v) if v.name == "base"),
            |op| matches!(op, MigrationOp::CreateView(v) if v.name == "derived"),
        );
    }

    #[test]
    fn drop_derived_view_before_drop_base_view() {
        // Names chosen so alphabetical order is WRONG (z_base before a_derived),
        // forcing the planner to use content-aware edges, not accidental sort order.
        // Includes CreateView pairs since DropView doesn't carry query info.
        let ops = vec![
            MigrationOp::DropView {
                name: "public.z_base".to_string(),
                materialized: false,
            },
            MigrationOp::DropView {
                name: "public.a_derived".to_string(),
                materialized: false,
            },
            MigrationOp::CreateView(make_view("z_base", "public", "SELECT 1 AS x")),
            MigrationOp::CreateView(make_view(
                "a_derived",
                "public",
                "SELECT x FROM public.z_base",
            )),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropView(a_derived)",
            "DropView(z_base)",
            |op| matches!(op, MigrationOp::DropView { name, .. } if name == "public.a_derived"),
            |op| matches!(op, MigrationOp::DropView { name, .. } if name == "public.z_base"),
        );
    }

    #[test]
    fn drop_transitive_view_chain() {
        // Names chosen so alphabetical order is WRONG (z_ first),
        // forcing the planner to use content-aware edges.
        // Includes CreateView pairs since DropView doesn't carry query info.
        let ops = vec![
            MigrationOp::DropView {
                name: "public.z_base".to_string(),
                materialized: false,
            },
            MigrationOp::DropView {
                name: "public.m_middle".to_string(),
                materialized: false,
            },
            MigrationOp::DropView {
                name: "public.a_leaf".to_string(),
                materialized: false,
            },
            MigrationOp::CreateView(make_view("z_base", "public", "SELECT 1 AS x")),
            MigrationOp::CreateView(make_view(
                "m_middle",
                "public",
                "SELECT x FROM public.z_base",
            )),
            MigrationOp::CreateView(make_view(
                "a_leaf",
                "public",
                "SELECT x FROM public.m_middle",
            )),
        ];
        let planned = plan_migration(ops);

        let leaf_pos = planned
            .iter()
            .position(
                |op| matches!(op, MigrationOp::DropView { name, .. } if name == "public.a_leaf"),
            )
            .expect("DropView(a_leaf) not found");
        let middle_pos = planned
            .iter()
            .position(
                |op| matches!(op, MigrationOp::DropView { name, .. } if name == "public.m_middle"),
            )
            .expect("DropView(m_middle) not found");
        let base_pos = planned
            .iter()
            .position(
                |op| matches!(op, MigrationOp::DropView { name, .. } if name == "public.z_base"),
            )
            .expect("DropView(z_base) not found");

        assert!(
            leaf_pos < middle_pos,
            "DropView(a_leaf) at {leaf_pos} must come before DropView(m_middle) at {middle_pos}"
        );
        assert!(
            middle_pos < base_pos,
            "DropView(m_middle) at {middle_pos} must come before DropView(z_base) at {base_pos}"
        );
    }

    #[test]
    fn alter_column_sandwich_drop_fk_alter_add_fk() {
        let ops = vec![
            MigrationOp::AddForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key: make_fk("users"),
            },
            MigrationOp::AlterColumn {
                table: QualifiedName::new("public", "posts"),
                column: "user_id".to_string(),
                changes: ColumnChanges {
                    data_type: Some(PgType::BigInt),
                    nullable: None,
                    default: None,
                },
            },
            MigrationOp::DropForeignKey {
                table: QualifiedName::new("public", "posts"),
                foreign_key_name: "fk_users".to_string(),
            },
        ];
        let planned = plan_migration(ops);

        let drop_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropForeignKey { .. }))
            .unwrap();
        let alter_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterColumn { .. }))
            .unwrap();
        let add_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddForeignKey { .. }))
            .unwrap();

        assert!(drop_fk_pos < alter_pos, "DropFK before AlterColumn");
        assert!(alter_pos < add_fk_pos, "AlterColumn before AddFK");
    }

    // --- Extension → domain (missing from original harness) ---

    #[test]
    fn extension_before_domain() {
        let ops = vec![
            MigrationOp::CreateDomain(make_domain("email", "public")),
            MigrationOp::CreateExtension(make_extension("citext")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateExtension",
            "CreateDomain",
            |op| matches!(op, MigrationOp::CreateExtension(_)),
            |op| matches!(op, MigrationOp::CreateDomain(_)),
        );
    }

    // --- BackfillHint / SetColumnNotNull ordering ---

    #[test]
    fn add_column_before_backfill_hint() {
        let ops = vec![
            MigrationOp::BackfillHint {
                table: QualifiedName::new("public", "users"),
                column: "status".to_string(),
                hint: "UPDATE users SET status = 'active'".to_string(),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: make_column("status"),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "BackfillHint",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::BackfillHint { .. }),
        );
    }

    #[test]
    fn backfill_hint_before_set_column_not_null() {
        let ops = vec![
            MigrationOp::SetColumnNotNull {
                table: QualifiedName::new("public", "users"),
                column: "status".to_string(),
            },
            MigrationOp::BackfillHint {
                table: QualifiedName::new("public", "users"),
                column: "status".to_string(),
                hint: "UPDATE users SET status = 'active'".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "BackfillHint",
            "SetColumnNotNull",
            |op| matches!(op, MigrationOp::BackfillHint { .. }),
            |op| matches!(op, MigrationOp::SetColumnNotNull { .. }),
        );
    }

    #[test]
    fn add_column_before_set_column_not_null() {
        let ops = vec![
            MigrationOp::SetColumnNotNull {
                table: QualifiedName::new("public", "users"),
                column: "status".to_string(),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "users"),
                column: make_column("status"),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "AddColumn",
            "SetColumnNotNull",
            |op| matches!(op, MigrationOp::AddColumn { .. }),
            |op| matches!(op, MigrationOp::SetColumnNotNull { .. }),
        );
    }

    // --- AlterOwner depends on object existing ---

    #[test]
    fn alter_owner_table_after_create_table() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Table,
                schema: "public".to_string(),
                name: "users".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateTable",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateTable(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_view_after_create_view() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::View,
                schema: "public".to_string(),
                name: "dashboard".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateView(make_view("dashboard", "public", "SELECT 1")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateView",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateView(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_sequence_after_create_sequence() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Sequence,
                schema: "public".to_string(),
                name: "counter_seq".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateSequence(make_sequence("counter_seq", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateSequence",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateSequence(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_enum_after_create_enum() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Type,
                schema: "public".to_string(),
                name: "status".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateEnum(make_enum("status", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateEnum",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateEnum(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_domain_after_create_domain() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Domain,
                schema: "public".to_string(),
                name: "email".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateDomain(make_domain("email", "public")),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateDomain",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateDomain(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_partition_after_create_partition() {
        let partition = crate::model::Partition {
            name: "orders_2024".to_string(),
            schema: "public".to_string(),
            parent_name: "orders".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            bound: crate::model::PartitionBound::Default,
            indexes: vec![],
            check_constraints: vec![],

            owner: None,
        };
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::Partition,
                schema: "public".to_string(),
                name: "orders_2024".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreatePartition(partition),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreatePartition",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreatePartition(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    #[test]
    fn alter_owner_materialized_view_after_create_view() {
        let ops = vec![
            MigrationOp::AlterOwner {
                object_kind: OwnerObjectKind::MaterializedView,
                schema: "public".to_string(),
                name: "summary".to_string(),
                args: None,
                new_owner: "app_admin".to_string(),
            },
            MigrationOp::CreateView(View {
                materialized: true,
                ..make_view("summary", "public", "SELECT 1")
            }),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "CreateView",
            "AlterOwner",
            |op| matches!(op, MigrationOp::CreateView(_)),
            |op| matches!(op, MigrationOp::AlterOwner { .. }),
        );
    }

    // --- DropIndex/DropCheckConstraint → DropColumn ---

    #[test]
    fn drop_index_before_drop_column() {
        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "email".to_string(),
            },
            MigrationOp::DropIndex {
                table: QualifiedName::new("public", "users"),
                index_name: "users_email_idx".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropIndex",
            "DropColumn",
            |op| matches!(op, MigrationOp::DropIndex { .. }),
            |op| matches!(op, MigrationOp::DropColumn { .. }),
        );
    }

    #[test]
    fn drop_check_before_drop_column() {
        let ops = vec![
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "users"),
                column: "email".to_string(),
            },
            MigrationOp::DropCheckConstraint {
                table: QualifiedName::new("public", "users"),
                constraint_name: "email_check".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropCheckConstraint",
            "DropColumn",
            |op| matches!(op, MigrationOp::DropCheckConstraint { .. }),
            |op| matches!(op, MigrationOp::DropColumn { .. }),
        );
    }

    #[test]
    fn drop_check_before_drop_table() {
        let ops = vec![
            MigrationOp::DropTable("public.users".to_string()),
            MigrationOp::DropCheckConstraint {
                table: QualifiedName::new("public", "users"),
                constraint_name: "email_check".to_string(),
            },
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropCheckConstraint",
            "DropTable",
            |op| matches!(op, MigrationOp::DropCheckConstraint { .. }),
            |op| matches!(op, MigrationOp::DropTable(_)),
        );
    }

    // --- Final creates-before-drops invariant ---

    #[test]
    fn creates_before_final_drops() {
        let ops = vec![
            MigrationOp::DropTable("public.old_table".to_string()),
            MigrationOp::CreateTable(simple_table_with_fks("new_table", vec![])),
            MigrationOp::DropEnum("public.old_status".to_string()),
            MigrationOp::CreateEnum(make_enum("new_status", "public")),
        ];
        let planned = plan_migration(ops);

        let last_create = planned
            .iter()
            .rposition(|op| matches!(op, MigrationOp::CreateTable(_) | MigrationOp::CreateEnum(_)))
            .unwrap();
        let first_drop = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTable(_) | MigrationOp::DropEnum(_)))
            .unwrap();

        assert!(
            last_create < first_drop,
            "all creates ({last_create}) must come before final drops ({first_drop})"
        );
    }

    #[test]
    fn drop_function_excluded_from_final_drops() {
        // DropFunction is a drop-before-recreate, not a "final drop" like DropTable/DropEnum.
        // It should NOT be pushed to the end of the plan.
        let ops = vec![
            MigrationOp::DropTable("public.old_table".to_string()),
            MigrationOp::DropFunction {
                name: "public.old_fn".to_string(),
                args: "".to_string(),
            },
            MigrationOp::CreateFunction(make_simple_function("old_fn", "public")),
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_op_position(
            &planned,
            "DropFunction",
            "CreateFunction",
            |op| matches!(op, MigrationOp::DropFunction { .. }),
            |op| matches!(op, MigrationOp::CreateFunction(_)),
        );

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let drop_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::DropTable(_)))
            .unwrap();
        assert!(
            create_table_pos < drop_table_pos,
            "CreateTable ({create_table_pos}) should come before DropTable ({drop_table_pos})"
        );
    }

    #[test]
    fn create_policy_using_expr_references_table() {
        let mut policy = make_policy("enterprise_access", "public", "suppliers");
        policy.using_expr = Some(
            "(EXISTS (SELECT 1 FROM enterprise_suppliers es WHERE es.supplier_id = suppliers.id))"
                .to_string(),
        );
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::CreateTable(simple_table_with_fks("suppliers", vec![])),
            MigrationOp::CreateTable(simple_table_with_fks("enterprise_suppliers", vec![])),
        ];
        let planned = plan_migration(ops);

        let create_enterprise_pos = planned
            .iter()
            .position(
                |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "enterprise_suppliers"),
            )
            .expect("CreateTable(enterprise_suppliers) not found");
        let policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .expect("CreatePolicy not found");

        assert!(
            create_enterprise_pos < policy_pos,
            "CreateTable(enterprise_suppliers) at {create_enterprise_pos} must come before CreatePolicy at {policy_pos}"
        );
    }

    #[test]
    fn create_policy_check_expr_references_table() {
        let mut policy = make_policy("insert_check", "public", "suppliers");
        policy.using_expr = None;
        policy.check_expr = Some(
            "(EXISTS (SELECT 1 FROM enterprise_suppliers es WHERE es.supplier_id = suppliers.id))"
                .to_string(),
        );
        let ops = vec![
            MigrationOp::CreatePolicy(policy),
            MigrationOp::CreateTable(simple_table_with_fks("suppliers", vec![])),
            MigrationOp::CreateTable(simple_table_with_fks("enterprise_suppliers", vec![])),
        ];
        let planned = plan_migration(ops);

        let create_enterprise_pos = planned
            .iter()
            .position(
                |op| matches!(op, MigrationOp::CreateTable(t) if t.name == "enterprise_suppliers"),
            )
            .expect("CreateTable(enterprise_suppliers) not found");
        let policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreatePolicy(_)))
            .expect("CreatePolicy not found");

        assert!(
            create_enterprise_pos < policy_pos,
            "CreateTable(enterprise_suppliers) at {create_enterprise_pos} must come before CreatePolicy at {policy_pos}"
        );
    }

    #[test]
    fn alter_policy_using_expr_references_table() {
        let ops = vec![
            MigrationOp::AlterPolicy {
                table: QualifiedName::new("public", "suppliers"),
                name: "enterprise_access".to_string(),
                changes: PolicyChanges {
                    roles: None,
                    using_expr: Some(Some(
                        "(EXISTS (SELECT 1 FROM enterprise_suppliers es WHERE es.supplier_id = suppliers.id))"
                            .to_string(),
                    )),
                    check_expr: None,
                },
            },
            MigrationOp::CreateTable(simple_table_with_fks("enterprise_suppliers", vec![])),
        ];
        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .expect("CreateTable not found");
        let alter_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterPolicy { .. }))
            .expect("AlterPolicy not found");

        assert!(
            create_table_pos < alter_policy_pos,
            "CreateTable(enterprise_suppliers) at {create_table_pos} must come before AlterPolicy at {alter_policy_pos}"
        );
    }

    #[test]
    fn alter_policy_check_expr_references_table() {
        let ops = vec![
            MigrationOp::AlterPolicy {
                table: QualifiedName::new("public", "suppliers"),
                name: "enterprise_insert".to_string(),
                changes: PolicyChanges {
                    roles: None,
                    using_expr: None,
                    check_expr: Some(Some(
                        "(EXISTS (SELECT 1 FROM enterprise_suppliers es WHERE es.supplier_id = suppliers.id))"
                            .to_string(),
                    )),
                },
            },
            MigrationOp::CreateTable(simple_table_with_fks("enterprise_suppliers", vec![])),
        ];
        let planned = plan_migration(ops);

        let create_table_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(_)))
            .expect("CreateTable not found");
        let alter_policy_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AlterPolicy { .. }))
            .expect("AlterPolicy not found");

        assert!(
            create_table_pos < alter_policy_pos,
            "CreateTable(enterprise_suppliers) at {create_table_pos} must come before AlterPolicy at {alter_policy_pos}"
        );
    }

    // gh#327: AddColumn must come before any cross-table AlterPolicy whose
    // USING/CHECK references the new column. The four child tables bracketing
    // the AddColumn force the alphabetical-emission shape from the real bug
    // (sagri/mrv gh#5053), where AlterPolicy nodes get inserted before the
    // AddColumn and would otherwise surface first under toposort.
    #[test]
    fn add_column_before_alter_policy_referencing_new_column_on_other_table() {
        let make_cross_table_policy = |table: &str| {
            MigrationOp::AlterPolicy {
            table: QualifiedName::new("public", table),
            name: format!("{table}_owner_select"),
            changes: PolicyChanges {
                roles: None,
                using_expr: Some(Some(
                    "(EXISTS (SELECT 1 FROM public.parent p WHERE p.id = parent_id AND p.new_col IS NOT NULL))"
                        .to_string(),
                )),
                check_expr: None,
            },
        }
        };
        let ops = vec![
            make_cross_table_policy("child_a"),
            make_cross_table_policy("child_b"),
            MigrationOp::DropColumn {
                table: QualifiedName::new("public", "parent"),
                column: "old_col".to_string(),
            },
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "parent"),
                column: Column {
                    name: "new_col".to_string(),
                    data_type: PgType::Uuid,
                    nullable: false,
                    default: None,
                    comment: None,
                    generated: None,
                },
            },
            make_cross_table_policy("child_c"),
            make_cross_table_policy("child_d"),
        ];
        let planned = plan_migration(ops);

        let add_column_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .expect("AddColumn not found");
        let alter_policy_positions: Vec<usize> = planned
            .iter()
            .enumerate()
            .filter_map(|(i, op)| matches!(op, MigrationOp::AlterPolicy { .. }).then_some(i))
            .collect();

        assert_eq!(
            alter_policy_positions.len(),
            4,
            "expected 4 AlterPolicy ops"
        );
        assert!(
            alter_policy_positions.iter().all(|&p| add_column_pos < p),
            "AddColumn(parent.new_col) at {add_column_pos} must come before every cross-table AlterPolicy; AlterPolicy positions: {alter_policy_positions:?}"
        );
    }

    #[test]
    fn mutual_inline_foreign_keys_split_into_add_foreign_key_ops() {
        let staff = simple_table_with_fks("staff", vec![make_fk("store")]);
        let store = simple_table_with_fks("store", vec![make_fk("staff")]);

        let ops = vec![
            MigrationOp::CreateTable(staff),
            MigrationOp::CreateTable(store),
        ];

        let planned = plan_migration(ops);

        let create_tables: Vec<&str> = planned
            .iter()
            .filter_map(|op| match op {
                MigrationOp::CreateTable(t) => Some(t.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(create_tables.len(), 2);
        for op in &planned {
            if let MigrationOp::CreateTable(t) = op {
                assert!(
                    t.foreign_keys.is_empty(),
                    "{} should have its cyclic FK extracted into a separate AddForeignKey op, got {:?}",
                    t.name,
                    t.foreign_keys
                );
            }
        }

        let add_fks: Vec<&str> = planned
            .iter()
            .filter_map(|op| match op {
                MigrationOp::AddForeignKey { foreign_key, .. } => Some(foreign_key.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            add_fks.len(),
            2,
            "expected two AddForeignKey ops for the mutual pair, got {add_fks:?}"
        );

        let last_create_pos = planned
            .iter()
            .rposition(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let first_add_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddForeignKey { .. }))
            .unwrap();
        assert!(
            last_create_pos < first_add_fk_pos,
            "all CreateTable ops must precede AddForeignKey ops — last CreateTable at {last_create_pos}, first AddForeignKey at {first_add_fk_pos}"
        );
    }

    #[test]
    fn returns_setof_table_skips_transitive_fk_closure() {
        let address = simple_table_with_fks("address", vec![]);
        let customer =
            simple_table_with_fks("customer", vec![make_fk("address"), make_fk("store")]);
        let store = simple_table_with_fks("store", vec![make_fk("address")]);

        let rewards = Function {
            name: "rewards_report".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF public.customer".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateFunction(rewards),
            MigrationOp::CreateTable(address),
            MigrationOp::CreateTable(customer),
            MigrationOp::CreateTable(store),
        ];

        let planned = plan_migration(ops);

        let pos = |name: &str| -> usize {
            planned
                .iter()
                .position(|op| match op {
                    MigrationOp::CreateTable(t) => t.name == name,
                    MigrationOp::CreateFunction(f) => f.name == name,
                    _ => false,
                })
                .unwrap_or_else(|| panic!("{name} not found in plan: {planned:?}"))
        };

        assert!(pos("address") < pos("customer"));
        assert!(pos("store") < pos("customer"));
        assert!(pos("customer") < pos("rewards_report"));
    }

    #[test]
    fn three_table_foreign_key_ring_split_into_add_foreign_key_ops() {
        // A → B → C → A: tarjan_scc collapses the whole ring into one SCC, and every
        // FK between ring members must be extracted. Locks in the n-ary (not just
        // mutual 2-cycle) behavior of split_cyclic_foreign_keys.
        let a = simple_table_with_fks("a", vec![make_fk("b")]);
        let b = simple_table_with_fks("b", vec![make_fk("c")]);
        let c = simple_table_with_fks("c", vec![make_fk("a")]);

        let ops = vec![
            MigrationOp::CreateTable(a),
            MigrationOp::CreateTable(b),
            MigrationOp::CreateTable(c),
        ];

        let planned = plan_migration(ops);

        let creates: Vec<&str> = planned
            .iter()
            .filter_map(|op| match op {
                MigrationOp::CreateTable(t) => Some(t.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(creates.len(), 3);
        for op in &planned {
            if let MigrationOp::CreateTable(t) = op {
                assert!(
                    t.foreign_keys.is_empty(),
                    "{} should have its cyclic FK extracted; got {:?}",
                    t.name,
                    t.foreign_keys
                );
            }
        }

        let mut add_fk_targets: Vec<&str> = planned
            .iter()
            .filter_map(|op| match op {
                MigrationOp::AddForeignKey { foreign_key, .. } => {
                    Some(foreign_key.referenced_table.as_str())
                }
                _ => None,
            })
            .collect();
        add_fk_targets.sort();
        assert_eq!(
            add_fk_targets,
            vec!["a", "b", "c"],
            "each ring edge must be extracted exactly once"
        );

        let last_create_pos = planned
            .iter()
            .rposition(|op| matches!(op, MigrationOp::CreateTable(_)))
            .unwrap();
        let first_add_fk_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddForeignKey { .. }))
            .unwrap();
        assert!(
            last_create_pos < first_add_fk_pos,
            "every CreateTable must precede every AddForeignKey (last CreateTable at {last_create_pos}, first AddForeignKey at {first_add_fk_pos})"
        );
    }

    #[test]
    fn setof_function_and_sql_body_function_do_not_cycle_through_fk_graph() {
        // Pagila-minimal repro: `rewards_report` (plpgsql, SETOF customer) pinned
        // after customer; `film_in_stock` (sql, body refs inventory) pinned after
        // inventory. Before the tier-blanket suppression, the planner would add
        // tier edges `rewards_report → inventory` and `film_in_stock → customer`,
        // closing the cycle:
        //   rewards_report → inventory → film_in_stock → customer → rewards_report.
        let address = simple_table_with_fks("address", vec![]);
        let customer = simple_table_with_fks("customer", vec![make_fk("address")]);
        let inventory = simple_table_with_fks("inventory", vec![]);

        let rewards = Function {
            name: "rewards_report".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF public.customer".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        let film_in_stock = Function {
            name: "film_in_stock".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT inventory_id FROM inventory WHERE film_id = $1".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::CreateFunction(rewards),
            MigrationOp::CreateFunction(film_in_stock),
            MigrationOp::CreateTable(address),
            MigrationOp::CreateTable(customer),
            MigrationOp::CreateTable(inventory),
        ];

        let planned = plan_migration(ops);

        let pos = |name: &str| -> usize {
            planned
                .iter()
                .position(|op| match op {
                    MigrationOp::CreateTable(t) => t.name == name,
                    MigrationOp::CreateFunction(f) => f.name == name,
                    _ => false,
                })
                .unwrap_or_else(|| panic!("{name} not found: {planned:?}"))
        };

        // plan_migration panics on cycle detection; if this test stops panicking
        // but the assertions regress, the three-way cycle from pagila is back.
        assert!(pos("address") < pos("customer"));
        assert!(pos("customer") < pos("rewards_report"));
        assert!(
            pos("address") < pos("rewards_report"),
            "rewards_report transitively depends on address via customer.FK"
        );
        assert!(pos("inventory") < pos("film_in_stock"));
    }

    #[test]
    fn inline_check_constraint_function_ref_edges_func_before_table() {
        // When a function has a concrete table dep (tier blanket dropped), the
        // *only* thing ordering it ahead of an unrelated table that references it
        // inline in a CHECK is the CreateTable content-aware walk of
        // `check_constraints`. Ensure that walk actually runs.
        let items = simple_table_with_fks("items", vec![]);

        let validate = Function {
            name: "validate_amount".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF public.items".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let widgets = Table {
            check_constraints: vec![CheckConstraint {
                name: "widgets_check".to_string(),
                expression: "validate_amount(1) IS NOT NULL".to_string(),
            }],
            ..simple_table_with_fks("widgets", vec![])
        };

        let ops = vec![
            MigrationOp::CreateTable(widgets),
            MigrationOp::CreateFunction(validate),
            MigrationOp::CreateTable(items),
        ];

        let planned = plan_migration(ops);

        let pos = |name: &str| -> usize {
            planned
                .iter()
                .position(|op| match op {
                    MigrationOp::CreateTable(t) => t.name == name,
                    MigrationOp::CreateFunction(f) => f.name == name,
                    _ => false,
                })
                .unwrap_or_else(|| panic!("{name} not found: {planned:?}"))
        };

        assert!(pos("items") < pos("validate_amount"));
        assert!(pos("validate_amount") < pos("widgets"));
    }

    #[test]
    fn add_check_constraint_with_setof_function_ordered_after_function() {
        // Parallel to the inline-CHECK test above but for separate
        // `AddCheckConstraint` ops. The function has a SETOF table dep, so its tier
        // blanket is suppressed; the `AddCheckConstraint` content-aware walk of the
        // expression is the only thing ordering it.
        let items = simple_table_with_fks("items", vec![]);
        let widgets = simple_table_with_fks("widgets", vec![]);

        let validate = Function {
            name: "validate_amount".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF public.items".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::AddCheckConstraint {
                table: QualifiedName::new("public", "widgets"),
                check_constraint: CheckConstraint {
                    name: "widgets_amount_check".to_string(),
                    expression: "validate_amount(1) IS NOT NULL".to_string(),
                },
            },
            MigrationOp::CreateTable(widgets),
            MigrationOp::CreateFunction(validate),
            MigrationOp::CreateTable(items),
        ];

        let planned = plan_migration(ops);

        let pos_items = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "items"))
            .unwrap();
        let pos_func = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();
        let pos_check = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddCheckConstraint { .. }))
            .unwrap();

        // items → func is the SETOF-induced content-aware edge. It is the precondition
        // that makes `concrete_dep_in_migration` true and triggers tier-blanket
        // suppression; asserting it ensures this test actually exercises the
        // suppression path rather than passing trivially on blanket ordering.
        assert!(
            pos_items < pos_func,
            "CreateTable(items) must precede CreateFunction via the SETOF content-aware edge (items at {pos_items}, func at {pos_func})"
        );
        assert!(
            pos_func < pos_check,
            "CreateFunction must precede AddCheckConstraint that references it (func at {pos_func}, check at {pos_check})"
        );
    }

    #[test]
    fn add_exclusion_constraint_with_setof_function_ordered_after_function() {
        // Mirror of add_check_constraint_with_setof_function_ordered_after_function
        // for exclusion constraints. The function has a SETOF table dep, so the
        // function→table tier blanket is suppressed. The AddExclusionConstraint
        // content-aware walk of element expressions and the WHERE clause is the
        // only thing ordering the function ahead of the constraint.
        let items = simple_table_with_fks("items", vec![]);
        let widgets = simple_table_with_fks("widgets", vec![]);

        let validate = Function {
            name: "validate_amount".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "SETOF public.items".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN; END;".to_string(),
            volatility: Volatility::Stable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let ops = vec![
            MigrationOp::AddExclusionConstraint {
                table: QualifiedName::new("public", "widgets"),
                exclusion_constraint: ExclusionConstraint {
                    name: "widgets_no_overlap".to_string(),
                    index_method: "gist".to_string(),
                    // Function reference in both the element expression and the
                    // WHERE clause exercises the element-walk and where_clause
                    // branches in the new content-aware arm.
                    elements: vec![ExclusionElement {
                        column_or_expression: "validate_amount(1)".to_string(),
                        operator: "=".to_string(),
                    }],
                    where_clause: Some("validate_amount(1) IS NOT NULL".to_string()),
                    deferrable: false,
                    initially_deferred: false,
                },
            },
            MigrationOp::CreateTable(widgets),
            MigrationOp::CreateFunction(validate),
            MigrationOp::CreateTable(items),
        ];

        let planned = plan_migration(ops);

        let pos_items = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateTable(t) if t.name == "items"))
            .unwrap();
        let pos_func = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();
        let pos_exclusion = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddExclusionConstraint { .. }))
            .unwrap();

        assert!(
            pos_items < pos_func,
            "CreateTable(items) must precede CreateFunction via the SETOF content-aware edge (items at {pos_items}, func at {pos_func})"
        );
        assert!(
            pos_func < pos_exclusion,
            "CreateFunction must precede AddExclusionConstraint that references it (func at {pos_func}, exclusion at {pos_exclusion})"
        );
    }

    #[test]
    fn add_column_with_generated_expression_ordered_after_function() {
        // Symmetric with the CreateTable arm: a column added later whose GENERATED
        // expression references a function must be ordered after that function.
        //
        // Two edges keep this invariant today: the `functions → add_columns` tier
        // blanket (unconditional, line ~317) and the content-aware walk of
        // `column.generated` added alongside the existing `column.default` walk.
        // The blanket alone would be enough for this ordering; the specific walk
        // exists for symmetry with `CreateTable.column.generated` so future
        // suppressions of the blanket won't silently regress.
        let f = make_simple_function("compute_derived", "public");
        let column = Column {
            name: "derived".to_string(),
            data_type: PgType::Integer,
            nullable: true,
            default: None,
            comment: None,
            generated: Some("compute_derived()".to_string()),
        };

        let ops = vec![
            MigrationOp::AddColumn {
                table: QualifiedName::new("public", "widgets"),
                column,
            },
            MigrationOp::CreateFunction(f),
        ];

        let planned = plan_migration(ops);

        let func_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::CreateFunction(_)))
            .unwrap();
        let col_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::AddColumn { .. }))
            .unwrap();

        assert!(
            func_pos < col_pos,
            "CreateFunction must precede AddColumn whose GENERATED expression references it. func at {func_pos}, col at {col_pos}"
        );
    }

    /// Asserts every `SetComment` op survives the planner with no duplicate-key panic.
    fn assert_comments_all_distinct(ops: Vec<MigrationOp>) {
        assert!(
            ops.iter()
                .all(|op| matches!(op, MigrationOp::SetComment { .. })),
            "assert_comments_all_distinct requires every op to be SetComment"
        );
        let expected = ops.len();
        let planned = plan_migration(ops);
        let got = planned
            .iter()
            .filter(|op| matches!(op, MigrationOp::SetComment { .. }))
            .count();
        assert_eq!(
            got, expected,
            "expected {expected} SetComment ops to survive the planner, got {got}"
        );
    }

    fn column_comment(schema: &str, table: &str, column: &str) -> MigrationOp {
        MigrationOp::SetComment {
            object_type: crate::diff::CommentObjectType::Column,
            schema: schema.to_string(),
            name: table.to_string(),
            arguments: None,
            column: Some(column.to_string()),
            target: None,
            on_domain: false,
            comment: Some("@omit create,update".to_string()),
        }
    }

    #[test]
    fn multiple_column_comments_on_same_table_do_not_collide() {
        // gh#249: OpKey for SetComment was keyed by (schema, name), so multiple
        // COMMENT ON COLUMN statements against the same table collided.
        assert_comments_all_distinct(vec![
            column_comment("mrv", "foo", "status"),
            column_comment("mrv", "foo", "created_at"),
            column_comment("mrv", "foo", "updated_at"),
        ]);
    }

    #[test]
    fn table_and_column_comments_on_same_name_do_not_collide() {
        assert_comments_all_distinct(vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Table,
                schema: "public".to_string(),
                name: "widgets".to_string(),
                arguments: None,
                column: None,
                target: None,
                on_domain: false,
                comment: Some("widget table".to_string()),
            },
            column_comment("public", "widgets", "id"),
        ]);
    }

    #[test]
    fn function_overload_comments_do_not_collide() {
        let overload = |args: &str, body: &str| MigrationOp::SetComment {
            object_type: crate::diff::CommentObjectType::Function,
            schema: "public".to_string(),
            name: "calc".to_string(),
            arguments: Some(args.to_string()),
            column: None,
            target: None,
            on_domain: false,
            comment: Some(body.to_string()),
        };
        assert_comments_all_distinct(vec![
            overload("integer", "int overload"),
            overload("text", "text overload"),
        ]);
    }

    #[test]
    fn same_trigger_name_on_different_tables_do_not_collide() {
        // Two triggers named `audit` on different target tables differ only by
        // the `target` field. Without it they'd collide on (schema, name).
        let trigger_comment = |target: &str| MigrationOp::SetComment {
            object_type: crate::diff::CommentObjectType::Trigger,
            schema: "public".to_string(),
            name: "audit".to_string(),
            arguments: None,
            column: None,
            target: Some(target.to_string()),
            on_domain: false,
            comment: Some(format!("audit trigger on {target}")),
        };
        assert_comments_all_distinct(vec![trigger_comment("users"), trigger_comment("orders")]);
    }

    /// Asserts the creator op precedes the SetComment op in `planned`.
    ///
    /// Precondition: `planned` contains exactly one SetComment. The helper
    /// reads the first SetComment's index; if callers pass a plan with more
    /// than one SetComment (e.g. comments for unrelated objects), the helper
    /// does not disambiguate and the assertion may pass spuriously — add a
    /// predicate-matching variant if that case arises.
    fn assert_creator_precedes_comment(
        planned: &[MigrationOp],
        creator: impl Fn(&MigrationOp) -> bool,
        creator_label: &str,
    ) {
        let creator_pos = planned
            .iter()
            .position(&creator)
            .unwrap_or_else(|| panic!("{creator_label} not found in plan"));
        let comment_count = planned
            .iter()
            .filter(|op| matches!(op, MigrationOp::SetComment { .. }))
            .count();
        assert_eq!(
            comment_count, 1,
            "precondition: exactly one SetComment per call, got {comment_count}"
        );
        let comment_pos = planned
            .iter()
            .position(|op| matches!(op, MigrationOp::SetComment { .. }))
            .expect("SetComment not found in plan");
        assert!(
            creator_pos < comment_pos,
            "{creator_label} must come before SetComment. {creator_label} at {creator_pos}, SetComment at {comment_pos}"
        );
    }

    #[test]
    fn schema_comment_ordered_after_create_schema() {
        // Root cause of sagri-tokyo/mrv#3947: COMMENT ON SCHEMA "mrv" IS '…';
        // planned before CREATE SCHEMA "mrv", so apply hit `schema "mrv" does not exist`.
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Schema,
                schema: String::new(),
                name: "mrv".to_string(),
                arguments: None,
                column: None,
                target: None,
                on_domain: false,
                comment: Some("managed reporting & verification".to_string()),
            },
            MigrationOp::CreateSchema(make_schema("mrv")),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateSchema(s) if s.name == "mrv"),
            "CreateSchema(mrv)",
        );
    }

    #[test]
    fn function_comment_ordered_after_create_function_overload_aware() {
        // The SetComment edge must match the concrete signature, not just the
        // qualified function name — otherwise two overloads collide on OpKey.
        let function = make_function_with_body(
            "vcs_project_create",
            "mrv",
            "BEGIN RETURN gen_random_uuid(); END;",
            "uuid",
        );
        let args_string = function.args_string();
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Function,
                schema: "mrv".to_string(),
                name: "vcs_project_create".to_string(),
                arguments: Some(args_string.clone()),
                column: None,
                target: None,
                on_domain: false,
                comment: Some("@deprecated".to_string()),
            },
            MigrationOp::CreateSchema(make_schema("mrv")),
            MigrationOp::CreateFunction(function),
        ];
        let planned = plan_migration(ops);
        let expected_args = args_string;
        assert_creator_precedes_comment(
            &planned,
            move |op| {
                matches!(
                    op,
                    MigrationOp::CreateFunction(f)
                        if f.schema == "mrv"
                            && f.name == "vcs_project_create"
                            && f.args_string() == expected_args
                )
            },
            "CreateFunction(mrv.vcs_project_create)",
        );
    }

    #[test]
    fn table_comment_ordered_after_create_table() {
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Table,
                schema: "public".to_string(),
                name: "widgets".to_string(),
                arguments: None,
                column: None,
                target: None,
                on_domain: false,
                comment: Some("widget table".to_string()),
            },
            MigrationOp::CreateTable(simple_table_with_fks("widgets", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateTable(t) if t.schema == "public" && t.name == "widgets"),
            "CreateTable(public.widgets)",
        );
    }

    #[test]
    fn column_comment_ordered_after_create_table() {
        // Column-level COMMENT ON COLUMN "public"."widgets"."status" must wait for
        // CREATE TABLE "public"."widgets" (which includes the column inline).
        let ops = vec![
            column_comment("public", "widgets", "status"),
            MigrationOp::CreateTable(simple_table_with_fks("widgets", vec![])),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateTable(t) if t.schema == "public" && t.name == "widgets"),
            "CreateTable(public.widgets)",
        );
    }

    #[test]
    fn policy_comment_ordered_after_create_policy() {
        let policy = make_policy("p_self", "public", "users");
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Policy,
                schema: "public".to_string(),
                name: "p_self".to_string(),
                arguments: None,
                column: None,
                target: Some("users".to_string()),
                on_domain: false,
                comment: Some("self-access only".to_string()),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreatePolicy(policy),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreatePolicy(p) if p.name == "p_self"),
            "CreatePolicy(p_self)",
        );
    }

    #[test]
    fn extension_comment_ordered_after_create_extension() {
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Extension,
                schema: String::new(),
                name: "uuid-ossp".to_string(),
                arguments: None,
                column: None,
                target: None,
                on_domain: false,
                comment: Some("UUID helpers".to_string()),
            },
            MigrationOp::CreateExtension(make_extension("uuid-ossp")),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateExtension(e) if e.name == "uuid-ossp"),
            "CreateExtension(uuid-ossp)",
        );
    }

    #[test]
    fn trigger_comment_ordered_after_create_trigger() {
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::Trigger,
                schema: "public".to_string(),
                name: "audit_trg".to_string(),
                arguments: None,
                column: None,
                target: Some("users".to_string()),
                on_domain: false,
                comment: Some("audit trigger".to_string()),
            },
            MigrationOp::CreateTable(simple_table_with_fks("users", vec![])),
            MigrationOp::CreateFunction(make_simple_function("audit_fn", "public")),
            MigrationOp::CreateTrigger(make_trigger("audit_trg", "public", "users", "audit_fn")),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateTrigger(t) if t.name == "audit_trg" && t.target_name == "users"),
            "CreateTrigger(public.users.audit_trg)",
        );
    }

    #[test]
    fn view_comment_ordered_after_create_view() {
        let ops = vec![
            MigrationOp::SetComment {
                object_type: crate::diff::CommentObjectType::View,
                schema: "public".to_string(),
                name: "active_users".to_string(),
                arguments: None,
                column: None,
                target: None,
                on_domain: false,
                comment: Some("active users view".to_string()),
            },
            MigrationOp::CreateView(make_view(
                "active_users",
                "public",
                "SELECT * FROM users WHERE active",
            )),
        ];
        let planned = plan_migration(ops);
        assert_creator_precedes_comment(
            &planned,
            |op| matches!(op, MigrationOp::CreateView(v) if v.schema == "public" && v.name == "active_users"),
            "CreateView(public.active_users)",
        );
    }

    #[test]
    fn overloaded_function_grants_do_not_collide_on_opkey() {
        use crate::diff::GrantObjectKind;
        use crate::model::Privilege;
        // Latent companion of gh#249/#250: OpKey::GrantPrivileges was keyed by
        // (kind, schema, name, grantee) without args, so a grant on two overloads
        // of the same qualified function name panicked with `duplicate OpKey` in
        // `MigrationGraph::add_vertex`. Surfaced while reproducing mrv#3947:
        // `pgmold plan` against sagri's schema panicked on
        // `mrv.vcs_project_create(authenticated)` being declared for two overloads.
        let grant = |args: &str| MigrationOp::GrantPrivileges {
            object_kind: GrantObjectKind::Function,
            schema: "mrv".to_string(),
            name: "vcs_project_create".to_string(),
            args: Some(args.to_string()),
            grantee: "authenticated".to_string(),
            privileges: vec![Privilege::Execute],
            with_grant_option: false,
        };
        let ops = vec![
            grant("uuid, text"),
            grant("uuid, text, text, date, date, uuid[]"),
        ];
        let planned = plan_migration(ops);
        assert_eq!(
            planned
                .iter()
                .filter(|op| matches!(op, MigrationOp::GrantPrivileges { .. }))
                .count(),
            2,
            "both function-overload grants must survive the planner with distinct OpKeys"
        );
    }
}
