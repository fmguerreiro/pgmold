use crate::util::{
    expressions_semantically_equal, views_semantically_equal,
    views_semantically_equal_with_columns, SchemaError,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// A PostgreSQL qualified name consisting of a schema and object name.
///
/// Used as the `table` field in `MigrationOp` variants to replace bare `String`
/// fields that previously encoded qualified names as `"schema.name"` strings,
/// requiring callers to parse them back out with `parse_qualified_name`.
///
/// # Examples
///
/// ```
/// use pgmold::model::QualifiedName;
///
/// let name = QualifiedName::new("public", "users");
/// assert_eq!(name.schema, "public");
/// assert_eq!(name.name, "users");
/// assert_eq!(name.to_string(), "public.users");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QualifiedName {
    pub schema: String,
    pub name: String,
}

impl QualifiedName {
    pub fn new(schema: &str, name: &str) -> Self {
        Self {
            schema: schema.to_string(),
            name: name.to_string(),
        }
    }
}

impl fmt::Display for QualifiedName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.schema, self.name)
    }
}

impl PartialEq<str> for QualifiedName {
    fn eq(&self, other: &str) -> bool {
        match other.split_once('.') {
            Some((schema, name)) => self.schema == schema && self.name == name,
            None => false,
        }
    }
}

impl PartialEq<&str> for QualifiedName {
    fn eq(&self, other: &&str) -> bool {
        *self == **other
    }
}

/// Represents a pending ownership assignment parsed from ALTER ... OWNER TO statements.
/// Used for cross-file resolution when object definitions and ownership are in separate files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOwner {
    pub object_type: PendingOwnerObjectType,
    /// Qualified name for most objects (schema.name), or function signature for functions
    pub object_key: String,
    pub owner: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingOwnerObjectType {
    Table,
    View,
    Sequence,
    Function,
    Aggregate,
    Enum,
    Domain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingCommentObjectType {
    Table,
    Column,
    Function,
    Aggregate,
    View,
    MaterializedView,
    Type,
    Domain,
    Schema,
    Sequence,
    Trigger,
    Extension,
    Policy,
    Rule,
    Constraint,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingComment {
    pub object_type: PendingCommentObjectType,
    /// For top-level kinds (Table, View, Function, ...) this is the object's
    /// qualified key (`schema.name`) or function signature. For the nested
    /// kinds (Column, Trigger, Policy, Constraint) this is the *parent's*
    /// qualified key (`schema.table` / `schema.domain`); the child's own name
    /// lives in `child_name`. The two fields are never concatenated, so a
    /// schema, table, or child name containing a literal dot (legal via a
    /// quoted identifier) routes correctly.
    pub object_key: String,
    /// `Some(child)` only for the nested kinds Column, Trigger, Policy, and
    /// Constraint, carrying the column / trigger / policy / constraint name.
    /// `None` for every top-level kind.
    pub child_name: Option<String>,
    pub comment: Option<String>,
    /// Only meaningful for `PendingCommentObjectType::Constraint`. `true`
    /// when the source statement used the `ON DOMAIN <domain>` tail rather
    /// than `ON <table>`. Routes resolution through `Schema::domains`
    /// instead of `Schema::tables`. Always `false` for every other variant.
    pub on_domain: bool,
}

/// Represents a pending GRANT parsed from a GRANT statement.
/// Used for cross-file resolution when GRANT statements are in separate files from object definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingGrant {
    pub object_type: PendingGrantObjectType,
    /// Qualified name for most objects (schema.name), function signature for functions,
    /// or bare name for schemas
    pub object_key: String,
    pub grant: Grant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingGrantObjectType {
    Table,
    View,
    Sequence,
    Function,
    Aggregate,
    Schema,
    Enum,
    Domain,
}

/// Represents a pending REVOKE parsed from a REVOKE statement.
/// Used for cross-file resolution when REVOKE statements are in separate files from object definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRevoke {
    pub object_type: PendingGrantObjectType,
    pub object_key: String,
    pub grantee: String,
    pub privileges: BTreeSet<Privilege>,
    pub grant_option_for: bool,
}

/// A declared identifier whose original byte length exceeded PostgreSQL's
/// NAMEDATALEN-1 (63 bytes) before the parser truncated it. Captured at parse
/// time because the parser rewrites the model to the truncated form (to make
/// plans converge with `pg_catalog`), which loses the original length. The lint
/// reads this sidecar to warn the author that PostgreSQL will silently truncate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverlongIdentifier {
    pub kind: String,
    pub name: String,
}

/// Removes duplicate overlong-identifier records in place, keyed by
/// `(kind, name)` to match the dedup the parser applies per file. Used when
/// merging per-file schemas so a name declared in two sources warns once.
pub fn dedup_overlong_identifiers(identifiers: &mut Vec<OverlongIdentifier>) {
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    identifiers
        .retain(|identifier| seen.insert((identifier.kind.clone(), identifier.name.clone())));
}

/// Parse-time diagnostics carried on `Schema` that are NOT schema state and
/// therefore must not participate in `Schema` equality. The records hold
/// PRE-truncation declared names, which `dump` cannot emit (it writes the
/// truncated 63-byte form), so they inherently cannot survive a dump-reparse.
/// Including them in `Schema` equality breaks the `parse(dump(parse)) == parse`
/// round-trip invariant for any identifier that crosses 63 bytes.
///
/// The constant `PartialEq`/`Eq`/`Hash` here let `Schema` keep
/// `#[derive(PartialEq, Eq)]`: the derive automatically covers every real
/// field (including any added later) while this wrapper makes the diagnostic
/// invisible to comparison. A hand-rolled `Schema` impl enumerating the other
/// fields would silently exclude future fields, so it is avoided.
#[derive(Debug, Clone, Default)]
pub struct ParseDiagnostics(pub Vec<OverlongIdentifier>);

impl PartialEq for ParseDiagnostics {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ParseDiagnostics {}

impl std::hash::Hash for ParseDiagnostics {
    fn hash<H: std::hash::Hasher>(&self, _state: &mut H) {}
}

impl std::ops::Deref for ParseDiagnostics {
    type Target = Vec<OverlongIdentifier>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ParseDiagnostics {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<Vec<OverlongIdentifier>> for ParseDiagnostics {
    fn from(records: Vec<OverlongIdentifier>) -> Self {
        ParseDiagnostics(records)
    }
}

impl IntoIterator for ParseDiagnostics {
    type Item = OverlongIdentifier;
    type IntoIter = std::vec::IntoIter<OverlongIdentifier>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl FromIterator<OverlongIdentifier> for ParseDiagnostics {
    fn from_iter<I: IntoIterator<Item = OverlongIdentifier>>(iter: I) -> Self {
        ParseDiagnostics(iter.into_iter().collect())
    }
}

/// Real, order-sensitive comparison against a bare `Vec`, so existing lint and
/// merge tests asserting `schema.overlong_identifiers == vec![..]` stay strict.
/// This does NOT weaken `Schema` equality, which uses the always-equal
/// `PartialEq for ParseDiagnostics` above.
impl PartialEq<Vec<OverlongIdentifier>> for ParseDiagnostics {
    fn eq(&self, other: &Vec<OverlongIdentifier>) -> bool {
        &self.0 == other
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Schema {
    pub schemas: BTreeMap<String, PgSchema>,
    pub extensions: BTreeMap<String, Extension>,
    pub servers: BTreeMap<String, Server>,
    pub tables: BTreeMap<String, Table>,
    pub enums: BTreeMap<String, EnumType>,
    pub domains: BTreeMap<String, Domain>,
    pub functions: BTreeMap<String, Function>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub aggregates: BTreeMap<String, Aggregate>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operators: BTreeMap<String, Operator>,
    pub views: BTreeMap<String, View>,
    pub triggers: BTreeMap<String, Trigger>,
    pub sequences: BTreeMap<String, Sequence>,
    pub partitions: BTreeMap<String, Partition>,
    /// Policies collected during parsing, awaiting association with tables.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_policies: Vec<Policy>,
    /// Rules collected during parsing, awaiting association with tables.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_rules: Vec<Rule>,
    /// Ownership assignments collected during parsing, awaiting application to objects.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_owners: Vec<PendingOwner>,
    /// Grant statements collected during parsing, awaiting association with objects.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_grants: Vec<PendingGrant>,
    /// Revoke statements collected during parsing, awaiting association with objects.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_revokes: Vec<PendingRevoke>,
    /// Comment statements collected during parsing, awaiting application to objects.
    /// Cleared after finalize() is called.
    #[serde(skip)]
    pub pending_comments: Vec<PendingComment>,
    pub default_privileges: Vec<DefaultPrivilege>,
    /// Comments on named table constraints (PK, FK, CHECK, UNIQUE, EXCLUDE)
    /// keyed by the parent's qualified key plus the constraint name. Stored
    /// as a Schema-level sidecar so adding the field does not require changing
    /// every `Table` / `ForeignKey` / `CheckConstraint` / `Index` constructor
    /// in the codebase. The constraint kind is irrelevant for emitting
    /// `COMMENT ON CONSTRAINT name ON tbl IS '...'` because PostgreSQL
    /// resolves the kind from `pg_constraint`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub table_constraint_comments: BTreeMap<ConstraintCommentKey, String>,
    /// Comments on named CHECK constraints attached to domains. Mirrors
    /// `table_constraint_comments` but resolved against `domains` and
    /// emitted via the `ON DOMAIN` form.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub domain_constraint_comments: BTreeMap<ConstraintCommentKey, String>,
    /// Identifiers declared in the source longer than 63 bytes, captured before
    /// the parser truncated them. Drives the `warn_identifier_exceeds_namedatalen`
    /// lint. Not serialized: it is a parse-time diagnostic, not schema state.
    #[serde(skip)]
    pub overlong_identifiers: ParseDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Domain {
    pub schema: String,
    pub name: String,
    pub data_type: PgType,
    pub default: Option<String>,
    pub not_null: bool,
    pub collation: Option<String>,
    pub check_constraints: Vec<DomainConstraint>,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DomainConstraint {
    pub name: Option<String>,
    pub expression: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Table {
    pub schema: String,
    pub name: String,
    pub columns: BTreeMap<String, Column>,
    /// Column names in source order; absent in older or programmatically built models.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_order: Vec<String>,
    pub indexes: Vec<Index>,
    pub primary_key: Option<PrimaryKey>,
    pub foreign_keys: Vec<ForeignKey>,
    pub check_constraints: Vec<CheckConstraint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclusion_constraints: Vec<ExclusionConstraint>,
    pub comment: Option<String>,
    pub row_level_security: bool,
    #[serde(default)]
    pub force_row_level_security: bool,
    pub policies: Vec<Policy>,
    pub rules: Vec<Rule>,
    pub partition_by: Option<PartitionKey>,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: PgType,
    pub nullable: bool,
    pub default: Option<String>,
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PgType {
    Integer,
    BigInt,
    SmallInt,
    Real,
    DoublePrecision,
    Varchar(Option<u32>),
    Char(Option<u32>),
    /// PostgreSQL `numeric`/`decimal`. `precision`/`scale` both `None` is the
    /// unconstrained `numeric` (any value); a precision with `scale` `None` is
    /// never stored here because `numeric(p)` normalizes to `numeric(p, 0)` in
    /// both parse and introspection, matching PostgreSQL's own typmod encoding.
    /// `scale` is signed because PostgreSQL 15+ allows negative scale (e.g.
    /// `numeric(5,-2)` rounds to hundreds), encoded as a signed 11-bit value in
    /// the low bits of `atttypmod`.
    Numeric {
        precision: Option<u32>,
        scale: Option<i32>,
    },
    Text,
    Boolean,
    TimestampTz,
    Timestamp,
    TimeTz,
    Time,
    Date,
    Interval,
    Bytea,
    Uuid,
    Json,
    Jsonb,
    Inet,
    Cidr,
    Macaddr,
    Macaddr8,
    Point,
    Xml,
    Vector(Option<u32>),
    /// PostGIS `geometry` type with optional subtype (e.g. `Polygon`,
    /// `MultiPolygon`, `Point`) and optional SRID. Both unset means a bare
    /// `geometry` declaration with no typmod.
    Geometry(Option<String>, Option<i32>),
    /// PostGIS `geography` type, mirrors `Geometry`.
    Geography(Option<String>, Option<i32>),
    Array(Box<PgType>),
    UserDefined(String),
    BuiltinNamed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Index {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub index_type: IndexType,
    pub predicate: Option<String>,
    pub is_constraint: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum IndexType {
    BTree,
    Hash,
    Gin,
    Gist,
    Brin,
    SpGist,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrimaryKey {
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ForeignKey {
    pub name: String,
    pub columns: Vec<String>,
    pub referenced_schema: String,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub on_delete: ReferentialAction,
    pub on_update: ReferentialAction,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReferentialAction {
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct CheckConstraint {
    pub name: String,
    pub expression: String,
}

impl CheckConstraint {
    /// Compares two check constraints semantically, accounting for PostgreSQL's expression normalization.
    pub fn semantically_equals(&self, other: &CheckConstraint) -> bool {
        self.name == other.name
            && expressions_semantically_equal(&self.expression, &other.expression)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExclusionElement {
    pub column_or_expression: String,
    pub operator: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExclusionConstraint {
    pub name: String,
    pub index_method: String,
    pub elements: Vec<ExclusionElement>,
    pub where_clause: Option<String>,
    pub deferrable: bool,
    pub initially_deferred: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionStrategy {
    Range,
    List,
    Hash,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionKey {
    pub strategy: PartitionStrategy,
    pub columns: Vec<String>,
    pub expressions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionBound {
    Range { from: Vec<String>, to: Vec<String> },
    List { values: Vec<String> },
    Hash { modulus: u32, remainder: u32 },
    Default,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Partition {
    pub schema: String,
    pub name: String,
    pub parent_schema: String,
    pub parent_name: String,
    pub bound: PartitionBound,
    /// Child column order; replay is prepared only when creating the parent too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_table: Option<PartitionReplay>,
    pub indexes: Vec<Index>,
    pub check_constraints: Vec<CheckConstraint>,
    pub owner: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PartitionReplay {
    Pending(Vec<String>),
    Ready(Box<Table>),
}

impl PartitionReplay {
    pub(crate) fn order(&self) -> &[String] {
        match self {
            Self::Pending(order) => order,
            Self::Ready(table) => &table.column_order,
        }
    }
}

impl Partition {
    pub(crate) fn for_create(&self, parent: Option<&Table>) -> Self {
        let mut partition = Self {
            schema: self.schema.clone(),
            name: self.name.clone(),
            parent_schema: self.parent_schema.clone(),
            parent_name: self.parent_name.clone(),
            bound: self.bound.clone(),
            replay_table: None,
            indexes: self.indexes.clone(),
            check_constraints: self.check_constraints.clone(),
            owner: self.owner.clone(),
        };
        if let (Some(parent), Some(child)) = (parent, &self.replay_table) {
            partition.set_replay_order(parent, child.order().to_vec());
        }
        partition
    }

    fn set_replay_order(&mut self, parent: &Table, order: Vec<String>) {
        let matches_parent = if parent.column_order.is_empty() {
            order.iter().eq(parent.columns.keys())
        } else {
            order == parent.column_order
        };
        if matches_parent
            || order.len() != parent.columns.len()
            || parent.columns.keys().any(|name| !order.contains(name))
        {
            self.replay_table = None;
            return;
        }
        let mut table = parent.clone();
        table.schema.clone_from(&self.schema);
        table.name.clone_from(&self.name);
        table.column_order = order;
        table.primary_key = None;
        table.indexes.clear();
        table.foreign_keys.clear();
        table.exclusion_constraints.clear();
        table.partition_by = None;
        for check in &mut table.check_constraints {
            check.expression = crate::util::unqualify_table_columns(&check.expression, parent);
        }
        for column in table.columns.values_mut() {
            if let Some(expression) = &mut column.generated {
                *expression = crate::util::unqualify_table_columns(expression, parent);
            }
        }
        self.replay_table = Some(PartitionReplay::Ready(Box::new(table)));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EnumType {
    pub schema: String,
    pub name: String,
    pub values: Vec<String>,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

/// Represents a PostgreSQL schema (namespace).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct PgSchema {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Extension {
    pub name: String,
    pub version: Option<String>,
    pub schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Server {
    pub name: String,
    pub foreign_data_wrapper: String,
    pub server_type: Option<String>,
    pub server_version: Option<String>,
    pub options: BTreeMap<String, String>,
    pub owner: Option<String>,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Privilege {
    Select,
    Insert,
    Update,
    Delete,
    Truncate,
    References,
    Trigger,
    Usage,
    Execute,
    Create,
}

/// Object types that can have default privileges
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DefaultPrivilegeObjectType {
    Tables,
    Sequences,
    Functions,
    Routines,
    Types,
    Schemas,
}

impl DefaultPrivilegeObjectType {
    /// Returns the SQL keyword for this object type
    pub fn as_sql_str(&self) -> &'static str {
        match self {
            DefaultPrivilegeObjectType::Tables => "TABLES",
            DefaultPrivilegeObjectType::Sequences => "SEQUENCES",
            DefaultPrivilegeObjectType::Functions => "FUNCTIONS",
            DefaultPrivilegeObjectType::Routines => "ROUTINES",
            DefaultPrivilegeObjectType::Types => "TYPES",
            DefaultPrivilegeObjectType::Schemas => "SCHEMAS",
        }
    }

    /// Parse from SQL keyword string
    pub fn from_sql_str(s: &str) -> Option<Self> {
        if s.eq_ignore_ascii_case("TABLES") {
            Some(DefaultPrivilegeObjectType::Tables)
        } else if s.eq_ignore_ascii_case("SEQUENCES") {
            Some(DefaultPrivilegeObjectType::Sequences)
        } else if s.eq_ignore_ascii_case("FUNCTIONS") {
            Some(DefaultPrivilegeObjectType::Functions)
        } else if s.eq_ignore_ascii_case("ROUTINES") {
            Some(DefaultPrivilegeObjectType::Routines)
        } else if s.eq_ignore_ascii_case("TYPES") {
            Some(DefaultPrivilegeObjectType::Types)
        } else if s.eq_ignore_ascii_case("SCHEMAS") {
            Some(DefaultPrivilegeObjectType::Schemas)
        } else {
            None
        }
    }
}

/// A default privilege entry - privileges automatically granted when a role creates objects
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DefaultPrivilege {
    /// Role whose created objects get this privilege (or "CURRENT_ROLE" sentinel)
    pub target_role: String,
    /// Schema scope (None = global, Some = per-schema)
    pub schema: Option<String>,
    /// Type of objects affected
    pub object_type: DefaultPrivilegeObjectType,
    /// Role receiving the privilege
    pub grantee: String,
    /// Privileges being granted
    pub privileges: BTreeSet<Privilege>,
    /// Whether grantee can grant to others
    pub with_grant_option: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Grant {
    pub grantee: String,
    pub privileges: BTreeSet<Privilege>,
    pub with_grant_option: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Policy {
    pub name: String,
    pub table_schema: String,
    pub table: String,
    pub command: PolicyCommand,
    pub roles: Vec<String>,
    pub using_expr: Option<String>,
    pub check_expr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum PolicyCommand {
    All,
    Select,
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rule {
    pub name: String,
    pub table_schema: String,
    pub table: String,
    pub event: RuleEvent,
    pub instead: bool,
    pub condition: Option<String>,
    /// Deparsed action statements. Empty means `DO [INSTEAD] NOTHING`.
    pub actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuleEvent {
    Select,
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Function {
    pub name: String,
    pub schema: String,
    pub arguments: Vec<FunctionArg>,
    pub return_type: String,
    pub language: String,
    pub body: String,
    pub volatility: Volatility,
    pub security: SecurityType,
    pub config_params: Vec<(String, String)>,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl Function {
    /// Compares two functions semantically, ignoring whitespace differences in body.
    /// Note: ownership (`owner` field) is not compared here. pgmold does not
    /// manage function ownership - PostgreSQL sets it to the creating user.
    pub fn semantically_equals(&self, other: &Function) -> bool {
        // Compare arguments semantically to handle default value normalization
        let args_equal = self.arguments.len() == other.arguments.len()
            && self
                .arguments
                .iter()
                .zip(other.arguments.iter())
                .all(|(a, b)| a.semantically_equals(b));

        self.name == other.name
            && self.schema == other.schema
            && args_equal
            && normalize_pg_type(&self.return_type) == normalize_pg_type(&other.return_type)
            && self.language == other.language
            && self.volatility == other.volatility
            && self.security == other.security
            && config_params_equal(&self.config_params, &other.config_params)
            && normalize_sql_body(&self.body) == normalize_sql_body(&other.body)
    }

    /// Checks if the function differences require DROP + CREATE instead of CREATE OR REPLACE.
    /// PostgreSQL doesn't allow changing parameter names, defaults, or return types
    /// via CREATE OR REPLACE.
    pub fn requires_drop_recreate(&self, other: &Function) -> bool {
        // Return type changes (including RETURNS TABLE column names) require DROP+CREATE
        if normalize_pg_type(&self.return_type) != normalize_pg_type(&other.return_type) {
            return true;
        }

        if self.arguments.len() != other.arguments.len() {
            return false; // Different signature entirely, not a name change
        }

        for (self_arg, other_arg) in self.arguments.iter().zip(other.arguments.iter()) {
            // Check if types/modes match but names or defaults differ
            // Use semantic comparison for defaults to handle PostgreSQL normalization
            let defaults_differ =
                !crate::util::optional_expressions_equal(&self_arg.default, &other_arg.default);
            if normalize_pg_type(&self_arg.data_type) == normalize_pg_type(&other_arg.data_type)
                && self_arg.mode == other_arg.mode
                && (self_arg.name != other_arg.name || defaults_differ)
            {
                return true;
            }
        }

        false
    }
}

/// Splits on commas that are not inside parentheses.
/// Handles types like `numeric(10,2)` without breaking on the inner comma.
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (i, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

fn normalize_sql_body(body: &str) -> String {
    let stripped = crate::util::strip_dollar_quotes(body);
    stripped.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Canonicalises a `SET <param> = <value>` value for comparison.
///
/// `SET search_path = 'foo'` and `SET search_path = foo` are equivalent in
/// PostgreSQL: pg_proc.proconfig stores both as the bareword `foo`. The SQL
/// parser preserves the literal form (`'foo'` keeps its quotes); the
/// introspector returns the bareword. Strip a single layer of surrounding
/// single quotes so both sides match.
fn normalize_config_value(value: &str) -> &str {
    let bytes = value.as_bytes();
    if bytes.len() >= 2 && bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'' {
        &value[1..value.len() - 1]
    } else {
        value
    }
}

fn config_params_equal(left: &[(String, String)], right: &[(String, String)]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right.iter()).all(|(l, r)| {
            l.0 == r.0 && normalize_config_value(&l.1) == normalize_config_value(&r.1)
        })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FunctionArg {
    pub name: Option<String>,
    pub data_type: String,
    pub mode: ArgMode,
    pub default: Option<String>,
}

impl FunctionArg {
    /// Compares two function arguments semantically.
    /// Uses AST-based comparison for defaults to handle PostgreSQL normalization
    /// (e.g., NULL vs NULL::uuid, 0 vs 0::integer).
    pub fn semantically_equals(&self, other: &FunctionArg) -> bool {
        self.name == other.name
            && normalize_pg_type(&self.data_type) == normalize_pg_type(&other.data_type)
            && self.mode == other.mode
            && crate::util::optional_expressions_equal(&self.default, &other.default)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum ArgMode {
    #[default]
    In,
    Out,
    InOut,
    Variadic,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum Volatility {
    Immutable,
    Stable,
    #[default]
    Volatile,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum SecurityType {
    #[default]
    Invoker,
    Definer,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggregateParallel {
    Safe,
    Restricted,
    Unsafe,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Aggregate {
    pub schema: String,
    pub name: String,
    pub args: Vec<String>,
    pub sfunc_schema: String,
    pub sfunc_name: String,
    pub stype: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalfunc_schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalfunc_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initcond: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel: Option<AggregateParallel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl Aggregate {
    /// Returns the comma-separated list of argument types, normalized for PG canonical forms.
    pub fn args_string(&self) -> String {
        self.args
            .iter()
            .map(|a| normalize_pg_type(a).into_owned())
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Returns "name(args)" used as the BTreeMap key suffix, matching Function::signature.
    pub fn signature(&self) -> String {
        format!("{}({})", self.name, self.args_string())
    }

    /// Compares two aggregates semantically, ignoring ownership.
    pub fn semantically_equals(&self, other: &Aggregate) -> bool {
        self.schema == other.schema
            && self.name == other.name
            && self.args.len() == other.args.len()
            && self
                .args
                .iter()
                .zip(other.args.iter())
                .all(|(a, b)| normalize_pg_type(a) == normalize_pg_type(b))
            && self.sfunc_schema == other.sfunc_schema
            && self.sfunc_name == other.sfunc_name
            && normalize_pg_type(&self.stype) == normalize_pg_type(&other.stype)
            && self.finalfunc_schema == other.finalfunc_schema
            && self.finalfunc_name == other.finalfunc_name
            && self.initcond == other.initcond
            && self.parallel == other.parallel
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Operator {
    pub schema: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_type: Option<String>,
    pub function_schema: String,
    pub function_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commutator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub negator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restrict: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<String>,
    #[serde(default)]
    pub hashes: bool,
    #[serde(default)]
    pub merges: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl Operator {
    /// Returns the comma-separated `(lefttype, righttype)` argument list used
    /// to identify the operator, mirroring `Function::signature` /
    /// `Aggregate::signature`. A missing operand (unary operator) renders as
    /// `NONE`, matching PostgreSQL's own `\do` display convention.
    pub fn args_string(&self) -> String {
        format!(
            "{}, {}",
            self.left_type
                .as_deref()
                .map(normalize_pg_type)
                .unwrap_or(Cow::Borrowed("NONE")),
            self.right_type
                .as_deref()
                .map(normalize_pg_type)
                .unwrap_or(Cow::Borrowed("NONE")),
        )
    }

    /// Returns "name(lefttype, righttype)" used as the BTreeMap key suffix,
    /// matching `Function::signature` / `Aggregate::signature`.
    pub fn signature(&self) -> String {
        format!("{}({})", self.name, self.args_string())
    }

    /// Compares two operators semantically, ignoring the comment.
    pub fn semantically_equals(&self, other: &Operator) -> bool {
        self.schema == other.schema
            && self.name == other.name
            && self.left_type.as_deref().map(normalize_pg_type)
                == other.left_type.as_deref().map(normalize_pg_type)
            && self.right_type.as_deref().map(normalize_pg_type)
                == other.right_type.as_deref().map(normalize_pg_type)
            && self.function_schema == other.function_schema
            && self.function_name == other.function_name
            && self.commutator == other.commutator
            && self.negator == other.negator
            && self.restrict == other.restrict
            && self.join == other.join
            && self.hashes == other.hashes
            && self.merges == other.merges
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct View {
    pub name: String,
    pub schema: String,
    pub query: String,
    pub materialized: bool,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl View {
    /// Compares two views semantically using AST-based comparison.
    /// This handles PostgreSQL's normalization differences robustly:
    /// - Parentheses (structural, not textual)
    /// - 'literal' vs 'literal'::text
    /// - LIKE vs ~~ operators
    /// - Type cast case differences
    /// - Whitespace formatting
    pub fn semantically_equals(&self, other: &View) -> bool {
        self.name == other.name
            && self.schema == other.schema
            && self.materialized == other.materialized
            && views_semantically_equal(&self.query, &other.query)
    }

    /// Like [`View::semantically_equals`], but resolves column references in the
    /// view bodies against `tables` so that a no-op `CAST(col AS T)` (one whose
    /// target equals the referenced column's declared type) is treated as
    /// equivalent to the un-cast form. PostgreSQL elides such casts when storing
    /// a view, so without this the parsed and introspected bodies never converge.
    pub fn semantically_equals_with_tables(
        &self,
        other: &View,
        tables: &std::collections::BTreeMap<String, Table>,
    ) -> bool {
        self.name == other.name
            && self.schema == other.schema
            && self.materialized == other.materialized
            && views_semantically_equal_with_columns(
                &self.query,
                &other.query,
                tables,
                &self.schema,
            )
    }
}

/// Mapping from virtual column name (what apps see) to physical column name in the base table.
/// Used during expand/contract migrations where temporary columns (e.g., _pgroll_new_*) are created.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColumnMapping {
    /// The column name that applications see through the versioned view
    pub virtual_name: String,
    /// The actual column name in the underlying base table
    pub physical_name: String,
}

/// A view in a version schema that maps to a base table.
/// Used for zero-downtime migrations where multiple schema versions coexist.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionView {
    /// Name of the view (typically matches base table name)
    pub name: String,
    /// Base schema where the underlying table lives (e.g., "public")
    pub base_schema: String,
    /// Version schema where this view lives (e.g., "public_v0001")
    pub version_schema: String,
    /// Name of the underlying table in the base schema
    pub base_table: String,
    /// Column mappings (virtual -> physical)
    pub column_mappings: Vec<ColumnMapping>,
    /// Use security_invoker for PG 15+ (required for RLS to work through views).
    ///
    /// When true, generates `WITH (security_invoker = true)` in CREATE VIEW.
    ///
    /// **PostgreSQL Version Compatibility:**
    /// - PG 15+: Supported, required for RLS through views
    /// - PG 14 and earlier: PostgreSQL will error on this syntax
    ///
    /// **When to set true:**
    /// - Tables have RLS policies enabled
    /// - Application needs per-user data filtering through views
    ///
    /// **When to set false:**
    /// - No RLS policies in use
    /// - Pre-PG15 compatibility required
    pub security_invoker: bool,
    /// Optional owner for the view (matches base table owner if set)
    pub owner: Option<String>,
}

/// Metadata about a version schema used for expand/contract migrations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionSchema {
    /// Base schema name (e.g., "public")
    pub base_schema: String,
    /// Version identifier (e.g., "v0001" or "add_email_column")
    pub version: String,
}

impl VersionSchema {
    /// Returns the full schema name (e.g., "public_v0001")
    pub fn full_name(&self) -> String {
        format!("{}_{}", self.base_schema, self.version)
    }
}

/// Helper to create a versioned schema name from base schema and version.
///
/// # Panics
/// Panics if the version identifier is empty, contains underscores, or has invalid characters.
/// Valid characters are: alphanumeric (a-z, A-Z, 0-9) and hyphens.
///
/// # Examples
///
/// ```
/// use pgmold::model::versioned_schema_name;
///
/// assert_eq!(versioned_schema_name("public", "v0001"), "public_v0001");
/// assert_eq!(versioned_schema_name("auth", "add-email"), "auth_add-email");
/// ```
pub fn versioned_schema_name(base_schema: &str, version: &str) -> String {
    assert!(!version.is_empty(), "Version identifier cannot be empty");
    assert!(
        !version.contains('_'),
        "Version identifier '{version}' cannot contain underscores (use hyphens instead)"
    );
    assert!(
        version
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-'),
        "Version identifier '{version}' contains invalid characters (only alphanumeric and hyphens allowed)"
    );
    format!("{base_schema}_{version}")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum TriggerTiming {
    Before,
    After,
    InsteadOf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
    Truncate,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum TriggerEnabled {
    #[default]
    Origin,
    Disabled,
    Replica,
    Always,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Trigger {
    pub name: String,
    pub target_schema: String,
    pub target_name: String,
    pub timing: TriggerTiming,
    pub events: Vec<TriggerEvent>,
    pub update_columns: Vec<String>,
    pub for_each_row: bool,
    pub when_clause: Option<String>,
    pub function_schema: String,
    pub function_name: String,
    pub function_args: Vec<String>,
    pub enabled: TriggerEnabled,
    pub old_table_name: Option<String>,
    pub new_table_name: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_constraint: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deferrable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub initially_deferred: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SequenceOwner {
    pub table_schema: String,
    pub table_name: String,
    pub column_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Sequence {
    pub name: String,
    pub schema: String,
    pub data_type: SequenceDataType,
    pub start: Option<i64>,
    pub increment: Option<i64>,
    pub min_value: Option<i64>,
    pub max_value: Option<i64>,
    pub cycle: bool,
    pub cache: Option<i64>,
    pub owned_by: Option<SequenceOwner>,
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<Grant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum SequenceDataType {
    SmallInt,
    Integer,
    BigInt,
}

/// Creates a qualified name from schema and object name.
/// Used as map keys for schema-aware lookups.
///
/// # Examples
///
/// ```
/// use pgmold::model::qualified_name;
///
/// assert_eq!(qualified_name("public", "users"), "public.users");
/// assert_eq!(qualified_name("auth", "sessions"), "auth.sessions");
/// ```
pub fn qualified_name(schema: &str, name: &str) -> String {
    format!("{schema}.{name}")
}

/// Key for the constraint-comment sidecar maps. Holds the parent's qualified
/// key (`schema.parent`) and the constraint name as separate fields so a
/// dotted constraint name or dotted table name (legal via quoted identifiers)
/// routes unambiguously. Packing both into one dot-joined string and
/// re-splitting with `rsplit_once('.')` misroutes such identifiers, the same
/// bug class fixed for column/policy/trigger pending comments in pgmold-298.
/// The schema/name split inside `parent_key` follows the same convention as
/// the `tables` / `partitions` / `domains` map keys, so a dotted schema name
/// remains a pre-existing, codebase-wide ambiguity this struct does not touch.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConstraintCommentKey {
    /// The parent's qualified key, identical to the key under which the parent
    /// lives in `tables` / `partitions` / `domains` (`schema.parent`).
    pub parent_key: String,
    /// The constraint's unqualified name.
    pub constraint_name: String,
}

impl ConstraintCommentKey {
    pub fn new(parent_key: impl Into<String>, constraint_name: impl Into<String>) -> Self {
        Self {
            parent_key: parent_key.into(),
            constraint_name: constraint_name.into(),
        }
    }
}

// Serialized as a JSON two-element array string so the key survives
// `serde_json` (which requires map keys to be strings) without reintroducing
// the dot-join ambiguity the struct exists to remove.
impl Serialize for ConstraintCommentKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let encoded = serde_json::to_string(&(&self.parent_key, &self.constraint_name))
            .map_err(serde::ser::Error::custom)?;
        serializer.serialize_str(&encoded)
    }
}

impl<'de> Deserialize<'de> for ConstraintCommentKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        let (parent_key, constraint_name): (String, String) =
            serde_json::from_str(&encoded).map_err(serde::de::Error::custom)?;
        Ok(Self {
            parent_key,
            constraint_name,
        })
    }
}

/// Renders a map key for the duplicate-object diagnostics `merge_from` emits.
/// `String` keys borrow; structured keys render on demand, so no key type has
/// to be a string just to be mergeable.
pub(crate) trait MergeKeyName {
    fn merge_key_name(&self) -> Cow<'_, str>;
}

impl MergeKeyName for String {
    fn merge_key_name(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

impl MergeKeyName for ConstraintCommentKey {
    fn merge_key_name(&self) -> Cow<'_, str> {
        Cow::Owned(format!("{}.{}", self.parent_key, self.constraint_name))
    }
}

/// Parses a qualified name into (schema, name) tuple.
/// Defaults to "public" schema if no dot separator found.
///
/// # Examples
///
/// ```
/// use pgmold::model::parse_qualified_name;
///
/// assert_eq!(parse_qualified_name("auth.users"), ("auth".to_string(), "users".to_string()));
/// // Unqualified names default to the "public" schema.
/// assert_eq!(parse_qualified_name("orders"), ("public".to_string(), "orders".to_string()));
/// ```
pub fn parse_qualified_name(qname: &str) -> (String, String) {
    match qname.split_once('.') {
        Some((schema, name)) => (schema.to_string(), name.to_string()),
        None => ("public".to_string(), qname.to_string()),
    }
}

impl Schema {
    pub fn new() -> Self {
        Schema {
            schemas: BTreeMap::new(),
            extensions: BTreeMap::new(),
            servers: BTreeMap::new(),
            tables: BTreeMap::new(),
            enums: BTreeMap::new(),
            domains: BTreeMap::new(),
            functions: BTreeMap::new(),
            aggregates: BTreeMap::new(),
            operators: BTreeMap::new(),
            views: BTreeMap::new(),
            triggers: BTreeMap::new(),
            sequences: BTreeMap::new(),
            partitions: BTreeMap::new(),
            pending_policies: Vec::new(),
            pending_rules: Vec::new(),
            pending_owners: Vec::new(),
            pending_grants: Vec::new(),
            pending_revokes: Vec::new(),
            pending_comments: Vec::new(),
            default_privileges: Vec::new(),
            table_constraint_comments: BTreeMap::new(),
            domain_constraint_comments: BTreeMap::new(),
            overlong_identifiers: ParseDiagnostics::default(),
        }
    }

    /// Drops overlong-identifier records whose (truncated) object is no longer
    /// present in this schema. Filtering (`--include`, `--target-schemas`) removes
    /// objects but not their sidecar warnings; this re-derives the set against the
    /// retained model so excluded objects do not produce warnings.
    pub fn retain_overlong_identifiers_in_model(&mut self) {
        let records = std::mem::take(&mut self.overlong_identifiers);
        self.overlong_identifiers = records
            .into_iter()
            .filter(|identifier| self.contains_overlong_object(identifier))
            .collect();
    }

    fn contains_overlong_object(&self, identifier: &OverlongIdentifier) -> bool {
        use crate::parser::util::{truncate_to_bytes_raw, PG_MAX_IDENTIFIER_LENGTH};
        // The parser stores every kind under its truncated form. The record's
        // `name` is the original (overlong) string, so match against both the full
        // string and its truncation to stay robust to either storage form.
        let full = identifier.name.as_str();
        let truncated = truncate_to_bytes_raw(&identifier.name, PG_MAX_IDENTIFIER_LENGTH);
        let matches = |name: &str| name == full || name == truncated;
        match identifier.kind.as_str() {
            "table" => {
                self.tables.values().any(|t| matches(&t.name))
                    || self.partitions.values().any(|p| matches(&p.name))
            }
            "column" => self
                .tables
                .values()
                .any(|t| t.columns.values().any(|c| matches(&c.name))),
            "view" => self.views.values().any(|v| matches(&v.name)),
            "function" => self.functions.values().any(|f| matches(&f.name)),
            "enum" => self.enums.values().any(|e| matches(&e.name)),
            "domain" => self.domains.values().any(|d| matches(&d.name)),
            "sequence" => self.sequences.values().any(|s| matches(&s.name)),
            "index" => {
                self.tables
                    .values()
                    .any(|t| t.indexes.iter().any(|i| matches(&i.name)))
                    || self
                        .partitions
                        .values()
                        .any(|p| p.indexes.iter().any(|i| matches(&i.name)))
            }
            "constraint" => self.tables.values().any(|t| {
                t.foreign_keys.iter().any(|f| matches(&f.name))
                    || t.check_constraints.iter().any(|c| matches(&c.name))
            }),
            "trigger" => self.triggers.values().any(|t| matches(&t.name)),
            "policy" => {
                self.tables
                    .values()
                    .any(|t| t.policies.iter().any(|p| matches(&p.name)))
                    || self.pending_policies.iter().any(|p| matches(&p.name))
            }
            "rule" => {
                self.tables
                    .values()
                    .any(|t| t.rules.iter().any(|r| matches(&r.name)))
                    || self.pending_rules.iter().any(|r| matches(&r.name))
            }
            other => panic!(
                "unknown overlong-identifier kind {other:?}; every kind produced by the parser must be matched here"
            ),
        }
    }

    pub fn fingerprint(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut schema = self.clone();
        for table in schema.tables.values_mut() {
            table.column_order.clear();
        }
        for partition in schema.partitions.values_mut() {
            partition.replay_table = None;
        }
        let json = serde_json::to_string(&schema).expect("Schema must serialize");
        let hash = Sha256::digest(json.as_bytes());
        hex::encode(hash)
    }

    /// Associates pending policies with their respective tables and applies pending ownership.
    /// Returns an error if a policy references a table that doesn't exist.
    pub fn finalize(&mut self) -> Result<(), String> {
        let pending = std::mem::take(&mut self.pending_policies);
        for policy in pending {
            let table_key = qualified_name(&policy.table_schema, &policy.table);
            if let Some(table) = self.tables.get_mut(&table_key) {
                table.row_level_security = true;
                table.policies.push(policy);
                table.policies.sort();
            } else {
                return Err(format!(
                    "Policy \"{}\" references non-existent table \"{}\"",
                    policy.name, table_key
                ));
            }
        }

        let pending_rules = std::mem::take(&mut self.pending_rules);
        for rule in pending_rules {
            let table_key = qualified_name(&rule.table_schema, &rule.table);
            if let Some(table) = self.tables.get_mut(&table_key) {
                table.rules.push(rule);
                table.rules.sort();
            } else {
                return Err(format!(
                    "Rule \"{}\" references non-existent table \"{}\"",
                    rule.name, table_key
                ));
            }
        }

        self.apply_pending_owners(false);
        self.apply_pending_grants(false);
        self.apply_pending_revokes(false);
        self.apply_pending_comments(false);
        self.merge_all_grants();
        Ok(())
    }

    /// Associates pending policies with their respective tables.
    /// Policies referencing non-existent tables are returned.
    /// Also applies pending ownership and grants (keeping unapplied ones for cross-file resolution).
    pub fn finalize_partial(&mut self) -> Vec<Policy> {
        let pending = std::mem::take(&mut self.pending_policies);
        let mut orphaned = Vec::new();
        for policy in pending {
            let table_key = qualified_name(&policy.table_schema, &policy.table);
            if let Some(table) = self.tables.get_mut(&table_key) {
                table.row_level_security = true;
                table.policies.push(policy);
                table.policies.sort();
            } else {
                orphaned.push(policy);
            }
        }

        let pending_rules = std::mem::take(&mut self.pending_rules);
        let mut orphaned_rules = Vec::new();
        for rule in pending_rules {
            let table_key = qualified_name(&rule.table_schema, &rule.table);
            if let Some(table) = self.tables.get_mut(&table_key) {
                table.rules.push(rule);
                table.rules.sort();
            } else {
                orphaned_rules.push(rule);
            }
        }
        self.pending_rules = orphaned_rules;

        self.apply_pending_owners(true);
        self.apply_pending_grants(true);
        self.apply_pending_revokes(true);
        self.apply_pending_comments(true);
        self.merge_all_grants();
        orphaned
    }

    /// `observe` reports each merged object so callers can reject duplicates;
    /// duplicates are never silently overwritten.
    pub(crate) fn merge_from(
        &mut self,
        source: Schema,
        mut observe: impl FnMut(&str, &str, bool) -> Result<(), SchemaError>,
    ) -> Result<(), SchemaError> {
        fn merge_map<K: Ord + MergeKeyName, V>(
            target: &mut BTreeMap<K, V>,
            source: BTreeMap<K, V>,
            kind: &str,
            observe: &mut impl FnMut(&str, &str, bool) -> Result<(), SchemaError>,
        ) -> Result<(), SchemaError> {
            use std::collections::btree_map::Entry;
            for (name, value) in source {
                match target.entry(name) {
                    Entry::Occupied(entry) => observe(kind, &entry.key().merge_key_name(), true)?,
                    Entry::Vacant(entry) => {
                        observe(kind, &entry.key().merge_key_name(), false)?;
                        entry.insert(value);
                    }
                }
            }
            Ok(())
        }

        // No `..` rest pattern: a new Schema field must break this match until
        // it is explicitly merged.
        let Schema {
            schemas,
            extensions,
            servers,
            tables,
            enums,
            domains,
            functions,
            aggregates,
            operators,
            views,
            triggers,
            sequences,
            partitions,
            pending_policies,
            pending_rules,
            pending_owners,
            pending_grants,
            pending_revokes,
            pending_comments,
            default_privileges,
            table_constraint_comments,
            domain_constraint_comments,
            overlong_identifiers,
        } = source;

        merge_map(&mut self.schemas, schemas, "schema", &mut observe)?;
        merge_map(&mut self.extensions, extensions, "extension", &mut observe)?;
        merge_map(&mut self.servers, servers, "server", &mut observe)?;
        merge_map(&mut self.tables, tables, "table", &mut observe)?;
        merge_map(&mut self.enums, enums, "enum", &mut observe)?;
        merge_map(&mut self.domains, domains, "domain", &mut observe)?;
        merge_map(&mut self.functions, functions, "function", &mut observe)?;
        merge_map(&mut self.aggregates, aggregates, "aggregate", &mut observe)?;
        merge_map(&mut self.operators, operators, "operator", &mut observe)?;
        merge_map(&mut self.views, views, "view", &mut observe)?;
        merge_map(&mut self.triggers, triggers, "trigger", &mut observe)?;
        merge_map(&mut self.sequences, sequences, "sequence", &mut observe)?;
        merge_map(&mut self.partitions, partitions, "partition", &mut observe)?;
        merge_map(
            &mut self.table_constraint_comments,
            table_constraint_comments,
            "constraint comment",
            &mut observe,
        )?;
        merge_map(
            &mut self.domain_constraint_comments,
            domain_constraint_comments,
            "domain constraint comment",
            &mut observe,
        )?;

        self.pending_policies.extend(pending_policies);
        self.pending_rules.extend(pending_rules);
        self.pending_owners.extend(pending_owners);
        self.pending_grants.extend(pending_grants);
        self.pending_revokes.extend(pending_revokes);
        self.pending_comments.extend(pending_comments);
        self.default_privileges.extend(default_privileges);
        self.overlong_identifiers.extend(overlong_identifiers);

        Ok(())
    }

    /// Applies pending ownership assignments to their respective objects.
    /// When `keep_unapplied` is true, unapplied items are preserved for cross-file resolution.
    fn apply_pending_owners(&mut self, keep_unapplied: bool) {
        let pending = std::mem::take(&mut self.pending_owners);
        if keep_unapplied {
            let mut unapplied = Vec::new();
            for po in pending {
                if !self.apply_single_owner(&po) {
                    unapplied.push(po);
                }
            }
            self.pending_owners = unapplied;
        } else {
            for po in pending {
                self.apply_single_owner(&po);
            }
        }
    }

    /// Applies a single ownership assignment. Returns true if the object was found.
    fn apply_single_owner(&mut self, po: &PendingOwner) -> bool {
        match po.object_type {
            PendingOwnerObjectType::Table => {
                if let Some(table) = self.tables.get_mut(&po.object_key) {
                    table.owner = Some(po.owner.clone());
                    true
                } else if let Some(partition) = self.partitions.get_mut(&po.object_key) {
                    partition.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::View => {
                if let Some(view) = self.views.get_mut(&po.object_key) {
                    view.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::Sequence => {
                if let Some(seq) = self.sequences.get_mut(&po.object_key) {
                    seq.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::Function => {
                if let Some(func) = self.functions.get_mut(&po.object_key) {
                    func.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::Aggregate => {
                if let Some(agg) = self.aggregates.get_mut(&po.object_key) {
                    agg.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::Enum => {
                if let Some(enum_type) = self.enums.get_mut(&po.object_key) {
                    enum_type.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
            PendingOwnerObjectType::Domain => {
                if let Some(domain) = self.domains.get_mut(&po.object_key) {
                    domain.owner = Some(po.owner.clone());
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Applies pending grants to their respective objects.
    /// When `keep_unapplied` is true, unapplied items are preserved for cross-file resolution.
    fn apply_pending_grants(&mut self, keep_unapplied: bool) {
        let pending = std::mem::take(&mut self.pending_grants);
        if keep_unapplied {
            let mut unapplied = Vec::new();
            for pg in pending {
                if !self.apply_single_grant(&pg) {
                    unapplied.push(pg);
                }
            }
            self.pending_grants = unapplied;
        } else {
            for pg in pending {
                self.apply_single_grant(&pg);
            }
        }
    }

    /// Resolves the grants vector for a given object type and key.
    /// Handles Table/View and Enum/Domain fallback logic.
    pub(crate) fn resolve_grants_mut(
        &mut self,
        object_type: PendingGrantObjectType,
        key: &str,
    ) -> Option<&mut Vec<Grant>> {
        match object_type {
            PendingGrantObjectType::Table => self
                .tables
                .get_mut(key)
                .map(|t| &mut t.grants)
                .or_else(|| self.views.get_mut(key).map(|v| &mut v.grants)),
            PendingGrantObjectType::View => self
                .views
                .get_mut(key)
                .map(|v| &mut v.grants)
                .or_else(|| self.tables.get_mut(key).map(|t| &mut t.grants)),
            PendingGrantObjectType::Sequence => self.sequences.get_mut(key).map(|s| &mut s.grants),
            PendingGrantObjectType::Function => self
                .functions
                .get_mut(key)
                .map(|f| &mut f.grants)
                .or_else(|| self.aggregates.get_mut(key).map(|a| &mut a.grants)),
            PendingGrantObjectType::Aggregate => {
                self.aggregates.get_mut(key).map(|a| &mut a.grants)
            }
            PendingGrantObjectType::Schema => self.schemas.get_mut(key).map(|s| &mut s.grants),
            PendingGrantObjectType::Enum => self
                .enums
                .get_mut(key)
                .map(|e| &mut e.grants)
                .or_else(|| self.domains.get_mut(key).map(|d| &mut d.grants)),
            PendingGrantObjectType::Domain => self
                .domains
                .get_mut(key)
                .map(|d| &mut d.grants)
                .or_else(|| self.enums.get_mut(key).map(|e| &mut e.grants)),
        }
    }

    /// Applies a single pending grant. Returns true if the object was found.
    fn apply_single_grant(&mut self, pg: &PendingGrant) -> bool {
        if let Some(grants) = self.resolve_grants_mut(pg.object_type, &pg.object_key) {
            grants.push(pg.grant.clone());
            true
        } else {
            false
        }
    }

    /// Applies pending revokes to their respective objects.
    /// When `keep_unapplied` is true, unapplied items are preserved for cross-file resolution.
    fn apply_pending_revokes(&mut self, keep_unapplied: bool) {
        let pending = std::mem::take(&mut self.pending_revokes);
        if keep_unapplied {
            let mut unapplied = Vec::new();
            for pr in pending {
                if !self.apply_single_revoke(&pr) {
                    unapplied.push(pr);
                }
            }
            self.pending_revokes = unapplied;
        } else {
            for pr in pending {
                self.apply_single_revoke(&pr);
            }
        }
    }

    /// Applies a single pending revoke. Returns true if the object was found.
    fn apply_single_revoke(&mut self, pr: &PendingRevoke) -> bool {
        if let Some(grants) = self.resolve_grants_mut(pr.object_type, &pr.object_key) {
            revoke_from_grants(grants, &pr.grantee, &pr.privileges, pr.grant_option_for);
            true
        } else {
            false
        }
    }

    fn apply_pending_comments(&mut self, keep_unapplied: bool) {
        let pending = std::mem::take(&mut self.pending_comments);
        if keep_unapplied {
            let mut unapplied = Vec::new();
            for pc in pending {
                if !self.apply_single_comment(&pc) {
                    unapplied.push(pc);
                }
            }
            self.pending_comments = unapplied;
        } else {
            for pc in pending {
                self.apply_single_comment(&pc);
            }
        }
    }

    fn apply_single_comment(&mut self, pc: &PendingComment) -> bool {
        match pc.object_type {
            PendingCommentObjectType::Table => {
                if let Some(table) = self.tables.get_mut(&pc.object_key) {
                    table.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Column => {
                let column_name = pc
                    .child_name
                    .as_deref()
                    .expect("Column pending comment must carry child_name");
                if let Some(table) = self.tables.get_mut(&pc.object_key) {
                    if let Some(column) = table.columns.get_mut(column_name) {
                        column.comment = pc.comment.clone();
                        return true;
                    }
                }
                false
            }
            PendingCommentObjectType::Function => {
                if let Some(func) = self.functions.get_mut(&pc.object_key) {
                    func.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Aggregate => {
                if let Some(agg) = self.aggregates.get_mut(&pc.object_key) {
                    agg.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::View | PendingCommentObjectType::MaterializedView => {
                if let Some(view) = self.views.get_mut(&pc.object_key) {
                    view.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Type => {
                if let Some(enum_type) = self.enums.get_mut(&pc.object_key) {
                    enum_type.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Domain => {
                if let Some(domain) = self.domains.get_mut(&pc.object_key) {
                    domain.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Schema => {
                if let Some(schema) = self.schemas.get_mut(&pc.object_key) {
                    schema.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Sequence => {
                if let Some(seq) = self.sequences.get_mut(&pc.object_key) {
                    seq.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Trigger => {
                let trigger_name = pc
                    .child_name
                    .as_deref()
                    .expect("Trigger pending comment must carry child_name");
                // The trigger map is keyed by the parent table key with the
                // trigger name appended, matching `make_trigger_key`. Rebuild
                // that exact key from the structured parts instead of splitting
                // a flat string, so a dotted schema/table/trigger name routes.
                let trigger_key = format!("{}.{}", pc.object_key, trigger_name);
                if let Some(trigger) = self.triggers.get_mut(&trigger_key) {
                    trigger.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Extension => {
                if let Some(ext) = self.extensions.get_mut(&pc.object_key) {
                    ext.comment = pc.comment.clone();
                    true
                } else {
                    false
                }
            }
            PendingCommentObjectType::Policy => {
                let policy_name = pc
                    .child_name
                    .as_deref()
                    .expect("Policy pending comment must carry child_name");
                if let Some(table) = self.tables.get_mut(&pc.object_key) {
                    if let Some(policy) = table.policies.iter_mut().find(|p| p.name == policy_name)
                    {
                        policy.comment = pc.comment.clone();
                        return true;
                    }
                }
                false
            }
            PendingCommentObjectType::Rule => {
                let rule_name = pc
                    .child_name
                    .as_deref()
                    .expect("Rule pending comment must carry child_name");
                if let Some(table) = self.tables.get_mut(&pc.object_key) {
                    if let Some(rule) = table.rules.iter_mut().find(|r| r.name == rule_name) {
                        rule.comment = pc.comment.clone();
                        return true;
                    }
                }
                false
            }
            PendingCommentObjectType::Constraint => {
                // `object_key` is the parent's qualified key (`schema.parent`)
                // and `child_name` the constraint name. The parent is either a
                // table, a partition child, or a domain (when `on_domain`).
                // Routed through the matching Schema-level sidecar map so we do
                // not have to mutate every constraint variant struct. Partition
                // children share the table sidecar because PostgreSQL stores
                // constraint comments on the child relation, and the diff/emit
                // path is parent-kind agnostic. The sidecar map keys the parent
                // and constraint names separately so a dotted identifier routes
                // unambiguously, matching how introspection populates the maps.
                let constraint_name = pc
                    .child_name
                    .as_deref()
                    .expect("Constraint pending comment must carry child_name");
                let sidecar_key = ConstraintCommentKey::new(pc.object_key.clone(), constraint_name);
                if pc.on_domain {
                    if !self.domains.contains_key(&pc.object_key) {
                        return false;
                    }
                    update_constraint_comment(
                        &mut self.domain_constraint_comments,
                        sidecar_key,
                        pc.comment.as_ref(),
                    );
                } else {
                    if !self.tables.contains_key(&pc.object_key)
                        && !self.partitions.contains_key(&pc.object_key)
                    {
                        return false;
                    }
                    update_constraint_comment(
                        &mut self.table_constraint_comments,
                        sidecar_key,
                        pc.comment.as_ref(),
                    );
                }
                true
            }
        }
    }

    /// Drops sidecar constraint comment entries whose parent table or
    /// domain has been pruned from the schema. Called by the filter and
    /// drift-baseline pipelines so that orphan entries cannot leak into
    /// downstream emit. The constraint name itself is not validated against
    /// the parent's per-kind constraint vectors — pgmold accepts the comment
    /// even if the underlying constraint is filtered out at a finer
    /// granularity, and PostgreSQL will surface the mismatch at apply time.
    pub fn drop_orphan_constraint_comments(&mut self) {
        let tables = &self.tables;
        let partitions = &self.partitions;
        self.table_constraint_comments.retain(|key, _| {
            tables.contains_key(&key.parent_key) || partitions.contains_key(&key.parent_key)
        });
        let domains = &self.domains;
        self.domain_constraint_comments
            .retain(|key, _| domains.contains_key(&key.parent_key));
    }

    fn merge_all_grants(&mut self) {
        for table in self.tables.values_mut() {
            merge_grants_by_grantee(&mut table.grants);
        }
        for view in self.views.values_mut() {
            merge_grants_by_grantee(&mut view.grants);
        }
        for sequence in self.sequences.values_mut() {
            merge_grants_by_grantee(&mut sequence.grants);
        }
        for function in self.functions.values_mut() {
            merge_grants_by_grantee(&mut function.grants);
        }
        for aggregate in self.aggregates.values_mut() {
            merge_grants_by_grantee(&mut aggregate.grants);
        }
        for schema in self.schemas.values_mut() {
            merge_grants_by_grantee(&mut schema.grants);
        }
        for enum_type in self.enums.values_mut() {
            merge_grants_by_grantee(&mut enum_type.grants);
        }
        for domain in self.domains.values_mut() {
            merge_grants_by_grantee(&mut domain.grants);
        }
    }
}

/// Removes or modifies grants matching the given grantee and privileges.
pub fn revoke_from_grants(
    grants: &mut Vec<Grant>,
    grantee: &str,
    privileges_to_revoke: &BTreeSet<Privilege>,
    grant_option_for: bool,
) {
    let mut revoked_options = Vec::new();
    grants.retain_mut(|grant| {
        if grant.grantee != grantee || (grant_option_for && !grant.with_grant_option) {
            return true;
        }
        if grant_option_for {
            let revoked: BTreeSet<_> = grant
                .privileges
                .intersection(privileges_to_revoke)
                .cloned()
                .collect();
            if !revoked.is_empty() {
                revoked_options.push(Grant {
                    grantee: grant.grantee.clone(),
                    privileges: revoked,
                    with_grant_option: false,
                });
            }
        }
        grant
            .privileges
            .retain(|p| !privileges_to_revoke.contains(p));
        !grant.privileges.is_empty()
    });
    grants.extend(revoked_options);
}

fn update_constraint_comment(
    sidecar: &mut BTreeMap<ConstraintCommentKey, String>,
    key: ConstraintCommentKey,
    comment: Option<&String>,
) {
    match comment {
        Some(text) => {
            sidecar.insert(key, text.clone());
        }
        None => {
            sidecar.remove(&key);
        }
    }
}

fn merge_grants_by_grantee(grants: &mut Vec<Grant>) {
    if grants.len() <= 1 {
        return;
    }
    let mut merged: BTreeMap<(String, bool), Grant> = BTreeMap::new();
    for grant in grants.drain(..) {
        let key = (grant.grantee.clone(), grant.with_grant_option);
        merged
            .entry(key)
            .and_modify(|existing| {
                existing.privileges.extend(grant.privileges.iter().cloned());
            })
            .or_insert(grant);
    }
    *grants = merged.into_values().collect();
}

impl Default for Schema {
    fn default() -> Self {
        Self::new()
    }
}

impl Function {
    pub fn args_string(&self) -> String {
        self.arguments
            .iter()
            .map(|a| a.data_type.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn signature(&self) -> String {
        let args = self
            .arguments
            .iter()
            .map(|a| normalize_pg_type(&a.data_type))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{}({})", self.name, args)
    }
}

/// Normalizes PostgreSQL type aliases to their canonical forms, **stripping
/// trailing typmod**. Use this at comparison sites (`Function::signature`,
/// `Function::semantically_equals`, etc.) where parser-side `numeric(10,2)`
/// must converge with introspect-side `numeric` (pg_proc.proargtypes /
/// prorettype and pg_aggregate.aggtranstype are bare OIDs).
///
/// For `TABLE(...)` return types, quoted column names are preserved verbatim
/// (they are case-sensitive in PostgreSQL), while type keywords are normalized.
///
/// Returns `Cow::Borrowed` in two cases: an ASCII-lowercase non-alias input
/// borrows the input slice, and any alias (upper- or lower-case) borrows the
/// `'static` canonical target. Uppercase alias inputs still allocate transiently
/// for case folding, but the returned `Cow` does not own that buffer. Uppercase
/// non-alias and `TABLE(...)` expansion return `Cow::Owned`.
pub fn normalize_pg_type(type_name: &str) -> Cow<'_, str> {
    normalize_pg_type_inner(type_name, true)
}

/// Like `normalize_pg_type`, but **preserves** trailing typmod. Use this at
/// parser-side storage sites for function/aggregate argument and return types
/// so the typmod a user wrote in `schema.sql` survives `dump` / migration
/// emission. Convergence with introspect-side bare forms still happens at
/// comparison time via `normalize_pg_type`. See gh#305.
pub fn canonicalize_pg_type(type_name: &str) -> Cow<'_, str> {
    normalize_pg_type_inner(type_name, false)
}

fn normalize_pg_type_inner(type_name: &str, strip_typmod: bool) -> Cow<'_, str> {
    let trimmed = type_name.trim();

    if trimmed.len() >= 6 && trimmed[..6].eq_ignore_ascii_case("table(") && trimmed.ends_with(')') {
        let inner = &trimmed[6..trimmed.len() - 1];
        let normalized_cols: Vec<String> = split_top_level_commas(inner)
            .iter()
            .map(|col| {
                normalize_table_column(col.trim(), strip_typmod)
                    .expect("BUG: unclosed quote in TABLE column definition")
            })
            .collect();
        return Cow::Owned(format!("table({})", normalized_cols.join(", ")));
    }

    // Recurse into SETOF <type> so inner type normalization (public. stripping,
    // alias canonicalization) applies uniformly between parsed and introspected
    // return types (e.g. `SETOF public.customer` vs `SETOF customer`).
    if trimmed.len() >= 6 && trimmed[..6].eq_ignore_ascii_case("setof ") {
        let inner = normalize_pg_type_inner(trimmed[6..].trim(), strip_typmod);
        return Cow::Owned(format!("setof {inner}"));
    }

    // Recurse so element-level typmod and aliases are normalized via the
    // scalar branch below — `char(2)[]` and `character[]` must canonicalize
    // identically, and the recursion picks up `char` → `character` too.
    if let Some(element) = trimmed.strip_suffix("[]") {
        let normalized = normalize_pg_type_inner(element.trim_end(), strip_typmod);
        return Cow::Owned(format!("{normalized}[]"));
    }

    // Strip public. schema prefix — PostgreSQL qualifies user-defined types
    // in function signatures but SQL declarations typically omit it
    let trimmed = trimmed.strip_prefix("public.").unwrap_or(trimmed);

    let (head, typmod) = if strip_typmod {
        (strip_outer_typmod(trimmed).unwrap_or(trimmed), "")
    } else {
        match strip_outer_typmod(trimmed) {
            Some(head) => (head, &trimmed[head.len()..]),
            None => (trimmed, ""),
        }
    };

    if !head.bytes().any(|b| b.is_ascii_uppercase()) {
        return match canonical_alias(head) {
            Some(canon) if typmod.is_empty() => Cow::Borrowed(canon),
            Some(canon) => Cow::Owned(format!("{canon}{typmod}")),
            None if typmod.is_empty() => Cow::Borrowed(head),
            None => Cow::Owned(format!("{head}{typmod}")),
        };
    }

    let lower = head.to_lowercase();
    match canonical_alias(&lower) {
        Some(canon) if typmod.is_empty() => Cow::Borrowed(canon),
        Some(canon) => Cow::Owned(format!("{canon}{typmod}")),
        None => Cow::Owned(format!("{lower}{typmod}")),
    }
}

fn canonical_alias(lowercase: &str) -> Option<&'static str> {
    Some(match lowercase {
        "int" | "int4" => "integer",
        "int8" => "bigint",
        "int2" => "smallint",
        "float4" => "real",
        "float8" => "double precision",
        "bool" => "boolean",
        "char" => "character",
        "varchar" => "character varying",
        "timestamp" => "timestamp without time zone",
        "timestamptz" => "timestamp with time zone",
        "time" => "time without time zone",
        "timetz" => "time with time zone",
        _ => return None,
    })
}

/// Strips a single trailing parenthesized typmod from a type string.
/// `char(2)` → `Some("char")`, `numeric(10,2)` → `Some("numeric")`, `text` → `None`.
///
/// PostgreSQL typmod syntax is `<type><whitespace>?(<args>)` — the typmod opens
/// with the first `(` and closes at the trailing `)`. Use `find` (first paren)
/// rather than `rfind` so any nested parens inside the typmod can't shift the
/// split point.
fn strip_outer_typmod(s: &str) -> Option<&str> {
    let s = s.trim_end();
    if !s.ends_with(')') {
        return None;
    }
    let open = s.find('(')?;
    Some(s[..open].trim_end())
}

/// Normalizes a single column definition within a `TABLE(...)` return type.
/// Quoted names (e.g. `"userId"`) are preserved verbatim; unquoted names are lowercased.
/// The type portion is recursively normalized via `normalize_pg_type_inner`.
fn normalize_table_column(col: &str, strip_typmod: bool) -> Result<String, String> {
    let (name, rest) = if let Some(stripped) = col.strip_prefix('"') {
        match stripped.find('"') {
            Some(closing) => {
                let end = closing + 2;
                let inner = &col[1..end - 1];
                // Strip quotes from all-lowercase names — they're semantically identical
                // to unquoted in PostgreSQL. Only preserve quotes when mixed-case matters.
                let name = if inner.chars().any(|c| c.is_ascii_uppercase()) {
                    col[..end].to_string()
                } else {
                    inner.to_string()
                };
                (name, col[end..].trim())
            }
            None => {
                return Err(format!(
                    "BUG: unclosed quote in TABLE column definition: {col}"
                ))
            }
        }
    } else {
        match col.find(' ') {
            Some(pos) => (col[..pos].to_lowercase(), col[pos..].trim()),
            None => return Ok(col.to_lowercase()),
        }
    };
    if rest.is_empty() {
        Ok(name)
    } else {
        Ok(format!(
            "{} {}",
            name,
            normalize_pg_type_inner(rest, strip_typmod)
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::strip_dollar_quotes;

    #[test]
    fn same_schema_produces_same_fingerprint() {
        let schema1 = Schema::new();
        let schema2 = Schema::new();
        assert_eq!(schema1.fingerprint(), schema2.fingerprint());

        let mut schema3 = Schema::new();
        schema3.tables.insert(
            "users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );

        let mut schema4 = Schema::new();
        schema4.tables.insert(
            "users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );

        assert_eq!(schema3.fingerprint(), schema4.fingerprint());
        assert_ne!(schema1.fingerprint(), schema3.fingerprint());
    }

    #[test]
    fn strip_dollar_quotes_simple() {
        assert_eq!(strip_dollar_quotes("$$BEGIN END;$$"), "BEGIN END;");
        assert_eq!(strip_dollar_quotes("$$ BEGIN END; $$"), " BEGIN END; ");
    }

    #[test]
    fn strip_dollar_quotes_with_tag() {
        assert_eq!(strip_dollar_quotes("$body$SELECT 1$body$"), "SELECT 1");
    }

    #[test]
    fn strip_dollar_quotes_no_quotes() {
        assert_eq!(strip_dollar_quotes("BEGIN END;"), "BEGIN END;");
    }

    #[test]
    fn strip_dollar_quotes_with_whitespace() {
        let body = "  $$\n    BEGIN\n        RETURN 42;\n    END;\n$$  ";
        let expected = "\n    BEGIN\n        RETURN 42;\n    END;\n";
        assert_eq!(strip_dollar_quotes(body), expected);
    }

    #[test]
    fn function_semantically_equals_ignores_whitespace() {
        let func1 = Function {
            name: "test".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "INTEGER".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN\n    RETURN 42;\nEND;".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let func2 = Function {
            name: "test".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "INTEGER".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN 42; END;".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(func1.semantically_equals(&func2));
    }

    #[test]
    fn function_semantically_equals_with_dollar_quotes() {
        let parsed_body = Function {
            name: "test".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "INTEGER".to_string(),
            language: "plpgsql".to_string(),
            body: "$$BEGIN RETURN 42; END;$$".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_body = Function {
            name: "test".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "INTEGER".to_string(),
            language: "plpgsql".to_string(),
            body: "BEGIN RETURN 42; END;".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_body.semantically_equals(&introspected_body));
    }

    #[test]
    fn qualified_name_combines_schema_and_name() {
        assert_eq!(qualified_name("public", "users"), "public.users");
        assert_eq!(qualified_name("auth", "accounts"), "auth.accounts");
    }

    #[test]
    fn parse_qualified_name_splits_correctly() {
        assert_eq!(
            parse_qualified_name("public.users"),
            ("public".to_string(), "users".to_string())
        );
        assert_eq!(
            parse_qualified_name("auth.accounts"),
            ("auth".to_string(), "accounts".to_string())
        );
    }

    #[test]
    fn constraint_comment_key_serializes_as_json_array_string() {
        let key = ConstraintCommentKey::new("public.users", "users_pkey");
        let encoded = serde_json::to_string(&key).unwrap();
        assert_eq!(encoded, r#""[\"public.users\",\"users_pkey\"]""#);
        let decoded: ConstraintCommentKey = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, key);
    }

    #[test]
    fn constraint_comment_key_round_trips_dotted_identifiers_through_serde() {
        // A constraint name and a quoted table name each carrying a literal dot:
        // the flat dot-joined string this struct replaced could not round-trip
        // these without misrouting.
        let key = ConstraintCommentKey::new("public.tbl.with.dots", "chk.v2");
        let decoded: ConstraintCommentKey =
            serde_json::from_str(&serde_json::to_string(&key).unwrap()).unwrap();
        assert_eq!(decoded.parent_key, "public.tbl.with.dots");
        assert_eq!(decoded.constraint_name, "chk.v2");
    }

    #[test]
    fn schema_with_constraint_comments_round_trips_through_serde() {
        let mut schema = Schema::new();
        schema.table_constraint_comments.insert(
            ConstraintCommentKey::new("public.users", "users_pkey"),
            "primary key".to_string(),
        );
        schema.domain_constraint_comments.insert(
            ConstraintCommentKey::new("public.amount", "amount_positive"),
            "must be positive".to_string(),
        );
        let restored: Schema =
            serde_json::from_str(&serde_json::to_string(&schema).unwrap()).unwrap();
        assert_eq!(restored, schema);
    }

    #[test]
    fn parse_qualified_name_defaults_to_public() {
        assert_eq!(
            parse_qualified_name("users"),
            ("public".to_string(), "users".to_string())
        );
    }

    fn schema_with_pending_policy() -> Schema {
        let mut schema = Schema::new();
        schema.tables.insert(
            "public.users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );
        schema.pending_policies.push(Policy {
            name: "users_select".to_string(),
            table_schema: "public".to_string(),
            table: "users".to_string(),
            command: PolicyCommand::Select,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("true".to_string()),
            check_expr: None,
            comment: None,
        });
        schema
    }

    #[test]
    fn finalize_enables_rls_when_policies_attached() {
        let mut schema = schema_with_pending_policy();

        schema.finalize().unwrap();

        let table = schema.tables.get("public.users").unwrap();
        assert!(table.row_level_security);
        assert_eq!(table.policies.len(), 1);
    }

    #[test]
    fn finalize_partial_enables_rls_when_policies_attached() {
        let mut schema = schema_with_pending_policy();

        let orphaned = schema.finalize_partial();

        assert!(orphaned.is_empty());
        let table = schema.tables.get("public.users").unwrap();
        assert!(table.row_level_security);
        assert_eq!(table.policies.len(), 1);
    }

    #[test]
    fn table_has_schema_field() {
        let table = Table {
            schema: "auth".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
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
        assert_eq!(table.schema, "auth");
    }

    #[test]
    fn enum_type_has_schema_field() {
        let enum_type = EnumType {
            schema: "auth".to_string(),
            name: "role".to_string(),
            values: vec!["admin".to_string(), "user".to_string()],

            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(enum_type.schema, "auth");
    }

    #[test]
    fn foreign_key_has_referenced_schema() {
        let fk = ForeignKey {
            name: "fk_user".to_string(),
            columns: vec!["user_id".to_string()],
            referenced_schema: "auth".to_string(),
            referenced_table: "users".to_string(),
            referenced_columns: vec!["id".to_string()],
            on_delete: ReferentialAction::Cascade,
            on_update: ReferentialAction::NoAction,
        };
        assert_eq!(fk.referenced_schema, "auth");
    }

    #[test]
    fn policy_has_table_schema() {
        let policy = Policy {
            name: "user_isolation".to_string(),
            table_schema: "auth".to_string(),
            table: "users".to_string(),
            command: PolicyCommand::All,
            roles: vec!["authenticated".to_string()],
            using_expr: Some("user_id = current_user_id()".to_string()),
            check_expr: None,
            comment: None,
        };
        assert_eq!(policy.table_schema, "auth");
    }

    #[test]
    fn trigger_struct_captures_all_fields() {
        let trigger = Trigger {
            name: "audit_log".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::After,
            events: vec![TriggerEvent::Insert, TriggerEvent::Update],
            update_columns: vec!["email".to_string(), "name".to_string()],
            for_each_row: true,
            when_clause: Some("NEW.updated_at IS NOT NULL".to_string()),
            function_schema: "public".to_string(),
            function_name: "audit_trigger_fn".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };

        assert_eq!(trigger.name, "audit_log");
        assert_eq!(trigger.target_schema, "public");
        assert_eq!(trigger.timing, TriggerTiming::After);
        assert_eq!(trigger.events.len(), 2);
        assert_eq!(trigger.update_columns, vec!["email", "name"]);
        assert!(trigger.for_each_row);
    }

    #[test]
    fn schema_has_triggers_field() {
        let mut schema = Schema::new();
        let trigger = Trigger {
            name: "audit_log".to_string(),
            target_schema: "public".to_string(),
            target_name: "users".to_string(),
            timing: TriggerTiming::Before,
            events: vec![TriggerEvent::Delete],
            update_columns: vec![],
            for_each_row: true,
            when_clause: None,
            function_schema: "public".to_string(),
            function_name: "prevent_delete".to_string(),
            function_args: vec![],
            enabled: TriggerEnabled::Origin,
            old_table_name: None,
            new_table_name: None,
            is_constraint: false,
            deferrable: false,
            initially_deferred: false,
            comment: None,
        };
        schema
            .triggers
            .insert("public.users.audit_log".to_string(), trigger);
        assert_eq!(schema.triggers.len(), 1);
    }

    #[test]
    fn fingerprint_differs_by_schema() {
        let mut schema1 = Schema::new();
        schema1.tables.insert(
            "public.users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );

        let mut schema2 = Schema::new();
        schema2.tables.insert(
            "auth.users".to_string(),
            Table {
                schema: "auth".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );

        assert_ne!(schema1.fingerprint(), schema2.fingerprint());
    }

    #[test]
    fn sequence_serialization_roundtrip() {
        let sequence = Sequence {
            name: "user_id_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            cache: Some(1),
            owned_by: Some(SequenceOwner {
                table_schema: "public".to_string(),
                table_name: "users".to_string(),
                column_name: "id".to_string(),
            }),
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let json = serde_json::to_string(&sequence).expect("Failed to serialize");
        let deserialized: Sequence = serde_json::from_str(&json).expect("Failed to deserialize");
        assert_eq!(sequence, deserialized);
    }

    #[test]
    fn schema_new_has_empty_sequences() {
        let schema = Schema::new();
        assert_eq!(schema.sequences.len(), 0);
    }

    #[test]
    fn sequence_data_type_serialization() {
        let small_int = SequenceDataType::SmallInt;
        let integer = SequenceDataType::Integer;
        let big_int = SequenceDataType::BigInt;

        let small_json = serde_json::to_string(&small_int).expect("Failed to serialize SmallInt");
        let int_json = serde_json::to_string(&integer).expect("Failed to serialize Integer");
        let big_json = serde_json::to_string(&big_int).expect("Failed to serialize BigInt");

        let small_deserialized: SequenceDataType =
            serde_json::from_str(&small_json).expect("Failed to deserialize SmallInt");
        let int_deserialized: SequenceDataType =
            serde_json::from_str(&int_json).expect("Failed to deserialize Integer");
        let big_deserialized: SequenceDataType =
            serde_json::from_str(&big_json).expect("Failed to deserialize BigInt");

        assert_eq!(small_int, small_deserialized);
        assert_eq!(integer, int_deserialized);
        assert_eq!(big_int, big_deserialized);
    }

    #[test]
    fn function_signature_is_case_insensitive() {
        let func_uppercase = Function {
            schema: "public".to_string(),
            name: "my_func".to_string(),
            arguments: vec![FunctionArg {
                name: Some("user_id".to_string()),
                data_type: "UUID".to_string(),
                mode: ArgMode::In,
                default: None,
            }],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let func_lowercase = Function {
            schema: "public".to_string(),
            name: "my_func".to_string(),
            arguments: vec![FunctionArg {
                name: Some("user_id".to_string()),
                data_type: "uuid".to_string(),
                mode: ArgMode::In,
                default: None,
            }],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert_eq!(
            func_uppercase.signature(),
            func_lowercase.signature(),
            "Function signatures should match regardless of type case"
        );
        // Both should produce lowercase signature
        assert_eq!(func_uppercase.signature(), "my_func(uuid)");
    }

    #[test]
    fn function_signature_normalizes_type_aliases() {
        // PostgreSQL normalizes int → integer, int8 → bigint, etc.
        // Signatures should match regardless of which alias is used
        let func_int = Function {
            schema: "public".to_string(),
            name: "add_numbers".to_string(),
            arguments: vec![
                FunctionArg {
                    name: Some("a".to_string()),
                    data_type: "int".to_string(),
                    mode: ArgMode::In,
                    default: None,
                },
                FunctionArg {
                    name: Some("b".to_string()),
                    data_type: "int".to_string(),
                    mode: ArgMode::In,
                    default: None,
                },
            ],
            return_type: "int".to_string(),
            language: "sql".to_string(),
            body: "SELECT a + b".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let func_integer = Function {
            schema: "public".to_string(),
            name: "add_numbers".to_string(),
            arguments: vec![
                FunctionArg {
                    name: Some("a".to_string()),
                    data_type: "integer".to_string(),
                    mode: ArgMode::In,
                    default: None,
                },
                FunctionArg {
                    name: Some("b".to_string()),
                    data_type: "integer".to_string(),
                    mode: ArgMode::In,
                    default: None,
                },
            ],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT a + b".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert_eq!(
            func_int.signature(),
            func_integer.signature(),
            "int and integer should produce the same signature"
        );
        // Canonical form should be 'integer'
        assert_eq!(func_int.signature(), "add_numbers(integer, integer)");
    }

    #[test]
    fn normalize_pg_type_handles_common_aliases() {
        // Test the normalization function directly
        assert_eq!(normalize_pg_type("int"), "integer");
        assert_eq!(normalize_pg_type("int4"), "integer");
        assert_eq!(normalize_pg_type("int8"), "bigint");
        assert_eq!(normalize_pg_type("int2"), "smallint");
        assert_eq!(normalize_pg_type("float4"), "real");
        assert_eq!(normalize_pg_type("float8"), "double precision");
        assert_eq!(normalize_pg_type("bool"), "boolean");
        assert_eq!(normalize_pg_type("varchar"), "character varying");
        assert_eq!(normalize_pg_type("timestamptz"), "timestamp with time zone");
        assert_eq!(normalize_pg_type("timetz"), "time with time zone");
        assert_eq!(
            normalize_pg_type("timestamp"),
            "timestamp without time zone"
        );
        assert_eq!(normalize_pg_type("time"), "time without time zone");
        // Already canonical types should remain unchanged
        assert_eq!(normalize_pg_type("integer"), "integer");
        assert_eq!(normalize_pg_type("text"), "text");
        assert_eq!(normalize_pg_type("uuid"), "uuid");
        assert_eq!(
            normalize_pg_type("timestamp without time zone"),
            "timestamp without time zone"
        );
        assert_eq!(
            normalize_pg_type("time without time zone"),
            "time without time zone"
        );
        // Trailing typmod is stripped because pg_proc / pg_aggregate store
        // arg, return, and stype OIDs with no typmod.
        assert_eq!(
            normalize_pg_type("timestamp(6)"),
            "timestamp without time zone"
        );
        assert_eq!(normalize_pg_type("time(6)"), "time without time zone");
        // Precision embedded before a `with time zone` suffix is left alone:
        // the input does not end with `)` so the typmod-strip is a no-op.
        assert_eq!(
            normalize_pg_type("timestamp(3) with time zone"),
            "timestamp(3) with time zone"
        );
        assert_eq!(
            normalize_pg_type("time(3) with time zone"),
            "time(3) with time zone"
        );
    }

    #[test]
    fn normalize_pg_type_zero_alloc_path_for_lowercase_input() {
        // Inputs that are already ASCII-lowercase take the zero-allocation fast path
        // (no transient to_lowercase), and return Borrowed — either into the input
        // slice (non-alias) or into a 'static canonical target (alias).
        assert!(matches!(normalize_pg_type("integer"), Cow::Borrowed(_)));
        assert!(matches!(normalize_pg_type("text"), Cow::Borrowed(_)));
        assert!(matches!(normalize_pg_type("uuid"), Cow::Borrowed(_)));
        assert!(matches!(
            normalize_pg_type("timestamp with time zone"),
            Cow::Borrowed(_)
        ));
        assert!(matches!(normalize_pg_type("int"), Cow::Borrowed(_)));
        assert!(matches!(normalize_pg_type("float8"), Cow::Borrowed(_)));
    }

    #[test]
    fn normalize_pg_type_borrows_static_for_uppercase_alias() {
        // Uppercase alias input still allocates for to_lowercase(), but the returned
        // Cow borrows the 'static canonical target rather than owning a copy.
        assert!(matches!(normalize_pg_type("INT4"), Cow::Borrowed(_)));
        assert_eq!(normalize_pg_type("INT4"), "integer");
        assert!(matches!(normalize_pg_type("FLOAT8"), Cow::Borrowed(_)));
        assert_eq!(normalize_pg_type("FLOAT8"), "double precision");
    }

    #[test]
    fn normalize_pg_type_owned_when_no_borrow_possible() {
        // Uppercase non-alias must own the lowercased result; TABLE(...) must own
        // the re-materialized expansion.
        assert!(matches!(normalize_pg_type("Integer"), Cow::Owned(_)));
        assert!(matches!(normalize_pg_type("TABLE(a int)"), Cow::Owned(_)));
    }

    #[test]
    fn view_semantically_equals_with_text_cast_difference() {
        let parsed_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT 'supplier' AS type FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT 'supplier'::text AS type FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_view.semantically_equals(&introspected_view));
    }

    #[test]
    fn view_semantically_equals_with_like_operator_difference() {
        let parsed_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users WHERE name LIKE 'test%'".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users WHERE name ~~ 'test%'::text".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_view.semantically_equals(&introspected_view));
    }

    #[test]
    fn view_semantically_equals_with_type_cast_case_difference() {
        let parsed_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id::TEXT FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id::text FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_view.semantically_equals(&introspected_view));
    }

    #[test]
    fn view_semantically_equals_with_whitespace_and_newline_differences() {
        let parsed_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id, name FROM users WHERE active = true".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT  id,  name  FROM  users  WHERE  active  =  true".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_view.semantically_equals(&introspected_view));
    }

    #[test]
    fn view_semantically_equals_with_paren_whitespace_differences() {
        let parsed_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM (SELECT id FROM users)".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let introspected_view = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM ( SELECT id FROM users )".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(parsed_view.semantically_equals(&introspected_view));
    }

    #[test]
    fn view_semantically_not_equals_with_different_query() {
        let view1 = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id FROM users".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        let view2 = View {
            name: "test_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id FROM accounts".to_string(),
            materialized: false,
            owner: None,
            grants: Vec::new(),
            comment: None,
        };

        assert!(!view1.semantically_equals(&view2));
    }

    #[test]
    fn vector_type_without_dimension() {
        let vector_type = PgType::Vector(None);
        match vector_type {
            PgType::Vector(None) => (),
            _ => panic!("Expected Vector(None)"),
        }
    }

    #[test]
    fn vector_type_with_dimension() {
        let vector_type = PgType::Vector(Some(1536));
        match vector_type {
            PgType::Vector(Some(1536)) => (),
            _ => panic!("Expected Vector(Some(1536))"),
        }
    }

    #[test]
    fn function_with_config_params() {
        let func = Function {
            name: "test".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Invoker,
            config_params: vec![("search_path".to_string(), "public".to_string())],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(func.config_params.len(), 1);
        assert_eq!(func.config_params[0].0, "search_path");
    }

    #[test]
    fn function_semantically_equals_normalises_quoted_config_value() {
        // Parser path keeps `SET search_path = '_'` as `'_'`; introspect path
        // returns the bareword `_` from pg_proc.proconfig. Both must compare equal.
        let make = |value: &str| Function {
            name: "f".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "void".to_string(),
            language: "sql".to_string(),
            body: "SELECT 1".to_string(),
            volatility: Volatility::Volatile,
            security: SecurityType::Definer,
            config_params: vec![("search_path".to_string(), value.to_string())],
            owner: None,
            grants: Vec::new(),
            comment: None,
        };
        assert!(make("'_'").semantically_equals(&make("_")));
        assert!(make("'public'").semantically_equals(&make("public")));
        assert!(make("'pg_temp, public'").semantically_equals(&make("'pg_temp, public'")));
        // Asymmetric multi-element: defends against future introspect changes
        // that could return the bareword form for values containing commas.
        assert!(make("'pg_temp, public'").semantically_equals(&make("pg_temp, public")));
        assert!(!make("foo").semantically_equals(&make("bar")));
    }

    #[test]
    fn normalize_config_value_strips_outer_single_quotes() {
        assert_eq!(normalize_config_value("'_'"), "_");
        assert_eq!(
            normalize_config_value("'pg_temp, public'"),
            "pg_temp, public"
        );
        assert_eq!(normalize_config_value("public"), "public");
        assert_eq!(normalize_config_value("''"), "");
        assert_eq!(normalize_config_value("'"), "'");
        assert_eq!(normalize_config_value(""), "");
    }

    #[test]
    fn table_has_owner_field() {
        let table = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
        };
        assert_eq!(table.owner, Some("postgres".to_string()));
    }

    #[test]
    fn view_has_owner_field() {
        let view = View {
            name: "user_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT * FROM users".to_string(),
            materialized: false,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(view.owner, Some("postgres".to_string()));
    }

    #[test]
    fn sequence_has_owner_field() {
        let sequence = Sequence {
            name: "user_id_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            cache: Some(1),
            owned_by: None,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(sequence.owner, Some("postgres".to_string()));
    }

    #[test]
    fn enum_type_has_owner_field() {
        let enum_type = EnumType {
            schema: "public".to_string(),
            name: "role".to_string(),
            values: vec!["admin".to_string(), "user".to_string()],
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(enum_type.owner, Some("postgres".to_string()));
    }

    #[test]
    fn domain_has_owner_field() {
        let domain = Domain {
            schema: "public".to_string(),
            name: "email".to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            collation: None,
            check_constraints: Vec::new(),
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
            comment: None,
        };
        assert_eq!(domain.owner, Some("postgres".to_string()));
    }

    #[test]
    fn partition_has_owner_field() {
        let partition = Partition {
            schema: "public".to_string(),
            name: "users_2024".to_string(),
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "users".to_string(),
            bound: PartitionBound::Default,
            indexes: Vec::new(),
            check_constraints: Vec::new(),

            owner: Some("postgres".to_string()),
        };
        assert_eq!(partition.owner, Some("postgres".to_string()));
    }

    #[test]
    fn retain_keeps_overlong_partition_recorded_under_table_kind() {
        // The parser classifies a partition's overlong name under "table" (a partition
        // is a table). The model-side retain filter must resolve "table" against
        // partitions too, or a surviving overlong partition would be wrongly suppressed.
        let long = "p".repeat(64);
        let truncated = "p".repeat(63);
        let partition = Partition {
            schema: "public".to_string(),
            name: truncated,
            parent_schema: "public".to_string(),
            replay_table: None,
            parent_name: "users".to_string(),
            bound: PartitionBound::Default,
            indexes: Vec::new(),
            check_constraints: Vec::new(),
            owner: None,
        };
        let mut schema = Schema::default();
        schema
            .partitions
            .insert(format!("public.{}", "p".repeat(63)), partition);
        schema.overlong_identifiers = vec![OverlongIdentifier {
            kind: "table".to_string(),
            name: long.clone(),
        }]
        .into();

        schema.retain_overlong_identifiers_in_model();

        assert_eq!(
            schema.overlong_identifiers,
            vec![OverlongIdentifier {
                kind: "table".to_string(),
                name: long,
            }]
        );
    }

    #[test]
    fn owner_field_included_in_equality() {
        let table1 = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
        };

        let table2 = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("admin".to_string()),
            grants: Vec::new(),
        };

        assert_ne!(table1, table2);
    }

    #[test]
    fn owner_field_serialization() {
        let table = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
        };

        let json = serde_json::to_string(&table).expect("Failed to serialize");
        let deserialized: Table = serde_json::from_str(&json).expect("Failed to deserialize");
        assert_eq!(table, deserialized);
        assert_eq!(deserialized.owner, Some("postgres".to_string()));
    }

    #[test]
    fn fingerprint_differs_when_owner_differs() {
        let mut schema1 = Schema::new();
        schema1.tables.insert(
            "public.users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
                exclusion_constraints: Vec::new(),
                comment: None,
                row_level_security: false,
                force_row_level_security: false,
                policies: Vec::new(),
                rules: Vec::new(),
                partition_by: None,
                owner: Some("postgres".to_string()),
                grants: Vec::new(),
            },
        );

        let mut schema2 = Schema::new();
        schema2.tables.insert(
            "public.users".to_string(),
            Table {
                schema: "public".to_string(),
                name: "users".to_string(),
                columns: BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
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
            },
        );

        assert_ne!(schema1.fingerprint(), schema2.fingerprint());
    }

    #[test]
    fn table_with_grants_serialization() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Select);
        privileges.insert(Privilege::Insert);

        let grant = Grant {
            grantee: "app_user".to_string(),
            privileges,
            with_grant_option: false,
        };

        let table = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("postgres".to_string()),
            grants: vec![grant],
        };

        let json = serde_json::to_string(&table).expect("Failed to serialize");
        let deserialized: Table = serde_json::from_str(&json).expect("Failed to deserialize");
        assert_eq!(table, deserialized);
        assert_eq!(deserialized.grants.len(), 1);
        assert_eq!(deserialized.grants[0].grantee, "app_user");
    }

    #[test]
    fn empty_grants_serialization_omitted() {
        let table = Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: BTreeMap::new(),
            column_order: Vec::new(),
            indexes: Vec::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            exclusion_constraints: Vec::new(),
            comment: None,
            row_level_security: false,
            force_row_level_security: false,
            policies: Vec::new(),
            rules: Vec::new(),
            partition_by: None,
            owner: Some("postgres".to_string()),
            grants: Vec::new(),
        };

        let json = serde_json::to_string(&table).expect("Failed to serialize");
        assert!(
            !json.contains("grants"),
            "Empty grants should not be serialized"
        );
    }

    #[test]
    fn grant_privilege_ordering() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Delete);
        privileges.insert(Privilege::Select);
        privileges.insert(Privilege::Insert);
        privileges.insert(Privilege::Update);

        let items: Vec<_> = privileges.iter().collect();
        // BTreeSet should maintain sorted order
        assert!(items.windows(2).all(|w| w[0] <= w[1]));
    }

    #[test]
    fn view_with_grants() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Select);

        let grant = Grant {
            grantee: "PUBLIC".to_string(),
            privileges,
            with_grant_option: false,
        };

        let view = View {
            name: "user_view".to_string(),
            schema: "public".to_string(),
            query: "SELECT id, name FROM users".to_string(),
            materialized: false,
            owner: Some("postgres".to_string()),
            grants: vec![grant],
            comment: None,
        };

        assert_eq!(view.grants.len(), 1);
        assert_eq!(view.grants[0].grantee, "PUBLIC");
    }

    #[test]
    fn function_with_execute_grant() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Execute);

        let grant = Grant {
            grantee: "app_user".to_string(),
            privileges,
            with_grant_option: true,
        };

        let func = Function {
            name: "calculate".to_string(),
            schema: "public".to_string(),
            arguments: vec![],
            return_type: "integer".to_string(),
            language: "sql".to_string(),
            body: "SELECT 42".to_string(),
            volatility: Volatility::Immutable,
            security: SecurityType::Invoker,
            config_params: vec![],
            owner: Some("postgres".to_string()),
            grants: vec![grant],
            comment: None,
        };

        assert_eq!(func.grants.len(), 1);
        assert!(func.grants[0].with_grant_option);
    }

    #[test]
    fn sequence_with_usage_grant() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Usage);

        let grant = Grant {
            grantee: "app_user".to_string(),
            privileges,
            with_grant_option: false,
        };

        let sequence = Sequence {
            name: "user_id_seq".to_string(),
            schema: "public".to_string(),
            data_type: SequenceDataType::BigInt,
            start: Some(1),
            increment: Some(1),
            min_value: Some(1),
            max_value: Some(9223372036854775807),
            cycle: false,
            cache: Some(1),
            owned_by: None,
            owner: Some("postgres".to_string()),
            grants: vec![grant],
            comment: None,
        };

        assert_eq!(sequence.grants.len(), 1);
        assert!(sequence.grants[0].privileges.contains(&Privilege::Usage));
    }

    #[test]
    fn column_mapping_creation() {
        let mapping = ColumnMapping {
            virtual_name: "description".to_string(),
            physical_name: "_pgroll_new_description".to_string(),
        };
        assert_eq!(mapping.virtual_name, "description");
        assert_eq!(mapping.physical_name, "_pgroll_new_description");
    }

    #[test]
    fn column_mapping_identity() {
        let mapping = ColumnMapping {
            virtual_name: "id".to_string(),
            physical_name: "id".to_string(),
        };
        assert_eq!(mapping.virtual_name, mapping.physical_name);
    }

    #[test]
    fn version_view_with_mappings() {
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
                    virtual_name: "description".to_string(),
                    physical_name: "_pgroll_new_description".to_string(),
                },
            ],
            security_invoker: true,
            owner: None,
        };
        assert_eq!(view.name, "users");
        assert_eq!(view.version_schema, "public_v0001");
        assert_eq!(view.column_mappings.len(), 2);
        assert!(view.security_invoker);
    }

    #[test]
    fn version_schema_full_name() {
        let schema = VersionSchema {
            base_schema: "public".to_string(),
            version: "v0001".to_string(),
        };
        assert_eq!(schema.full_name(), "public_v0001");
    }

    #[test]
    fn version_schema_full_name_with_descriptive_version() {
        let schema = VersionSchema {
            base_schema: "public".to_string(),
            version: "add_email_column".to_string(),
        };
        assert_eq!(schema.full_name(), "public_add_email_column");
    }

    #[test]
    fn versioned_schema_name_helper() {
        assert_eq!(versioned_schema_name("public", "v0001"), "public_v0001");
        assert_eq!(versioned_schema_name("auth", "v0002"), "auth_v0002");
    }

    #[test]
    fn versioned_schema_name_accepts_hyphens() {
        assert_eq!(
            versioned_schema_name("public", "add-email-column"),
            "public_add-email-column"
        );
    }

    #[test]
    #[should_panic(expected = "Version identifier cannot be empty")]
    fn versioned_schema_name_rejects_empty_version() {
        versioned_schema_name("public", "");
    }

    #[test]
    #[should_panic(expected = "cannot contain underscores")]
    fn versioned_schema_name_rejects_underscores() {
        versioned_schema_name("public", "v_001");
    }

    #[test]
    #[should_panic(expected = "contains invalid characters")]
    fn versioned_schema_name_rejects_special_chars() {
        versioned_schema_name("public", "v001!");
    }

    #[test]
    fn version_view_serialization_roundtrip() {
        let view = VersionView {
            name: "users".to_string(),
            base_schema: "public".to_string(),
            version_schema: "public_v0001".to_string(),
            base_table: "users".to_string(),
            column_mappings: vec![ColumnMapping {
                virtual_name: "id".to_string(),
                physical_name: "id".to_string(),
            }],
            security_invoker: true,
            owner: None,
        };

        let json = serde_json::to_string(&view).expect("Failed to serialize");
        let deserialized: VersionView = serde_json::from_str(&json).expect("Failed to deserialize");
        assert_eq!(view, deserialized);
    }

    #[test]
    fn default_privilege_ordering() {
        use std::collections::BTreeSet;

        let mut privileges = BTreeSet::new();
        privileges.insert(Privilege::Select);

        let dp1 = DefaultPrivilege {
            target_role: "admin".to_string(),
            schema: Some("public".to_string()),
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "app_user".to_string(),
            privileges: privileges.clone(),
            with_grant_option: false,
        };

        let dp2 = DefaultPrivilege {
            target_role: "admin".to_string(),
            schema: None,
            object_type: DefaultPrivilegeObjectType::Tables,
            grantee: "app_user".to_string(),
            privileges: privileges.clone(),
            with_grant_option: false,
        };

        // Global (None) should sort before per-schema
        assert!(dp2 < dp1);
    }
}

#[test]
fn function_semantically_equals_handles_null_type_cast() {
    use crate::model::{ArgMode, Function, FunctionArg, SecurityType, Volatility};

    // Function from schema file (without cast)
    let from_file = Function {
        name: "test_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: Some("p_id".to_string()),
            data_type: "uuid".to_string(),
            mode: ArgMode::In,
            default: Some("NULL".to_string()),
        }],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    // Function from database (with cast added by PostgreSQL)
    let from_db = Function {
        name: "test_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: Some("p_id".to_string()),
            data_type: "uuid".to_string(),
            mode: ArgMode::In,
            default: Some("NULL::uuid".to_string()),
        }],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    // This currently FAILS because defaults are compared as strings
    // Bug: "NULL" != "NULL::uuid"
    assert!(
        from_file.semantically_equals(&from_db),
        "Function defaults NULL vs NULL::uuid should be semantically equal"
    );
}

// --- #58: RETURNS TABLE column name casing ---

#[test]
fn function_returns_table_case_insensitive_comparison() {
    // pg_get_function_result lowercases column names and drops quotes in RETURNS TABLE.
    // After normalize_pg_type:
    //   Schema: table("userid" uuid, "firstname" text) — quotes preserved by sqlparser
    //   DB:     table(userid uuid, firstname text)     — no quotes from pg_get_function_result
    let from_schema = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(\"userid\" uuid, \"firstname\" text)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN RETURN QUERY SELECT gen_random_uuid(), 'test'::text; END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(userid uuid, firstname text)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN RETURN QUERY SELECT gen_random_uuid(), 'test'::text; END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "RETURNS TABLE column names with/without quotes should be equal after normalization"
    );
}

#[test]
fn function_returns_table_type_alias_normalization() {
    // pg_get_function_result returns canonical type names (double precision, integer)
    // but schema SQL uses aliases (float8, int)
    let from_schema = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(id uuid, croptype text, totalyield float8, farmercount int)"
            .to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type:
            "TABLE(id uuid, croptype text, totalyield double precision, farmercount integer)"
                .to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "RETURNS TABLE type aliases should be normalized for comparison"
    );
}

#[test]
fn function_returns_table_parameterized_types() {
    let from_schema = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(amount numeric(10,2), name text)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "TABLE(amount numeric(10,2), name text)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "RETURNS TABLE with parameterized types like numeric(10,2) should not break on inner comma"
    );
}

#[test]
fn function_returns_table_multiword_type_aliases() {
    let from_schema = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(created_at timestamptz, active bool)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "TABLE(created_at timestamp with time zone, active boolean)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "RETURNS TABLE with multi-word type aliases (timestamptz, bool) should normalize"
    );
}

#[test]
fn normalize_pg_type_preserves_quoted_table_column_names() {
    assert_eq!(
        normalize_pg_type(r#"TABLE("itemName" text)"#),
        r#"table("itemName" text)"#
    );
    assert_eq!(
        normalize_pg_type(r#"TABLE("userId" uuid, "itemName" text, "totalCount" float8)"#),
        r#"table("userId" uuid, "itemName" text, "totalCount" double precision)"#
    );
}

#[test]
fn normalize_pg_type_lowercases_unquoted_table_column_names() {
    assert_eq!(
        normalize_pg_type("TABLE(user_id uuid, item_name text)"),
        "table(user_id uuid, item_name text)"
    );
}

#[test]
fn normalize_pg_type_handles_mixed_quoted_unquoted_table_columns() {
    assert_eq!(
        normalize_pg_type(r#"TABLE("mixedCase" int, plain_col bool)"#),
        r#"table("mixedCase" integer, plain_col boolean)"#
    );
}

#[test]
fn normalize_pg_type_strips_quotes_from_lowercase_table_column_names() {
    assert_eq!(
        normalize_pg_type(r#"TABLE("userid" uuid, "firstname" text)"#),
        "table(userid uuid, firstname text)"
    );
}

#[test]
fn function_semantically_not_equals_quoted_vs_unquoted_mixed_case() {
    let with_quotes = Function {
        name: "f".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: r#"table("userId" text)"#.to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let without_quotes = Function {
        name: "f".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type: "table(userid text)".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        !with_quotes.semantically_equals(&without_quotes),
        r#"TABLE("userId" text) and TABLE(userid text) are different in PostgreSQL"#
    );
}

#[test]
fn function_returns_table_timestamp_type_aliases() {
    use crate::model::{Function, SecurityType, Volatility};

    let from_schema = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type:
            "table(created_at timestamp, updated_at timestamptz, logged_at time, scheduled_at timetz)"
                .to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "example_func".to_string(),
        schema: "public".to_string(),
        arguments: vec![],
        return_type:
            "TABLE(created_at timestamp without time zone, updated_at timestamp with time zone, logged_at time without time zone, scheduled_at time with time zone)"
                .to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Stable,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "RETURNS TABLE with timestamp/time aliases should normalize to canonical forms"
    );
}

#[test]
fn function_timestamp_param_no_perpetual_diff() {
    use crate::model::{ArgMode, Function, FunctionArg, SecurityType, Volatility};

    // Parser normalizes types at parse time (parser/functions.rs:94),
    // so schema-side args already contain canonical forms
    let from_schema = Function {
        name: "log_event".to_string(),
        schema: "public".to_string(),
        arguments: vec![
            FunctionArg {
                name: Some("event_time".to_string()),
                data_type: normalize_pg_type("timestamp").into_owned(),
                mode: ArgMode::In,
                default: None,
            },
            FunctionArg {
                name: Some("log_time".to_string()),
                data_type: normalize_pg_type("time").into_owned(),
                mode: ArgMode::In,
                default: None,
            },
        ],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    let from_db = Function {
        name: "log_event".to_string(),
        schema: "public".to_string(),
        arguments: vec![
            FunctionArg {
                name: Some("event_time".to_string()),
                data_type: "timestamp without time zone".to_string(),
                mode: ArgMode::In,
                default: None,
            },
            FunctionArg {
                name: Some("log_time".to_string()),
                data_type: "time without time zone".to_string(),
                mode: ArgMode::In,
                default: None,
            },
        ],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "Functions with timestamp/time params should match after normalization"
    );
}

#[test]
fn merge_grants_by_grantee_combines_privileges() {
    let mut grants = vec![
        Grant {
            grantee: "bob".to_string(),
            privileges: BTreeSet::from([Privilege::Select]),
            with_grant_option: false,
        },
        Grant {
            grantee: "bob".to_string(),
            privileges: BTreeSet::from([Privilege::Insert]),
            with_grant_option: false,
        },
    ];
    merge_grants_by_grantee(&mut grants);
    assert_eq!(grants.len(), 1);
    assert_eq!(
        grants[0].privileges,
        BTreeSet::from([Privilege::Select, Privilege::Insert])
    );
}

#[test]
fn merge_grants_preserves_different_grantees() {
    let mut grants = vec![
        Grant {
            grantee: "alice".to_string(),
            privileges: BTreeSet::from([Privilege::Select]),
            with_grant_option: false,
        },
        Grant {
            grantee: "bob".to_string(),
            privileges: BTreeSet::from([Privilege::Insert]),
            with_grant_option: false,
        },
    ];
    merge_grants_by_grantee(&mut grants);
    assert_eq!(grants.len(), 2);
}

#[test]
fn normalize_pg_type_strips_public_schema_prefix() {
    assert_eq!(normalize_pg_type("public.task_status"), "task_status");
    assert_eq!(normalize_pg_type("public.my_enum"), "my_enum");
    // Non-public schemas should be preserved
    assert_eq!(normalize_pg_type("auth.role_type"), "auth.role_type");
}

#[test]
fn normalize_pg_type_setof_strips_public_prefix_and_aliases() {
    assert_eq!(normalize_pg_type("SETOF public.customer"), "setof customer");
    assert_eq!(normalize_pg_type("setof customer"), "setof customer");
    assert_eq!(normalize_pg_type("SETOF public.CUSTOMER"), "setof customer");
    // Cross-schema SETOF preserves qualification
    assert_eq!(
        normalize_pg_type("SETOF auth.session"),
        "setof auth.session"
    );
    // Inner alias is canonicalized
    assert_eq!(normalize_pg_type("SETOF int4"), "setof integer");
}

#[test]
fn function_with_enum_param_converges() {
    let from_schema = Function {
        name: "process_task".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: Some("p_status".to_string()),
            data_type: "task_status".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    // Introspection returns public-qualified enum type
    let from_db = Function {
        name: "process_task".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: Some("p_status".to_string()),
            data_type: "public.task_status".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "plpgsql".to_string(),
        body: "BEGIN END;".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: vec![],
        comment: None,
    };

    assert!(
        from_schema.semantically_equals(&from_db),
        "Functions with public-qualified enum params should match after normalization"
    );
}

// --- gh#299: char(N)[] vs character[] in function-signature key ---

#[test]
fn function_signature_strips_array_element_typmod() {
    // PostgreSQL drops typmod from array-typed function arguments at storage
    // time: pg_proc.proargtypes stores element OID only, so `char(2)[]`
    // becomes `character[]` after introspection while the parser preserves
    // the user's `char(2)[]`. The signature key must match either form.
    let from_schema = Function {
        name: "f".to_string(),
        schema: "mrv".to_string(),
        arguments: vec![FunctionArg {
            name: Some("p".to_string()),
            data_type: "char(2)[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: Vec::new(),
        comment: None,
    };

    let from_db = Function {
        arguments: vec![FunctionArg {
            name: Some("p".to_string()),
            data_type: "character[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        ..from_schema.clone()
    };

    assert_eq!(
        from_schema.signature(),
        from_db.signature(),
        "char(2)[] and character[] must produce the same signature key"
    );
}

#[test]
fn function_signature_strips_varchar_array_typmod() {
    let from_schema = Function {
        name: "f".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: None,
            data_type: "varchar(10)[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: Vec::new(),
        comment: None,
    };

    let from_db = Function {
        arguments: vec![FunctionArg {
            name: None,
            data_type: "character varying[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        ..from_schema.clone()
    };

    assert_eq!(from_schema.signature(), from_db.signature());
}

#[test]
fn function_signature_strips_numeric_array_typmod() {
    let from_schema = Function {
        name: "f".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: None,
            data_type: "numeric(10,2)[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: Vec::new(),
        comment: None,
    };

    let from_db = Function {
        arguments: vec![FunctionArg {
            name: None,
            data_type: "numeric[]".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        ..from_schema.clone()
    };

    assert_eq!(from_schema.signature(), from_db.signature());
}

#[test]
fn function_signature_strips_scalar_typmod() {
    let from_schema = Function {
        name: "f".to_string(),
        schema: "public".to_string(),
        arguments: vec![FunctionArg {
            name: None,
            data_type: "numeric(10,2)".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        return_type: "void".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
        volatility: Volatility::Volatile,
        security: SecurityType::Invoker,
        config_params: vec![],
        owner: None,
        grants: Vec::new(),
        comment: None,
    };

    let from_db = Function {
        arguments: vec![FunctionArg {
            name: None,
            data_type: "numeric".to_string(),
            mode: ArgMode::In,
            default: None,
        }],
        ..from_schema.clone()
    };

    assert_eq!(from_schema.signature(), from_db.signature());
}

#[test]
fn function_arg_semantically_equals_scalar_typmod_alias() {
    // Sentinel for the convergence pair: parser-side `numeric(10,2)` vs
    // introspect-side `numeric` (pg_proc.proargtypes is OID-only).
    let parser_arg = FunctionArg {
        name: Some("amount".to_string()),
        data_type: "numeric(10,2)".to_string(),
        mode: ArgMode::In,
        default: None,
    };
    let introspect_arg = FunctionArg {
        name: Some("amount".to_string()),
        data_type: "numeric".to_string(),
        mode: ArgMode::In,
        default: None,
    };
    assert!(parser_arg.semantically_equals(&introspect_arg));
}

#[test]
fn function_arg_semantically_equals_array_typmod_alias() {
    let parser_arg = FunctionArg {
        name: Some("p".to_string()),
        data_type: "char(2)[]".to_string(),
        mode: ArgMode::In,
        default: None,
    };
    let introspect_arg = FunctionArg {
        name: Some("p".to_string()),
        data_type: "character[]".to_string(),
        mode: ArgMode::In,
        default: None,
    };
    assert!(parser_arg.semantically_equals(&introspect_arg));
}

#[test]
fn normalize_pg_type_strips_typmod() {
    assert_eq!(normalize_pg_type("char(2)[]"), "character[]");
    assert_eq!(normalize_pg_type("varchar(10)[]"), "character varying[]");
    assert_eq!(normalize_pg_type("numeric(10,2)[]"), "numeric[]");
    // Already-stripped forms canonicalize identically.
    assert_eq!(normalize_pg_type("character[]"), "character[]");
    assert_eq!(
        normalize_pg_type("character varying[]"),
        "character varying[]"
    );
    // Aliases without typmod still canonicalize.
    assert_eq!(normalize_pg_type("varchar[]"), "character varying[]");
    // Scalar typmod is also stripped: pg_proc.proargtypes / prorettype and
    // pg_aggregate.aggtranstype are OIDs with no typmod, so introspect-side
    // returns the bare type. Strip on the parser side so keys converge.
    assert_eq!(normalize_pg_type("char(2)"), "character");
    assert_eq!(normalize_pg_type("numeric(10,2)"), "numeric");
    assert_eq!(normalize_pg_type("varchar(255)"), "character varying");
}
