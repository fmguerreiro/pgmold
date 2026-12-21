use crate::diff::{compute_diff, MigrationOp};
use crate::filter::filter_by_target_schemas;
use crate::pg::connection::PgConnection;
use crate::pg::introspect::introspect_schema;
use crate::provider::load_schema_from_sources;
use crate::util::Result;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DriftReport {
    pub has_drift: bool,
    pub expected_fingerprint: String,
    pub actual_fingerprint: String,
    #[serde(skip_serializing)]
    pub differences: Vec<MigrationOp>,
}

pub async fn detect_drift(
    schema_sources: &[String],
    conn: &PgConnection,
    target_schemas: &[String],
) -> Result<DriftReport> {
    let expected = load_schema_from_sources(schema_sources)?;
    let expected = filter_by_target_schemas(&expected, target_schemas);
    let actual = introspect_schema(conn, target_schemas, false).await?;

    let expected_fingerprint = expected.fingerprint();
    let actual_fingerprint = actual.fingerprint();
    // ⚠ Fingerprints can diverge due to normalization gaps between parsed and
    // introspected schemas even when the schemas are semantically identical.
    // Use diff operations as the source of truth for drift detection.
    let differences = compute_diff(&actual, &expected);
    let has_drift = !differences.is_empty();

    Ok(DriftReport {
        has_drift,
        expected_fingerprint,
        actual_fingerprint,
        differences,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Column, PgType, QualifiedName, Table};
    use std::collections::BTreeMap;

    #[test]
    fn drift_report_no_drift_when_differences_empty() {
        let report = DriftReport {
            has_drift: false,
            expected_fingerprint: "abc123".to_string(),
            actual_fingerprint: "def456".to_string(),
            differences: vec![],
        };

        assert!(!report.has_drift);
        assert_eq!(report.expected_fingerprint, "abc123");
        assert_eq!(report.actual_fingerprint, "def456");
        assert!(report.differences.is_empty());
    }

    #[test]
    fn drift_report_with_differences() {
        let mut table = Table {
            name: "users".to_string(),
            schema: "public".to_string(),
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
        table.columns.insert(
            "email".to_string(),
            Column {
                name: "email".to_string(),
                data_type: PgType::Text,
                nullable: true,
                default: None,
                comment: None,
                generated: None,
            },
        );

        let differences = vec![MigrationOp::AddColumn {
            table: QualifiedName::new("public", "users"),
            column: table.columns.get("email").unwrap().clone(),
        }];

        let report = DriftReport {
            has_drift: true,
            expected_fingerprint: "abc".to_string(),
            actual_fingerprint: "xyz".to_string(),
            differences,
        };

        assert!(report.has_drift);
        assert_eq!(report.differences.len(), 1);
    }
}
