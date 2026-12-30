use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::model::{DefaultPrivilege, Grant, Privilege, Schema};
use crate::util::decode_role_name;

use super::{GrantObjectKind, MigrationOp};

#[derive(Default)]
struct EffectiveGrant {
    privileges: BTreeSet<Privilege>,
    grant_options: BTreeSet<Privilege>,
}

fn grant_changes(from: &EffectiveGrant, to: &EffectiveGrant) -> Vec<(Vec<Privilege>, bool, bool)> {
    let mut changes = Vec::new();
    let removed: Vec<_> = from
        .privileges
        .difference(&to.privileges)
        .cloned()
        .collect();
    if !removed.is_empty() {
        changes.push((removed, true, false));
    }
    let removed_options: Vec<_> = from
        .grant_options
        .difference(&to.grant_options)
        .filter(|privilege| to.privileges.contains(*privilege))
        .cloned()
        .collect();
    if !removed_options.is_empty() {
        changes.push((removed_options, true, true));
    }
    let added: Vec<_> = to
        .privileges
        .difference(&from.privileges)
        .filter(|privilege| !to.grant_options.contains(*privilege))
        .cloned()
        .collect();
    if !added.is_empty() {
        changes.push((added, false, false));
    }
    let added_options: Vec<_> = to
        .grant_options
        .difference(&from.grant_options)
        .cloned()
        .collect();
    if !added_options.is_empty() {
        changes.push((added_options, false, true));
    }
    changes
}

fn grants_by_grantee<'a>(
    grants: &'a [Grant],
    excluded_grant_roles: &HashSet<String>,
) -> BTreeMap<&'a str, EffectiveGrant> {
    let mut result: BTreeMap<&str, EffectiveGrant> = BTreeMap::new();
    for grant in grants {
        if !excluded_grant_roles.is_empty()
            && excluded_grant_roles.contains(&decode_role_name(&grant.grantee).to_lowercase())
        {
            continue;
        }
        let effective = result.entry(&grant.grantee).or_default();
        effective
            .privileges
            .extend(grant.privileges.iter().cloned());
        if grant.with_grant_option {
            effective
                .grant_options
                .extend(grant.privileges.iter().cloned());
        }
    }
    result
}

pub(super) fn diff_grants_for_object(
    from_grants: &[Grant],
    to_grants: &[Grant],
    object_kind: GrantObjectKind,
    schema: &str,
    name: &str,
    args: Option<&str>,
    excluded_grant_roles: &HashSet<String>,
) -> Vec<MigrationOp> {
    let mut ops = Vec::new();

    let from_by_grantee = grants_by_grantee(from_grants, excluded_grant_roles);
    let to_by_grantee = grants_by_grantee(to_grants, excluded_grant_roles);

    let args_owned = args.map(str::to_string);
    let revoke = |grantee: &str, privileges: Vec<Privilege>, revoke_grant_option: bool| {
        MigrationOp::RevokePrivileges {
            object_kind,
            schema: schema.to_string(),
            name: name.to_string(),
            args: args_owned.clone(),
            grantee: grantee.to_string(),
            privileges,
            revoke_grant_option,
        }
    };
    let grant = |grantee: &str, privileges: Vec<Privilege>, with_grant_option: bool| {
        MigrationOp::GrantPrivileges {
            object_kind,
            schema: schema.to_string(),
            name: name.to_string(),
            args: args_owned.clone(),
            grantee: grantee.to_string(),
            privileges,
            with_grant_option,
        }
    };

    let empty = EffectiveGrant::default();
    let grantees: BTreeSet<_> = from_by_grantee
        .keys()
        .chain(to_by_grantee.keys())
        .copied()
        .collect();
    for grantee in grantees {
        let from = from_by_grantee.get(grantee).unwrap_or(&empty);
        let to = to_by_grantee.get(grantee).unwrap_or(&empty);

        for (privileges, is_revoke, option) in grant_changes(from, to) {
            ops.push(if is_revoke {
                revoke(grantee, privileges, option)
            } else {
                grant(grantee, privileges, option)
            });
        }
    }

    ops
}

pub(super) fn create_grants_for_new_object(
    grants: &[Grant],
    object_kind: GrantObjectKind,
    schema: &str,
    name: &str,
    args: Option<&str>,
    excluded_grant_roles: &HashSet<String>,
) -> Vec<MigrationOp> {
    diff_grants_for_object(
        &[],
        grants,
        object_kind,
        schema,
        name,
        args,
        excluded_grant_roles,
    )
}

pub(super) fn diff_default_privileges(from: &Schema, to: &Schema) -> Vec<MigrationOp> {
    type DpKey = (String, Option<String>, String, String);

    fn dp_key(dp: &DefaultPrivilege) -> DpKey {
        (
            dp.target_role.clone(),
            dp.schema.clone(),
            dp.object_type.as_sql_str().to_string(),
            dp.grantee.clone(),
        )
    }

    let mut groups: BTreeMap<DpKey, (&DefaultPrivilege, EffectiveGrant, EffectiveGrant)> =
        BTreeMap::new();
    for (schema, is_from) in [(from, true), (to, false)] {
        for dp in &schema.default_privileges {
            let group = groups
                .entry(dp_key(dp))
                .or_insert_with(|| (dp, EffectiveGrant::default(), EffectiveGrant::default()));
            let effective = if is_from { &mut group.1 } else { &mut group.2 };
            effective.privileges.extend(dp.privileges.iter().cloned());
            if dp.with_grant_option {
                effective
                    .grant_options
                    .extend(dp.privileges.iter().cloned());
            }
        }
    }

    let mut ops = Vec::new();
    for (_, (dp, from_grant, to_grant)) in groups {
        for (privileges, revoke, with_grant_option) in grant_changes(&from_grant, &to_grant) {
            ops.push(MigrationOp::AlterDefaultPrivileges {
                target_role: dp.target_role.clone(),
                schema: dp.schema.clone(),
                object_type: dp.object_type.clone(),
                grantee: dp.grantee.clone(),
                privileges,
                with_grant_option,
                revoke,
            });
        }
    }
    ops
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};

    use crate::diff::GrantObjectKind;
    use crate::model::{Grant, Privilege};

    use super::diff_grants_for_object;

    #[test]
    fn compares_each_privilege_across_duplicate_grants() {
        use crate::diff::MigrationOp;
        use Privilege::{Insert, Select, Update};

        let grant = |privileges, with_grant_option| Grant {
            grantee: "reader".to_string(),
            privileges,
            with_grant_option,
        };
        let from = vec![
            grant(BTreeSet::from([Select, Insert]), true),
            grant(BTreeSet::from([Select]), false),
        ];
        let to = vec![
            grant(BTreeSet::from([Select]), false),
            grant(BTreeSet::from([Insert, Update]), true),
            grant(BTreeSet::from([Insert]), false),
        ];
        let diff = |from: &[Grant], to: &[Grant]| {
            diff_grants_for_object(
                from,
                to,
                GrantObjectKind::Table,
                "public",
                "items",
                None,
                &HashSet::new(),
            )
        };
        let ops = diff(&from, &to);
        assert_eq!(ops.len(), 2, "{ops:?}");
        assert!(ops.iter().any(|op| matches!(op,
            MigrationOp::RevokePrivileges { privileges, revoke_grant_option: true, .. }
            if privileges == &[Select]
        )));
        assert!(ops.iter().any(|op| matches!(op,
            MigrationOp::GrantPrivileges { privileges, with_grant_option: true, .. }
            if privileges == &[Update]
        )));
        let mut reversed = to.clone();
        reversed.reverse();
        assert!(diff(&to, &reversed).is_empty());
        assert!(diff(&reversed, &to).is_empty());
        let created = diff(&[], &to);
        assert_eq!(created.len(), 2, "{created:?}");
        assert!(created.iter().any(|op| matches!(op,
            MigrationOp::GrantPrivileges { privileges, with_grant_option: false, .. }
            if privileges == &[Select]
        )));
        assert!(created.iter().any(|op| matches!(op,
            MigrationOp::GrantPrivileges { privileges, with_grant_option: true, .. }
            if privileges == &[Insert, Update]
        )));
    }

    #[test]
    fn owner_grants_in_db_cause_spurious_revoke() {
        let owner_grant = Grant {
            grantee: "postgres".to_string(),
            privileges: BTreeSet::from([
                Privilege::Select,
                Privilege::Insert,
                Privilege::Update,
                Privilege::Delete,
            ]),
            with_grant_option: false,
        };
        let app_grant = Grant {
            grantee: "app_user".to_string(),
            privileges: BTreeSet::from([Privilege::Select]),
            with_grant_option: false,
        };

        let from_grants = vec![owner_grant, app_grant.clone()];
        let to_grants = vec![app_grant];

        let ops = diff_grants_for_object(
            &from_grants,
            &to_grants,
            GrantObjectKind::Table,
            "public",
            "users",
            None,
            &HashSet::new(),
        );

        assert!(
            !ops.is_empty(),
            "Without owner filtering, spurious REVOKE ops should be generated"
        );
    }

    #[test]
    fn excluded_owner_role_prevents_spurious_revoke() {
        let owner_grant = Grant {
            grantee: "postgres".to_string(),
            privileges: BTreeSet::from([
                Privilege::Select,
                Privilege::Insert,
                Privilege::Update,
                Privilege::Delete,
            ]),
            with_grant_option: false,
        };
        let app_grant = Grant {
            grantee: "app_user".to_string(),
            privileges: BTreeSet::from([Privilege::Select]),
            with_grant_option: false,
        };

        let from_grants = vec![owner_grant, app_grant.clone()];
        let to_grants = vec![app_grant];

        let excluded = HashSet::from(["postgres".to_string()]);
        let ops = diff_grants_for_object(
            &from_grants,
            &to_grants,
            GrantObjectKind::Table,
            "public",
            "users",
            None,
            &excluded,
        );

        assert!(
            ops.is_empty(),
            "Owner role should be filtered out, leaving no diff"
        );
    }
}
