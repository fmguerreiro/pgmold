// TODO: replace the `_ =>` wildcards on `PartitionBound` in this file with
// explicit variant listings. Test-only assertions; low priority but tracked
// with the same follow-up as parser/sequences.rs and parser/util.rs.
#![allow(clippy::wildcard_enum_match_arm)]

use super::*;
use std::collections::{BTreeMap, BTreeSet};

use super::tables::detect_serial_type;

#[test]
fn policy_roles_follow_postgres_identifier_case() {
    let schema = parse_sql_string_with_strict(
        r#"CREATE TABLE items (id integer);
           CREATE POLICY p ON items TO MixedCase, "MixedCase", "a""b",
               CURRENT_ROLE, CURRENT_USER, SESSION_USER USING (true);"#,
        true,
    )
    .unwrap();
    let policy = &schema.tables["public.items"].policies[0];
    assert_eq!(
        policy.roles,
        [
            "mixedcase",
            "MixedCase",
            "a\"b",
            "current_role",
            "current_user",
            "session_user",
        ]
    );
}

#[test]
fn public_and_named_public_are_distinct_in_policies_and_default_privileges() {
    let schema = parse_sql_string_with_strict(
        r#"CREATE TABLE items (id integer);
           CREATE POLICY p ON items TO "PUBLIC" USING (true);
           ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO PUBLIC;
           ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO "PUBLIC";"#,
        true,
    )
    .unwrap();
    let roles = &schema.tables["public.items"].policies[0].roles;
    assert_eq!(roles.as_slice(), ["\0PUBLIC".to_string()]);
    let grantees: BTreeSet<_> = schema
        .default_privileges
        .iter()
        .map(|grant| grant.grantee.as_str())
        .collect();
    assert_eq!(grantees, BTreeSet::from(["PUBLIC", "\0PUBLIC"]));
}

#[test]
fn policy_public_pseudo_role_discards_other_roles() {
    let schema = parse_sql_string(
        r#"CREATE TABLE items (id integer);
           CREATE POLICY p ON items TO reader, PUBLIC, "PUBLIC" USING (true);"#,
    )
    .unwrap();
    assert_eq!(schema.tables["public.items"].policies[0].roles, ["public"]);
}

#[test]
fn policy_without_roles_defaults_to_public() {
    let schema = parse_sql_string_with_strict(
        "CREATE TABLE items (id integer); CREATE POLICY p ON items USING (true);",
        true,
    )
    .unwrap();
    assert_eq!(schema.tables["public.items"].policies[0].roles, ["public"]);
}

#[test]
fn quoted_names_and_default_privileges_survive_placeholder_restoration() {
    let schema = parse_sql_string(
        r#"CREATE TABLE public."items" (id integer);
           CREATE TABLE public."_PQ0_" (id integer);
           CREATE TABLE public.__pgmold_adp_0__ (id integer);
           ALTER DEFAULT PRIVILEGES FOR ROLE "DataOwner" GRANT SELECT ON TABLES TO "DataReader";"#,
    )
    .unwrap();

    assert!(schema.tables.contains_key("public.items"));
    assert!(schema.tables.contains_key("public._PQ0_"));
    assert!(schema.tables.contains_key("public.__pgmold_adp_0__"));
    let [grant] = schema.default_privileges.as_slice() else {
        panic!("expected one default grant");
    };
    assert_eq!(
        (&*grant.target_role, &*grant.grantee),
        ("DataOwner", "DataReader")
    );
}

#[test]
fn explicit_current_role_revokes_implicit_default_grant() {
    let schema = parse_sql_string(
        "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO reader;
         ALTER DEFAULT PRIVILEGES FOR ROLE \"CURRENT_ROLE\" GRANT SELECT ON TABLES TO reader;
         ALTER DEFAULT PRIVILEGES FOR ROLE CURRENT_ROLE REVOKE SELECT ON TABLES FROM reader;",
    )
    .unwrap();
    let expected = parse_sql_string(
        "ALTER DEFAULT PRIVILEGES FOR ROLE \"CURRENT_ROLE\" GRANT SELECT ON TABLES TO reader;",
    )
    .unwrap();
    assert_eq!(schema.default_privileges, expected.default_privileges);
}

#[test]
fn rejects_nul_in_role_name() {
    let error =
        parse_sql_string("CREATE TABLE items (id integer); GRANT SELECT ON items TO \"\0PUBLIC\";")
            .unwrap_err();
    assert!(error.to_string().contains("SQL input contains a NUL byte"));
}

#[test]
fn grants_preserve_options_adjacent_to_a_quoted_recipient() {
    let schema = parse_sql_string_with_strict(
        r#"CREATE TABLE items (id integer);
           GRANT SELECT ON items TO "reader"WITH GRANT OPTION;
           GRANT UPDATE ON ALL TABLES IN SCHEMA public TO "reader"WITH GRANT OPTION;
           REVOKE GRANT OPTION FOR UPDATE ON ALL TABLES IN SCHEMA public FROM "reader"RESTRICT;"#,
        true,
    )
    .unwrap();
    let rights: BTreeSet<_> = schema.tables["public.items"]
        .grants
        .iter()
        .flat_map(|grant| {
            grant
                .privileges
                .iter()
                .map(move |privilege| (grant.grantee.as_str(), privilege, grant.with_grant_option))
        })
        .collect();
    assert_eq!(
        rights,
        BTreeSet::from([
            ("reader", &Privilege::Select, true),
            ("reader", &Privilege::Update, false)
        ])
    );
}

#[test]
fn group_keyword_does_not_change_grant_recipient() {
    let schema = parse_sql_string(
        r#"CREATE TABLE items (id integer);
           GRANT SELECT, UPDATE ON items TO reader, GROUP writers, GROUP "Mixed Group";
           REVOKE UPDATE ON ALL TABLES IN SCHEMA public FROM GROUP writers;"#,
    )
    .unwrap();

    let grants = &schema.tables["public.items"].grants;
    let privileges = |role| {
        &grants
            .iter()
            .find(|grant| grant.grantee == role)
            .unwrap()
            .privileges
    };
    assert_eq!(
        *privileges("reader"),
        BTreeSet::from([Privilege::Select, Privilege::Update])
    );
    assert_eq!(*privileges("writers"), BTreeSet::from([Privilege::Select]));
    assert_eq!(
        *privileges("Mixed Group"),
        BTreeSet::from([Privilege::Select, Privilege::Update])
    );
}

#[test]
fn parse_extension() {
    let sql = r#"
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.extensions.len(), 2);
    assert!(schema.extensions.contains_key("uuid-ossp"));
    assert!(schema.extensions.contains_key("pgcrypto"));

    let uuid_ext = &schema.extensions["uuid-ossp"];
    assert_eq!(uuid_ext.name, "uuid-ossp");
}

#[test]
fn plpgsql_extension_skipped_during_parse() {
    let sql = r#"
CREATE EXTENSION IF NOT EXISTS plpgsql;
CREATE EXTENSION IF NOT EXISTS "plpgsql";
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.extensions.len(), 1);
    assert!(schema.extensions.contains_key("uuid-ossp"));
    assert!(!schema.extensions.contains_key("plpgsql"));
}

#[test]
fn parse_create_schema() {
    let sql = r#"
CREATE SCHEMA IF NOT EXISTS "myschema";
CREATE SCHEMA auth;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.schemas.len(), 2);
    assert!(schema.schemas.contains_key("myschema"));
    assert!(schema.schemas.contains_key("auth"));

    let myschema = &schema.schemas["myschema"];
    assert_eq!(myschema.name, "myschema");
}

#[test]
fn parse_simple_view() {
    let sql = r#"
CREATE TABLE users (
id BIGINT NOT NULL PRIMARY KEY,
email VARCHAR(255) NOT NULL,
active BOOLEAN NOT NULL DEFAULT true
);

CREATE VIEW active_users AS
SELECT id, email FROM users WHERE active = true;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.views.len(), 1);
    assert!(schema.views.contains_key("public.active_users"));

    let view = &schema.views["public.active_users"];
    assert_eq!(view.name, "active_users");
    assert!(!view.materialized);
    assert!(view.query.contains("SELECT"));
}

#[test]
fn parse_materialized_view() {
    let sql = r#"
CREATE TABLE orders (
id BIGINT NOT NULL PRIMARY KEY,
amount BIGINT NOT NULL,
created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE MATERIALIZED VIEW order_totals AS
SELECT DATE(created_at) as day, SUM(amount) as total
FROM orders
GROUP BY DATE(created_at);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.views.len(), 1);
    assert!(schema.views.contains_key("public.order_totals"));

    let view = &schema.views["public.order_totals"];
    assert_eq!(view.name, "order_totals");
    assert!(view.materialized);
}

#[test]
fn parse_simple_schema() {
    let sql = r#"
CREATE TYPE user_role AS ENUM ('admin', 'user', 'guest');

CREATE TABLE users (
id BIGINT NOT NULL,
email VARCHAR(255) NOT NULL,
role user_role NOT NULL DEFAULT 'guest',
created_at TIMESTAMP WITH TIME ZONE NOT NULL,
PRIMARY KEY (id)
);

CREATE UNIQUE INDEX users_email_idx ON users (email);

CREATE TABLE posts (
id BIGINT NOT NULL,
user_id BIGINT NOT NULL,
title TEXT NOT NULL,
content TEXT,
PRIMARY KEY (id),
CONSTRAINT posts_user_id_fkey FOREIGN KEY (user_id)
    REFERENCES users (id) ON DELETE CASCADE
);

CREATE INDEX posts_user_id_idx ON posts (user_id);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.enums.len(), 1);
    assert!(schema.enums.contains_key("public.user_role"));
    assert_eq!(
        schema.enums["public.user_role"].values,
        vec!["admin", "user", "guest"]
    );

    assert_eq!(schema.tables.len(), 2);
    assert!(schema.tables.contains_key("public.users"));
    assert!(schema.tables.contains_key("public.posts"));

    let users = &schema.tables["public.users"];
    assert_eq!(users.columns.len(), 4);
    assert!(users.primary_key.is_some());
    assert_eq!(users.primary_key.as_ref().unwrap().columns, vec!["id"]);
    assert_eq!(users.indexes.len(), 1);
    assert!(users.indexes[0].unique);

    let posts = &schema.tables["public.posts"];
    assert_eq!(posts.columns.len(), 4);
    assert_eq!(posts.foreign_keys.len(), 1);
    assert_eq!(posts.foreign_keys[0].name, "posts_user_id_fkey");
    assert_eq!(posts.foreign_keys[0].on_delete, ReferentialAction::Cascade);
}

#[test]
fn parse_check_constraint() {
    let sql = r#"
CREATE TABLE products (
id BIGINT NOT NULL PRIMARY KEY,
price BIGINT NOT NULL,
quantity INTEGER NOT NULL,
CONSTRAINT price_positive CHECK (price > 0),
CONSTRAINT quantity_non_negative CHECK (quantity >= 0)
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let products = &schema.tables["public.products"];
    assert_eq!(products.check_constraints.len(), 2);

    let price_check = products
        .check_constraints
        .iter()
        .find(|c| c.name == "price_positive")
        .expect("price_positive constraint should exist");
    assert_eq!(price_check.expression, "price > 0");

    let quantity_check = products
        .check_constraints
        .iter()
        .find(|c| c.name == "quantity_non_negative")
        .expect("quantity_non_negative constraint should exist");
    assert_eq!(quantity_check.expression, "quantity >= 0");
}

#[test]
fn parses_qualified_table_name() {
    let sql = "CREATE TABLE auth.users (id INTEGER PRIMARY KEY);";
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("auth.users").unwrap();
    assert_eq!(table.schema, "auth");
    assert_eq!(table.name, "users");
}

#[test]
fn parses_unqualified_table_defaults_to_public() {
    let sql = "CREATE TABLE users (id INTEGER PRIMARY KEY);";
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.schema, "public");
    assert_eq!(table.name, "users");
    assert!(
        table.primary_key.is_some(),
        "PRIMARY KEY should be detected"
    );
    assert_eq!(
        table.primary_key.as_ref().unwrap().columns,
        vec!["id".to_string()]
    );
}

#[test]
fn parses_cross_schema_foreign_key() {
    let sql = r#"
        CREATE TABLE public.orders (
            id INTEGER PRIMARY KEY,
            user_id INTEGER,
            FOREIGN KEY (user_id) REFERENCES auth.users(id)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.orders").unwrap();
    let fk = &table.foreign_keys[0];
    assert_eq!(fk.referenced_schema, "auth");
    assert_eq!(fk.referenced_table, "users");
}

#[test]
fn parses_qualified_view_name() {
    let sql =
        "CREATE VIEW reporting.active_users AS SELECT * FROM public.users WHERE active = true;";
    let schema = parse_sql_string(sql).unwrap();
    let view = schema.views.get("reporting.active_users").unwrap();
    assert_eq!(view.schema, "reporting");
    assert_eq!(view.name, "active_users");
}

#[test]
fn parses_qualified_function_name() {
    let sql = r#"
        CREATE FUNCTION utils.add_one(x INTEGER) RETURNS INTEGER
        LANGUAGE SQL AS $$ SELECT x + 1 $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("utils.add_one(integer)").unwrap();
    assert_eq!(func.schema, "utils");
    assert_eq!(func.name, "add_one");
}

#[test]
fn parses_function_with_set_search_path() {
    let sql = r#"
        CREATE OR REPLACE FUNCTION auth.custom_access_token_hook(event jsonb)
        RETURNS jsonb
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = auth, pg_temp, public
        AS $$
        BEGIN
            RETURN event;
        END;
        $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("auth.custom_access_token_hook(jsonb)")
        .unwrap();
    assert_eq!(func.schema, "auth");
    assert_eq!(func.name, "custom_access_token_hook");
    assert_eq!(func.language, "plpgsql");
    assert_eq!(func.security, SecurityType::Definer);
    assert_eq!(func.config_params.len(), 1);
    assert_eq!(func.config_params[0].0, "search_path");
    assert_eq!(func.config_params[0].1, "auth, pg_temp, public");
}

#[test]
fn parses_function_with_set_from_current() {
    let sql = r#"
        CREATE FUNCTION public.test_func() RETURNS void
        LANGUAGE plpgsql
        SET timezone FROM CURRENT
        AS $$ BEGIN END; $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.test_func()").unwrap();
    assert_eq!(func.config_params.len(), 1);
    assert_eq!(func.config_params[0].0, "timezone");
    assert_eq!(func.config_params[0].1, "FROM CURRENT");
}

#[test]
fn parses_function_with_security_invoker() {
    let sql = r#"
        CREATE FUNCTION public.safe_func() RETURNS INTEGER
        LANGUAGE sql SECURITY INVOKER
        AS $$ SELECT 1 $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.safe_func()").unwrap();
    assert_eq!(func.security, SecurityType::Invoker);
}

#[test]
fn parses_function_without_security_defaults_to_invoker() {
    let sql = r#"
        CREATE FUNCTION public.default_func() RETURNS INTEGER
        LANGUAGE sql AS $$ SELECT 1 $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.default_func()").unwrap();
    assert_eq!(func.security, SecurityType::Invoker);
}

#[test]
fn parses_alter_function_owner_to() {
    let sql = r#"
        CREATE FUNCTION auth.hook() RETURNS void LANGUAGE sql AS $$ SELECT 1 $$;
        ALTER FUNCTION auth.hook() OWNER TO supabase_auth_admin;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("auth.hook()").unwrap();
    assert_eq!(func.owner, Some("supabase_auth_admin".to_string()));
}

#[test]
fn parses_alter_type_owner_to() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user', 'guest');
        ALTER TYPE user_role OWNER TO enum_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.owner, Some("enum_owner".to_string()));
}

#[test]
fn parses_alter_domain_owner_to() {
    let sql = r#"
        CREATE DOMAIN email AS TEXT;
        ALTER DOMAIN email OWNER TO domain_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let domain = schema.domains.get("public.email").unwrap();
    assert_eq!(domain.owner, Some("domain_owner".to_string()));
}

#[test]
fn parses_alter_table_owner_to() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        ALTER TABLE users OWNER TO table_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.owner, Some("table_owner".to_string()));
}

#[test]
fn parses_alter_view_owner_to() {
    let sql = r#"
        CREATE TABLE base (id INTEGER);
        CREATE VIEW user_view AS SELECT id FROM base;
        ALTER VIEW user_view OWNER TO view_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let view = schema.views.get("public.user_view").unwrap();
    assert_eq!(view.owner, Some("view_owner".to_string()));
}

#[test]
fn parses_alter_sequence_owner_to() {
    let sql = r#"
        CREATE SEQUENCE user_id_seq;
        ALTER SEQUENCE user_id_seq OWNER TO seq_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let sequence = schema.sequences.get("public.user_id_seq").unwrap();
    assert_eq!(sequence.owner, Some("seq_owner".to_string()));
}

#[test]
fn owner_roundtrip_preserves_table_owner() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        ALTER TABLE users OWNER TO test_owner;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(
        schema.tables.get("public.users").unwrap().owner,
        Some("test_owner".to_string())
    );

    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    assert_eq!(
        reparsed.tables.get("public.users").unwrap().owner,
        Some("test_owner".to_string()),
        "Owner should be preserved after roundtrip"
    );
}

#[test]
fn parses_qualified_enum_name() {
    let sql = "CREATE TYPE auth.role AS ENUM ('admin', 'user');";
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("auth.role").unwrap();
    assert_eq!(enum_type.schema, "auth");
    assert_eq!(enum_type.name, "role");
}

#[test]
fn parses_simple_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
RETURN NEW;
END;
$$;

CREATE TRIGGER audit_trigger
AFTER INSERT ON users
FOR EACH ROW
EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.triggers.len(), 1);

    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.name, "audit_trigger");
    assert_eq!(trigger.target_schema, "public");
    assert_eq!(trigger.target_name, "users");
    assert_eq!(trigger.timing, TriggerTiming::After);
    assert_eq!(trigger.events, vec![TriggerEvent::Insert]);
    assert!(trigger.for_each_row);
    assert_eq!(trigger.function_name, "audit_fn");
}

#[test]
fn parses_trigger_with_update_of_columns() {
    let sql = r#"
CREATE FUNCTION notify_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER notify_email_change
BEFORE UPDATE OF email, name ON users
FOR EACH ROW
EXECUTE FUNCTION notify_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema
        .triggers
        .get("public.users.notify_email_change")
        .unwrap();

    assert_eq!(trigger.timing, TriggerTiming::Before);
    assert_eq!(trigger.events, vec![TriggerEvent::Update]);
    assert_eq!(trigger.update_columns, vec!["email", "name"]);
}

#[test]
fn parses_trigger_with_quoted_update_of_columns() {
    let sql = r#"
CREATE TABLE "public"."suppliers" ("id" BIGINT PRIMARY KEY, "methodology_mode" TEXT);
CREATE FUNCTION "public"."check_supplier_methodology_mode"() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER "on_supplier_methodology_mode"
AFTER UPDATE OF "methodology_mode" ON "public"."suppliers"
FOR EACH ROW
EXECUTE FUNCTION "public"."check_supplier_methodology_mode"();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema
        .triggers
        .get("public.suppliers.on_supplier_methodology_mode")
        .unwrap();

    assert_eq!(trigger.update_columns, vec!["methodology_mode"]);

    let ops = vec![crate::diff::MigrationOp::CreateTrigger(trigger.clone())];
    let sql = crate::pg::sqlgen::generate_sql(&ops);
    assert_eq!(sql.len(), 1);
    assert!(
        sql[0].contains(r#"UPDATE OF "methodology_mode""#),
        "Expected single-quoted column, got: {}",
        sql[0]
    );
    assert!(
        !sql[0].contains(r#""""methodology_mode""""#),
        "Column should not be triple-quoted"
    );
}

#[test]
fn parses_trigger_with_multiple_events() {
    let sql = r#"
CREATE FUNCTION log_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER log_changes
AFTER INSERT OR UPDATE OR DELETE ON orders
FOR EACH ROW
EXECUTE FUNCTION log_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.orders.log_changes").unwrap();

    assert_eq!(trigger.events.len(), 3);
    assert!(trigger.events.contains(&TriggerEvent::Insert));
    assert!(trigger.events.contains(&TriggerEvent::Update));
    assert!(trigger.events.contains(&TriggerEvent::Delete));
}

#[test]
fn parses_trigger_with_when_clause() {
    let sql = r#"
CREATE FUNCTION check_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER check_amount
BEFORE INSERT ON orders
FOR EACH ROW
WHEN (NEW.amount > 1000)
EXECUTE FUNCTION check_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.orders.check_amount").unwrap();

    assert!(trigger.when_clause.is_some());
    assert!(trigger.when_clause.as_ref().unwrap().contains("amount"));
}

#[test]
fn parses_trigger_for_each_statement() {
    let sql = r#"
CREATE FUNCTION batch_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;

CREATE TRIGGER batch_notify
AFTER INSERT ON events
FOR EACH STATEMENT
EXECUTE FUNCTION batch_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.events.batch_notify").unwrap();

    assert!(!trigger.for_each_row);
}

#[test]
fn parses_instead_of_trigger_on_view() {
    let sql = r#"
CREATE VIEW active_users AS SELECT * FROM users WHERE active = true;

CREATE FUNCTION insert_active_user_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
INSERT INTO users (name, active) VALUES (NEW.name, true);
RETURN NEW;
END;
$$;

CREATE TRIGGER insert_active_user
INSTEAD OF INSERT ON active_users
FOR EACH ROW
EXECUTE FUNCTION insert_active_user_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.triggers.len(), 1);

    let trigger = schema
        .triggers
        .get("public.active_users.insert_active_user")
        .unwrap();
    assert_eq!(trigger.name, "insert_active_user");
    assert_eq!(trigger.target_schema, "public");
    assert_eq!(trigger.target_name, "active_users");
    assert_eq!(trigger.timing, TriggerTiming::InsteadOf);
    assert_eq!(trigger.events, vec![TriggerEvent::Insert]);
    assert!(trigger.for_each_row);
    assert!(trigger.when_clause.is_none());
    assert_eq!(trigger.function_name, "insert_active_user_fn");
}

#[test]
fn parses_trigger_with_string_literal_args() {
    // Reproduces the pagila film_fulltext_trigger pattern where EXECUTE FUNCTION
    // receives string literal arguments, not bare identifiers.
    let sql = r#"
CREATE TRIGGER film_fulltext_trigger
BEFORE INSERT OR UPDATE ON public.film
FOR EACH ROW
EXECUTE FUNCTION tsvector_update_trigger('fulltext', 'pg_catalog.english', 'title', 'description');
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema
        .triggers
        .get("public.film.film_fulltext_trigger")
        .unwrap();

    assert_eq!(trigger.name, "film_fulltext_trigger");
    assert_eq!(trigger.function_schema, "pg_catalog");
    assert_eq!(trigger.function_name, "tsvector_update_trigger");
    assert_eq!(
        trigger.function_args,
        vec![
            "'fulltext'",
            "'pg_catalog.english'",
            "'title'",
            "'description'"
        ]
    );
}

#[test]
fn unqualified_builtin_trigger_function_resolves_to_pg_catalog() {
    let sql = r#"
CREATE TABLE public.docs (id serial PRIMARY KEY, body text);

CREATE TRIGGER redundant_guard
BEFORE UPDATE ON public.docs
FOR EACH ROW
EXECUTE FUNCTION suppress_redundant_updates_trigger();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.docs.redundant_guard").unwrap();
    assert_eq!(trigger.function_schema, "pg_catalog");
    assert_eq!(trigger.function_name, "suppress_redundant_updates_trigger");
}

#[test]
fn qualified_trigger_function_schema_is_preserved() {
    let sql = r#"
CREATE TABLE public.t (id int);

CREATE FUNCTION public.last_updated() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER last_updated
BEFORE UPDATE ON public.t
FOR EACH ROW
EXECUTE FUNCTION public.last_updated();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.t.last_updated").unwrap();
    assert_eq!(trigger.function_schema, "public");
    assert_eq!(trigger.function_name, "last_updated");
}

#[test]
fn unqualified_non_builtin_trigger_function_defaults_to_public() {
    let sql = r#"
CREATE TABLE public.t (id int);

CREATE FUNCTION public.my_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER my_trigger
BEFORE UPDATE ON public.t
FOR EACH ROW
EXECUTE FUNCTION my_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.t.my_trigger").unwrap();
    assert_eq!(trigger.function_schema, "public");
    assert_eq!(trigger.function_name, "my_fn");
}

#[test]
fn instead_of_trigger_rejects_for_each_statement() {
    let sql = r#"
CREATE VIEW active_users AS SELECT * FROM users WHERE active = true;

CREATE FUNCTION insert_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER bad_trigger
INSTEAD OF INSERT ON active_users
FOR EACH STATEMENT
EXECUTE FUNCTION insert_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("must be FOR EACH ROW"), "Error: {err}");
}

#[test]
fn instead_of_trigger_rejects_when_clause() {
    let sql = r#"
CREATE VIEW active_users AS SELECT * FROM users WHERE active = true;

CREATE FUNCTION insert_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;

CREATE TRIGGER bad_trigger
INSTEAD OF INSERT ON active_users
FOR EACH ROW
WHEN (NEW.id > 0)
EXECUTE FUNCTION insert_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("cannot have a WHEN clause"), "Error: {err}");
}

#[test]
fn parse_create_sequence_minimal() {
    let sql = "CREATE SEQUENCE users_id_seq;";
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.sequences.contains_key("public.users_id_seq"));
    let seq = schema.sequences.get("public.users_id_seq").unwrap();
    assert_eq!(seq.name, "users_id_seq");
    assert_eq!(seq.schema, "public");
}

#[test]
fn parse_create_sequence_with_schema() {
    let sql = "CREATE SEQUENCE auth.counter_seq;";
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.sequences.contains_key("auth.counter_seq"));
}

#[test]
fn parse_create_sequence_with_data_type() {
    let sql = "CREATE SEQUENCE myschema.counter_seq AS bigint;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("myschema.counter_seq").unwrap();
    assert_eq!(seq.data_type, SequenceDataType::BigInt);
}

#[test]
fn parse_create_sequence_with_start() {
    let sql = "CREATE SEQUENCE myschema.counter_seq START WITH 100;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("myschema.counter_seq").unwrap();
    assert_eq!(seq.start, Some(100));
}

#[test]
fn parse_create_sequence_with_increment() {
    let sql = "CREATE SEQUENCE myschema.counter_seq INCREMENT BY 5;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("myschema.counter_seq").unwrap();
    assert_eq!(seq.increment, Some(5));
}

#[test]
fn parse_create_sequence_owned_by() {
    let sql = "CREATE SEQUENCE public.users_id_seq OWNED BY public.users.id;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.users_id_seq").unwrap();
    let owner = seq.owned_by.as_ref().unwrap();
    assert_eq!(owner.table_schema, "public");
    assert_eq!(owner.table_name, "users");
    assert_eq!(owner.column_name, "id");
}

#[test]
fn parse_create_sequence_with_negative_start() {
    let sql = "CREATE SEQUENCE test.desc_seq START WITH -1;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("test.desc_seq").unwrap();
    assert_eq!(seq.start, Some(-1));
}

#[test]
fn parse_create_sequence_with_negative_increment() {
    let sql = "CREATE SEQUENCE test.desc_seq INCREMENT BY -1;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("test.desc_seq").unwrap();
    assert_eq!(seq.increment, Some(-1));
}

#[test]
fn parse_create_sequence_with_negative_minvalue() {
    let sql = "CREATE SEQUENCE test.desc_seq MINVALUE -1000;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("test.desc_seq").unwrap();
    assert_eq!(seq.min_value, Some(-1000));
}

#[test]
fn parse_create_sequence_descending_defaults() {
    let sql = "CREATE SEQUENCE public.desc_seq INCREMENT BY -1;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.desc_seq").unwrap();
    assert_eq!(seq.increment, Some(-1));
    assert_eq!(seq.min_value, Some(-2147483648));
    assert_eq!(seq.max_value, Some(-1));
    assert_eq!(seq.start, Some(-1));
}

#[test]
fn parse_sequence_postgresql_order() {
    // PostgreSQL order: INCREMENT BY before START WITH
    let sql = "CREATE SEQUENCE seq INCREMENT BY 1 START WITH 1;";
    let result = parse_sql_string(sql);
    assert!(result.is_ok(), "PostgreSQL order should work: {result:?}");
}

#[test]
fn parse_alter_sequence_not_supported() {
    // sqlparser doesn't support ALTER SEQUENCE
    let sql = r#"ALTER SEQUENCE "public"."seq" OWNED BY "public"."users"."id";"#;
    let result = parse_sql_string(sql);
    // ALTER SEQUENCE is preprocessed out, so should parse OK (empty schema)
    assert!(result.is_ok());
}

#[test]
fn parse_create_sequence_full_options_with_owned_by() {
    // Full sequence with all options including OWNED BY inline
    let sql = r#"CREATE SEQUENCE "public"."user_id_seq" AS bigint INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START WITH 1 CACHE 1 OWNED BY "public"."users"."id";"#;
    let result = parse_sql_string(sql);
    assert!(
        result.is_ok(),
        "Full CREATE SEQUENCE should parse: {result:?}"
    );
    let schema = result.unwrap();
    let seq = schema.sequences.get("public.user_id_seq").unwrap();
    assert!(seq.owned_by.is_some());
}

#[test]
fn is_serial_type_detection() {
    use sqlparser::ast::DataType;
    use sqlparser::ast::Ident;
    use sqlparser::ast::ObjectName;
    use sqlparser::ast::ObjectNamePart;

    // SERIAL
    let serial = DataType::Custom(
        ObjectName(vec![ObjectNamePart::Identifier(Ident::new("serial"))]),
        vec![],
    );
    assert_eq!(detect_serial_type(&serial), Some(SequenceDataType::Integer));

    // BIGSERIAL
    let bigserial = DataType::Custom(
        ObjectName(vec![ObjectNamePart::Identifier(Ident::new("bigserial"))]),
        vec![],
    );
    assert_eq!(
        detect_serial_type(&bigserial),
        Some(SequenceDataType::BigInt)
    );

    // SMALLSERIAL
    let smallserial = DataType::Custom(
        ObjectName(vec![ObjectNamePart::Identifier(Ident::new("smallserial"))]),
        vec![],
    );
    assert_eq!(
        detect_serial_type(&smallserial),
        Some(SequenceDataType::SmallInt)
    );

    // Not serial
    let integer = DataType::Integer(None);
    assert_eq!(detect_serial_type(&integer), None);
}

#[test]
fn parse_serial_column_creates_sequence() {
    let sql = "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT);";
    let schema = parse_sql_string(sql).unwrap();

    // Table should exist with integer column
    assert!(schema.tables.contains_key("public.users"));
    let table = schema.tables.get("public.users").unwrap();
    let id_col = table.columns.get("id").unwrap();
    assert_eq!(id_col.data_type, PgType::Integer);
    assert_eq!(
        id_col.default,
        Some("nextval('users_id_seq'::regclass)".to_string())
    );

    // Sequence should exist
    assert!(schema.sequences.contains_key("public.users_id_seq"));
    let seq = schema.sequences.get("public.users_id_seq").unwrap();
    assert_eq!(seq.data_type, SequenceDataType::Integer);
    assert!(seq.owned_by.is_some());
    let owner = seq.owned_by.as_ref().unwrap();
    assert_eq!(owner.table_schema, "public");
    assert_eq!(owner.table_name, "users");
    assert_eq!(owner.column_name, "id");
}

#[test]
fn parse_serial_ignores_explicit_default() {
    let sql = "CREATE TABLE test (id SERIAL DEFAULT 999);";
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.test").unwrap();
    let col = table.columns.get("id").unwrap();
    assert_eq!(
        col.default,
        Some("nextval('test_id_seq'::regclass)".to_string())
    );
}

#[test]
fn parse_bigserial_column() {
    let sql = "CREATE TABLE events (id BIGSERIAL PRIMARY KEY);";
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("public.events").unwrap();
    let id_col = table.columns.get("id").unwrap();
    assert_eq!(id_col.data_type, PgType::BigInt);

    let seq = schema.sequences.get("public.events_id_seq").unwrap();
    assert_eq!(seq.data_type, SequenceDataType::BigInt);
}

#[test]
fn parse_smallserial_column() {
    let sql = "CREATE TABLE counters (id SMALLSERIAL PRIMARY KEY);";
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("public.counters").unwrap();
    let id_col = table.columns.get("id").unwrap();
    assert_eq!(id_col.data_type, PgType::SmallInt);

    let seq = schema.sequences.get("public.counters_id_seq").unwrap();
    assert_eq!(seq.data_type, SequenceDataType::SmallInt);
}

#[test]
fn parse_serial_with_schema() {
    let sql = "CREATE TABLE auth.users (id SERIAL PRIMARY KEY, name TEXT);";
    let schema = parse_sql_string(sql).unwrap();

    assert!(schema.tables.contains_key("auth.users"));
    let table = schema.tables.get("auth.users").unwrap();
    let id_col = table.columns.get("id").unwrap();
    assert_eq!(
        id_col.default,
        Some("nextval('auth.users_id_seq'::regclass)".to_string())
    );

    assert!(schema.sequences.contains_key("auth.users_id_seq"));
    let seq = schema.sequences.get("auth.users_id_seq").unwrap();
    assert_eq!(seq.schema, "auth");
    let owner = seq.owned_by.as_ref().unwrap();
    assert_eq!(owner.table_schema, "auth");
}

#[test]
fn serial_default_omits_public_schema_prefix() {
    // Bug: Parser creates nextval('public.users_id_seq'::regclass) but PostgreSQL
    // information_schema returns nextval('users_id_seq'::regclass) for public schema.
    let sql = "CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT);";
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("public.users").unwrap();
    let id_col = table.columns.get("id").unwrap();

    // Should NOT have 'public.' prefix for public schema
    assert_eq!(
        id_col.default,
        Some("nextval('users_id_seq'::regclass)".to_string())
    );
}

#[test]
fn serial_default_keeps_non_public_schema_prefix() {
    // For non-public schemas, the schema prefix SHOULD be kept
    let sql = "CREATE TABLE auth.users (id SERIAL PRIMARY KEY, name TEXT);";
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("auth.users").unwrap();
    let id_col = table.columns.get("id").unwrap();

    // Should KEEP 'auth.' prefix for non-public schema
    assert_eq!(
        id_col.default,
        Some("nextval('auth.users_id_seq'::regclass)".to_string())
    );
}

#[test]
fn trigger_enabled_by_default() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Origin);
}

#[test]
fn parses_disable_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_fn();
ALTER TABLE users DISABLE TRIGGER audit_trigger;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Disabled);
}

#[test]
fn parses_enable_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_fn();
ALTER TABLE users DISABLE TRIGGER audit_trigger;
ALTER TABLE users ENABLE TRIGGER audit_trigger;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Origin);
}

#[test]
fn parses_enable_replica_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_fn();
ALTER TABLE users ENABLE REPLICA TRIGGER audit_trigger;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Replica);
}

#[test]
fn parses_enable_always_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_fn();
ALTER TABLE users ENABLE ALWAYS TRIGGER audit_trigger;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Always);
}

#[test]
fn parses_disable_trigger_with_schema() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger AFTER INSERT ON myschema.users FOR EACH ROW EXECUTE FUNCTION audit_fn();
ALTER TABLE myschema.users DISABLE TRIGGER audit_trigger;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("myschema.users.audit_trigger").unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Disabled);
}

#[test]
fn parses_trigger_with_old_table() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END; $$;
CREATE TRIGGER audit_deletes
AFTER DELETE ON users
REFERENCING OLD TABLE AS deleted_rows
FOR EACH STATEMENT
EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_deletes").unwrap();
    assert_eq!(trigger.old_table_name, Some("deleted_rows".to_string()));
    assert_eq!(trigger.new_table_name, None);
}

#[test]
fn parses_trigger_with_new_table() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_inserts
AFTER INSERT ON users
REFERENCING NEW TABLE AS inserted_rows
FOR EACH STATEMENT
EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_inserts").unwrap();
    assert_eq!(trigger.old_table_name, None);
    assert_eq!(trigger.new_table_name, Some("inserted_rows".to_string()));
}

#[test]
fn parses_trigger_with_both_transition_tables() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_updates
AFTER UPDATE ON users
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT
EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_updates").unwrap();
    assert_eq!(trigger.old_table_name, Some("old_rows".to_string()));
    assert_eq!(trigger.new_table_name, Some("new_rows".to_string()));
}

#[test]
fn rejects_referencing_on_before_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER bad_trigger
BEFORE INSERT ON users
REFERENCING NEW TABLE AS new_rows
FOR EACH ROW
EXECUTE FUNCTION audit_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("REFERENCING") && err.contains("AFTER"));
}

#[test]
fn rejects_referencing_on_instead_of_trigger() {
    let sql = r#"
CREATE VIEW user_view AS SELECT id, name FROM users;
CREATE FUNCTION insert_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER bad_trigger
INSTEAD OF INSERT ON user_view
REFERENCING NEW TABLE AS new_rows
FOR EACH ROW
EXECUTE FUNCTION insert_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("REFERENCING") || err.contains("INSTEAD OF"));
}

#[test]
fn rejects_old_table_on_insert_only_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER bad_trigger
AFTER INSERT ON users
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT
EXECUTE FUNCTION audit_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("OLD TABLE")
            && (err.contains("INSERT") || err.contains("UPDATE") || err.contains("DELETE"))
    );
}

#[test]
fn parses_constraint_trigger_deferrable_initially_deferred() {
    let sql = r#"
CREATE FUNCTION check_junction() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;
CREATE CONSTRAINT TRIGGER "on_farmer_insert_require_junction"
AFTER INSERT ON "public"."farmers"
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION "public"."check_junction"();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema
        .triggers
        .get("public.farmers.on_farmer_insert_require_junction")
        .unwrap();
    assert!(trigger.is_constraint);
    assert!(trigger.deferrable);
    assert!(trigger.initially_deferred);
    assert_eq!(trigger.timing, TriggerTiming::After);
    assert!(trigger.for_each_row);
}

#[test]
fn parses_constraint_trigger_initially_immediate() {
    let sql = r#"
CREATE FUNCTION check_junction() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;
CREATE CONSTRAINT TRIGGER my_trig
AFTER INSERT ON users
DEFERRABLE INITIALLY IMMEDIATE
FOR EACH ROW
EXECUTE FUNCTION check_junction();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.my_trig").unwrap();
    assert!(trigger.is_constraint);
    assert!(trigger.deferrable);
    assert!(!trigger.initially_deferred);
}

#[test]
fn parses_non_constraint_trigger_defaults() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER audit_trigger
AFTER INSERT ON users
FOR EACH ROW
EXECUTE FUNCTION audit_fn();
"#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema.triggers.get("public.users.audit_trigger").unwrap();
    assert!(!trigger.is_constraint);
    assert!(!trigger.deferrable);
    assert!(!trigger.initially_deferred);
}

#[test]
fn rejects_constraint_trigger_before() {
    let sql = r#"
CREATE FUNCTION f() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE CONSTRAINT TRIGGER bad
BEFORE INSERT ON users
FOR EACH ROW
EXECUTE FUNCTION f();
"#;
    let err = parse_sql_string(sql).unwrap_err().to_string();
    assert!(err.contains("CONSTRAINT trigger") && err.contains("AFTER"));
}

#[test]
fn rejects_constraint_trigger_for_each_statement() {
    let sql = r#"
CREATE FUNCTION f() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE CONSTRAINT TRIGGER bad
AFTER INSERT ON users
FOR EACH STATEMENT
EXECUTE FUNCTION f();
"#;
    let err = parse_sql_string(sql).unwrap_err().to_string();
    assert!(err.contains("CONSTRAINT trigger") && err.contains("FOR EACH ROW"));
}

#[test]
fn rejects_new_table_on_delete_only_trigger() {
    let sql = r#"
CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END; $$;
CREATE TRIGGER bad_trigger
AFTER DELETE ON users
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT
EXECUTE FUNCTION audit_fn();
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("NEW TABLE")
            && (err.contains("INSERT") || err.contains("UPDATE") || err.contains("DELETE"))
    );
}

#[test]
fn parses_partition_by_range() {
    let sql = r#"
CREATE TABLE measurement (
city_id INT NOT NULL,
logdate DATE NOT NULL,
peaktemp INT,
unitsales INT
) PARTITION BY RANGE (logdate);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.measurement").unwrap();

    let partition_by = table
        .partition_by
        .as_ref()
        .expect("partition_by should be set");
    assert_eq!(partition_by.strategy, PartitionStrategy::Range);
    assert_eq!(partition_by.columns, vec!["logdate".to_string()]);
}

#[test]
fn parses_partition_by_list() {
    let sql = r#"
CREATE TABLE customers (
id INT NOT NULL,
status TEXT NOT NULL,
name TEXT
) PARTITION BY LIST (status);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.customers").unwrap();

    let partition_by = table
        .partition_by
        .as_ref()
        .expect("partition_by should be set");
    assert_eq!(partition_by.strategy, PartitionStrategy::List);
    assert_eq!(partition_by.columns, vec!["status".to_string()]);
}

#[test]
fn parses_partition_by_hash() {
    let sql = r#"
CREATE TABLE orders (
id INT NOT NULL,
customer_id INT NOT NULL,
created_at TIMESTAMP NOT NULL
) PARTITION BY HASH (id);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.orders").unwrap();

    let partition_by = table
        .partition_by
        .as_ref()
        .expect("partition_by should be set");
    assert_eq!(partition_by.strategy, PartitionStrategy::Hash);
    assert_eq!(partition_by.columns, vec!["id".to_string()]);
}

#[test]
fn parses_partition_by_multiple_columns() {
    let sql = r#"
CREATE TABLE events (
region TEXT NOT NULL,
event_date DATE NOT NULL,
event_id INT NOT NULL
) PARTITION BY RANGE (region, event_date);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.events").unwrap();

    let partition_by = table
        .partition_by
        .as_ref()
        .expect("partition_by should be set");
    assert_eq!(partition_by.strategy, PartitionStrategy::Range);
    assert_eq!(
        partition_by.columns,
        vec!["region".to_string(), "event_date".to_string()]
    );
}

#[test]
fn parses_range_partition() {
    let sql = r#"
CREATE TABLE measurement (
city_id INT NOT NULL,
logdate DATE NOT NULL
) PARTITION BY RANGE (logdate);

CREATE TABLE measurement_2024 PARTITION OF measurement
FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.measurement_2024")
        .expect("partition should exist");
    assert_eq!(partition.parent_schema, "public");
    assert_eq!(partition.parent_name, "measurement");
    match &partition.bound {
        PartitionBound::Range { from, to } => {
            assert_eq!(from, &vec!["'2024-01-01'".to_string()]);
            assert_eq!(to, &vec!["'2025-01-01'".to_string()]);
        }
        _ => panic!("Expected Range bound"),
    }
}

#[test]
fn create_index_on_partition_populates_partition_indexes() {
    let sql = r#"
CREATE TABLE measurement (
city_id INT NOT NULL,
logdate DATE NOT NULL
) PARTITION BY RANGE (logdate);

CREATE TABLE measurement_2024 PARTITION OF measurement
FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');

CREATE INDEX measurement_2024_city_id_idx ON measurement_2024 (city_id);
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.measurement_2024")
        .expect("partition should exist");
    assert_eq!(partition.indexes.len(), 1);
    assert_eq!(partition.indexes[0].name, "measurement_2024_city_id_idx");
    assert_eq!(partition.indexes[0].columns, vec!["city_id".to_string()]);
    assert!(!partition.indexes[0].unique);
    assert!(!partition.indexes[0].is_constraint);
}

#[test]
fn alter_table_add_check_on_partition_populates_partition_check_constraints() {
    let sql = r#"
CREATE TABLE measurement (
city_id INT NOT NULL,
logdate DATE NOT NULL
) PARTITION BY RANGE (logdate);

CREATE TABLE measurement_2024 PARTITION OF measurement
FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');

ALTER TABLE measurement_2024 ADD CONSTRAINT measurement_2024_city_id_check CHECK (city_id > 0);
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.measurement_2024")
        .expect("partition should exist");
    assert_eq!(partition.check_constraints.len(), 1);
    assert_eq!(
        partition.check_constraints[0].name,
        "measurement_2024_city_id_check"
    );
    assert_eq!(partition.check_constraints[0].expression, "city_id > 0");
}

#[test]
fn partition_of_overlong_parent_truncates_parent_name() {
    let parent = "p".repeat(64);
    let sql = format!(
        "CREATE TABLE {parent} (id INT NOT NULL, logdate DATE NOT NULL) \
         PARTITION BY RANGE (logdate); \
         CREATE TABLE child_part PARTITION OF {parent} \
         FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let partition = schema.partitions.get("public.child_part").unwrap();
    assert_eq!(partition.parent_name, "p".repeat(63));
}

#[test]
fn foreign_key_to_overlong_table_truncates_referenced_table() {
    let parent = "r".repeat(64);
    let sql = format!(
        "CREATE TABLE {parent} (id INT NOT NULL, PRIMARY KEY (id)); \
         CREATE TABLE child ( \
            id INT NOT NULL, \
            parent_id INT NOT NULL, \
            PRIMARY KEY (id), \
            CONSTRAINT child_parent_fkey FOREIGN KEY (parent_id) REFERENCES {parent} (id) \
         );"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(child.foreign_keys[0].referenced_table, "r".repeat(63));
}

#[test]
fn foreign_key_to_overlong_column_truncates_referenced_column() {
    let column = "c".repeat(64);
    let sql = format!(
        "CREATE TABLE parent_tbl ({column} INT NOT NULL, PRIMARY KEY ({column})); \
         CREATE TABLE child ( \
            id INT NOT NULL, \
            parent_ref INT NOT NULL REFERENCES parent_tbl ({column}) \
         );"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(child.foreign_keys[0].referenced_table, "parent_tbl");
    assert_eq!(
        child.foreign_keys[0].referenced_columns,
        vec!["c".repeat(63)]
    );
}

#[test]
fn inline_foreign_key_to_overlong_table_truncates_referenced_table() {
    let parent = "r".repeat(64);
    let sql = format!(
        "CREATE TABLE {parent} (id INT NOT NULL, PRIMARY KEY (id)); \
         CREATE TABLE child ( \
            id INT NOT NULL, \
            parent_id INT NOT NULL REFERENCES {parent} (id) \
         );"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(child.foreign_keys[0].referenced_table, "r".repeat(63));
}

#[test]
fn table_constraint_foreign_key_truncates_referenced_column() {
    let column = "c".repeat(64);
    let sql = format!(
        "CREATE TABLE parent_tbl ({column} INT NOT NULL, PRIMARY KEY ({column})); \
         CREATE TABLE child ( \
            id INT NOT NULL, \
            parent_ref INT NOT NULL, \
            CONSTRAINT child_parent_fkey FOREIGN KEY (parent_ref) REFERENCES parent_tbl ({column}) \
         );"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(
        child.foreign_keys[0].referenced_columns,
        vec!["c".repeat(63)]
    );
}

#[test]
fn foreign_key_truncates_local_columns() {
    let local = "l".repeat(64);
    let sql = format!(
        "CREATE TABLE parent_tbl (id INT NOT NULL, PRIMARY KEY (id)); \
         CREATE TABLE child ( \
            id INT NOT NULL, \
            {local} INT NOT NULL, \
            CONSTRAINT child_fkey FOREIGN KEY ({local}) REFERENCES parent_tbl (id) \
         );"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(child.foreign_keys[0].columns, vec!["l".repeat(63)]);
}

#[test]
fn alter_table_add_foreign_key_truncates_references() {
    let parent = "r".repeat(64);
    let column = "c".repeat(64);
    let sql = format!(
        "CREATE TABLE {parent} ({column} INT NOT NULL, PRIMARY KEY ({column})); \
         CREATE TABLE child (id INT NOT NULL, parent_ref INT NOT NULL, PRIMARY KEY (id)); \
         ALTER TABLE child ADD CONSTRAINT child_parent_fkey \
            FOREIGN KEY (parent_ref) REFERENCES {parent} ({column});"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let child = schema.tables.get("public.child").unwrap();
    assert_eq!(child.foreign_keys.len(), 1);
    assert_eq!(child.foreign_keys[0].referenced_table, "r".repeat(63));
    assert_eq!(
        child.foreign_keys[0].referenced_columns,
        vec!["c".repeat(63)]
    );
}

#[test]
fn policy_on_overlong_table_truncates_table_reference() {
    let table = "p".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id INT NOT NULL); \
         CREATE POLICY my_policy ON {table} FOR SELECT USING (true);"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .tables
        .get(&format!("public.{}", "p".repeat(63)))
        .unwrap();
    assert_eq!(
        parsed.policies.len(),
        1,
        "policy should attach to the truncated table, not orphan in pending_policies"
    );
    assert_eq!(parsed.policies[0].name, "my_policy");
    assert_eq!(parsed.policies[0].table, "p".repeat(63));
}

#[test]
fn trigger_on_overlong_table_truncates_table_reference() {
    let table = "g".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id INT NOT NULL); \
         CREATE TRIGGER my_trigger BEFORE INSERT ON {table} \
            FOR EACH ROW EXECUTE FUNCTION my_fn();"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let trigger = schema
        .triggers
        .values()
        .find(|t| t.name == "my_trigger")
        .unwrap();
    assert_eq!(trigger.target_name, "g".repeat(63));
}

#[test]
fn drop_trigger_and_policy_on_overlong_table_match_truncated_targets() {
    let table = "d".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id INT NOT NULL); \
         CREATE TRIGGER trg BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION fn(); \
         CREATE POLICY pol ON {table} FOR SELECT USING (true); \
         DROP TRIGGER trg ON {table}; \
         DROP POLICY pol ON {table};"
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert!(
        schema.triggers.is_empty(),
        "DROP TRIGGER on the truncated table should remove the trigger"
    );
    let parsed = schema
        .tables
        .get(&format!("public.{}", "d".repeat(63)))
        .unwrap();
    assert!(
        parsed.policies.is_empty(),
        "DROP POLICY on the truncated table should remove the policy"
    );
}

#[test]
fn index_on_overlong_column_truncates_plain_reference_but_leaves_expressions() {
    let column = "z".repeat(64);
    let sql = format!(
        "CREATE TABLE t (id INT NOT NULL, {column} INT, name TEXT); \
         CREATE INDEX t_plain_idx ON t ({column}); \
         CREATE INDEX t_expr_idx ON t (lower(name));"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();

    let plain = table
        .indexes
        .iter()
        .find(|i| i.name == "t_plain_idx")
        .unwrap();
    assert_eq!(plain.columns, vec!["z".repeat(63)]);

    let expr = table
        .indexes
        .iter()
        .find(|i| i.name == "t_expr_idx")
        .unwrap();
    assert_eq!(expr.columns, vec!["lower(name)".to_string()]);
}

#[test]
fn expression_index_truncates_overlong_inner_identifier() {
    let column = "z".repeat(64);
    let truncated = "z".repeat(63);
    let sql = format!(
        "CREATE TABLE t (id INT NOT NULL, {column} TEXT); \
         CREATE INDEX t_expr_idx ON t (lower({column}));"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();

    let expr = table
        .indexes
        .iter()
        .find(|i| i.name == "t_expr_idx")
        .unwrap();
    assert_eq!(expr.columns, vec![format!("lower({truncated})")]);
}

#[test]
fn create_index_on_overlong_table_name_is_not_dropped() {
    let table = "t".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id INT NOT NULL, val INT); \
         CREATE INDEX overlong_tbl_idx ON {table} (val);"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .tables
        .get(&format!("public.{}", "t".repeat(63)))
        .unwrap();
    assert_eq!(parsed.indexes.len(), 1);
    assert_eq!(parsed.indexes[0].name, "overlong_tbl_idx");
    assert_eq!(parsed.indexes[0].columns, vec!["val".to_string()]);
}

#[test]
fn alter_table_on_overlong_table_name_is_not_dropped() {
    let table = "t".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id INT NOT NULL); \
         ALTER TABLE {table} ADD COLUMN extra TEXT;"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .tables
        .get(&format!("public.{}", "t".repeat(63)))
        .unwrap();
    let column = parsed.columns.get("extra").unwrap();
    assert_eq!(column.data_type, PgType::Text);
    assert!(column.nullable);
}

#[test]
fn attach_partition_with_overlong_child_name_truncates_key_and_name() {
    let child = "c".repeat(64);
    let sql = format!(
        "CREATE TABLE parent_tbl (id INT NOT NULL, logdate DATE NOT NULL) \
         PARTITION BY RANGE (logdate); \
         CREATE TABLE {child} (id INT NOT NULL, logdate DATE NOT NULL); \
         ALTER TABLE parent_tbl ATTACH PARTITION {child} \
         FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let partition = schema
        .partitions
        .get(&format!("public.{}", "c".repeat(63)))
        .unwrap();
    assert_eq!(partition.name, "c".repeat(63));
    assert_eq!(partition.parent_name, "parent_tbl");
}

#[test]
fn parses_list_partition() {
    let sql = r#"
CREATE TABLE customers (
id INT NOT NULL,
status TEXT NOT NULL
) PARTITION BY LIST (status);

CREATE TABLE customers_active PARTITION OF customers
FOR VALUES IN ('active', 'pending');
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.customers_active")
        .expect("partition should exist");
    match &partition.bound {
        PartitionBound::List { values } => {
            assert_eq!(
                values,
                &vec!["'active'".to_string(), "'pending'".to_string()]
            );
        }
        _ => panic!("Expected List bound"),
    }
}

#[test]
fn parses_hash_partition() {
    let sql = r#"
CREATE TABLE orders (
id INT NOT NULL
) PARTITION BY HASH (id);

CREATE TABLE orders_part1 PARTITION OF orders
FOR VALUES WITH (MODULUS 4, REMAINDER 0);
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.orders_part1")
        .expect("partition should exist");
    match &partition.bound {
        PartitionBound::Hash { modulus, remainder } => {
            assert_eq!(*modulus, 4);
            assert_eq!(*remainder, 0);
        }
        _ => panic!("Expected Hash bound"),
    }
}

#[test]
fn parses_default_partition() {
    let sql = r#"
CREATE TABLE logs (
id INT NOT NULL,
level TEXT NOT NULL
) PARTITION BY LIST (level);

CREATE TABLE logs_other PARTITION OF logs DEFAULT;
"#;
    let schema = parse_sql_string(sql).unwrap();

    let partition = schema
        .partitions
        .get("public.logs_other")
        .expect("partition should exist");
    assert_eq!(partition.bound, PartitionBound::Default);
}

#[test]
fn parses_partition_with_schema() {
    let sql = r#"
CREATE TABLE analytics.events (
id INT NOT NULL,
occurred_at DATE NOT NULL
) PARTITION BY RANGE (occurred_at);

CREATE TABLE analytics.events_2024 PARTITION OF analytics.events
FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
"#;
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("analytics.events").unwrap();
    assert!(table.partition_by.is_some());

    let partition = schema
        .partitions
        .get("analytics.events_2024")
        .expect("partition should exist");
    assert_eq!(partition.schema, "analytics");
    assert_eq!(partition.parent_schema, "analytics");
    assert_eq!(partition.parent_name, "events");
}

#[test]
fn parses_simple_domain() {
    let sql = "CREATE DOMAIN email_address AS TEXT;";

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.domains.len(), 1);
    assert!(schema.domains.contains_key("public.email_address"));

    let domain = &schema.domains["public.email_address"];
    assert_eq!(domain.name, "email_address");
    assert_eq!(domain.schema, "public");
    assert!(!domain.not_null);
    assert!(domain.default.is_none());
    assert!(domain.check_constraints.is_empty());
}

#[test]
fn parses_domain_with_check_constraint() {
    let sql = "CREATE DOMAIN email_address AS TEXT CHECK (VALUE ~ '@');";

    let schema = parse_sql_string(sql).expect("Should parse");

    let domain = &schema.domains["public.email_address"];
    assert_eq!(domain.check_constraints.len(), 1);
    assert!(domain.check_constraints[0].expression.contains("@"));
}

#[test]
fn parses_domain_with_named_constraint() {
    let sql =
        "CREATE DOMAIN positive_int AS INTEGER CONSTRAINT must_be_positive CHECK (VALUE > 0);";

    let schema = parse_sql_string(sql).expect("Should parse");

    let domain = &schema.domains["public.positive_int"];
    assert_eq!(domain.data_type, PgType::Integer);
    assert_eq!(domain.check_constraints.len(), 1);
    assert_eq!(
        domain.check_constraints[0].name.as_deref(),
        Some("must_be_positive")
    );
}

#[test]
fn parses_domain_with_default() {
    let sql = "CREATE DOMAIN status AS TEXT DEFAULT 'pending';";

    let schema = parse_sql_string(sql).expect("Should parse");

    let domain = &schema.domains["public.status"];
    assert_eq!(domain.default.as_deref(), Some("'pending'"));
}

#[test]
fn parses_domain_with_collation() {
    let sql = r#"CREATE DOMAIN case_insensitive AS TEXT COLLATE "en_US";"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let domain = &schema.domains["public.case_insensitive"];
    assert!(domain.collation.is_some());
}

#[test]
fn parses_domain_full_syntax() {
    let sql = r#"
CREATE DOMAIN us_postal_code AS TEXT
COLLATE "en_US"
DEFAULT '00000'
CONSTRAINT valid_format CHECK (VALUE ~ '^\d{5}(-\d{4})?$');
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let domain = &schema.domains["public.us_postal_code"];
    assert_eq!(domain.name, "us_postal_code");
    assert_eq!(domain.data_type, PgType::Text);
    assert!(domain.collation.is_some());
    assert_eq!(domain.default.as_deref(), Some("'00000'"));
    assert_eq!(domain.check_constraints.len(), 1);
    assert_eq!(
        domain.check_constraints[0].name.as_deref(),
        Some("valid_format")
    );
}

#[test]
fn parses_domain_with_schema() {
    let sql = "CREATE DOMAIN auth.email AS TEXT CHECK (VALUE ~ '@');";

    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(schema.domains.contains_key("auth.email"));
    let domain = &schema.domains["auth.email"];
    assert_eq!(domain.schema, "auth");
    assert_eq!(domain.name, "email");
}

#[test]
fn domain_round_trip_with_check_constraint() {
    use crate::dump::generate_dump;

    let mut schema = Schema::new();
    schema.domains.insert(
        "public.email_address".to_string(),
        Domain {
            schema: "public".to_string(),
            name: "email_address".to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            owner: None,
            grants: Vec::new(),
            collation: None,
            check_constraints: vec![DomainConstraint {
                name: None,
                expression: "VALUE ~ '@'".to_string(),
            }],
            comment: None,
        },
    );

    let fingerprint_before = schema.fingerprint();
    let sql = generate_dump(&schema, None);
    let parsed = parse_sql_string(&sql).expect("Should parse generated SQL");
    let fingerprint_after = parsed.fingerprint();

    assert_eq!(
        fingerprint_before, fingerprint_after,
        "Domain should round-trip correctly"
    );
    assert_eq!(parsed.domains.len(), 1);
    let parsed_domain = &parsed.domains["public.email_address"];
    assert_eq!(parsed_domain.data_type, PgType::Text);
    assert_eq!(parsed_domain.check_constraints.len(), 1);
}

#[test]
fn domain_round_trip_with_table_using_domain() {
    use crate::dump::generate_dump;

    let mut schema = Schema::new();
    schema.domains.insert(
        "public.email_address".to_string(),
        Domain {
            schema: "public".to_string(),
            name: "email_address".to_string(),
            data_type: PgType::Text,
            default: None,
            not_null: false,
            owner: None,
            grants: Vec::new(),
            collation: None,
            check_constraints: vec![DomainConstraint {
                name: None,
                expression: "VALUE ~ '@'".to_string(),
            }],
            comment: None,
        },
    );

    let mut users_columns = BTreeMap::new();
    users_columns.insert(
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
    users_columns.insert(
        "email".to_string(),
        Column {
            name: "email".to_string(),
            data_type: PgType::UserDefined("public.email_address".to_string()),
            nullable: false,
            default: None,
            comment: None,
            generated: None,
        },
    );

    schema.tables.insert(
        "public.users".to_string(),
        Table {
            schema: "public".to_string(),
            name: "users".to_string(),
            columns: users_columns,
            column_order: Vec::new(),
            primary_key: Some(PrimaryKey {
                columns: vec!["id".to_string()],
            }),
            indexes: Vec::new(),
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

    let fingerprint_before = schema.fingerprint();
    let sql = generate_dump(&schema, None);
    let parsed = parse_sql_string(&sql).expect("Should parse generated SQL");
    let fingerprint_after = parsed.fingerprint();

    assert_eq!(
        fingerprint_before, fingerprint_after,
        "Domain and table should round-trip correctly"
    );
}

#[test]
fn parses_policy_with_quoted_role_names() {
    let sql = r#"
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        ALTER TABLE users ENABLE ROW LEVEL SECURITY;
        CREATE POLICY admin_policy ON users FOR ALL TO "authenticated" USING (true);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    let policy = &table.policies[0];

    assert_eq!(policy.roles.len(), 1);
    assert_eq!(
        policy.roles[0], "authenticated",
        "Role name should not have quotes"
    );
}

#[test]
fn parses_policy_before_table_in_same_file() {
    // Bug fix: policies should work regardless of statement order
    let sql = r#"
        CREATE POLICY admin_policy ON users FOR ALL TO "authenticated" USING (true);
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        ALTER TABLE users ENABLE ROW LEVEL SECURITY;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    assert_eq!(
        table.policies.len(),
        1,
        "Policy should be associated with table"
    );
    assert_eq!(table.policies[0].name, "admin_policy");
    assert_eq!(table.policies[0].roles, vec!["authenticated"]);
}

#[test]
fn parses_multiple_policies_different_order() {
    // Mix of policies before and after table definition
    let sql = r#"
        CREATE POLICY first_policy ON users FOR SELECT USING (true);
        CREATE TABLE users (id BIGINT PRIMARY KEY, role TEXT);
        CREATE POLICY second_policy ON users FOR INSERT WITH CHECK (role = 'admin');
        ALTER TABLE users ENABLE ROW LEVEL SECURITY;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    assert_eq!(
        table.policies.len(),
        2,
        "Both policies should be associated"
    );
    // Policies are sorted by name
    let names: Vec<&str> = table.policies.iter().map(|p| p.name.as_str()).collect();
    assert!(names.contains(&"first_policy"));
    assert!(names.contains(&"second_policy"));
}

#[test]
fn policy_references_nonexistent_table_errors() {
    let sql = r#"
        CREATE POLICY orphan_policy ON nonexistent_table FOR ALL USING (true);
    "#;
    let result = parse_sql_string(sql);
    // The policy references a non-existent table, which should result in pending_policies
    // being non-empty, but parse_sql_string uses finalize_partial which doesn't error
    let schema = result.unwrap();
    assert!(
        schema.pending_policies.len() == 1,
        "Orphaned policy should remain in pending"
    );
    assert_eq!(schema.pending_policies[0].name, "orphan_policy");
}

#[test]
fn parses_create_rule_do_instead_nothing() {
    let sql = r#"
        CREATE TABLE orders (id BIGINT PRIMARY KEY, status TEXT);
        CREATE RULE protect_delete AS ON DELETE TO orders DO INSTEAD NOTHING;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.orders").unwrap();

    assert_eq!(table.rules.len(), 1);
    let rule = &table.rules[0];
    assert_eq!(rule.name, "protect_delete");
    assert_eq!(rule.event, crate::model::RuleEvent::Delete);
    assert!(rule.instead);
    assert!(rule.condition.is_none());
    assert!(rule.actions.is_empty());
}

#[test]
fn parses_create_rule_with_condition_and_action() {
    let sql = r#"
        CREATE TABLE orders (id BIGINT PRIMARY KEY, status TEXT);
        CREATE TABLE order_audit (order_id BIGINT);
        CREATE RULE log_status_change AS ON UPDATE TO orders
            WHERE (NEW.status <> OLD.status)
            DO ALSO INSERT INTO order_audit (order_id) VALUES (NEW.id);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.orders").unwrap();

    assert_eq!(table.rules.len(), 1);
    let rule = &table.rules[0];
    assert_eq!(rule.name, "log_status_change");
    assert_eq!(rule.event, crate::model::RuleEvent::Update);
    assert!(!rule.instead);
    assert!(rule.condition.is_some());
    assert_eq!(rule.actions.len(), 1);
}

#[test]
fn rule_references_nonexistent_table_errors() {
    let sql = r#"
        CREATE RULE orphan_rule AS ON INSERT TO nonexistent_table DO INSTEAD NOTHING;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(
        schema.pending_rules.len(),
        1,
        "Orphaned rule should remain in pending"
    );
    assert_eq!(schema.pending_rules[0].name, "orphan_rule");
}

#[test]
fn rule_round_trip_through_dump() {
    let sql = r#"
        CREATE TABLE orders (id BIGINT PRIMARY KEY, status TEXT);
        CREATE RULE protect_delete AS ON DELETE TO orders DO INSTEAD NOTHING;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let fingerprint_before = schema.fingerprint();

    let dumped = crate::dump::generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dumped).expect("dumped SQL with CREATE RULE should parse");
    let fingerprint_after = reparsed.fingerprint();

    assert_eq!(
        fingerprint_before, fingerprint_after,
        "Rule should round-trip through dump and reparse"
    );
}

#[test]
fn parses_check_constraint_from_alter_table() {
    let sql = r#"
        CREATE TABLE products (id BIGINT PRIMARY KEY, price INTEGER);
        ALTER TABLE products ADD CONSTRAINT price_positive CHECK (price > 0);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.products").unwrap();

    assert_eq!(table.check_constraints.len(), 1);
    assert_eq!(table.check_constraints[0].name, "price_positive");
    assert!(table.check_constraints[0].expression.contains("price > 0"));
}

#[test]
fn parses_function_with_quoted_parameter_names() {
    let sql = r#"
        CREATE FUNCTION auth.is_org_admin("p_role_name" text, "p_enterprise_id" uuid)
        RETURNS boolean LANGUAGE sql AS $$ SELECT true $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("auth.is_org_admin(text, uuid)")
        .unwrap();

    assert_eq!(func.arguments[0].name, Some("p_role_name".to_string()));
    assert_eq!(func.arguments[1].name, Some("p_enterprise_id".to_string()));
}

#[test]
fn type_casts_normalized_to_lowercase() {
    let sql = r#"
        CREATE TABLE users (
            id BIGINT,
            role TEXT DEFAULT 'admin'::TEXT
        );
        CREATE POLICY user_policy ON users
            FOR ALL
            USING (role = 'admin'::TEXT)
            WITH CHECK (role = 'user'::VARCHAR);
        ALTER TABLE users ADD CONSTRAINT role_check CHECK (role IN ('admin'::TEXT, 'user'::TEXT));
    "#;
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("public.users").unwrap();

    let role_col = table.columns.get("role").unwrap();
    assert_eq!(
        role_col.default,
        Some("'admin'::text".to_string()),
        "Column default type casts should be lowercase"
    );

    let policy = &table.policies[0];
    assert_eq!(
        policy.using_expr,
        Some("role = 'admin'::text".to_string()),
        "Policy USING expression type casts should be lowercase"
    );
    assert_eq!(
        policy.check_expr,
        Some("role = 'user'::varchar".to_string()),
        "Policy CHECK expression type casts should be lowercase"
    );

    let check = &table.check_constraints[0];
    assert!(
        check.expression.contains("'admin'::text"),
        "Check constraint expression type casts should be lowercase: {}",
        check.expression
    );
}

#[test]
fn default_null_uppercase_stored_as_no_default() {
    let sql = "CREATE TABLE t (col TEXT[] DEFAULT NULL);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert_eq!(col.default, None);
}

#[test]
fn default_null_lowercase_stored_as_no_default() {
    let sql = "CREATE TABLE t (col TEXT[] DEFAULT null);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert_eq!(col.default, None);
}

#[test]
fn default_null_cast_stored_as_no_default() {
    let sql = "CREATE TABLE t (col TEXT[] DEFAULT NULL::text[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert_eq!(col.default, None);
}

#[test]
fn default_string_null_literal_preserved() {
    let sql = "CREATE TABLE t (col TEXT DEFAULT 'NULL'::text);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert_eq!(col.default, Some("'NULL'::text".to_string()));
}

#[test]
fn default_coalesce_with_null_preserved() {
    let sql = "CREATE TABLE t (col TEXT DEFAULT COALESCE(NULL, 'x'));";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert!(
        col.default.is_some(),
        "COALESCE(NULL, 'x') is not a null default"
    );
}

#[test]
fn parses_trigger_on_cross_schema_table_with_qualified_function() {
    // Bug: triggers on non-public schema tables are not parsed correctly
    // when the function is also in a non-public schema
    let sql = r#"
CREATE FUNCTION auth.on_auth_user_created() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER "on_auth_user_created" AFTER INSERT ON "auth"."users" FOR EACH ROW EXECUTE FUNCTION "auth"."on_auth_user_created"();
"#;
    let schema = parse_sql_string(sql).unwrap();

    assert_eq!(schema.triggers.len(), 1, "Should parse exactly one trigger");
    let trigger = schema
        .triggers
        .get("auth.users.on_auth_user_created")
        .expect("Trigger should be keyed as auth.users.on_auth_user_created");
    assert_eq!(trigger.name, "on_auth_user_created");
    assert_eq!(trigger.target_schema, "auth");
    assert_eq!(trigger.target_name, "users");
    assert_eq!(trigger.function_schema, "auth");
    assert_eq!(trigger.function_name, "on_auth_user_created");
}

#[test]
fn parse_vector_types() {
    let sql = r#"
CREATE TABLE embeddings (
id BIGINT NOT NULL PRIMARY KEY,
embedding_default vector,
embedding_1536 vector(1536),
embedding_qualified public.vector(768)
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let embeddings = &schema.tables["public.embeddings"];
    assert_eq!(embeddings.columns.len(), 4);

    let embedding_default = &embeddings.columns["embedding_default"];
    assert_eq!(embedding_default.data_type, PgType::Vector(None));

    let embedding_1536 = &embeddings.columns["embedding_1536"];
    assert_eq!(embedding_1536.data_type, PgType::Vector(Some(1536)));

    let embedding_qualified = &embeddings.columns["embedding_qualified"];
    assert_eq!(embedding_qualified.data_type, PgType::Vector(Some(768)));
}

#[test]
fn parse_numeric_precision_and_scale() {
    let sql = r#"
CREATE TABLE money (
id BIGINT NOT NULL PRIMARY KEY,
bare numeric,
p10 numeric(10),
p10s0 numeric(10,0),
p10s2 numeric(10,2),
p12s4 decimal(12,4)
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");
    let money = &schema.tables["public.money"];

    assert_eq!(
        money.columns["bare"].data_type,
        PgType::Numeric {
            precision: None,
            scale: None
        }
    );
    assert_eq!(
        money.columns["p10"].data_type,
        PgType::Numeric {
            precision: Some(10),
            scale: Some(0)
        }
    );
    assert_eq!(
        money.columns["p10s0"].data_type,
        PgType::Numeric {
            precision: Some(10),
            scale: Some(0)
        }
    );
    assert_eq!(
        money.columns["p10"].data_type,
        money.columns["p10s0"].data_type
    );
    assert_eq!(
        money.columns["p10s2"].data_type,
        PgType::Numeric {
            precision: Some(10),
            scale: Some(2)
        }
    );
    assert_eq!(
        money.columns["p12s4"].data_type,
        PgType::Numeric {
            precision: Some(12),
            scale: Some(4)
        }
    );
}

#[test]
fn parse_postgis_geometry_types() {
    let sql = r#"
CREATE TABLE shapes (
id BIGINT NOT NULL PRIMARY KEY,
g_bare geometry,
g_polygon geometry(Polygon, 4326),
g_qualified public.geometry(MultiPolygon, 4326),
g_subtype_only geometry(Point),
g_srid_only geometry(4326),
geo_point geography(Point, 4326)
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse");
    let shapes = &schema.tables["public.shapes"];
    assert_eq!(
        shapes.columns["g_bare"].data_type,
        PgType::Geometry(None, None)
    );
    assert_eq!(
        shapes.columns["g_polygon"].data_type,
        PgType::Geometry(Some("Polygon".to_string()), Some(4326))
    );
    assert_eq!(
        shapes.columns["g_qualified"].data_type,
        PgType::Geometry(Some("MultiPolygon".to_string()), Some(4326))
    );
    assert_eq!(
        shapes.columns["g_subtype_only"].data_type,
        PgType::Geometry(Some("Point".to_string()), None)
    );
    assert_eq!(
        shapes.columns["g_srid_only"].data_type,
        PgType::Geometry(None, Some(4326))
    );
    assert_eq!(
        shapes.columns["geo_point"].data_type,
        PgType::Geography(Some("Point".to_string()), Some(4326))
    );
}

#[test]
fn real_parses_correctly() {
    let sql = r#"
CREATE TABLE test (
"value" REAL
);
"#;
    let schema = parse_sql_string(sql).expect("Should parse REAL");
    let table = &schema.tables["public.test"];
    assert_eq!(table.columns["value"].data_type, PgType::Real);
}

#[test]
fn float4_parses_to_real() {
    let sql = r#"
CREATE TABLE test (
"value" FLOAT4
);
"#;
    let schema = parse_sql_string(sql).expect("Should parse FLOAT4");
    let table = &schema.tables["public.test"];
    assert_eq!(table.columns["value"].data_type, PgType::Real);
}

#[test]
fn float8_parses_to_double_precision() {
    let sql = r#"
CREATE TABLE test (
"value" FLOAT8
);
"#;
    let schema = parse_sql_string(sql).expect("Should parse FLOAT8");
    let table = &schema.tables["public.test"];
    assert_eq!(table.columns["value"].data_type, PgType::DoublePrecision);
}

#[test]
fn double_precision_parses_correctly() {
    let sql = r#"
CREATE TABLE "mrv"."Procurement" (
"id" TEXT NOT NULL,
"procurementAmount" DOUBLE PRECISION,
CONSTRAINT "Procurement_pkey" PRIMARY KEY ("id"),
CONSTRAINT "procurement_amount_positive" CHECK ("procurementAmount" > 0)
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse DOUBLE PRECISION");

    let table = &schema.tables["mrv.Procurement"];
    let procurement_amount = &table.columns["procurementAmount"];

    assert_eq!(
        procurement_amount.data_type,
        PgType::DoublePrecision,
        "DOUBLE PRECISION should parse to PgType::DoublePrecision, not {:?}",
        procurement_amount.data_type
    );
}

#[test]
fn timestamptz_alias_parses_to_timestamptz_type() {
    let sql = r#"
CREATE TABLE "mrv"."Cultivation" (
"id" TEXT NOT NULL,
"plantingDate" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
"createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
"updatedAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
CONSTRAINT "Cultivation_pkey" PRIMARY KEY ("id")
);
"#;

    let schema = parse_sql_string(sql).expect("Should parse TIMESTAMPTZ");

    let table = &schema.tables["mrv.Cultivation"];
    let created_at = &table.columns["createdAt"];
    let updated_at = &table.columns["updatedAt"];
    let planting_date = &table.columns["plantingDate"];

    assert_eq!(
        created_at.data_type,
        PgType::TimestampTz,
        "TIMESTAMPTZ should parse to PgType::TimestampTz"
    );
    assert_eq!(
        updated_at.data_type,
        PgType::TimestampTz,
        "TIMESTAMPTZ should parse to PgType::TimestampTz"
    );
    assert_eq!(
        planting_date.data_type,
        PgType::Timestamp,
        "TIMESTAMP without time zone should parse to PgType::Timestamp"
    );
}

#[test]
fn parses_grant_on_table() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT, INSERT ON users TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    let grant = &table.grants[0];
    assert_eq!(grant.grantee, "app_user");
    assert!(grant.privileges.contains(&Privilege::Select));
    assert!(grant.privileges.contains(&Privilege::Insert));
    assert!(!grant.with_grant_option);
}

#[test]
fn authorization_respects_statement_order_and_granted_by() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        REVOKE SELECT ON users FROM reader;
        GRANT SELECT ON users TO reader GRANTED BY owner;
        "#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].grantee, "reader");
    assert!(grants[0].privileges.contains(&Privilege::Select));
}

#[test]
fn authorization_ignores_comments_and_function_bodies() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        /*
        GRANT SELECT ON users TO comment_reader;
        */
        CREATE FUNCTION f() RETURNS void AS $body$
        BEGIN
            -- GRANT SELECT ON users TO function_reader;
            NULL;
        END
        $body$ LANGUAGE plpgsql;
        SELECT E'can\'t; GRANT SELECT ON users TO string_reader;';
        GRANT /* inline comment */ SELECT ON users TO "semi;colon", Mixed, "Mixed";
        "#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(
        grants
            .iter()
            .map(|grant| grant.grantee.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(["Mixed", "mixed", "semi;colon"])
    );
}

#[test]
fn authorization_preserves_quoted_semicolons_and_multiline_statements() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE "semi;name" (id integer);
        GRANT
            SELECT
            ON "semi;name"
            TO "role;name"
            GRANTED BY owner;
        "#,
    )
    .unwrap();
    let grants = &schema.tables["public.semi;name"].grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].grantee, "role;name");
    assert!(grants[0].privileges.contains(&Privilege::Select));
}

#[test]
fn revoke_grant_option_only_changes_named_privileges() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        GRANT SELECT, INSERT ON users TO reader WITH GRANT OPTION;
        GRANT UPDATE ON users TO other WITH GRANT OPTION;
        REVOKE GRANT OPTION FOR SELECT ON users FROM reader;
        REVOKE GRANT OPTION FOR DELETE ON users FROM other;
        "#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    let select = grants
        .iter()
        .find(|g| g.grantee == "reader" && g.privileges.contains(&Privilege::Select))
        .unwrap();
    let insert = grants
        .iter()
        .find(|g| g.grantee == "reader" && g.privileges.contains(&Privilege::Insert))
        .unwrap();
    let other = grants.iter().find(|g| g.grantee == "other").unwrap();
    assert!(!select.with_grant_option);
    assert!(insert.with_grant_option);
    assert!(other.with_grant_option);
}

#[test]
fn parses_grant_to_multiple_grantees() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT, INSERT ON users TO load_old, load_new, app$worker, "Mixed, Role", "quote""role" WITH GRANT OPTION;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let grants = &schema.tables.get("public.users").unwrap().grants;
    assert_eq!(grants.len(), 5);
    for name in [
        "load_old",
        "load_new",
        "app$worker",
        "Mixed, Role",
        "quote\"role",
    ] {
        let grant = grants.iter().find(|grant| grant.grantee == name).unwrap();
        assert!(grant.privileges.contains(&Privilege::Select));
        assert!(grant.privileges.contains(&Privilege::Insert));
        assert!(grant.with_grant_option);
    }
}

#[test]
fn grant_list_followed_by_revoke_does_not_create_unauthorized_grants() {
    let base = parse_sql_string("CREATE TABLE users (id integer);").unwrap();
    let target = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        GRANT SELECT ON users TO reader, app$worker, "Mixed, Role", "quote""role" WITH GRANT OPTION;
        REVOKE SELECT ON users FROM reader, app$worker, "Mixed, Role", "quote""role";
    "#,
    )
    .unwrap();
    let ops = crate::diff::compute_diff_with_flags(
        &base,
        &target,
        false,
        true,
        &std::collections::HashSet::new(),
    );
    assert!(ops.is_empty(), "unexpected grants after revoke: {ops:?}");
}

#[test]
fn grant_option_for_multiple_grantees_only_revokes_grant_option() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        GRANT SELECT ON users TO app$worker, "Mixed, Role", "quote""role" WITH GRANT OPTION;
        REVOKE GRANT OPTION FOR SELECT ON users FROM app$worker, "Mixed, Role", "quote""role";
    "#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(grants.len(), 3);
    for name in ["app$worker", "Mixed, Role", "quote\"role"] {
        let grant = grants.iter().find(|grant| grant.grantee == name).unwrap();
        assert!(grant.privileges.contains(&Privilege::Select));
        assert!(!grant.with_grant_option);
    }
}

#[test]
fn grants_all_in_schema_to_multiple_grantees() {
    let schema = parse_sql_string(r#"
        CREATE TABLE users (id integer);
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO app$worker, "Mixed, Role", "quote""role" WITH GRANT OPTION;
    "#).unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(grants.len(), 3);
    for name in ["app$worker", "Mixed, Role", "quote\"role"] {
        let grant = grants.iter().find(|grant| grant.grantee == name).unwrap();
        assert!(grant.privileges.contains(&Privilege::Select));
        assert!(grant.with_grant_option);
    }
}

#[test]
fn schema_wide_revokes_follow_grants_for_each_grantee() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        CREATE VIEW active_users AS SELECT * FROM users;
        CREATE SEQUENCE user_seq;
        CREATE FUNCTION user_fn() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO load_old, load_new;
        REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM load_old, load_new;
        GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO load_old, load_new;
        REVOKE USAGE ON ALL SEQUENCES IN SCHEMA public FROM load_old, load_new;
        GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO load_old, load_new;
        REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM load_old, load_new;
    "#,
    )
    .unwrap();
    assert!(schema.tables["public.users"].grants.is_empty());
    assert!(schema.views["public.active_users"].grants.is_empty());
    assert!(schema.sequences["public.user_seq"].grants.is_empty());
    assert!(schema.functions["public.user_fn()"].grants.is_empty());
}

#[test]
fn schema_wide_revoke_grant_option_preserves_privilege() {
    let schema = parse_sql_string(
        r#"
        CREATE TABLE users (id integer);
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO reader WITH GRANT OPTION;
        REVOKE GRANT OPTION FOR SELECT ON ALL TABLES IN SCHEMA public FROM reader;
    "#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].grantee, "reader");
    assert!(grants[0].privileges.contains(&Privilege::Select));
    assert!(!grants[0].with_grant_option);
}

#[test]
fn unmanaged_database_revoke_is_not_claimed() {
    assert!(parse_sql_string("REVOKE CONNECT ON DATABASE app FROM load_old CASCADE;").is_ok());
}

#[test]
fn supported_revokes_reject_grant_chains() {
    for statement in [
        "REVOKE SELECT ON users FROM reader CASCADE;",
        "REVOKE SELECT ON users FROM reader GRANTED BY owner;",
        "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM reader CASCADE;",
        "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM reader GRANTED BY owner;",
    ] {
        assert!(parse_sql_string(statement).is_err(), "{statement}");
    }
}

#[test]
fn parses_grant_to_multiple_grantees_on_sequence() {
    let sql = r#"
        CREATE SEQUENCE user_id_seq;
        GRANT USAGE ON SEQUENCE user_id_seq TO load_old, load_new;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let grants = &schema.sequences.get("public.user_id_seq").unwrap().grants;
    assert_eq!(grants.len(), 2);
    assert!(grants.iter().any(|grant| grant.grantee == "load_old"));
    assert!(grants.iter().any(|grant| grant.grantee == "load_new"));
    assert!(grants
        .iter()
        .all(|grant| grant.privileges.contains(&Privilege::Usage)));
    assert!(grants.iter().all(|grant| !grant.with_grant_option));
}

#[test]
fn parses_grant_with_table_keyword() {
    let sql = r#"
        CREATE TABLE products (id INTEGER PRIMARY KEY);
        GRANT SELECT ON TABLE products TO readonly_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.products").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "readonly_user");
    assert!(table.grants[0].privileges.contains(&Privilege::Select));
}

#[test]
fn parses_grant_with_schema_qualified_name() {
    let sql = r#"
        CREATE SCHEMA auth;
        CREATE TABLE auth.accounts (id INTEGER PRIMARY KEY);
        GRANT SELECT, UPDATE ON TABLE auth.accounts TO app_admin;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("auth.accounts").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "app_admin");
    assert!(table.grants[0].privileges.contains(&Privilege::Select));
    assert!(table.grants[0].privileges.contains(&Privilege::Update));
}

#[test]
fn parses_grant_on_view() {
    let sql = r#"
        CREATE TABLE base (id INTEGER);
        CREATE VIEW user_view AS SELECT id FROM base;
        GRANT SELECT ON VIEW user_view TO readonly;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let view = schema.views.get("public.user_view").unwrap();
    assert_eq!(view.grants.len(), 1);
    assert_eq!(view.grants[0].grantee, "readonly");
    assert!(view.grants[0].privileges.contains(&Privilege::Select));
}

#[test]
fn parses_grant_on_sequence() {
    let sql = r#"
        CREATE SEQUENCE user_id_seq;
        GRANT USAGE ON SEQUENCE user_id_seq TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let sequence = schema.sequences.get("public.user_id_seq").unwrap();
    assert_eq!(sequence.grants.len(), 1);
    assert_eq!(sequence.grants[0].grantee, "app_user");
    assert!(sequence.grants[0].privileges.contains(&Privilege::Usage));
}

#[test]
fn parses_grant_on_function() {
    let sql = r#"
        CREATE FUNCTION add_numbers(a integer, b integer) RETURNS integer
        LANGUAGE sql AS $$ SELECT a + b $$;
        GRANT EXECUTE ON FUNCTION add_numbers(integer, integer) TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.add_numbers(integer, integer)")
        .unwrap();
    assert_eq!(func.grants.len(), 1);
    assert_eq!(func.grants[0].grantee, "app_user");
    assert!(func.grants[0].privileges.contains(&Privilege::Execute));
}

#[test]
fn parses_grant_on_schema() {
    let sql = r#"
        CREATE SCHEMA test_schema;
        GRANT USAGE ON SCHEMA test_schema TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let pg_schema = schema.schemas.get("test_schema").unwrap();
    assert_eq!(pg_schema.grants.len(), 1);
    assert_eq!(pg_schema.grants[0].grantee, "app_user");
    assert!(pg_schema.grants[0].privileges.contains(&Privilege::Usage));
}

#[test]
fn grant_all_on_schema_expands_to_usage_create() {
    let sql = r#"
        CREATE SCHEMA app;
        GRANT ALL ON SCHEMA app TO admin_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let pg_schema = schema.schemas.get("app").unwrap();
    assert_eq!(pg_schema.grants.len(), 1);
    assert_eq!(pg_schema.grants[0].grantee, "admin_user");
    assert!(pg_schema.grants[0].privileges.contains(&Privilege::Usage));
    assert!(pg_schema.grants[0].privileges.contains(&Privilege::Create));
    assert_eq!(pg_schema.grants[0].privileges.len(), 2);
}

#[test]
fn grant_all_on_sequence_expands_to_usage_select_update() {
    let sql = r#"
        CREATE SEQUENCE counter_seq;
        GRANT ALL ON SEQUENCE counter_seq TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.counter_seq").unwrap();
    assert_eq!(seq.grants.len(), 1);
    assert!(seq.grants[0].privileges.contains(&Privilege::Usage));
    assert!(seq.grants[0].privileges.contains(&Privilege::Select));
    assert!(seq.grants[0].privileges.contains(&Privilege::Update));
    assert_eq!(seq.grants[0].privileges.len(), 3);
}

#[test]
fn grant_all_on_function_expands_to_execute() {
    let sql = r#"
        CREATE FUNCTION add(a integer, b integer) RETURNS integer LANGUAGE sql AS $$ SELECT a + b $$;
        GRANT ALL ON FUNCTION add(integer, integer) TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.add(integer, integer)")
        .unwrap();
    assert_eq!(func.grants.len(), 1);
    assert!(func.grants[0].privileges.contains(&Privilege::Execute));
    assert_eq!(func.grants[0].privileges.len(), 1);
}

#[test]
fn grant_all_on_type_expands_to_usage() {
    let sql = r#"
        CREATE TYPE status AS ENUM ('active', 'inactive');
        GRANT ALL ON TYPE status TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.status").unwrap();
    assert_eq!(enum_type.grants.len(), 1);
    assert!(enum_type.grants[0].privileges.contains(&Privilege::Usage));
    assert_eq!(enum_type.grants[0].privileges.len(), 1);
}

#[test]
fn grant_all_on_table_expands_to_table_privileges() {
    let sql = r#"
        CREATE TABLE items (id INTEGER PRIMARY KEY);
        GRANT ALL ON TABLE items TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.items").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].privileges.len(), 7);
    assert!(table.grants[0].privileges.contains(&Privilege::Select));
    assert!(table.grants[0].privileges.contains(&Privilege::Insert));
    assert!(table.grants[0].privileges.contains(&Privilege::Update));
    assert!(table.grants[0].privileges.contains(&Privilege::Delete));
    assert!(table.grants[0].privileges.contains(&Privilege::Truncate));
    assert!(table.grants[0].privileges.contains(&Privilege::References));
    assert!(table.grants[0].privileges.contains(&Privilege::Trigger));
}

#[test]
fn parse_grant_all_on_all_tables_in_schema() {
    let sql = r#"
        CREATE TABLE mrv.orders (id INTEGER PRIMARY KEY);
        CREATE TABLE mrv.items (id INTEGER PRIMARY KEY);
        GRANT ALL ON ALL TABLES IN SCHEMA "mrv" TO service_role;
    "#;
    let schema = parse_sql_string(sql).unwrap();

    let orders_table = schema.tables.get("mrv.orders").unwrap();
    let items_table = schema.tables.get("mrv.items").unwrap();

    assert!(!orders_table.grants.is_empty());
    assert!(!items_table.grants.is_empty());
    assert_eq!(orders_table.grants[0].grantee, "service_role");
    assert_eq!(items_table.grants[0].grantee, "service_role");
    assert!(orders_table.grants[0]
        .privileges
        .contains(&Privilege::Select));
    assert!(orders_table.grants[0]
        .privileges
        .contains(&Privilege::Insert));
}

#[test]
fn grant_all_on_all_tables_includes_views() {
    let sql = r#"
        CREATE TABLE mrv.orders (id INTEGER PRIMARY KEY);
        CREATE VIEW mrv.summary AS SELECT count(*) FROM mrv.orders;
        GRANT ALL ON ALL TABLES IN SCHEMA "mrv" TO service_role;
    "#;
    let schema = parse_sql_string(sql).unwrap();

    let table = schema.tables.get("mrv.orders").unwrap();
    let view = schema.views.get("mrv.summary").unwrap();

    assert!(!table.grants.is_empty());
    assert!(!view.grants.is_empty());
    assert_eq!(view.grants[0].grantee, "service_role");
    assert!(view.grants[0].privileges.contains(&Privilege::Select));
}

#[test]
fn do_blocks_stripped_during_parse() {
    let sql = r#"
        DO $$
        BEGIN
            EXECUTE format('GRANT ALL ON SCHEMA public TO %I', current_user);
        END $$;

        CREATE TABLE users (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.users"));
}

#[test]
fn do_blocks_with_custom_tag_stripped() {
    let sql = r#"
        DO $do$
        BEGIN
            RAISE NOTICE 'hello';
        END $do$;

        CREATE TABLE items (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.items"));
}

#[test]
fn multiple_do_blocks_stripped() {
    let sql = r#"
        DO $$ BEGIN EXECUTE 'SELECT 1'; END $$;
        CREATE TABLE t1 (id INTEGER PRIMARY KEY);
        DO $$ BEGIN EXECUTE 'SELECT 2'; END $$;
        CREATE TABLE t2 (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.t1"));
    assert!(schema.tables.contains_key("public.t2"));
}

#[test]
fn do_blocks_with_language_stripped() {
    let sql = r#"
        DO LANGUAGE plpgsql $$
        BEGIN
            RAISE NOTICE 'test';
        END $$;

        CREATE TABLE t (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.t"));
}

#[test]
fn comment_on_with_semicolons_in_text_stripped() {
    let sql = r#"
        CREATE FUNCTION foo() RETURNS void LANGUAGE sql AS $$ SELECT 1; $$;
        COMMENT ON FUNCTION foo() IS 'Returns a; b; c';
        CREATE TABLE t (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.t"));
    assert!(schema.functions.contains_key("public.foo()"));
}

#[test]
fn comment_on_function_stripped_during_parse() {
    let sql = r#"
        CREATE FUNCTION add(a integer, b integer) RETURNS integer LANGUAGE sql AS $$ SELECT a + b $$;
        COMMENT ON FUNCTION add(integer, integer) IS 'Adds two numbers';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema
        .functions
        .contains_key("public.add(integer, integer)"));
}

#[test]
fn comment_on_type_stripped_during_parse() {
    let sql = r#"
        CREATE TYPE status AS ENUM ('active', 'inactive');
        COMMENT ON TYPE status IS 'Status enum';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.enums.contains_key("public.status"));
}

#[test]
fn comment_on_schema_stripped_during_parse() {
    let sql = r#"
        CREATE SCHEMA myschema;
        COMMENT ON SCHEMA myschema IS 'My schema description';
        CREATE TABLE myschema.items (id INTEGER PRIMARY KEY);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("myschema.items"));
}

#[test]
fn comment_on_function_captures_text() {
    let sql = r#"
        CREATE FUNCTION add(a integer, b integer) RETURNS integer LANGUAGE sql AS $$ SELECT a + b $$;
        COMMENT ON FUNCTION add(integer, integer) IS 'Adds two numbers';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.add(integer, integer)")
        .expect("function should be parsed");
    assert_eq!(func.comment.as_deref(), Some("Adds two numbers"));
}

#[test]
fn comment_on_function_accepts_e_string_literal() {
    let sql = r#"
        CREATE FUNCTION mrv.submit_plan(a integer) RETURNS void LANGUAGE sql AS $$ SELECT 1 $$;
        COMMENT ON FUNCTION mrv.submit_plan(integer) IS E'@name submitPlan\n@omit create,update';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("mrv.submit_plan(integer)")
        .expect("function should be parsed");
    assert_eq!(
        func.comment.as_deref(),
        Some("@name submitPlan\n@omit create,update")
    );
}

#[test]
fn comment_on_column_accepts_e_string_literal() {
    let sql = r#"
        CREATE TABLE mrv.orders (id integer PRIMARY KEY, total numeric);
        COMMENT ON COLUMN mrv.orders.total IS E'@deprecated use\ttotals.amount';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("mrv.orders").expect("table should parse");
    let column = table.columns.get("total").expect("column should exist");
    assert_eq!(
        column.comment.as_deref(),
        Some("@deprecated use\ttotals.amount")
    );
}

#[test]
fn comment_on_column_with_dotted_name_attaches_to_right_column() {
    let sql = r#"
        CREATE TABLE mrv.orders (id integer PRIMARY KEY, "a.b" numeric);
        COMMENT ON COLUMN mrv.orders."a.b" IS 'dotted';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("mrv.orders").expect("table should parse");
    let column = table
        .columns
        .get("a.b")
        .expect("dotted column should exist");
    assert_eq!(column.comment.as_deref(), Some("dotted"));
    assert!(
        schema.pending_comments.is_empty(),
        "comment on dotted column should not stay pending"
    );
}

#[test]
fn comment_on_policy_with_dotted_table_attaches() {
    let sql = r#"
        CREATE TABLE mrv."a.b" (id integer PRIMARY KEY);
        CREATE POLICY "p.q" ON mrv."a.b" FOR SELECT USING (true);
        COMMENT ON POLICY "p.q" ON mrv."a.b" IS 'dotted-table';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema
        .tables
        .get("mrv.a.b")
        .expect("dotted table should parse");
    let policy = table
        .policies
        .iter()
        .find(|p| p.name == "p.q")
        .expect("policy should exist");
    assert_eq!(policy.comment.as_deref(), Some("dotted-table"));
    assert!(schema.pending_comments.is_empty());
}

#[test]
fn comment_on_trigger_with_dotted_name_attaches() {
    let sql = r#"
        CREATE TABLE mrv."t.u" (id integer PRIMARY KEY);
        CREATE TRIGGER "g.h" BEFORE INSERT ON mrv."t.u" FOR EACH ROW EXECUTE FUNCTION fn();
        COMMENT ON TRIGGER "g.h" ON mrv."t.u" IS 'dotted-trigger';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let trigger = schema
        .triggers
        .values()
        .find(|t| t.name == "g.h")
        .expect("dotted trigger should parse");
    assert_eq!(trigger.comment.as_deref(), Some("dotted-trigger"));
    assert!(schema.pending_comments.is_empty());
}

#[test]
fn comment_on_overlong_table_attaches_to_truncated_table() {
    let table = "t".repeat(64);
    let sql = format!(
        "CREATE TABLE {table} (id integer PRIMARY KEY); \
         COMMENT ON TABLE {table} IS 'hello';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .tables
        .get(&format!("public.{}", "t".repeat(63)))
        .expect("table should parse");
    assert_eq!(parsed.comment.as_deref(), Some("hello"));
}

#[test]
fn comment_on_overlong_column_attaches_to_truncated_column() {
    let column = "c".repeat(64);
    let sql = format!(
        "CREATE TABLE orders (id integer PRIMARY KEY, {column} numeric); \
         COMMENT ON COLUMN orders.{column} IS 'amount';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.orders").unwrap();
    let col = table
        .columns
        .get(&"c".repeat(63))
        .expect("column should exist");
    assert_eq!(col.comment.as_deref(), Some("amount"));
}

#[test]
fn trigger_execute_function_name_is_truncated() {
    let func = "f".repeat(64);
    let sql = format!(
        "CREATE TRIGGER trg BEFORE INSERT ON some_table \
         FOR EACH ROW EXECUTE FUNCTION {func}();"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let trigger = schema
        .triggers
        .values()
        .find(|t| t.name == "trg")
        .expect("trigger should parse");
    assert_eq!(trigger.function_name, "f".repeat(63));
}

#[test]
fn comment_on_overlong_trigger_name_attaches() {
    let trigger = "g".repeat(64);
    let sql = format!(
        "CREATE TABLE tbl (id integer PRIMARY KEY); \
         CREATE TRIGGER {trigger} BEFORE INSERT ON tbl FOR EACH ROW EXECUTE FUNCTION fn(); \
         COMMENT ON TRIGGER {trigger} ON tbl IS 'hi';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .triggers
        .values()
        .find(|t| t.name == "g".repeat(63))
        .expect("trigger should parse under its truncated name");
    assert_eq!(parsed.comment.as_deref(), Some("hi"));
    assert!(schema.pending_comments.is_empty());
}

#[test]
fn comment_on_overlong_policy_name_attaches() {
    let policy = "y".repeat(64);
    let sql = format!(
        "CREATE TABLE tbl (id integer PRIMARY KEY); \
         CREATE POLICY {policy} ON tbl FOR SELECT USING (true); \
         COMMENT ON POLICY {policy} ON tbl IS 'hi';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.tbl").unwrap();
    let parsed = table
        .policies
        .iter()
        .find(|p| p.name == "y".repeat(63))
        .expect("policy should attach under its truncated name");
    assert_eq!(parsed.comment.as_deref(), Some("hi"));
    assert!(schema.pending_comments.is_empty());
}

#[test]
fn comment_on_overlong_constraint_name_attaches() {
    let constraint = "k".repeat(64);
    let sql = format!(
        "CREATE TABLE tbl (id integer, CONSTRAINT {constraint} CHECK (id > 0)); \
         COMMENT ON CONSTRAINT {constraint} ON tbl IS 'hi';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert!(
        schema.pending_comments.is_empty(),
        "constraint comment should attach to the truncated constraint, not stay pending"
    );
    assert_eq!(
        schema
            .table_constraint_comments
            .get(&crate::model::ConstraintCommentKey::new(
                "public.tbl",
                "k".repeat(63),
            ))
            .map(String::as_str),
        Some("hi")
    );
}

#[test]
fn comment_on_overlong_aggregate_name_attaches() {
    let aggregate = "a".repeat(64);
    let sql = format!(
        "CREATE AGGREGATE {aggregate}(integer) (SFUNC = int4pl, STYPE = integer); \
         COMMENT ON AGGREGATE {aggregate}(integer) IS 'hi';"
    );
    let schema = parse_sql_string(&sql).unwrap();
    let parsed = schema
        .aggregates
        .get(&format!("public.{}(integer)", "a".repeat(63)))
        .expect("aggregate should be stored under its truncated name");
    assert_eq!(parsed.comment.as_deref(), Some("hi"));
    assert!(schema.pending_comments.is_empty());
}

#[test]
fn comment_on_table_accepts_dollar_quoted_literal() {
    let sql = r#"
        CREATE TABLE t (id integer PRIMARY KEY);
        COMMENT ON TABLE t IS $$holds ' and " chars literally$$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(
        table.comment.as_deref(),
        Some(r#"holds ' and " chars literally"#)
    );
}

#[test]
fn comment_on_table_accepts_tagged_dollar_quoted_literal() {
    let sql = r#"
        CREATE TABLE t (id integer PRIMARY KEY);
        COMMENT ON TABLE t IS $tag$body with $$ inside$tag$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.comment.as_deref(), Some("body with $$ inside"));
}

#[test]
fn comment_on_function_accepts_tagged_dollar_quoted_literal() {
    let sql = r#"
        CREATE FUNCTION foo() RETURNS void LANGUAGE sql AS $$ SELECT 1 $$;
        COMMENT ON FUNCTION foo() IS $fn$body with $$ and ' inside$fn$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.foo()").unwrap();
    assert_eq!(func.comment.as_deref(), Some("body with $$ and ' inside"));
}

#[test]
fn comment_on_table_accepts_unicode_string_literal() {
    let sql = r#"
        CREATE TABLE t (id integer PRIMARY KEY);
        COMMENT ON TABLE t IS U&'caf\00e9';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.comment.as_deref(), Some("café"));
}

#[test]
fn comment_on_function_null_clears_comment() {
    let sql = r#"
        CREATE FUNCTION foo() RETURNS void LANGUAGE sql AS $$ SELECT 1 $$;
        COMMENT ON FUNCTION foo() IS NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.foo()").unwrap();
    assert!(func.comment.is_none());
}

#[test]
fn comment_on_table_doubled_quote_unescaped() {
    let sql = r#"
        CREATE TABLE t (id integer PRIMARY KEY);
        COMMENT ON TABLE t IS 'it''s a table';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.comment.as_deref(), Some("it's a table"));
}

#[test]
fn comment_on_aggregate_captures_text() {
    let sql = r#"
        CREATE AGGREGATE public.group_concat(text) (
            SFUNC = public._group_concat,
            STYPE = text
        );
        COMMENT ON AGGREGATE public.group_concat(text) IS 'Concatenates text values';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let aggregate = schema
        .aggregates
        .get("public.group_concat(text)")
        .expect("aggregate should be parsed");
    assert_eq!(
        aggregate.comment.as_deref(),
        Some("Concatenates text values")
    );
}

#[test]
fn comment_on_aggregate_roundtrips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE AGGREGATE mrv.group_concat(text) (
            SFUNC = mrv._group_concat,
            STYPE = text
        );
        COMMENT ON AGGREGATE mrv.group_concat(text) IS 'Concatenates text values';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    let aggregate = reparsed
        .aggregates
        .get("mrv.group_concat(text)")
        .expect("aggregate should survive roundtrip");
    assert_eq!(
        aggregate.comment.as_deref(),
        Some("Concatenates text values"),
        "aggregate comment should be preserved after roundtrip"
    );
}

#[test]
fn comment_on_aggregate_null_clears_comment() {
    let sql = r#"
        CREATE AGGREGATE public.group_concat(text) (
            SFUNC = public._group_concat,
            STYPE = text
        );
        COMMENT ON AGGREGATE public.group_concat(text) IS NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let aggregate = schema.aggregates.get("public.group_concat(text)").unwrap();
    assert!(aggregate.comment.is_none());
}

#[test]
fn comment_on_extension_captures_text() {
    let sql = r#"
        CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
        COMMENT ON EXTENSION "uuid-ossp" IS 'UUID helpers';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let ext = schema
        .extensions
        .get("uuid-ossp")
        .expect("extension should be parsed");
    assert_eq!(ext.comment.as_deref(), Some("UUID helpers"));
}

#[test]
fn comment_on_extension_null_clears_comment() {
    let sql = r#"
        CREATE EXTENSION IF NOT EXISTS hstore;
        COMMENT ON EXTENSION hstore IS NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let ext = schema.extensions.get("hstore").unwrap();
    assert!(ext.comment.is_none());
}

#[test]
fn comment_on_extension_roundtrips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE EXTENSION IF NOT EXISTS hstore;
        COMMENT ON EXTENSION hstore IS 'key/value store';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    let ext = reparsed
        .extensions
        .get("hstore")
        .expect("extension should survive roundtrip");
    assert_eq!(ext.comment.as_deref(), Some("key/value store"));
}

#[test]
fn comment_on_policy_captures_text() {
    let sql = r#"
        CREATE TABLE public.users (id serial);
        ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
        CREATE POLICY p_self ON public.users USING (true);
        COMMENT ON POLICY p_self ON public.users IS 'self-access only';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    schema
        .tables
        .get("public.users")
        .expect("users should exist")
        .policies
        .iter()
        .find(|p| p.name == "p_self")
        .map(|p| {
            assert_eq!(p.comment.as_deref(), Some("self-access only"));
        })
        .expect("policy p_self should be parsed");
}

#[test]
fn comment_on_policy_null_clears_comment() {
    let sql = r#"
        CREATE TABLE public.users (id serial);
        ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
        CREATE POLICY p_self ON public.users USING (true);
        COMMENT ON POLICY p_self ON public.users IS NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let policy = schema
        .tables
        .get("public.users")
        .unwrap()
        .policies
        .iter()
        .find(|p| p.name == "p_self")
        .unwrap();
    assert!(policy.comment.is_none());
}

#[test]
fn comment_on_policy_roundtrips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE TABLE public.users (id serial);
        ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
        CREATE POLICY p_self ON public.users USING (true);
        COMMENT ON POLICY p_self ON public.users IS 'self-access only';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    let policy = reparsed
        .tables
        .get("public.users")
        .expect("users should survive roundtrip")
        .policies
        .iter()
        .find(|p| p.name == "p_self")
        .expect("policy should survive roundtrip");
    assert_eq!(policy.comment.as_deref(), Some("self-access only"));
}

#[test]
fn comment_on_constraint_on_table_captures_text() {
    let sql = r#"
        CREATE TABLE public.users (
            id serial,
            CONSTRAINT users_pkey PRIMARY KEY (id),
            CONSTRAINT users_email_chk CHECK (id > 0)
        );
        COMMENT ON CONSTRAINT users_email_chk ON public.users IS 'positive id';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(
        schema
            .table_constraint_comments
            .get(&crate::model::ConstraintCommentKey::new(
                "public.users",
                "users_email_chk",
            ))
            .map(String::as_str),
        Some("positive id"),
    );
    assert!(schema.domain_constraint_comments.is_empty());
}

#[test]
fn comment_on_constraint_null_clears_comment() {
    let sql = r#"
        CREATE TABLE public.users (
            id serial,
            CONSTRAINT users_id_chk CHECK (id > 0)
        );
        COMMENT ON CONSTRAINT users_id_chk ON public.users IS 'positive id';
        COMMENT ON CONSTRAINT users_id_chk ON public.users IS NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(!schema.table_constraint_comments.contains_key(
        &crate::model::ConstraintCommentKey::new("public.users", "users_id_chk",)
    ));
}

#[test]
fn comment_on_constraint_on_domain_captures_text() {
    let sql = r#"
        CREATE DOMAIN public.amount AS INTEGER CONSTRAINT amount_positive CHECK (VALUE > 0);
        COMMENT ON CONSTRAINT amount_positive ON DOMAIN public.amount IS 'must be positive';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(
        schema
            .domain_constraint_comments
            .get(&crate::model::ConstraintCommentKey::new(
                "public.amount",
                "amount_positive",
            ))
            .map(String::as_str),
        Some("must be positive"),
    );
    assert!(schema.table_constraint_comments.is_empty());
}

#[test]
fn comment_on_constraint_roundtrips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE TABLE public.users (
            id serial,
            CONSTRAINT users_id_chk CHECK (id > 0)
        );
        COMMENT ON CONSTRAINT users_id_chk ON public.users IS 'positive id';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    assert_eq!(
        reparsed
            .table_constraint_comments
            .get(&crate::model::ConstraintCommentKey::new(
                "public.users",
                "users_id_chk",
            ))
            .map(String::as_str),
        Some("positive id"),
    );
}

#[test]
fn comment_on_constraint_on_domain_roundtrips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE DOMAIN public.amount AS INTEGER CONSTRAINT amount_positive CHECK (VALUE > 0);
        COMMENT ON CONSTRAINT amount_positive ON DOMAIN public.amount IS 'must be positive';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    assert_eq!(
        reparsed
            .domain_constraint_comments
            .get(&crate::model::ConstraintCommentKey::new(
                "public.amount",
                "amount_positive",
            ))
            .map(String::as_str),
        Some("must be positive"),
    );
}

#[test]
fn comment_on_constraint_dropped_when_parent_table_missing() {
    let sql = r#"
        COMMENT ON CONSTRAINT orphan_chk ON public.missing IS 'orphaned';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.table_constraint_comments.is_empty());
}

#[test]
fn comment_on_function_attaches_when_args_use_int_alias() {
    let sql = r#"
        CREATE FUNCTION add(a int, b int) RETURNS int LANGUAGE sql AS $$ SELECT a + b $$;
        COMMENT ON FUNCTION add(int, int) IS 'Adds two ints';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.add(integer, integer)")
        .expect("function should be stored under canonical signature");
    assert_eq!(func.comment.as_deref(), Some("Adds two ints"));
}

#[test]
fn comment_on_function_attaches_when_args_have_names() {
    let sql = r#"
        CREATE FUNCTION add(a int, b int) RETURNS int LANGUAGE sql AS $$ SELECT a + b $$;
        COMMENT ON FUNCTION add(a int, b int) IS 'Adds two ints';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.add(integer, integer)")
        .expect("function should be stored under canonical signature");
    assert_eq!(func.comment.as_deref(), Some("Adds two ints"));
}

#[test]
fn comment_on_function_attaches_when_args_have_in_modes() {
    let sql = r#"
        CREATE FUNCTION upsert(IN id int, IN name text) RETURNS int LANGUAGE sql AS $$ SELECT id $$;
        COMMENT ON FUNCTION upsert(IN id int, IN name text) IS 'Upsert by id';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.upsert(integer, text)")
        .expect("function should be stored under canonical signature");
    assert_eq!(func.comment.as_deref(), Some("Upsert by id"));
}

#[test]
fn comment_on_function_attaches_when_args_mix_in_and_out_modes() {
    let sql = r#"
        CREATE FUNCTION upsert_out(IN id int, OUT result text) RETURNS void LANGUAGE sql AS $$ SELECT '' $$;
        COMMENT ON FUNCTION upsert_out(IN id int, OUT result text) IS 'Upsert with OUT';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.upsert_out(integer, text)")
        .expect("function should be stored under canonical signature");
    assert_eq!(func.comment.as_deref(), Some("Upsert with OUT"));
}

#[test]
fn comment_on_function_attaches_when_arg_uses_variadic() {
    let sql = r#"
        CREATE FUNCTION concat_all(VARIADIC arr text[]) RETURNS text LANGUAGE sql AS $$ SELECT '' $$;
        COMMENT ON FUNCTION concat_all(VARIADIC arr text[]) IS 'Join variadic';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.concat_all(text[])")
        .expect("function should be stored under canonical signature");
    assert_eq!(func.comment.as_deref(), Some("Join variadic"));
}

#[test]
fn comment_on_aggregate_attaches_when_arg_uses_int_alias() {
    let sql = r#"
        CREATE AGGREGATE public.sum_squares(int) (
            SFUNC = public._sum_squares,
            STYPE = int
        );
        COMMENT ON AGGREGATE public.sum_squares(int) IS 'Sum of squares';
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let aggregate = schema
        .aggregates
        .get("public.sum_squares(integer)")
        .expect("aggregate should be stored under canonical signature");
    assert_eq!(aggregate.comment.as_deref(), Some("Sum of squares"));
}

#[test]
fn parses_grant_on_enum_type() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        GRANT USAGE ON TYPE user_role TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.grants.len(), 1);
    assert_eq!(enum_type.grants[0].grantee, "app_user");
    assert!(enum_type.grants[0].privileges.contains(&Privilege::Usage));
}

#[test]
fn parses_grant_with_grant_option() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO app_user WITH GRANT OPTION;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    let grant = &table.grants[0];
    assert_eq!(grant.grantee, "app_user");
    assert!(grant.with_grant_option);
}

#[test]
fn schema_wide_grants_fold_unquoted_schema_names() {
    let schema = parse_sql_string(
        r#"CREATE SCHEMA "MiXeD";
           CREATE TABLE "MiXeD".items (id integer);
           GRANT SELECT ON ALL TABLES IN SCHEMA MIXED TO reader;
           REVOKE SELECT ON ALL TABLES IN SCHEMA mixed FROM reader;"#,
    )
    .unwrap();
    assert!(schema.tables["MiXeD.items"].grants.is_empty());
}

#[test]
fn current_user_and_current_role_grants_alias_but_quoted_names_do_not() {
    let schema = parse_sql_string(
        r#"CREATE TABLE items (id integer);
           GRANT SELECT ON items TO CURRENT_USER, current_role, "current_user", "CURRENT_ROLE";
           REVOKE SELECT ON items FROM current_user;"#,
    )
    .unwrap();
    let grantees: BTreeSet<_> = schema.tables["public.items"]
        .grants
        .iter()
        .map(|grant| grant.grantee.as_str())
        .collect();
    assert_eq!(
        grantees,
        BTreeSet::from(["\0CURRENT_ROLE", "\0current_user"])
    );
}

#[test]
fn parses_grant_to_public() {
    let schema = parse_sql_string(
        r#"CREATE TABLE users (id integer);
           GRANT SELECT ON users TO PuBlIc, "public", "Public", "PUBLIC", "current_user", CURRENT_USER;"#,
    )
    .unwrap();
    let grants = &schema.tables["public.users"].grants;
    assert_eq!(
        grants
            .iter()
            .map(|grant| grant.grantee.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from([
            "PUBLIC",
            "\0PUBLIC",
            "Public",
            "\0current_user",
            "CURRENT_ROLE"
        ])
    );
}

#[test]
fn parses_multiple_grants_on_same_object() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO user1;
        GRANT INSERT, UPDATE ON users TO user2;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 2);
    assert_eq!(table.grants[0].grantee, "user1");
    assert_eq!(table.grants[1].grantee, "user2");
}

#[test]
fn parses_grant_on_domain() {
    let sql = r#"
        CREATE DOMAIN email AS TEXT;
        GRANT USAGE ON TYPE email TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let domain = schema.domains.get("public.email").unwrap();
    assert_eq!(domain.grants.len(), 1);
    assert_eq!(domain.grants[0].grantee, "app_user");
    assert!(domain.grants[0].privileges.contains(&Privilege::Usage));
}

#[test]
fn parses_grant_to_quoted_grantee_with_hyphen() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO "app-user";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "app-user");
}

#[test]
fn parses_grant_to_quoted_grantee_with_dot() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO "service.account";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "service.account");
}

#[test]
fn parses_grant_to_quoted_grantee_with_space() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO "my user role";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "my user role");
}

#[test]
fn parses_revoke_from_quoted_grantee_with_special_chars() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO "app-user";
        REVOKE SELECT ON users FROM "app-user";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 0);
}

#[test]
fn parses_revoke_all_privileges() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT, INSERT ON users TO app_user;
        REVOKE SELECT, INSERT ON users FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 0);
}

#[test]
fn parses_revoke_partial_privileges() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT, INSERT, UPDATE ON users TO app_user;
        REVOKE INSERT ON users FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    let grant = &table.grants[0];
    assert_eq!(grant.grantee, "app_user");
    assert!(grant.privileges.contains(&Privilege::Select));
    assert!(!grant.privileges.contains(&Privilege::Insert));
    assert!(grant.privileges.contains(&Privilege::Update));
}

#[test]
fn parses_revoke_grant_option_for() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO app_user WITH GRANT OPTION;
        REVOKE GRANT OPTION FOR SELECT ON users FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    let grant = &table.grants[0];
    assert_eq!(grant.grantee, "app_user");
    assert!(grant.privileges.contains(&Privilege::Select));
    assert!(!grant.with_grant_option);
}

#[test]
fn parses_revoke_from_public() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO PUBLIC;
        REVOKE SELECT ON users FROM PUBLIC;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 0);
}

#[test]
fn parses_revoke_on_table_keyword() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON TABLE users TO app_user;
        REVOKE SELECT ON TABLE users FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 0);
}

#[test]
fn parses_revoke_on_function() {
    let sql = r#"
        CREATE FUNCTION get_user(user_id integer) RETURNS text AS $$ SELECT 'user'; $$ LANGUAGE sql;
        GRANT EXECUTE ON FUNCTION get_user(integer) TO app_user;
        REVOKE EXECUTE ON FUNCTION get_user(integer) FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema.functions.get("public.get_user(integer)").unwrap();
    assert_eq!(func.grants.len(), 0);
}

#[test]
fn parses_revoke_on_sequence() {
    let sql = r#"
        CREATE SEQUENCE user_id_seq;
        GRANT USAGE ON SEQUENCE user_id_seq TO app_user;
        REVOKE USAGE ON SEQUENCE user_id_seq FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.user_id_seq").unwrap();
    assert_eq!(seq.grants.len(), 0);
}

#[test]
fn parses_revoke_on_schema() {
    let sql = r#"
        CREATE SCHEMA app;
        GRANT USAGE ON SCHEMA app TO app_user;
        REVOKE USAGE ON SCHEMA app FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let pg_schema = schema.schemas.get("app").unwrap();
    assert_eq!(pg_schema.grants.len(), 0);
}

#[test]
fn parses_revoke_on_type() {
    let sql = r#"
        CREATE TYPE status AS ENUM ('active', 'inactive');
        GRANT USAGE ON TYPE status TO app_user;
        REVOKE USAGE ON TYPE status FROM app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.status").unwrap();
    assert_eq!(enum_type.grants.len(), 0);
}

#[test]
fn parses_revoke_preserves_other_grantees() {
    let sql = r#"
        CREATE TABLE users (id INTEGER PRIMARY KEY);
        GRANT SELECT ON users TO user1;
        GRANT SELECT ON users TO user2;
        REVOKE SELECT ON users FROM user1;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.grants.len(), 1);
    assert_eq!(table.grants[0].grantee, "user2");
}

#[test]
fn parses_unique_constraint_in_create_table() {
    let sql = r#"
        CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            email TEXT NOT NULL,
            CONSTRAINT users_email_unique UNIQUE (email)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    let unique_idx = table
        .indexes
        .iter()
        .find(|idx| idx.name == "users_email_unique")
        .expect("UNIQUE constraint should be parsed as an index");

    assert!(unique_idx.unique, "Index should be marked as unique");
    assert!(unique_idx.is_constraint);
    assert_eq!(unique_idx.columns, vec!["email"]);
}

#[test]
fn parses_unique_constraint_from_alter_table() {
    let sql = r#"
        CREATE TABLE "auth"."mfa_amr_claims" (
            "id" uuid NOT NULL PRIMARY KEY,
            "session_id" uuid NOT NULL,
            "authentication_method" TEXT NOT NULL
        );
        ALTER TABLE "auth"."mfa_amr_claims" ADD CONSTRAINT
            "mfa_amr_claims_session_id_authentication_method_pkey"
            UNIQUE ("session_id", "authentication_method");
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("auth.mfa_amr_claims").unwrap();

    let unique_idx = table
        .indexes
        .iter()
        .find(|idx| idx.name == "mfa_amr_claims_session_id_authentication_method_pkey")
        .expect("UNIQUE constraint from ALTER TABLE should be parsed as an index");

    assert!(unique_idx.unique, "Index should be marked as unique");
    assert!(unique_idx.is_constraint);
    assert_eq!(
        unique_idx.columns,
        vec!["session_id", "authentication_method"]
    );
}

#[test]
fn unique_index_is_not_marked_as_constraint() {
    let sql = r#"
        CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            email TEXT NOT NULL
        );
        CREATE UNIQUE INDEX users_email_idx ON users (email);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    let index = table
        .indexes
        .iter()
        .find(|idx| idx.name == "users_email_idx")
        .expect("unique index should be parsed");

    assert!(index.unique);
    assert!(!index.is_constraint);
}

#[test]
fn partial_unique_index_preserves_where_clause() {
    let sql = r#"
        CREATE TABLE auth.users (
            id BIGINT PRIMARY KEY,
            confirmation_token TEXT
        );
        CREATE UNIQUE INDEX confirmation_token_idx ON auth.users (confirmation_token)
            WHERE (confirmation_token)::text <> ''::text;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("auth.users").unwrap();

    let index = table
        .indexes
        .iter()
        .find(|idx| idx.name == "confirmation_token_idx")
        .expect("partial unique index should be parsed");

    assert!(index.unique);
    assert!(!index.is_constraint);
    assert!(index.predicate.is_some(), "WHERE clause must be preserved");
    assert!(
        index
            .predicate
            .as_ref()
            .unwrap()
            .contains("confirmation_token"),
        "predicate should reference confirmation_token"
    );
}

#[test]
fn parse_alter_table_add_column() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email VARCHAR(255) NOT NULL
);

ALTER TABLE users ADD COLUMN name TEXT;
ALTER TABLE users ADD COLUMN active BOOLEAN NOT NULL DEFAULT true;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.users")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 4); // id, email, name, active

    let name_col = table.columns.get("name").expect("name column should exist");
    assert_eq!(name_col.name, "name");
    assert!(name_col.nullable);
    assert!(name_col.default.is_none());

    let active_col = table
        .columns
        .get("active")
        .expect("active column should exist");
    assert_eq!(active_col.name, "active");
    assert!(!active_col.nullable);
    assert_eq!(active_col.default.as_deref(), Some("true"));
}

#[test]
fn parse_alter_table_add_column_serial() {
    let sql = r#"
CREATE TABLE items (
id SERIAL PRIMARY KEY
);

ALTER TABLE items ADD COLUMN version SERIAL;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.items")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 2); // id, version

    let version_col = table
        .columns
        .get("version")
        .expect("version column should exist");
    assert_eq!(version_col.name, "version");
    // SERIAL columns have nextval default
    assert!(version_col.default.as_ref().unwrap().contains("nextval"));

    // Should have created the sequence
    assert!(schema.sequences.contains_key("public.items_version_seq"));
}

#[test]
fn parse_alter_table_drop_column() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email VARCHAR(255) NOT NULL,
name TEXT,
deprecated_field TEXT
);

ALTER TABLE users DROP COLUMN deprecated_field;
ALTER TABLE users DROP COLUMN name;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.users")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 2); // id, email

    assert!(table.columns.contains_key("id"));
    assert!(table.columns.contains_key("email"));
    assert!(!table.columns.contains_key("name"));
    assert!(!table.columns.contains_key("deprecated_field"));
}

#[test]
fn parse_alter_table_add_and_drop_column() {
    let sql = r#"
CREATE TABLE products (
id SERIAL PRIMARY KEY,
name TEXT NOT NULL,
old_price NUMERIC
);

ALTER TABLE products DROP COLUMN old_price;
ALTER TABLE products ADD COLUMN price NUMERIC(10, 2) NOT NULL DEFAULT 0;
ALTER TABLE products ADD COLUMN description TEXT;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.products")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 4); // id, name, price, description

    assert!(!table.columns.contains_key("old_price"));
    assert!(table.columns.contains_key("price"));
    assert!(table.columns.contains_key("description"));

    let price_col = table
        .columns
        .get("price")
        .expect("price column should exist");
    assert!(!price_col.nullable);
    assert_eq!(price_col.default.as_deref(), Some("0"));
}

#[test]
fn parse_drop_table() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT);
CREATE TABLE posts (id SERIAL PRIMARY KEY, title TEXT);
DROP TABLE users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.tables.contains_key("public.users"));
    assert!(schema.tables.contains_key("public.posts"));
}

#[test]
fn parse_drop_table_if_exists() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY);
DROP TABLE IF EXISTS nonexistent;
DROP TABLE IF EXISTS users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");
    assert!(!schema.tables.contains_key("public.users"));
}

#[test]
fn parse_drop_table_qualified() {
    let sql = r#"
CREATE SCHEMA auth;
CREATE TABLE auth.users (id SERIAL PRIMARY KEY);
DROP TABLE auth.users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");
    assert!(!schema.tables.contains_key("auth.users"));
}

#[test]
fn parse_drop_view() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT);
CREATE VIEW active_users AS SELECT * FROM users;
DROP VIEW active_users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(schema.tables.contains_key("public.users"));
    assert!(!schema.views.contains_key("public.active_users"));
}

#[test]
fn parse_drop_index() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT);
CREATE INDEX users_email_idx ON users (email);
DROP INDEX users_email_idx;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    let table = &schema.tables["public.users"];
    assert!(table.indexes.iter().all(|i| i.name != "users_email_idx"));
}

#[test]
fn parse_alter_index_rename_renames_in_model() {
    let sql = r#"
CREATE TABLE t (id INT);
CREATE INDEX old_idx ON t (id);
ALTER INDEX old_idx RENAME TO new_idx;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    let table = &schema.tables["public.t"];
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, "new_idx");
}

#[test]
fn parse_alter_index_rename_qualified() {
    let sql = r#"
CREATE TABLE t (id INT);
CREATE INDEX old_idx ON t (id);
ALTER INDEX public.old_idx RENAME TO new_idx;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    let table = &schema.tables["public.t"];
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, "new_idx");
}

#[test]
fn parse_alter_index_rename_unknown_errors() {
    let sql = r#"
CREATE TABLE t (id INT);
ALTER INDEX notdeclared RENAME TO foo;
"#;
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("notdeclared"));
}

#[test]
fn parse_drop_sequence() {
    let sql = r#"
CREATE SEQUENCE user_id_seq;
CREATE SEQUENCE post_id_seq;
DROP SEQUENCE user_id_seq;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.sequences.contains_key("public.user_id_seq"));
    assert!(schema.sequences.contains_key("public.post_id_seq"));
}

#[test]
fn parse_drop_type() {
    let sql = r#"
CREATE TYPE status AS ENUM ('active', 'inactive');
CREATE TYPE role AS ENUM ('admin', 'user');
DROP TYPE status;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.enums.contains_key("public.status"));
    assert!(schema.enums.contains_key("public.role"));
}

#[test]
fn parse_drop_function() {
    let sql = r#"
CREATE FUNCTION add_one(x INTEGER) RETURNS INTEGER LANGUAGE sql AS 'SELECT x + 1';
CREATE FUNCTION add_two(x INTEGER) RETURNS INTEGER LANGUAGE sql AS 'SELECT x + 2';
DROP FUNCTION add_one(INTEGER);
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.functions.keys().any(|k| k.contains("add_one")));
    assert!(schema.functions.keys().any(|k| k.contains("add_two")));
}

#[test]
fn parse_drop_trigger() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY);
CREATE FUNCTION log_changes() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
CREATE TRIGGER users_audit AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION log_changes();
DROP TRIGGER users_audit ON users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");
    assert!(!schema.triggers.contains_key("public.users.users_audit"));
}

#[test]
fn parse_drop_policy() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY);
ALTER TABLE users ENABLE ROW LEVEL SECURITY;
CREATE POLICY users_policy ON users FOR ALL USING (true);
DROP POLICY users_policy ON users;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    let table = &schema.tables["public.users"];
    assert!(table.policies.is_empty());
}

#[test]
fn parse_drop_domain() {
    let sql = r#"
CREATE DOMAIN email_address AS TEXT CHECK (VALUE ~ '@');
CREATE DOMAIN positive_int AS INTEGER CHECK (VALUE > 0);
DROP DOMAIN email_address;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.domains.contains_key("public.email_address"));
    assert!(schema.domains.contains_key("public.positive_int"));
}

#[test]
fn parse_drop_extension() {
    let sql = r#"
CREATE EXTENSION pgcrypto;
CREATE EXTENSION uuid_ossp;
DROP EXTENSION pgcrypto;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.extensions.contains_key("pgcrypto"));
    assert!(
        schema.extensions.contains_key("uuid_ossp") || schema.extensions.contains_key("uuid-ossp")
    );
}

#[test]
fn parse_alter_table_rename_table() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email TEXT NOT NULL
);

ALTER TABLE users RENAME TO customers;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.tables.contains_key("public.users"));
    assert!(schema.tables.contains_key("public.customers"));

    let table = schema
        .tables
        .get("public.customers")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 2);
    assert!(table.columns.contains_key("id"));
    assert!(table.columns.contains_key("email"));
}

#[test]
fn parse_alter_table_rename_column() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email TEXT NOT NULL,
username TEXT
);

ALTER TABLE users RENAME COLUMN username TO display_name;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.users")
        .expect("Table should exist");
    assert_eq!(table.columns.len(), 3);
    assert!(table.columns.contains_key("id"));
    assert!(table.columns.contains_key("email"));
    assert!(!table.columns.contains_key("username"));
    assert!(table.columns.contains_key("display_name"));
}

#[test]
fn parse_alter_table_rename_constraint() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email TEXT NOT NULL
);
CREATE INDEX users_email_idx ON users (email);

ALTER TABLE users RENAME CONSTRAINT users_email_idx TO users_email_index;
"#;

    let schema = parse_sql_string(sql).expect("Should parse");

    let table = schema
        .tables
        .get("public.users")
        .expect("Table should exist");

    assert!(table.indexes.iter().all(|i| i.name != "users_email_idx"));
    assert!(table.indexes.iter().any(|i| i.name == "users_email_index"));
}

#[test]
fn parses_alter_default_privileges_for_role_in_schema() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE ADMIN IN SCHEMA public
        GRANT SELECT, INSERT ON TABLES TO APP_User, "App_User";
    "#;

    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.default_privileges.len(), 2);
    let dp = schema
        .default_privileges
        .iter()
        .find(|dp| dp.grantee == "app_user")
        .unwrap();
    assert!(schema
        .default_privileges
        .iter()
        .any(|dp| dp.grantee == "App_User"));
    assert_eq!(dp.target_role, "admin");
    assert_eq!(dp.schema, Some("public".to_string()));
    assert_eq!(dp.object_type, DefaultPrivilegeObjectType::Tables);
    assert_eq!(dp.grantee, "app_user");
    assert!(dp.privileges.contains(&Privilege::Select));
    assert!(dp.privileges.contains(&Privilege::Insert));
    assert!(!dp.with_grant_option);
}

#[test]
fn cascading_object_revokes_require_a_grant_chain_model() {
    let error = parse_sql_string(
        "CREATE TABLE users (id integer);
         GRANT SELECT ON users TO reader WITH GRANT OPTION;
         REVOKE GRANT OPTION FOR SELECT ON users FROM reader CASCADE;",
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("REVOKE ... CASCADE is unsupported"));
}

#[test]
fn parses_alter_default_privileges_global() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin
        GRANT ALL ON SEQUENCES TO app_user WITH GRANT OPTION;
    "#;

    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.default_privileges.len(), 1);

    let dp = &schema.default_privileges[0];
    assert_eq!(dp.target_role, "admin");
    assert_eq!(dp.schema, None);
    assert_eq!(dp.object_type, DefaultPrivilegeObjectType::Sequences);
    assert!(dp.with_grant_option);
}

#[test]
fn parses_alter_default_privileges_implicit_role() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES IN SCHEMA api
        GRANT EXECUTE ON FUNCTIONS TO service_role;
    "#;

    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.default_privileges.len(), 1);

    let dp = &schema.default_privileges[0];
    assert_eq!(dp.target_role, "CURRENT_ROLE");
    assert_eq!(dp.schema, Some("api".to_string()));
    assert_eq!(dp.object_type, DefaultPrivilegeObjectType::Functions);
}

#[test]
fn parses_alter_default_privileges_revoke() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public
        REVOKE SELECT ON TABLES FROM app_user;
    "#;

    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.default_privileges.len(), 0);
}

#[test]
fn parses_alter_type_owner_to_quoted_role() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        ALTER TYPE user_role OWNER TO "Owner With Spaces";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.owner, Some("Owner With Spaces".to_string()));
}

#[test]
fn ignores_alter_type_owner_to_current_role() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        ALTER TYPE user_role OWNER TO CURRENT_ROLE;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.owner, None);
}

#[test]
fn ignores_alter_type_owner_to_current_user() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        ALTER TYPE user_role OWNER TO CURRENT_USER;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.owner, None);
}

#[test]
fn ignores_alter_type_owner_to_session_user() {
    let sql = r#"
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        ALTER TYPE user_role OWNER TO SESSION_USER;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enum_type = schema.enums.get("public.user_role").unwrap();
    assert_eq!(enum_type.owner, None);
}

#[test]
fn parses_alter_type_set_schema_no_model_effect() {
    let sql = r#"
        CREATE SCHEMA staging;
        CREATE TYPE user_role AS ENUM ('admin', 'user');
        ALTER TYPE user_role SET SCHEMA staging;
    "#;
    let schema = parse_sql_string(sql).expect("ALTER TYPE SET SCHEMA must parse without error");
    assert!(schema.enums.contains_key("public.user_role"));
}

#[test]
fn parses_alter_type_attribute_ops_no_model_effect() {
    let sql = r#"
        CREATE TYPE composite_t AS (a int);
        ALTER TYPE composite_t ADD ATTRIBUTE b text;
        ALTER TYPE composite_t ALTER ATTRIBUTE b SET DATA TYPE varchar(64);
        ALTER TYPE composite_t RENAME ATTRIBUTE b TO bb;
        ALTER TYPE composite_t DROP ATTRIBUTE bb;
    "#;
    parse_sql_string(sql).expect("ALTER TYPE attribute ops must parse without error");
}

#[test]
fn parses_alter_schema_owner_to_no_model_effect() {
    let sql = r#"
        CREATE SCHEMA foo;
        ALTER SCHEMA "foo" OWNER TO "bar";
    "#;
    let schema = parse_sql_string(sql).expect("ALTER SCHEMA OWNER TO must parse without error");
    assert!(schema.schemas.contains_key("foo"));
}

#[test]
fn alter_schema_owner_to_does_not_warn() {
    let sql = "ALTER SCHEMA \"foo\" OWNER TO \"bar\";";
    let findings = find_unrecognized_statements(sql);
    assert!(
        findings.is_empty(),
        "expected no unrecognized findings for ALTER SCHEMA OWNER TO, got: {findings:?}"
    );
}

#[test]
fn parses_alter_default_privileges_multi_grantee() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public
        GRANT SELECT ON TABLES TO app_user, reporting_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let grantees: BTreeSet<String> = schema
        .default_privileges
        .iter()
        .map(|dp| dp.grantee.clone())
        .collect();
    assert_eq!(
        grantees,
        BTreeSet::from(["app_user".to_string(), "reporting_user".to_string()])
    );
    for dp in &schema.default_privileges {
        assert_eq!(dp.target_role, "admin");
        assert_eq!(dp.schema, Some("public".to_string()));
        assert_eq!(dp.object_type, DefaultPrivilegeObjectType::Tables);
        assert_eq!(dp.privileges, BTreeSet::from([Privilege::Select]));
        assert!(!dp.with_grant_option);
    }
}

#[test]
fn parses_alter_default_privileges_multi_schema() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public, api
        GRANT SELECT ON TABLES TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let schemas: BTreeSet<Option<String>> = schema
        .default_privileges
        .iter()
        .map(|dp| dp.schema.clone())
        .collect();
    assert_eq!(
        schemas,
        BTreeSet::from([Some("public".to_string()), Some("api".to_string())])
    );
}

#[test]
fn parses_alter_default_privileges_multi_role() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin, deployer IN SCHEMA public
        GRANT SELECT ON TABLES TO app_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let roles: BTreeSet<String> = schema
        .default_privileges
        .iter()
        .map(|dp| dp.target_role.clone())
        .collect();
    assert_eq!(
        roles,
        BTreeSet::from(["admin".to_string(), "deployer".to_string()])
    );
}

#[test]
fn parses_alter_default_privileges_revoke_multi_grantee() {
    let sql = r#"
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public
        GRANT SELECT, INSERT ON TABLES TO app_user, reporting_user;

        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public
        REVOKE INSERT ON TABLES FROM app_user, reporting_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert_eq!(schema.default_privileges.len(), 2);
    for dp in &schema.default_privileges {
        assert_eq!(dp.privileges, BTreeSet::from([Privilege::Select]));
    }
}

#[test]
fn user_host_grantee_is_skipped_from_grantee_to_role_name() {
    use sqlparser::ast::Ident;

    let user = Ident::new("app_user");
    let host = Ident::new("%");
    let grantee = Grantee {
        grantee_type: GranteesType::None,
        name: Some(GranteeName::UserHost {
            user: user.clone(),
            host: host.clone(),
        }),
    };

    assert_eq!(grantee_to_role_name(&grantee), None);
    assert_eq!(
        format_user_host_grantee_skip(&user, &host),
        "warning: pgmold does not model host-qualified grantee 'app_user'@'%' in ALTER DEFAULT PRIVILEGES; dropping this grantee"
    );
}

// Exercises the full `apply_alter_default_privileges` path rather than
// `parse_sql_string`: `PostgreSqlDialect` does not implement
// `supports_user_host_grantee`, so sqlparser can never produce
// `GranteeName::UserHost` from real SQL text through pgmold's parser. The
// variant is still part of the upstream AST pgmold's exhaustive match must
// handle, so it is constructed directly here.
#[test]
fn alter_default_privileges_with_user_host_grantee_skips_without_bogus_role() {
    use sqlparser::ast::{Ident, ObjectName};

    let mut schema = Schema::new();
    let adp = AlterDefaultPrivileges {
        for_roles: vec![Ident::new("admin")],
        in_schemas: vec![Ident::new("public")],
        action: AlterDefaultPrivilegesAction::Grant {
            privileges: Privileges::Actions(vec![Action::Select { columns: None }]),
            object_type: AlterDefaultPrivilegesObjectType::Tables,
            grantees: vec![
                Grantee {
                    grantee_type: GranteesType::None,
                    name: Some(GranteeName::UserHost {
                        user: Ident::new("app_user"),
                        host: Ident::new("%"),
                    }),
                },
                Grantee {
                    grantee_type: GranteesType::None,
                    name: Some(GranteeName::ObjectName(ObjectName::from(vec![Ident::new(
                        "reporting_user",
                    )]))),
                },
            ],
            with_grant_option: false,
        },
    };

    apply_alter_default_privileges(adp, &mut schema);

    assert_eq!(schema.default_privileges.len(), 1);
    assert_eq!(schema.default_privileges[0].grantee, "reporting_user");
}

#[test]
fn parse_drop_schema() {
    let sql = r#"
CREATE SCHEMA staging;
CREATE SCHEMA production;
DROP SCHEMA staging;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");

    assert!(!schema.schemas.contains_key("staging"));
    assert!(schema.schemas.contains_key("production"));
}

#[test]
fn dml_statements_skipped_gracefully() {
    let sql = r#"
CREATE TABLE users (
id SERIAL PRIMARY KEY,
email TEXT NOT NULL UNIQUE
);
INSERT INTO users (email) VALUES ('test@example.com') ON CONFLICT DO NOTHING;
INSERT INTO users (email) VALUES ('a@b.com')
ON CONFLICT (email) DO UPDATE SET email = EXCLUDED.email;
UPDATE users SET email = 'bob@example.com' WHERE id = 1;
DELETE FROM users WHERE id = 1;
"#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.tables.contains_key("public.users"));
}

#[test]
fn parse_boolean_array_column() {
    let sql = r#"
CREATE TABLE settings (
    id BIGINT NOT NULL PRIMARY KEY,
    flags BOOLEAN[] NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.settings").unwrap();
    let flags_col = table.columns.get("flags").unwrap();
    assert_eq!(
        flags_col.data_type,
        PgType::Array(Box::new(PgType::Boolean))
    );
    assert!(!flags_col.nullable);
}

#[test]
fn parse_bool_alias_column() {
    let sql = "CREATE TABLE t (col Bool NOT NULL);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.t"].columns.get("col").unwrap();
    assert_eq!(col.data_type, PgType::Boolean);
    assert!(!col.nullable);
}

#[test]
fn parse_integer_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, scores INTEGER[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"].columns.get("scores").unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::Integer)));
}

#[test]
fn parse_text_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, tags TEXT[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"].columns.get("tags").unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::Text)));
}

#[test]
fn parse_uuid_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, refs UUID[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"].columns.get("refs").unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::Uuid)));
}

#[test]
fn parse_varchar_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, names VARCHAR(100)[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"].columns.get("names").unwrap();
    assert_eq!(
        col.data_type,
        PgType::Array(Box::new(PgType::Varchar(Some(100))))
    );
}

#[test]
fn parse_jsonb_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, metadata JSONB[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"]
        .columns
        .get("metadata")
        .unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::Jsonb)));
}

#[test]
fn parse_fulltext_tsvector_column() {
    let sql = r#"
CREATE TABLE public.film (
    film_id INTEGER NOT NULL,
    fulltext tsvector NOT NULL
);
CREATE INDEX film_fulltext_idx ON public.film USING gist (fulltext);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.film").unwrap();
    let col = table.columns.get("fulltext").unwrap();
    assert_eq!(col.data_type, PgType::BuiltinNamed("tsvector".to_string()));
    assert!(!col.nullable);
    let idx = table
        .indexes
        .iter()
        .find(|i| i.name == "film_fulltext_idx")
        .unwrap();
    assert_eq!(idx.index_type, IndexType::Gist);
    assert_eq!(idx.columns, vec!["fulltext"]);
}

#[test]
fn parse_timestamptz_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, timestamps TIMESTAMP WITH TIME ZONE[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"]
        .columns
        .get("timestamps")
        .unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::TimestampTz)));
}

#[test]
fn parse_network_address_types() {
    let sql = r#"
CREATE TABLE connections (
    id BIGINT PRIMARY KEY,
    ip_address INET NOT NULL,
    network CIDR,
    mac MACADDR,
    mac8 MACADDR8
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.connections").unwrap();

    assert_eq!(
        table.columns.get("ip_address").unwrap().data_type,
        PgType::Inet
    );
    assert_eq!(
        table.columns.get("network").unwrap().data_type,
        PgType::Cidr
    );
    assert_eq!(table.columns.get("mac").unwrap().data_type, PgType::Macaddr);
    assert_eq!(
        table.columns.get("mac8").unwrap().data_type,
        PgType::Macaddr8
    );
}

#[test]
fn parse_inet_array_column() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, addresses INET[]);";
    let schema = parse_sql_string(sql).unwrap();
    let col = schema.tables["public.data"]
        .columns
        .get("addresses")
        .unwrap();
    assert_eq!(col.data_type, PgType::Array(Box::new(PgType::Inet)));
}

#[test]
fn parse_unsupported_type_returns_error() {
    let sql = "CREATE TABLE data (id BIGINT PRIMARY KEY, col BIT(8));";
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("unsupported column type"));
}

#[test]
fn parses_alter_materialized_view_owner() {
    let sql = r#"
        CREATE MATERIALIZED VIEW summary AS SELECT count(*) FROM users;
        ALTER MATERIALIZED VIEW summary OWNER TO analytics_user;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let view = schema.views.get("public.summary").unwrap();
    assert!(view.materialized);
    assert_eq!(view.owner, Some("analytics_user".to_string()));
}

#[test]
fn parses_alter_materialized_view_owner_schema_qualified() {
    let sql = r#"
        CREATE MATERIALIZED VIEW "reporting"."summary" AS SELECT count(*) FROM users;
        ALTER MATERIALIZED VIEW "reporting"."summary" OWNER TO "analytics_user";
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let view = schema.views.get("reporting.summary").unwrap();
    assert!(view.materialized);
    assert_eq!(view.owner, Some("analytics_user".to_string()));
}

#[test]
fn parses_time_column_type() {
    let sql = r#"
CREATE TABLE events (
    id BIGINT NOT NULL,
    start_time TIME NOT NULL,
    end_time TIME WITH TIME ZONE NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.events").unwrap();
    assert_eq!(table.columns["start_time"].data_type, PgType::Time);
    assert_eq!(table.columns["end_time"].data_type, PgType::TimeTz);
}

#[test]
fn parses_interval_column_type() {
    let sql = r#"
CREATE TABLE schedules (
    id BIGINT NOT NULL,
    duration INTERVAL NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.schedules").unwrap();
    assert_eq!(table.columns["duration"].data_type, PgType::Interval);
}

#[test]
fn parses_bytea_column_type() {
    let sql = r#"
CREATE TABLE blobs (
    id BIGINT NOT NULL,
    data BYTEA NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.blobs").unwrap();
    assert_eq!(table.columns["data"].data_type, PgType::Bytea);
}

#[test]
fn parses_char_column_type() {
    let sql = r#"
CREATE TABLE codes (
    id BIGINT NOT NULL,
    code CHAR(10) NOT NULL,
    flag CHAR NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.codes").unwrap();
    assert_eq!(table.columns["code"].data_type, PgType::Char(Some(10)));
    assert_eq!(table.columns["flag"].data_type, PgType::Char(None));
}

#[test]
fn parses_point_and_xml_column_types() {
    let sql = r#"
CREATE TABLE misc (
    id BIGINT NOT NULL,
    coordinates POINT NOT NULL,
    content XML NOT NULL
);
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.misc").unwrap();
    assert_eq!(table.columns["coordinates"].data_type, PgType::Point);
    assert_eq!(table.columns["content"].data_type, PgType::Xml);
}

#[test]
fn parse_sequence_start_minvalue_maxvalue_together() {
    let sql = "CREATE SEQUENCE counter_seq START WITH 10 MINVALUE 1 MAXVALUE 1000 CACHE 5;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.counter_seq").unwrap();
    assert_eq!(seq.start, Some(10));
    assert_eq!(seq.min_value, Some(1));
    assert_eq!(seq.max_value, Some(1000));
    assert_eq!(seq.cache, Some(5));
}

#[test]
fn parse_sequence_reversed_order() {
    let sql = "CREATE SEQUENCE counter_seq MAXVALUE 500 MINVALUE 10 START WITH 10 INCREMENT BY 2;";
    let schema = parse_sql_string(sql).unwrap();
    let seq = schema.sequences.get("public.counter_seq").unwrap();
    assert_eq!(seq.start, Some(10));
    assert_eq!(seq.min_value, Some(10));
    assert_eq!(seq.max_value, Some(500));
    assert_eq!(seq.increment, Some(2));
}

#[test]
fn parse_expression_index() {
    let sql = r#"
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    email TEXT NOT NULL
);
CREATE INDEX idx_users_lower_email ON users (lower(email));
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "idx_users_lower_email")
        .unwrap();
    assert_eq!(index.columns, vec!["lower(email)"]);
}

#[test]
fn grant_select_and_insert_separate_statements_merged() {
    let sql = r#"
CREATE TABLE users (id SERIAL PRIMARY KEY);
GRANT SELECT ON users TO reader;
GRANT INSERT ON users TO reader;
"#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    // Should be merged into a single grant entry for "reader"
    let reader_grants: Vec<_> = table
        .grants
        .iter()
        .filter(|g| g.grantee == "reader")
        .collect();
    assert_eq!(
        reader_grants.len(),
        1,
        "Should have exactly one grant for reader after merging"
    );
    assert!(reader_grants[0]
        .privileges
        .contains(&crate::model::Privilege::Select));
    assert!(reader_grants[0]
        .privileges
        .contains(&crate::model::Privilege::Insert));
}

#[test]
fn line_comment_with_grant_keyword_before_dollar_quoted_function() {
    let sql = r#"
        -- We GRANT the user access to the 'verifier' role.

        CREATE OR REPLACE FUNCTION example_function()
        RETURNS void
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RAISE EXCEPTION 'hello';
        END;
        $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema.functions.contains_key("public.example_function()"));
}

#[test]
fn block_comment_with_grant_keyword_before_dollar_quoted_function() {
    let sql = r#"
        /* GRANT ALL and REVOKE everything; ALTER TABLE too */
        CREATE OR REPLACE FUNCTION block_comment_function()
        RETURNS void
        LANGUAGE plpgsql
        AS $$
        BEGIN
            NULL;
        END;
        $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    assert!(schema
        .functions
        .contains_key("public.block_comment_function()"));
}

#[test]
fn gist_index_method_is_preserved() {
    let sql = r#"
        CREATE TABLE mrv."Polygon" (
            id BIGINT PRIMARY KEY,
            geometry geometry
        );
        CREATE INDEX IF NOT EXISTS "Polygon_geometry_idx"
            ON mrv."Polygon" USING GIST ((geometry::geography))
            WHERE geometry IS NOT NULL;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["mrv.Polygon"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "Polygon_geometry_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::Gist);
}

#[test]
fn gin_index_method_is_preserved() {
    let sql = r#"
        CREATE TABLE public.documents (
            id BIGINT PRIMARY KEY,
            tags TEXT[]
        );
        CREATE INDEX "documents_tags_idx"
            ON public.documents USING GIN (tags);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["public.documents"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "documents_tags_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::Gin);
}

#[test]
fn hash_index_method_is_preserved() {
    let sql = r#"
        CREATE TABLE public.sessions (
            id BIGINT PRIMARY KEY,
            token TEXT
        );
        CREATE INDEX "sessions_token_idx"
            ON public.sessions USING HASH (token);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["public.sessions"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "sessions_token_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::Hash);
}

#[test]
fn brin_index_method_is_preserved() {
    let sql = r#"
        CREATE TABLE public.events (
            id BIGINT PRIMARY KEY,
            ts TIMESTAMPTZ
        );
        CREATE INDEX "events_ts_idx"
            ON public.events USING BRIN (ts);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["public.events"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "events_ts_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::Brin);
}

#[test]
fn spgist_index_method_is_preserved() {
    let sql = r#"
        CREATE TABLE public.pts (
            id BIGINT PRIMARY KEY,
            label TEXT
        );
        CREATE INDEX "pts_label_idx"
            ON public.pts USING SPGIST (label);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["public.pts"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "pts_label_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::SpGist);
}

#[test]
fn unknown_index_access_method_is_a_parse_error_not_a_panic() {
    let sql = r#"
        CREATE TABLE public.items (
            id BIGINT PRIMARY KEY,
            embedding TEXT
        );
        CREATE INDEX "items_embedding_idx"
            ON public.items USING hnsw (embedding);
    "#;
    let err = parse_sql_string(sql).unwrap_err();
    assert_eq!(err.to_string(), "Parse error: unsupported index type: hnsw");
}

#[test]
fn btree_index_method_defaults_when_no_using_clause() {
    let sql = r#"
        CREATE TABLE public.users (
            id BIGINT PRIMARY KEY,
            email TEXT
        );
        CREATE INDEX "users_email_idx" ON public.users (email);
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = &schema.tables["public.users"];
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == "users_email_idx")
        .expect("index should exist");
    assert_eq!(index.index_type, IndexType::BTree);
}

#[test]
fn parses_inline_column_unique_constraint() {
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            email TEXT NOT NULL UNIQUE
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    let unique_idx = table
        .indexes
        .iter()
        .find(|idx| idx.columns == vec!["email".to_string()])
        .expect("inline UNIQUE should produce a unique index on email");

    assert!(unique_idx.unique);
    assert!(unique_idx.is_constraint);
    assert_eq!(unique_idx.name, "users_email_key");
    assert_eq!(unique_idx.index_type, IndexType::BTree);
    assert!(unique_idx.predicate.is_none());
}

#[test]
fn parses_inline_column_named_unique_constraint() {
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            email TEXT NOT NULL CONSTRAINT users_email_uniq UNIQUE
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();

    let unique_idx = table
        .indexes
        .iter()
        .find(|idx| idx.name == "users_email_uniq")
        .expect("named inline UNIQUE should use the provided constraint name");

    assert!(unique_idx.unique);
    assert!(unique_idx.is_constraint);
    assert_eq!(unique_idx.columns, vec!["email".to_string()]);
}

#[test]
fn inline_unique_matches_out_of_line_unique() {
    // Both forms use the UNNAMED out-of-line constraint to exercise the default-name
    // fallback path. Postgres introspection names this `{table}_{column}_key` regardless
    // of whether the UNIQUE was written inline or out-of-line, so the parser must agree.
    let inline_sql = r#"
        CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            email TEXT NOT NULL UNIQUE
        );
    "#;
    let out_of_line_sql = r#"
        CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            email TEXT NOT NULL,
            UNIQUE (email)
        );
    "#;

    let inline = parse_sql_string(inline_sql).unwrap();
    let out_of_line = parse_sql_string(out_of_line_sql).unwrap();

    let inline_table = inline.tables.get("public.users").unwrap();
    let ool_table = out_of_line.tables.get("public.users").unwrap();

    assert_eq!(inline_table.indexes, ool_table.indexes);
}

#[test]
fn parses_inline_column_references_foreign_key() {
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enrollments = schema.tables.get("public.enrollments").unwrap();

    assert_eq!(enrollments.foreign_keys.len(), 1);
    let fk = &enrollments.foreign_keys[0];
    assert_eq!(fk.name, "enrollments_user_id_fkey");
    assert_eq!(fk.columns, vec!["user_id".to_string()]);
    assert_eq!(fk.referenced_schema, "public");
    assert_eq!(fk.referenced_table, "users");
    assert_eq!(fk.referenced_columns, vec!["id".to_string()]);
    assert_eq!(fk.on_delete, ReferentialAction::NoAction);
    assert_eq!(fk.on_update, ReferentialAction::NoAction);
}

#[test]
fn parses_inline_column_references_with_on_delete_cascade() {
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE ON UPDATE RESTRICT
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enrollments = schema.tables.get("public.enrollments").unwrap();
    let fk = &enrollments.foreign_keys[0];

    assert_eq!(fk.on_delete, ReferentialAction::Cascade);
    assert_eq!(fk.on_update, ReferentialAction::Restrict);
}

#[test]
fn parses_inline_column_references_cross_schema() {
    let sql = r#"
        CREATE SCHEMA auth;
        CREATE TABLE auth.users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE public.enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES auth.users(id)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enrollments = schema.tables.get("public.enrollments").unwrap();
    let fk = &enrollments.foreign_keys[0];

    assert_eq!(fk.referenced_schema, "auth");
    assert_eq!(fk.referenced_table, "users");
    assert_eq!(fk.referenced_columns, vec!["id".to_string()]);
}

#[test]
fn parses_inline_column_named_references_foreign_key() {
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL
                CONSTRAINT enrollments_user_fk REFERENCES users(id)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let enrollments = schema.tables.get("public.enrollments").unwrap();

    assert_eq!(enrollments.foreign_keys.len(), 1);
    assert_eq!(enrollments.foreign_keys[0].name, "enrollments_user_fk");
}

#[test]
fn parses_inline_column_check_constraint() {
    let sql = r#"
        CREATE TABLE products (
            id SERIAL PRIMARY KEY,
            price BIGINT NOT NULL CHECK (price > 0)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let products = schema.tables.get("public.products").unwrap();

    assert_eq!(products.check_constraints.len(), 1);
    let check = &products.check_constraints[0];
    assert_eq!(check.name, "products_price_check");
    assert_eq!(check.expression, "price > 0");
}

#[test]
fn parses_inline_column_named_check_constraint() {
    let sql = r#"
        CREATE TABLE products (
            id SERIAL PRIMARY KEY,
            price BIGINT NOT NULL CONSTRAINT price_positive CHECK (price > 0)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let products = schema.tables.get("public.products").unwrap();

    assert_eq!(products.check_constraints.len(), 1);
    assert_eq!(products.check_constraints[0].name, "price_positive");
    assert_eq!(products.check_constraints[0].expression, "price > 0");
}

#[test]
fn inline_column_constraints_survive_dump_roundtrip() {
    use crate::dump::generate_dump;

    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            email TEXT NOT NULL UNIQUE
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            seats INTEGER NOT NULL CHECK (seats > 0)
        );
    "#;

    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();

    assert_eq!(
        schema.tables.get("public.users"),
        reparsed.tables.get("public.users"),
        "users table should be identical after dump+reparse"
    );
    assert_eq!(
        schema.tables.get("public.enrollments"),
        reparsed.tables.get("public.enrollments"),
        "enrollments table should be identical after dump+reparse"
    );
}

#[test]
fn inline_references_without_column_list_is_rejected() {
    // Inline `REFERENCES parent` with no column list is ambiguous for us: Postgres resolves
    // it to the parent's PK at DDL time and `pg_catalog` stores the actual column. If the
    // parser stored an empty `referenced_columns`, every subsequent `plan` would emit a
    // spurious DROP+ADD cycle. Require the column to be explicit.
    let sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users
        );
    "#;

    let err = parse_sql_string(sql).expect_err(
        "inline REFERENCES without a column list must be rejected, not silently accepted",
    );
    match err {
        crate::util::SchemaError::ParseError(msg) => {
            let expected = "Inline REFERENCES on column \"public\".\"enrollments\".\"user_id\" \
                must specify the referenced column explicitly (e.g. REFERENCES \"users\"(id)). \
                Postgres resolves the bare form to the parent's primary key at DDL time and \
                stores the resolved column in pg_catalog; the parser cannot infer it without \
                ordering-sensitive lookups, so leaving it empty would cause a spurious \
                DROP+ADD cycle on every subsequent plan.";
            assert_eq!(msg, expected);
        }
        other => panic!("expected SchemaError::ParseError, got {other:?}"),
    }
}

#[test]
fn inline_fk_matches_out_of_line_fk() {
    // Exercise the unnamed out-of-line FK default-name fallback. Postgres names unnamed
    // FKs `{table}_{col1}_..._fkey`.
    let inline_sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id)
        );
    "#;
    let out_of_line_sql = r#"
        CREATE TABLE users (
            id SERIAL PRIMARY KEY
        );
        CREATE TABLE enrollments (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL,
            FOREIGN KEY (user_id) REFERENCES users(id)
        );
    "#;

    let inline = parse_sql_string(inline_sql).unwrap();
    let out_of_line = parse_sql_string(out_of_line_sql).unwrap();

    assert_eq!(
        inline
            .tables
            .get("public.enrollments")
            .unwrap()
            .foreign_keys,
        out_of_line
            .tables
            .get("public.enrollments")
            .unwrap()
            .foreign_keys
    );
}

#[test]
fn inline_check_matches_out_of_line_check() {
    // Exercise the unnamed out-of-line CHECK default-name fallback. Postgres inspects the
    // CHECK expression: when it references exactly one column, the name is
    // `{table}_{column}_check` (matching the inline form); otherwise `{table}_check`.
    let inline_sql = r#"
        CREATE TABLE products (
            id SERIAL PRIMARY KEY,
            price BIGINT NOT NULL CHECK (price > 0)
        );
    "#;
    let out_of_line_sql = r#"
        CREATE TABLE products (
            id SERIAL PRIMARY KEY,
            price BIGINT NOT NULL,
            CHECK (price > 0)
        );
    "#;

    let inline = parse_sql_string(inline_sql).unwrap();
    let out_of_line = parse_sql_string(out_of_line_sql).unwrap();

    assert_eq!(
        inline
            .tables
            .get("public.products")
            .unwrap()
            .check_constraints,
        out_of_line
            .tables
            .get("public.products")
            .unwrap()
            .check_constraints
    );
}

#[test]
fn out_of_line_unnamed_unique_multi_column_name_matches_postgres() {
    // Postgres names an unnamed multi-column UNIQUE as `{table}_{col1}_{col2}..._key`.
    let sql = r#"
        CREATE TABLE sessions (
            a INTEGER NOT NULL,
            b INTEGER NOT NULL,
            c INTEGER NOT NULL,
            UNIQUE (a, b)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let sessions = schema.tables.get("public.sessions").unwrap();

    let idx = sessions
        .indexes
        .iter()
        .find(|i| i.columns == vec!["a".to_string(), "b".to_string()])
        .expect("UNIQUE (a, b) index should exist");
    assert_eq!(idx.name, "sessions_a_b_key");
}

#[test]
fn out_of_line_unnamed_check_multi_column_name_matches_postgres() {
    // A CHECK expression referencing multiple columns gets the bare `{table}_check` name
    // from Postgres — there is no single column to embed.
    let sql = r#"
        CREATE TABLE ranges (
            lo INTEGER NOT NULL,
            hi INTEGER NOT NULL,
            CHECK (lo < hi)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let ranges = schema.tables.get("public.ranges").unwrap();

    assert_eq!(ranges.check_constraints.len(), 1);
    assert_eq!(ranges.check_constraints[0].name, "ranges_check");
}

#[test]
fn inline_check_referencing_different_column_uses_referenced_column_name() {
    // Postgres names unnamed CHECK constraints after the columns the expression *references*,
    // not the column they are attached to. If the inline path naively embeds the defining
    // column into the default name, convergence fails: introspection observes
    // `{table}_{referenced}_check`, the parser emits `{table}_{defining}_check`, and every
    // plan cycles DROP+ADD.
    let sql = r#"
        CREATE TABLE products (
            price INTEGER NOT NULL,
            quantity INTEGER NOT NULL CHECK (price > 0)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let products = schema.tables.get("public.products").unwrap();

    assert_eq!(products.check_constraints.len(), 1);
    assert_eq!(
        products.check_constraints[0].name, "products_price_check",
        "inline CHECK naming must follow the referenced column, not the defining column"
    );
}

#[test]
fn inline_check_referencing_no_column_uses_table_name() {
    // An inline CHECK whose expression references no table column (e.g. `CHECK (true)`) has
    // no single column to embed; Postgres falls back to the bare `{table}_check` name.
    let sql = r#"
        CREATE TABLE flags (
            id INTEGER NOT NULL CHECK (true)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let flags = schema.tables.get("public.flags").unwrap();

    assert_eq!(flags.check_constraints.len(), 1);
    assert_eq!(flags.check_constraints[0].name, "flags_check");
}

#[test]
fn inline_check_constraint_name_is_truncated_to_63_bytes() {
    // Postgres silently truncates identifiers at NAMEDATALEN-1 (63 bytes). If the parser
    // emits a longer name than introspection observes, every plan will emit DROP+ADD.
    let sql = r#"
        CREATE TABLE a_very_long_table_name_that_pushes_limits (
            a_very_long_column_name_also_pushing_limits BIGINT NOT NULL CHECK (a_very_long_column_name_also_pushing_limits > 0)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema
        .tables
        .get("public.a_very_long_table_name_that_pushes_limits")
        .unwrap();
    assert_eq!(table.check_constraints.len(), 1);
    let name = &table.check_constraints[0].name;
    assert!(
        name.len() <= 63,
        "inline CHECK default name must be truncated to 63 bytes; got {} bytes: {name}",
        name.len()
    );
}

#[test]
fn multiple_unnamed_inline_checks_with_no_column_refs_get_unique_names() {
    // Two inline CHECK constraints whose expressions reference no table column would both
    // collapse to the bare `{table}_check` default. Postgres resolves the collision by
    // appending a numeric suffix (`_check`, `_check1`, ...). Without dedup, sqlgen emits
    // two `ALTER TABLE ADD CONSTRAINT "t_check" CHECK (...)` statements and the second
    // fails at apply with `constraint "t_check" already exists`.
    let sql = r#"
        CREATE TABLE t (
            a NUMERIC NOT NULL CHECK (1 = 1),
            b INTEGER NOT NULL CHECK (2 = 2)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.check_constraints.len(), 2);
    let names: Vec<&str> = table
        .check_constraints
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(
        unique.len(),
        names.len(),
        "every CHECK constraint within a table must have a unique name; got: {names:?}"
    );
    assert!(
        unique.contains("t_check"),
        "first unnamed CHECK should keep the bare `{{table}}_check` name; got: {names:?}"
    );
    assert!(
        unique.contains("t_check1"),
        "second collision should append `1` (Postgres scheme); got: {names:?}"
    );
}

#[test]
fn multiple_unnamed_inline_checks_referencing_same_column_get_unique_names() {
    // Two inline CHECKs both referencing column `a` produce the same base name `t_a_check`
    // under the column-aware default. Postgres assigns `t_a_check` and `t_a_check1`.
    let sql = r#"
        CREATE TABLE t (
            a INTEGER NOT NULL CHECK (a > 0),
            b INTEGER NOT NULL CHECK (a < 100)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.check_constraints.len(), 2);
    let names: std::collections::BTreeSet<&str> = table
        .check_constraints
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert!(names.contains("t_a_check"), "got: {names:?}");
    assert!(names.contains("t_a_check1"), "got: {names:?}");
}

#[test]
fn multiple_unnamed_table_level_checks_get_unique_names() {
    // Out-of-line table-level CHECKs that don't share a single referenced column collapse
    // to `{table}_check`. Two such constraints must resolve via Postgres' suffix scheme.
    let sql = r#"
        CREATE TABLE t (
            a INTEGER,
            b INTEGER,
            CHECK (1 = 1),
            CHECK (2 = 2)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.check_constraints.len(), 2);
    let names: std::collections::BTreeSet<&str> = table
        .check_constraints
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert!(names.contains("t_check"), "got: {names:?}");
    assert!(names.contains("t_check1"), "got: {names:?}");
}

#[test]
fn unnamed_check_does_not_collide_with_explicit_user_name() {
    // If the user explicitly named their CHECK `t_check`, an unnamed CHECK that would
    // otherwise default to `t_check` must dedup to `t_check1` rather than colliding.
    let sql = r#"
        CREATE TABLE t (
            a INTEGER,
            CONSTRAINT t_check CHECK (a > 0),
            CHECK (1 = 1)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.check_constraints.len(), 2);
    let names: std::collections::BTreeSet<&str> = table
        .check_constraints
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert!(names.contains("t_check"), "got: {names:?}");
    assert!(names.contains("t_check1"), "got: {names:?}");
}

#[test]
fn alter_type_add_value_appends() {
    let sql = "CREATE TYPE color AS ENUM ('red', 'blue'); ALTER TYPE color ADD VALUE 'green';";
    let schema = parse_sql_string(sql).expect("Should parse");
    let enum_type = schema.enums.get("public.color").unwrap();
    assert_eq!(
        enum_type.values,
        vec!["red".to_string(), "blue".to_string(), "green".to_string()]
    );
}

#[test]
fn alter_type_add_value_before() {
    let sql =
        "CREATE TYPE color AS ENUM ('red', 'blue'); ALTER TYPE color ADD VALUE 'green' BEFORE 'blue';";
    let schema = parse_sql_string(sql).expect("Should parse");
    let enum_type = schema.enums.get("public.color").unwrap();
    assert_eq!(
        enum_type.values,
        vec!["red".to_string(), "green".to_string(), "blue".to_string()]
    );
}

#[test]
fn alter_type_add_value_after() {
    let sql =
        "CREATE TYPE color AS ENUM ('red', 'blue'); ALTER TYPE color ADD VALUE 'green' AFTER 'red';";
    let schema = parse_sql_string(sql).expect("Should parse");
    let enum_type = schema.enums.get("public.color").unwrap();
    assert_eq!(
        enum_type.values,
        vec!["red".to_string(), "green".to_string(), "blue".to_string()]
    );
}

#[test]
fn alter_type_add_value_if_not_exists_skips() {
    let sql = "CREATE TYPE color AS ENUM ('red', 'blue'); ALTER TYPE color ADD VALUE IF NOT EXISTS 'red';";
    let schema = parse_sql_string(sql).expect("Should parse");
    let enum_type = schema.enums.get("public.color").unwrap();
    assert_eq!(
        enum_type.values,
        vec!["red".to_string(), "blue".to_string()]
    );
}

#[test]
fn alter_type_add_value_if_not_exists_new_value_appends() {
    let sql = "CREATE TYPE color AS ENUM ('red', 'blue'); ALTER TYPE color ADD VALUE IF NOT EXISTS 'green';";
    let schema = parse_sql_string(sql).expect("Should parse");
    let enum_type = schema.enums.get("public.color").unwrap();
    assert_eq!(
        enum_type.values,
        vec!["red".to_string(), "blue".to_string(), "green".to_string()]
    );
}

#[test]
fn alter_type_add_value_unknown_enum_errors() {
    let sql = "ALTER TYPE notdeclared ADD VALUE 'x';";
    let result = parse_sql_string(sql);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("notdeclared"));
}

#[test]
fn parse_materialized_view_with_no_data() {
    let sql = r#"
CREATE TABLE payment (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    amount NUMERIC NOT NULL
);

CREATE MATERIALIZED VIEW public.rental_by_category AS
 SELECT sum(payment.amount) AS total_sales
 FROM payment
 GROUP BY payment.payment_id
 WITH NO DATA;
"#;

    let schema = parse_sql_string(sql).expect("Should parse materialized view with WITH NO DATA");

    assert_eq!(schema.views.len(), 1);
    assert!(schema.views.contains_key("public.rental_by_category"));

    let view = &schema.views["public.rental_by_category"];
    assert_eq!(view.name, "rental_by_category");
    assert!(view.materialized);
}

#[test]
fn parse_materialized_view_with_data() {
    let sql = r#"
CREATE TABLE payment (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    amount NUMERIC NOT NULL
);

CREATE MATERIALIZED VIEW public.rental_by_category AS
 SELECT sum(payment.amount) AS total_sales
 FROM payment
 GROUP BY payment.payment_id
 WITH DATA;
"#;

    let schema = parse_sql_string(sql).expect("Should parse materialized view with WITH DATA");

    assert_eq!(schema.views.len(), 1);
    assert!(schema.views.contains_key("public.rental_by_category"));

    let view = &schema.views["public.rental_by_category"];
    assert_eq!(view.name, "rental_by_category");
    assert!(view.materialized);
}

#[test]
fn alter_table_add_constraint_primary_key_recorded_on_model() {
    let sql = r#"
CREATE TABLE public.language (
    language_id INTEGER NOT NULL,
    name TEXT
);

ALTER TABLE ONLY public.language ADD CONSTRAINT language_pkey PRIMARY KEY (language_id);
"#;
    let schema =
        parse_sql_string(sql).expect("Should parse ALTER TABLE ADD CONSTRAINT ... PRIMARY KEY");

    let table = schema
        .tables
        .get("public.language")
        .expect("language table should exist");
    assert_eq!(
        table.primary_key,
        Some(PrimaryKey {
            columns: vec!["language_id".to_string()],
        }),
        "ALTER TABLE ADD CONSTRAINT PRIMARY KEY must populate table.primary_key"
    );
    assert!(
        !table.columns["language_id"].nullable,
        "PK columns must be NOT NULL"
    );
}

#[test]
fn alter_table_add_constraint_primary_key_using_index_errors_loudly() {
    // PostgreSQL emits this form when a standalone unique index is promoted
    // to a PRIMARY KEY. The model does not yet carry the source-index name,
    // so silently dropping it would produce a CREATE TABLE with no PK and
    // later FK failures. Fail with a clear error instead.
    let sql = r#"
CREATE TABLE public.users (
    id INTEGER NOT NULL,
    email TEXT
);

ALTER TABLE ONLY public.users ADD CONSTRAINT users_pkey PRIMARY KEY USING INDEX users_pkey_idx;
"#;
    let error = parse_sql_string(sql)
        .expect_err("PRIMARY KEY USING INDEX must fail rather than silently drop");
    let message = error.to_string();
    assert!(
        message.contains("PRIMARY KEY USING INDEX"),
        "error should name the unsupported DDL shape, got: {message}"
    );
    assert!(
        message.contains("public.users"),
        "error should name the target table, got: {message}"
    );
}

#[test]
fn attach_partition_range_via_alter_table() {
    let sql = r#"
CREATE TABLE public.payment (
    payment_id BIGINT NOT NULL
) PARTITION BY RANGE (payment_id);

ALTER TABLE ONLY public.payment ATTACH PARTITION public.payment_p2022_01 FOR VALUES FROM ('2022-01-01 00:00:00+00') TO ('2022-02-01 00:00:00+00');
"#;
    let schema = parse_sql_string(sql).expect("Should parse ATTACH PARTITION");

    let partition = schema
        .partitions
        .get("public.payment_p2022_01")
        .expect("partition should exist");
    assert_eq!(partition.parent_schema, "public");
    assert_eq!(partition.parent_name, "payment");
    assert_eq!(partition.schema, "public");
    assert_eq!(partition.name, "payment_p2022_01");
    match &partition.bound {
        PartitionBound::Range { from, to } => {
            assert_eq!(from, &vec!["'2022-01-01 00:00:00+00'".to_string()]);
            assert_eq!(to, &vec!["'2022-02-01 00:00:00+00'".to_string()]);
        }
        _ => panic!("Expected Range bound"),
    }
}

#[test]
fn standalone_create_table_then_attach_partition_moves_to_partitions() {
    let sql = r#"
CREATE TABLE public.payment (
    payment_id BIGINT NOT NULL
) PARTITION BY RANGE (payment_id);

CREATE TABLE public.payment_p2022_01 (
    payment_id BIGINT NOT NULL
);

ALTER TABLE ONLY public.payment ATTACH PARTITION public.payment_p2022_01 FOR VALUES FROM ('2022-01-01 00:00:00+00') TO ('2022-02-01 00:00:00+00');

ALTER TABLE public.payment_p2022_01 OWNER TO postgres;
"#;
    let schema = parse_sql_string(sql).expect("SQL should parse");

    assert!(
        !schema.tables.contains_key("public.payment_p2022_01"),
        "Attached partition must not remain in tables (would emit duplicate CREATE TABLE)"
    );
    assert_eq!(
        schema.tables.len(),
        1,
        "Only the parent `payment` table should remain"
    );
    let partition = schema
        .partitions
        .get("public.payment_p2022_01")
        .expect("partition entry must exist");
    assert_eq!(partition.owner.as_deref(), Some("postgres"));
}

#[test]
fn attach_partition_list_via_alter_table() {
    let sql = r#"
CREATE TABLE public.cities (
    city_name TEXT NOT NULL
) PARTITION BY LIST (city_name);

ALTER TABLE public.cities ATTACH PARTITION public.cities_ab FOR VALUES IN ('a', 'b');
"#;
    let schema = parse_sql_string(sql).expect("Should parse ATTACH PARTITION list");

    let partition = schema
        .partitions
        .get("public.cities_ab")
        .expect("partition should exist");
    assert_eq!(partition.parent_name, "cities");
    match &partition.bound {
        PartitionBound::List { values } => {
            assert_eq!(values, &vec!["'a'".to_string(), "'b'".to_string()]);
        }
        _ => panic!("Expected List bound"),
    }
}

#[test]
fn attach_partition_hash_via_alter_table() {
    let sql = r#"
CREATE TABLE public.orders (
    id INT NOT NULL
) PARTITION BY HASH (id);

ALTER TABLE public.orders ATTACH PARTITION public.orders_p1 FOR VALUES WITH (MODULUS 4, REMAINDER 0);
"#;
    let schema = parse_sql_string(sql).expect("Should parse ATTACH PARTITION hash");

    let partition = schema
        .partitions
        .get("public.orders_p1")
        .expect("partition should exist");
    match &partition.bound {
        PartitionBound::Hash { modulus, remainder } => {
            assert_eq!(*modulus, 4);
            assert_eq!(*remainder, 0);
        }
        _ => panic!("Expected Hash bound"),
    }
}

#[test]
fn attach_partition_default_via_alter_table() {
    let sql = r#"
CREATE TABLE public.logs (
    level TEXT NOT NULL
) PARTITION BY LIST (level);

ALTER TABLE public.logs ATTACH PARTITION public.logs_other DEFAULT;
"#;
    let schema = parse_sql_string(sql).expect("Should parse ATTACH PARTITION default");

    let partition = schema
        .partitions
        .get("public.logs_other")
        .expect("partition should exist");
    assert_eq!(partition.bound, PartitionBound::Default);
}

#[test]
fn detach_partition_via_alter_table() {
    let sql = r#"
CREATE TABLE public.measurement (
    logdate DATE NOT NULL
) PARTITION BY RANGE (logdate);

CREATE TABLE public.measurement_y2021m01 PARTITION OF public.measurement
FOR VALUES FROM ('2021-01-01') TO ('2021-02-01');

ALTER TABLE public.measurement DETACH PARTITION public.measurement_y2021m01;
"#;
    let schema = parse_sql_string(sql).expect("Should parse DETACH PARTITION");

    assert!(
        !schema
            .partitions
            .contains_key("public.measurement_y2021m01"),
        "Detached partition should not appear in schema"
    );
}

#[test]
fn detach_partition_concurrently_via_alter_table() {
    let sql = r#"
CREATE TABLE public.measurement (
    logdate DATE NOT NULL
) PARTITION BY RANGE (logdate);

CREATE TABLE public.measurement_y2021m01 PARTITION OF public.measurement
FOR VALUES FROM ('2021-01-01') TO ('2021-02-01');

ALTER TABLE public.measurement DETACH PARTITION public.measurement_y2021m01 CONCURRENTLY;
"#;
    let schema = parse_sql_string(sql).expect("Should parse DETACH PARTITION CONCURRENTLY");

    assert!(
        !schema
            .partitions
            .contains_key("public.measurement_y2021m01"),
        "Concurrently detached partition should not appear in schema"
    );
}

#[test]
fn create_aggregate_minimal_sfunc_stype() {
    let sql = r#"
CREATE AGGREGATE public.group_concat(text) (
    SFUNC = public._group_concat,
    STYPE = text
);
"#;
    let schema = parse_sql_string(sql).expect("Should parse CREATE AGGREGATE");
    let agg = schema
        .aggregates
        .get("public.group_concat(text)")
        .expect("Aggregate should be stored under signature key");

    assert_eq!(agg.schema, "public");
    assert_eq!(agg.name, "group_concat");
    assert_eq!(agg.args, vec!["text".to_string()]);
    assert_eq!(agg.sfunc_schema, "public");
    assert_eq!(agg.sfunc_name, "_group_concat");
    assert_eq!(agg.stype, "text");
    assert!(agg.finalfunc_name.is_none());
    assert!(agg.initcond.is_none());
    assert!(agg.parallel.is_none());
}

#[test]
fn create_operator_binary_minimal() {
    let sql = r#"
        CREATE FUNCTION public.custom_eq(a integer, b integer) RETURNS boolean
        LANGUAGE sql AS $$ SELECT a = b $$;
        CREATE OPERATOR public.#=# (
            FUNCTION = public.custom_eq,
            LEFTARG = integer,
            RIGHTARG = integer
        );
    "#;
    let schema = parse_sql_string(sql).expect("Should parse CREATE OPERATOR");
    let op = schema
        .operators
        .get("public.#=#(integer, integer)")
        .expect("Operator should be stored under signature key");

    assert_eq!(op.schema, "public");
    assert_eq!(op.name, "#=#");
    assert_eq!(op.left_type.as_deref(), Some("integer"));
    assert_eq!(op.right_type.as_deref(), Some("integer"));
    assert_eq!(op.function_schema, "public");
    assert_eq!(op.function_name, "custom_eq");
    assert!(op.commutator.is_none());
    assert!(op.negator.is_none());
    assert!(op.restrict.is_none());
    assert!(op.join.is_none());
    assert!(!op.hashes);
    assert!(!op.merges);
}

#[test]
fn create_operator_unary_prefix_omits_leftarg() {
    let sql = r#"
        CREATE FUNCTION public.negate(a integer) RETURNS integer
        LANGUAGE sql AS $$ SELECT -a $$;
        CREATE OPERATOR public.!! (
            FUNCTION = public.negate,
            RIGHTARG = integer
        );
    "#;
    let schema = parse_sql_string(sql).expect("Should parse unary prefix CREATE OPERATOR");
    let op = schema
        .operators
        .get("public.!!(NONE, integer)")
        .expect("Operator should be stored under signature key");

    assert!(op.left_type.is_none());
    assert_eq!(op.right_type.as_deref(), Some("integer"));
    assert_eq!(op.function_schema, "public");
    assert_eq!(op.function_name, "negate");
}

#[test]
fn create_operator_full_options_defaults_unqualified_refs_to_pg_catalog() {
    let sql = r#"
        CREATE FUNCTION public.custom_eq(a integer, b integer) RETURNS boolean
        LANGUAGE sql AS $$ SELECT a = b $$;
        CREATE OPERATOR public.#=# (
            FUNCTION = public.custom_eq,
            LEFTARG = integer,
            RIGHTARG = integer,
            COMMUTATOR = #=#,
            NEGATOR = #<>#,
            RESTRICT = eqsel,
            JOIN = eqjoinsel,
            HASHES,
            MERGES
        );
    "#;
    let schema = parse_sql_string(sql).expect("Should parse CREATE OPERATOR with full options");
    let op = schema
        .operators
        .get("public.#=#(integer, integer)")
        .expect("Operator should be stored under signature key");

    assert_eq!(op.commutator.as_deref(), Some("pg_catalog.#=#"));
    assert_eq!(op.negator.as_deref(), Some("pg_catalog.#<>#"));
    assert_eq!(op.restrict.as_deref(), Some("pg_catalog.eqsel"));
    assert_eq!(op.join.as_deref(), Some("pg_catalog.eqjoinsel"));
    assert!(op.hashes);
    assert!(op.merges);
}

#[test]
fn create_operator_round_trips_through_dump() {
    use crate::dump::generate_dump;
    let sql = r#"
        CREATE FUNCTION mrv.custom_eq(a integer, b integer) RETURNS boolean
        LANGUAGE sql AS $$ SELECT a = b $$;
        CREATE OPERATOR mrv.#=# (
            FUNCTION = mrv.custom_eq,
            LEFTARG = integer,
            RIGHTARG = integer,
            COMMUTATOR = #=#,
            NEGATOR = #<>#,
            RESTRICT = eqsel,
            JOIN = eqjoinsel,
            HASHES,
            MERGES
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let dump = generate_dump(&schema, None);
    let reparsed = parse_sql_string(&dump).unwrap();
    let op = reparsed
        .operators
        .get("mrv.#=#(integer, integer)")
        .expect("operator should survive roundtrip");

    assert_eq!(op.function_schema, "mrv");
    assert_eq!(op.function_name, "custom_eq");
    assert_eq!(op.commutator.as_deref(), Some("pg_catalog.#=#"));
    assert_eq!(op.negator.as_deref(), Some("pg_catalog.#<>#"));
    assert_eq!(op.restrict.as_deref(), Some("pg_catalog.eqsel"));
    assert_eq!(op.join.as_deref(), Some("pg_catalog.eqjoinsel"));
    assert!(op.hashes);
    assert!(op.merges);
}

#[test]
fn create_operator_passes_strict_mode() {
    let sql = r#"
        CREATE FUNCTION public.custom_eq(a integer, b integer) RETURNS boolean
        LANGUAGE sql AS $$ SELECT a = b $$;
        CREATE OPERATOR public.#=# (
            FUNCTION = public.custom_eq,
            LEFTARG = integer,
            RIGHTARG = integer
        );
    "#;
    parse_sql_string_with_strict(sql, true)
        .expect("CREATE OPERATOR is modeled and must not be flagged under --strict");
}

#[test]
fn parse_sql_string_with_strict_errors_on_unrecognized() {
    let sql = "\
CREATE TABLE public.users (id serial);
COMMENT ON INDEX public.users_idx IS 'index comment';
";
    let result = parse_sql_string_with_strict(sql, true);
    let err = result.expect_err("strict mode should reject unrecognized statements");
    let message = err.to_string();
    assert!(
        message.contains("COMMENT ON INDEX"),
        "error should mention the offending statement: {message}"
    );
    assert!(
        message.contains("unrecognized"),
        "error should say 'unrecognized': {message}"
    );
}

#[test]
fn parse_sql_string_with_strict_passes_when_clean() {
    let sql = "CREATE TABLE public.users (id serial);";
    parse_sql_string_with_strict(sql, true).expect("clean SQL should parse under strict");
}

#[test]
fn parse_sql_string_does_not_error_on_unrecognized_without_strict() {
    // Regression guard: non-strict parsing keeps warning-only semantics so
    // existing callers are not broken.
    let sql = "\
CREATE TABLE public.users (id serial);
COMMENT ON POLICY p ON public.users IS 'x';
";
    parse_sql_string_with_strict(sql, false).expect("non-strict mode should still parse");
}

#[test]
fn comment_on_constraint_parses_without_error_table_form() {
    let sql = "\
CREATE TABLE public.orders (id serial, total numeric CHECK (total > 0));
COMMENT ON CONSTRAINT orders_total_check ON public.orders IS 'must be positive';
";
    parse_sql_string(sql).expect("COMMENT ON CONSTRAINT should parse");
}

#[test]
fn comment_on_constraint_parses_without_error_domain_form() {
    let sql = "\
CREATE DOMAIN public.email AS text CHECK (VALUE LIKE '%@%');
COMMENT ON CONSTRAINT email_check ON DOMAIN public.email IS 'rough shape';
";
    parse_sql_string(sql).expect("COMMENT ON CONSTRAINT ON DOMAIN should parse");
}

#[test]
fn comment_on_operator_parses_without_error() {
    let sql = "COMMENT ON OPERATOR public.+(integer, integer) IS 'integer addition';";
    parse_sql_string(sql).expect("COMMENT ON OPERATOR should parse");
}

#[test]
fn comment_on_operator_unary_none_parses_without_error() {
    let sql = "COMMENT ON OPERATOR -(NONE, integer) IS 'unary minus';";
    parse_sql_string(sql).expect("COMMENT ON OPERATOR with NONE slot should parse");
}

#[test]
fn comment_on_rule_parses_without_error() {
    let sql = "\
CREATE TABLE public.orders (id serial);
COMMENT ON RULE notify_me ON public.orders IS 'rewrite rule';
";
    parse_sql_string(sql).expect("COMMENT ON RULE should parse");
}

#[test]
fn alter_aggregate_owner_records_pending_owner() {
    let sql = r#"
CREATE AGGREGATE public.group_concat(text) (
    SFUNC = public._group_concat,
    STYPE = text
);

ALTER AGGREGATE public.group_concat(text) OWNER TO postgres;
"#;
    let schema = parse_sql_string(sql).expect("Should parse");
    let agg = schema
        .aggregates
        .get("public.group_concat(text)")
        .expect("Aggregate should exist");

    assert_eq!(agg.owner.as_deref(), Some("postgres"));
}

#[test]
fn function_arg_data_type_preserves_typmod() {
    let sql = r#"
        CREATE FUNCTION public.fmt(amount numeric(10,2)) RETURNS text
        LANGUAGE sql AS $$ SELECT amount::text $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.fmt(numeric)")
        .expect("Function indexed under normalized signature key");
    assert_eq!(func.arguments[0].data_type, "numeric(10,2)");
}

#[test]
fn function_arg_data_type_preserves_array_typmod() {
    let sql = r#"
        CREATE FUNCTION public.with_codes(codes char(2)[]) RETURNS integer
        LANGUAGE sql AS $$ SELECT array_length(codes, 1) $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.with_codes(character[])")
        .expect("Function indexed under normalized signature key");
    assert_eq!(func.arguments[0].data_type, "character(2)[]");
}

#[test]
fn function_return_type_preserves_typmod() {
    let sql = r#"
        CREATE FUNCTION public.tax_rate() RETURNS numeric(5,4)
        LANGUAGE sql AS $$ SELECT 0.0825::numeric(5,4) $$;
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let func = schema
        .functions
        .get("public.tax_rate()")
        .expect("Function exists under empty-args signature");
    assert_eq!(func.return_type, "numeric(5,4)");
}

#[test]
fn aggregate_args_and_stype_preserve_typmod() {
    let sql = r#"
        CREATE AGGREGATE public.scale_avg(numeric(12,4)) (
            SFUNC = public._scale_avg_step,
            STYPE = numeric(12,4)
        );
    "#;
    let schema = parse_sql_string(sql).unwrap();
    let agg = schema
        .aggregates
        .get("public.scale_avg(numeric)")
        .expect("Aggregate indexed under normalized signature key");
    assert_eq!(agg.args, vec!["numeric(12,4)".to_string()]);
    assert_eq!(agg.stype, "numeric(12,4)");
}

#[test]
fn standalone_create_index_name_is_truncated_to_63_bytes() {
    let long_name = "i".repeat(64);
    let truncated = "i".repeat(63);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, val TEXT);
        CREATE INDEX "{long_name}" ON t (val);
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, truncated);
}

#[test]
fn create_trigger_name_is_truncated_to_63_bytes() {
    let long_name = "t".repeat(64);
    let truncated = "t".repeat(63);
    let sql = format!(
        r#"
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
        CREATE TRIGGER "{long_name}"
        AFTER INSERT ON users
        FOR EACH ROW
        EXECUTE FUNCTION audit_fn();
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert_eq!(schema.triggers.len(), 1);
    let (key, trigger) = schema.triggers.iter().next().unwrap();
    assert_eq!(trigger.name, truncated);
    assert_eq!(key, &format!("public.users.{truncated}"));
}

#[test]
fn create_sequence_name_is_truncated_to_63_bytes() {
    let long_name = "s".repeat(64);
    let truncated = "s".repeat(63);
    let sql = format!(r#"CREATE SEQUENCE "{long_name}";"#);
    let schema = parse_sql_string(&sql).unwrap();
    assert_eq!(schema.sequences.len(), 1);
    let (key, seq) = schema.sequences.iter().next().unwrap();
    assert_eq!(seq.name, truncated);
    assert_eq!(key, &format!("public.{truncated}"));
}

#[test]
fn alter_table_add_unique_constraint_name_is_truncated_to_63_bytes() {
    let long_name = "u".repeat(64);
    let truncated = "u".repeat(63);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, val TEXT NOT NULL);
        ALTER TABLE t ADD CONSTRAINT "{long_name}" UNIQUE (val);
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, truncated);
}

#[test]
fn drop_trigger_with_64_byte_name_removes_trigger() {
    let long_name = "t".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
        CREATE TRIGGER "{long_name}"
        AFTER INSERT ON users
        FOR EACH ROW
        EXECUTE FUNCTION audit_fn();
        DROP TRIGGER "{long_name}" ON users;
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert_eq!(
        schema.triggers.len(),
        0,
        "DROP TRIGGER with overlong name must remove the trigger; remaining: {:?}",
        schema.triggers.keys().collect::<Vec<_>>()
    );
}

#[test]
fn alter_table_disable_trigger_with_64_byte_name_updates_state() {
    let long_name = "t".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE users (id BIGINT PRIMARY KEY);
        CREATE FUNCTION audit_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
        CREATE TRIGGER "{long_name}"
        AFTER INSERT ON users
        FOR EACH ROW
        EXECUTE FUNCTION audit_fn();
        ALTER TABLE users DISABLE TRIGGER "{long_name}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert_eq!(schema.triggers.len(), 1);
    let trigger = schema.triggers.values().next().unwrap();
    assert_eq!(trigger.enabled, TriggerEnabled::Disabled);
}

#[test]
fn drop_index_with_64_byte_name_removes_index() {
    let long_name = "i".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, val TEXT);
        CREATE INDEX "{long_name}" ON t (val);
        DROP INDEX "{long_name}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(
        table.indexes.len(),
        0,
        "DROP INDEX with overlong name must remove the index; remaining: {:?}",
        table.indexes.iter().map(|i| &i.name).collect::<Vec<_>>()
    );
}

#[test]
fn drop_sequence_with_64_byte_name_removes_sequence() {
    let long_name = "s".repeat(64);
    let sql = format!(
        r#"
        CREATE SEQUENCE "{long_name}";
        DROP SEQUENCE "{long_name}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    assert_eq!(
        schema.sequences.len(),
        0,
        "DROP SEQUENCE with overlong name must remove the sequence; remaining: {:?}",
        schema.sequences.keys().collect::<Vec<_>>()
    );
}

#[test]
fn drop_policy_with_64_byte_name_removes_policy() {
    let long_name = "p".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, val TEXT);
        ALTER TABLE t ENABLE ROW LEVEL SECURITY;
        CREATE POLICY "{long_name}" ON t FOR SELECT USING (true);
        DROP POLICY "{long_name}" ON t;
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(
        table.policies.len(),
        0,
        "DROP POLICY with overlong name must remove the policy; remaining: {:?}",
        table.policies.iter().map(|p| &p.name).collect::<Vec<_>>()
    );
}

#[test]
fn alter_index_rename_with_64_byte_names_applies_truncation() {
    let long_old = "o".repeat(64);
    let long_new = "n".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, val TEXT);
        CREATE INDEX "{long_old}" ON t (val);
        ALTER INDEX "{long_old}" RENAME TO "{long_new}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.t").unwrap();
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, "n".repeat(63));
}

#[test]
fn overlong_table_name_is_recorded_for_lint() {
    let long = "t".repeat(64);
    let sql = format!("CREATE TABLE \"{long}\" (id BIGINT NOT NULL);");

    let schema = parse_sql_string(&sql).expect("Should parse");

    assert_eq!(
        schema.overlong_identifiers,
        vec![crate::model::OverlongIdentifier {
            kind: "table".to_string(),
            name: long,
        }]
    );
}

#[test]
fn overlong_column_index_and_function_names_are_recorded_for_lint() {
    let long_column = "c".repeat(64);
    let long_index = "i".repeat(70);
    let long_function = "f".repeat(80);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, "{long_column}" TEXT);
        CREATE INDEX "{long_index}" ON t (id);
        CREATE FUNCTION "{long_function}"() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;
        "#
    );

    let schema = parse_sql_string(&sql).expect("Should parse");

    let mut kinds: Vec<&str> = schema
        .overlong_identifiers
        .iter()
        .map(|o| o.kind.as_str())
        .collect();
    kinds.sort_unstable();
    assert_eq!(kinds, vec!["column", "function", "index"]);

    let mut names: Vec<&str> = schema
        .overlong_identifiers
        .iter()
        .map(|o| o.name.as_str())
        .collect();
    names.sort_unstable();
    let mut expected = vec![
        long_column.as_str(),
        long_index.as_str(),
        long_function.as_str(),
    ];
    expected.sort_unstable();
    assert_eq!(names, expected);
}

#[test]
fn overlong_names_truncated_via_the_truncated_ident_path_are_recorded() {
    // PR #343 routes column names (and several other declaration sites) through
    // `truncated_ident`, which reaches the recording chokepoint in
    // `truncate_to_bytes`. Recording must follow that path, not only the model walk
    // that PR #343 made dead for these kinds.
    let long_column = "c".repeat(64);
    let long_enum = "e".repeat(64);
    let long_domain = "d".repeat(64);
    let sql = format!(
        r#"
        CREATE TYPE "{long_enum}" AS ENUM ('a');
        CREATE DOMAIN "{long_domain}" AS integer;
        CREATE TABLE t (id BIGINT NOT NULL, "{long_column}" TEXT);
        "#
    );

    let schema = parse_sql_string(&sql).expect("Should parse");

    let mut recorded: Vec<(&str, &str)> = schema
        .overlong_identifiers
        .iter()
        .map(|o| (o.kind.as_str(), o.name.as_str()))
        .collect();
    recorded.sort_unstable();
    let mut expected = vec![
        ("column", long_column.as_str()),
        ("domain", long_domain.as_str()),
        ("enum", long_enum.as_str()),
    ];
    expected.sort_unstable();
    assert_eq!(recorded, expected);
}

#[test]
fn names_within_the_byte_limit_are_not_recorded_for_lint() {
    let sql = r#"
        CREATE TABLE users (id BIGINT NOT NULL, email TEXT);
        CREATE INDEX users_email_idx ON users (email);
    "#;

    let schema = parse_sql_string(sql).expect("Should parse");

    assert_eq!(schema.overlong_identifiers, Vec::new());
}

#[test]
fn dropped_sequence_does_not_warn_for_the_overlong_name() {
    let long = "s".repeat(64);
    let sql = format!("CREATE SEQUENCE \"{long}\"; DROP SEQUENCE \"{long}\";");

    let schema = parse_sql_string(&sql).expect("Should parse");

    assert_eq!(schema.overlong_identifiers, Vec::new());
}

#[test]
fn renamed_column_does_not_warn_for_the_overlong_old_name() {
    let long_old = "o".repeat(64);
    let sql = format!(
        "CREATE TABLE t (\"{long_old}\" INTEGER); ALTER TABLE t RENAME COLUMN \"{long_old}\" TO short;"
    );

    let schema = parse_sql_string(&sql).expect("Should parse");

    assert_eq!(schema.overlong_identifiers, Vec::new());
}

#[test]
fn renamed_constraint_does_not_warn_for_the_overlong_old_name() {
    let long_old = "o".repeat(64);
    let sql = format!(
        "CREATE TABLE t (id INTEGER, CONSTRAINT \"{long_old}\" CHECK (id > 0)); ALTER TABLE t RENAME CONSTRAINT \"{long_old}\" TO short;"
    );

    let schema = parse_sql_string(&sql).expect("Should parse");

    let names: Vec<&str> = schema
        .overlong_identifiers
        .iter()
        .map(|o| o.name.as_str())
        .collect();
    assert!(
        !names.contains(&long_old.as_str()),
        "old constraint name should not warn: {names:?}"
    );
}

#[test]
fn surviving_overlong_sequence_warns_once_with_sequence_kind() {
    let long = "s".repeat(64);
    let sql = format!("CREATE SEQUENCE \"{long}\";");

    let schema = parse_sql_string(&sql).expect("Should parse");

    assert_eq!(
        schema.overlong_identifiers,
        vec![crate::model::OverlongIdentifier {
            kind: "sequence".to_string(),
            name: long,
        }]
    );
}

#[test]
fn truncate_identifier_stops_at_char_boundary_for_multibyte_input() {
    // `あ` is a 3-byte UTF-8 char. 22 of them is 66 bytes; the 63-byte cap lands on a
    // char boundary (21 chars = 63 bytes), so the result is exactly 63 bytes of valid UTF-8.
    let input = "あ".repeat(22);
    assert_eq!(input.len(), 66);
    let truncated = truncate_identifier(&input);
    assert_eq!(truncated, "あ".repeat(21));
    assert_eq!(truncated.len(), 63);
}

#[test]
fn truncate_identifier_does_not_split_codepoint_below_the_byte_cap() {
    // `À` is a 2-byte UTF-8 char. 32 of them is 64 bytes; byte 63 falls mid-codepoint, so
    // a byte-safe truncation must back off to byte 62 (31 chars), never produce 63 bytes.
    let input = "À".repeat(32);
    assert_eq!(input.len(), 64);
    let truncated = truncate_identifier(&input);
    assert_eq!(truncated, "À".repeat(31));
    assert_eq!(truncated.len(), 62);
}

#[test]
fn dedup_check_constraint_name_does_not_panic_on_multibyte_collision() {
    // The suffix-disambiguation loop truncates the base to fit a numeric suffix. With a
    // multibyte base, the byte offset can land mid-codepoint; a raw byte slice would panic.
    let base = "あ".repeat(22);
    let table = Table {
        schema: "public".to_string(),
        name: "t".to_string(),
        columns: BTreeMap::new(),
        column_order: Vec::new(),
        primary_key: None,
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        check_constraints: vec![CheckConstraint {
            name: truncate_identifier(&base),
            expression: "true".to_string(),
        }],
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

    let chosen = dedup_check_constraint_name(&base, &table.check_constraints);

    assert_ne!(chosen, truncate_identifier(&base));
    assert!(chosen.ends_with('1'));
    assert!(chosen.len() <= 63);
    assert!(chosen.is_char_boundary(chosen.len()));
}

#[test]
fn alter_table_rename_constraint_truncates_new_name_to_63_bytes() {
    let long_new = "n".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE users (id BIGINT NOT NULL, email TEXT NOT NULL);
        CREATE INDEX users_email_idx ON users (email);
        ALTER TABLE users RENAME CONSTRAINT users_email_idx TO "{long_new}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, "n".repeat(63));
}

#[test]
fn alter_table_rename_constraint_matches_already_truncated_old_name() {
    // A 64-char constraint name is stored truncated to 63 bytes at creation time. Renaming
    // from the 64-char form must match the stored 63-byte name, so the old name needs the
    // same truncation before lookup.
    let long_old = "o".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE users (id BIGINT NOT NULL, email TEXT NOT NULL);
        CREATE INDEX "{long_old}" ON users (email);
        ALTER TABLE users RENAME CONSTRAINT "{long_old}" TO users_email_index;
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let table = schema.tables.get("public.users").unwrap();
    assert_eq!(table.indexes.len(), 1);
    assert_eq!(table.indexes[0].name, "users_email_index");
}

#[test]
fn create_table_truncates_table_name_to_63_bytes() {
    let long_name = "t".repeat(64);
    let sql = format!(r#"CREATE TABLE "{long_name}" (id BIGINT NOT NULL);"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "t".repeat(63);
    let table = schema.tables.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(table.name, truncated);
}

#[test]
fn create_table_truncates_multibyte_table_name_at_char_boundary() {
    // `À` is a 2-byte UTF-8 char; 32 of them is 64 bytes. PG clips to 63 bytes, which falls
    // mid-codepoint, so the byte-safe truncation backs off to 31 chars (62 bytes).
    let long_name = "À".repeat(32);
    assert_eq!(long_name.len(), 64);
    let sql = format!(r#"CREATE TABLE "{long_name}" (id BIGINT NOT NULL);"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "À".repeat(31);
    assert_eq!(truncated.len(), 62);
    let table = schema.tables.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(table.name, truncated);
}

#[test]
fn create_view_truncates_view_name_to_63_bytes() {
    let long_name = "v".repeat(64);
    let sql = format!(r#"CREATE VIEW "{long_name}" AS SELECT 1 AS a;"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "v".repeat(63);
    let view = schema.views.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(view.name, truncated);
    assert!(!view.materialized);
}

#[test]
fn create_materialized_view_truncates_view_name_to_63_bytes() {
    let long_name = "m".repeat(64);
    let sql = format!(r#"CREATE MATERIALIZED VIEW "{long_name}" AS SELECT 1 AS a;"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "m".repeat(63);
    let view = schema.views.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(view.name, truncated);
    assert!(view.materialized);
}

#[test]
fn create_enum_type_truncates_type_name_to_63_bytes() {
    let long_name = "e".repeat(64);
    let sql = format!(r#"CREATE TYPE "{long_name}" AS ENUM ('a', 'b');"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "e".repeat(63);
    let enum_type = schema.enums.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(enum_type.name, truncated);
}

#[test]
fn create_domain_truncates_domain_name_to_63_bytes() {
    let long_name = "d".repeat(64);
    let sql = format!(r#"CREATE DOMAIN "{long_name}" AS TEXT;"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "d".repeat(63);
    let domain = schema.domains.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(domain.name, truncated);
}

#[test]
fn create_function_truncates_function_name_to_63_bytes() {
    let long_name = "f".repeat(64);
    let sql = format!(
        r#"CREATE FUNCTION "{long_name}"() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;"#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "f".repeat(63);
    let function = schema
        .functions
        .values()
        .find(|f| f.name == truncated)
        .unwrap();
    assert_eq!(function.name, truncated);
    assert!(schema
        .functions
        .contains_key(&format!("public.{truncated}()")));
}

#[test]
fn create_table_truncates_column_name_to_63_bytes() {
    let long_col = "c".repeat(64);
    let sql = format!(r#"CREATE TABLE t (id BIGINT NOT NULL, "{long_col}" TEXT);"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "c".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    assert!(table.columns.contains_key(&truncated));
    assert_eq!(table.columns.get(&truncated).unwrap().name, truncated);
}

#[test]
fn alter_table_add_column_truncates_column_name_to_63_bytes() {
    let long_col = "c".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL);
        ALTER TABLE t ADD COLUMN "{long_col}" TEXT;
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "c".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    assert!(table.columns.contains_key(&truncated));
    assert_eq!(table.columns.get(&truncated).unwrap().name, truncated);
}

#[test]
fn alter_table_rename_column_truncates_new_name_to_63_bytes() {
    let long_new = "n".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, email TEXT);
        ALTER TABLE t RENAME COLUMN email TO "{long_new}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "n".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    assert!(table.columns.contains_key(&truncated));
    assert!(!table.columns.contains_key("email"));
    assert_eq!(table.columns.get(&truncated).unwrap().name, truncated);
}

#[test]
fn alter_table_rename_column_matches_already_truncated_old_name() {
    // A 64-char column name is stored truncated to 63 bytes at creation time. Renaming from
    // the 64-char form must match the stored 63-byte name, so the old name needs the same
    // truncation before lookup.
    let long_old = "o".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, "{long_old}" TEXT);
        ALTER TABLE t RENAME COLUMN "{long_old}" TO renamed;
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated_old = "o".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    assert!(table.columns.contains_key("renamed"));
    assert!(!table.columns.contains_key(&truncated_old));
    assert_eq!(table.columns.get("renamed").unwrap().name, "renamed");
}

#[test]
fn drop_column_with_64_byte_name_removes_column() {
    // A 64-char column name is stored truncated to 63 bytes at creation time. DROP COLUMN
    // naming the 64-char form must match the stored 63-byte key, so the drop name needs the
    // same truncation before lookup.
    let long_col = "c".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL, "{long_col}" TEXT);
        ALTER TABLE t DROP COLUMN "{long_col}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "c".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    assert!(
        !table.columns.contains_key(&truncated),
        "DROP COLUMN with overlong name must remove the column; remaining: {:?}",
        table.columns.keys().collect::<Vec<_>>()
    );
}

#[test]
fn inline_table_level_primary_key_on_64_byte_column_resolves_truncated_name() {
    // A table-level PRIMARY KEY (...) constraint flows through `apply_primary_key`, which must
    // truncate the column name so it matches the stored 63-byte column key (NOT NULL flip) and
    // the stored PK column name is the truncated form.
    let long_col = "c".repeat(64);
    let sql =
        format!(r#"CREATE TABLE t ("{long_col}" BIGINT NOT NULL, PRIMARY KEY ("{long_col}"));"#);
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "c".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    let pk = table.primary_key.as_ref().unwrap();
    assert_eq!(pk.columns, vec![truncated.clone()]);
    assert!(!table.columns.get(&truncated).unwrap().nullable);
}

#[test]
fn alter_table_add_primary_key_on_64_byte_column_resolves_truncated_name() {
    let long_col = "c".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t ("{long_col}" BIGINT NOT NULL);
        ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY ("{long_col}");
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "c".repeat(63);
    let table = schema.tables.get("public.t").unwrap();
    let pk = table.primary_key.as_ref().unwrap();
    assert_eq!(pk.columns, vec![truncated.clone()]);
    assert!(!table.columns.get(&truncated).unwrap().nullable);
}

#[test]
fn alter_table_rename_table_truncates_new_name_to_63_bytes() {
    let long_new = "n".repeat(64);
    let sql = format!(
        r#"
        CREATE TABLE t (id BIGINT NOT NULL);
        ALTER TABLE t RENAME TO "{long_new}";
        "#
    );
    let schema = parse_sql_string(&sql).unwrap();
    let truncated = "n".repeat(63);
    let table = schema.tables.get(&format!("public.{truncated}")).unwrap();
    assert_eq!(table.name, truncated);
    assert!(!schema.tables.contains_key("public.t"));
}
