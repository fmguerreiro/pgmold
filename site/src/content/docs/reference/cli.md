---
title: CLI Commands
description: Complete reference for all pgmold CLI commands
---

## pgmold plan

Generate a migration plan without applying it.

```bash
pgmold plan -s sql:schema.sql -d postgres://localhost/mydb
```

| Flag | Description |
|------|-------------|
| `-s, --schema <SOURCE>` | Schema source (repeatable). Prefix: `sql:` or `drizzle:` |
| `-d, --database <URL>` | PostgreSQL connection string |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--include <PATTERN>` | Include objects matching glob pattern (repeatable) |
| `--exclude <PATTERN>` | Exclude objects matching glob pattern (repeatable) |
| `--include-types <TYPES>` | Include only these object types (comma-separated) |
| `--exclude-types <TYPES>` | Exclude these object types (comma-separated) |
| `--include-extension-objects` | Include objects owned by extensions |
| `--reverse` | Generate rollback plan (reverse direction) |
| `--zero-downtime` | Preview a supported [online migration](#pgmold-online) |
| `--validate <URL>` | Validate migration against a temporary database first |
| `--manage-ownership` | Include ownership management (`ALTER ... OWNER TO`) |
| `--no-manage-grants` | Disable grant/revoke management |
| `--exclude-grants-for-role <ROLE>` | Exclude grants for a specific role (repeatable) |
| `--json` | JSON output |

## pgmold apply

Apply migrations to the database.

```bash
pgmold apply -s sql:schema.sql -d postgres://localhost/mydb
```

| Flag | Description |
|------|-------------|
| `-s, --schema <SOURCE>` | Schema source (repeatable) |
| `-d, --database <URL>` | PostgreSQL connection string |
| `--allow-destructive` | Allow DROP and other destructive operations |
| `--dry-run` | Preview SQL without executing |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--include <PATTERN>` | Include objects matching glob pattern (repeatable) |
| `--exclude <PATTERN>` | Exclude objects matching glob pattern (repeatable) |
| `--include-types <TYPES>` | Include only these object types (comma-separated) |
| `--exclude-types <TYPES>` | Exclude these object types (comma-separated) |
| `--include-extension-objects` | Include objects owned by extensions |
| `--validate <URL>` | Validate migration against a temporary database first |
| `--manage-ownership` | Include ownership management (`ALTER ... OWNER TO`) |
| `--no-manage-grants` | Disable grant/revoke management |
| `--exclude-grants-for-role <ROLE>` | Exclude grants for a specific role (repeatable) |
| `-v, --verbose` | Log each statement execution and result |
| `--json` | JSON output |

## pgmold online

Run an opt-in online migration on PostgreSQL 15 or later. Default builds support column renames. Other change families require a build with the nondefault `experimental-online` Cargo feature, for example `cargo install pgmold --features experimental-online`. Finish existing pre-release migrations before updating to a build with the new state format. The operator must be trusted to run DDL and supply SQL expressions. Preview and start accept one supported change family on one ordinary, unpartitioned, non-inherited table; unsupported combinations and dependencies fail rather than falling back to ordinary apply. Upgrade or disable older migration jobs that do not take pgmold's lock, and stop independent DDL against affected objects during the migration.

For a column rename, put the target shape in `schema.sql`, including any supported dependent policy changes:

```bash
export PGMOLD_DATABASE_URL=postgres://localhost/mydb
pgmold plan --zero-downtime -s sql:schema.sql \
  --rename public.orders.entity_id:supplier_id --role app --json
pgmold online start -s sql:schema.sql \
  --rename public.orders.entity_id:supplier_id --role app --json
pgmold online status --json
```

Review the preview before starting; it omits internal metadata. Start advances to `ready` when copying, index building and validation succeed. Save the ID from the output or status. For a view-based migration, reconnect new application pools using the returned `search_path`; use unqualified table names so they resolve through the versioned view. Verify grants and row-level security for each application role. Existing connections, prepared statements and schema-qualified queries do not automatically switch. In a rename, old and new names address the same physical column; its physical name changes only on completion.

Use explicit columns for `SELECT`, `INSERT`, `UPDATE`, `DELETE` and `RETURNING`. A role's view projects only columns it can read. Do not rely on `SELECT *`, positional inserts or column order: copies add internal columns and a converted column moves to the end of the table. Test the application's queries against the view before deploying. Use direct or session-pooled connections for pgmold so its advisory lock stays on one database session.

Once old clients have stopped using the old interface and their pools have drained:

```bash
pgmold online complete --id "$ID" --drained --json
```

Reconnect new clients to the base schema, drain every connection still using the versioned view, and remove the view:

```bash
pgmold online cleanup --id "$ID" --drained --json
pgmold plan -s sql:schema.sql --json
```

The ordinary plan should be empty. `--drained` is the operator's confirmation; pgmold does not drain clients. To abandon a migration while rollback is still safe, first drain new clients, then run `pgmold online rollback --id "$ID" --drained --json` and check an ordinary plan against the original schema.

### Supported changes

All rows require PostgreSQL 15 or later and use the lock timeout below. Only column renames are supported in default builds; all other changes listed require `experimental-online`. The preview is authoritative for a particular schema; existing dependencies and privileges can further restrict these forms.

| Change | Application and schema prerequisites | Last safe rollback point |
|--------|--------------------------------------|--------------------------|
| Column or table rename | Explicit `--rename` and at least one `--role`; clients switch to the versioned view. Dependent operations must be supported by the rename planner. | Before `complete` |
| Add CHECK or foreign key, or set an existing column NOT NULL | Existing rows must pass validation; new writes must satisfy the installed constraint. | Before `complete` |
| Add, drop or rename ordinary indexes | Concurrent builds use the database's default tablespace and exclude partial, expression and constraint-backed indexes. You cannot drop or replace a replica identity index. A drop is irreversible from start. | Before `complete` for builds or renames; before start for drops |
| Convert one column from text to UUID | Supply reversible `--forward` and `--reverse-expression` expressions containing `$value`; all values and writes must round-trip. No source default or nullability change. | Before `complete` |
| Add one required column | Supply `--populate` producing non-null values; old writes must remain compatible. | Before `ready`, before the new interface is exposed |

Conversions and required-column additions require a stable primary key and at least one `--role`. They use a trigger and batches and reject row-level security, rules and existing triggers. The changed column cannot be generated. Conversion supports only simple non-constraint indexes on the converted column.

For text to UUID, use `--forward '$value::uuid' --reverse-expression '$value::text'`. Existing text must already match PostgreSQL's canonical UUID spelling. Under heavy write load, rollback can slow application requests even while writes continue. Test rollback at your expected write rate before deploying.

For a required column, use a non-null string, numeric or boolean literal, optionally cast to a supported built-in type, for example `--populate "'legacy'::text"`. Until completion, the trigger also fills nulls on writes.

### Options

`plan --zero-downtime` and `online start` accept `-s, --schema <SOURCE>` (repeatable), `-d, --database <URL>` (or `PGMOLD_DATABASE_URL`), `--target-schemas <LIST>`, and the following. Conversion, population and batch options require `experimental-online`.

| Flag | Description |
|------|-------------|
| `--rename <FROM:TO>` | Explicit table, column or index rename; repeatable |
| `--role <ROLE>` | Repeat for each unprivileged application role. Listed roles must not inherit each other's views or have `pg_read_all_data` or `pg_write_all_data`. |
| `--forward <EXPR>` | Forward conversion expression containing `$value` |
| `--reverse-expression <EXPR>` | Reverse conversion expression containing `$value` |
| `--populate <EXPR>` | Expression to populate a required column |
| `--batch-size <ROWS>` | Maximum rows per copy batch; default 500 |
| `--batch-delay-ms <MS>` | Minimum pause after each committed batch; default 0 |
| `--lock-timeout-ms <MS>` | PostgreSQL lock wait timeout; default 1000 ms |
| `--json` | Machine-readable output |

Copies start or resume with a 20 ms pause. pgmold increases it to at most 50 ms when other clients in the same database wait for transaction log writes or when slow queries wait on locks or I/O. It gradually shortens the pause only when it sees no such waits and PostgreSQL reports activity for all clients in the database. If activity is hidden, the pause stays at or above 20 ms. The configured minimum always takes precedence, even above 50 ms.

The timeout bounds individual PostgreSQL lock waits, not total migration duration or concurrent index build time. Choose a budget appropriate for the application, and stop if lock waits, write failures or data validation exceed it. `--zero-downtime` preview cannot be combined with reverse, filtering, grant, destructive or validation options.

### Interrupted migrations

Use `pgmold online status` or `pgmold online status --json` to inspect the current ID, phase, next action, copied row count and view `search_path`. If a role check fails, status still returns the ID and an error, but no `search_path` or next action. If start or a response was interrupted, inspect status before retrying; resume in-progress copying, indexing or validation with `pgmold online resume --id "$ID" --json`. If rollback is interrupted, repeat the rollback command. Completion, cleanup and rollback can be repeated after a lost acknowledgment; stale IDs and incompatible phases are rejected.

If validation fails, repair the data and resume, or roll back if the operation still permits it. A failed concurrent index build may leave an invalid index: inspect it, establish that it belongs to this migration, remove it manually, and resume. If pgmold reports unexpected catalog changes or an object collision, stop and investigate rather than deleting unknown objects or editing `_pgmold` metadata. Rollback after `ready` is not available for a required-column addition, and rollback is unavailable for an index drop after start.

## pgmold diff

Compare two schema sources.

```bash
pgmold diff --from sql:old.sql --to sql:new.sql
```

| Flag | Description |
|------|-------------|
| `--from <SOURCE>` | Source schema |
| `--to <SOURCE>` | Target schema |
| `--json` | JSON output |

## pgmold drift

Detect schema drift between SQL files and a live database.

```bash
pgmold drift -s sql:schema.sql -d postgres://localhost/mydb --json
```

Returns exit code 1 if drift is detected.

| Flag | Description |
|------|-------------|
| `-s, --schema <SOURCE>` | Schema source (repeatable) |
| `-d, --database <URL>` | PostgreSQL connection string |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--json` | JSON output |

## pgmold dump

Export a live database schema to SQL.

```bash
pgmold dump -d postgres://localhost/mydb -o schema.sql
```

| Flag | Description |
|------|-------------|
| `-d, --database <URL>` | PostgreSQL connection string |
| `-o, --output <PATH>` | Output file or directory |
| `--split` | Split into separate files by object type |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--include <PATTERN>` | Include objects matching glob pattern (repeatable) |
| `--exclude <PATTERN>` | Exclude objects matching glob pattern (repeatable) |
| `--include-types <TYPES>` | Include only these object types (comma-separated) |
| `--exclude-types <TYPES>` | Exclude these object types (comma-separated) |
| `--include-extension-objects` | Include objects owned by extensions |
| `--json` | JSON output (includes SQL content and metadata) |

## pgmold lint

Validate a schema against a live database for issues.

```bash
pgmold lint -s sql:schema.sql -d postgres://localhost/mydb
```

| Flag | Description |
|------|-------------|
| `-s, --schema <SOURCE>` | Schema source (repeatable) |
| `-d, --database <URL>` | PostgreSQL connection string |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--include <PATTERN>` | Include objects matching glob pattern (repeatable) |
| `--exclude <PATTERN>` | Exclude objects matching glob pattern (repeatable) |
| `--include-types <TYPES>` | Include only these object types (comma-separated) |
| `--exclude-types <TYPES>` | Exclude these object types (comma-separated) |
| `--include-extension-objects` | Include objects owned by extensions |
| `--manage-ownership` | Include ownership management (`ALTER ... OWNER TO`) |
| `--no-manage-grants` | Disable grant/revoke management |
| `--exclude-grants-for-role <ROLE>` | Exclude grants for a specific role (repeatable) |
| `--json` | JSON output |

## pgmold migrate

Generate a numbered migration file.

```bash
pgmold migrate \
  -s sql:schema/ \
  -d postgres://localhost/mydb \
  --migrations ./migrations \
  --name "add_email_column"
```

Auto-detects the next migration number in the output directory.

| Flag | Description |
|------|-------------|
| `-s, --schema <SOURCE>` | Schema source (repeatable) |
| `-d, --database <URL>` | PostgreSQL connection string |
| `-m, --migrations <DIR>` | Directory for migration files |
| `-n, --name <NAME>` | Migration name/description |
| `--target-schemas <LIST>` | Comma-separated PostgreSQL schemas (default: `public`) |
| `--include <PATTERN>` | Include objects matching glob pattern (repeatable) |
| `--exclude <PATTERN>` | Exclude objects matching glob pattern (repeatable) |
| `--include-types <TYPES>` | Include only these object types (comma-separated) |
| `--exclude-types <TYPES>` | Exclude these object types (comma-separated) |
| `--include-extension-objects` | Include objects owned by extensions |
| `--manage-ownership` | Include ownership management (`ALTER ... OWNER TO`) |
| `--no-manage-grants` | Disable grant/revoke management |
| `--exclude-grants-for-role <ROLE>` | Exclude grants for a specific role (repeatable) |
| `--json` | JSON output |

## pgmold describe

Describe available commands, object types, providers, and filters. Intended for agent introspection.

```bash
pgmold describe
pgmold describe plan
```

| Argument | Description |
|----------|-------------|
| `[COMMAND]` | Optional command name to describe (e.g., `plan`, `apply`) |

Always outputs JSON. No database connection required.

## Schema source prefixes

| Prefix | Description |
|--------|-------------|
| `sql:<path>` | SQL file, directory, or glob pattern |
| `drizzle:<path>` | Drizzle ORM config file |
| `db:<url>` | Live PostgreSQL database |

All commands that accept `-d` also accept a bare `postgres://...` URL without the `db:` prefix.

## Environment variables

| Variable | Description |
|----------|-------------|
| `PGMOLD_DATABASE_URL` | Default value for `-d` on all commands that accept a database URL |
| `PGMOLD_PROD` | Set to `1` to enable production mode (blocks table drops) |
