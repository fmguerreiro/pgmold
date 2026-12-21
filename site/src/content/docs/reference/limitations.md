---
title: Known Limitations
description: Architectural limitations of pgmold and recommended workarounds.
---

pgmold compares two snapshots (your SQL schema files as desired state, the live database as current state) and emits the difference. This is simple, deterministic, and safe for most schema changes, but it cannot express certain transitions where the snapshot alone loses the relevant information.

## Renames must be declared

Use the new name in your desired schema, then supply the same `--rename` flags
to `pgmold plan` and `pgmold apply`. The flags work with both SQL files and
Drizzle schemas. PostgreSQL performs a catalog update without moving table data.

| To rename | Example flag |
| --- | --- |
| Column | `--rename public.orders.entity_id:supplier_id` |
| Table | `--rename public.orders:purchases` |
| Index | `--rename index:public.orders.entity_idx:supplier_idx` |

Repeat `--rename` for multiple objects. If you rename a table and one of its
columns or indexes in the same plan, use the table's **old** name in both member
flags. For mixed-case names or names containing punctuation, use PostgreSQL
double quotes inside a shell-quoted value, for example
`--rename 'public."Order"."Entity.ID":"Supplier.ID"'`.

Drop the flags once the rename has run everywhere. A flag that already matches
the live and desired schemas warns without emitting another rename. A flag with
a missing source and no matching destination fails. `plan --reverse` inverts
pending renames; `plan --zero-downtime` cannot be combined with `--rename`.

Without a declaration, pgmold treats the names as separate objects. `apply`
rejects a drop and add of columns on the same table unless you explicitly pass
`--allow-drop-add-pair`. `--allow-destructive` alone does not override that check.

PostgreSQL preserves view output column names. If a view exposed the old column
name, keep that name as an alias in the desired schema unless you intend to change
the view's public interface. Update function bodies that refer to old names;
PostgreSQL does not rewrite names inside function source text.

To rename an object that the flag does not support, such as a constraint, run
the corresponding `ALTER ... RENAME` in PostgreSQL before updating the schema.

### Catching unintended renames in CI

Run `pgmold plan` in CI to preview schema changes without applying them:

```bash
pgmold plan -s sql:schema/ -d "$DATABASE_URL"
```

A plan can succeed even when it contains destructive operations. Review the
output rather than relying on the exit status. If you see `DROP COLUMN entity_id`
paired with `ADD COLUMN supplier_id` for an intended rename, add
`--rename public.orders.entity_id:supplier_id` to the plan and review it again.
`apply` blocks destructive operations by default.
