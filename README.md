<div align="center">
  <img src="logo.png" alt="" width="96" height="96" />
  <h1>pgmold</h1>
  <p>Define your PostgreSQL schema in plain SQL. Let pgmold write the migration.</p>
</div>

Add `email` to your schema:

```diff
-CREATE TABLE users (id bigint PRIMARY KEY);
+CREATE TABLE users (id bigint PRIMARY KEY, email text);
```

pgmold generates the migration:

```sql
ALTER TABLE "public"."users" ADD COLUMN "email" TEXT;
```

Review the SQL before applying it, or [keep your existing migration runner](https://pgmold.dev/docs/guides/adopting/#integrating-with-existing-migration-systems) and generate numbered migration files.

pgmold warns when a migration could block reads or writes. By default, it refuses to drop tables or columns. In CI, you can [catch changes made directly to the database](https://pgmold.dev/docs/guides/ci-cd/).

## Try it without a database

With [Cargo](https://doc.rust-lang.org/cargo/getting-started/installation.html) installed, run these commands in an empty directory:

```bash
cargo install pgmold

echo 'CREATE TABLE users (id bigint PRIMARY KEY);' > before.sql
echo 'CREATE TABLE users (id bigint PRIMARY KEY, email text);' > schema.sql

pgmold diff --from sql:before.sql --to sql:schema.sql
```

## Use an existing database

Replace the example URL with your connection string and export the `public` schema. Start from this file because pgmold can propose dropping objects you leave out.

```bash
export PGMOLD_DATABASE_URL=postgres://localhost/mydb
pgmold dump -o baseline.sql
```

Edit `baseline.sql`, then preview the changes without modifying the database:

```bash
pgmold plan -s sql:baseline.sql
```

For [renames](https://pgmold.dev/docs/reference/limitations/#renames-must-be-declared), pass the same `--rename` flag to both `plan` and `apply`. After reviewing the plan, run `pgmold apply -s sql:baseline.sql` to apply the changes in a transaction.

For column renames that must run while application versions overlap, pgmold also offers opt-in [online migrations](https://pgmold.dev/docs/reference/cli/#pgmold-online). They require PostgreSQL 15 or later and an application deployment that drains and reconnects clients at the indicated handoffs. Other online change families require a build with the nondefault `experimental-online` Cargo feature.

## Documentation

- [Safety rules](https://pgmold.dev/docs/guides/safety/) and [PostgreSQL compatibility](https://pgmold.dev/docs/reference/compatibility/)
- [Multi-file schemas](https://pgmold.dev/docs/guides/multi-file-schemas/) and [filtering objects](https://pgmold.dev/docs/guides/filtering/)
- [CLI reference](https://pgmold.dev/docs/reference/cli/), [GitHub Action](https://pgmold.dev/docs/reference/github-action/) and [Terraform provider](https://pgmold.dev/docs/reference/terraform/)
- [Comparison with other migration tools](https://pgmold.dev/docs/comparisons/overview/)

## Development

Build with `cargo build` or `cargo build -p pgmold-operator` for the Kubernetes operator. Run `cargo test` or `cargo nextest run`. Integration tests require Docker.

[MIT license](LICENSE)
