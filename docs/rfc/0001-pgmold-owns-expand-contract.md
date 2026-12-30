# RFC 0001: pgmold Owns Expand/Contract Zero-Downtime Migrations

- Author: Filipe Guerreiro
- Status: Accepted
- Created: 2026-05-18
- Stakeholders: pgmold maintainers and teams deploying schema changes

## Decision

pgmold plans and executes supported online migrations itself. It owns the migration state, lock, transient objects and recovery; deployment automation owns the application rollout and verifies that clients have drained at each handoff. Online execution is opt-in. Projects that do not use it keep their ordinary planning and apply workflow without new metadata or deployment steps.

The shared declarative diff and explicit rename declarations drive both preview and execution. Each online migration covers one supported operation family on one ordinary, unpartitioned, non-inherited table. Default builds support column renames; other families require the nondefault `experimental-online` Cargo feature. Unsupported changes or dependencies are rejected before mutation rather than silently falling back to ordinary DDL. Operators review the preview, which omits internal metadata, and run as trusted database operators. SQL expressions supplied for copying are trusted input.

## Why native execution

The sagri v5.4.0 deployment exposed a coordination failure: pgmold tried to apply a policy referring to `supplier_id` before a separate pgroll migration renamed `entity_id`. A single planner and executor can order the physical rename and dependent policy changes in one transaction. pgroll remains an alternative, but keeping it requires two tools and a deploy contract that coordinates their state and recovery. Native execution adds a state machine and recovery obligations to pgmold, while making one tool responsible for the migration and its dependent SQL.

Versioned views require PostgreSQL 15 or later and use invoker security so underlying grants and row-level security apply to the caller. Application connections must use the returned versioned `search_path` during the rollout, then reconnect to the base schema after completion. Fully qualified references, cached connections and prepared statements must be checked by the application team; merely changing a deployment variable does not move existing connections. This handoff is an operational cost, not an automatic guarantee.

## Rename and policy handoff

For `mrv.sampling_project.entity_id` to `supplier_id`, the operator declares the rename and previews the target schema. At start, pgmold exposes `supplier_id` in a versioned view of the same physical `entity_id` column. Old clients use the base table and new clients use the view; no shadow column, synchronization trigger or backfill is needed. The base-table policy cannot refer to `supplier_id` until that physical column is renamed.

After old clients and their pools have drained, completion renames the physical column and applies supported dependent policy changes in the same transaction. New clients continue through the retained view until they reconnect to the base schema; only then can cleanup remove the view. Alternatively, drain new clients and roll back before completion. Operators must upgrade or disable older migration jobs that do not take pgmold's lock before starting, and must not run independent DDL against the affected objects during the migration.

## Execution and recovery

pgmold stores its migration state and executable plan in its owned `_pgmold` metadata schema, and records durable phase and progress checkpoints. Finish existing pre-release migrations before updating to a build with the new state format. A session-level lock serializes cooperating online and ordinary apply commands; it cannot stop older binaries or arbitrary external DDL. Catalog changes and name collisions cause a stop rather than adoption of unknown objects. The operator must inspect status and resolve the cause before retrying; never manually edit metadata or blindly remove an object that may belong to someone else.

A start installs the necessary objects and advances copying, concurrent index work and validation to `ready`. On interruption, inspect `pgmold online status --json`, use its migration ID, and resume. A repeated action after its successful durable transition is safe; a stale ID or a conflicting phase is rejected. Index builds can leave an invalid index after interruption: inspect it and remove it manually only after establishing ownership, then resume. A failed validation requires repairing the data or choosing an allowed rollback.

The last safe rollback point depends on the operation. Renames, additive constraints, conversions and index builds can roll back before completion; a required-column addition can roll back only before `ready`, when the new interface has not yet been exposed. An index drop is irreversible from start. Completion, rollback and cleanup require `--drained`; this is the operator's confirmation, not a check that pgmold has disconnected clients. The [CLI reference](../../site/src/content/docs/reference/cli.md#pgmold-online) gives the commands, limits and operation matrix.

## Release requirements

Release column renames independently only after PostgreSQL 15 and the newest supported major have exercised concurrent old/new reads and writes, permission denials, completion, rollback, reconnects and a second rename. The views must address one physical column until completion. Each release must stand on its own; extend the same recovery checks for each additional supported operation.

Before release, replay modeled command races and crashes against PostgreSQL, including competing workers, lost acknowledgments and failure on either side of durable steps. Record the orders reached, verify acknowledged writes and permissions across successive deployments, and check that cleanup leaves no owned transient objects and an empty ordinary plan for the appropriate schema. Verify unsupported combinations fail before mutation and ordinary apply remains unchanged for projects that do not opt in. Publish the supported version and operation matrix, lock budget, stop conditions, client handoffs and recovery commands with the release.

The bounded model is [`tests/online/Online.tla`](../../tests/online/Online.tla) with [`Online.cfg`](../../tests/online/Online.cfg): two workers, two rows and six operation kinds (rename, index creation, index drop, constraint, conversion and required column). It covers ordinary apply competing with installation, transactional validation and phase commits, non-transactional index changes, writes, copying, disconnects, retries and lost acknowledgments. Drop is irreversible from start; required-column rollback is unavailable from ready. The model abstracts individual SQL statements and permissions, and does not establish application-level correctness.

TLC explored 137,472 distinct guarded states (565,600 generated, depth 44); all configured safety invariants held. With the writer lock disabled, it found stale competing installs in six steps, rollback followed by stale readiness in ten, and both orders of required-column rollback racing validation in twelve. The unsafe run stopped checking the remaining rules after reaching its 100,000-state per-rule limit.

On PostgreSQL 17, [`lifecycle.sh`](../../tests/online/lifecycle.sh) replayed ordinary apply against online start in both orders and completion against rollback in both orders. [`ddl.sh`](../../tests/online/ddl.sh) and [`cutover.sh`](../../tests/online/cutover.sh) replayed interrupted concurrent rollback drops: an invalid index is retried, while an identical replacement is refused. The recovery harness replayed lost acknowledgments and backend termination around install, index checkpoints, copying and rollback; a competing start was rejected while the original writer held the lock. These guarded replays do not reproduce the unsafe model's stale readiness and validation schedules.

```bash
# Set STATECHART to the statechart script; run in a scratch directory
# containing copies of Online.tla and Online.cfg.
sed 's/Guard = TRUE/Guard = FALSE/' Online.cfg > Unsafe.cfg
for c in Unsafe Online; do
  "$STATECHART" Online.tla --config "$c.cfg" --out "$c-result"
done
```
