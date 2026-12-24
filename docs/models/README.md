# Online rename deployment races

These notes let a maintainer rerun the model and turn its schedules into PostgreSQL lifecycle tests. The lifecycle implementation does not yet exist; the PostgreSQL schedules below have not been run.

## Model and bounds

`OnlineRename.tla` models two workers, two fixed plan identities and one database. `phase` is durable plan ownership and lifecycle metadata; `catalog` separately records objects relative to each plan's starting physical name: `old`, `view` (old physical name plus view), `renamed_view` (renamed physical column plus view), or `renamed` (renamed physical column without view). Completion retains the view; cleanup removes it and releases the reservation. Rollback removes the view and retains the old physical name. Each transaction has its own staged phase and catalog values. Commit makes both visible atomically. Disconnect before commit discards staging and releases the lock; a lost acknowledgment occurs only after commit. Retry either starts a fresh transaction or recognizes the durable result, including a rollback already followed by cleanup.

In guarded mode, acquisition serializes all writers and validates durable state while holding the transaction lock through commit. Start and ordinary apply are refused while a plan is active, completed or rolled back but not yet cleaned up. The lock is not held across a client deployment. In unguarded mode, admission uses the earlier begin-time observation and acquisition does not exclude another writer. `OneActive`, `OneReservation`, `PhaseCatalog` and `NoRollbackAfterComplete` inspect durable state or recorded committed history, not worker staging. The finite configurations permit four new operations; retries do not consume this budget. There is no bound on intervening steps, and the reachable finite state space is explored without a state constraint. Deadlock checking is disabled because exhausting the operation budget can legitimately leave no enabled action.

The catalog is a per-plan abstraction, not SQL or a detailed representation of view definitions, permissions, rows, application traffic, PostgreSQL isolation levels or DDL conflicts. It does not model changing one plan's physical name as another plan's input; a fresh plan's `old` is relative to its own starting schema. Ordinary apply represents one idempotent target; `applied` records its result without modeling its SQL or catalog effects. One database lock and atomic transactional DDL/metadata commit are assumptions to test against the lifecycle implementation. No fairness or general eventual-progress property is claimed.

## Reproduce

With Java and a local `tla2tools.jar`, set `TLA2TOOLS` to its absolute path and run from this directory. These commands use TLC 2.19 from tla2tools 1.7.4:

```sh
java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -metadir /tmp/rename-guarded-meta -config Guarded.cfg OnlineRename.tla
java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -metadir /tmp/rename-unguarded-meta -config Unguarded.cfg OnlineRename.tla
java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -metadir /tmp/rename-retry-meta -config RetryWitness.cfg RetryWitness.tla
java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -metadir /tmp/rename-cleanup-meta -config CleanupWitness.cfg LifecycleWitness.tla
java -XX:+UseParallelGC -cp "$TLA2TOOLS" tlc2.TLC -workers 1 -metadir /tmp/rename-rollback-meta -config RollbackWitness.cfg LifecycleWitness.tla
```

Use fresh metadata directories. Guarded mode completed with 426,621 generated and 111,885 distinct states, depth 23, and no invariant violation; TLC exits 0. Unguarded mode exits 12 after `OneActive` fails in eight steps: A begins, acquires and stages start for p; B begins start for q; A commits; B acquires, stages and commits from its stale observation. Both plans are active.

Each witness intentionally violates `NotReached` when its complete goal is reached; TLC exits 12 on success. In the retry witness, A begins, acquires and stages p; B begins and disconnects; A disconnects before commit, releasing its lock and discarding its staging; B retries, acquires, stages and commits p; B loses the acknowledgment and retries, recognizing the committed active phase and view. The visible catalog remains `old` through step 9 and becomes `view` at step 10; B reaches `idle` at step 12. The cleanup witness completes p, removes its view, then starts q. The rollback witness loses the rollback acknowledgment, cleans up p, and confirms the retry still recognizes the committed rollback. These traces show possible progress, not a liveness proof.

## PostgreSQL replay schedules

Use a disposable PostgreSQL database and two independent sessions with explicit barriers at the lifecycle's transaction boundaries once those operations exist. Record metadata and catalog snapshots from a third session; assert that staged changes are not visible before commit and do not survive a terminated transaction.

1. **Competing starts:** A begins start for p and stages its changes while holding the shared transaction lock. B begins start for q and attempts the same lock. Commit A, let B acquire the lock, and assert B rereads durable state and refuses q without creating its objects. The unguarded model's stale-admission order above is the negative comparison.
2. **Completion against rollback:** Start p and commit. A locks and stages completion; B attempts rollback. Commit A, release the lock, and let B acquire it. Assert B observes completion, rejects rollback, and leaves both completion metadata and renamed objects intact. Reverse the acquisition order in a fresh database and assert completion rejects a committed rollback.
3. **Disconnect and lost acknowledgment:** A stages start for p while holding the lock. B attempts the same start; use a barrier and a lock-wait observation to establish that B is waiting, then disconnect B. Terminate A before commit and verify its transaction aborts, its lock is released, and neither metadata nor objects changed. B retries and commits p. Drop B's connection after the server commits but before the client receives the result; retry the same request on a fresh connection and assert it recognizes the durable result without repeating the mutation. Use a controlled proxy or server-side barrier to distinguish this from a disconnect before commit.
4. **Ordinary apply contention:** Hold the lifecycle lock while staging a start, then launch ordinary apply against the same database. Assert apply waits for the same lock and revalidates after start commits; repeat with apply holding the lock first. Confirm no metadata/catalog disagreement after either order.
5. **Cleanup and next start:** Commit p's completion and verify the renamed physical column and compatibility view both exist. Attempt q's start and ordinary apply before cleanup; both must refuse without mutation. After clients leave the view, commit p's cleanup and verify the view is gone but the renamed physical column remains. Start q and verify it can reserve the database and create its view. Also lose a rollback acknowledgment, clean up that plan from another session, and retry the rollback; assert the committed outcome is recognized without another mutation.
