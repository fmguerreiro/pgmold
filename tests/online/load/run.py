#!/usr/bin/env python3
import argparse
import asyncio
import json
import os
import re
import shlex
import tempfile
from collections import Counter
from contextlib import suppress
from dataclasses import replace
from hashlib import file_digest
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit

import asyncpg

from scenarios import BASE, CASES, seed_sql, setup_sql
from traffic import CONNECTION_ERRORS, Traffic, connect, disconnected, ident, relation, verify_access, verify_writes

CORPUS = Path(__file__).resolve().parents[2] / "corpus/sagri_mrv.sql"
SCHEMAS = "public,mrv,ai,audit,auth,extensions"
CORPUS_ROLES = (
    "authenticated", "service_role", "anon", "supabase_admin", "supabase_auth_admin",
    "dashboard_user", "metabase_ro", "mrv_staging_admin", "mrv_production_admin",
)
TIERS = {"smoke": (10_000, 5, 1), "medium": (1_000_000, 25, 3), "large": (10_000_000, 100, 5)}


def require(condition, details):
    if not condition:
        raise RuntimeError(details)


async def until(fn, description, timeout=60):
    try:
        async with asyncio.timeout(timeout):
            while not (result := await fn()):
                await asyncio.sleep(0.04)
            return result
    except TimeoutError as error:
        raise RuntimeError(f"did not observe {description}") from error


class Command:
    def __init__(self, binary, directory):
        self.binary = binary.resolve()
        self.target = directory / "workload.sql"
        self.corpus = CORPUS.read_bytes()
        self.env = {**os.environ, "PGAPPNAME": "pgmold_load_command"}

    def schema(self):
        return ("-s", f"sql:{self.target}", "--target-schemas", SCHEMAS)

    def write_schema(self, overlay):
        self.target.write_bytes(self.corpus + b"\n" + overlay.encode())

    async def spawn(self, *args):
        return await asyncio.create_subprocess_exec(self.binary, *args, "--json", env=self.env,
                                                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)

    async def run(self, *args, error=None):
        process = await self.spawn(*args)
        return await self.result(process, " ".join(args[:2]), error)

    async def result(self, process, action, error=None):
        out, err = await process.communicate()
        diagnostic = (out + err).decode(errors="replace")
        if error is not None:
            require(process.returncode != 0 and error.lower() in diagnostic.lower(),
                    f"{action}: expected {error!r}, got exit {process.returncode}: {diagnostic[:4000]}")
            return
        require(process.returncode == 0, f"{action} failed ({process.returncode}): {diagnostic[:4000]}")
        return json.loads(out)

    async def plan_empty(self):
        plan = await self.run("plan", *self.schema())
        require(plan.get("statements") == [], f"ordinary plan did not converge: {str(plan)[:2500]}")

    async def status(self):
        return await self.run("online", "status")

    async def action(self, name, state, phase=None, *, error=None):
        drained = () if name == "resume" else ("--drained",)
        result = await self.run("online", name, "--id", state["id"], *drained, error=error)
        if phase:
            require(result["phase"] == phase, f"{name} reached {result['phase']}, not {phase}")
        return result


async def connect_admin(dsn):
    return await asyncpg.connect(dsn, timeout=5, server_settings={"application_name": "pgmold_load_observer"})


async def resources(db):
    return dict(await db.fetchrow("""
        SELECT pg_database_size(current_database()) AS database_bytes,
            pg_current_wal_lsn() - '0/0'::pg_lsn AS wal_bytes,
            (SELECT max(pg_current_wal_lsn() - replay_lsn) FROM pg_stat_replication) AS replica_lag_bytes
    """))


async def sample_locks(dsn, metrics):
    db = None
    try:
        while True:
            try:
                if db is None:
                    db = await connect_admin(dsn)
                locked, lag = await db.fetchrow("""
                    SELECT (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'
                            AND application_name LIKE 'pgmold_load_%') AS lock_waiters,
                           (SELECT max(pg_current_wal_lsn() - replay_lsn) FROM pg_stat_replication) AS replica_lag
                """)
                metrics["max_lock_waiters"] = max(metrics.get("max_lock_waiters", 0), locked)
                if lag is not None:
                    metrics["max_replica_lag_bytes"] = max(metrics.get("max_replica_lag_bytes", 0), int(lag))
            except CONNECTION_ERRORS as error:
                if not disconnected(db, error):
                    raise
                if db is not None:
                    db.terminate()
                    db = None
            await asyncio.sleep(0.1)
    finally:
        if db is not None:
            db.terminate()


async def no_artifacts(db):
    require(not await db.fetchval("""
        SELECT EXISTS (SELECT FROM pg_namespace WHERE nspname ~ '^pgmold_v_[0-9a-f]{16}_[0-9]+$')
            OR EXISTS (SELECT FROM pg_class WHERE relname ~ '^pgmold_[0-9a-f]{16}_')
            OR EXISTS (SELECT FROM pg_attribute WHERE NOT attisdropped AND attname ~ '^pgmold_[0-9a-f]{16}_')
            OR EXISTS (SELECT FROM pg_trigger WHERE tgname ~ '^pgmold_[0-9a-f]{16}_')
            OR EXISTS (SELECT FROM pg_proc WHERE proname ~ '^pgmold_[0-9a-f]{16}_')
            OR EXISTS (SELECT FROM pg_constraint WHERE conname ~ '^pgmold_[0-9a-f]{16}_')
    """), "online migration left transient catalog objects")


async def install(db, cli, rows):
    require(await db.fetchval("""
        SELECT shobj_description(oid, 'pg_database') = 'pgmold disposable online workload'
            AND NOT EXISTS (SELECT FROM pg_namespace WHERE nspname <> 'public'
                            AND nspname <> 'information_schema' AND left(nspname, 3) <> 'pg_')
            AND NOT EXISTS (SELECT FROM pg_class WHERE relnamespace = 'public'::regnamespace)
            AND NOT EXISTS (SELECT FROM pg_extension WHERE extname <> 'plpgsql')
        FROM pg_database WHERE datname = current_database()
    """), "workload requires a fresh database marked 'pgmold disposable online workload' on a dedicated cluster")
    await db.execute(setup_sql)
    for schema in SCHEMAS.split(","):
        await db.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(schema)}")
    for role in CORPUS_ROLES:
        if not await db.fetchval("SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = $1)", role):
            await db.execute(f"CREATE ROLE {ident(role)}")
    cli.write_schema(BASE)
    await cli.run("plan", *cli.schema())
    await cli.run("apply", "--dry-run", *cli.schema())
    await cli.run("apply", *cli.schema())
    # PostgreSQL grants PUBLIC EXECUTE on new functions, after the first plan reads ACLs.
    acl_plan = await cli.run("plan", *cli.schema())
    if acl_plan["statements"]:
        require(all(sql.startswith("REVOKE EXECUTE ON FUNCTION ") for sql in acl_plan["statements"]),
                f"unexpected bootstrap changes after the first apply: {acl_plan['statements'][:10]}")
        await cli.run("apply", "--dry-run", *cli.schema())
        await cli.run("apply", *cli.schema())
    await cli.plan_empty()
    await db.execute("CREATE SCHEMA load_receipts; CREATE TABLE load_receipts.requests (request bigint PRIMARY KEY, row_id bigint NOT NULL)")
    for role in sorted({route.role for case in CASES for route in (case.old, case.new)}):
        await db.execute(f"GRANT USAGE ON SCHEMA load_receipts TO {ident(role)}; GRANT INSERT, SELECT ON load_receipts.requests TO {ident(role)}")
    await db.execute(seed_sql(rows), timeout=3600)
    await db.execute("ANALYZE", timeout=600)


async def interrupted_copy(cli, db, start_args):
    # Hold the second commit so the competitor cannot race a finished backfill.
    await db.execute("""
        SELECT pg_advisory_lock(918273);
        CREATE FUNCTION _pgmold.load_hold_copy() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.state->>'id' = OLD.state->>'id'
                AND OLD.state->>'phase' = 'copying' AND NEW.state->>'phase' = 'copying'
                AND (OLD.state->>'rows')::bigint > 0 THEN
                PERFORM pg_advisory_xact_lock(918273);
            END IF;
            RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER load_hold_copy AFTER UPDATE ON _pgmold.migration
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION _pgmold.load_hold_copy();
    """)

    async def blocked_worker():
        return await db.fetchval("""
            SELECT pid FROM pg_stat_activity
            WHERE application_name = 'pgmold_load_command'
                AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
        """)

    worker = None
    try:
        worker = await cli.spawn(*start_args)
        pid = await until(blocked_worker, "a backfill commit blocked after its first checkpoint")
        state = await cli.status()
        require(state["phase"] == "copying" and state["rows"] > 0, f"missing first checkpoint: {state}")
        await cli.run(*start_args, error="another pgmold writer holds the database lock")
        worker.kill()
        await worker.communicate()
        require(await db.fetchval("""
            SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE pid = $1
        """, pid) is not False, "backfill backend did not exit")
        current = await cli.status()
        require(current == state, f"interrupted batch changed the checkpoint: {current}")
    finally:
        if worker is not None and worker.returncode is None:
            worker.kill()
            await worker.communicate()
        await db.execute("SELECT pg_advisory_unlock(918273)")
    return await cli.action("resume", current, "ready")


async def contended_cutover(db, cli, case, state):
    async with db.transaction():
        await db.execute(f"LOCK TABLE {relation(case.old)} IN ACCESS SHARE MODE")
        await cli.action("complete", state, error="lock timeout")
    require((await cli.status())["phase"] == "ready", "blocked cutover changed migration phase")


async def restart(dsn, db, cli, traffic, state, command):
    await db.close()
    traffic.restarting = True
    generations = traffic.reconnected.copy()
    try:
        process = await asyncio.create_subprocess_exec(*shlex.split(command))
        require(await process.wait() == 0, "disposable PostgreSQL restart failed")

        async def reconnect():
            try:
                return await connect_admin(dsn)
            except (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError):
                return None

        db = await until(reconnect, "restarted PostgreSQL to accept connections")
        recovered = await cli.status()
        require((recovered["id"], recovered["phase"]) == (state["id"], state["phase"]),
                "migration state lost after PostgreSQL restart")
        await traffic.until(lambda: all(after > before for after, before in zip(traffic.reconnected, generations)))
        require(traffic.interruptions > 0, "restart did not interrupt any application connections")
        return db
    finally:
        traffic.restarting = False


async def scenario(dsn, db, cli, case, traffic, delay, command, report, limits):
    cli.write_schema(case.target)
    lock_timeout = {"contention": "250", "copy": "60000"}.get(case.fault, "5000")
    flags = (*cli.schema(), *case.options, "--lock-timeout-ms", lock_timeout)
    start = ("online", "start", *flags)
    preview = ("plan", "--zero-downtime", *flags)
    before = await resources(db)
    final_route = case.old
    async with traffic:
        await traffic.switch(case.old)
        await verify_access(dsn, case.old)
        async with traffic.measure("baseline"):
            await asyncio.sleep(delay)
        if case.disposition == "reject":
            previous = await cli.status()
            await cli.run(*preview, error=case.error)
            await cli.run(*start, error=case.error)
            require(previous == await cli.status(), "rejected change mutated migration state")
        else:
            planned = await cli.run(*preview)
            if case.disposition == "complete" and planned.get("search_path"):
                # Match the rolling connection and statement setup at cutover, without DDL.
                async with traffic.measure("reconnect_baseline"):
                    await traffic.switch(replace(case.old), reconnect=True)
            if case.fault == "restart":
                try:
                    await db.execute("ALTER POLICY sampling_project_tenant ON mrv.sampling_project USING (supplier_id IS NOT NULL)")
                except asyncpg.UndefinedColumnError:
                    report["pre_rename_policy_error"] = "42703"
                else:
                    raise RuntimeError("the pre-rename policy unexpectedly found supplier_id")
            async with traffic.measure("expand"):
                if case.fault == "copy":
                    state = await interrupted_copy(cli, db, start)
                elif case.fault == "validation":
                    await db.execute(case.damage_sql)
                    await cli.run(*start, error="violat")
                    state = await cli.status()
                    require(state["phase"] == "validating", f"validation failure left unexpected status: {state}")
                    await db.execute(case.repair_sql)
                    state = await cli.action("resume", state, "ready")
                else:
                    state = await cli.run(*start)
            require(state["phase"] == "ready", f"migration never became ready: {state}")
            report["start"] = state
            view = case.new
            if path := state.get("search_path"):
                view = replace(view, schema=path)
                require(await db.fetchval("""
                    SELECT count(*) = 2 AND count(*) FILTER (WHERE old_access) = 1
                        AND bool_and(old_access <> new_access)
                    FROM (
                        SELECT has_schema_privilege('load_old', oid, 'USAGE') AS old_access,
                               has_schema_privilege('load_new', oid, 'USAGE') AS new_access
                        FROM pg_namespace WHERE nspname ~ '^pgmold_v_[0-9a-f]{16}_[0-9]+$'
                    ) AS version_schemas
                """), "application roles can access the same version schema or are missing access")
            await traffic.switch(case.old, view)
            await verify_access(dsn, view)
            async with traffic.measure("mixed"):
                await asyncio.sleep(delay)
            if case.fault in {"restart", "contention"}:
                generations = traffic.generation.copy()
                await traffic.until(lambda: all(after > before for after, before in zip(traffic.generation, generations)))
                started = perf_counter()
                if case.fault == "restart":
                    db = await restart(dsn, db, cli, traffic, state, command)
                    await verify_access(dsn, view)
                else:
                    await contended_cutover(db, cli, case, state)
                report["fault_seconds"] = round(perf_counter() - started, 3)
            if case.disposition == "rollback":
                await traffic.switch(case.old)
                async with traffic.measure("rollback"):
                    try:
                        await cli.action("rollback", state, "rolled_back")
                    except RuntimeError as error:
                        if "canceling statement due to lock timeout" not in str(error):
                            raise
                        checkpoint = await cli.status()
                        require(checkpoint["id"] == state["id"] and checkpoint["phase"] in {"ready", "rolling_back"},
                                f"timed-out rollback left unexpected checkpoint: {checkpoint}")
                        report["rollback_lock_timeouts"] = 1
                        await cli.action("rollback", checkpoint, "rolled_back")
            else:
                await traffic.switch(view)
                async with traffic.measure("complete"):
                    await cli.action("complete", state, "completed")
                if case.fault == "restart":
                    stale = await connect(dsn, case.old, "pgmold_load_stale_client")
                    try:
                        await stale.fetchval("SELECT entity_id FROM sampling_project WHERE id=1")
                    except asyncpg.UndefinedColumnError:
                        report["undrained_client_error"] = "42703"
                    else:
                        raise RuntimeError("an old client unexpectedly found entity_id after cutover")
                    finally:
                        await stale.close()
                await verify_access(dsn, view)
                final_route = case.new
                if view != final_route:
                    async with traffic.measure("reconnect"):
                        await traffic.switch(final_route)
                async with traffic.measure("cleanup"):
                    await cli.action("cleanup", state, "cleaned")
            await verify_access(dsn, final_route)
            async with traffic.measure("steady"):
                await asyncio.sleep(delay)
        traffic.healthy()
    await verify_writes(db, final_route, traffic.rows, traffic.expected)
    if case.extra_sql:
        require(await db.fetchval(case.extra_sql) is True, f"data/constraint check failed for {case.name}")
    after = await resources(db)
    report.update({"acknowledged_writes": traffic.acks, "restart_disconnects": traffic.interruptions,
                   "database_delta_bytes": after["database_bytes"] - before["database_bytes"],
                   "wal_delta_bytes": int(after["wal_bytes"] - before["wal_bytes"])})
    reports = report["windows"] = traffic.report()
    for window, stats in reports.items():
        require(stats["writes"] > 0, f"{case.name}: no writes completed during {window}")
        if window in {"baseline", "reconnect_baseline"}:
            continue
        baseline = reports["reconnect_baseline" if window == "reconnect" else "baseline"]
        if stats["tps"] < 0.8 * baseline["tps"] or stats["p99_ms"] > 2 * baseline["p99_ms"]:
            limits.append({"case": case.name, "window": window, "stats": stats, "baseline": baseline})
    return db


def local_database_url():
    dsn = os.environ["PGMOLD_DATABASE_URL"]
    url = urlsplit(dsn)
    endpoint = url.netloc.rsplit("@", 1)[-1]
    require(dsn.startswith(("postgres://", "postgresql://")) and not url.query and not url.fragment
            and re.fullmatch(r"(?:127\.0\.0\.1|\[::1\])(?::[0-9]+)?", endpoint),
            "workload only accepts a single literal loopback database endpoint without query options")
    return dsn


async def workload(args, directory, report, save):
    dsn = local_database_url()
    rows, clients, delay = TIERS[args.tier]
    cli = Command(args.pgmold, directory)
    db = await connect_admin(dsn)
    try:
        report.update({"server": await db.fetchval("SHOW server_version"), "rows_per_target": rows, "clients": clients})
        await install(db, cli, rows)
        if args.replica_url:
            replica = await connect_admin(args.replica_url)
            try:
                require(await replica.fetchval("SELECT pg_is_in_recovery()"), "replica is not a standby")
            finally:
                await replica.close()
            require((await resources(db))["replica_lag_bytes"] is not None, "no streaming standby observed")
        overlay = BASE
        expected_by_table = {}
        for no, case in enumerate(CASES, 1):
            print(f"{args.tier} {report['server']}: {case.name}", flush=True)
            result = {"case": case.name, "disposition": case.disposition, "fault": case.fault}
            report["cases"].append(result)
            save()
            key = (case.old.schema, case.old.table)
            expected = expected_by_table.setdefault(key, Counter())
            traffic = Traffic(dsn, rows, clients, no, expected)
            sampler = asyncio.create_task(sample_locks(dsn, result))
            try:
                db = await scenario(dsn, db, cli, case, traffic, delay, args.restart_command, result, report["threshold_failures"])
            finally:
                if "windows" not in result:
                    result["windows"] = traffic.report()
                sampler.cancel()
                with suppress(asyncio.CancelledError):
                    await sampler
            if case.fault == "copy":
                await db.execute("""
                    DROP TRIGGER load_hold_copy ON _pgmold.migration;
                    DROP FUNCTION _pgmold.load_hold_copy();
                """)
            if case.disposition == "complete":
                overlay = case.target
                expected_by_table[(case.new.schema, case.new.table)] = expected
            cli.write_schema(overlay)
            await cli.plan_empty()
            await no_artifacts(db)
            result["verified"] = True
            save()
            if case.name == args.through:
                break
        require(not args.through or report["cases"][-1]["case"] == args.through, f"unknown case {args.through!r}")
        report["replication_sampled"] = any("max_replica_lag_bytes" in item for item in report["cases"])
        require(not report["threshold_failures"], f"missed workload thresholds in {len(report['threshold_failures'])} windows")
    finally:
        if not db.is_closed():
            await db.close()


def main():
    parser = argparse.ArgumentParser(description="Run concurrent online migrations on a disposable, local PostGIS database")
    parser.add_argument("--tier", choices=TIERS, required=True)
    parser.add_argument("--pgmold", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--restart-command", required=True, help="Command that restarts only the disposable database cluster")
    parser.add_argument("--replica-url", help="Disposable streaming standby to verify lag sampling")
    parser.add_argument("--through", help="Stop after this case (including all preceding migrations)")
    args = parser.parse_args()
    report = {"tier": args.tier, "cases": [], "threshold_failures": []}

    def save():
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")

    try:
        with args.pgmold.open("rb") as binary:
            report["pgmold_sha256"] = file_digest(binary, "sha256").hexdigest()
        with CORPUS.open("rb") as corpus:
            report["corpus_sha256"] = file_digest(corpus, "sha256").hexdigest()
        with tempfile.TemporaryDirectory(prefix="pgmold-workload-") as directory:
            asyncio.run(workload(args, Path(directory), report, save))
        report["passed"] = True
    except Exception as error:
        report.update({"passed": False, "error": str(error)})
        raise
    finally:
        save()


if __name__ == "__main__":
    main()
