#!/usr/bin/env python3
import argparse
import asyncio
import json
import os
import re
import shlex
import tempfile
from collections import Counter
from contextlib import ExitStack, asynccontextmanager, contextmanager, suppress
from dataclasses import replace
from functools import partial
from hashlib import file_digest
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg

from scenarios import BASE, CASES, seed_sql, setup_sql
from telemetry import _HostSampler, measure, profile_route, sample_locks
from traffic import Traffic, connect, connect_admin, ident, relation, verify_access, verify_writes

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


async def resources(db):
    return dict(await db.fetchrow("""
        SELECT pg_database_size(current_database()) AS database_bytes,
            pg_current_wal_lsn() - '0/0'::pg_lsn AS wal_bytes,
            (SELECT max(pg_current_wal_lsn() - replay_lsn) FROM pg_stat_replication) AS replica_lag_bytes
    """))


@contextmanager
def cleanup_after(failure):
    try:
        yield
    except Exception as error:
        if failure is None:
            raise
        failure.add_note(f"Cleanup failed: {error}")


@asynccontextmanager
async def observed(traffic, report):
    host = _HostSampler()
    sampler = asyncio.create_task(sample_locks(traffic.dsn, report, traffic))
    failure = None
    try:
        async with traffic:
            yield partial(measure, traffic, report, host)
    except BaseException as error:
        failure = error
        raise
    finally:
        sampler.cancel()
        report["windows"] = traffic.report()
        traffic.windows.clear()
        report["acknowledged_writes"] = traffic.acks
        with cleanup_after(failure):
            await host.close()
        with cleanup_after(failure), suppress(asyncio.CancelledError):
            await sampler


@asynccontextmanager
async def control_clone(dsn, db):
    # CREATE DATABASE requires the template to have no sessions. The migration
    # may restart the cluster, so never retain the admin connection across yield.
    source, has_settings = await db.fetchrow("""
        SELECT datname, EXISTS (SELECT FROM pg_db_role_setting WHERE setdatabase = pg_database.oid)
        FROM pg_database WHERE datname = current_database()
    """)
    require(not has_settings, "workload control template has database-level settings that CREATE DATABASE does not copy")
    await db.close()
    name = f"pgmold_control_{uuid4().hex}"
    url = urlsplit(dsn)
    admin = url._replace(path="/postgres").geturl()
    lock = "SELECT pg_advisory_lock(hashtextextended($1, 0))"
    conn = await connect_admin(admin)
    failure = None
    try:
        try:
            await conn.execute(lock, name)
            await conn.execute(f"CREATE DATABASE {name} TEMPLATE {ident(source)} STRATEGY FILE_COPY")
        finally:
            await conn.close()
        yield url._replace(path=f"/{name}").geturl()
    except BaseException as error:
        failure = error
        raise
    finally:
        with cleanup_after(failure):
            conn = await connect_admin(admin)
            try:
                # A disconnected creator can still be copying the template.
                await conn.execute(lock, name)
                await conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            finally:
                await conn.close()


def check_windows(case, report, limits, kind):
    reports = report["windows"]
    for window, stats in reports.items():
        require(stats["writes"] > 0, f"{case.name} {kind}: no writes completed during {window}")
        require(stats["p99_ms"] is not None, f"{case.name} {kind}: no latency samples during {window}")
        if window in {"baseline", "reconnect_baseline"}:
            continue
        baseline = reports["reconnect_baseline" if window == "reconnect" else "baseline"]
        if stats["tps"] < 0.8 * baseline["tps"] or stats["p99_ms"] > 2 * baseline["p99_ms"]:
            limits.append({"case": case.name, "run": kind, "window": window,
                           "stats": stats, "baseline": baseline})


async def warm_up(traffic, old, report):
    await traffic.switch(old)
    await verify_access(traffic.dsn, old)
    report["plans"] = {"baseline": await profile_route(traffic.dsn, old)}
    await asyncio.sleep(1)


async def control(traffic, case, result, limits, command):
    report = result["control"] = {}
    old = case.old
    mixed = replace(old, role=case.new.role)
    async with observed(traffic, report) as window:
        await warm_up(traffic, old, report)
        for label, stats in result["windows"].items():
            if label == "blocked_cutover":
                continue
            if label == "mixed":
                await traffic.switch(old, mixed)
            elif label in {"rollback", "complete"}:
                await traffic.switch(old if label == "rollback" else mixed)
            async with window(label):
                if label in {"reconnect", "reconnect_baseline"}:
                    await traffic.switch(replace(mixed if label == "reconnect" else old), reconnect=True)
                else:
                    await asyncio.sleep(stats["seconds"])
            if label == "mixed" and case.fault == "restart":
                await restart(traffic, command)
                await verify_access(traffic.dsn, mixed)
    report["restart_disconnects"] = traffic.interruptions
    db = await connect_admin(traffic.dsn)
    try:
        await verify_writes(db, old, traffic.rows, traffic.expected)
    finally:
        await db.close()
    check_windows(case, report, limits, "control")
    for label, reference in report["windows"].items():
        stats = result["windows"][label]
        if reference["tps"] and reference["p99_ms"] and stats["p99_ms"]:
            tps = stats["tps"] / reference["tps"]
            p99 = stats["p99_ms"] / reference["p99_ms"]
            stats["tps_vs_control"] = round(tps, 4)
            stats["p99_vs_control"] = round(p99, 4)
            if tps < 0.8 or p99 > 2:
                limits.append({"case": case.name, "run": "paired", "window": label,
                               "stats": stats, "baseline": reference})
    report["verified"] = True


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


async def contended_cutover(db, cli, case, state, window):
    async with db.transaction():
        await db.execute(f"LOCK TABLE {relation(case.old)} IN ACCESS SHARE MODE")
        async with window("blocked_cutover"):
            await cli.action("complete", state, error="lock timeout")
    require((await cli.status())["phase"] == "ready", "blocked cutover changed migration phase")


async def restart(traffic, command):
    traffic.restarting = True
    generations = traffic.reconnected.copy()
    try:
        process = await asyncio.create_subprocess_exec(*shlex.split(command))
        require(await process.wait() == 0, "disposable PostgreSQL restart failed")

        await traffic.until(lambda: all(after > before for after, before in zip(traffic.reconnected, generations)))
        require(traffic.interruptions > 0, "restart did not interrupt any application connections")
    finally:
        traffic.restarting = False


async def scenario(connections, db, cli, case, traffic, delay, command, report, limits):
    dsn = traffic.dsn
    cli.write_schema(case.target)
    lock_timeout = {"contention": "250", "copy": "60000"}.get(case.fault, "5000")
    flags = (*cli.schema(), *case.options, "--lock-timeout-ms", lock_timeout)
    start = ("online", "start", *flags)
    preview = ("plan", "--zero-downtime", *flags)
    before = await resources(db)
    final_route = case.old
    async with observed(traffic, report) as window:
        await warm_up(traffic, case.old, report)
        async with window("baseline"):
            await asyncio.sleep(delay)
        if case.disposition == "reject":
            previous = await cli.status()
            async with window("reject"):
                await cli.run(*preview, error=case.error)
                await cli.run(*start, error=case.error)
            require(previous == await cli.status(), "rejected change mutated migration state")
            async with window("steady"):
                await asyncio.sleep(delay)
        else:
            planned = await cli.run(*preview)
            if case.disposition == "complete" and planned.get("search_path"):
                # Match the rolling connection and statement setup at cutover, without DDL.
                async with window("reconnect_baseline"):
                    await traffic.switch(replace(case.old), reconnect=True)
            if case.fault == "restart":
                try:
                    await db.execute("ALTER POLICY sampling_project_tenant ON mrv.sampling_project USING (supplier_id IS NOT NULL)")
                except asyncpg.UndefinedColumnError:
                    report["pre_rename_policy_error"] = "42703"
                else:
                    raise RuntimeError("the pre-rename policy unexpectedly found supplier_id")
            async with window("expand"):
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
            report["plans"]["mixed_old"] = await profile_route(dsn, case.old)
            report["plans"]["mixed_new"] = await profile_route(dsn, view)
            async with window("mixed"):
                await asyncio.sleep(delay)
            if case.fault in {"restart", "contention"}:
                started = perf_counter()
                if case.fault == "restart":
                    await db.close()
                    await restart(traffic, command)
                    db = await connect_admin(dsn)
                    connections.callback(db.terminate)
                    recovered = await cli.status()
                    require((recovered["id"], recovered["phase"]) == (state["id"], state["phase"]),
                            "migration state lost after PostgreSQL restart")
                    await verify_access(dsn, view)
                else:
                    await contended_cutover(db, cli, case, state, window)
                report["fault_seconds"] = round(perf_counter() - started, 3)
            if case.disposition == "rollback":
                await traffic.switch(case.old)
                async with window("rollback"):
                    try:
                        await cli.action("rollback", state, "rolled_back")
                    except RuntimeError as error:
                        if "lock timeout" not in str(error):
                            raise
                        checkpoint = await cli.status()
                        require(checkpoint["id"] == state["id"] and checkpoint["phase"] in {"ready", "rolling_back"},
                                f"timed-out rollback left unexpected checkpoint: {checkpoint}")
                        report["rollback_lock_timeouts"] = 1
                        await cli.action("rollback", checkpoint, "rolled_back")
            else:
                await traffic.switch(view)
                async with window("complete"):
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
                    async with window("reconnect"):
                        await traffic.switch(final_route)
                async with window("cleanup"):
                    await cli.action("cleanup", state, "cleaned")
            await verify_access(dsn, final_route)
            report["plans"]["steady"] = await profile_route(dsn, final_route)
            async with window("steady"):
                await asyncio.sleep(delay)
        traffic.healthy()
    await verify_writes(db, final_route, traffic.rows, traffic.expected)
    if case.extra_sql:
        require(await db.fetchval(case.extra_sql) is True, f"data/constraint check failed for {case.name}")
    after = await resources(db)
    report.update({"restart_disconnects": traffic.interruptions,
                   "database_delta_bytes": after["database_bytes"] - before["database_bytes"],
                   "wal_delta_bytes": int(after["wal_bytes"] - before["wal_bytes"])})
    check_windows(case, report, limits, "migration")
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
            async with control_clone(dsn, db) as clone:
                reference = Traffic(clone, rows, clients, no, expected.copy())
                with ExitStack() as connections:
                    db = await connect_admin(dsn)
                    connections.callback(db.terminate)
                    db = await scenario(connections, db, cli, case, traffic, delay, args.restart_command,
                                        result, report["threshold_failures"])
                    save()
                    # FILE_COPY checkpoints the cluster before the first arm.
                    await db.execute("CHECKPOINT")
                await control(reference, case, result, report["threshold_failures"], args.restart_command)
                db = await connect_admin(dsn)
                del reference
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
        if misses := len(report["threshold_failures"]):
            print(f"Warning: {misses} comparisons missed advisory performance targets. "
                  f"See threshold_failures in {args.output}.")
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
