import asyncio
import random
from collections import Counter
from contextlib import asynccontextmanager
from time import perf_counter

import asyncpg


CONNECTION_ERRORS = (
    OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError,
    asyncpg.AdminShutdownError, asyncpg.CrashShutdownError,
    asyncpg.InterfaceError, asyncpg.InternalClientError,
)


def disconnected(db, error):
    return not isinstance(error, (asyncpg.InterfaceError, asyncpg.InternalClientError)) or (
        db is not None and db.is_closed()
    )


def ident(name):
    return '"' + name.replace('"', '""') + '"'


def relation(route):
    return f"{ident(route.schema)}.{ident(route.table)}"


def corpus_key(row_id):
    return f"('00000000-0000-0000-0000-' || lpad(to_hex({row_id}), 12, '0'))::uuid"


def target_columns(route):
    if route.corpus:
        return "c_0231", "coalesce((c_0412->>'visits')::bigint, 0)"
    return "id", "visits"


def statements(route):
    table = ident(route.table)
    key, visits = target_columns(route)
    row_key = corpus_key("request.row_id") if route.corpus else "request.row_id"
    point_key = corpus_key("$1::bigint") if route.corpus else "$1"
    update = (f"c_0412 = jsonb_set(coalesce(c_0412, '{{}}'), '{{visits}}', to_jsonb({visits} + 1))"
              if route.corpus else f"visits = t.visits + 1 {route.write_extra}")
    read = f"SELECT {visits} FROM {table} WHERE {key} = {point_key}"
    write = f"""
        WITH request AS (
            INSERT INTO load_receipts.requests (request, row_id) VALUES ($1, $2)
            ON CONFLICT (request) DO NOTHING RETURNING row_id
        ), changed AS (
            UPDATE {table} t SET {update}
            FROM request WHERE t.{key} = {row_key} RETURNING 1
        )
        SELECT EXISTS (SELECT FROM request), EXISTS (SELECT FROM changed)
    """
    return read, write


class Samples:
    def __init__(self):
        self.latency_us = Counter()
        self.crossing = 0
        self.start = self.last_completion = self.last_write = perf_counter()
        self.end = None
        self.max_gap = self.max_write_gap = 0
        self.operations = 0
        self.writes = 0

    def p99_ms(self):
        rank = (99 * self.latency_us.total() + 99) // 100
        for us, count in sorted(self.latency_us.items()):
            rank -= count
            if rank <= 0:
                return us / 1000
        return None


class Traffic:
    def __init__(self, dsn, rows, clients, case_no, expected):
        self.dsn = dsn
        self.rows = rows
        self.expected = expected
        self.routes = [None] * clients
        self.current = [None] * clients
        self.generation = [0] * clients
        self.reconnected = [0] * clients
        self.samples = None
        self.windows = []
        self.errors = []
        self.restarting = False
        self.interruptions = 0
        self.acks = 0
        self.case_no = case_no
        self.tasks = []

    async def __aenter__(self):
        self.tasks = [asyncio.create_task(self.client(slot)) for slot in range(len(self.routes))]
        return self

    async def __aexit__(self, error_type, *_):
        self.routes[:] = [None] * len(self.routes)
        try:
            if error_type is None:
                await self.until(lambda: all(route is None for route in self.current))
        finally:
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)

    async def until(self, condition):
        async with asyncio.timeout(60):
            while not condition():
                self.healthy()
                await asyncio.sleep(0.01)
        self.healthy()

    def healthy(self):
        if self.errors:
            raise RuntimeError(f"application operation failed: {self.errors[0]}")

    async def switch(self, old, new=None, *, reconnect=False):
        split = len(self.routes) // 2 if new else len(self.routes)
        changed = [(slot, wanted) for slot, route in enumerate(self.routes)
                   if (wanted := old if slot < split else new) != route or reconnect]
        wave = max(1, len(self.routes) // 4)
        for start in range(0, len(changed), wave):
            batch = changed[start:start + wave]
            for slot, route in batch:
                self.routes[slot] = route
            await self.until(lambda: all(self.current[slot] is route for slot, route in batch))

    async def drain_requests(self):
        before = self.generation.copy()
        await self.until(lambda: all(now > then for now, then in zip(self.generation, before)))

    @asynccontextmanager
    async def measure(self, label):
        self.samples = samples = Samples()
        self.windows.append((label, samples))
        try:
            yield samples
        finally:
            samples.end = perf_counter()
            samples.max_gap = max(samples.max_gap, samples.end - samples.last_completion)
            samples.max_write_gap = max(samples.max_write_gap, samples.end - samples.last_write)
            self.samples = None

    def report(self):
        windows = {}
        for label, s in self.windows:
            duration = s.end - s.start
            windows[label] = {
                "seconds": duration, "operations": s.operations,
                "max_completion_gap_ms": round(s.max_gap * 1000, 3),
                "max_write_gap_ms": round(s.max_write_gap * 1000, 3),
                "writes": s.writes,
                "tps": s.operations / duration,
                "p99_ms": s.p99_ms(),
                "boundary_crossing_requests": s.crossing,
            }
        return windows

    async def client(self, slot):
        rng = random.Random((self.case_no << 16) + slot)
        index = 0
        pending = None
        db = connected_route = None
        write_stmt = read_stmt = None
        try:
            while True:
                route = self.routes[slot]
                try:
                    if route is not connected_route or (route is not None and db is None):
                        if db is not None:
                            await db.close()
                        db = None
                        if route is not None:
                            db = await connect(self.dsn, route, f"pgmold_load_{slot}")
                            read, write_sql = statements(route)
                            write_stmt = await db.prepare(write_sql)
                            read_stmt = await db.prepare(read)
                        connected_route = route
                    if db is None:
                        self.current[slot] = None
                        await asyncio.sleep(0.01)
                        continue
                    if pending is None:
                        index += 1
                        if route.tenant_column:
                            row = 1 + 16 * rng.randrange(1 + (self.rows - 1) // 16)
                            if rng.random() < 0.2:
                                row = 1 + 16 * rng.randrange(16)
                        else:
                            row = rng.randint(1, 64 if rng.random() < 0.2 else self.rows)
                        pending = ((self.case_no << 48) | (slot << 40) | index, row, rng.random() < 0.65)
                    request, row, write = pending
                    first_window = len(self.windows) - (self.samples is not None)
                    start = perf_counter()
                    if write:
                        inserted, updated = await write_stmt.fetchrow(request, row)
                        if inserted != updated:
                            raise RuntimeError(f"request {request} did not update its row {row}")
                        self.expected[row] += 1
                        self.acks += 1
                    elif await read_stmt.fetchval(row) is None:
                        raise RuntimeError(f"row {row} not visible on {route}")
                    if self.current[slot] is not route:
                        self.current[slot] = route
                        self.reconnected[slot] += 1
                    self.generation[slot] += 1
                    if first_window < len(self.windows):
                        now = perf_counter()
                        window = self.windows[first_window][1]
                        window.latency_us[round((now - start) * 1_000_000)] += 1
                        window.crossing += start < window.start or window.end is not None
                        if active := self.samples:
                            active.max_gap = max(active.max_gap, now - active.last_completion)
                            active.last_completion = now
                            active.operations += 1
                            if write:
                                active.max_write_gap = max(active.max_write_gap, now - active.last_write)
                                active.last_write = now
                                active.writes += 1
                    pending = None
                except CONNECTION_ERRORS as error:
                    if not self.restarting or not disconnected(db, error):
                        raise
                    self.interruptions += 1
                    self.current[slot] = None
                    if db is not None:
                        db.terminate()
                        db = None
                    await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.errors.append(f"client {slot} {route}: {error!r}")
        finally:
            if db is not None:
                db.terminate()
            self.current[slot] = None


async def connect_admin(dsn):
    return await asyncpg.connect(dsn, timeout=5, server_settings={"application_name": "pgmold_load_observer"})


async def connect(dsn, route, name):
    db = await asyncpg.connect(dsn, timeout=5, command_timeout=35,
                               server_settings={"application_name": name})
    try:
        await db.execute(f"SET ROLE {ident(route.role)}")
        await db.execute("SET load.tenant TO '1'")
        await db.execute("SELECT set_config('search_path', $1, false)", route.schema)
    except BaseException:
        db.terminate()
        raise
    return db


async def verify_access(dsn, route):
    db = await connect(dsn, route, "pgmold_load_access")
    try:
        if route.tenant_column:
            table = ident(route.table)
            if await db.fetchval(f"SELECT {ident(route.tenant_column)} FROM {table} WHERE id=1") is None:
                raise RuntimeError(f"tenant could not read its own row: {route}")
            if await db.fetchval(f"SELECT visits FROM {table} WHERE id = 2") is not None:
                raise RuntimeError(f"tenant saw another tenant's row: {route}")
            if await db.fetchval(f"UPDATE {table} SET visits=visits+1 WHERE id=2 RETURNING visits") is not None:
                raise RuntimeError(f"tenant updated another tenant's row: {route}")
            column = ident(route.tenant_column)
            async with db.transaction():
                await db.execute(f"INSERT INTO {table} (id, tenant_id, {column}) VALUES (-1, 1, 3)")
                if await db.fetchval(f"DELETE FROM {table} WHERE id=-1 RETURNING id") != -1:
                    raise RuntimeError(f"tenant could not delete its own row: {route}")
            async with db.transaction():
                try:
                    await db.execute(f"INSERT INTO {table} (id, tenant_id, {column}) VALUES (-1, 2, 3)")
                except asyncpg.InsufficientPrivilegeError:
                    pass
                else:
                    raise RuntimeError(f"tenant inserted another tenant's row: {route}")
    finally:
        await db.close()


async def verify_writes(db, route, rows, expected):
    key, visits = target_columns(route)
    start, end, expected_key = (corpus_key("1"), corpus_key("$1::bigint"), corpus_key("e.id")) if route.corpus else ("1", "$1", "e.id")
    async with db.transaction():
        await db.execute("CREATE TEMP TABLE expected_writes (id bigint PRIMARY KEY, writes bigint) ON COMMIT DROP")
        await db.copy_records_to_table("expected_writes", records=expected.items())
        actual, wrong = await db.fetchrow(f"""
            SELECT count(*), count(*) FILTER (WHERE t.{key} < {start} OR t.{key} > {end} OR
                {visits} IS DISTINCT FROM coalesce(e.writes, 0))
            FROM {relation(route)} t LEFT JOIN expected_writes e ON t.{key} = {expected_key}
        """, rows)
        if actual != rows or wrong:
            raise RuntimeError(f"ledger mismatch: expected {rows} rows, found {actual}, {wrong} with incorrect values")
