import asyncio
import ctypes
import inspect
import json
import os
import plistlib
import re
import shlex
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path

from traffic import CONNECTION_ERRORS, connect, connect_admin, disconnected, statements


def _local_host_snapshot():
    if sys.platform == 'darwin':
        lib = ctypes.CDLL('/usr/lib/libSystem.B.dylib')
        lib.mach_host_self.restype = ctypes.c_uint
        counters = (ctypes.c_uint * 4)()
        count = ctypes.c_uint(4)
        task = ctypes.c_uint.in_dll(lib, 'mach_task_self_')
        host = lib.mach_host_self()
        try:
            result = lib.host_statistics(host, 3, counters, ctypes.byref(count))
        finally:
            lib.mach_port_deallocate(task, host)
        if result != 0 or count.value != 4:
            raise OSError(f'host_statistics failed: {result}')
        # Mach reports user, system, idle, nice; match Linux's order.
        cpu = (counters[0], counters[3], counters[1], counters[2])
        try:
            output = subprocess.check_output(
                ['/usr/sbin/ioreg', '-a', '-r', '-c', 'IOBlockStorageDriver'],
                stderr=subprocess.DEVNULL,
            )
        except subprocess.CalledProcessError as error:
            raise OSError(f'ioreg failed: {error}') from error
        disks = {}
        for device in plistlib.loads(output):
            stats = device.get('Statistics', {})
            keys = ('Operations (Read)', 'Total Time (Read)',
                    'Operations (Write)', 'Total Time (Write)')
            if all(key in stats for key in keys):
                name = str(device.get('IORegistryEntryID', device.get('IORegistryEntryName')))
                disks[name] = (stats[keys[0]], stats[keys[1]] / 1_000_000,
                               stats[keys[2]], stats[keys[3]] / 1_000_000)
        if not disks:
            raise ValueError('no IOBlockStorageDriver statistics available')
        return cpu, disks
    if sys.platform != 'linux':
        raise ValueError(f'host metrics unavailable on {sys.platform}')
    stat = Path('/proc/stat').read_text()
    disks = Path('/proc/diskstats').read_text()
    devices = [p.name for p in Path('/sys/block').iterdir()]
    return _parse_host_snapshot(stat.splitlines() + disks.splitlines(), devices)


def _parse_host_snapshot(lines, devices):
    devices = set(devices)
    cpu = None
    disks = {}
    for line in lines:
        fields = line.split()
        if fields and fields[0] == 'cpu':
            # Guest time is already included in user/nice.
            cpu = tuple(map(int, fields[1:9]))
        elif len(fields) >= 14 and fields[2] in devices:
            values = list(map(int, fields[3:14]))
            # completed reads/writes and time spent on those operations (ms)
            disks[fields[2]] = (values[0], values[3], values[4], values[7])
    if cpu is None or len(cpu) < 4:
        raise ValueError('missing aggregate CPU counters')
    if not disks:
        raise ValueError('no block device statistics available')
    return cpu, disks


# Run the same sampler on the selected host; requests and results are newline-delimited.
_REMOTE_READER = (
    'import ctypes, json, plistlib, subprocess, sys\n'
    'from pathlib import Path\n'
    + inspect.getsource(_local_host_snapshot) + '\n'
    + inspect.getsource(_parse_host_snapshot) + '\n'
    + "for line in sys.stdin:\n"
      "    try:\n"
      "        print(json.dumps({'snapshot': _local_host_snapshot()}), flush=True)\n"
      "    except Exception as error:\n"
      "        print(json.dumps({'error': str(error)}), flush=True)\n"
)


class _HostSampler:
    def __init__(self):
        self.process = None
        self.alias = os.environ.get('PGMOLD_METRICS_SSH')

    async def sample(self):
        if not self.alias:
            raise ValueError('host metrics unavailable: set PGMOLD_METRICS_SSH to a host alias or local')
        if self.alias == 'local':
            return await asyncio.to_thread(_local_host_snapshot)
        if self.process is None:
            if not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.@-]*', self.alias):
                raise ValueError('PGMOLD_METRICS_SSH must be an SSH host alias')
            self.process = await asyncio.create_subprocess_exec(
                'ssh', '-T', '-o', 'BatchMode=yes', '--', self.alias,
                'python3 -u -c ' + shlex.quote(_REMOTE_READER),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
        self.process.stdin.write(b'sample\n')
        async with asyncio.timeout(5):
            await self.process.stdin.drain()
            line = await self.process.stdout.readline()
        if not line:
            raise OSError('SSH metrics reader terminated')
        result = json.loads(line)
        if 'error' in result:
            raise OSError(f"host metrics unavailable on {self.alias}: {result['error']}")
        return result['snapshot']

    async def close(self):
        if self.process is not None:
            if self.process.returncode is None:
                self.process.kill()
            await self.process.wait()


def _add_host_delta(phase, previous, current):
    old_cpu, old_disks = previous
    cpu, disks = current
    delta = [b - a for a, b in zip(old_cpu, cpu)]
    if len(delta) == len(cpu) and all(value >= 0 for value in delta):
        total = sum(delta)
        idle = delta[3] + (delta[4] if len(delta) > 4 else 0)
        phase['cpu_total_ticks'] = total
        phase['cpu_busy_ticks'] = total - idle
        if total:
            phase['cpu_busy_percent'] = round(100 * (total - idle) / total, 2)
    for device in old_disks.keys() & disks.keys():
        delta = [b - a for a, b in zip(old_disks[device], disks[device])]
        if any(value < 0 for value in delta):
            continue
        for key, value in zip(('disk_reads', 'disk_read_ms', 'disk_writes', 'disk_write_ms'), delta):
            phase[key] = phase.get(key, 0) + value
    for kind in ('read', 'write'):
        count = phase.get(f'disk_{kind}s', 0)
        if count:
            phase[f'disk_{kind}_latency_ms'] = round(phase[f'disk_{kind}_ms'] / count, 3)


async def host_snapshot(host, report):
    if 'host_metrics_error' in report:
        return None
    try:
        return await host.sample()
    except (OSError, ValueError, TimeoutError, UnicodeError) as error:
        report['host_metrics_error'] = str(error)
        return None


async def database_snapshot(db):
    checkpoint = ('SELECT num_timed + num_requested FROM pg_stat_checkpointer'
                  if db.get_server_version().major >= 17 else
                  'SELECT checkpoints_timed + checkpoints_req FROM pg_stat_bgwriter')
    return await db.fetchrow(f"""
        SELECT pg_current_wal_lsn() - '0/0'::pg_lsn AS wal_bytes,
               ({checkpoint}) AS checkpoints
    """)


@asynccontextmanager
async def measure(traffic, report, host, label):
    db = await connect_admin(traffic.dsn)
    try:
        host_before = await host_snapshot(host, report)
        before = await database_snapshot(db)
        async with traffic.measure(label):
            yield
        after = await database_snapshot(db)
        host_after = await host_snapshot(host, report)
        phase = report.setdefault('phase_metrics', {}).setdefault(label, {})
        for key in ('wal_bytes', 'checkpoints'):
            phase[key] = int(after[key] - before[key])
        if host_before and host_after:
            _add_host_delta(phase, host_before, host_after)
    finally:
        db.terminate()

    # Charge requests that span an action boundary before starting the next action.
    await traffic.drain_requests()


async def sample_locks(dsn, metrics, traffic):
    db = None
    try:
        while True:
            try:
                if db is None:
                    db = await connect_admin(dsn)
                window = traffic.samples
                row = await db.fetchrow("""
                    SELECT (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'
                            AND datname = current_database()
                            AND application_name ~ '^pgmold_load_[0-9]+$') AS lock_waiters,
                           (SELECT max(pg_current_wal_lsn() - replay_lsn) FROM pg_stat_replication) AS replica_lag
                """)
                locked, lag = row['lock_waiters'], row['replica_lag']
                metrics['max_lock_waiters'] = max(metrics.get('max_lock_waiters', 0), locked)
                if lag is not None:
                    metrics['max_replica_lag_bytes'] = max(metrics.get('max_replica_lag_bytes', 0), int(lag))
                if window is not None and window is traffic.samples:
                    label = traffic.windows[-1][0]
                    phase = metrics.setdefault('phase_metrics', {}).setdefault(label, {})
                    phase['max_lock_waiters'] = max(phase.get('max_lock_waiters', 0), locked)
                    phase['lock_waiter_samples'] = phase.get('lock_waiter_samples', 0) + locked
                    phase['samples'] = phase.get('samples', 0) + 1
                    if lag is not None:
                        phase['max_replica_lag_bytes'] = max(phase.get('max_replica_lag_bytes', 0), int(lag))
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


async def profile_route(dsn, route):
    """Profile the application's point read and write as its role; roll back the write."""
    db = await connect(dsn, route, 'pgmold_load_profile')
    try:
        read, write = statements(route)
        options = 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '
        transaction = db.transaction()
        await transaction.start()
        try:
            if await db.fetchval(read, 1) is None:
                raise RuntimeError(f'profile row not visible on {route}')
            read_plan = json.loads(await db.fetchval(options + read, 1))[0]
            write_plan = json.loads(await db.fetchval(options + write, -1, 1))[0]
            if not any(node.get('Subplan Name') == 'CTE changed' and node['Actual Rows'] == 1
                       for node in write_plan['Plan']['Plans']):
                raise RuntimeError(f'profile row not updated on {route}')
            return {'read': read_plan, 'update': write_plan}
        finally:
            await transaction.rollback()
    finally:
        await db.close()
