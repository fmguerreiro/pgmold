import asyncio
import json
import sys
import tempfile
from collections import Counter
from dataclasses import replace
from pathlib import Path

from run import CASES, TIERS, Command, connect_admin, install, local_database_url
from traffic import Traffic, verify_writes


def compare(first, second):
    if not (first["tps"] and second["tps"] and first["p99_ms"] and second["p99_ms"]):
        return {"miss": None}
    rate = second["tps"] / first["tps"]
    latency = second["p99_ms"] / first["p99_ms"]
    return {"tps_ratio": rate, "p99_ratio": latency, "miss": rate < 0.8 or latency > 2}


async def control(tier, binary, output):
    dsn = local_database_url()
    rows, clients, window = TIERS[tier]
    db = await connect_admin(dsn)
    report = {"tier": tier, "rows_per_target": rows, "clients": clients, "samples": {}}
    try:
        report["server"] = await db.fetchval("SHOW server_version")
        with tempfile.TemporaryDirectory(prefix="pgmold-control-") as work:
            await install(db, Command(binary, Path(work)), rows)
        for index in (0, 13, len(CASES) - 1):
            case = CASES[index]
            route = case.old
            expected = Counter()
            traffic = Traffic(dsn, rows, clients, index + 1, expected)
            result = report["samples"][case.name] = {}
            try:
                async with traffic:
                    await traffic.switch(route)
                    await asyncio.sleep(window)
                    for pair in range(4):
                        for label in ("first", "second"):
                            async with traffic.measure(f"{pair}-{label}"):
                                await asyncio.sleep(window)
                        async with traffic.measure(f"{pair}-reconnect"):
                            await traffic.switch(replace(route), reconnect=True)
            finally:
                windows = traffic.report()
                result.update({"acknowledged_writes": traffic.acks, "windows": windows})
            await verify_writes(db, route, rows, expected)
            result["pairs"] = [compare(windows[f"{pair}-first"], windows[f"{pair}-second"])
                               for pair in range(4)]
    finally:
        await db.close()
        output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(control(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])))
