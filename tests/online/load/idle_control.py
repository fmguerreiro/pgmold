import asyncio
import json
import os
import sys
import tempfile
from collections import Counter
from dataclasses import replace
from pathlib import Path

from run import CASES, TIERS, Command, connect_admin, install
from traffic import Traffic, verify_writes


async def control(tier, binary, output):
    dsn = os.environ["PGMOLD_DATABASE_URL"]
    rows, clients, window = TIERS[tier]
    db = await connect_admin(dsn)
    report = {"tier": tier, "rows_per_target": rows, "clients": clients, "samples": {}}
    try:
        with tempfile.TemporaryDirectory(prefix="pgmold-control-") as work:
            await install(db, Command(binary, Path(work)), rows)
        for index in (0, 13, len(CASES) - 1):
            case = CASES[index]
            route = case.old
            expected = Counter()
            async with Traffic(dsn, rows, clients, index + 1, expected) as traffic:
                await traffic.switch(route)
                await asyncio.sleep(window)
                for pair in range(4):
                    for label in ("first", "second"):
                        async with traffic.measure(f"{pair}-{label}"):
                            await asyncio.sleep(window)
                    async with traffic.measure(f"{pair}-reconnect"):
                        await traffic.switch(replace(route), reconnect=True)
            await verify_writes(db, route, rows, expected)
            windows = traffic.report()
            comparisons = []
            for pair in range(4):
                first, second = (windows[f"{pair}-{label}"] for label in ("first", "second"))
                rate = second["tps"] / first["tps"]
                latency = second["p99_ms"] / first["p99_ms"]
                comparisons.append({"tps_ratio": rate, "p99_ratio": latency,
                                    "miss": rate < 0.8 or latency > 2})
            report["samples"][case.name] = {"acknowledged_writes": traffic.acks,
                                            "windows": windows, "pairs": comparisons}
    finally:
        await db.close()
        output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(control(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])))
