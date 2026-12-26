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
    if not first["tps"] or first["p99_ms"] is None:
        return {"miss": None}
    rate = second["tps"] / first["tps"]
    latency = None if second["p99_ms"] is None else second["p99_ms"] / first["p99_ms"]
    return {"tps_ratio": rate, "p99_ratio": latency,
            "miss": rate < 0.8 or (latency > 2 if latency is not None else None)}


async def control(tier, binary, output, directory):
    dsn = local_database_url()
    rows, clients, window = TIERS[tier]
    db = await connect_admin(dsn)
    report = {"tier": tier, "rows_per_target": rows, "clients": clients, "samples": {}}

    def save():
        output.write_text(json.dumps(report, indent=2) + "\n")

    try:
        report["server"] = await db.fetchval("SHOW server_version")
        cli = Command(binary, directory)
        await install(db, cli, rows)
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
                        if index == 0:
                            cli.write_schema(case.target)
                            async with traffic.measure(f"{pair}-preview"):
                                await cli.run("plan", "--zero-downtime", *cli.schema(), *case.options,
                                              "--lock-timeout-ms", "250")
            finally:
                windows = traffic.report()
                result.update({"acknowledged_writes": traffic.acks, "windows": windows})
                save()
            async with asyncio.timeout(1200):
                await verify_writes(db, route, rows, expected)
            result["pairs"] = [compare(windows[f"{pair}-first"], windows[f"{pair}-second"])
                               for pair in range(4)]
            save()
    finally:
        await db.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="pgmold-control-") as work:
        asyncio.run(control(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]), Path(work)))
