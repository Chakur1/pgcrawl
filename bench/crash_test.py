"""Crawl a local site while killing workers with SIGKILL, then audit the result.

Usage: python -m bench.crash_test [--hosts 50] [--pages 200] [--workers 4] [--kills 20]
Needs an empty database: createdb pgcrawl_crash
"""

import argparse
import asyncio
import random
import signal
import sys
import time
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from site_server import Site  # noqa: E402

from pgcrawl import queue  # noqa: E402


async def main(args):
    site = Site(pages=args.pages)
    await site.start()
    conn = await psycopg.AsyncConnection.connect(args.dsn, autocommit=True)
    await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    await queue.create_schema(conn)
    await queue.add_seeds(conn, [(site.host(i), f"http://{site.host(i)}/") for i in range(args.hosts)], args.delay)

    async def spawn():
        return await asyncio.create_subprocess_exec(
            sys.executable, "-m", "pgcrawl", "--dsn", args.dsn, "work",
            "--concurrency", "20", "--lease", str(args.lease), "--max-depth", "50", "--exit-when-done",
            stderr=asyncio.subprocess.DEVNULL)

    started, kills = time.monotonic(), 0
    workers = [await spawn() for _ in range(args.workers)]
    rng = random.Random(args.seed)
    while kills < args.kills and await queue.unfinished(conn):
        await asyncio.sleep(rng.uniform(0.6, 1.2))
        i = rng.randrange(len(workers))
        if workers[i].returncode is None:
            workers[i].send_signal(signal.SIGKILL)
            await workers[i].wait()
            kills += 1
            workers[i] = await spawn()
    await asyncio.gather(*(w.wait() for w in workers))
    seconds = time.monotonic() - started

    expected = args.hosts * args.pages
    counts = await queue.counts(conn)
    (pages, recovered, orphans), = await (await conn.execute("""
        SELECT (SELECT count(*) FROM pages),
               (SELECT count(*) FROM urls WHERE attempts > 1),
               (SELECT count(*) FROM urls u LEFT JOIN pages p ON p.url_id = u.id
                WHERE u.status = 'done' AND p.url_id IS NULL)""")).fetchall()
    requests = sum(len(times) for times in site.hits.values())
    gaps = []
    for i in range(args.hosts):
        times = sorted(t for (h, _), hits in site.hits.items() if h == site.host(i) for t in hits)
        gaps += [b - a for a, b in zip(times, times[1:])]
    print(f"workers killed with SIGKILL : {kills}")
    print(f"pages expected / stored     : {expected} / {pages}")
    print(f"url states                  : {counts}")
    print(f"done but missing a page     : {orphans}")
    print(f"urls recovered after a kill : {recovered}")
    print(f"requests received by sites  : {requests} ({requests - expected} repeated)")
    if args.delay:
        early = sum(g < args.delay * 0.9 for g in gaps)
        print(f"gap per host                : min {min(gaps):.3f}s, configured {args.delay}s, "
              f"{early} of {len(gaps)} more than 10% early")
    print(f"time                        : {seconds:.1f}s, {pages / seconds:.0f} pages/s")
    await conn.close()
    await site.stop()
    sys.exit(0 if pages == expected and counts == {"done": expected} and not orphans else 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="dbname=pgcrawl_crash")
    parser.add_argument("--hosts", type=int, default=50)
    parser.add_argument("--pages", type=int, default=200)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--kills", type=int, default=20)
    parser.add_argument("--delay", type=float, default=0.1)
    parser.add_argument("--lease", type=float, default=5)
    parser.add_argument("--seed", type=int, default=1)
    asyncio.run(main(parser.parse_args()))
