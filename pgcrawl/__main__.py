import argparse
import asyncio
import logging
import os
import sys

import psycopg

from . import queue
from .page import normalize
from .worker import Worker


async def add(args):
    seeds = [normalize(url) for url in args.urls]
    if None in seeds:
        sys.exit(f"not an http(s) URL: {args.urls[seeds.index(None)]}")
    async with await psycopg.AsyncConnection.connect(args.dsn) as conn:
        await queue.create_schema(conn)
        await queue.add_seeds(conn, [(host, url) for url, host in seeds], args.delay)


async def work(args):
    await Worker(args.dsn, args.concurrency, args.lease, args.max_depth, args.exit_when_done).run()


async def status(args):
    async with await psycopg.AsyncConnection.connect(args.dsn) as conn:
        for name, count in (await queue.counts(conn)).items():
            print(f"{name:8} {count}")


def main():
    parser = argparse.ArgumentParser(prog="pgcrawl")
    parser.add_argument("--dsn", default=os.environ.get("PGCRAWL_DSN", "dbname=pgcrawl"))
    commands = parser.add_subparsers(required=True)

    p = commands.add_parser("add", help="add sites to crawl; only added hosts are followed")
    p.add_argument("urls", nargs="+")
    p.add_argument("--delay", type=float, default=1.0, help="seconds between requests to one host")
    p.set_defaults(run=add)

    p = commands.add_parser("work", help="run a worker; start as many as you like")
    p.add_argument("--concurrency", type=int, default=20)
    p.add_argument("--lease", type=float, default=60, help="seconds before a silent worker loses its URL")
    p.add_argument("--max-depth", type=int, default=10)
    p.add_argument("--exit-when-done", action="store_true")
    p.set_defaults(run=work)

    p = commands.add_parser("status", help="count URLs by state")
    p.set_defaults(run=status)

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(args.run(args))


if __name__ == "__main__":
    main()
