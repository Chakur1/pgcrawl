# pgcrawl

A polite web crawler that uses PostgreSQL as its queue. There is no Redis or message broker: workers coordinate only through SQL, so you can start more of them on any machine, or lose one at any moment, without losing work.

## Results

Measured on a 2 vCPU / 8 GB Linux VM with PostgreSQL 16 default settings. The crawled sites, the workers and the database all shared that machine.

| Test | Result |
|---|---|
| Crash test, 3 runs: 4 workers, 20 `kill -9` per run at random moments | 30,000 of 30,000 pages stored, 0 lost, 143 to 187 requests repeated per run |
| Crawl without failures: 2 workers, no delay | 450 to 499 pages/s over 3 runs, 0 requests repeated |
| Claiming from 1,000,000 queued URLs, 16 connections | 3,850 to 4,078 claims/s with `SKIP LOCKED` and no deadlocks; 1,073 to 1,340 with plain row locks and 9 to 11 deadlocks per run |

Reproduce with `python -m bench.crash_test --seed 1` (then 2 and 3), `python -m bench.crash_test --kills 0 --delay 0 --workers 2` and `bash bench/claim_bench.sh`.

## Use

Needs Python 3.11+ and PostgreSQL.

```sh
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
createdb pgcrawl

python -m pgcrawl add https://example.com --delay 1
python -m pgcrawl work        # run it again in another terminal for a second worker
python -m pgcrawl status
```

Only hosts you `add` are crawled. Links to other sites are recorded, not followed.

## How it works

Each URL is a row that moves through these states:

```
queued ──claim──> leased ──page saved──> done
   ^                │ ├──robots.txt──> blocked
   └──error or──────┘ └──5 attempts──> failed
      lease expired
```

- **Claiming** (`CLAIM` in `queue.py`) is one SQL statement. It locks a host that is due, moves that host's clock forward, and leases one URL. `SKIP LOCKED` lets workers take different hosts instead of waiting for each other.
- **Politeness is global.** The delay lives in the `hosts` table, so it holds across all workers. `Crawl-delay` in robots.txt can only make it longer.
- **Crashes** are handled by leases. If a worker dies, its lease expires and the URL returns to the queue.
- **Saving a page** is one transaction: the page, its links and the new URLs are stored together or not at all.

## Decisions

- **At least once, stored once.** A URL may be fetched twice after a crash, but it is saved once. The attempt number works as a fencing token: a worker that wakes up after losing its lease cannot overwrite newer work.
- **Links between pages can deadlock.** `INSERT ... ON CONFLICT DO NOTHING` waits for a transaction that is updating the conflicting row, so two pages that link to each other could wait in a circle. Known URLs are now filtered out first, new ones are inserted in one global order, and saving a page can be retried. `test_pages_that_link_to_each_other_do_not_deadlock` failed every time before this fix.
- **Partial indexes** cover only `queued` and `leased` rows, so finished URLs do not slow the queue down.
- **Redirects return to the queue**, so the target gets its own robots.txt check and delay.
- **Identical pages** are stored once, keyed by SHA-256.

## Limits

- The benchmarks use local test sites. I have not run it against the public web at scale.
- The delay is applied when a URL is claimed. Network and CPU jitter can bring two requests closer together: in the crash tests, 3% to 5% arrived more than 10% early.
- No JavaScript rendering, sitemaps or recrawl schedule.
- HTML is kept in PostgreSQL, which is simple but not the right place for very large crawls.

## Running as a service

`deploy/pgcrawl@.service` is a systemd template with one instance per worker. On `SIGTERM` a worker stops claiming, finishes what it is fetching and exits. The unit passes `systemd-analyze verify`, and `systemd-analyze security` rates its exposure 1.2 out of 10.

## Tests

```sh
createdb pgcrawl_test
pytest
createdb pgcrawl_crash
python -m bench.crash_test
```
