#!/usr/bin/env bash
# How fast can concurrent workers claim URLs, with and without SKIP LOCKED?
# Usage: bench/claim_bench.sh   (creates and drops the database pgcrawl_bench)
set -euo pipefail
cd "$(dirname "$0")/.."
db=pgcrawl_bench seconds=${SECONDS_PER_RUN:-15} clients=${CLIENTS:-16}
sql=$(mktemp -d); trap 'rm -rf "$sql"; dropdb --if-exists --force "$db"' EXIT

# The real statement from pgcrawl/queue.py, with its one parameter filled in.
python3 -c 'from pgcrawl.queue import CLAIM; print(CLAIM.replace("%(lease)s", "60"), ";")' > "$sql/skip_locked.sql"
# Plain locks can deadlock here. pgbench drops a client on error, which would make
# that variant look slower than it is, hence --max-tries.
sed 's/ SKIP LOCKED//' "$sql/skip_locked.sql" > "$sql/plain_lock.sql"

export PGOPTIONS='-c client_min_messages=warning'
dropdb --if-exists --force "$db"; createdb "$db"
psql -qX -d "$db" -f pgcrawl/schema.sql
psql -qX -d "$db" <<'SQL'
INSERT INTO hosts (host, delay) SELECT 'h' || i, '0' FROM generate_series(1, 10000) i;
INSERT INTO urls (url, host, depth)
SELECT 'http://h' || h || '/' || p, 'h' || h, p % 5 FROM generate_series(1, 10000) h, generate_series(1, 100) p;
VACUUM ANALYZE;
SQL

for variant in plain_lock skip_locked; do
    psql -qX -d "$db" -c "UPDATE urls SET status = 'queued', attempts = 0 WHERE status <> 'queued'" \
                      -c "UPDATE hosts SET next_fetch_at = now()" -c "VACUUM ANALYZE" -c "CHECKPOINT"
    pgbench -n --max-tries 100 -M prepared -c "$clients" -j 2 -T "$seconds" -f "$sql/$variant.sql" "$db" > "$sql/$variant.log" 2>&1
    claimed=$(psql -qXAt -d "$db" -c "SELECT sum(attempts) FROM urls")
    deadlocks=$(psql -qXAt -d "$db" -c "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")
    latency=$(awk '/latency average/ {print $4}' "$sql/$variant.log")
    printf '%-12s %7d URLs claimed in %ss = %6d/s, %s ms average latency, %d deadlocks so far\n' \
        "$variant" "$claimed" "$seconds" $((claimed / seconds)) "$latency" "$deadlocks"
done
