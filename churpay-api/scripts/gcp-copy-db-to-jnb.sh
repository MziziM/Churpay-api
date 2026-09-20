#!/usr/bin/env bash
# Copy the production database (DigitalOcean, Bangalore) into the Johannesburg Cloud SQL instance.
#   1. pg_dump from the current production DATABASE_URL (read-only on the source)
#   2. copy the dump to the Johannesburg server (the database only has a private address)
#   3. drop and recreate the target database there, then pg_restore with the PostgreSQL 18 client
#   4. compare row counts on both sides
# Run it once as a rehearsal, then again on cutover night after the London API is stopped.
#
#   bash churpay-api/scripts/gcp-copy-db-to-jnb.sh
set -euo pipefail

SRC_ENV="${SRC_ENV:-$HOME/.churpay-secrets/london-churpay-api.env}"
JNB_ENV="${JNB_ENV:-$HOME/.churpay-secrets/jnb-churpay-api.env}"
SERVER="${SERVER:-mzizimzwakhe@34.35.48.102}"
KEY="${KEY:-$HOME/.ssh/google_compute_engine}"
TARGET_DB="${TARGET_DB:-churpay}"
STAMP="$(date +%Y%m%d-%H%M%S)"
DUMP="${DUMP:-$HOME/.churpay-secrets/prod-$STAMP.dump}"
# The source runs PostgreSQL 18, so the dump must come from an 18 client (brew install postgresql@18).
PG_DUMP="${PG_DUMP:-/opt/homebrew/opt/postgresql@18/bin/pg_dump}"

src_url="$(sed -n 's/^DATABASE_URL=//p' "$SRC_ENV" | head -1 | tr -d '"')"
case "$src_url" in *sslmode=*) ;; *) src_url="$src_url?sslmode=require";; esac
dst_url="$(sed -n 's/^DATABASE_URL=//p' "$JNB_ENV" | head -1 | tr -d '"')"
[[ -n "$src_url" && -n "$dst_url" ]] || { echo "need DATABASE_URL in both env files" >&2; exit 1; }

echo "[copy] 1/4 dumping production ($(date +%H:%M:%S))"
"$PG_DUMP" --format=custom --no-owner --no-acl --file="$DUMP" "$src_url"
echo "[copy]     $(du -h "$DUMP" | cut -f1) written"

echo "[copy] 2/4 copying to Johannesburg"
scp -q -i "$KEY" "$DUMP" "$SERVER:/tmp/prod.dump"

echo "[copy] 3/4 restoring into $TARGET_DB (drop + recreate)"
admin_url="${dst_url%/*}/postgres${dst_url#*"$TARGET_DB"}"
ssh -i "$KEY" "$SERVER" bash -s <<EOF
set -e
export PGSSLROOTCERT=/etc/churpay/cloudsql-server-ca.pem
# The Johannesburg API must let go of the database before it is dropped; cutover-2 starts it again.
pm2 stop all >/dev/null 2>&1 || true
psql "$admin_url" -v ON_ERROR_STOP=1 -qc "select pg_terminate_backend(pid) from pg_stat_activity where datname='$TARGET_DB' and pid<>pg_backend_pid();" >/dev/null
psql "$admin_url" -v ON_ERROR_STOP=1 -qc "drop database if exists $TARGET_DB;"
psql "$admin_url" -v ON_ERROR_STOP=1 -qc "create database $TARGET_DB;"
/usr/lib/postgresql/18/bin/pg_restore --no-owner --no-acl --jobs=2 --dbname="$dst_url" /tmp/prod.dump
rm -f /tmp/prod.dump
echo "[copy]     restore finished"
EOF

echo "[copy] 4/4 comparing row counts"
count_sql="select (select count(*) from churches) churches, (select count(*) from members) members, (select count(*) from transactions) transactions, (select count(*) from payment_intents) intents"
echo "  source: $(psql "$src_url" -At -c "$count_sql" 2>/dev/null || echo unavailable)"
echo "  target: $(ssh -i "$KEY" "$SERVER" "PGSSLROOTCERT=/etc/churpay/cloudsql-server-ca.pem psql '$dst_url' -At -c \"$count_sql\"" 2>/dev/null || echo unavailable)"
echo "[copy] done. Dump kept at $DUMP"
