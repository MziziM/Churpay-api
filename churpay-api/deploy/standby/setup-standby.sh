#!/usr/bin/env bash
# One-time setup of the standby server, run from the Mac after it is created (deploy/standby/RUNBOOK.md).
# The standby is a copy of the main server that starts in quarantine (a firewall rule keeps it off the database,
# so the copied background jobs can do nothing). This turns its background jobs off, installs the takeover
# watchdog, then lifts the quarantine and starts the watchdog.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STANDBY_HOST="${STANDBY_HOST:-churpay-jnb-standby}"
PROJECT="${PROJECT:-churpay-30082}"
PRIMARY="${PRIMARY:-churpay-api-jnb}"
PRIMARY_ZONE="${PRIMARY_ZONE:-africa-south1-a}"
SELF="${SELF:-churpay-api-jnb-standby}"
SELF_ZONE="${SELF_ZONE:-africa-south1-b}"
PRIMARY_INTERNAL_IP="$(gcloud compute instances describe "$PRIMARY" --zone "$PRIMARY_ZONE" --project "$PROJECT" --format='value(networkInterfaces[0].networkIP)')"

echo "[standby] copying the watchdog to $STANDBY_HOST"
scp -q "$HERE/churpay-failover.sh" "$HERE/churpay-failover.service" "$HERE/churpay-failover.timer" "$STANDBY_HOST:/tmp/"

ssh "$STANDBY_HOST" "PRIMARY='$PRIMARY' PRIMARY_ZONE='$PRIMARY_ZONE' PRIMARY_INTERNAL_IP='$PRIMARY_INTERNAL_IP' SELF='$SELF' SELF_ZONE='$SELF_ZONE' PROJECT='$PROJECT' bash -s" <<'REMOTE'
set -euo pipefail
echo "[standby] background jobs off (the main server runs them)"
pm2 delete churpay-workers >/dev/null 2>&1 || true
pm2 save >/dev/null
pm2 jlist | python3 -c 'import sys,json; print("[standby] pm2:", ", ".join(p["name"]+" "+p["pm2_env"]["status"] for p in json.load(sys.stdin)))'

echo "[standby] certificate renewals off here (they run on the server holding the address)"
sudo systemctl disable --now certbot.timer >/dev/null 2>&1 || true
sudo systemctl disable --now snap.certbot.renew.timer >/dev/null 2>&1 || true

echo "[standby] installing the watchdog"
command -v gcloud >/dev/null || { echo "[standby] gcloud is missing on this server" >&2; exit 1; }
sudo install -m 0755 /tmp/churpay-failover.sh /usr/local/bin/churpay-failover
sudo install -m 0644 /tmp/churpay-failover.service /etc/systemd/system/churpay-failover.service
sudo install -m 0644 /tmp/churpay-failover.timer /etc/systemd/system/churpay-failover.timer
sudo mkdir -p /etc/churpay /var/lib/churpay-failover
sudo tee /etc/churpay/failover.env >/dev/null <<CONF
PROJECT=$PROJECT
PRIMARY=$PRIMARY
PRIMARY_ZONE=$PRIMARY_ZONE
PRIMARY_INTERNAL_IP=$PRIMARY_INTERNAL_IP
SELF=$SELF
SELF_ZONE=$SELF_ZONE
PUBLIC_IP=34.35.48.102
FAIL_LIMIT=6
CONF
sudo rm -f /var/lib/churpay-failover/fails /var/lib/churpay-failover/active /var/lib/churpay-failover/jobs-started
sudo systemctl daemon-reload

echo "[standby] can it reach the main server?"
curl -fsS -m 6 -k --resolve "api.churpay.com:443:${PRIMARY_INTERNAL_IP}" https://api.churpay.com/api/health && echo
echo "[standby] can it ask Google Cloud about the main server?"
gcloud compute instances describe "$PRIMARY" --zone "$PRIMARY_ZONE" --project "$PROJECT" --format='value(status)'
REMOTE

echo "[standby] lifting the quarantine (database reachable from now on)"
gcloud compute instances remove-tags "$SELF" --zone "$SELF_ZONE" --project "$PROJECT" --tags churpay-quarantine --quiet
sleep 15
ssh "$STANDBY_HOST" bash -s <<'REMOTE'
set -euo pipefail
cd /var/www/churpay/repo/churpay-api
DATABASE_URL="$(sed -n 's/^DATABASE_URL=//p' /etc/churpay/churpay-api.env | head -n1)"
psql "$DATABASE_URL" -Atc "select 'database reachable: ' || count(*) || ' churches' from churches" || { echo "[standby] database NOT reachable" >&2; exit 1; }
pm2 restart churpay-api --update-env >/dev/null
for i in $(seq 1 60); do curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1 && break; sleep 1; done
curl -fsS http://127.0.0.1:8080/health && echo " <- standby API"
echo "[standby] one watchdog run by hand (the main server is up, so it must do nothing)"
sudo /usr/local/bin/churpay-failover; echo "[standby] watchdog exit $?"
sudo systemctl enable --now churpay-failover.timer
systemctl list-timers churpay-failover.timer --no-pager | head -3
REMOTE

echo "[standby] ready. After a takeover the public address serves from $SELF; see RUNBOOK.md."
