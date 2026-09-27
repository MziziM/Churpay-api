#!/usr/bin/env bash
# After a takeover: bring the stopped server back as the new standby (RUNBOOK.md, "After a takeover").
#   deploy/standby/rejoin-as-standby.sh <stopped server> <its zone> <serving server> <its zone>
#   e.g. deploy/standby/rejoin-as-standby.sh churpay-api-jnb africa-south1-a churpay-api-jnb-standby africa-south1-b
# It starts in quarantine (no database), so its saved background jobs can do nothing before setup turns them off.
set -euo pipefail

P="${PROJECT:-churpay-30082}"
OLD="${1:?stopped server}"; OLD_ZONE="${2:?its zone}"; NOW="${3:?serving server}"; NOW_ZONE="${4:?its zone}"
step() { echo "[rejoin] $*"; }

status="$(gcloud compute instances describe "$OLD" --zone "$OLD_ZONE" --project "$P" --format='value(status)')"
[ "$status" = "TERMINATED" ] || { echo "[rejoin] $OLD is $status; this is only for a stopped server" >&2; exit 1; }

step "quarantine $OLD (no database until setup is done)"
gcloud compute instances add-tags "$OLD" --zone "$OLD_ZONE" --project "$P" --tags churpay-quarantine
if [ -z "$(gcloud compute instances describe "$OLD" --zone "$OLD_ZONE" --project "$P" --format='value(networkInterfaces[0].accessConfigs[0].name)')" ]; then
  step "a temporary public address for $OLD (its old one moved to $NOW)"
  gcloud compute instances add-access-config "$OLD" --zone "$OLD_ZONE" --project "$P" --access-config-name external-nat
fi
step "starting $OLD"
gcloud compute instances start "$OLD" --zone "$OLD_ZONE" --project "$P"

IP="$(gcloud compute instances describe "$OLD" --zone "$OLD_ZONE" --project "$P" --format='value(networkInterfaces[0].accessConfigs[0].natIP)')"
step "churpay-jnb-standby now means $OLD ($IP)"
/usr/bin/sed -i '' "/^Host churpay-jnb-standby$/,/^Host /s/^  HostName .*/  HostName $IP/" ~/.ssh/config
# Google reuses temporary addresses: this Mac may remember another server's key under this one
ssh-keygen -R "$IP" >/dev/null 2>&1 || true
for i in $(seq 1 40); do ssh -o ConnectTimeout=5 -o BatchMode=yes -o StrictHostKeyChecking=accept-new churpay-jnb-standby true 2>/dev/null && break; sleep 5; done

PRIMARY="$NOW" PRIMARY_ZONE="$NOW_ZONE" SELF="$OLD" SELF_ZONE="$OLD_ZONE" "$(dirname "$0")/setup-standby.sh"
