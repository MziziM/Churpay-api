#!/usr/bin/env bash
# Creates the standby server in Google Cloud (deploy/standby/RUNBOOK.md). Run once from the Mac, then run
# setup-standby.sh. Safe to run again: every step checks whether it is already done. The main server keeps serving
# throughout (its copy is taken while it runs).
set -euo pipefail

P="${PROJECT:-churpay-30082}"
REGION=africa-south1
PRIMARY=churpay-api-jnb
PRIMARY_ZONE=africa-south1-a
SELF=churpay-api-jnb-standby
SELF_ZONE=africa-south1-b
SA="churpay-failover@${P}.iam.gserviceaccount.com"
IMAGE="churpay-standby-src-$(date +%Y%m%d)"
step() { echo "[create-standby] $*"; }
exists() { "$@" >/dev/null 2>&1; }

step "1/7 quarantine rule: a server tagged churpay-quarantine cannot reach the database"
exists gcloud compute firewall-rules describe churpay-quarantine-no-db --project "$P" ||
  gcloud compute firewall-rules create churpay-quarantine-no-db --project "$P" --network default --direction EGRESS \
    --priority 100 --action DENY --rules all --destination-ranges 10.11.0.0/16 --target-tags churpay-quarantine \
    --description "Standby setup: a server tagged churpay-quarantine cannot reach Cloud SQL (deploy/standby/RUNBOOK.md)"

step "2/7 Google APIs reachable without a public address (the standby needs this while it moves the address)"
gcloud compute networks subnets update default --region "$REGION" --project "$P" --enable-private-ip-google-access

step "3/7 a role that can only stop the main server and move the address"
exists gcloud iam roles describe churpayFailover --project "$P" ||
  gcloud iam roles create churpayFailover --project "$P" --title "Churpay standby takeover" --stage GA \
    --description "Lets the standby stop the main server and move the public address (deploy/standby/RUNBOOK.md)" \
    --permissions compute.instances.get,compute.instances.list,compute.instances.stop,compute.instances.deleteAccessConfig,compute.instances.addAccessConfig,compute.addresses.get,compute.addresses.use,compute.subnetworks.useExternalIp,compute.networks.useExternalIp,compute.zoneOperations.get,compute.regionOperations.get

step "4/7 the standby's own identity, with only that role"
exists gcloud iam service-accounts describe "$SA" --project "$P" ||
  gcloud iam service-accounts create churpay-failover --project "$P" --display-name "Churpay standby takeover"
gcloud projects add-iam-policy-binding "$P" --member "serviceAccount:$SA" --role "projects/$P/roles/churpayFailover" --condition=None --quiet >/dev/null

step "5/7 a copy of the main server (kept in Johannesburg; the main server keeps running)"
exists gcloud compute machine-images describe "$IMAGE" --project "$P" ||
  gcloud compute machine-images create "$IMAGE" --project "$P" --source-instance "$PRIMARY" --source-instance-zone "$PRIMARY_ZONE" --storage-location "$REGION"

step "6/7 the standby in $SELF_ZONE, starting in quarantine"
exists gcloud compute instances describe "$SELF" --zone "$SELF_ZONE" --project "$P" ||
  gcloud compute instances create "$SELF" --project "$P" --zone "$SELF_ZONE" --source-machine-image "$IMAGE" \
    --machine-type e2-medium --network-interface subnet=default --tags churpay-web,churpay-quarantine \
    --service-account "$SA" --scopes cloud-platform

step "7/7 an ssh name for it on this Mac (churpay-jnb-standby)"
IP="$(gcloud compute instances describe "$SELF" --zone "$SELF_ZONE" --project "$P" --format='value(networkInterfaces[0].accessConfigs[0].natIP)')"
if grep -q "^Host churpay-jnb-standby$" ~/.ssh/config 2>/dev/null; then
  /usr/bin/sed -i '' "/^Host churpay-jnb-standby$/,/^Host /s/^  HostName .*/  HostName $IP/" ~/.ssh/config
else
  printf '\nHost churpay-jnb-standby\n  HostName %s\n  User mzizimzwakhe\n  IdentityFile ~/.ssh/google_compute_engine\n  StrictHostKeyChecking accept-new\n' "$IP" >> ~/.ssh/config
fi
ssh-keygen -R "$IP" >/dev/null 2>&1 || true  # Google reuses temporary addresses
step "waiting for it to boot"
for i in $(seq 1 40); do ssh -o ConnectTimeout=5 -o BatchMode=yes churpay-jnb-standby true 2>/dev/null && break; sleep 5; done
# after a takeover it answers on the public address, so ssh must know its key under that address too
ssh-keyscan -T 10 "$IP" 2>/dev/null | grep -v "^#" | /usr/bin/sed "s/^[^ ]*/34.35.48.102/" >> ~/.ssh/known_hosts  # comment lines are not keys
step "done: standby $SELF at $IP (quarantined). Next: churpay-api/deploy/standby/setup-standby.sh"
