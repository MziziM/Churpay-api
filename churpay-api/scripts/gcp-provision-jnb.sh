#!/usr/bin/env bash
# Build the Johannesburg home for Churpay on Google Cloud (africa-south1):
#   - a static IP, a firewall rule for 80/443, and an e2-medium Ubuntu 24.04 server
#   - private service networking and a Cloud SQL Postgres 16 instance (daily backups, point-in-time recovery)
# Safe to re-run: every step skips what already exists. Nothing here touches the London droplet.
#
#   bash churpay-api/scripts/gcp-provision-jnb.sh
set -euo pipefail

GCLOUD="${GCLOUD:-$HOME/Downloads/google-cloud-sdk/bin/gcloud}"
command -v gcloud >/dev/null 2>&1 && GCLOUD=gcloud
PROJECT="${PROJECT:-churpay-30082}"
REGION="${REGION:-africa-south1}"
ZONE="${ZONE:-africa-south1-a}"
VM="${VM:-churpay-api-jnb}"
SQL="${SQL:-churpay-pg-jnb}"
SECRETS_DIR="${SECRETS_DIR:-$HOME/.churpay-secrets}"

$GCLOUD config set project "$PROJECT" >/dev/null
echo "[jnb] project $PROJECT · region $REGION"

echo "[jnb] services"
$GCLOUD services enable compute.googleapis.com sqladmin.googleapis.com servicenetworking.googleapis.com >/dev/null

echo "[jnb] static IP"
$GCLOUD compute addresses describe churpay-api-ip --region="$REGION" >/dev/null 2>&1 \
  || $GCLOUD compute addresses create churpay-api-ip --region="$REGION" >/dev/null
IP="$($GCLOUD compute addresses describe churpay-api-ip --region="$REGION" --format='value(address)')"
echo "[jnb] api will answer on $IP"

echo "[jnb] firewall 80/443"
$GCLOUD compute firewall-rules describe churpay-allow-web >/dev/null 2>&1 \
  || $GCLOUD compute firewall-rules create churpay-allow-web --network=default --allow=tcp:80,tcp:443 --target-tags=churpay-web --quiet >/dev/null

echo "[jnb] server $VM"
$GCLOUD compute instances describe "$VM" --zone="$ZONE" >/dev/null 2>&1 \
  || $GCLOUD compute instances create "$VM" --zone="$ZONE" --machine-type=e2-medium \
       --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
       --boot-disk-size=30GB --boot-disk-type=pd-balanced --address="$IP" --tags=churpay-web --quiet >/dev/null

echo "[jnb] private service networking"
$GCLOUD compute addresses describe google-managed-services-default --global >/dev/null 2>&1 \
  || $GCLOUD compute addresses create google-managed-services-default --global --purpose=VPC_PEERING --prefix-length=16 --network=default --quiet >/dev/null
$GCLOUD services vpc-peerings list --network=default --format='value(peering)' 2>/dev/null | grep -q servicenetworking \
  || $GCLOUD services vpc-peerings connect --service=servicenetworking.googleapis.com --ranges=google-managed-services-default --network=default --quiet >/dev/null

mkdir -p "$SECRETS_DIR"; chmod 700 "$SECRETS_DIR"
PW_FILE="$SECRETS_DIR/cloudsql-$SQL-postgres.txt"
if [[ ! -s "$PW_FILE" ]]; then
  openssl rand -base64 30 | tr -d '/+=' | cut -c1-32 > "$PW_FILE"; chmod 600 "$PW_FILE"
fi

echo "[jnb] database $SQL (takes about ten minutes)"
if ! $GCLOUD sql instances describe "$SQL" >/dev/null 2>&1; then
  $GCLOUD sql instances create "$SQL" --database-version=POSTGRES_16 --region="$REGION" \
    --tier=db-custom-1-3840 --storage-type=SSD --storage-size=10GB --storage-auto-increase \
    --availability-type=zonal --backup-start-time=01:00 --enable-point-in-time-recovery --retained-backups-count=14 \
    --network="projects/$PROJECT/global/networks/default" --no-assign-ip \
    --root-password="$(cat "$PW_FILE")" --quiet >/dev/null
fi

echo "[jnb] done."
echo "  server:   $VM  ($IP)"
echo "  database: $SQL  (private IP, password in $PW_FILE)"
echo "Next: bash churpay-api/scripts/gcp-setup-jnb-server.sh   (installs Node, pm2, nginx and the app)"
