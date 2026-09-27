#!/usr/bin/env bash
# Backs up the files that exist ONLY on this Mac and would stop every app release if the Mac were lost or stolen:
# the Android upload keystores, EAS credentials (their passwords), the Firebase config and the local .env files.
#
#   scripts/backup-signing-keys.sh                      writes ~/Desktop/churpay-signing-keys-YYYYMMDD.tar.gz.enc
#   scripts/backup-signing-keys.sh /Volumes/USB/keys.enc  writes it where you say
#
# The result is ONE file, encrypted with AES-256 under a passphrase you type (asked twice, then once more to check
# the backup opens). Without the passphrase nobody can open it, including you, so keep the passphrase in a password
# manager. Then copy the file somewhere that is NOT this Mac: a USB stick in a drawer, a password manager's file
# vault, or cloud storage. The server's own settings (/etc/churpay/churpay-api.env) are backed up separately.
#
# Restore on a new Mac, inside the project folder:
#   openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -in churpay-signing-keys-YYYYMMDD.tar.gz.enc | tar -xzf -
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:-$HOME/Desktop/churpay-signing-keys-$(date +%Y%m%d).tar.gz.enc}"
cd "$ROOT"

FILES=()
shopt -s nullglob
for f in *.jks credentials.json credentials .env churpay-api/.env android/google-services.json android/app/google-services.json; do
  # "./" in front: macOS tar reads a name starting with "@" (every keystore here) as "unpack that archive", not a file
  [ -e "$f" ] && FILES+=("./$f")
done
shopt -u nullglob
[ ${#FILES[@]} -gt 0 ] || { echo "[keys] nothing to back up was found in $ROOT" >&2; exit 1; }

echo "[keys] backing up ${#FILES[@]} items:"
printf '  %s\n' "${FILES[@]}"
echo "[keys] choose a passphrase you will not lose. You are asked for it twice."
# a failed run must not leave a file that looks like a backup
trap 'echo "[keys] backup FAILED; the incomplete file was removed" >&2; rm -f "$OUT"' ERR
tar -czf - "${FILES[@]}" | openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -out "$OUT"
chmod 600 "$OUT"

echo "[keys] checking the backup opens (type the passphrase once more)"
COUNT="$(openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -in "$OUT" | tar -tzf - | wc -l | tr -d ' ')"
trap - ERR
echo "[keys] ok: $OUT holds $COUNT files ($(du -h "$OUT" | cut -f1))."
echo "[keys] now copy it OFF this Mac (USB stick, password manager vault or cloud storage)."
