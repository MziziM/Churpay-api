#!/bin/bash
# Builds the Churpay Card Machine app signed with Churpay's own key.
#   APK  -> for WAPPoint's TMS (the machines)
#   AAB  -> for Google Play
# It asks for the key's password here in the Terminal. The password is not saved anywhere and not shown.
# Both files land in Legal/WAPPoint/ with the version in their names.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP="$ROOT/.claude/worktrees/card-machine-release/card-machine-app"
KEY="${CHURPAY_KS_FILE:-$HOME/churpay-keys/churpay-card-machine.jks}"
OUT="$ROOT/Legal/WAPPoint"

[[ -d "$APP/android" ]] || { echo "The build folder is missing. Ask Claude to set it up again." >&2; exit 1; }
[[ -f "$KEY" ]] || { echo "Signing key not found at $KEY" >&2; exit 1; }

if [[ -z "${CHURPAY_KS_PASS:-}" ]]; then
  read -r -s -p "Password for the signing key: " CHURPAY_KS_PASS; echo
fi
# stop here, before a ten-minute build, if the password is wrong
keytool -list -keystore "$KEY" -storepass "$CHURPAY_KS_PASS" -alias "${CHURPAY_KS_ALIAS:-churpay-card-machine}" >/dev/null 2>&1 \
  || { echo "That password does not open the key. Nothing was built." >&2; exit 1; }
export CHURPAY_KS_FILE="$KEY" CHURPAY_KS_PASS

VERSION="$(node -p "require('$APP/app.json').expo.version")"
echo "Building Churpay Card Machine $VERSION (about 5 to 10 minutes)…"
(cd "$APP/android" && ./gradlew --quiet assembleRelease bundleRelease)

APK="$APP/android/app/build/outputs/apk/release/app-release.apk"
AAB="$APP/android/app/build/outputs/bundle/release/app-release.aab"
mkdir -p "$OUT"
cp "$APK" "$OUT/Churpay-Card-Machine-$VERSION.apk"
cp "$AAB" "$OUT/Churpay-Card-Machine-$VERSION.aab"

echo
echo "Signed by:"
SDK="$(grep '^sdk.dir=' "$APP/android/local.properties" | cut -d= -f2)"
SIGNER="$(ls -d "$SDK"/build-tools/*/ | sort -V | tail -1)apksigner"
"$SIGNER" verify --print-certs "$OUT/Churpay-Card-Machine-$VERSION.apk" | grep -E "certificate DN|SHA-256" | head -2
echo
echo "For WAPPoint (TMS):  Legal/WAPPoint/Churpay-Card-Machine-$VERSION.apk"
echo "For Google Play:     Legal/WAPPoint/Churpay-Card-Machine-$VERSION.aab"
