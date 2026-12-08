#!/usr/bin/env bash
# Before a deploy: the tests and the working lock, side by side instead of one after the other (founder 2026-12-08: "what can
# we do with lock to not take forever?"). Both must pass: the tests with "# fail 0", the lock with "PASS: deploy of … is
# unlocked". The lock works on its own copies of the test database, so the two do not get in each other's way.
set -uo pipefail
cd "$(dirname "$0")/.."
OUT="$(mktemp -d)"
start=$(date +%s)
npm test >"$OUT/tests.log" 2>&1 & tests=$!
node scripts/working-lock.mjs "$@" >"$OUT/lock.log" 2>&1 & lock=$!
wait $tests; wait $lock
pass=$(grep -E "^# pass" "$OUT/tests.log" | tail -1); fail=$(grep -E "^# fail" "$OUT/tests.log" | tail -1)
echo "tests: ${pass:-no result} · ${fail:-no result}"
grep -E "^\s+[0-9]\. |^(PASS|FAIL)|CHANGED AND NOT ANNOUNCED|^\s{2}(GET|POST|PUT|PATCH|DELETE|SCREEN) " "$OUT/lock.log" | head -30
echo "took $(( ($(date +%s) - start) / 60 )) min $(( ($(date +%s) - start) % 60 )) s · logs: $OUT"
if [[ "$fail" == "# fail 0" ]] && grep -q "^PASS: deploy of" "$OUT/lock.log"; then echo "READY TO DEPLOY"; exit 0; fi
echo "NOT READY"; exit 1
