# ChurPay Production Runbook (Phase 6 + Family Tree)

Updated: 2026-02-23

## 0) Current Phase Status

- Phase 1: Complete
- Phase 2: Complete
- Phase 3: Complete (foundation scope)
- Phase 4: Complete
- Phase 5: Complete
- Phase 6: Finalization in progress (surface polish + release)

## 1) Stable Server Session (avoid browser console disconnect)

```bash
ssh -o ServerAliveInterval=20 -o ServerAliveCountMax=6 root@178.62.81.206
tmux new -As churpay
cd /var/www/churpay/repo/churpay-api
```

## 2) Safe API Deploy (no OTP blocking)

```bash
cd /var/www/churpay/repo/churpay-api

nohup bash -lc '
  cd /var/www/churpay/repo/churpay-api
  SMOKE_ENFORCE=0 \
  BASE_URL=https://api.churpay.com \
  API_IP=178.62.81.206 \
  UPSTREAM_WAIT_RETRIES=90 \
  PUBLIC_WAIT_RETRIES=90 \
  bash scripts/deploy-prod.sh
' >/tmp/churpay-deploy-phase6.log 2>&1 < /dev/null &

echo "DEPLOY_PID=$!"
```

Track status:

```bash
tail -n 200 /tmp/churpay-deploy-phase6.log
grep -E '^\[deploy\]|^\[fail\]' /tmp/churpay-deploy-phase6.log | tail -n 120
curl -i -sS https://api.churpay.com/health | sed -n '1,20p'
```

## 3) Verify Family Tree Backend Is Live

```bash
cd /var/www/churpay/repo/churpay-api

grep -n '"/church-life/family/relationships"' src/routes.payments.js
grep -n '"/church-life/family/candidates"' src/routes.payments.js
ls -l migrations/20260223_1100__church_family_relationships.sql

npm run migrate
pm2 restart deploy/ecosystem.config.cjs --only churpay-api --update-env
pm2 save
for i in {1..90}; do curl -fsS http://127.0.0.1:8080/health >/dev/null && echo "up in ${i}s" && break; sleep 1; done

DATABASE_URL="$(sed -n 's/^DATABASE_URL=//p' /etc/churpay/churpay-api.env | head -n1)"
psql "$DATABASE_URL" -P pager=off -c "select filename, applied_at from schema_migrations where filename='20260223_1100__church_family_relationships.sql';"
psql "$DATABASE_URL" -P pager=off -c "select to_regclass('public.church_family_relationships');"
```

## 4) Token Rules (critical)

- `member` role: use `/api/auth/login/member`
- `volunteer`, `pastor`, `admin`, `super`: use `/api/auth/login/admin`
- Always export/set `TOKEN` explicitly before API calls.

### 4.1 Login helper (admin/staff/pastor)

```bash
BASE="https://api.churpay.com"

LOGIN_JSON="$(curl -sS -X POST "$BASE/api/auth/login/admin" \
  -H "Content-Type: application/json" \
  -d '{"identifier":"0658760444","password":"Member@2026!"}')"

TOKEN="$(echo "$LOGIN_JSON" | jq -r '.token // empty')"
CHALLENGE="$(echo "$LOGIN_JSON" | jq -r '.twoFactor.challengeId // empty')"

if [ -z "$TOKEN" ] && [ -n "$CHALLENGE" ]; then
  read -r -p "Admin OTP (6 digits): " OTP
  TOKEN="$(curl -sS -X POST "$BASE/api/auth/login/admin/verify-2fa" \
    -H "Content-Type: application/json" \
    -d "{\"challengeId\":\"$CHALLENGE\",\"code\":\"$OTP\"}" | jq -r '.token // empty')"
fi

echo "TOKEN_LEN=${#TOKEN}"
curl -sS "$BASE/api/auth/me" -H "Authorization: Bearer $TOKEN" | jq '.profile | {id,fullName,role,churchId}'
```

## 5) Family Tree API Commands

### 5.1 Read tree and candidates

```bash
BASE="https://api.churpay.com"

curl -sS "$BASE/api/church-life/family/relationships?limit=100" \
  -H "Authorization: Bearer $TOKEN" | jq .

curl -sS "$BASE/api/church-life/family/candidates?search=Mzizi&limit=20" \
  -H "Authorization: Bearer $TOKEN" | jq .
```

### 5.2 Add relationship (recommended: relatedMemberPk)

```bash
curl -sS -X POST "$BASE/api/church-life/family/relationships" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"relatedMemberPk":"04325db9-e123-cf02-42ee-badc28b81df0","relationshipType":"SPOUSE"}' | jq .
```

### 5.3 Delete relationship

```bash
curl -sS -X DELETE "$BASE/api/church-life/family/relationships/<RELATIONSHIP_ID>" \
  -H "Authorization: Bearer $TOKEN" | jq .
```

## 6) Production Baseline (Mzwakhe tree target)

Expected active relationships:

- `SPOUSE` -> `Mpho Blessing Mzizi` (`TGCC003757-00017`)
- `MOTHER` -> `Alinah Mzizi` (`TGCC003757-00016`)
- `MOTHER` -> `Priscilla Molemohi` (`TGCC003757-00015`)

Verify:

```bash
curl -sS "$BASE/api/church-life/family/relationships?limit=100" \
  -H "Authorization: Bearer $TOKEN" \
| jq '{summary, relationships:[.relationships[]|{type:.relationshipType,name:.relatedMember.fullName,memberId:.relatedMember.memberId}]}'
```

## 7) Mobile Publish (Phase 6 polish)

Run locally:

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo
```

### 7.1 OTA update (fast path)

```bash
npx eas update --branch production --message "Phase 6 polish: Family Tree lanes + resilient Church Life loading"
```

### 7.2 Store build (Android)

```bash
npx eas build --platform android --profile production
npx eas build:list --platform android --limit 3
```

Optional submit:

```bash
npx eas submit --platform android --profile production --latest
```

## 8) Post-Release Validation

- Pastor login lands on `PastorCenter`.
- Member Church Life opens without global error banner even if one module endpoint fails.
- Family Tree tab shows grouped lanes and existing links.
- Events poster still opens full image on member app.
- Admin portal remains role-scoped (finance screens hidden for non-admin where applicable).

## 9) Fast Troubleshooting

- `Missing token`: TOKEN was not set/exported in shell.
- `Use admin login`: account is staff role; use `/auth/login/admin`, not `/auth/login/member`.
- `relatedMemberPk must be a valid UUID`: placeholder string used instead of real UUID.
- `relatedMemberPk is not in this church`: member exists but in another/no church.
- Browser console disconnect: continue in tmux over SSH; avoid DigitalOcean web terminal for long flows.
