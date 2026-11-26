#!/bin/bash
# READ ONLY. Shows a church's last payouts as Churpay has them, next to what Paystack says about the same
# settlements right now. Changes nothing. Church name is the first word(s) you pass; default Raise Tabernacle.
set -euo pipefail
CHURCH="${1:-Raise Tabernacle}"
ssh -o ConnectTimeout=15 churpay-jnb "cd /var/www/churpay/repo/churpay-api && CHECK_CHURCH='$CHURCH' node --env-file=/etc/churpay/churpay-api.env --input-type=module" <<'EOF' 2>&1 | grep -v "^DB SSL" || true
const { db } = await import("./src/db.js");
const name = process.env.CHECK_CHURCH;
const church = await db.oneOrNone("select id, name, paystack_subaccount_code as code from churches where name ilike $1 order by created_at limit 1", [`%${name}%`]);
if (!church) { console.log("No church called", name); process.exit(0); }
console.log("== Churpay's payouts for", church.name);
const rows = await db.any(`select status, amount_zar, net_to_church_amount as net, paystack_transfer_id as tid, paystack_transfer_code as code,
    source, failure_reason as why, settlement_date::text as day, to_char(created_at,'YYYY-MM-DD HH24:MI') as made, to_char(updated_at,'YYYY-MM-DD HH24:MI') as changed,
    paystack_event_json->>'event' as event, coalesce(paystack_event_json->'data'->>'status', paystack_event_json->>'status') as paystack_said
  from church_payouts where church_id=$1 order by created_at desc limit 12`, [church.id]);
for (const r of rows) console.log(JSON.stringify(r));
console.log("== Paystack's settlements for this church, now");
const base = (process.env.PAYSTACK_API_BASE_URL || "https://api.paystack.co").replace(/\/+$/, "");
const res = await fetch(`${base}/settlement?perPage=50`, { headers: { Authorization: `Bearer ${process.env.PAYSTACK_SECRET_KEY}` } });
const body = await res.json().catch(() => ({}));
const list = Array.isArray(body?.data) ? body.data : [];
console.log("Paystack answered", res.status, "with", list.length, "settlements for the whole platform");
const codeOf = (s) => s?.subaccount?.subaccount_code || s?.source?.subaccount?.subaccount_code || s?.subaccount_code || "";
for (const s of list.filter((x) => codeOf(x) === church.code)) {
  console.log(JSON.stringify({ id: s.id, status: s.status, total: s.total_amount / 100, effective: s.effective_amount / 100, fees: s.total_fees / 100, day: s.settlement_date, settled_by: s.settled_by || null, keys: Object.keys(s).join(",") }));
}
process.exit(0);
EOF
