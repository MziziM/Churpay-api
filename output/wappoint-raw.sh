#!/bin/bash
# READ ONLY. Shows the sales WAPPoint sent for a company exactly as its API sent them, next to the card gifts
# Churpay recorded, so the check can be taught WAPPoint's real field names. Changes nothing.
# Company key is the first word you pass; default WH2654 (The Great Commission Church of Christ).
set -euo pipefail
CKEY="${1:-WH2654}"
ssh -o ConnectTimeout=15 churpay-jnb "cd /var/www/churpay/repo/churpay-api && CHECK_CKEY='$CKEY' node --env-file=/etc/churpay/churpay-api.env --input-type=module" <<'EOF' 2>&1 | grep -v "^DB SSL" || true
const { db } = await import("./src/db.js");
const ckey = process.env.CHECK_CKEY;
const short = (v) => (typeof v === "string" && v.length > 80 ? v.slice(0, 80) + "…" : v);
const trim = (o) => Object.fromEntries(Object.entries(o || {}).map(([k, v]) => [k, v && typeof v === "object" ? JSON.stringify(v).slice(0, 160) : short(v)]));
console.log("== WAPPoint's sales for", ckey, "as Churpay read them");
const rows = await db.any(`select wappoint_id as id, amount, occurred_at as at, approved, status_raw as status, card_last4 as last4, reference, payment_intent_id as gift, paid_out_on::text as paid, raw
  from wappoint_transactions where ckey = $1 order by id desc limit 12`, [ckey]);
for (const r of rows) { const { raw, ...read } = r; console.log(JSON.stringify(read)); }
console.log("== The same sales exactly as WAPPoint sent them");
for (const r of rows) console.log(JSON.stringify(trim(r.raw)));
console.log("== Churpay's card gifts for the same church");
const gifts = await db.any(`select pi.status, coalesce(pi.amount_gross, pi.amount)::float8 as amount, to_char(pi.created_at at time zone 'Africa/Johannesburg','YYYY-MM-DD HH24:MI:SS') as at,
    pi.m_payment_id as reference, pi.provider_payment_id as provider_ref, pi.metadata->>'route' as route, pi.metadata->'notice' as notice
  from payment_intents pi join church_card_giving_settings s on s.church_id = pi.church_id
  where s.wappoint_ckey = $1 and pi.channel = 'card_machine' order by pi.created_at desc limit 12`, [ckey]);
for (const g of gifts) console.log(JSON.stringify({ ...g, notice: g.notice ? JSON.stringify(g.notice).slice(0, 400) : null }));
console.log("== WAPPoint's paid-out list, last 3 days");
const base = (process.env.WAPPOINT_API_BASE || "https://portal.wappoint.co.za/external/v1").replace(/\/+$/, "");
for (let i = 0; i < 3; i += 1) {
  const date = new Intl.DateTimeFormat("en-CA", { timeZone: "Africa/Johannesburg", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(Date.now() - i * 86400000));
  const res = await fetch(`${base}/paid-transactions/details?ckey=${encodeURIComponent(ckey)}&date=${date}`, { headers: { Accept: "application/json", Authorization: `Bearer ${process.env.WAPPOINT_API_TOKEN}` } });
  const text = await res.text();
  console.log(date, "answered", res.status, text.slice(0, 6000));
  await new Promise((r) => setTimeout(r, 1200));
}
console.log("== The same sales read from WAPPoint right now (not Churpay's saved copy)");
{
  const since = new Date(Date.now() - 5 * 86400000).toISOString();
  const res = await fetch(`${base}/transactions/sync?ckey=${encodeURIComponent(ckey)}&updated_since=${encodeURIComponent(since)}&limit=50`, { headers: { Accept: "application/json", Authorization: `Bearer ${process.env.WAPPOINT_API_TOKEN}` } });
  const text = await res.text();
  console.log("answered", res.status, text.slice(0, 9000));
}
process.exit(0);
EOF
