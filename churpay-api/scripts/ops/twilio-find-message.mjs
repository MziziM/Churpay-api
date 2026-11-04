// READ-ONLY. Finds messages in Twilio's own log whose text contains some words (2026-11-04: the founder got
// "Hi Sipho, Grace Church received your gift…" though no Churpay church is called Grace: Twilio shows when it went,
// from which sender and with which template). Prints only the last 4 digits of numbers.
//
//   node --env-file=/etc/churpay/churpay-api.env scripts/ops/twilio-find-message.mjs --text="Grace Church" [--days=3]
const arg = (k) => (process.argv.find((a) => a.startsWith(`--${k}=`)) || "").slice(k.length + 3).replace(/^"|"$/g, "").trim();
const text = arg("text").toLowerCase();
const days = Number(arg("days")) || 3;
const sid = process.env.TWILIO_ACCOUNT_SID;
const token = process.env.TWILIO_AUTH_TOKEN;
if (!text) { console.error('Give --text="words from the message"'); process.exit(2); }
if (!sid || !token) { console.error("TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN missing: run with --env-file=/etc/churpay/churpay-api.env"); process.exit(2); }

const auth = { Authorization: `Basic ${Buffer.from(`${sid}:${token}`).toString("base64")}` };
const since = new Date(Date.now() - days * 86400000).toISOString().slice(0, 10);
const end4 = (n) => `…${String(n || "").replace(/\D/g, "").slice(-4)}`;
let url = `https://api.twilio.com/2010-04-01/Accounts/${sid}/Messages.json?PageSize=200&DateSent%3E=${since}`;
let seen = 0;
const hits = [];
while (url && seen < 5000) {
  const r = await fetch(url, { headers: auth });
  if (!r.ok) { console.error(`Twilio answered ${r.status}`); process.exit(1); }
  const page = await r.json();
  for (const m of page.messages || []) {
    seen++;
    if (String(m.body || "").toLowerCase().includes(text)) hits.push(m);
  }
  url = page.next_page_uri ? `https://api.twilio.com${page.next_page_uri}` : null;
}
console.log(`Twilio messages since ${since} containing "${text}": ${hits.length} (of ${seen} looked at)`);
for (const m of hits) {
  console.log(`  ${m.date_sent || m.date_created}  ${m.status}  from ${m.from}  to ${end4(m.to)}  ${m.direction}  sid ${m.sid}`);
  console.log(`    "${String(m.body || "").slice(0, 160)}"`);
}
if (hits.length) console.log("\nNo Churpay church is called Grace, so a hit here was sent by a test or a script, not by a real gift.");
