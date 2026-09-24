// Read-only report: what Twilio billed per month for WhatsApp and SMS, beside what Churpay logged per channel.
// Run on the server so the keys never leave it (see the command in the 2026-09-24 messaging-cap notes):
//   ssh churpay-jnb 'cd /var/www/churpay/repo/churpay-api && node --env-file=/etc/churpay/churpay-api.env -' < scripts/twilio-usage-report.mjs
// Prints totals only, never credentials.
import pg from "pg";

const sid = process.env.TWILIO_ACCOUNT_SID;
const token = process.env.TWILIO_AUTH_TOKEN;
if (!sid || !token) {
  console.log("No Twilio credentials in this environment.");
} else {
  const auth = "Basic " + Buffer.from(`${sid}:${token}`).toString("base64");
  const get = async (path) => {
    const r = await fetch(`https://api.twilio.com${path}`, { headers: { Authorization: auth } });
    if (!r.ok) throw new Error(`Twilio ${r.status}`);
    return r.json();
  };
  const months = {};
  let page = `/2010-04-01/Accounts/${sid}/Usage/Records/Monthly.json?StartDate=2026-01-01&PageSize=1000`;
  while (page) {
    const j = await get(page);
    for (const r of j.usage_records || []) {
      const price = Number(r.price || 0);
      const count = Number(r.count || 0);
      if (!price && !count) continue;
      if (!/whatsapp|sms|conversation|totalprice/i.test(r.category)) continue;
      (months[String(r.start_date).slice(0, 7)] ||= []).push(`${r.category}: ${count} ${r.count_unit || ""} = ${price.toFixed(2)} ${String(r.price_unit || "").toUpperCase()}`);
    }
    page = j.next_page_uri || null;
  }
  console.log("TWILIO BILLED (per month)");
  for (const m of Object.keys(months).sort()) {
    console.log(`  ${m}`);
    for (const line of months[m]) console.log(`    ${line}`);
  }
  const bal = await get(`/2010-04-01/Accounts/${sid}/Balance.json`).catch(() => null);
  if (bal) console.log(`  balance now: ${bal.balance} ${bal.currency}`);
}

if (process.env.DATABASE_URL) {
  const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
  await client.connect();
  const { rows } = await client.query(`
    select to_char(date_trunc('month', l.sent_at), 'YYYY-MM') as month, l.channel, count(*)::int as sent
      from church_message_log l join churches c on c.id = l.church_id
     where l.status = 'SENT' and l.channel in ('WHATSAPP','SMS') and coalesce(c.is_demo, false) = false
     group by 1, 2 order by 1, 2`);
  const { rows: top } = await client.query(`
    select c.name, coalesce(c.platform_fee_tier, 'STARTER') as tier,
           u.whatsapp_utility_count + u.whatsapp_marketing_count + u.sms_count as used
      from church_message_usage u join churches c on c.id = u.church_id
     where u.period_month = date_trunc('month', now() at time zone 'Africa/Johannesburg')::date
     order by used desc limit 10`);
  await client.end();
  console.log("CHURPAY LOGGED (sent, excluding the demo church)");
  for (const r of rows) console.log(`  ${r.month} ${r.channel}: ${r.sent}`);
  console.log("THIS MONTH'S TOP CHURCHES (WhatsApp+SMS used)");
  for (const r of top) console.log(`  ${r.name} (${r.tier}): ${r.used}`);
}
