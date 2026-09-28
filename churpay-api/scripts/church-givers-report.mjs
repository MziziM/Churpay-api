// Read-only report: how many people gave to a church through Churpay, per month. Counts and totals only, no names.
//   ssh churpay-jnb 'cd /var/www/churpay/repo/churpay-api && CHURCH="great commission" node --env-file=/etc/churpay/churpay-api.env --input-type=module -' < scripts/church-givers-report.mjs
const { db } = await import(`${process.cwd()}/src/db.js`);

const name = String(process.env.CHURCH || "").trim();
if (!name) throw new Error("Set CHURCH to part of the church name");

const churches = await db.manyOrNone(
  "select id, name from churches where name ilike $1 and coalesce(is_demo, false) = false order by name",
  [`%${name}%`]
);
if (!churches.length) {
  console.log(`No church matches "${name}"`);
  await db.close();
  process.exit(0);
}

for (const c of churches) {
  const rows = await db.manyOrNone(
    `select to_char(date_trunc('month', t.created_at at time zone 'Africa/Johannesburg'), 'YYYY-MM') as month,
            case when t.provider = 'paystack' then 'online' else coalesce(t.provider, 'recorded') end as channel,
            count(*)::int as gifts,
            count(distinct coalesce(lower(nullif(t.payer_email, '')), nullif(t.payer_phone, ''), nullif(lower(t.payer_name), '')))::int as givers,
            round(sum(coalesce(t.amount, 0))::numeric, 2) as giving,
            round(sum(coalesce(t.platform_fee_amount, 0))::numeric, 2) as platform_fee
       from transactions t
      where t.church_id = $1
      group by 1, 2
      order by 1, 2`,
    [c.id]
  );
  const total = await db.one(
    `select count(distinct coalesce(lower(nullif(t.payer_email, '')), nullif(t.payer_phone, ''), nullif(lower(t.payer_name), '')))::int as givers,
            count(*)::int as gifts,
            (select count(*)::int from members m where m.church_id = $1) as members
       from transactions t where t.church_id = $1`,
    [c.id]
  );
  console.log(`\n${c.name}: ${total.members} members · ${total.givers} different givers ever · ${total.gifts} gifts`);
  console.table(rows);
}
await db.close();
