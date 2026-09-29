// How a church a rep brought in is doing after it signed: the go-live checklist and its online givers. Shared by the
// CRM (lead sheet, "My churches") and the morning digest (churches that stopped giving, churches not live yet).
const TZ = "Africa/Johannesburg";
const GIVERS_TARGET = 20;
const STOPPED_AFTER_DAYS = 21;

// an online gift: card or EFT through the church's own Paystack/PayFast, not a subscription or an event ticket
export const ONLINE_GIFT = `
  t.provider in ('paystack', 'payfast')
  and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
  and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), 'DIRECT_APP'))
      not in ('CHURPAY_GROWTH_SUBSCRIPTION', 'EVENT_TICKET')`;
const GIVER = `coalesce(lower(nullif(t.payer_email, '')), nullif(t.payer_phone, ''), lower(nullif(t.payer_name, '')))`;

/**
 * Won and signing-up churches with their checklist. `where` narrows the leads (for example one rep's, or one lead);
 * params are its $1.. values.
 */
export async function churchHealth(db, where = "true", params = []) {
  const rows = await db.any(
    `select l.id as "leadId", l.stage, l.won_at as "wonAt", lower(l.owner_email) as "ownerEmail",
            coalesce(r.full_name, l.owner_email) as "ownerName", l.account_id as "accountId",
            c.id as "churchId", c.name as "churchName", c.created_at as "approvedAt",
            (coalesce((to_jsonb(c)->>'paystack_connected')::boolean, false)
              or coalesce(to_jsonb(c)->>'paystack_subaccount_code', '') <> '') as "paystackConnected",
            (select count(*)::int from members m where m.church_id = c.id) as members,
            exists (select 1 from sales_hardware_sales h where h.lead_id = l.id and h.item_code = 'QR_STANDS' and h.status <> 'CANCELLED') as "qrStands",
            g.first_gift as "firstGiftAt", g.last_gift as "lastGiftAt", coalesce(g.givers30, 0) as "givers30",
            coalesce(g.giving30, 0)::float as "giving30"
     from sales_leads l
     join churches c on c.id = l.church_id
     left join sales_reps r on lower(r.email) = lower(l.owner_email)
     left join lateral (
       select min(t.created_at) as first_gift, max(t.created_at) as last_gift,
              count(distinct ${GIVER}) filter (where t.created_at >= now() - interval '30 days')::int as givers30,
              sum(t.amount) filter (where t.created_at >= now() - interval '30 days') as giving30
       from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
       where t.church_id = c.id and ${ONLINE_GIFT}
     ) g on true
     where l.stage in ('ONBOARDING', 'TRIAL', 'WON') and coalesce(c.is_demo, false) = false and (${where})
     order by c.name`,
    params
  );
  return rows.map(withStatus);
}

export function withStatus(row) {
  const now = Date.now();
  const last = row.lastGiftAt ? new Date(row.lastGiftAt).getTime() : 0;
  let status;
  if (!row.firstGiftAt) status = row.paystackConnected ? { key: "NOT_LIVE", label: "No gift yet", tone: "wait" } : { key: "NO_PAYSTACK", label: "Connect Paystack", tone: "late" };
  else if (now - last > STOPPED_AFTER_DAYS * 864e5) status = { key: "STOPPED", label: "Stopped giving", tone: "late" };
  else if (Number(row.givers30) >= GIVERS_TARGET) status = { key: "HEALTHY", label: "Healthy", tone: "ok" };
  else status = { key: "GROWING", label: `${row.givers30} of ${GIVERS_TARGET} givers`, tone: "wait" };
  const checklist = [
    { key: "approved", label: "Approved on Churpay", done: true },
    { key: "paystack", label: "Paystack connected", done: !!row.paystackConnected },
    { key: "firstGift", label: "First online gift", done: !!row.firstGiftAt },
    { key: "qrStands", label: "QR stands on the tables", done: !!row.qrStands },
    { key: "givers", label: `${GIVERS_TARGET} online givers in 30 days`, done: Number(row.givers30) >= GIVERS_TARGET },
  ];
  return { ...row, status, checklist, done: checklist.filter((c) => c.done).length };
}

export { GIVERS_TARGET, STOPPED_AFTER_DAYS, TZ };
