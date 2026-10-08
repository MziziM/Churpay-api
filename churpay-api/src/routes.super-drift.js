// Churches drifting away (founder 2026-10-08, "Build all"): a church that used Churpay and is going quiet, found before
// it cancels. Three signals the data can prove: online giving stopped (none for 14 days after giving in the six weeks
// before), online giving halved (last 30 days against the 30 before), check-ins stopped (none for 14 days after
// Sundays with check-ins), plus an invoice more than 7 days late. Admin sign-ins are not used: portal sessions refresh,
// so a quiet sign-in log does not mean a quiet church. Owner (and the standby person, read-only); demo churches left out.
import express from "express";

const ONLINE_GIFT = `t.provider in ('paystack', 'payfast')
  and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
  and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), 'DIRECT_APP')) not in ('CHURPAY_GROWTH_SUBSCRIPTION', 'EVENT_TICKET')`;

const daysSince = (value, now) => (value ? Math.floor((now.getTime() - new Date(value).getTime()) / 86400000) : null);

// what is wrong with one church, in words the owner can act on; [] means it is fine
export function driftSignals(r, now = new Date()) {
  const out = [];
  const g14 = Number(r.gifts14 || 0), gBefore = Number(r.gifts15to60 || 0), g30 = Number(r.gifts30 || 0), gPrev = Number(r.giftsPrev30 || 0);
  const c14 = Number(r.checkins14 || 0), cBefore = Number(r.checkins15to60 || 0);
  if (g14 === 0 && gBefore >= 3) out.push({ key: "GIVING_STOPPED", text: `No online gifts for ${daysSince(r.lastGiftAt, now) ?? "14+"} days (${gBefore} in the six weeks before)` });
  else if (g14 > 0 && gPrev >= 6 && g30 * 2 < gPrev) out.push({ key: "GIVING_DOWN", text: `Online gifts down from ${gPrev} to ${g30} (last 30 days against the 30 before)` });
  if (c14 === 0 && cBefore >= 10) out.push({ key: "CHECKINS_STOPPED", text: `No check-ins for ${daysSince(r.lastCheckinAt, now) ?? "14+"} days (${cBefore} in the six weeks before)` });
  if (Number(r.lateInvoices || 0) > 0) out.push({ key: "INVOICE_LATE", text: `${r.lateInvoices === 1 ? "An invoice is" : `${r.lateInvoices} invoices are`} over 7 days late` });
  return out;
}

export async function loadDriftingChurches(db, now = new Date()) {
  const rows = await db.any(
    `with g as (
       select t.church_id,
              count(*) filter (where t.created_at >= $1::timestamptz - interval '14 days')::int as "gifts14",
              count(*) filter (where t.created_at < $1::timestamptz - interval '14 days')::int as "gifts15to60",
              count(*) filter (where t.created_at >= $1::timestamptz - interval '30 days')::int as "gifts30",
              count(*) filter (where t.created_at < $1::timestamptz - interval '30 days')::int as "giftsPrev30",
              max(t.created_at) as "lastGiftAt"
       from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
       where ${ONLINE_GIFT} and t.created_at >= $1::timestamptz - interval '60 days' and t.created_at <= $1::timestamptz
       group by t.church_id),
     k as (
       select church_id,
              count(*) filter (where checked_in_at >= $1::timestamptz - interval '14 days')::int as "checkins14",
              count(*) filter (where checked_in_at < $1::timestamptz - interval '14 days')::int as "checkins15to60",
              max(checked_in_at) as "lastCheckinAt"
       from church_checkins where checked_in_at >= $1::timestamptz - interval '60 days' and checked_in_at <= $1::timestamptz group by church_id),
     i as (
       select church_id, count(*)::int as "lateInvoices" from church_subscription_invoices
       where status = 'ISSUED' and voided_at is null and due_at < $1::timestamptz - interval '7 days' group by church_id)
     select c.id, c.name, coalesce(g."gifts14", 0) as "gifts14", coalesce(g."gifts15to60", 0) as "gifts15to60", coalesce(g."gifts30", 0) as "gifts30",
            coalesce(g."giftsPrev30", 0) as "giftsPrev30", g."lastGiftAt", coalesce(k."checkins14", 0) as "checkins14",
            coalesce(k."checkins15to60", 0) as "checkins15to60", k."lastCheckinAt", coalesce(i."lateInvoices", 0) as "lateInvoices",
            (select s.plan_code from church_subscriptions s where s.church_id = c.id order by s.updated_at desc nulls last limit 1) as "planCode",
            (select l.owner_email from sales_leads l where l.church_id = c.id and l.owner_email is not null order by (l.stage = 'WON') desc, l.updated_at desc limit 1) as "repEmail",
            (select m.full_name from members m where m.church_id = c.id and lower(m.role) = 'admin' order by m.created_at limit 1) as "adminName",
            (select m.phone from members m where m.church_id = c.id and lower(m.role) = 'admin' order by m.created_at limit 1) as "adminPhone"
     from churches c
     left join g on g.church_id = c.id left join k on k.church_id = c.id left join i on i.church_id = c.id
     where coalesce(c.is_demo, false) = false and (g.church_id is not null or k.church_id is not null or i.church_id is not null)`,
    [now]
  );
  return rows
    .map((r) => ({ ...r, signals: driftSignals(r, now) }))
    .filter((r) => r.signals.length)
    .sort((a, b) => b.signals.length - a.signals.length || String(a.name).localeCompare(String(b.name)));
}

export function createDriftRouter({ db, requireSuperRole }) {
  const router = express.Router();
  router.get("/drifting-churches", requireSuperRole("OWNER", "STANDBY"), async (_req, res) => {
    try { res.json({ churches: await loadDriftingChurches(db) }); }
    catch (err) {
      if (err?.code === "42P01" || err?.code === "42703") return res.json({ churches: [] });
      console.error("[super/at-risk]", err?.message || err); res.status(500).json({ error: "Internal server error" });
    }
  });
  return router;
}
