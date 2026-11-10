// Owner › Growth › Card giving › Every card payment (founder 2026-11-10: "when comes to card giving why the dashboard
// is not like wappoint for me to see what is happening?"). Every card gift on every church's machines and phones, as it
// happens: approved, declined, waiting, unclear, plus sales the nightly WAPPoint check found that never came through
// Churpay. Totals leave Demo Church out (its gifts still list, marked demo).
import { CARD_MACHINE_CHANNEL } from "./card-machine.js";

const ZONE = "Africa/Johannesburg";
export const PAYMENT_RANGES = ["today", "yesterday", "7days", "month", "lastmonth"];
const NO_ANSWER_AFTER_MS = 30 * 60 * 1000;

export function sastDay(d = new Date()) {
  return new Intl.DateTimeFormat("en-CA", { timeZone: ZONE, year: "numeric", month: "2-digit", day: "2-digit" }).format(d);
}
function addDays(iso, n) {
  const d = new Date(`${iso}T12:00:00Z`);
  d.setUTCDate(d.getUTCDate() + n);
  return d.toISOString().slice(0, 10);
}

// the days (South African dates, both ends included) a range name covers
export function rangeDays(range, now = new Date()) {
  const today = sastDay(now);
  if (range === "yesterday") {
    const y = addDays(today, -1);
    return { from: y, to: y };
  }
  if (range === "7days") return { from: addDays(today, -6), to: today };
  if (range === "month") return { from: `${today.slice(0, 7)}-01`, to: today };
  if (range === "lastmonth") {
    const end = addDays(`${today.slice(0, 7)}-01`, -1);
    return { from: `${end.slice(0, 7)}-01`, to: end };
  }
  return { from: today, to: today };
}

// What a card gift's status means to the owner. A gift the machine approved stays waiting until WAPPoint's signed
// notice; an unclear answer means the card may have been charged, so it is never shown as declined.
export function paymentState(row, now = new Date()) {
  const status = String(row?.status || "").toUpperCase();
  const t = (row?.metadata && row.metadata.terminal) || {};
  if (status === "PAID") return { state: "approved", word: "Approved" };
  if (status === "REFUNDED") return { state: "refunded", word: "Refunded" };
  if (status === "CANCELLED") return { state: "cancelled", word: "Cancelled" };
  if (status === "FAILED") return { state: "declined", word: "Declined" };
  if (t.approved) return { state: "waiting", word: "Approved, waiting for WAPPoint" };
  if (t.unclear) return { state: "unclear", word: "Unclear, don't take the card again" };
  const age = now.getTime() - new Date(row?.created_at || now).getTime();
  if (age > NO_ANSWER_AFTER_MS) return { state: "noanswer", word: "No answer from the machine" };
  return { state: "waiting", word: "On the machine" };
}

const num = (v) => Math.round(Number(v || 0) * 100) / 100;
const iso = (v) => (v instanceof Date ? v.toISOString() : v ? String(v) : null);
const day = (v) => (v instanceof Date ? v.toISOString().slice(0, 10) : v ? String(v).slice(0, 10) : null);

// one card gift as a row on the page
export function giftPaymentRow(row, now = new Date()) {
  const m = row.metadata || {};
  const t = m.terminal || {};
  const { state, word } = paymentState(row, now);
  const withoutName = Boolean(m.withoutName);
  return {
    kind: "gift",
    id: row.id,
    at: iso(row.created_at),
    churchId: row.church_id,
    churchName: row.church_name || "Church",
    isDemo: Boolean(row.is_demo),
    giver: withoutName ? "Without a name" : row.payer_name || "Card gift",
    visitor: !withoutName && row.payer_type === "visitor",
    fund: row.fund_name || null,
    usher: m.usherName || null,
    device: row.device_name || null,
    route: m.route === "halo" ? "phone" : "machine",
    amount: num(row.amount),
    cardLast4: t.cardLast4 || (m.notice && m.notice.cardLast4) || null,
    reference: row.m_payment_id || null,
    detail: t.resultMsg || m.haloDisposition || m.paycloudStatus || null,
    state,
    word,
    paidOutOn: day(row.paid_out_on),
  };
}

// a sale WAPPoint has that no Churpay gift matched (taken in WAPPoint's own app, or a notice that never came)
export function salePaymentRow(row) {
  const state = row.reviewed_at ? "setaside" : row.approved ? "notin" : "declined";
  return {
    kind: "sale",
    id: row.id,
    at: iso(row.occurred_at || row.first_seen_at),
    churchId: row.church_id || null,
    churchName: row.church_name || `WAPPoint ${row.ckey}`,
    isDemo: Boolean(row.is_demo),
    giver: "WAPPoint sale",
    visitor: false,
    fund: null,
    usher: null,
    device: null,
    route: "wappoint",
    amount: num(row.amount),
    cardLast4: row.card_last4 || null,
    reference: row.reference || row.wappoint_id || null,
    detail: row.status_raw || null,
    state,
    word: state === "setaside" ? "Set aside" : state === "notin" ? "Not in Churpay" : "Declined at WAPPoint",
    paidOutOn: day(row.paid_out_on),
  };
}

export async function listCardPayments(db, { range = "today", churchId = null, now = new Date() } = {}) {
  const { from, to } = rangeDays(PAYMENT_RANGES.includes(range) ? range : "today", now);
  const params = [CARD_MACHINE_CHANNEL, from, to, churchId];
  const [gifts, sales] = await Promise.all([
    db.any(
      `select p.id, p.church_id, c.name as church_name, coalesce(c.is_demo, false) as is_demo, p.status, p.amount, p.created_at,
              p.payer_name, p.payer_type, p.m_payment_id, f.name as fund_name, p.metadata, dev.full_name as device_name,
              (select max(w.paid_out_on) from wappoint_transactions w where w.payment_intent_id = p.id) as paid_out_on
         from payment_intents p
         join churches c on c.id = p.church_id
         left join funds f on f.id = p.fund_id
         left join lateral (
           select m.full_name from members m
            where m.id = case when p.metadata->>'deviceId' ~* '^[0-9a-f-]{36}$' then (p.metadata->>'deviceId')::uuid end
         ) dev on true
        where p.channel = $1
          and p.created_at >= ($2::date::timestamp at time zone '${ZONE}')
          and p.created_at < (($3::date + 1)::timestamp at time zone '${ZONE}')
          and ($4::uuid is null or p.church_id = $4::uuid)
        order by p.created_at desc
        limit 1000`,
      params
    ),
    db.any(
      `select w.id, w.ckey, w.church_id, c.name as church_name, coalesce(c.is_demo, false) as is_demo, w.amount, w.occurred_at,
              w.first_seen_at, w.approved, w.status_raw, w.card_last4, w.reference, w.wappoint_id, w.paid_out_on, w.reviewed_at
         from wappoint_transactions w
         left join churches c on c.id = w.church_id
        where w.payment_intent_id is null
          and coalesce(w.occurred_at, w.first_seen_at) >= ($2::date::timestamp at time zone '${ZONE}')
          and coalesce(w.occurred_at, w.first_seen_at) < (($3::date + 1)::timestamp at time zone '${ZONE}')
          and ($4::uuid is null or w.church_id = $4::uuid)
          and $1::text is not null
        order by coalesce(w.occurred_at, w.first_seen_at) desc
        limit 500`,
      params
    ),
  ]);
  const rows = gifts.map((g) => giftPaymentRow(g, now)).concat(sales.map(salePaymentRow));
  rows.sort((a, b) => String(b.at || "").localeCompare(String(a.at || "")));
  return { from, to, rows };
}

// the four numbers at the top: today, this month, waiting now, paid out this month (Demo Church left out of money)
export async function cardPaymentSummary(db, now = new Date()) {
  const today = sastDay(now);
  const monthStart = `${today.slice(0, 7)}-01`;
  const [g, waiting, paid] = await Promise.all([
    db.one(
      `with g as (
         select p.amount, p.status, p.church_id, coalesce(c.is_demo, false) as demo,
                (p.created_at at time zone '${ZONE}')::date as day
           from payment_intents p join churches c on c.id = p.church_id
          where p.channel = $1 and p.status = 'PAID'
            and p.created_at >= ($2::date::timestamp at time zone '${ZONE}')
       )
       select coalesce(sum(amount) filter (where not demo and day = $3::date), 0)::numeric as "todayTotal",
              (count(*) filter (where not demo and day = $3::date))::int as "todayGifts",
              (count(distinct church_id) filter (where not demo and day = $3::date))::int as "todayChurches",
              coalesce(sum(amount) filter (where demo and day = $3::date), 0)::numeric as "todayDemo",
              coalesce(sum(amount) filter (where not demo), 0)::numeric as "monthTotal",
              (count(*) filter (where not demo))::int as "monthGifts",
              (count(distinct church_id) filter (where not demo))::int as "monthChurches"
         from g`,
      [CARD_MACHINE_CHANNEL, monthStart, today]
    ),
    db.one(
      `select count(*)::int as n, coalesce(sum(amount), 0)::numeric as total,
              (count(*) filter (where metadata->'terminal'->>'unclear' = 'true' and coalesce(metadata->'terminal'->>'approved', 'false') <> 'true'))::int as unclear
         from payment_intents
        where channel = $1 and status = 'PENDING' and created_at > now() - interval '3 days'`,
      [CARD_MACHINE_CHANNEL]
    ),
    db.one(
      `select coalesce(sum(p.amount), 0)::numeric as total, max(w.paid_out_on) as "lastOn"
         from payment_intents p
         join churches c on c.id = p.church_id
         join wappoint_transactions w on w.payment_intent_id = p.id
        where p.channel = $1 and p.status = 'PAID' and not coalesce(c.is_demo, false)
          and w.paid_out_on >= $2::date`,
      [CARD_MACHINE_CHANNEL, monthStart]
    ),
  ]);
  return {
    today: { total: num(g.todayTotal), gifts: g.todayGifts, churches: g.todayChurches, demo: num(g.todayDemo) },
    month: { total: num(g.monthTotal), gifts: g.monthGifts, churches: g.monthChurches },
    waiting: { count: waiting.n, total: num(waiting.total), unclear: waiting.unclear },
    paidOut: { total: num(paid.total), lastOn: day(paid.lastOn) },
  };
}
