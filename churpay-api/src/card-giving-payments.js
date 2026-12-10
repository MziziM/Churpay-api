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

// Pages of payments, with the counts and the per-church lines computed by the database over the whole period, so the page
// stays right and quick with thousands of gifts (founder 2026-11-10: "if thousand happen what is going to happen").
export const PAYMENT_FILTERS = ["all", "approved", "declined", "waiting", "notin", "notpaid"];
const GIFT_GROUP = `case when p.status = 'PAID' then 'approved' when p.status in ('FAILED','CANCELLED') then 'declined'
  when p.status = 'PENDING' then 'waiting' when p.status = 'REFUNDED' then 'refunded' else 'other' end`;
const SALE_GROUP = `case when w.reviewed_at is not null then 'setaside' when w.approved then 'notin' else 'declined' end`;

// the period, church and search as SQL; $1 channel, $2 from, $3 to, $4 church, then one parameter per search word
function itemsSql(words) {
  const search = words.map((_w, k) => `and hay like $${5 + k}`).join(" ");
  return `with items as (
      select 'gift'::text as kind, p.id::text as id, p.created_at as at_, p.church_id, c.name as church_name,
             coalesce(c.is_demo, false) as demo, ${GIFT_GROUP} as grp, p.amount,
             (select max(w.paid_out_on) from wappoint_transactions w where w.payment_intent_id = p.id) as paid_out_on,
             lower(concat_ws(' ', p.payer_name, f.name, p.metadata->>'usherName', p.m_payment_id, p.metadata->'terminal'->>'cardLast4',
               p.metadata->'notice'->>'cardLast4', c.name, case when p.metadata->>'route' = 'halo' then 'tap on phone' else 'card machine' end)) as hay
        from payment_intents p join churches c on c.id = p.church_id left join funds f on f.id = p.fund_id
       where p.channel = $1
         and p.created_at >= ($2::date::timestamp at time zone '${ZONE}') and p.created_at < (($3::date + 1)::timestamp at time zone '${ZONE}')
         and ($4::uuid is null or p.church_id = $4::uuid)
      union all
      select 'sale', w.id::text, coalesce(w.occurred_at, w.first_seen_at), w.church_id, coalesce(c.name, 'WAPPoint ' || w.ckey),
             coalesce(c.is_demo, false), ${SALE_GROUP}, w.amount, w.paid_out_on,
             lower(concat_ws(' ', w.card_last4, w.reference, w.wappoint_id, c.name, 'wappoint sale'))
        from wappoint_transactions w left join churches c on c.id = w.church_id
       where w.payment_intent_id is null
         and coalesce(w.occurred_at, w.first_seen_at) >= ($2::date::timestamp at time zone '${ZONE}')
         and coalesce(w.occurred_at, w.first_seen_at) < (($3::date + 1)::timestamp at time zone '${ZONE}')
         and ($4::uuid is null or w.church_id = $4::uuid)
    ), found as (select * from items where true ${search})`;
}
function filterSql(filter) {
  if (filter === "approved" || filter === "declined" || filter === "waiting" || filter === "notin") return `grp = '${filter}'`;
  if (filter === "notpaid") return "grp = 'approved' and kind = 'gift' and paid_out_on is null";
  return "true";
}
export function searchWords(q) {
  return String(q || "").toLowerCase().split(/\s+/).map((w) => w.replace(/[%_\\]/g, "")).filter(Boolean).slice(0, 5);
}

async function rowsForIds(db, page, now) {
  const giftIds = page.filter((r) => r.kind === "gift").map((r) => r.id);
  const saleIds = page.filter((r) => r.kind === "sale").map((r) => r.id);
  const [gifts, sales] = await Promise.all([
    giftIds.length ? db.any(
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
        where p.id = any($1::uuid[])`, [giftIds]) : [],
    saleIds.length ? db.any(
      `select w.id, w.ckey, w.church_id, c.name as church_name, coalesce(c.is_demo, false) as is_demo, w.amount, w.occurred_at,
              w.first_seen_at, w.approved, w.status_raw, w.card_last4, w.reference, w.wappoint_id, w.paid_out_on, w.reviewed_at
         from wappoint_transactions w left join churches c on c.id = w.church_id
        where w.id = any($1::bigint[])`, [saleIds]) : [],
  ]);
  const byKey = new Map();
  gifts.forEach((g) => byKey.set(`gift:${g.id}`, giftPaymentRow(g, now)));
  sales.forEach((w) => byKey.set(`sale:${w.id}`, salePaymentRow(w)));
  return page.map((r) => byKey.get(`${r.kind}:${r.id}`)).filter(Boolean);
}

export async function listCardPayments(db, { range = "today", churchId = null, filter = "all", q = "", offset = 0, limit = 50, now = new Date() } = {}) {
  const { from, to } = rangeDays(PAYMENT_RANGES.includes(range) ? range : "today", now);
  const f = PAYMENT_FILTERS.includes(filter) ? filter : "all";
  const words = searchWords(q);
  const params = [CARD_MACHINE_CHANNEL, from, to, churchId, ...words.map((w) => `%${w}%`)];
  const lim = Math.max(1, Math.min(200, Number(limit) || 50));
  const off = Math.max(0, Math.min(100000, Number(offset) || 0));
  const base = itemsSql(words);
  const [page, counts, churches] = await Promise.all([
    db.any(`${base} select kind, id from found where ${filterSql(f)} order by at_ desc, id desc limit ${lim + 1} offset ${off}`, params),
    db.one(`${base} select (count(*))::int as "all",
              (count(*) filter (where grp = 'approved'))::int as approved, (count(*) filter (where grp = 'declined'))::int as declined,
              (count(*) filter (where grp = 'waiting'))::int as waiting, (count(*) filter (where grp = 'notin'))::int as notin,
              (count(*) filter (where grp = 'approved' and kind = 'gift' and paid_out_on is null))::int as notpaid
            from found`, params),
    // one line per church for the period (no search, no status filter), busiest first
    churchId ? Promise.resolve([]) : db.any(`${itemsSql([])} select church_id as "churchId", max(church_name) as name, bool_or(demo) as "isDemo",
              (count(*) filter (where grp = 'approved'))::int as approved, coalesce(sum(amount) filter (where grp = 'approved'), 0)::numeric as total,
              (count(*) filter (where grp = 'declined'))::int as declined, (count(*) filter (where grp = 'waiting'))::int as waiting,
              (count(*) filter (where grp = 'notin'))::int as notin
            from items group by church_id order by total desc, approved desc limit 300`, params.slice(0, 4)),
  ]);
  const more = page.length > lim;
  const rows = await rowsForIds(db, page.slice(0, lim), now);
  return {
    from, to, rows, counts, hasMore: more, offset: off, limit: lim,
    churches: churches.map((c) => ({ ...c, total: num(c.total) })),
  };
}

// every payment of the period for the CSV (same filters and search), newest first, up to 20 000 rows
export async function allCardPayments(db, { range = "today", churchId = null, filter = "all", q = "", now = new Date() } = {}) {
  const { from, to } = rangeDays(PAYMENT_RANGES.includes(range) ? range : "today", now);
  const f = PAYMENT_FILTERS.includes(filter) ? filter : "all";
  const words = searchWords(q);
  const params = [CARD_MACHINE_CHANNEL, from, to, churchId, ...words.map((w) => `%${w}%`)];
  const page = await db.any(`${itemsSql(words)} select kind, id from found where ${filterSql(f)} order by at_ desc, id desc limit 20000`, params);
  const rows = [];
  for (let k = 0; k < page.length; k += 1000) rows.push(...(await rowsForIds(db, page.slice(k, k + 1000), now)));
  return { from, to, rows };
}

const CSV_HEAD = ["Date", "Time", "Church", "Giver", "Fund", "Amount", "Card", "Status", "Usher", "Taken on", "Reference", "Paid out on"];
const csvCell = (v) => { const t = String(v == null ? "" : v); return /[",\n]/.test(t) ? `"${t.replace(/"/g, '""')}"` : t; };
export function paymentsCsv(rows) {
  const fmt = (iso, opts) => (iso ? new Intl.DateTimeFormat("en-CA", { timeZone: ZONE, ...opts }).format(new Date(iso)) : "");
  const lines = rows.map((p) => [
    fmt(p.at, { year: "numeric", month: "2-digit", day: "2-digit" }),
    fmt(p.at, { hour: "2-digit", minute: "2-digit", hour12: false }),
    p.churchName + (p.isDemo ? " (demo)" : ""), p.giver + (p.visitor ? " (visitor)" : ""), p.fund || "", Number(p.amount || 0).toFixed(2),
    p.cardLast4 ? `**${p.cardLast4}` : "", p.word, p.usher || "",
    p.route === "phone" ? "Tap on Phone" : p.route === "wappoint" ? "WAPPoint app" : p.device || "Card machine", p.reference || "", p.paidOutOn || "",
  ].map(csvCell).join(","));
  return "﻿" + [CSV_HEAD.join(","), ...lines].join("\r\n") + "\r\n";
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

// WAPPoint's payouts with their fees (founder 2026-11-23: "okay with the fees taken by them?"): one line per payment
// date and church, from the settlement WAPPoint reports. gross = the card gifts in it, fee = WAPPoint's fee with VAT,
// net = what reached the church's bank. Newest first. A table that is not there yet reads as no payouts.
export async function listCardPayouts(db, { churchId = null, limit = 50 } = {}) {
  try {
    const rows = await db.any(
      `select p.id, p.church_id as "churchId", c.name as "churchName", to_char(p.paid_on, 'YYYY-MM-DD') as "paidOn", p.reference,
              p.gross::float8 as gross, p.fee::float8 as fee, p.net::float8 as net, p.rate::float8 as rate, p.sales
         from wappoint_payouts p left join churches c on c.id = p.church_id
        where ($1::uuid is null or p.church_id = $1::uuid)
          and p.gross > 0 -- a statement day with no card gifts in it (a WAPPoint charge or adjustment) is not a payout of gifts
        order by p.paid_on desc, p.id desc limit $2`,
      [churchId, Math.min(200, Math.max(1, Number(limit) || 50))]
    );
    return rows.map((r) => ({ ...r, id: String(r.id), churchName: r.churchName || "Church" }));
  } catch (err) {
    if (err?.code === "42P01") return [];
    throw err;
  }
}

// A WAPPoint payout shaped like a Paystack payout row, so it sits in the same Payouts lists (founder 2026-11-23, on
// the owner's Payouts page: "why and churches should see the also"). Its id starts with "wp-" so Details knows it.
export const CARD_PAYOUT_ID = /^wp-(\d+)$/;
// WAPPoint's settlement email (2026-11-23): the amount "should appear in your bank account within 24-72 hours". It
// does not tell us when the bank credits it. The first one (The Great Commission, 2026-11-23) landed the same day.
// Founder 2026-12-09 ("WAPPoint payment says on its way even paid"): received on the day WAPPoint pays it.
export const CARD_PAYOUT_BANK_DAYS = 0;
export function cardPayoutStatus(paidOn, now = new Date()) {
  const today = new Intl.DateTimeFormat("en-CA", { timeZone: "Africa/Johannesburg", year: "numeric", month: "2-digit", day: "2-digit" }).format(now);
  const due = new Date(Date.parse(`${String(paidOn).slice(0, 10)}T12:00:00Z`) + CARD_PAYOUT_BANK_DAYS * 24 * 3600 * 1000).toISOString().slice(0, 10);
  return today >= due ? "SUCCESS" : "PENDING";
}
// Called as rows.map(cardPayoutRow) too, where the second argument is the row's place in the list, not a date: a number
// there read as 1 Jan 1970 and kept every WAPPoint payout "On its way" (founder 2026-12-10: "still syas its on way").
export function cardPayoutRow(p, now) {
  const status = cardPayoutStatus(p.paidOn, now instanceof Date ? now : new Date());
  return {
    id: `wp-${p.id}`, provider: "WAPPoint", churchId: p.churchId || undefined, churchName: p.churchName || undefined, campusId: null,
    status, amountZar: p.net, grossProcessedAmount: p.gross, providerFeeAmount: p.fee, platformFeeAmount: 0,
    netToChurchAmount: p.net, unallocatedFeeAmount: 0, feeBreakdownPending: false,
    settlementDate: p.paidOn, initiatedAt: p.paidOn, settledAt: status === "SUCCESS" ? p.paidOn : null,
    bankName: "Card machine · WAPPoint", bankAccountLast4: null, recipientName: null,
    paystackTransferCode: p.reference || null, transactionCount: Number(p.sales || 0), failureReason: null,
    feeRate: p.rate ?? null,
  };
}
const payoutDay = (r) => String(r.settlementDate || r.settledAt || r.initiatedAt || r.createdAt || "").slice(0, 10) || (r.settlementDate instanceof Date ? r.settlementDate.toISOString().slice(0, 10) : "");
const dayOf = (v) => (v instanceof Date ? v.toISOString() : String(v || "")).slice(0, 10);
// Paystack payouts and WAPPoint payouts in one list, newest first.
export function mergePayoutRows(rows, cardRows) {
  if (!cardRows.length) return rows;
  const key = (r) => dayOf(r.settlementDate || r.settledAt || r.initiatedAt || r.createdAt);
  void payoutDay;
  return [...rows, ...cardRows].map((r, i) => ({ r, i, k: key(r) })).sort((a, b) => (a.k < b.k ? 1 : a.k > b.k ? -1 : a.i - b.i)).map((x) => x.r);
}

// One WAPPoint payout with the gifts in it, for the church's Details window.
export async function cardPayoutDetail(db, { id, churchId }) {
  const p = await db.oneOrNone(
    `select p.id, p.ckey, p.church_id as "churchId", to_char(p.paid_on, 'YYYY-MM-DD') as "paidOn", p.reference,
            p.gross::float8 as gross, p.fee::float8 as fee, p.net::float8 as net, p.rate::float8 as rate, p.sales
       from wappoint_payouts p where p.id = $1 and p.church_id = $2`,
    [id, churchId]
  );
  if (!p) return null;
  const gifts = await db.any(
    `select w.id, coalesce(pi.created_at, w.occurred_at) as "createdAt", w.amount::float8 as amount,
            case when w.net_amount is not null then (w.amount - w.net_amount)::float8 else 0 end as "providerFee",
            coalesce(w.net_amount, w.amount)::float8 as "netToChurch",
            coalesce(nullif(pi.payer_name, ''), nullif(pi.member_name, ''), 'Anonymous') as "donorName",
            coalesce(f.name, 'Giving') as "fundName"
       from wappoint_transactions w
       left join payment_intents pi on pi.id = w.payment_intent_id
       left join funds f on f.id = pi.fund_id
      where w.ckey = $1 and w.paid_out_on = $2::date and w.approved
      order by coalesce(pi.created_at, w.occurred_at) desc`,
    [p.ckey, p.paidOn]
  );
  return { payout: cardPayoutRow(p), transactions: gifts.map((g) => ({ ...g, id: `wp-sale-${g.id}`, platformFee: 0 })) };
}

// Card gifts WAPPoint has not paid out yet (founder 2026-11-23, on the owner's Payouts figures, which counted Paystack
// only). Real churches on the WAPPoint check, the last two weeks; each gift less WAPPoint's fee at the church's last
// known rate (VAT added), so it is the same kind of figure as "net to the church". No rate yet: the gift as given.
export async function cardGiftsWaiting(db) {
  try {
    const r = await db.one(
      `select count(*)::int as count,
              coalesce(sum(p.amount * (1 - coalesce(r.rate, 0) * 1.15 / 100)), 0)::float8 as total
         from payment_intents p
         join churches c on c.id = p.church_id and not coalesce(c.is_demo, false)
         join church_card_giving_settings s on s.church_id = p.church_id and s.wappoint_ckey is not null
         left join lateral (select wp.rate from wappoint_payouts wp where wp.church_id = p.church_id and wp.rate is not null
                             order by wp.paid_on desc limit 1) r on true
        where p.channel = $1 and p.status = 'PAID' and p.created_at > now() - interval '14 days'
          and not exists (select 1 from wappoint_transactions w where w.payment_intent_id = p.id and w.paid_out_on is not null)`,
      [CARD_MACHINE_CHANNEL]
    );
    return { count: r.count, total: Math.round(r.total * 100) / 100 };
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { count: 0, total: 0 };
    throw err;
  }
}
