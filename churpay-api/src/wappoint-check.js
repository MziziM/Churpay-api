// Nightly WAPPoint check (founder 2026-11-09 "Build it now"). A second check on card gifts, next to PayCloud's signed
// notices: each night our server reads every card-giving church's transactions and payouts from WAPPoint's reporting
// API, keeps a copy (wappoint_transactions), and ticks off the matching card gifts.
//
//   Confirmed            WAPPoint has the sale and Churpay recorded the gift.
//   Approved, not recorded  WAPPoint approved the sale but the gift is still waiting in Churpay (a lost notice). The owner
//                        presses "Record it" after looking; it is never recorded on its own.
//   Not taken in Churpay WAPPoint has an approved sale that no Churpay gift matches (taken in WAPPoint's own app).
//   Not at WAPPoint      A recorded card gift WAPPoint still has no sale for a full business day after it should have
//                        loaded it. Never removed on its own: it may already be on an 18A certificate.
// Payouts: WAPPoint's paid-out batches mark each gift "paid to the church" with the date.
//
// API (portal.wappoint.co.za › API Documentation, read 2026-11-09): Bearer token, scoped to the companies (CKEYs) it was
// given. GET /transactions/sync?ckey&updated_since&cursor&limit (has_more, next_cursor, watermark; rows keyed by
// Transaction_ID / Unique_ID), GET /paid-transactions/details?ckey&date. The docs do not list the row fields, so
// readWappointRow() and readPaidIds() accept the likely names.
// First real rows, 2026-11-21 (The Great Commission, WH2654): Transaction_ID, Amount (a number), Transaction_Date
// "2026-11-20 11:32:54." (South African, with a full stop at the end), BankResponse "Approved", Settled "Yes",
// CardNum "541340******8603", Paid "" until paid out. There is no field carrying our own order number, so a sale is
// matched to its gift by amount and time (the sale is stamped 5 to 15 seconds after the gift is made).
// paid-transactions/details answers { success, payment_date, payment_reference, transactions: [], statements: [] }.
//
// First real payout, 2026-11-23 (The Great Commission): paid-transactions/details lists the sales WITHOUT their
// Transaction_ID ({ Transaction_Date, UserReference, BankReference, Unique_ID, Amount }), so a paid sale is found by
// Unique_ID + BankReference in the copy we keep. Its "statements" are the settlement report line by line:
// { StatementDate, Reference, Description, StatementAmount "- R 1,280.00", Balance, TXRate "2.95%", Type } with Type
// "Transaction" (a sale), "TX Fee" (WAPPoint's fee, VAT included) and "Payment" (what reached the church's bank).
// After the payout the sale's own row changes too: Paid "2026-11-23", TXRate 2.95, PaidAmount 1236.576 (the sale less
// its fee and VAT), StatementRef. Each run reads the last two weeks again so those changes reach the rows we hold.
//
// WAPPoint's own timing (their answer, 2026-11-23): a sale is on PayCloud at once, and on WAPPoint's portal and this
// API "the following business day, around 11am", after they import the bank's files. So the check also runs at 12:30
// (Sunday's gifts are matched on Monday, not Tuesday), and "Not at WAPPoint" counts business days: a Friday evening
// gift is only loaded on Monday at 11:00, and two calendar days would have flagged it wrongly that morning.
//
// Off until the servers have WAPPOINT_CHECK_ENABLED=1 and WAPPOINT_API_TOKEN (a read-only token: Transactions and Paid
// Transactions). WAPPOINT_API_BASE is for tests only.

import { holidayName } from "./team-hours.js";

export const WAPPOINT_API_BASE = "https://portal.wappoint.co.za/external/v1";
export const MATCH_WINDOW_MS = 10 * 60 * 1000; // a WAPPoint sale and a Churpay gift within ten minutes of each other
export const WAPPOINT_LOAD_HOUR_SAST = 11; // WAPPoint loads a day's sales the following business day at about 11:00
const SAST_OFFSET_HOURS = 2;
const saDay = (at) => new Intl.DateTimeFormat("en-CA", { timeZone: "Africa/Johannesburg", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(at));
const dayAfter = (day) => new Date(Date.parse(`${day}T12:00:00Z`) + 24 * 3600 * 1000).toISOString().slice(0, 10);
export function isBusinessDay(day) {
  const dow = new Date(`${day}T12:00:00Z`).getUTCDay();
  return dow !== 0 && dow !== 6 && !holidayName(day);
}
const nextBusinessDay = (day) => { let d = dayAfter(day); while (!isBusinessDay(d)) d = dayAfter(d); return d; };
const loadTimeOn = (day) => new Date(Date.parse(`${day}T00:00:00Z`) + (WAPPOINT_LOAD_HOUR_SAST - SAST_OFFSET_HOURS) * 3600 * 1000);
// When WAPPoint should have a gift's sale: 11:00 on the business day after the gift.
export function wappointLoadsBy(giftAt) { return loadTimeOn(nextBusinessDay(saDay(giftAt))); }
// When a gift with no sale becomes "Not at WAPPoint": one more business day on, so the midday and the night check
// have both had their turn first.
export function wappointMissingFrom(giftAt) { return loadTimeOn(nextBusinessDay(nextBusinessDay(saDay(giftAt)))); }
export const PAYOUT_DAYS = 7; // payout dates read each night (WAPPoint pays by date)
const MAX_PAGES = 50;

export function wappointCheckConfig(env = process.env) {
  const token = String(env.WAPPOINT_API_TOKEN || "").trim();
  const enabled = /^(1|true|yes|on)$/i.test(String(env.WAPPOINT_CHECK_ENABLED || "").trim());
  const base = String(env.WAPPOINT_API_BASE || WAPPOINT_API_BASE).replace(/\/+$/, "");
  return { token, enabled, base, ready: enabled && token.length > 0 };
}

const pickKey = (obj, names) => {
  if (!obj || typeof obj !== "object") return undefined;
  const lower = new Map(Object.keys(obj).map((k) => [k.toLowerCase().replace(/[^a-z0-9]/g, ""), k]));
  for (const n of names) {
    const k = lower.get(n.toLowerCase().replace(/[^a-z0-9]/g, ""));
    if (k !== undefined && obj[k] !== null && obj[k] !== "") return obj[k];
  }
  return undefined;
};

export function readAmount(value) {
  if (value === undefined || value === null || value === "") return null;
  const n = Number(String(value).replace(/[R\s]/g, "").replace(/,(\d{2})$/, ".$1").replace(/,/g, ""));
  return Number.isFinite(n) ? Math.round(n * 100) / 100 : null;
}

function readTime(row) {
  const whole = pickKey(row, ["Transaction_DateTime", "TransactionDateTime", "date_time", "datetime", "created_at", "createdAt", "timestamp"]);
  const day = pickKey(row, ["Transaction_Date", "TransactionDate", "Trans_Date", "Date", "date"]);
  const time = pickKey(row, ["Transaction_Time", "TransactionTime", "Trans_Time", "Time", "time"]);
  const written = whole ? String(whole) : day ? `${day}${time && !/[T ]\d/.test(String(day)) ? ` ${time}` : ""}` : "";
  const text = written.trim().replace(/\.$/, ""); // WAPPoint ends its times with a full stop
  if (!text) return null;
  // WAPPoint's times are South African; a time with no zone is read as +02:00
  const iso = /[zZ]|[+-]\d{2}:?\d{2}$/.test(text) ? text : `${text.replace(" ", "T")}+02:00`;
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? null : d;
}

// One WAPPoint transaction row, whatever the field names turn out to be.
export function readWappointRow(row) {
  const id = pickKey(row, ["Transaction_ID", "TransactionID", "transaction_id", "Unique_ID", "UniqueID", "unique_id", "id"]);
  const statusRaw = pickKey(row, ["BankResponse", "Bank_Response", "Status", "Transaction_Status", "Result", "Response", "Response_Description", "status"]);
  const code = pickKey(row, ["Response_Code", "ResponseCode", "Result_Code", "response_code", "code"]);
  const approvedFlag = pickKey(row, ["Approved", "is_approved", "approved", "Successful", "success"]);
  const type = String(pickKey(row, ["Transaction_Type", "TransactionType", "Type", "trans_type", "type"]) || "");
  const status = String(statusRaw ?? "").trim();
  let approved;
  if (approvedFlag !== undefined) approved = approvedFlag === true || /^(1|true|yes|y)$/i.test(String(approvedFlag));
  else if (code !== undefined) approved = /^0{1,2}$/.test(String(code).trim());
  else approved = /approv|success|authori[sz]ed|complete|settled|paid/i.test(status) && !/declin|fail|revers|void|cancel/i.test(status);
  // refunds and reversals are never gifts
  if (/refund|revers|void|credit/i.test(type)) approved = false;
  const pan = String(pickKey(row, ["Card_Last4", "card_last4", "Last4", "CardNum", "Card_Number", "CardNumber", "Masked_PAN", "PAN", "card"]) || "");
  const last4 = (pan.match(/(\d{4})\D*$/) || [])[1] || null;
  return {
    wappointId: id === undefined ? null : String(id).trim(),
    amount: readAmount(pickKey(row, ["Amount", "Transaction_Amount", "TransactionAmount", "Gross_Amount", "Gross", "Value", "amount"])),
    occurredAt: readTime(row),
    approved: Boolean(approved),
    statusRaw: [status, code].filter((x) => x !== undefined && x !== "").join(" ").slice(0, 120) || null,
    cardLast4: last4,
    reference: (() => {
      const r = pickKey(row, ["Merchant_Reference", "MerchantReference", "merchant_order_no", "Order_No", "OrderNumber", "Reference", "reference"]);
      return r === undefined ? null : String(r).trim().slice(0, 120);
    })(),
    ...readPaidFields(row),
  };
}

// What a sale's row says once WAPPoint has paid it out: the day, the rate charged and what reached the church for it.
// Before the payout Paid is "" and PaidAmount is only the sale's amount again, so nothing is read then.
function readPaidFields(row) {
  const paid = String(row?.Paid ?? "").trim();
  const paidOn = /^\d{4}-\d{2}-\d{2}/.test(paid) ? paid.slice(0, 10) : null;
  if (!paidOn) return { paidOn: null, txRate: null, netAmount: null };
  const rate = Number.parseFloat(String(row?.TXRate ?? row?.TXRateFormatted ?? ""));
  return { paidOn, txRate: Number.isFinite(rate) && rate > 0 ? rate : null, netAmount: readAmount(row?.PaidAmount) };
}

function rowsOf(body) {
  if (Array.isArray(body)) return body;
  for (const k of ["data", "transactions", "rows", "items", "results"]) {
    const v = body?.[k];
    if (Array.isArray(v)) return v;
    if (v && typeof v === "object") {
      const inner = rowsOf(v);
      if (inner.length) return inner;
    }
  }
  return [];
}

// The transaction ids in a paid-out batch (paid-transactions/details), whatever the shape.
export function readPaidIds(body) {
  const rows = rowsOf(body?.transactions ? { transactions: body.transactions } : body?.data?.transactions ? { transactions: body.data.transactions } : body);
  return rows.map((r) => readWappointRow(r).wappointId).filter(Boolean);
}

// One day's payout (paid-transactions/details): the sales in it and the settlement figures.
//   gross  the sales paid out          fee  WAPPoint's fee, VAT included          net  what reached the church's bank
export function readPaidBatch(body) {
  const b = body?.data && !Array.isArray(body.data) && typeof body.data === "object" ? body.data : body || {};
  const tx = Array.isArray(b.transactions) ? b.transactions : [];
  const lines = Array.isArray(b.statements) ? b.statements : [];
  const text = (v) => (v === undefined || v === null ? "" : String(v).trim());
  const sales = tx.map((r) => ({
    wappointId: text(r?.Transaction_ID ?? r?.TransactionID ?? r?.transaction_id) || null,
    uniqueId: text(r?.Unique_ID), bankReference: text(r?.BankReference), amount: readAmount(r?.Amount),
  }));
  let gross = 0, fee = 0, net = 0, rate = null;
  for (const l of lines) {
    const type = text(l?.Type).toLowerCase();
    const amount = Math.abs(readAmount(l?.StatementAmount) ?? 0);
    if (type === "transaction") {
      gross += amount;
      const r = Number.parseFloat(text(l?.TXRate));
      if (rate === null && Number.isFinite(r) && r > 0) rate = r;
    } else if (type === "payment") net += amount;
    else if (type.includes("fee")) fee += amount;
  }
  if (!lines.length) gross = sales.reduce((a, x) => a + (x.amount || 0), 0);
  const cents = (n) => Math.round(n * 100) / 100;
  return { reference: text(b.payment_reference) || null, sales, lines, gross: cents(gross), fee: cents(fee), net: cents(net), rate, settled: lines.length > 0 };
}

async function call(config, path, query, fetchImpl) {
  const url = new URL(config.base + path);
  for (const [k, v] of Object.entries(query)) if (v !== undefined && v !== null && v !== "") url.searchParams.set(k, String(v));
  const res = await fetchImpl(url, { headers: { Accept: "application/json", Authorization: `Bearer ${config.token}` } });
  const text = await res.text();
  let body = null;
  try { body = text ? JSON.parse(text) : null; } catch (_e) { body = null; }
  if (!res.ok) throw Object.assign(new Error(`WAPPoint ${path} ${res.status}${body?.message ? `: ${body.message}` : ""}`), { status: res.status });
  return body;
}

// New transactions for one company since the checkpoint, every page.
export async function syncTransactions({ config, ckey, updatedSince, fetchImpl = fetch }) {
  const rows = [];
  let cursor = null;
  let watermark = null;
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const body = await call(config, "/transactions/sync", { ckey, updated_since: updatedSince, cursor, limit: 500 }, fetchImpl);
    rows.push(...rowsOf(body));
    const meta = body?.meta && typeof body.meta === "object" ? { ...body, ...body.meta } : body || {};
    watermark = meta.watermark || meta.next_watermark || watermark;
    if (!meta.has_more || !meta.next_cursor) break;
    cursor = meta.next_cursor;
  }
  return { rows, watermark };
}

export async function paidOutOn({ config, ckey, date, fetchImpl = fetch }) {
  return readPaidIds(await call(config, "/paid-transactions/details", { ckey, date }, fetchImpl));
}
export async function paidBatchOn({ config, ckey, date, fetchImpl = fetch }) {
  return readPaidBatch(await call(config, "/paid-transactions/details", { ckey, date }, fetchImpl));
}

// The checkpoint moved back two weeks: WAPPoint changes a sale's row when it pays it out (days after the sale), and
// only a second read brings that change in. A checkpoint that is not a date is used as it is.
export const REREAD_DAYS = 14;
export function rereadFrom(watermark) {
  const at = Date.parse(String(watermark || "").trim().replace(" ", "T").replace(/(\.\d+)?$/, "$1Z"));
  return Number.isFinite(at) ? new Date(at - REREAD_DAYS * 24 * 3600 * 1000).toISOString() : watermark;
}

// Which Churpay card gift a WAPPoint sale is. Our own order number first, then WAPPoint's transaction number, then the
// same amount within ten minutes (and the same last four digits when both sides have them), nearest first.
export function matchSale(sale, gifts, taken = new Set()) {
  const free = gifts.filter((g) => !taken.has(String(g.id)));
  if (sale.reference) {
    const g = free.find((x) => x.reference && x.reference === sale.reference);
    if (g) return { gift: g, by: "reference" };
  }
  if (sale.wappointId) {
    const g = free.find((x) => x.providerRef && x.providerRef === sale.wappointId);
    if (g) return { gift: g, by: "transaction" };
  }
  if (sale.amount === null || !sale.occurredAt) return null;
  const at = sale.occurredAt.getTime();
  const near = free
    .filter((x) => Number(x.amount) === sale.amount && Math.abs(new Date(x.createdAt).getTime() - at) <= MATCH_WINDOW_MS)
    .filter((x) => !(sale.cardLast4 && x.cardLast4 && sale.cardLast4 !== x.cardLast4))
    .sort((a, b) => Math.abs(new Date(a.createdAt).getTime() - at) - Math.abs(new Date(b.createdAt).getTime() - at));
  return near.length ? { gift: near[0], by: "amount-time" } : null;
}

function sastDate(d) {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Africa/Johannesburg", year: "numeric", month: "2-digit", day: "2-digit" }).format(d);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// The card gifts (PayCloud route, not Halo Tap on Phone) a church's WAPPoint sales could be.
async function giftsNear(db, churchId, from, to) {
  return db.any(
    `select pi.id, pi.m_payment_id as reference, pi.provider_payment_id as "providerRef", pi.status,
            coalesce(pi.amount_gross, pi.amount)::numeric(12,2)::float8 as amount, pi.created_at as "createdAt",
            pi.metadata->'notice'->>'cardLast4' as "cardLast4"
       from payment_intents pi
      where pi.church_id = $1 and pi.channel = 'card_machine'
        and pi.created_at between $2 and $3
        and not exists (select 1 from wappoint_transactions w where w.payment_intent_id = pi.id)`,
    [churchId, from, to]
  );
}

// One night's run. Returns what it did, per company.
/** A waiting card gift WAPPoint paid out is confirmed only when the paid-out sale is for the gift's exact amount. */
export function paidOutGiftConfirms(g) {
  const cents = (v) => (v === null || v === undefined || !Number.isFinite(Number(v)) ? null : Math.round(Number(v) * 100));
  return cents(g?.amount) !== null && cents(g.amount) > 0 && cents(g.amount) === cents(g.expected);
}
// Records the gift the way WAPPoint's signed notice does (receipt, giving lists, ledger); a notice arriving later finds
// the gift already paid.
async function recordPaidOutGift(g) {
  const { applyPaymentEvent } = await import("./payments/apply-payment-event.js");
  const { CARD_MACHINE_PROVIDER, CARD_MACHINE_SOURCE } = await import("./card-machine.js");
  await applyPaymentEvent({
    provider: CARD_MACHINE_PROVIDER, intentId: g.id, providerIntentRef: g.reference, providerRef: g.wappointId || g.reference,
    providerEventId: `paycloud:${g.wappointId || g.reference}:PAID`, status: "PAID", amount: g.expected, churchId: g.churchId,
    source: CARD_MACHINE_SOURCE, payload: { amount_gross: g.expected }, metadata: { notice: { statusRaw: "PAID_OUT_BY_WAPPOINT" } },
  });
}

export async function runWappointCheck({ db, env = process.env, fetchImpl = fetch, now = new Date(), pauseMs = 1100, confirmGift = recordPaidOutGift } = {}) {
  const config = wappointCheckConfig(env);
  if (!config.ready) return { ran: false, reason: config.enabled ? "no token" : "switched off" };
  const companies = await db.any(
    `select church_id as "churchId", wappoint_ckey as ckey from church_card_giving_settings
      where wappoint_ckey is not null and enabled = true order by church_id`
  );
  const out = [];
  for (const { churchId, ckey } of companies) {
    const result = { ckey, saved: 0, matched: 0, paidOut: 0, error: null };
    try {
      const state = await db.one(
        `insert into wappoint_sync_state (ckey) values ($1) on conflict (ckey) do update set ckey = excluded.ckey
         returning watermark, started_at as "startedAt"`,
        [ckey]
      );
      // first run: from a week before the check started for this company
      const since = state.watermark ? rereadFrom(state.watermark) : new Date(new Date(state.startedAt).getTime() - 7 * 24 * 3600 * 1000).toISOString();
      const { rows, watermark } = await syncTransactions({ config, ckey, updatedSince: since, fetchImpl });
      for (const raw of rows) {
        const s = readWappointRow(raw);
        if (!s.wappointId) continue;
        await db.none(
          `insert into wappoint_transactions (ckey, church_id, wappoint_id, amount, occurred_at, approved, status_raw, card_last4, reference, raw,
                                              paid_out_on, tx_rate, net_amount)
           values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::date,$12,$13)
           on conflict (ckey, wappoint_id) do update set amount = excluded.amount, occurred_at = excluded.occurred_at,
             approved = excluded.approved, status_raw = excluded.status_raw, card_last4 = coalesce(excluded.card_last4, wappoint_transactions.card_last4),
             reference = coalesce(excluded.reference, wappoint_transactions.reference), raw = excluded.raw,
             paid_out_on = coalesce(wappoint_transactions.paid_out_on, excluded.paid_out_on),
             tx_rate = coalesce(excluded.tx_rate, wappoint_transactions.tx_rate),
             net_amount = coalesce(excluded.net_amount, wappoint_transactions.net_amount), updated_at = now()`,
          [ckey, churchId, s.wappointId, s.amount, s.occurredAt, s.approved, s.statusRaw, s.cardLast4, s.reference, JSON.stringify(raw),
            s.paidOn, s.txRate, s.netAmount]
        );
        result.saved += 1;
      }
      // Sales saved before the reading above knew a field (no time, or no status) are read again from the copy
      // WAPPoint sent, so a correction here reaches the rows already kept. Matched sales are left alone.
      const unread = await db.any(
        `select id, raw from wappoint_transactions
          where ckey = $1 and payment_intent_id is null and (occurred_at is null or status_raw is null)`,
        [ckey]
      );
      for (const u of unread) {
        const s = readWappointRow(u.raw || {});
        await db.none(
          `update wappoint_transactions set amount = coalesce($2, amount), occurred_at = coalesce($3, occurred_at), approved = $4,
             status_raw = coalesce($5, status_raw), card_last4 = coalesce($6, card_last4), reference = coalesce($7, reference), updated_at = now()
            where id = $1`,
          [u.id, s.amount, s.occurredAt, s.approved, s.statusRaw, s.cardLast4, s.reference]
        );
      }
      // match every approved sale of the last 30 days that has no gift yet
      const open = await db.any(
        `select id, wappoint_id as "wappointId", amount::float8 as amount, occurred_at as "occurredAt", card_last4 as "cardLast4", reference
           from wappoint_transactions where ckey = $1 and approved and payment_intent_id is null
            and occurred_at > $2 order by occurred_at`,
        [ckey, new Date(now.getTime() - 30 * 24 * 3600 * 1000)]
      );
      if (open.length) {
        const from = new Date(Math.min(...open.map((o) => new Date(o.occurredAt).getTime())) - MATCH_WINDOW_MS);
        const to = new Date(Math.max(...open.map((o) => new Date(o.occurredAt).getTime())) + MATCH_WINDOW_MS);
        const gifts = await giftsNear(db, churchId, from, to);
        const taken = new Set();
        for (const o of open) {
          const m = matchSale({ ...o, occurredAt: new Date(o.occurredAt) }, gifts, taken);
          if (!m) continue;
          taken.add(String(m.gift.id));
          await db.none(
            `update wappoint_transactions set payment_intent_id = $2, matched_by = $3, matched_at = now(), updated_at = now() where id = $1`,
            [o.id, m.gift.id, m.by]
          );
          result.matched += 1;
        }
      }
      // payouts: the last week's payment dates
      for (let i = 0; i < PAYOUT_DAYS; i += 1) {
        const date = sastDate(new Date(now.getTime() - i * 24 * 3600 * 1000));
        const batch = await paidBatchOn({ config, ckey, date, fetchImpl });
        if (batch.sales.length) {
          // by WAPPoint's transaction number when the list has it; otherwise by Unique_ID + BankReference
          const r = await db.result(
            `update wappoint_transactions w set paid_out_on = $3::date, updated_at = now()
              where w.ckey = $1 and w.paid_out_on is null
                and (w.wappoint_id = any($2::text[])
                  or exists (select 1 from unnest($4::text[], $5::text[]) as p(unique_id, bank_ref)
                              where p.unique_id <> '' and p.bank_ref <> ''
                                and p.unique_id = w.raw->>'Unique_ID' and p.bank_ref = w.raw->>'BankReference'))`,
            [ckey, batch.sales.map((x) => x.wappointId).filter(Boolean), date, batch.sales.map((x) => x.uniqueId), batch.sales.map((x) => x.bankReference)]
          );
          result.paidOut += r.rowCount;
        }
        if (batch.settled) {
          // the payout itself: what the sales came to, WAPPoint's fee and what reached the church's bank
          await db.none(
            `insert into wappoint_payouts (ckey, church_id, paid_on, reference, gross, fee, net, rate, sales, lines)
             values ($1,$2,$3::date,$4,$5,$6,$7,$8,$9,$10)
             on conflict (ckey, paid_on) do update set church_id = excluded.church_id, reference = excluded.reference, gross = excluded.gross,
               fee = excluded.fee, net = excluded.net, rate = excluded.rate, sales = excluded.sales, lines = excluded.lines, updated_at = now()`,
            [ckey, churchId, date, batch.reference, batch.gross, batch.fee, batch.net, batch.rate, batch.sales.length, JSON.stringify(batch.lines)]
          );
          result.payouts = (result.payouts || 0) + 1;
        }
        if (pauseMs) await sleep(pauseMs); // 60 calls a minute per token
      }
      // A gift the machine approved but whose signed notice never reached Churpay stayed "On its way" for good, even
      // after WAPPoint paid it into the church's bank (founder 2026-12-09). WAPPoint's own list saying the sale was
      // approved AND paid out, for the gift's exact amount, is proof enough: the gift is recorded as given.
      const unconfirmed = await db.any(
        `select w.wappoint_id as "wappointId", w.amount::float8 as amount, pi.id, pi.church_id as "churchId", pi.m_payment_id as reference,
                coalesce(pi.amount_gross, pi.amount)::numeric(12,2)::float8 as expected
           from wappoint_transactions w join payment_intents pi on pi.id = w.payment_intent_id
          where w.ckey = $1 and w.approved and w.paid_out_on is not null and pi.status = 'PENDING' and pi.channel = 'card_machine'`,
        [ckey]
      );
      for (const g of unconfirmed) {
        if (paidOutGiftConfirms(g)) { await confirmGift(g); result.confirmed = (result.confirmed || 0) + 1; }
      }
      await db.none(
        `update wappoint_sync_state set watermark = coalesce($2, watermark), last_run_at = now(), last_count = $3, last_error = null where ckey = $1`,
        [ckey, watermark ? String(watermark) : null, result.saved]
      );
    } catch (err) {
      result.error = String(err?.message || err).slice(0, 300);
      await db.none(
        `insert into wappoint_sync_state (ckey, last_run_at, last_error) values ($1, now(), $2)
         on conflict (ckey) do update set last_run_at = now(), last_error = excluded.last_error`,
        [ckey, result.error]
      ).catch(() => {});
    }
    out.push(result);
  }
  return { ran: true, companies: out };
}

// What needs the owner: sales approved at WAPPoint that Churpay did not record, and recorded gifts WAPPoint has no sale for.
export async function listWappointIssues(db, { now = new Date() } = {}) {
  const sales = await db.any(
    `select w.id, w.church_id as "churchId", c.name as "churchName", w.amount::float8 as amount, w.occurred_at as "at",
            w.wappoint_id as "wappointId", w.card_last4 as "cardLast4", pi.status as "giftStatus", pi.id as "giftId"
       from wappoint_transactions w
       left join churches c on c.id = w.church_id
       left join payment_intents pi on pi.id = w.payment_intent_id
      where w.approved and w.reviewed_at is null
        and (w.payment_intent_id is null or pi.status <> 'PAID')
        and w.occurred_at < $1
      order by w.occurred_at desc limit 200`,
    [new Date(now.getTime() - 2 * 3600 * 1000)] // give PayCloud's notice two hours first
  );
  const missing = await db.any(
    `select pi.id, pi.church_id as "churchId", c.name as "churchName", coalesce(pi.amount_gross, pi.amount)::float8 as amount,
            pi.created_at as "at", pi.m_payment_id as reference
       from payment_intents pi
       join church_card_giving_settings s on s.church_id = pi.church_id and s.wappoint_ckey is not null
       join wappoint_sync_state st on st.ckey = s.wappoint_ckey and st.last_run_at is not null
       join churches c on c.id = pi.church_id
      where pi.channel = 'card_machine' and pi.status = 'PAID'
        and coalesce(pi.metadata->>'route', '') <> 'halo'
        and pi.created_at >= st.started_at and pi.created_at < $1
        and pi.wappoint_check_reviewed_at is null
        and not exists (select 1 from wappoint_transactions w where w.payment_intent_id = pi.id)
      order by pi.created_at desc limit 200`,
    [new Date(now.getTime() - 24 * 3600 * 1000)] // never sooner than a day; the business-day rule is applied below
  );
  const overdue = missing.filter((g) => now.getTime() >= wappointMissingFrom(g.at).getTime());
  return [
    ...sales.map((s) => ({
      kind: s.giftId ? "approved-not-recorded" : "not-in-churpay",
      id: String(s.id), churchId: s.churchId, churchName: s.churchName || "Church", amount: s.amount, at: s.at,
      detail: s.giftId
        ? `WAPPoint approved this sale, but the gift is still ${String(s.giftStatus || "waiting").toLowerCase()} in Churpay`
        : "An approved WAPPoint sale no Churpay card gift matches (taken outside the Churpay app?)",
      cardLast4: s.cardLast4, wappointId: s.wappointId,
    })),
    ...overdue.map((g) => ({
      kind: "not-at-wappoint", id: String(g.id), churchId: g.churchId, churchName: g.churchName, amount: g.amount, at: g.at,
      detail: "A recorded card gift WAPPoint still has no sale for, a business day after it loads its sales", reference: g.reference,
    })),
  ];
}

// Per church, for the owner's Card giving page.
export async function wappointCheckSummary(db) {
  const rows = await db.any(
    `select s.church_id as "churchId", s.wappoint_ckey as ckey, st.last_run_at as "lastRunAt", st.last_error as "lastError",
            (select count(*)::int from wappoint_transactions w join payment_intents pi on pi.id = w.payment_intent_id
              where w.ckey = s.wappoint_ckey and pi.status = 'PAID') as confirmed,
            (select count(*)::int from wappoint_transactions w where w.ckey = s.wappoint_ckey and w.paid_out_on is not null
              and w.payment_intent_id is not null) as "paidOut"
       from church_card_giving_settings s left join wappoint_sync_state st on st.ckey = s.wappoint_ckey
      where s.wappoint_ckey is not null`
  );
  return Object.fromEntries(rows.map((r) => [String(r.churchId), r]));
}
