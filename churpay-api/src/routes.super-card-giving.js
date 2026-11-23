// Owner › Growth › Card giving (founder 2026-11-06): switch card giving on for a church with its WAPPoint merchant
// number, see each church's devices and recorded card gifts, and switch it off again. Owner only.
import express from "express";
import { CARD_MACHINE_CHANNEL, CARD_MACHINE_DEVICE_MODE, CARD_MACHINE_PROVIDER, CARD_MACHINE_SOURCE } from "./card-machine.js";
import { churchVolumes, recentMonths } from "./card-giving-volume.js";
import { applyPaymentEvent } from "./payments/apply-payment-event.js";
import { listWappointIssues, runWappointCheck, wappointCheckConfig, wappointCheckSummary } from "./wappoint-check.js";
import { PAYMENT_RANGES, allCardPayments, cardPaymentSummary, listCardPayments, listCardPayouts, paymentsCsv } from "./card-giving-payments.js";

const fail = (status, message) => Object.assign(new Error(message), { status });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export const MERCHANT_NO = /^[0-9A-Za-z-]{4,32}$/;
export const HALO_MERCHANT_ID = /^[0-9A-Za-z-]{1,40}$/;
export const WAPPOINT_CKEY = /^[0-9A-Za-z]{1,10}$/;

export function createCardGivingRouter({ db, requireSuperRole }) {
  const r = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const who = (req) => String(req.superAdmin?.email || req.user?.email || "owner").slice(0, 160);
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[super/card-giving]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete that. Please try again." : e.message });
    }
  };

  // Every card payment, like WAPPoint's own transaction list (founder 2026-11-10): the numbers at the top and each
  // gift in the chosen days, approved or not. Filters, search and the CSV are on the page.
  // Every card payment, like WAPPoint's own transaction list (founder 2026-11-10): the numbers at the top, one line per church,
  // and the payments in pages of 50 with counts, filter and search done by the database, so thousands of gifts stay quick.
  const paymentQuery = (req) => ({
    range: PAYMENT_RANGES.includes(String(req.query.range || "")) ? String(req.query.range) : "today",
    churchId: UUID.test(String(req.query.churchId || "")) ? String(req.query.churchId) : null,
    filter: String(req.query.filter || "all"),
    q: String(req.query.q || "").slice(0, 120),
  });
  r.get("/card-giving/payments", requireOwner, wrap(async (req, res) => {
    const query = paymentQuery(req);
    const offset = Math.max(0, Number(req.query.offset) || 0);
    const [list, summary] = await Promise.all([
      listCardPayments(db, { ...query, offset, limit: Number(req.query.limit) || 50 }),
      offset ? Promise.resolve(null) : cardPaymentSummary(db),
    ]);
    res.json({ ok: true, range: query.range, from: list.from, to: list.to, payments: list.rows, counts: list.counts, churches: list.churches,
      hasMore: list.hasMore, offset: list.offset, limit: list.limit, summary });
  }));
  // the whole period as a CSV, every row (up to 20 000), with the same church, filter and search
  r.get("/card-giving/payments.csv", requireOwner, wrap(async (req, res) => {
    const query = paymentQuery(req);
    const all = await allCardPayments(db, query);
    const name = all.from === all.to ? all.from : all.from + "-to-" + all.to;
    res.setHeader("Content-Type", "text/csv; charset=utf-8");
    res.setHeader("Content-Disposition", 'attachment; filename="card-payments-' + name + '.csv"');
    res.send(paymentsCsv(all.rows));
  }));

  r.get("/card-giving", requireOwner, wrap(async (_req, res) => {
    const [churches, all] = await Promise.all([
      db.any(
        `select s.church_id as id, c.name, c.join_code as "joinCode", coalesce(c.active, true) as active, coalesce(c.is_demo, false) as "isDemo", s.enabled, s.merchant_no as "merchantNo", s.halo_merchant_id as "haloMerchantId",
                s.wappoint_ckey as "wappointCkey",
                s.updated_at as "updatedAt",
                (select count(*)::int from members m where m.church_id = s.church_id and m.account_type = 'DEVICE'
                   and m.device_mode = $1) as devices,
                (select count(*)::int from payment_intents p where p.church_id = s.church_id and p.channel = $2
                   and p.status = 'PAID') as gifts,
                (select coalesce(sum(p.amount), 0)::numeric from payment_intents p where p.church_id = s.church_id
                   and p.channel = $2 and p.status = 'PAID') as total
           from church_card_giving_settings s join churches c on c.id = s.church_id order by c.name`,
        [CARD_MACHINE_DEVICE_MODE, CARD_MACHINE_CHANNEL]
      ),
      db.any(`select id, name, join_code as "joinCode", coalesce(active, true) as active from churches order by name, coalesce(active, true) desc limit 2000`),
    ]);
    // card giving per month (South African time), last 6 months: the churches' money, shown as a growth measure
    const months = recentMonths(new Date(), 6);
    const rows = await db.any(
      `select p.church_id as "churchId", to_char(p.created_at at time zone 'Africa/Johannesburg', 'YYYY-MM') as month,
              count(*)::int as gifts, coalesce(sum(p.amount), 0)::numeric as total, coalesce(c.is_demo, false) as "isDemo"
         from payment_intents p join churches c on c.id = p.church_id
        where p.channel = $1 and p.status = 'PAID'
          and p.created_at >= ($2::date::timestamp at time zone 'Africa/Johannesburg')
        group by 1, 2, 5`,
      [CARD_MACHINE_CHANNEL, `${months[months.length - 1]}-01`]
    );
    const volumes = churchVolumes(rows, months);
    const empty = churchVolumes([{ churchId: "x", month: months[0], gifts: 0, total: 0 }], months).x;
    const totals = months.map((month) => {
      const live = rows.filter((r) => r.month === month && !r.isDemo); // Demo Church never counts in totals
      return {
        month,
        gifts: live.reduce((t, r) => t + Number(r.gifts), 0),
        total: Math.round(live.reduce((t, r) => t + Number(r.total), 0) * 100) / 100,
        churches: new Set(live.map((r) => String(r.churchId))).size,
      };
    });
    // the nightly WAPPoint check: per church, and whether it is switched on (tables exist from 2026-11-09)
    const config = wappointCheckConfig();
    const byChurch = await wappointCheckSummary(db);
    res.json({
      ok: true,
      churches: churches.map((c) => ({ ...c, volume: volumes[String(c.id)] || empty, check: byChurch[String(c.id)] || null })),
      totals,
      allChurches: all,
      check: { enabled: config.enabled, hasToken: Boolean(config.token) },
      payouts: await listCardPayouts(db, { limit: 30 }),
    });
  }));

  // switch on (needs the church's WAPPoint merchant number) or off; the number stays stored when it is switched off
  r.post("/card-giving/churches/:churchId", requireOwner, wrap(async (req, res) => {
    const churchId = String(req.params.churchId || "").trim();
    if (!UUID.test(churchId)) throw fail(400, "Unknown church.");
    const church = await db.oneOrNone("select id, name from churches where id = $1", [churchId]);
    if (!church) throw fail(404, "Church not found.");
    const enabled = req.body?.enabled === true;
    const typed = String(req.body?.merchantNo ?? "").replace(/\s+/g, "");
    if (typed && !MERCHANT_NO.test(typed)) throw fail(400, "A PayCloud merchant number is 4 to 32 letters or digits.");
    // Tap on Phone: the church's Halo merchant ID (from the Halo merchant portal); "" clears it, absent keeps it
    const haloTyped = req.body?.haloMerchantId === undefined ? undefined : String(req.body.haloMerchantId ?? "").replace(/\s+/g, "");
    if (haloTyped && !HALO_MERCHANT_ID.test(haloTyped)) throw fail(400, "A Halo merchant ID is letters or digits, up to 40.");
    const current = await db.oneOrNone(
      `select merchant_no as "merchantNo", halo_merchant_id as "haloMerchantId", wappoint_ckey as "wappointCkey"
         from church_card_giving_settings where church_id = $1`,
      [churchId]
    );
    const haloMerchantId = haloTyped === undefined ? current?.haloMerchantId || null : haloTyped || null;
    // WAPPoint company key (CKEY) for the nightly check: "" clears it, absent keeps it
    const ckeyTyped = req.body?.wappointCkey === undefined ? undefined : String(req.body.wappointCkey ?? "").replace(/\s+/g, "").toUpperCase();
    if (ckeyTyped && !WAPPOINT_CKEY.test(ckeyTyped)) throw fail(400, "A WAPPoint company key (CKEY) is up to 10 letters or digits, like WH2642.");
    const wappointCkey = ckeyTyped === undefined ? current?.wappointCkey || null : ckeyTyped || null;
    if (wappointCkey) {
      const same = await db.oneOrNone(
        `select c.name from church_card_giving_settings s join churches c on c.id = s.church_id
          where s.wappoint_ckey = $1 and s.church_id <> $2 limit 1`,
        [wappointCkey, churchId]
      );
      if (same) throw fail(409, `That WAPPoint company key is already set for ${same.name}.`);
    }
    const merchantNo = typed || current?.merchantNo || null;
    if (enabled && !merchantNo) throw fail(400, "Type the church's PayCloud merchant number (from WAPPoint) first. Card gifts are only recorded from that account.");
    if (merchantNo) {
      const other = await db.oneOrNone(
        `select s.church_id as id, c.name, c.join_code as "joinCode", s.enabled from church_card_giving_settings s join churches c on c.id = s.church_id
          where s.merchant_no = $1 and s.church_id <> $2 limit 1`,
        [merchantNo, churchId]
      );
      // a number set on the wrong church record (2026-11-20: two records share the name "The Great Commission Church of
      // Christ") can move once that record is switched off; while it is on, it stays refused
      if (other && (other.enabled || !enabled)) throw fail(409, `That PayCloud merchant number is already set for ${other.name}${other.joinCode ? ` (${other.joinCode})` : ""}.${other.enabled ? " Switch that one off first." : ""}`);
      if (other) await db.none("update church_card_giving_settings set merchant_no = null, updated_by = $2, updated_at = now() where church_id = $1 and enabled = false", [other.id, who(req)]);
    }
    await db.none(
      `insert into church_card_giving_settings (church_id, enabled, merchant_no, halo_merchant_id, wappoint_ckey, updated_by, updated_at)
       values ($1, $2, $3, $5, $6, $4, now())
       on conflict (church_id) do update set enabled = excluded.enabled, merchant_no = excluded.merchant_no,
         halo_merchant_id = excluded.halo_merchant_id, wappoint_ckey = excluded.wappoint_ckey, updated_by = excluded.updated_by, updated_at = now()`,
      [churchId, enabled, merchantNo, who(req), haloMerchantId, wappointCkey]
    );
    res.json({ ok: true, church: church.name, enabled, merchantNo, haloMerchantId, wappointCkey });
  }));

  // ---- Nightly WAPPoint check (2026-11-09) ----------------------------------------------------------------------
  // what needs the owner (also on Admin › Alerts)
  r.get("/card-giving/check-issues", requireOwner, wrap(async (_req, res) => {
    res.json({ ok: true, issues: await listWappointIssues(db) });
  }));

  // run the check now instead of waiting for the night
  r.post("/card-giving/check/run", requireOwner, wrap(async (_req, res) => {
    const out = await runWappointCheck({ db });
    if (!out.ran) throw fail(409, out.reason === "no token" ? "The WAPPoint token is not on the servers yet." : "The WAPPoint check is switched off on the servers.");
    res.json({ ok: true, ...out });
  }));

  // WAPPoint approved the sale but the gift is still waiting: the owner records it after looking. Same church, same
  // amount, and the gift must be a card gift that is not paid yet.
  r.post("/card-giving/check-issues/:id/record", requireOwner, wrap(async (req, res) => {
    const id = String(req.params.id || "");
    if (!/^\d{1,18}$/.test(id)) throw fail(400, "Unknown WAPPoint sale.");
    const row = await db.oneOrNone(
      `select w.id, w.ckey, w.wappoint_id as "wappointId", w.amount::float8 as amount, w.approved, w.church_id as "wChurch", w.raw,
              pi.id as "giftId", pi.church_id as "giftChurch", pi.status, pi.channel, pi.m_payment_id as "reference",
              coalesce(pi.amount_gross, pi.amount)::float8 as "giftAmount"
         from wappoint_transactions w join payment_intents pi on pi.id = w.payment_intent_id where w.id = $1`,
      [id]
    );
    if (!row) throw fail(404, "That WAPPoint sale has no Churpay gift to record.");
    if (!row.approved) throw fail(409, "WAPPoint did not approve that sale.");
    if (row.channel !== "card_machine" || String(row.wChurch) !== String(row.giftChurch)) throw fail(409, "That sale and gift are not the same church's card gift.");
    if (row.status === "PAID") throw fail(409, "That gift is already recorded.");
    if (Math.round(row.amount * 100) !== Math.round(row.giftAmount * 100)) throw fail(409, "WAPPoint's amount and the gift's amount differ.");
    await applyPaymentEvent({
      provider: CARD_MACHINE_PROVIDER,
      intentId: row.giftId,
      providerIntentRef: row.reference,
      providerRef: row.wappointId,
      providerEventId: `wappoint-check:${row.ckey}:${row.wappointId}:PAID`,
      status: "PAID",
      amount: row.giftAmount,
      churchId: row.giftChurch,
      source: CARD_MACHINE_SOURCE,
      payload: { amount_gross: row.giftAmount, wappoint: row.raw },
      metadata: { wappointCheck: { recordedBy: who(req), wappointId: row.wappointId } },
    });
    await db.none(`update wappoint_transactions set reviewed_at = now(), reviewed_by = $2, review_note = 'recorded' where id = $1`, [id, who(req)]);
    res.json({ ok: true });
  }));

  // looked at and set aside, with a note: a WAPPoint sale (kind sale) or a recorded gift WAPPoint has no sale for (kind gift)
  r.post("/card-giving/check-issues/:kind/:id/dismiss", requireOwner, wrap(async (req, res) => {
    const kind = String(req.params.kind || "");
    const id = String(req.params.id || "");
    const note = String(req.body?.note || "").trim().slice(0, 300) || null;
    if (kind === "sale" && /^\d{1,18}$/.test(id)) {
      await db.none(`update wappoint_transactions set reviewed_at = now(), reviewed_by = $2, review_note = $3 where id = $1`, [id, who(req), note]);
    } else if (kind === "gift" && UUID.test(id)) {
      await db.none(
        `update payment_intents set wappoint_check_reviewed_at = now(),
           metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('wappointCheckNote', $3::text, 'wappointCheckBy', $2::text)
         where id = $1 and channel = 'card_machine'`,
        [id, who(req), note || ""]
      );
    } else throw fail(400, "Unknown item.");
    res.json({ ok: true });
  }));

  return r;
}
