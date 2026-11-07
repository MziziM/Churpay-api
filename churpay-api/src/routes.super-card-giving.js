// Owner › Growth › Card giving (founder 2026-11-06): switch card giving on for a church with its WAPPoint merchant
// number, see each church's devices and recorded card gifts, and switch it off again. Owner only.
import express from "express";
import { CARD_MACHINE_CHANNEL, CARD_MACHINE_DEVICE_MODE } from "./card-machine.js";
import { churchVolumes, recentMonths } from "./card-giving-volume.js";

const fail = (status, message) => Object.assign(new Error(message), { status });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export const MERCHANT_NO = /^[0-9A-Za-z-]{4,32}$/;
export const HALO_MERCHANT_ID = /^[0-9A-Za-z-]{1,40}$/;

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

  r.get("/card-giving", requireOwner, wrap(async (_req, res) => {
    const [churches, all] = await Promise.all([
      db.any(
        `select s.church_id as id, c.name, coalesce(c.is_demo, false) as "isDemo", s.enabled, s.merchant_no as "merchantNo", s.halo_merchant_id as "haloMerchantId",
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
      db.any("select id, name from churches order by name limit 2000"),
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
    res.json({
      ok: true,
      churches: churches.map((c) => ({ ...c, volume: volumes[String(c.id)] || empty })),
      totals,
      allChurches: all,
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
    if (typed && !MERCHANT_NO.test(typed)) throw fail(400, "A WAPPoint merchant number is 4 to 32 letters or digits.");
    // Tap on Phone: the church's Halo merchant ID (from the Halo merchant portal); "" clears it, absent keeps it
    const haloTyped = req.body?.haloMerchantId === undefined ? undefined : String(req.body.haloMerchantId ?? "").replace(/\s+/g, "");
    if (haloTyped && !HALO_MERCHANT_ID.test(haloTyped)) throw fail(400, "A Halo merchant ID is letters or digits, up to 40.");
    const current = await db.oneOrNone(
      `select merchant_no as "merchantNo", halo_merchant_id as "haloMerchantId" from church_card_giving_settings where church_id = $1`,
      [churchId]
    );
    const haloMerchantId = haloTyped === undefined ? current?.haloMerchantId || null : haloTyped || null;
    const merchantNo = typed || current?.merchantNo || null;
    if (enabled && !merchantNo) throw fail(400, "Type the church's WAPPoint merchant number first. Card gifts are only recorded from that account.");
    if (merchantNo) {
      const other = await db.oneOrNone(
        `select c.name from church_card_giving_settings s join churches c on c.id = s.church_id
          where s.merchant_no = $1 and s.church_id <> $2 limit 1`,
        [merchantNo, churchId]
      );
      if (other) throw fail(409, `That WAPPoint merchant number is already set for ${other.name}.`);
    }
    await db.none(
      `insert into church_card_giving_settings (church_id, enabled, merchant_no, halo_merchant_id, updated_by, updated_at)
       values ($1, $2, $3, $5, $4, now())
       on conflict (church_id) do update set enabled = excluded.enabled, merchant_no = excluded.merchant_no,
         halo_merchant_id = excluded.halo_merchant_id, updated_by = excluded.updated_by, updated_at = now()`,
      [churchId, enabled, merchantNo, who(req), haloMerchantId]
    );
    res.json({ ok: true, church: church.name, enabled, merchantNo, haloMerchantId });
  }));

  return r;
}
