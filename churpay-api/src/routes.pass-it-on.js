// Pass it on + Sound and camera (founder 2026-10-27: "lets build them but should not be public let them be tested by
// me only"). Both are hidden until the owner switches them on for a church (church_labs, owner portal › church › Test
// features). Pass it on: a church gives equipment it no longer uses to another church, free; the giving church chooses
// who gets it and both asset registers update. Sound and camera: packs for churches that are starting, raised for with a
// fund, approved by the pastor or treasurer and ordered from the dealer. Portal: admin/beta-pass-it-on.js, beta-gear.js.
import express from "express";
import { REPORT_SQL } from "./pastor-reports.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import {
  KINDS, CONDITIONS, MAX_OPEN_ASKS, RELIST_MONTHS, YES_ROLES, OFFICE_ROLES,
  needsCouncil, canGiveYes, sortForChurch, checkCondition, valueLeft, gearRef,
} from "./pass-it-on-rules.js";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });
const clean = (v, max = 500) => String(v ?? "").trim().slice(0, max);
const money = (v) => {
  // typed money: a comma is the cents separator (feedback_sa_money_comma)
  const s = String(v ?? "").trim().replace(/\s+/g, "").replace(/^R/i, "");
  const n = Number(s.includes(",") && !s.includes(".") ? s.replace(",", ".") : s.replace(/,/g, ""));
  return Number.isFinite(n) ? Math.round(n * 100) / 100 : NaN;
};
const rand = (n) => "R" + Math.round(Number(n) || 0).toLocaleString("en-ZA").replace(/[  ,]/g, " ");
const longDay = (d) => new Date(d).toLocaleDateString("en-ZA", { day: "numeric", month: "long", year: "numeric" });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_PHOTO_BYTES = 4 * 1024 * 1024;
const ASSET_CONDITION = { WORKING: "GOOD", NEEDS_FIX: "POOR", FOR_PARTS: "BROKEN" };

function photoFrom(f) {
  if (!f?.data) return null;
  const buf = Buffer.from(String(f.data).replace(/^data:[^,]*,/, ""), "base64");
  if (!buf.length || buf.length > MAX_PHOTO_BYTES) throw fail(422, "Add photos under 4 MB each.");
  const mime = clean(f.type, 80);
  if (!/^image\/(png|jpe?g|webp|heic)$/i.test(mime)) throw fail(422, "Add the photos as pictures (JPG, PNG or WebP).");
  return { mime, buf };
}

/** The features under test this church has on. */
export async function labsFor(db, churchId) {
  if (!churchId) return [];
  const rows = await db.any("select code from church_labs where church_id=$1", [churchId]).catch((e) => (e?.code === "42P01" ? [] : Promise.reject(e)));
  return rows.map((r) => r.code);
}

export function createPassItOnRouter({ db, requireStaff }) {
  const r = express.Router();
  const church = (req) => req.user.church_id || req.user.churchId;
  const role = (req) => String(req.user?.role || "").toLowerCase();
  const wrap = (fn) => async (req, res) => {
    try {
      if (!church(req)) throw fail(400, "Sign in to a church first.");
      await fn(req, res);
    } catch (e) {
      const status = e.status || (e.code === "23505" ? 409 : 500);
      if (status === 500) console.error("[pass-it-on]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete that. Please try again." : e.status ? e.message : "That already exists.", code: e.code || undefined });
    }
  };
  // Only churches the owner switched on, and only the pastor and the office (the people who give and ask).
  const route = (code, method, path, fn) =>
    r[method](path, requireStaff, wrap(async (req, res) => {
      if (!(await labsFor(db, church(req))).includes(code)) throw fail(404, "This is not switched on for your church.", "LAB_OFF");
      if (!YES_ROLES.includes(role(req))) throw fail(403, "For the pastor and the church office.");
      await fn(req, res);
    }));
  const churchRow = (id, t = db) => t.oneOrNone("select id, name, city, province, contact_email, pastor_email, contact_phone, contact_name from churches where id=$1", [id]);
  const log = (t, giveawayId, churchId, req, action, detail = {}) =>
    t.none("insert into church_giveaway_events (giveaway_id, church_id, action, member_pk, detail) values ($1,$2,$3,$4,$5::jsonb)", [giveawayId, churchId, action, req.user.id, JSON.stringify(detail)]);
  const mail = (to, subject, opts, key) => {
    const list = [...new Set((Array.isArray(to) ? to : [to]).map((x) => clean(x, 200)).filter((x) => /@/.test(x)))];
    if (!list.length) return Promise.resolve(false);
    const m = buildBrandedInfoEmail({ subject, ...opts });
    return sendEmail({ to: list, subject: m.subject, html: m.html, text: m.text, idempotencyKey: key })
      .then(() => true)
      .catch((e) => { console.error("[pass-it-on] email failed", e?.message || e); return false; });
  };
  const churchEmails = (c) => [c?.contact_email, c?.pastor_email];

  r.get("/admin/labs", requireStaff, wrap(async (req, res) => {
    res.json({ codes: await labsFor(db, church(req)) });
  }));

  /* ---------------- Pass it on ---------------- */

  const giveawaySelect = `
    select g.*, c.name as church_name, c.city, c.province,
           lm.full_name as listed_by_name, am.full_name as approved_by_name,
           (select coalesce(json_agg(p.id order by p.created_at), '[]'::json) from church_giveaway_photos p where p.giveaway_id=g.id and p.kind='LISTING') as photo_ids,
           (select coalesce(json_agg(p.id order by p.created_at), '[]'::json) from church_giveaway_photos p where p.giveaway_id=g.id and p.kind='HANDOVER') as handover_photo_ids,
           (select oc.name from church_giveaway_asks ra join churches oc on oc.id = (select g2.church_id from church_giveaways g2 where g2.id = ra.giveaway_id)
             where g.asset_id is not null and ra.received_asset_id = g.asset_id and ra.received_at > now() - interval '${RELIST_MONTHS} months' limit 1) as received_from
      from church_giveaways g
      join churches c on c.id = g.church_id
      left join members lm on lm.id = g.listed_by
      left join members am on am.id = g.approved_by`;
  const shape = (g) => ({
    id: g.id, churchId: g.church_id, churchName: g.church_name, city: g.city, province: g.province,
    title: g.title, kind: g.kind, kindLabel: KINDS[g.kind] || "Other", condition: g.condition, conditionLabel: CONDITIONS[g.condition],
    conditionNote: g.condition_note, includes: g.includes, area: g.area, collectBy: g.collect_by, valueLeft: Number(g.value_left),
    needsCouncil: g.needs_council, councilMinute: g.council_minute, status: g.status, assetId: g.asset_id,
    listedBy: g.listed_by, listedByName: g.listed_by_name, approvedByName: g.approved_by_name, approvedAt: g.approved_at,
    declineReason: g.decline_reason, givenAt: g.given_at, createdAt: g.created_at, photoIds: g.photo_ids || [],
    handoverPhotoIds: g.handover_photo_ids || [], receivedFrom: g.received_from || null,
  });

  route("PASS_IT_ON", "get", "/admin/pass-it-on", async (req, res) => {
    const me = church(req);
    const c = await churchRow(me);
    const mine = await db.any(`${giveawaySelect} where g.church_id=$1 order by g.created_at desc limit 200`, [me]);
    const asks = mine.length ? await db.any(
      `select a.id, a.giveaway_id, a.church_id, a.reason, a.status, a.created_at, a.received_at, oc.name as church_name, oc.city, oc.province, m.full_name as asked_by_name,
              (select count(*)::int from church_giveaway_asks x where x.church_id=a.church_id and x.status='RECEIVED' and x.received_at >= date_trunc('year', now())) as received_this_year
         from church_giveaway_asks a join churches oc on oc.id=a.church_id left join members m on m.id=a.asked_by
        where a.giveaway_id = any($1::uuid[]) order by a.created_at`,
      [mine.map((g) => g.id)]
    ) : [];
    // the board: other churches' listings, from churches that have Pass it on switched on
    const board = await db.any(
      `${giveawaySelect} join church_labs l on l.church_id = g.church_id and l.code = 'PASS_IT_ON'
        where g.status='LISTED' and g.church_id<>$1 and c.active is not false order by g.created_at desc limit 300`,
      [me]
    );
    const myAsks = await db.any(
      `select a.id, a.giveaway_id, a.reason, a.status, a.created_at, a.received_at from church_giveaway_asks a where a.church_id=$1 order by a.created_at desc limit 200`,
      [me]
    );
    const asked = new Map(myAsks.map((a) => [a.giveaway_id, a]));
    // what my church asked for, with the address and contact once it is ours
    const askedItems = myAsks.length ? await db.any(`${giveawaySelect} where g.id = any($1::uuid[])`, [myAsks.map((a) => a.giveaway_id)]) : [];
    const byId = new Map(askedItems.map((g) => [g.id, g]));
    const assets = await db.any(
      `select id, name, category, condition, quantity, unit_cost, salvage_value, depreciation_method, useful_life_months, purchase_date, status
         from church_assets where church_id=$1 and status in ('ACTIVE','MAINTENANCE','RETIRED')
          and not exists (select 1 from church_giveaways g where g.asset_id=church_assets.id and g.status in ('AWAITING_YES','LISTED','CHOSEN'))
        order by name limit 500`,
      [me]
    ).catch(() => []);
    const approvers = await db.one("select count(*)::int as n from members where church_id=$1 and lower(role) = any($2::text[])", [me, YES_ROLES]);
    res.json({
      me: { id: req.user.id, role: role(req) },
      church: { id: me, name: c?.name, city: c?.city, province: c?.province },
      approvers: approvers.n,
      maxOpenAsks: MAX_OPEN_ASKS,
      openAsks: myAsks.filter((a) => a.status === "OPEN").length,
      kinds: KINDS,
      conditions: CONDITIONS,
      mine: mine.map((g) => ({
        ...shape(g),
        asks: asks.filter((a) => a.giveaway_id === g.id).map((a) => ({
          id: a.id, churchId: a.church_id, churchName: a.church_name, city: a.city, province: a.province, reason: a.reason,
          status: a.status, createdAt: a.created_at, receivedAt: a.received_at, askedByName: a.asked_by_name, receivedThisYear: a.received_this_year,
        })),
      })),
      board: sortForChurch(board.map(shape), c?.province).map((g) => {
        const a = asked.get(g.id);
        return { ...g, myAsk: a ? { id: a.id, status: a.status } : null };
      }),
      myAsks: myAsks.map((a) => {
        const g = byId.get(a.giveaway_id);
        const ours = a.status === "CHOSEN" || a.status === "RECEIVED";
        return {
          id: a.id, status: a.status, reason: a.reason, createdAt: a.created_at, receivedAt: a.received_at,
          item: g ? { ...shape(g), pickupAddress: ours ? g.pickup_address : null, contactName: ours ? g.contact_name : null, contactPhone: ours ? g.contact_phone : null } : null,
        };
      }),
      assets: assets.map((a) => ({ id: a.id, name: a.name, category: a.category, condition: a.condition, status: a.status, valueLeft: valueLeft(a) })),
    });
  });

  route("PASS_IT_ON", "post", "/admin/pass-it-on", async (req, res) => {
    const me = church(req);
    const b = req.body || {};
    const kind = KINDS[b.kind] ? b.kind : "OTHER";
    const condition = clean(b.condition, 20);
    const bad = checkCondition(condition, b.conditionNote);
    if (bad) throw fail(422, bad);
    const area = clean(b.area, 120);
    if (!area) throw fail(422, "Say the suburb or town to collect from. Only the chosen church gets the address.");
    const pickupAddress = clean(b.pickupAddress, 300);
    if (!pickupAddress) throw fail(422, "Add the address to collect from. Only the chosen church sees it.");
    const photos = (Array.isArray(b.photos) ? b.photos : []).slice(0, 3).map(photoFrom).filter(Boolean);
    if (!photos.length) throw fail(422, "Add at least one photo.");
    const collectBy = /^\d{4}-\d{2}-\d{2}$/.test(String(b.collectBy || "")) ? b.collectBy : null;
    const id = await db.tx(async (t) => {
      let asset = null;
      if (b.assetId) {
        if (!UUID.test(String(b.assetId))) throw fail(400, "Choose the item from the asset register.");
        asset = await t.oneOrNone("select * from church_assets where id=$1 and church_id=$2 and status in ('ACTIVE','MAINTENANCE','RETIRED') for update", [b.assetId, me]);
        if (!asset) throw fail(404, "That item is not on your asset register, or it already left.");
        const open = await t.oneOrNone("select id from church_giveaways where asset_id=$1 and status in ('AWAITING_YES','LISTED','CHOSEN')", [asset.id]);
        if (open) throw fail(409, "That item is already on Pass it on.");
      }
      const title = clean(b.title, 160) || asset?.name;
      if (!title) throw fail(422, "Say what you are giving away.");
      let value = b.valueLeft === "" || b.valueLeft == null ? (asset ? valueLeft(asset) : 0) : money(b.valueLeft);
      if (!Number.isFinite(value) || value < 0) throw fail(422, "Type the value left as an amount, or leave it empty.");
      if (!asset) {
        // nothing leaves the church without a record: an item not on the register is added first
        asset = await t.one(
          `insert into church_assets (church_id, name, category, condition, quantity, unit_cost, depreciation_method, notes, created_by, updated_by)
           values ($1,$2,$3,$4,1,$5,'NONE','Added to the register when it was listed on Pass it on',$6,$6) returning *`,
          [me, title, KINDS[kind], ASSET_CONDITION[condition], value, req.user.id]
        );
        await t.none("insert into church_asset_audit_logs (church_id, asset_id, action, actor_id, after_data, reason) values ($1,$2,'CREATE',$3,$4::jsonb,'Listed on Pass it on')", [me, asset.id, req.user.id, JSON.stringify({ name: title })]);
      }
      const g = await t.one(
        `insert into church_giveaways (church_id, asset_id, title, kind, condition, condition_note, includes, area, pickup_address, contact_name, contact_phone, collect_by, value_left, needs_council, listed_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) returning id`,
        [me, asset.id, title, kind, condition, clean(b.conditionNote, 300) || null, clean(b.includes, 300) || null, area, pickupAddress,
          clean(b.contactName, 120) || null, clean(b.contactPhone, 40) || null, collectBy, value, needsCouncil({ valueLeft: value, kind }), req.user.id]
      );
      for (const p of photos) await t.none("insert into church_giveaway_photos (giveaway_id, kind, mime, data) values ($1,'LISTING',$2,$3)", [g.id, p.mime, p.buf]);
      await log(t, g.id, me, req, "LISTED", { title, value });
      return g.id;
    });
    res.json({ ok: true, id });
  });

  const own = async (t, req, id, lock = false) => {
    if (!UUID.test(String(id))) throw fail(400, "Unknown item.");
    const g = await t.oneOrNone(`select * from church_giveaways where id=$1 and church_id=$2${lock ? " for update" : ""}`, [id, church(req)]);
    if (!g) throw fail(404, "That item is not your church's.");
    return g;
  };

  route("PASS_IT_ON", "post", "/admin/pass-it-on/:id/yes", async (req, res) => {
    const me = church(req);
    const approve = req.body?.decision !== "DECLINED";
    await db.tx(async (t) => {
      const g = await own(t, req, req.params.id, true);
      if (g.status !== "AWAITING_YES") throw fail(409, "This is not waiting for a yes.");
      const others = await t.one("select count(*)::int as n from members where church_id=$1 and lower(role) = any($2::text[]) and id<>$3", [me, YES_ROLES, g.listed_by || "00000000-0000-0000-0000-000000000000"]);
      const can = canGiveYes({ role: role(req), memberId: req.user.id, listedBy: g.listed_by, otherApprovers: others.n });
      if (!can.ok) throw fail(403, can.why);
      if (!approve) {
        const reason = clean(req.body?.reason, 500);
        if (!reason) throw fail(422, "Say why, so the person who listed it knows.");
        await t.none("update church_giveaways set status='DECLINED', approved_by=$2, approved_at=now(), decline_reason=$3, updated_at=now() where id=$1", [g.id, req.user.id, reason]);
        await log(t, g.id, me, req, "DECLINED", { reason });
        return;
      }
      const minute = clean(req.body?.councilMinute, 500);
      if (g.needs_council && !minute) throw fail(422, `Worth ${rand(g.value_left)} on the register${g.kind === "TRANSPORT" ? ", and a vehicle" : ""}: add the council's or committee's minute.`);
      await t.none("update church_giveaways set status='LISTED', approved_by=$2, approved_at=now(), council_minute=$3, updated_at=now() where id=$1", [g.id, req.user.id, minute || null]);
      await log(t, g.id, me, req, "APPROVED", { minute: minute || null });
    });
    res.json({ ok: true });
  });

  route("PASS_IT_ON", "post", "/admin/pass-it-on/:id/withdraw", async (req, res) => {
    const me = church(req);
    const asked = await db.tx(async (t) => {
      const g = await own(t, req, req.params.id, true);
      if (!["AWAITING_YES", "LISTED"].includes(g.status)) throw fail(409, g.status === "CHOSEN" ? "A church was already chosen; it is theirs now." : "This is closed already.");
      await t.none("update church_giveaways set status='WITHDRAWN', updated_at=now() where id=$1", [g.id]);
      const rows = await t.any("update church_giveaway_asks set status='NOT_CHOSEN' where giveaway_id=$1 and status='OPEN' returning church_id", [g.id]);
      await log(t, g.id, me, req, "WITHDRAWN");
      return { g, rows };
    });
    const giver = await churchRow(me);
    for (const a of asked.rows) {
      const c = await churchRow(a.church_id);
      await mail(churchEmails(c), `${asked.g.title} is no longer on Pass it on`, {
        recipientName: c?.name, headline: "No longer available", statusPill: "Pass it on",
        intro: `${giver?.name || "The church"} took ${asked.g.title} off Pass it on, so your ask is closed. Thank you for asking.`,
      }, `pio-withdrawn-${asked.g.id}-${a.church_id}`);
    }
    res.json({ ok: true });
  });

  route("PASS_IT_ON", "post", "/admin/pass-it-on/:id/ask", async (req, res) => {
    const me = church(req);
    if (!UUID.test(String(req.params.id))) throw fail(400, "Unknown item.");
    const reason = clean(req.body?.reason, 1000);
    if (reason.length < 10) throw fail(422, "Say what your church needs it for. The giving church chooses by the reasons.");
    if (req.body?.forChurchUse !== true) throw fail(422, "Agree that it is for your church's use, not to sell.");
    await db.tx(async (t) => {
      const g = await t.oneOrNone(
        `select g.* from church_giveaways g join church_labs l on l.church_id=g.church_id and l.code='PASS_IT_ON' where g.id=$1 for update of g`,
        [req.params.id]
      );
      if (!g || g.status !== "LISTED") throw fail(409, "This is no longer available.");
      if (g.church_id === me) throw fail(409, "This is your church's own item.");
      const open = await t.one("select count(*)::int as n from church_giveaway_asks where church_id=$1 and status='OPEN'", [me]);
      if (open.n >= MAX_OPEN_ASKS) throw fail(422, `Your church has ${MAX_OPEN_ASKS} open asks. Withdraw one, or wait for an answer, to ask for more.`);
      const prev = await t.oneOrNone("select id, status from church_giveaway_asks where giveaway_id=$1 and church_id=$2", [g.id, me]);
      if (prev && prev.status !== "WITHDRAWN") throw fail(409, "Your church already asked for this.");
      if (prev) await t.none("update church_giveaway_asks set status='OPEN', reason=$2, asked_by=$3, created_at=now() where id=$1", [prev.id, reason, req.user.id]);
      else await t.none("insert into church_giveaway_asks (giveaway_id, church_id, reason, asked_by) values ($1,$2,$3,$4)", [g.id, me, reason, req.user.id]);
      await log(t, g.id, g.church_id, req, "ASKED", { church: me });
    });
    res.json({ ok: true });
  });

  route("PASS_IT_ON", "post", "/admin/pass-it-on/asks/:askId/withdraw", async (req, res) => {
    if (!UUID.test(String(req.params.askId))) throw fail(400, "Unknown ask.");
    const row = await db.oneOrNone("update church_giveaway_asks set status='WITHDRAWN' where id=$1 and church_id=$2 and status='OPEN' returning id", [req.params.askId, church(req)]);
    if (!row) throw fail(409, "That ask is not open.");
    res.json({ ok: true });
  });

  route("PASS_IT_ON", "post", "/admin/pass-it-on/:id/choose", async (req, res) => {
    const me = church(req);
    const askId = String(req.body?.askId || "");
    if (!UUID.test(askId)) throw fail(400, "Choose a church.");
    const out = await db.tx(async (t) => {
      const g = await own(t, req, req.params.id, true);
      if (g.status !== "LISTED") throw fail(409, "This is not open for choosing.");
      const ask = await t.oneOrNone("select * from church_giveaway_asks where id=$1 and giveaway_id=$2 and status='OPEN'", [askId, g.id]);
      if (!ask) throw fail(409, "That church's ask is not open any more.");
      await t.none("update church_giveaway_asks set status='CHOSEN' where id=$1", [ask.id]);
      const others = await t.any("update church_giveaway_asks set status='NOT_CHOSEN' where giveaway_id=$1 and status='OPEN' returning church_id", [g.id]);
      await t.none("update church_giveaways set status='CHOSEN', chosen_ask_id=$2, updated_at=now() where id=$1", [g.id, ask.id]);
      await log(t, g.id, me, req, "CHOSEN", { church: ask.church_id });
      return { g, ask, others };
    });
    const giver = await churchRow(me);
    const chosen = await churchRow(out.ask.church_id);
    const g = out.g;
    await mail(churchEmails(chosen), `${g.title} is yours, from ${giver?.name || "a church"}`, {
      recipientName: chosen?.name, headline: "It is yours", statusPill: "Pass it on",
      intro: `${giver?.name || "The church"} chose your church for ${g.title}. Arrange a day with them to collect it${g.collect_by ? ` by ${longDay(g.collect_by)}` : ""}, then confirm it under Church Life › Pass it on.`,
      details: [["What", g.title], ["Condition", CONDITIONS[g.condition] + (g.condition_note ? ` · ${g.condition_note}` : "")], ["Collect from", g.pickup_address || g.area], ["Contact", [g.contact_name, g.contact_phone].filter(Boolean).join(" · ") || giver?.contact_phone || ""]],
      notes: ["Your church arranges the transport.", "It is for your church's use; if you pass it on again within six months, Churpay says where it came from."],
    }, `pio-chosen-${g.id}`);
    for (const o of out.others) {
      const c = await churchRow(o.church_id);
      await mail(churchEmails(c), `${g.title} has gone to another church`, {
        recipientName: c?.name, headline: "Thank you for asking", statusPill: "Pass it on",
        intro: `${giver?.name || "The church"} chose another church for ${g.title}. Keep an eye on Pass it on: churches add things every week.`,
      }, `pio-notchosen-${g.id}-${o.church_id}`);
    }
    res.json({ ok: true });
  });

  // The receiving church confirms it collected it: both asset registers update and the letter opens for both.
  route("PASS_IT_ON", "post", "/admin/pass-it-on/asks/:askId/received", async (req, res) => {
    const me = church(req);
    if (!UUID.test(String(req.params.askId))) throw fail(400, "Unknown ask.");
    const photo = photoFrom(req.body?.photo);
    const out = await db.tx(async (t) => {
      const ask = await t.oneOrNone("select * from church_giveaway_asks where id=$1 and church_id=$2 for update", [req.params.askId, me]);
      if (!ask || ask.status !== "CHOSEN") throw fail(409, "Only an item chosen for your church can be confirmed.");
      const g = await t.one("select * from church_giveaways where id=$1 for update", [ask.giveaway_id]);
      const giver = await churchRow(g.church_id, t);
      const receiver = await churchRow(me, t);
      const today = new Date();
      if (g.asset_id) {
        const before = await t.oneOrNone("select status from church_assets where id=$1", [g.asset_id]);
        await t.none(
          "update church_assets set status='DISPOSED', retired_at=now(), retire_reason=$2, updated_at=now() where id=$1",
          [g.asset_id, `Given to ${receiver?.name || "another church"} through Pass it on, ${longDay(today)}`]
        );
        await t.none(
          "insert into church_asset_audit_logs (church_id, asset_id, action, actor_id, before_data, after_data, reason) values ($1,$2,'RETIRE',$3,$4::jsonb,$5::jsonb,$6)",
          [g.church_id, g.asset_id, g.approved_by, JSON.stringify(before || {}), JSON.stringify({ status: "DISPOSED" }), `Given to ${receiver?.name || "another church"} (Pass it on)`]
        );
      }
      const asset = await t.one(
        `insert into church_assets (church_id, name, category, condition, quantity, unit_cost, purchase_date, depreciation_method, notes, created_by, updated_by)
         values ($1,$2,$3,$4,1,0,current_date,'NONE',$5,$6,$6) returning id`,
        [me, g.title, KINDS[g.kind], ASSET_CONDITION[g.condition], `Received from ${giver?.name || "another church"} through Pass it on, ${longDay(today)}`, req.user.id]
      );
      await t.none("insert into church_asset_audit_logs (church_id, asset_id, action, actor_id, after_data, reason) values ($1,$2,'CREATE',$3,$4::jsonb,$5)", [me, asset.id, req.user.id, JSON.stringify({ name: g.title }), `Received from ${giver?.name || "another church"} (Pass it on)`]);
      await t.none("update church_giveaway_asks set status='RECEIVED', received_by=$2, received_at=now(), received_asset_id=$3 where id=$1", [ask.id, req.user.id, asset.id]);
      await t.none("update church_giveaways set status='GIVEN', given_at=now(), updated_at=now() where id=$1", [g.id]);
      if (photo) await t.none("insert into church_giveaway_photos (giveaway_id, kind, mime, data) values ($1,'HANDOVER',$2,$3)", [g.id, photo.mime, photo.buf]);
      await log(t, g.id, g.church_id, req, "RECEIVED", { church: me });
      return { g, giver, receiver };
    });
    await mail(churchEmails(out.giver), `${out.receiver?.name || "The church"} collected ${out.g.title}`, {
      recipientName: out.giver?.name, headline: "Passed on", statusPill: "Pass it on",
      intro: `${out.receiver?.name || "The church"} confirmed they collected ${out.g.title}. Your asset register now shows it as given to them, and the letter for your records is under Church Life › Pass it on. Thank you for giving.`,
    }, `pio-received-${out.g.id}`);
    res.json({ ok: true });
  });

  // A photo of a listing my church may see: our own, one on the board, or one we asked for.
  route("PASS_IT_ON", "get", "/admin/pass-it-on/photos/:photoId", async (req, res) => {
    if (!UUID.test(String(req.params.photoId))) throw fail(400, "Unknown photo.");
    const p = await db.oneOrNone(
      `select p.mime, p.data from church_giveaway_photos p join church_giveaways g on g.id=p.giveaway_id
        where p.id=$1 and (g.church_id=$2 or (g.status='LISTED' and exists (select 1 from church_labs l where l.church_id=g.church_id and l.code='PASS_IT_ON'))
              or exists (select 1 from church_giveaway_asks a where a.giveaway_id=g.id and a.church_id=$2))`,
      [req.params.photoId, church(req)]
    );
    if (!p) throw fail(404, "Photo not found.");
    res.setHeader("Content-Type", p.mime);
    res.setHeader("Cache-Control", "private, max-age=3600");
    res.end(p.data);
  });

  // The letter both churches keep: what was given, by whom, to whom, with the yes and the minute.
  route("PASS_IT_ON", "get", "/admin/pass-it-on/:id/letter", async (req, res) => {
    if (!UUID.test(String(req.params.id))) throw fail(400, "Unknown item.");
    const g = await db.oneOrNone(
      `select g.*, a.church_id as receiver_id, a.received_at, rm.full_name as received_by_name, am.full_name as approved_by_name
         from church_giveaways g join church_giveaway_asks a on a.id=g.chosen_ask_id
         left join members rm on rm.id=a.received_by left join members am on am.id=g.approved_by
        where g.id=$1 and g.status='GIVEN' and (g.church_id=$2 or a.church_id=$2)`,
      [req.params.id, church(req)]
    );
    if (!g) throw fail(404, "The letter opens once the receiving church confirms it collected the item.");
    const giver = await churchRow(g.church_id);
    const receiver = await churchRow(g.receiver_id);
    res.json({
      letter: {
        title: g.title, kind: KINDS[g.kind], condition: CONDITIONS[g.condition], conditionNote: g.condition_note, includes: g.includes,
        valueLeft: Number(g.value_left), givenAt: g.received_at, approvedByName: g.approved_by_name, approvedAt: g.approved_at,
        councilMinute: g.council_minute, receivedByName: g.received_by_name,
        giver: { name: giver?.name, city: giver?.city, province: giver?.province },
        receiver: { name: receiver?.name, city: receiver?.city, province: receiver?.province },
      },
    });
  });

  /* ---------------- Sound and camera ---------------- */

  route("GEAR", "get", "/admin/gear", async (req, res) => {
    const me = church(req);
    const c = await churchRow(me);
    const packs = await db.any("select * from gear_packs where active order by step");
    const raises = await db.any(
      `select r.*, f.name as fund_name, f.active as fund_active,
              coalesce((select sum(t.amount) from transactions t left join payment_intents pi on pi.id = t.payment_intent_id
                         where t.fund_id=r.fund_id and t.church_id=r.church_id and upper(${REPORT_SQL.TX_BASE_STATUS_EXPR}) in ('PAID','CONFIRMED')), 0)::numeric as raised
         from church_gear_raises r join funds f on f.id=r.fund_id where r.church_id=$1`,
      [me]
    );
    const orders = await db.any(
      `select o.*, am.full_name as asked_by_name, pm.full_name as approved_by_name from church_gear_orders o
         left join members am on am.id=o.asked_by left join members pm on pm.id=o.approved_by
        where o.church_id=$1 order by o.created_at desc limit 100`,
      [me]
    );
    // free first: sound, music and camera items on Pass it on, the church's own province first
    const labs = await labsFor(db, me);
    const free = labs.includes("PASS_IT_ON") ? await db.any(
      `${giveawaySelect} join church_labs l on l.church_id = g.church_id and l.code = 'PASS_IT_ON'
        where g.status='LISTED' and g.church_id<>$1 and g.kind in ('SOUND','MUSIC','CAMERA') order by g.created_at desc limit 30`,
      [me]
    ) : [];
    const approvers = await db.one("select count(*)::int as n from members where church_id=$1 and lower(role) = any($2::text[])", [me, YES_ROLES]);
    res.json({
      me: { id: req.user.id, role: role(req) },
      church: { name: c?.name, province: c?.province },
      approvers: approvers.n,
      passItOn: labs.includes("PASS_IT_ON"),
      packs: packs.map((p) => ({ id: p.id, step: p.step, name: p.name, blurb: p.blurb, items: p.items, price: Number(p.price), estimate: p.price_is_estimate, illo: p.illo, illo2: p.illo2, kind: p.kind })),
      raises: raises.map((x) => ({ id: x.id, packId: x.pack_id, fundId: x.fund_id, fundName: x.fund_name, fundActive: x.fund_active, target: Number(x.target), targetDate: x.target_date, raised: Number(x.raised) })),
      orders: orders.map((o) => ({ id: o.id, packId: o.pack_id, ref: o.ref, price: Number(o.price), status: o.status, note: o.note, askedBy: o.asked_by, askedByName: o.asked_by_name, approvedByName: o.approved_by_name, approvedAt: o.approved_at, declineReason: o.decline_reason, deliveredAt: o.delivered_at, assetCount: (o.asset_ids || []).length, createdAt: o.created_at })),
      free: sortForChurch(free.map(shape), c?.province).slice(0, 6),
    });
  });

  route("GEAR", "post", "/admin/gear/raise", async (req, res) => {
    const me = church(req);
    const pack = await db.oneOrNone("select * from gear_packs where id=$1 and active", [clean(req.body?.packId, 40)]);
    if (!pack) throw fail(404, "Choose a pack.");
    const name = clean(req.body?.name, 80) || `Our ${pack.name.toLowerCase()}`;
    const target = req.body?.target === "" || req.body?.target == null ? Number(pack.price) : money(req.body.target);
    if (!Number.isFinite(target) || target <= 0) throw fail(422, "Type the target as an amount.");
    const targetDate = /^\d{4}-\d{2}-\d{2}$/.test(String(req.body?.targetDate || "")) ? req.body.targetDate : null;
    const out = await db.tx(async (t) => {
      const prev = await t.oneOrNone("select id from church_gear_raises where church_id=$1 and pack_id=$2", [me, pack.id]);
      if (prev) throw fail(409, "Your church is already raising for this pack.");
      let code = `gear-${pack.id}`;
      for (let i = 2; await t.oneOrNone("select 1 from funds where church_id=$1 and code=$2", [me, code]); i += 1) code = `gear-${pack.id}-${i}`;
      const fund = await t.one("insert into funds (church_id, code, name, active) values ($1,$2,$3,true) returning id, name", [me, code, name]);
      await t.none("insert into church_gear_raises (church_id, pack_id, fund_id, target, target_date, created_by) values ($1,$2,$3,$4,$5,$6)", [me, pack.id, fund.id, target, targetDate, req.user.id]);
      return fund;
    });
    res.json({ ok: true, fund: out });
  });

  route("GEAR", "post", "/admin/gear/order", async (req, res) => {
    const me = church(req);
    const pack = await db.oneOrNone("select * from gear_packs where id=$1 and active", [clean(req.body?.packId, 40)]);
    if (!pack) throw fail(404, "Choose a pack.");
    const ref = await db.tx(async (t) => {
      const open = await t.oneOrNone("select ref from church_gear_orders where church_id=$1 and pack_id=$2 and status in ('ASKED','ORDERED')", [me, pack.id]);
      if (open) throw fail(409, `Your church already has ${open.ref} open for this pack.`);
      await t.none("select pg_advisory_xact_lock(hashtext('gear-ref'))");
      const n = await t.one("select count(*)::int + 1 as n from church_gear_orders where ref like $1", [`GEAR-${new Date().getFullYear()}-%`]);
      const ref = gearRef(new Date().getFullYear(), n.n);
      await t.none("insert into church_gear_orders (church_id, pack_id, ref, price, note, asked_by) values ($1,$2,$3,$4,$5,$6)", [me, pack.id, ref, pack.price, clean(req.body?.note, 500) || null, req.user.id]);
      return ref;
    });
    res.json({ ok: true, ref });
  });

  const ownOrder = async (t, req, id) => {
    if (!UUID.test(String(id))) throw fail(400, "Unknown order.");
    const o = await t.oneOrNone("select o.*, p.name as pack_name, p.items, p.dealer_email, p.price_is_estimate from church_gear_orders o join gear_packs p on p.id=o.pack_id where o.id=$1 and o.church_id=$2 for update of o", [id, church(req)]);
    if (!o) throw fail(404, "That order is not your church's.");
    return o;
  };

  // The pastor or the treasurer says yes; then the order goes to the dealer (until dealers sign, to Churpay's owner).
  route("GEAR", "post", "/admin/gear/orders/:id/yes", async (req, res) => {
    const me = church(req);
    const approve = req.body?.decision !== "DECLINED";
    const o = await db.tx(async (t) => {
      const o = await ownOrder(t, req, req.params.id);
      if (o.status !== "ASKED") throw fail(409, "This order is not waiting for a yes.");
      const others = await t.one("select count(*)::int as n from members where church_id=$1 and lower(role) = any($2::text[]) and id<>$3", [me, YES_ROLES, o.asked_by || "00000000-0000-0000-0000-000000000000"]);
      const can = canGiveYes({ role: role(req), memberId: req.user.id, listedBy: o.asked_by, otherApprovers: others.n });
      if (!can.ok) throw fail(403, can.why.replace("listed it", "asked for it").replace("agrees to give church property", "says yes to the order"));
      if (!approve) {
        const reason = clean(req.body?.reason, 500);
        if (!reason) throw fail(422, "Say why.");
        await t.none("update church_gear_orders set status='DECLINED', approved_by=$2, approved_at=now(), decline_reason=$3, updated_at=now() where id=$1", [o.id, req.user.id, reason]);
      } else {
        await t.none("update church_gear_orders set status='ORDERED', approved_by=$2, approved_at=now(), updated_at=now() where id=$1", [o.id, req.user.id]);
      }
      return o;
    });
    if (approve) {
      const c = await churchRow(me);
      const approver = await db.oneOrNone("select full_name, email, phone from members where id=$1", [req.user.id]);
      await mail(o.dealer_email || process.env.SUPER_ADMIN_EMAIL || "support@churpay.com", `Sound and camera order ${o.ref} from ${c?.name || "a church"}`, {
        headline: `Order ${o.ref}`, statusPill: "Sound and camera · test",
        intro: `${c?.name || "A church"} ordered the ${o.pack_name} pack through Churpay.${o.dealer_email ? "" : " No dealer is linked yet, so this comes to Churpay."}`,
        details: [["Order", o.ref], ["Pack", o.pack_name], ["Items", (o.items || []).join(", ")], ["Price", rand(o.price) + (o.price_is_estimate ? " (estimate: send the church price)" : "")],
          ["Church", [c?.name, c?.city, c?.province].filter(Boolean).join(", ")], ["Approved by", [approver?.full_name, approver?.email, approver?.phone].filter(Boolean).join(" · ")], ["Note", o.note || ""]],
        notes: ["Send the church your invoice with the order number on it; the church pays you by EFT."],
      }, `gear-order-${o.id}`);
    }
    res.json({ ok: true });
  });

  route("GEAR", "post", "/admin/gear/orders/:id/cancel", async (req, res) => {
    await db.tx(async (t) => {
      const o = await ownOrder(t, req, req.params.id);
      if (o.status !== "ASKED") throw fail(409, "Only an order still waiting for a yes can be cancelled here.");
      await t.none("update church_gear_orders set status='CANCELLED', updated_at=now() where id=$1", [o.id]);
    });
    res.json({ ok: true });
  });

  // Delivered: each item joins the asset register with its serial number and when its warranty ends.
  route("GEAR", "post", "/admin/gear/orders/:id/delivered", async (req, res) => {
    const me = church(req);
    if (!OFFICE_ROLES.includes(role(req)) && role(req) !== "pastor") throw fail(403, "For the pastor and the church office.");
    const serials = Array.isArray(req.body?.serials) ? req.body.serials.map((s) => clean(s, 80)) : [];
    const warrantyMonths = Math.max(0, Math.min(120, parseInt(req.body?.warrantyMonths, 10) || 12));
    const ids = await db.tx(async (t) => {
      const o = await ownOrder(t, req, req.params.id);
      if (o.status !== "ORDERED") throw fail(409, "Only an ordered pack can be marked delivered.");
      const items = (o.items || []).filter((x) => !/^(stand and cable|set up|takes the|room for)/i.test(x));
      const each = items.length ? Number(o.price) / items.length : Number(o.price);
      const until = new Date(); until.setMonth(until.getMonth() + warrantyMonths);
      const out = [];
      for (let i = 0; i < items.length; i += 1) {
        const a = await t.one(
          `insert into church_assets (church_id, name, category, condition, quantity, unit_cost, purchase_date, serial_number, useful_life_months, depreciation_method, notes, created_by, updated_by)
           values ($1,$2,$3,'NEW',1,$4,current_date,$5,60,'STRAIGHT_LINE',$6,$7,$7) returning id`,
          [me, items[i], o.pack_id === "first-stream" ? "Camera" : "Sound", Math.round(each * 100) / 100, serials[i] || null,
            `Sound and camera order ${o.ref}; warranty until ${longDay(until)}`, req.user.id]
        );
        await t.none("insert into church_asset_audit_logs (church_id, asset_id, action, actor_id, after_data, reason) values ($1,$2,'CREATE',$3,$4::jsonb,$5)", [me, a.id, req.user.id, JSON.stringify({ name: items[i] }), `Delivered, ${o.ref}`]);
        out.push(a.id);
      }
      await t.none("update church_gear_orders set status='DELIVERED', delivered_by=$2, delivered_at=now(), asset_ids=$3::uuid[], updated_at=now() where id=$1", [o.id, req.user.id, out]);
      return out;
    });
    res.json({ ok: true, assets: ids.length });
  });

  return r;
}
