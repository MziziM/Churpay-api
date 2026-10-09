// Messages to every church (founder 2026-10-08, "Build all"): the owner writes one email to the admins of all churches
// (or only paying ones, only Starter ones, one province), sees how many it will reach, can send a test to themselves,
// and then presses Send. Each admin gets their own copy from Churpay, replies come back to the owner, and a one-pixel
// image tells the owner who opened it. Demo churches and addresses that bounced are left out. Owner only.
import express from "express";
import crypto from "node:crypto";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const PLANS = Object.freeze({ ALL: "Every church", PAYING: "Churches on Growth or Church+", STARTER: "Churches on Starter" });
const text = (v, max) => String(v ?? "").trim().slice(0, max);
const esc = (v) => String(v).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const paragraphs = (body) => String(body).split(/\n{2,}/).map((p) => p.trim()).filter(Boolean);
const pause = (ms) => new Promise((r) => setTimeout(r, ms));

export function audienceInput(body = {}) {
  return { plan: PLANS[body.plan] ? body.plan : "ALL", province: text(body.province, 60) };
}

// one admin per church: the first admin with an email, as the subscription emails use
export async function loadAudience(db, { plan = "ALL", province = "" } = {}) {
  return db.any(
    `select distinct on (c.id) c.id as "churchId", c.name as "churchName", lower(m.email) as email, m.full_name as "fullName"
     from churches c
     join members m on m.church_id = c.id and lower(m.role) = 'admin' and coalesce(m.email, '') like '%@%'
     left join lateral (select s.plan_code, s.status from church_subscriptions s where s.church_id = c.id order by s.updated_at desc nulls last limit 1) s on true
     where coalesce(c.is_demo, false) = false
       and ($1 = 'ALL'
            or ($1 = 'PAYING' and upper(coalesce(s.status, '')) in ('ACTIVE', 'TRIALING') and s.plan_code ~ '^(GROWTH|CHURCH_PLUS)')
            or ($1 = 'STARTER' and not (upper(coalesce(s.status, '')) in ('ACTIVE', 'TRIALING') and coalesce(s.plan_code, '') ~ '^(GROWTH|CHURCH_PLUS)')))
       and ($2 = '' or lower(coalesce(c.province, '')) = lower($2))
       and not exists (select 1 from email_bounces b where lower(b.email) = lower(m.email) and b.resolved_at is null)
     order by c.id, m.created_at`,
    [plan, province]
  );
}

export function broadcastEmail({ subject, body, recipientName, pixelUrl = "" }) {
  const parts = paragraphs(body);
  return buildBrandedInfoEmail({
    subject,
    recipientName: recipientName || "Church admin",
    headline: subject,
    extraText: parts,
    extraHtml: parts.map((p) => `<p style="margin:0 0 12px;line-height:1.55">${esc(p).replace(/\n/g, "<br>")}</p>`).join("") +
      (pixelUrl ? `<img src="${esc(pixelUrl)}" width="1" height="1" alt="" style="display:block;border:0;width:1px;height:1px">` : ""),
    notes: ["Reply to this email to answer; it comes straight to the Churpay team."],
  });
}

export function createBroadcastRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const base = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  const fail = (res, status, error) => res.status(status).json({ error });

  router.get("/broadcasts", requireOwner, async (_req, res) => {
    try {
      const sent = await db.any(
        `select b.id, b.subject, b.audience, b.status, b.recipients, b.sent, b.failed, b.sent_by as "sentBy", b.created_at as "createdAt",
                (select count(*)::int from owner_broadcast_recipients r where r.broadcast_id = b.id and r.opened_at is not null) as opened
         from owner_broadcasts b order by b.created_at desc limit 50`);
      res.json({ broadcasts: sent, plans: PLANS });
    } catch (err) {
      if (err?.code === "42P01") return res.json({ broadcasts: [], plans: PLANS });
      console.error("[super/broadcasts]", err?.message || err); res.status(500).json({ error: "Internal server error" });
    }
  });

  // how many it will reach, and the first few names, before anything is sent
  router.post("/broadcasts/audience", requireOwner, async (req, res) => {
    try {
      const list = await loadAudience(db, audienceInput(req.body || {}));
      res.json({ count: list.length, sample: list.slice(0, 8).map((r) => r.churchName) });
    } catch (err) { console.error("[super/broadcasts] audience", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  // a copy to the owner only, to read it as a church will
  router.post("/broadcasts/test", requireOwner, async (req, res) => {
    try {
      const subject = text(req.body?.subject, 150), body = text(req.body?.body, 8000);
      if (!subject || !body) return fail(res, 400, "Write a subject and the message.");
      const to = String(req.superAdmin?.email || "").toLowerCase();
      const message = broadcastEmail({ subject: `[Test] ${subject}`, body, recipientName: "Pastor" });
      const sentWith = await sendEmail({ to, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `broadcast-test:${crypto.randomUUID()}` });
      if (sentWith?.provider && sentWith.provider !== "resend") return fail(res, 503, "Email is not set up on this server, so nothing was sent.");
      res.json({ ok: true, to });
    } catch (err) { console.error("[super/broadcasts] test", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  router.post("/broadcasts", requireOwner, async (req, res) => {
    try {
      const subject = text(req.body?.subject, 150), body = text(req.body?.body, 8000);
      if (!subject || !body) return fail(res, 400, "Write a subject and the message.");
      if (req.body?.confirm !== true) return fail(res, 400, "Confirm the send first.");
      const audience = audienceInput(req.body || {});
      const list = await loadAudience(db, audience);
      if (!list.length) return fail(res, 400, "No church admin matches that choice.");
      const owner = String(req.superAdmin?.email || "").toLowerCase();
      const rows = list.map((r) => ({ ...r, token: crypto.randomBytes(18).toString("base64url") }));
      // the message and its list are written together, so a failure never leaves one stuck at Sending
      const b = await db.tx(async (t) => {
        const made = await t.one(`insert into owner_broadcasts (subject, body, audience, recipients, sent_by) values ($1, $2, $3::jsonb, $4, $5) returning id`,
          [subject, body, JSON.stringify(audience), list.length, owner]);
        for (const r of rows) await t.none(`insert into owner_broadcast_recipients (broadcast_id, church_id, email, open_token) values ($1, $2, $3, $4)`, [made.id, r.churchId, r.email, r.token]);
        return made;
      });
      res.status(202).json({ id: b.id, recipients: list.length });
      // sent one by one after answering, gently enough for the email provider's rate limit
      let sent = 0, failed = 0;
      for (const r of rows) {
        try {
          const message = broadcastEmail({ subject, body, recipientName: r.fullName, pixelUrl: `${base()}/api/public/broadcasts/open/${r.token}.gif` });
          await sendEmail({ to: r.email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `broadcast:${b.id}:${r.email}`, replyTo: owner || null, fromName: "Churpay" });
          await db.none(`update owner_broadcast_recipients set sent_at = now() where open_token = $1`, [r.token]); sent += 1;
        } catch (err) {
          failed += 1; await db.none(`update owner_broadcast_recipients set error = $2 where open_token = $1`, [r.token, text(err?.message || err, 300)]).catch(() => {});
        }
        await db.none(`update owner_broadcasts set sent = $2, failed = $3 where id = $1`, [b.id, sent, failed]).catch(() => {});
        await pause(600);
      }
      await db.none(`update owner_broadcasts set status = $2, finished_at = now() where id = $1`, [b.id, sent ? "SENT" : "FAILED"]).catch(() => {});
    } catch (err) {
      console.error("[super/broadcasts] send", err?.message || err);
      if (!res.headersSent) res.status(500).json({ error: "Internal server error" });
    }
  });

  // ---- "What's new" (batch 4b): short notes churches see on their portal's Home; drafts until published ----
  const UPDATE_COLUMNS = `id, title, body, audience, link, published_at as "publishedAt", created_by as "createdBy", created_at as "createdAt", updated_at as "updatedAt"`;
  function updateInput(b) {
    const title = text(b?.title, 120); if (!title) throw Object.assign(new Error("Give the update a title."), { status: 400 });
    const link = text(b?.link, 600);
    if (link && !/^https:\/\//i.test(link)) throw Object.assign(new Error("A link starts with https://"), { status: 400 });
    return [title, text(b?.body, 4000), ["ALL", "PAYING", "STARTER"].includes(b?.audience) ? b.audience : "ALL", link];
  }
  const updErr = (res, err) => { if (!err?.status) console.error("[super/updates]", err?.message || err); res.status(err?.status || 500).json({ error: err?.status ? err.message : "Internal server error" }); };
  router.get("/updates", requireOwner, async (_req, res) => {
    try { res.json({ updates: await db.any(`select ${UPDATE_COLUMNS} from owner_updates order by coalesce(published_at, created_at) desc limit 100`) }); }
    catch (err) { if (err?.code === "42P01") return res.json({ updates: [] }); updErr(res, err); }
  });
  router.post("/updates", requireOwner, async (req, res) => {
    try {
      const v = updateInput(req.body || {});
      const row = await db.one(`insert into owner_updates (title, body, audience, link, published_at, created_by) values ($1,$2,$3,nullif($4,''),case when $5 then now() end,$6) returning id`, [...v, req.body?.publish === true, String(req.superAdmin?.email || "").toLowerCase()]);
      res.status(201).json({ id: row.id });
    } catch (err) { updErr(res, err); }
  });
  router.patch("/updates/:id", requireOwner, async (req, res) => {
    try {
      if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return res.status(404).json({ error: "Not found." });
      const v = updateInput(req.body || {});
      const row = await db.oneOrNone(`update owner_updates set title = $2, body = $3, audience = $4, link = nullif($5,''),
        published_at = case when $6 = 'publish' then coalesce(published_at, now()) when $6 = 'unpublish' then null else published_at end, updated_at = now() where id = $1 returning id`,
        [req.params.id, ...v, req.body?.publish === true ? "publish" : req.body?.publish === false ? "unpublish" : "keep"]);
      if (!row) return res.status(404).json({ error: "Not found." });
      res.json({ ok: true });
    } catch (err) { updErr(res, err); }
  });
  router.delete("/updates/:id", requireOwner, async (req, res) => {
    if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return res.status(404).json({ error: "Not found." });
    const row = await db.oneOrNone(`delete from owner_updates where id = $1 returning id`, [req.params.id]).catch(() => null);
    if (!row) return res.status(404).json({ error: "Not found." });
    res.json({ ok: true });
  });

  router.get("/broadcasts/:id", requireOwner, async (req, res) => {
    try {
      if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return fail(res, 404, "Not found.");
      const b = await db.oneOrNone(`select id, subject, body, audience, status, recipients, sent, failed, created_at as "createdAt" from owner_broadcasts where id = $1`, [req.params.id]);
      if (!b) return fail(res, 404, "Not found.");
      const people = await db.any(
        `select r.email, c.name as "churchName", r.sent_at as "sentAt", r.opened_at as "openedAt", r.error
         from owner_broadcast_recipients r left join churches c on c.id = r.church_id where r.broadcast_id = $1 order by r.opened_at desc nulls last, c.name`, [b.id]);
      res.json({ broadcast: b, recipients: people });
    } catch (err) { console.error("[super/broadcasts] one", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  return router;
}

// the opened-it pixel: always a 1×1 gif, whether or not the token is known
const GIF = Buffer.from("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7", "base64");
export function createBroadcastPixelRouter({ db }) {
  const router = express.Router();
  router.get("/open/:token.gif", async (req, res) => {
    const token = String(req.params.token || "");
    if (/^[A-Za-z0-9_-]{20,40}$/.test(token)) await db.none(`update owner_broadcast_recipients set opened_at = coalesce(opened_at, now()) where open_token = $1`, [token]).catch(() => {});
    res.set({ "Content-Type": "image/gif", "Cache-Control": "no-store, max-age=0" }).send(GIF);
  });
  return router;
}
