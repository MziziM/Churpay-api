// A proposal a sales rep sent a church (/p/<token>, public/proposal.html; founder 2026-10-08). No sign-in: the
// unguessable token is the only key. The church sees the plan, the price, any free months and the church kit quoted,
// and can accept it; the rep is told at once and the church gets its sign-up link.
import express from "express";
import { db } from "./db.js";

const router = express.Router();
const PLANS = Object.freeze({
  STARTER: { label: "Starter", cents: 0, per: "month", note: "Free for churches up to 99 people" },
  GROWTH_MONTHLY: { label: "Growth", cents: 74900, per: "month", note: "For churches of 100 to 499 people" },
  GROWTH_ANNUAL: { label: "Growth, paid yearly", cents: 749900, per: "year", note: "Two months free compared with monthly" },
  CHURCH_PLUS_MONTHLY: { label: "Church+", cents: 224900, per: "month", note: "For churches of 500 people and more" },
  CHURCH_PLUS_ANNUAL: { label: "Church+, paid yearly", cents: 2249900, per: "year", note: "Two months free compared with monthly" },
});
const tokenOk = (t) => /^[A-Za-z0-9_-]{16,64}$/.test(String(t || ""));
const text = (v, max) => { const s = String(v ?? "").replace(/\s+/g, " ").trim(); return s ? s.slice(0, max) : ""; };

async function load(token) {
  if (!tokenOk(token)) return null;
  return db.oneOrNone(
    `select p.id, p.lead_id as "leadId", p.plan_code as "planCode", p.free_months as "freeMonths", p.include_kit as "includeKit", p.note,
            p.created_at as "createdAt", p.viewed_at as "viewedAt", p.accepted_at as "acceptedAt", p.accepted_name as "acceptedName",
            l.church_name as "churchName", l.contact_name as "contactName", lower(l.owner_email) as "repEmail",
            r.full_name as "repName", r.phone as "repPhone", r.referral_code as "repCode"
     from sales_proposals p join sales_leads l on l.id = p.lead_id left join sales_reps r on lower(r.email) = lower(l.owner_email)
     where p.token = $1`, [token]);
}

router.get("/:token", async (req, res) => {
  try {
    const p = await load(req.params.token);
    if (!p) return res.status(404).json({ error: "This proposal link is not valid." });
    const kit = p.includeKit ? await db.any(
      `select item_label as label, quantity, price_cents as "priceCents" from sales_hardware_sales where lead_id = $1 and status = 'QUOTED' order by created_at`, [p.leadId]) : [];
    if (!p.viewedAt) {
      await db.none(`update sales_proposals set viewed_at = now() where id = $1 and viewed_at is null`, [p.id]);
      await db.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'STAGE', 'Opened the proposal', 'system')`, [p.leadId]).catch(() => {});
    }
    const plan = PLANS[p.planCode] || PLANS.GROWTH_MONTHLY;
    res.setHeader("Cache-Control", "no-store");
    res.json({
      churchName: p.churchName, contactName: p.contactName, plan: { code: p.planCode, ...plan }, freeMonths: p.freeMonths, note: p.note,
      kit, kitCents: kit.reduce((a, k) => a + k.priceCents * k.quantity, 0),
      rep: { name: p.repName || "Churpay", phone: p.repPhone || null },
      createdAt: p.createdAt, acceptedAt: p.acceptedAt, acceptedName: p.acceptedName,
      signupUrl: `https://churpay.com/onboarding${p.repCode ? `?rep=${encodeURIComponent(p.repCode)}` : ""}`,
    });
  } catch (err) {
    console.error("[public/proposals] load", err?.message || err);
    res.status(500).json({ error: "Could not open the proposal." });
  }
});

router.post("/:token/accept", async (req, res) => {
  try {
    const p = await load(req.params.token);
    if (!p) return res.status(404).json({ error: "This proposal link is not valid." });
    if (p.acceptedAt) return res.json({ ok: true, already: true });
    const name = text(req.body?.name, 120), role = text(req.body?.role, 60);
    if (!name) return res.status(422).json({ error: "Write your name to accept." });
    await db.tx(async (t) => {
      await t.none(`update sales_proposals set accepted_at = now(), accepted_name = $2, accepted_role = nullif($3,'') where id = $1 and accepted_at is null`, [p.id, name, role]);
      await t.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'STAGE', $2, 'system')`, [p.leadId, `Proposal accepted by ${name}${role ? ` (${role})` : ""}`]);
      await t.none(`update sales_leads set stage = case when stage in ('NEW','CONTACTED','DEMO') then 'ONBOARDING' else stage end,
                      next_step = 'Help them sign up: they accepted the proposal', next_step_at = now(), last_activity_at = now(), updated_at = now() where id = $1`, [p.leadId]);
      if (p.repEmail) await t.none(`insert into sales_notifications (recipient_email, kind, lead_id, title, body) values ($1, 'PROPOSAL', $2, $3, $4)`,
        [p.repEmail, p.leadId, `${p.churchName} accepted the proposal`, `${name}${role ? `, ${role},` : ""} accepted. Help them sign up today.`]).catch(() => {});
    });
    res.json({ ok: true });
  } catch (err) {
    console.error("[public/proposals] accept", err?.message || err);
    res.status(500).json({ error: "Could not save that. Try again." });
  }
});

export default router;
