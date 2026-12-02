// Ratings from church pastors and admins (/f/<token>, public/feedback.html). No sign-in: the unguessable token in the
// link a sales rep sent is the only key, and it can only add answers, never read anyone else's.
import express from "express";
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const router = express.Router();
const ROLES = ["PASTOR", "ADMIN", "TREASURER", "OTHER"];
const ROLE_LABEL = { PASTOR: "Pastor", ADMIN: "Church administrator", TREASURER: "Treasurer", OTHER: "Someone at the church" };
const MAX_ANSWERS_PER_LINK = 20;

const text = (v, max) => {
  const s = String(v ?? "").replace(/\s+/g, " ").trim();
  return s ? s.slice(0, max) : null;
};
const score = (v, lo, hi) => {
  if (v === null || v === undefined || v === "") return null;
  const n = Math.round(Number(v));
  return Number.isFinite(n) && n >= lo && n <= hi ? n : undefined;
};
const tokenOk = (t) => /^[A-Za-z0-9_-]{16,64}$/.test(String(t || ""));

async function loadLink(token) {
  if (!tokenOk(token)) return null;
  return db.oneOrNone(
    `select k.id, k.lead_id as "leadId", coalesce(k.church_id, l.church_id) as "churchId", lower(k.rep_email) as "repEmail",
            coalesce(ch.name, l.church_name, 'your church') as "churchName",
            case when k.lead_id is null then null else split_part(coalesce(r.full_name, ''), ' ', 1) end as "repFirstName",
            (select count(*)::int from sales_feedback_responses f where f.link_id = k.id) as answers
     from sales_feedback_links k
     left join sales_leads l on l.id = k.lead_id
     left join churches ch on ch.id = coalesce(k.church_id, l.church_id)
     left join sales_reps r on lower(r.email) = lower(k.rep_email)
     where k.token = $1`,
    [token]
  );
}

router.get("/:token", async (req, res) => {
  try {
    const link = await loadLink(req.params.token);
    if (!link) return res.status(404).json({ error: "This rating link is not valid. Ask your Churpay contact for a new one." });
    res.json({ churchName: link.churchName, repFirstName: link.repFirstName || null, full: link.answers >= MAX_ANSWERS_PER_LINK });
  } catch (err) {
    console.error("[public/feedback] load failed", err?.message || err);
    res.status(500).json({ error: "Could not open the rating form. Try again in a minute." });
  }
});

router.post("/:token", async (req, res) => {
  try {
    const link = await loadLink(req.params.token);
    if (!link) return res.status(404).json({ error: "This rating link is not valid. Ask your Churpay contact for a new one." });
    if (link.answers >= MAX_ANSWERS_PER_LINK) return res.status(409).json({ error: "This link has already collected its answers. Thank you." });
    const body = req.body || {};
    const role = ROLES.includes(String(body.role || "").toUpperCase()) ? String(body.role).toUpperCase() : null;
    const repRating = score(body.repRating, 1, 5);
    const churpayRating = score(body.churpayRating, 1, 5);
    const recommend = score(body.recommend, 0, 10);
    if (!role) return res.status(400).json({ error: "Choose who you are at the church." });
    if (repRating === undefined || churpayRating === undefined || recommend === undefined) return res.status(400).json({ error: "Ratings must be between 1 and 5, and 0 to 10 for recommending us." });
    if (churpayRating === null && repRating === null && recommend === null) return res.status(400).json({ error: "Give at least one rating." });
    const improve = text(body.improve, 1500);
    const wentWell = text(body.wentWell, 1500);
    const name = text(body.name, 80);

    await db.none(
      `insert into sales_feedback_responses (link_id, lead_id, church_id, rep_email, role, name, rep_rating, churpay_rating, recommend, improve, went_well)
       values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
      [link.id, link.leadId, link.churchId, link.repEmail, role, name, link.leadId ? repRating : null, churpayRating, recommend, improve, wentWell]
    );
    const summary = [
      repRating != null ? `rep ${repRating}/5` : null,
      churpayRating != null ? `Churpay ${churpayRating}/5` : null,
      recommend != null ? `recommend ${recommend}/10` : null,
    ].filter(Boolean).join(", ");
    if (link.leadId) await db.none(
      `insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'NOTE', $2, 'system')`,
      [link.leadId, `Rating from ${ROLE_LABEL[role].toLowerCase()}${name ? " " + name : ""}: ${summary}${improve ? " · improve: " + improve.slice(0, 240) : ""}`]
    );

    // A low score reaches the owner the same day, so it is fixed while the church still remembers why.
    const low = (repRating != null && repRating <= 3) || (churpayRating != null && churpayRating <= 3) || (recommend != null && recommend <= 6);
    const owner = String(process.env.SUPER_ADMIN_EMAIL || "").trim();
    if (low && owner) {
      sendEmail({ to: owner, ...buildBrandedInfoEmail({
        subject: `Low rating from ${link.churchName}`,
        recipientName: "there",
        headline: `${link.churchName} scored us ${summary}`,
        intro: improve ? `Where we can improve: "${improve.slice(0, 600)}"` : "They did not say where we can improve. Call them.",
        statusPill: "SALES · RATING",
        details: [["From", ROLE_LABEL[role] + (name ? ` · ${name}` : "")], [link.leadId ? "Rep" : "Asked by", link.repEmail]],
        actionLabel: "Open the CRM",
        actionUrl: `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/super/portal#crm/ratings`,
        webBaseUrl: "https://churpay.com",
      }) }).catch((err) => console.error("[public/feedback] alert email failed", err?.message || err));
    }
    res.status(201).json({ ok: true });
  } catch (err) {
    console.error("[public/feedback] save failed", err?.message || err);
    res.status(500).json({ error: "Could not save your answer. Try again in a minute." });
  }
});

export default router;
