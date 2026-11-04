// Pastors' ideas for Churpay, logged in the CRM (founder 2026-11-04). The areas are the parts of Churpay a church sees;
// the client shows the same list (public/super/sales-crm.js IDEA_AREAS).
export const IDEA_AREAS = [
  ["GIVING", "Giving: online, QR and recurring"],
  ["APP", "Members' app"],
  ["PEOPLE", "People and families"],
  ["CHURCH_LIFE", "Services, check-in and events"],
  ["KIDS", "Children's church"],
  ["GROUPS", "Groups, care and prayer"],
  ["MESSAGES", "WhatsApp and messages"],
  ["FINANCE", "Finance, cash counts and reports"],
  ["KIOSK", "Door tablet"],
  ["PORTAL", "Admin portal in general"],
  ["SIGNUP", "Signing up and getting started"],
  ["PRICING", "Pricing and fees"],
  ["SUPPORT", "Support and training"],
  ["OTHER", "Something else"],
];
export const IDEA_WEIGHTS = ["NICE", "HELPS", "MUST"];
export const IDEA_STATUSES = ["NEW", "PLANNED", "DONE", "NOT_NOW"];
const AREA_KEYS = IDEA_AREAS.map(([k]) => k);

const clip = (v, max) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);

/** The idea as typed on the form, or null when there is none. Throws a message the rep can act on when half filled. */
export function ideaInput(raw) {
  if (!raw || typeof raw !== "object") return null;
  const idea = clip(raw.idea, 1500);
  const area = String(raw.area || "").toUpperCase();
  if (!idea && !area) return null;
  if (!AREA_KEYS.includes(area)) throw Object.assign(new Error("Choose where in Churpay the idea is for."), { status: 400 });
  if (!idea) throw Object.assign(new Error("Write what they suggested."), { status: 400 });
  const weight = IDEA_WEIGHTS.includes(String(raw.weight || "").toUpperCase()) ? String(raw.weight).toUpperCase() : "NICE";
  return { area, idea, saidBy: clip(raw.saidBy, 120) || null, weight };
}

export const IDEA_COLUMNS = `i.id, i.lead_id as "leadId", i.church_name as "churchName", i.area, i.idea, i.said_by as "saidBy", i.weight, i.status,
  i.rep_email as "repEmail", coalesce(r.full_name, i.rep_email) as "repName", lower(l.owner_email) as "leadOwnerEmail",
  i.status_at as "statusAt", i.created_at as "createdAt"`;
export const IDEA_FROM = `from sales_ideas i left join sales_reps r on lower(r.email) = lower(i.rep_email) left join sales_leads l on l.id = i.lead_id`;

/** Saves one idea (inside the caller's transaction when given one). */
export async function insertIdea(db, { lead, activityId = null, input, repEmail }) {
  return db.one(
    `insert into sales_ideas (lead_id, activity_id, church_name, area, idea, said_by, weight, rep_email) values ($1,$2,$3,$4,$5,$6,$7,$8) returning id`,
    [lead?.id || null, activityId, clip(lead?.churchName, 200), input.area, input.idea, input.saidBy, input.weight, repEmail]
  );
}
