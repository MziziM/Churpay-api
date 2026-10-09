// Money actions a staff member may take within a limit (founder 2026-10-09, batch 3: "everything money-related needs
// you personally"). The owner sets each person's limit in Admin › Staff access. Within it, the standby, accountant or
// HR person may mark an invoice paid, write one off, or pay a rep's commission month; each such approval is written
// to the audit log and emailed to the owner, and Today counts them. Over the limit: "ask the owner".
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const owners = () => String(process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || "super@churpay.com")
  .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
const rand = (c) => `R ${(Math.round(Number(c || 0)) / 100).toLocaleString("en-ZA", { minimumFractionDigits: 2 })}`;

export function withinLimit(amountCents, limitCents) {
  return Number(limitCents) > 0 && Number(amountCents) >= 0 && Number(amountCents) <= Number(limitCents);
}

// owner → allowed; staff → allowed within their limit, recorded and the owner told; otherwise {ok:false, error}
export async function delegatedApproval(db, req, { amountCents, what, targetType = null, targetId = null, detail = "" }) {
  const role = String(req.superAdmin?.superRole || "").toUpperCase();
  const email = String(req.superAdmin?.email || "").toLowerCase();
  if (role === "OWNER") return { ok: true, delegated: false };
  const staff = await db.oneOrNone(`select full_name as "fullName", approve_limit_cents as "limitCents" from company_staff where lower(email) = $1 and active = true`, [email]).catch(() => null);
  if (!staff || !withinLimit(amountCents, staff.limitCents)) {
    return { ok: false, status: 403, error: staff && Number(staff.limitCents) > 0
      ? `That is ${rand(amountCents)}; you may approve up to ${rand(staff.limitCents)}. Ask the owner.`
      : "The owner has not given you an approval limit. Ask the owner." };
  }
  await db.none(
    `insert into super_audit_logs (actor_email, actor_role, action, target_type, target_id, metadata) values ($1, $2, 'delegated.approval', $3, $4, $5::jsonb)`,
    [email, role, targetType, targetId, JSON.stringify({ what, amountCents, detail, limitCents: staff.limitCents })]).catch(() => {});
  const mail = buildBrandedInfoEmail({
    subject: `${staff.fullName || email} approved: ${what} (${rand(amountCents)})`, recipientName: "Churpay", headline: what,
    intro: `${staff.fullName || email} approved this within their limit of ${rand(staff.limitCents)}.${detail ? ` ${detail}` : ""}`,
    statusPill: "APPROVED BY STAFF", notes: ["Every approval by staff is on your Today for seven days and in Admin › Audit."] });
  for (const to of owners()) await sendEmail({ to, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `delegated:${targetId || what}:${Date.now()}` }).catch(() => {});
  return { ok: true, delegated: true };
}
