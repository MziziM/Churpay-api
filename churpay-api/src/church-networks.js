// Networks (branches stage 4, founder 2026-09-24): separate Churpay churches under one head office. Head office sees
// totals per assembly, never member details; an assembly joins only by accepting an invite and can leave any time.
// The SQL for giving figures lives in routes.payments.js (it shares the Finance totals' rules).
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { createNotification } from "./notifications.js";

export const LEVY_BASES = Object.freeze(["TITHES_OFFERINGS", "ALL_GIVING"]);

function portalUrl() {
  return `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/beta.html#admin/network`;
}

export function monthStart(value) {
  const m = /^(\d{4})-(\d{2})/.exec(String(value || ""));
  if (m) return `${m[1]}-${m[2]}-01`;
  const now = new Date(Date.now() + 2 * 3600000);
  return `${now.getUTCFullYear()}-${String(now.getUTCMonth() + 1).padStart(2, "0")}-01`;
}

export function monthLabel(periodMonth) {
  return new Intl.DateTimeFormat("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" }).format(new Date(`${monthStart(periodMonth)}T00:00:00Z`));
}

const rand = (n) => `R${Number(n || 0).toLocaleString("en-ZA", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

/** The network a church heads, if any. */
export async function networkHeadedBy(churchId, client = db) {
  return client.oneOrNone(`select * from church_networks where head_church_id = $1`, [churchId]);
}

/** Email every admin of a church (and its contact address) and put the note in their app. Never throws. */
export async function notifyChurchAdmins(churchId, { subject, headline, intro, pill, details = [], notes = [], actionLabel = "Open Network" }) {
  try {
    const admins = await db.manyOrNone(
      `select m.id, lower(m.email) as email, m.full_name as name from members m
        where m.church_id = $1 and lower(coalesce(m.role, '')) = 'admin' and m.deleted_at is null
          and coalesce(m.account_type, 'PERSONAL') <> 'DEVICE' order by m.created_at limit 25`,
      [churchId]
    );
    const church = await db.oneOrNone(`select lower(contact_email) as email, contact_name from churches where id = $1`, [churchId]);
    await Promise.allSettled(admins.map((a) => createNotification({ churchId, memberId: a.id, type: "CHURCH_NETWORK", title: headline, body: intro, data: { kind: "network" }, sendPush: true, sendWhatsApp: false })));
    const seen = new Set();
    const people = [...admins, church?.email ? { email: church.email, name: church.contact_name } : null].filter((p) => p && p.email && p.email.includes("@") && !seen.has(p.email) && seen.add(p.email));
    for (const person of people) {
      const message = buildBrandedInfoEmail({ subject, recipientName: person.name || "Church admin", headline, intro, statusPill: pill, details, notes, actionLabel, actionUrl: portalUrl() });
      await sendEmail({ to: person.email, subject: message.subject, text: message.text, html: message.html, idempotencyKey: `network:${subject}:${person.email}` }).catch((err) =>
        console.error("[networks] email failed", err?.message || err)
      );
    }
  } catch (err) {
    console.error("[networks] notify failed", err?.message || err);
  }
}

export function levyStatementCopy({ networkName, churchName, periodMonth, basis, basisAmount, levyPct, levyAmount, status }) {
  const what = basis === "ALL_GIVING" ? "all giving" : "tithes and offerings";
  return {
    subject: `${networkName}: levy for ${monthLabel(periodMonth)} · ${churchName}`,
    headline: `${monthLabel(periodMonth)} levy`,
    intro: `${networkName} asks ${levyPct}% of ${what} each month. For ${monthLabel(periodMonth)}, ${churchName} received ${rand(basisAmount)} in ${what}, so the levy is ${rand(levyAmount)}.`,
    pill: status === "PAID" ? "PAID" : status === "WAIVED" ? "WAIVED" : "DUE",
    details: [["Month", monthLabel(periodMonth)], ["Basis", `${rand(basisAmount)} ${what}`], ["Levy", `${levyPct}% · ${rand(levyAmount)}`], ["Status", status === "PAID" ? "Paid" : status === "WAIVED" ? "Waived" : "Due"]],
    notes: ["Pay head office the way you usually do and quote your church name and the month. Head office marks it paid in Churpay."],
  };
}
