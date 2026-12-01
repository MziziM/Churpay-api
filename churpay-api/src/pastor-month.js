// The Pastor's month (founder 2026-10-21: "4 yes"): on the 1st, each church's pastors and main admins get last month in
// numbers by email (giving, Sunday attendance, people and what needs their eye), with a short WhatsApp once Meta has
// approved the pastor_month template. The main admin can switch it off under Reports › Reports sent out. Built from
// the same report as the portal's Pastor's view, so the email and the page never disagree.
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { buildPastorReport, reportAccess, reportPeriod, REPORT_SQL } from "./pastor-reports.js";
import { whatsappTemplateApproved } from "./visitor-followups.js";

const esc = (v) => String(v == null ? "" : v).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const rand = (v) => `R${Math.round(Number(v || 0)).toLocaleString("en-ZA").replace(/[,\s]/g, " ")}`;
const count = (v) => Math.round(Number(v || 0)).toLocaleString("en-ZA").replace(/[,\s]/g, " ");
const signed = (v) => (v == null ? "" : `${v > 0 ? "+" : ""}${String(v).replace(".", ",")}%`);
const PORTAL = () => `${String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "")}/admin/portal#reports`;
const SHORT_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const saDate = () => new Date(Date.now() + 2 * 3600e3);

/** Last full calendar month before `today` (YYYY-MM-DD): { from, to, label }. */
export function lastMonth(today) {
  const t = new Date(`${today}T12:00:00Z`);
  const first = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth() - 1, 1, 12));
  const last = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth(), 0, 12));
  return { from: first.toISOString().slice(0, 10), to: last.toISOString().slice(0, 10),
    label: first.toLocaleDateString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" }), key: first.toISOString().slice(0, 7) };
}

/** The lines under "Needs your eye", in the words the portal uses. */
export function attentionLines(report) {
  const out = [];
  for (const a of report.attention || []) {
    if (a.key === "quiet" && a.count) out.push(`${a.count} regular giver${a.count === 1 ? " has" : "s have"} gone quiet: nothing in 60 days (about ${rand(a.monthly)} a month between them).`);
    if (a.key === "missed" && a.count) out.push(`${a.count} ${a.count === 1 ? "person" : "people"} who came most weeks missed the last four Sundays${a.inGroup ? ` (${a.inGroup} in a group)` : ""}.`);
    if (a.key === "returned" && a.came) out.push(`${a.back} of ${a.came} first-timers came back (${Math.round((a.back / a.came) * 100)}%).`);
    if (a.key === "budget") out.push(`Budget: ${a.used}% of the budget to date spent${a.worst ? `; ${a.worst.category} is at ${a.worst.used}% of its budget to date` : ""}.`);
    if (a.key === "volunteers" && a.count) out.push(`${a.count} volunteer${a.count === 1 ? "" : "s"} served every Sunday: worth a rest.`);
  }
  return out;
}

// Colours are the new look's (founder 2026-12-01: "the colors are old"): teal bars and grey sub-lines, where the email
// still carried the old coral (#E07A5F bars, #A84B34 sub-lines).
/** The email: four figures, a six-month giving strip drawn with table cells (mail apps drop SVG), the attention list. */
export function buildPastorMonthEmail({ church, report, month, recipientName }) {
  const g = report.giving || {}, s = report.services || {}, p = report.people || {};
  const tiles = [
    ["Giving", rand(g.total), g.change != null ? `${signed(g.change)} on last year` : "nothing a year ago to compare"],
    ["A Sunday", count(s.average), s.change != null ? `${signed(s.change)} on the 12 weeks before` : "average in person"],
    ["People", count(p.everyone), p.new ? `+${count(p.new)} this month` : "on the church's list"],
    ["Givers", count(g.givers), g.firstTimeGivers ? `${count(g.firstTimeGivers)} gave for the first time` : "gave this month"],
  ];
  const tileHtml = `<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-collapse:separate;border-spacing:6px"><tr>${tiles.map(([k, v, sub]) =>
    `<td style="background:#F0F2F0;border-radius:12px;padding:12px 12px;vertical-align:top;width:25%"><div style="font-size:11px;color:#5B6360">${esc(k)}</div><div style="font-size:20px;font-weight:600;color:#121514;margin-top:2px">${esc(v)}</div><div style="font-size:11px;color:#5B6360;margin-top:4px">${esc(sub)}</div></td>`).join("")}</tr></table>`;
  const months = (g.months || []).slice(-6);
  const max = Math.max(1, ...months.map((m) => m.total));
  const bars = months.length ? `<div style="font-size:13px;font-weight:600;color:#121514;margin:18px 0 6px">Giving, last six months</div><table role="presentation" width="100%" cellpadding="0" cellspacing="0">${months.map((m) => {
    const w = m.total > 0 ? Math.max(2, Math.round((m.total / max) * 100)) : 0;
    const label = SHORT_MONTHS[Number(m.month.slice(5, 7)) - 1] || m.month;
    return `<tr><td style="width:42px;font-size:12px;color:#5B6360;padding:3px 0">${esc(label)}</td><td style="padding:3px 8px"><div style="background:#E1E4E1;border-radius:6px;height:12px;width:100%"><div style="background:#09A895;border-radius:6px;height:12px;width:${w}%"></div></div></td><td style="width:90px;text-align:right;font-size:12px;color:#121514;padding:3px 0">${esc(rand(m.total))}</td></tr>`;
  }).join("")}</table>` : "";
  const lines = attentionLines(report);
  if (!lines.length) lines.push("Nothing needs your eye this month: no regular giver has gone quiet and no regular has missed four Sundays.");
  const eye = lines.length ? `<div style="font-size:13px;font-weight:600;color:#121514;margin:18px 0 6px">Needs your eye</div><ul style="margin:0;padding-left:18px">${lines.map((l) => `<li style="font-size:13px;color:#121514;margin:4px 0">${esc(l)}</li>`).join("")}</ul>` : "";
  return buildBrandedInfoEmail({
    subject: `${church.name}: your month in numbers, ${month.label}`,
    recipientName,
    headline: `Pastor's month · ${month.label}`,
    intro: `${church.name} in numbers for ${month.label}. The full picture, with graphs and the people behind each number, is under Reports in the admin portal.`,
    extraHtml: tileHtml + bars + eye,
    extraText: [`Giving ${rand(g.total)} (${signed(g.change) || "no year before"}) · ${count(s.average)} a Sunday · ${count(p.everyone)} people`, ...lines],
    actionLabel: "Open Reports",
    actionUrl: PORTAL(),
    illustration: "church",
  });
}

const recipientsSql = `
  select m.id, m.full_name as "fullName", m.email, lower(m.role) as role
    from members m
   where m.church_id = $1 and m.deleted_at is null and lower(coalesce(m.role, '')) in ('admin', 'pastor')
     and nullif(trim(coalesce(m.email, '')), '') is not null
     and ($2::uuid is null or m.id = $2::uuid)
   order by m.created_at`;

/**
 * Builds last month's report for one church and emails it to its pastors and main admins (or only `onlyMemberId`).
 * Each person gets it once a month: pastor_report_sends remembers who had it, so a re-run or a second server is harmless.
 */
export async function sendPastorMonth({ churchId, onlyMemberId = null, sql = REPORT_SQL, force = false, today = saDate().toISOString().slice(0, 10), dispatchMessage = null, contentSidFor = null }) {
  const church = await db.oneOrNone(`select id, name, platform_fee_tier as tier from churches where id = $1`, [churchId]);
  if (!church) return { sent: 0, reason: "Church not found." };
  const month = lastMonth(today);
  const people = await db.any(recipientsSql, [churchId, onlyMemberId]);
  if (!people.length) return { sent: 0, reason: onlyMemberId ? "There is no email address on your account." : "No pastor or main admin with an email." };
  const access = reportAccess("admin", church.tier);
  access.sections = ["overview"]; // the email is the Pastor's view, on every plan
  const report = await buildPastorReport(db, { churchId, period: reportPeriod({ from: month.from, to: month.to }), access, sql });
  let sent = 0; const to = [];
  for (const person of people) {
    if (!force) {
      const first = await db.oneOrNone(
        `insert into pastor_report_sends (church_id, month, member_pk, channel) values ($1, $2, $3, 'EMAIL') on conflict do nothing returning id`,
        [churchId, month.key, person.id]);
      if (!first) continue;
    }
    const mail = buildPastorMonthEmail({ church, report, month, recipientName: String(person.fullName || "").split(" ")[0] });
    await sendEmail({ to: person.email, subject: mail.subject, html: mail.html, text: mail.text, idempotencyKey: `pastor-month:${churchId}:${month.key}:${person.id}${force ? `:${Date.now()}` : ""}` });
    sent += 1; to.push(person.email);
    // the short WhatsApp, only once Meta has approved the template (no SID, no message)
    if (!force && dispatchMessage && contentSidFor && contentSidFor("pastor_month") && (await whatsappTemplateApproved(contentSidFor("pastor_month")).catch(() => false))) {
      const g = report.giving || {}, s = report.services || {};
      const first = await db.oneOrNone(
        `insert into pastor_report_sends (church_id, month, member_pk, channel) values ($1, $2, $3, 'WHATSAPP') on conflict do nothing returning id`,
        [churchId, month.key, person.id]);
      if (first) {
        await dispatchMessage({ churchId, memberPk: person.id, templateKey: "pastor_month", preferredChannels: ["WHATSAPP"],
          vars: { churchName: church.name, month: month.label, giving: rand(g.total), attendance: count(s.average), people: count(report.people?.everyone) } }).catch(() => null);
      }
    }
  }
  return { sent, to, month: month.key };
}

/** The 1st of the month from 07:00: a few churches a run, until every church that wants it has had it. */
export async function runPastorMonthReports({ sql = REPORT_SQL, dispatchMessage = null, contentSidFor = null, now = saDate(), batch = 15 } = {}) {
  if (now.getUTCDate() !== 1 || now.getUTCHours() < 7) return { ok: true, skipped: true, reason: "not_the_first" };
  const month = lastMonth(now.toISOString().slice(0, 10));
  const due = await db.any(
    `select c.id from churches c
      where coalesce(c.active, true) and not coalesce(c.is_demo, false)
        and coalesce((c.admin_portal_settings->>'pastorMonthEmail')::boolean, true)
        and not exists (select 1 from pastor_report_sends s where s.church_id = c.id and s.month = $1 and s.channel = 'CHURCH')
      order by c.created_at limit $2`, [month.key, batch]);
  let churches = 0, sent = 0;
  for (const c of due) {
    await db.none(`insert into pastor_report_sends (church_id, month, member_pk, channel) values ($1, $2, null, 'CHURCH') on conflict do nothing`, [c.id, month.key]);
    try { const r = await sendPastorMonth({ churchId: c.id, sql, dispatchMessage, contentSidFor, today: now.toISOString().slice(0, 10) }); sent += r.sent || 0; churches += 1; }
    catch (err) { console.error("[pastor-month]", c.id, err?.message || err); }
  }
  return { ok: true, month: month.key, churches, sent };
}
