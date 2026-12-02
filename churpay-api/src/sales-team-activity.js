// What each rep logged in a period (Johannesburg days): one line per active rep, every logged contact newest first.
// Used by the owner's Team activity screen (/sales/activity) and the 18:00 team email.
import { db } from "./db.js";
import { sendEmail as defaultSendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail as defaultBranded } from "./email-branding.js";

const SALES_TIMEZONE = "Africa/Johannesburg";
// the church answered: an email reply (filed by the CRM mailbox, or logged by the rep) or a WhatsApp chat with their message in it
const REPLY = `coalesce((lower(a.actor_email) = 'system' and a.kind = 'EMAIL') or (a.kind = 'EMAIL' and a.outcome = 'REPLIED')
  or (a.kind = 'WHATSAPP' and exists (select 1 from jsonb_array_elements(case when jsonb_typeof(a.chat) = 'array' then a.chat else '[]'::jsonb end) m where m->>'from' = 'CHURCH')), false)`;

export function todayInJohannesburg(now = new Date()) {
  return new Date(now.getTime() + 2 * 3600 * 1000).toISOString().slice(0, 10);
}

// reactions on an entry (2026-10-19): who reacted with what, for the CRM's timeline and Team activity
export const REACTION_EMOJI = ["👍", "🔥", "🙏", "👏", "💪"];
export const REACTIONS_JSON = `coalesce((select json_agg(json_build_object('emoji', x.emoji, 'email', lower(x.email), 'name', coalesce(xr.full_name, x.email)) order by x.created_at)
    from sales_activity_reactions x left join sales_reps xr on lower(xr.email) = lower(x.email) where x.activity_id = a.id), '[]'::json)`;
export async function loadTeamActivity({ from, to, rep = "", q = "" } = {}) {
  const repFilter = String(rep || "").toLowerCase();
  const window = `a.created_at >= ($1::date::timestamp at time zone '${SALES_TIMEZONE}') and a.created_at < (($2::date + 1)::timestamp at time zone '${SALES_TIMEZONE}')`;
  const leadWindow = (col) => `${col} >= ($1::date::timestamp at time zone '${SALES_TIMEZONE}') and ${col} < (($2::date + 1)::timestamp at time zone '${SALES_TIMEZONE}')`;
  const params = [from, to];
  // a church's email reply filed by the CRM mailbox is logged by 'system': it counts for the rep who owns the church
  // (founder 2026-10-15: 'in team activity we have whatsapp sent only no reply even on emails')
  const who = `(case when lower(a.actor_email) = 'system' then lower(l.owner_email) else lower(a.actor_email) end)`;
  const repWhere = repFilter ? (params.push(repFilter), `${who} = $${params.length}`) : `(lower(a.actor_email) <> 'system' or (a.kind = 'EMAIL' and l.owner_email is not null))`;
  const shown = `${window} and ${repWhere} and a.kind <> 'STAGE' and (lower(a.actor_email) <> 'system' or a.kind = 'EMAIL')`;
  // a church's name to find in a rep's history (founder 2026-10-26: 'go back and see what they were working on'); only the
  // list of entries is filtered, with its own parameters (Postgres refuses a parameter a query does not use)
  const search = String(q || "").trim().slice(0, 80);
  const itemParams = search ? [...params, `%${search.replace(/[%_\\]/g, (c) => `\\${c}`)}%`] : params;
  const itemSearch = search ? ` and l.church_name ilike $${itemParams.length}` : "";
  const [items, counts, added, won, reps] = await Promise.all([
    db.any(
      `select a.id, a.kind, a.outcome, a.note, a.place, a.chat, a.created_at as "at", a.edited_at as "editedAt",
              l.id as "leadId", l.church_name as "churchName", l.stage, l.area,
              ${REPLY} as reply,
              ${who} as "repEmail", coalesce(r.full_name, ${who}) as "repName",
              (select count(*)::int from sales_activity_files f where f.activity_id = a.id and f.kind = 'PHOTO') as photos,
              (select count(*)::int from sales_activity_files f where f.activity_id = a.id and f.kind <> 'PHOTO') as voice,
              ${REACTIONS_JSON} as reactions
         from sales_activities a join sales_leads l on l.id = a.lead_id
         left join sales_reps r on lower(r.email) = ${who}
        where ${shown}${itemSearch}
        order by a.created_at desc limit 400`, itemParams),
    db.any(
      `select ${who} as email,
              count(*) filter (where a.kind = 'CALL')::int as calls,
              count(*) filter (where a.kind = 'CALL' and a.outcome = 'REACHED')::int as reached,
              count(*) filter (where a.kind = 'CALL' and a.outcome = 'NO_ANSWER')::int as "noAnswer",
              count(*) filter (where a.kind = 'WHATSAPP')::int as whatsapp,
              count(*) filter (where a.kind = 'EMAIL' and not ${REPLY})::int as emails,
              count(*) filter (where ${REPLY})::int as replies,
              count(*) filter (where a.kind = 'EMAIL' and ${REPLY})::int as "emailReplies",
              count(*) filter (where a.kind = 'VISIT')::int as visits,
              count(*) filter (where a.kind = 'DEMO')::int as demos,
              count(*) filter (where a.kind = 'NOTE')::int as notes,
              count(distinct a.lead_id)::int as churches
         from sales_activities a join sales_leads l on l.id = a.lead_id where ${shown} group by 1`, params),
    db.any(`select lower(l.created_by) as email, count(*)::int as n from sales_leads l where ${leadWindow("l.created_at")} group by 1`, [from, to]),
    db.any(`select lower(l.owner_email) as email, count(*)::int as n from sales_leads l where l.stage = 'WON' and ${leadWindow("l.won_at")} group by 1`, [from, to]),
    db.any(`select lower(r.email) as email, r.full_name as "fullName",
                   (select max(a.created_at) from sales_activities a where lower(a.actor_email) = lower(r.email) and a.kind <> 'STAGE') as "lastActivityAt"
              from sales_reps r where r.active is not false order by r.full_name`),
  ]);
  const by = (rows) => Object.fromEntries(rows.map((r) => [r.email, r]));
  const c = by(counts), ad = by(added), w = by(won);
  const people = reps.filter((r) => !repFilter || r.email === repFilter.toLowerCase());
  counts.forEach((r) => { if (!people.some((p) => p.email === r.email)) people.push({ email: r.email, fullName: r.email, lastActivityAt: null }); });
  const summary = people.map((p) => ({
    ...p,
    calls: c[p.email]?.calls || 0, reached: c[p.email]?.reached || 0, noAnswer: c[p.email]?.noAnswer || 0,
    whatsapp: c[p.email]?.whatsapp || 0, emails: c[p.email]?.emails || 0, replies: c[p.email]?.replies || 0, emailReplies: c[p.email]?.emailReplies || 0, visits: c[p.email]?.visits || 0,
    demos: c[p.email]?.demos || 0, notes: c[p.email]?.notes || 0, churches: c[p.email]?.churches || 0,
    leadsAdded: ad[p.email]?.n || 0, won: w[p.email]?.n || 0,
  }));
  return { from, to, rep: repFilter || null, summary, items, truncated: items.length >= 400 };
}

// ---- the owner's 18:00 email: each rep's day, so nobody has to open every church ----------------------------
const KIND_LABEL = { CALL: "Call", WHATSAPP: "WhatsApp", VISIT: "Visit", DEMO: "Demo", EMAIL: "Email", NOTE: "Note" };
const OUTCOME_LABEL = { REACHED: "answered", NO_ANSWER: "no answer" };
// a call is answered; a WhatsApp or email is sent, or the church replied
const outcomeLabel = (a) => (a.reply ? " · they replied" : a.outcome === "REACHED" && a.kind !== "CALL" ? " · sent" : OUTCOME_LABEL[a.outcome] ? ` · ${OUTCOME_LABEL[a.outcome]}` : "");
// what the line says: the rep's note, else the chat itself (their reply when there is one, else what was sent)
export function entryText(a) {
  if (a.note) return String(a.note);
  const chat = Array.isArray(a.chat) ? a.chat : [];
  const theirs = chat.filter((m) => m.from === "CHURCH");
  return (theirs.length ? theirs : chat).map((m) => m.text).join(" / ");
}
const portalBase = () => String(process.env.PUBLIC_WEB_BASE_URL || process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
const esc = (v) => String(v ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

export function repDayLine(r) {
  const bits = [
    r.calls ? `${plural(r.calls, "call", "calls")} (${r.reached} answered)` : "",
    r.whatsapp ? `${r.whatsapp} WhatsApp` : "",
    r.visits ? plural(r.visits, "visit", "visits") : "",
    r.demos ? plural(r.demos, "demo", "demos") : "",
    r.emails ? plural(r.emails, "email", "emails") : "",
    r.replies ? plural(r.replies, "reply", "replies") : "",
    r.leadsAdded ? plural(r.leadsAdded, "new lead", "new leads") : "",
    r.won ? `${r.won} won` : "",
  ].filter(Boolean);
  return bits.length ? `${bits.join(" · ")}${r.churches ? ` · ${plural(r.churches, "church", "churches")}` : ""}` : "Nothing logged today";
}

export function buildTeamDayEmail(data, { buildBrandedInfoEmail = defaultBranded, ownerName = "" } = {}) {
  const t = data.summary.reduce((a, r) => ({ calls: a.calls + r.calls, visits: a.visits + r.visits, demos: a.demos + r.demos, whatsapp: a.whatsapp + r.whatsapp, quiet: a.quiet + (repDayLine(r) === "Nothing logged today" ? 1 : 0) }), { calls: 0, visits: 0, demos: 0, whatsapp: 0, quiet: 0 });
  const headline = [t.calls ? plural(t.calls, "call", "calls") : "", t.whatsapp ? `${t.whatsapp} WhatsApp` : "", t.visits ? plural(t.visits, "visit", "visits") : "", t.demos ? plural(t.demos, "demo", "demos") : ""].filter(Boolean).join(", ") || "nothing logged";
  const time = (v) => new Date(v).toLocaleTimeString("en-ZA", { timeZone: SALES_TIMEZONE, hour: "2-digit", minute: "2-digit", hour12: false });
  const list = data.items.slice(0, 30).map((a) => `<tr><td style="padding:6px 10px 6px 0;color:#5B6360;font-size:13px;white-space:nowrap;vertical-align:top;">${esc(time(a.at))}</td><td style="padding:6px 0;font-size:13px;color:#121514;vertical-align:top;"><b>${esc(a.churchName)}</b> · ${esc(String(a.repName || "").split(" ")[0])}<br><span style="color:#5B6360;">${esc(KIND_LABEL[a.kind] || a.kind)}${outcomeLabel(a)}${a.photos ? ` · ${plural(a.photos, "photo", "photos")}` : ""}${a.voice ? " · voice note" : ""}${entryText(a) ? " · " + esc(entryText(a).slice(0, 140)) : ""}</span></td></tr>`).join("");
  const extraHtml = data.items.length
    ? `<p style="margin:0 0 6px;font-size:13px;font-weight:bold;color:#121514;">What happened</p><table cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;width:100%;">${list}</table>${data.items.length > 30 ? `<p style="margin:8px 0 0;font-size:12px;color:#5B6360;">And ${data.items.length - 30} more in Team activity.</p>` : ""}`
    : "";
  return buildBrandedInfoEmail({
    subject: `Your team today · ${headline}`,
    recipientName: String(ownerName || "").split(" ")[0] || "there",
    headline: "Your team today",
    intro: `${headline.charAt(0).toUpperCase() + headline.slice(1)} across the team${t.quiet ? `; ${plural(t.quiet, "rep logged", "reps logged")} nothing` : ""}.`,
    statusPill: "TEAM · " + new Date(`${data.from}T12:00:00+02:00`).toLocaleDateString("en-ZA", { timeZone: SALES_TIMEZONE, weekday: "long", day: "numeric", month: "long" }).toUpperCase(),
    details: data.summary.map((r) => [r.fullName, repDayLine(r)]),
    extraHtml,
    extraText: data.items.slice(0, 30).map((a) => `${time(a.at)} · ${a.churchName} · ${a.repName} · ${KIND_LABEL[a.kind] || a.kind}${outcomeLabel(a)}${entryText(a) ? " · " + entryText(a) : ""}`),
    notes: ["Open Team activity in the CRM for any other day, or to see one rep only."],
    actionLabel: "Open Team activity",
    actionUrl: `${portalBase()}/super/portal#crm/activity`,
    webBaseUrl: "https://churpay.com",
  });
}

// Sent once a day per owner (sales_digest_log row 'team-day:<email>'). Weekends send only when someone logged something.
export async function runTeamDayEmail({ sendEmail = defaultSendEmail, buildBrandedInfoEmail = defaultBranded, now = new Date() } = {}) {
  if (["0", "false", "no", "off"].includes(String(process.env.SALES_TEAM_EMAIL_ENABLED || "true").toLowerCase())) return { ok: true, skipped: true, sent: 0 };
  const day = todayInJohannesburg(now);
  let owners = [];
  try {
    owners = await db.manyOrNone(
      `select lower(c.email) as email, coalesce(r.full_name, '') as "fullName"
         from super_admin_credentials c left join sales_reps r on lower(r.email) = lower(c.email)
        where upper(coalesce(c.super_role, '')) = 'OWNER'`
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, reason: "not_migrated", sent: 0 };
    throw err;
  }
  if (!owners.length) return { ok: true, skipped: true, reason: "no_owner", sent: 0 };
  const data = await loadTeamActivity({ from: day, to: day });
  if (!data.summary.length) return { ok: true, skipped: true, reason: "no_reps", sent: 0 };
  const weekend = [0, 6].includes(new Date(`${day}T12:00:00+02:00`).getUTCDay());
  if (weekend && !data.items.length) return { ok: true, skipped: true, reason: "quiet_weekend", sent: 0 };
  let sent = 0;
  for (const owner of owners) {
    const claimed = await db.oneOrNone(
      `insert into sales_digest_log (recipient_email, digest_date, items) values ($1, $2::date, $3)
       on conflict (lower(recipient_email), digest_date) do nothing returning id`,
      [`team-day:${owner.email}`, day, data.items.length]
    );
    if (!claimed) continue;
    try {
      const mail = buildTeamDayEmail(data, { buildBrandedInfoEmail, ownerName: owner.fullName });
      await sendEmail({ to: owner.email, ...mail, idempotencyKey: `team-day:${owner.email}:${day}` });
      sent += 1;
    } catch (err) {
      await db.none(`delete from sales_digest_log where id = $1`, [claimed.id]).catch(() => {});
      console.error("[team-day] failed for", owner.email, err?.message || err);
    }
  }
  return { ok: true, sent, day };
}
