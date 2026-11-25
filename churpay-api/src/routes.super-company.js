// The Company tab (founder 2026-10-08: "business values, mission and vision … everything that is needed for a company"
// → "build all but i should be able to edit"): who Churpay is (mission, vision, values), the company record (CIPC, SARS,
// POPIA, PAIA, B-BBEE, insurance, trademark … each with its number, document and renewal, which becomes an HR ›
// Deadlines line), policies the team reads and accepts, goals measured from the live numbers, and the owners and board
// (directors, shares, minutes and resolutions). The owner edits everything. Everyone on the team reads who we are and
// accepts published policies from their own page (/company/me).
import { planResponse } from "./plan-fragment.js";
import express from "express";
import { readFileSync } from "node:fs";
import { createMoney } from "./routes.super-finance.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";

const TZ = "Africa/Johannesburg";
const PLAN = JSON.parse(readFileSync(new URL("./data/finance-plan.json", import.meta.url), "utf8"));
// the launch plan (founder 2026-10-15: 'add launch on crm' → 'please move launch to company not crm'):
// brand/documents/launch-plan-2027.src.html built into src/data; owner only, never a public link
const LAUNCH_PLAN = readFileSync(new URL("./data/launch-plan.html", import.meta.url), "utf8");
// brand/documents/share-raise-plan.src.html, the same way (founder 2026-10-17: 'share raise is not in my company')
const SHARE_RAISE_PLAN = readFileSync(new URL("./data/share-raise-plan.html", import.meta.url), "utf8");
// brand/documents/strategy-generations.src.html, the same way (founder 2026-10-22: 'strategy … for generations to generations')
const STRATEGY_PLAN = readFileSync(new URL("./data/strategy-plan.html", import.meta.url), "utf8");
// brand/documents/cp-bank-future.src.html, the same way (founder 2026-11-25: 'in cp bank lets create website like lesaka
// but showing our future' → a page inside the owner portal, private): CP Bank as it is meant to stand in year five
const CP_BANK_FUTURE = readFileSync(new URL("./data/cp-bank-future.html", import.meta.url), "utf8");
// brand/documents/nevermiss-campaign.src.html, shown in Growth › Social (founder 2026-10-25: 'remove old social and add
// nevermiss campaign'; it replaced the 90-day social plan), owner only
const SOCIAL_PLAN = readFileSync(new URL("./data/social-plan.html", import.meta.url), "utf8");
// brand/documents/brand-identity-brief.src.html, shown in Growth › Brand (founder 2026-10-27); it carries the bank vision, owner only
const BRAND_BRIEF = readFileSync(new URL("./data/brand-brief.html", import.meta.url), "utf8");
const MAX_FILE_BYTES = 5 * 1024 * 1024;
export const ITEM_STATUSES = Object.freeze({ TODO: "Fill in", DONE: "In place", NOT_YET: "Not yet", NOT_NEEDED: "Not needed" });
export const GOAL_MEASURES = Object.freeze({ PAYING_CHURCHES: "Paying churches", LIVE_CHURCHES: "Live churches (gave online in 30 days)", INCOME: "Churpay income this year (R)", CUSTOM: "Something else (you update it)" });
export const PEOPLE_ROLES = Object.freeze({ DIRECTOR: "Director", SHAREHOLDER: "Shareholder", DIRECTOR_SHAREHOLDER: "Director and shareholder", SECRETARY: "Company secretary", AUDITOR: "Auditor or accounting officer" });
export const MINUTE_KINDS = Object.freeze({ BOARD: "Board meeting", SHAREHOLDERS: "Shareholders' meeting", RESOLUTION: "Written resolution" });
const DEADLINE_KINDS = ["SARS", "CIPC", "LEASE", "INSURANCE", "RENEWAL", "OTHER"];
const TEAM_ROLES = ["OWNER", "SALES", "ACCOUNTANT", "HR", "STANDBY", "SUPPORT"];

class Failure extends Error { constructor(status, message) { super(message); this.status = status; } }
const failure = (status, message) => new Failure(status, message);
const text = (v, max = 300) => String(v ?? "").trim().slice(0, max);
const isDate = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v || ""));
const uuid = (v) => { if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || ""))) throw failure(400, "Invalid record reference."); return String(v); };
const wrap = (fn) => async (req, res) => {
  try { await fn(req, res); } catch (e) {
    if (e?.code === "42P01") return res.status(503).json({ error: "The Company tab is being set up. Run migrations and retry." });
    if (e instanceof Failure) return res.status(e.status).json({ error: e.message });
    console.error("[super/company]", e?.message || e, e?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
};
function decodeFile(input) {
  const m = /^data:([^;]+);base64,(.+)$/.exec(String(input?.data || ""));
  if (!m) throw failure(400, "The file did not arrive. Choose it again.");
  const bytes = Buffer.from(m[2], "base64");
  if (!bytes.length) throw failure(400, "The file is empty.");
  if (bytes.length > MAX_FILE_BYTES) throw failure(400, "Files must be 5 MB or smaller.");
  return { mime: text(m[1], 100) || "application/octet-stream", bytes, name: text(input?.name, 160) || "file" };
}
function thisYear(now = new Date()) { return Number(new Date(now.toLocaleString("en-US", { timeZone: TZ })).getFullYear()); }

// values: up to eight, each a title and a line; an icon from a short list so nothing odd reaches the page
const ICONS = ["shield-check", "gift", "calendar-check", "building-church", "heart-handshake", "users", "star", "bulb", "scale", "clock", "target-arrow", "pray"];
export function cleanValues(list) {
  return (Array.isArray(list) ? list : []).map((v) => ({ title: text(v?.title, 60), text: text(v?.text, 280), icon: ICONS.includes(v?.icon) ? v.icon : "star" }))
    .filter((v) => v.title).slice(0, 8);
}
// how far a goal has come, 0–100
export function goalProgress(current, target) {
  const t = Number(target), c = Number(current);
  if (!Number.isFinite(t) || t <= 0 || !Number.isFinite(c)) return 0;
  return Math.max(0, Math.min(100, Math.round((c / t) * 100)));
}
// each owner's share of the company, from the share counts
export function sharePercents(people) {
  const holders = people.filter((p) => !p.leftOn && Number(p.shares) > 0);
  const total = holders.reduce((a, p) => a + Number(p.shares), 0);
  return people.map((p) => ({ ...p, percent: total && !p.leftOn ? Math.round((Number(p.shares || 0) / total) * 1000) / 10 : 0 }));
}

// The dates that follow from the financial year end ("MM-DD"), each the next one on or after today: the first provisional
// tax payment (end of the sixth month of the year), the second (the year end itself), the annual financial statements
// (six months after the year end) and the company tax return (twelve months after it). SARS moves a due date that falls
// on a weekend; the owner can still change any date by hand.
const pad = (n) => String(n).padStart(2, "0");
const iso = (y, m, d) => `${y}-${pad(m)}-${pad(d)}`;
const lastDay = (y, m) => new Date(Date.UTC(y, m, 0)).getUTCDate();
function endOfMonthAfter(y, m, add) { const t = (m - 1) + add; const ny = y + Math.floor(t / 12), nm = (t % 12) + 1; return iso(ny, nm, lastDay(ny, nm)); }
export function taxDates(yearEnd, today = new Date().toISOString().slice(0, 10)) {
  const m = /^(\d{2})-(\d{2})$/.exec(String(yearEnd || "")); if (!m) return null;
  const mm = Number(m[1]), dd = Number(m[2]);
  if (mm < 1 || mm > 12 || dd < 1 || dd > lastDay(2024, mm)) return null;
  // a year ending on 28 February ends on the last day of February, the 29th in a leap year
  const fye = (y) => iso(y, mm, mm === 2 && dd >= 28 ? lastDay(y, 2) : Math.min(dd, lastDay(y, mm)));
  const ty = Number(today.slice(0, 4));
  const next = (make) => { for (let y = ty - 2; y <= ty + 3; y += 1) { const d = make(y); if (d >= today) return d; } return make(ty + 1); };
  return {
    yearEnd: next(fye),
    IRP6_1: next((y) => endOfMonthAfter(y, mm, 6)),
    IRP6_2: next(fye),
    AFS: next((y) => endOfMonthAfter(y, mm, 6)),
    ITR14: next((y) => endOfMonthAfter(y, mm, 12)),
  };
}
const OWNER_EMAILS = () => String(process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || "super@churpay.com")
  .split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
const APP_BASE = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");

export async function loadGoals(db, year) {
  const { money } = createMoney(db);
  const goals = await db.any(`select id, year, title, measure, target::float as target, current_value::float as "currentValue", unit, owner_name as "ownerName",
    to_char(due_on, 'YYYY-MM-DD') as "dueOn", note, sort from company_goals where year = $1 order by sort, created_at`, [year]);
  const need = new Set(goals.map((g) => g.measure));
  const live = {};
  if (need.has("PAYING_CHURCHES")) live.PAYING_CHURCHES = (await db.one(
    `select count(distinct s.church_id)::int as n from church_subscriptions s join churches c on c.id = s.church_id
     where coalesce(c.is_demo, false) = false and upper(s.status) = 'ACTIVE' and s.plan_code ~ '^(GROWTH|CHURCH_PLUS)'`).catch(() => ({ n: 0 }))).n;
  if (need.has("LIVE_CHURCHES")) live.LIVE_CHURCHES = (await db.one(
    `select count(distinct t.church_id)::int as n from transactions t join churches c on c.id = t.church_id left join payment_intents pi on pi.id = t.payment_intent_id
     where coalesce(c.is_demo, false) = false and t.provider in ('paystack', 'payfast') and upper(coalesce(pi.status, 'PAID')) in ('PAID', 'CONFIRMED')
       and upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), 'DIRECT_APP')) not in ('CHURPAY_GROWTH_SUBSCRIPTION', 'EVENT_TICKET')
       and t.created_at >= now() - interval '30 days'`).catch(() => ({ n: 0 }))).n;
  if (need.has("INCOME") && year === thisYear()) {
    const month = new Date(new Date().toLocaleString("en-US", { timeZone: TZ })).getMonth() + 1;
    const months = Array.from({ length: month }, (_, k) => `${year}-${String(k + 1).padStart(2, "0")}`);
    const rows = await money(months).catch(() => []);
    live.INCOME = Math.round(rows.reduce((a, r) => a + Number(r.income?.total || 0), 0) / 100);
  }
  return goals.map((g) => {
    const current = g.measure === "CUSTOM" ? g.currentValue : (live[g.measure] ?? g.currentValue ?? 0);
    return { ...g, current, progress: goalProgress(current, g.target), liveMeasure: g.measure !== "CUSTOM" };
  });
}
// what the Company tab adds to Today: record lines still to fill in, policies people have not accepted after three days,
// goals behind pace, staff reviews that are due and supplier notice dates are already HR deadlines
export async function companyToday(db, now = new Date()) {
  const [todo, waiting, reviews] = await Promise.all([
    db.one(`select count(*)::int as n from company_record_items where status = 'TODO' and section in ('RECORD', 'OWNERS')`).catch(() => ({ n: 0 })),
    db.one(`select count(*)::int as n from company_policies p
      cross join (select lower(r.email) as email from sales_reps r where r.active = true and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
                  union select lower(email) from company_staff where active = true) m
      where p.status = 'PUBLISHED' and p.published_at < now() - interval '3 days'
        and not exists (select 1 from company_policy_acceptances a where a.policy_id = p.id and a.version = p.version and a.email = m.email)`).catch(() => ({ n: 0 })),
    db.one(`select count(*)::int as n from team_pay_employees e where e.status = 'ACTIVE' and coalesce(e.role_title, '') <> 'CEO' -- the owner does not review himself
      and coalesce((select r.next_review_on from team_reviews r where r.employee_id = e.id order by r.held_on desc limit 1),
                   coalesce(e.start_date, e.created_at::date) + interval '3 months')::date <= current_date`).catch(() => ({ n: 0 })),
  ]);
  const year = Number(new Date(now.toLocaleString("en-US", { timeZone: TZ })).getFullYear());
  const behind = (await loadGoals(db, year).catch(() => [])).filter((g) => goalBehind(g, now)).map((g) => g.title);
  return { recordTodo: todo.n, policyWaiting: waiting.n, reviewsDue: reviews.n, goalsBehind: behind };
}

// a live-counted goal is behind when it is under 80% of where an even pace through the year (or to its date) would be
export function goalBehind(g, today = new Date()) {
  if (!g.liveMeasure || !(Number(g.target) > 0)) return false;
  const start = new Date(Date.UTC(g.year, 0, 1)), end = g.dueOn ? new Date(`${g.dueOn}T23:59:59Z`) : new Date(Date.UTC(g.year, 11, 31, 23, 59, 59));
  const share = Math.max(0, Math.min(1, (today - start) / (end - start)));
  return share > 0.1 && Number(g.current || 0) < 0.8 * share * Number(g.target);
}

export function createCompanyRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const requireTeam = requireSuperRole(...TEAM_ROLES);
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();

  const ITEM_COLUMNS = `i.id, i.key, i.section, i.title, i.detail, i.why, i.status, i.reference, i.held_with as "heldWith",
    to_char(case when i.section = 'SUPPLIER' then i.renews_on else coalesce(d.due_on, i.renews_on) end, 'YYYY-MM-DD') as "renewsOn",
    to_char(d.due_on, 'YYYY-MM-DD') as "noticeBy", i.deadline_kind as "deadlineKind", i.deadline_id as "deadlineId", i.note, i.sort, i.notice_days as "noticeDays", i.cost_cents as "costCents", i.cost_period as "costPeriod",
    i.updated_at as "updatedAt", (select count(*)::int from company_files f where f.owner_kind = 'ITEM' and f.owner_id = i.id) as files`;
  const POLICY_COLUMNS = `p.id, p.title, p.summary, p.body, p.status, p.version, p.published_at as "publishedAt", p.sort, p.updated_at as "updatedAt"`;

  // who should accept published policies: the active reps and staff (the owner writes them). The owner's own sign-ins
  // sit in sales_reps for the CRM, so a rep counts only when they sign in as SALES
  const team = () => db.any(
    `select lower(r.email) as email, r.full_name as "fullName", 'SALES' as role from sales_reps r
     where r.active = true and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
     union select lower(email), full_name, role from company_staff where active = true`).catch(() => []);
  // tell people a policy is waiting for them, by email, each person once per version
  async function tellTeam(policy, people, changed) {
    let sent = 0;
    for (const m of people) {
      const page = m.role === "SALES" ? "/super/sales" : "/super/team";
      const mail = buildBrandedInfoEmail({
        subject: changed ? `Policy changed: ${policy.title}` : `New policy to read: ${policy.title}`,
        recipientName: m.fullName || "there",
        headline: policy.title,
        intro: `${changed ? "A Churpay policy has changed" : "There is a Churpay policy for you to read"}${policy.summary ? `: ${policy.summary}` : "."} Open your Churpay page, go to Account, then Policies, and press Read and accept.`,
        statusPill: changed ? "CHANGED" : "TO READ",
        actionLabel: "Open my Churpay page",
        actionUrl: `${APP_BASE()}${page}`,
      });
      try { await sendEmail({ to: m.email, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `policy:${policy.id}:v${policy.version}:${m.email}:${Date.now() - (Date.now() % 3600000)}` }); sent += 1; }
      catch (err) { console.error("[super/company] policy email", m.email, err?.message || err); }
    }
    return sent;
  }



  // suggestions from the plan chosen in Finance › Plan vs actual: where it says Churpay is at December
  async function planSuggestions(year) {
    const s = await db.oneOrNone(`select plan_path as "planPath", plan_rate as "planRate" from finance_settings where id = 1`).catch(() => null);
    const plan = PLAN.plans[`${s?.planPath || "P"}${s?.planRate || "10"}`] || PLAN.plans.P10;
    const dec = (plan?.rows || []).find((r) => r.month === `${year}-12`);
    const inYear = (plan?.rows || []).filter((r) => String(r.month).startsWith(`${year}-`));
    if (!dec) return [];
    return [
      { title: `${dec.paying} paying churches by December ${year}`, measure: "PAYING_CHURCHES", target: dec.paying },
      { title: `${dec.churches} live churches by December ${year}`, measure: "LIVE_CHURCHES", target: dec.churches },
      { title: `R ${Math.round(inYear.reduce((a, r) => a + Number(r.revenue || 0), 0)).toLocaleString("en-ZA")} income in ${year}`, measure: "INCOME", target: Math.round(inYear.reduce((a, r) => a + Number(r.revenue || 0), 0)) },
    ];
  }

  // the services Churpay pays for again and again (Finance › Costs, repeating), not yet on the supplier list
  async function supplierSuggestions(items) {
    const have = new Set(items.filter((i) => i.section === "SUPPLIER").map((i) => String(i.title).toLowerCase()));
    const rows = await db.any(`select distinct on (lower(description)) description, supplier, amount_cents as "amountCents", yearly from finance_entries
      where kind = 'COST' and recurring = true and (end_month is null or end_month >= date_trunc('month', now())::date) order by lower(description), spent_on desc`).catch(() => []);
    return rows.filter((r) => !have.has(String(r.description).toLowerCase())).slice(0, 20);
  }

  // ---- everything for the owner's tab ----
  router.get("/company/launch-plan", requireOwner, (req, res) => res.json(planResponse(LAUNCH_PLAN, req)));
  router.get("/company/share-raise-plan", requireOwner, (req, res) => res.json(planResponse(SHARE_RAISE_PLAN, req)));
  router.get("/company/strategy-plan", requireOwner, (req, res) => res.json(planResponse(STRATEGY_PLAN, req)));
  router.get("/company/cp-bank-future", requireOwner, (req, res) => res.json(planResponse(CP_BANK_FUTURE, req)));
  router.get("/growth/social-plan", requireOwner, (req, res) => res.json(planResponse(SOCIAL_PLAN, req)));
  router.get("/growth/brand-brief", requireOwner, (req, res) => res.json(planResponse(BRAND_BRIEF, req)));
  router.get("/company", requireOwner, wrap(async (req, res) => {
    const year = Number(req.query.year) >= 2024 && Number(req.query.year) <= 2100 ? Number(req.query.year) : thisYear();
    const [identity, items, policies, acceptances, people, minutes, members, goals, suggestions] = await Promise.all([
      db.oneOrNone(`select mission, vision, values, values_line as "valuesLine", year_end as "yearEnd", approved_at as "approvedAt", values_approved_at as "valuesApprovedAt", updated_at as "updatedAt" from company_identity where id = 1`),
      db.any(`select ${ITEM_COLUMNS} from company_record_items i left join company_deadlines d on d.id = i.deadline_id order by i.section, i.sort, i.created_at`),
      db.any(`select ${POLICY_COLUMNS} from company_policies p order by (p.status = 'RETIRED'), p.sort, p.created_at`),
      db.any(`select a.policy_id as "policyId", a.version, a.email, a.accepted_at as "acceptedAt" from company_policy_acceptances a`),
      db.any(`select id, role, full_name as "fullName", email, shares, share_class as "shareClass", to_char(appointed_on, 'YYYY-MM-DD') as "appointedOn",
              to_char(left_on, 'YYYY-MM-DD') as "leftOn", note from company_people order by left_on nulls first, full_name`),
      db.any(`select m.id, m.kind, to_char(m.held_on, 'YYYY-MM-DD') as "heldOn", m.title, m.attendees, m.body, m.decisions, m.created_by as "createdBy",
              (select count(*)::int from company_files f where f.owner_kind = 'MINUTE' and f.owner_id = m.id) as files
              from company_minutes m order by m.held_on desc, m.created_at desc`),
      team(),
      loadGoals(db, year),
      planSuggestions(year),
    ]);
    const incidents = await db.any(`select id, title, to_char(happened_on, 'YYYY-MM-DD') as "happenedOn", to_char(found_on, 'YYYY-MM-DD') as "foundOn", what_happened as "whatHappened",
      data_affected as "dataAffected", people_affected as "peopleAffected", reported_by as "reportedBy", to_char(regulator_told_on, 'YYYY-MM-DD') as "regulatorToldOn",
      to_char(people_told_on, 'YYYY-MM-DD') as "peopleToldOn", actions, status, created_at as "createdAt" from company_incidents order by (status = 'OPEN') desc, found_on desc, created_at desc`).catch(() => []);
    const policyRows = policies.map((p) => {
      const accepted = acceptances.filter((a) => a.policyId === p.id && a.version === p.version);
      const done = new Set(accepted.map((a) => a.email));
      return { ...p, accepted: accepted.length, waiting: p.status === "PUBLISHED" ? members.filter((m) => !done.has(m.email)).map((m) => m.fullName || m.email) : [] };
    });
    res.json({
      identity, year, goals, suggestions, team: members.length, incidents, taxDates: taxDates(identity?.yearEnd),
      record: items.filter((i) => i.section === "RECORD"), owners: items.filter((i) => i.section === "OWNERS"), suppliers: items.filter((i) => i.section === "SUPPLIER"),
      supplierSuggestions: await supplierSuggestions(items), documents: await db.any(`select d.id, d.title, d.category, d.description, d.link, d.shared, d.sort, d.updated_at as "updatedAt",
        (select count(*)::int from company_files f where f.owner_kind = 'DOC' and f.owner_id = d.id) as files from company_documents d order by d.category, d.sort, d.title`).catch(() => []),
      policies: policyRows, people: sharePercents(people), minutes,
      statuses: ITEM_STATUSES, measures: GOAL_MEASURES, roles: PEOPLE_ROLES, minuteKinds: MINUTE_KINDS, icons: ICONS,
    });
  }));

  // ---- who we are ----
  router.patch("/company/identity", requireOwner, wrap(async (req, res) => {
    const b = req.body || {};
    const mission = text(b.mission, 600), vision = text(b.vision, 600), values = cleanValues(b.values), valuesLine = text(b.valuesLine, 200);
    if (!mission || !vision) throw failure(400, "Write the mission and the vision.");
    if (!values.length) throw failure(400, "Keep at least one value.");
    await db.none(`insert into company_identity (id, mission, vision, values, values_line, approved_at, values_approved_at, updated_by, updated_at) values (1, $1, $2, $3::jsonb, $5, now(), now(), $4, now())
                   on conflict (id) do update set mission = excluded.mission, vision = excluded.vision, values = excluded.values, values_line = excluded.values_line,
                   approved_at = now(), values_approved_at = now(), updated_by = excluded.updated_by, updated_at = now()`,
      [mission, vision, JSON.stringify(values), actor(req), valuesLine]);
    res.json({ ok: true });
  }));

  // the financial year end: the provisional tax, statements and tax return dates follow from it, each a yearly deadline
  router.patch("/company/year-end", requireOwner, wrap(async (req, res) => {
    const yearEnd = String(req.body?.yearEnd || "");
    const dates = taxDates(yearEnd);
    if (!dates) throw failure(400, "Choose the day and month the financial year ends.");
    await db.tx(async (t) => {
      await t.none(`update company_identity set year_end = $1, updated_by = $2, updated_at = now() where id = 1`, [yearEnd, actor(req)]);
      for (const key of ["IRP6_1", "IRP6_2", "AFS", "ITR14"]) {
        const item = await t.oneOrNone(`update company_record_items set renews_on = $2, updated_by = $3, updated_at = now() where key = $1 returning id`, [key, dates[key], actor(req)]);
        if (item) await syncDeadline(t, item.id);
      }
    });
    res.json({ ok: true, dates });
  }));

  // ---- data incidents (POPIA): anyone on the team reports one; the owner records who was told and what was done ----
  function incidentInput(b, current = {}) {
    const has = (k) => Object.prototype.hasOwnProperty.call(b, k);
    const title = has("title") ? text(b.title, 160) : current.title; if (!title) throw failure(400, "Say in a few words what happened.");
    const date = (k) => (has(k) ? (isDate(b[k]) ? b[k] : null) : current[k] || null);
    const people = has("peopleAffected") ? (b.peopleAffected === "" || b.peopleAffected == null ? null : Math.max(0, Math.trunc(Number(b.peopleAffected) || 0))) : current.peopleAffected ?? null;
    return { title, happenedOn: date("happenedOn"), foundOn: date("foundOn"), whatHappened: has("whatHappened") ? text(b.whatHappened, 4000) : current.whatHappened || "",
      dataAffected: has("dataAffected") ? text(b.dataAffected, 600) : current.dataAffected || "", peopleAffected: people,
      regulatorToldOn: date("regulatorToldOn"), peopleToldOn: date("peopleToldOn"), actions: has("actions") ? text(b.actions, 4000) : current.actions || "",
      status: ["OPEN", "CLOSED"].includes(b.status) ? b.status : current.status || "OPEN" };
  }
  router.post("/company/incidents", requireTeam, wrap(async (req, res) => {
    const v = incidentInput(req.body || {});
    const row = await db.one(`insert into company_incidents (title, happened_on, found_on, what_happened, data_affected, people_affected, reported_by)
      values ($1, $2, coalesce($3, current_date), nullif($4,''), nullif($5,''), $6, $7) returning id`,
      [v.title, v.happenedOn, v.foundOn, v.whatHappened, v.dataAffected, v.peopleAffected, actor(req)]);
    res.status(201).json({ id: row.id });
    // the owner hears at once; POPIA asks for the regulator and the people affected to be told as soon as possible
    if (String(req.superAdmin?.superRole || "").toUpperCase() !== "OWNER") {
      const mail = buildBrandedInfoEmail({ subject: `Data incident reported: ${v.title}`, recipientName: "Churpay", headline: v.title,
        intro: `${actor(req)} reported a possible data incident. Open Company › Record in the owner portal to record who was told and what was done.`,
        statusPill: "DATA INCIDENT", details: [["What happened", v.whatHappened || "Not written"], ["Data", v.dataAffected || "Not written"]],
        notes: ["POPIA: tell the Information Regulator and the people affected as soon as reasonably possible, unless their identity cannot be established."] });
      for (const to of OWNER_EMAILS()) await sendEmail({ to, subject: mail.subject, text: mail.text, html: mail.html, idempotencyKey: `incident:${row.id}:${to}` }).catch((err) => console.error("[super/company] incident email", err?.message || err));
    }
  }));
  router.patch("/company/incidents/:id", requireOwner, wrap(async (req, res) => {
    const current = await db.oneOrNone(`select title, to_char(happened_on, 'YYYY-MM-DD') as "happenedOn", to_char(found_on, 'YYYY-MM-DD') as "foundOn", what_happened as "whatHappened",
      data_affected as "dataAffected", people_affected as "peopleAffected", to_char(regulator_told_on, 'YYYY-MM-DD') as "regulatorToldOn", to_char(people_told_on, 'YYYY-MM-DD') as "peopleToldOn",
      actions, status from company_incidents where id = $1`, [uuid(req.params.id)]);
    if (!current) throw failure(404, "That incident was not found.");
    const v = incidentInput(req.body || {}, current);
    await db.none(`update company_incidents set title = $2, happened_on = $3, found_on = coalesce($4, found_on), what_happened = nullif($5,''), data_affected = nullif($6,''), people_affected = $7,
      regulator_told_on = $8, people_told_on = $9, actions = nullif($10,''), status = $11, closed_at = case when $11 = 'CLOSED' then coalesce(closed_at, now()) else null end, updated_at = now() where id = $1`,
      [req.params.id, v.title, v.happenedOn, v.foundOn, v.whatHappened, v.dataAffected, v.peopleAffected, v.regulatorToldOn, v.peopleToldOn, v.actions, v.status]);
    res.json({ ok: true });
  }));

  // ---- the company record (and the owners' documents) ----
  async function syncDeadline(t, itemId) {
    const i = await t.one(`select id, section, title, to_char(case when section = 'SUPPLIER' and notice_days is not null then renews_on - notice_days else renews_on end, 'YYYY-MM-DD') as "renewsOn",
      deadline_kind as kind, deadline_id as "deadlineId" from company_record_items where id = $1`, [itemId]);
    // a supplier's contract: the deadline is the last day to give notice (or decide to renew)
    if (i.section === "SUPPLIER") { i.title = `Give notice or renew: ${i.title}`; i.kind = "RENEWAL"; }
    if (!i.renewsOn) {
      if (i.deadlineId) { await t.none(`delete from company_deadlines where id = $1`, [i.deadlineId]); await t.none(`update company_record_items set deadline_id = null where id = $1`, [i.id]); }
      return;
    }
    const kind = DEADLINE_KINDS.includes(i.kind) ? i.kind : "RENEWAL";
    if (i.deadlineId && (await t.oneOrNone(`select 1 from company_deadlines where id = $1`, [i.deadlineId]))) {
      await t.none(`update company_deadlines set title = $2, kind = $3, due_on = $4, done_at = null where id = $1`, [i.deadlineId, i.title, kind, i.renewsOn]);
    } else {
      const d = await t.one(`insert into company_deadlines (title, kind, due_on, repeat, remind_days, note) values ($1, $2, $3, 'YEARLY', 30, 'From Company › record') returning id`, [i.title, kind, i.renewsOn]);
      await t.none(`update company_record_items set deadline_id = $2 where id = $1`, [i.id, d.id]);
    }
  }
  function itemInput(b, current = {}) {
    const pick = (k, max) => (Object.prototype.hasOwnProperty.call(b, k) ? text(b[k], max) : current[k] ?? "");
    const status = ITEM_STATUSES[b.status] ? b.status : current.status || "TODO";
    const renewsOn = Object.prototype.hasOwnProperty.call(b, "renewsOn") ? (isDate(b.renewsOn) ? b.renewsOn : null) : current.renewsOn || null;
    const deadlineKind = DEADLINE_KINDS.includes(b.deadlineKind) ? b.deadlineKind : current.deadlineKind || "RENEWAL";
    const section = ["RECORD", "OWNERS", "SUPPLIER"].includes(b.section) ? b.section : current.section || "RECORD";
    const title = pick("title", 160);
    if (!title) throw failure(400, "Give it a name.");
    return [section, title, pick("detail", 400), pick("why", 300), status, pick("reference", 160), pick("heldWith", 160), renewsOn, deadlineKind, pick("note", 1000)];
  }
  // a supplier's cost and notice period (only suppliers have them)
  function supplierExtras(b, current = {}) {
    const has = (k) => Object.prototype.hasOwnProperty.call(b, k);
    const notice = has("noticeDays") ? (b.noticeDays === "" || b.noticeDays == null ? null : Math.max(0, Math.min(365, Math.trunc(Number(b.noticeDays) || 0)))) : current.noticeDays ?? null;
    const cost = has("costCents") ? (b.costCents === "" || b.costCents == null ? null : Math.max(0, Math.round(Number(b.costCents) || 0))) : current.costCents ?? null;
    const period = has("costPeriod") ? (["MONTH", "YEAR", "ONCE"].includes(b.costPeriod) ? b.costPeriod : null) : current.costPeriod ?? null;
    return [notice, cost, period];
  }
  router.post("/company/items", requireOwner, wrap(async (req, res) => {
    const v = itemInput(req.body || {});
    const x = supplierExtras(req.body || {});
    const id = await db.tx(async (t) => {
      const row = await t.one(`insert into company_record_items (section, title, detail, why, status, reference, held_with, renews_on, deadline_kind, note, updated_by, sort, notice_days, cost_cents, cost_period)
        values ($1,$2,nullif($3,''),nullif($4,''),$5,nullif($6,''),nullif($7,''),$8,$9,nullif($10,''),$11, 500, $12, $13, $14) returning id`, [...v, actor(req), ...x]);
      await syncDeadline(t, row.id); return row.id;
    });
    res.status(201).json({ id });
  }));
  router.patch("/company/items/:id", requireOwner, wrap(async (req, res) => {
    const current = await db.oneOrNone(`select i.section, i.title, i.detail, i.why, i.status, i.reference, i.held_with as "heldWith",
      to_char(case when i.section = 'SUPPLIER' then i.renews_on else coalesce(d.due_on, i.renews_on) end, 'YYYY-MM-DD') as "renewsOn", i.deadline_kind as "deadlineKind", i.note,
      i.notice_days as "noticeDays", i.cost_cents as "costCents", i.cost_period as "costPeriod"
      from company_record_items i left join company_deadlines d on d.id = i.deadline_id where i.id = $1`, [uuid(req.params.id)]);
    if (!current) throw failure(404, "That line was not found.");
    const v = itemInput(req.body || {}, current);
    const x = supplierExtras(req.body || {}, current);
    await db.tx(async (t) => {
      await t.none(`update company_record_items set section = $2, title = $3, detail = nullif($4,''), why = nullif($5,''), status = $6, reference = nullif($7,''),
        held_with = nullif($8,''), renews_on = $9, deadline_kind = $10, note = nullif($11,''), updated_by = $12, notice_days = $13, cost_cents = $14, cost_period = $15, updated_at = now() where id = $1`,
        [req.params.id, ...v, actor(req), ...x]);
      await syncDeadline(t, req.params.id);
    });
    res.json({ ok: true });
  }));
  router.delete("/company/items/:id", requireOwner, wrap(async (req, res) => {
    await db.tx(async (t) => {
      const row = await t.oneOrNone(`delete from company_record_items where id = $1 returning deadline_id as "deadlineId"`, [uuid(req.params.id)]);
      if (!row) throw failure(404, "That line was not found.");
      if (row.deadlineId) await t.none(`delete from company_deadlines where id = $1`, [row.deadlineId]);
      await t.none(`delete from company_files where owner_kind = 'ITEM' and owner_id = $1`, [req.params.id]);
    });
    res.json({ ok: true });
  }));

  // ---- files on a record line, a policy or a minute ----
  const OWNER_TABLE = { ITEM: "company_record_items", POLICY: "company_policies", MINUTE: "company_minutes", DOC: "company_documents" };
  router.get("/company/files", requireOwner, wrap(async (req, res) => {
    const kind = String(req.query.kind || ""); if (!OWNER_TABLE[kind]) throw failure(400, "Unknown record.");
    res.json({ files: await db.any(`select id, filename, mime, size_bytes as "sizeBytes", uploaded_by as "uploadedBy", created_at as "createdAt"
      from company_files where owner_kind = $1 and owner_id = $2 order by created_at desc`, [kind, uuid(req.query.id)]) });
  }));
  router.post("/company/files", requireOwner, wrap(async (req, res) => {
    const b = req.body || {}; const kind = String(b.kind || ""); if (!OWNER_TABLE[kind]) throw failure(400, "Unknown record.");
    const ownerId = uuid(b.id);
    if (!(await db.oneOrNone(`select 1 from ${OWNER_TABLE[kind]} where id = $1`, [ownerId]))) throw failure(404, "That record was not found.");
    const file = decodeFile(b.file);
    const row = await db.one(`insert into company_files (owner_kind, owner_id, filename, mime, size_bytes, data, uploaded_by) values ($1,$2,$3,$4,$5,$6,$7) returning id`,
      [kind, ownerId, file.name, file.mime, file.bytes.length, file.bytes, actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.get("/company/files/:id", requireTeam, wrap(async (req, res) => {
    const row = await db.oneOrNone(`select owner_kind as kind, owner_id as "ownerId", data, mime, filename from company_files where id = $1`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That file was not found.");
    // the team may open a file attached to a published policy; everything else is the owner's
    const role = String(req.superAdmin?.superRole || "").toUpperCase();
    if (role !== "OWNER") {
      const ok = (row.kind === "POLICY" && (await db.oneOrNone(`select 1 from company_policies where id = $1 and status = 'PUBLISHED'`, [row.ownerId])))
        || (row.kind === "DOC" && (await db.oneOrNone(`select 1 from company_documents where id = $1 and shared = true`, [row.ownerId])));
      if (!ok) throw failure(404, "That file was not found.");
    }
    res.setHeader("Content-Type", row.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `inline; filename="${String(row.filename || "document").replace(/[^\w.\- ]/g, "_")}"`);
    res.setHeader("Cache-Control", "private, no-store");
    res.send(row.data);
  }));
  router.delete("/company/files/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from company_files where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That file was not found.");
    res.json({ ok: true });
  }));

  // ---- policies ----
  function policyInput(b, current = {}) {
    const title = Object.prototype.hasOwnProperty.call(b, "title") ? text(b.title, 120) : current.title;
    if (!title) throw failure(400, "Give the policy a name.");
    return [title, Object.prototype.hasOwnProperty.call(b, "summary") ? text(b.summary, 300) : current.summary || "", Object.prototype.hasOwnProperty.call(b, "body") ? text(b.body, 20000) : current.body || ""];
  }
  router.post("/company/policies", requireOwner, wrap(async (req, res) => {
    const v = policyInput(req.body || {});
    const row = await db.one(`insert into company_policies (title, summary, body, updated_by, sort) values ($1, nullif($2,''), $3, $4, 500) returning id`, [...v, actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.patch("/company/policies/:id", requireOwner, wrap(async (req, res) => {
    const current = await db.oneOrNone(`select title, summary, body, status from company_policies where id = $1`, [uuid(req.params.id)]);
    if (!current) throw failure(404, "That policy was not found.");
    const v = policyInput(req.body || {}, current);
    // editing a published policy keeps the team's acceptance until the owner publishes the new words
    await db.none(`update company_policies set title = $2, summary = nullif($3,''), body = $4, updated_by = $5, updated_at = now() where id = $1`, [req.params.id, ...v, actor(req)]);
    res.json({ ok: true });
  }));
  // publish: the team is asked to read and accept it; publishing again after changes asks everyone again
  router.post("/company/policies/:id/publish", requireOwner, wrap(async (req, res) => {
    const p = await db.oneOrNone(`select id, status, body from company_policies where id = $1`, [uuid(req.params.id)]);
    if (!p) throw failure(404, "That policy was not found.");
    if (!String(p.body || "").trim()) throw failure(400, "Write the policy before publishing it.");
    const again = req.body?.newVersion === true && p.status === "PUBLISHED";
    const wasPublished = p.status === "PUBLISHED";
    const policy = await db.one(`update company_policies set status = 'PUBLISHED', version = case when $2 then version + 1 else version end, published_at = now(), updated_at = now() where id = $1
      returning id, title, summary, version`, [p.id, again]);
    const people = again || !wasPublished ? await team() : [];
    res.json({ ok: true, telling: people.length });
    // the team hears by email that something is waiting for them
    if (people.length) await tellTeam(policy, people, again);
  }));
  router.post("/company/policies/:id/retire", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_policies set status = case when status = 'RETIRED' then 'DRAFT' else 'RETIRED' end, updated_at = now() where id = $1 returning status`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That policy was not found.");
    res.json({ status: row.status });
  }));

  // remind the people who have not accepted a published policy yet
  router.post("/company/policies/:id/remind", requireOwner, wrap(async (req, res) => {
    const policy = await db.oneOrNone(`select id, title, summary, version from company_policies where id = $1 and status = 'PUBLISHED'`, [uuid(req.params.id)]);
    if (!policy) throw failure(404, "That policy is not published.");
    const done = new Set((await db.any(`select email from company_policy_acceptances where policy_id = $1 and version = $2`, [policy.id, policy.version])).map((r) => r.email));
    const waiting = (await team()).filter((m) => !done.has(m.email));
    if (!waiting.length) throw failure(400, "Everyone has accepted it.");
    const sent = await tellTeam(policy, waiting, false);
    res.json({ sent, names: waiting.map((m) => m.fullName || m.email) });
  }));

  // ---- the document library: the sales manual, brand files, flyers, templates; shared ones are on the team's page ----
  const DOC_CATEGORIES = ["SALES", "BRAND", "TRAINING", "TEMPLATE", "LEGAL", "OTHER"];
  function documentInput(b) {
    const title = text(b.title, 160); if (!title) throw failure(400, "Give the document a name.");
    const link = text(b.link, 600);
    if (link && !/^https:\/\/[^\s]+$/i.test(link)) throw failure(400, "A link starts with https://");
    return [title, DOC_CATEGORIES.includes(b.category) ? b.category : "OTHER", text(b.description, 400), link, b.shared !== false && b.shared !== "false"];
  }
  router.post("/company/documents", requireOwner, wrap(async (req, res) => {
    const row = await db.one(`insert into company_documents (title, category, description, link, shared, created_by) values ($1,$2,nullif($3,''),nullif($4,''),$5,$6) returning id`, [...documentInput(req.body || {}), actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.patch("/company/documents/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_documents set title = $2, category = $3, description = nullif($4,''), link = nullif($5,''), shared = $6, updated_at = now() where id = $1 returning id`,
      [uuid(req.params.id), ...documentInput(req.body || {})]);
    if (!row) throw failure(404, "That document was not found.");
    res.json({ ok: true });
  }));
  router.delete("/company/documents/:id", requireOwner, wrap(async (req, res) => {
    await db.tx(async (t) => {
      const row = await t.oneOrNone(`delete from company_documents where id = $1 returning id`, [uuid(req.params.id)]);
      if (!row) throw failure(404, "That document was not found.");
      await t.none(`delete from company_files where owner_kind = 'DOC' and owner_id = $1`, [req.params.id]);
    });
    res.json({ ok: true });
  }));

  // ---- goals ----
  function goalInput(b) {
    const title = text(b.title, 160); if (!title) throw failure(400, "Say what the goal is.");
    const year = Math.trunc(Number(b.year)); if (!(year >= 2024 && year <= 2100)) throw failure(400, "Choose the year.");
    const measure = GOAL_MEASURES[b.measure] ? b.measure : "CUSTOM";
    const target = Number(String(b.target ?? "").replace(/\s/g, "").replace(",", "."));
    if (!Number.isFinite(target) || target <= 0) throw failure(400, "Write the target as a number.");
    const current = b.currentValue === "" || b.currentValue == null ? null : Number(String(b.currentValue).replace(/\s/g, "").replace(",", "."));
    return [year, title, measure, target, Number.isFinite(current) ? current : null, text(b.unit, 30), text(b.ownerName, 80), isDate(b.dueOn) ? b.dueOn : null, text(b.note, 600)];
  }
  router.post("/company/goals", requireOwner, wrap(async (req, res) => {
    const row = await db.one(`insert into company_goals (year, title, measure, target, current_value, unit, owner_name, due_on, note)
      values ($1,$2,$3,$4,$5,nullif($6,''),nullif($7,''),$8,nullif($9,'')) returning id`, goalInput(req.body || {}));
    res.status(201).json({ id: row.id });
  }));
  router.patch("/company/goals/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_goals set year = $2, title = $3, measure = $4, target = $5, current_value = $6, unit = nullif($7,''), owner_name = nullif($8,''),
      due_on = $9, note = nullif($10,''), updated_at = now() where id = $1 returning id`, [uuid(req.params.id), ...goalInput(req.body || {})]);
    if (!row) throw failure(404, "That goal was not found.");
    res.json({ ok: true });
  }));
  router.delete("/company/goals/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from company_goals where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That goal was not found.");
    res.json({ ok: true });
  }));

  // ---- owners and board ----
  function personInput(b) {
    const fullName = text(b.fullName, 120); if (!fullName) throw failure(400, "Write their name.");
    const role = PEOPLE_ROLES[b.role] ? b.role : "DIRECTOR";
    const shares = Math.max(0, Math.trunc(Number(b.shares) || 0));
    return [role, fullName, text(b.email, 160).toLowerCase(), shares, text(b.shareClass, 40) || "Ordinary", isDate(b.appointedOn) ? b.appointedOn : null, isDate(b.leftOn) ? b.leftOn : null, text(b.note, 600)];
  }
  router.post("/company/people", requireOwner, wrap(async (req, res) => {
    const row = await db.one(`insert into company_people (role, full_name, email, shares, share_class, appointed_on, left_on, note) values ($1,$2,nullif($3,''),$4,$5,$6,$7,nullif($8,'')) returning id`, personInput(req.body || {}));
    res.status(201).json({ id: row.id });
  }));
  router.patch("/company/people/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_people set role = $2, full_name = $3, email = nullif($4,''), shares = $5, share_class = $6, appointed_on = $7, left_on = $8,
      note = nullif($9,''), updated_at = now() where id = $1 returning id`, [uuid(req.params.id), ...personInput(req.body || {})]);
    if (!row) throw failure(404, "That person was not found.");
    res.json({ ok: true });
  }));
  router.delete("/company/people/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from company_people where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That person was not found.");
    res.json({ ok: true });
  }));
  function minuteInput(b) {
    const title = text(b.title, 160); if (!title) throw failure(400, "Give the meeting or resolution a title.");
    if (!isDate(b.heldOn)) throw failure(400, "Choose the date.");
    return [MINUTE_KINDS[b.kind] ? b.kind : "BOARD", b.heldOn, title, text(b.attendees, 600), text(b.body, 20000), text(b.decisions, 8000)];
  }
  router.post("/company/minutes", requireOwner, wrap(async (req, res) => {
    const row = await db.one(`insert into company_minutes (kind, held_on, title, attendees, body, decisions, created_by) values ($1,$2,$3,nullif($4,''),nullif($5,''),nullif($6,''),$7) returning id`,
      [...minuteInput(req.body || {}), actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.patch("/company/minutes/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_minutes set kind = $2, held_on = $3, title = $4, attendees = nullif($5,''), body = nullif($6,''), decisions = nullif($7,''), updated_at = now()
      where id = $1 returning id`, [uuid(req.params.id), ...minuteInput(req.body || {})]);
    if (!row) throw failure(404, "That record was not found.");
    res.json({ ok: true });
  }));
  router.delete("/company/minutes/:id", requireOwner, wrap(async (req, res) => {
    await db.tx(async (t) => {
      const row = await t.oneOrNone(`delete from company_minutes where id = $1 returning id`, [uuid(req.params.id)]);
      if (!row) throw failure(404, "That record was not found.");
      await t.none(`delete from company_files where owner_kind = 'MINUTE' and owner_id = $1`, [req.params.id]);
    });
    res.json({ ok: true });
  }));

  // ---- the team's own view: who we are, and the published policies to read and accept ----
  router.get("/company/me", requireTeam, wrap(async (req, res) => {
    const me = actor(req);
    const [identity, policies] = await Promise.all([
      db.oneOrNone(`select mission, vision, values, values_line as "valuesLine", approved_at as "approvedAt" from company_identity where id = 1`),
      db.any(`select ${POLICY_COLUMNS}, exists (select 1 from company_policy_acceptances a where a.policy_id = p.id and a.version = p.version and a.email = $1) as accepted,
              (select a.accepted_at from company_policy_acceptances a where a.policy_id = p.id and a.version = p.version and a.email = $1) as "acceptedAt",
              (select json_agg(json_build_object('id', f.id, 'filename', f.filename)) from company_files f where f.owner_kind = 'POLICY' and f.owner_id = p.id) as files
              from company_policies p where p.status = 'PUBLISHED' order by p.sort, p.created_at`, [me]),
    ]);
    const documents = await db.any(`select d.id, d.title, d.category, d.description, d.link,
      (select json_agg(json_build_object('id', f.id, 'filename', f.filename) order by f.created_at desc) from company_files f where f.owner_kind = 'DOC' and f.owner_id = d.id) as files
      from company_documents d where d.shared = true order by d.category, d.sort, d.title`).catch(() => []);
    res.json({ identity, policies, documents });
  }));
  router.post("/company/policies/:id/accept", requireTeam, wrap(async (req, res) => {
    const p = await db.oneOrNone(`select id, version from company_policies where id = $1 and status = 'PUBLISHED'`, [uuid(req.params.id)]);
    if (!p) throw failure(404, "That policy is not published.");
    await db.none(`insert into company_policy_acceptances (policy_id, version, email) values ($1, $2, $3) on conflict do nothing`, [p.id, p.version, actor(req)]);
    res.json({ ok: true });
  }));

  return router;
}
