// The Company tab (founder 2026-10-08: "business values, mission and vision … everything that is needed for a company"
// → "build all but i should be able to edit"): who Churpay is (mission, vision, values), the company record (CIPC, SARS,
// POPIA, PAIA, B-BBEE, insurance, trademark … each with its number, document and renewal, which becomes an HR ›
// Deadlines line), policies the team reads and accepts, goals measured from the live numbers, and the owners and board
// (directors, shares, minutes and resolutions). The owner edits everything. Everyone on the team reads who we are and
// accepts published policies from their own page (/company/me).
import express from "express";
import { readFileSync } from "node:fs";
import { createMoney } from "./routes.super-finance.js";

const TZ = "Africa/Johannesburg";
const PLAN = JSON.parse(readFileSync(new URL("./data/finance-plan.json", import.meta.url), "utf8"));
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

export function createCompanyRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const requireTeam = requireSuperRole(...TEAM_ROLES);
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();
  const { money } = createMoney(db);

  const ITEM_COLUMNS = `i.id, i.section, i.title, i.detail, i.why, i.status, i.reference, i.held_with as "heldWith",
    to_char(coalesce(d.due_on, i.renews_on), 'YYYY-MM-DD') as "renewsOn", i.deadline_kind as "deadlineKind", i.deadline_id as "deadlineId", i.note, i.sort,
    i.updated_at as "updatedAt", (select count(*)::int from company_files f where f.owner_kind = 'ITEM' and f.owner_id = i.id) as files`;
  const POLICY_COLUMNS = `p.id, p.title, p.summary, p.body, p.status, p.version, p.published_at as "publishedAt", p.sort, p.updated_at as "updatedAt"`;

  // who should accept published policies: the active reps and staff (the owner writes them). The owner's own sign-ins
  // sit in sales_reps for the CRM, so a rep counts only when they sign in as SALES
  const team = () => db.any(
    `select lower(r.email) as email, r.full_name as "fullName" from sales_reps r
     where r.active = true and exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES')
     union select lower(email), full_name from company_staff where active = true`).catch(() => []);

  async function goalsWithProgress(year) {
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

  // ---- everything for the owner's tab ----
  router.get("/company", requireOwner, wrap(async (req, res) => {
    const year = Number(req.query.year) >= 2024 && Number(req.query.year) <= 2100 ? Number(req.query.year) : thisYear();
    const [identity, items, policies, acceptances, people, minutes, members, goals, suggestions] = await Promise.all([
      db.oneOrNone(`select mission, vision, values, values_line as "valuesLine", approved_at as "approvedAt", values_approved_at as "valuesApprovedAt", updated_at as "updatedAt" from company_identity where id = 1`),
      db.any(`select ${ITEM_COLUMNS} from company_record_items i left join company_deadlines d on d.id = i.deadline_id order by i.section, i.sort, i.created_at`),
      db.any(`select ${POLICY_COLUMNS} from company_policies p order by (p.status = 'RETIRED'), p.sort, p.created_at`),
      db.any(`select a.policy_id as "policyId", a.version, a.email, a.accepted_at as "acceptedAt" from company_policy_acceptances a`),
      db.any(`select id, role, full_name as "fullName", email, shares, share_class as "shareClass", to_char(appointed_on, 'YYYY-MM-DD') as "appointedOn",
              to_char(left_on, 'YYYY-MM-DD') as "leftOn", note from company_people order by left_on nulls first, full_name`),
      db.any(`select m.id, m.kind, to_char(m.held_on, 'YYYY-MM-DD') as "heldOn", m.title, m.attendees, m.body, m.decisions, m.created_by as "createdBy",
              (select count(*)::int from company_files f where f.owner_kind = 'MINUTE' and f.owner_id = m.id) as files
              from company_minutes m order by m.held_on desc, m.created_at desc`),
      team(),
      goalsWithProgress(year),
      planSuggestions(year),
    ]);
    const policyRows = policies.map((p) => {
      const accepted = acceptances.filter((a) => a.policyId === p.id && a.version === p.version);
      const done = new Set(accepted.map((a) => a.email));
      return { ...p, accepted: accepted.length, waiting: p.status === "PUBLISHED" ? members.filter((m) => !done.has(m.email)).map((m) => m.fullName || m.email) : [] };
    });
    res.json({
      identity, year, goals, suggestions, team: members.length,
      record: items.filter((i) => i.section === "RECORD"), owners: items.filter((i) => i.section === "OWNERS"),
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

  // ---- the company record (and the owners' documents) ----
  async function syncDeadline(t, itemId) {
    const i = await t.one(`select id, title, to_char(renews_on, 'YYYY-MM-DD') as "renewsOn", deadline_kind as kind, deadline_id as "deadlineId" from company_record_items where id = $1`, [itemId]);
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
    const section = ["RECORD", "OWNERS"].includes(b.section) ? b.section : current.section || "RECORD";
    const title = pick("title", 160);
    if (!title) throw failure(400, "Give it a name.");
    return [section, title, pick("detail", 400), pick("why", 300), status, pick("reference", 160), pick("heldWith", 160), renewsOn, deadlineKind, pick("note", 1000)];
  }
  router.post("/company/items", requireOwner, wrap(async (req, res) => {
    const v = itemInput(req.body || {});
    const id = await db.tx(async (t) => {
      const row = await t.one(`insert into company_record_items (section, title, detail, why, status, reference, held_with, renews_on, deadline_kind, note, updated_by, sort)
        values ($1,$2,nullif($3,''),nullif($4,''),$5,nullif($6,''),nullif($7,''),$8,$9,nullif($10,''),$11, 500) returning id`, [...v, actor(req)]);
      await syncDeadline(t, row.id); return row.id;
    });
    res.status(201).json({ id });
  }));
  router.patch("/company/items/:id", requireOwner, wrap(async (req, res) => {
    const current = await db.oneOrNone(`select i.section, i.title, i.detail, i.why, i.status, i.reference, i.held_with as "heldWith",
      to_char(coalesce(d.due_on, i.renews_on), 'YYYY-MM-DD') as "renewsOn", i.deadline_kind as "deadlineKind", i.note
      from company_record_items i left join company_deadlines d on d.id = i.deadline_id where i.id = $1`, [uuid(req.params.id)]);
    if (!current) throw failure(404, "That line was not found.");
    const v = itemInput(req.body || {}, current);
    await db.tx(async (t) => {
      await t.none(`update company_record_items set section = $2, title = $3, detail = nullif($4,''), why = nullif($5,''), status = $6, reference = nullif($7,''),
        held_with = nullif($8,''), renews_on = $9, deadline_kind = $10, note = nullif($11,''), updated_by = $12, updated_at = now() where id = $1`, [req.params.id, ...v, actor(req)]);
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
  const OWNER_TABLE = { ITEM: "company_record_items", POLICY: "company_policies", MINUTE: "company_minutes" };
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
      const ok = row.kind === "POLICY" && (await db.oneOrNone(`select 1 from company_policies where id = $1 and status = 'PUBLISHED'`, [row.ownerId]));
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
    await db.none(`update company_policies set status = 'PUBLISHED', version = case when $2 then version + 1 else version end, published_at = now(), updated_at = now() where id = $1`, [p.id, again]);
    res.json({ ok: true });
  }));
  router.post("/company/policies/:id/retire", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_policies set status = case when status = 'RETIRED' then 'DRAFT' else 'RETIRED' end, updated_at = now() where id = $1 returning status`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That policy was not found.");
    res.json({ status: row.status });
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
    res.json({ identity, policies });
  }));
  router.post("/company/policies/:id/accept", requireTeam, wrap(async (req, res) => {
    const p = await db.oneOrNone(`select id, version from company_policies where id = $1 and status = 'PUBLISHED'`, [uuid(req.params.id)]);
    if (!p) throw failure(404, "That policy is not published.");
    await db.none(`insert into company_policy_acceptances (policy_id, version, email) values ($1, $2, $3) on conflict do nothing`, [p.id, p.version, actor(req)]);
    res.json({ ok: true });
  }));

  return router;
}
