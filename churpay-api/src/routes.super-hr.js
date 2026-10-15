// HR for running offices (founder 2026-10-07: "build all"): offices, expense claims (paid with the next pay run), leave,
// each person's contract and documents, the equipment register and company deadlines. The owner runs it in the owner
// portal's HR tab; a sales rep sends their own claims and leave requests from the sales app (/hr/me).
import express from "express";
import { createMoney, monthList } from "./routes.super-finance.js";

const TZ = "Africa/Johannesburg";
const VAT_THRESHOLD_CENTS = 100000000; // R1 million in 12 months: VAT registration becomes compulsory
const MAX_FILE_BYTES = 5 * 1024 * 1024;

class Failure extends Error { constructor(status, message) { super(message); this.status = status; } }
const failure = (status, message) => new Failure(status, message);
const text = (v, max = 300) => String(v ?? "").trim().slice(0, max);
const isDate = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v || ""));
const uuidOrNull = (v) => (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || "")) ? String(v) : null);
const uuid = (v) => { const id = uuidOrNull(v); if (!id) throw failure(400, "Invalid record reference."); return id; };
const cents = (v) => { const n = Math.round(Number(v)); return Number.isFinite(n) ? n : NaN; };
const wrap = (fn) => async (req, res) => {
  try { await fn(req, res); } catch (e) {
    if (e?.code === "42P01") return res.status(503).json({ error: "HR is being set up. Run migrations and retry." });
    if (e instanceof Failure) return res.status(e.status).json({ error: e.message });
    console.error("[super/hr]", e?.message || e, e?.stack);
    return res.status(500).json({ error: "Internal server error" });
  }
};

export const LEAVE_KINDS = Object.freeze({ ANNUAL: "Annual leave", SICK: "Sick leave", FAMILY: "Family responsibility", UNPAID: "Unpaid leave", MATERNITY: "Maternity or parental", STUDY: "Study leave" });
export const ASSET_KINDS = Object.freeze({ LAPTOP: "Laptop", PHONE: "Phone", TABLET: "Tablet", KIOSK: "Kiosk", PRINTER: "Printer", FURNITURE: "Furniture", VEHICLE: "Vehicle", OTHER: "Other" });
export const DOC_KINDS = Object.freeze({ CONTRACT: "Employment contract", ID: "ID copy", TAX: "Tax number proof", BANK: "Bank confirmation", QUALIFICATION: "Qualification", WARNING: "Warning or performance", OTHER: "Other" });

export function localToday(now = new Date()) {
  const d = new Date(now.toLocaleString("en-US", { timeZone: TZ }));
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}
// working days (Monday to Friday) from one date to another, both included; public holidays are not taken off
export function workingDays(from, to) {
  const a = new Date(`${from}T12:00:00Z`), b = new Date(`${to}T12:00:00Z`);
  if (Number.isNaN(a.getTime()) || Number.isNaN(b.getTime()) || b < a) return 0;
  let n = 0;
  for (let d = new Date(a); d <= b; d.setUTCDate(d.getUTCDate() + 1)) { const w = d.getUTCDay(); if (w !== 0 && w !== 6) n += 1; }
  return n;
}
// the next due date after a repeating deadline was done: a month or a year on, the day kept where the month allows
export function nextDue(due, repeat) {
  const [y, m, d] = String(due).slice(0, 10).split("-").map(Number);
  const add = repeat === "YEARLY" ? 12 : 1;
  const ny = y + Math.floor((m - 1 + add) / 12), nm = ((m - 1 + add) % 12) + 1;
  const last = new Date(Date.UTC(ny, nm, 0)).getUTCDate();
  return `${ny}-${String(nm).padStart(2, "0")}-${String(Math.min(d, last)).padStart(2, "0")}`;
}
export function deadlineState(row, today = localToday()) {
  if (row.done_at || row.doneAt) return "done";
  const due = String(row.due_on || row.dueOn).slice(0, 10);
  if (due < today) return "late";
  const days = Math.round((new Date(`${due}T12:00:00Z`) - new Date(`${today}T12:00:00Z`)) / 864e5);
  return days <= Number(row.remind_days ?? row.remindDays ?? 7) ? "soon" : "later";
}
function decodeFile(input) {
  const raw = String(input?.data || "");
  const m = /^data:([^;]+);base64,(.+)$/.exec(raw);
  if (!m) throw failure(400, "The file did not arrive. Choose it again.");
  const bytes = Buffer.from(m[2], "base64");
  if (!bytes.length) throw failure(400, "The file is empty.");
  if (bytes.length > MAX_FILE_BYTES) throw failure(400, "Files must be 5 MB or smaller.");
  return { mime: text(m[1], 100) || "application/octet-stream", bytes, name: text(input?.name, 160) || "file" };
}

export function createHrRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER", "HR"); // the HR person runs HR with the owner (founder 2026-10-08)
  const requireTeam = requireSuperRole("OWNER", "SALES");
  const actor = (req) => text(req.superAdmin?.email, 200).toLowerCase();
  const isRep = (req) => String(req.superAdmin?.superRole || "").toUpperCase() === "SALES";
  const { money } = createMoney(db);
  // a rep's sign-in lasts 12 hours; switching them off in the CRM has to bite at once (as in the CRM's own routes)
  const requireActiveRep = async (req, res, next) => {
    if (!isRep(req)) return next();
    const rep = await db.oneOrNone(`select active from sales_reps where lower(email) = $1`, [actor(req)]).catch(() => null);
    if (!rep?.active) return res.status(403).json({ error: "This sales account is no longer active." });
    return next();
  };

  const myEmployee = (req) => db.oneOrNone(
    `select id, full_name as "fullName", annual_leave_days as "annualLeaveDays", office_id as "officeId" from team_pay_employees
     where status = 'ACTIVE' and (lower(rep_email) = $1 or lower(email) = $1) order by (lower(rep_email) = $1) desc limit 1`, [actor(req)]);
  const CLAIM_COLUMNS = `x.id, x.employee_id as "employeeId", e.full_name as "employeeName", x.claimed_by as "claimedBy", x.category, x.description,
    x.amount_cents as "amountCents", x.km::float as km, x.km_rate_cents as "kmRateCents", to_char(x.spent_on, 'YYYY-MM-DD') as "spentOn", (x.receipt_data is not null) as "hasReceipt", x.status,
    x.decided_by as "decidedBy", x.decided_at as "decidedAt", x.reject_reason as "rejectReason", x.paid_run_id as "paidRunId", x.created_at as "createdAt"`;
  const LEAVE_COLUMNS = `l.id, l.employee_id as "employeeId", e.full_name as "employeeName", l.kind, to_char(l.from_date, 'YYYY-MM-DD') as "fromDate",
    to_char(l.to_date, 'YYYY-MM-DD') as "toDate", l.days, l.status, l.note, l.requested_by as "requestedBy", l.decided_by as "decidedBy", l.created_at as "createdAt"`;
  // what each person has used: annual leave this year (against their days), sick leave in the last 3 years (30 days in
  // the Basic Conditions of Employment Act's cycle) and family responsibility this year (3 days)
  async function balances(employeeIds) {
    if (!employeeIds.length) return {};
    const rows = await db.any(
      `select employee_id as id,
              coalesce(sum(days) filter (where kind = 'ANNUAL' and date_part('year', from_date) = date_part('year', now() at time zone '${TZ}')), 0)::float as annual,
              coalesce(sum(days) filter (where kind = 'SICK' and from_date >= (now() at time zone '${TZ}')::date - interval '36 months'), 0)::float as sick,
              coalesce(sum(days) filter (where kind = 'FAMILY' and date_part('year', from_date) = date_part('year', now() at time zone '${TZ}')), 0)::float as family
       from team_leave where status = 'APPROVED' and employee_id = any($1::uuid[]) group by 1`, [employeeIds]);
    return Object.fromEntries(rows.map((r) => [r.id, { annual: r.annual, sick: r.sick, family: r.family }]));
  }

  // ---- everything the HR tab shows (owner) ------------------------------------------------------------------
  router.get(
    "/hr",
    requireOwner,
    wrap(async (req, res) => {
      const today = localToday();
      const [offices, employees, claims, leave, assets, deadlines, docCounts, loans] = await Promise.all([
        db.any(`select id, name, city, province, kind, to_char(opened_on, 'YYYY-MM-DD') as "openedOn", to_char(closed_on, 'YYYY-MM-DD') as "closedOn" from company_offices order by (kind = 'HQ') desc, name`),
        db.any(`select id, full_name as "fullName", role_title as "roleTitle", office_id as "officeId", annual_leave_days::float as "annualLeaveDays", status,
                       lower(rep_email) as "repEmail", to_char(start_date, 'YYYY-MM-DD') as "startDate" from team_pay_employees order by status, full_name`),
        db.any(`select ${CLAIM_COLUMNS} from team_expense_claims x left join team_pay_employees e on e.id = x.employee_id order by (x.status = 'SUBMITTED') desc, x.created_at desc limit 200`),
        db.any(`select ${LEAVE_COLUMNS} from team_leave l join team_pay_employees e on e.id = l.employee_id
                where l.to_date >= (now() at time zone '${TZ}')::date - interval '120 days' order by (l.status = 'REQUESTED') desc, l.from_date desc limit 200`),
        db.any(`select a.id, a.name, a.kind, a.serial, a.office_id as "officeId", a.employee_id as "employeeId", e.full_name as "employeeName",
                       to_char(a.bought_on, 'YYYY-MM-DD') as "boughtOn", a.cost_cents as "costCents", a.status, a.note, a.loan_id as "loanId", fl.lender as "loanLender"
                from company_assets a left join team_pay_employees e on e.id = a.employee_id left join finance_loans fl on fl.id = a.loan_id order by a.status, a.kind, a.name`),
        db.any(`select id, title, kind, to_char(due_on, 'YYYY-MM-DD') as "dueOn", repeat, remind_days as "remindDays", office_id as "officeId", note, done_at as "doneAt"
                from company_deadlines order by done_at nulls first, due_on`),
        db.any(`select employee_id as id, count(*)::int as n, min(expires_on) filter (where expires_on >= current_date) as "nextExpiry" from team_documents group by 1`),
        // the loans equipment can be bought with (Finance › Loans, 2026-10-15)
        db.any(`select id, lender, purpose, paid_to as "paidTo", status from finance_loans order by received_on desc`).catch(() => []),
      ]);
      const reviewRows = await db.any(`select distinct on (employee_id) employee_id as id, to_char(held_on, 'YYYY-MM-DD') as "lastOn", to_char(next_review_on, 'YYYY-MM-DD') as "nextOn"
        from team_reviews order by employee_id, held_on desc`).catch(() => []);
      const reviews = Object.fromEntries(reviewRows.map((r) => [r.id, { lastOn: r.lastOn, nextOn: r.nextOn }]));
      const bal = await balances(employees.map((e) => e.id));
      const docs = Object.fromEntries(docCounts.map((d) => [d.id, { count: d.n, nextExpiry: d.nextExpiry }]));
      // the VAT line: Churpay's income over the last 12 months against R1 million
      const rows = await money(monthList(12));
      const turnover = rows.reduce((a, r) => a + r.income.total, 0);
      res.json({
        today, offices, claims, leave, assets, loans,
        employees: employees.map((e) => ({ ...e, used: bal[e.id] || { annual: 0, sick: 0, family: 0 }, documents: docs[e.id] || { count: 0, nextExpiry: null }, review: reviews[e.id] || null })),
        leavingReasons: LEAVING_REASONS,
        deadlines: deadlines.map((d) => ({ ...d, state: deadlineState(d, today) })),
        vat: { turnoverCents: turnover, thresholdCents: VAT_THRESHOLD_CENTS, pct: Math.round((turnover / VAT_THRESHOLD_CENTS) * 1000) / 10 },
        kinds: { leave: LEAVE_KINDS, assets: ASSET_KINDS, documents: DOC_KINDS },
        kmRateCents: await kmRate(),
      });
    })
  );

  // ---- offices ------------------------------------------------------------------------------------------------
  function readOffice(b) {
    const name = text(b.name, 120); if (!name) throw failure(400, "Name the office.");
    return [name, text(b.city, 80) || null, text(b.province, 80) || null, ["HQ", "OFFICE", "COWORK"].includes(b.kind) ? b.kind : "OFFICE",
      isDate(b.openedOn) ? b.openedOn : null, isDate(b.closedOn) ? b.closedOn : null];
  }
  router.post("/hr/offices", requireOwner, wrap(async (req, res) => {
    const v = readOffice(req.body || {});
    if (v[3] === "HQ" && (await db.oneOrNone(`select 1 from company_offices where kind = 'HQ'`))) throw failure(409, "There is already a head office. Choose Office or Co-working.");
    res.status(201).json({ office: await db.one(`insert into company_offices (name, city, province, kind, opened_on, closed_on) values ($1,$2,$3,$4,$5,$6) returning id`, v) });
  }));
  router.patch("/hr/offices/:id", requireOwner, wrap(async (req, res) => {
    const v = readOffice(req.body || {}); const id = uuid(req.params.id);
    if (v[3] === "HQ" && (await db.oneOrNone(`select 1 from company_offices where kind = 'HQ' and id <> $1`, [id]))) throw failure(409, "There is already a head office.");
    const row = await db.oneOrNone(`update company_offices set name=$1, city=$2, province=$3, kind=$4, opened_on=$5, closed_on=$6 where id=$7 returning id`, [...v, id]);
    if (!row) throw failure(404, "That office was not found.");
    res.json({ office: row });
  }));

  // ---- expense claims: a rep claims their own; the owner can claim for anyone; approved claims are refunded in the
  // next pay run (Team pay) and counted as a cost in Finance in the month the money was spent ---------------------
  // travel by car is claimed by the kilometre at the owner's rate (founder 2026-10-08: the claims policy says so); the
  // default is SARS's prescribed rate from 1 March 2025, R4,76 a km
  const kmRate = () => db.oneOrNone(`select km_rate_cents as c from team_pay_settings where id = 1`).then((r) => Number(r?.c) || 476).catch(() => 476);
  router.patch("/hr/km-rate", requireOwner, wrap(async (req, res) => {
    const c = cents(req.body?.kmRateCents);
    if (!Number.isFinite(c) || c < 1 || c > 10000) throw failure(400, "Write the rate per kilometre, like 4,76.");
    await db.none(`update team_pay_settings set km_rate_cents = $1 where id = 1`, [c]);
    res.json({ kmRateCents: c });
  }));
  router.post("/hr/claims", requireTeam, requireActiveRep, wrap(async (req, res) => {
    const b = req.body || {};
    let employeeId = uuidOrNull(b.employeeId);
    if (isRep(req) || !employeeId) {
      const me = await myEmployee(req);
      if (isRep(req) || !employeeId) { if (!me) throw failure(400, isRep(req) ? "You are not on Churpay's team list yet. Ask the owner to add you in HR." : "Choose who the claim is for."); employeeId = me.id; }
    }
    const km = Number(String(b.km ?? "").replace(",", "."));
    const byKm = Number.isFinite(km) && km > 0;
    if (byKm && km > 5000) throw failure(400, "That is more than 5 000 km. Split it into trips.");
    const rate = byKm ? await kmRate() : null;
    const amount = byKm ? Math.round(Math.round(km * 10) / 10 * rate) : cents(b.amountCents);
    if (!Number.isFinite(amount) || amount <= 0) throw failure(400, "Write the amount, or the kilometres driven.");
    const description = text(b.description, 200); if (!description) throw failure(400, "Say what the money was for.");
    if (!isDate(b.spentOn) || b.spentOn > localToday()) throw failure(400, "Choose the date you paid (not in the future).");
    const category = byKm ? "TRAVEL" : text(b.category, 30).toUpperCase() || "TRAVEL";
    const file = b.receipt ? decodeFile(b.receipt) : null;
    const row = await db.one(
      `insert into team_expense_claims (employee_id, claimed_by, category, description, amount_cents, spent_on, receipt_data, receipt_mime, receipt_name, status, decided_by, decided_at, km, km_rate_cents)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) returning id`,
      [employeeId, actor(req), category, description, amount, b.spentOn, file?.bytes || null, file?.mime || null, file?.name || null,
       // a claim the owner enters is approved as it is entered
       isRep(req) ? "SUBMITTED" : "APPROVED", isRep(req) ? null : actor(req), isRep(req) ? null : new Date(), byKm ? Math.round(km * 10) / 10 : null, rate]);
    res.status(201).json({ id: row.id, amountCents: amount });
  }));
  router.get("/hr/claims/:id/receipt", requireTeam, requireActiveRep, wrap(async (req, res) => {
    const row = await db.oneOrNone(`select x.receipt_data as data, x.receipt_mime as mime, x.receipt_name as name, x.claimed_by as "claimedBy" from team_expense_claims x where x.id = $1`, [uuid(req.params.id)]);
    if (!row?.data || (isRep(req) && row.claimedBy !== actor(req))) throw failure(404, "That receipt was not found.");
    res.setHeader("Content-Type", row.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `inline; filename="${String(row.name || "receipt").replace(/[^\w.\- ]/g, "_")}"`);
    res.setHeader("Cache-Control", "private, no-store");
    res.send(row.data);
  }));
  router.post("/hr/claims/:id/:decision(approve|reject)", requireOwner, wrap(async (req, res) => {
    const approve = req.params.decision === "approve";
    const reason = text(req.body?.reason, 300);
    if (!approve && !reason) throw failure(400, "Say why, so they know.");
    const row = await db.oneOrNone(
      `update team_expense_claims set status = $2, decided_by = $3, decided_at = now(), reject_reason = $4
       where id = $1 and status in ('SUBMITTED', 'APPROVED', 'REJECTED') and paid_run_id is null returning id`,
      [uuid(req.params.id), approve ? "APPROVED" : "REJECTED", actor(req), approve ? null : reason]);
    if (!row) throw failure(409, "That claim was already paid.");
    res.json({ ok: true });
  }));

  // ---- leave --------------------------------------------------------------------------------------------------
  router.post("/hr/leave", requireTeam, requireActiveRep, wrap(async (req, res) => {
    const b = req.body || {};
    let employeeId = uuidOrNull(b.employeeId);
    if (isRep(req) || !employeeId) { const me = await myEmployee(req); if (!me) throw failure(400, "You are not on Churpay's team list yet. Ask the owner to add you in HR."); if (isRep(req) || !employeeId) employeeId = me.id; }
    const kind = Object.prototype.hasOwnProperty.call(LEAVE_KINDS, b.kind) ? b.kind : "ANNUAL";
    if (!isDate(b.fromDate) || !isDate(b.toDate) || b.toDate < b.fromDate) throw failure(400, "Choose the first and last day of the leave.");
    const counted = workingDays(b.fromDate, b.toDate);
    const days = b.halfDay === true && counted === 1 ? 0.5 : Number(b.days) > 0 && Number(b.days) <= counted ? Number(b.days) : counted;
    if (!days) throw failure(400, "Those dates are a weekend: no working days to take.");
    const row = await db.one(
      `insert into team_leave (employee_id, kind, from_date, to_date, days, status, note, requested_by, decided_by, decided_at)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id`,
      [employeeId, kind, b.fromDate, b.toDate, days, isRep(req) ? "REQUESTED" : "APPROVED", text(b.note, 300) || null, actor(req),
       isRep(req) ? null : actor(req), isRep(req) ? null : new Date()]);
    res.status(201).json({ id: row.id, days });
  }));
  router.post("/hr/leave/:id/:decision(approve|decline)", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update team_leave set status = $2, decided_by = $3, decided_at = now() where id = $1 returning id`,
      [uuid(req.params.id), req.params.decision === "approve" ? "APPROVED" : "DECLINED", actor(req)]);
    if (!row) throw failure(404, "That leave was not found.");
    res.json({ ok: true });
  }));

  // ---- a person's contract and documents (owner) -----------------------------------------------------------------
  router.get("/hr/employees/:id/documents", requireOwner, wrap(async (req, res) => {
    res.json({ documents: await db.any(
      `select id, kind, title, filename, mime, size_bytes as "sizeBytes", to_char(signed_on, 'YYYY-MM-DD') as "signedOn", to_char(expires_on, 'YYYY-MM-DD') as "expiresOn", created_at as "createdAt"
       from team_documents where employee_id = $1 order by created_at desc`, [uuid(req.params.id)]) });
  }));
  router.post("/hr/employees/:id/documents", requireOwner, wrap(async (req, res) => {
    const b = req.body || {}; const file = decodeFile(b.file);
    const kind = Object.prototype.hasOwnProperty.call(DOC_KINDS, b.kind) ? b.kind : "OTHER";
    const row = await db.one(
      `insert into team_documents (employee_id, kind, title, filename, mime, size_bytes, data, signed_on, expires_on, uploaded_by)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id`,
      [uuid(req.params.id), kind, text(b.title, 160) || DOC_KINDS[kind], file.name, file.mime, file.bytes.length, file.bytes,
       isDate(b.signedOn) ? b.signedOn : null, isDate(b.expiresOn) ? b.expiresOn : null, actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.get("/hr/documents/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`select data, mime, filename from team_documents where id = $1`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That document was not found.");
    res.setHeader("Content-Type", row.mime || "application/octet-stream");
    res.setHeader("Content-Disposition", `inline; filename="${String(row.filename || "document").replace(/[^\w.\- ]/g, "_")}"`);
    res.setHeader("Cache-Control", "private, no-store");
    res.send(row.data);
  }));
  router.delete("/hr/documents/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from team_documents where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That document was not found.");
    res.json({ ok: true });
  }));

  // ---- equipment register -----------------------------------------------------------------------------------------
  function readAsset(b) {
    const name = text(b.name, 120); if (!name) throw failure(400, "Name the item.");
    const cost = b.costCents == null || b.costCents === "" ? null : cents(b.costCents);
    if (cost != null && (!Number.isFinite(cost) || cost < 0)) throw failure(400, "Write the cost as an amount.");
    return [name, Object.prototype.hasOwnProperty.call(ASSET_KINDS, b.kind) ? b.kind : "OTHER", text(b.serial, 80) || null, uuidOrNull(b.officeId), uuidOrNull(b.employeeId),
      isDate(b.boughtOn) ? b.boughtOn : null, cost, ["IN_USE", "IN_STOCK", "REPAIR", "LOST", "SOLD", "RETIRED"].includes(b.status) ? b.status : "IN_USE", text(b.note, 300) || null, uuidOrNull(b.loanId)];
  }
  router.post("/hr/assets", requireOwner, wrap(async (req, res) => {
    const b = req.body || {}; const v = readAsset(b);
    const row = await db.tx(async (t) => {
      const a = await t.one(`insert into company_assets (name, kind, serial, office_id, employee_id, bought_on, cost_cents, status, note, loan_id) values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id`, v);
      // bought now: the cost goes into Finance too, so it is not typed twice. A loan the lender paid straight to the
      // seller already counts the purchase (Finance › Loans), so it is not added again.
      const loan = v[9] ? await t.oneOrNone(`select paid_to as "paidTo", cost_category as "costCategory" from finance_loans where id = $1`, [v[9]]) : null;
      if (v[9] && !loan) throw failure(400, "That loan was not found.");
      if (b.recordCost === true && v[6] > 0 && v[5] && !(loan?.paidTo === "SUPPLIER" && loan.costCategory)) {
        await t.none(`insert into finance_entries (kind, category, description, supplier, amount_cents, spent_on, office_id, source, created_by)
                      values ('COST', $1, $2, null, $3, $4, $5, 'MANUAL', $6)`,
          [v[1] === "KIOSK" ? "HARDWARE" : "OFFICE", `Equipment: ${v[0]}`, v[6], v[5], v[3], actor(req)]);
      }
      return a;
    });
    res.status(201).json({ id: row.id });
  }));
  router.patch("/hr/assets/:id", requireOwner, wrap(async (req, res) => {
    const v = readAsset(req.body || {});
    const row = await db.oneOrNone(`update company_assets set name=$1, kind=$2, serial=$3, office_id=$4, employee_id=$5, bought_on=$6, cost_cents=$7, status=$8, note=$9, loan_id=$10, updated_at=now() where id=$11 returning id`, [...v, uuid(req.params.id)]);
    if (!row) throw failure(404, "That item was not found.");
    res.json({ ok: true });
  }));

  // ---- company deadlines --------------------------------------------------------------------------------------------
  function readDeadline(b) {
    const title = text(b.title, 160); if (!title) throw failure(400, "Say what is due.");
    if (!isDate(b.dueOn)) throw failure(400, "Choose when it is due.");
    return [title, ["SARS", "CIPC", "LEASE", "INSURANCE", "RENEWAL", "OTHER"].includes(b.kind) ? b.kind : "OTHER", b.dueOn,
      ["NONE", "MONTHLY", "YEARLY"].includes(b.repeat) ? b.repeat : "NONE", Math.min(90, Math.max(0, Math.trunc(Number(b.remindDays ?? 7)))),
      uuidOrNull(b.officeId), text(b.note, 300) || null];
  }
  router.post("/hr/deadlines", requireOwner, wrap(async (req, res) => {
    res.status(201).json({ id: (await db.one(`insert into company_deadlines (title, kind, due_on, repeat, remind_days, office_id, note) values ($1,$2,$3,$4,$5,$6,$7) returning id`, readDeadline(req.body || {}))).id });
  }));
  router.patch("/hr/deadlines/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update company_deadlines set title=$1, kind=$2, due_on=$3, repeat=$4, remind_days=$5, office_id=$6, note=$7 where id=$8 returning id`, [...readDeadline(req.body || {}), uuid(req.params.id)]);
    if (!row) throw failure(404, "That deadline was not found.");
    res.json({ ok: true });
  }));
  // done: a repeating one moves to its next date, a one-off is ticked off
  router.post("/hr/deadlines/:id/done", requireOwner, wrap(async (req, res) => {
    const d = await db.oneOrNone(`select id, to_char(due_on, 'YYYY-MM-DD') as "dueOn", repeat from company_deadlines where id = $1`, [uuid(req.params.id)]);
    if (!d) throw failure(404, "That deadline was not found.");
    if (d.repeat === "NONE") await db.none(`update company_deadlines set done_at = now() where id = $1`, [d.id]);
    else await db.none(`update company_deadlines set due_on = $2 where id = $1`, [d.id, nextDue(d.dueOn, d.repeat)]);
    res.json({ ok: true });
  }));
  router.delete("/hr/deadlines/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`delete from company_deadlines where id = $1 returning id`, [uuid(req.params.id)]);
    if (!row) throw failure(404, "That deadline was not found.");
    res.json({ ok: true });
  }));

  // ---- someone leaves Churpay (founder 2026-10-08, round 2): one step instead of four places. Their last day and why;
  // their sign-in is switched off; their open churches go to someone else (or back to the owner's unassigned list);
  // equipment they hold becomes a deadline on their last day; their final pay stays in the run for that month (the run
  // takes a person who left during the month). Unused annual leave is shown so it is paid out, as the BCEA asks.
  const LEAVING_REASONS = Object.freeze({ RESIGNED: "Resigned", CONTRACT_ENDED: "Contract ended", DISMISSED: "Dismissed after a hearing", RETRENCHED: "Retrenched", OTHER: "Other" });
  router.post("/hr/employees/:id/offboard", requireOwner, wrap(async (req, res) => {
    const b = req.body || {};
    const e = await db.oneOrNone(`select id, full_name as "fullName", lower(coalesce(email, '')) as email, lower(coalesce(rep_email, '')) as "repEmail", status,
      annual_leave_days::float as "annualLeaveDays" from team_pay_employees where id = $1`, [uuid(req.params.id)]);
    if (!e) throw failure(404, "That person was not found.");
    if (e.status === "LEFT") throw failure(409, `${e.fullName} has already left.`);
    if (!isDate(b.lastDay)) throw failure(400, "Choose their last working day.");
    const reason = LEAVING_REASONS[b.reason] ? b.reason : "OTHER";
    const leadsTo = text(b.leadsTo, 200).toLowerCase();
    if (leadsTo && leadsTo === e.repEmail) throw failure(400, "Choose someone else to take their churches.");
    if (leadsTo && !(await db.oneOrNone(`select 1 from sales_reps where lower(email) = $1 and active = true`, [leadsTo]))) throw failure(400, "That person is not an active rep.");
    const used = (await balances([e.id]))[e.id] || { annual: 0 };
    const unusedLeave = Math.max(0, Math.round((Number(e.annualLeaveDays || 15) - Number(used.annual || 0)) * 10) / 10);
    const result = await db.tx(async (t) => {
      const note = `${LEAVING_REASONS[reason]}${text(b.note, 300) ? `: ${text(b.note, 300)}` : ""}`;
      await t.none(`update team_pay_employees set end_date = $2, status = 'LEFT', updated_at = now() where id = $1`, [e.id, b.lastDay]);
      const emails = [e.repEmail, e.email].filter(Boolean);
      let leads = 0, signIns = 0;
      if (e.repEmail) {
        signIns += (await t.result(`update sales_reps set active = false where lower(email) = $1 and active = true`, [e.repEmail])).rowCount;
        const moved = await t.any(`update sales_leads set owner_email = nullif($2, ''), updated_at = now()
          where lower(owner_email) = $1 and stage not in ('WON', 'LOST') returning id, church_name as "churchName"`, [e.repEmail, leadsTo]);
        leads = moved.length;
        for (const l of moved) {
          await t.none(`insert into sales_activities (lead_id, kind, note, actor_email) values ($1, 'STAGE', $2, $3)`,
            [l.id, `${e.fullName} left Churpay; ${leadsTo ? `assigned to ${leadsTo}` : "back on the unassigned list"}`, actor(req)]);
          if (leadsTo) await t.none(`insert into sales_notifications (recipient_email, kind, lead_id, actor_email, title, body) values ($1, 'ASSIGNED', $2, $3, $4, $5)`,
            [leadsTo, l.id, actor(req), `${l.churchName} is yours`, `${e.fullName} left Churpay; the church is now yours.`]);
        }
      }
      if (emails.length) signIns += (await t.result(`update company_staff set active = false, updated_at = now() where lower(email) = any($1::text[]) and active = true`, [emails])).rowCount;
      const assets = await t.any(`select id, name from company_assets where employee_id = $1 and status = 'IN_USE'`, [e.id]);
      for (const a of assets) await t.none(`insert into company_deadlines (title, kind, due_on, repeat, remind_days, note) values ($1, 'OTHER', $2, 'NONE', 7, $3)`,
        [`Collect ${a.name} from ${e.fullName}`, b.lastDay, "From HR › leaving"]);
      await t.none(`insert into team_documents (employee_id, kind, title, filename, mime, size_bytes, data, signed_on, uploaded_by) values ($1, 'OTHER', $2, 'leaving.txt', 'text/plain', $3, $4, $5, $6)`,
        [e.id, `Left on ${b.lastDay}: ${LEAVING_REASONS[reason]}`, Buffer.byteLength(note), Buffer.from(note), b.lastDay, actor(req)]);
      return { leads, signIns, assets: assets.map((a) => a.name) };
    });
    res.json({ ok: true, ...result, unusedLeave, finalPay: `The ${b.lastDay.slice(0, 7)} pay run includes ${e.fullName}. Check pro-rata salary and pay out ${unusedLeave} unused leave days with Adjust.` });
  }));

  // ---- reviews: a regular check-in with each person (owner or the HR person); the person reads what is shared ------
  const REVIEW_COLUMNS = `r.id, r.employee_id as "employeeId", r.period, to_char(r.held_on, 'YYYY-MM-DD') as "heldOn", r.went_well as "wentWell", r.to_improve as "toImprove",
    r.goals, r.rating, to_char(r.next_review_on, 'YYYY-MM-DD') as "nextReviewOn", r.shared, r.reviewer, r.created_at as "createdAt"`;
  function reviewInput(b) {
    const period = text(b.period, 60); if (!period) throw failure(400, "Name the review, like 2026 Q4.");
    if (!isDate(b.heldOn)) throw failure(400, "Choose the day you met.");
    const rating = b.rating === "" || b.rating == null ? null : Math.trunc(Number(b.rating));
    if (rating != null && !(rating >= 1 && rating <= 5)) throw failure(400, "A rating is from 1 to 5.");
    return [period, b.heldOn, text(b.wentWell, 4000), text(b.toImprove, 4000), text(b.goals, 4000), rating, isDate(b.nextReviewOn) ? b.nextReviewOn : null, b.shared !== false && b.shared !== "false"];
  }
  router.get("/hr/employees/:id/reviews", requireOwner, wrap(async (req, res) => {
    res.json({ reviews: await db.any(`select ${REVIEW_COLUMNS} from team_reviews r where r.employee_id = $1 order by r.held_on desc`, [uuid(req.params.id)]) });
  }));
  router.post("/hr/employees/:id/reviews", requireOwner, wrap(async (req, res) => {
    const id = uuid(req.params.id);
    if (!(await db.oneOrNone(`select 1 from team_pay_employees where id = $1`, [id]))) throw failure(404, "That person was not found.");
    const row = await db.one(`insert into team_reviews (employee_id, period, held_on, went_well, to_improve, goals, rating, next_review_on, shared, reviewer)
      values ($1,$2,$3,nullif($4,''),nullif($5,''),nullif($6,''),$7,$8,$9,$10) returning id`, [id, ...reviewInput(req.body || {}), actor(req)]);
    res.status(201).json({ id: row.id });
  }));
  router.patch("/hr/reviews/:id", requireOwner, wrap(async (req, res) => {
    const row = await db.oneOrNone(`update team_reviews set period = $2, held_on = $3, went_well = nullif($4,''), to_improve = nullif($5,''), goals = nullif($6,''), rating = $7,
      next_review_on = $8, shared = $9, updated_at = now() where id = $1 returning id`, [uuid(req.params.id), ...reviewInput(req.body || {})]);
    if (!row) throw failure(404, "That review was not found.");
    res.json({ ok: true });
  }));

  // ---- a rep's own: their claims, their leave and what they have left (sales app) ---------------------------------
  router.get("/hr/me", requireTeam, requireActiveRep, wrap(async (req, res) => {
    const me = await myEmployee(req);
    if (!me) return res.json({ employee: null, claims: [], leave: [] });
    const reviews = await db.any(`select ${REVIEW_COLUMNS} from team_reviews r where r.employee_id = $1 and r.shared = true order by r.held_on desc limit 12`, [me.id]).catch(() => []);
    const [claims, leave, bal] = await Promise.all([
      db.any(`select ${CLAIM_COLUMNS} from team_expense_claims x left join team_pay_employees e on e.id = x.employee_id where x.employee_id = $1 order by x.created_at desc limit 50`, [me.id]),
      db.any(`select ${LEAVE_COLUMNS} from team_leave l join team_pay_employees e on e.id = l.employee_id where l.employee_id = $1 order by l.from_date desc limit 50`, [me.id]),
      balances([me.id]),
    ]);
    res.json({ employee: me, claims, leave, used: bal[me.id] || { annual: 0, sick: 0, family: 0 }, kinds: { leave: LEAVE_KINDS }, kmRateCents: await kmRate(), reviews });
  }));

  return router;
}
