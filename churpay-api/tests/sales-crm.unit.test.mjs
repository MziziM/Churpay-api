import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// auth.js loads db.js, which insists on a connection string at import. Nothing here runs a query.
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { normalizeSuperRole, requireSuperAdmin, requireSuperRole, signSuperToken } = await import("../src/auth.js");
const { leadStatus, commissionKind, statementMonth, forecastChurches, calendarFile, stepFinishedBy, contactFinishesStep, townFromArea } = await import("../src/routes.super-sales.js");

function run(middleware, token) {
  return new Promise((resolve) => {
    const req = { method: "GET", headers: { authorization: `Bearer ${token}` } };
    const res = {
      status(code) {
        return { json: (body) => resolve({ passed: false, code, body }) };
      },
      on() {},
    };
    middleware(req, res, () => resolve({ passed: true, role: req.superAdmin?.superRole }));
  });
}

const owner = signSuperToken("owner@example.test", "OWNER");
const support = signSuperToken("support@example.test", "SUPPORT");
const sales = signSuperToken("rep@example.test", "SALES");

test("SALES is a real super role and does not collapse to OWNER", () => {
  assert.equal(normalizeSuperRole("sales"), "SALES");
  assert.equal(normalizeSuperRole("anything-else"), "OWNER");
});

test("a sales rep's token is refused by every ordinary super route", async () => {
  assert.deepEqual(await run(requireSuperAdmin, sales), { passed: false, code: 403, body: { error: "Forbidden" } });
  assert.equal((await run(requireSuperAdmin, owner)).passed, true);
  assert.equal((await run(requireSuperAdmin, support)).passed, true);
});

test("owner-only routes refuse a sales rep", async () => {
  const result = await run(requireSuperRole("OWNER"), sales);
  assert.equal(result.passed, false);
  assert.equal(result.code, 403);
});

test("only routes that name SALES let a rep through", async () => {
  const crm = requireSuperRole("OWNER", "SALES");
  assert.deepEqual(await run(crm, sales), { passed: true, role: "SALES" });
  assert.deepEqual(await run(crm, owner), { passed: true, role: "OWNER" });
  assert.equal((await run(crm, support)).passed, false);
});

test("SALES is named only where a rep is meant to reach", async () => {
  const superRoutes = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  const named = superRoutes.split("\n").filter((line) => /requireSuperRole\([^)]*"SALES"/.test(line));
  // /me (who am I) and CHUR AI, which answers from the rep's own snapshot; nothing else
  assert.equal(named.length, 2, "routes.super.js should open exactly two routes to SALES");
  assert.ok(named.some((line) => /router\.get\("\/me"/.test(line)));
  assert.ok(named.some((line) => /router\.post\("\/ai\/ask"/.test(line)));

  const salesRoutes = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const guards = [...salesRoutes.matchAll(/router\.(get|post|patch|put|delete)\(\s*"([^"]+)",\s*([A-Za-z]+(?:\("SALES"\))?)/g)];
  assert.ok(guards.length >= 9);
  for (const [, , path, guard] of guards) {
    // The calendar feed is read by a phone's calendar app, which cannot sign in: its long private token is the key.
    if (path.startsWith("/sales/calendar/")) { assert.equal(guard, "requireCalendarToken", `${path} answers to its token only`); continue; }
    if (guard === "requireApprover") { assert.equal(path, "/sales/commission/pay", `${path}: only paying a commission month is open to approvers`); continue; }
    if (guard === "requireOwnPassword") { assert.equal(path, "/sales/me/password", `${path}: staff only change their own password`); continue; }
    if (guard === "requireHr") { assert.match(path, /^\/sales\/team-pay/, `${path}: only Team pay is open to the HR person`); continue; }
    assert.match(guard, /^(requireSales|requireOwner|requireSuperRole\("SALES"\))$/, `${path} must be guarded`);
    assert.match(path, /^\/sales\//, `${path} must stay under /sales`);
  }
  assert.equal(guards.filter(([, , p]) => p.startsWith("/sales/calendar/")).length, 2, "two calendar routes: the feed and one event");
  assert.match(salesRoutes, /\^\[0-9a-f\]\{64\}\$/, "a calendar token is 64 hex characters or it is refused");
  // a rep may never edit a shared template
  assert.match(salesRoutes, /current\.shared \? isRep\(req\) : current\.ownerEmail !== actor\(req\)/);
  // Paying commission and handing leads around are the owner's alone; a rep can only read their own statement.
  const guardOf = (verb, path) => (guards.find(([, v, p]) => v === verb && p === path) || [])[3];
  assert.equal(guardOf("post", "/sales/commission/pay"), "requireApprover"); // the owner, or staff within their limit (batch 3)
  assert.equal(guardOf("post", "/sales/leads/assign"), "requireOwner");
  assert.equal(guardOf("get", "/sales/commission"), "requireSales");
  assert.match(salesRoutes, /const repEmail = isRep\(req\) \? me\.email :/, "a rep's statement is always their own");
  // Managing reps and deleting leads are the owner's alone.
  for (const [, verb, path, guard] of guards) {
    if ((path.startsWith("/sales/reps") && verb !== "get") || verb === "delete") assert.equal(guard, "requireOwner", `${verb} ${path}`);
  }
  // Import, CSV export and attachments are reachable by a rep, and the fixed paths are registered before the
  // /sales/leads/:leadId routes, else Express would read "export.csv" as a lead id.
  for (const path of ["/sales/leads/import", "/sales/leads/export.csv", "/sales/commission/export.csv", "/sales/report", "/sales/activities/:activityId/files/:fileId"]) {
    assert.ok(guards.some(([, , p]) => p === path), `${path} exists`);
    if (path.startsWith("/sales/leads/")) assert.ok(salesRoutes.indexOf(`"${path}"`) < salesRoutes.indexOf('"/sales/leads/:leadId"'), `${path} comes before /sales/leads/:leadId`);
  }
  assert.match(salesRoutes, /const repFilter = isRep\(req\) \? me\.email :/, "a rep's report is always their own");
});

test("lead status is derived from the facts on the lead", () => {
  const now = new Date("2026-09-17T08:00:00Z");
  const soon = "2026-09-18T08:00:00Z";
  const past = "2026-09-16T08:00:00Z";
  assert.deepEqual(leadStatus({ stage: "DEMO", nextStepAt: soon }, now), { label: "Booked", tone: "new" });
  assert.deepEqual(leadStatus({ stage: "DEMO", nextStepAt: past }, now), { label: "Overdue", tone: "late" });
  assert.deepEqual(leadStatus({ stage: "CONTACTED", noAnswerCount: 2, nextStepAt: soon }, now), { label: "No answer ×2", tone: "late" });
  assert.deepEqual(leadStatus({ stage: "CONTACTED", nextStepAt: soon }, now), { label: "Follow up", tone: "wait" });
  assert.deepEqual(leadStatus({ stage: "TRIAL", nextStepAt: soon }, now), { label: "Nudge", tone: "wait" });
  assert.deepEqual(leadStatus({ stage: "NEW" }, now), { label: "New", tone: "new" });
  assert.deepEqual(leadStatus({ stage: "WON", nextStepAt: past }, now), { label: "Won", tone: "ok" });
  assert.deepEqual(leadStatus({ stage: "LOST" }, now), { label: "Lost", tone: "off" });
});

test("reaching the church finishes a step that was due, and a just-contacted lead says Contacted", () => {
  const now = new Date("2026-10-06T10:00:00Z"); // 12:00 in Johannesburg
  const lead = (at) => ({ stage: "CONTACTED", nextStep: "Plan not paid · call them", nextStepAt: at });
  assert.equal(contactFinishesStep(lead("2026-10-05T09:00:00Z"), "CALL", "REACHED", now), true, "overdue step, call answered");
  assert.equal(contactFinishesStep(lead("2026-10-06T19:00:00Z"), "WHATSAPP", "SENT", now), true, "due later today, WhatsApp sent");
  assert.equal(contactFinishesStep(lead("2026-10-07T07:00:00Z"), "CALL", "REACHED", now), false, "planned for tomorrow stays");
  assert.equal(contactFinishesStep(lead("2026-10-05T09:00:00Z"), "CALL", "NO_ANSWER", now), false, "no answer finishes nothing");
  assert.equal(contactFinishesStep(lead("2026-10-05T09:00:00Z"), "NOTE", undefined, now), false, "a note is not contact");
  assert.equal(contactFinishesStep(lead("2026-10-05T09:00:00Z"), "VISIT", undefined, now), true, "a visit");
  assert.deepEqual(leadStatus({ stage: "CONTACTED", lastActivityAt: "2026-10-05T10:00:00Z" }, now), { label: "Contacted", tone: "ok" });
  assert.deepEqual(leadStatus({ stage: "CONTACTED", lastActivityAt: "2026-09-20T10:00:00Z" }, now), { label: "Follow up", tone: "wait" });
});

test("commission follows the workbook: annual beats tier, Starter earns nothing", () => {
  assert.equal(commissionKind("GROWTH"), "GROWTH_MONTHLY");
  assert.equal(commissionKind("CHURPAY_GROWTH_MONTHLY_499"), "GROWTH_MONTHLY");
  assert.equal(commissionKind("CHURCH_PLUS_MONTHLY"), "CHURCH_PLUS_MONTHLY");
  assert.equal(commissionKind("GROWTH_ANNUAL"), "ANNUAL");
  assert.equal(commissionKind("CHURCH_PLUS_ANNUAL"), "ANNUAL");
  assert.equal(commissionKind("STARTER"), null);
  assert.equal(commissionKind(""), null);
});

test("a statement month is a real month, else this month in church time", () => {
  assert.equal(statementMonth("2026-08"), "2026-08-01");
  assert.equal(statementMonth("2026-13", new Date("2026-09-17T08:00:00Z")), "2026-09-01");
  assert.equal(statementMonth("drop table", new Date("2026-09-17T08:00:00Z")), "2026-09-01");
  // 23:30 UTC on the 30th is already October in South Africa
  assert.equal(statementMonth(null, new Date("2026-09-30T23:30:00Z")), "2026-10-01");
});

test("the onboarding form's rep code is cleaned before it is stored", async () => {
  const publicRoutes = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
  assert.match(publicRoutes, /salesRepCode[^;]+replace\(\/\[\^a-z0-9-\]\/g, ""\)\.slice\(0, 40\)/);
});

test("the month's forecast weighs open leads by stage", () => {
  assert.equal(forecastChurches({}), 0);
  assert.equal(Math.round(forecastChurches({ NEW: 2, CONTACTED: 1, DEMO: 2, ONBOARDING: 1, TRIAL: 1, WON: 9, LOST: 9 }) * 100) / 100, 2.2);
});

test("the calendar file is valid enough for a phone: escaped text, UTC times, folded lines", () => {
  const ics = calendarFile("Churpay sales · Sarah", [
    { id: "cbba73fc-41ef-4540-a211-afb6075ad283", churchName: "Grace, Hope; Love", nextStep: "Demo", nextStepAt: "2026-09-25T12:00:00Z", stage: "DEMO", contactName: "Pastor N. Mahlangu", phone: "082 123 4567", area: "Tembisa" },
    { id: "x", churchName: "No date", nextStepAt: null },
  ], new Date("2026-09-21T08:00:00Z"));
  assert.match(ics, /^BEGIN:VCALENDAR\r\n/);
  assert.match(ics, /END:VCALENDAR\r\n$/);
  assert.equal((ics.match(/BEGIN:VEVENT/g) || []).length, 1, "a lead with no date is left out");
  assert.match(ics, /DTSTART:20260925T120000Z/);
  assert.match(ics, /DTEND:20260925T124500Z/, "a demo is 45 minutes");
  assert.match(ics, /SUMMARY:Demo · Grace\\, Hope\\; Love/);
  assert.match(ics, /TRIGGER:-PT30M/);
  for (const line of ics.split("\r\n")) assert.ok(Buffer.byteLength(line) <= 75, `line too long: ${line}`);
});

// Production had four leads with activity history and an empty "Last activity" column: only the rep's own log-activity
// endpoint stamped the lead, so system, import, assign and stage activities left it null.
test("every logged activity stamps the lead it belongs to", async () => {
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const helper = source.slice(source.indexOf("async function logActivity"), source.indexOf("async function syncLeads"));
  assert.match(helper, /insert into sales_activities/);
  assert.match(helper, /update sales_leads set\s*\n?\s*last_activity_at = now\(\)|update sales_leads set last_activity_at = now\(\)/);
  // and nobody stamps it again on the side
  assert.equal(
    source.split("update sales_leads set last_activity_at = now(), updated_at = now() where id = $1").length - 1,
    1
  );
});

test("church kit: the rep earns a share of what Churpay keeps, never below zero", async () => {
  const { hardwareCommissionCents, HARDWARE_ITEMS } = await import("../src/routes.super-sales.js");
  // floor kiosk with the iPad 10th gen: R16,900 − R13,700 = R3,200 kept, 10% = R320
  assert.equal(hardwareCommissionCents({ priceCents: 1690000, costCents: 1370000, quantity: 1, commissionBp: 1000 }), 32000);
  assert.equal(hardwareCommissionCents({ priceCents: 39000, costCents: 29000, quantity: 3, commissionBp: 1000 }), 3000);
  // the free first QR pack loses money: no commission, not a negative one
  assert.equal(hardwareCommissionCents({ priceCents: 0, costCents: 40000, quantity: 1, commissionBp: 1000 }), 0);
  for (const item of HARDWARE_ITEMS) {
    assert.ok(item.priceCents >= item.costCents, `${item.code} sells below cost`);
    assert.match(item.code, /^[A-Z0-9_]+$/);
  }
});

test("church health: the status after the sale reads the checklist and the last gift", async () => {
  const { withStatus } = await import("../src/sales-church-health.js");
  const day = 864e5; const ago = (d) => new Date(Date.now() - d * day).toISOString();
  assert.equal(withStatus({ paystackConnected: false }).status.key, "NO_PAYSTACK");
  assert.equal(withStatus({ paystackConnected: true }).status.key, "NOT_LIVE");
  assert.equal(withStatus({ paystackConnected: true, firstGiftAt: ago(90), lastGiftAt: ago(30), givers30: 0 }).status.key, "STOPPED");
  assert.equal(withStatus({ paystackConnected: true, firstGiftAt: ago(60), lastGiftAt: ago(2), givers30: 9 }).status.label, "9 of 20 givers");
  const healthy = withStatus({ paystackConnected: true, qrStands: true, firstGiftAt: ago(60), lastGiftAt: ago(1), givers30: 24 });
  assert.equal(healthy.status.key, "HEALTHY");
  assert.equal(healthy.done, 5);
});

test("every church that signs up on churpay.com reaches the CRM, rep link or not (founder 2026-10-03: Raise Tabernacle)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const block = src.slice(src.indexOf("const signedUp = await db.any("), src.indexOf("const moved = await db.any("));
  assert.match(block, /'WEBSITE', 'Signed up on churpay\.com'/);
  assert.match(block, /'ONBOARDING', o\.id, 'system', o\.created_at/);
  assert.match(block, /not exists \(select 1 from sales_leads l where l\.onboarding_request_id = o\.id\)/);
  assert.match(block, /not in \('rejected', 'declined'\)/);
  // it runs after the rep's link has had its chance to claim the sign-up, and before approval moves the stage
  assert.ok(src.indexOf("const viaLink = await db.any(") < src.indexOf("const signedUp = await db.any("));
});

test("a CRM photo opens over the lead, with Close and the phone's back button returning to it (founder 2026-10-04)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  const css = await readFile(new URL("../public/super/sales-crm.css", import.meta.url), "utf8");
  assert.doesNotMatch(js, /sales-crm-thumb'\); link\.target='_blank'/);
  assert.match(js, /make\('dialog','sales-crm-photo-view'\)/);
  assert.match(js, /history\.pushState\(\{salesCrmPhoto:true\},''\)/);
  assert.match(js, /window\.addEventListener\('popstate',remove\)/);
  assert.match(css, /\.sales-crm-photo-view\[open\]\{display:flex\}/);
});

test("a planned step is finished in one tap and stops being the next step; Demo booked moves the lead to Demo (founder 2026-10-05)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  const api = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(js, /\['VISIT','','Church visited','map-pin'/);
  assert.match(js, /\['CALL','BOOKED','Demo booked','calendar-plus'/);
  assert.match(js, /var nextValue=(?:voicemail\?'WhatsApp: follow up on the voicemail':)?noAnswer\?'Call again':booked\?'Demo':\(planDone\|\|stale\)\?'':/);
  assert.match(js, /if\(booked\) body\.stage='DEMO';/);
  assert.match(api, /when \$9 and stage in \('NEW','CONTACTED'\) then 'DEMO'/);
});

test("a logged visit finishes 'Visit church'; a call never finishes 'Call to book a demo' unless it booked one (founder 2026-10-05)", () => {
  assert.equal(stepFinishedBy("Visit church", "VISIT", null), true);
  assert.equal(stepFinishedBy("Visit church", "CALL", "REACHED"), false);
  assert.equal(stepFinishedBy("Call the pastor", "CALL", "REACHED"), true);
  assert.equal(stepFinishedBy("Call the pastor", "CALL", "NO_ANSWER"), false);
  assert.equal(stepFinishedBy("Call to Book Demo", "CALL", "REACHED"), false);
  assert.equal(stepFinishedBy("Call to Book Demo", "CALL", "REACHED", { booked: true }), true);
  assert.equal(stepFinishedBy("Demo for the elders", "DEMO", null), true);
});

test("the person a lead belongs to is its Rep, so 'Owner' only ever means the account role (founder 2026-10-05)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(js, /fact\('ob-profile','Rep',lead\.ownerName\|\|'Nobody yet'\)/);
  assert.match(js, /\{key:'ownerEmail',label:'Rep',type:'select'/);
  assert.doesNotMatch(js, /no owner yet/);
});

test("the scorecard counts demos booked (moved to the Demo stage) and shows demos held beside them (founder 2026-10-05)", async () => {
  const api = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(api, /a\.note ilike '%→ DEMO%' or a\.note ilike 'Moved to Demo%'/);
  assert.match(api, /as "demosHeld"/);
  assert.match(js, /'Demos booked',d\.me\.demos/);
});

test("a Lost church that signs up within 6 months goes back to the rep who worked it (founder 2026-10-07)", async () => {
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const block = source.slice(source.indexOf("const revived = await db.any("), source.indexOf("for (const row of revived)"));
  assert.match(block, /l\.stage = 'LOST' and l\.lost_at is not null/);
  assert.match(block, /o\.created_at >= l\.lost_at and o\.created_at < l\.lost_at \+ interval '6 months'/);
  // another rep's signup link wins; a rep who has left hands the church back to the owner
  assert.match(block, /lr\.email is null or lower\(coalesce\(l\.owner_email, ''\)\) = lower\(lr\.email\)/);
  assert.match(block, /and not r\.active\)\s*then null else l\.owner_email end/);
  // open leads are matched first, and the comeback runs before a new lead is made for the sign-up
  assert.ok(source.indexOf("const linked = await db.any(") < source.indexOf("const revived = await db.any("));
  assert.ok(source.indexOf("const revived = await db.any(") < source.indexOf("const viaLink = await db.any("));
});

test("Team pay: owner only, SARS deductions only once registered, a rep's CRM month is never paid twice (founder 2026-10-07)", async () => {
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  for (const m of source.matchAll(/router\.(get|post|patch|delete)\(\s*"(\/sales\/team-pay[^"]*)",\s*(\w+)/g)) {
    // the HR person prepares (team list, runs, lines); approving, paying, reopening, deleting and SARS settings are the owner's
    const ownerOnly = /\/(approve|paid|reopen)$/.test(m[2]) || m[2] === "/sales/team-pay/settings" || m[1] === "delete";
    assert.equal(m[3], ownerOnly ? "requireOwner" : "requireHr", `${m[1]} ${m[2]}`);
  }
  const price = source.slice(source.indexOf("async function priceTeamItem"), source.indexOf("async function teamCommission"));
  assert.match(price, /if \(settings\.sarsRegistered\)/);
  const commission = source.slice(source.indexOf("async function teamCommission"), source.indexOf("async function buildTeamItems"));
  assert.match(commission, /if \(st\.paid\) return \{ commissionCents: 0/);
  const paidAt = source.indexOf('"/sales/team-pay/runs/:id/paid"');
  const paid = source.slice(paidAt, source.indexOf('"/sales/team-pay/runs/:id",', paidAt));
  assert.match(paid, /insert into sales_commission_statements/);
  assert.match(paid, /status !== "APPROVED"/);
  const payments = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(payments, /export function calculatePayrollStatutory\(/);
});

test("HR fills itself: every active sales rep who can sign in, and the CEO, once each (founder 2026-10-07)", async () => {
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const sync = source.slice(source.indexOf("async function syncTeam"), source.indexOf('"/sales/team-pay",'));
  assert.match(sync, /c\.super_role = 'SALES'/);
  assert.match(sync, /not exists \(select 1 from team_pay_employees e where lower\(e\.rep_email\) = lower\(r\.email\) or lower\(e\.email\) = lower\(r\.email\)\)/);
  assert.match(sync, /e\.role_title = 'CEO'/);
  assert.match(source, /await syncTeam\(req\);/);
});

test("CRM release 1 (founder 2026-10-08): first steps ten a day on working days, scores, the after-demo sequence", async () => {
  const { planSlots, leadScore, AFTER_DEMO_SEQUENCE } = await import("../src/routes.super-sales.js");
  const slots = planSlots(12, { "2026-10-09": 8 }, { from: new Date("2026-10-08T10:00:00Z") }).map((d) => d.toISOString());
  assert.equal(slots[0], "2026-10-09T11:00:00.000Z"); // Friday 13:00 SAST, after the 8 already planned
  assert.equal(slots[2], "2026-10-12T07:00:00.000Z"); // the weekend skipped: Monday 09:00 SAST
  assert.equal(leadScore({ stage: "DEMO", sizeBand: "LARGE", source: "REFERRAL", lastActivityAt: new Date(), noAnswerCount: 0 }), 95);
  assert.equal(leadScore({ stage: "WON" }), null);
  for (const [i, kind] of [[0, "WHATSAPP"], [1, "CALL"], [2, "EMAIL"]]) assert.ok(stepFinishedBy(AFTER_DEMO_SEQUENCE[i].step, kind, "REACHED"), `step ${i + 1} is finished by ${kind}`);
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(source, /const planned = ownerEmail \? await db\.tx\(\(t\) => planFirstSteps\(t, ownerEmail, newIds\)\) : 0;/);
});

test("CRM release 2 (founder 2026-10-08): email from Churpay refuses a bounced address, proposals are token-only, sources and stock are the owner's", async () => {
  const source = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const send = source.slice(source.indexOf('"/sales/leads/:leadId/email"'), source.indexOf('"/sales/leads/:leadId/proposals"'));
  assert.match(send, /from email_bounces where lower\(email\) = lower\(\$1\) and resolved_at is null/);
  assert.match(send, /replyTo: replyAddressFor\(lead\.id\) \|\| me\.email/);
  assert.match(send, /sent\.provider !== "resend"/); // never says "sent" when it was only written to the log
  assert.match(source, /Math\.min\(isRep\(req\) \? 3 : 12,/); // a rep offers at most 3 free months
  for (const path of ["/sales/sources", "/sales/kit/stock", "/sales/kit/stock/:code", "/sales/hardware/:saleId/delivery"]) {
    assert.match(source, new RegExp(`"${path.replace(/[/:]/g, (c) => "\\" + c)}",\\s*requireOwner`), `${path} is the owner's`);
  }
  const pub = await readFile(new URL("../src/routes.public-proposals.js", import.meta.url), "utf8");
  assert.match(pub, /\^\[A-Za-z0-9_-\]\{16,64\}\$/);
  assert.doesNotMatch(pub, /select \*/);
});

test("a booked demo can be postponed; twice makes the church cooling; a passed demo asks what happened (2026-10-08)", async () => {
  const { demoAwaiting, isCooling, leadStatus, leadScore, POSTPONE_REASONS } = await import("../src/routes.super-sales.js");
  const now = new Date("2026-10-08T10:00:00Z");
  const booked = { stage: "DEMO", nextStep: "Demo", nextStepAt: "2026-10-09T08:00:00Z", sequence: null, postponedCount: 0 };
  assert.equal(demoAwaiting(booked), true);
  assert.equal(demoAwaiting({ ...booked, sequence: "AFTER_DEMO" }), false, "the demo was held: follow-ups run");
  assert.equal(demoAwaiting({ ...booked, nextStep: "Call again" }), false, "a Demo-stage lead whose step is a call is not waiting on a demo");
  assert.equal(leadStatus(booked, now).label, "Booked");
  assert.equal(leadStatus({ ...booked, nextStepAt: "2026-10-08T07:00:00Z" }, now).label, "Did it happen?");
  assert.equal(leadStatus({ ...booked, nextStep: "Call again", nextStepAt: "2026-10-08T07:00:00Z" }, now).label, "Overdue");
  assert.equal(isCooling({ ...booked, postponedCount: 1 }), false);
  assert.equal(isCooling({ ...booked, postponedCount: 2 }), true);
  assert.ok(leadScore({ ...booked, postponedCount: 2 }, now) < leadScore(booked, now));
  assert.deepEqual(Object.keys(POSTPONE_REASONS), ["CHURCH", "REP", "NO_SHOW"]);
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(src, /"\/sales\/leads\/:leadId\/postpone",\s*requireSales/);
  assert.match(src, /postponed_count = postponed_count \+ 1/);
  // a postponement is a timeline line, not a rep activity (activity counts leave STAGE out)
  assert.match(src, /logActivity\(t, lead\.id, \{ kind: "STAGE", note,/);
});

test("a comment on a church with no timeline is a note that is not contact, and tells the other side (2026-10-08)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = src.slice(src.indexOf('"/sales/leads/:leadId/comments"'), src.indexOf("// Correct a timeline entry"));
  assert.match(route, /requireSales/);
  assert.match(route, /await loadLead\(req, req\.params\.leadId\)/, "a rep comments only on their own churches");
  assert.match(route, /insert into sales_activities \(lead_id, kind, note, actor_email\) values \(\$1, 'NOTE'/);
  assert.doesNotMatch(route, /last_activity_at|next_step|sequence/, "status, next step and follow-ups stay as they are");
  assert.match(route, /kind: "COMMENT"/);
  const crm = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(crm, /request\('\/leads\/'\+lead\.id\+'\/comments'/);
});

test("a lead's town is read from a street address: the suburb, not the street, postcode, province or church (founder 2026-10-12)", () => {
  assert.equal(townFromArea("Phase 3, 14754 Amanda Street, Protea Glen, Johannesburg 1818"), "Protea Glen");
  assert.equal(townFromArea("Mamelodi, Pretoria"), "Mamelodi");
  assert.equal(townFromArea("Shammah Urban Church, 1671 Block G, Pretoria"), "Pretoria");
  assert.equal(townFromArea("304 Section E, Ekangala, 1021"), "Ekangala");
  assert.equal(townFromArea("5 Rente St, Ormonde. Joburg South (Xavier Licence Department)"), "Ormonde");
  assert.equal(townFromArea("Westonaria"), "Westonaria");
  assert.equal(townFromArea("Tembisa, Gauteng"), "Tembisa");
  assert.equal(townFromArea(""), "");
});

test("the CRM has a voicemail button beside No answer, a call list, and a demo outcome form (founder 2026-10-12)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(js, /\['CALL','VOICEMAIL','Left voicemail'/);
  assert.match(js, /function doneList\(\)\{ return \[0,1,8,/);
  assert.match(js, /function callList\(\)/);
  assert.match(js, /key:'objections',label:'Their questions and objections'/);
});

test("a WhatsApp chat is pasted as text, not a screenshot, and each message lands on the right side (founder 2026-10-13)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  const parse = new Function(js.slice(js.indexOf("  var WA_HEAD="), js.indexOf("  function chatText(")) + "; return parseWaChat;")();
  const lead = { contactName: "Pastor Thabo Mokoena" };
  // iPhone copy of several messages; the rep's CRM name is longer than her WhatsApp name
  const ios = parse("[13/10/2026, 09:12:05] Sine Mayinjana: Good morning Pastor\nCan we meet?\n[13/10/2026, 09:40:11] Thabo Mokoena: Thursday 10am", "CHURCH", lead, "Sinemincili Mayinjana");
  assert.deepEqual(ios.map((m) => [m.from, m.text]), [["REP", "Good morning Pastor\nCan we meet?"], ["CHURCH", "Thursday 10am"]]);
  // an exported chat line, and a short WhatsApp name
  const android = parse("13/10/2026, 09:12 - Sine: Hi pastor\n13/10/2026, 09:40 - Pastor T: Call me after 2", "CHURCH", lead, "Sinemincili Mayinjana");
  assert.deepEqual(android.map((m) => m.from), ["REP", "CHURCH"]);
  // one message copied on its own has no header: it is their reply on the reply form
  assert.deepEqual(parse("We will discuss with the board.", "CHURCH", lead, "Sine").map((m) => m.from), ["CHURCH"]);
  assert.match(js, /\['WHATSAPP','REACHED','WhatsApp reply received','message-reply'/);
  assert.match(js, /function chatView\(chat, loggedAt, box, newestFirst\)/);
  // founder 2026-11-23: "allow new texts be the one that come first to avoid scrolling down"
  assert.match(js, /\(newestFirst\?\(chat\|\|\[\]\)\.slice\(\)\.reverse\(\):\(chat\|\|\[\]\)\)\.forEach/);
  assert.match(js, /var parts=item\.acts\.slice\(\); var newest=item\.acts\[0\];/);
  assert.match(js, /parts\.forEach\(function\(a\)\{ chatView\(a\.chat,a\.createdAt,chatBox,true\); \}\);/);
  assert.match(js, /appendChild\(chatView\(a\.chat,a\.createdAt,null,true\)\)/);
  assert.match(js, /prev\.appendChild\(chatView\(chat\)\)/); // the preview while pasting keeps WhatsApp's order
});

test("back-to-back WhatsApp entries read as one conversation with a time on every message (founder 2026-10-14)", async () => {
  const js = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(js, /if\(isChat&&last&&last\.chat\) last\.acts\.push\(a\)/);
  assert.match(js, /m\.at\|\|\(loggedAt\?whenLabel\(loggedAt\):''\)/);
});

// Promising (founder 2026-10-19: 'we dont have promising on our crm?' → 'yes build both')
test("promising: Hot and Warm by the score or marked by a rep, most promising first; a mark adds 15", async () => {
  const { leadScore, promisingLeads } = await import("../src/routes.super-sales.js");
  const now = new Date("2026-10-19T10:00:00Z");
  const base = { stage: "NEW", source: "PHONE", noAnswerCount: 0, lastActivityAt: null };
  assert.equal(leadScore(base, now), 10);
  assert.equal(leadScore({ ...base, promisingAt: "2026-10-19T09:00:00Z" }, now), 25, "a rep's mark adds 15");
  const leads = [
    { ...base, churchName: "Cold" },
    { ...base, churchName: "Marked", promisingAt: "2026-10-19T09:00:00Z" },
    { ...base, churchName: "Demo", stage: "DEMO" },
    { ...base, churchName: "Trial", stage: "TRIAL" },
    { ...base, churchName: "Won", stage: "WON", promisingAt: "2026-10-19T09:00:00Z" },
  ];
  assert.deepEqual(promisingLeads(leads, now).map((l) => l.churchName), ["Trial", "Demo", "Marked"]);
});

test("promising: the pill, the score on the tag, and the mark on a church's page", async () => {
  const src = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(src, /\['promising','Promising'\]/);
  assert.match(src, /\(l\.score>=70\?'Hot':'Warm'\)\+' · '\+l\.score/, "the number shows on the tag, not only on hover");
  assert.match(src, /'\/leads\/'\+lead\.id\+'\/promising'/);
  const api = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = api.slice(api.indexOf('"/sales/leads/:leadId/promising"'), api.indexOf("// ---- proposals"));
  assert.match(route, /loadLead\(req, req\.params\.leadId\)/, "a rep marks only churches they can see");
  assert.doesNotMatch(route, /logActivity\(/, "a mark is not contact with the church: last_activity_at stays");
});
