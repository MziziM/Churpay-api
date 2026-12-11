import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Reports (founder 2026-10-21: "yes build it, 1. yes new button 2. your suggestion allowing main admin to have full
// access to all reports 3 your suggestion 4 yes .. make sure graphs are aligned correctly").
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { reportAccess, reportPeriod, fitParams, REPORT_SQL } = await import("../src/pastor-reports.js");
const { lastMonth, attentionLines, buildPastorMonthEmail } = await import("../src/pastor-month.js");
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const routes = await read("../src/routes.payments.js");

test("who sees what: main admin and pastor everything, finance the money, a leader their groups, the office nothing", () => {
  const all = ["overview", "giving", "finance", "people", "services", "ministry"];
  assert.deepEqual(reportAccess("admin", "GROWTH").sections, all);
  assert.deepEqual(reportAccess("pastor", "CHURCH_PLUS").sections, all);
  assert.deepEqual(reportAccess("finance", "GROWTH").sections, ["overview", "giving", "finance"]);
  assert.equal(reportAccess("finance", "GROWTH").people, false);
  assert.deepEqual(reportAccess("connect_group_leader", "GROWTH").sections, ["ministry"]);
  assert.deepEqual(reportAccess("secretary", "GROWTH").sections, []);
  assert.deepEqual(reportAccess("member", "GROWTH").sections, []);
});

test("plans: the Pastor's view on every plan, the full reports on Growth and up", () => {
  const starter = reportAccess("admin", "STARTER");
  assert.deepEqual(starter.sections, ["overview"]);
  assert.deepEqual(starter.locked, ["giving", "finance", "people", "services", "ministry"]);
  assert.equal(reportAccess("admin", "ENTERPRISE").locked.length, 0);
});

test("the period is clamped: never after today, never longer than two years, the financial year from its start month", () => {
  const p = reportPeriod({ from: "2026-03-01", to: "2026-10-15", fyStart: 3 });
  assert.equal(p.fyFrom, "2026-03-01"); assert.equal(p.fyTo, "2027-02-28");
  assert.equal(reportPeriod({ from: "2026-02-01", to: "2026-02-10", fyStart: 3 }).fyFrom, "2025-03-01");
  assert.ok(reportPeriod({ to: "2999-01-01" }).to <= new Date(Date.now() + 2 * 3600e3).toISOString().slice(0, 10));
  const long = reportPeriod({ from: "2019-01-01", to: "2026-10-01" });
  assert.ok(long.from >= "2024-09-30");
  assert.equal(reportPeriod({ from: "nonsense", to: "2026-10-12" }).from, "2026-10-01");
});

test("each query gets only the parameters it uses (Postgres refuses unused ones)", () => {
  assert.deepEqual(fitParams("a $4 b $1 c $4 $6::date[]", [1, 2, 3, 4, 5, 6]), ["a $2 b $1 c $2 $3::date[]", [1, 4, 6]]);
});

test("the report uses Finance's own rules, word for word, so the totals match Finance › Reports", () => {
  const lit = (name) => { const m = new RegExp(`^const ${name} =\\s*\\n?\\s*("(?:[^"\\\\]|\\\\.)*"|\`[^\`]*\`);`, "m").exec(routes); assert.ok(m, name); return m[1]; };
  assert.equal(REPORT_SQL.TX_BASE_STATUS_EXPR, JSON.parse(lit("TX_BASE_STATUS_EXPR")));
  assert.equal(REPORT_SQL.TX_EFFECTIVE_DATE_SQL, JSON.parse(lit("TX_EFFECTIVE_DATE_SQL")));
  assert.equal(REPORT_SQL.CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL, JSON.parse(lit("CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL")));
  assert.equal(REPORT_SQL.VISITOR_TAG_SQL("cp"), JSON.parse(lit("VISITOR_PROFILE_TAG_FILTER_SQL")).replace(/%PROFILE_ALIAS%/g, "cp"));
  const note = JSON.parse(lit("PI_NOTE_TYPE_TEXT_SQL"));
  assert.ok(REPORT_SQL.PI_SOURCE_UPPER_SQL.includes(note), "PI source reads the note type the same way");
  assert.match(routes, /const PASTOR_REPORT_SQL = Object\.freeze\(\{\n  TX_BASE_STATUS_EXPR,\n  TX_EFFECTIVE_DATE_SQL,\n  PI_SOURCE_UPPER_SQL,/);
});

test("the routes: the report for staff, the monthly switch for the main admin, a copy to me", () => {
  assert.match(routes, /router\.get\("\/admin\/reports\/pastor", requireStaff,/);
  assert.match(routes, /router\.post\("\/admin\/reports\/pastor\/monthly", requireAdmin,/);
  assert.match(routes, /router\.post\("\/admin\/reports\/pastor\/send-me", requireStaff,/);
  assert.match(routes, /leaderPk: req\.user\?\.id/);
});

test("the Pastor's month: last month, once a person, the 1st from 07:00, off when the main admin says so", async () => {
  assert.deepEqual(lastMonth("2026-11-01"), { from: "2026-10-01", to: "2026-10-31", label: "October 2026", key: "2026-10" });
  assert.equal(lastMonth("2027-01-01").key, "2026-12");
  const src = await read("../src/pastor-month.js");
  assert.match(src, /if \(now\.getUTCDate\(\) !== 1 \|\| now\.getUTCHours\(\) < 7\)/);
  assert.match(src, /coalesce\(\(c\.admin_portal_settings->>'pastorMonthEmail'\)::boolean, true\)/);
  assert.match(src, /not coalesce\(c\.is_demo, false\)/);
  assert.match(src, /on conflict do nothing returning id/);
  assert.match(await read("../migrations/20261021_0900__pastor_report_sends.sql"), /create unique index if not exists pastor_report_sends_once/);
  assert.match(await read("../src/notification-jobs.js"), /results\.jobs\.pastorMonth = await runPastorMonthReports\(/);
  assert.match(await read("../src/messaging-twilio.js"), /pastor_month: "MARKETING"/);
});

test("the email: four figures, a giving strip in table cells (mail apps drop SVG), what needs the pastor's eye", () => {
  const report = {
    giving: { total: 148600, change: 9.2, givers: 318, firstTimeGivers: 23, months: [{ month: "2026-09", total: 141000 }, { month: "2026-10", total: 148600 }] },
    services: { average: 412, change: 6 }, people: { everyone: 1284, new: 38 },
    attention: [{ key: "quiet", count: 14, monthly: 9800 }, { key: "missed", count: 37, inGroup: 9 }, { key: "returned", came: 46, back: 19 }],
  };
  const mail = buildPastorMonthEmail({ church: { name: "Grace Family Church" }, report, month: lastMonth("2026-11-01"), recipientName: "Thandi" });
  assert.equal(mail.subject, "Grace Family Church: your month in numbers, October 2026");
  assert.doesNotMatch(mail.html, /<svg[^>]*>\s*<polyline|<polyline/);
  assert.match(mail.html, /R148 600/);
  assert.match(mail.html, /\+9,2% on last year/);
  assert.match(mail.html, />Oct</);
  assert.match(mail.html, /\/admin\/portal#reports/);
  const lines = attentionLines(report);
  assert.equal(lines.length, 3);
  assert.match(lines[0], /^14 regular givers have gone quiet/);
  assert.match(lines[2], /19 of 46 first-timers came back \(41%\)/);
});

test("the portal: a Reports button in the top bar, its own page, gated by role, charts drawn to the card's width", async () => {
  const html = await read("../public/admin/beta.html");
  assert.match(html, /<button type="button" data-tab="reports"><i class="ti ti-chart-line" aria-hidden="true"><\/i> Reports<\/button>\n      <button type="button" data-tab="forms"/);
  assert.match(html, /<section class="panel has-sunset" data-panel="reports"/);
  assert.match(html, /\/admin\/beta-reports\.js\?v=/);
  assert.match(html, /\/admin\/beta-reports\.css\?v=/);
  const app = await read("../public/admin/beta-app.js");
  assert.match(app, /if\(panelName === 'reports'\) return \['admin','super','pastor','finance','accountant','connect_group_leader'/);
  assert.match(app, /if\(!panel \|\| panel\.getAttribute\('data-panel'\) === 'reports'\) return;/);
  const js = await read("../public/admin/beta-reports.js");
  assert.match(js, /var W = Math\.max\(220, Math\.floor\(host\.clientWidth/, "drawn at the real width, so text stays 11px");
  assert.match(js, /step = \(f <= 1 \? 1 : f <= 2 \? 2 : f <= 2\.5 \? 2\.5 : f <= 5 \? 5 : 10\) \* p/, "round axis steps");
  assert.match(js, /if \(\(N - 1 - i\) % every\) return;/, "x labels spaced from the latest so they never touch");
  assert.match(js, /window\.addEventListener\('resize'/);
  const css = await read("../public/admin/beta-reports.css");
  assert.match(css, /grid-template-rows:subgrid/, "trend cards share rows, so charts in a row line up");
  assert.match(css, /\.rp-grid-3\{grid-template-columns:repeat\(3,minmax\(0,1fr\)\)\}/, "equal columns");
});

test("CHUR AI reads the reports from figures only: the sections the reader may open, and never a name", async () => {
  const { reportFacts, readingScope, READ_INSTRUCTIONS, ASK_INSTRUCTIONS } = await import("../src/pastor-reports-ai.js");
  const report = {
    period: { from: "2026-10-01", to: "2026-10-21", fyFrom: "2026-03-01" },
    giving: { total: 55700, lastYear: 131600, change: -57.7, financialYear: 1642850, gifts: 107, givers: 105, averageGift: 521, months: [{ month: "2026-10", total: 55700, lastYear: 131600, digitalShare: 80 }] },
    quietGivers: [{ id: "x", name: "Pieter Baloyi", monthly: 917 }],
    services: { weeks: ["2026-10-18"], inPerson: [0], firstTimers: [0], average: 189, change: 3.8, onlineAverage: 9, checkingIn: true, missed: [{ id: "y", name: "Nomsa Dube", inGroup: true }], lastSunday: { date: "2026-10-21", inPerson: 0, online: 9, children: 0, firstTimers: 0 } },
  };
  const facts = reportFacts(report);
  assert.doesNotMatch(facts, /Pieter|Baloyi|Nomsa|Dube/, "names never reach CHUR AI");
  assert.match(facts, /Regular givers .* no gift in the last 60 days: 1, together about R917 a month before\./);
  assert.match(facts, /missed the last four Sundays: 1 \(1 of them in a group\)/);
  assert.match(facts, /was an online service only: 9 online/);
  assert.match(facts, /Giving in the period: R55 700 from 107 gifts by 105 givers/);
  assert.doesNotMatch(facts, /Bank balance|Budget "/, "finance figures only when the reader may open Finance");
  assert.equal(readingScope({ sections: ["giving", "overview", "finance"] }), "finance,giving,overview");
  assert.match(READ_INSTRUCTIONS, /## What the numbers say[\s\S]*## Worth a look[\s\S]*## Next steps/);
  assert.match(ASK_INSTRUCTIONS, /never name a person/);
  const routes = await read("../src/routes.payments.js");
  assert.match(routes, /router\.post\("\/admin\/reports\/pastor\/ai\/read", requireStaff,/);
  assert.match(routes, /router\.post\("\/admin\/reports\/pastor\/ai\/ask", requireStaff,/);
  assert.match(routes, /surface: "reports_read", churchId/, "counts against the church's CHUR AI allowance");
  assert.match(await read("../migrations/20261021_1200__church_report_readings.sql"), /unique \(church_id, period_from, period_to, scope\)/);
  const js = await read("../public/admin/beta-reports.js");
  assert.match(js, /card\('CHUR AI reads the numbers'/);
  assert.match(js, /svg\('ob-ask'\)/, "the Ask AI picture, as in every other CHUR AI window");
});

test("the Pastor's month WhatsApp waits for Meta's approval of its template", async () => {
  assert.match(await read("../src/pastor-month.js"), /contentSidFor\("pastor_month"\) && \(await whatsappTemplateApproved\(contentSidFor\("pastor_month"\)\)/);
});

test("every chart shows the values behind a month or week: point, tap or arrow keys, never hover-only", async () => {
  const js = await read("../public/admin/beta-reports.js");
  assert.match(js, /root\.addEventListener\('pointermove', function \(ev\) \{ if \(ev\.pointerType === 'mouse'\) show\(at\(ev\)\); \}\);/);
  assert.match(js, /root\.addEventListener\('pointerdown'/, "a tap opens it on a phone or tablet");
  assert.match(js, /ev\.key === 'ArrowLeft' \|\| ev\.key === 'ArrowRight'/, "and the keyboard steps through it");
  assert.match(js, /if \(!host\.closest\('#rpPrint'\)\) hitLayer\(host, root, tipInfo\);/);
  assert.match(js, /tipFmt: money/, "full rands in the tooltip, short ones on the axis");
  assert.match(js, /if \(isOpen === wasOpen\) return;/, "the portal touching the panel's classes no longer redraws (and wipes) the charts");
  assert.match(js, /if \(Math\.floor\(h\.clientWidth\) !== h\.__w\) draw\(h\);/);
  assert.match(await read("../public/admin/beta-reports.css"), /\.rp-tip\{position:absolute;/);
});

test("the Pastor's month WhatsApp is counted as MARKETING, the category Meta approved it in (2026-10-21)", async () => {
  const { TEMPLATE_CONVERSATION_TYPES } = await import("../src/messaging-twilio.js");
  assert.equal(TEMPLATE_CONVERSATION_TYPES.pastor_month, "MARKETING");
});

test("Services counts children typed in a headcount, not only children checked in (founder 2026-12-11)", async () => {
  const src = await read("../src/pastor-reports.js");
  assert.match(src, /greatest\(coalesce\(\(select max\(ar\.children_count\) from church_attendance_records ar where ar\.service_id = s\.id\), 0\),\s*\(select count\(distinct coalesce\(cc\.household_child_id::text, cc\.id::text\)\) from church_children_checkins cc where cc\.service_id = s\.id\)\) as children/);
});
