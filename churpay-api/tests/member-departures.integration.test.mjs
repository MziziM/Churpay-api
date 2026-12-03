// Deceased and left church (founder 2026-12-03: "i want to add deceased and left church button on members and tab").
// 1. The rules and the places that use them (always runs).
// 2. On a throwaway copy of the local test database: the real API asked by two churches' admins, then the shared
//    pieces called directly (the after-commit cancel, the senders, the jobs). Skipped when no local *_test database.
import test from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import jwt from "jsonwebtoken";
import bcrypt from "bcryptjs";
import {
  departureStopsMessage,
  followupClosedNote,
  frequencyWord,
  notDepartedSql,
  randAmount,
  readDepartureInput,
  todayInSouthAfrica,
} from "../src/member-departures-rules.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const apiDir = path.resolve(here, "..");
const read = (rel) => fs.readFileSync(path.join(apiDir, rel), "utf8");
const SOURCE_DB = process.env.WALLS_SOURCE_DB || "postgresql://localhost:5432/churpay_test";

test("departures: what the office types is checked, with a code for each mistake", () => {
  const now = new Date("2026-12-03T10:00:00+02:00");
  assert.deepEqual(readDepartureInput({ kind: "deceased", date: "2026-12-01", note: "  Funeral on Saturday  " }, now), { kind: "DECEASED", date: "2026-12-01", note: "Funeral on Saturday" });
  assert.deepEqual(readDepartureInput({ kind: "LEFT", date: "2026-12-03" }, now), { kind: "LEFT", date: "2026-12-03", note: null }, "today is allowed");
  assert.equal(readDepartureInput({ kind: "MOVED", date: "2026-12-01" }, now).error.code, "INVALID_KIND");
  assert.equal(readDepartureInput({ date: "2026-12-01" }, now).error.code, "INVALID_KIND");
  for (const date of [undefined, "", "2026-13-01", "2026-02-30", "01/12/2026", "2026-12-1", "1899-12-31"]) {
    assert.equal(readDepartureInput({ kind: "LEFT", date }, now).error.code, "INVALID_DATE", String(date));
  }
  assert.equal(readDepartureInput({ kind: "LEFT", date: "2026-12-04" }, now).error.code, "INVALID_DATE", "tomorrow is in the future");
  assert.equal(readDepartureInput({ kind: "LEFT", date: "2026-12-01", note: "x".repeat(200) }, now).note.length, 200);
  assert.equal(readDepartureInput({ kind: "LEFT", date: "2026-12-01", note: "x".repeat(201) }, now).error.code, "NOTE_TOO_LONG");
  // South African day, not the server's: 23:30 UTC on the 2nd is already the 3rd in Johannesburg
  assert.equal(todayInSouthAfrica(new Date("2026-12-02T23:30:00Z")), "2026-12-03");
});

test("departures: which messages stop", () => {
  const deceased = { kind: "DECEASED" };
  const left = { kind: "LEFT" };
  assert.equal(departureStopsMessage(null, { type: "BIRTHDAY" }), false, "no mark: everything goes as before");
  for (const type of ["BIRTHDAY", "CHURCH_BROADCAST", "SUNDAY_SERVICE_REMINDER", "SERVING_REMINDER", "PAYMENT_COMPLETED", "CHILD_CHECKIN_CREATED"]) {
    assert.equal(departureStopsMessage(deceased, { type }), true, `deceased: ${type} stops`);
  }
  for (const type of ["BIRTHDAY", "CHURCH_BROADCAST", "SUNDAY_SERVICE_REMINDER", "SERVING_REMINDER", "CALENDAR_ACTIVITY_REMINDER"]) {
    assert.equal(departureStopsMessage(left, { type }), true, `left: ${type} stops`);
  }
  for (const type of ["PAYMENT_COMPLETED", "CHILD_CHECKIN_CREATED", "CHILD_PICKUP_COMPLETED", "CHURCH_EVENT_TICKET_PAID"]) {
    assert.equal(departureStopsMessage(left, { type }), false, `left: ${type} (their own action or a child's safety) still goes`);
  }
  assert.equal(departureStopsMessage(left, { templateKey: "serving_scheduled" }), true);
  assert.equal(departureStopsMessage(left, { templateKey: "member_missed_you" }), true);
  assert.equal(departureStopsMessage(left, { templateKey: "pickup_code" }), false);
  assert.equal(departureStopsMessage(deceased, { templateKey: "giving_receipt" }), true);
  assert.equal(frequencyWord(3), "monthly");
  assert.equal(frequencyWord(1), "weekly");
  // R1 234,56 typed elsewhere is stored as 1234.56; the preview gives rand as a number to the cent
  assert.equal(randAmount("1234.56"), 1234.56);
  assert.equal(randAmount("500.00"), 500);
  assert.equal(followupClosedNote("DECEASED"), "Closed: marked as deceased");
  assert.equal(followupClosedNote("LEFT"), "Closed: left the church");
  assert.match(notDepartedSql("m"), /md_open\.member_pk = m\.id and md_open\.church_id = m\.church_id and md_open\.returned_at is null/);
});

test("departures: every list, sender and job that picks people leaves departed people out", () => {
  const payments = read("src/routes.payments.js");
  const directory = payments.slice(payments.indexOf('"/admin/church-life/member-profiles",\n  requireChurchLifeStaffStarter'), payments.indexOf('"/admin/church-life/member-profiles/:memberPk",'));
  assert.equal((directory.match(/notDepartedSql\("m"\)/g) || []).length, 2, "the directory and its counts");
  for (const route of ['router.get("/admin/members"', '"/admin/operations/overview"', '"/admin/households/people"', '"/admin/church-life/groups/member-options"', '"/admin/church-life/volunteer-member-options"']) {
    const at = payments.indexOf(route);
    assert.ok(at > 0, route);
    assert.match(payments.slice(at, at + 4000), /notDepartedSql\("m"\)/, `${route} leaves departed people out`);
  }
  // the same guards as editing a member's profile
  assert.match(payments, /createMemberDeparturesRouter\(\{\s*db,\s*guards: \[requireChurchLifeStaffStarter, requireAdminPortalTabsAny\("operations", "members"\), requireChurchLifeStarter, requireChurchLifePermission\("profiles\.write"\)\]/);
  const jobs = read("src/notification-jobs.js");
  for (const fn of ["runBirthdayNotifications", "runSaturdayCashReminder", "runSaturdayCheckInApologyReminder", "runSundayMorningServiceReminder", "runDayBeforeServiceReminder", "runDayBeforeCalendarActivityReminder", "runConnectGroupServiceReminder", "runLiveServiceCheckInNotifications"]) {
    const at = jobs.indexOf(`export async function ${fn}(`);
    const body = jobs.slice(at, jobs.indexOf("\nexport ", at + 10));
    assert.match(body, /\$\{notDepartedSql\("m"\)\}/, `${fn} leaves departed people out`);
  }
  assert.match(read("src/church-growth-jobs.js"), /function roleClause\(alias = "m"\) \{[\s\S]{0,400}\$\{notDepartedSql\(alias\)\}/, "every broadcast audience");
  assert.match(read("src/serving-reminders.js"), /join members m on m\.id = a\.member_pk and m\.deleted_at is null and \$\{notDepartedSql\("m"\)\}/);
  assert.match(read("src/missed-you.js"), /notDepartedSql\("m"\)[\s\S]*notDepartedFromSql\("f\.member_pk", "f\.church_id"\)/);
  assert.match(read("src/visitor-followups.js"), /notDepartedFromSql\("f\.member_pk", "f\.church_id"\)/);
  assert.match(read("src/recurring-giving-jobs.js"), /notDepartedFromSql\("rg\.member_id", "rg\.church_id"\)/, "a gift whose cancel failed is still never charged");
  assert.match(read("src/notifications.js"), /departureStopsMessage\(departure, \{ type: cleanType \}\)/, "the net under every app notification");
  assert.match(read("src/messaging-router.js"), /departureStopsMessage\(departure, \{ templateKey \}\)/, "the net under every WhatsApp and SMS");
  assert.match(read("src/auth.js"), /if \(await signInClosedFor\(db, current\)\) throw accountClosedError\(\);/, "every sign-in");
  assert.match(read("src/routes.readiness.js"), /const NOT_DEPARTED = notDepartedFromSql\("members\.id", "members\.church_id"\);/);
  const migration = read("migrations/20261203_0900__member_departures.sql");
  assert.match(migration, /create table if not exists member_departures/);
  assert.match(migration, /create unique index if not exists uq_member_departures_open\s+on member_departures \(church_id, member_pk\)\s+where returned_at is null;/);
  assert.doesNotMatch(migration, /\b(drop |delete from|truncate|alter table|update )/i, "nothing existing is changed");
});

async function reachable() {
  const url = new URL(SOURCE_DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) return "WALLS_SOURCE_DB must be a local *_test database";
  const client = new pg.Client({ connectionString: SOURCE_DB, connectionTimeoutMillis: 15000 }); // the whole suite runs at once: a slow answer is not "no database"
  try {
    await client.connect();
    const { rows } = await client.query("select count(distinct church_id)::int n from members where church_id is not null and role = 'admin' and deleted_at is null");
    return rows[0].n >= 2 ? null : "the local test database needs two churches with an admin";
  } catch (err) {
    return `no local test database (${err.code || err.message})`;
  } finally {
    await client.end().catch(() => {});
  }
}

const freePort = () => new Promise((resolve) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const { port } = s.address(); s.close(() => resolve(port)); }); });
const dbUrl = (name) => { const u = new URL(SOURCE_DB); u.pathname = `/${name}`; return u.toString(); };

async function copyDatabase(name) {
  const admin = new pg.Client({ connectionString: dbUrl("postgres") });
  await admin.connect();
  try {
    const source = new URL(SOURCE_DB).pathname.slice(1);
    try {
      await admin.query(`create database "${name}" template "${source}"`);
      return;
    } catch (err) {
      if (err.code !== "55006") throw err; // someone is connected to the source: copy it the slow way
    }
    const file = path.join(os.tmpdir(), `${name}.dump`);
    const dump = spawnSync("pg_dump", ["-Fc", "-f", file, SOURCE_DB], { encoding: "utf8" });
    assert.equal(dump.status, 0, dump.stderr);
    await admin.query(`create database "${name}"`);
    spawnSync("pg_restore", ["--no-owner", "-d", dbUrl(name), file], { encoding: "utf8" });
    fs.rmSync(file, { force: true });
  } finally {
    await admin.end();
  }
}

async function dropDatabase(name) {
  const admin = new pg.Client({ connectionString: dbUrl("postgres") });
  await admin.connect();
  await admin.query(`drop database if exists "${name}" with (force)`).catch(() => {});
  await admin.end();
}

test("departures: mark, list, preview and return on the real API, walled per church", { timeout: 300000 }, async (t) => {
  const why = await reachable();
  if (why) return t.skip(`departures check skipped: ${why}`);
  const name = `churpay_departures_${process.pid}`;
  const secret = crypto.randomBytes(24).toString("hex");
  await copyDatabase(name);
  const client = new pg.Client({ connectionString: dbUrl(name) });
  await client.connect();
  let server;
  let inProcessDb = null;
  try {
    // the copy gets this change's table if the source does not have it yet
    const has = (await client.query("select to_regclass('public.member_departures') as t")).rows[0].t;
    if (!has) await client.query(read("migrations/20261203_0900__member_departures.sql"));

    const q = async (sql, params = []) => (await client.query(sql, params)).rows;
    const [churchA] = await q(`select c.id::text from churches c
        where exists (select 1 from members m where m.church_id = c.id and m.role = 'admin' and m.deleted_at is null)
          and exists (select 1 from funds f where f.church_id = c.id)
        order by coalesce(c.is_demo, false), (select count(*) from members m where m.church_id = c.id and m.role = 'member') desc, c.id limit 1`);
    const [churchB] = await q(`select c.id::text from churches c where c.id::text <> $1
        and exists (select 1 from members m where m.church_id = c.id and m.role = 'admin' and m.deleted_at is null) order by c.id limit 1`, [churchA.id]);
    assert.ok(churchA && churchB, "two churches with an admin");
    await q(`update church_subscriptions set status = 'ACTIVE', current_period_end = now() + interval '30 days' where church_id = $1`, [churchA.id]);
    const plain = await q(`select m.id::text from members m where m.church_id = $1 and m.deleted_at is null and m.role = 'member'
        and coalesce(m.account_type, 'PERSONAL') = 'PERSONAL'
        and not exists (select 1 from church_household_children c where c.child_member_pk = m.id)
        and not exists (select 1 from church_member_profiles p where p.member_pk = m.id and lower(coalesce(p.household_role, '')) = 'child')
      order by m.created_at desc, m.id desc limit 3`, [churchA.id]);
    assert.equal(plain.length, 3, "church A needs three plain adult members");
    const [leftPk, deceasedPk, controlPk] = plain.map((r) => r.id);
    const today = todayInSouthAfrica();
    const hash = await bcrypt.hash("Departure-test-1", 8);
    const set = (id, phone, fullName) => q(
      `update members set phone = $2, email = null, full_name = $3, password_hash = $4, terms_accepted_at = now(), date_of_birth = $5::date where id = $1`,
      [id, phone, fullName, hash, `1980-${today.slice(5)}`]
    );
    await q("update members set phone = null where phone in ('0839990101', '0839990102', '0839990103')");
    await set(leftPk, "0839990101", "Lerato Departuretest");
    await set(deceasedPk, "0839990102", "Sipho Departuretest");
    await set(controlPk, "0839990103", "Thandi Departuretest");
    // birthday wishes already made today in the copy must not hide the answer
    await q("delete from notifications where member_id = any($1::uuid[]) and type = 'BIRTHDAY'", [[leftPk, deceasedPk, controlPk]]);

    // what Lerato has at church A: a monthly R500 gift, a follow-up, a place on next week's roster, a team
    const [fund] = await q("select id::text, name from funds where church_id = $1 order by created_at, id limit 1", [churchA.id]);
    const [gift] = await q(
      `insert into recurring_givings (member_id, church_id, fund_id, status, frequency, billing_date, next_billing_date, donation_amount, platform_fee_amount, gross_amount, provider)
       values ($1, $2, $3, 'ACTIVE', 3, current_date, current_date + 30, 500.00, 0, 500.00, 'paystack') returning id::text`,
      [leftPk, churchA.id, fund.id]
    );
    const [followup] = await q(
      `insert into church_followups (church_id, member_pk, followup_type, status, title, notes) values ($1, $2, 'CARE', 'OPEN', 'Departure test visit', 'Asked for a call') returning id::text`,
      [churchA.id, leftPk]
    );
    const [team] = await q("insert into church_ministries (church_id, name) values ($1, 'Departure Test Team') returning id::text", [churchA.id]);
    const [role] = await q("insert into church_ministry_roles (church_id, ministry_id, role_name) values ($1, $2, 'Member') returning id::text", [churchA.id, team.id]);
    await q(
      `insert into volunteer_role_terms (church_id, member_pk, ministry_id, ministry_role_id, start_date, end_date, term_length_months, status)
       values ($1, $2, $3, $4, current_date - 30, current_date + 300, 12, 'ACTIVE')`,
      [churchA.id, leftPk, team.id, role.id]
    );
    const [schedule] = await q(
      `insert into ministry_schedules (church_id, ministry_id, schedule_date, title, status) values ($1, $2, $3::date + 7, 'Departure test roster', 'PUBLISHED') returning id::text`,
      [churchA.id, team.id, today]
    );
    const [pastSchedule] = await q(
      `insert into ministry_schedules (church_id, ministry_id, schedule_date, title, status) values ($1, $2, $3::date - 7, 'Departure test past roster', 'PUBLISHED') returning id::text`,
      [churchA.id, team.id, today]
    );
    await q("insert into ministry_schedule_assignments (church_id, schedule_id, member_pk, ministry_role_id, status) values ($1, $2, $3, $4, 'ASSIGNED')", [churchA.id, schedule.id, leftPk, role.id]);
    await q("insert into ministry_schedule_assignments (church_id, schedule_id, member_pk, ministry_role_id, status) values ($1, $2, $3, $4, 'SERVED')", [churchA.id, pastSchedule.id, leftPk, role.id]);
    // connect groups: Lerato is in one and leads another, with a request waiting to join a third
    const [groupIn] = await q("insert into church_groups (church_id, name) values ($1, 'Departure Test Group') returning id", [churchA.id]);
    const [groupLed] = await q("insert into church_groups (church_id, name, leader_member_pk) values ($1, 'Departure Led Group', $2) returning id", [churchA.id, leftPk]);
    const [groupAsked] = await q("insert into church_groups (church_id, name) values ($1, 'Departure Asked Group') returning id", [churchA.id]);
    await q("insert into church_group_members (church_id, group_id, member_pk) values ($1, $2, $3), ($1, $4, $3)", [churchA.id, groupIn.id, leftPk, groupLed.id]);
    await q("insert into church_group_join_requests (church_id, group_id, member_pk, status) values ($1, $2, $3, 'PENDING')", [churchA.id, groupAsked.id, leftPk]);

    const tokenFor = async (churchId) => {
      const [m] = await q("select id::text, coalesce(session_version, 0) sv from members where church_id = $1 and role = 'admin' and deleted_at is null order by created_at, id limit 1", [churchId]);
      return jwt.sign({ id: m.id, sessionVersion: Number(m.sv), role: "admin", church_id: churchId, churchId }, secret, { expiresIn: "1h" });
    };
    const tokens = { a: await tokenFor(churchA.id), b: await tokenFor(churchB.id) };
    const memberToken = async (id) => {
      const [m] = await q("select coalesce(session_version, 0) sv from members where id = $1", [id]);
      return jwt.sign({ id, sessionVersion: Number(m.sv), role: "member", church_id: churchA.id, churchId: churchA.id }, secret, { expiresIn: "1h" });
    };
    const deceasedOldToken = await memberToken(deceasedPk);

    const port = await freePort();
    const blank = Object.fromEntries(["PAYSTACK_SECRET_KEY", "PAYSTACK_PUBLIC_KEY", "TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_WHATSAPP_FROM", "TWILIO_SMS_FROM", "BULKSMS_PASSWORD", "OPENAI_API_KEY", "RESEND_API_KEY", "SMTP_PASS", "SMTP_PASSWORD", "EXPO_ACCESS_TOKEN"].map((k) => [k, ""]));
    const off = Object.fromEntries(["NOTIFICATION_JOBS_ENABLED", "PAYSTACK_RECURRING_JOBS_ENABLED", "WHATSAPP_OUTBOX_ENABLED", "SUBSCRIPTION_JOBS_ENABLED", "GROWTH_SUBSCRIPTION_RETRY_JOBS_ENABLED", "PURCHASE_REMINDERS_ENABLED", "PAYMENT_NOTIFICATION_EMAILS_ENABLED"].map((k) => [k, "false"]));
    server = spawn(process.execPath, ["--import", path.join(here, "walls/block-net.mjs"), "src/index.js"], {
      cwd: apiDir,
      env: { ...process.env, ...blank, ...off, JWT_SECRET: secret, DATABASE_URL: dbUrl(name), PORT: String(port), HOST: "127.0.0.1", NODE_ENV: "development", RUNTIME_ROLE: "api", RATE_LIMIT_MAX: "10000000", CORS_ORIGINS: `http://127.0.0.1:${port}`, PUBLIC_BASE_URL: `http://127.0.0.1:${port}` },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let log = "";
    server.stdout.on("data", (d) => { log += d; });
    server.stderr.on("data", (d) => { log += d; });
    const base = `http://127.0.0.1:${port}`;
    let up = false;
    for (let i = 0; i < 120 && !up; i++) {
      up = await fetch(`${base}/health`).then((r) => r.ok).catch(() => false);
      if (!up) await new Promise((r) => setTimeout(r, 500));
    }
    assert.ok(up, `the API did not start:\n${log.slice(-2000)}`);
    const call = async (token, method, url, body) => {
      const res = await fetch(`${base}/api/${url}`, { method, headers: { authorization: `Bearer ${token}`, "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      const text = await res.text();
      let json = null;
      try { json = JSON.parse(text); } catch { /* not json */ }
      return { status: res.status, json, text };
    };
    const login = (phone) => fetch(`${base}/api/auth/login/member`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ phone, password: "Departure-test-1" }) })
      .then(async (r) => ({ status: r.status, json: await r.json().catch(() => null) }));

    const directory = async (search = "") => (await call(tokens.a, "GET", `admin/church-life/member-profiles?limit=300${search ? `&search=${encodeURIComponent(search)}` : ""}`)).json;
    const before = await directory();
    assert.ok(before.profiles, JSON.stringify(before).slice(0, 300));
    const overviewBefore = (await call(tokens.a, "GET", "admin/operations/overview")).json;

    // 1. preview: what marking Lerato would do
    const preview = await call(tokens.a, "GET", `admin/people/${leftPk}/departure-preview`);
    assert.equal(preview.status, 200, preview.text);
    assert.deepEqual(preview.json, {
      member: { memberPk: leftPk, name: "Lerato Departuretest" },
      recurring: [{ id: gift.id, amount: 500, frequency: "monthly", fundName: fund.name }],
      openFollowups: 1,
      futureRosterSlots: 1,
      volunteerTeams: ["Departure Test Team"],
      connectGroups: ["Departure Led Group", "Departure Test Group"],
      groupsTheyLead: ["Departure Led Group"],
      appUser: true,
    });
    // another church cannot see, mark or undo church A's people
    assert.equal((await call(tokens.b, "GET", `admin/people/${leftPk}/departure-preview`)).status, 404);
    const crossMark = await call(tokens.b, "POST", `admin/people/${leftPk}/departure`, { kind: "LEFT", date: "2026-11-29" });
    assert.equal(crossMark.status, 404);
    assert.equal(crossMark.json.code, "MEMBER_NOT_FOUND");
    assert.equal((await call(tokens.a, "GET", "admin/people/not-a-uuid/departure-preview")).status, 404);

    // 2. mistakes answer 422 with a code (never 401: the portal would sign the office out)
    for (const [body, code] of [
      [{ kind: "MOVED", date: "2026-11-29" }, "INVALID_KIND"],
      [{ kind: "LEFT" }, "INVALID_DATE"],
      [{ kind: "LEFT", date: "29/11/2026" }, "INVALID_DATE"],
      [{ kind: "LEFT", date: "2099-01-01" }, "INVALID_DATE"],
      [{ kind: "LEFT", date: "2026-11-29", note: "n".repeat(201) }, "NOTE_TOO_LONG"],
    ]) {
      const r = await call(tokens.a, "POST", `admin/people/${leftPk}/departure`, body);
      assert.equal(r.status, 422, `${code}: ${r.text}`);
      assert.equal(r.json.code, code);
    }
    const adminSelf = await q("select id::text from members where church_id = $1 and role = 'admin' and deleted_at is null order by created_at, id limit 1", [churchA.id]);
    const self = await call(tokens.a, "POST", `admin/people/${adminSelf[0].id}/departure`, { kind: "LEFT", date: "2026-11-29" });
    assert.equal(self.status, 422);
    assert.equal(self.json.code, "CANNOT_MARK_SELF");

    // 3. Lerato left the church
    const marked = await call(tokens.a, "POST", `admin/people/${leftPk}/departure`, { kind: "LEFT", date: "2026-11-29", note: "Moved to Durban" });
    assert.equal(marked.status, 200, marked.text);
    assert.deepEqual({ ...marked.json.departure, recordedAt: null }, {
      memberPk: leftPk, name: "Lerato Departuretest", kind: "LEFT", date: "2026-11-29", note: "Moved to Durban", recordedAt: null,
      recordedByName: (await q("select full_name from members where id = $1", [adminSelf[0].id]))[0].full_name,
    });
    assert.ok(marked.json.departure.recordedAt);
    assert.deepEqual(marked.json.done, {
      recurringCancelled: [{ id: gift.id, amount: 500, frequency: "monthly", fundName: fund.name, ok: true }],
      followupsClosed: 1,
      rosterSlotsRemoved: 1,
      teamsLeft: ["Departure Test Team"],
      groupsLeft: ["Departure Led Group", "Departure Test Group"],
      groupsWithoutLeader: ["Departure Led Group"],
      signedOut: false,
      messagesStopped: true,
    });
    // connect groups (founder 2026-12-03, "end connect group too"): out of both, the one she led has no leader, her request is withdrawn
    assert.deepEqual(await q("select active from church_group_members where member_pk = $1 and church_id = $2", [leftPk, churchA.id]), [{ active: false }, { active: false }]);
    assert.equal((await q("select leader_member_pk from church_groups where id = $1", [groupLed.id]))[0].leader_member_pk, null);
    assert.equal((await q("select status from church_group_join_requests where group_id = $1 and member_pk = $2", [groupAsked.id, leftPk]))[0].status, "CANCELLED");
    const again = await call(tokens.a, "POST", `admin/people/${leftPk}/departure`, { kind: "DECEASED", date: "2026-11-30" });
    assert.equal(again.status, 422);
    assert.equal(again.json.code, "ALREADY_MARKED");
    // what Churpay did, in the records
    assert.equal((await q("select status from recurring_givings where id = $1", [gift.id]))[0].status, "CANCELLED");
    const [fu] = await q("select status, notes, completed_at from church_followups where id = $1", [followup.id]);
    assert.equal(fu.status, "CLOSED");
    assert.equal(fu.notes, "Closed: left the church\nAsked for a call");
    assert.ok(fu.completed_at);
    assert.equal((await q("select count(*)::int n from ministry_schedule_assignments where member_pk = $1 and schedule_id = $2", [leftPk, schedule.id]))[0].n, 0, "next week's place is gone");
    assert.equal((await q("select count(*)::int n from ministry_schedule_assignments where member_pk = $1 and schedule_id = $2", [leftPk, pastSchedule.id]))[0].n, 1, "a place already served stays");
    assert.equal((await q("select status from volunteer_role_terms where member_pk = $1 and ministry_id = $2", [leftPk, team.id]))[0].status, "ENDED");
    assert.equal((await q("select count(*)::int n from members where id = $1 and church_id = $2 and deleted_at is null", [leftPk, churchA.id]))[0].n, 1, "the member record is untouched");

    // 4. gone from the directory, its counts and the other lists; on Deceased & left instead
    const after = await directory();
    assert.ok(!after.profiles.some((p) => p.memberPk === leftPk));
    assert.equal(after.meta.counts.all, before.meta.counts.all - 1, "the directory count");
    assert.equal(after.meta.counts.members + after.meta.counts.visitors, after.meta.counts.all);
    assert.equal((await directory("Lerato Departuretest")).profiles.length, 0, "a search does not find them either");
    const members = (await call(tokens.a, "GET", "admin/members?search=0839990101")).json;
    assert.equal(members.members.length, 0, "/admin/members");
    const overviewAfter = (await call(tokens.a, "GET", "admin/operations/overview")).json;
    if (overviewBefore?.summary) assert.equal(overviewAfter.summary.members, overviewBefore.summary.members - 1, "Home's member figure");
    const listA = await call(tokens.a, "GET", "admin/people/departed?limit=50");
    assert.equal(listA.status, 200, listA.text);
    const row = listA.json.people.find((p) => p.memberPk === leftPk);
    assert.deepEqual({ ...row, recordedAt: null, householdName: null }, {
      memberPk: leftPk, name: "Lerato Departuretest", phone: "0839990101", householdName: null, kind: "LEFT", date: "2026-11-29",
      note: "Moved to Durban", recordedAt: null, recordedByName: marked.json.departure.recordedByName,
    });
    assert.equal(listA.json.total, listA.json.people.length);
    assert.equal((await call(tokens.a, "GET", "admin/people/departed?search=Durban%20nobody")).json.total, 0);
    assert.equal((await call(tokens.a, "GET", "admin/people/departed?search=Departuretest%20Lerato")).json.people.length, 1, "name words in any order");
    const listB = await call(tokens.b, "GET", "admin/people/departed?limit=50");
    assert.equal(listB.status, 200);
    assert.ok(!listB.json.people.some((p) => p.memberPk === leftPk), "church B does not see church A's departed");
    // the person's own record still opens (the portal shows it from Deceased & left)
    assert.equal((await call(tokens.a, "GET", `admin/people/${leftPk}/record`)).status, 200);

    // 5. left the church: they keep their app login
    const leftLogin = await login("0839990101");
    assert.equal(leftLogin.status, 200, JSON.stringify(leftLogin.json));
    assert.ok(leftLogin.json.token);

    // 6. Sipho died: signed out everywhere, sign-in refused with 403 ACCOUNT_CLOSED (not 401)
    assert.equal((await login("0839990102")).status, 200, "Sipho could sign in before");
    const dead = await call(tokens.a, "POST", `admin/people/${deceasedPk}/departure`, { kind: "DECEASED", date: today });
    assert.equal(dead.status, 200, dead.text);
    assert.equal(dead.json.done.signedOut, true);
    assert.deepEqual(dead.json.done.recurringCancelled, []);
    assert.equal((await call(deceasedOldToken, "GET", "auth/me")).status, 401, "the session Sipho had is ended");
    const refused = await login("0839990102");
    assert.equal(refused.status, 403);
    assert.equal(refused.json.code, "ACCOUNT_CLOSED");
    const wrongPassword = await fetch(`${base}/api/auth/login/member`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ phone: "0839990102", password: "not-it" }) });
    assert.equal(wrongPassword.status, 401, "a wrong password says nothing about the account");

    // 7. return to members
    const undo = await call(tokens.a, "DELETE", `admin/people/${deceasedPk}/departure`);
    assert.equal(undo.status, 200, undo.text);
    assert.deepEqual(undo.json, { returned: true, memberPk: deceasedPk, name: "Sipho Departuretest" });
    assert.equal((await login("0839990102")).status, 200, "a person returned by mistake can sign in again");
    const nothing = await call(tokens.a, "DELETE", `admin/people/${deceasedPk}/departure`);
    assert.equal(nothing.status, 404);
    assert.equal(nothing.json.code, "NOT_MARKED");
    assert.equal((await call(tokens.b, "DELETE", `admin/people/${leftPk}/departure`)).status, 404, "church B cannot return church A's people");
    assert.equal((await call(tokens.a, "DELETE", `admin/people/${leftPk}/departure`)).status, 200);
    const back = await directory();
    assert.ok(back.profiles.some((p) => p.memberPk === leftPk), "back on the members list");
    assert.equal(back.meta.counts.all, before.meta.counts.all);
    assert.equal((await q("select status from recurring_givings where id = $1", [gift.id]))[0].status, "CANCELLED", "a cancelled gift does not restart");
    assert.equal((await q("select count(*)::int n from member_departures where member_pk = $1 and returned_at is not null", [leftPk]))[0].n, 1, "the returned mark is kept as history");
    assert.equal((await call(tokens.a, "GET", "admin/people/departed")).json.people.some((p) => [leftPk, deceasedPk].includes(p.memberPk)), false);
    // marked again after a return: a new open mark (one per person at a time)
    assert.equal((await call(tokens.a, "POST", `admin/people/${leftPk}/departure`, { kind: "LEFT", date: "2026-11-30" })).status, 200);
    assert.equal((await call(tokens.a, "DELETE", `admin/people/${leftPk}/departure`)).status, 200);
    server.kill("SIGTERM");
    server = null;

    // 8. the shared pieces, in this process, on the same copy
    process.env.DATABASE_URL = dbUrl(name);
    await import("./walls/block-net.mjs");
    const { db } = await import("../src/db.js");
    inProcessDb = db;
    const { markDeparture } = await import("../src/member-departures.js");
    const { createNotification } = await import("../src/notifications.js");
    const { dispatchMessage } = await import("../src/messaging-router.js");
    const { runBirthdayNotifications } = await import("../src/notification-jobs.js");
    const { listChurchBroadcastAudience, previewAutoFollowups, listPredictedAtRiskMembers } = await import("../src/church-growth-jobs.js");
    const { planMissedYou } = await import("../src/missed-you.js");
    const { remindUnansweredServing } = await import("../src/serving-reminders.js");

    // a recurring gift is cancelled only after the mark is saved, and a failed cancel does not undo the save
    const [gift2] = await q(
      `insert into recurring_givings (member_id, church_id, fund_id, status, frequency, billing_date, donation_amount, platform_fee_amount, gross_amount, provider)
       values ($1, $2, $3, 'ACTIVE', 1, current_date, 149.50, 0, 149.50, 'paystack') returning id::text`,
      [deceasedPk, churchA.id, fund.id]
    );
    // a message already waiting in the queue for Sipho: taken out when he is marked, never counted as a failed send
    const [queued] = await q(
      `insert into notification_outbox (church_id, member_id, channel, payload_json, status, next_attempt_at)
       values ($1, $2, 'IN_APP', '{"type":"CHURCH_BROADCAST","title":"Sunday"}'::jsonb, 'PENDING', now()) returning id`,
      [churchA.id, deceasedPk]
    );
    const failedBefore = (await q("select count(*)::int n from notification_outbox where church_id = $1 and status = 'FAILED'", [churchA.id]))[0].n;
    const seenAtCancel = [];
    const out = await markDeparture(db, {
      churchId: churchA.id,
      memberPk: deceasedPk,
      actorId: adminSelf[0].id,
      input: { kind: "DECEASED", date: today, note: null },
      cancelGift: async (g) => {
        // another connection already sees the mark: the transaction has committed
        seenAtCancel.push((await q("select count(*)::int n from member_departures where member_pk = $1 and returned_at is null", [deceasedPk]))[0].n);
        throw new Error("Paystack did not answer");
      },
    });
    assert.deepEqual(seenAtCancel, [1], "the cancel ran once, after the commit");
    assert.deepEqual(await q("select id from notification_outbox where id = $1", [queued.id]), [], "the waiting message is out of the queue");
    assert.equal((await q("select count(*)::int n from notification_outbox where church_id = $1 and status = 'FAILED'", [churchA.id]))[0].n, failedBefore, "no failed send recorded");
    assert.deepEqual(out.done.recurringCancelled, [{ id: gift2.id, amount: 149.5, frequency: "weekly", fundName: fund.name, ok: false }]);
    assert.equal(out.departure.kind, "DECEASED");
    const [kept] = await q("select done from member_departures where member_pk = $1 and returned_at is null", [deceasedPk]);
    assert.equal(kept.done.recurringCancelled[0].ok, false, "the church can see which gift was not cancelled");
    assert.match(kept.done.recurringCancelled[0].error, /Paystack did not answer/);
    assert.equal((await q("select status from recurring_givings where id = $1", [gift2.id]))[0].status, "ACTIVE");

    // messages: Sipho (deceased) gets no push and no WhatsApp; Lerato (left) gets her own receipt but no broadcast
    await q("update member_message_consent set whatsapp_opt_in = false where member_id = $1", [deceasedPk]).catch(() => {});
    const n1 = await createNotification({ churchId: churchA.id, memberId: deceasedPk, type: "CHURCH_BROADCAST", title: "Sunday", body: "See you Sunday" });
    const out1 = await q("select channel, status from notification_outbox where (payload_json->>'notificationId') = $1::text order by channel", [n1.id]);
    assert.deepEqual(out1, [{ channel: "IN_APP", status: "SENT" }], "no push waiting, no WhatsApp");
    const sent = await dispatchMessage({ churchId: churchA.id, memberPk: deceasedPk, templateKey: "serving_scheduled", vars: {} });
    assert.deepEqual(sent, { ok: false, reason: "MEMBER_DECEASED", channel: null });
    await q("insert into member_departures (church_id, member_pk, kind, departed_on) values ($1, $2, 'LEFT', $3::date)", [churchA.id, leftPk, today]);
    const n2 = await createNotification({ churchId: churchA.id, memberId: leftPk, type: "PAYMENT_COMPLETED", title: "Gift received", body: "R100", sendWhatsApp: false });
    assert.deepEqual(await q("select channel, status from notification_outbox where (payload_json->>'notificationId') = $1::text", [n2.id]), [{ channel: "IN_APP", status: "PENDING" }], "her own receipt still goes");
    const n3 = await createNotification({ churchId: churchA.id, memberId: leftPk, type: "CHURCH_BROADCAST", title: "Sunday", body: "See you Sunday", sendWhatsApp: false });
    assert.deepEqual(await q("select channel, status from notification_outbox where (payload_json->>'notificationId') = $1::text", [n3.id]), [{ channel: "IN_APP", status: "SENT" }]);
    const left2 = await dispatchMessage({ churchId: churchA.id, memberPk: leftPk, templateKey: "member_missed_you", vars: {} });
    assert.equal(left2.reason, "MEMBER_LEFT");

    // the jobs: birthday wishes go to Thandi, never to Sipho or Lerato (all three were born today)
    await runBirthdayNotifications({ tz: "Africa/Johannesburg" });
    const wished = (await q("select member_id::text from notifications where type = 'BIRTHDAY' and member_id = any($1::uuid[])", [[leftPk, deceasedPk, controlPk]])).map((r) => r.member_id);
    assert.deepEqual(wished, [controlPk]);
    // broadcast audiences, at-risk, auto follow-ups, missed-you and serving reminders run and leave them out
    for (const segmentKey of ["ALL_MEMBERS", "ADULTS", "NEW_MEMBERS_30D", "MISSED_3_WEEKS", "FIRST_TIME_VISITORS", "AT_RISK_PREDICTED_HIGH", "PARENTS"]) {
      const audience = await listChurchBroadcastAudience({ churchId: churchA.id, segmentKey, limit: 5000 });
      assert.ok(!audience.audience.some((p) => [leftPk, deceasedPk].includes(p.memberPk)), segmentKey);
    }
    assert.ok((await listChurchBroadcastAudience({ churchId: churchA.id, segmentKey: "ALL_MEMBERS", limit: 5000 })).audience.some((p) => p.memberPk === controlPk));
    await previewAutoFollowups({ churchId: churchA.id, sampleLimit: 50 });
    await listPredictedAtRiskMembers({ churchId: churchA.id, limit: 50 });
    await planMissedYou({ contentSidFor: () => "HX-test", approved: async () => true });
    assert.equal((await q("select count(*)::int n from member_missed_you where member_pk = any($1::uuid[]) and status = 'PENDING'", [[leftPk, deceasedPk]]))[0].n, 0);
    await q("update ministry_schedules set service_id = (select id from church_services where church_id = $1 order by service_date desc, id limit 1) where id = $2", [churchA.id, schedule.id]);
    await q("insert into ministry_schedule_assignments (church_id, schedule_id, member_pk, ministry_role_id, status) values ($1, $2, $3, $4, 'ASSIGNED') on conflict do nothing", [churchA.id, schedule.id, deceasedPk, role.id]).catch(() => {});
    const [svc] = await q("select service_id::text from ministry_schedules where id = $1", [schedule.id]);
    if (svc?.service_id) {
      const r = await remindUnansweredServing({ serviceId: svc.service_id, churchId: churchA.id });
      assert.equal((await q("select count(*)::int n from notifications where member_id = $1 and type = 'SERVING_REMINDER'", [deceasedPk]))[0].n, 0, JSON.stringify(r));
    }
  } finally {
    if (server) server.kill("SIGTERM");
    // the in-process pool can hold a connection the modules opened for themselves: give it two seconds, then the copy is dropped with force
    if (inProcessDb) await Promise.race([inProcessDb.close().catch(() => {}), new Promise((r) => setTimeout(r, 2000))]);
    await client.end().catch(() => {});
    await dropDatabase(name);
  }
});
