// Church data walls (founder 2026-11-03: 'yes start now all of them'; plan artifact 88QNB3rpWuGS5RKu6jyTTZ).
// 1. The fixes from the check stay fixed (reads the code, always runs).
// 2. The two-church swap: on a throwaway copy of the local test database, people of Church B call every church-side
//    route with Church A's record ids. No answer may show Church A's records and no Church B record may end up
//    pointing at a Church A record. Runs whenever the local test database is reachable (every deploy check on the
//    Mac); anywhere else it is skipped and says so. WALLS_SKIP=1 turns it off for one run.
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
import { pathCalls, bodyCalls, runCalls, leaks } from "./walls/swap.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const apiDir = path.resolve(here, "..");
const read = (rel) => fs.readFileSync(path.join(apiDir, rel), "utf8");

test("the walls fixes stay in place", () => {
  const payments = read("src/routes.payments.js");
  const resolve = payments.slice(payments.indexOf("function resolveChurchId("), payments.indexOf("function resolveChurchId(") + 900);
  assert.match(resolve, /if \(requestedChurchId !== ownChurchId\) \{/, "a church id in the address is only ever the caller's own church");
  assert.doesNotMatch(resolve, /isAdminRole/, "admins must not pass with another church's id");
  const receipts = read("src/routes.receipts.js");
  assert.match(receipts, /function canDownloadChurchReceipt\(user, churchId\)/);
  assert.match(receipts, /!canDownloadChurchReceipt\(req\.user, tx\.churchId\)/);
  assert.match(receipts, /!\(userPhone && userPhone === txPhone\)/, "two blank phone numbers are not a match");
  assert.doesNotMatch(receipts, /!canDownloadAnyReceipt\(req\.user\)\)/, "staff downloads are checked against their own church");
  const households = read("src/households.js");
  assert.match(households, /where exists \(select 1 from members m where m\.id::text = \$3::text and m\.church_id = \$2\)/);
  assert.match(households, /select m\.id from members m where m\.id::text = \$10::text and m\.church_id = \$1/);
  assert.match(payments, /Choose the head from this church's people\./);
  assert.match(payments, /select id from members where id = \$1 and church_id = \$2", \[askedMemberId, churchId\]/);
  assert.match(read("src/church-calendar.js"), /select id from church_campuses where id = \$1 and church_id = \$2/);
  assert.match(payments, /rows = redactMessageRows\(rows\);[\s\S]*rows = redactMessageRows\(rows\);/, "message logs hide pick-up codes");
  // giving records only for the admin, finance (accountant) and the pastor (founder 2026-11-03)
  assert.match(payments, /const CHURCH_MONEY_ROLES = new Set\(\["admin", "super", "finance", "pastor"\]\);/);
  for (const route of ["/admin/recurring-givings", "/admin/payouts", "/admin/payouts/:payoutId", "/admin/payouts/next-estimate", "/admin/cash-deposits", "/admin/dashboard/transactions/recent", "/admin/dashboard/transactions/export", "/admin/dashboard/payment-alerts"]) {
    assert.match(payments, new RegExp(`"${route.replace(/[/:]/g, (c) => `\\${c}`)}",\\s*\\n\\s*require\\w+,\\s*\\n\\s*requireAdminPortalTabsAny\\([^)]*\\),\\s*\\n\\s*requireChurchMoneyRole,`), route);
  }
  assert.match(payments, /router\.get\("\/admin\/giving-links", requireStaff, requireChurchMoneyRole,/);
  const ownerPortal = read("src/routes.super.js");
  assert.match(ownerPortal, /router\.get\("\/transactions\/export", requireSuperOwner,/, "Support cannot export every church's giving");
  assert.match(ownerPortal, /router\.get\("\/members", requireSuperAdmin, supportFocus\("churchId", "search"\),/);
});

const SOURCE_DB = process.env.WALLS_SOURCE_DB || "postgresql://localhost:5432/churpay_test";

async function reachable() {
  if (process.env.WALLS_SKIP === "1") return "WALLS_SKIP=1";
  const url = new URL(SOURCE_DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) return "WALLS_SOURCE_DB must be a local *_test database";
  const client = new pg.Client({ connectionString: SOURCE_DB, connectionTimeoutMillis: 2000 });
  try {
    await client.connect();
    const { rows } = await client.query("select count(distinct church_id)::int n from members where church_id is not null");
    return rows[0].n >= 2 ? null : "the local test database needs two churches with people";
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

/** Church A: the most giving. Church B: another church with an admin, the most people, Growth or Church+ if any. Gives B every role. */
async function prepare(client, secret) {
  const a = (await client.query(`select c.id::text, c.name from churches c left join transactions t on t.church_id = c.id group by c.id order by count(t.id) desc limit 1`)).rows[0];
  const b = (await client.query(
    `select c.id::text, c.name from churches c
      where c.id::text <> $1 and exists (select 1 from members m where m.church_id = c.id and m.role = 'admin' and m.deleted_at is null)
      order by exists (select 1 from church_subscriptions s where s.church_id = c.id and s.status = 'ACTIVE') desc,
               (select count(*) from members m where m.church_id = c.id) desc limit 1`, [a.id])).rows[0];
  assert.ok(a && b, "two churches are needed");
  const roles = ["finance", "accountant", "kids_team", "pastor", "secretary"];
  for (const role of roles) {
    await client.query(
      `update members set role = $2 where id = (select id from members where church_id = $1 and role = 'member' and deleted_at is null and not exists (select 1 from members x where x.church_id = $1 and x.role = $2 and x.deleted_at is null) order by created_at limit 1)`,
      [b.id, role]);
  }
  const people = (await client.query(
    `select distinct on (role) id::text, role, coalesce(session_version, 0) sv from members where church_id = $1 and deleted_at is null order by role, created_at`, [b.id])).rows;
  const tokens = Object.fromEntries(people.map((m) => [m.role, jwt.sign({ id: m.id, sessionVersion: Number(m.sv), role: m.role, church_id: b.id, churchId: b.id }, secret, { expiresIn: "1h" })]));
  const tables = (await client.query(
    `select table_name t from information_schema.columns where table_schema = 'public' and column_name in ('id', 'church_id') group by table_name having count(*) = 2`)).rows.map((r) => r.t);
  const idsA = {};
  for (const t of tables) {
    const { rows } = await client.query(`select id::text from "${t}" where church_id::text = $1 order by id limit 2`, [a.id]).catch(() => ({ rows: [] }));
    if (rows.length) idsA[t] = rows.map((r) => r.id);
  }
  return { a, b, tokens, idsA };
}

/** Rows made since `since` whose church differs from the church of the row they point at. */
async function crossChurchRows(client, since) {
  const cols = (await client.query(`select table_name t, column_name c, data_type d from information_schema.columns where table_schema = 'public'`)).rows;
  const has = {};
  for (const r of cols) (has[r.t] ||= {})[r.c] = r.d;
  const guess = { member_pk: "members", member_id: "members", fund_id: "funds", campus_id: "church_campuses", service_id: "church_services", ministry_id: "church_ministries", event_id: "church_events", group_id: "church_groups", household_id: "church_households" };
  const fks = (await client.query(
    `select tc.table_name t, kcu.column_name c, ccu.table_name rt, ccu.column_name rc from information_schema.table_constraints tc
      join information_schema.key_column_usage kcu on tc.constraint_name = kcu.constraint_name and tc.table_schema = kcu.table_schema
      join information_schema.constraint_column_usage ccu on ccu.constraint_name = tc.constraint_name and ccu.table_schema = tc.table_schema
     where tc.constraint_type = 'FOREIGN KEY' and tc.table_schema = 'public'`)).rows;
  const links = new Map();
  // visiting members and Pass it on link two churches on purpose
  const byDesign = /^(visiting_|church_giveaway|notification)/;
  for (const f of fks.filter((x) => !byDesign.test(x.t))) if (has[f.t]?.church_id && has[f.rt]?.church_id && f.t !== f.rt) links.set(`${f.t}.${f.c}`, f);
  for (const t of Object.keys(has).filter((x) => !byDesign.test(x))) for (const c of Object.keys(has[t])) {
    const rt = guess[c] || (/_member_pk$/.test(c) ? "members" : null);
    if (rt && has[t].church_id && has[rt]?.church_id && t !== rt && !links.has(`${t}.${c}`)) links.set(`${t}.${c}`, { t, c, rt, rc: "id" });
  }
  const found = [];
  for (const l of links.values()) {
    const at = has[l.t].created_at ? "created_at" : has[l.t].updated_at ? "updated_at" : null;
    if (!at) continue;
    const { rows } = await client.query(
      `select x.id::text id from "${l.t}" x join "${l.rt}" y on y."${l.rc}"::text = x."${l.c}"::text
        where x.church_id is not null and y.church_id is not null and x.church_id <> y.church_id and x."${at}" >= $1 limit 3`, [since]).catch(() => ({ rows: [] }));
    if (rows.length) found.push(`${l.t}.${l.c} -> ${l.rt} (${rows.map((r) => r.id).join(", ")})`);
  }
  return found;
}

test("one church's people never reach another church's records", { timeout: 240000 }, async (t) => {
  const why = await reachable();
  if (why) return t.skip(`two-church swap skipped: ${why}`);
  const name = `churpay_walls_${process.pid}`;
  const secret = crypto.randomBytes(24).toString("hex");
  const routesFile = path.join(os.tmpdir(), `${name}.routes.json`);
  await copyDatabase(name);
  const client = new pg.Client({ connectionString: dbUrl(name) });
  await client.connect();
  let server;
  try {
    const { a, tokens, idsA } = await prepare(client, secret);
    const port = await freePort();
    const blank = Object.fromEntries(["PAYSTACK_SECRET_KEY", "PAYSTACK_PUBLIC_KEY", "PAYFAST_MERCHANT_ID", "PAYFAST_MERCHANT_KEY", "PAYFAST_PASSPHRASE", "TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_WHATSAPP_FROM", "TWILIO_SMS_FROM", "BULKSMS_PASSWORD", "OPENAI_API_KEY", "RESEND_API_KEY", "SMTP_PASS", "SMTP_PASSWORD"].map((k) => [k, ""]));
    server = spawn(process.execPath, ["--import", path.join(here, "walls/block-net.mjs"), "--import", path.join(here, "walls/dump-routes.mjs"), "src/index.js"], {
      cwd: apiDir,
      env: { ...process.env, ...blank, JWT_SECRET: secret, DATABASE_URL: dbUrl(name), PORT: String(port), HOST: "127.0.0.1", NODE_ENV: "development", RUNTIME_ROLE: "api", ROUTE_DUMP: routesFile, PAYMENT_NOTIFICATION_EMAILS_ENABLED: "false", CORS_ORIGINS: `http://127.0.0.1:${port}`, PUBLIC_BASE_URL: `http://127.0.0.1:${port}` },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let log = "";
    server.stdout.on("data", (d) => { log += d; });
    server.stderr.on("data", (d) => { log += d; });
    const base = `http://127.0.0.1:${port}`;
    for (let i = 0; i < 120; i++) {
      if (await fetch(`${base}/health`).then((r) => r.ok).catch(() => false)) break;
      await new Promise((r) => setTimeout(r, 500));
    }
    assert.ok(fs.existsSync(routesFile), `the API did not start:\n${log.slice(-2000)}`);
    const routes = JSON.parse(fs.readFileSync(routesFile, "utf8"));
    const roles = Object.keys(tokens);
    const opts = { churchA: a.id, nameA: a.name };
    const since = (await client.query("select now() as at")).rows[0].at;

    const answers = [
      ...(await runCalls(base, pathCalls(routes, idsA, a.id, ["GET"]), tokens, roles, opts)),
      ...(await runCalls(base, pathCalls(routes, idsA, a.id, ["POST", "PUT", "PATCH", "DELETE"]), tokens, roles, opts)),
    ];
    const reads = bodyCalls(routes, idsA, "read");
    const writes = bodyCalls(routes, idsA, "write");
    answers.push(...(await runCalls(base, reads.calls, tokens, roles, { ...opts, askedIds: reads.askedIds })));
    answers.push(...(await runCalls(base, writes.calls, tokens, roles, { ...opts, askedIds: writes.askedIds })));

    // inside Church B: giving records for the admin, finance and the pastor only
    const exportAs = async (role) => (tokens[role] ? (await fetch(`${base}/api/admin/dashboard/transactions/export`, { headers: { Authorization: `Bearer ${tokens[role]}` } })).status : null);
    for (const role of ["kids_team", "secretary", "member"]) if (tokens[role]) assert.equal(await exportAs(role), 403, `${role} must not export giving`);
    for (const role of ["admin", "finance", "pastor"]) if (tokens[role]) assert.equal(await exportAs(role), 200, `${role} exports giving`);

    // owner portal: Support opens one church or one person at a time; whole-platform lists and exports are the owner's
    const superToken = (superRole) => jwt.sign({ role: "super", email: `${superRole.toLowerCase()}@walls.test`, superRole }, secret, { expiresIn: "1h" });
    const asSuper = async (superRole, url) => (await fetch(`${base}${url}`, { headers: { Authorization: `Bearer ${superToken(superRole)}` } })).status;
    for (const url of ["/api/super/transactions/export", "/api/super/transactions?limit=5", "/api/super/members?limit=5", "/api/super/payouts?limit=5", "/api/super/funds", "/api/super/billing-settings", "/api/super/subscription-invoices", "/api/super/audit-logs"]) {
      assert.equal(await asSuper("SUPPORT", url), 403, `Support must not open ${url}`);
    }
    for (const url of [`/api/super/transactions?limit=5&churchId=${a.id}`, `/api/super/members?limit=5&churchId=${a.id}`, `/api/super/payouts?limit=5&churchSearch=${encodeURIComponent(a.name.slice(0, 4))}`]) {
      assert.equal(await asSuper("SUPPORT", url), 200, `Support opens ${url}`);
    }
    assert.equal(await asSuper("OWNER", "/api/super/transactions/export"), 200, "the owner still exports");

    const found = leaks(answers, { ...opts, askedIds: reads.askedIds });
    assert.deepEqual(found.map((x) => `${x.role} ${x.method} ${x.url} → ${x.status}: ${x.text}`), [], "Church B reached Church A's records");
    assert.deepEqual(await crossChurchRows(client, since), [], "a Church B record now points at a Church A record");
    t.diagnostic(`${answers.length} calls as ${roles.join(", ")} of ${routes.length} routes; no leaks`);
  } finally {
    server?.kill("SIGTERM");
    await client.end().catch(() => {});
    await dropDatabase(name);
    fs.rmSync(routesFile, { force: true });
  }
});
