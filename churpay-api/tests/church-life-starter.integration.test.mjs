// Church Life on Starter (founder 2026-11-10, option 1; plan artifact KX1XtN12L4wXe5NbAqFVLe).
// A Starter church gets the member basics (check in, can't attend, prayer, what's on, my family, add a child) and its
// staff get the screens that answer them; every other Church Life route answers 402 growthOnly, for members too.
// 1. The code keeps the shape (always runs).
// 2. On a throwaway copy of the local test database: one church switched to Starter, the real API asked as a member,
//    the pastor and the admin. Skipped when no local *_test database is reachable.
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

const here = path.dirname(fileURLToPath(import.meta.url));
const apiDir = path.resolve(here, "..");
const payments = fs.readFileSync(path.join(apiDir, "src/routes.payments.js"), "utf8");
const SOURCE_DB = process.env.WALLS_SOURCE_DB || "postgresql://localhost:5432/churpay_test";

test("Starter Church Life: the gates keep their shape", () => {
  assert.match(payments, /const STARTER_CHURCH_LIFE_PERMISSIONS = new Set\(\[/);
  assert.match(payments, /const requireChurchGrowthActive = makeChurchGrowthGuard\(\);/);
  assert.match(payments, /const requireChurchLifeStarter = makeChurchGrowthGuard\(\{ starterOk: true \}\);/);
  assert.match(payments, /const requireChurchLifeStaff = makeChurchLifeStaffGuard\(\);/);
  assert.doesNotMatch(payments, /allowMemberFacingBypass/, "members no longer pass the Growth gate on Starter");
  // Growth-only areas never take a Starter guard
  for (const route of ["/admin/church-life/events", "/admin/church-life/groups", "/admin/church-life/followups", "/admin/church-life/broadcasts", "/church-life/events", "/church-life/groups", "/pastor/finance/overview"]) {
    const at = payments.indexOf(`"${route}",`);
    assert.ok(at > 0, route);
    assert.doesNotMatch(payments.slice(at, at + 260), /Starter\b/, `${route} stays on Growth`);
  }
  for (const permission of ["events.read", "groups.read", "volunteers.read", "broadcasts.read", "followups.read", "children.checkins.read", "giving.cash.write"]) {
    const list = payments.slice(payments.indexOf("const STARTER_CHURCH_LIFE_PERMISSIONS"), payments.indexOf("]);", payments.indexOf("const STARTER_CHURCH_LIFE_PERMISSIONS")));
    assert.doesNotMatch(list, new RegExp(`"${permission.replace(".", "\\.")}"`), `${permission} is Growth`);
  }
});

async function reachable() {
  const url = new URL(SOURCE_DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) return "WALLS_SOURCE_DB must be a local *_test database";
  const client = new pg.Client({ connectionString: SOURCE_DB, connectionTimeoutMillis: 2000 });
  try {
    await client.connect();
    const { rows } = await client.query(`select count(*)::int n from churches c where exists (select 1 from members m where m.church_id = c.id and m.role = 'admin')
      and exists (select 1 from members m where m.church_id = c.id and m.role = 'pastor') and exists (select 1 from members m where m.church_id = c.id and coalesce(m.role,'member') = 'member')`);
    return rows[0].n ? null : "no church with an admin, a pastor and a member";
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

test("Starter Church Life: members and staff get the basics, Growth tools answer 402", { timeout: 240000 }, async (t) => {
  const why = await reachable();
  if (why) return t.skip(`Starter check skipped: ${why}`);
  const name = `churpay_starter_${process.pid}`;
  const secret = crypto.randomBytes(24).toString("hex");
  await copyDatabase(name);
  const client = new pg.Client({ connectionString: dbUrl(name) });
  await client.connect();
  let server;
  try {
    const church = (await client.query(`select c.id::text from churches c where coalesce(c.is_demo,false) = false
        and exists (select 1 from members m where m.church_id = c.id and m.role = 'admin' and m.deleted_at is null)
        and exists (select 1 from members m where m.church_id = c.id and m.role = 'pastor' and m.deleted_at is null)
        and exists (select 1 from members m where m.church_id = c.id and coalesce(m.role,'member') = 'member' and m.deleted_at is null)
      order by c.created_at limit 1`)).rows[0];
    assert.ok(church, "a church with an admin, a pastor and a member");
    await client.query(`update church_subscriptions set status = 'CANCELED', current_period_end = now() - interval '2 days', trial_ends_at = null, grace_ends_at = null where church_id = $1`, [church.id]);
    const people = (await client.query(`select distinct on (r) id::text, coalesce(role,'member') r, coalesce(session_version,0) sv from members
        where church_id = $1 and deleted_at is null and coalesce(role,'member') in ('member','pastor','admin') order by r, created_at`, [church.id])).rows;
    const token = Object.fromEntries(people.map((m) => [m.r, jwt.sign({ id: m.id, sessionVersion: Number(m.sv), role: m.r, church_id: church.id, churchId: church.id }, secret, { expiresIn: "1h" })]));

    const port = await freePort();
    const blank = Object.fromEntries(["PAYSTACK_SECRET_KEY", "PAYSTACK_PUBLIC_KEY", "TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_WHATSAPP_FROM", "TWILIO_SMS_FROM", "BULKSMS_PASSWORD", "OPENAI_API_KEY", "RESEND_API_KEY", "SMTP_PASS", "SMTP_PASSWORD"].map((k) => [k, ""]));
    server = spawn(process.execPath, ["--import", path.join(here, "walls/block-net.mjs"), "src/index.js"], {
      cwd: apiDir,
      env: { ...process.env, ...blank, JWT_SECRET: secret, DATABASE_URL: dbUrl(name), PORT: String(port), HOST: "127.0.0.1", NODE_ENV: "development", RUNTIME_ROLE: "api", PAYMENT_NOTIFICATION_EMAILS_ENABLED: "false", CORS_ORIGINS: `http://127.0.0.1:${port}`, PUBLIC_BASE_URL: `http://127.0.0.1:${port}` },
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
    const call = (who, url, opts = {}) => fetch(`${base}/api/${url}`, { ...opts, headers: { authorization: `Bearer ${token[who]}`, "content-type": "application/json", ...(opts.headers || {}) } });
    const code = async (who, url) => (await call(who, url)).status;

    const status = await (await call("member", "church-life/status")).json();
    assert.equal(status.starter, true);
    assert.deepEqual(status.starterFeatures, ["checkin", "apologies", "prayer", "calendar", "family", "household"]);

    for (const who of ["member", "pastor", "admin"]) {
      for (const url of ["church-life/services", "church-life/prayer-requests", "church-life/household/children", "church-life/calendar?year=2026"]) {
        assert.equal(await code(who, url), 200, `${who} opens ${url} on Starter`);
      }
      for (const url of ["church-life/groups", "church-life/events", "church-life/volunteer-terms", "me/children-checkins/active"]) {
        const res = await call(who, url);
        assert.equal(res.status, 402, `${who}: ${url} is Growth`);
        assert.equal((await res.json()).growthOnly, true);
      }
    }
    for (const who of ["pastor", "admin"]) {
      for (const url of ["pastor/overview", "admin/operations/overview", "admin/operations/attendance", "admin/church-life/services", "admin/church-life/prayer-requests", "admin/church-life/apologies", "admin/church-life/check-ins/live", "admin/church-life/member-profiles", "admin/church-life/calendar?year=2026"]) {
        assert.equal(await code(who, url), 200, `${who} opens ${url} on Starter`);
      }
      for (const url of ["pastor/finance/overview", "admin/church-life/followups", "admin/church-life/events", "admin/church-life/groups", "admin/church-life/broadcasts", "admin/church-life/help-requests", "admin/church-life/testimonies", "admin/church-life/volunteer-terms", "admin/church-life/children-message-delivery"]) {
        assert.equal(await code(who, url), 402, `${who}: ${url} is Growth`);
      }
    }
    // a member's prayer reaches the pastor on Starter
    const sent = await call("member", "church-life/prayer-requests", { method: "POST", body: JSON.stringify({ category: "GENERAL", visibility: "PASTOR_ONLY", message: "Starter check prayer" }) });
    assert.ok([200, 201].includes(sent.status), await sent.clone().text());
    const inbox = await (await call("pastor", "admin/church-life/prayer-requests?limit=20")).json();
    assert.ok((inbox.prayerRequests || []).some((r) => r.message === "Starter check prayer"), "the pastor sees it");
    // the portal keeps the Church Life tab in Starter mode, without Comms
    const settings = await (await call("admin", "admin/portal-settings")).json();
    const access = settings.access || settings;
    assert.ok(access.allowedTabs.includes("operations"));
    assert.ok(!access.allowedTabs.includes("communications"));
    assert.equal(access.churchOperations.starter, true);
    assert.deepEqual(access.churchOperations.starterViews, ["overview", "attendance", "services", "prayer"]);

    // back on Growth: everything opens again
    await client.query(`update church_subscriptions set status = 'ACTIVE', current_period_end = now() + interval '20 days' where church_id = $1`, [church.id]);
    await new Promise((r) => setTimeout(r, 1500));
    assert.equal(await code("member", "church-life/groups"), 200, "Growth members open groups");
  } finally {
    if (server) server.kill("SIGTERM");
    await client.end().catch(() => {});
    await dropDatabase(name);
  }
});
