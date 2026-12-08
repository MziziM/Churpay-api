#!/usr/bin/env node
// The working lock (founder 2026-11-28: "we need measures that will help us to not break as we fix and that will
// protect what is working coz what we have is good to break it").
//
// Asks the code that is LIVE and the code about to go live the same questions, on two identical throwaway copies of
// the local test database, and lists every answer that differs:
//   1. every page and list the portals and the app read, as every kind of sign-in of one church, the owner and nobody;
//   2. every screen of both portals and the public pages, at a desk and a phone width (words, errors, sideways scroll);
//   3. real Sunday saves (tests/working-lock/flows.mjs) and every save route with plain filler, as six kinds of sign-in;
//   4. the lists again after the saves: the same records and the same figures must be there.
// A difference passes only when tests/working-lock/expected-changes.txt names it. A pass on a clean commit writes
// .working-lock/pass, which scripts/deploy-prod-from-mac.sh asks for.
//
//   node scripts/working-lock.mjs            the whole check; the screen walk only when a file that draws a screen
//                                            changed (founder 2026-12-02: "do 3"), about 2 minutes without it
//   node scripts/working-lock.mjs --screens  the screen walk even when no screen file changed
//   node scripts/working-lock.mjs --quick    no screens, no saves: a first look while working (never unlocks a deploy)
//
// Only ever touches databases it made itself (churpay_lock_*), on this Mac. Nothing reaches the internet.
import { spawn, spawnSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { pathCalls, bodyCalls } from "../tests/walls/swap.mjs";
import { digest, difference, unordered, maskedUnordered, WORDS, parseExpected, judge } from "../tests/working-lock/compare.mjs";
import { flows } from "../tests/working-lock/flows.mjs";
import { findBrowser, walk, screenChanges } from "../tests/working-lock/screens.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const apiDir = path.resolve(here, "..");
const require = createRequire(path.join(apiDir, "package.json"));
const pg = require("pg");
const jwt = require("jsonwebtoken");

const QUICK = process.argv.includes("--quick");
const FORCE_SCREENS = process.argv.includes("--screens");
// Files that cannot change what a screen draws: the API's own code (not the file that serves the portal pages and
// stamps their assets), database changes, tests and scripts. Anything else changed means the screens are walked.
const SERVER_ONLY = /^(src\/(?!index\.js$|portal-asset-stamp)[^/].*|migrations\/.*|tests\/.*|scripts\/.*|package-lock\.json)$/;
const LIVE_REF = process.env.LOCK_BEFORE_REF || "origin/codex/release-2026-09-01-anchor-giving-beta";
const SOURCE_DB = process.env.LOCK_SOURCE_DB || "postgresql://localhost:5432/churpay_test";
const OUT_DIR = path.join(apiDir, ".working-lock");
const DEEP_ROLES = ["admin", "pastor", "finance", "secretary", "kids_team", "comms", "member", "usher"];
const SAVE_ROLES = ["member", "usher", "kids_team", "secretary", "pastor", "admin"];
const SKIP = /webhook|\/logout|\/login|\/auth\/|refresh|password|passkeys|sessions|\*|\(|\/health$/;

const say = (line) => process.stdout.write(line + "\n");
const started = Date.now();
const mins = () => `${((Date.now() - started) / 60000).toFixed(1)} min`;
const run = (cmd, args, opts = {}) => spawnSync(cmd, args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, ...opts });
const git = (...args) => run("git", ["-C", apiDir, ...args]).stdout.trim();
const dbUrl = (name) => { const u = new URL(SOURCE_DB); u.pathname = `/${name}`; return u.toString(); };
const freePort = () => new Promise((resolve) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const { port } = s.address(); s.close(() => resolve(port)); }); });

function stop(message) {
  say(`\nWORKING LOCK COULD NOT RUN: ${message}`);
  process.exit(2);
}

async function admin(fn) {
  const client = new pg.Client({ connectionString: dbUrl("postgres") });
  await client.connect();
  try { return await fn(client); } finally { await client.end().catch(() => {}); }
}

/** Copies left by a run that was killed: drop the ones whose run is no longer alive. */
async function sweep() {
  await admin(async (c) => {
    const { rows } = await c.query("select datname from pg_database where datname like 'churpay\\_lock\\_%'");
    for (const { datname } of rows) {
      const pid = Number(datname.split("_")[2]);
      let alive = false;
      try { process.kill(pid, 0); alive = true; } catch { /* gone */ }
      if (!alive) await c.query(`drop database if exists "${datname}" with (force)`).catch(() => {});
    }
  });
}

/** One church with every kind of sign-in, the same people in both copies; and two ids of each of its record kinds. */
async function prepare(client, secret) {
  const church = (await client.query(
    `select c.id::text, c.name, c.join_code from churches c left join transactions t on t.church_id = c.id
      where exists (select 1 from members m where m.church_id = c.id and m.role = 'admin' and m.deleted_at is null)
      group by c.id order by count(t.id) desc, c.id limit 1`)).rows[0];
  if (!church) stop("the test database has no church with an admin");
  for (const role of ["finance", "accountant", "kids_team", "pastor", "secretary", "comms", "usher", "teacher"]) {
    await client.query(
      `update members set role = $2 where id = (select id from members where church_id = $1 and role = 'member' and deleted_at is null
          and coalesce(account_type, 'PERSONAL') = 'PERSONAL'
          and not exists (select 1 from members x where x.church_id = $1 and x.role = $2 and x.deleted_at is null) order by created_at, id limit 1)`,
      [church.id, role]);
  }
  const people = (await client.query(
    `select distinct on (role, coalesce(account_type, 'PERSONAL'), coalesce(device_mode, '')) id::text, role, coalesce(session_version, 0) sv,
            coalesce(account_type, 'PERSONAL') account_type, device_mode, email, full_name
       from members where church_id = $1 and deleted_at is null and login_disabled_at is null
      order by role, coalesce(account_type, 'PERSONAL'), coalesce(device_mode, ''), created_at, id`, [church.id])).rows;
  const tokens = {};
  for (const m of people) {
    const who = m.account_type === "PERSONAL" ? m.role : `${m.role}+${m.account_type}${m.device_mode ? ":" + m.device_mode : ""}`;
    tokens[who] = jwt.sign({ id: m.id, sessionVersion: Number(m.sv), role: m.role, church_id: church.id, churchId: church.id, organization_id: church.id, organizationId: church.id, email: m.email, fullName: m.full_name, accountType: m.account_type, deviceMode: m.device_mode }, secret, { expiresIn: "3h" });
  }
  for (const superRole of ["OWNER", "SUPPORT"]) tokens[superRole.toLowerCase()] = jwt.sign({ role: "super", email: `${superRole.toLowerCase()}@lock.test`, superRole }, secret, { expiresIn: "3h" });
  const tables = (await client.query(
    `select table_name t from information_schema.columns where table_schema = 'public' and column_name in ('id', 'church_id') group by table_name having count(*) = 2`)).rows.map((r) => r.t);
  const ids = {};
  for (const t of tables) {
    const { rows } = await client.query(`select id::text from "${t}" where church_id::text = $1 order by id limit 2`, [church.id]).catch(() => ({ rows: [] }));
    if (rows.length) ids[t] = rows.map((r) => r.id);
  }
  return { church, tokens, ids, people: people.map((p) => p.id).join(",") };
}

function startApi(dir, name, port, secret, routesFile) {
  const blank = Object.fromEntries(["PAYSTACK_SECRET_KEY", "PAYSTACK_PUBLIC_KEY", "PAYFAST_MERCHANT_ID", "PAYFAST_MERCHANT_KEY", "PAYFAST_PASSPHRASE", "TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_WHATSAPP_FROM", "TWILIO_SMS_FROM", "BULKSMS_PASSWORD", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "RESEND_API_KEY", "SMTP_PASS", "SMTP_PASSWORD", "EXPO_ACCESS_TOKEN"].map((k) => [k, ""]));
  const off = Object.fromEntries(["NOTIFICATION_JOBS_ENABLED", "PAYSTACK_RECURRING_JOBS_ENABLED", "WHATSAPP_OUTBOX_ENABLED", "SUBSCRIPTION_JOBS_ENABLED", "GROWTH_SUBSCRIPTION_RETRY_JOBS_ENABLED", "PURCHASE_REMINDERS_ENABLED", "PAYMENT_NOTIFICATION_EMAILS_ENABLED",
    // the growth job makes next Sunday's services from the weekly schedule at its own moment in each copy, so the copies
    // checked children into different services (2026-12-08); the same services still come from the calendar read both get
    "CHURCH_GROWTH_JOBS_ENABLED"].map((k) => [k, "false"]));
  const child = spawn(process.execPath, ["--import", path.join(apiDir, "tests/walls/block-net.mjs"), "--import", path.join(apiDir, "tests/walls/dump-routes.mjs"), "src/index.js"], {
    cwd: dir,
    env: { ...process.env, ...blank, ...off, JWT_SECRET: secret, DATABASE_URL: dbUrl(name), PORT: String(port), HOST: "127.0.0.1", NODE_ENV: "development", RUNTIME_ROLE: "api", ROUTE_DUMP: routesFile, RATE_LIMIT_MAX: "10000000", CORS_ORIGINS: `http://127.0.0.1:${port}`, PUBLIC_BASE_URL: `http://127.0.0.1:${port}` },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.log = "";
  child.stdout.on("data", (d) => { child.log = (child.log + d).slice(-20000); });
  child.stderr.on("data", (d) => { child.log = (child.log + d).slice(-20000); });
  return child;
}

async function ask(base, call, token) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 30000);
  try {
    const headers = { "Content-Type": "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    const body = call.method === "GET" || call.method === "DELETE" ? undefined : JSON.stringify(call.body || {});
    const res = await fetch(base + call.url, { method: call.method, headers, body, redirect: "manual", signal: ctl.signal });
    const type = res.headers.get("content-type") || "";
    if (/event-stream/.test(type)) { ctl.abort(); return { status: res.status, type: "application/octet-stream", text: "" }; }
    // each copy names its own address in links; that is not a difference
    const here = new URL(base).host;
    let text = (await res.text()).slice(0, 4_000_000).split(here).join("<here>").split(encodeURIComponent(here)).join("<here>");
    // a page names each script with a stamp made from the script's content; a changed script is seen on the screens, not here
    if (/html/.test(type)) text = text.replace(/\?v=[0-9a-zA-Z_-]+/g, "?v=");
    return { status: res.status, type, text };
  } catch (err) {
    return { status: 0, type: "", text: String(err?.message || err) };
  } finally {
    clearTimeout(timer);
  }
}

/** One value per copy; in a request it stands as a marker that is swapped for that copy's own value. */
class Pair {
  static all = [];
  constructor(before, after) { this.before = before; this.after = after; this.mark = `\u00a7pair${Pair.all.length}\u00a7`; Pair.all.push(this); }
  toString() { return this.mark; }
  toJSON() { return this.mark; }
  static fill(text, side) { let out = String(text); for (const p of Pair.all) out = out.split(p.mark).join(String(p[side])); return out; }
}

const tally = { calls: 0, ok: 0, moves: 0, flaky: 0, own: 0, order: 0 };
// lists that are the test run's own log: their fields are compared, not their content
// the owner's Admin tab lists and counts errors and requests, and the run's own are among them
const OWN_LOG_SCREEN = /^owner\/9\//;
const OWN_LOG = /\/app-errors$|\/audit-logs$/;
const soft = (text) => text
  .replace(/\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?/g, (m) => (Date.parse(m) >= started - 60000 ? "<now>" : m))
  .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, "<id>")
  .replace(/(file:\/\/)?\/[^\s"\\]*\/churpay-api\//g, "<code>/");
const bothFail = new Map();
const flowLog = [];

/** Asks both copies each call and returns the differences. Reads are asked twice before a difference counts. */
async function compare(bases, tokens, calls, { concurrency = 6, masked = false, values = true, recheck = true } = {}) {
  const found = [];
  let i = 0;
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (i < calls.length) {
      const call = calls[i++];
      const token = call.who === "nobody" ? null : tokens[call.who];
      let raw = [];
      const pair = async () => { raw = await Promise.all([ask(bases.before, call, token), ask(bases.after, call, token)]); return raw.map((r) => digest(r, { masked })); };
      let [b, a] = await pair();
      tally.calls += 1;
      if (a.status >= 200 && a.status < 300) tally.ok += 1;
      const judgeValues = values && !OWN_LOG.test(call.path);
      let kind = difference(b, a, { values: judgeValues });
      if (kind && recheck) {
        const [b2, a2] = await pair();
        if (!difference(b2, a2, { values: judgeValues })) { tally.flaky += 1; kind = null; }
        else if (kind === "content" && b2.value !== b.value) { tally.moves += 1; kind = null; } // the live code disagrees with itself: a clock or a random pick
        else { [b, a] = [b2, a2]; kind = difference(b, a, { values: judgeValues }); }
      }
      // records the run itself made (a list that saves "seen at" as it is read) carry this minute's time and a new id
      if (kind === "content" && soft(raw[0].text) === soft(raw[1].text)) { tally.own += 1; kind = null; }
      // records saved in the same instant have no set order; the same records in another order are not a change
      if (kind === "content" && !masked && unordered(soft(raw[0].text)) === unordered(soft(raw[1].text))) { tally.order += 1; kind = null; }
      if (kind === "content" && masked && maskedUnordered(raw[0].text) === maskedUnordered(raw[1].text)) { tally.order += 1; kind = null; }
      if (!kind && a.status >= 500 && b.status >= 500) bothFail.set(`${call.method} ${call.path}`, (bothFail.get(`${call.method} ${call.path}`) || new Set()).add(call.who));
      // a page whose only difference is the tab icon it names: one item for all such pages, not one per page
      if (kind === "content" && /html/.test(raw[0].type) && noIconTags(raw[0].text) === noIconTags(raw[1].text)) {
        found.push({ who: "pages", method: "PAGES", address: "tab-icon", url: call.url, kind: "content", was: b.status, now: a.status });
        kind = null;
      }
      if (kind) keep(call, raw);
      if (kind) found.push({ who: call.who, method: call.method, address: call.path, url: call.url, kind: a.status >= 500 && b.status < 500 ? "failing" : kind, was: b.status, now: a.status });
    }
  }));
  return found;
}

const noIconTags = (html) => String(html).replace(/<link[^>]+rel="(?:icon|shortcut icon|apple-touch-icon)"[^>]*>\s*/g, "");

/** The two answers of a difference, kept side by side so a person can see what changed. */
let kept = 0;
function keep(call, raw) {
  if (kept >= 80) return;
  kept += 1;
  const dir = path.join(OUT_DIR, "differences");
  fs.mkdirSync(dir, { recursive: true });
  const name = `${String(kept).padStart(2, "0")}-${call.who}-${call.method}${call.path.replace(/[^a-zA-Z0-9]+/g, "-")}`.slice(0, 120);
  fs.writeFileSync(path.join(dir, `${name}.live.txt`), `${raw[0].status} ${call.url}\n${raw[0].text.slice(0, 400000)}`);
  fs.writeFileSync(path.join(dir, `${name}.new.txt`), `${raw[1].status} ${call.url}\n${raw[1].text.slice(0, 400000)}`);
}

const churchRole = (who) => !["owner", "support", "nobody"].includes(who);
/** "usher" also means the usher's tablet sign-ins. */
const matching = (tokens, names) => Object.keys(tokens).filter((who) => names.some((n) => who === n || who.startsWith(n + "+")));

async function main() {
  const url = new URL(SOURCE_DB);
  if (!["localhost", "127.0.0.1"].includes(url.hostname) || !url.pathname.endsWith("_test")) stop("LOCK_SOURCE_DB must be a local *_test database");
  await admin((c) => c.query("select 1")).catch((err) => stop(`no local Postgres (${err.code || err.message})`));
  await sweep();
  fs.rmSync(path.join(OUT_DIR, "differences"), { recursive: true, force: true });

  const top = git("rev-parse", "--show-toplevel");
  const prefix = path.relative(top, apiDir);
  run("git", ["-C", apiDir, "fetch", "-q", "origin", LIVE_REF.replace(/^origin\//, "")], { timeout: 60000 });
  const beforeSha = git("rev-parse", LIVE_REF);
  const headSha = git("rev-parse", "HEAD");
  if (!beforeSha) stop(`cannot find ${LIVE_REF}`);
  const dirty = run("git", ["-C", apiDir, "status", "--porcelain", "--untracked-files=no", "--", "."]).stdout.trim();
  say(`Working lock: live ${beforeSha.slice(0, 8)}  against  ${headSha.slice(0, 8)}${dirty ? " + unsaved changes" : ""}${QUICK ? "  (quick)" : ""}`);
  // every file that differs from live, committed or not, named from churpay-api/
  const changedFiles = [...new Set([
    ...run("git", ["-C", apiDir, "diff", "--name-only", "--relative", beforeSha, "--", "."]).stdout.split("\n"),
    ...run("git", ["-C", apiDir, "ls-files", "--others", "--exclude-standard", "--", "."]).stdout.split("\n"),
  ].map((f) => f.trim()).filter(Boolean))];
  const screenFiles = changedFiles.filter((f) => !SERVER_ONLY.test(f));
  const walkScreens = FORCE_SCREENS || screenFiles.length > 0;
  if (!QUICK) say(walkScreens ? `  screens will be walked: ${FORCE_SCREENS ? "asked for" : screenFiles.slice(0, 4).join(", ") + (screenFiles.length > 4 ? ` and ${screenFiles.length - 4} more` : "")}` : "  no file that draws a screen changed: the screen walk is skipped");

  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "churpay-lock-"));
  const names = { before: `churpay_lock_${process.pid}_before`, after: `churpay_lock_${process.pid}_after` };
  const servers = [];
  let done = false;
  const cleanup = async () => {
    if (done) return;
    done = true;
    for (const s of servers) s.kill("SIGTERM");
    await admin(async (c) => { for (const n of Object.values(names)) await c.query(`drop database if exists "${n}" with (force)`).catch(() => {}); }).catch(() => {});
    fs.rmSync(tmp, { recursive: true, force: true });
  };
  process.on("SIGINT", () => cleanup().then(() => process.exit(130)));
  process.on("SIGTERM", () => cleanup().then(() => process.exit(143)));

  try {
    // the live code, as files
    const tar = run("bash", ["-c", `git -C "${top}" archive ${beforeSha} "${prefix}" | tar -x -C "${tmp}"`]);
    if (tar.status !== 0) stop(`could not unpack the live code: ${tar.stderr}`);
    const beforeDir = path.join(tmp, prefix);
    fs.symlinkSync(path.join(apiDir, "node_modules"), path.join(beforeDir, "node_modules"));
    if (fs.existsSync(path.join(apiDir, ".env"))) fs.symlinkSync(path.join(apiDir, ".env"), path.join(beforeDir, ".env"));
    const lockOf = (dir) => crypto.createHash("sha1").update(fs.readFileSync(path.join(dir, "package-lock.json"))).digest("hex");
    if (lockOf(beforeDir) !== lockOf(apiDir)) say("  note: the two versions list different packages; both run on the new ones");

    // two identical copies of the test database
    const dump = path.join(tmp, "source.dump");
    const d = run("pg_dump", ["-Fc", "-f", dump, SOURCE_DB]);
    if (d.status !== 0) stop(`could not copy the test database: ${d.stderr}`);
    await admin(async (c) => { for (const n of Object.values(names)) await c.query(`create database "${n}"`); });
    await Promise.all(Object.values(names).map((n) => new Promise((resolve) => spawn("pg_restore", ["--no-owner", "-d", dbUrl(n), dump], { stdio: "ignore" }).on("close", resolve))));
    const fresh = fs.readdirSync(path.join(apiDir, "migrations")).filter((f) => f.endsWith(".sql") && !fs.existsSync(path.join(beforeDir, "migrations", f))).sort();
    for (const f of fresh) {
      const m = run("psql", ["-q", "-v", "ON_ERROR_STOP=0", "-d", dbUrl(names.after), "-f", path.join(apiDir, "migrations", f)]);
      say(`  new database change applied to the new copy: ${f}${/ERROR/.test(m.stderr) ? "  (with errors: " + m.stderr.split("\n")[0] + ")" : ""}`);
    }

    const secret = crypto.randomBytes(24).toString("hex");
    const clients = {};
    const prepared = {};
    for (const side of ["before", "after"]) {
      clients[side] = new pg.Client({ connectionString: dbUrl(names[side]) });
      await clients[side].connect();
      prepared[side] = await prepare(clients[side], secret);
    }
    if (prepared.before.people !== prepared.after.people) stop("the two copies did not get the same people");
    const { church, tokens, ids } = prepared.before;

    const bases = {};
    const routeFiles = {};
    for (const [side, dir] of [["before", beforeDir], ["after", apiDir]]) {
      const port = await freePort();
      routeFiles[side] = path.join(tmp, `${side}.routes.json`);
      servers.push(startApi(dir, names[side], port, secret, routeFiles[side]));
      bases[side] = `http://127.0.0.1:${port}`;
    }
    for (const [n, side] of ["before", "after"].entries()) {
      let up = false;
      for (let i = 0; i < 160 && !up; i++) { up = await fetch(`${bases[side]}/health`).then((r) => r.ok).catch(() => false); if (!up) await new Promise((r) => setTimeout(r, 500)); }
      if (!up || !fs.existsSync(routeFiles[side])) stop(`the ${side === "before" ? "live" : "new"} code did not start:\n${servers[n].log.slice(-3000)}`);
    }
    const seen = new Set();
    const routes = [];
    for (const side of ["after", "before"]) for (const r of JSON.parse(fs.readFileSync(routeFiles[side], "utf8"))) {
      const key = `${r.method} ${r.path}`;
      if (!seen.has(key) && !SKIP.test(r.path)) { seen.add(key); routes.push(r); }
    }
    const isOwner = (r) => /^\/(api\/)?super\b/.test(r.path);
    const churchRoutes = routes.filter((r) => !isOwner(r));
    const plainGets = (list) => list.filter((r) => r.method === "GET" && !r.path.includes(":")).map((r) => ({ method: "GET", path: r.path, url: r.path }));
    const whoAll = Object.keys(tokens).filter(churchRole);
    say(`  church: ${church.name} · sign-ins: ${whoAll.join(", ")}, owner, support, nobody · ${routes.length} routes · ${mins()}`);

    // 1. everything the portals and the app read
    const reads = [];
    for (const who of whoAll) for (const c of plainGets(churchRoutes)) reads.push({ ...c, who });
    for (const who of ["owner", "support"]) for (const c of plainGets(routes.filter(isOwner))) reads.push({ ...c, who });
    for (const c of plainGets(routes)) reads.push({ ...c, who: "nobody" });
    for (const who of matching(tokens, DEEP_ROLES)) for (const c of pathCalls(churchRoutes, ids, church.id, ["GET"])) reads.push({ ...c, who });
    const differences = await compare(bases, tokens, reads);
    say(`  1. reads: ${reads.length} asked of each, ${differences.length} differ · ${mins()}`);

    // 2. every screen
    let screens = QUICK ? "not run (quick)" : "skipped: no file that draws a screen changed";
    if (!QUICK && walkScreens) {
      const chromium = findBrowser(apiDir);
      if (!chromium) screens = "NOT RUN: no browser driver on this Mac (set PR_ROOT)";
      else {
        const opts = { adminToken: tokens["admin+OFFICE"] || tokens.admin, ownerToken: tokens.owner, joinCode: church.join_code };
        const look = async (only = null) => {
          const [b, a] = await Promise.all([walk(chromium, bases.before, { ...opts, only }), walk(chromium, bases.after, { ...opts, only })]);
          const out = new Map();
          for (const key of new Set([...b.keys(), ...a.keys()])) {
            let ch = screenChanges(b.get(key), a.get(key));
            // the owner's error list shows this run's own errors: its words, and how wide its longest line is, change each run
            if (OWN_LOG_SCREEN.test(key)) ch = ch.filter((line) => !line.startsWith("words changed") && line !== "now scrolls sideways");
            if (ch.length) {
              out.set(key, ch);
              // both versions of the screen's words, side by side, for a person to read
              const dir = path.join(OUT_DIR, "differences");
              fs.mkdirSync(dir, { recursive: true });
              const name = "screen-" + key.replace(/[^a-zA-Z0-9]+/g, "-");
              fs.writeFileSync(path.join(dir, `${name}.live.txt`), `${(b.get(key)?.log || []).join("\n")}\n----\n${b.get(key)?.text || ""}`);
              fs.writeFileSync(path.join(dir, `${name}.new.txt`), `${(a.get(key)?.log || []).join("\n")}\n----\n${a.get(key)?.text || ""}`);
            }
          }
          return { out, count: a.size };
        };
        let { out, count } = await look();
        // a screen caught mid-load is not a change: it must differ on three looks in a row. The second and third looks open
        // only the screens that differed, one at a time and unhurried, not the whole walk again (founder 2026-12-08)
        for (let n = 0; n < 2 && out.size; n++) { const again = (await look(new Set(out.keys()))).out; for (const key of [...out.keys()]) if (!again.has(key)) out.delete(key); }
        for (const [key, ch] of out) differences.push({ who: "screen", method: "SCREEN", address: key, url: key, kind: "screen", detail: ch.join(" · ") });
        screens = `${count} screens, ${out.size} changed`;
      }
      say(`  2. screens: ${screens} · ${mins()}`);
    }

    // 3. saves, then 4. the lists again
    if (!QUICK) {
      const before = differences.length;
      // Both copies make this week's services from the weekly schedule now, before any flow checks a child in.
      // A calendar read makes them, and a read either copy had cached earlier made nothing, so one copy used to
      // make "Sunday first service" mid-flow and the children went into different services (2026-12-08).
      const adminWho = tokens["admin+OFFICE"] ? "admin+OFFICE" : "admin";
      if (tokens[adminWho]) {
        const year = new Date().getFullYear();
        await Promise.all([bases.before, bases.after].map((base) => ask(base, { who: adminWho, method: "GET", path: "/api/admin/church-life/calendar", url: `/api/admin/church-life/calendar?year=${year}&_lock=${Date.now()}` }, tokens[adminWho])));
      }
      for (const flow of flows) {
        const call = async (role, method, address, body) => {
          const who = Object.keys(tokens).find((w) => w === role) || Object.keys(tokens).find((w) => w.startsWith(role));
          if (!who) return;
          const one = { who, method, path: String(address).split("?")[0].replace(/\u00a7pair\d+\u00a7/g, ":id"), url: String(address), body };
          const forSide = (side) => ({ ...one, url: Pair.fill(one.url, side), body: body === undefined ? undefined : JSON.parse(Pair.fill(JSON.stringify(body), side)) });
          const [b, a] = (await Promise.all([ask(bases.before, forSide("before"), tokens[who]), ask(bases.after, forSide("after"), tokens[who])])).map((r, n) => { one[n ? "new" : "live"] = r; return digest(r, { masked: true }); });
          tally.calls += 1;
          if (a.status >= 200 && a.status < 300) tally.ok += 1;
          flowLog.push(`  ${who} ${method} ${one.path}: live ${b.status}, new ${a.status}${a.status >= 400 ? "  " + one.new.text.slice(0, 120) : ""}`);
          const kind = difference(b, a, { values: method === "GET" });
          if (kind) { keep(one, [one.live, one.new]); differences.push({ who, method, address: one.path, url: address, kind: a.status >= 500 && b.status < 500 ? "failing" : kind, was: b.status, now: a.status, flow: flow.name }); }
        };
        // A value read from each copy. The copies hold the same records, but a record either copy made during this
        // run (next Sunday's service, made when a list is first read) has its own id in each: the flow gets one
        // stand-in, and every request is sent with that copy's own value.
        const one = async (sql, params = []) => {
          const vals = [];
          for (const side of ["before", "after"]) vals.push(Object.values((await clients[side].query(sql, params.map((x) => (x instanceof Pair ? x[side] : x)))).rows[0] || {})[0] ?? null);
          return vals[0] === null || vals[1] === null ? null : new Pair(vals[0], vals[1]);
        };
        await flow.run({ church, ids, one }, call);
      }
      const savers = SAVE_ROLES.flatMap((r) => matching(tokens, [r]).slice(0, r === "usher" ? 2 : 1));
      const writes = [...bodyCalls(churchRoutes, ids, "write").calls, ...pathCalls(churchRoutes, ids, church.id, ["POST", "PUT", "PATCH"])];
      const removes = pathCalls(churchRoutes, ids, church.id, ["DELETE"]);
      const queue = [];
      for (const list of [writes, removes]) for (const who of savers) for (const c of list) queue.push({ ...c, who });
      differences.push(...(await compare(bases, tokens, queue, { concurrency: 1, values: false, recheck: false })));
      say(`  3. saves: ${flows.length} Sunday flows and ${queue.length} plain saves as ${savers.join(", ")}, ${differences.length - before} differ · ${mins()}`);

      const again = [];
      for (const who of matching(tokens, ["admin", "pastor", "finance"])) for (const c of plainGets(churchRoutes)) again.push({ ...c, who });
      const after = await compare(bases, tokens, again, { masked: true });
      for (const f of after) differences.push({ ...f, afterSaves: true });
      say(`  4. lists after the saves: ${again.length} asked of each, ${after.length} differ · ${mins()}`);
    }
    for (const c of Object.values(clients)) await c.end().catch(() => {});

    // one line per route and kind of difference
    const grouped = new Map();
    for (const dff of differences) {
      const key = `${dff.method} ${dff.address} ${dff.kind} ${dff.was}>${dff.now}`;
      const g = grouped.get(key) || { ...dff, whos: new Set() };
      g.whos.add(dff.who);
      grouped.set(key, g);
    }
    const lines = parseExpected(fs.readFileSync(path.join(apiDir, "tests/working-lock/expected-changes.txt"), "utf8"));
    const verdict = judge(differences.map((x) => ({ who: x.who, method: x.method, address: x.address })), lines);
    const surprising = new Set(verdict.surprise.map((x) => `${x.who} ${x.method} ${x.address}`));
    const show = (g, only) => {
      const whos = [...g.whos].filter((w) => only(`${w} ${g.method} ${g.address}`));
      if (!whos.length) return null;
      const what = g.kind === "screen" ? g.detail : `${WORDS[g.kind]}${g.was !== g.now ? ` (${g.was} → ${g.now})` : ""}${g.flow ? ` in "${g.flow}"` : ""}${g.afterSaves ? " after the saves" : ""}`;
      return `  ${g.method === "SCREEN" ? "SCREEN" : g.method} ${g.address}  [${g.method === "SCREEN" ? "*" : whos.join(", ")}]  ${what}`;
    };
    const report = [];
    const all = [...grouped.values()];
    const bad = all.map((g) => show(g, (k) => surprising.has(k))).filter(Boolean);
    const meant = all.map((g) => show(g, (k) => !surprising.has(k))).filter(Boolean);
    report.push(`Working lock ${new Date().toISOString()}  live ${beforeSha.slice(0, 8)} against ${headSha.slice(0, 8)}${dirty ? " + unsaved changes" : ""}${QUICK ? " (quick)" : ""}`);
    report.push(`${tally.calls} requests to each copy, ${tally.ok} answered OK by the new code; screens: ${screens}; ${tally.flaky} agreed on a second ask; ${tally.moves} change by themselves; ${tally.own} differ only in records the check itself made; ${tally.order} hold the same records in another order`);
    report.push("", `CHANGED AND NOT ANNOUNCED: ${bad.length}`, ...bad);
    report.push("", `Changed as announced in expected-changes.txt: ${meant.length}`, ...meant);
    if (verdict.stale.length) report.push("", `Lines in expected-changes.txt that name nothing (remove them): ${verdict.stale.length}`, ...verdict.stale.map((l) => `  line ${l.line}: ${l.raw}`));
    if (flowLog.length) report.push("", "Sunday flows (each real save, on the live code and on the new code):", ...flowLog);
    report.push("", `Failing on the live code and the new code alike (not caused by this change): ${bothFail.size}`, ...[...bothFail].slice(0, 60).map(([k, v]) => `  ${k}  [${[...v].join(", ")}]`));

    const pass = !bad.length && !verdict.stale.length;
    const screensOk = screens.includes("screens,") || !walkScreens;
    fs.mkdirSync(OUT_DIR, { recursive: true });
    fs.rmSync(path.join(OUT_DIR, "pass"), { force: true });
    let unlocked = false;
    if (pass && !QUICK && !dirty && screensOk) {
      fs.writeFileSync(path.join(OUT_DIR, "pass"), JSON.stringify({ head: headSha, live: beforeSha, at: new Date().toISOString(), requests: tally.calls, screens }) + "\n");
      unlocked = true;
    }
    report.push("", pass ? `PASS${unlocked ? `: deploy of ${headSha.slice(0, 8)} is unlocked` : QUICK ? " (quick: run without --quick to unlock a deploy)" : dirty ? " (unsaved changes: commit, then run again to unlock a deploy)" : " (screens not checked and public pages changed: no deploy unlocked)"}` : "FAIL: fix what broke, or name each meant change in tests/working-lock/expected-changes.txt");
    fs.writeFileSync(path.join(OUT_DIR, "last-report.txt"), report.join("\n") + "\n");
    say("\n" + report.slice(1).join("\n"));
    say(`\n${mins()} · full report: ${path.join(OUT_DIR, "last-report.txt")}`);
    await cleanup();
    process.exit(pass ? 0 : 1);
  } catch (err) {
    await cleanup();
    stop(err?.stack || String(err));
  }
}

main();
