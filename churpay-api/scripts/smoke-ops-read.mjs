#!/usr/bin/env node
import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import dotenv from "dotenv";

const execFileAsync = promisify(execFile);

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.OPS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.OPS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_PM2 = parseBool(process.env.OPS_SMOKE_REQUIRE_PM2, true);
const REQUIRE_DB = parseBool(process.env.OPS_SMOKE_REQUIRE_DB, true);
const MAX_OPEN_WEBHOOKS = parseInteger(process.env.OPS_SMOKE_MAX_OPEN_WEBHOOKS, 0, { min: 0, max: 100000 });
const MAX_FAILED_WEBHOOKS = parseInteger(process.env.OPS_SMOKE_MAX_FAILED_WEBHOOKS, 5, { min: 0, max: 100000 });
const MAX_DEAD_LETTER_WEBHOOKS = parseInteger(process.env.OPS_SMOKE_MAX_DEAD_LETTER_WEBHOOKS, 0, { min: 0, max: 100000 });
const MAX_PAYMENT_EVENT_AGE_DAYS = parseInteger(process.env.OPS_SMOKE_MAX_PAYMENT_EVENT_AGE_DAYS, 90, {
  min: 1,
  max: 3650,
});
const MAX_CAMPAIGN_RUN_AGE_DAYS = parseInteger(process.env.OPS_SMOKE_MAX_CAMPAIGN_RUN_AGE_DAYS, 7, {
  min: 1,
  max: 3650,
});
const WEBHOOK_PROVIDERS = normalize(process.env.OPS_SMOKE_WEBHOOK_PROVIDERS || "payfast,paystack")
  .split(",")
  .map((value) => normalize(value).toLowerCase())
  .filter(Boolean);

const REQUIRED_TABLES = normalize(
  process.env.OPS_SMOKE_REQUIRED_TABLES ||
    [
      "schema_migrations",
      "churches",
      "members",
      "payment_intents",
      "transactions",
      "payment_events",
      "webhook_inbox",
      "church_growth_auto_campaign_runs",
      "church_whatsapp_settings",
      "church_whatsapp_templates",
      "notification_delivery_events",
    ].join(",")
)
  .split(",")
  .map(normalize)
  .filter(Boolean);

let dbRef = null;

function normalize(value) {
  return String(value || "").trim();
}

function normalizeBaseUrl(value) {
  const raw = normalize(value) || "https://api.churpay.com";
  return raw.replace(/\/+$/, "");
}

function parseInteger(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(parsed)));
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(normalize(value).toLowerCase());
}

function compact(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .slice(0, 260);
}

function loadRuntimeEnv() {
  const explicitEnvFile = process.env.CHURPAY_ENV_FILE;
  const defaultEnvFile = "/etc/churpay/churpay-api.env";
  const localEnv = [path.resolve(process.cwd(), ".env"), path.resolve(process.cwd(), ".env.local")];
  const candidates = explicitEnvFile ? [explicitEnvFile, defaultEnvFile, ...localEnv] : [defaultEnvFile, ...localEnv];
  const seen = new Set();
  for (const file of candidates) {
    if (seen.has(file)) continue;
    seen.add(file);
    if (!fs.existsSync(file)) continue;
    dotenv.config({ path: file, override: false });
  }
}

async function fetchWithTimeout(url, options = {}) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), TIMEOUT_MS);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timeout);
  }
}

async function checkHealth() {
  const response = await fetchWithTimeout(`${BASE_URL}/health`, { headers: { accept: "application/json" } });
  const text = await response.text();
  if (response.status !== 200) throw new Error(`health returned HTTP ${response.status}: ${compact(text)}`);
  let json;
  try {
    json = JSON.parse(text);
  } catch {
    throw new Error(`health returned non-JSON body: ${compact(text)}`);
  }
  if (json.ok !== true) throw new Error(`health ok was not true: ${compact(text)}`);
  console.log("[pass] API health HTTP 200");
}

async function checkPm2() {
  if (!REQUIRE_PM2) {
    console.log("[skip] PM2 status (OPS_SMOKE_REQUIRE_PM2=0)");
    return;
  }

  const { stdout } = await execFileAsync("pm2", ["jlist"], { maxBuffer: 2 * 1024 * 1024 });
  const rows = JSON.parse(stdout || "[]");
  const apiRows = rows.filter((row) => row?.name === "churpay-api");
  const workerRows = rows.filter((row) => row?.name === "churpay-workers");
  if (!apiRows.length) throw new Error("PM2 has no churpay-api processes");
  if (apiRows.some((row) => row?.pm2_env?.status !== "online")) throw new Error("one or more churpay-api processes are not online");
  if (workerRows.length && workerRows.some((row) => row?.pm2_env?.status !== "online")) {
    throw new Error("one or more churpay-workers processes are not online");
  }
  console.log(`[pass] PM2 online api=${apiRows.length} workers=${workerRows.length}`);
}

async function checkMigrationDrift() {
  const { stdout, stderr } = await execFileAsync("npm", ["run", "-s", "migrate:drift"], { maxBuffer: 4 * 1024 * 1024 });
  const rawOutput = `${stdout}\n${stderr}`;
  if (!/0 drift/.test(rawOutput)) throw new Error(`migrate:drift did not report 0 drift: ${compact(rawOutput)}`);
  const statusLine = rawOutput
    .split(/\r?\n/)
    .map(normalize)
    .find((line) => line.includes("[migrate:drift] ok"));
  console.log(`[pass] migration drift ${statusLine || "0 drift"}`);
}

async function loadDb() {
  if (!REQUIRE_DB) {
    console.log("[skip] DB checks (OPS_SMOKE_REQUIRE_DB=0)");
    return null;
  }
  if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is missing");
  const { db } = await import("../src/db.js");
  dbRef = db;
  return db;
}

async function checkRequiredTables(db) {
  const rows = await db.any(
    `
    select table_name
    from information_schema.tables
    where table_schema = 'public'
      and table_name = any($1::text[])
    `,
    [REQUIRED_TABLES]
  );
  const present = new Set(rows.map((row) => row.table_name));
  const missing = REQUIRED_TABLES.filter((table) => !present.has(table));
  if (missing.length) throw new Error(`missing required tables: ${missing.join(", ")}`);
  console.log(`[pass] required tables present (${REQUIRED_TABLES.length})`);
}

async function checkWebhookInbox(db) {
  for (const provider of WEBHOOK_PROVIDERS) {
    const row = await db.one(
      `
      select
        $1::text as provider,
        count(*)::int as total,
        count(*) filter (where status = 'PENDING')::int as pending,
        count(*) filter (where status = 'PROCESSING')::int as processing,
        count(*) filter (where status = 'RETRY')::int as retry,
        count(*) filter (where status = 'PROCESSED')::int as processed,
        count(*) filter (where status = 'FAILED')::int as failed,
        count(*) filter (where status = 'DEAD_LETTER')::int as dead_letter,
        min(created_at) filter (where status in ('PENDING','PROCESSING','RETRY')) as "oldestOpenCreatedAt",
        max(updated_at) as "lastUpdatedAt"
      from webhook_inbox
      where provider = $1
      `,
      [provider]
    );
    const open = Number(row.pending || 0) + Number(row.processing || 0) + Number(row.retry || 0);
    if (open > MAX_OPEN_WEBHOOKS) {
      throw new Error(`${provider} webhook inbox open count ${open} exceeds ${MAX_OPEN_WEBHOOKS}`);
    }
    if (Number(row.failed || 0) > MAX_FAILED_WEBHOOKS) {
      throw new Error(`${provider} webhook inbox failed count ${row.failed} exceeds ${MAX_FAILED_WEBHOOKS}`);
    }
    if (Number(row.dead_letter || 0) > MAX_DEAD_LETTER_WEBHOOKS) {
      throw new Error(`${provider} webhook inbox dead_letter count ${row.dead_letter} exceeds ${MAX_DEAD_LETTER_WEBHOOKS}`);
    }
    console.log(
      `[pass] webhook inbox ${provider} total=${row.total} open=${open} processed=${row.processed} failed=${row.failed} dead=${row.dead_letter}`
    );
  }
}

async function checkPaymentEvents(db) {
  const row = await db.one(
    `
    select
      count(*)::int as total,
      max(created_at) as "latestCreatedAt",
      count(*) filter (where created_at >= now() - interval '30 days')::int as "last30Days"
    from payment_events
    `
  );
  if (Number(row.total || 0) < 1) throw new Error("payment_events is empty");
  if (!row.latestCreatedAt) throw new Error("payment_events latestCreatedAt is missing");
  const ageDays = (Date.now() - new Date(row.latestCreatedAt).getTime()) / 86400000;
  if (ageDays > MAX_PAYMENT_EVENT_AGE_DAYS) {
    throw new Error(`latest payment event is ${ageDays.toFixed(1)} days old, max ${MAX_PAYMENT_EVENT_AGE_DAYS}`);
  }
  console.log(`[pass] payment events total=${row.total} last30Days=${row.last30Days} latest=${row.latestCreatedAt.toISOString()}`);
}

async function checkCampaignRuns(db) {
  const row = await db.one(
    `
    select
      count(*)::int as total,
      max(created_at) as "latestCreatedAt",
      count(*) filter (where status = 'FAILED')::int as failed
    from church_growth_auto_campaign_runs
    `
  );
  if (Number(row.total || 0) < 1) {
    console.log("[skip] campaign runs table has no rows yet");
    return;
  }
  const ageDays = (Date.now() - new Date(row.latestCreatedAt).getTime()) / 86400000;
  if (ageDays > MAX_CAMPAIGN_RUN_AGE_DAYS) {
    throw new Error(`latest campaign run is ${ageDays.toFixed(1)} days old, max ${MAX_CAMPAIGN_RUN_AGE_DAYS}`);
  }
  if (Number(row.failed || 0) > 0) throw new Error(`campaign runs has failed count ${row.failed}`);
  console.log(`[pass] campaign runs total=${row.total} failed=${row.failed} latest=${row.latestCreatedAt.toISOString()}`);
}

async function checkNotificationDelivery(db) {
  const row = await db.one(
    `
    select
      count(*)::int as total,
      count(*) filter (where status in ('FAILED','DELIVERY_FAILED'))::int as failed,
      max(created_at) as "latestCreatedAt"
    from notification_delivery_events
    `
  );
  console.log(
    `[pass] notification delivery events total=${row.total} failed=${row.failed} latest=${row.latestCreatedAt?.toISOString?.() || "none"}`
  );
}

async function run() {
  loadRuntimeEnv();
  console.log(`[smoke:ops-read] base_url=${BASE_URL}`);
  await checkHealth();
  await checkPm2();
  await checkMigrationDrift();
  const db = await loadDb();
  if (db) {
    await checkRequiredTables(db);
    await checkWebhookInbox(db);
    await checkPaymentEvents(db);
    await checkCampaignRuns(db);
    await checkNotificationDelivery(db);
  }
  console.log("[smoke:ops-read] COMPLETE");
}

run()
  .catch((err) => {
    console.error(`[smoke:ops-read] FAILED: ${err?.message || err}`);
    process.exitCode = 1;
  })
  .finally(async () => {
    if (dbRef) await dbRef.close().catch(() => {});
  });
