#!/usr/bin/env node
import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const defaultEnvFile = "/etc/churpay/churpay-api.env";
let dbRef = null;

function normalize(value) {
  return String(value || "").trim();
}

function parseArgs(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith("--")) {
      out._.push(token);
      continue;
    }
    const raw = token.slice(2);
    const [key, inlineValue] = raw.split("=", 2);
    if (typeof inlineValue !== "undefined") {
      out[key] = inlineValue;
      continue;
    }
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[key] = "true";
      continue;
    }
    out[key] = next;
    i += 1;
  }
  return out;
}

function parseIntArg(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

function parseBoolArg(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(normalize(value).toLowerCase());
}

function loadRuntimeEnv() {
  const explicitEnvFile = process.env.CHURPAY_ENV_FILE;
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

function usage() {
  process.stdout.write(
    [
      "Usage:",
      "  node scripts/webhook-inbox-ops.mjs summary [--provider payfast]",
      "  node scripts/webhook-inbox-ops.mjs list [--provider payfast] [--status DEAD_LETTER] [--limit 50]",
      "  node scripts/webhook-inbox-ops.mjs process [--provider payfast] [--limit 20] [--maxAttempts 8] [--retryBaseMs 15000] [--lockTimeoutSeconds 300]",
      "  node scripts/webhook-inbox-ops.mjs retry-id --id <uuid> [--provider payfast] [--force 1]",
      "  node scripts/webhook-inbox-ops.mjs retry [--provider payfast] [--status DEAD_LETTER|FAILED|ALL] [--limit 50]",
      "  node scripts/webhook-inbox-ops.mjs alerts [--provider payfast] [--status OPEN|RESOLVED|ALL] [--limit 50]",
      "",
    ].join("\n")
  );
}

async function run() {
  loadRuntimeEnv();
  const args = parseArgs(process.argv.slice(2));
  const command = normalize(args._[0] || "summary").toLowerCase();
  if (command === "help" || command === "--help" || command === "-h") {
    usage();
    return;
  }
  const {
    getWebhookInboxSummary,
    listWebhookInboxRows,
    processWebhookInboxBatch,
    retryWebhookInboxBatch,
    retryWebhookInboxById,
  } = await import("../src/payments/webhook-inbox.js");
  const { db } = await import("../src/db.js");
  dbRef = db;
  const provider = normalize(args.provider || "payfast").toLowerCase() || "payfast";

  let result = null;
  if (command === "summary") {
    result = await getWebhookInboxSummary({ provider });
  } else if (command === "list") {
    result = await listWebhookInboxRows({
      provider,
      status: args.status,
      limit: parseIntArg(args.limit, 50, { min: 1, max: 500 }),
    });
  } else if (command === "process") {
    result = await processWebhookInboxBatch({
      provider,
      limit: parseIntArg(args.limit, 20, { min: 1, max: 500 }),
      maxAttempts: parseIntArg(args.maxAttempts, 8, { min: 1, max: 100 }),
      retryBaseMs: parseIntArg(args.retryBaseMs, 15000, { min: 1000, max: 300000 }),
      lockTimeoutSeconds: parseIntArg(args.lockTimeoutSeconds, 300, { min: 30, max: 3600 }),
    });
  } else if (command === "retry-id") {
    const id = normalize(args.id);
    if (!id) {
      usage();
      throw new Error("--id is required for retry-id");
    }
    result = await retryWebhookInboxById(id, {
      provider,
      force: parseBoolArg(args.force, false),
    });
  } else if (command === "retry") {
    result = await retryWebhookInboxBatch({
      provider,
      status: args.status,
      limit: parseIntArg(args.limit, 50, { min: 1, max: 500 }),
    });
  } else if (command === "alerts") {
    const status = normalize(args.status || "ALL").toUpperCase();
    const limit = parseIntArg(args.limit, 50, { min: 1, max: 500 });
    result = await db.manyOrNone(
      `
      select
        id,
        provider,
        issue_code as "issueCode",
        scope_key as "scopeKey",
        church_id as "churchId",
        status,
        severity,
        details,
        first_seen_at as "firstSeenAt",
        last_seen_at as "lastSeenAt",
        resolved_at as "resolvedAt",
        last_notified_at as "lastNotifiedAt",
        notify_count as "notifyCount",
        created_at as "createdAt",
        updated_at as "updatedAt"
      from webhook_alert_incidents
      where provider = $1
        and ($2::text = 'ALL' or status = $2::text)
      order by last_seen_at desc
      limit $3
      `,
      [provider, status, limit]
    );
  } else {
    usage();
    throw new Error(`Unknown command: ${command}`);
  }

  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
}

run()
  .then(async () => {
    await dbRef?.close?.().catch(() => {});
    process.exit(0);
  })
  .catch(async (err) => {
    process.stderr.write(`[webhook-inbox-ops] failed: ${err?.message || err}\n`);
    await dbRef?.close?.().catch(() => {});
    process.exit(1);
  });
