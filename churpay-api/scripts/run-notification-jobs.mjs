#!/usr/bin/env node
import fs from "node:fs";
import process from "node:process";
import dotenv from "dotenv";

function normalize(value) {
  return String(value || "").trim();
}

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith("--")) continue;
    const raw = token.slice(2);
    const eq = raw.indexOf("=");
    if (eq >= 0) {
      out[raw.slice(0, eq)] = raw.slice(eq + 1);
      continue;
    }
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[raw] = "true";
      continue;
    }
    out[raw] = next;
    i += 1;
  }
  return out;
}

function printUsage() {
  console.log(`
Usage:
  npm run notifications:run -- [--tz Africa/Johannesburg] [--env-file /etc/churpay/churpay-api.env]

Notes:
  This runs the real scheduled notification jobs and may enqueue/send notifications.
  Use it from the production server only when you intentionally want to run the jobs now.
`);
}

const args = parseArgs(process.argv.slice(2));
if (args.help === "true") {
  printUsage();
  process.exit(0);
}

const envFile = normalize(args["env-file"] || process.env.CHURPAY_ENV_FILE || "/etc/churpay/churpay-api.env");
if (envFile && fs.existsSync(envFile)) {
  dotenv.config({ path: envFile });
} else {
  dotenv.config();
}

const timezone = normalize(args.tz || process.env.NOTIFICATION_TIMEZONE || "Africa/Johannesburg") || "Africa/Johannesburg";

try {
  const { runNotificationJobs } = await import("../src/notification-jobs.js");
  const result = await runNotificationJobs({ tz: timezone });
  console.log(JSON.stringify(result, null, 2));
} catch (err) {
  console.error("[run-notification-jobs] failed", err?.message || err);
  process.exitCode = 1;
}
