#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.SUPER_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.SUPER_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_OWNER = parseBool(process.env.SUPER_SMOKE_REQUIRE_OWNER, true);

const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
});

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

function readToken({ envName, fileEnvName, defaultFiles }) {
  const direct = normalize(process.env[envName]);
  if (direct) return direct;

  const configuredFiles = normalize(process.env[fileEnvName])
    .split(":")
    .map(normalize)
    .filter(Boolean);
  const files = configuredFiles.length ? configuredFiles : defaultFiles;

  for (const file of files) {
    try {
      if (!fs.existsSync(file)) continue;
      const token = normalize(fs.readFileSync(file, "utf8")).split(/\s+/)[0] || "";
      if (token) return token;
    } catch {
      // Try the next configured token source.
    }
  }
  return "";
}

function compact(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .slice(0, 340);
}

function buildUrl(path) {
  return new URL(path, `${BASE_URL}/`).toString();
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

async function request(path, { accept = "application/json", auth = true } = {}) {
  const headers = { accept };
  if (auth) headers.authorization = `Bearer ${SUPER_TOKEN}`;
  const response = await fetchWithTimeout(buildUrl(path), { headers });
  const text = await response.text();
  return { response, text };
}

function parseJson(text, checkName) {
  try {
    return JSON.parse(text);
  } catch {
    throw new Error(`${checkName} did not return valid JSON: ${compact(text)}`);
  }
}

function assertObject(value, message) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(message);
}

function assertArray(value, message) {
  if (!Array.isArray(value)) throw new Error(message);
}

function assertNumberLike(value, message) {
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function requireKeys(value, keys, checkName) {
  assertObject(value, `${checkName} missing object`);
  for (const key of keys) {
    if (!Object.prototype.hasOwnProperty.call(value, key)) {
      throw new Error(`${checkName} missing ${key}`);
    }
  }
}

async function runJsonCheck({ name, path, expectedStatus = 200, ownerOnly = false, assert }) {
  const { response, text } = await request(path);
  if (ownerOnly && !REQUIRE_OWNER && [401, 403].includes(response.status)) {
    console.log(`[skip] ${name} HTTP ${response.status}: owner-only check disabled`);
    return null;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

async function runTextCheck({ name, path, expectedStatus = 200, accept, contentType, auth = true, includes = [], assert }) {
  const { response, text } = await request(path, { accept, auth });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  if (contentType) assertContentType(response, contentType, name);
  for (const fragment of includes) {
    if (!text.includes(fragment)) throw new Error(`${name} response missing ${JSON.stringify(fragment)}: ${compact(text)}`);
  }
  if (assert) assert({ response, text });
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return text;
}

if (!SUPER_TOKEN) {
  console.error("[smoke:super-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
let firstChurchId = "";
console.log(`[smoke:super-read] base_url=${BASE_URL}`);

const checks = [
  {
    name: "super me",
    path: "/api/super/me",
    assert(json) {
      if (normalize(json?.profile?.role).toLowerCase() !== "super") throw new Error("super me profile.role was not super");
      if (REQUIRE_OWNER && normalize(json?.profile?.superRole).toUpperCase() !== "OWNER") {
        throw new Error(`super me profile.superRole was ${json?.profile?.superRole || "(missing)"}, expected OWNER`);
      }
      if (!json?.profile?.email) throw new Error("super me missing profile.email");
    },
  },
  {
    name: "super ping",
    path: "/api/super/ping",
    assert(json) {
      if (json.ok !== true) throw new Error("super ping ok was not true");
    },
  },
  {
    name: "super dashboard summary",
    path: "/api/super/dashboard/summary",
    ownerOnly: true,
    assert(json) {
      assertObject(json.summary, "super dashboard missing summary object");
      for (const key of [
        "totalProcessed",
        "totalFeesCollected",
        "totalPayfastFees",
        "totalSuperadminCut",
        "netPlatformRevenue",
        "totalTransactions",
        "totalChurches",
      ]) {
        if (!Object.prototype.hasOwnProperty.call(json.summary, key)) throw new Error(`super dashboard summary missing ${key}`);
        assertNumberLike(json.summary[key], `super dashboard summary ${key} was not numeric`);
      }
      assertArray(json.recentTransactions, "super dashboard missing recentTransactions array");
      assertArray(json.churches, "super dashboard missing churches array");
    },
  },
  {
    name: "super churches",
    path: "/api/super/churches?limit=5",
    assert(json) {
      assertArray(json.churches, "super churches missing churches array");
      assertObject(json.meta, "super churches missing meta object");
      assertNumberLike(json.meta.returned, "super churches meta.returned was not numeric");
      firstChurchId = normalize(json.churches?.[0]?.id);
    },
  },
  {
    name: "super onboarding requests",
    path: "/api/super/church-onboarding?limit=5",
    assert(json) {
      assertArray(json.requests, "super onboarding missing requests array");
      assertObject(json.meta, "super onboarding missing meta object");
      assertNumberLike(json.meta.returned, "super onboarding meta.returned was not numeric");
    },
  },
  {
    name: "super demo bookings",
    path: "/api/super/bookings/demo?limit=5",
    assert(json) {
      assertArray(json.bookings, "super demo bookings missing bookings array");
      assertObject(json.meta, "super demo bookings missing meta object");
    },
  },
  {
    name: "super jobs",
    path: "/api/super/jobs?limit=5",
    assert(json) {
      assertArray(json.jobs, "super jobs missing jobs array");
      assertObject(json.meta, "super jobs missing meta object");
    },
  },
  {
    name: "super payouts",
    path: "/api/super/payouts?limit=5",
    assert(json) {
      assertArray(json.payouts, "super payouts missing payouts array");
      assertObject(json.summary, "super payouts missing summary object");
      assertObject(json.meta, "super payouts missing meta object");
    },
  },
  {
    name: "super payout anomalies",
    path: "/api/super/payouts/anomalies",
    assert(json) {
      assertArray(json.overdue, "super payout anomalies missing overdue array");
      assertArray(json.failed, "super payout anomalies missing failed array");
      assertArray(json.drift, "super payout anomalies missing drift array");
    },
  },
  {
    name: "super transactions",
    path: "/api/super/transactions?status=ALL&limit=5",
    assert(json) {
      assertArray(json.transactions, "super transactions missing transactions array");
      assertObject(json.meta, "super transactions missing meta object");
      if (json.transactions.length) {
        requireKeys(
          json.transactions[0],
          ["platformFeeAmount", "amountGross", "superadminCutAmount", "churchName"],
          "super transaction row"
        );
      }
    },
  },
  {
    name: "super funds",
    path: "/api/super/funds?limit=5",
    assert(json) {
      assertArray(json.funds, "super funds missing funds array");
      assertObject(json.meta, "super funds missing meta object");
    },
  },
  {
    name: "super projects",
    path: "/api/super/projects?limit=5",
    assert(json) {
      assertArray(json.projects, "super projects missing projects array");
      assertObject(json.meta, "super projects missing meta object");
    },
  },
  {
    name: "super members",
    path: "/api/super/members?limit=5",
    assert(json) {
      assertArray(json.members, "super members missing members array");
      assertObject(json.meta, "super members missing meta object");
    },
  },
  {
    name: "super settings",
    path: "/api/super/settings",
    ownerOnly: true,
    assert(json) {
      assertObject(json.settings, "super settings missing settings object");
      assertObject(json.settings.rateLimits, "super settings missing rateLimits object");
      assertObject(json.settings.webhooks, "super settings missing webhooks object");
      assertArray(json.settings.platformTiers, "super settings missing platformTiers array");
    },
  },
  {
    name: "super legal documents",
    path: "/api/super/legal-documents",
    ownerOnly: true,
    assert(json) {
      assertArray(json.documents, "super legal documents missing documents array");
      assertObject(json.meta, "super legal documents missing meta object");
    },
  },
  {
    name: "super audit logs",
    path: "/api/super/audit-logs?limit=5",
    assert(json) {
      assertArray(json.logs, "super audit logs missing logs array");
      assertObject(json.meta, "super audit logs missing meta object");
    },
  },
];

for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (firstChurchId) {
  try {
    await runJsonCheck({
      name: "super church detail",
      path: `/api/super/churches/${encodeURIComponent(firstChurchId)}`,
      assert(json) {
        assertObject(json.church, "super church detail missing church object");
        assertArray(json.funds, "super church detail missing funds array");
        assertArray(json.admins, "super church detail missing admins array");
        assertArray(json.transactions, "super church detail missing transactions array");
        assertArray(json.bankAccounts, "super church detail missing bankAccounts array");
        assertObject(json.paystackStatus, "super church detail missing paystackStatus object");
      },
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] super church detail: ${err?.message || err}`);
  }
} else {
  console.log("[skip] super church detail: no church returned by /api/super/churches");
}

try {
  await runTextCheck({
    name: "super transactions export",
    path: "/api/super/transactions/export?status=ALL&limit=5",
    accept: "text/csv",
    contentType: "text/csv",
    includes: ["id,reference,donationAmount,feeAmount,providerFeeAmount,churchNetAmount,totalCharged,superadminCutAmount"],
  });
} catch (err) {
  failed = true;
  console.error(`[fail] super transactions export: ${err?.message || err}`);
}

try {
  await runTextCheck({
    name: "super shell",
    path: "/super/overview",
    accept: "text/html",
    contentType: "text/html",
    auth: false,
    includes: ["Churpay", "/super"],
    assert({ response }) {
      const cacheControl = response.headers.get("cache-control") || "";
      if (!cacheControl.toLowerCase().includes("no-store")) {
        throw new Error(`super shell cache-control was ${cacheControl || "(missing)"}, expected no-store`);
      }
    },
  });
} catch (err) {
  failed = true;
  console.error(`[fail] super shell: ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:super-read] FAILED");
  process.exit(1);
}

console.log("[smoke:super-read] COMPLETE");
