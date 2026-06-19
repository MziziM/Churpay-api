#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.AUTH_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.AUTH_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.AUTH_SMOKE_REQUIRE_MEMBER_TOKEN, true);

const ADMIN_TOKEN = readToken({
  envName: "ADMIN_TOKEN",
  fileEnvName: "ADMIN_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-admin-token", "/root/.admin_token"],
});
const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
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
    .slice(0, 260);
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

async function readJson(response, checkName) {
  const text = await response.text();
  try {
    return { text, json: JSON.parse(text) };
  } catch {
    throw new Error(`${checkName} did not return valid JSON: ${compact(text)}`);
  }
}

async function runCheck(check) {
  const response = await fetchWithTimeout(buildUrl(check.path), {
    headers: {
      accept: "application/json",
      authorization: `Bearer ${check.token}`,
    },
  });
  const body = await readJson(response, check.name);
  if (response.status !== check.expectedStatus) {
    throw new Error(`${check.name} returned HTTP ${response.status}, expected ${check.expectedStatus}: ${compact(body.text)}`);
  }
  if (check.assert) check.assert(body.json);
  console.log(`[pass] ${check.name} HTTP ${response.status}`);
}

function assertObject(value, message) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(message);
}

function assertArray(value, message) {
  if (!Array.isArray(value)) throw new Error(message);
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:auth-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:auth-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const adminChecks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
    assert(json) {
      const role = normalize(json?.profile?.role).toLowerCase();
      if (!["admin", "super"].includes(role)) throw new Error(`admin auth/me returned role ${role || "(missing)"}`);
      if (!json?.profile?.churchId) throw new Error("admin auth/me missing profile.churchId");
    },
  },
  {
    name: "admin church profile",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
    assert(json) {
      if (!json?.church?.joinCode) throw new Error("admin church profile missing church.joinCode");
    },
  },
  {
    name: "admin transactions",
    path: "/api/churches/me/transactions?limit=3",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
    assert(json) {
      assertArray(json.transactions, "admin transactions was not an array");
    },
  },
  {
    name: "admin growth subscription",
    path: "/api/admin/church-operations/subscription",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
    assert(json) {
      if (json.hasAccess !== true) throw new Error("admin growth subscription hasAccess was not true");
      assertObject(json.subscription, "admin growth subscription missing subscription object");
    },
  },
  {
    name: "admin church-life services",
    path: "/api/admin/church-life/services?limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin church-life followups",
    path: "/api/admin/church-life/followups?limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin live check-ins",
    path: "/api/admin/church-life/check-ins/live?limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin member profiles",
    path: "/api/admin/church-life/member-profiles?limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin ministries",
    path: "/api/admin/church-life/ministries?includeInactive=1&limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin groups",
    path: "/api/admin/church-life/groups?includeInactive=1&limit=5",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin broadcast templates",
    path: "/api/admin/church-life/broadcast-templates?includeInactive=0&limit=20",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin broadcast audiences",
    path: "/api/admin/church-life/broadcast-audiences?includeInactive=0&limit=20",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin broadcast segments",
    path: "/api/admin/church-life/broadcast-segments",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
  {
    name: "admin whatsapp settings",
    path: "/api/admin/church-life/whatsapp/settings",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
    assert(json) {
      assertObject(json.settings, "admin whatsapp settings missing settings object");
    },
  },
  {
    name: "admin whatsapp templates",
    path: "/api/admin/church-life/whatsapp/templates",
    token: ADMIN_TOKEN,
    expectedStatus: 200,
  },
];

const memberChecks = MEMBER_TOKEN
  ? [
      {
        name: "member auth/me",
        path: "/api/auth/me",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
        assert(json) {
          if (!json?.profile?.id) throw new Error("member auth/me missing profile.id");
          if (!json?.profile?.churchId) throw new Error("member auth/me missing profile.churchId");
        },
      },
      {
        name: "member church-life status",
        path: "/api/church-life/status",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
        assert(json) {
          if (json.active !== true) throw new Error("member church-life status active was not true");
        },
      },
      {
        name: "member services",
        path: "/api/church-life/services?limit=5",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
        assert(json) {
          assertArray(json.services, "member services was not an array");
        },
      },
      {
        name: "member events",
        path: "/api/church-life/events?limit=5",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
      {
        name: "member groups",
        path: "/api/church-life/groups?limit=20",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
        assert(json) {
          assertArray(json.groups, "member groups was not an array");
        },
      },
      {
        name: "member volunteer terms",
        path: "/api/church-life/volunteer-terms?limit=20",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
      {
        name: "member volunteer schedules",
        path: "/api/church-life/volunteer-schedules?limit=20",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
      {
        name: "member prayer requests",
        path: "/api/church-life/prayer-requests?limit=5",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
      {
        name: "member household children",
        path: "/api/church-life/household/children",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
      {
        name: "member family relationships",
        path: "/api/church-life/family/relationships",
        token: MEMBER_TOKEN,
        expectedStatus: 200,
      },
    ]
  : [];

let failed = false;
console.log(`[smoke:auth-read] base_url=${BASE_URL}`);
for (const check of [...adminChecks, ...memberChecks]) {
  try {
    await runCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:auth-read] FAILED");
  process.exit(1);
}

console.log("[smoke:auth-read] COMPLETE");
