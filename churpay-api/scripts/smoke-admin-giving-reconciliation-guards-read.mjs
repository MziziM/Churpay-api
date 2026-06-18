#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(
  process.env.BASE_URL || process.env.ADMIN_GIVING_RECONCILIATION_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com"
);
const TIMEOUT_MS = parseInteger(process.env.ADMIN_GIVING_RECONCILIATION_GUARDS_SMOKE_TIMEOUT_MS, 15000, {
  min: 1000,
  max: 60000,
});
const REQUIRE_ADVANCED = parseBool(process.env.ADMIN_GIVING_RECONCILIATION_GUARDS_SMOKE_REQUIRE_ADVANCED, false);
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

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
    .slice(0, 420);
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

async function requestText(path, { token = "", method = "GET", accept = "application/json", body } = {}) {
  const headers = { accept };
  if (token) headers.authorization = `Bearer ${token}`;
  if (body !== undefined) headers["content-type"] = "application/json";
  const response = await fetchWithTimeout(buildUrl(path), {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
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

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function isOptionalAdvancedUnavailable(response) {
  if (REQUIRE_ADVANCED) return false;
  return [402, 403, 404, 503].includes(response.status);
}

function assertError(json, label) {
  assertString(json.error, `${label} missing error`);
}

async function runJsonCheck({
  name,
  path,
  token = "",
  method = "GET",
  body,
  expectedStatus = 200,
  optionalAdvanced = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];
  if (optionalAdvanced && !expectedStatuses.includes(response.status) && isOptionalAdvancedUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "advanced finance unavailable")}`);
    return null;
  }

  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:admin-giving-reconciliation-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:admin-giving-reconciliation-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:admin-giving-reconciliation-guards-read] base_url=${BASE_URL}`);

try {
  await runJsonCheck({
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile");
      assertString(json.profile.churchId, "admin auth/me missing churchId");
    },
  });

  const checks = [
    {
      name: "manual donation requires auth",
      path: "/api/admin/manual-donations",
      method: "POST",
      body: {},
      expectedStatus: 401,
    },
    {
      name: "member blocked from manual donation",
      path: "/api/admin/manual-donations",
      token: MEMBER_TOKEN,
      method: "POST",
      body: {},
      expectedStatus: 403,
    },
    {
      name: "manual donation invalid fund id",
      path: "/api/admin/manual-donations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: "not-a-uuid", amount: 25 },
      expectedStatus: 400,
    },
    {
      name: "manual donation invalid amount",
      path: "/api/admin/manual-donations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, amount: 0 },
      expectedStatus: 400,
    },
    {
      name: "manual donation invalid donor mode",
      path: "/api/admin/manual-donations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, amount: 25, donorMode: "PERSON" },
      expectedStatus: 400,
    },
    {
      name: "manual donation named donor requires name",
      path: "/api/admin/manual-donations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, amount: 25, donorMode: "NAMED" },
      expectedStatus: 400,
    },
    {
      name: "manual donation unknown fund",
      path: "/api/admin/manual-donations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, amount: 25, donorMode: "ANONYMOUS" },
      expectedStatus: 404,
    },
    {
      name: "cash deposit list requires auth",
      path: "/api/admin/cash-deposits?limit=1",
      expectedStatus: 401,
      optionalAdvanced: true,
    },
    {
      name: "member blocked from cash deposits",
      path: "/api/admin/cash-deposits?limit=1",
      token: MEMBER_TOKEN,
      expectedStatus: 403,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit create invalid amount",
      path: "/api/admin/cash-deposits",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { amount: 0 },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit create reversed coverage",
      path: "/api/admin/cash-deposits",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { amount: 50, coverageStart: "2026-06-30", coverageEnd: "2026-06-01" },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit detail malformed id",
      path: "/api/admin/cash-deposits/not-a-uuid",
      token: ADMIN_TOKEN,
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit detail unknown id",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}`,
      token: ADMIN_TOKEN,
      expectedStatus: 404,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit allocation malformed deposit id",
      path: "/api/admin/cash-deposits/not-a-uuid/allocations",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { allocationType: "UNRECORDED_CASH", amount: 10, fundId: UNKNOWN_UUID },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit allocation invalid type",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/allocations`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { allocationType: "NOPE", amount: 10, fundId: UNKNOWN_UUID },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit allocation invalid amount",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/allocations`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { allocationType: "UNRECORDED_CASH", amount: 0, fundId: UNKNOWN_UUID },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit allocation invalid fund id",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/allocations`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { allocationType: "UNRECORDED_CASH", amount: 10, fundId: "not-a-uuid" },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit allocation unknown deposit",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/allocations`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { allocationType: "ADJUSTMENT", amount: 10 },
      expectedStatus: 404,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit reconcile malformed id",
      path: "/api/admin/cash-deposits/not-a-uuid/reconcile",
      token: ADMIN_TOKEN,
      method: "POST",
      body: {},
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "cash deposit reconcile unknown id",
      path: `/api/admin/cash-deposits/${UNKNOWN_UUID}/reconcile`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: {},
      expectedStatus: 404,
      optionalAdvanced: true,
    },
  ];

  for (const check of checks) {
    await runJsonCheck({ ...check, assert: (json) => assertError(json, check.name) });
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:admin-giving-reconciliation-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:admin-giving-reconciliation-guards-read] OK");
