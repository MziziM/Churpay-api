#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.MEMBER_IMPORT_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.MEMBER_IMPORT_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_GROWTH = parseBool(process.env.MEMBER_IMPORT_GUARDS_SMOKE_REQUIRE_GROWTH, false);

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

function isOptionalGrowthUnavailable(response) {
  if (REQUIRE_GROWTH) return false;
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
  optionalGrowth = false,
  assert,
}) {
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(path, { token, method, body: resolvedBody });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];

  if (optionalGrowth && !expectedStatuses.includes(response.status) && isOptionalGrowthUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "church growth/member import unavailable")}`);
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
  console.error("[smoke:member-import-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:member-import-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:member-import-guards-read] base_url=${BASE_URL}`);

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
      name: "member import preview requires auth",
      path: "/api/admin/church-life/member-profiles/import/preview",
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "" },
      expectedStatus: 401,
    },
    {
      name: "member blocked from import preview",
      path: "/api/admin/church-life/member-profiles/import/preview",
      token: MEMBER_TOKEN,
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "" },
      expectedStatus: 403,
    },
    {
      name: "member import preview rejects missing file",
      path: "/api/admin/church-life/member-profiles/import/preview",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "" },
      expectedStatus: 400,
      optionalGrowth: true,
    },
    {
      name: "member import preview rejects invalid base64 csv",
      path: "/api/admin/church-life/member-profiles/import/preview",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "not-base64###" },
      expectedStatus: 400,
      optionalGrowth: true,
    },
    {
      name: "member import preview rejects unsupported file",
      path: "/api/admin/church-life/member-profiles/import/preview",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "members.txt", mimeType: "text/plain", fileBase64: "aGVsbG8=" },
      expectedStatus: 400,
      optionalGrowth: true,
    },
    {
      name: "member import execute requires auth",
      path: "/api/admin/church-life/member-profiles/import/execute",
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "" },
      expectedStatus: 401,
    },
    {
      name: "member blocked from import execute",
      path: "/api/admin/church-life/member-profiles/import/execute",
      token: MEMBER_TOKEN,
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "" },
      expectedStatus: 403,
    },
    {
      name: "member import execute rejects invalid base64 csv",
      path: "/api/admin/church-life/member-profiles/import/execute",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "members.csv", mimeType: "text/csv", fileBase64: "not-base64###" },
      expectedStatus: 400,
      optionalGrowth: true,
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
  console.error("[smoke:member-import-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:member-import-guards-read] OK");
