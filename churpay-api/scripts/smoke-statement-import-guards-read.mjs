#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.STATEMENT_IMPORT_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.STATEMENT_IMPORT_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_ADVANCED = parseBool(process.env.STATEMENT_IMPORT_GUARDS_SMOKE_REQUIRE_ADVANCED, false);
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
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(path, { token, method, body: resolvedBody });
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
  console.error("[smoke:statement-import-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:statement-import-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:statement-import-guards-read] base_url=${BASE_URL}`);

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
      name: "statement parse requires auth",
      path: "/api/admin/statement-imports/parse-file",
      method: "POST",
      body: { fileName: "statement.pdf", mimeType: "application/pdf", fileBase64: "" },
      expectedStatus: 401,
    },
    {
      name: "member blocked from statement parse",
      path: "/api/admin/statement-imports/parse-file",
      token: MEMBER_TOKEN,
      method: "POST",
      body: { fileName: "statement.pdf", mimeType: "application/pdf", fileBase64: "" },
      expectedStatus: 403,
    },
    {
      name: "statement parse rejects non-pdf",
      path: "/api/admin/statement-imports/parse-file",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "statement.csv", mimeType: "text/csv", fileBase64: "YSxiCg==" },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement parse rejects empty pdf",
      path: "/api/admin/statement-imports/parse-file",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "statement.pdf", mimeType: "application/pdf", fileBase64: "" },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement parse rejects invalid base64 pdf",
      path: "/api/admin/statement-imports/parse-file",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "statement.pdf", mimeType: "application/pdf", fileBase64: "not-base64###" },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement import requires auth",
      path: "/api/admin/statement-imports",
      method: "POST",
      body: { fundId: UNKNOWN_UUID, rows: [] },
      expectedStatus: 401,
    },
    {
      name: "member blocked from statement import",
      path: "/api/admin/statement-imports",
      token: MEMBER_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, rows: [] },
      expectedStatus: 403,
    },
    {
      name: "statement import rejects invalid fund id",
      path: "/api/admin/statement-imports",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: "not-a-uuid", rows: [] },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement import rejects invalid donation mode",
      path: "/api/admin/statement-imports",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, donationMode: "NAMED", rows: [] },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement import rejects empty rows",
      path: "/api/admin/statement-imports",
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fundId: UNKNOWN_UUID, donationMode: "UNATTRIBUTED", rows: [] },
      expectedStatus: 400,
      optionalAdvanced: true,
    },
    {
      name: "statement import unknown fund before row processing",
      path: "/api/admin/statement-imports",
      token: ADMIN_TOKEN,
      method: "POST",
      body: {
        fundId: UNKNOWN_UUID,
        donationMode: "UNATTRIBUTED",
        rows: [{ date: "2026-06-01", incomeAmount: 10, reviewStatus: "NOT_READY", importType: "GIVING_INCOME" }],
      },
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
  console.error("[smoke:statement-import-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:statement-import-guards-read] OK");
