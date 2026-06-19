#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.SUPER_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.SUPER_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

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

async function requestText(path, { token, method = "GET", accept = "application/json", body } = {}) {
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

async function runJsonCheck({ name, path, token = SUPER_TOKEN, method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];

  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

function assertError(json, label) {
  assertString(json.error, `${label} missing error`);
}

if (!SUPER_TOKEN) {
  console.error("[smoke:super-guards-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:super-guards-read] base_url=${BASE_URL}`);

const checks = [
  {
    name: "super me owner",
    path: "/api/super/me",
    assert(json) {
      assertObject(json.profile, "super me missing profile object");
      if (normalize(json.profile.role).toLowerCase() !== "super") throw new Error("super me profile.role was not super");
      if (normalize(json.profile.superRole).toUpperCase() !== "OWNER") {
        throw new Error(`super me profile.superRole was ${json.profile.superRole || "(missing)"}, expected OWNER`);
      }
      assertString(json.profile.email, "super me missing profile.email");
    },
  },
  {
    name: "create church missing name",
    path: "/api/super/churches",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "create church missing name"),
  },
  {
    name: "update church no updates",
    path: `/api/super/churches/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "update church no updates"),
  },
  {
    name: "delete church invalid id",
    path: "/api/super/churches/not-a-uuid",
    method: "DELETE",
    expectedStatus: 400,
    assert: (json) => assertError(json, "delete church invalid id"),
  },
  {
    name: "delete church unknown id",
    path: `/api/super/churches/${UNKNOWN_UUID}`,
    method: "DELETE",
    expectedStatus: 404,
    assert: (json) => assertError(json, "delete church unknown id"),
  },
  {
    name: "jobs invalid church filter",
    path: "/api/super/jobs?churchId=not-a-uuid",
    expectedStatus: 400,
    assert: (json) => assertError(json, "jobs invalid church filter"),
  },
  {
    name: "jobs invalid scope",
    path: "/api/super/jobs?scope=bad",
    expectedStatus: 400,
    assert: (json) => assertError(json, "jobs invalid scope"),
  },
  {
    name: "create job missing title",
    path: "/api/super/jobs",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "create job missing title"),
  },
  {
    name: "create job missing description",
    path: "/api/super/jobs",
    method: "POST",
    body: { title: "Smoke guard only" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "create job missing description"),
  },
  {
    name: "create job invalid church id",
    path: "/api/super/jobs",
    method: "POST",
    body: {
      title: "Smoke guard only",
      description: "Validation guard check only",
      churchId: "not-a-uuid",
      applicationEmail: "smoke@example.com",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "create job invalid church id"),
  },
  {
    name: "create job invalid application url",
    path: "/api/super/jobs",
    method: "POST",
    body: {
      title: "Smoke guard only",
      description: "Validation guard check only",
      applicationUrl: "not-a-url",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "create job invalid application url"),
  },
  {
    name: "update job invalid id",
    path: "/api/super/jobs/not-a-uuid",
    method: "PATCH",
    body: { status: "DRAFT" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update job invalid id"),
  },
  {
    name: "update job unknown id",
    path: `/api/super/jobs/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { status: "DRAFT" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "update job unknown id"),
  },
  {
    name: "delete job invalid id",
    path: "/api/super/jobs/not-a-uuid",
    method: "DELETE",
    expectedStatus: 400,
    assert: (json) => assertError(json, "delete job invalid id"),
  },
  {
    name: "delete job unknown id",
    path: `/api/super/jobs/${UNKNOWN_UUID}`,
    method: "DELETE",
    expectedStatus: 404,
    assert: (json) => assertError(json, "delete job unknown id"),
  },
  {
    name: "update project invalid action",
    path: `/api/super/projects/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "update project invalid action"),
  },
  {
    name: "reject project missing comment",
    path: `/api/super/projects/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { action: "REJECT" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "reject project missing comment"),
  },
  {
    name: "approve project unknown id",
    path: `/api/super/projects/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { action: "APPROVE" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "approve project unknown id"),
  },
  {
    name: "update fund unknown id",
    path: `/api/super/funds/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { name: "Smoke guard only" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "update fund unknown id"),
  },
  {
    name: "qr missing ids",
    path: "/api/super/qr",
    expectedStatus: 400,
    assert: (json) => assertError(json, "qr missing ids"),
  },
  {
    name: "qr unknown church",
    path: `/api/super/qr?churchId=${UNKNOWN_UUID}&fundId=${UNKNOWN_UUID}`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "qr unknown church"),
  },
  {
    name: "update booking invalid id",
    path: "/api/super/bookings/demo/not-a-uuid",
    method: "PATCH",
    body: { status: "CONFIRMED" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update booking invalid id"),
  },
  {
    name: "update booking invalid status",
    path: `/api/super/bookings/demo/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { status: "bad" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update booking invalid status"),
  },
  {
    name: "member dob invalid id",
    path: "/api/super/members/not-a-uuid/date-of-birth",
    method: "PATCH",
    body: { dateOfBirth: "2000-01-01" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "member dob invalid id"),
  },
  {
    name: "member dob missing date",
    path: `/api/super/members/${UNKNOWN_UUID}/date-of-birth`,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "member dob missing date"),
  },
  {
    name: "member dob invalid date",
    path: `/api/super/members/${UNKNOWN_UUID}/date-of-birth`,
    method: "PATCH",
    body: { dateOfBirth: "not-a-date" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "member dob invalid date"),
  },
  {
    name: "update member invalid id",
    path: "/api/super/members/not-a-uuid",
    method: "PATCH",
    body: { fullName: "Smoke Guard" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update member invalid id"),
  },
  {
    name: "update member unknown id",
    path: `/api/super/members/${UNKNOWN_UUID}`,
    method: "PATCH",
    body: { fullName: "Smoke Guard" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "update member unknown id"),
  },
  {
    name: "delete member invalid id",
    path: "/api/super/members/not-a-uuid",
    method: "DELETE",
    expectedStatus: 400,
    assert: (json) => assertError(json, "delete member invalid id"),
  },
  {
    name: "delete member unknown id",
    path: `/api/super/members/${UNKNOWN_UUID}`,
    method: "DELETE",
    expectedStatus: 404,
    assert: (json) => assertError(json, "delete member unknown id"),
  },
  {
    name: "member role invalid id",
    path: "/api/super/members/not-a-uuid/role",
    method: "PATCH",
    body: { role: "member" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "member role invalid id"),
  },
  {
    name: "member role invalid role",
    path: `/api/super/members/${UNKNOWN_UUID}/role`,
    method: "PATCH",
    body: { role: "bishop" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "member role invalid role"),
  },
  {
    name: "member role unknown id",
    path: `/api/super/members/${UNKNOWN_UUID}/role`,
    method: "PATCH",
    body: { role: "member" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "member role unknown id"),
  },
  {
    name: "member password reset invalid id",
    path: "/api/super/members/not-a-uuid/password-reset",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "member password reset invalid id"),
  },
  {
    name: "member password reset unknown id",
    path: `/api/super/members/${UNKNOWN_UUID}/password-reset`,
    method: "POST",
    body: {},
    expectedStatus: 404,
    assert: (json) => assertError(json, "member password reset unknown id"),
  },
  {
    name: "legal document invalid key",
    path: "/api/super/legal-documents/bad$key",
    expectedStatus: 400,
    assert: (json) => assertError(json, "legal document invalid key"),
  },
  {
    name: "update legal document missing title",
    path: "/api/super/legal-documents/smoke-guard-only",
    method: "PATCH",
    body: { body: "Smoke guard only" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update legal document missing title"),
  },
  {
    name: "update legal document missing body",
    path: "/api/super/legal-documents/smoke-guard-only",
    method: "PATCH",
    body: { title: "Smoke Guard Only" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "update legal document missing body"),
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

if (failed) {
  console.error("[smoke:super-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:super-guards-read] OK (${checks.length} checks)`);
