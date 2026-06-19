#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(
  process.env.BASE_URL || process.env.SUPER_ONBOARDING_DOCUMENT_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com"
);
const TIMEOUT_MS = parseInteger(process.env.SUPER_ONBOARDING_DOCUMENT_GUARDS_SMOKE_TIMEOUT_MS, 15000, {
  min: 1000,
  max: 60000,
});
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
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

function assertError(json, label) {
  assertString(json.error, `${label} missing error`);
}

async function runJsonCheck({ name, path, token = "", method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(path, { token, method, body: resolvedBody });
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

if (!SUPER_TOKEN) {
  console.error("[smoke:super-onboarding-document-guards-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:super-onboarding-document-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:super-onboarding-document-guards-read] base_url=${BASE_URL}`);

try {
  await runJsonCheck({
    name: "super auth/me",
    path: "/api/super/me",
    token: SUPER_TOKEN,
    assert(json) {
      assertObject(json.profile || json.super || json, "super auth/me missing object");
    },
  });

  const checks = [
    {
      name: "document replace requires super auth",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "JVBERi0xLjQK" } },
      expectedStatus: 401,
    },
    {
      name: "member blocked from document replace",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      token: MEMBER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "JVBERi0xLjQK" } },
      expectedStatus: 403,
    },
    {
      name: "document replace malformed request id",
      path: "/api/super/church-onboarding/not-a-uuid/documents/cipc",
      token: SUPER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "JVBERi0xLjQK" } },
      expectedStatus: 400,
    },
    {
      name: "document replace invalid type",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/nope`,
      token: SUPER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "JVBERi0xLjQK" } },
      expectedStatus: 400,
    },
    {
      name: "document replace missing payload",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      token: SUPER_TOKEN,
      method: "PUT",
      body: {},
      expectedStatus: 400,
    },
    {
      name: "document replace unsupported mime",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      token: SUPER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.txt", mime: "text/plain", base64: "aGVsbG8=" } },
      expectedStatus: 400,
    },
    {
      name: "document replace invalid base64",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      token: SUPER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "not-base64###" } },
      expectedStatus: 400,
    },
    {
      name: "document replace unknown request",
      path: `/api/super/church-onboarding/${UNKNOWN_UUID}/documents/cipc`,
      token: SUPER_TOKEN,
      method: "PUT",
      body: { document: { filename: "cipc.pdf", mime: "application/pdf", base64: "JVBERi0xLjQK" } },
      expectedStatus: 404,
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
  console.error("[smoke:super-onboarding-document-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:super-onboarding-document-guards-read] OK");
