#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PROFILE_CHURCH_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PROFILE_CHURCH_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_JOIN_CODE = normalize(process.env.PROFILE_CHURCH_SMOKE_UNKNOWN_JOIN_CODE || "SMOKE-NO-SUCH-CHURCH");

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

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, {
    token,
    method,
    body: resolvedBody,
  });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:profile-church-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:profile-church-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const checks = [
  {
    name: "unauthenticated auth/me rejected",
    path: "/api/auth/me",
    expectedStatus: 401,
    assert(json) {
      assertString(json.error, "unauthenticated auth/me rejection missing error");
    },
  },
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super"].includes(role)) throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      assertString(json.profile.id, "admin auth/me missing profile.id");
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "member auth/me",
    path: "/api/auth/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.profile, "member auth/me missing profile object");
      assertString(json.profile.id, "member auth/me missing profile.id");
      assertString(json.profile.churchId, "member auth/me missing profile.churchId");
    },
  },
  {
    name: "admin profile/me alias",
    path: "/api/auth/profile/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin profile/me missing profile object");
      assertString(json.profile.churchId, "admin profile/me missing profile.churchId");
    },
  },
  {
    name: "member profile/me alias",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.profile, "member profile/me missing profile object");
      assertString(json.profile.churchId, "member profile/me missing profile.churchId");
    },
  },
  {
    name: "admin church/me",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.church, "admin church/me missing church object");
      assertString(json.church.id, "admin church/me missing church.id");
      assertString(json.church.name, "admin church/me missing church.name");
      assertString(json.church.joinCode, "admin church/me missing church.joinCode");
    },
  },
  {
    name: "member church/me",
    path: "/api/auth/church/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.church, "member church/me missing church object");
      assertString(json.church.id, "member church/me missing church.id");
      assertString(json.church.name, "member church/me missing church.name");
      assertString(json.church.joinCode, "member church/me missing church.joinCode");
    },
  },
  {
    name: "profile update rejects empty payload",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile empty update missing error");
    },
  },
  {
    name: "profile update rejects invalid date of birth",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { dateOfBirth: "not-a-date" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile invalid date guard missing error");
    },
  },
  {
    name: "profile update rejects invalid contact consent",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { consentContact: "maybe" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile contact consent guard missing error");
    },
  },
  {
    name: "profile update rejects invalid data consent",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { consentData: "maybe" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile data consent guard missing error");
    },
  },
  {
    name: "profile update rejects invalid photo",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { profilePhotoDataUrl: "data:text/plain;base64,SGVsbG8=" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile photo guard missing error");
    },
  },
  {
    name: "profile update rejects empty email",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { email: "" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile email guard missing error");
    },
  },
  {
    name: "profile update rejects short password",
    path: "/api/auth/profile/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: { password: "12345" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile short password guard missing error");
    },
  },
  {
    name: "profile church switch rejects missing join code",
    path: "/api/auth/profile/church",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "profile church missing join code guard missing error");
    },
  },
  {
    name: "profile church switch rejects unknown join code",
    path: "/api/auth/profile/church",
    token: MEMBER_TOKEN,
    method: "POST",
    body: { joinCode: UNKNOWN_JOIN_CODE },
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "profile church unknown join code guard missing error");
    },
  },
  {
    name: "public church join rejects missing join code",
    path: "/api/auth/churches/join",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "public church join missing join code guard missing error");
    },
  },
  {
    name: "public church join rejects unknown join code",
    path: "/api/auth/churches/join",
    method: "POST",
    body: { joinCode: UNKNOWN_JOIN_CODE },
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "public church join unknown join code guard missing error");
    },
  },
  {
    name: "member blocked from church create",
    path: "/api/auth/church/me",
    token: MEMBER_TOKEN,
    method: "POST",
    body: { name: "Smoke Church", logoUrl: "https://example.com/logo.png" },
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member church create denial missing error");
    },
  },
  {
    name: "admin linked church create rejected",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { name: "Smoke Church", logoUrl: "https://example.com/logo.png" },
    expectedStatus: 409,
    assert(json) {
      assertString(json.error, "admin linked church create guard missing error");
    },
  },
  {
    name: "member blocked from church update",
    path: "/api/auth/church/me",
    token: MEMBER_TOKEN,
    method: "PATCH",
    body: {},
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member church update denial missing error");
    },
  },
  {
    name: "church update rejects empty payload",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "church update empty payload guard missing error");
    },
  },
  {
    name: "church update rejects empty name",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { name: "" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "church update empty name guard missing error");
    },
  },
  {
    name: "church update rejects empty join code",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { joinCode: "" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "church update empty join code guard missing error");
    },
  },
  {
    name: "church update rejects empty logo",
    path: "/api/auth/church/me",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { logoUrl: "" },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "church update empty logo guard missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:profile-church-guards-read] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:profile-church-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:profile-church-guards-read] COMPLETE");
