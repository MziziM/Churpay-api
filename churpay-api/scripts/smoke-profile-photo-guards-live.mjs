#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PROFILE_PHOTO_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PROFILE_PHOTO_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const INVALID_IMAGE_DATA_URL = "data:image/png;base64,notbase64";

const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
});

let originalPhoto = undefined;
let restoreNeeded = false;
let failed = false;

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

async function requestText(path, { token = MEMBER_TOKEN, method = "GET", accept = "application/json", body } = {}) {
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

async function runJsonCheck({ name, path, method = "GET", body, expectedStatus = 200, assert }) {
  const { response, text } = await requestText(path, { method, body });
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

async function restoreOriginalPhoto() {
  if (!restoreNeeded) return;
  try {
    await runJsonCheck({
      name: "cleanup restore profile photo",
      path: "/api/auth/profile/me",
      method: "PATCH",
      body: { profilePhotoDataUrl: originalPhoto || null },
      expectedStatus: 200,
      assert(json) {
        assertObject(json.profile, "cleanup profile missing profile");
      },
    });
  } catch (err) {
    failed = true;
    console.error(`[cleanup-fail] ${err?.message || err}`);
  }
}

if (!MEMBER_TOKEN) {
  console.error("[smoke:profile-photo-guards-live] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

console.log(`[smoke:profile-photo-guards-live] base_url=${BASE_URL}`);

try {
  const current = await runJsonCheck({
    name: "member profile/me",
    path: "/api/auth/profile/me",
    assert(json) {
      assertObject(json.profile, "profile/me missing profile");
      assertString(json.profile.id, "profile/me missing profile.id");
    },
  });
  originalPhoto = Object.prototype.hasOwnProperty.call(current.profile || {}, "profilePhotoDataUrl")
    ? current.profile.profilePhotoDataUrl || null
    : null;

  const { response, text } = await requestText("/api/auth/profile/me", {
    method: "PATCH",
    body: { profilePhotoDataUrl: INVALID_IMAGE_DATA_URL },
  });
  assertContentType(response, "application/json", "profile rejects invalid image base64");
  const json = parseJson(text, "profile rejects invalid image base64");

  if (response.status === 200) {
    restoreNeeded = true;
    throw new Error("profile photo invalid base64 was accepted, expected HTTP 400");
  }
  if (response.status !== 400) {
    throw new Error(`profile photo invalid base64 returned HTTP ${response.status}, expected 400: ${compact(text)}`);
  }
  assertString(json.error, "profile photo invalid base64 missing error");
  console.log("[pass] profile rejects invalid image base64 HTTP 400");
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  await restoreOriginalPhoto();
}

if (failed) {
  console.error("[smoke:profile-photo-guards-live] FAILED");
  process.exit(1);
}

console.log("[smoke:profile-photo-guards-live] OK");
