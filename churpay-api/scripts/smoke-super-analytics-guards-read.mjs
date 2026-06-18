#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.SUPER_ANALYTICS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.SUPER_ANALYTICS_SMOKE_TIMEOUT_MS, 20000, { min: 1000, max: 90000 });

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

async function requestJson(path, { token = SUPER_TOKEN, accept = "application/json" } = {}) {
  const headers = { accept };
  if (token) headers.authorization = `Bearer ${token}`;
  const response = await fetchWithTimeout(buildUrl(path), { headers });
  const text = await response.text();
  let json;
  try {
    json = JSON.parse(text);
  } catch {
    throw new Error(`${path} did not return valid JSON: ${compact(text)}`);
  }
  return { response, json, text };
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

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertOptionalString(value, message) {
  if (value !== null && typeof value !== "undefined" && typeof value !== "string") throw new Error(message);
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

function assertGa4Shape(ga4, checkName) {
  assertObject(ga4, `${checkName} missing ga4 object`);
  requireKeys(ga4, ["configured", "propertyId", "measurementId", "summary", "trend", "topPages", "links", "lastRefreshedAt", "error"], `${checkName} ga4`);
  if (typeof ga4.configured !== "boolean") throw new Error(`${checkName} ga4.configured was not boolean`);
  assertOptionalString(ga4.propertyId, `${checkName} ga4.propertyId was not optional string`);
  assertOptionalString(ga4.measurementId, `${checkName} ga4.measurementId was not optional string`);
  assertOptionalString(ga4.error, `${checkName} ga4.error was not optional string`);
  assertString(ga4.lastRefreshedAt, `${checkName} ga4.lastRefreshedAt missing`);
  assertObject(ga4.links, `${checkName} ga4.links missing`);
  assertString(ga4.links.realtimeUrl, `${checkName} ga4.links.realtimeUrl missing`);
  assertString(ga4.links.reportsUrl, `${checkName} ga4.links.reportsUrl missing`);
  for (const key of ["sessions", "activeUsers", "newUsers", "pageViews"]) {
    assertNumberLike(ga4.summary?.[key], `${checkName} ga4.summary.${key} was not numeric`);
  }
  assertArray(ga4.trend, `${checkName} ga4.trend missing`);
  assertArray(ga4.topPages, `${checkName} ga4.topPages missing`);
}

function assertInternalShape(internal, expectedDays, checkName) {
  assertObject(internal, `${checkName} missing internal object`);
  if (Number(internal.days) !== expectedDays) {
    throw new Error(`${checkName} internal days was ${internal.days}, expected ${expectedDays}`);
  }
  assertObject(internal.totals, `${checkName} internal.totals missing`);
  for (const key of ["demoBookings", "contactMessages", "trialStarts", "newMembers"]) {
    assertNumberLike(internal.totals[key], `${checkName} internal.totals.${key} was not numeric`);
  }
  assertArray(internal.daily, `${checkName} internal.daily missing`);
  if (internal.daily.length !== expectedDays) {
    throw new Error(`${checkName} internal.daily length was ${internal.daily.length}, expected ${expectedDays}`);
  }
  for (const row of internal.daily.slice(0, 3)) {
    assertString(row?.date, `${checkName} internal.daily row missing date`);
    for (const key of ["demoBookings", "contactMessages", "trialStarts", "newMembers"]) {
      assertNumberLike(row?.[key], `${checkName} internal.daily.${key} was not numeric`);
    }
  }
}

async function runAnalyticsCheck({ name, path, expectedDays }) {
  const { response, json, text } = await requestJson(path);
  if (response.status !== 200) {
    throw new Error(`${name} returned HTTP ${response.status}, expected 200: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  if (json.ok !== true) throw new Error(`${name} ok was not true`);
  assertObject(json.analytics, `${name} missing analytics object`);
  assertObject(json.meta, `${name} missing meta object`);
  if (Number(json.meta.days) !== expectedDays) {
    throw new Error(`${name} meta.days was ${json.meta.days}, expected ${expectedDays}`);
  }
  assertString(json.meta.generatedAt, `${name} meta.generatedAt missing`);
  assertInternalShape(json.analytics.internal, expectedDays, name);
  assertGa4Shape(json.analytics.ga4, name);
  console.log(`[ok] ${name}: ${response.status}`);
}

async function runUnauthorizedCheck() {
  const { response, json, text } = await requestJson("/api/super/analytics/overview?days=7", { token: "" });
  if (![401, 403].includes(response.status)) {
    throw new Error(`unauthorized analytics overview returned HTTP ${response.status}, expected 401/403: ${compact(text)}`);
  }
  if (!normalize(json?.error)) throw new Error("unauthorized analytics overview missing error");
  console.log(`[ok] unauthorized analytics overview: ${response.status}`);
}

async function main() {
  if (!SUPER_TOKEN) throw new Error("SUPER_TOKEN or SUPER_TOKEN_FILE is required");

  await runUnauthorizedCheck();
  await runAnalyticsCheck({ name: "analytics overview clamps low days", path: "/api/super/analytics/overview?days=0", expectedDays: 7 });
  await runAnalyticsCheck({ name: "analytics overview normal days", path: "/api/super/analytics/overview?days=14", expectedDays: 14 });
  await runAnalyticsCheck({ name: "analytics overview clamps high days", path: "/api/super/analytics/overview?days=999", expectedDays: 90 });

  console.log(JSON.stringify({ ok: true, baseUrl: BASE_URL, checks: 4 }));
}

main().catch((err) => {
  console.error(`[fail] ${err?.message || err}`);
  process.exitCode = 1;
});
