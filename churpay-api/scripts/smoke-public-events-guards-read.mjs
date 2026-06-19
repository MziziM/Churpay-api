#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_EVENTS_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_EVENTS_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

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

async function requestText(path, { method = "GET", accept = "application/json", body } = {}) {
  const headers = { accept };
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

function assertArray(value, message) {
  if (!Array.isArray(value)) throw new Error(message);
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
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { method, body: resolvedBody });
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

let failed = false;
console.log(`[smoke:public-events-guards-read] base_url=${BASE_URL}`);

const checks = [
  {
    name: "public events list low limit clamps",
    path: "/api/public/church-life/events?limit=0",
    assert(json) {
      if (json.ok !== true) throw new Error("public events low limit ok was not true");
      assertArray(json.events, "public events low limit missing events array");
    },
  },
  {
    name: "public events list high limit clamps",
    path: "/api/public/church-life/events?limit=999",
    assert(json) {
      if (json.ok !== true) throw new Error("public events high limit ok was not true");
      assertArray(json.events, "public events high limit missing events array");
      if (json.events.length > 100) throw new Error(`public events high limit returned ${json.events.length}`);
    },
  },
  {
    name: "public event detail invalid id",
    path: "/api/public/church-life/events/not-a-uuid",
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event detail invalid id"),
  },
  {
    name: "public event detail unknown id",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "public event detail unknown id"),
  },
  {
    name: "public event ticket missing token",
    path: "/api/public/church-life/events/ticket",
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event ticket missing token"),
  },
  {
    name: "public event ticket unknown token",
    path: "/api/public/church-life/events/ticket?ticket=abc.def",
    expectedStatus: 404,
    assert: (json) => assertError(json, "public event ticket unknown token"),
  },
  {
    name: "public event register invalid id",
    path: "/api/public/church-life/events/not-a-uuid/register",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event register invalid id"),
  },
  {
    name: "public event register missing contact",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}/register`,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event register missing contact"),
  },
  {
    name: "public event register unknown event",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}/register`,
    method: "POST",
    body: { fullName: "Smoke Guest", email: "smoke-event@example.com" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "public event register unknown event"),
  },
  {
    name: "public event checkout invalid id",
    path: "/api/public/church-life/events/not-a-uuid/ticket-checkout",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event checkout invalid id"),
  },
  {
    name: "public event checkout missing full name",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}/ticket-checkout`,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event checkout missing full name"),
  },
  {
    name: "public event checkout missing contact",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}/ticket-checkout`,
    method: "POST",
    body: { fullName: "Smoke Guest" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "public event checkout missing contact"),
  },
  {
    name: "public event checkout unknown event",
    path: `/api/public/church-life/events/${UNKNOWN_UUID}/ticket-checkout`,
    method: "POST",
    body: { fullName: "Smoke Guest", email: "smoke-event@example.com" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "public event checkout unknown event"),
  },
  {
    name: "public stream context invalid service id",
    path: "/api/public/church-life/services/not-a-uuid/stream-checkin-context",
    expectedStatus: 400,
    assert: (json) => assertError(json, "public stream context invalid service id"),
  },
  {
    name: "public stream context unknown service",
    path: `/api/public/church-life/services/${UNKNOWN_UUID}/stream-checkin-context`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "public stream context unknown service"),
  },
  {
    name: "public stream checkin invalid service id",
    path: "/api/public/church-life/services/not-a-uuid/stream-checkins",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "public stream checkin invalid service id"),
  },
  {
    name: "public stream checkin unknown service",
    path: `/api/public/church-life/services/${UNKNOWN_UUID}/stream-checkins`,
    method: "POST",
    body: {},
    expectedStatus: 404,
    assert: (json) => assertError(json, "public stream checkin unknown service"),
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
  console.error("[smoke:public-events-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-events-guards-read] OK (${checks.length} checks)`);
