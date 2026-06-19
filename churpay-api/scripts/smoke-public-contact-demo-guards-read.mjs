#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_CONTACT_DEMO_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_CONTACT_DEMO_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });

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

function assertNumberLike(value, message) {
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(message);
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
console.log(`[smoke:public-contact-demo-guards-read] base_url=${BASE_URL}`);

const validDemoBase = {
  fullName: "Smoke Demo Guard",
  churchName: "Smoke Guard Church",
  email: "smoke-demo-guard@example.com",
  phone: "0650000004",
  timezone: "Africa/Johannesburg",
  meetingType: "Google Meet",
};

const checks = [
  {
    name: "contact missing payload",
    path: "/api/public/contact",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "contact missing payload"),
  },
  {
    name: "contact invalid email",
    path: "/api/public/contact",
    method: "POST",
    body: {
      fullName: "Smoke Contact",
      email: "not-an-email",
      message: "This should fail before insert.",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "contact invalid email"),
  },
  {
    name: "contact message too long",
    path: "/api/public/contact",
    method: "POST",
    body: {
      fullName: "Smoke Contact",
      email: "smoke-contact@example.com",
      message: "x".repeat(3001),
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "contact message too long"),
  },
  {
    name: "demo availability default",
    path: "/api/public/book-demo/availability",
    assert(json) {
      if (json.ok !== true) throw new Error("demo availability ok was not true");
      assertArray(json.supportedTimeSlots, "demo availability supportedTimeSlots was not an array");
      assertArray(json.unavailableDates, "demo availability unavailableDates was not an array");
      assertArray(json.fullyUnavailableDates, "demo availability fullyUnavailableDates was not an array");
      assertArray(json.unavailableSlots, "demo availability unavailableSlots was not an array");
      assertObject(json.meta, "demo availability missing meta");
      assertNumberLike(json.meta.windowDays, "demo availability meta.windowDays was not numeric");
    },
  },
  {
    name: "demo availability days clamps low",
    path: "/api/public/book-demo/availability?days=1",
    assert(json) {
      assertObject(json.meta, "demo availability low clamp missing meta");
      if (Number(json.meta.windowDays) !== 7) throw new Error(`demo availability low clamp was ${json.meta.windowDays}`);
    },
  },
  {
    name: "demo availability days clamps high",
    path: "/api/public/book-demo/availability?days=500",
    assert(json) {
      assertObject(json.meta, "demo availability high clamp missing meta");
      if (Number(json.meta.windowDays) !== 90) throw new Error(`demo availability high clamp was ${json.meta.windowDays}`);
    },
  },
  {
    name: "demo booking missing payload",
    path: "/api/public/book-demo",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "demo booking missing payload"),
  },
  {
    name: "demo booking invalid email",
    path: "/api/public/book-demo",
    method: "POST",
    body: {
      ...validDemoBase,
      email: "not-an-email",
      preferredDate: "2026-07-01",
      preferredTime: "09:00",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "demo booking invalid email"),
  },
  {
    name: "demo booking invalid date",
    path: "/api/public/book-demo",
    method: "POST",
    body: {
      ...validDemoBase,
      preferredDate: "17-06-2026",
      preferredTime: "09:00",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "demo booking invalid date"),
  },
  {
    name: "demo booking invalid time format",
    path: "/api/public/book-demo",
    method: "POST",
    body: {
      ...validDemoBase,
      preferredDate: "2026-07-01",
      preferredTime: "9am",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "demo booking invalid time format"),
  },
  {
    name: "demo booking unsupported slot time",
    path: "/api/public/book-demo",
    method: "POST",
    body: {
      ...validDemoBase,
      preferredDate: "2026-07-01",
      preferredTime: "09:15",
    },
    expectedStatus: 400,
    assert(json) {
      assertError(json, "demo booking unsupported slot time");
      assertArray(json.supportedTimeSlots, "demo booking unsupported slot response missing supportedTimeSlots");
    },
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
  console.error("[smoke:public-contact-demo-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-contact-demo-guards-read] OK (${checks.length} checks)`);
