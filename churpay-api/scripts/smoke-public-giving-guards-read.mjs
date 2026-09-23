#!/usr/bin/env node
import { demoJoinCodeFromToken } from "./lib/smoke-demo-guard.mjs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_GIVING_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_GIVING_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
// the demo church, never a real one: its join code comes from the env, or from the demo admin token
const JOIN_CODE = normalize(process.env.PUBLIC_GIVING_GUARDS_JOIN_CODE || process.env.TEST_JOIN_CODE || (await demoJoinCodeFromToken())).toUpperCase();
if (!JOIN_CODE) {
  console.error("[smoke-public-giving-guards-read] set TEST_JOIN_CODE to the demo church\u2019s join code, or ADMIN_TOKEN to a demo church admin token");
  process.exit(2);
}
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

const validPayer = {
  payerName: "Smoke Guard",
  payerPhone: "0658760444",
  amount: 25,
};

let failed = false;
console.log(`[smoke:public-giving-guards-read] base_url=${BASE_URL} join_code=${JOIN_CODE}`);

const checks = [
  {
    name: "give context missing join code",
    path: "/api/public/give/context",
    expectedStatus: 400,
    assert: (json) => assertError(json, "give context missing join code"),
  },
  {
    name: "give context unknown church",
    path: "/api/public/give/context?joinCode=NOPE-00000",
    expectedStatus: 404,
    assert: (json) => assertError(json, "give context unknown church"),
  },
  {
    name: "give context unknown project",
    path: () => `/api/public/give/context?joinCode=${encodeURIComponent(JOIN_CODE)}&project=smoke-missing-project`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "give context unknown project"),
  },
  {
    name: "payment intent missing payload",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "payment intent missing payload"),
  },
  {
    name: "payment intent missing payer",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { joinCode: JOIN_CODE, amount: 25 },
    expectedStatus: 400,
    assert: (json) => assertError(json, "payment intent missing payer"),
  },
  {
    name: "payment intent unknown church",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { ...validPayer, joinCode: "NOPE-00000" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "payment intent unknown church"),
  },
  {
    name: "payment intent invalid fund id",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { ...validPayer, joinCode: JOIN_CODE, fundId: "not-a-uuid" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "payment intent invalid fund id"),
  },
  {
    name: "payment intent unknown fund id",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { ...validPayer, joinCode: JOIN_CODE, fundId: UNKNOWN_UUID },
    expectedStatus: 404,
    assert: (json) => assertError(json, "payment intent unknown fund id"),
  },
  {
    name: "payment intent unavailable project",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { ...validPayer, joinCode: JOIN_CODE, projectSlug: "smoke-missing-project" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "payment intent unavailable project"),
  },
  {
    name: "anonymous payment intent missing amount",
    path: "/api/public/give/payment-intents",
    method: "POST",
    body: { joinCode: JOIN_CODE, anonymous: true },
    expectedStatus: 400,
    assert: (json) => assertError(json, "anonymous payment intent missing amount"),
  },
  {
    name: "cash giving missing payload",
    path: "/api/public/give/cash-givings",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "cash giving missing payload"),
  },
  {
    name: "cash giving unknown church",
    path: "/api/public/give/cash-givings",
    method: "POST",
    body: { ...validPayer, joinCode: "NOPE-00000" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "cash giving unknown church"),
  },
  {
    name: "cash giving invalid fund id",
    path: "/api/public/give/cash-givings",
    method: "POST",
    body: { ...validPayer, joinCode: JOIN_CODE, fundId: "not-a-uuid" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "cash giving invalid fund id"),
  },
  {
    name: "cash giving unknown fund id",
    path: "/api/public/give/cash-givings",
    method: "POST",
    body: { ...validPayer, joinCode: JOIN_CODE, fundId: UNKNOWN_UUID },
    expectedStatus: 404,
    assert: (json) => assertError(json, "cash giving unknown fund id"),
  },
  {
    name: "giving link context unknown token",
    path: "/api/public/giving-links/smoke-missing-token",
    expectedStatus: 404,
    assert: (json) => assertError(json, "giving link context unknown token"),
  },
  {
    name: "giving link pay missing payer",
    path: "/api/public/giving-links/smoke-missing-token/pay",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "giving link pay missing payer"),
  },
  {
    name: "giving link pay unknown token",
    path: "/api/public/giving-links/smoke-missing-token/pay",
    method: "POST",
    body: validPayer,
    expectedStatus: 404,
    assert: (json) => assertError(json, "giving link pay unknown token"),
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
  console.error("[smoke:public-giving-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-giving-guards-read] OK (${checks.length} checks)`);
