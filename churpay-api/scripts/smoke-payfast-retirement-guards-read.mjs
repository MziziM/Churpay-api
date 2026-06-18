#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PAYFAST_RETIREMENT_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PAYFAST_RETIREMENT_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });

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

async function requestText(path, { method = "GET", accept = "text/plain,application/json" } = {}) {
  const response = await fetchWithTimeout(buildUrl(path), {
    method,
    headers: { accept },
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

function assertStatus(response, expectedStatus, checkName) {
  if (response.status !== expectedStatus) {
    throw new Error(`${checkName} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(response.statusText)}`);
  }
}

function assertNoServerError(response, text, checkName) {
  if (response.status >= 500) {
    throw new Error(`${checkName} returned HTTP ${response.status}: ${compact(text)}`);
  }
}

function assertRetiredJson(json, checkName) {
  if (json?.code !== "PAYMENT_PROVIDER_RETIRED") {
    throw new Error(`${checkName} missing PAYMENT_PROVIDER_RETIRED code: ${JSON.stringify(json).slice(0, 420)}`);
  }
  if (json?.provider !== "paystack") {
    throw new Error(`${checkName} missing paystack replacement provider`);
  }
  if (!normalize(json?.error)) {
    throw new Error(`${checkName} missing retired provider error message`);
  }
}

function assertRetiredText(text, checkName) {
  const lower = normalize(text).toLowerCase();
  if (!lower.includes("payfast") || !lower.includes("retired") || !lower.includes("paystack")) {
    throw new Error(`${checkName} did not explain PayFast retirement: ${compact(text)}`);
  }
}

async function runJsonRetiredCheck({ name, path, method = "GET" }) {
  const { response, text } = await requestText(path, { method, accept: "application/json" });
  assertNoServerError(response, text, name);
  assertStatus(response, 410, name);
  const json = parseJson(text, name);
  assertRetiredJson(json, name);
  console.log(`[ok] ${name}: ${response.status}`);
}

async function runTextRetiredCheck({ name, path }) {
  const { response, text } = await requestText(path);
  assertNoServerError(response, text, name);
  assertStatus(response, 410, name);
  assertRetiredText(text, name);
  console.log(`[ok] ${name}: ${response.status}`);
}

async function runNotFoundOrRetiredCheck({ name, path }) {
  const { response, text } = await requestText(path);
  assertNoServerError(response, text, name);
  if (![404, 410].includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected 404 or 410: ${compact(text)}`);
  }
  if (response.status === 410) assertRetiredText(text, name);
  console.log(`[ok] ${name}: ${response.status}`);
}

async function main() {
  const checks = [
    () => runTextRetiredCheck({ name: "top-level payfast return retired", path: "/payfast/return?pi=smoke&mp=smoke" }),
    () => runTextRetiredCheck({ name: "top-level payfast cancel retired", path: "/payfast/cancel?pi=smoke&mp=smoke" }),
    () => runJsonRetiredCheck({ name: "api payfast checkout retired before bridge decode", path: "/api/payfast/checkout?pf=not-valid-base64url" }),
    () => runJsonRetiredCheck({ name: "api payfast initiate retired", path: "/api/payfast/initiate", method: "POST" }),
    () => runJsonRetiredCheck({ name: "api church payfast status retired", path: "/api/churches/payfast/status" }),
    () => runJsonRetiredCheck({ name: "api church payfast connect retired", path: "/api/churches/payfast/connect", method: "POST" }),
    () => runNotFoundOrRetiredCheck({ name: "api payfast return controlled", path: "/api/payfast/return?pi=smoke&mp=smoke" }),
    () => runNotFoundOrRetiredCheck({ name: "api payfast cancel controlled", path: "/api/payfast/cancel?pi=smoke&mp=smoke" }),
  ];

  for (const check of checks) {
    await check();
  }

  console.log(JSON.stringify({ ok: true, baseUrl: BASE_URL, checks: checks.length }));
}

main().catch((err) => {
  console.error(`[fail] ${err?.message || err}`);
  process.exitCode = 1;
});
