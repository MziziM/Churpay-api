#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.SECURITY_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.SECURITY_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });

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
    .slice(0, 220);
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

async function readBody(response) {
  const text = await response.text();
  try {
    return { text, json: JSON.parse(text) };
  } catch {
    return { text, json: null };
  }
}

function assertStatus(response, expected, name, bodyText) {
  const expectedList = Array.isArray(expected) ? expected : [expected];
  if (!expectedList.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedList.join("/")} ${compact(bodyText)}`);
  }
}

function assertHeader(response, header, expected, name) {
  const actual = response.headers.get(header);
  if (!actual) throw new Error(`${name} missing ${header}`);
  if (expected instanceof RegExp) {
    if (!expected.test(actual)) throw new Error(`${name} ${header} mismatch: ${actual}`);
    return;
  }
  if (String(actual).toLowerCase() !== String(expected).toLowerCase()) {
    throw new Error(`${name} ${header} mismatch: ${actual}`);
  }
}

async function runHttpCheck({ name, path, expectedStatus, headers = {}, assert }) {
  const response = await fetchWithTimeout(buildUrl(path), {
    headers: { accept: "application/json", ...headers },
  });
  const body = await readBody(response);
  assertStatus(response, expectedStatus, name, body.text);
  if (assert) assert(response, body);
  console.log(`[pass] ${name} HTTP ${response.status}`);
}

async function main() {
  console.log(`[smoke:security-read] base_url=${BASE_URL}`);

  await runHttpCheck({
    name: "health security headers",
    path: "/health",
    expectedStatus: 200,
    assert(response, body) {
      if (body.json?.ok !== true) throw new Error(`health ok was not true: ${compact(body.text)}`);
      assertHeader(response, "x-content-type-options", "nosniff", "health");
      assertHeader(response, "x-frame-options", "SAMEORIGIN", "health");
      assertHeader(response, "strict-transport-security", /max-age=/i, "health");
      assertHeader(response, "content-security-policy", /default-src 'self'/i, "health");
    },
  });

  await runHttpCheck({
    name: "admin shell security headers",
    path: "/admin/",
    expectedStatus: 200,
    assert(response) {
      assertHeader(response, "x-content-type-options", "nosniff", "admin shell");
      assertHeader(response, "x-frame-options", "SAMEORIGIN", "admin shell");
      assertHeader(response, "strict-transport-security", /max-age=/i, "admin shell");
      assertHeader(response, "content-security-policy", /frame-ancestors 'self'/i, "admin shell");
      assertHeader(response, "cache-control", /no-store/i, "admin shell");
    },
  });

  const protectedChecks = [
    ["/api/auth/me", "auth/me anonymous"],
    ["/api/admin/church-life/services?limit=1", "admin church-life anonymous"],
    ["/api/church-life/status", "member church-life anonymous"],
    ["/api/churches/me/transactions?limit=1", "transactions anonymous"],
  ];

  for (const [path, name] of protectedChecks) {
    await runHttpCheck({
      name,
      path,
      expectedStatus: [401, 403],
      assert(_response, body) {
        if (!body.json || typeof body.json !== "object") throw new Error(`${name} did not return JSON error`);
      },
    });
  }

  await runHttpCheck({
    name: "auth/me bogus bearer",
    path: "/api/auth/me",
    expectedStatus: [401, 403],
    headers: { authorization: "Bearer churpay.invalid.smoke.token" },
    assert(_response, body) {
      if (!body.json || typeof body.json !== "object") throw new Error("bogus bearer did not return JSON error");
    },
  });

  await runHttpCheck({
    name: "public projects remains public",
    path: "/api/public/projects?limit=1",
    expectedStatus: 200,
    assert(_response, body) {
      if (!Array.isArray(body.json?.projects)) throw new Error(`public projects was not an array: ${compact(body.text)}`);
    },
  });

  console.log("[smoke:security-read] COMPLETE");
}

main().catch((err) => {
  console.error(`[smoke:security-read] FAILED: ${err?.message || err}`);
  process.exit(1);
});
