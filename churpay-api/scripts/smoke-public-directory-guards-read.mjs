#!/usr/bin/env node
import { demoJoinCodeFromToken } from "./lib/smoke-demo-guard.mjs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_DIRECTORY_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_DIRECTORY_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
// the demo church, never a real one: its join code comes from the env, or from the demo admin token
const JOIN_CODE = normalize(process.env.PUBLIC_DIRECTORY_GUARDS_JOIN_CODE || process.env.TEST_JOIN_CODE || (await demoJoinCodeFromToken())).toUpperCase();
if (!JOIN_CODE) {
  console.error("[smoke-public-directory-guards-read] set TEST_JOIN_CODE to the demo church\u2019s join code, or ADMIN_TOKEN to a demo church admin token");
  process.exit(2);
}
const CHURCH_SEARCH_QUERY = normalize(process.env.PUBLIC_DIRECTORY_GUARDS_CHURCH_QUERY || "church");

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

async function requestText(path, { accept = "application/json" } = {}) {
  const response = await fetchWithTimeout(buildUrl(path), { headers: { accept } });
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

async function runJsonCheck({ name, path, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const { response, text } = await requestText(resolvedPath);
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
console.log(`[smoke:public-directory-guards-read] base_url=${BASE_URL} join_code=${JOIN_CODE}`);

const checks = [
  {
    name: "legal document invalid key",
    path: "/api/public/legal-documents/bad$key",
    expectedStatus: 400,
    assert: (json) => assertError(json, "legal document invalid key"),
  },
  {
    name: "legal document unknown key",
    path: "/api/public/legal-documents/smoke-missing-document",
    expectedStatus: 404,
    assert: (json) => assertError(json, "legal document unknown key"),
  },
  {
    name: "legal terms document",
    path: "/api/public/legal-documents/terms",
    assert(json) {
      assertObject(json.data, "legal terms missing data object");
      assertString(json.data.key, "legal terms missing key");
      assertString(json.data.title, "legal terms missing title");
      assertNumberLike(json.data.version, "legal terms version was not numeric");
    },
  },
  {
    name: "church search short query",
    path: "/api/public/churches/search?query=a",
    assert(json) {
      assertArray(json.churches, "church short search churches was not an array");
      if (json.churches.length !== 0) throw new Error("church short search returned churches");
      assertObject(json.meta, "church short search missing meta");
      if (Number(json.meta.returned) !== 0) throw new Error(`church short search returned meta ${json.meta.returned}`);
    },
  },
  {
    name: "church search high limit clamps",
    path: () => `/api/public/churches/search?query=${encodeURIComponent(CHURCH_SEARCH_QUERY)}&limit=500`,
    assert(json) {
      assertArray(json.churches, "church high-limit search churches was not an array");
      assertObject(json.meta, "church high-limit search missing meta");
      if (Number(json.meta.limit) !== 25) throw new Error(`church high-limit clamp was ${json.meta.limit}`);
      assertNumberLike(json.meta.returned, "church high-limit returned was not numeric");
    },
  },
  {
    name: "church search low limit clamps",
    path: () => `/api/public/churches/search?query=${encodeURIComponent(CHURCH_SEARCH_QUERY)}&limit=0`,
    assert(json) {
      assertArray(json.churches, "church low-limit search churches was not an array");
      assertObject(json.meta, "church low-limit search missing meta");
      if (Number(json.meta.limit) !== 1) throw new Error(`church low-limit clamp was ${json.meta.limit}`);
    },
  },
  {
    name: "public projects default",
    path: "/api/public/projects?limit=3",
    assert(json) {
      assertArray(json.projects, "public projects projects was not an array");
      assertObject(json.meta, "public projects missing meta");
      assertNumberLike(json.meta.returned, "public projects returned was not numeric");
    },
  },
  {
    name: "public projects high limit clamps",
    path: "/api/public/projects?limit=999&offset=-10",
    assert(json) {
      assertArray(json.projects, "public projects high limit projects was not an array");
      assertObject(json.meta, "public projects high limit missing meta");
      if (Number(json.meta.limit) !== 60) throw new Error(`public projects high-limit clamp was ${json.meta.limit}`);
      if (Number(json.meta.offset) !== 0) throw new Error(`public projects offset clamp was ${json.meta.offset}`);
    },
  },
  {
    name: "public projects low limit clamps",
    path: "/api/public/projects?limit=0&offset=0",
    assert(json) {
      assertArray(json.projects, "public projects low limit projects was not an array");
      assertObject(json.meta, "public projects low limit missing meta");
      if (Number(json.meta.limit) !== 1) throw new Error(`public projects low-limit clamp was ${json.meta.limit}`);
    },
  },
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
  console.error("[smoke:public-directory-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-directory-guards-read] OK (${checks.length} checks)`);
