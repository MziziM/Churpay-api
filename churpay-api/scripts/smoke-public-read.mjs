#!/usr/bin/env node
import { demoJoinCodeFromToken } from "./lib/smoke-demo-guard.mjs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
// the demo church, never a real one: its join code comes from the env, or from the demo admin token
const JOIN_CODE = normalize(process.env.PUBLIC_SMOKE_JOIN_CODE || process.env.TEST_JOIN_CODE || (await demoJoinCodeFromToken()));
if (!JOIN_CODE) {
  console.error("[smoke-public-read] set TEST_JOIN_CODE to the demo church\u2019s join code, or ADMIN_TOKEN to a demo church admin token");
  process.exit(2);
}
const CHURCH_SEARCH_QUERY = normalize(process.env.PUBLIC_SMOKE_CHURCH_QUERY || "church");
const ONBOARDING_CHURCH_NAME = normalize(process.env.PUBLIC_SMOKE_ONBOARDING_CHURCH_NAME || "Smoke Audit Church");
const EXPECT_PAYFAST_RETIRED = parseBool(process.env.PUBLIC_SMOKE_EXPECT_PAYFAST_RETIRED, true);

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

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(normalize(value).toLowerCase());
}

function buildUrl(path, params = {}) {
  const url = new URL(path, `${BASE_URL}/`);
  for (const [key, value] of Object.entries(params)) {
    const normalized = normalize(value);
    if (normalized) url.searchParams.set(key, normalized);
  }
  return url.toString();
}

function compact(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .slice(0, 220);
}

async function readBody(response) {
  const text = await response.text();
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.includes("application/json")) return { text, json: null };
  try {
    return { text, json: JSON.parse(text) };
  } catch {
    return { text, json: null };
  }
}

async function runCheck(check) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), TIMEOUT_MS);
  try {
    const response = await fetch(check.url, {
      headers: { accept: "application/json" },
      signal: controller.signal,
    });
    const body = await readBody(response);
    if (response.status !== check.expectedStatus) {
      throw new Error(`HTTP ${response.status}, expected ${check.expectedStatus}: ${compact(body.text)}`);
    }
    if (check.assert) check.assert(body);
    console.log(`[pass] ${check.name} HTTP ${response.status}`);
  } finally {
    clearTimeout(timeout);
  }
}

function assertJson(body, checkName) {
  if (!body.json || typeof body.json !== "object") {
    throw new Error(`${checkName} did not return valid JSON: ${compact(body.text)}`);
  }
  return body.json;
}

const checks = [
  {
    name: "health",
    url: buildUrl("/health"),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "health");
      if (json.ok !== true) throw new Error(`health ok was not true: ${compact(body.text)}`);
    },
  },
  {
    name: "public give context",
    url: buildUrl("/api/public/give/context", { joinCode: JOIN_CODE }),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "public give context");
      if (!json?.data?.church?.joinCode || !json?.data?.fund?.code) {
        throw new Error(`give context missing church/fund data: ${compact(body.text)}`);
      }
    },
  },
  {
    name: "public projects",
    url: buildUrl("/api/public/projects", { limit: "3" }),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "public projects");
      if (!Array.isArray(json.projects)) throw new Error(`projects was not an array: ${compact(body.text)}`);
    },
  },
  {
    name: "public jobs",
    url: buildUrl("/api/public/jobs", { limit: "3" }),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "public jobs");
      if (!Array.isArray(json.jobs)) throw new Error(`jobs was not an array: ${compact(body.text)}`);
    },
  },
  {
    name: "public church search",
    url: buildUrl("/api/public/churches/search", { query: CHURCH_SEARCH_QUERY }),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "public church search");
      if (!Array.isArray(json.churches)) throw new Error(`churches was not an array: ${compact(body.text)}`);
    },
  },
  {
    name: "onboarding join-code suggestion",
    url: buildUrl("/api/public/church-onboarding/join-code-suggestion", { churchName: ONBOARDING_CHURCH_NAME }),
    expectedStatus: 200,
    assert(body) {
      const json = assertJson(body, "onboarding join-code suggestion");
      if (!json?.data?.suggestedJoinCode) throw new Error(`suggestedJoinCode missing: ${compact(body.text)}`);
    },
  },
  {
    name: EXPECT_PAYFAST_RETIRED ? "retired PayFast ITN" : "PayFast ITN health",
    url: buildUrl("/webhooks/payfast/itn"),
    expectedStatus: EXPECT_PAYFAST_RETIRED ? 410 : 200,
    assert(body) {
      if (EXPECT_PAYFAST_RETIRED) {
        if (!/retired/i.test(body.text)) throw new Error(`retired PayFast message missing: ${compact(body.text)}`);
        return;
      }
      const json = assertJson(body, "PayFast ITN health");
      if (json.ok !== true) throw new Error(`PayFast ITN ok was not true: ${compact(body.text)}`);
    },
  },
];

let failed = false;
console.log(`[smoke:public] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:public] FAILED");
  process.exit(1);
}

console.log("[smoke:public] COMPLETE");
