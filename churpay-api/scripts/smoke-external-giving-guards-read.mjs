#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.EXTERNAL_GIVING_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.EXTERNAL_GIVING_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";
const CONFIGURED_EXTERNAL_JOIN_CODE = normalize(process.env.EXTERNAL_GIVING_GUARDS_JOIN_CODE || "").toUpperCase();

const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
});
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

async function requestText(path, { token = "", method = "GET", accept = "application/json", body } = {}) {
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

async function runJsonCheck({ name, path, token = "", method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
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

if (!MEMBER_TOKEN) {
  console.error("[smoke:external-giving-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
let memberChurchId = "";
let memberJoinCode = "";
let externalJoinCode = CONFIGURED_EXTERNAL_JOIN_CODE;
console.log(`[smoke:external-giving-guards-read] base_url=${BASE_URL}`);

try {
  const memberProfile = await runJsonCheck({
    name: "member auth/me",
    path: "/api/auth/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.profile, "member auth/me missing profile");
      assertString(json.profile.id, "member auth/me missing id");
      assertString(json.profile.churchId, "member auth/me missing churchId");
    },
  });
  memberChurchId = normalize(memberProfile.profile.churchId);

  await runJsonCheck({
    name: "external giving intent requires auth",
    path: "/api/external-giving/payment-intents",
    method: "POST",
    body: {},
    expectedStatus: 401,
    assert: (json) => assertError(json, "external giving intent auth guard"),
  });

  await runJsonCheck({
    name: "external cash giving requires auth",
    path: "/api/external-giving/cash-givings",
    method: "POST",
    body: {},
    expectedStatus: 401,
    assert: (json) => assertError(json, "external cash giving auth guard"),
  });

  if (SUPER_TOKEN) {
    const churches = await runJsonCheck({
      name: "super churches for external target discovery",
      path: "/api/super/churches?limit=100",
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.churches, "super churches missing churches array");
      },
    });
    const memberChurch = churches.churches.find((church) => normalize(church.id) === memberChurchId);
    memberJoinCode = normalize(memberChurch?.joinCode || memberChurch?.join_code).toUpperCase();
    if (!externalJoinCode) {
      const externalChurch = churches.churches.find((church) => {
        const id = normalize(church.id);
        const joinCode = normalize(church.joinCode || church.join_code).toUpperCase();
        return id && id !== memberChurchId && joinCode;
      });
      externalJoinCode = normalize(externalChurch?.joinCode || externalChurch?.join_code).toUpperCase();
    }
  } else {
    console.log("[skip] super churches discovery: missing SUPER_TOKEN");
  }

  const checks = [
    {
      name: "external giving intent missing join code",
      path: "/api/external-giving/payment-intents",
      method: "POST",
      body: { amount: 10 },
      expectedStatus: 400,
      assert: (json) => assertError(json, "external giving intent missing join code"),
    },
    {
      name: "external giving intent invalid amount",
      path: "/api/external-giving/payment-intents",
      method: "POST",
      body: { joinCode: "SMOKE-NOPE", amount: 0 },
      expectedStatus: 400,
      assert: (json) => assertError(json, "external giving intent invalid amount"),
    },
    {
      name: "external giving intent unknown church",
      path: "/api/external-giving/payment-intents",
      method: "POST",
      body: { joinCode: "SMOKE-NOPE", amount: 10 },
      expectedStatus: 404,
      assert: (json) => assertError(json, "external giving intent unknown church"),
    },
    {
      name: "external cash giving missing join code",
      path: "/api/external-giving/cash-givings",
      method: "POST",
      body: { amount: 10 },
      expectedStatus: 400,
      assert: (json) => assertError(json, "external cash giving missing join code"),
    },
    {
      name: "external cash giving invalid amount",
      path: "/api/external-giving/cash-givings",
      method: "POST",
      body: { joinCode: "SMOKE-NOPE", amount: 0 },
      expectedStatus: 400,
      assert: (json) => assertError(json, "external cash giving invalid amount"),
    },
    {
      name: "external cash giving unknown church",
      path: "/api/external-giving/cash-givings",
      method: "POST",
      body: { joinCode: "SMOKE-NOPE", amount: 10 },
      expectedStatus: 404,
      assert: (json) => assertError(json, "external cash giving unknown church"),
    },
  ];

  for (const check of checks) {
    await runJsonCheck({ ...check, token: MEMBER_TOKEN });
  }

  if (memberJoinCode) {
    const ownChurchChecks = [
      {
        name: "external giving intent rejects own church",
        path: "/api/external-giving/payment-intents",
        method: "POST",
        body: { joinCode: memberJoinCode, amount: 10 },
        expectedStatus: 400,
        assert: (json) => assertError(json, "external giving intent own church"),
      },
      {
        name: "external cash giving rejects own church",
        path: "/api/external-giving/cash-givings",
        method: "POST",
        body: { joinCode: memberJoinCode, amount: 10 },
        expectedStatus: 400,
        assert: (json) => assertError(json, "external cash giving own church"),
      },
    ];
    for (const check of ownChurchChecks) {
      await runJsonCheck({ ...check, token: MEMBER_TOKEN });
    }
  } else {
    console.log("[skip] own church external giving guards: member join code not discoverable");
  }

  if (externalJoinCode) {
    const externalTargetChecks = [
      {
        name: "external giving intent invalid fund id",
        path: "/api/external-giving/payment-intents",
        method: "POST",
        body: { joinCode: externalJoinCode, amount: 10, fundId: "not-a-uuid" },
        expectedStatus: 400,
        assert: (json) => assertError(json, "external giving intent invalid fund id"),
      },
      {
        name: "external giving intent unknown fund id",
        path: "/api/external-giving/payment-intents",
        method: "POST",
        body: { joinCode: externalJoinCode, amount: 10, fundId: UNKNOWN_UUID },
        expectedStatus: 404,
        assert: (json) => assertError(json, "external giving intent unknown fund id"),
      },
      {
        name: "external cash giving invalid fund id",
        path: "/api/external-giving/cash-givings",
        method: "POST",
        body: { joinCode: externalJoinCode, amount: 10, fundId: "not-a-uuid" },
        expectedStatus: 400,
        assert: (json) => assertError(json, "external cash giving invalid fund id"),
      },
      {
        name: "external cash giving unknown fund id",
        path: "/api/external-giving/cash-givings",
        method: "POST",
        body: { joinCode: externalJoinCode, amount: 10, fundId: UNKNOWN_UUID },
        expectedStatus: 404,
        assert: (json) => assertError(json, "external cash giving unknown fund id"),
      },
    ];
    for (const check of externalTargetChecks) {
      await runJsonCheck({ ...check, token: MEMBER_TOKEN });
    }
  } else {
    console.log("[skip] external target fund guards: no different church join code available");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:external-giving-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:external-giving-guards-read] OK");
