#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.GIVING_LINKS_DONORS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.GIVING_LINKS_DONORS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_SECTION18A = parseBool(process.env.GIVING_LINKS_DONORS_SMOKE_REQUIRE_SECTION18A, false);
const CREATE_TEMP_LINK = parseBool(process.env.GIVING_LINKS_DONORS_SMOKE_CREATE_LINK, true);
const RUN_ID = normalize(process.env.GIVING_LINKS_DONORS_SMOKE_RUN_ID || process.env.SMOKE_RUN_ID || `${Date.now()}`);
const SMOKE_MESSAGE = `smoke:giving-links-donors-read:${RUN_ID}`;
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

const ADMIN_TOKEN = readToken({
  envName: "ADMIN_TOKEN",
  fileEnvName: "ADMIN_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-admin-token", "/root/.admin_token"],
});
const MEMBER_TOKEN = readToken({
  envName: "MEMBER_TOKEN",
  fileEnvName: "MEMBER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-member-token", "/root/.member_token"],
});

let activeFund = null;
let createdGivingLink = null;
let donorRows = [];
let section18aCertificates = [];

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

function encodedToken() {
  return encodeURIComponent(createdGivingLink?.token || "");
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

async function requestText(path, { token, method = "GET", accept = "application/json", body } = {}) {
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

function isUuid(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(normalize(value));
}

function isOptionalSection18aUnavailable(response) {
  if (REQUIRE_SECTION18A) return false;
  return [403, 503].includes(response.status);
}

function assertDonor(row, label) {
  assertObject(row, `${label} donor row was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.fullName, `${label} missing fullName`);
  assertNumberLike(row.totalGivenAmount, `${label} totalGivenAmount was not numeric`);
  assertNumberLike(row.givingCount, `${label} givingCount was not numeric`);
}

function assertSection18aSettings(settings) {
  assertObject(settings, "section18a settings missing settings object");
  if (typeof settings.section18aEnabled !== "boolean") throw new Error("section18a settings missing section18aEnabled boolean");
}

function assertCertificateRow(row, label) {
  assertObject(row, `${label} certificate row was not an object`);
  assertString(row.donorKey, `${label} missing donorKey`);
  assertString(row.donorName, `${label} missing donorName`);
  assertNumberLike(row.totalAmount, `${label} totalAmount was not numeric`);
  assertNumberLike(row.givingCount, `${label} givingCount was not numeric`);
}

async function runJsonCheck({
  name,
  path,
  token,
  method = "GET",
  body,
  expectedStatus = 200,
  optionalSection18a = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  if (optionalSection18a && isOptionalSection18aUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "section18a unavailable")}`);
    return null;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

async function runTextCheck({
  name,
  path,
  token,
  method = "GET",
  body,
  accept = "text/plain",
  expectedStatus = 200,
  includes = [],
  optionalSection18a = false,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody, accept });
  if (optionalSection18a && isOptionalSection18aUnavailable(response)) {
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(text || "section18a unavailable")}`);
    return null;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  for (const fragment of includes) {
    if (!text.includes(fragment)) throw new Error(`${name} response missing ${JSON.stringify(fragment)}: ${compact(text)}`);
  }
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return text;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:giving-links-donors-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:giving-links-donors-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const jsonChecks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super", "accountant", "finance"].includes(role)) {
        throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      }
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "member auth/me",
    path: "/api/auth/me",
    token: MEMBER_TOKEN,
    assert(json) {
      assertObject(json.profile, "member auth/me missing profile object");
      assertString(json.profile.churchId, "member auth/me missing profile.churchId");
      assertString(json.profile.role, "member auth/me missing role");
    },
  },
  {
    name: "member funds",
    path: "/api/funds",
    token: MEMBER_TOKEN,
    assert(json) {
      assertArray(json.funds, "member funds missing funds array");
      activeFund = json.funds.find((fund) => isUuid(fund?.id) && fund.active !== false) || null;
      if (!activeFund) throw new Error("member funds did not include an active UUID fund");
      assertString(activeFund.name, "active fund missing name");
      assertString(activeFund.code, "active fund missing code");
    },
  },
  {
    name: "giving link create rejects missing fund",
    path: "/api/giving-links",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amountType: "OPEN" },
    assert(json) {
      assertString(json.error, "missing fund response missing error");
    },
  },
  {
    name: "giving link create rejects invalid fixed amount",
    path: "/api/giving-links",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body() {
      return { fundId: activeFund.id, amountType: "FIXED", amountFixed: 0 };
    },
    assert(json) {
      assertString(json.error, "invalid fixed amount response missing error");
    },
  },
  {
    name: "giving link create handles unknown fund",
    path: "/api/giving-links",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { fundId: UNKNOWN_UUID, amountType: "OPEN" },
    assert(json) {
      assertString(json.error, "unknown fund response missing error");
    },
  },
  {
    name: "public giving link context handles unknown token",
    path: `/api/public/giving-links/${encodeURIComponent(`missing-${RUN_ID}`)}`,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "unknown public giving link response missing error");
    },
  },
  {
    name: "public giving link pay handles unknown token",
    path: `/api/public/giving-links/${encodeURIComponent(`missing-${RUN_ID}`)}/pay`,
    method: "POST",
    expectedStatus: 404,
    body: { payerName: "Smoke Donor", payerPhone: "27820000000", amount: 10 },
    assert(json) {
      assertString(json.error, "unknown public giving link pay response missing error");
    },
  },
  {
    name: "external giving intent rejects missing join code",
    path: "/api/external-giving/payment-intents",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 10 },
    assert(json) {
      assertString(json.error, "missing join code external giving response missing error");
    },
  },
  {
    name: "external giving intent rejects invalid amount",
    path: "/api/external-giving/payment-intents",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { joinCode: "SMOKE-NOPE", amount: 0 },
    assert(json) {
      assertString(json.error, "invalid amount external giving response missing error");
    },
  },
  {
    name: "external giving intent handles unknown church",
    path: "/api/external-giving/payment-intents",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { joinCode: "SMOKE-NOPE", amount: 10 },
    assert(json) {
      assertString(json.error, "unknown church external giving response missing error");
    },
  },
  {
    name: "external cash giving rejects missing join code",
    path: "/api/external-giving/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { amount: 10 },
    assert(json) {
      assertString(json.error, "missing join code external cash response missing error");
    },
  },
  {
    name: "external cash giving rejects invalid amount",
    path: "/api/external-giving/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { joinCode: "SMOKE-NOPE", amount: 0 },
    assert(json) {
      assertString(json.error, "invalid amount external cash response missing error");
    },
  },
  {
    name: "external cash giving handles unknown church",
    path: "/api/external-giving/cash-givings",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { joinCode: "SMOKE-NOPE", amount: 10 },
    assert(json) {
      assertString(json.error, "unknown church external cash response missing error");
    },
  },
  {
    name: "member blocked from admin donors",
    path: "/api/admin/donors?limit=2",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member admin donor denial missing error");
    },
  },
  {
    name: "admin donors",
    path: "/api/admin/donors?limit=5",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.donors, "admin donors missing donors array");
      assertObject(json.meta, "admin donors missing meta object");
      assertNumberLike(json.meta.limit, "admin donors meta.limit was not numeric");
      assertNumberLike(json.meta.count, "admin donors meta.count was not numeric");
      assertNumberLike(json.meta.returned, "admin donors meta.returned was not numeric");
      json.donors.slice(0, 3).forEach((row, index) => assertDonor(row, `admin donors[${index}]`));
      donorRows = json.donors;
    },
  },
  {
    name: "admin donors search",
    path: "/api/admin/donors?limit=3&search=smoke-search-no-match",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.donors, "admin donors search missing donors array");
      assertObject(json.meta, "admin donors search missing meta object");
      assertNumberLike(json.meta.returned, "admin donors search meta.returned was not numeric");
    },
  },
  {
    name: "section18a settings",
    path: "/api/admin/section18a/settings",
    token: ADMIN_TOKEN,
    optionalSection18a: true,
    assert(json) {
      if (json.ok !== true) throw new Error("section18a settings ok was not true");
      assertSection18aSettings(json.settings);
    },
  },
  {
    name: "section18a certificates",
    path: "/api/admin/section18a/certificates?taxYear=2027",
    token: ADMIN_TOKEN,
    optionalSection18a: true,
    assert(json) {
      if (json.ok !== true) throw new Error("section18a certificates ok was not true");
      if (typeof json.enabled !== "boolean") throw new Error("section18a certificates missing enabled boolean");
      assertSection18aSettings(json.settings);
      assertObject(json.period, "section18a certificates missing period object");
      assertArray(json.donors, "section18a certificates missing donors array");
      assertObject(json.summary, "section18a certificates missing summary object");
      for (const key of ["donorCount", "totalAmount", "issuedCount", "unissuedCount"]) {
        assertNumberLike(json.summary[key], `section18a certificates summary.${key} was not numeric`);
      }
      json.donors.slice(0, 3).forEach((row, index) => assertCertificateRow(row, `section18a donors[${index}]`));
      section18aCertificates = json.donors;
    },
  },
  {
    name: "section18a issue rejects missing donor key",
    path: "/api/admin/section18a/certificates",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { taxYear: 2027 },
    optionalSection18a: true,
    assert(json) {
      assertString(json.error, "missing donor key response missing error");
    },
  },
  {
    name: "section18a void handles unknown certificate",
    path: `/api/admin/section18a/certificates/${UNKNOWN_UUID}/void`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { voidReason: "Smoke guard only" },
    optionalSection18a: true,
    assert(json) {
      assertString(json.error, "unknown section18a void response missing error");
    },
  },
  {
    name: "section18a reissue handles unknown certificate",
    path: `/api/admin/section18a/certificates/${UNKNOWN_UUID}/reissue`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: {},
    optionalSection18a: true,
    assert(json) {
      assertString(json.error, "unknown section18a reissue response missing error");
    },
  },
  {
    name: "section18a email handles unknown certificate",
    path: `/api/admin/section18a/certificates/${UNKNOWN_UUID}/email`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: {},
    optionalSection18a: true,
    assert(json) {
      assertString(json.error, "unknown section18a email response missing error");
    },
  },
];

const textChecks = [
  {
    name: "section18a print handles unknown certificate",
    path: `/api/admin/section18a/certificates/${UNKNOWN_UUID}/print`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    includes: ["Certificate not found"],
    optionalSection18a: true,
  },
];

let failed = false;
console.log(`[smoke:giving-links-donors-read] base_url=${BASE_URL}`);
console.log(`[smoke:giving-links-donors-read] marker=${SMOKE_MESSAGE}`);

for (const check of jsonChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (CREATE_TEMP_LINK && activeFund) {
  try {
    const json = await runJsonCheck({
      name: "temporary giving link create",
      path: "/api/giving-links",
      token: MEMBER_TOKEN,
      method: "POST",
      expectedStatus: 201,
      body: {
        fundId: activeFund.id,
        amountType: "OPEN",
        message: SMOKE_MESSAGE,
        expiresInHours: 1,
        maxUses: 1,
      },
      assert(responseJson) {
        const link = responseJson?.data?.givingLink;
        assertObject(link, "temporary giving link missing givingLink object");
        assertString(link.id, "temporary giving link missing id");
        assertString(link.token, "temporary giving link missing token");
        assertString(link.status, "temporary giving link missing status");
        if (normalize(link.amountType).toUpperCase() !== "OPEN") throw new Error("temporary giving link was not OPEN amount type");
        if (Number(link.maxUses || 0) !== 1) throw new Error("temporary giving link maxUses was not 1");
        assertString(responseJson?.data?.shareUrl, "temporary giving link missing shareUrl");
        if (!String(responseJson.data.shareUrl).includes(link.token)) throw new Error("temporary giving link shareUrl did not include token");
        assertObject(responseJson?.data?.fund, "temporary giving link missing fund object");
      },
    });
    createdGivingLink = json?.data?.givingLink || null;
    console.log(
      `[artifact] giving_link_id=${createdGivingLink?.id || ""} token=${createdGivingLink?.token || ""} marker=${SMOKE_MESSAGE}`
    );
  } catch (err) {
    failed = true;
    console.error(`[fail] temporary giving link create: ${err?.message || err}`);
  }
} else if (!CREATE_TEMP_LINK) {
  console.log("[skip] temporary giving link create disabled by GIVING_LINKS_DONORS_SMOKE_CREATE_LINK=false");
}

if (createdGivingLink?.token) {
  const publicLinkChecks = [
    {
      name: "public temporary giving link context",
      path: () => `/api/public/giving-links/${encodedToken()}`,
      assert(json) {
        const link = json.data;
        assertObject(link, "public temporary giving link missing data object");
        if (link.token !== createdGivingLink.token) throw new Error("public temporary giving link token mismatch");
        if (normalize(link.status).toLowerCase() !== "active") throw new Error(`public temporary giving link status was ${link.status}`);
        if (normalize(link.amountType).toUpperCase() !== "OPEN") throw new Error("public temporary giving link was not OPEN");
        assertObject(link.church, "public temporary giving link missing church object");
        assertObject(link.fund, "public temporary giving link missing fund object");
        assertObject(link.pricing, "public temporary giving link missing pricing object");
        assertString(link.shareUrl, "public temporary giving link missing shareUrl");
      },
    },
    {
      name: "public temporary giving link pay rejects missing payer",
      path: () => `/api/public/giving-links/${encodedToken()}/pay`,
      method: "POST",
      expectedStatus: 400,
      body: { amount: 10 },
      assert(json) {
        assertString(json.error, "temporary giving link missing payer response missing error");
      },
    },
    {
      name: "public temporary giving link pay rejects invalid amount",
      path: () => `/api/public/giving-links/${encodedToken()}/pay`,
      method: "POST",
      expectedStatus: 400,
      body: { payerName: "Smoke Donor", payerPhone: "27820000000", amount: 0 },
      assert(json) {
        assertString(json.error, "temporary giving link invalid amount response missing error");
      },
    },
  ];

  for (const check of publicLinkChecks) {
    try {
      await runJsonCheck(check);
    } catch (err) {
      failed = true;
      console.error(`[fail] ${check.name}: ${err?.message || err}`);
    }
  }
} else {
  console.log("[skip] public temporary giving link checks skipped because no temporary link was created");
}

for (const check of textChecks) {
  try {
    await runTextCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

console.log(
  `[summary] active_fund=${activeFund?.id || "none"} donors=${donorRows.length} section18a_rows=${section18aCertificates.length} created_link=${createdGivingLink?.id || "none"}`
);

if (failed) {
  console.error("[smoke:giving-links-donors-read] FAILED");
  process.exit(1);
}

console.log("[smoke:giving-links-donors-read] COMPLETE");
