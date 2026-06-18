#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.MEMBERS_DEVICES_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.MEMBERS_DEVICES_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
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

let adminProfile = null;
let members = [];
let deviceAccounts = [];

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
  return /^[0-9a-fA-F-]{36}$/.test(normalize(value));
}

function assertMember(row, label) {
  assertObject(row, `${label} member row was not an object`);
  assertString(row.id, `${label} missing id`);
  if (!isUuid(row.id)) throw new Error(`${label} id was not a UUID`);
  assertString(row.fullName, `${label} missing fullName`);
  assertString(row.role, `${label} missing role`);
}

function assertDeviceAccount(row, label) {
  assertObject(row, `${label} device account row was not an object`);
  assertString(row.id, `${label} missing id`);
  if (!isUuid(row.id)) throw new Error(`${label} id was not a UUID`);
  assertString(row.fullName, `${label} missing fullName`);
  assertString(row.role, `${label} missing role`);
  if (row.accountType !== "DEVICE") throw new Error(`${label} accountType was ${row.accountType || "(missing)"}`);
  if (!["DOOR", "KIDS", "VISITOR"].includes(normalize(row.deviceMode).toUpperCase())) {
    throw new Error(`${label} deviceMode was ${row.deviceMode || "(missing)"}`);
  }
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:members-devices-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:members-devices-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const checks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super"].includes(role)) throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      assertString(json.profile.id, "admin auth/me missing profile.id");
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
      adminProfile = json.profile;
    },
  },
  {
    name: "member blocked from admin members",
    path: "/api/admin/members?limit=1",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member admin members denial missing error");
    },
  },
  {
    name: "admin members",
    path: "/api/admin/members?limit=8",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.members, "admin members missing members array");
      assertObject(json.meta, "admin members missing meta object");
      assertNumberLike(json.meta.limit, "admin members meta.limit was not numeric");
      assertNumberLike(json.meta.count, "admin members meta.count was not numeric");
      assertNumberLike(json.meta.returned, "admin members meta.returned was not numeric");
      assertObject(json.meta.memberCapacity, "admin members missing memberCapacity object");
      json.members.slice(0, 5).forEach((row, index) => assertMember(row, `admin members[${index}]`));
      members = json.members.filter((row) => isUuid(row?.id));
      if (!members.length) throw new Error("admin members returned no UUID members for detail smoke");
    },
  },
  {
    name: "admin members search",
    path: "/api/admin/members?limit=3&search=smoke-search-no-match",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.members, "admin members search missing members array");
      assertObject(json.meta, "admin members search missing meta object");
      assertNumberLike(json.meta.returned, "admin members search meta.returned was not numeric");
    },
  },
  {
    name: "admin members role filter",
    path: "/api/admin/members?limit=3&role=member",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.members, "admin members role filter missing members array");
      assertObject(json.meta, "admin members role filter missing meta object");
      assertNumberLike(json.meta.returned, "admin members role filter meta.returned was not numeric");
      json.members.forEach((row, index) => {
        assertMember(row, `admin members role filter[${index}]`);
        if (normalize(row.role).toLowerCase() !== "member") throw new Error(`role filter returned ${row.role}`);
      });
    },
  },
  {
    name: "people record rejects invalid id",
    path: "/api/admin/people/not-a-uuid/record",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "people invalid id response missing error");
    },
  },
  {
    name: "people record handles unknown id",
    path: `/api/admin/people/${UNKNOWN_UUID}/record`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "people unknown id response missing error");
    },
  },
  {
    name: "people record",
    path: () => `/api/admin/people/${encodeURIComponent(members[0].id)}/record`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("people record ok was not true");
      assertObject(json.record, "people record missing record object");
      assertObject(json.record.member, "people record missing member object");
      assertString(json.record.member.memberPk, "people record missing member.memberPk");
      assertString(json.record.member.fullName, "people record missing member.fullName");
      assertObject(json.record.family, "people record missing family object");
      assertArray(json.record.family.children, "people record missing family.children array");
      assertArray(json.record.family.relationships, "people record missing family.relationships array");
      assertObject(json.record.giving, "people record missing giving object");
      assertObject(json.record.giving.summary, "people record missing giving.summary object");
      assertArray(json.record.giving.transactions, "people record missing giving.transactions array");
      assertObject(json.record.roles, "people record missing roles object");
      assertObject(json.record.meta, "people record missing meta object");
      assertObject(json.record.meta.permissions, "people record missing meta.permissions object");
      assertObject(json.record.meta.availability, "people record missing meta.availability object");
      for (const key of ["totalAmount", "transactionCount"]) {
        assertNumberLike(json.record.giving.summary[key], `people record giving.summary.${key} was not numeric`);
      }
      assertNumberLike(json.record.roles.activeVolunteerTerms, "people record roles.activeVolunteerTerms was not numeric");
    },
  },
  {
    name: "member blocked from people record",
    path: () => `/api/admin/people/${encodeURIComponent(members[0].id)}/record`,
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member people record denial missing error");
    },
  },
  {
    name: "member blocked from device accounts",
    path: "/api/admin/device-accounts",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member device accounts denial missing error");
    },
  },
  {
    name: "admin device accounts",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin device accounts ok was not true");
      assertArray(json.accounts, "admin device accounts missing accounts array");
      json.accounts.slice(0, 5).forEach((row, index) => assertDeviceAccount(row, `device accounts[${index}]`));
      deviceAccounts = json.accounts;
    },
  },
  {
    name: "device create rejects missing name",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    assert(json) {
      assertString(json.error, "missing device name response missing error");
    },
  },
  {
    name: "device create rejects invalid mode",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fullName: "Smoke Device", deviceMode: "NOPE", email: "smoke-device@example.invalid", password: "secret123" },
    assert(json) {
      assertString(json.error, "invalid device mode response missing error");
    },
  },
  {
    name: "device create rejects missing contact",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fullName: "Smoke Device", deviceMode: "DOOR", password: "secret123" },
    assert(json) {
      assertString(json.error, "missing device contact response missing error");
    },
  },
  {
    name: "device create rejects nondigit phone",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fullName: "Smoke Device", deviceMode: "DOOR", phone: "not-a-phone", password: "secret123" },
    assert(json) {
      assertString(json.error, "nondigit device phone response missing error");
    },
  },
  {
    name: "device create rejects short password",
    path: "/api/admin/device-accounts",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { fullName: "Smoke Device", deviceMode: "DOOR", email: "smoke-device@example.invalid", password: "123" },
    assert(json) {
      assertString(json.error, "short device password response missing error");
    },
  },
  {
    name: "device reset rejects invalid id",
    path: "/api/admin/device-accounts/not-a-uuid/reset-password",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { password: "secret123" },
    assert(json) {
      assertString(json.error, "invalid device reset id response missing error");
    },
  },
  {
    name: "device reset rejects short password",
    path: `/api/admin/device-accounts/${UNKNOWN_UUID}/reset-password`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: { password: "123" },
    assert(json) {
      assertString(json.error, "short device reset password response missing error");
    },
  },
  {
    name: "device reset handles unknown id",
    path: `/api/admin/device-accounts/${UNKNOWN_UUID}/reset-password`,
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 404,
    body: { password: "secret123" },
    assert(json) {
      assertString(json.error, "unknown device reset response missing error");
    },
  },
  {
    name: "device delete rejects invalid id",
    path: "/api/admin/device-accounts/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "DELETE",
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "invalid device delete id response missing error");
    },
  },
  {
    name: "device delete handles unknown id",
    path: `/api/admin/device-accounts/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "DELETE",
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "unknown device delete response missing error");
    },
  },
  {
    name: "member blocked from role update",
    path: `/api/admin/members/${UNKNOWN_UUID}/role`,
    token: MEMBER_TOKEN,
    method: "PATCH",
    expectedStatus: 403,
    body: { role: "member" },
    assert(json) {
      assertString(json.error, "member role update denial missing error");
    },
  },
  {
    name: "role update rejects invalid id",
    path: "/api/admin/members/not-a-uuid/role",
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: { role: "member" },
    assert(json) {
      assertString(json.error, "invalid role update id response missing error");
    },
  },
  {
    name: "role update rejects own role change",
    path: () => `/api/admin/members/${encodeURIComponent(adminProfile.id)}/role`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: { role: "admin" },
    assert(json) {
      assertString(json.error, "own role update response missing error");
    },
  },
  {
    name: "role update rejects invalid role",
    path: `/api/admin/members/${UNKNOWN_UUID}/role`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: { role: "space-captain" },
    assert(json) {
      assertString(json.error, "invalid role response missing error");
    },
  },
  {
    name: "role update handles unknown member",
    path: `/api/admin/members/${UNKNOWN_UUID}/role`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 404,
    body: { role: "member" },
    assert(json) {
      assertString(json.error, "unknown role update response missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:members-devices-read] base_url=${BASE_URL}`);

for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

console.log(`[summary] members=${members.length} device_accounts=${deviceAccounts.length}`);

if (failed) {
  console.error("[smoke:members-devices-read] FAILED");
  process.exit(1);
}

console.log("[smoke:members-devices-read] COMPLETE");
