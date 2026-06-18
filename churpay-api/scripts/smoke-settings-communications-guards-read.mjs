#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(
  process.env.BASE_URL || process.env.SETTINGS_COMMUNICATIONS_SMOKE_BASE_URL || "https://api.churpay.com"
);
const TIMEOUT_MS = parseInteger(process.env.SETTINGS_COMMUNICATIONS_SMOKE_TIMEOUT_MS, 15000, {
  min: 1000,
  max: 60000,
});
const REQUIRE_OPTIONAL_COMMUNICATIONS = parseBool(process.env.SETTINGS_COMMUNICATIONS_SMOKE_REQUIRE_OPTIONAL, false);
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

function isOptionalCommunicationUnavailable(response) {
  if (REQUIRE_OPTIONAL_COMMUNICATIONS) return false;
  return [402, 403, 404, 503].includes(response.status);
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, optional = false, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, {
    token,
    method,
    body: resolvedBody,
  });

  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];
  if (!expectedStatuses.includes(response.status) && optional && isOptionalCommunicationUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text is enough for the skip log.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "optional communication module unavailable")}`);
    return null;
  }

  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json, response);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:settings-communications-guards-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:settings-communications-guards-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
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
      if (!["admin", "super", "comms", "pastor"].includes(role)) {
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
      assertString(json.profile.id, "member auth/me missing profile.id");
      assertString(json.profile.churchId, "member auth/me missing profile.churchId");
    },
  },
  {
    name: "member blocked from portal settings",
    path: "/api/admin/portal-settings",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member portal settings denial missing error");
    },
  },
  {
    name: "admin portal settings",
    path: "/api/admin/portal-settings",
    token: ADMIN_TOKEN,
    assert(json) {
      assertString(json.role, "portal settings missing role");
      assertArray(json.allowedTabs, "portal settings missing allowedTabs array");
      assertObject(json.settings, "portal settings missing settings object");
      assertArray(json.settings.accountantTabs, "portal settings missing accountantTabs array");
      assertObject(json.settings.prayerPolicy, "portal settings missing prayerPolicy object");
      assertObject(json.churchOperations, "portal settings missing churchOperations object");
      assertObject(json.platformFee, "portal settings missing platformFee object");
      assertObject(json.platformTier, "portal settings missing platformTier object");
      assertObject(json.memberCapacity, "portal settings missing memberCapacity object");
    },
  },
  {
    name: "portal settings rejects empty patch",
    path: "/api/admin/portal-settings",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "portal settings empty patch missing error");
    },
  },
  {
    name: "portal settings rejects empty accountant tabs",
    path: "/api/admin/portal-settings",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { accountantTabs: [] },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "portal settings accountant tabs guard missing error");
    },
  },
  {
    name: "member blocked from whatsapp settings",
    path: "/api/admin/church-life/whatsapp/settings",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member whatsapp settings denial missing error");
    },
  },
  {
    name: "admin whatsapp settings",
    path: "/api/admin/church-life/whatsapp/settings",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("whatsapp settings ok was not true");
      assertObject(json.settings, "whatsapp settings missing settings object");
      if (!Object.prototype.hasOwnProperty.call(json.settings, "enabled")) throw new Error("whatsapp settings missing enabled");
      assertString(json.settings.provider, "whatsapp settings missing provider");
      if (!Object.prototype.hasOwnProperty.call(json.settings, "fallbackToInApp")) {
        throw new Error("whatsapp settings missing fallbackToInApp");
      }
    },
  },
  {
    name: "admin whatsapp templates",
    path: "/api/admin/church-life/whatsapp/templates",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("whatsapp templates ok was not true");
      assertArray(json.templates, "whatsapp templates missing templates array");
    },
  },
  {
    name: "whatsapp template rejects missing key",
    path: "/api/admin/church-life/whatsapp/templates",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp template missing key guard missing error");
    },
  },
  {
    name: "whatsapp template rejects missing provider name",
    path: "/api/admin/church-life/whatsapp/templates",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { templateKey: "service_reminder" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp template missing provider guard missing error");
    },
  },
  {
    name: "whatsapp template rejects invalid id",
    path: "/api/admin/church-life/whatsapp/templates/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { active: true },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp template invalid id guard missing error");
    },
  },
  {
    name: "whatsapp template handles unknown id",
    path: `/api/admin/church-life/whatsapp/templates/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { active: true },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp template unknown id guard missing error");
    },
  },
  {
    name: "admin broadcast audiences",
    path: "/api/admin/church-life/broadcast-audiences?includeInactive=1&limit=5",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast audiences ok was not true");
      assertArray(json.audiences, "broadcast audiences missing audiences array");
      assertObject(json.meta, "broadcast audiences missing meta object");
      assertNumberLike(json.meta.returned, "broadcast audiences meta.returned was not numeric");
    },
  },
  {
    name: "broadcast audience rejects missing name",
    path: "/api/admin/church-life/broadcast-audiences",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast audience missing name guard missing error");
    },
  },
  {
    name: "broadcast audience rejects invalid id",
    path: "/api/admin/church-life/broadcast-audiences/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { name: "Smoke guard" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast audience invalid id guard missing error");
    },
  },
  {
    name: "broadcast audience handles unknown id",
    path: `/api/admin/church-life/broadcast-audiences/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { name: "Smoke guard" },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast audience unknown id guard missing error");
    },
  },
  {
    name: "admin broadcast templates",
    path: "/api/admin/church-life/broadcast-templates?includeInactive=1&limit=5",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast templates ok was not true");
      assertArray(json.templates, "broadcast templates missing templates array");
      assertObject(json.meta, "broadcast templates missing meta object");
      assertNumberLike(json.meta.returned, "broadcast templates meta.returned was not numeric");
    },
  },
  {
    name: "broadcast template rejects missing name",
    path: "/api/admin/church-life/broadcast-templates",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast template missing name guard missing error");
    },
  },
  {
    name: "broadcast template rejects invalid id",
    path: "/api/admin/church-life/broadcast-templates/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { name: "Smoke guard" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast template invalid id guard missing error");
    },
  },
  {
    name: "broadcast template handles unknown id",
    path: `/api/admin/church-life/broadcast-templates/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { name: "Smoke guard" },
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast template unknown id guard missing error");
    },
  },
  {
    name: "broadcast create rejects missing title",
    path: "/api/admin/church-life/broadcasts",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast missing title guard missing error");
    },
  },
  {
    name: "broadcast create rejects provider channel without template key",
    path: "/api/admin/church-life/broadcasts",
    token: ADMIN_TOKEN,
    method: "POST",
    body: { title: "Smoke guard", body: "No message should be created.", channels: ["WHATSAPP"] },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast provider template guard missing error");
    },
  },
  {
    name: "broadcast detail rejects invalid id",
    path: "/api/admin/church-life/broadcasts/not-a-uuid",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast invalid id guard missing error");
    },
  },
  {
    name: "broadcast detail handles unknown id",
    path: `/api/admin/church-life/broadcasts/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "broadcast unknown id guard missing error");
    },
  },
  {
    name: "push token register rejects malformed token",
    path: "/api/push-tokens/register",
    token: MEMBER_TOKEN,
    method: "POST",
    body: { token: "not-an-expo-token", platform: "android" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "push token malformed guard missing error");
    },
  },
  {
    name: "push token unregister rejects empty body",
    path: "/api/push-tokens/unregister",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "push token unregister guard missing error");
    },
  },
  {
    name: "notification read rejects invalid id",
    path: "/api/notifications/not-a-uuid/read",
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "notification invalid id guard missing error");
    },
  },
  {
    name: "notification read handles unknown id",
    path: `/api/notifications/${UNKNOWN_UUID}/read`,
    token: MEMBER_TOKEN,
    method: "POST",
    expectedStatus: 404,
    optional: true,
    assert(json) {
      assertString(json.error, "notification unknown id guard missing error");
    },
  },
  {
    name: "whatsapp consent rejects invalid opt-in",
    path: "/api/notifications/whatsapp-consent",
    token: MEMBER_TOKEN,
    method: "PUT",
    body: { whatsappOptIn: "maybe" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp consent opt-in guard missing error");
    },
  },
  {
    name: "whatsapp consent rejects invalid contact consent",
    path: "/api/notifications/whatsapp-consent",
    token: MEMBER_TOKEN,
    method: "PUT",
    body: { whatsappOptIn: true, consentContact: "maybe" },
    expectedStatus: 400,
    optional: true,
    assert(json) {
      assertString(json.error, "whatsapp consent contact guard missing error");
    },
  },
];

let failed = false;
console.log(`[smoke:settings-communications-guards-read] base_url=${BASE_URL}`);
for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:settings-communications-guards-read] FAILED");
  process.exit(1);
}

console.log("[smoke:settings-communications-guards-read] COMPLETE");
