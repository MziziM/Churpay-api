#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.MESSAGING_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.MESSAGING_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.MESSAGING_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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
    .slice(0, 340);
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

async function request(path, token) {
  const response = await fetchWithTimeout(buildUrl(path), {
    headers: {
      accept: "application/json",
      authorization: `Bearer ${token}`,
    },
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

async function runJsonCheck({ name, path, token, expectedStatus = 200, optional = false, assert }) {
  const { response, text } = await request(path, token);
  if (optional && [403, 404, 503].includes(response.status)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain-text skip reason is fine.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "not available")}`);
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

if (!ADMIN_TOKEN) {
  console.error("[smoke:messaging-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:messaging-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const adminChecks = [
  {
    name: "admin auth/me messaging token",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      const role = normalize(json?.profile?.role).toLowerCase();
      if (!["admin", "super", "accountant", "finance", "pastor", "comms"].includes(role)) {
        throw new Error(`admin auth/me returned role ${role || "(missing)"}`);
      }
      if (!json?.profile?.churchId) throw new Error("admin auth/me missing profile.churchId");
    },
  },
  {
    name: "whatsapp settings",
    path: "/api/admin/church-life/whatsapp/settings",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("whatsapp settings ok was not true");
      assertObject(json.settings, "whatsapp settings missing settings object");
      if (!Object.prototype.hasOwnProperty.call(json.settings, "enabled")) throw new Error("whatsapp settings missing enabled");
      if (!json.settings.provider) throw new Error("whatsapp settings missing provider");
    },
  },
  {
    name: "whatsapp templates",
    path: "/api/admin/church-life/whatsapp/templates",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("whatsapp templates ok was not true");
      assertArray(json.templates, "whatsapp templates missing templates array");
    },
  },
  {
    name: "broadcast templates",
    path: "/api/admin/church-life/broadcast-templates?includeInactive=0&limit=20",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast templates ok was not true");
      assertArray(json.templates, "broadcast templates missing templates array");
      assertObject(json.meta, "broadcast templates missing meta object");
    },
  },
  {
    name: "broadcast audiences",
    path: "/api/admin/church-life/broadcast-audiences?includeInactive=0&limit=20",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast audiences ok was not true");
      assertArray(json.audiences, "broadcast audiences missing audiences array");
      assertObject(json.meta, "broadcast audiences missing meta object");
    },
  },
  {
    name: "broadcast segments",
    path: "/api/admin/church-life/broadcast-segments",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast segments ok was not true");
      assertArray(json.segments, "broadcast segments missing segments array");
    },
  },
  {
    name: "broadcast audience preview",
    path: "/api/admin/church-life/broadcast-audience?segmentKey=ALL_MEMBERS&limit=10",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast audience preview ok was not true");
      assertArray(json.audience, "broadcast audience preview missing audience array");
      assertNumberLike(json.count, "broadcast audience preview count was not numeric");
    },
  },
  {
    name: "broadcast history",
    path: "/api/admin/church-life/broadcasts?limit=10",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("broadcast history ok was not true");
      assertArray(json.broadcasts, "broadcast history missing broadcasts array");
      assertObject(json.meta, "broadcast history missing meta object");
    },
  },
  {
    name: "messaging usage",
    path: "/api/admin/messaging/usage",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("messaging usage ok was not true");
      assertNumberLike(json.allowance, "messaging usage allowance was not numeric");
      assertObject(json.used, "messaging usage missing used object");
      assertNumberLike(json.used.totalBillable, "messaging usage totalBillable was not numeric");
      assertObject(json.overage, "messaging usage missing overage object");
    },
  },
  {
    name: "notification reliability summary",
    path: "/api/admin/operations/reliability/notifications/summary",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("notification reliability summary ok was not true");
      assertObject(json.outbox, "notification reliability summary missing outbox object");
      assertObject(json.deliveryEvents, "notification reliability summary missing deliveryEvents object");
      assertObject(json.pushHealth, "notification reliability summary missing pushHealth object");
      assertArray(json.alerts, "notification reliability summary missing alerts array");
    },
  },
  {
    name: "notification outbox",
    path: "/api/admin/operations/reliability/notifications/outbox?limit=10",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("notification outbox ok was not true");
      assertObject(json.summary, "notification outbox missing summary object");
      assertArray(json.rows, "notification outbox missing rows array");
      assertObject(json.meta, "notification outbox missing meta object");
    },
  },
  {
    name: "notification delivery events",
    path: "/api/admin/operations/reliability/notifications/delivery-events?limit=10",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("notification delivery events ok was not true");
      assertObject(json.summary, "notification delivery events missing summary object");
      assertArray(json.rows, "notification delivery events missing rows array");
      assertObject(json.meta, "notification delivery events missing meta object");
    },
  },
  {
    name: "children message delivery",
    path: "/api/admin/church-life/children-message-delivery?limit=10",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("children message delivery ok was not true");
      assertArray(json.rows || json.messages || json.logs, "children message delivery missing rows/messages/logs array");
      assertObject(json.summary, "children message delivery missing summary object");
    },
  },
];

const memberChecks = MEMBER_TOKEN
  ? [
      {
        name: "member auth/me messaging token",
        path: "/api/auth/me",
        token: MEMBER_TOKEN,
        assert(json) {
          if (!json?.profile?.id) throw new Error("member auth/me missing profile.id");
          if (!json?.profile?.churchId) throw new Error("member auth/me missing profile.churchId");
        },
      },
      {
        name: "member notifications unread count",
        path: "/api/notifications/unread-count",
        token: MEMBER_TOKEN,
        optional: true,
        assert(json) {
          assertNumberLike(json.count, "member notifications unread count missing numeric count");
        },
      },
      {
        name: "member notifications list",
        path: "/api/notifications?limit=10",
        token: MEMBER_TOKEN,
        optional: true,
        assert(json) {
          assertArray(json.notifications, "member notifications list missing notifications array");
          assertObject(json.meta, "member notifications list missing meta object");
          assertNumberLike(json.meta.returned, "member notifications list meta.returned was not numeric");
        },
      },
      {
        name: "member push tokens",
        path: "/api/push-tokens/me",
        token: MEMBER_TOKEN,
        optional: true,
        assert(json) {
          if (json.ok !== true) throw new Error("member push tokens ok was not true");
          assertArray(json.tokens, "member push tokens missing tokens array");
          assertObject(json.meta, "member push tokens missing meta object");
          assertNumberLike(json.meta.activeTokenCount, "member push tokens activeTokenCount was not numeric");
        },
      },
      {
        name: "member whatsapp consent",
        path: "/api/notifications/whatsapp-consent",
        token: MEMBER_TOKEN,
        optional: true,
        assert(json) {
          if (json.ok !== true) throw new Error("member whatsapp consent ok was not true");
          assertObject(json.consent, "member whatsapp consent missing consent object");
          if (!json.consent.memberId) throw new Error("member whatsapp consent missing memberId");
          if (!Object.prototype.hasOwnProperty.call(json.consent, "whatsappOptIn")) {
            throw new Error("member whatsapp consent missing whatsappOptIn");
          }
        },
      },
    ]
  : [];

let failed = false;
console.log(`[smoke:messaging-read] base_url=${BASE_URL}`);
for (const check of [...adminChecks, ...memberChecks]) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:messaging-read] FAILED");
  process.exit(1);
}

console.log("[smoke:messaging-read] COMPLETE");
