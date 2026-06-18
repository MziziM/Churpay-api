#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.CHILDREN_CHECKINS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.CHILDREN_CHECKINS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.CHILDREN_CHECKINS_SMOKE_WRITE, true);
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.CHILDREN_CHECKINS_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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

let createdServiceId = "";
let createdCheckInId = "";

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
    .slice(0, 360);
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

async function request(path, token, { method = "GET", body, accept = "application/json" } = {}) {
  const headers = {
    accept,
    authorization: `Bearer ${token}`,
  };
  if (typeof body !== "undefined") headers["content-type"] = "application/json";
  const response = await fetchWithTimeout(buildUrl(path), {
    method,
    headers,
    body: typeof body === "undefined" ? undefined : JSON.stringify(body),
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

function futureIsoDate(daysAhead = 14) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + daysAhead);
  return date.toISOString().slice(0, 10);
}

function assertMeta(meta, label) {
  assertObject(meta, `${label} missing meta object`);
  if (Object.prototype.hasOwnProperty.call(meta, "returned")) {
    assertNumberLike(meta.returned, `${label} meta.returned was not numeric`);
  }
}

function assertService(service, label) {
  assertObject(service, `${label} missing service object`);
  assertString(service.id, `${label} missing service.id`);
  assertString(service.serviceName, `${label} missing serviceName`);
  assertString(service.serviceDate, `${label} missing serviceDate`);
  assertString(service.serviceCategory, `${label} missing serviceCategory`);
}

function assertCheckIn(checkIn, label) {
  assertObject(checkIn, `${label} missing checkIn object`);
  assertString(checkIn.id, `${label} missing checkIn.id`);
  assertString(checkIn.childName, `${label} missing childName`);
  assertString(checkIn.status, `${label} missing status`);
  assertString(checkIn.checkInMethod, `${label} missing checkInMethod`);
  assertString(checkIn.checkedInAt, `${label} missing checkedInAt`);
}

async function runJsonCheck({ name, path, token, method = "GET", body, expectedStatus = 200, optional = false, assert }) {
  const { response, text } = await request(path, token, { method, body });
  if (optional && [403, 404, 409, 503].includes(response.status)) {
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

async function cleanupCreatedService() {
  if (!createdServiceId) return;
  const serviceId = createdServiceId;
  createdServiceId = "";
  try {
    const json = await runJsonCheck({
      name: "cleanup temporary children smoke service",
      path: `/api/admin/church-life/services/${encodeURIComponent(serviceId)}?force=1`,
      token: ADMIN_TOKEN,
      method: "DELETE",
      assert(body) {
        if (body.ok !== true) throw new Error("cleanup did not return ok=true");
        if (body.deleted?.serviceId !== serviceId) throw new Error("cleanup deleted unexpected service");
      },
    });
    const childrenCheckIns = Number(json?.deleted?.usage?.childrenCheckIns || 0);
    if (createdCheckInId && childrenCheckIns < 1) {
      throw new Error("cleanup did not report the temporary child check-in dependency");
    }
  } catch (err) {
    console.error(`[cleanup-fail] temporary service ${serviceId}: ${err?.message || err}`);
    throw err;
  }
}

async function runWriteCycle() {
  const stamp = Date.now();
  const serviceName = `ChurPay Smoke Children Check-in ${stamp}`;
  const childName = `Smoke Child ${stamp}`;
  const parentName = "ChurPay Smoke Parent";

  const created = await runJsonCheck({
    name: "create temporary children smoke service",
    path: "/api/admin/church-life/services",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      serviceName,
      serviceDate: futureIsoDate(14),
      published: true,
      notes: "Automated smoke test service; deleted by smoke-children-checkins-read.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary service create ok was not true");
      assertService(json.service, "temporary service create");
      if (json.service.serviceCategory !== "MAIN") throw new Error(`temporary service category was ${json.service.serviceCategory}`);
    },
  });
  createdServiceId = created?.service?.id || "";

  const checkedIn = await runJsonCheck({
    name: "create temporary walk-in child check-in",
    path: "/api/admin/church-life/children-check-ins",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      serviceId: createdServiceId,
      childName,
      parentName,
      checkInMethod: "PARENT",
      checkInNotes: "Automated smoke test child check-in.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("child check-in create ok was not true");
      assertCheckIn(json.checkIn, "child check-in create");
      if (json.checkIn.checkInMethod !== "PARENT") throw new Error(`child check-in method was ${json.checkIn.checkInMethod}`);
      assertObject(json.pickup, "child check-in create missing pickup object");
      assertString(json.pickup.token, "child check-in create missing pickup token");
    },
  });
  createdCheckInId = checkedIn?.checkIn?.id || "";

  await runJsonCheck({
    name: "list open temporary child check-in",
    path: `/api/admin/church-life/children-check-ins?serviceId=${encodeURIComponent(createdServiceId)}&status=open&limit=10`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("open child check-ins ok was not true");
      assertArray(json.checkIns, "open child check-ins missing checkIns array");
      if (!json.checkIns.some((row) => row.id === createdCheckInId)) {
        throw new Error("open child check-ins did not include the temporary check-in");
      }
      assertObject(json.summary, "open child check-ins missing summary");
      assertNumberLike(json.summary.checkedInCount, "open child check-ins checkedInCount was not numeric");
    },
  });

  await runJsonCheck({
    name: "pickup temporary child check-in",
    path: `/api/admin/church-life/children-check-ins/${encodeURIComponent(createdCheckInId)}/pickup`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      checkoutMethod: "PARENT",
      checkoutNotes: "Automated smoke test pickup.",
    },
    assert(json) {
      if (json.ok !== true) throw new Error("child pickup ok was not true");
      assertCheckIn(json.checkIn, "child pickup");
      if (json.checkIn.status !== "CHECKED_OUT") throw new Error(`child pickup status was ${json.checkIn.status}`);
      assertString(json.checkIn.checkedOutAt, "child pickup missing checkedOutAt");
    },
  });

  await runJsonCheck({
    name: "list checked-out temporary child check-in",
    path: `/api/admin/church-life/children-check-ins?serviceId=${encodeURIComponent(createdServiceId)}&status=checked_out&limit=10`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("checked-out child check-ins ok was not true");
      assertArray(json.checkIns, "checked-out child check-ins missing checkIns array");
      if (!json.checkIns.some((row) => row.id === createdCheckInId && row.status === "CHECKED_OUT")) {
        throw new Error("checked-out child check-ins did not include the temporary picked-up child");
      }
    },
  });
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:children-checkins-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:children-checkins-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:children-checkins-read] base_url=${BASE_URL} write_cycle=${RUN_WRITE_CYCLE}`);

try {
  const services = await runJsonCheck({
    name: "admin church-life services for children smoke",
    path: "/api/admin/church-life/services?activeOnly=1&includeConnectGroups=1&limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("services ok was not true");
      assertArray(json.services, "services missing services array");
      assertMeta(json.meta, "services");
      json.services.slice(0, 3).forEach((service, index) => assertService(service, `services[${index}]`));
    },
  });

  const connectGroupService = services?.services?.find((service) => service?.serviceCategory === "CONNECT_GROUP");
  if (connectGroupService?.id) {
    await runJsonCheck({
      name: "connect-group children check-in blocked",
      path: "/api/admin/church-life/children-check-ins",
      token: ADMIN_TOKEN,
      method: "POST",
      body: {
        serviceId: connectGroupService.id,
        childName: "Smoke Blocked Child",
        parentName: "Smoke Blocked Parent",
        checkInMethod: "TEACHER",
      },
      expectedStatus: 409,
      assert(json) {
        if (json.code !== "CONNECT_GROUP_SERVICE_CHECKIN_BLOCKED") {
          throw new Error(`connect-group block returned code ${json.code || "(missing)"}`);
        }
      },
    });
  } else {
    console.log("[skip] connect-group children check-in blocked: no connect-group service in current production data");
  }

  await runJsonCheck({
    name: "admin children household roster",
    path: "/api/admin/church-life/children-household?includeAll=1&limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("children household roster ok was not true");
      assertArray(json.children, "children household roster missing children array");
      assertMeta(json.meta, "children household roster");
    },
  });

  await runJsonCheck({
    name: "admin open children check-ins",
    path: "/api/admin/church-life/children-check-ins?status=open&limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("open children check-ins ok was not true");
      assertArray(json.checkIns, "open children check-ins missing checkIns array");
      assertObject(json.summary, "open children check-ins missing summary object");
      assertMeta(json.meta, "open children check-ins");
    },
  });

  await runJsonCheck({
    name: "admin children delivery logs",
    path: "/api/admin/church-life/children-message-delivery?limit=10",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("children delivery logs ok was not true");
      assertObject(json.summary, "children delivery logs missing summary object");
      assertArray(json.rows, "children delivery logs missing rows array");
      assertMeta(json.meta, "children delivery logs");
    },
  });

  await runJsonCheck({
    name: "admin children check-in validation",
    path: "/api/admin/church-life/children-check-ins",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "children check-in validation missing error");
    },
  });

  if (MEMBER_TOKEN) {
    await runJsonCheck({
      name: "member household children",
      path: "/api/church-life/household/children",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member household children ok was not true");
        assertArray(json.children, "member household children missing children array");
        assertMeta(json.meta, "member household children");
      },
    });

    await runJsonCheck({
      name: "member active pickup tokens",
      path: "/api/me/children-checkins/active",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member active pickup tokens ok was not true");
        assertArray(json.items, "member active pickup tokens missing items array");
      },
    });

    await runJsonCheck({
      name: "member children check-ins list",
      path: "/api/church-life/children-check-ins?status=open&limit=20",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member children check-ins ok was not true");
        assertArray(json.checkIns, "member children check-ins missing checkIns array");
        assertObject(json.summary, "member children check-ins missing summary object");
        assertMeta(json.meta, "member children check-ins");
      },
    });

    await runJsonCheck({
      name: "member blocked from admin children check-ins",
      path: "/api/admin/church-life/children-check-ins?status=open&limit=1",
      token: MEMBER_TOKEN,
      expectedStatus: 403,
      assert(json) {
        assertString(json.error, "member admin children denial missing error");
      },
    });
  } else {
    console.log("[skip] member children surfaces: missing member token");
  }

  if (RUN_WRITE_CYCLE) {
    await runWriteCycle();
  } else {
    console.log("[skip] temporary children write cycle disabled by CHILDREN_CHECKINS_SMOKE_WRITE");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdServiceId) {
    try {
      await cleanupCreatedService();
    } catch {
      failed = true;
    }
  }
}

if (failed) {
  console.error("[smoke:children-checkins-read] FAILED");
  process.exit(1);
}

console.log("[smoke:children-checkins-read] COMPLETE");
