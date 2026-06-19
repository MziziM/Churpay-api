#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.CHURCH_LIFE_CHECKINS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.CHURCH_LIFE_CHECKINS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.CHURCH_LIFE_CHECKINS_SMOKE_WRITE, true);
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.CHURCH_LIFE_CHECKINS_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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

let adminChurchId = "";
let memberChurchId = "";
let memberProfileId = "";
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

function futureIsoDate(daysAhead = 21) {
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
  assertString(checkIn.serviceId, `${label} missing serviceId`);
  assertString(checkIn.memberPk, `${label} missing memberPk`);
  assertString(checkIn.method, `${label} missing method`);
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
    await runJsonCheck({
      name: "cleanup temporary check-in smoke service",
      path: `/api/admin/church-life/services/${encodeURIComponent(serviceId)}?force=1`,
      token: ADMIN_TOKEN,
      method: "DELETE",
      assert(json) {
        if (json.ok !== true) throw new Error("cleanup did not return ok=true");
        if (json.deleted?.serviceId !== serviceId) throw new Error("cleanup deleted unexpected service");
        if (createdCheckInId && Number(json.deleted?.usage?.memberCheckIns || 0) < 1) {
          throw new Error("cleanup did not report the temporary member check-in dependency");
        }
      },
    });
  } catch (err) {
    console.error(`[cleanup-fail] temporary service ${serviceId}: ${err?.message || err}`);
    throw err;
  }
}

async function runWriteCycle() {
  if (!MEMBER_TOKEN) {
    console.log("[skip] temporary member check-in write cycle: missing member token");
    return;
  }
  if (adminChurchId && memberChurchId && adminChurchId !== memberChurchId) {
    console.log(`[skip] temporary member check-in write cycle: admin/member tokens are for different churches`);
    return;
  }

  const stamp = Date.now();
  const serviceName = `ChurPay Smoke Member Check-in ${stamp}`;
  const serviceDate = futureIsoDate(21);

  const created = await runJsonCheck({
    name: "create temporary member check-in smoke service",
    path: "/api/admin/church-life/services",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      serviceName,
      serviceDate,
      published: true,
      notes: "Automated smoke test service; deleted by smoke-church-life-checkins-read.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary service create ok was not true");
      assertService(json.service, "temporary service create");
      if (json.service.serviceCategory !== "MAIN") throw new Error(`temporary service category was ${json.service.serviceCategory}`);
    },
  });
  createdServiceId = created?.service?.id || "";

  await runJsonCheck({
    name: "member QR check-in method rejected",
    path: "/api/church-life/check-ins",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {
      serviceId: createdServiceId,
      method: "QR",
    },
    expectedStatus: 400,
    assert(json) {
      if (json.code !== "CHECKIN_METHOD_NOT_ALLOWED") {
        throw new Error(`member QR method rejection returned code ${json.code || "(missing)"}`);
      }
    },
  });

  const first = await runJsonCheck({
    name: "member TAP check-in",
    path: "/api/church-life/check-ins",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {
      serviceId: createdServiceId,
      method: "TAP",
      notes: "Automated smoke member check-in.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("member TAP check-in ok was not true");
      if (json.idempotent !== false) throw new Error("first member TAP check-in was unexpectedly idempotent");
      assertCheckIn(json.checkIn, "member TAP check-in");
      if (json.checkIn.method !== "TAP") throw new Error(`member TAP check-in method was ${json.checkIn.method}`);
      if (json.checkIn.serviceId !== createdServiceId) throw new Error("member TAP check-in returned wrong serviceId");
    },
  });
  createdCheckInId = first?.checkIn?.id || "";

  await runJsonCheck({
    name: "member TAP check-in idempotent",
    path: "/api/church-life/check-ins",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {
      serviceId: createdServiceId,
      method: "TAP",
    },
    expectedStatus: 200,
    assert(json) {
      if (json.ok !== true) throw new Error("member TAP idempotent ok was not true");
      if (json.idempotent !== true) throw new Error("second member TAP check-in was not idempotent");
      assertCheckIn(json.checkIn, "member TAP idempotent");
      if (json.checkIn.id !== createdCheckInId) throw new Error("idempotent TAP returned different check-in id");
    },
  });

  await runJsonCheck({
    name: "member services include temporary checked-in status",
    path: `/api/church-life/services?from=${encodeURIComponent(serviceDate)}&limit=120`,
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member services ok was not true");
      assertArray(json.services, "member services missing services array");
      const service = json.services.find((row) => row.id === createdServiceId);
      if (!service) throw new Error("member services did not include the temporary service");
      if (service.memberStatus?.checkInMethod !== "TAP") {
        throw new Error(`member service checkInMethod was ${service.memberStatus?.checkInMethod || "(missing)"}`);
      }
      assertString(service.memberStatus?.checkedInAt, "member service missing checkedInAt");
    },
  });

  await runJsonCheck({
    name: "admin live check-ins include temporary member",
    path: `/api/admin/church-life/check-ins/live?serviceId=${encodeURIComponent(createdServiceId)}&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin live check-ins ok was not true");
      assertService(json.service, "admin live check-ins");
      assertArray(json.rows, "admin live check-ins missing rows array");
      assertObject(json.summary, "admin live check-ins missing summary object");
      assertMeta(json.meta, "admin live check-ins");
      if (!json.rows.some((row) => row.id === createdCheckInId && row.memberPk === memberProfileId && row.method === "TAP")) {
        throw new Error("admin live check-ins did not include the temporary TAP check-in");
      }
      if (Number(json.summary.tapCount || 0) < 1) throw new Error("admin live check-ins tapCount did not include temporary check-in");
    },
  });
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:church-life-checkins-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:church-life-checkins-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:church-life-checkins-read] base_url=${BASE_URL} write_cycle=${RUN_WRITE_CYCLE}`);

try {
  await runJsonCheck({
    name: "admin auth/me check-in token",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      adminChurchId = normalize(json.profile.churchId);
      assertString(adminChurchId, "admin auth/me missing churchId");
    },
  });

  if (MEMBER_TOKEN) {
    await runJsonCheck({
      name: "member auth/me check-in token",
      path: "/api/auth/me",
      token: MEMBER_TOKEN,
      assert(json) {
        assertObject(json.profile, "member auth/me missing profile object");
        memberChurchId = normalize(json.profile.churchId);
        memberProfileId = normalize(json.profile.id);
        assertString(memberChurchId, "member auth/me missing churchId");
        assertString(memberProfileId, "member auth/me missing profile.id");
      },
    });
  }

  const services = await runJsonCheck({
    name: "admin services for core check-in smoke",
    path: "/api/admin/church-life/services?activeOnly=1&includeConnectGroups=1&limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin services ok was not true");
      assertArray(json.services, "admin services missing services array");
      assertMeta(json.meta, "admin services");
      json.services.slice(0, 3).forEach((service, index) => assertService(service, `admin services[${index}]`));
    },
  });

  const connectGroupService = services?.services?.find((service) => service?.serviceCategory === "CONNECT_GROUP");
  if (connectGroupService?.id) {
    await runJsonCheck({
      name: "connect-group live check-ins blocked",
      path: `/api/admin/church-life/check-ins/live?serviceId=${encodeURIComponent(connectGroupService.id)}&limit=5`,
      token: ADMIN_TOKEN,
      expectedStatus: 409,
      assert(json) {
        if (json.code !== "CONNECT_GROUP_SERVICE_CHECKIN_BLOCKED") {
          throw new Error(`connect-group live block returned code ${json.code || "(missing)"}`);
        }
      },
    });
  } else {
    console.log("[skip] connect-group live check-ins blocked: no connect-group service in current production data");
  }

  await runJsonCheck({
    name: "admin live check-ins default",
    path: "/api/admin/church-life/check-ins/live?limit=20",
    token: ADMIN_TOKEN,
    optional: true,
    assert(json) {
      if (json.ok !== true) throw new Error("admin live check-ins default ok was not true");
      assertArray(json.rows, "admin live check-ins default missing rows array");
      assertObject(json.summary, "admin live check-ins default missing summary object");
      assertMeta(json.meta, "admin live check-ins default");
    },
  });

  if (MEMBER_TOKEN) {
    await runJsonCheck({
      name: "member church-life status",
      path: "/api/church-life/status",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member church-life status ok was not true");
        if (json.active !== true) throw new Error("member church-life status active was not true");
        assertString(json.churchId, "member church-life status missing churchId");
      },
    });

    await runJsonCheck({
      name: "member services read",
      path: "/api/church-life/services?limit=20",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member services ok was not true");
        assertArray(json.services, "member services missing services array");
        assertMeta(json.meta, "member services");
        json.services.slice(0, 3).forEach((service, index) => assertService(service, `member services[${index}]`));
      },
    });

    await runJsonCheck({
      name: "member check-in validation",
      path: "/api/church-life/check-ins",
      token: MEMBER_TOKEN,
      method: "POST",
      body: {},
      expectedStatus: 400,
      assert(json) {
        assertString(json.error, "member check-in validation missing error");
      },
    });
  } else {
    console.log("[skip] member check-in reads: missing member token");
  }

  if (RUN_WRITE_CYCLE) {
    await runWriteCycle();
  } else {
    console.log("[skip] temporary member check-in write cycle disabled by CHURCH_LIFE_CHECKINS_SMOKE_WRITE");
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
  console.error("[smoke:church-life-checkins-read] FAILED");
  process.exit(1);
}

console.log("[smoke:church-life-checkins-read] COMPLETE");
