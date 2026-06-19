#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PASTORAL_CARE_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PASTORAL_CARE_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.PASTORAL_CARE_SMOKE_WRITE, true);
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.PASTORAL_CARE_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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
let createdApologyId = "";
let createdPrayerId = "";
let createdPrayerClosed = false;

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
    .slice(0, 380);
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

function futureIsoDate(daysAhead = 28) {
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
}

function assertApology(apology, label) {
  assertObject(apology, `${label} missing apology object`);
  assertString(apology.id, `${label} missing apology.id`);
  assertString(apology.serviceId, `${label} missing serviceId`);
  assertString(apology.memberPk, `${label} missing memberPk`);
  assertString(apology.status, `${label} missing status`);
}

function assertPrayer(prayerRequest, label) {
  assertObject(prayerRequest, `${label} missing prayerRequest object`);
  assertString(prayerRequest.id, `${label} missing prayerRequest.id`);
  assertString(prayerRequest.memberPk, `${label} missing memberPk`);
  assertString(prayerRequest.category, `${label} missing category`);
  assertString(prayerRequest.visibility, `${label} missing visibility`);
  assertString(prayerRequest.status, `${label} missing status`);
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
      name: "cleanup temporary pastoral smoke service",
      path: `/api/admin/church-life/services/${encodeURIComponent(serviceId)}?force=1`,
      token: ADMIN_TOKEN,
      method: "DELETE",
      assert(json) {
        if (json.ok !== true) throw new Error("cleanup did not return ok=true");
        if (json.deleted?.serviceId !== serviceId) throw new Error("cleanup deleted unexpected service");
        if (createdApologyId && Number(json.deleted?.usage?.apologies || 0) < 1) {
          throw new Error("cleanup did not report the temporary apology dependency");
        }
      },
    });
  } catch (err) {
    console.error(`[cleanup-fail] temporary service ${serviceId}: ${err?.message || err}`);
    throw err;
  }
}

async function cleanupCreatedPrayer() {
  if (!createdPrayerId || createdPrayerClosed) return;
  const prayerId = createdPrayerId;
  try {
    await runJsonCheck({
      name: "cleanup temporary pastoral smoke prayer",
      path: `/api/admin/church-life/prayer-requests/${encodeURIComponent(prayerId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: {
        status: "CLOSED",
        visibility: "TEAM_ONLY",
      },
      assert(json) {
        if (json.ok !== true) throw new Error("prayer cleanup did not return ok=true");
        if (json.prayerRequest?.id !== prayerId) throw new Error("prayer cleanup updated unexpected request");
        if (json.prayerRequest?.status !== "CLOSED") throw new Error(`prayer cleanup status was ${json.prayerRequest?.status || "(missing)"}`);
      },
    });
    createdPrayerClosed = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary prayer ${prayerId}: ${err?.message || err}`);
    throw err;
  }
}

async function runApologyCycle() {
  const stamp = Date.now();
  const serviceName = `ChurPay Smoke Pastoral Apology ${stamp}`;
  const serviceDate = futureIsoDate(28);
  const reason = "Automated smoke apology";
  const message = `Automated smoke apology message ${stamp}`;
  const reply = `Smoke apology acknowledged ${stamp}`;

  const created = await runJsonCheck({
    name: "create temporary pastoral smoke service",
    path: "/api/admin/church-life/services",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      serviceName,
      serviceDate,
      published: true,
      notes: "Automated smoke test service; deleted by smoke-pastoral-care-read.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary service create ok was not true");
      assertService(json.service, "temporary service create");
    },
  });
  createdServiceId = created?.service?.id || "";

  const apology = await runJsonCheck({
    name: "member submit apology",
    path: "/api/church-life/apologies",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {
      serviceId: createdServiceId,
      reason,
      message,
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("member submit apology ok was not true");
      assertApology(json.apology, "member submit apology");
      if (json.apology.status !== "SUBMITTED") throw new Error(`apology status was ${json.apology.status}`);
      if (json.apology.serviceId !== createdServiceId) throw new Error("apology serviceId did not match temporary service");
    },
  });
  createdApologyId = apology?.apology?.id || "";

  await runJsonCheck({
    name: "admin list temporary apology",
    path: `/api/admin/church-life/apologies?serviceId=${encodeURIComponent(createdServiceId)}&limit=10`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin apology list ok was not true");
      assertArray(json.apologies, "admin apology list missing apologies array");
      assertMeta(json.meta, "admin apology list");
      if (!json.apologies.some((row) => row.id === createdApologyId && row.status === "SUBMITTED")) {
        throw new Error("admin apology list did not include temporary submitted apology");
      }
    },
  });
  createdPrayerClosed = true;

  await runJsonCheck({
    name: "admin acknowledge temporary apology",
    path: `/api/admin/church-life/apologies/${encodeURIComponent(createdApologyId)}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: {
      message: reply,
    },
    assert(json) {
      if (json.ok !== true) throw new Error("admin apology acknowledge ok was not true");
      assertApology(json.apology, "admin apology acknowledge");
      if (json.apology.status !== "ACKNOWLEDGED") throw new Error(`acknowledged apology status was ${json.apology.status}`);
      if (json.apology.pastoralReply !== reply) throw new Error("acknowledged apology pastoralReply did not match");
      assertString(json.apology.resolvedAt, "acknowledged apology missing resolvedAt");
    },
  });

  await runJsonCheck({
    name: "member services show apology status",
    path: `/api/church-life/services?from=${encodeURIComponent(serviceDate)}&limit=120`,
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member services ok was not true");
      assertArray(json.services, "member services missing services array");
      const service = json.services.find((row) => row.id === createdServiceId);
      if (!service) throw new Error("member services did not include temporary apology service");
      if (service.memberStatus?.apologyStatus !== "ACKNOWLEDGED") {
        throw new Error(`member service apologyStatus was ${service.memberStatus?.apologyStatus || "(missing)"}`);
      }
      if (service.memberStatus?.apologyId !== createdApologyId) throw new Error("member service apologyId did not match");
    },
  });
}

async function runPrayerCycle() {
  const stamp = Date.now();
  const subject = `Smoke Prayer ${stamp}`;
  const message = `Automated smoke prayer request ${stamp}`;
  const reply = `Automated smoke prayer reply ${stamp}`;

  const created = await runJsonCheck({
    name: "member submit prayer request",
    path: "/api/church-life/prayer-requests",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {
      category: "GENERAL",
      visibility: "TEAM_ONLY",
      subject,
      message,
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("member submit prayer ok was not true");
      assertPrayer(json.prayerRequest, "member submit prayer");
      if (json.prayerRequest.status !== "NEW") throw new Error(`created prayer status was ${json.prayerRequest.status}`);
      if (json.prayerRequest.subject !== subject) throw new Error("created prayer subject did not match");
      assertObject(json.routing, "member submit prayer missing routing object");
    },
  });
  createdPrayerId = created?.prayerRequest?.id || "";

  await runJsonCheck({
    name: "member prayer requests include temporary prayer",
    path: "/api/church-life/prayer-requests?limit=40",
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member prayer list ok was not true");
      assertArray(json.prayerRequests, "member prayer list missing prayerRequests array");
      assertMeta(json.meta, "member prayer list");
      if (!json.prayerRequests.some((row) => row.id === createdPrayerId && row.status === "NEW")) {
        throw new Error("member prayer list did not include temporary NEW request");
      }
    },
  });

  await runJsonCheck({
    name: "admin prayer inbox sees temporary prayer",
    path: "/api/admin/church-life/prayer-requests?status=NEW&limit=80",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin prayer list ok was not true");
      assertArray(json.prayerRequests, "admin prayer list missing prayerRequests array");
      assertMeta(json.meta, "admin prayer list");
      if (!json.prayerRequests.some((row) => row.id === createdPrayerId && row.status === "NEW")) {
        throw new Error("admin prayer list did not include temporary NEW request");
      }
    },
  });

  await runJsonCheck({
    name: "admin reply and close temporary prayer",
    path: `/api/admin/church-life/prayer-requests/${encodeURIComponent(createdPrayerId)}/reply`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      message: reply,
      status: "CLOSED",
    },
    assert(json) {
      if (json.ok !== true) throw new Error("admin prayer reply ok was not true");
      assertPrayer(json.prayerRequest, "admin prayer reply");
      if (json.prayerRequest.status !== "CLOSED") throw new Error(`replied prayer status was ${json.prayerRequest.status}`);
      if (json.prayerRequest.pastoralReply !== reply) throw new Error("replied prayer pastoralReply did not match");
      assertString(json.prayerRequest.closedAt, "replied prayer missing closedAt");
    },
  });

  await runJsonCheck({
    name: "member prayer requests show closed reply",
    path: "/api/church-life/prayer-requests?limit=40",
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member prayer readback ok was not true");
      assertArray(json.prayerRequests, "member prayer readback missing prayerRequests array");
      const row = json.prayerRequests.find((item) => item.id === createdPrayerId);
      if (!row) throw new Error("member prayer readback did not include temporary request");
      if (row.status !== "CLOSED") throw new Error(`member prayer readback status was ${row.status}`);
      if (row.pastoralReply !== reply) throw new Error("member prayer readback pastoralReply did not match");
    },
  });
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:pastoral-care-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:pastoral-care-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:pastoral-care-read] base_url=${BASE_URL} write_cycle=${RUN_WRITE_CYCLE}`);

try {
  await runJsonCheck({
    name: "admin auth/me pastoral token",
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
      name: "member auth/me pastoral token",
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

  await runJsonCheck({
    name: "admin apologies read",
    path: "/api/admin/church-life/apologies?limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin apologies ok was not true");
      assertArray(json.apologies, "admin apologies missing apologies array");
      assertMeta(json.meta, "admin apologies");
    },
  });

  await runJsonCheck({
    name: "admin prayer requests read",
    path: "/api/admin/church-life/prayer-requests?limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin prayer requests ok was not true");
      assertArray(json.prayerRequests, "admin prayer requests missing prayerRequests array");
      assertMeta(json.meta, "admin prayer requests");
    },
  });

  await runJsonCheck({
    name: "admin prayer inbox read",
    path: "/api/church-life/prayer/inbox?limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin prayer inbox ok was not true");
      assertArray(json.prayerRequests, "admin prayer inbox missing prayerRequests array");
      assertArray(json.assignees, "admin prayer inbox missing assignees array");
      assertMeta(json.meta, "admin prayer inbox");
    },
  });

  await runJsonCheck({
    name: "member apology validation",
    path: "/api/church-life/apologies",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "member apology validation missing error");
    },
  });

  await runJsonCheck({
    name: "member prayer validation",
    path: "/api/church-life/prayer-requests",
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "member prayer validation missing error");
    },
  });

  await runJsonCheck({
    name: "member blocked from admin prayer",
    path: "/api/admin/church-life/prayer-requests?limit=1",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member admin prayer denial missing error");
    },
  });

  if (RUN_WRITE_CYCLE && MEMBER_TOKEN) {
    if (adminChurchId && memberChurchId && adminChurchId !== memberChurchId) {
      console.log("[skip] pastoral write cycles: admin/member tokens are for different churches");
    } else {
      await runApologyCycle();
      await runPrayerCycle();
    }
  } else {
    console.log("[skip] pastoral write cycles disabled or missing member token");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdPrayerId && !createdPrayerClosed) {
    try {
      await cleanupCreatedPrayer();
    } catch {
      failed = true;
    }
  }
  if (createdServiceId) {
    try {
      await cleanupCreatedService();
    } catch {
      failed = true;
    }
  }
}

if (failed) {
  console.error("[smoke:pastoral-care-read] FAILED");
  process.exit(1);
}

console.log("[smoke:pastoral-care-read] COMPLETE");
