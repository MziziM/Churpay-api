#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.EVENTS_TICKETING_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.EVENTS_TICKETING_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.EVENTS_TICKETING_SMOKE_WRITE, true);
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.EVENTS_TICKETING_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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
let createdEventId = "";
let createdRegistrationId = "";
let createdTicketToken = "";
let createdRegistrationCanceled = false;
let createdEventCanceled = false;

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

async function request(path, token, { method = "GET", body, accept = "application/json" } = {}) {
  const headers = { accept };
  if (normalize(token)) headers.authorization = `Bearer ${token}`;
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

function futureIsoDateTime(daysAhead, hourUtc) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + daysAhead);
  date.setUTCHours(hourUtc, 0, 0, 0);
  return date.toISOString();
}

function assertMeta(meta, label) {
  assertObject(meta, `${label} missing meta object`);
  if (Object.prototype.hasOwnProperty.call(meta, "returned")) {
    assertNumberLike(meta.returned, `${label} meta.returned was not numeric`);
  }
}

function assertEvent(event, label) {
  assertObject(event, `${label} missing event object`);
  assertString(event.id, `${label} missing event.id`);
  assertString(event.title, `${label} missing title`);
  assertString(event.startsAt, `${label} missing startsAt`);
  assertString(event.status, `${label} missing status`);
}

function assertRegistration(registration, label) {
  assertObject(registration, `${label} missing registration object`);
  assertString(registration.id, `${label} missing registration.id`);
  assertString(registration.eventId, `${label} missing eventId`);
  assertString(registration.status, `${label} missing status`);
}

function assertTicket(ticket, label) {
  assertObject(ticket, `${label} missing ticket object`);
  assertString(ticket.token, `${label} missing token`);
  assertString(ticket.ticketCode, `${label} missing ticketCode`);
  assertString(ticket.webTicketUrl, `${label} missing webTicketUrl`);
  assertString(ticket.registrationId, `${label} missing registrationId`);
  assertString(ticket.status, `${label} missing status`);
}

async function runJsonCheck({ name, path, token = "", method = "GET", body, expectedStatus = 200, optional = false, assert }) {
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

async function runTextCheck({ name, path, token = "", expectedStatus = 200, expectedContentType, assert }) {
  const { response, text } = await request(path, token, { accept: expectedContentType || "text/plain,*/*" });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  if (expectedContentType) assertContentType(response, expectedContentType, name);
  if (assert) assert(text, response);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return text;
}

async function cancelCreatedRegistration() {
  if (!createdEventId || !createdRegistrationId || createdRegistrationCanceled) return;
  const eventId = createdEventId;
  try {
    await runJsonCheck({
      name: "cleanup cancel temporary event registration",
      path: `/api/church-life/events/${encodeURIComponent(eventId)}/cancel`,
      token: MEMBER_TOKEN,
      method: "POST",
      assert(json) {
        if (json.ok !== true) throw new Error("registration cleanup ok was not true");
        assertRegistration(json.registration, "registration cleanup");
        if (json.registration.id !== createdRegistrationId) throw new Error("registration cleanup canceled unexpected registration");
        if (json.registration.status !== "CANCELLED") throw new Error(`registration cleanup status was ${json.registration.status}`);
      },
    });
    createdRegistrationCanceled = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary event registration ${createdRegistrationId}: ${err?.message || err}`);
    throw err;
  }
}

async function cancelCreatedEvent() {
  if (!createdEventId || createdEventCanceled) return;
  const eventId = createdEventId;
  try {
    await runJsonCheck({
      name: "cleanup cancel temporary smoke event",
      path: `/api/admin/church-life/events/${encodeURIComponent(eventId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: {
        status: "CANCELLED",
        notifyOnPublish: false,
      },
      assert(json) {
        if (json.ok !== true) throw new Error("event cleanup ok was not true");
        assertEvent(json.event, "event cleanup");
        if (json.event.id !== eventId) throw new Error("event cleanup updated unexpected event");
        if (json.event.status !== "CANCELLED") throw new Error(`event cleanup status was ${json.event.status}`);
      },
    });
    createdEventCanceled = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary event ${eventId}: ${err?.message || err}`);
    throw err;
  }
}

async function runWriteCycle() {
  if (!MEMBER_TOKEN) {
    console.log("[skip] temporary event write cycle: missing member token");
    return;
  }
  if (adminChurchId && memberChurchId && adminChurchId !== memberChurchId) {
    console.log("[skip] temporary event write cycle: admin/member tokens are for different churches");
    return;
  }

  const stamp = Date.now();
  const title = `ChurPay Smoke Event ${stamp}`;
  const startsAt = futureIsoDateTime(35, 9);
  const endsAt = futureIsoDateTime(35, 11);

  const created = await runJsonCheck({
    name: "create temporary free event",
    path: "/api/admin/church-life/events",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      title,
      description: "Automated smoke test event; cancelled by smoke-events-ticketing-read.",
      startsAt,
      endsAt,
      venue: "Smoke Test Venue",
      status: "PUBLISHED",
      isTicketed: false,
      capacity: 10,
      seatingMode: "GENERAL",
      notifyOnPublish: false,
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary event create ok was not true");
      assertEvent(json.event, "temporary event create");
      if (json.event.title !== title) throw new Error("temporary event title did not match");
      if (json.event.status !== "PUBLISHED") throw new Error(`temporary event status was ${json.event.status}`);
      if (json.event.isTicketed !== false) throw new Error("temporary free event was unexpectedly ticketed");
      if (json.event.notifyOnPublish !== false) throw new Error("temporary event notifyOnPublish was not false");
    },
  });
  createdEventId = created?.event?.id || "";

  await runJsonCheck({
    name: "public temporary event detail",
    path: `/api/public/church-life/events/${encodeURIComponent(createdEventId)}`,
    assert(json) {
      if (json.ok !== true) throw new Error("public event detail ok was not true");
      assertEvent(json.event, "public event detail");
      if (json.event.id !== createdEventId) throw new Error("public event detail returned unexpected event");
      if (json.event.status !== "PUBLISHED") throw new Error(`public event status was ${json.event.status}`);
    },
  });

  await runJsonCheck({
    name: "member temporary event ticket before registration",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/ticket`,
    token: MEMBER_TOKEN,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "member unregistered ticket guard missing error");
    },
  });

  await runJsonCheck({
    name: "member free-event ticket checkout guard",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/ticket-checkout`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: { quantity: 1 },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "member free-event checkout guard missing error");
    },
  });

  await runJsonCheck({
    name: "public free-event ticket checkout guard",
    path: `/api/public/church-life/events/${encodeURIComponent(createdEventId)}/ticket-checkout`,
    method: "POST",
    body: {
      fullName: "Smoke Guest",
      email: `smoke-${stamp}@example.com`,
      quantity: 1,
    },
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "public free-event checkout guard missing error");
    },
  });

  const registered = await runJsonCheck({
    name: "member register temporary free event",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/register`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("member event registration ok was not true");
      if (json.idempotent !== false) throw new Error("first member registration was unexpectedly idempotent");
      assertEvent(json.event, "member registration event");
      assertRegistration(json.registration, "member registration");
      assertTicket(json.ticket, "member registration ticket");
      if (json.event.id !== createdEventId) throw new Error("member registration event id did not match");
      if (json.registration.eventId !== createdEventId) throw new Error("member registration eventId did not match");
      if (json.registration.status !== "REGISTERED") throw new Error(`member registration status was ${json.registration.status}`);
      if (json.ticket.status !== "REGISTERED") throw new Error(`member registration ticket status was ${json.ticket.status}`);
    },
  });
  createdRegistrationId = registered?.registration?.id || "";
  createdTicketToken = registered?.ticket?.token || "";

  await runJsonCheck({
    name: "member register temporary free event idempotent",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/register`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    expectedStatus: 200,
    assert(json) {
      if (json.ok !== true) throw new Error("idempotent registration ok was not true");
      if (json.idempotent !== true) throw new Error("second member registration was not idempotent");
      assertRegistration(json.registration, "idempotent registration");
      if (json.registration.id !== createdRegistrationId) throw new Error("idempotent registration returned different id");
    },
  });

  await runJsonCheck({
    name: "member events include registered status",
    path: "/api/church-life/events?limit=100",
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member events ok was not true");
      assertArray(json.events, "member events missing events array");
      assertMeta(json.meta, "member events");
      const event = json.events.find((row) => row.id === createdEventId);
      if (!event) throw new Error("member events did not include temporary event");
      if (event.myRegistrationId !== createdRegistrationId) throw new Error("member event myRegistrationId did not match");
      if (event.myRegistrationStatus !== "REGISTERED") throw new Error(`member event status was ${event.myRegistrationStatus}`);
    },
  });

  await runJsonCheck({
    name: "member temporary event ticket",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/ticket`,
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member event ticket ok was not true");
      assertRegistration(json.registration, "member event ticket registration");
      assertTicket(json.ticket, "member event ticket");
      if (json.registration.id !== createdRegistrationId) throw new Error("member ticket registration id did not match");
      if (json.ticket.registrationId !== createdRegistrationId) throw new Error("member ticket registrationId did not match");
      createdTicketToken = json.ticket.token;
    },
  });

  await runJsonCheck({
    name: "public temporary event ticket resolve",
    path: `/api/public/church-life/events/ticket?ticket=${encodeURIComponent(createdTicketToken)}`,
    assert(json) {
      if (json.ok !== true) throw new Error("public ticket resolve ok was not true");
      if (json.registrationKind !== "MEMBER") throw new Error(`public ticket kind was ${json.registrationKind || "(missing)"}`);
      assertRegistration(json.registration, "public ticket registration");
      assertTicket(json.ticket, "public ticket");
      if (json.registration.id !== createdRegistrationId) throw new Error("public ticket registration id did not match");
    },
  });

  await runJsonCheck({
    name: "admin temporary event registrations",
    path: `/api/admin/church-life/events/${encodeURIComponent(createdEventId)}/registrations?limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin registrations ok was not true");
      assertEvent(json.event, "admin registrations event");
      assertArray(json.registrations, "admin registrations missing registrations array");
      assertObject(json.summary, "admin registrations missing summary");
      assertMeta(json.meta, "admin registrations");
      if (!json.registrations.some((row) => row.id === createdRegistrationId && row.status === "REGISTERED")) {
        throw new Error("admin registrations did not include temporary REGISTERED registration");
      }
      if (Number(json.summary.registeredCount || 0) < 1) throw new Error("admin registrations registeredCount was too low");
    },
  });

  await runTextCheck({
    name: "admin temporary event registrations csv",
    path: `/api/admin/church-life/events/${encodeURIComponent(createdEventId)}/registrations/export.csv`,
    token: ADMIN_TOKEN,
    expectedContentType: "text/csv",
    assert(text) {
      if (!text.includes("registrationId,memberId,memberName")) throw new Error("registrations csv missing header");
      if (!text.includes(createdRegistrationId)) throw new Error("registrations csv missing temporary registration");
    },
  });

  await runJsonCheck({
    name: "member temporary event check-in",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/check-in`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    assert(json) {
      if (json.ok !== true) throw new Error("member event check-in ok was not true");
      if (json.idempotent !== false) throw new Error("first member event check-in was unexpectedly idempotent");
      assertRegistration(json.registration, "member event check-in registration");
      assertTicket(json.ticket, "member event check-in ticket");
      if (json.registration.id !== createdRegistrationId) throw new Error("member check-in registration id did not match");
      if (json.registration.status !== "CHECKED_IN") throw new Error(`member check-in status was ${json.registration.status}`);
      if (json.ticket.status !== "CHECKED_IN") throw new Error(`member check-in ticket status was ${json.ticket.status}`);
      assertString(json.registration.checkedInAt, "member check-in missing checkedInAt");
    },
  });

  await runJsonCheck({
    name: "member temporary event check-in idempotent",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/check-in`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: {},
    assert(json) {
      if (json.ok !== true) throw new Error("member event check-in idempotent ok was not true");
      if (json.idempotent !== true) throw new Error("second member event check-in was not idempotent");
      assertRegistration(json.registration, "member event check-in idempotent");
      if (json.registration.id !== createdRegistrationId) throw new Error("idempotent check-in returned different registration");
    },
  });

  await runJsonCheck({
    name: "admin temporary event check-in by registration id",
    path: `/api/admin/church-life/events/${encodeURIComponent(createdEventId)}/check-in`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      registrationId: createdRegistrationId,
      registrationKind: "MEMBER",
    },
    assert(json) {
      if (json.ok !== true) throw new Error("admin event check-in ok was not true");
      if (json.idempotent !== true) throw new Error("admin check-in after member check-in was not idempotent");
      assertRegistration(json.registration, "admin event check-in");
      if (json.registration.id !== createdRegistrationId) throw new Error("admin check-in returned different registration");
    },
  });

  await runJsonCheck({
    name: "admin temporary event registration patch to registered",
    path: `/api/admin/church-life/events/${encodeURIComponent(createdEventId)}/registrations/${encodeURIComponent(createdRegistrationId)}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: { status: "REGISTERED" },
    assert(json) {
      if (json.ok !== true) throw new Error("admin registration patch ok was not true");
      assertRegistration(json.registration, "admin registration patch");
      if (json.registration.id !== createdRegistrationId) throw new Error("admin registration patch returned different registration");
      if (json.registration.status !== "REGISTERED") throw new Error(`admin registration patch status was ${json.registration.status}`);
    },
  });

  await runJsonCheck({
    name: "admin temporary event registrations registered filter",
    path: `/api/admin/church-life/events/${encodeURIComponent(createdEventId)}/registrations?status=REGISTERED&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin registered filter ok was not true");
      assertArray(json.registrations, "admin registered filter missing registrations array");
      if (!json.registrations.some((row) => row.id === createdRegistrationId && row.status === "REGISTERED")) {
        throw new Error("admin registered filter did not include temporary registration");
      }
    },
  });

  await cancelCreatedRegistration();

  await runJsonCheck({
    name: "member canceled event ticket guard",
    path: `/api/church-life/events/${encodeURIComponent(createdEventId)}/ticket`,
    token: MEMBER_TOKEN,
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "member canceled ticket guard missing error");
    },
  });

  await runJsonCheck({
    name: "public canceled event ticket guard",
    path: `/api/public/church-life/events/ticket?ticket=${encodeURIComponent(createdTicketToken)}`,
    expectedStatus: 410,
    assert(json) {
      assertString(json.error, "public canceled ticket guard missing error");
    },
  });

  await cancelCreatedEvent();

  await runJsonCheck({
    name: "public canceled event hidden",
    path: `/api/public/church-life/events/${encodeURIComponent(createdEventId)}`,
    expectedStatus: 404,
    assert(json) {
      assertString(json.error, "public canceled event guard missing error");
    },
  });

  await runJsonCheck({
    name: "admin canceled event readback",
    path: "/api/admin/church-life/events?status=CANCELLED&timeScope=ALL&limit=100",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin canceled event readback ok was not true");
      assertArray(json.events, "admin canceled event readback missing events array");
      assertMeta(json.meta, "admin canceled event readback");
      if (!json.events.some((row) => row.id === createdEventId && row.status === "CANCELLED")) {
        throw new Error("admin canceled event readback did not include temporary event");
      }
    },
  });
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:events-ticketing-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:events-ticketing-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:events-ticketing-read] base_url=${BASE_URL} write_cycle=${RUN_WRITE_CYCLE}`);

try {
  await runJsonCheck({
    name: "admin auth/me event token",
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
      name: "member auth/me event token",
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
    name: "admin events read",
    path: "/api/admin/church-life/events?status=PUBLISHED&timeScope=UPCOMING&limit=20",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin events ok was not true");
      assertArray(json.events, "admin events missing events array");
      assertMeta(json.meta, "admin events");
      json.events.slice(0, 3).forEach((event, index) => assertEvent(event, `admin events[${index}]`));
    },
  });

  await runJsonCheck({
    name: "public events read",
    path: "/api/public/church-life/events?limit=20",
    assert(json) {
      if (json.ok !== true) throw new Error("public events ok was not true");
      assertArray(json.events, "public events missing events array");
      json.events.slice(0, 3).forEach((event, index) => assertEvent(event, `public events[${index}]`));
    },
  });

  await runJsonCheck({
    name: "public event ticket validation",
    path: "/api/public/church-life/events/ticket",
    expectedStatus: 400,
    assert(json) {
      assertString(json.error, "public ticket validation missing error");
    },
  });

  if (MEMBER_TOKEN) {
    await runJsonCheck({
      name: "member events read",
      path: "/api/church-life/events?limit=20",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member events ok was not true");
        assertArray(json.events, "member events missing events array");
        assertMeta(json.meta, "member events");
        json.events.slice(0, 3).forEach((event, index) => assertEvent(event, `member events[${index}]`));
      },
    });
  } else {
    console.log("[skip] member events read: missing member token");
  }

  if (RUN_WRITE_CYCLE) {
    await runWriteCycle();
  } else {
    console.log("[skip] temporary event write cycle disabled by EVENTS_TICKETING_SMOKE_WRITE");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdRegistrationId && !createdRegistrationCanceled) {
    try {
      await cancelCreatedRegistration();
    } catch {
      failed = true;
    }
  }
  if (createdEventId && !createdEventCanceled) {
    try {
      await cancelCreatedEvent();
    } catch {
      failed = true;
    }
  }
}

if (failed) {
  console.error("[smoke:events-ticketing-read] FAILED");
  process.exit(1);
}

console.log("[smoke:events-ticketing-read] COMPLETE");
