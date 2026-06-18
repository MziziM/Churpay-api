#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.DEMO_BOOKING_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.DEMO_BOOKING_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.DEMO_BOOKING_SMOKE_WRITE, true);

const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
});

const stamp = normalize(process.env.DEMO_BOOKING_SMOKE_STAMP) || String(Date.now());
const shortStamp = stamp.replace(/[^0-9A-Za-z]/g, "").slice(-8) || "00000000";
const fullName = `Smoke Demo ${shortStamp}`;
const churchName = `ChurPay Smoke Demo ${shortStamp}`;
const email = `demo-${shortStamp.toLowerCase()}@example.com`;
const conflictEmail = `demo-${shortStamp.toLowerCase()}-conflict@example.com`;

let createdBookingId = "";
let createdBookingCanceled = false;
let selectedDate = "";
let selectedTime = "";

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

async function request(path, token = "", { method = "GET", body, accept = "application/json" } = {}) {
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

function futureIsoDate(daysAhead) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + daysAhead);
  return date.toISOString().slice(0, 10);
}

function bookingPayload(overrides = {}) {
  return {
    fullName,
    churchName,
    email,
    phone: "0650000004",
    preferredDate: selectedDate,
    preferredTime: selectedTime,
    timezone: "Africa/Johannesburg",
    meetingType: "Google Meet",
    notes: "Automated smoke-test booking. Please ignore.",
    ...overrides,
  };
}

function slotKey(date, time) {
  return `${date} ${time}`;
}

function findAvailableSlot(availability) {
  assertArray(availability.supportedTimeSlots, "availability missing supportedTimeSlots");
  const blocked = new Set(
    (Array.isArray(availability.unavailableSlots) ? availability.unavailableSlots : [])
      .filter((slot) => slot?.date && slot?.time)
      .map((slot) => slotKey(slot.date, slot.time))
  );
  for (let daysAhead = 7; daysAhead <= 35; daysAhead += 1) {
    const date = futureIsoDate(daysAhead);
    for (const time of availability.supportedTimeSlots) {
      if (!blocked.has(slotKey(date, time))) return { date, time };
    }
  }
  throw new Error("Could not find an available demo booking slot in the smoke window");
}

function slotIsUnavailable(availability, date, time) {
  const slots = Array.isArray(availability?.unavailableSlots) ? availability.unavailableSlots : [];
  return slots.some((slot) => slot?.date === date && slot?.time === time && ["BOOKED", "CONFIRMED"].includes(String(slot?.status || "").toUpperCase()));
}

function assertBooking(booking, label) {
  assertObject(booking, `${label} missing booking object`);
  assertString(booking.id, `${label} missing booking.id`);
  assertString(booking.fullName, `${label} missing fullName`);
  assertString(booking.email, `${label} missing email`);
  assertString(booking.preferredDate, `${label} missing preferredDate`);
  assertString(booking.preferredTime, `${label} missing preferredTime`);
  assertString(booking.bookingStatus, `${label} missing bookingStatus`);
}

async function runJsonCheck({ name, path, token = "", method = "GET", body, expectedStatus = 200, assert }) {
  const { response, text } = await request(path, token, { method, body });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

async function cancelCreatedBooking() {
  if (!createdBookingId || createdBookingCanceled) return;
  const bookingId = createdBookingId;
  await runJsonCheck({
    name: "cleanup cancel temporary demo booking",
    path: `/api/super/bookings/demo/${encodeURIComponent(bookingId)}`,
    token: SUPER_TOKEN,
    method: "PATCH",
    body: { status: "CANCELED" },
    assert(json) {
      if (json.ok !== true) throw new Error("demo booking cleanup ok was not true");
      assertBooking(json.booking, "demo booking cleanup");
      if (json.booking.id !== bookingId) throw new Error("demo booking cleanup returned unexpected booking");
      if (json.booking.bookingStatus !== "CANCELED") throw new Error(`demo booking cleanup status was ${json.booking.bookingStatus}`);
    },
  });
  createdBookingCanceled = true;
}

if (!SUPER_TOKEN) {
  console.error("[smoke:demo-booking-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:demo-booking-read] base_url=${BASE_URL}`);

try {
  await runJsonCheck({
    name: "super me",
    path: "/api/super/me",
    token: SUPER_TOKEN,
    assert(json) {
      if (normalize(json?.profile?.role).toLowerCase() !== "super") throw new Error("super me role was not super");
    },
  });

  const availability = await runJsonCheck({
    name: "public demo availability",
    path: "/api/public/book-demo/availability?days=45",
    assert(json) {
      if (json.ok !== true) throw new Error("demo availability ok was not true");
      assertArray(json.supportedTimeSlots, "demo availability supportedTimeSlots was not an array");
      assertArray(json.unavailableSlots, "demo availability unavailableSlots was not an array");
      assertObject(json.meta, "demo availability missing meta");
      assertNumberLike(json.meta.windowDays, "demo availability windowDays was not numeric");
    },
  });
  const slot = findAvailableSlot(availability);
  selectedDate = slot.date;
  selectedTime = slot.time;

  await runJsonCheck({
    name: "public demo booking required-field guard",
    path: "/api/public/book-demo",
    method: "POST",
    body: { fullName },
    expectedStatus: 400,
    assert(json) {
      if (!compact(json.error).includes("preferredDate")) throw new Error(`unexpected required-field guard: ${compact(json.error)}`);
    },
  });

  await runJsonCheck({
    name: "public demo booking invalid-time guard",
    path: "/api/public/book-demo",
    method: "POST",
    body: bookingPayload({ preferredTime: "03:00" }),
    expectedStatus: 400,
    assert(json) {
      if (!compact(json.error).includes("preferredTime")) throw new Error(`unexpected invalid-time guard: ${compact(json.error)}`);
      assertArray(json.supportedTimeSlots, "invalid-time guard missing supportedTimeSlots");
    },
  });

  if (RUN_WRITE_CYCLE) {
    const created = await runJsonCheck({
      name: "public demo booking create",
      path: "/api/public/book-demo",
      method: "POST",
      body: bookingPayload(),
      expectedStatus: 201,
      assert(json) {
        assertString(json?.data?.id, "demo booking create missing data.id");
        if (json.data.status !== "received") throw new Error(`demo booking create status was ${json.data.status}`);
        if (json.data.bookingStatus !== "BOOKED") throw new Error(`demo booking create bookingStatus was ${json.data.bookingStatus}`);
        if (json.data.slot?.date !== selectedDate) throw new Error(`demo booking create slot date was ${json.data.slot?.date}`);
        if (json.data.slot?.time !== selectedTime) throw new Error(`demo booking create slot time was ${json.data.slot?.time}`);
      },
    });
    createdBookingId = created.data.id;

    await runJsonCheck({
      name: "public demo availability blocks booked slot",
      path: "/api/public/book-demo/availability?days=45",
      assert(json) {
        if (!slotIsUnavailable(json, selectedDate, selectedTime)) {
          throw new Error("booked demo slot was not marked unavailable");
        }
      },
    });

    await runJsonCheck({
      name: "public demo booking duplicate-slot guard",
      path: "/api/public/book-demo",
      method: "POST",
      body: bookingPayload({ email: conflictEmail, fullName: `${fullName} Conflict` }),
      expectedStatus: 409,
      assert(json) {
        if (json.code !== "DEMO_SLOT_UNAVAILABLE") throw new Error(`unexpected duplicate-slot code: ${json.code || "(missing)"}`);
      },
    });

    await runJsonCheck({
      name: "super demo bookings list booked search",
      path: `/api/super/bookings/demo?status=BOOKED&search=${encodeURIComponent(email)}&from=${encodeURIComponent(selectedDate)}&to=${encodeURIComponent(selectedDate)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.bookings, "super booked search bookings was not an array");
        assertObject(json.meta, "super booked search missing meta");
        const match = json.bookings.find((booking) => booking.id === createdBookingId);
        if (!match) throw new Error("super booked search did not include created booking");
        assertBooking(match, "super booked search match");
      },
    });

    await runJsonCheck({
      name: "super demo booking invalid-status guard",
      path: `/api/super/bookings/demo/${encodeURIComponent(createdBookingId)}`,
      token: SUPER_TOKEN,
      method: "PATCH",
      body: { status: "MAYBE" },
      expectedStatus: 400,
      assert(json) {
        if (!compact(json.error).includes("status")) throw new Error(`unexpected invalid-status guard: ${compact(json.error)}`);
      },
    });

    await runJsonCheck({
      name: "super confirm demo booking",
      path: `/api/super/bookings/demo/${encodeURIComponent(createdBookingId)}`,
      token: SUPER_TOKEN,
      method: "PATCH",
      body: { status: "CONFIRMED" },
      assert(json) {
        if (json.ok !== true) throw new Error("super confirm booking ok was not true");
        assertBooking(json.booking, "super confirm booking");
        if (json.booking.bookingStatus !== "CONFIRMED") throw new Error(`super confirm booking status was ${json.booking.bookingStatus}`);
      },
    });

    await runJsonCheck({
      name: "public demo availability keeps confirmed slot blocked",
      path: "/api/public/book-demo/availability?days=45",
      assert(json) {
        if (!slotIsUnavailable(json, selectedDate, selectedTime)) {
          throw new Error("confirmed demo slot was not marked unavailable");
        }
      },
    });

    await runJsonCheck({
      name: "super demo bookings list confirmed search",
      path: `/api/super/bookings/demo?status=CONFIRMED&search=${encodeURIComponent(email)}&from=${encodeURIComponent(selectedDate)}&to=${encodeURIComponent(selectedDate)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.bookings, "super confirmed search bookings was not an array");
        const match = json.bookings.find((booking) => booking.id === createdBookingId);
        if (!match) throw new Error("super confirmed search did not include created booking");
        assertBooking(match, "super confirmed search match");
        if (match.bookingStatus !== "CONFIRMED") throw new Error(`super confirmed search status was ${match.bookingStatus}`);
      },
    });

    await cancelCreatedBooking();

    await runJsonCheck({
      name: "public demo availability frees canceled slot",
      path: "/api/public/book-demo/availability?days=45",
      assert(json) {
        if (slotIsUnavailable(json, selectedDate, selectedTime)) {
          throw new Error("canceled demo slot was still marked unavailable");
        }
      },
    });

    await runJsonCheck({
      name: "super demo bookings list canceled search",
      path: `/api/super/bookings/demo?status=CANCELED&search=${encodeURIComponent(email)}&from=${encodeURIComponent(selectedDate)}&to=${encodeURIComponent(selectedDate)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.bookings, "super canceled search bookings was not an array");
        const match = json.bookings.find((booking) => booking.id === createdBookingId);
        if (!match) throw new Error("super canceled search did not include created booking");
        assertBooking(match, "super canceled search match");
        if (match.bookingStatus !== "CANCELED") throw new Error(`super canceled search status was ${match.bookingStatus}`);
      },
    });
  } else {
    console.log("[skip] demo booking write cycle disabled");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdBookingId && !createdBookingCanceled) {
    try {
      await cancelCreatedBooking();
    } catch (err) {
      failed = true;
      console.error(`[fail] cleanup cancel temporary demo booking ${createdBookingId}: ${err?.message || err}`);
    }
  }
}

if (failed) {
  process.exit(1);
}

console.log("[smoke:demo-booking-read] all checks passed");
