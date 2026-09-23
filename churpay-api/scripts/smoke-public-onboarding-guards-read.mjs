#!/usr/bin/env node

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_ONBOARDING_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_ONBOARDING_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";

const smallPdfBase64 = Buffer.from(
  "%PDF-1.4\n% ChurPay public onboarding guard document\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n",
  "utf8"
).toString("base64");
const onePixelPngBase64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/p9sAAAAASUVORK5CYII=";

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

async function requestText(path, { method = "GET", accept = "application/json", body } = {}) {
  const headers = { accept };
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

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

async function runJsonCheck({ name, path, method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { method, body: resolvedBody });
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

function documentPayload(filename, mime = "application/pdf") {
  return {
    filename,
    mime,
    base64: mime === "image/png" ? onePixelPngBase64 : smallPdfBase64,
  };
}

function buildValidLookingPayload(overrides = {}) {
  const churchName = "ChurPay Public Onboarding Guard Church";
  const adminEmail = "public-onboarding-guard@example.com";
  return {
    churchName,
    churchAddressLine1: "12 Smoke Audit Street",
    churchCity: "Johannesburg",
    churchProvince: "Gauteng",
    churchPostalCode: "2001",
    churchCountry: "South Africa",
    churchContactName: "Smoke Contact",
    churchContactPhone: "0650000000",
    churchContactEmail: "public-onboarding-contact@example.com",
    pastorFullName: "Smoke Pastor",
    pastorPhone: "0650000001",
    pastorEmail: "public-onboarding-pastor@example.com",
    requestedJoinCode: "POG-00001",
    adminFullName: "Smoke Admin",
    adminPhone: "0650000002",
    adminEmail,
    adminEmailConfirm: adminEmail,
    adminPassword: "SmokePass!123",
    adminPasswordConfirm: "SmokePass!123",
    churchSizeCategory: "100_499",
    // sign-up needs at least one weekly service time (church-service-schedule.js)
    serviceSchedule: [{ dayOfWeek: 0, startTime: "09:00", serviceName: "Sunday service" }],
    subscriptionPlanCode: "GROWTH_MONTHLY",
    acceptTerms: true,
    acceptCookies: true,
    representativeAuthorityType: "listed_on_registration",
    representativeAuthorityConfirmed: true,
    cipcDocument: documentPayload("cipc-smoke.pdf"),
    representativeIdDocument: documentPayload("representative-id-smoke.pdf"),
    proofOfAddressDocument: documentPayload("proof-of-address-smoke.pdf"),
    churchLogoDocument: documentPayload("church-logo-smoke.png", "image/png"),
    ...overrides,
  };
}

let failed = false;
console.log(`[smoke:public-onboarding-guards-read] base_url=${BASE_URL}`);

const checks = [
  {
    name: "join-code suggestion missing church name",
    path: "/api/public/church-onboarding/join-code-suggestion",
    expectedStatus: 400,
    assert: (json) => assertError(json, "join-code suggestion missing church name"),
  },
  {
    name: "onboarding missing payload",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding missing payload"),
  },
  {
    name: "onboarding missing church details",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: {
      churchName: "Smoke Church",
      adminFullName: "Smoke Admin",
      adminPhone: "0650000002",
      adminEmail: "missing-details@example.com",
    },
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding missing church details"),
  },
  {
    name: "onboarding missing email confirmation",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ adminEmailConfirm: "" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding missing email confirmation"),
  },
  {
    name: "onboarding email confirmation mismatch",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ adminEmailConfirm: "other@example.com" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding email confirmation mismatch"),
  },
  {
    name: "onboarding missing church size category",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ churchSizeCategory: "" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding missing church size category"),
  },
  {
    name: "onboarding password too short",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ adminPassword: "short", adminPasswordConfirm: "short" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding password too short"),
  },
  {
    name: "onboarding password mismatch",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ adminPasswordConfirm: "DifferentPass!123" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding password mismatch"),
  },
  {
    name: "onboarding terms required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ acceptTerms: false }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding terms required"),
  },
  {
    name: "onboarding cookies required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ acceptCookies: false }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding cookies required"),
  },
  {
    name: "onboarding cipc required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ cipcDocument: null }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding cipc required"),
  },
  {
    name: "onboarding church logo required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ churchLogoDocument: null }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding church logo required"),
  },
  {
    name: "onboarding representative id required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ representativeIdDocument: null }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding representative id required"),
  },
  {
    name: "onboarding proof of address required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ proofOfAddressDocument: null }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding proof of address required"),
  },
  {
    name: "onboarding representative authority type required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ representativeAuthorityType: "" }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding representative authority type required"),
  },
  {
    name: "onboarding representative authority confirmation required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({ representativeAuthorityConfirmed: false }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding representative authority confirmation required"),
  },
  {
    name: "onboarding resolution document required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      representativeAuthorityType: "authorized_by_resolution",
      representativeAuthorizationDocument: null,
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding resolution document required"),
  },
  {
    name: "onboarding invalid document base64",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      cipcDocument: { filename: "cipc-smoke.pdf", mime: "application/pdf", base64: "not-valid-base64===" },
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding invalid document base64"),
  },
  {
    name: "onboarding settlement fields required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      paystackConnectRequested: true,
      settlementBankName: "",
      settlementAccountName: "",
      settlementAccountNumber: "",
      bankProofDocument: documentPayload("bank-proof-smoke.pdf"),
      bankProofFreshnessConfirmed: true,
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding settlement fields required"),
  },
  {
    name: "onboarding bank proof required for settlement",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      paystackConnectRequested: true,
      settlementBankName: "FNB",
      settlementAccountName: "ChurPay Public Onboarding Guard Church",
      settlementAccountNumber: "1234567890",
      bankProofDocument: null,
      bankProofFreshnessConfirmed: true,
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding bank proof required for settlement"),
  },
  {
    name: "onboarding bank proof freshness required",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      paystackConnectRequested: true,
      settlementBankName: "FNB",
      settlementAccountName: "ChurPay Public Onboarding Guard Church",
      settlementAccountNumber: "1234567890",
      bankProofDocument: documentPayload("bank-proof-smoke.pdf"),
      bankProofFreshnessConfirmed: false,
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding bank proof freshness required"),
  },
  {
    name: "onboarding invalid settlement branch",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      paystackConnectRequested: true,
      settlementBankName: "FNB",
      settlementAccountName: "ChurPay Public Onboarding Guard Church",
      settlementAccountNumber: "1234567890",
      settlementBranchCode: "abc",
      bankProofDocument: documentPayload("bank-proof-smoke.pdf"),
      bankProofFreshnessConfirmed: true,
    }),
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding invalid settlement branch"),
  },
  {
    name: "onboarding settlement account mismatch",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildValidLookingPayload({
      paystackConnectRequested: true,
      settlementBankName: "FNB",
      settlementAccountName: "Unrelated Trading Account",
      settlementAccountNumber: "1234567890",
      settlementBranchCode: "250655",
      bankProofDocument: documentPayload("bank-proof-smoke.pdf"),
      bankProofFreshnessConfirmed: true,
    }),
    expectedStatus: 409,
    assert(json) {
      assertError(json, "onboarding settlement account mismatch");
      if (normalize(json.code) !== "SETTLEMENT_ACCOUNT_NAME_MISMATCH") {
        throw new Error(`settlement account mismatch code was ${json.code || "(missing)"}`);
      }
    },
  },
  {
    name: "onboarding get invalid request id",
    path: "/api/public/church-onboarding/not-a-uuid",
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding get invalid request id"),
  },
  {
    name: "onboarding get unknown request id",
    path: `/api/public/church-onboarding/${UNKNOWN_UUID}`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "onboarding get unknown request id"),
  },
  {
    name: "onboarding verify invalid request id",
    path: "/api/public/church-onboarding/not-a-uuid/verify-email",
    method: "POST",
    body: { code: "123456" },
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding verify invalid request id"),
  },
  {
    name: "onboarding verify missing code",
    path: `/api/public/church-onboarding/${UNKNOWN_UUID}/verify-email`,
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding verify missing code"),
  },
  {
    name: "onboarding verify unknown request id",
    path: `/api/public/church-onboarding/${UNKNOWN_UUID}/verify-email`,
    method: "POST",
    body: { code: "123456" },
    expectedStatus: 404,
    assert: (json) => assertError(json, "onboarding verify unknown request id"),
  },
  {
    name: "onboarding verify get invalid request id",
    path: "/api/public/church-onboarding/not-a-uuid/verify-email?code=123456",
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding verify get invalid request id"),
  },
  {
    name: "onboarding verify get missing code",
    path: `/api/public/church-onboarding/${UNKNOWN_UUID}/verify-email`,
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding verify get missing code"),
  },
  {
    name: "onboarding resend invalid request id",
    path: "/api/public/church-onboarding/not-a-uuid/resend-verification",
    method: "POST",
    body: {},
    expectedStatus: 400,
    assert: (json) => assertError(json, "onboarding resend invalid request id"),
  },
  {
    name: "onboarding resend unknown request id",
    path: `/api/public/church-onboarding/${UNKNOWN_UUID}/resend-verification`,
    method: "POST",
    body: {},
    expectedStatus: 404,
    assert: (json) => assertError(json, "onboarding resend unknown request id"),
  },
];

for (const check of checks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

if (failed) {
  console.error("[smoke:public-onboarding-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-onboarding-guards-read] OK (${checks.length} checks)`);
