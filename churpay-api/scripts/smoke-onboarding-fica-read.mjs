#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.ONBOARDING_FICA_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.ONBOARDING_FICA_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.ONBOARDING_FICA_SMOKE_WRITE, true);

const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
});

const stamp = normalize(process.env.ONBOARDING_FICA_SMOKE_STAMP) || String(Date.now());
const shortStamp = stamp.replace(/[^0-9A-Za-z]/g, "").slice(-8) || "00000000";
const churchName = `ChurPay Smoke FICA ${shortStamp} Church`;
const adminEmail = `smoke-${shortStamp.toLowerCase()}-admin@example.com`;
const contactEmail = `smoke-${shortStamp.toLowerCase()}-contact@example.com`;
const pastorEmail = `smoke-${shortStamp.toLowerCase()}-pastor@example.com`;
const requestedJoinCode = `SMKFICA-${shortStamp.toUpperCase()}`;

const smallPdfBase64 = Buffer.from(
  "%PDF-1.4\n% ChurPay smoke document\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n",
  "utf8"
).toString("base64");
const onePixelPngBase64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/p9sAAAAASUVORK5CYII=";

let createdRequestId = "";
let createdRequestRejected = false;
let createdRequestDeleted = false;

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

function buildUrl(path, params = {}) {
  const url = new URL(path, `${BASE_URL}/`);
  for (const [key, value] of Object.entries(params)) {
    const normalized = normalize(value);
    if (normalized) url.searchParams.set(key, normalized);
  }
  return url.toString();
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

async function binaryRequest(path, token = "", { accept = "*/*" } = {}) {
  const headers = { accept };
  if (normalize(token)) headers.authorization = `Bearer ${token}`;
  const response = await fetchWithTimeout(buildUrl(path), { headers });
  const bytes = Buffer.from(await response.arrayBuffer());
  return { response, bytes };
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

function documentPayload(filename, mime = "application/pdf") {
  return {
    filename,
    mime,
    base64: mime === "image/png" ? onePixelPngBase64 : smallPdfBase64,
  };
}

function buildOnboardingPayload(overrides = {}) {
  const accountNumberSuffix = shortStamp.replace(/\D/g, "").slice(-4).padStart(4, "0");
  return {
    churchName,
    churchAddressLine1: "12 Smoke Audit Street",
    churchAddressLine2: "Compliance Office",
    churchCity: "Johannesburg",
    churchProvince: "Gauteng",
    churchPostalCode: "2001",
    churchCountry: "South Africa",
    churchContactName: "Smoke Compliance Desk",
    churchContactPhone: "0650000000",
    churchContactEmail: contactEmail,
    pastorFullName: "Smoke Pastor",
    pastorPhone: "0650000001",
    pastorEmail,
    requestedJoinCode,
    adminFullName: "Smoke Admin",
    adminPhone: "0650000002",
    adminEmail,
    adminEmailConfirm: adminEmail,
    adminPassword: `SmokePass!${shortStamp}`,
    adminPasswordConfirm: `SmokePass!${shortStamp}`,
    churchSizeCategory: "100_499",
    subscriptionPlanCode: "GROWTH_MONTHLY",
    paymentProvider: "paystack",
    paystackConnectRequested: true,
    settlementBankName: "FNB",
    settlementAccountName: churchName,
    settlementAccountNumber: `123456${accountNumberSuffix}`,
    settlementBranchCode: "250655",
    settlementAccountType: "Current",
    acceptTerms: true,
    acceptCookies: true,
    bankProofFreshnessConfirmed: true,
    representativeAuthorityType: "authorized_by_resolution",
    representativeAuthorityConfirmed: true,
    cipcDocument: documentPayload("cipc-smoke.pdf"),
    bankProofDocument: documentPayload("bank-proof-smoke.pdf"),
    representativeIdDocument: documentPayload("representative-id-smoke.pdf"),
    proofOfAddressDocument: documentPayload("proof-of-address-smoke.pdf"),
    representativeAuthorizationDocument: documentPayload("church-resolution-smoke.pdf"),
    churchLogoDocument: documentPayload("church-logo-smoke.png", "image/png"),
    launchFunds: ["general", "tithe", "building"],
    ...overrides,
  };
}

function assertMeta(meta, label) {
  assertObject(meta, `${label} missing meta object`);
  if (Object.prototype.hasOwnProperty.call(meta, "returned")) {
    assertNumberLike(meta.returned, `${label} meta.returned was not numeric`);
  }
  if (Object.prototype.hasOwnProperty.call(meta, "count")) {
    assertNumberLike(meta.count, `${label} meta.count was not numeric`);
  }
}

function assertOnboardingRequest(request, label) {
  assertObject(request, `${label} missing request object`);
  assertString(request.id, `${label} missing request.id`);
  assertString(request.churchName, `${label} missing churchName`);
  assertString(request.adminEmail, `${label} missing adminEmail`);
  assertString(request.verificationStatus, `${label} missing verificationStatus`);
  assertString(request.cipcFilename, `${label} missing cipcFilename`);
  assertNumberLike(request.cipcBytes, `${label} cipcBytes was not numeric`);
  assertString(request.bankConfirmationFilename, `${label} missing bankConfirmationFilename`);
  assertNumberLike(request.bankConfirmationBytes, `${label} bankConfirmationBytes was not numeric`);
  assertString(request.representativeIdFilename, `${label} missing representativeIdFilename`);
  assertNumberLike(request.representativeIdBytes, `${label} representativeIdBytes was not numeric`);
  assertString(request.proofOfAddressFilename, `${label} missing proofOfAddressFilename`);
  assertNumberLike(request.proofOfAddressBytes, `${label} proofOfAddressBytes was not numeric`);
  assertString(request.representativeAuthorityType, `${label} missing representativeAuthorityType`);
  assertString(request.representativeAuthorizationFilename, `${label} missing representativeAuthorizationFilename`);
  assertNumberLike(request.representativeAuthorizationBytes, `${label} representativeAuthorizationBytes was not numeric`);
  if (!request.bankProofFreshnessConfirmedAt) throw new Error(`${label} missing bankProofFreshnessConfirmedAt`);
}

function assertBankAccount(account, label) {
  assertObject(account, `${label} missing bank account object`);
  assertString(account.id, `${label} missing bank account id`);
  assertString(account.bankName, `${label} missing bankName`);
  assertString(account.accountName, `${label} missing accountName`);
  assertString(account.accountNumber, `${label} missing accountNumber`);
  assertString(account.verificationStatus, `${label} missing verificationStatus`);
  if (account.isPrimary !== true) throw new Error(`${label} bank account was not primary`);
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

async function runBinaryCheck({ name, path, token = "", expectedStatus = 200, expectedContentType, assert }) {
  const { response, bytes } = await binaryRequest(path, token, { accept: expectedContentType || "*/*" });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(bytes.toString("utf8"))}`);
  }
  if (expectedContentType) assertContentType(response, expectedContentType, name);
  if (!bytes.length) throw new Error(`${name} returned an empty document`);
  if (assert) assert({ response, bytes });
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return bytes;
}

async function rejectCreatedRequest() {
  if (!createdRequestId || createdRequestRejected) return;
  const requestId = createdRequestId;
  await runJsonCheck({
    name: "cleanup reject temporary onboarding request",
    path: `/api/super/church-onboarding/${encodeURIComponent(requestId)}/reject`,
    token: SUPER_TOKEN,
    method: "POST",
    body: { verificationNote: "Automated smoke cleanup" },
    assert(json) {
      assertObject(json.request, "reject cleanup missing request");
      if (json.request.id !== requestId) throw new Error("reject cleanup returned unexpected request");
      if (json.request.verificationStatus !== "rejected") {
        throw new Error(`reject cleanup status was ${json.request.verificationStatus}`);
      }
    },
  });
  createdRequestRejected = true;
}

async function deleteCreatedRequest() {
  if (!createdRequestId || createdRequestDeleted) return;
  const requestId = createdRequestId;
  await runJsonCheck({
    name: "cleanup delete temporary onboarding request",
    path: `/api/super/church-onboarding/${encodeURIComponent(requestId)}?confirm=${encodeURIComponent(requestId)}`,
    token: SUPER_TOKEN,
    method: "DELETE",
    assert(json) {
      if (json.ok !== true) throw new Error("delete cleanup ok was not true");
    },
  });
  createdRequestDeleted = true;
}

if (!SUPER_TOKEN) {
  console.error("[smoke:onboarding-fica-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:onboarding-fica-read] base_url=${BASE_URL}`);

try {
  await runJsonCheck({
    name: "public onboarding join-code suggestion",
    path: `/api/public/church-onboarding/join-code-suggestion?churchName=${encodeURIComponent(churchName)}`,
    assert(json) {
      assertString(json?.data?.suggestedJoinCode, "join-code suggestion missing suggestedJoinCode");
      assertString(json?.data?.prefix, "join-code suggestion missing prefix");
    },
  });

  await runJsonCheck({
    name: "public onboarding required-field guard",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: { churchName },
    expectedStatus: 400,
    assert(json) {
      if (!compact(json.error).includes("adminFullName")) throw new Error(`unexpected required-field guard: ${compact(json.error)}`);
    },
  });

  await runJsonCheck({
    name: "public onboarding settlement account mismatch guard",
    path: "/api/public/church-onboarding",
    method: "POST",
    body: buildOnboardingPayload({
      requestedJoinCode: `${requestedJoinCode}-BAD`,
      adminEmail: `smoke-${shortStamp.toLowerCase()}-mismatch@example.com`,
      adminEmailConfirm: `smoke-${shortStamp.toLowerCase()}-mismatch@example.com`,
      settlementAccountName: "Unrelated Trading Account",
    }),
    expectedStatus: 409,
    assert(json) {
      if (json.code !== "SETTLEMENT_ACCOUNT_NAME_MISMATCH") {
        throw new Error(`unexpected mismatch code: ${json.code || "(missing)"}`);
      }
      assertObject(json.details, "mismatch guard missing details");
    },
  });

  if (RUN_WRITE_CYCLE) {
    const created = await runJsonCheck({
      name: "public onboarding direct-settlement submission",
      path: "/api/public/church-onboarding",
      method: "POST",
      body: buildOnboardingPayload(),
      expectedStatus: 201,
      assert(json) {
        assertString(json?.data?.id, "onboarding create missing data.id");
        if (json.data.verificationStatus !== "pending") {
          throw new Error(`onboarding create status was ${json.data.verificationStatus}`);
        }
        if (json.data.paystackConnectRequested !== true) throw new Error("onboarding create did not request Paystack connect");
        if (json.data.primaryBankName !== "FNB") throw new Error(`onboarding create primaryBankName was ${json.data.primaryBankName}`);
        if (json.data.bankAccountLast4 !== buildOnboardingPayload().settlementAccountNumber.slice(-4)) {
          throw new Error("onboarding create bankAccountLast4 did not match submitted account");
        }
        if (json.data.representativeAuthorityType !== "authorized_by_resolution") {
          throw new Error(`onboarding create representativeAuthorityType was ${json.data.representativeAuthorityType}`);
        }
        assertString(json.data.representativeAuthorizationFilename, "onboarding create missing authorization filename");
        assertObject(json.meta, "onboarding create missing meta");
        if (json.meta.verificationRequired !== true) throw new Error("onboarding create verificationRequired was not true");
        if (json.meta.paymentsActivationRequested !== true) throw new Error("onboarding create paymentsActivationRequested was not true");
      },
    });
    createdRequestId = created.data.id;

    await runJsonCheck({
      name: "super onboarding list search",
      path: `/api/super/church-onboarding?status=pending&search=${encodeURIComponent(adminEmail)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.requests, "onboarding list requests was not an array");
        assertMeta(json.meta, "onboarding list");
        const match = json.requests.find((request) => request.id === createdRequestId);
        if (!match) throw new Error("onboarding list did not include created request");
        assertOnboardingRequest(match, "onboarding list match");
        if (match.bankAccountsCount !== 1) throw new Error(`onboarding list bankAccountsCount was ${match.bankAccountsCount}`);
        if (match.primaryBankName !== "FNB") throw new Error(`onboarding list primaryBankName was ${match.primaryBankName}`);
        if (match.primaryAccountLast4 !== buildOnboardingPayload().settlementAccountNumber.slice(-4)) {
          throw new Error("onboarding list primaryAccountLast4 did not match");
        }
      },
    });

    const detail = await runJsonCheck({
      name: "super onboarding detail",
      path: `/api/super/church-onboarding/${encodeURIComponent(createdRequestId)}`,
      token: SUPER_TOKEN,
      assert(json) {
        assertOnboardingRequest(json.request, "onboarding detail");
        if (json.request.id !== createdRequestId) throw new Error("onboarding detail returned unexpected request");
        if (json.request.adminEmail !== adminEmail) throw new Error(`onboarding detail adminEmail was ${json.request.adminEmail}`);
        if (json.request.adminEmailVerified !== false) throw new Error("onboarding detail adminEmailVerified was not false");
        assertArray(json.request.bankAccounts, "onboarding detail bankAccounts was not an array");
        if (json.request.bankAccounts.length !== 1) throw new Error(`onboarding detail bankAccounts length was ${json.request.bankAccounts.length}`);
        assertBankAccount(json.request.bankAccounts[0], "onboarding detail primary bank account");
      },
    });
    const bankAccountId = detail.request.bankAccounts[0].id;

    for (const [documentType, expectedContentType] of [
      ["cipc", "application/pdf"],
      ["bank", "application/pdf"],
      ["representative-id", "application/pdf"],
      ["proof-of-address", "application/pdf"],
      ["representative-authorization", "application/pdf"],
    ]) {
      await runBinaryCheck({
        name: `super onboarding document ${documentType}`,
        path: `/api/super/church-onboarding/${encodeURIComponent(createdRequestId)}/documents/${documentType}`,
        token: SUPER_TOKEN,
        expectedContentType,
        assert({ response, bytes }) {
          const disposition = response.headers.get("content-disposition") || "";
          if (!disposition.toLowerCase().includes("attachment")) {
            throw new Error(`document ${documentType} missing attachment disposition`);
          }
          if (bytes.length < 20) throw new Error(`document ${documentType} was too small`);
        },
      });
    }

    await runJsonCheck({
      name: "super onboarding approval blocked until email verification",
      path: `/api/super/church-onboarding/${encodeURIComponent(createdRequestId)}/approve`,
      token: SUPER_TOKEN,
      method: "POST",
      body: { verificationNote: "Smoke should not approve unverified onboarding" },
      expectedStatus: 409,
      assert(json) {
        if (json.code !== "ONBOARDING_ADMIN_EMAIL_NOT_VERIFIED") {
          throw new Error(`unexpected approval guard code: ${json.code || "(missing)"}`);
        }
      },
    });

    await runJsonCheck({
      name: "super onboarding bank verification malformed id guard",
      path: `/api/super/church-onboarding/${encodeURIComponent(createdRequestId)}/bank-accounts/not-a-uuid/verify`,
      token: SUPER_TOKEN,
      method: "POST",
      expectedStatus: 400,
      assert(json) {
        const error = compact(json.error).toLowerCase();
        if (!error.includes("valid uuid") && !error.includes("invalid requestid or bankaccountid")) {
          throw new Error(`unexpected malformed bank verification guard: ${compact(json.error)}`);
        }
      },
    });

    await runJsonCheck({
      name: "super onboarding bank verification invalid request guard",
      path: `/api/super/church-onboarding/not-a-uuid/bank-accounts/${encodeURIComponent(bankAccountId)}/verify`,
      token: SUPER_TOKEN,
      method: "POST",
      expectedStatus: 400,
      assert(json) {
        const error = compact(json.error).toLowerCase();
        if (!error.includes("valid uuid") && !error.includes("invalid requestid or bankaccountid")) {
          throw new Error(`unexpected malformed request verification guard: ${compact(json.error)}`);
        }
      },
    });

    await rejectCreatedRequest();
    await deleteCreatedRequest();

    await runJsonCheck({
      name: "super onboarding detail after cleanup",
      path: `/api/super/church-onboarding/${encodeURIComponent(createdRequestId)}`,
      token: SUPER_TOKEN,
      expectedStatus: 404,
      assert(json) {
        if (!compact(json.error).includes("not found")) throw new Error(`unexpected cleanup detail response: ${compact(json.error)}`);
      },
    });
  } else {
    console.log("[skip] public onboarding direct-settlement submission write cycle disabled");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdRequestId && !createdRequestDeleted) {
    try {
      await rejectCreatedRequest();
      await deleteCreatedRequest();
    } catch (err) {
      failed = true;
      console.error(`[fail] cleanup temporary onboarding request ${createdRequestId}: ${err?.message || err}`);
    }
  }
}

if (failed) {
  process.exit(1);
}

console.log("[smoke:onboarding-fica-read] all checks passed");
