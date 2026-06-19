#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.EXPENSE_RECEIPT_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.EXPENSE_RECEIPT_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_ADVANCED = parseBool(process.env.EXPENSE_RECEIPT_GUARDS_SMOKE_REQUIRE_ADVANCED, false);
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

let tempExpenseId = "";
let unexpectedReceiptId = "";
let failed = false;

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

async function requestText(path, { token = "", method = "GET", accept = "application/json", body } = {}) {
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

function assertString(value, message) {
  if (!normalize(value)) throw new Error(message);
}

function assertContentType(response, expected, checkName) {
  const contentType = response.headers.get("content-type") || "";
  if (!contentType.toLowerCase().includes(expected)) {
    throw new Error(`${checkName} returned content-type ${contentType || "(missing)"}, expected ${expected}`);
  }
}

function isOptionalAdvancedUnavailable(response) {
  if (REQUIRE_ADVANCED) return false;
  return [402, 403, 404, 503].includes(response.status);
}

function assertError(json, label) {
  assertString(json.error, `${label} missing error`);
}

async function runJsonCheck({
  name,
  path,
  token = "",
  method = "GET",
  body,
  expectedStatus = 200,
  optionalAdvanced = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  const expectedStatuses = Array.isArray(expectedStatus) ? expectedStatus : [expectedStatus];

  if (optionalAdvanced && !expectedStatuses.includes(response.status) && isOptionalAdvancedUnavailable(response)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "advanced finance unavailable")}`);
    return null;
  }
  if (!expectedStatuses.includes(response.status)) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatuses.join("/")}: ${compact(text)}`);
  }
  assertContentType(response, "application/json", name);
  const json = parseJson(text, name);
  if (assert) assert(json, response.status);
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return json;
}

async function cleanup() {
  if (unexpectedReceiptId && tempExpenseId) {
    try {
      await runJsonCheck({
        name: "cleanup unexpected invalid receipt",
        path: `/api/admin/expenses/${tempExpenseId}/receipts/${unexpectedReceiptId}`,
        token: ADMIN_TOKEN,
        method: "DELETE",
        expectedStatus: [200, 404],
        assert(json) {
          if (!json.ok && !json.error) throw new Error("cleanup receipt response missing ok/error");
        },
      });
    } catch (err) {
      failed = true;
      console.error(`[cleanup-fail] ${err?.message || err}`);
    }
  }
  if (tempExpenseId) {
    try {
      await runJsonCheck({
        name: "cleanup void temporary expense",
        path: `/api/admin/expenses/${tempExpenseId}/void`,
        token: ADMIN_TOKEN,
        method: "POST",
        body: { reason: "Smoke expense receipt guard cleanup" },
        expectedStatus: [200, 404],
        assert(json) {
          if (!json.ok && !json.error) throw new Error("cleanup expense response missing ok/error");
        },
      });
    } catch (err) {
      failed = true;
      console.error(`[cleanup-fail] ${err?.message || err}`);
    }
  }
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:expense-receipt-guards-live] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:expense-receipt-guards-live] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

console.log(`[smoke:expense-receipt-guards-live] base_url=${BASE_URL}`);

try {
  await runJsonCheck({
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile");
      assertString(json.profile.churchId, "admin auth/me missing churchId");
    },
  });

  await runJsonCheck({
    name: "member blocked from expense receipt upload",
    path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts`,
    token: MEMBER_TOKEN,
    method: "POST",
    body: { mimeType: "application/pdf", fileBase64: "JVBERi0xLjQK" },
    expectedStatus: 403,
    assert: (json) => assertError(json, "member blocked from expense receipt upload"),
  });

  const created = await runJsonCheck({
    name: "create temporary expense",
    path: "/api/admin/expenses",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      amount: 1,
      vatAmount: 0,
      category: "Smoke Receipt Guard",
      description: `Temporary smoke expense ${Date.now()}`,
      expenseDate: "2026-06-17",
    },
    expectedStatus: 201,
    optionalAdvanced: true,
    assert(json) {
      assertObject(json.expense, "temporary expense response missing expense");
      assertString(json.expense.id, "temporary expense missing id");
    },
  });

  if (!created) {
    console.log("[smoke:expense-receipt-guards-live] skipped: advanced expense feature unavailable");
  } else {
    tempExpenseId = normalize(created.expense.id);

    await runJsonCheck({
      name: "receipt upload rejects unsupported mime",
      path: `/api/admin/expenses/${tempExpenseId}/receipts`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { mimeType: "text/plain", fileBase64: "aGVsbG8=" },
      expectedStatus: 400,
      optionalAdvanced: true,
      assert: (json) => assertError(json, "receipt unsupported mime"),
    });

    const invalidUpload = await requestText(`/api/admin/expenses/${tempExpenseId}/receipts`, {
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "bad-receipt.pdf", mimeType: "application/pdf", fileBase64: "not-base64###" },
    });
    assertContentType(invalidUpload.response, "application/json", "receipt upload invalid base64");
    const invalidJson = parseJson(invalidUpload.text, "receipt upload invalid base64");
    if (invalidUpload.response.status === 201) {
      unexpectedReceiptId = normalize(invalidJson?.receipt?.id);
      throw new Error(
        `receipt upload invalid base64 created receipt ${unexpectedReceiptId || "(missing id)"}, expected HTTP 400`
      );
    }
    if (invalidUpload.response.status !== 400) {
      throw new Error(`receipt upload invalid base64 returned HTTP ${invalidUpload.response.status}, expected 400: ${compact(invalidUpload.text)}`);
    }
    assertError(invalidJson, "receipt upload invalid base64");
    console.log("[pass] receipt upload rejects invalid base64 HTTP 400");

    await runJsonCheck({
      name: "receipt upload unknown expense",
      path: `/api/admin/expenses/${UNKNOWN_UUID}/receipts`,
      token: ADMIN_TOKEN,
      method: "POST",
      body: { fileName: "receipt.pdf", mimeType: "application/pdf", fileBase64: "JVBERi0xLjQK" },
      expectedStatus: 404,
      optionalAdvanced: true,
      assert: (json) => assertError(json, "receipt upload unknown expense"),
    });
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  await cleanup();
}

if (failed) {
  console.error("[smoke:expense-receipt-guards-live] FAILED");
  process.exit(1);
}

console.log("[smoke:expense-receipt-guards-live] OK");
