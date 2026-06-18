#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PAYROLL_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PAYROLL_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const REQUIRE_PAYROLL = parseBool(process.env.PAYROLL_SMOKE_REQUIRE_PAYROLL, false);
const CURRENT_TAX_YEAR = Number(process.env.PAYROLL_SMOKE_TAX_YEAR || 2027);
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

let payrollRuns = [];
let payrollRunDetail = null;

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

function isUuid(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(normalize(value));
}

function isPayrollUnavailable(response, expectedStatus) {
  if (REQUIRE_PAYROLL) return false;
  if ([403, 503].includes(response.status)) return true;
  return response.status === 404 && expectedStatus !== 404;
}

function assertPayrollEmployee(row, label) {
  assertObject(row, `${label} employee row was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.fullName, `${label} missing fullName`);
  assertString(row.payType, `${label} missing payType`);
  assertString(row.status, `${label} missing status`);
  assertNumberLike(row.baseSalary, `${label} baseSalary was not numeric`);
}

function assertPayrollRun(row, label) {
  assertObject(row, `${label} payroll run was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.status, `${label} missing status`);
  assertString(row.periodStart, `${label} missing periodStart`);
  assertString(row.periodEnd, `${label} missing periodEnd`);
  assertString(row.payDate, `${label} missing payDate`);
  for (const key of ["taxYear", "grossTotal", "deductionTotal", "netTotal", "payeTotal", "employeeUifTotal", "employerUifTotal", "sdlTotal", "employerCostTotal"]) {
    assertNumberLike(row[key], `${label} ${key} was not numeric`);
  }
}

function assertPayrollItem(row, label) {
  assertObject(row, `${label} payroll item was not an object`);
  assertString(row.id, `${label} missing id`);
  assertString(row.employeeName, `${label} missing employeeName`);
  for (const key of ["grossPay", "deductions", "taxablePay", "paye", "employeeUif", "employerUif", "sdl", "employerCost", "netPay"]) {
    assertNumberLike(row[key], `${label} ${key} was not numeric`);
  }
}

async function runJsonCheck({
  name,
  path,
  token,
  method = "GET",
  body,
  expectedStatus = 200,
  optionalPayroll = false,
  assert,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
  if (optionalPayroll && isPayrollUnavailable(response, expectedStatus)) {
    let reason = text;
    try {
      const json = parseJson(text, name);
      reason = json?.code || json?.error || reason;
    } catch {
      // Plain text fallback is enough for skip logging.
    }
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(reason || "payroll unavailable")}`);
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

async function runTextCheck({
  name,
  path,
  token,
  method = "GET",
  body,
  accept = "text/plain",
  expectedStatus = 200,
  contentType,
  includes = [],
  optionalPayroll = false,
}) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody, accept });
  if (optionalPayroll && isPayrollUnavailable(response, expectedStatus)) {
    console.log(`[skip] ${name} HTTP ${response.status}: ${compact(text || "payroll unavailable")}`);
    return null;
  }
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  if (contentType) assertContentType(response, contentType, name);
  for (const fragment of includes) {
    if (!text.includes(fragment)) throw new Error(`${name} response missing ${JSON.stringify(fragment)}: ${compact(text)}`);
  }
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return text;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:payroll-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!MEMBER_TOKEN) {
  console.error("[smoke:payroll-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

const jsonChecks = [
  {
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      assertObject(json.profile, "admin auth/me missing profile object");
      const role = normalize(json.profile.role).toLowerCase();
      if (!["admin", "super"].includes(role)) throw new Error(`admin auth/me returned unexpected role ${role || "(missing)"}`);
      assertString(json.profile.churchId, "admin auth/me missing profile.churchId");
    },
  },
  {
    name: "member blocked from payroll",
    path: "/api/admin/payroll",
    token: MEMBER_TOKEN,
    expectedStatus: 403,
    assert(json) {
      assertString(json.error, "member payroll denial missing error");
    },
  },
  {
    name: "payroll member options",
    path: "/api/admin/payroll/member-options?limit=10",
    token: ADMIN_TOKEN,
    optionalPayroll: true,
    assert(json) {
      if (json.ok !== true) throw new Error("payroll member options ok was not true");
      assertArray(json.members, "payroll member options missing members array");
      assertObject(json.meta, "payroll member options missing meta object");
      assertNumberLike(json.meta.returned, "payroll member options meta.returned was not numeric");
    },
  },
  {
    name: "payroll dashboard",
    path: "/api/admin/payroll",
    token: ADMIN_TOKEN,
    optionalPayroll: true,
    assert(json) {
      if (json.ok !== true) throw new Error("payroll dashboard ok was not true");
      assertArray(json.employees, "payroll dashboard missing employees array");
      assertArray(json.runs, "payroll dashboard missing runs array");
      assertObject(json.summary, "payroll dashboard missing summary object");
      for (const key of ["activeEmployees", "grossThisMonth", "netThisMonth", "draftRuns", "approvedRuns"]) {
        assertNumberLike(json.summary[key], `payroll dashboard summary.${key} was not numeric`);
      }
      json.employees.slice(0, 3).forEach((row, index) => assertPayrollEmployee(row, `payroll employees[${index}]`));
      json.runs.slice(0, 3).forEach((row, index) => assertPayrollRun(row, `payroll runs[${index}]`));
      payrollRuns = json.runs;
    },
  },
  {
    name: "employee create rejects missing name",
    path: "/api/admin/payroll/employees",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "missing employee name response missing error");
    },
  },
  {
    name: "employee update rejects invalid id",
    path: "/api/admin/payroll/employees/not-a-uuid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "invalid employee id response missing error");
    },
  },
  {
    name: "employee update handles unknown id",
    path: `/api/admin/payroll/employees/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 404,
    body: { fullName: "Smoke Unknown Employee", baseSalary: 0 },
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "unknown employee response missing error");
    },
  },
  {
    name: "payroll run create rejects reversed period",
    path: "/api/admin/payroll/runs",
    token: ADMIN_TOKEN,
    method: "POST",
    expectedStatus: 400,
    body: {
      title: "Smoke no-write payroll guard",
      periodStart: "2026-02-10",
      periodEnd: "2026-01-01",
      payDate: "2026-02-28",
      items: [{ employeeName: "Smoke Guard", grossPay: 1 }],
    },
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "reversed payroll period response missing error");
    },
  },
  {
    name: "payroll run detail rejects invalid id",
    path: "/api/admin/payroll/runs/not-a-uuid",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "invalid run detail response missing error");
    },
  },
  {
    name: "payroll run detail handles unknown id",
    path: `/api/admin/payroll/runs/${UNKNOWN_UUID}`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "unknown run detail response missing error");
    },
  },
  {
    name: "payroll run approve rejects invalid id",
    path: "/api/admin/payroll/runs/not-a-uuid/approve",
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "invalid approve response missing error");
    },
  },
  {
    name: "payroll run approve handles unknown id",
    path: `/api/admin/payroll/runs/${UNKNOWN_UUID}/approve`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 404,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "unknown approve response missing error");
    },
  },
  {
    name: "payroll run mark-paid rejects invalid id",
    path: "/api/admin/payroll/runs/not-a-uuid/mark-paid",
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 400,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "invalid mark-paid response missing error");
    },
  },
  {
    name: "payroll run mark-paid handles unknown id",
    path: `/api/admin/payroll/runs/${UNKNOWN_UUID}/mark-paid`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    expectedStatus: 404,
    body: {},
    optionalPayroll: true,
    assert(json) {
      assertString(json.error, "unknown mark-paid response missing error");
    },
  },
];

const textChecks = [
  {
    name: "tax certificates csv export",
    path: `/api/admin/payroll/tax-certificates/export.csv?taxYear=${CURRENT_TAX_YEAR}`,
    token: ADMIN_TOKEN,
    accept: "text/csv",
    contentType: "text/csv",
    includes: ["certificate_type,certificate_number,employee_name,tax_year,income_3601,taxable_income,paye_4102,uif_4141"],
    optionalPayroll: true,
  },
  {
    name: "payslip print rejects invalid ids",
    path: "/api/admin/payroll/runs/not-a-uuid/payslips/not-a-uuid/print",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    includes: ["Invalid payslip"],
    optionalPayroll: true,
  },
  {
    name: "bank batch rejects invalid run",
    path: "/api/admin/payroll/runs/not-a-uuid/bank-batch.csv",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    includes: ["Invalid payroll run"],
    optionalPayroll: true,
  },
  {
    name: "bank batch handles unknown run",
    path: `/api/admin/payroll/runs/${UNKNOWN_UUID}/bank-batch.csv`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    includes: ["Payroll run was not found"],
    optionalPayroll: true,
  },
  {
    name: "emp201 export rejects invalid id",
    path: "/api/admin/payroll/emp201/not-a-uuid/export.csv",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    includes: ["Invalid EMP201"],
    optionalPayroll: true,
  },
  {
    name: "emp201 export handles unknown id",
    path: `/api/admin/payroll/emp201/${UNKNOWN_UUID}/export.csv`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    includes: ["EMP201 was not found"],
    optionalPayroll: true,
  },
  {
    name: "tax certificate print rejects invalid id",
    path: "/api/admin/payroll/tax-certificates/not-a-uuid/print",
    token: ADMIN_TOKEN,
    expectedStatus: 400,
    includes: ["Invalid certificate"],
    optionalPayroll: true,
  },
  {
    name: "tax certificate print handles unknown id",
    path: `/api/admin/payroll/tax-certificates/${UNKNOWN_UUID}/print`,
    token: ADMIN_TOKEN,
    expectedStatus: 404,
    includes: ["Certificate was not found"],
    optionalPayroll: true,
  },
];

let failed = false;
console.log(`[smoke:payroll-read] base_url=${BASE_URL}`);

for (const check of jsonChecks) {
  try {
    await runJsonCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

for (const check of textChecks) {
  try {
    await runTextCheck(check);
  } catch (err) {
    failed = true;
    console.error(`[fail] ${check.name}: ${err?.message || err}`);
  }
}

const runForDetail = payrollRuns.find((row) => isUuid(row?.id));
if (runForDetail) {
  try {
    const json = await runJsonCheck({
      name: "payroll run detail",
      path: `/api/admin/payroll/runs/${encodeURIComponent(runForDetail.id)}`,
      token: ADMIN_TOKEN,
      optionalPayroll: true,
      assert(responseJson) {
        if (responseJson.ok !== true) throw new Error("payroll run detail ok was not true");
        assertObject(responseJson.run, "payroll run detail missing run object");
        assertPayrollRun(responseJson.run, "payroll run detail");
        assertArray(responseJson.run.items, "payroll run detail missing items array");
        responseJson.run.items.slice(0, 3).forEach((row, index) => assertPayrollItem(row, `payroll run detail items[${index}]`));
      },
    });
    payrollRunDetail = json?.run || null;
  } catch (err) {
    failed = true;
    console.error(`[fail] payroll run detail: ${err?.message || err}`);
  }
} else {
  console.log("[skip] payroll run detail: no matching production data");
}

const itemForPayslip = payrollRunDetail?.items?.find((row) => isUuid(row?.id));
if (payrollRunDetail?.id && itemForPayslip?.id) {
  try {
    await runTextCheck({
      name: "payslip print",
      path: `/api/admin/payroll/runs/${encodeURIComponent(payrollRunDetail.id)}/payslips/${encodeURIComponent(itemForPayslip.id)}/print`,
      token: ADMIN_TOKEN,
      accept: "text/html",
      contentType: "text/html",
      includes: ["Payslip", "Gross pay", "Net pay"],
      optionalPayroll: true,
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] payslip print: ${err?.message || err}`);
  }
} else {
  console.log("[skip] payslip print: no matching production item");
}

if (payrollRunDetail?.id) {
  try {
    await runTextCheck({
      name: "bank batch csv export",
      path: `/api/admin/payroll/runs/${encodeURIComponent(payrollRunDetail.id)}/bank-batch.csv`,
      token: ADMIN_TOKEN,
      accept: "text/csv",
      contentType: "text/csv",
      includes: ["employee_name,account_holder,bank_name,branch_code,account_number,account_type,amount,reference"],
      optionalPayroll: true,
    });
  } catch (err) {
    failed = true;
    console.error(`[fail] bank batch csv export: ${err?.message || err}`);
  }
} else {
  console.log("[skip] bank batch csv export: no matching production run");
}

if (failed) {
  console.error("[smoke:payroll-read] FAILED");
  process.exit(1);
}

console.log(
  `[smoke:payroll-read] COMPLETE runs=${payrollRuns.length} detail=${payrollRunDetail?.id ? "yes" : "no"}`
);
