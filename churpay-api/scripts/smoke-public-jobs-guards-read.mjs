#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PUBLIC_JOBS_GUARDS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PUBLIC_JOBS_GUARDS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const UNKNOWN_UUID = "00000000-0000-4000-8000-000000000000";
const STAMP = normalize(process.env.PUBLIC_JOBS_GUARDS_STAMP || String(Date.now())).replace(/[^0-9A-Za-z]/g, "").slice(-8) || "00000000";

const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
});

const smallPdfBase64 = Buffer.from(
  "%PDF-1.4\n% ChurPay public jobs guard CV\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n",
  "utf8"
).toString("base64");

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

function assertArray(value, message) {
  if (!Array.isArray(value)) throw new Error(message);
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

async function runJsonCheck({ name, path, token = "", method = "GET", body, expectedStatus = 200, assert }) {
  const resolvedPath = typeof path === "function" ? path() : path;
  const resolvedBody = typeof body === "function" ? body() : body;
  const { response, text } = await requestText(resolvedPath, { token, method, body: resolvedBody });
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

function cvDocument(overrides = {}) {
  return {
    filename: "smoke-cv.pdf",
    mime: "application/pdf",
    base64: smallPdfBase64,
    ...overrides,
  };
}

let failed = false;
let publicJobSlug = "";
let temporaryJobId = "";
let temporaryJobDeleted = false;
console.log(`[smoke:public-jobs-guards-read] base_url=${BASE_URL}`);

const checks = [
  {
    name: "public jobs invalid church id",
    path: "/api/public/jobs?churchId=not-a-uuid",
    expectedStatus: 400,
    assert: (json) => assertError(json, "public jobs invalid church id"),
  },
  {
    name: "public jobs list",
    path: "/api/public/jobs?limit=5",
    assert(json) {
      assertArray(json.jobs, "public jobs list jobs was not an array");
      assertObject(json.meta, "public jobs list missing meta");
      publicJobSlug = normalize(json.jobs.find((job) => normalize(job.slug))?.slug);
    },
  },
  {
    name: "public job unknown slug",
    path: "/api/public/jobs/smoke-missing-job",
    expectedStatus: 404,
    assert: (json) => assertError(json, "public job unknown slug"),
  },
  {
    name: "public job application unknown slug",
    path: "/api/public/jobs/smoke-missing-job/apply",
    method: "POST",
    body: {},
    expectedStatus: 404,
    assert: (json) => assertError(json, "public job application unknown slug"),
  },
  {
    name: "public CV download invalid application id",
    path: "/api/public/job-applications/not-a-uuid/cv?token=smoke",
    expectedStatus: 400,
    assert: (json) => assertError(json, "public CV download invalid application id"),
  },
  {
    name: "public CV download missing token",
    path: `/api/public/job-applications/${UNKNOWN_UUID}/cv`,
    expectedStatus: 400,
    assert: (json) => assertError(json, "public CV download missing token"),
  },
  {
    name: "public CV download unknown application",
    path: `/api/public/job-applications/${UNKNOWN_UUID}/cv?token=smoke`,
    expectedStatus: 404,
    assert: (json) => assertError(json, "public CV download unknown application"),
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

async function createTemporaryPublishedJob() {
  if (!SUPER_TOKEN) {
    console.log("[skip] temporary public job bootstrap: missing SUPER_TOKEN");
    return "";
  }

  const created = await runJsonCheck({
    name: "bootstrap temporary published public job",
    path: "/api/super/jobs",
    token: SUPER_TOKEN,
    method: "POST",
    body: {
      title: `Smoke Public Jobs Guard ${STAMP}`,
      description: "Temporary public job used only for validation guard smoke tests.",
      summary: "Temporary validation guard smoke role.",
      requirements: "No applications should be created by this smoke lane.",
      employmentType: "VOLUNTEER",
      location: "Remote",
      department: "Smoke",
      applicationEmail: `smoke-jobs-${STAMP.toLowerCase()}@example.com`,
      status: "PUBLISHED",
      expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString(),
    },
    expectedStatus: 201,
    assert(json) {
      assertObject(json.job, "temporary job create missing job");
      assertString(json.job.id, "temporary job create missing id");
      assertString(json.job.slug, "temporary job create missing slug");
      if (normalize(json.job.status).toUpperCase() !== "PUBLISHED") {
        throw new Error(`temporary job status was ${json.job.status || "(missing)"}`);
      }
    },
  });
  temporaryJobId = created.job.id;
  return created.job.slug;
}

async function deleteTemporaryJob() {
  if (!temporaryJobId || temporaryJobDeleted) return;
  await runJsonCheck({
    name: "cleanup temporary published public job",
    path: `/api/super/jobs/${encodeURIComponent(temporaryJobId)}`,
    token: SUPER_TOKEN,
    method: "DELETE",
    assert(json) {
      if (json.ok !== true) throw new Error("temporary job cleanup ok was not true");
    },
  });
  temporaryJobDeleted = true;
}

if (!publicJobSlug) {
  try {
    publicJobSlug = await createTemporaryPublishedJob();
  } catch (err) {
    failed = true;
    console.error(`[fail] bootstrap temporary public job: ${err?.message || err}`);
  }
}

if (publicJobSlug) {
  const applicationChecks = [
    {
      name: "public job application missing applicant",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: {},
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application missing applicant"),
    },
    {
      name: "public job application missing cv",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: { fullName: "Smoke Candidate", email: "smoke-candidate@example.com" },
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application missing cv"),
    },
    {
      name: "public job application invalid email",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: { fullName: "Smoke Candidate", email: "not-an-email", cvDocument: cvDocument() },
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application invalid email"),
    },
    {
      name: "public job application invalid cv base64",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: {
        fullName: "Smoke Candidate",
        email: "smoke-candidate@example.com",
        cvDocument: cvDocument({ base64: "not-valid-base64===" }),
      },
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application invalid cv base64"),
    },
    {
      name: "public job application invalid cv mime",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: {
        fullName: "Smoke Candidate",
        email: "smoke-candidate@example.com",
        cvDocument: cvDocument({ mime: "application/octet-stream" }),
      },
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application invalid cv mime"),
    },
    {
      name: "public job application long message",
      path: `/api/public/jobs/${encodeURIComponent(publicJobSlug)}/apply`,
      method: "POST",
      body: {
        fullName: "Smoke Candidate",
        email: "smoke-candidate@example.com",
        message: "x".repeat(4001),
        cvDocument: cvDocument(),
      },
      expectedStatus: 400,
      assert: (json) => assertError(json, "public job application long message"),
    },
  ];

  for (const check of applicationChecks) {
    try {
      await runJsonCheck(check);
    } catch (err) {
      failed = true;
      console.error(`[fail] ${check.name}: ${err?.message || err}`);
    }
  }
} else {
  console.log("[skip] public job application form guards: no published public job available");
}

try {
  await deleteTemporaryJob();
} catch (err) {
  failed = true;
  console.error(`[fail] cleanup temporary public job ${temporaryJobId}: ${err?.message || err}`);
}

if (failed) {
  console.error("[smoke:public-jobs-guards-read] FAILED");
  process.exit(1);
}

console.log(`[smoke:public-jobs-guards-read] OK (${checks.length}${publicJobSlug ? " + 6 application" : ""} checks)`);
