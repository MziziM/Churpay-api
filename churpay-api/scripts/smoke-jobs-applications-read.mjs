#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.JOBS_APPLICATIONS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.JOBS_APPLICATIONS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.JOBS_APPLICATIONS_SMOKE_WRITE, true);

const ADMIN_TOKEN = readToken({
  envName: "ADMIN_TOKEN",
  fileEnvName: "ADMIN_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-admin-token", "/root/.admin_token"],
});
const SUPER_TOKEN = readToken({
  envName: "SUPER_TOKEN",
  fileEnvName: "SUPER_TOKEN_FILE",
  defaultFiles: ["/tmp/churpay-super-token", "/root/.super_token"],
});

const stamp = normalize(process.env.JOBS_APPLICATIONS_SMOKE_STAMP) || String(Date.now());
const shortStamp = stamp.replace(/[^0-9A-Za-z]/g, "").slice(-8) || "00000000";
const jobTitle = `ChurPay Smoke Jobs ${shortStamp} Volunteer Coordinator`;
const applicationEmail = `smoke-${shortStamp.toLowerCase()}-jobs@example.com`;
const applicantEmail = `candidate-${shortStamp.toLowerCase()}@example.com`;
const cvBase64 = Buffer.from(
  "%PDF-1.4\n% ChurPay smoke CV\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n",
  "utf8"
).toString("base64");

let createdJobId = "";
let createdJobSlug = "";
let createdApplicationId = "";
let createdJobDeleted = false;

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

function futureIsoDate(daysAhead = 30) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + daysAhead);
  return date.toISOString();
}

function cvDocument() {
  return {
    filename: `smoke-cv-${shortStamp}.pdf`,
    mime: "application/pdf",
    base64: cvBase64,
  };
}

function assertJob(job, label) {
  assertObject(job, `${label} missing job object`);
  assertString(job.id, `${label} missing job.id`);
  assertString(job.title, `${label} missing title`);
  assertString(job.slug, `${label} missing slug`);
  assertString(job.employmentType, `${label} missing employmentType`);
  assertString(job.status, `${label} missing status`);
}

function assertApplication(application, label) {
  assertObject(application, `${label} missing application object`);
  assertString(application.id, `${label} missing application.id`);
  assertString(application.jobId, `${label} missing jobId`);
  assertString(application.fullName, `${label} missing fullName`);
  assertString(application.email, `${label} missing email`);
  assertString(application.cvFilename, `${label} missing cvFilename`);
  assertString(application.cvMime, `${label} missing cvMime`);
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

async function runBinaryCheck({ name, path, token = "", expectedStatus = 200, expectedContentType, assert }) {
  const { response, bytes } = await binaryRequest(path, token, { accept: expectedContentType || "*/*" });
  if (response.status !== expectedStatus) {
    throw new Error(`${name} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(bytes.toString("utf8"))}`);
  }
  if (expectedContentType) assertContentType(response, expectedContentType, name);
  if (!bytes.length) throw new Error(`${name} returned an empty file`);
  if (assert) assert({ response, bytes });
  console.log(`[pass] ${name} HTTP ${response.status}`);
  return bytes;
}

async function deleteCreatedJob() {
  if (!createdJobId || createdJobDeleted) return;
  const jobId = createdJobId;
  try {
    await runJsonCheck({
      name: "cleanup delete temporary job advert",
      path: `/api/super/jobs/${encodeURIComponent(jobId)}`,
      token: SUPER_TOKEN,
      method: "DELETE",
      assert(json) {
        if (json.ok !== true) throw new Error("job cleanup ok was not true");
      },
    });
    createdJobDeleted = true;
  } catch (err) {
    if (String(err?.message || "").includes("HTTP 404")) {
      createdJobDeleted = true;
      console.log("[skip] cleanup delete temporary job advert HTTP 404: already deleted");
      return;
    }
    throw err;
  }
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:jobs-applications-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!SUPER_TOKEN) {
  console.error("[smoke:jobs-applications-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
let adminChurchId = "";
console.log(`[smoke:jobs-applications-read] base_url=${BASE_URL}`);

try {
  const adminProfile = await runJsonCheck({
    name: "admin auth/me",
    path: "/api/auth/me",
    token: ADMIN_TOKEN,
    assert(json) {
      const role = normalize(json?.profile?.role).toLowerCase();
      if (!["admin", "super"].includes(role)) throw new Error(`admin auth/me role was ${role || "(missing)"}`);
      assertString(json?.profile?.churchId, "admin auth/me missing churchId");
    },
  });
  adminChurchId = adminProfile.profile.churchId;

  await runJsonCheck({
    name: "super me",
    path: "/api/super/me",
    token: SUPER_TOKEN,
    assert(json) {
      if (normalize(json?.profile?.role).toLowerCase() !== "super") throw new Error("super me role was not super");
      if (normalize(json?.profile?.superRole).toUpperCase() !== "OWNER") {
        throw new Error(`super me superRole was ${json?.profile?.superRole || "(missing)"}, expected OWNER`);
      }
    },
  });

  await runJsonCheck({
    name: "admin jobs list",
    path: "/api/admin/jobs",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.jobs, "admin jobs list jobs was not an array");
    },
  });

  await runJsonCheck({
    name: "admin job applications list",
    path: "/api/admin/jobs/applications?limit=5",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.applications, "admin job applications list applications was not an array");
    },
  });

  if (RUN_WRITE_CYCLE) {
    const created = await runJsonCheck({
      name: "admin create draft job advert",
      path: "/api/admin/jobs",
      token: ADMIN_TOKEN,
      method: "POST",
      body: {
        title: jobTitle,
        description: "Coordinate volunteer teams for a ChurPay smoke-test role.",
        summary: "Smoke-test role for the church jobs workflow.",
        requirements: "Good communication, reliability, and a heart for serving.",
        employmentType: "VOLUNTEER",
        location: "Johannesburg, South Africa",
        department: "Operations",
        applicationEmail,
        expiresAt: futureIsoDate(30),
      },
      expectedStatus: 201,
      assert(json) {
        assertJob(json.job, "admin create job");
        if (json.job.title !== jobTitle) throw new Error(`admin create job title was ${json.job.title}`);
        if (json.job.status !== "DRAFT") throw new Error(`admin create job status was ${json.job.status}`);
        if (json.job.churchId !== adminChurchId) throw new Error("admin create job churchId did not match admin church");
      },
    });
    createdJobId = created.job.id;
    createdJobSlug = created.job.slug;

    await runJsonCheck({
      name: "public draft job hidden",
      path: `/api/public/jobs/${encodeURIComponent(createdJobSlug)}`,
      expectedStatus: 404,
      assert(json) {
        if (!compact(json.error).toLowerCase().includes("not found")) throw new Error(`unexpected draft visibility response: ${compact(json.error)}`);
      },
    });

    await runJsonCheck({
      name: "super jobs list draft search",
      path: `/api/super/jobs?search=${encodeURIComponent(jobTitle)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.jobs, "super jobs list jobs was not an array");
        const match = json.jobs.find((job) => job.id === createdJobId);
        if (!match) throw new Error("super jobs list did not include created draft job");
        assertJob(match, "super jobs list match");
      },
    });

    await runJsonCheck({
      name: "super publish church job advert",
      path: `/api/super/jobs/${encodeURIComponent(createdJobId)}`,
      token: SUPER_TOKEN,
      method: "PATCH",
      body: { status: "PUBLISHED" },
      assert(json) {
        assertJob(json.job, "super publish job");
        if (json.job.id !== createdJobId) throw new Error("super publish returned unexpected job");
        if (json.job.status !== "PUBLISHED") throw new Error(`super publish status was ${json.job.status}`);
        if (!json.job.publishedAt) throw new Error("super publish missing publishedAt");
      },
    });

    await runJsonCheck({
      name: "public jobs list includes published job",
      path: `/api/public/jobs?search=${encodeURIComponent(jobTitle)}&employmentType=VOLUNTEER&limit=5`,
      assert(json) {
        assertArray(json.jobs, "public jobs list jobs was not an array");
        assertObject(json.meta, "public jobs list missing meta");
        assertNumberLike(json.meta.returned, "public jobs list meta.returned was not numeric");
        const match = json.jobs.find((job) => job.id === createdJobId);
        if (!match) throw new Error("public jobs list did not include published job");
        assertString(match.slug, "public jobs list match missing slug");
      },
    });

    await runJsonCheck({
      name: "public job detail",
      path: `/api/public/jobs/${encodeURIComponent(createdJobSlug)}`,
      assert(json) {
        assertObject(json.job, "public job detail missing job");
        if (json.job.id !== createdJobId) throw new Error("public job detail returned unexpected job");
        if (json.job.title !== jobTitle) throw new Error(`public job detail title was ${json.job.title}`);
      },
    });

    await runJsonCheck({
      name: "public job application cv-required guard",
      path: `/api/public/jobs/${encodeURIComponent(createdJobSlug)}/apply`,
      method: "POST",
      body: {
        fullName: "Smoke Candidate",
        email: applicantEmail,
      },
      expectedStatus: 400,
      assert(json) {
        if (!compact(json.error).includes("cvDocument")) throw new Error(`unexpected CV guard: ${compact(json.error)}`);
      },
    });

    const application = await runJsonCheck({
      name: "public submit job application",
      path: `/api/public/jobs/${encodeURIComponent(createdJobSlug)}/apply`,
      method: "POST",
      body: {
        fullName: "Smoke Candidate",
        email: applicantEmail,
        phone: "0650000003",
        message: "Automated smoke-test application. Please ignore.",
        cvDocument: cvDocument(),
      },
      expectedStatus: 201,
      assert(json) {
        if (json.ok !== true) throw new Error("public job application ok was not true");
        assertString(json?.data?.id, "public job application missing data.id");
        if (json.data.status !== "submitted") throw new Error(`public job application status was ${json.data.status}`);
      },
    });
    createdApplicationId = application.data.id;

    await runJsonCheck({
      name: "admin job applications includes submitted application",
      path: `/api/admin/jobs/applications?jobId=${encodeURIComponent(createdJobId)}&limit=5`,
      token: ADMIN_TOKEN,
      assert(json) {
        assertArray(json.applications, "admin job applications applications was not an array");
        const match = json.applications.find((item) => item.id === createdApplicationId);
        if (!match) throw new Error("admin job applications did not include submitted application");
        assertApplication(match, "admin job application match");
        if (match.email !== applicantEmail) throw new Error(`admin job application email was ${match.email}`);
        if (match.cvMime !== "application/pdf") throw new Error(`admin job application cvMime was ${match.cvMime}`);
      },
    });

    await runBinaryCheck({
      name: "admin job application CV download",
      path: `/api/admin/jobs/applications/${encodeURIComponent(createdApplicationId)}/cv`,
      token: ADMIN_TOKEN,
      expectedContentType: "application/pdf",
      assert({ response, bytes }) {
        const disposition = response.headers.get("content-disposition") || "";
        if (!disposition.toLowerCase().includes("attachment")) throw new Error("admin CV download missing attachment disposition");
        if (bytes.length < 20) throw new Error("admin CV download was too small");
      },
    });

    await runJsonCheck({
      name: "admin jobs list application count updated",
      path: "/api/admin/jobs",
      token: ADMIN_TOKEN,
      assert(json) {
        assertArray(json.jobs, "admin jobs list jobs was not an array");
        const match = json.jobs.find((job) => job.id === createdJobId);
        if (!match) throw new Error("admin jobs list did not include created job");
        assertNumberLike(match.applicationCount, "admin jobs list applicationCount was not numeric");
        if (Number(match.applicationCount) < 1) throw new Error(`admin jobs list applicationCount was ${match.applicationCount}`);
      },
    });

    await runJsonCheck({
      name: "admin close church job advert",
      path: `/api/admin/jobs/${encodeURIComponent(createdJobId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: { action: "CLOSE" },
      assert(json) {
        assertJob(json.job, "admin close job");
        if (json.job.status !== "CLOSED") throw new Error(`admin close job status was ${json.job.status}`);
      },
    });

    await runJsonCheck({
      name: "public closed job hidden",
      path: `/api/public/jobs/${encodeURIComponent(createdJobSlug)}`,
      expectedStatus: 404,
      assert(json) {
        if (!compact(json.error).toLowerCase().includes("not found")) throw new Error(`unexpected closed visibility response: ${compact(json.error)}`);
      },
    });

    await deleteCreatedJob();

    await runJsonCheck({
      name: "super job detail cleanup not found",
      path: `/api/super/jobs?search=${encodeURIComponent(jobTitle)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.jobs, "super cleanup jobs was not an array");
        const match = json.jobs.find((job) => job.id === createdJobId);
        if (match) throw new Error("deleted job was still returned by super jobs search");
      },
    });
  } else {
    console.log("[skip] jobs applications write cycle disabled");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdJobId && !createdJobDeleted) {
    try {
      await deleteCreatedJob();
    } catch (err) {
      failed = true;
      console.error(`[fail] cleanup temporary job advert ${createdJobId}: ${err?.message || err}`);
    }
  }
}

if (failed) {
  process.exit(1);
}

console.log("[smoke:jobs-applications-read] all checks passed");
