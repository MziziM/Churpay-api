#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.PROJECTS_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.PROJECTS_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.PROJECTS_SMOKE_WRITE, true);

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

const stamp = normalize(process.env.PROJECTS_SMOKE_STAMP) || String(Date.now());
const shortStamp = stamp.replace(/[^0-9A-Za-z]/g, "").slice(-8) || "00000000";
const projectTitle = `ChurPay Smoke Project ${shortStamp}`;
const coverImageUrl = "https://api.churpay.com/favicon.ico";

let adminChurchId = "";
let selectedFundId = "";
let selectedFundCode = "";
let createdProjectId = "";
let createdProjectSlug = "";
let createdProjectArchived = false;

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

function futureIsoDate(daysAhead = 45) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + daysAhead);
  return date.toISOString().slice(0, 10);
}

function projectPayload(overrides = {}) {
  return {
    title: projectTitle,
    summary: "Automated smoke-test project for the project governance workflow.",
    story: "This project is created, approved, archived, and then cleaned by the smoke runner.",
    fundId: selectedFundId,
    coverImageUrl,
    imageUrls: [coverImageUrl],
    targetAmount: 12500,
    endsAt: futureIsoDate(45),
    visibility: "PUBLIC",
    ...overrides,
  };
}

function assertProject(project, label) {
  assertObject(project, `${label} missing project object`);
  assertString(project.id, `${label} missing project.id`);
  assertString(project.title, `${label} missing title`);
  assertString(project.status, `${label} missing status`);
  assertString(project.visibility, `${label} missing visibility`);
  assertNumberLike(project.targetAmount, `${label} targetAmount was not numeric`);
}

function assertReviewedProject(project, label) {
  assertObject(project, `${label} missing project object`);
  assertString(project.id, `${label} missing project.id`);
  assertString(project.title, `${label} missing title`);
  assertString(project.status, `${label} missing status`);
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

async function archiveCreatedProject() {
  if (!createdProjectId || createdProjectArchived) return;
  const projectId = createdProjectId;
  await runJsonCheck({
    name: "cleanup archive temporary project",
    path: `/api/super/projects/${encodeURIComponent(projectId)}`,
    token: SUPER_TOKEN,
    method: "PATCH",
    body: {
      action: "ARCHIVE",
      reviewComment: "Automated smoke cleanup",
      reviewCriteria: { pictures: true, details: true, target: true, fund: true, publicFit: true },
    },
    assert(json) {
      assertReviewedProject(json.project, "project archive cleanup");
      if (json.project.id !== projectId) throw new Error("project archive cleanup returned unexpected project");
      if (json.project.status !== "ARCHIVED") throw new Error(`project archive cleanup status was ${json.project.status}`);
    },
  });
  createdProjectArchived = true;
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:projects-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (!SUPER_TOKEN) {
  console.error("[smoke:projects-read] missing SUPER_TOKEN; set SUPER_TOKEN or SUPER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:projects-read] base_url=${BASE_URL}`);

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
    },
  });

  const funds = await runJsonCheck({
    name: "admin funds",
    path: "/api/funds?churchId=me&includeInactive=1",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.funds, "admin funds was not an array");
      if (!json.funds.length) throw new Error("admin funds returned no funds");
    },
  });
  const activeFund = funds.funds.find((fund) => fund?.active !== false) || funds.funds[0];
  selectedFundId = activeFund.id;
  selectedFundCode = activeFund.code || "";
  assertString(selectedFundId, "selected fund missing id");

  await runJsonCheck({
    name: "admin projects list",
    path: "/api/admin/projects",
    token: ADMIN_TOKEN,
    assert(json) {
      assertArray(json.projects, "admin projects list projects was not an array");
    },
  });

  await runJsonCheck({
    name: "super projects list",
    path: "/api/super/projects?limit=5",
    token: SUPER_TOKEN,
    assert(json) {
      assertArray(json.projects, "super projects list projects was not an array");
      assertObject(json.meta, "super projects list missing meta");
      assertNumberLike(json.meta.returned, "super projects list meta.returned was not numeric");
    },
  });

  await runJsonCheck({
    name: "public projects list",
    path: `/api/public/projects?limit=5&smoke=${encodeURIComponent(shortStamp)}`,
    assert(json) {
      assertArray(json.projects, "public projects list projects was not an array");
      assertObject(json.meta, "public projects list missing meta");
    },
  });

  if (RUN_WRITE_CYCLE) {
    const created = await runJsonCheck({
      name: "admin create pending project",
      path: "/api/admin/projects",
      token: ADMIN_TOKEN,
      method: "POST",
      body: projectPayload(),
      expectedStatus: 201,
      assert(json) {
        assertProject(json.project, "admin create project");
        if (json.project.title !== projectTitle) throw new Error(`admin create project title was ${json.project.title}`);
        if (json.project.status !== "PENDING") throw new Error(`admin create project status was ${json.project.status}`);
        if (json.project.visibility !== "PUBLIC") throw new Error(`admin create project visibility was ${json.project.visibility}`);
        if (json.project.fundId !== selectedFundId) throw new Error("admin create project fundId did not match selected fund");
      },
    });
    createdProjectId = created.project.id;
    createdProjectSlug = created.project.slug || "";

    await runJsonCheck({
      name: "admin edit pending project",
      path: `/api/admin/projects/${encodeURIComponent(createdProjectId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: projectPayload({
        summary: "Edited automated smoke-test project for the project governance workflow.",
        targetAmount: 15000,
      }),
      assert(json) {
        assertProject(json.project, "admin edit project");
        if (json.project.id !== createdProjectId) throw new Error("admin edit project returned unexpected project");
        if (Number(json.project.targetAmount) !== 15000) throw new Error(`admin edit project targetAmount was ${json.project.targetAmount}`);
        if (json.project.status !== "PENDING") throw new Error(`admin edit project status was ${json.project.status}`);
      },
    });

    await runJsonCheck({
      name: "public pending project hidden",
      path: `/api/public/projects?limit=60&smoke=${encodeURIComponent(`${shortStamp}-pending`)}`,
      assert(json) {
        assertArray(json.projects, "public pending project list was not an array");
        const match = json.projects.find((project) => project.id === createdProjectId || project.title === projectTitle);
        if (match) throw new Error("pending project was visible publicly");
      },
    });

    await runJsonCheck({
      name: "super pending projects search",
      path: `/api/super/projects?status=PENDING&search=${encodeURIComponent(projectTitle)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.projects, "super pending projects search projects was not an array");
        const match = json.projects.find((project) => project.id === createdProjectId);
        if (!match) throw new Error("super pending projects search did not include created project");
        assertProject(match, "super pending project match");
        if (match.churchId !== adminChurchId) throw new Error("super pending project churchId did not match admin church");
      },
    });

    await runJsonCheck({
      name: "super approve project",
      path: `/api/super/projects/${encodeURIComponent(createdProjectId)}`,
      token: SUPER_TOKEN,
      method: "PATCH",
      body: {
        action: "APPROVE",
        reviewComment: "Automated smoke approval",
        reviewCriteria: { pictures: true, details: true, target: true, fund: true, publicFit: true },
      },
      assert(json) {
        assertReviewedProject(json.project, "super approve project");
        if (json.project.id !== createdProjectId) throw new Error("super approve project returned unexpected project");
        if (json.project.status !== "APPROVED") throw new Error(`super approve project status was ${json.project.status}`);
        if (!json.project.reviewedAt) throw new Error("super approve project missing reviewedAt");
      },
    });

    await runJsonCheck({
      name: "public approved project visible",
      path: `/api/public/projects?limit=60&smoke=${encodeURIComponent(`${shortStamp}-approved`)}`,
      assert(json) {
        assertArray(json.projects, "public approved project list was not an array");
        const match = json.projects.find((project) => project.id === createdProjectId);
        if (!match) throw new Error("approved project was not visible publicly");
        assertString(match.progressLabel, "public approved project missing progressLabel");
        assertNumberLike(match.targetAmount, "public approved project targetAmount was not numeric");
        if (selectedFundCode && match.fundCode !== selectedFundCode) throw new Error(`public approved project fundCode was ${match.fundCode}`);
      },
    });

    await runJsonCheck({
      name: "admin approved project edit locked",
      path: `/api/admin/projects/${encodeURIComponent(createdProjectId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: projectPayload({ summary: "This edit should be blocked after approval." }),
      expectedStatus: 409,
      assert(json) {
        if (!compact(json.error).toLowerCase().includes("locked")) throw new Error(`unexpected approved edit guard: ${compact(json.error)}`);
      },
    });

    await archiveCreatedProject();

    await runJsonCheck({
      name: "super archived projects search",
      path: `/api/super/projects?status=ARCHIVED&search=${encodeURIComponent(projectTitle)}&limit=5`,
      token: SUPER_TOKEN,
      assert(json) {
        assertArray(json.projects, "super archived projects search projects was not an array");
        const match = json.projects.find((project) => project.id === createdProjectId);
        if (!match) throw new Error("super archived projects search did not include archived project");
        assertProject(match, "super archived project match");
        if (match.status !== "ARCHIVED") throw new Error(`super archived project status was ${match.status}`);
      },
    });

    await runJsonCheck({
      name: "public archived project hidden",
      path: `/api/public/projects?limit=60&smoke=${encodeURIComponent(`${shortStamp}-archived`)}`,
      assert(json) {
        assertArray(json.projects, "public archived project list was not an array");
        const match = json.projects.find((project) => project.id === createdProjectId || project.slug === createdProjectSlug);
        if (match) throw new Error("archived project was visible publicly");
      },
    });
  } else {
    console.log("[skip] projects write cycle disabled");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdProjectId && !createdProjectArchived) {
    try {
      await archiveCreatedProject();
    } catch (err) {
      failed = true;
      console.error(`[fail] cleanup archive temporary project ${createdProjectId}: ${err?.message || err}`);
    }
  }
}

if (failed) {
  process.exit(1);
}

console.log("[smoke:projects-read] all checks passed");
