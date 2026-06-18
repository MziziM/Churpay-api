#!/usr/bin/env node
import fs from "node:fs";

const BASE_URL = normalizeBaseUrl(process.env.BASE_URL || process.env.VOLUNTEER_GOVERNANCE_SMOKE_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.VOLUNTEER_GOVERNANCE_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const RUN_WRITE_CYCLE = parseBool(process.env.VOLUNTEER_GOVERNANCE_SMOKE_WRITE, true);
const REQUIRE_MEMBER_TOKEN = parseBool(process.env.VOLUNTEER_GOVERNANCE_SMOKE_REQUIRE_MEMBER_TOKEN, true);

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
let createdMinistryId = "";
let createdMinistryName = "";
let createdMinistryRoleId = "";
let createdVolunteerTermId = "";
let createdScheduleId = "";
let createdScheduleDate = "";
let createdAssignmentId = "";
let scheduleClosed = false;
let termEnded = false;
let roleDeactivated = false;
let ministryDeactivated = false;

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

function todayIsoDate() {
  return new Date().toISOString().slice(0, 10);
}

function futureIsoDate(daysAhead = 14) {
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

function assertMinistry(ministry, label) {
  assertObject(ministry, `${label} missing ministry object`);
  assertString(ministry.id, `${label} missing ministry.id`);
  assertString(ministry.name, `${label} missing name`);
  if (typeof ministry.active !== "boolean") throw new Error(`${label} active was not boolean`);
}

function assertMinistryRole(role, label) {
  assertObject(role, `${label} missing ministryRole object`);
  assertString(role.id, `${label} missing ministryRole.id`);
  assertString(role.ministryId, `${label} missing ministryId`);
  assertString(role.roleName, `${label} missing roleName`);
  assertNumberLike(role.defaultTermMonths, `${label} defaultTermMonths was not numeric`);
  if (typeof role.active !== "boolean") throw new Error(`${label} active was not boolean`);
}

function assertVolunteerTerm(term, label) {
  assertObject(term, `${label} missing volunteerTerm object`);
  assertString(term.id, `${label} missing volunteerTerm.id`);
  assertString(term.memberPk, `${label} missing memberPk`);
  assertString(term.ministryId, `${label} missing ministryId`);
  assertString(term.ministryRoleId, `${label} missing ministryRoleId`);
  assertString(term.status, `${label} missing status`);
}

function assertSchedule(schedule, label) {
  assertObject(schedule, `${label} missing schedule object`);
  assertString(schedule.id, `${label} missing schedule.id`);
  assertString(schedule.ministryId, `${label} missing ministryId`);
  assertString(schedule.scheduleDate, `${label} missing scheduleDate`);
  assertString(schedule.status, `${label} missing status`);
}

function assertAssignment(assignment, label) {
  assertObject(assignment, `${label} missing assignment object`);
  assertString(assignment.id, `${label} missing assignment.id`);
  assertString(assignment.scheduleId, `${label} missing scheduleId`);
  assertString(assignment.memberPk, `${label} missing memberPk`);
  assertString(assignment.status, `${label} missing status`);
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

async function closeCreatedSchedule() {
  if (!createdScheduleId || scheduleClosed) return;
  const scheduleId = createdScheduleId;
  try {
    await runJsonCheck({
      name: "cleanup close temporary volunteer schedule",
      path: `/api/admin/church-life/schedules/${encodeURIComponent(scheduleId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: createdScheduleDate ? { status: "CLOSED", scheduleDate: createdScheduleDate } : { status: "CLOSED" },
      assert(json) {
        if (json.ok !== true) throw new Error("schedule cleanup ok was not true");
        assertSchedule(json.schedule, "schedule cleanup");
        if (json.schedule.id !== scheduleId) throw new Error("schedule cleanup updated unexpected schedule");
        if (json.schedule.status !== "CLOSED") throw new Error(`schedule cleanup status was ${json.schedule.status}`);
      },
    });
    scheduleClosed = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary volunteer schedule ${scheduleId}: ${err?.message || err}`);
    throw err;
  }
}

async function endCreatedVolunteerTerm() {
  if (!createdVolunteerTermId || termEnded) return;
  const termId = createdVolunteerTermId;
  try {
    await runJsonCheck({
      name: "cleanup end temporary volunteer term",
      path: `/api/admin/church-life/volunteer-terms/${encodeURIComponent(termId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: {
        status: "ENDED",
        endReason: "ENDED",
        endDate: todayIsoDate(),
        performanceNotes: "Automated smoke volunteer term closed by cleanup.",
      },
      assert(json) {
        if (json.ok !== true) throw new Error("volunteer term cleanup ok was not true");
        assertVolunteerTerm(json.volunteerTerm, "volunteer term cleanup");
        if (json.volunteerTerm.id !== termId) throw new Error("volunteer term cleanup updated unexpected term");
        if (json.volunteerTerm.status !== "ENDED") throw new Error(`volunteer term cleanup status was ${json.volunteerTerm.status}`);
        if (json.volunteerTerm.endReason !== "ENDED") throw new Error(`volunteer term cleanup endReason was ${json.volunteerTerm.endReason}`);
      },
    });
    termEnded = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary volunteer term ${termId}: ${err?.message || err}`);
    throw err;
  }
}

async function deactivateCreatedMinistryRole() {
  if (!createdMinistryRoleId || roleDeactivated) return;
  const roleId = createdMinistryRoleId;
  try {
    await runJsonCheck({
      name: "cleanup deactivate temporary ministry role",
      path: `/api/admin/church-life/ministry-roles/${encodeURIComponent(roleId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: { active: false },
      assert(json) {
        if (json.ok !== true) throw new Error("ministry role cleanup ok was not true");
        assertMinistryRole(json.ministryRole, "ministry role cleanup");
        if (json.ministryRole.id !== roleId) throw new Error("ministry role cleanup updated unexpected role");
        if (json.ministryRole.active !== false) throw new Error("ministry role cleanup did not deactivate role");
      },
    });
    roleDeactivated = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary ministry role ${roleId}: ${err?.message || err}`);
    throw err;
  }
}

async function deactivateCreatedMinistry() {
  if (!createdMinistryId || ministryDeactivated) return;
  const ministryId = createdMinistryId;
  try {
    await runJsonCheck({
      name: "cleanup deactivate temporary ministry",
      path: `/api/admin/church-life/ministries/${encodeURIComponent(ministryId)}`,
      token: ADMIN_TOKEN,
      method: "PATCH",
      body: { active: false },
      assert(json) {
        if (json.ok !== true) throw new Error("ministry cleanup ok was not true");
        assertMinistry(json.ministry, "ministry cleanup");
        if (json.ministry.id !== ministryId) throw new Error("ministry cleanup updated unexpected ministry");
        if (json.ministry.active !== false) throw new Error("ministry cleanup did not deactivate ministry");
      },
    });
    ministryDeactivated = true;
  } catch (err) {
    console.error(`[cleanup-fail] temporary ministry ${ministryId}: ${err?.message || err}`);
    throw err;
  }
}

async function runWriteCycle() {
  if (!MEMBER_TOKEN) {
    console.log("[skip] temporary volunteer governance write cycle: missing member token");
    return;
  }
  if (adminChurchId && memberChurchId && adminChurchId !== memberChurchId) {
    console.log("[skip] temporary volunteer governance write cycle: admin/member tokens are for different churches");
    return;
  }

  const stamp = Date.now();
  const ministryCode = `CPVG${String(stamp).slice(-10)}`;
  createdMinistryName = `ChurPay Smoke Volunteer ${stamp}`;
  const roleName = `Smoke Steward ${stamp}`;
  const scheduleDate = futureIsoDate(18);
  createdScheduleDate = scheduleDate;

  const ministry = await runJsonCheck({
    name: "create temporary volunteer ministry",
    path: "/api/admin/church-life/ministries",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      name: createdMinistryName,
      code: ministryCode,
      description: "Automated smoke volunteer ministry; deactivated by smoke-volunteer-governance-read.",
      active: true,
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary ministry create ok was not true");
      assertMinistry(json.ministry, "temporary ministry create");
      if (json.ministry.name !== createdMinistryName) throw new Error("temporary ministry name did not match");
      if (json.ministry.code !== ministryCode) throw new Error("temporary ministry code did not match");
      if (json.ministry.active !== true) throw new Error("temporary ministry was not active");
    },
  });
  createdMinistryId = ministry?.ministry?.id || "";

  const role = await runJsonCheck({
    name: "create temporary volunteer role with terms",
    path: "/api/admin/church-life/ministry-roles",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      ministryId: createdMinistryId,
      roleName,
      defaultTermMonths: 1,
      responsibilitiesTemplate: ["Welcome people warmly", "Arrive before service", "Report issues to the team lead"],
      appSections: ["volunteer", "checkin", "prayer"],
      alertScope: "ASSIGNED_ONLY",
      alertIncludeLocation: true,
      memberTermsRequired: true,
      memberTermsVersion: 1,
      memberTermsTitle: "Smoke Volunteer Terms",
      memberTermsText: "I agree to serve responsibly during this automated smoke test.",
      active: true,
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary ministry role create ok was not true");
      assertMinistryRole(json.ministryRole, "temporary ministry role create");
      if (json.ministryRole.ministryId !== createdMinistryId) throw new Error("temporary role ministryId did not match");
      if (json.ministryRole.roleName !== roleName) throw new Error("temporary role name did not match");
      if (json.ministryRole.memberTermsRequired !== true) throw new Error("temporary role did not require member terms");
      if (!Array.isArray(json.ministryRole.appSections) || !json.ministryRole.appSections.includes("volunteer")) {
        throw new Error("temporary role appSections did not include volunteer");
      }
    },
  });
  createdMinistryRoleId = role?.ministryRole?.id || "";

  const term = await runJsonCheck({
    name: "create temporary volunteer term",
    path: "/api/admin/church-life/volunteer-terms",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      memberPk: memberProfileId,
      ministryRoleId: createdMinistryRoleId,
      startDate: todayIsoDate(),
      termLengthMonths: 1,
      status: "ACTIVE",
      roleType: "MEMBER",
      trainingCompleted: true,
      systemRating: "HEALTHY",
      manualReviewScore: 88,
      performanceNotes: "Automated smoke volunteer term.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary volunteer term create ok was not true");
      assertVolunteerTerm(json.volunteerTerm, "temporary volunteer term create");
      if (json.volunteerTerm.memberPk !== memberProfileId) throw new Error("temporary term memberPk did not match");
      if (json.volunteerTerm.ministryId !== createdMinistryId) throw new Error("temporary term ministryId did not match");
      if (json.volunteerTerm.ministryRoleId !== createdMinistryRoleId) throw new Error("temporary term roleId did not match");
      if (json.volunteerTerm.status !== "ACTIVE") throw new Error(`temporary term status was ${json.volunteerTerm.status}`);
      if (json.volunteerTerm.memberTermsStatus !== "PENDING") throw new Error(`temporary term terms status was ${json.volunteerTerm.memberTermsStatus}`);
      if (json.volunteerTerm.termsAcceptancePending !== true) throw new Error("temporary term was not pending member acceptance");
    },
  });
  createdVolunteerTermId = term?.volunteerTerm?.id || "";

  await runJsonCheck({
    name: "admin temporary volunteer term readback",
    path: `/api/admin/church-life/volunteer-terms?memberPk=${encodeURIComponent(memberProfileId)}&ministryRoleId=${encodeURIComponent(createdMinistryRoleId)}&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer term readback ok was not true");
      assertArray(json.volunteerTerms, "admin volunteer term readback missing volunteerTerms array");
      assertMeta(json.meta, "admin volunteer term readback");
      if (!json.volunteerTerms.some((row) => row.id === createdVolunteerTermId && row.status === "ACTIVE")) {
        throw new Error("admin volunteer term readback did not include temporary ACTIVE term");
      }
    },
  });

  await runJsonCheck({
    name: "member sees pending volunteer terms",
    path: "/api/church-life/volunteer-terms?includeHistory=1&limit=80",
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member volunteer terms ok was not true");
      assertObject(json.member, "member volunteer terms missing member object");
      assertArray(json.volunteerTerms, "member volunteer terms missing volunteerTerms array");
      assertMeta(json.meta, "member volunteer terms");
      const row = json.volunteerTerms.find((item) => item.id === createdVolunteerTermId);
      if (!row) throw new Error("member volunteer terms did not include temporary term");
      if (row.memberTermsStatus !== "PENDING") throw new Error(`member temporary terms status was ${row.memberTermsStatus}`);
      if (row.termsAcceptancePending !== true) throw new Error("member temporary term was not pending acceptance");
      if (json.member.volunteerPolicy?.hasPendingTerms !== true) throw new Error("member volunteer policy did not show pending terms");
    },
  });

  await runJsonCheck({
    name: "member accept temporary volunteer terms",
    path: `/api/church-life/volunteer-terms/${encodeURIComponent(createdVolunteerTermId)}/accept`,
    token: MEMBER_TOKEN,
    method: "POST",
    assert(json) {
      if (json.ok !== true) throw new Error("member accept volunteer terms ok was not true");
      assertVolunteerTerm(json.volunteerTerm, "member accept volunteer terms");
      if (json.volunteerTerm.id !== createdVolunteerTermId) throw new Error("member accept returned unexpected term");
      if (json.volunteerTerm.memberTermsStatus !== "ACCEPTED") throw new Error(`accepted terms status was ${json.volunteerTerm.memberTermsStatus}`);
      if (json.volunteerTerm.termsAcceptancePending !== false) throw new Error("accepted term still showed pending");
      assertString(json.volunteerTerm.memberTermsAcceptedAt, "accepted term missing acceptedAt");
    },
  });

  await runJsonCheck({
    name: "member accept temporary volunteer terms idempotent",
    path: `/api/church-life/volunteer-terms/${encodeURIComponent(createdVolunteerTermId)}/accept`,
    token: MEMBER_TOKEN,
    method: "POST",
    assert(json) {
      if (json.ok !== true) throw new Error("member accept idempotent ok was not true");
      if (json.idempotent !== true) throw new Error("second volunteer terms accept was not idempotent");
      assertVolunteerTerm(json.volunteerTerm, "member accept idempotent");
      if (json.volunteerTerm.memberTermsStatus !== "ACCEPTED") throw new Error(`idempotent accepted terms status was ${json.volunteerTerm.memberTermsStatus}`);
    },
  });

  const schedule = await runJsonCheck({
    name: "create temporary volunteer schedule",
    path: "/api/admin/church-life/schedules",
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      ministryId: createdMinistryId,
      scheduleDate,
      title: `Smoke Volunteer Rota ${stamp}`,
      status: "DRAFT",
      notes: "Automated smoke volunteer schedule; closed by cleanup.",
    },
    expectedStatus: 201,
    assert(json) {
      if (json.ok !== true) throw new Error("temporary volunteer schedule create ok was not true");
      assertSchedule(json.schedule, "temporary volunteer schedule create");
      if (json.schedule.ministryId !== createdMinistryId) throw new Error("temporary schedule ministryId did not match");
      if (json.schedule.status !== "DRAFT") throw new Error(`temporary schedule status was ${json.schedule.status}`);
      if (json.schedule.scheduleDate !== scheduleDate) throw new Error(`temporary scheduleDate was ${json.schedule.scheduleDate}`);
    },
  });
  createdScheduleId = schedule?.schedule?.id || "";

  const assigned = await runJsonCheck({
    name: "upsert temporary schedule assignment",
    path: `/api/admin/church-life/schedules/${encodeURIComponent(createdScheduleId)}/assignments`,
    token: ADMIN_TOKEN,
    method: "POST",
    body: {
      assignments: [
        {
          memberPk: memberProfileId,
          ministryRoleId: createdMinistryRoleId,
          status: "ASSIGNED",
          notes: "Automated smoke assignment.",
        },
      ],
    },
    assert(json) {
      if (json.ok !== true) throw new Error("temporary assignment upsert ok was not true");
      assertSchedule(json.schedule, "temporary assignment schedule");
      assertArray(json.assignments, "temporary assignment upsert missing assignments array");
      assertMeta(json.meta, "temporary assignment upsert");
      const assignment = json.assignments.find((row) => row.memberPk === memberProfileId);
      assertAssignment(assignment, "temporary assignment");
      if (assignment.status !== "ASSIGNED") throw new Error(`temporary assignment status was ${assignment.status}`);
      if (assignment.ministryRoleId !== createdMinistryRoleId) throw new Error("temporary assignment roleId did not match");
    },
  });
  createdAssignmentId = assigned?.assignments?.find((row) => row.memberPk === memberProfileId)?.id || "";

  await runJsonCheck({
    name: "admin temporary schedule assignments readback",
    path: `/api/admin/church-life/schedules/${encodeURIComponent(createdScheduleId)}/assignments?status=ASSIGNED`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin assignment readback ok was not true");
      assertArray(json.assignments, "admin assignment readback missing assignments array");
      assertMeta(json.meta, "admin assignment readback");
      if (!json.assignments.some((row) => row.id === createdAssignmentId && row.status === "ASSIGNED")) {
        throw new Error("admin assignment readback did not include temporary ASSIGNED assignment");
      }
    },
  });

  await runJsonCheck({
    name: "member sees assigned volunteer schedule",
    path: `/api/church-life/volunteer-schedules?fromDate=${encodeURIComponent(scheduleDate)}&limit=80`,
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member volunteer schedules ok was not true");
      assertArray(json.schedules, "member volunteer schedules missing schedules array");
      assertObject(json.summary, "member volunteer schedules missing summary");
      assertMeta(json.meta, "member volunteer schedules");
      const row = json.schedules.find((item) => item.id === createdScheduleId);
      assertSchedule(row, "member temporary schedule");
      assertAssignment(row.assignment, "member temporary schedule assignment");
      if (row.assignment.id !== createdAssignmentId) throw new Error("member schedule assignment id did not match");
      if (row.assignment.status !== "ASSIGNED") throw new Error(`member assignment status was ${row.assignment.status}`);
    },
  });

  await runJsonCheck({
    name: "admin confirm temporary schedule assignment",
    path: `/api/admin/church-life/schedules/${encodeURIComponent(createdScheduleId)}/assignments/${encodeURIComponent(createdAssignmentId)}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: {
      status: "CONFIRMED",
      notes: "Automated smoke assignment confirmed.",
    },
    assert(json) {
      if (json.ok !== true) throw new Error("admin assignment confirm ok was not true");
      assertAssignment(json.assignment, "admin assignment confirm");
      if (json.assignment.id !== createdAssignmentId) throw new Error("admin assignment confirm returned unexpected assignment");
      if (json.assignment.status !== "CONFIRMED") throw new Error(`confirmed assignment status was ${json.assignment.status}`);
      assertString(json.assignment.respondedAt, "confirmed assignment missing respondedAt");
    },
  });

  await runJsonCheck({
    name: "member sees confirmed volunteer schedule",
    path: `/api/church-life/volunteer-schedules?fromDate=${encodeURIComponent(scheduleDate)}&assignmentStatus=CONFIRMED&limit=80`,
    token: MEMBER_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("member confirmed schedules ok was not true");
      assertArray(json.schedules, "member confirmed schedules missing schedules array");
      const row = json.schedules.find((item) => item.id === createdScheduleId);
      if (!row) throw new Error("member confirmed schedules did not include temporary schedule");
      if (row.assignment?.status !== "CONFIRMED") throw new Error(`member confirmed assignment status was ${row.assignment?.status || "(missing)"}`);
    },
  });

  await runJsonCheck({
    name: "admin mark temporary schedule assignment served",
    path: `/api/admin/church-life/schedules/${encodeURIComponent(createdScheduleId)}/assignments/${encodeURIComponent(createdAssignmentId)}`,
    token: ADMIN_TOKEN,
    method: "PATCH",
    body: {
      status: "SERVED",
      notes: "Automated smoke assignment served.",
    },
    assert(json) {
      if (json.ok !== true) throw new Error("admin assignment served ok was not true");
      assertAssignment(json.assignment, "admin assignment served");
      if (json.assignment.id !== createdAssignmentId) throw new Error("admin assignment served returned unexpected assignment");
      if (json.assignment.status !== "SERVED") throw new Error(`served assignment status was ${json.assignment.status}`);
      assertString(json.assignment.servedAt, "served assignment missing servedAt");
    },
  });

  await runJsonCheck({
    name: "admin temporary schedule served stats",
    path: `/api/admin/church-life/schedules?status=DRAFT&ministryId=${encodeURIComponent(createdMinistryId)}&fromDate=${encodeURIComponent(scheduleDate)}&toDate=${encodeURIComponent(scheduleDate)}&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin schedule stats ok was not true");
      assertArray(json.schedules, "admin schedule stats missing schedules array");
      const row = json.schedules.find((item) => item.id === createdScheduleId);
      assertSchedule(row, "admin schedule stats");
      if (Number(row.assignmentCount || 0) < 1) throw new Error("admin schedule stats assignmentCount was too low");
      if (Number(row.servedCount || 0) < 1) throw new Error("admin schedule stats servedCount was too low");
    },
  });

  await runJsonCheck({
    name: "admin volunteer attention readback",
    path: "/api/admin/church-life/volunteer-terms/attention?days=45",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer attention ok was not true");
      assertObject(json.summary, "admin volunteer attention missing summary");
      assertNumberLike(json.summary.openTerms, "admin volunteer attention openTerms was not numeric");
      assertNumberLike(json.summary.reviewsDue, "admin volunteer attention reviewsDue was not numeric");
      assertArray(json.overloadMembers, "admin volunteer attention missing overloadMembers array");
    },
  });

  await runJsonCheck({
    name: "admin ministry teams readback",
    path: "/api/admin/church-life/ministry-teams",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin ministry teams ok was not true");
      assertString(json.month, "admin ministry teams missing month");
      assertArray(json.ministries, "admin ministry teams missing ministries array");
      const team = json.ministries.find((item) => item.id === createdMinistryId);
      if (!team) throw new Error("admin ministry teams did not include temporary ministry");
      if (Number(team.totalMembers || 0) < 1) throw new Error("temporary ministry team totalMembers was too low");
    },
  });

  await closeCreatedSchedule();
  await endCreatedVolunteerTerm();
  await deactivateCreatedMinistryRole();
  await deactivateCreatedMinistry();

  await runJsonCheck({
    name: "admin ended volunteer term readback",
    path: `/api/admin/church-life/volunteer-terms?memberPk=${encodeURIComponent(memberProfileId)}&ministryRoleId=${encodeURIComponent(createdMinistryRoleId)}&status=ENDED&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin ended volunteer term readback ok was not true");
      assertArray(json.volunteerTerms, "admin ended volunteer term readback missing volunteerTerms array");
      if (!json.volunteerTerms.some((row) => row.id === createdVolunteerTermId && row.status === "ENDED")) {
        throw new Error("admin ended volunteer term readback did not include temporary ended term");
      }
    },
  });

  await runJsonCheck({
    name: "admin inactive volunteer role readback",
    path: `/api/admin/church-life/ministry-roles?includeInactive=1&ministryId=${encodeURIComponent(createdMinistryId)}&limit=20`,
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin inactive role readback ok was not true");
      assertArray(json.ministryRoles, "admin inactive role readback missing ministryRoles array");
      if (!json.ministryRoles.some((row) => row.id === createdMinistryRoleId && row.active === false)) {
        throw new Error("admin inactive role readback did not include deactivated temporary role");
      }
    },
  });

  await runJsonCheck({
    name: "admin inactive ministry readback",
    path: "/api/admin/church-life/ministries?includeInactive=1&limit=500",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin inactive ministry readback ok was not true");
      assertArray(json.ministries, "admin inactive ministry readback missing ministries array");
      if (!json.ministries.some((row) => row.id === createdMinistryId && row.active === false)) {
        throw new Error("admin inactive ministry readback did not include deactivated temporary ministry");
      }
    },
  });
}

if (!ADMIN_TOKEN) {
  console.error("[smoke:volunteer-governance-read] missing ADMIN_TOKEN; set ADMIN_TOKEN or ADMIN_TOKEN_FILE");
  process.exit(1);
}
if (REQUIRE_MEMBER_TOKEN && !MEMBER_TOKEN) {
  console.error("[smoke:volunteer-governance-read] missing MEMBER_TOKEN; set MEMBER_TOKEN or MEMBER_TOKEN_FILE");
  process.exit(1);
}

let failed = false;
console.log(`[smoke:volunteer-governance-read] base_url=${BASE_URL} write_cycle=${RUN_WRITE_CYCLE}`);

try {
  await runJsonCheck({
    name: "admin auth/me volunteer token",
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
      name: "member auth/me volunteer token",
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
    name: "admin ministries read",
    path: "/api/admin/church-life/ministries?includeInactive=1&limit=30",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin ministries ok was not true");
      assertArray(json.ministries, "admin ministries missing ministries array");
      assertMeta(json.meta, "admin ministries");
      json.ministries.slice(0, 3).forEach((ministry, index) => assertMinistry(ministry, `admin ministries[${index}]`));
    },
  });

  await runJsonCheck({
    name: "admin ministry roles read",
    path: "/api/admin/church-life/ministry-roles?includeInactive=1&limit=30",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin ministry roles ok was not true");
      assertArray(json.ministryRoles, "admin ministry roles missing ministryRoles array");
      assertMeta(json.meta, "admin ministry roles");
      json.ministryRoles.slice(0, 3).forEach((role, index) => assertMinistryRole(role, `admin ministryRoles[${index}]`));
    },
  });

  await runJsonCheck({
    name: "admin volunteer member options read",
    path: "/api/admin/church-life/volunteer-member-options?limit=40",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer member options ok was not true");
      assertArray(json.members, "admin volunteer member options missing members array");
      assertMeta(json.meta, "admin volunteer member options");
      if (!json.members.some((member) => member.id === memberProfileId)) {
        throw new Error("admin volunteer member options did not include smoke member");
      }
    },
  });

  await runJsonCheck({
    name: "admin volunteer terms read",
    path: "/api/admin/church-life/volunteer-terms?limit=30",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer terms ok was not true");
      assertArray(json.volunteerTerms, "admin volunteer terms missing volunteerTerms array");
      assertMeta(json.meta, "admin volunteer terms");
      json.volunteerTerms.slice(0, 3).forEach((term, index) => assertVolunteerTerm(term, `admin volunteerTerms[${index}]`));
    },
  });

  await runJsonCheck({
    name: "admin reviews due read",
    path: "/api/admin/church-life/volunteer-terms/reviews-due?days=45&limit=30",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin reviews due ok was not true");
      assertArray(json.volunteerTerms, "admin reviews due missing volunteerTerms array");
      assertMeta(json.meta, "admin reviews due");
    },
  });

  await runJsonCheck({
    name: "admin volunteer attention read",
    path: "/api/admin/church-life/volunteer-terms/attention?days=45",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer attention ok was not true");
      assertObject(json.summary, "admin volunteer attention missing summary");
      assertArray(json.overloadMembers, "admin volunteer attention missing overloadMembers array");
    },
  });

  await runJsonCheck({
    name: "admin volunteer schedules read",
    path: "/api/admin/church-life/schedules?limit=30",
    token: ADMIN_TOKEN,
    assert(json) {
      if (json.ok !== true) throw new Error("admin volunteer schedules ok was not true");
      assertArray(json.schedules, "admin volunteer schedules missing schedules array");
      assertMeta(json.meta, "admin volunteer schedules");
      json.schedules.slice(0, 3).forEach((schedule, index) => assertSchedule(schedule, `admin schedules[${index}]`));
    },
  });

  if (MEMBER_TOKEN) {
    await runJsonCheck({
      name: "member volunteer terms read",
      path: "/api/church-life/volunteer-terms?includeHistory=1&limit=30",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member volunteer terms ok was not true");
        assertObject(json.member, "member volunteer terms missing member object");
        assertArray(json.volunteerTerms, "member volunteer terms missing volunteerTerms array");
        assertMeta(json.meta, "member volunteer terms");
      },
    });

    await runJsonCheck({
      name: "member volunteer schedules read",
      path: "/api/church-life/volunteer-schedules?limit=30",
      token: MEMBER_TOKEN,
      assert(json) {
        if (json.ok !== true) throw new Error("member volunteer schedules ok was not true");
        assertArray(json.schedules, "member volunteer schedules missing schedules array");
        assertObject(json.summary, "member volunteer schedules missing summary");
        assertMeta(json.meta, "member volunteer schedules");
      },
    });
  } else {
    console.log("[skip] member volunteer reads: missing member token");
  }

  if (RUN_WRITE_CYCLE) {
    await runWriteCycle();
  } else {
    console.log("[skip] temporary volunteer governance write cycle disabled by VOLUNTEER_GOVERNANCE_SMOKE_WRITE");
  }
} catch (err) {
  failed = true;
  console.error(`[fail] ${err?.message || err}`);
} finally {
  if (createdScheduleId && !scheduleClosed) {
    try {
      await closeCreatedSchedule();
    } catch {
      failed = true;
    }
  }
  if (createdVolunteerTermId && !termEnded) {
    try {
      await endCreatedVolunteerTerm();
    } catch {
      failed = true;
    }
  }
  if (createdMinistryRoleId && !roleDeactivated) {
    try {
      await deactivateCreatedMinistryRole();
    } catch {
      failed = true;
    }
  }
  if (createdMinistryId && !ministryDeactivated) {
    try {
      await deactivateCreatedMinistry();
    } catch {
      failed = true;
    }
  }
}

if (failed) {
  console.error("[smoke:volunteer-governance-read] FAILED");
  process.exit(1);
}

console.log("[smoke:volunteer-governance-read] COMPLETE");
