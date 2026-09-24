// Branches on money (stage 1, founder 2026-09-24). The database gives every gift, expense and other income a branch
// (migrations/20260924_1600__branch_money.sql); this module answers the questions the API asks around that: which
// branches a church has, which one a gift is for, and money per branch for the reports.
import { db } from "./db.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isBranchId(value) {
  return UUID.test(String(value || "").trim());
}

/** The church's branches, main first. Empty for a church that has not added any. */
export async function listChurchBranches(churchId, { client = db, includeInactive = false } = {}) {
  try {
    const rows = await client.manyOrNone(
      `select id, name, code, status, coalesce(is_main, false) as "isMain"
         from church_campuses
        where church_id = $1 ${includeInactive ? "" : "and status = 'ACTIVE'"}
        order by coalesce(is_main, false) desc, lower(name)`,
      [churchId]
    );
    return rows.map((r) => ({ id: r.id, name: r.name, code: r.code, status: r.status, isMain: r.isMain === true }));
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return [];
    throw err;
  }
}

/** A branch id kept only when it is one of this church's active branches. */
export async function churchBranchOrNull(churchId, value, { client = db } = {}) {
  const id = String(value || "").trim();
  if (!isBranchId(id)) return null;
  const row = await client.oneOrNone(`select id from church_campuses where id = $1 and church_id = $2 and status = 'ACTIVE'`, [id, churchId]).catch(() => null);
  return row?.id || null;
}

/** The branch a branch code (from a QR link) names. */
export async function churchBranchByCode(churchId, code, { client = db } = {}) {
  const clean = String(code || "").trim();
  if (!clean) return null;
  const row = await client.oneOrNone(
    `select id from church_campuses where church_id = $1 and status = 'ACTIVE' and (lower(code) = lower($2) or id::text = $2) limit 1`,
    [churchId, clean]
  ).catch(() => null);
  return row?.id || null;
}

/** Which branch a member's gift is for: the branch they picked, else their home branch, else none (the database uses main). */
export async function resolveGiftBranchId(churchId, requested, memberId = null, { client = db } = {}) {
  const chosen = await churchBranchOrNull(churchId, requested, { client });
  if (chosen) return chosen;
  if (!isBranchId(memberId)) return null;
  const row = await client.oneOrNone(
    `select p.campus_id from church_member_profiles p
      join church_campuses c on c.id = p.campus_id and c.status = 'ACTIVE'
     where p.member_pk = $1 and p.church_id = $2 limit 1`,
    [memberId, churchId]
  ).catch(() => null);
  return row?.campus_id || null;
}

/** A gift from the public give page: the branch in its QR link (?branch=CODE), else the giver's home branch if known. */
export async function publicGiftBranchId(churchId, body = {}, memberId = null, { client = db } = {}) {
  const fromCode = await churchBranchByCode(churchId, body?.branch, { client });
  if (fromCode) return fromCode;
  return resolveGiftBranchId(churchId, body?.campusId, memberId, { client });
}

// ── Branch teams (stage 2) ──────────────────────────────────────────────────────────────────────────────────────
// A person with rows in church_staff_branches sees and acts on only those branches; no rows = the whole church.

/** The branches this person is limited to, or null for the whole church. */
export async function staffBranchScope(churchId, memberId, { client = db } = {}) {
  if (!isBranchId(churchId) || !isBranchId(memberId)) return null;
  try {
    const rows = await client.manyOrNone(
      `select s.campus_id from church_staff_branches s
         join church_campuses c on c.id = s.campus_id and c.church_id = s.church_id
        where s.church_id = $1 and s.member_id = $2`,
      [churchId, memberId]
    );
    return rows.length ? rows.map((r) => r.campus_id) : null;
  } catch (err) {
    if (err?.code === "42P01") return null; // before the migration
    throw err;
  }
}

/** Remembered on the request so one request asks once. Super admins are never limited. */
export async function branchScopeForRequest(req, churchId) {
  if (String(req?.user?.role || "").toLowerCase() === "super") return null;
  if (req._branchScope !== undefined && req._branchScopeChurch === churchId) return req._branchScope;
  req._branchScope = await staffBranchScope(churchId, req?.user?.id);
  req._branchScopeChurch = churchId;
  return req._branchScope;
}

/**
 * Which branches a list should show: the one asked for (if the person may see it), else everything they may see.
 * null = no branch filter (whole church, nothing asked). An empty array = asked for a branch they may not see.
 */
export function branchFilterIds(scope, requested) {
  const want = isBranchId(requested) ? String(requested) : null;
  if (want) return !scope || scope.includes(want) ? [want] : [];
  return scope ? [...scope] : null;
}

/** A branch for something a limited person creates: theirs if they picked one of theirs, else their first. */
export function branchForLimitedWrite(scope, requested) {
  if (!scope) return requested || null;
  return scope.includes(String(requested || "")) ? String(requested) : scope[0];
}
