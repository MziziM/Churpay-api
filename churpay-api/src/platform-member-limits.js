import { readPlatformFeeConfigForTier } from "./platform-fees.js";
import { readPlatformTierMemberLimit } from "./platform-features.js";

function normalizeLimitNumber(value) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : 0;
}

export function formatMemberLimit(limit = {}) {
  if (limit?.max === null || typeof limit?.max === "undefined") return limit?.label || "500+ members";
  return limit?.label || `${normalizeLimitNumber(limit.min)}-${normalizeLimitNumber(limit.max)} members`;
}

export async function countChurchMembersForCapacity(conn, churchId) {
  const id = String(churchId || "").trim();
  if (!id) return 0;
  try {
    const row = await conn.one(
      `
      select count(*)::int as count
      from members
      where church_id = $1
        and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
      `,
      [id]
    );
    return normalizeLimitNumber(row?.count);
  } catch (err) {
    if (err?.code !== "42703") throw err;
    const row = await conn.one(`select count(*)::int as count from members where church_id = $1`, [id]);
    return normalizeLimitNumber(row?.count);
  }
}

export async function readChurchMemberCapacity(conn, churchId) {
  const id = String(churchId || "").trim();
  if (!id) {
    return {
      tierCode: "STARTER",
      tierLabel: "Starter",
      limit: readPlatformTierMemberLimit("STARTER"),
      count: 0,
      remaining: 99,
      atLimit: false,
      overLimit: false,
      usagePct: 0,
    };
  }

  let church = null;
  try {
    church = await conn.oneOrNone(
      `
      select id, name, coalesce(platform_fee_tier, 'STARTER') as "platformFeeTier"
      from churches
      where id = $1
      limit 1
      `,
      [id]
    );
  } catch (err) {
    if (err?.code !== "42703") throw err;
    church = await conn.oneOrNone(`select id, name, 'STARTER' as "platformFeeTier" from churches where id = $1 limit 1`, [id]);
  }

  const tier = readPlatformFeeConfigForTier(church?.platformFeeTier || "STARTER", process.env, { allowEnvOverride: false });
  const limit = readPlatformTierMemberLimit(tier.tierCode);
  const count = await countChurchMembersForCapacity(conn, id);
  const max = limit?.max === null || typeof limit?.max === "undefined" ? null : normalizeLimitNumber(limit.max);
  const remaining = max === null ? null : Math.max(0, max - count);
  const usagePct = max === null || max <= 0 ? null : Math.min(999, Math.round((count / max) * 100));

  return {
    tierCode: tier.tierCode,
    tierLabel: tier.tierLabel,
    tierDisplay: tier.tierDisplay,
    limit,
    count,
    remaining,
    atLimit: max !== null && count >= max,
    overLimit: max !== null && count > max,
    usagePct,
  };
}

export function buildMemberCapacityLimitError(capacity) {
  const limit = capacity?.limit || {};
  const max = limit?.max;
  const tierLabel = capacity?.tierLabel || "this tier";
  const rangeLabel = formatMemberLimit(limit);
  const upgradeTo = limit?.upgradeTo || "a higher tier";
  const count = normalizeLimitNumber(capacity?.count);
  return {
    statusCode: 402,
    code: "MEMBER_LIMIT_REACHED",
    error:
      max === null || typeof max === "undefined"
        ? "This church has no member capacity limit."
        : `${tierLabel} supports ${rangeLabel}. This church has ${count} member record(s), so upgrade to ${upgradeTo} to add more members.`,
    memberCapacity: capacity,
  };
}

export async function assertChurchCanAddMember(conn, churchId, { additional = 1 } = {}) {
  const capacity = await readChurchMemberCapacity(conn, churchId);
  const max = capacity?.limit?.max;
  const add = Math.max(1, normalizeLimitNumber(additional));
  if (max !== null && typeof max !== "undefined" && capacity.count + add > max) {
    const errPayload = buildMemberCapacityLimitError(capacity);
    const err = new Error(errPayload.error);
    err.statusCode = errPayload.statusCode;
    err.code = errPayload.code;
    err.memberCapacity = errPayload.memberCapacity;
    throw err;
  }
  return capacity;
}

export function isMemberCapacityLimitError(err) {
  return String(err?.code || "") === "MEMBER_LIMIT_REACHED";
}
