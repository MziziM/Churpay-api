import { readPlatformFeeConfigForTier } from "./platform-fees.js";
import { readPlatformTierMemberLimit } from "./platform-features.js";
import { notDepartedSql } from "./member-departures-rules.js";

// Founder 2026-11-20: "are tiers capped to members that they're have to upgrade" -> "what do you think?" -> "yes build
// it". Before, every person record counted (visitors and removed people too) and the next person was refused outright,
// even a visitor at the door on a Sunday. Now:
//   - only members count: visitors, children and removed people do not;
//   - nobody is ever refused at the door, in the app, or as a visitor;
//   - at 80% the church and Churpay's sales side are told once; when the plan is outgrown they are told again and the
//     church has 30 days; after that only adding a member in the portal and importing members are refused.
export const MEMBER_LIMIT_WARN_AT = 0.8;
export const MEMBER_LIMIT_GRACE_DAYS = 30;
// a visitor: marked so on their profile, or tagged visitor (the same test the follow-up rules use)
const VISITOR_SQL =
  "(case when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'MEMBER' then false when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'VISITOR' then true else exists (select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[])) end)";

// a child (founder 2026-11-20: "no children are members right?"): someone saved as a family's child, or with the
// child role in a household. Children do not count towards the plan.
const CHILD_SQL =
  "(exists (select 1 from church_household_children k where k.child_member_pk = m.id and k.church_id = m.church_id and k.active is not false) or exists (select 1 from church_household_members hm where hm.member_pk = m.id and hm.church_id = m.church_id and hm.role = 'CHILD' and hm.status = 'CONFIRMED'))";

/** When the 30 days end, from when the plan was outgrown. */
export function memberLimitGraceEndsAt(reachedAt) {
  if (!reachedAt) return null;
  const t = new Date(reachedAt).getTime();
  return Number.isFinite(t) ? new Date(t + MEMBER_LIMIT_GRACE_DAYS * 864e5) : null;
}

/**
 * What to do when one more person is added: pure, so it can be tested. `refuse` is true only for adding a member in the
 * portal and for imports. Returns { stage, startGrace, clearGrace, warn, block }.
 */
export function memberLimitDecision({ count, max, additional = 1, warnedAt = null, reachedAt = null, refuse = false, now = new Date() }) {
  if (max === null || typeof max === "undefined") return { stage: "NONE", startGrace: false, clearGrace: Boolean(reachedAt), warn: false, block: false };
  const after = Number(count || 0) + Math.max(1, Number(additional) || 1);
  if (after > max) {
    const ends = memberLimitGraceEndsAt(reachedAt);
    return { stage: "OUTGROWN", startGrace: !reachedAt, clearGrace: false, warn: false, block: Boolean(refuse && ends && now.getTime() > ends.getTime()) };
  }
  return { stage: after >= Math.ceil(max * MEMBER_LIMIT_WARN_AT) ? "NEAR" : "OK", startGrace: false, clearGrace: Boolean(reachedAt) && Number(count || 0) < max, warn: !warnedAt && after >= Math.ceil(max * MEMBER_LIMIT_WARN_AT), block: false };
}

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
      from members m
      left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
      where m.church_id = $1
        and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
        and m.deleted_at is null
        and not ${VISITOR_SQL}
        and not ${CHILD_SQL}
        -- marked as deceased or left the church: not counted towards the plan (founder 2026-12-03, "Yes, stop counting")
        and ${notDepartedSql("m")}
      `,
      [id]
    );
    return normalizeLimitNumber(row?.count);
  } catch (err) {
    if (err?.code !== "42703" && err?.code !== "42P01") throw err;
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
      select id, name, coalesce(platform_fee_tier, 'STARTER') as "platformFeeTier",
             member_limit_warned_at as "warnedAt", member_limit_reached_at as "reachedAt"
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
    // the 30 days: when the plan was outgrown, when adding members in the portal stops, and whether it has
    warnedAt: church?.warnedAt || null,
    reachedAt: church?.reachedAt || null,
    graceEndsAt: memberLimitGraceEndsAt(church?.reachedAt),
    mustUpgrade: Boolean(church?.reachedAt && max !== null && count >= max && Date.now() > memberLimitGraceEndsAt(church.reachedAt).getTime()),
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
        : `${tierLabel} is for up to ${max} members and this church has ${count}. Move to ${upgradeTo} to add more members. Visitors and check-ins are not affected.`,
    memberCapacity: capacity,
  };
}

export async function assertChurchCanAddMember(conn, churchId, { additional = 1, refuse = false } = {}) {
  const capacity = await readChurchMemberCapacity(conn, churchId);
  const max = capacity?.limit?.max;
  const add = Math.max(1, normalizeLimitNumber(additional));
  const decision = memberLimitDecision({ count: capacity.count, max, additional: add, warnedAt: capacity.warnedAt, reachedAt: capacity.reachedAt, refuse });
  try {
    // each is claimed in the update itself, so two people added at once tell the church once
    if (decision.startGrace) {
      const first = await conn.oneOrNone("update churches set member_limit_reached_at = now(), member_limit_warned_at = coalesce(member_limit_warned_at, now()) where id = $1 and member_limit_reached_at is null returning member_limit_reached_at as at", [churchId]);
      if (first) tell(churchId, "OUTGROWN", capacity, memberLimitGraceEndsAt(first.at));
    } else if (decision.clearGrace) {
      await conn.none("update churches set member_limit_reached_at = null where id = $1", [churchId]);
    } else if (decision.warn) {
      const first = await conn.oneOrNone("update churches set member_limit_warned_at = now() where id = $1 and member_limit_warned_at is null returning id", [churchId]);
      if (first) tell(churchId, "NEAR", capacity, null);
    }
  } catch (err) {
    if (err?.code !== "42703") console.error("[member-limit] could not keep the limit dates", err?.message || err);
  }
  if (decision.block) {
    const errPayload = buildMemberCapacityLimitError(capacity);
    const err = new Error(errPayload.error);
    err.statusCode = errPayload.statusCode;
    err.code = errPayload.code;
    err.memberCapacity = errPayload.memberCapacity;
    throw err;
  }
  return capacity;
}

// the notices are sent after the person is saved, and never hold it up (loaded when first needed: that module opens the
// database, which this one must not do just by being imported)
function tell(churchId, stage, capacity, graceEndsAt) {
  const timer = setTimeout(() => {
    import("./member-limit-notices.js").then((m) => m.sendMemberLimitNotices({ churchId, stage, capacity, graceEndsAt })).catch((err) => console.error("[member-limit] notices", err?.message || err));
  }, 1500);
  timer.unref?.();
}

export function isMemberCapacityLimitError(err) {
  return String(err?.code || "") === "MEMBER_LIMIT_REACHED";
}
