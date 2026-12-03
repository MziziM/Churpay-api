import { db } from "./db.js";
import { notDepartedSql } from "./member-departures-rules.js";
import { createNotification } from "./notifications.js";
import { churpayFollowsSql, closeTasksChurpayFollows } from "./visitor-followups.js";
import { materializeCalendarServicesForChurches } from "./church-calendar.js";

const BROADCAST_SEGMENTS = new Set([
  "ALL_MEMBERS",
  "FIRST_TIME_VISITORS",
  "MISSED_3_WEEKS",
  "AT_RISK_PREDICTED_HIGH",
  "NEW_MEMBERS_30D",
  "CHILDREN",
  "YOUTH",
  "ADULTS",
  "SENIORS",
  "MEN",
  "WOMEN",
  "PARENTS",
  "HOUSEHOLDS",
  "FAMILIES",
  "TAG",
]);

const DEFAULT_CHURCH_LIFE_CHILD_MAX_AGE = 12;
const DEFAULT_CHURCH_LIFE_YOUTH_MAX_AGE = 17;
const DEFAULT_CHURCH_LIFE_SENIOR_MIN_AGE = 60;
const DEFAULT_AT_RISK_RECENT_DAYS = 28;
const DEFAULT_AT_RISK_PREVIOUS_DAYS = 56;
const DEFAULT_AT_RISK_RECENCY_BUFFER_DAYS = 21;
const DEFAULT_AT_RISK_RECENCY_SPAN_DAYS = 35;
const DEFAULT_AT_RISK_PREVIEW_MIN_SCORE = 45;
const DEFAULT_AT_RISK_TRIGGER_MIN_SCORE = 65;
const DEFAULT_AT_RISK_AUTO_CAMPAIGN_MIN_AUDIENCE = 5;
const AUTO_CAMPAIGN_KEY_AT_RISK = "AT_RISK_PREDICTED_HIGH_INAPP";
const DEFAULT_AT_RISK_AUTO_CAMPAIGN_TITLE = "We miss you at church";
const DEFAULT_AT_RISK_AUTO_CAMPAIGN_BODY =
  "You are important to us. Reply in the app if you want a pastor or care leader to reach out this week.";
const TX_STATUS_EXPR =
  "upper(coalesce(pi.status, case when t.provider in ('payfast','simulated','manual') then 'PAID' when t.provider is null then 'PAID' else t.provider end))";
const NON_TICKET_INTENT_SQL =
  "upper(coalesce(nullif(pi.source, ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), nullif((regexp_match(coalesce(pi.notes, ''), '\"type\"\\s*:\\s*\"([A-Za-z_]+)\"'))[1], ''), 'DIRECT_APP')) <> 'EVENT_TICKET'";
const VISITOR_MEMBER_SQL =
  "(case when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'MEMBER' then false when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'VISITOR' then true else exists (select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[])) end)";
const DEFAULT_FINALIZED_TX_STATUSES = ["PAID", "CONFIRMED"];

const CHURCH_GROWTH_ACTIVE_SQL = `
(
  exists (
    select 1
    from church_subscriptions cs
    where cs.church_id = c.id
      and cs.has_access = true
  )
  or (
    (
      coalesce(c.operations_subscription_status, 'INACTIVE') = 'ACTIVE'
      and (
        c.operations_subscription_current_period_end is null
        or c.operations_subscription_current_period_end >= now()
      )
    )
    or
    (
      coalesce(c.operations_subscription_status, 'INACTIVE') = 'PENDING'
      and c.operations_subscription_started_at is not null
      and (
        c.operations_subscription_current_period_end is null
        or c.operations_subscription_current_period_end >= now()
      )
    )
  )
)
`;

function parseIntEnv(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) ? Math.trunc(n) : fallback;
}

async function hasDbColumn(tableName, columnName) {
  const table = String(tableName || "")
    .trim()
    .toLowerCase();
  const column = String(columnName || "")
    .trim()
    .toLowerCase();
  if (!table || !column) return false;
  try {
    const row = await db.oneOrNone(
      `
      select 1
      from information_schema.columns
      where table_schema='public'
        and lower(table_name)=lower($1)
        and lower(column_name)=lower($2)
      limit 1
      `,
      [table, column]
    );
    return !!row;
  } catch {
    return false;
  }
}

function resolveAgeBoundaries() {
  const childMax = Math.min(Math.max(parseIntEnv("CHURCH_LIFE_CHILD_MAX_AGE", DEFAULT_CHURCH_LIFE_CHILD_MAX_AGE), 0), 30);
  const youthMax = Math.min(
    Math.max(parseIntEnv("CHURCH_LIFE_YOUTH_MAX_AGE", DEFAULT_CHURCH_LIFE_YOUTH_MAX_AGE), childMax),
    60
  );
  const seniorMin = Math.max(parseIntEnv("CHURCH_LIFE_SENIOR_MIN_AGE", DEFAULT_CHURCH_LIFE_SENIOR_MIN_AGE), youthMax + 1);
  return { childMax, youthMax, seniorMin };
}

const CHURCH_LIFE_AGE_BOUNDARIES = resolveAgeBoundaries();
const VOLUNTEER_TERM_REVIEW_DEFAULT_DAYS = 30;

function parseBool(value, fallback = false) {
  if (value === null || typeof value === "undefined" || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).trim().toLowerCase());
}

function normalizeUpperToken(value) {
  return String(value || "")
    .trim()
    .toUpperCase();
}

function truncate(str, max) {
  const s = String(str || "");
  return s.length > max ? s.slice(0, max) : s;
}

function clampNumber(value, min, max) {
  const n = Number(value);
  if (!Number.isFinite(n)) return min;
  return Math.min(max, Math.max(min, n));
}

function resolveAtRiskBand(score) {
  const safe = Number(score || 0);
  if (safe >= 80) return "CRITICAL";
  if (safe >= 65) return "HIGH";
  if (safe >= 45) return "MEDIUM";
  return "LOW";
}

function resolveAtRiskCampaignTrigger(score) {
  const safe = Number(score || 0);
  if (safe >= 80) return "CARE_CALL_24H";
  if (safe >= 65) return "PASTORAL_CHECKIN_72H";
  if (safe >= 45) return "REENGAGE_MESSAGE_7D";
  return "MONITOR";
}

function normalizePredictiveAtRiskRow(row) {
  const riskScore = Number(row?.riskScore || 0);
  return {
    memberPk: row?.memberPk || null,
    memberId: row?.memberId || null,
    fullName: row?.fullName || null,
    phone: row?.phone || null,
    email: row?.email || null,
    previousAttendance: Number(row?.previousAttendance || 0),
    recentAttendance: Number(row?.recentAttendance || 0),
    previousGiving: Number(row?.previousGiving || 0),
    recentGiving: Number(row?.recentGiving || 0),
    attendanceDropCount: Number(row?.attendanceDropCount || 0),
    attendanceDropPct: Number(row?.attendanceDropPct || 0),
    givingDropAmount: Number(row?.givingDropAmount || 0),
    givingDropPct: Number(row?.givingDropPct || 0),
    daysSinceLastService: Number(row?.daysSinceLastService || 0),
    lastServiceDate: toDateIso(row?.lastServiceDate),
    riskScore,
    riskBand: row?.riskBand || resolveAtRiskBand(riskScore),
    campaignTrigger: row?.campaignTrigger || resolveAtRiskCampaignTrigger(riskScore),
  };
}

export function normalizeBroadcastSegmentKey(value) {
  const key = normalizeUpperToken(value);
  if (BROADCAST_SEGMENTS.has(key)) return key;
  const parts = key
    .split(/[,+]/)
    .map((part) => part.trim())
    .filter(Boolean);
  if (parts.length > 1) {
    const unique = Array.from(new Set(parts));
    if (unique.every((part) => part !== "TAG" && BROADCAST_SEGMENTS.has(part))) return unique.join(",");
  }
  return "ALL_MEMBERS";
}

function buildTagAliases(tag) {
  const normalized = String(tag || "").trim().toLowerCase();
  if (!normalized) return [];
  if (normalized === "youth") return ["youth", "youth ministry", "teens", "young adults"];
  if (normalized === "women" || normalized === "womens") return ["women", "women ministry", "ladies", "sisters"];
  return [normalized];
}

function roleClause(alias = "m") {
  // every broadcast audience passes here: deceased and left church are never in one (member-departures.js)
  return `lower(coalesce(${alias}.role, 'member')) in ('member','admin','accountant','finance','pastor','kids_team','connect_group_leader','comms','volunteer','usher','teacher','prayer_team_lead','secretary') and ${notDepartedSql(alias)}`;
}

function toDateIso(value) {
  if (!value) return null;
  const d = value instanceof Date ? value : new Date(String(value));
  if (Number.isNaN(d.getTime())) return null;
  return d.toISOString().slice(0, 10);
}

function fillTemplate(template, variables = {}) {
  const src = String(template || "");
  if (!src) return "";
  return src.replace(/\{([a-zA-Z0-9_]+)\}/g, (_m, key) => {
    if (!Object.prototype.hasOwnProperty.call(variables, key)) return "";
    return String(variables[key] ?? "");
  });
}

function normalizeAudienceRow(row) {
  return {
    memberPk: row?.memberPk || null,
    memberId: row?.memberId || null,
    fullName: row?.fullName || null,
    phone: row?.phone || null,
    email: row?.email || null,
    lastServiceDate: toDateIso(row?.lastServiceDate),
    firstServiceDate: toDateIso(row?.firstServiceDate),
    joinDate: toDateIso(row?.joinDate),
  };
}

async function listAudienceAllMembers(churchId, limit) {
  return db.manyOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from members m
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and ${roleClause("m")}
    order by m.created_at desc
    limit $2
    `,
    [churchId, limit]
  );
}

async function listAudienceByTag(churchId, tagAliases, limit) {
  if (!Array.isArray(tagAliases) || !tagAliases.length) return [];
  return db.manyOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from members m
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and ${roleClause("m")}
      and exists (
        select 1
        from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value)
        where lower(tag.value) = any($2::text[])
      )
    order by m.created_at desc
    limit $3
    `,
    [churchId, tagAliases, limit]
  );
}

async function listAudienceByGender(churchId, gender, fallbackTagAliases, limit) {
  const key = String(gender || "")
    .trim()
    .toUpperCase();
  const tags = Array.isArray(fallbackTagAliases)
    ? fallbackTagAliases.map((item) => String(item || "").trim().toLowerCase()).filter(Boolean)
    : [];
  const hasGender = await hasDbColumn("church_member_profiles", "gender");
  const genderPredicate = hasGender
    ? `
        (
          upper(coalesce(p.gender, '')) = $2
        )
        or (
          coalesce(p.gender, '') = ''
          and cardinality($3::text[]) > 0
          and exists (
            select 1
            from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value)
            where lower(tag.value) = any($3::text[])
          )
        )
      `
    : `
        cardinality($3::text[]) > 0
        and exists (
          select 1
          from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value)
          where lower(tag.value) = any($3::text[])
        )
      `;
  return db.manyOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from members m
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and ${roleClause("m")}
      and (${genderPredicate})
    order by m.created_at desc
    limit $4
    `,
    [churchId, key, tags, limit]
  );
}

async function listAudienceParentsAndHouseholds(churchId, limit) {
  return db.manyOrNone(
    `
    with household_people as (
      select distinct c.parent_member_pk as member_pk
      from church_household_children c
      where c.church_id = $1
        and c.active = true
      union
      select distinct fr.member_pk
      from church_family_relationships fr
      where fr.church_id = $1
        and fr.active = true
        and fr.relationship_type in ('PARENT','MOTHER','FATHER','GUARDIAN','STEP_PARENT','SPOUSE')
      union
      select distinct fr.related_member_pk
      from church_family_relationships fr
      where fr.church_id = $1
        and fr.active = true
        and fr.relationship_type in ('CHILD','STEP_CHILD','SPOUSE')
    )
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from household_people hp
    join members m on m.id = hp.member_pk and m.church_id = $1
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
      and ${roleClause("m")}
    order by m.full_name asc nulls last, m.created_at desc
    limit $2
    `,
    [churchId, limit]
  );
}

async function listAudienceByAgeRange(churchId, { minAge = null, maxAge = null, fallbackTagAliases = [] } = {}, limit) {
  const low = Number.isFinite(Number(minAge)) ? Math.max(Math.trunc(Number(minAge)), 0) : null;
  const high = Number.isFinite(Number(maxAge)) ? Math.max(Math.trunc(Number(maxAge)), 0) : null;
  const tags = Array.isArray(fallbackTagAliases)
    ? fallbackTagAliases.map((item) => String(item || "").trim().toLowerCase()).filter(Boolean)
    : [];

  return db.manyOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from members m
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and ${roleClause("m")}
      and (
        (
          m.date_of_birth is not null
          and ($2::int is null or extract(year from age(current_date, m.date_of_birth))::int >= $2::int)
          and ($3::int is null or extract(year from age(current_date, m.date_of_birth))::int <= $3::int)
        )
        or (
          m.date_of_birth is null
          and cardinality($4::text[]) > 0
          and exists (
            select 1
            from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value)
            where lower(tag.value) = any($4::text[])
          )
        )
      )
    order by m.created_at desc
    limit $5
    `,
    [churchId, low, high, tags, limit]
  );
}

async function listAudienceNewMembers(churchId, limit) {
  return db.manyOrNone(
    `
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      coalesce(p.join_date, m.created_at::date) as "joinDate"
    from members m
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and ${roleClause("m")}
      and coalesce(p.join_date, m.created_at::date) >= (current_date - interval '30 day')::date
    order by coalesce(p.join_date, m.created_at::date) desc, m.created_at desc
    limit $2
    `,
    [churchId, limit]
  );
}

async function listAudienceFirstTimeVisitors(churchId, limit) {
  return db.manyOrNone(
    `
    with first_checkin as (
      select
        c.member_pk,
        min(s.service_date)::date as first_service_date,
        max(s.service_date)::date as last_service_date
      from church_checkins c
      join church_services s on s.id = c.service_id
      where c.church_id = $1
      group by c.member_pk
    )
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      fc.first_service_date as "firstServiceDate",
      fc.last_service_date as "lastServiceDate"
    from first_checkin fc
    join members m on m.id = fc.member_pk
    left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
    where m.church_id = $1
      and lower(coalesce(m.role, 'member')) = 'member'
      and ${notDepartedSql("m")}
      and ${VISITOR_MEMBER_SQL}
      and fc.first_service_date >= (current_date - interval '30 day')::date
    order by fc.first_service_date desc, m.created_at desc
    limit $2
    `,
    [churchId, limit]
  );
}

async function listAudienceMissedThreeWeeks(churchId, limit) {
  return db.manyOrNone(
    `
    with activity as (
      select
        c.member_pk,
        max(s.service_date)::date as last_service_date,
        count(*)::int as checkin_count
      from church_checkins c
      join church_services s on s.id = c.service_id
      where c.church_id = $1
      group by c.member_pk
    )
    select
      m.id as "memberPk",
      m.member_id as "memberId",
      m.full_name as "fullName",
      m.phone,
      m.email,
      a.last_service_date as "lastServiceDate"
    from activity a
    join members m on m.id = a.member_pk
    where m.church_id = $1
      and ${roleClause("m")}
      and a.checkin_count > 0
      and a.last_service_date <= (current_date - interval '21 day')::date
    order by a.last_service_date asc, m.created_at desc
    limit $2
    `,
    [churchId, limit]
  );
}

export async function listPredictedAtRiskMembers({
  churchId,
  campusId = null,
  limit = 50,
  minRiskScore = DEFAULT_AT_RISK_PREVIEW_MIN_SCORE,
  statuses = DEFAULT_FINALIZED_TX_STATUSES,
} = {}) {
  if (!churchId) return [];

  const safeLimit = Math.min(Math.max(Number(limit) || 50, 1), 500);
  const safeMinRiskScore = clampNumber(minRiskScore, 0, 100);
  const recentDays = Math.min(Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_RECENT_DAYS", DEFAULT_AT_RISK_RECENT_DAYS), 14), 90);
  const previousDays = Math.min(
    Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_PREVIOUS_DAYS", DEFAULT_AT_RISK_PREVIOUS_DAYS), recentDays + 7),
    180
  );
  const recencyBufferDays = Math.min(
    Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_RECENCY_BUFFER_DAYS", DEFAULT_AT_RISK_RECENCY_BUFFER_DAYS), 7),
    120
  );
  const recencySpanDays = Math.min(
    Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_RECENCY_SPAN_DAYS", DEFAULT_AT_RISK_RECENCY_SPAN_DAYS), 7),
    180
  );
  const statusList = Array.isArray(statuses)
    ? statuses.map((value) => normalizeUpperToken(value)).filter(Boolean)
    : [];
  const finalizedStatuses = statusList.length ? statusList : DEFAULT_FINALIZED_TX_STATUSES.slice();

  const [hasTxOnBehalfMember, hasPiOnBehalfMember] = await Promise.all([
    hasDbColumn("transactions", "on_behalf_of_member_id"),
    hasDbColumn("payment_intents", "on_behalf_of_member_id"),
  ]);
  const atRiskMemberExpr = hasPiOnBehalfMember
    ? "pi.on_behalf_of_member_id"
    : hasTxOnBehalfMember
      ? "t.on_behalf_of_member_id"
      : null;

  const givingRollupCte = atRiskMemberExpr
    ? `
      giving_rollup as (
        select
          ${atRiskMemberExpr} as member_pk,
          coalesce(sum(case when t.created_at >= w.recent_start::timestamp then t.amount end), 0)::numeric(12,2) as recent_giving,
          coalesce(sum(case when t.created_at >= w.previous_start::timestamp and t.created_at < w.recent_start::timestamp then t.amount end), 0)::numeric(12,2) as previous_giving
        from transactions t
        join payment_intents pi on pi.id = t.payment_intent_id
        cross join windows w
        where t.church_id = $1
          and ${TX_STATUS_EXPR} = any($2::text[])
          and ${NON_TICKET_INTENT_SQL}
          and ${atRiskMemberExpr} is not null
          and t.created_at >= w.previous_start::timestamp
        group by ${atRiskMemberExpr}
      )
      `
    : `
      giving_rollup as (
        select
          null::uuid as member_pk,
          0::numeric(12,2) as recent_giving,
          0::numeric(12,2) as previous_giving
        where false
      )
      `;

  const rows = await db.manyOrNone(
    `
    with windows as (
      select
        (current_date - ($6::int * interval '1 day'))::date as recent_start,
        (current_date - ($7::int * interval '1 day'))::date as previous_start,
        $8::int as recency_buffer_days,
        $9::int as recency_span_days
    ),
    attendance_rollup as (
      select
        c.member_pk,
        max(s.service_date)::date as last_service_date,
        count(*) filter (where s.service_date >= w.recent_start)::int as recent_attendance,
        count(*) filter (where s.service_date >= w.previous_start and s.service_date < w.recent_start)::int as previous_attendance
      from church_checkins c
      join church_services s on s.id = c.service_id
      cross join windows w
      where c.church_id = $1
        and s.service_date >= w.previous_start
        and ($3::uuid is null or s.campus_id = $3::uuid)
      group by c.member_pk
    ),
    ${givingRollupCte},
    baseline as (
      select
        m.id as "memberPk",
        m.member_id as "memberId",
        m.full_name as "fullName",
        m.phone,
        m.email,
        a.last_service_date as "lastServiceDate",
        coalesce(a.previous_attendance, 0)::int as "previousAttendance",
        coalesce(a.recent_attendance, 0)::int as "recentAttendance",
        coalesce(g.previous_giving, 0)::numeric(12,2) as "previousGiving",
        coalesce(g.recent_giving, 0)::numeric(12,2) as "recentGiving"
      from members m
      join attendance_rollup a on a.member_pk = m.id
      left join giving_rollup g on g.member_pk = m.id
      where m.church_id = $1
        and lower(coalesce(m.role, 'member')) = 'member'
        and ${notDepartedSql("m")}
        and coalesce(a.previous_attendance, 0) > 0
    ),
    scored as (
      select
        b.*,
        greatest(b."previousAttendance" - b."recentAttendance", 0)::int as "attendanceDropCount",
        case
          when b."previousAttendance" > 0
          then round((greatest(b."previousAttendance" - b."recentAttendance", 0)::numeric / b."previousAttendance") * 100, 2)
          else 0::numeric
        end as "attendanceDropPct",
        greatest(b."previousGiving" - b."recentGiving", 0)::numeric(12,2) as "givingDropAmount",
        case
          when b."previousGiving" > 0
          then round((greatest(b."previousGiving" - b."recentGiving", 0) / b."previousGiving") * 100, 2)
          else 0::numeric
        end as "givingDropPct",
        greatest((current_date - b."lastServiceDate"), 0)::int as "daysSinceLastService",
        least(
          100::numeric,
          greatest(
            0::numeric,
            (
              (
                case
                  when b."previousAttendance" > 0
                  then (greatest(b."previousAttendance" - b."recentAttendance", 0)::numeric / b."previousAttendance") * 100
                  else 0::numeric
                end
              ) * 0.55
              +
              (
                case
                  when b."previousGiving" > 0
                  then (greatest(b."previousGiving" - b."recentGiving", 0) / b."previousGiving") * 100
                  else 0::numeric
                end
              ) * 0.30
              +
              (
                case
                  when (current_date - b."lastServiceDate")::int > w.recency_buffer_days
                  then least(
                    100::numeric,
                    greatest(
                      0::numeric,
                      (((current_date - b."lastServiceDate")::numeric - w.recency_buffer_days::numeric) / nullif(w.recency_span_days::numeric, 0)) * 100
                    )
                  )
                  else 0::numeric
                end
              ) * 0.15
            )
          )
        )::numeric(10,2) as "riskScore"
      from baseline b
      cross join windows w
    ),
    filtered as (
      select
        s.*,
        case
          when s."riskScore" >= 80 then 'CRITICAL'
          when s."riskScore" >= 65 then 'HIGH'
          when s."riskScore" >= 45 then 'MEDIUM'
          else 'LOW'
        end as "riskBand",
        case
          when s."riskScore" >= 80 then 'CARE_CALL_24H'
          when s."riskScore" >= 65 then 'PASTORAL_CHECKIN_72H'
          when s."riskScore" >= 45 then 'REENGAGE_MESSAGE_7D'
          else 'MONITOR'
        end as "campaignTrigger"
      from scored s
      where s."riskScore" >= $4::numeric
    )
    select
      "memberPk",
      "memberId",
      "fullName",
      phone,
      email,
      "lastServiceDate",
      "previousAttendance",
      "recentAttendance",
      "previousGiving",
      "recentGiving",
      "attendanceDropCount",
      "attendanceDropPct",
      "givingDropAmount",
      "givingDropPct",
      "daysSinceLastService",
      "riskScore",
      "riskBand",
      "campaignTrigger"
    from filtered
    order by
      "riskScore" desc,
      "attendanceDropPct" desc,
      "givingDropPct" desc,
      "daysSinceLastService" desc,
      "fullName" asc
    limit $5
    `,
    [
      churchId,
      finalizedStatuses,
      campusId,
      safeMinRiskScore,
      safeLimit,
      recentDays,
      previousDays,
      recencyBufferDays,
      recencySpanDays,
    ]
  );
  return rows.map(normalizePredictiveAtRiskRow);
}

export async function listChurchBroadcastAudience({ churchId, segmentKey, segmentTag = "", limit = 500 }) {
  const key = normalizeBroadcastSegmentKey(segmentKey);
  const maxLimit = Math.min(Math.max(Number(limit) || 500, 1), 5000);
  const segmentKeys = key
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
  if (segmentKeys.length > 1) {
    const combined = [];
    const seen = new Set();
    for (const itemKey of segmentKeys) {
      const result = await listChurchBroadcastAudience({ churchId, segmentKey: itemKey, segmentTag, limit: maxLimit });
      for (const row of result.audience || []) {
        const id = String(row?.memberPk || row?.memberId || "").trim();
        if (!id || seen.has(id)) continue;
        seen.add(id);
        combined.push(row);
        if (combined.length >= maxLimit) break;
      }
      if (combined.length >= maxLimit) break;
    }
    return {
      segmentKey: key,
      segmentTag: null,
      count: combined.length,
      audience: combined,
    };
  }
  const childMax = CHURCH_LIFE_AGE_BOUNDARIES.childMax;
  const youthMax = CHURCH_LIFE_AGE_BOUNDARIES.youthMax;
  const seniorMin = CHURCH_LIFE_AGE_BOUNDARIES.seniorMin;

  let rows = [];
  if (key === "ALL_MEMBERS") rows = await listAudienceAllMembers(churchId, maxLimit);
  else if (key === "NEW_MEMBERS_30D") rows = await listAudienceNewMembers(churchId, maxLimit);
  else if (key === "FIRST_TIME_VISITORS") rows = await listAudienceFirstTimeVisitors(churchId, maxLimit);
  else if (key === "MISSED_3_WEEKS") rows = await listAudienceMissedThreeWeeks(churchId, maxLimit);
  else if (key === "AT_RISK_PREDICTED_HIGH")
    rows = await listPredictedAtRiskMembers({
      churchId,
      limit: maxLimit,
      minRiskScore: DEFAULT_AT_RISK_TRIGGER_MIN_SCORE,
    });
  else if (key === "CHILDREN") rows = await listAudienceByAgeRange(churchId, { minAge: 0, maxAge: childMax }, maxLimit);
  else if (key === "YOUTH")
    rows = await listAudienceByAgeRange(
      churchId,
      { minAge: childMax + 1, maxAge: youthMax, fallbackTagAliases: buildTagAliases("youth") },
      maxLimit
    );
  else if (key === "ADULTS")
    rows = await listAudienceByAgeRange(churchId, { minAge: youthMax + 1, maxAge: seniorMin - 1 }, maxLimit);
  else if (key === "SENIORS") rows = await listAudienceByAgeRange(churchId, { minAge: seniorMin, maxAge: null }, maxLimit);
  else if (key === "MEN") rows = await listAudienceByGender(churchId, "MALE", ["men", "mens", "brothers"], maxLimit);
  else if (key === "WOMEN") rows = await listAudienceByGender(churchId, "FEMALE", buildTagAliases("women"), maxLimit);
  else if (key === "PARENTS" || key === "HOUSEHOLDS" || key === "FAMILIES")
    rows = await listAudienceParentsAndHouseholds(churchId, maxLimit);
  else if (key === "TAG") rows = await listAudienceByTag(churchId, buildTagAliases(segmentTag), maxLimit);
  else rows = await listAudienceAllMembers(churchId, maxLimit);

  const audience = rows.map(normalizeAudienceRow);
  return {
    segmentKey: key,
    segmentTag: key === "TAG" ? String(segmentTag || "").trim() : null,
    count: audience.length,
    audience,
  };
}

export async function sendChurchInAppBroadcast({
  churchId,
  createdBy = null,
  title,
  body,
  segmentKey,
  segmentTag = "",
  data = null,
  excludeMemberPks = null,
}) {
  const cleanTitle = truncate(title, 140);
  const cleanBody = truncate(body, 2000);
  if (!cleanTitle) throw new Error("title is required");
  if (!cleanBody) throw new Error("body is required");

  const audienceResult = await listChurchBroadcastAudience({
    churchId,
    segmentKey,
    segmentTag,
    limit: 5000,
  });
  const excludedPkSet =
    excludeMemberPks && (Array.isArray(excludeMemberPks) || excludeMemberPks instanceof Set)
      ? new Set(Array.from(excludeMemberPks, (pk) => String(pk)))
      : null;
  const recipients = excludedPkSet
    ? audienceResult.audience.filter((member) => !excludedPkSet.has(String(member.memberPk)))
    : audienceResult.audience;

  const key = audienceResult.segmentKey;
  const tag = audienceResult.segmentTag || null;
  const payload = data && typeof data === "object" ? data : {};

  const baseRow = await db.one(
    `
    insert into church_broadcasts (
      church_id,
      segment_key,
      segment_tag,
      title,
      body,
      data_json,
      status,
      audience_count,
      sent_count,
      failed_count,
      created_by,
      created_at,
      sent_at
    )
    values (
      $1,$2,$3,$4,$5,$6::jsonb,
      case when $7::int = 0 then 'FAILED' else 'SENT' end,
      $7,0,0,$8,now(),case when $7::int = 0 then null else now() end
    )
    returning
      id,
      church_id as "churchId",
      segment_key as "segmentKey",
      segment_tag as "segmentTag",
      title,
      body,
      data_json as "dataJson",
      status,
      audience_count as "audienceCount",
      sent_count as "sentCount",
      failed_count as "failedCount",
      created_by as "createdBy",
      created_at as "createdAt",
      sent_at as "sentAt"
    `,
    [churchId, key, tag, cleanTitle, cleanBody, JSON.stringify(payload), recipients.length, createdBy]
  );

  if (!recipients.length) {
    return {
      broadcast: baseRow,
      summary: { audienceCount: 0, sentCount: 0, failedCount: 0 },
      recipients: [],
    };
  }

  let sentCount = 0;
  let failedCount = 0;
  const recipientRows = [];

  for (const member of recipients) {
    try {
      const notification = await createNotification({
        churchId,
        memberId: member.memberPk,
        type: "CHURCH_BROADCAST",
        title: cleanTitle,
        body: cleanBody,
        data: {
          churchId,
          broadcastId: baseRow.id,
          segmentKey: key,
          segmentTag: tag,
          ...payload,
        },
        sendPush: true,
      });

      const row = await db.one(
        `
        insert into church_broadcast_recipients (
          broadcast_id, church_id, member_pk, member_id, notification_id, status, created_at
        )
        values ($1,$2,$3,$4,$5,'SENT',now())
        returning
          id,
          broadcast_id as "broadcastId",
          church_id as "churchId",
          member_pk as "memberPk",
          member_id as "memberId",
          notification_id as "notificationId",
          status,
          error,
          created_at as "createdAt",
          read_at as "readAt"
        `,
        [baseRow.id, churchId, member.memberPk, member.memberId || null, notification?.id || null]
      );
      recipientRows.push(row);
      sentCount += 1;
    } catch (err) {
      failedCount += 1;
      const row = await db.one(
        `
        insert into church_broadcast_recipients (
          broadcast_id, church_id, member_pk, member_id, notification_id, status, error, created_at
        )
        values ($1,$2,$3,$4,null,'FAILED',$5,now())
        returning
          id,
          broadcast_id as "broadcastId",
          church_id as "churchId",
          member_pk as "memberPk",
          member_id as "memberId",
          notification_id as "notificationId",
          status,
          error,
          created_at as "createdAt",
          read_at as "readAt"
        `,
        [baseRow.id, churchId, member.memberPk, member.memberId || null, truncate(err?.message || err, 1000)]
      );
      recipientRows.push(row);
    }
  }

  const finalStatus = failedCount === 0 ? "SENT" : sentCount > 0 ? "PARTIAL" : "FAILED";
  const updated = await db.one(
    `
    update church_broadcasts
    set
      status = $2,
      sent_count = $3,
      failed_count = $4,
      sent_at = case when $3::int > 0 then coalesce(sent_at, now()) else sent_at end
    where id=$1
    returning
      id,
      church_id as "churchId",
      segment_key as "segmentKey",
      segment_tag as "segmentTag",
      title,
      body,
      data_json as "dataJson",
      status,
      audience_count as "audienceCount",
      sent_count as "sentCount",
      failed_count as "failedCount",
      created_by as "createdBy",
      created_at as "createdAt",
      sent_at as "sentAt"
    `,
    [baseRow.id, finalStatus, sentCount, failedCount]
  );

  return {
    broadcast: updated,
    summary: {
      audienceCount: recipients.length,
      sentCount,
      failedCount,
    },
    recipients: recipientRows,
  };
}

async function reserveAutoCampaignRun({
  churchId,
  campaignKey,
  minAudienceCount = 0,
  details = {},
} = {}) {
  const inserted = await db.oneOrNone(
    `
    insert into church_growth_auto_campaign_runs (
      church_id,
      campaign_key,
      run_date,
      status,
      min_audience_count,
      details
    )
    values ($1,$2,current_date,'SKIPPED',$3,$4::jsonb)
    on conflict do nothing
    returning
      id,
      church_id as "churchId",
      campaign_key as "campaignKey",
      run_date as "runDate",
      status,
      audience_count as "audienceCount",
      sent_count as "sentCount",
      failed_count as "failedCount",
      min_audience_count as "minAudienceCount",
      broadcast_id as "broadcastId",
      details,
      error,
      created_at as "createdAt",
      updated_at as "updatedAt"
    `,
    [churchId, campaignKey, minAudienceCount, JSON.stringify(details || {})]
  );
  if (inserted?.id) return { created: true, row: inserted };

  const existing = await db.oneOrNone(
    `
    select
      id,
      church_id as "churchId",
      campaign_key as "campaignKey",
      run_date as "runDate",
      status,
      audience_count as "audienceCount",
      sent_count as "sentCount",
      failed_count as "failedCount",
      min_audience_count as "minAudienceCount",
      broadcast_id as "broadcastId",
      details,
      error,
      created_at as "createdAt",
      updated_at as "updatedAt"
    from church_growth_auto_campaign_runs
    where church_id = $1
      and campaign_key = $2
      and run_date = current_date
    limit 1
    `,
    [churchId, campaignKey]
  );
  return { created: false, row: existing };
}

async function finalizeAutoCampaignRun(runId, payload = {}) {
  const status = String(payload?.status || "SKIPPED").trim().toUpperCase();
  const audienceCount = Number(payload?.audienceCount || 0);
  const sentCount = Number(payload?.sentCount || 0);
  const failedCount = Number(payload?.failedCount || 0);
  const details = payload?.details && typeof payload.details === "object" ? payload.details : {};
  const broadcastId = payload?.broadcastId || null;
  const error = payload?.error ? truncate(payload.error, 1000) : null;
  return db.one(
    `
    update church_growth_auto_campaign_runs
    set
      status = $2,
      audience_count = $3,
      sent_count = $4,
      failed_count = $5,
      broadcast_id = $6,
      details = coalesce(details, '{}'::jsonb) || $7::jsonb,
      error = $8,
      updated_at = now()
    where id = $1
    returning
      id,
      church_id as "churchId",
      campaign_key as "campaignKey",
      run_date as "runDate",
      status,
      audience_count as "audienceCount",
      sent_count as "sentCount",
      failed_count as "failedCount",
      min_audience_count as "minAudienceCount",
      broadcast_id as "broadcastId",
      details,
      error,
      created_at as "createdAt",
      updated_at as "updatedAt"
    `,
    [runId, status, audienceCount, sentCount, failedCount, broadcastId, JSON.stringify(details), error]
  );
}

export async function runAtRiskAutoCampaignForChurch({ churchId, actorId = null } = {}) {
  const id = String(churchId || "").trim();
  if (!id) {
    return {
      churchId: null,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: "SKIPPED",
      reason: "missing_church_id",
      sentCount: 0,
      failedCount: 0,
      audienceCount: 0,
    };
  }

  const minAudienceCount = Math.min(
    Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_AUTO_CAMPAIGN_MIN_AUDIENCE", DEFAULT_AT_RISK_AUTO_CAMPAIGN_MIN_AUDIENCE), 1),
    10000
  );
  const reserve = await reserveAutoCampaignRun({
    churchId: id,
    campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
    minAudienceCount,
    details: { source: "church-growth-jobs", segmentKey: "AT_RISK_PREDICTED_HIGH" },
  });
  if (!reserve?.created) {
    return {
      churchId: id,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: "SKIPPED",
      reason: "already_ran_today",
      alreadyRan: true,
      sentCount: Number(reserve?.row?.sentCount || 0),
      failedCount: Number(reserve?.row?.failedCount || 0),
      audienceCount: Number(reserve?.row?.audienceCount || 0),
      run: reserve?.row || null,
    };
  }

  const runId = reserve.row.id;
  const audiencePreview = await listChurchBroadcastAudience({
    churchId: id,
    segmentKey: "AT_RISK_PREDICTED_HIGH",
    limit: 5000,
  });
  const audienceCount = Number(audiencePreview?.count || 0);
  if (audienceCount < minAudienceCount) {
    const row = await finalizeAutoCampaignRun(runId, {
      status: "SKIPPED",
      audienceCount,
      sentCount: 0,
      failedCount: 0,
      details: {
        reason: "below_threshold",
        minAudienceCount,
        audienceCount,
      },
    });
    return {
      churchId: id,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: "SKIPPED",
      reason: "below_threshold",
      sentCount: 0,
      failedCount: 0,
      audienceCount,
      run: row,
    };
  }

  // Per-member cooldown: staying in the at-risk segment must not mean a nudge every
  // night. Members already messaged by this campaign within the window are excluded;
  // if nobody fresh remains, the run is skipped entirely.
  const cooldownDays = Math.min(
    Math.max(parseIntEnv("CHURCH_GROWTH_AT_RISK_AUTO_CAMPAIGN_COOLDOWN_DAYS", 14), 1),
    365
  );
  const recentlyNudged = await db.manyOrNone(
    `
    select distinct r.member_pk as "memberPk"
    from church_broadcast_recipients r
    join church_broadcasts b on b.id = r.broadcast_id
    where r.church_id = $1
      and coalesce(b.data_json->>'autoCampaignKey', '') = $2
      and r.status = 'SENT'
      and r.created_at >= now() - ($3::int * interval '1 day')
    `,
    [id, AUTO_CAMPAIGN_KEY_AT_RISK, cooldownDays]
  );
  const cooldownPks = new Set(recentlyNudged.map((row) => String(row.memberPk)));
  const freshAudienceCount = (audiencePreview?.audience || []).filter(
    (member) => !cooldownPks.has(String(member.memberPk))
  ).length;
  if (freshAudienceCount === 0) {
    const row = await finalizeAutoCampaignRun(runId, {
      status: "SKIPPED",
      audienceCount,
      sentCount: 0,
      failedCount: 0,
      details: {
        reason: "cooldown_no_fresh_audience",
        cooldownDays,
        audienceCount,
        recentlyNudgedCount: cooldownPks.size,
      },
    });
    return {
      churchId: id,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: "SKIPPED",
      reason: "cooldown_no_fresh_audience",
      sentCount: 0,
      failedCount: 0,
      audienceCount,
      run: row,
    };
  }

  const titleTemplate = process.env.CHURCH_GROWTH_AT_RISK_AUTO_CAMPAIGN_TITLE || DEFAULT_AT_RISK_AUTO_CAMPAIGN_TITLE;
  const bodyTemplate = process.env.CHURCH_GROWTH_AT_RISK_AUTO_CAMPAIGN_BODY || DEFAULT_AT_RISK_AUTO_CAMPAIGN_BODY;
  const title = truncate(fillTemplate(titleTemplate, { count: freshAudienceCount }), 140) || DEFAULT_AT_RISK_AUTO_CAMPAIGN_TITLE;
  const body = truncate(fillTemplate(bodyTemplate, { count: freshAudienceCount }), 2000) || DEFAULT_AT_RISK_AUTO_CAMPAIGN_BODY;

  try {
    const sent = await sendChurchInAppBroadcast({
      churchId: id,
      createdBy: actorId,
      title,
      body,
      segmentKey: "AT_RISK_PREDICTED_HIGH",
      excludeMemberPks: cooldownPks,
      data: {
        autoCampaign: true,
        autoCampaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
        autoCampaignRunDate: toDateIso(new Date()),
      },
    });
    const sentCount = Number(sent?.summary?.sentCount || 0);
    const failedCount = Number(sent?.summary?.failedCount || 0);
    const finalStatus = sentCount > 0 ? "SENT" : "FAILED";
    const row = await finalizeAutoCampaignRun(runId, {
      status: finalStatus,
      audienceCount: Number(sent?.summary?.audienceCount || audienceCount),
      sentCount,
      failedCount,
      broadcastId: sent?.broadcast?.id || null,
      details: {
        reason: finalStatus === "SENT" ? "sent" : "no_recipients_sent",
        minAudienceCount,
        audienceCount: Number(sent?.summary?.audienceCount || audienceCount),
      },
    });
    return {
      churchId: id,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: finalStatus,
      sentCount,
      failedCount,
      audienceCount: Number(sent?.summary?.audienceCount || audienceCount),
      broadcastId: sent?.broadcast?.id || null,
      run: row,
    };
  } catch (err) {
    const row = await finalizeAutoCampaignRun(runId, {
      status: "FAILED",
      audienceCount,
      sentCount: 0,
      failedCount: 0,
      details: {
        reason: "send_failed",
        minAudienceCount,
        audienceCount,
      },
      error: err?.message || String(err),
    });
    return {
      churchId: id,
      campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
      status: "FAILED",
      reason: "send_failed",
      sentCount: 0,
      failedCount: 0,
      audienceCount,
      error: truncate(err?.message || err, 200),
      run: row,
    };
  }
}

export async function runChurchGrowthAutoCampaignsBatch({ churchIds = [] } = {}) {
  const ids = Array.isArray(churchIds)
    ? churchIds
        .map((value) => String(value || "").trim())
        .filter(Boolean)
    : [];
  if (!ids.length) {
    return {
      processedChurches: 0,
      sentCampaigns: 0,
      skippedCampaigns: 0,
      failedCampaigns: 0,
      alreadyRan: 0,
      churches: [],
    };
  }

  const rows = [];
  let sentCampaigns = 0;
  let skippedCampaigns = 0;
  let failedCampaigns = 0;
  let alreadyRan = 0;

  for (const churchId of ids) {
    try {
      const result = await runAtRiskAutoCampaignForChurch({ churchId, actorId: null });
      const status = String(result?.status || "").toUpperCase();
      if (result?.alreadyRan) alreadyRan += 1;
      if (status === "SENT") sentCampaigns += 1;
      else if (status === "FAILED") failedCampaigns += 1;
      else skippedCampaigns += 1;
      rows.push(result);
    } catch (err) {
      failedCampaigns += 1;
      rows.push({
        churchId,
        campaignKey: AUTO_CAMPAIGN_KEY_AT_RISK,
        status: "FAILED",
        reason: "job_error",
        error: truncate(err?.message || err, 200),
      });
    }
  }

  return {
    processedChurches: ids.length,
    sentCampaigns,
    skippedCampaigns,
    failedCampaigns,
    alreadyRan,
    churches: rows,
  };
}

export async function previewAutoFollowups({ churchId, sampleLimit = 25 } = {}) {
  const limit = Math.min(Math.max(Number(sampleLimit) || 25, 1), 200);
  const previewMinRiskScore = clampNumber(
    parseIntEnv("CHURCH_GROWTH_AT_RISK_PREVIEW_MIN_SCORE", DEFAULT_AT_RISK_PREVIEW_MIN_SCORE),
    0,
    100
  );
  const [firstTimeVisitors, missedThreeWeeks, atRiskPredicted] = await Promise.all([
    db.manyOrNone(
      `
      with first_checkin as (
        select c.member_pk, min(s.service_date)::date as first_service_date
        from church_checkins c
        join church_services s on s.id = c.service_id
        where c.church_id = $1
        group by c.member_pk
      )
      select
        m.id as "memberPk",
        m.member_id as "memberId",
        m.full_name as "fullName",
        m.phone,
        m.email,
        fc.first_service_date as "firstServiceDate"
      from first_checkin fc
      join members m on m.id = fc.member_pk
      left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
      where m.church_id = $1
        and lower(coalesce(m.role, 'member')) = 'member'
        and ${notDepartedSql("m")}
        and ${VISITOR_MEMBER_SQL}
        and fc.first_service_date >= (current_date - interval '14 day')::date
        -- Churpay follows these up itself (visitor-followups.js): they are not a person's task
        and not ${churpayFollowsSql("m.id", "$1")}
      order by fc.first_service_date desc, m.created_at desc
      limit $2
      `,
      [churchId, limit]
    ),
    db.manyOrNone(
      `
      with activity as (
        select c.member_pk, max(s.service_date)::date as last_service_date, count(*)::int as checkins
        from church_checkins c
        join church_services s on s.id = c.service_id
        where c.church_id = $1
        group by c.member_pk
      )
      select
        m.id as "memberPk",
        m.member_id as "memberId",
        m.full_name as "fullName",
        m.phone,
        m.email,
        a.last_service_date as "lastServiceDate"
      from activity a
      join members m on m.id = a.member_pk
      where m.church_id = $1
        and lower(coalesce(m.role, 'member')) = 'member'
        and ${notDepartedSql("m")}
        and a.checkins > 0
        and a.last_service_date <= (current_date - interval '21 day')::date
      order by a.last_service_date asc, m.created_at desc
      limit $2
      `,
      [churchId, limit]
    ),
    listPredictedAtRiskMembers({
      churchId,
      limit,
      minRiskScore: previewMinRiskScore,
    }),
  ]);

  return {
    firstTimeVisitors: firstTimeVisitors.map(normalizeAudienceRow),
    missedThreeWeeks: missedThreeWeeks.map(normalizeAudienceRow),
    atRiskPredicted,
    meta: { sampleLimit: limit, minRiskScore: previewMinRiskScore },
  };
}

async function insertAutoFollowupsByRule({
  churchId,
  actorId = null,
  rule,
  title,
  followupType,
  priority = "MEDIUM",
  dueOffsetDays = 3,
  limitPerRun = 200,
}) {
  const marker = `[AUTO_RULE:${rule}]`;
  if (rule === "AT_RISK_PREDICTED") {
    const triggerMinRiskScore = clampNumber(
      parseIntEnv("CHURCH_GROWTH_AT_RISK_TRIGGER_MIN_SCORE", DEFAULT_AT_RISK_TRIGGER_MIN_SCORE),
      0,
      100
    );
    const candidates = await listPredictedAtRiskMembers({
      churchId,
      limit: limitPerRun,
      minRiskScore: triggerMinRiskScore,
    });
    if (!candidates.length) return [];

    const created = [];
    await db.tx(async (t) => {
      for (const candidate of candidates) {
        const memberPk = String(candidate?.memberPk || "").trim();
        if (!memberPk) continue;
        const existing = await t.oneOrNone(
          `
          select id
          from church_followups
          where church_id=$1
            and member_pk=$2
            and status in ('OPEN','IN_PROGRESS')
            and coalesce(details, '') like '%' || $3 || '%'
          limit 1
          `,
          [churchId, memberPk, marker]
        );
        if (existing) continue;

        const riskBand = String(candidate?.riskBand || resolveAtRiskBand(candidate?.riskScore)).toUpperCase();
        const campaignTrigger = String(candidate?.campaignTrigger || resolveAtRiskCampaignTrigger(candidate?.riskScore)).toUpperCase();
        const riskScore = Number(candidate?.riskScore || 0);
        const followupPriority = riskBand === "CRITICAL" ? "URGENT" : priority;
        const dueDays = riskBand === "CRITICAL" ? 1 : dueOffsetDays;
        const dynamicTitle = riskBand === "CRITICAL" ? `${title} (critical)` : title;
        const details = `${marker} RiskScore=${riskScore.toFixed(2)} Band=${riskBand} Trigger=${campaignTrigger} LastService=${toDateIso(
          candidate?.lastServiceDate
        ) || "-"}`;
        const followup = await t.one(
          `
          insert into church_followups (
            church_id,
            member_pk,
            member_id,
            followup_type,
            status,
            priority,
            title,
            details,
            due_at,
            created_by,
            updated_by
          )
          values ($1,$2,$3,$4,'OPEN',$5,$6,$7, now() + ($8::int * interval '1 day'),$9,$9)
          returning id, church_id as "churchId"
          `,
          [
            churchId,
            memberPk,
            candidate?.memberId || null,
            followupType,
            followupPriority,
            dynamicTitle,
            details,
            dueDays,
            actorId,
          ]
        );
        const taskTitle =
          campaignTrigger === "CARE_CALL_24H"
            ? "Urgent pastoral call within 24h"
            : campaignTrigger === "PASTORAL_CHECKIN_72H"
              ? "Pastoral check-in within 72h"
              : "Re-engagement check-in this week";
        await t.none(
          `
          insert into church_followup_tasks (
            church_id, followup_id, title, status, created_by, updated_by
          )
          values ($1,$2,$3,'TODO',$4,$4)
          `,
          [churchId, followup.id, taskTitle, actorId]
        );
        created.push({ followupId: followup.id, churchId: followup.churchId });
      }
    });
    return created;
  }

  if (rule === "FIRST_TIME_VISITOR") {
    const rows = await db.manyOrNone(
      `
      with candidates as (
        with first_checkin as (
          select c.member_pk, min(s.service_date)::date as first_service_date
          from church_checkins c
          join church_services s on s.id = c.service_id
          where c.church_id = $1
          group by c.member_pk
        )
        select
          m.id as member_pk,
          m.member_id,
          m.full_name,
          fc.first_service_date
        from first_checkin fc
        join members m on m.id = fc.member_pk
        left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
        where m.church_id = $1
          and lower(coalesce(m.role, 'member')) = 'member'
          and ${notDepartedSql("m")}
          and ${VISITOR_MEMBER_SQL}
          and fc.first_service_date >= (current_date - interval '14 day')::date
          -- Churpay follows these up itself (founder 2026-11-21): no task is opened for a person
          and not ${churpayFollowsSql("m.id", "$1")}
          and not exists (
            select 1
            from church_followups f
            where f.church_id = $1
              and f.member_pk = m.id
              and (
                coalesce(f.details, '') like '%' || $2 || '%'
                or coalesce(f.details, '') like '%First service on ' || to_char(fc.first_service_date, 'YYYY-MM-DD') || '%'
                or (f.followup_type = $3 and f.title = $5)
                or (f.followup_type = 'VISITOR_CALL' and f.created_at >= fc.first_service_date
                    and not (f.status = 'CLOSED' and coalesce(f.notes, '') like 'Result: Churpay is following up.%'))
              )
          )
        order by fc.first_service_date desc, m.created_at desc
        limit $8
      ),
      inserted as (
        insert into church_followups (
          church_id,
          member_pk,
          member_id,
          followup_type,
          status,
          priority,
          title,
          details,
          due_at,
          created_by,
          updated_by
        )
        select
          $1,
          c.member_pk,
          c.member_id,
          $3,
          'OPEN',
          $4,
          $5,
          $2 || ' First service on ' || to_char(c.first_service_date, 'YYYY-MM-DD'),
          now() + ($6::int * interval '1 day'),
          $7,
          $7
        from candidates c
        returning id, member_pk, member_id, church_id
      )
      insert into church_followup_tasks (
        church_id, followup_id, title, status, created_by, updated_by
      )
      select church_id, id, 'Welcome call and prayer', 'TODO', $7, $7
      from inserted
      returning
        followup_id as "followupId",
        church_id as "churchId"
      `,
      [churchId, marker, followupType, priority, title, dueOffsetDays, actorId, limitPerRun]
    );
    return rows;
  }

  const rows = await db.manyOrNone(
    `
    with candidates as (
      with activity as (
        select c.member_pk, max(s.service_date)::date as last_service_date, count(*)::int as checkins
        from church_checkins c
        join church_services s on s.id = c.service_id
        where c.church_id = $1
        group by c.member_pk
      )
      select
        m.id as member_pk,
        m.member_id,
        m.full_name,
        a.last_service_date
      from activity a
      join members m on m.id = a.member_pk
      where m.church_id = $1
        and lower(coalesce(m.role, 'member')) = 'member'
        and ${notDepartedSql("m")}
        and a.checkins > 0
        and a.last_service_date <= (current_date - interval '21 day')::date
        and not exists (
          select 1
          from church_followups f
          where f.church_id=$1
            and f.member_pk = m.id
            and f.status in ('OPEN','IN_PROGRESS')
            and coalesce(f.details, '') like '%' || $2 || '%'
        )
      order by a.last_service_date asc, m.created_at desc
      limit $8
    ),
    inserted as (
      insert into church_followups (
        church_id,
        member_pk,
        member_id,
        followup_type,
        status,
        priority,
        title,
        details,
        due_at,
        created_by,
        updated_by
      )
      select
        $1,
        c.member_pk,
        c.member_id,
        $3,
        'OPEN',
        $4,
        $5,
        $2 || ' Last check-in on ' || to_char(c.last_service_date, 'YYYY-MM-DD'),
        now() + ($6::int * interval '1 day'),
        $7,
        $7
      from candidates c
      returning id, member_pk, member_id, church_id
    )
    insert into church_followup_tasks (
      church_id, followup_id, title, status, created_by, updated_by
    )
    select church_id, id, 'Reach out and pastoral check-in', 'TODO', $7, $7
    from inserted
    returning
      followup_id as "followupId",
      church_id as "churchId"
    `,
    [churchId, marker, followupType, priority, title, dueOffsetDays, actorId, limitPerRun]
  );
  return rows;
}

export async function generateChurchAutoFollowups({ churchId, actorId = null, limitPerRule = 200 } = {}) {
  const limit = Math.min(Math.max(Number(limitPerRule) || 200, 1), 1000);
  const [firstTimeRows, missedRows, atRiskRows] = await Promise.all([
    insertAutoFollowupsByRule({
      churchId,
      actorId,
      rule: "FIRST_TIME_VISITOR",
      title: "First-time visitor welcome follow-up",
      followupType: "VISITOR_CALL",
      priority: "MEDIUM",
      dueOffsetDays: 2,
      limitPerRun: limit,
    }),
    insertAutoFollowupsByRule({
      churchId,
      actorId,
      rule: "MISSED_3_WEEKS",
      title: "Missed 3 weeks member follow-up",
      followupType: "CARE",
      priority: "HIGH",
      dueOffsetDays: 1,
      limitPerRun: limit,
    }),
    insertAutoFollowupsByRule({
      churchId,
      actorId,
      rule: "AT_RISK_PREDICTED",
      title: "Predicted at-risk member follow-up",
      followupType: "CARE",
      priority: "HIGH",
      dueOffsetDays: 3,
      limitPerRun: limit,
    }),
  ]);

  // A visitor who came back needs no follow-up: it closes itself, so nobody has to remember to (founder 2026-11-21:
  // the system does the follow-up and reports it).
  await closeTasksChurpayFollows({ churchId }).catch((err) => { if (err?.code !== "42P01" && err?.code !== "42703") console.error("[auto-followups] churpay follows", err?.message || err); });
  await closeVisitorFollowupsThatCameBack(churchId).catch((err) => { if (err?.code !== "42P01" && err?.code !== "42703") console.error("[auto-followups] came back", err?.message || err); });
  return {
    created: {
      firstTimeVisitor: firstTimeRows.length,
      missedThreeWeeks: missedRows.length,
      atRiskPredicted: atRiskRows.length,
      total: firstTimeRows.length + missedRows.length + atRiskRows.length,
    },
  };
}

/** Open visitor follow-ups whose visitor has checked in again since: closed as "Came back". Returns how many. */
export async function closeVisitorFollowupsThatCameBack(churchId) {
  const rows = await db.manyOrNone(
    `update church_followups f
        set status = 'CLOSED', completed_at = now(), updated_at = now(),
            notes = 'Result: Came back.' || case when coalesce(f.notes, '') <> '' then E'\n' || f.notes else '' end
      where f.church_id = $1 and f.status in ('OPEN', 'IN_PROGRESS') and f.followup_type = 'VISITOR_CALL' and f.member_pk is not null
        and exists (select 1 from church_checkins c where c.church_id = $1 and c.member_pk = f.member_pk
                     and c.checked_in_at > f.created_at + interval '12 hours')
      returning f.id`,
    [churchId]
  );
  return rows.length;
}

export async function listChurchGrowthActiveChurchIds(limit = 200) {
  try {
    return await db.manyOrNone(
      `
      select c.id as "churchId"
      from churches c
      where ${CHURCH_GROWTH_ACTIVE_SQL}
      order by c.created_at desc
      limit $1
      `,
      [Math.min(Math.max(Number(limit) || 200, 1), 2000)]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return [];
    throw err;
  }
}

export async function runChurchGrowthAutoFollowupsBatch() {
  const churchLimit = Math.min(Math.max(parseIntEnv("CHURCH_GROWTH_AUTO_FOLLOWUPS_CHURCH_LIMIT", 200), 1), 2000);
  const perRuleLimit = Math.min(Math.max(parseIntEnv("CHURCH_GROWTH_AUTO_FOLLOWUPS_LIMIT_PER_RULE", 200), 1), 1000);

  const churches = await listChurchGrowthActiveChurchIds(churchLimit);
  let total = 0;
  const rows = [];

  for (const church of churches) {
    try {
      const result = await generateChurchAutoFollowups({
        churchId: church.churchId,
        actorId: null,
        limitPerRule: perRuleLimit,
      });
      rows.push({ churchId: church.churchId, ...result.created });
      total += Number(result?.created?.total || 0);
    } catch (err) {
      rows.push({
        churchId: church.churchId,
        firstTimeVisitor: 0,
        missedThreeWeeks: 0,
        atRiskPredicted: 0,
        total: 0,
        error: truncate(err?.message || err, 200),
      });
    }
  }

  return {
    processedChurches: churches.length,
    totalFollowupsCreated: total,
    churches: rows,
  };
}

export async function runVolunteerTermReviewDueBatch({
  churchIds = [],
  days = VOLUNTEER_TERM_REVIEW_DEFAULT_DAYS,
  limitPerChurch = 5000,
} = {}) {
  const normalizedChurchIds = Array.isArray(churchIds)
    ? churchIds
        .map((id) => String(id || "").trim())
        .filter(Boolean)
    : [];
  if (!normalizedChurchIds.length) {
    return {
      processedChurches: 0,
      transitionedTerms: 0,
      churches: [],
    };
  }

  const rows = [];
  let transitionedTerms = 0;
  const safeDays = Math.min(Math.max(Number(days) || VOLUNTEER_TERM_REVIEW_DEFAULT_DAYS, 1), 180);
  const safeLimit = Math.min(Math.max(Number(limitPerChurch) || 5000, 1), 20000);

  for (const churchId of normalizedChurchIds) {
    try {
      const result = await db.one(
        `
        with candidates as (
          select t.id
          from volunteer_role_terms t
          where t.church_id = $1
            and t.status = 'ACTIVE'
            and t.end_date is not null
            and t.end_date <= (current_date + $2::int)
          order by t.end_date asc, t.updated_at asc
          limit $3
        ),
        updated as (
          update volunteer_role_terms t
          set
            status = 'REVIEW_DUE',
            updated_by = null,
            updated_at = now()
          from candidates c
          where t.id = c.id
          returning 1
        )
        select count(*)::int as transitioned
        from updated
        `,
        [churchId, safeDays, safeLimit]
      );
      const transitioned = Number(result?.transitioned || 0);
      transitionedTerms += transitioned;
      rows.push({
        churchId,
        transitioned,
      });
    } catch (err) {
      rows.push({
        churchId,
        transitioned: 0,
        error: truncate(err?.message || err, 200),
      });
    }
  }

  return {
    processedChurches: normalizedChurchIds.length,
    transitionedTerms,
    churches: rows,
  };
}

export async function runEventToServiceAutoSyncBatch({
  churchIds = [],
  leadHours = 24,
  limitPerRun = 500,
} = {}) {
  const normalizedChurchIds = Array.isArray(churchIds)
    ? churchIds
        .map((id) => String(id || "").trim())
        .filter(Boolean)
    : [];
  if (!normalizedChurchIds.length) {
    return {
      processedChurches: 0,
      totalServicesCreated: 0,
      churches: [],
    };
  }

  const safeLeadHours = Math.min(Math.max(Number(leadHours) || 24, 1), 240);
  const safeLimit = Math.min(Math.max(Number(limitPerRun) || 500, 1), 5000);
  const rows = [];
  const perChurchCounts = new Map(normalizedChurchIds.map((id) => [id, 0]));

  try {
    const inserted = await db.manyOrNone(
      `
      with eligible as (
        select
          e.id as event_id,
          e.church_id,
          e.campus_id,
          e.title,
          e.starts_at,
          e.ends_at,
          e.venue
        from church_events e
        where e.church_id = any($1::uuid[])
          and upper(coalesce(e.status, 'DRAFT')) = 'PUBLISHED'
          and e.starts_at is not null
          and now() >= (e.starts_at - ($2::int * interval '1 hour'))
          and now() < e.starts_at
          and not exists (
            select 1
            from church_services s
            where s.church_id = e.church_id
              and (
                coalesce(s.notes, '') like ('%[AUTO_EVENT:' || e.id::text || ']%')
                or (
                  s.campus_id is not distinct from e.campus_id
                  and s.service_date = (e.starts_at at time zone 'UTC')::date
                  and lower(trim(s.service_name)) = lower(trim(e.title))
                )
              )
          )
        order by e.starts_at asc
        limit $3
      ),
      inserted as (
        insert into church_services (
          church_id,
          campus_id,
          service_name,
          service_date,
          starts_at,
          ends_at,
          location,
          notes,
          published,
          created_by,
          updated_by
        )
        select
          e.church_id,
          e.campus_id,
          left(trim(e.title), 120),
          (e.starts_at at time zone 'UTC')::date,
          e.starts_at,
          e.ends_at,
          nullif(left(trim(coalesce(e.venue, '')), 180), ''),
          left('[AUTO_EVENT:' || e.event_id::text || '] Auto-created one day before event.', 1000),
          true,
          null,
          null
        from eligible e
        returning
          church_id as "churchId",
          id as "serviceId"
      )
      select
        i."churchId",
        i."serviceId"
      from inserted i
      `,
      [normalizedChurchIds, safeLeadHours, safeLimit]
    );

    for (const row of inserted) {
      const churchId = String(row?.churchId || "").trim();
      if (!churchId) continue;
      const current = Number(perChurchCounts.get(churchId) || 0);
      perChurchCounts.set(churchId, current + 1);
    }
  } catch (err) {
    return {
      processedChurches: normalizedChurchIds.length,
      totalServicesCreated: 0,
      churches: normalizedChurchIds.map((churchId) => ({
        churchId,
        created: 0,
        error: truncate(err?.message || err, 200),
      })),
    };
  }

  let totalServicesCreated = 0;
  for (const churchId of normalizedChurchIds) {
    const created = Number(perChurchCounts.get(churchId) || 0);
    totalServicesCreated += created;
    rows.push({ churchId, created });
  }

  return {
    processedChurches: normalizedChurchIds.length,
    totalServicesCreated,
    churches: rows,
  };
}

export function churchGrowthSegmentsCatalog() {
  return [
    { key: "ALL_MEMBERS", label: "All members", requiresTag: false },
    { key: "FIRST_TIME_VISITORS", label: "First-time visitors (30d)", requiresTag: false },
    { key: "MISSED_3_WEEKS", label: "Missed 3 weeks", requiresTag: false },
    { key: "AT_RISK_PREDICTED_HIGH", label: "At-risk predicted (high/critical)", requiresTag: false },
    { key: "NEW_MEMBERS_30D", label: "New members (30d)", requiresTag: false },
    { key: "CHILDREN", label: "Children (by age)", requiresTag: false },
    { key: "YOUTH", label: "Youth (by age)", requiresTag: false },
    { key: "ADULTS", label: "Adults (by age)", requiresTag: false },
    { key: "SENIORS", label: "Seniors (by age)", requiresTag: false },
    { key: "MEN", label: "Men", requiresTag: false },
    { key: "WOMEN", label: "Women", requiresTag: false },
    { key: "PARENTS", label: "Parents and guardians", requiresTag: false },
    { key: "HOUSEHOLDS", label: "Households", requiresTag: false },
    { key: "TAG", label: "Custom ministry tag", requiresTag: true },
  ];
}

export async function runChurchGrowthJobs() {
  const enabled = parseBool(process.env.CHURCH_GROWTH_AUTO_FOLLOWUPS_ENABLED, true);
  const reviewDueEnabled = parseBool(process.env.VOLUNTEER_TERM_REVIEW_DUE_JOBS_ENABLED, true);
  const autoCampaignsEnabled = parseBool(process.env.CHURCH_GROWTH_AUTO_CAMPAIGNS_ENABLED, false);
  const eventServiceSyncEnabled = parseBool(process.env.CHURCH_EVENT_SERVICE_AUTOSYNC_ENABLED, true);
  if (!enabled && !reviewDueEnabled && !autoCampaignsEnabled && !eventServiceSyncEnabled) {
    return { ok: true, skipped: true, reason: "disabled" };
  }
  try {
    const churchLimit = Math.min(Math.max(parseIntEnv("CHURCH_GROWTH_AUTO_FOLLOWUPS_CHURCH_LIMIT", 200), 1), 2000);
    const activeChurches = await listChurchGrowthActiveChurchIds(churchLimit);
    const churchIds = activeChurches.map((row) => row?.churchId).filter(Boolean);

    let followups = {
      processedChurches: 0,
      totalFollowupsCreated: 0,
      churches: [],
    };
    if (enabled) {
      followups = await runChurchGrowthAutoFollowupsBatch();
    }

    let volunteerReviews = {
      processedChurches: 0,
      transitionedTerms: 0,
      churches: [],
      skipped: !reviewDueEnabled,
    };
    if (reviewDueEnabled) {
      volunteerReviews = await runVolunteerTermReviewDueBatch({
        churchIds,
        days: parseIntEnv("VOLUNTEER_TERM_REVIEW_DUE_DAYS", VOLUNTEER_TERM_REVIEW_DEFAULT_DAYS),
        limitPerChurch: parseIntEnv("VOLUNTEER_TERM_REVIEW_DUE_LIMIT_PER_CHURCH", 5000),
      });
    }

    let autoCampaigns = {
      processedChurches: 0,
      sentCampaigns: 0,
      skippedCampaigns: 0,
      failedCampaigns: 0,
      alreadyRan: 0,
      churches: [],
      skipped: !autoCampaignsEnabled,
    };
    if (autoCampaignsEnabled) {
      autoCampaigns = await runChurchGrowthAutoCampaignsBatch({ churchIds });
    }

    let eventServiceSync = {
      processedChurches: 0,
      totalServicesCreated: 0,
      churches: [],
      skipped: !eventServiceSyncEnabled,
    };
    if (eventServiceSyncEnabled) {
      eventServiceSync = await runEventToServiceAutoSyncBatch({
        churchIds,
        leadHours: parseIntEnv("CHURCH_EVENT_SERVICE_AUTOSYNC_LEAD_HOURS", 24),
        limitPerRun: parseIntEnv("CHURCH_EVENT_SERVICE_AUTOSYNC_LIMIT_PER_RUN", 500),
      });
    }

    // Church calendar: keep recurring SERVICE activities materialised as services for the next months.
    let calendarServices = { totalCreated: 0 };
    try { calendarServices = await materializeCalendarServicesForChurches(db, churchIds, { horizonDays: parseIntEnv("CHURCH_CALENDAR_SERVICE_HORIZON_DAYS", 120) }); } catch (calendarErr) { calendarServices = { totalCreated: 0, error: calendarErr?.message }; }

    return {
      ok: true,
      processedChurches: churchIds.length,
      totalFollowupsCreated: followups.totalFollowupsCreated,
      churches: followups.churches,
      volunteerTermReviews: volunteerReviews,
      autoCampaigns,
      eventServiceSync,
      calendarServices,
    };
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return { ok: true, skipped: true, reason: "schema_missing" };
    }
    throw err;
  }
}
