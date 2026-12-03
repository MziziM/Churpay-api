import { outboxRetryDelayMs } from "./outbox-retry.js";
import { db } from "./db.js";
import { notDepartedSql } from "./member-departures-rules.js";
import { runServingUnansweredReminders } from "./serving-reminders.js";
import { createNotification, sendPushForNotification } from "./notifications.js";
import { dispatchMessage, recordMessagingUsage } from "./messaging-router.js";
import { runVisitorFollowups } from "./visitor-followups.js";
import { runMissedYou } from "./missed-you.js";
import { runPastorMonthReports } from "./pastor-month.js";
import { resolveTwilioContentSid } from "./messaging-twilio.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail, normalizeWebBaseUrl } from "./email-branding.js";
import { sendWhatsAppMessage } from "./whatsapp-delivery.js";
import { activityOccurrences, reminderPosterUrl } from "./church-calendar.js";

const CHURCH_SERVICE_MAIN_CATEGORY = "MAIN";
const CHURCH_SERVICE_CONNECT_GROUP_CATEGORY = "CONNECT_GROUP";
const SERVICE_ACTION_NOTIFICATION_CATEGORY = "SERVICE_ACTIONS";
const DEFAULT_SUNDAY_SERVICE_NAME = "Sunday Main Service";
const NOTIFICATION_JOBS_ADVISORY_LOCK = "churpay_notification_jobs_runner";

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function parseIntEnv(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) ? n : fallback;
}

function truncate(str, max) {
  const s = String(str || "");
  return s.length > max ? s.slice(0, max) : s;
}

function normalizeUpper(value, fallback = "") {
  const normalized = String(value || "").trim().toUpperCase();
  return normalized || fallback;
}

function firstName(fullName) {
  const normalized = String(fullName || "").trim();
  if (!normalized) return "";
  return normalized.split(/\s+/)[0] || "";
}

function resolveTimezone() {
  return String(process.env.NOTIFICATION_TIMEZONE || "Africa/Johannesburg").trim() || "Africa/Johannesburg";
}

function parseLocalTime(value, fallback = "11:00") {
  const raw = String(value || "").trim();
  const match = raw.match(/^([01]?\d|2[0-3]):([0-5]\d)$/);
  if (!match) return fallback;
  return `${match[1].padStart(2, "0")}:${match[2]}`;
}

function serviceActionDeepLink(serviceId, openAction = "checkin") {
  const id = String(serviceId || "").trim();
  if (!id) return null;
  const rawAction = String(openAction || "checkin").trim().toLowerCase();
  // "rsvp" is the day-before answer ("are you coming?"); checkin/apologies stay the day-of actions
  const action = ["rsvp", "coming", "not_coming"].includes(rawAction)
    ? "rsvp"
    : ["apology", "apologies", "cant_attend", "can't_attend", "cannot_attend"].includes(rawAction)
      ? "apologies"
      : "checkin";
  return `churpaydemo://checkin?serviceId=${encodeURIComponent(id)}&openAction=${encodeURIComponent(action)}`;
}

/** The day before, the two answers are "I'm coming" and "I can't make it", not check in. */
function serviceRsvpNotificationData(serviceId) {
  return {
    openAction: "rsvp",
    actions: ["coming", "not_coming"],
    actionLabels: { coming: "I'm coming", not_coming: "Can't make it" },
    actionDeepLinks: {
      coming: serviceActionDeepLink(serviceId, "rsvp"),
      not_coming: serviceActionDeepLink(serviceId, "rsvp"),
    },
    deepLink: serviceActionDeepLink(serviceId, "rsvp"),
  };
}

function serviceActionNotificationData(serviceId, preferredAction = "checkin") {
  return {
    openAction: preferredAction,
    actions: ["checkin", "apologies"],
    actionLabels: { checkin: "Check in", apologies: "Can't attend" },
    actionDeepLinks: {
      checkin: serviceActionDeepLink(serviceId, "checkin"),
      apologies: serviceActionDeepLink(serviceId, "apologies"),
    },
    deepLink: serviceActionDeepLink(serviceId, preferredAction),
  };
}

async function sendExternalReminder({ churchId, memberPk, templateKey, vars = {}, title, body }) {
  if (!parseBool(process.env.REMINDER_EXTERNAL_MESSAGES_ENABLED, true)) {
    return { ok: false, skipped: true, reason: "external_reminders_disabled" };
  }
  if (!churchId || !memberPk || !templateKey) return { ok: false, skipped: true, reason: "missing_context" };
  try {
    return await dispatchMessage({
      churchId,
      memberPk,
      templateKey,
      vars,
      title,
      body,
      preferredChannels: ["WHATSAPP", "SMS"],
    });
  } catch (err) {
    console.warn("[notification-jobs] external reminder failed", {
      churchId,
      memberPk,
      templateKey,
      error: err?.message || err,
    });
    return { ok: false, error: err?.message || String(err) };
  }
}

export async function runSundayMainServiceAutoCreate({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.SUNDAY_MAIN_SERVICE_AUTO_CREATE_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, created: 0 };

  const result = await db.one(
    `
    with lock_guard as (
      select pg_try_advisory_xact_lock(hashtextextended('churpay_sunday_main_service_auto_create', 0)) as locked
    ),
    schedule_targets as (
      select
        c.id as church_id,
        left(coalesce(nullif(trim(item.value ->> 'serviceName'), ''), $2::text), 120) as service_name,
        (item.value ->> 'dayOfWeek')::int as day_of_week,
        item.value ->> 'startTime' as start_time,
        greatest(15, least(360, coalesce((item.value ->> 'durationMinutes')::int, 120))) as duration_minutes,
        coalesce(nullif(trim(item.value ->> 'timezone'), ''), $1::text) as timezone
      from churches c
      cross join lateral jsonb_array_elements(
        case
          when jsonb_typeof(c.admin_portal_settings -> 'serviceSchedule') = 'array'
            then c.admin_portal_settings -> 'serviceSchedule'
          else '[]'::jsonb
        end
      ) as item(value)
      where coalesce(c.active, true) = true
        and coalesce((item.value ->> 'active')::boolean, true) = true
        and coalesce((item.value ->> 'autoCreate')::boolean, true) = true
        and item.value ->> 'dayOfWeek' ~ '^[0-6]$'
        and item.value ->> 'startTime' ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$'
    ),
    due_targets as (
      select
        st.*,
        (now() at time zone st.timezone)::date as local_date
      from schedule_targets st
      cross join lock_guard lg
      where lg.locked = true
        and extract(dow from (now() at time zone st.timezone))::int = st.day_of_week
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
        service_category,
        created_at,
        updated_at
      )
      select
        due.church_id,
        null::uuid,
        due.service_name,
        due.local_date,
        ((due.local_date::text || ' ' || due.start_time)::timestamp at time zone due.timezone),
        (((due.local_date::text || ' ' || due.start_time)::timestamp + (due.duration_minutes * interval '1 minute')) at time zone due.timezone),
        null::text,
        'Auto-created from the church weekly service schedule',
        true,
        $3::text,
        now(),
        now()
      from due_targets due
      where
        not exists (
          select 1
          from church_services s
          where
            s.church_id = due.church_id
            and s.service_date = due.local_date
            and coalesce(s.service_category, $3::text) = $3::text
            and lower(s.service_name) = lower(due.service_name)
            and s.starts_at = ((due.local_date::text || ' ' || due.start_time)::timestamp at time zone due.timezone)
        )
      returning id
    )
    select
      (select count(*)::int from due_targets) as scheduled,
      count(*)::int as created
    from inserted
    `,
    [timezone, DEFAULT_SUNDAY_SERVICE_NAME, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  if (Number(result.scheduled || 0) === 0) {
    return { ok: true, skipped: true, reason: "no_church_services_due_today", created: 0, scheduled: 0 };
  }

  return {
    ok: true,
    created: Number(result.created || 0),
    scheduled: Number(result.scheduled || 0),
  };
}

export async function runConnectGroupMeetingAutoCreate({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CONNECT_GROUP_MEETING_AUTO_CREATE_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, created: 0 };

  const rows = await db.tx(async (tx) => {
    const insertedRows = await tx.manyOrNone(
    `
    with local_clock as (
      select
        (now() at time zone $1::text)::date as local_date,
        extract(dow from (now() at time zone $1::text))::int as local_dow,
        now() as now_utc
    ),
    lock_guard as (
      select pg_try_advisory_xact_lock(hashtextextended('churpay_connect_group_meeting_auto_create', 0)) as locked
    ),
    group_targets as (
      select
        g.id as group_id,
        g.church_id,
        g.name,
        g.default_location,
        g.meeting_day_of_week,
        g.meeting_start_time,
        greatest(15, least(360, coalesce(g.meeting_duration_minutes, 90)))::int as duration_minutes,
        greatest(1, least(26, coalesce(g.auto_create_weeks_ahead, 8)))::int as weeks_ahead,
        g.created_by,
        g.updated_by
      from church_groups g
      join churches c on c.id = g.church_id and coalesce(c.active, true) = true
      where coalesce(g.active, true) = true
        and g.group_type = 'SMALL_GROUP'
        and coalesce(g.auto_create_meetings, false) = true
        and g.meeting_day_of_week between 0 and 6
        and g.meeting_start_time ~ '^([01]?[0-9]|2[0-3]):[0-5][0-9]$'
    ),
    wanted as (
      select
        gt.*,
        (
          lc.local_date
          + (((gt.meeting_day_of_week - lc.local_dow + 7) % 7) + (series.n * 7))::int
        )::date as meeting_date
      from group_targets gt
      cross join local_clock lc
      cross join lateral generate_series(0, gt.weeks_ahead - 1) as series(n)
      cross join lock_guard lg
      where lg.locked = true
    ),
    future_wanted as (
      select
        w.*,
        ((w.meeting_date::text || ' ' || w.meeting_start_time)::timestamp at time zone $1::text) as starts_at,
        (((w.meeting_date::text || ' ' || w.meeting_start_time)::timestamp + (w.duration_minutes * interval '1 minute')) at time zone $1::text) as ends_at
      from wanted w
    )
    insert into church_group_meetings (
      church_id, group_id, meeting_date, starts_at, ends_at, location, notes, status, created_by, updated_by
    )
    select
      fw.church_id,
      fw.group_id,
      fw.meeting_date,
      fw.starts_at,
      fw.ends_at,
      nullif(btrim(fw.default_location), ''),
      'Auto-created weekly Connect Group service',
      'SCHEDULED',
      fw.created_by,
      coalesce(fw.updated_by, fw.created_by)
    from future_wanted fw
    cross join local_clock lc
    where fw.starts_at > lc.now_utc
      and not exists (
        select 1
        from church_group_meetings existing
        where existing.church_id = fw.church_id
          and existing.group_id = fw.group_id
          and existing.meeting_date = fw.meeting_date
      )
    returning
      id,
      church_id as "churchId",
      group_id as "groupId",
      meeting_date as "meetingDate",
      starts_at as "startsAt",
      ends_at as "endsAt",
      location,
      notes,
      created_by as "createdBy",
      updated_by as "updatedBy"
    `,
      [timezone]
    );
    for (const row of insertedRows) {
      const group = await tx.oneOrNone("select name from church_groups where id=$1 and church_id=$2", [row.groupId, row.churchId]);
      const service = await tx.one(
        `
        insert into church_services (
          church_id, campus_id, service_name, service_date, starts_at, ends_at, location, notes,
          published, service_category, created_by, updated_by
        )
        values ($1, null, $2, $3, $4, $5, $6, $7, true, $8, $9, $10)
        returning id
        `,
        [
          row.churchId,
          truncate(`${String(group?.name || "Connect Group").trim() || "Connect Group"} Connect Group`, 120),
          row.meetingDate,
          row.startsAt,
          row.endsAt,
          row.location || null,
          row.notes || null,
          CHURCH_SERVICE_CONNECT_GROUP_CATEGORY,
          row.createdBy || null,
          row.updatedBy || row.createdBy || null,
        ]
      );
      await tx.none("update church_group_meetings set service_id=$3, updated_at=now() where id=$1 and church_id=$2", [
        row.id,
        row.churchId,
        service.id,
      ]);
    }
    return insertedRows;
  });

  return {
    ok: true,
    created: rows.length,
    services: rows.length,
    linked: rows.length,
  };
}

export async function runBirthdayNotifications({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.BIRTHDAY_NOTIFICATIONS_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const rows = await db.manyOrNone(
    `
    select m.id, m.full_name as "fullName"
    from members m
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and m.date_of_birth is not null
      and extract(month from m.date_of_birth) = extract(month from (now() at time zone $1::text)::date)
      and extract(day from m.date_of_birth) = extract(day from (now() at time zone $1::text)::date)
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'BIRTHDAY'
          and (n.created_at at time zone $1::text)::date = (now() at time zone $1::text)::date
      )
    `,
    [timezone]
  );

  let sent = 0;
  for (const row of rows) {
    const name = firstName(row.fullName);
    await createNotification({
      memberId: row.id,
      type: "BIRTHDAY",
      title: "Happy birthday",
      body: name ? `Happy birthday ${name}! Have a blessed day.` : "Happy birthday! Have a blessed day.",
      data: { timezone, kind: "birthday" },
    });
    sent += 1;
  }

  return { ok: true, sent };
}

export async function runSaturdayCashReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CASH_SATURDAY_REMINDER_ENABLED, false);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const hourLocal = Math.min(Math.max(parseIntEnv("CASH_SATURDAY_REMINDER_HOUR_LOCAL", 19), 0), 23);

  const local = await db.one(
    `
    select
      extract(dow from (now() at time zone $1::text))::int as dow,
      extract(hour from (now() at time zone $1::text))::int as hour
    `,
    [timezone]
  );

  if (Number(local.dow) !== 6 || Number(local.hour) < hourLocal) {
    return { ok: true, skipped: true, reason: "not_due", sent: 0 };
  }

  const members = await db.manyOrNone(
    `
    select
      m.id,
      m.church_id as "churchId",
      m.full_name as "fullName",
      c.name as "churchName"
    from members m
    join churches c
      on c.id = m.church_id
     and coalesce(c.active, true) = true
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and m.church_id is not null
      and lower(m.role) = 'member'
      and m.deleted_at is null
      -- only people who actually give cash: recorded cash in the app, or a cash gift matched to them, in the last 120 days
      and (
        exists (
          select 1 from notifications n
          where n.member_id = m.id and n.type in ('CASH_RECORDED', 'CASH_CONFIRMED') and n.created_at > now() - interval '120 days'
        )
        or exists (
          select 1 from transactions t
          where t.church_id = m.church_id and lower(coalesce(t.provider, '')) = 'cash' and t.created_at > now() - interval '120 days'
            and (
              t.on_behalf_of_member_id = m.id
              or (nullif(t.payer_phone, '') is not null and right(regexp_replace(t.payer_phone, '\\D', '', 'g'), 9) = right(regexp_replace(coalesce(m.phone, ''), '\\D', '', 'g'), 9))
            )
        )
      )
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'CASH_REMINDER'
          and (n.created_at at time zone $1::text)::date = (now() at time zone $1::text)::date
      )
    `,
    [timezone]
  );

  let sent = 0;
  let externalSent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const churchName = String(member.churchName || "your church").trim() || "your church";
    const body = name
      ? `Hi ${name}, if you're giving cash tomorrow, remember to record it in Churpay.`
      : "If you're giving cash tomorrow, remember to record it in Churpay.";
    await createNotification({
      memberId: member.id,
      type: "CASH_REMINDER",
      title: "Cash giving reminder",
      body,
      data: { timezone, kind: "cash_reminder" },
      // sendExternalReminder below owns WhatsApp/SMS delivery for this job.
      sendWhatsApp: false,
    });
    const externalResult = await sendExternalReminder({
      churchId: member.churchId,
      memberPk: member.id,
      templateKey: "cash_record_reminder",
      vars: {
        firstName: name || "Friend",
        churchName,
      },
      title: "Cash giving reminder",
      body,
    });
    if (externalResult?.ok) externalSent += 1;
    sent += 1;
  }

  return { ok: true, sent, externalSent, hourLocal };
}

export async function runSaturdayCheckInApologyReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CHECKIN_APOLOGY_REMINDER_ENABLED, false);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const hourLocal = Math.min(Math.max(parseIntEnv("CHECKIN_APOLOGY_REMINDER_HOUR_LOCAL", 20), 0), 23);

  const local = await db.one(
    `
    select
      extract(dow from (now() at time zone $1::text))::int as dow,
      extract(hour from (now() at time zone $1::text))::int as hour,
      ((now() at time zone $1::text)::date + interval '1 day')::date as "targetDate"
    `,
    [timezone]
  );

  if (Number(local.dow) !== 6 || Number(local.hour) < hourLocal) {
    return { ok: true, skipped: true, reason: "not_due", sent: 0 };
  }

  const members = await db.manyOrNone(
    `
    select distinct on (m.id)
      m.id,
      m.full_name as "fullName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate"
    from members m
    join church_services s
      on s.church_id = m.church_id
     and s.published = true
     and coalesce(s.service_category, $3::text) = $3::text
     and s.service_date = $2::date
    left join church_checkins ci
      on ci.service_id = s.id
     and ci.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and m.church_id is not null
      and lower(m.role) = 'member'
      and ci.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'CHECKIN_APOLOGY_REMINDER'
          and (n.created_at at time zone $1::text)::date = (now() at time zone $1::text)::date
      )
    order by m.id, coalesce(s.starts_at, s.created_at) asc
    `,
    [timezone, local.targetDate, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  let sent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const serviceLabel = String(member.serviceName || "").trim() || "tomorrow's service";
    await createNotification({
      memberId: member.id,
      type: "CHECKIN_APOLOGY_REMINDER",
      title: "Check-in or apology reminder",
      body: name
        ? `Hi ${name}, please check in for ${serviceLabel} in Churpay or send an apology if you cannot attend.`
        : `Please check in for ${serviceLabel} in Churpay or send an apology if you cannot attend.`,
      data: {
        timezone,
        kind: "checkin_apology_reminder",
        categoryId: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        categoryIdentifier: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        ...serviceActionNotificationData(member.serviceId, "apologies"),
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
      },
    });
    sent += 1;
  }

  return { ok: true, sent, hourLocal, targetDate: local.targetDate };
}

export async function runSundayMorningServiceReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.SUNDAY_MORNING_SERVICE_REMINDER_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const leadMinutes = Math.max(1, Math.min(180, parseIntEnv("SERVICE_REMINDER_LEAD_MINUTES", 60)));

  const serviceSummary = await db.one(
    `
    with reminder_window as (
      select
        now() as "nowUtc",
        (now() + ($1::int * interval '1 minute')) as "leadUntilUtc"
    )
    select count(*)::int as "serviceCount"
    from reminder_window rw
    join church_services s
      on s.published = true
     and coalesce(s.service_category, $2::text) = $2::text
     and s.starts_at is not null
     and s.starts_at > rw."nowUtc"
     and s.starts_at <= rw."leadUntilUtc"
    join churches c
      on c.id = s.church_id
     and coalesce(c.active, true) = true
    `,
    [leadMinutes, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  const members = await db.manyOrNone(
    `
    with reminder_window as (
      select
        now() as "nowUtc",
        (now() + ($1::int * interval '1 minute')) as "leadUntilUtc"
    )
    select distinct on (m.id, s.id)
      m.id,
      m.church_id as "churchId",
      m.full_name as "fullName",
      c.name as "churchName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate",
      s.starts_at as "startsAt",
      (select sp.updated_at from church_service_posters sp where sp.service_id = s.id) as "posterAt",
      (select ap.updated_at from church_all_services_posters ap where ap.church_id = s.church_id) as "allPosterAt"
    from reminder_window rw
    join members m
      on m.church_id is not null
     and lower(m.role) = 'member'
    join churches c
      on c.id = m.church_id
     and coalesce(c.active, true) = true
    join church_services s
      on s.church_id = m.church_id
     and s.published = true
     and coalesce(s.service_category, $2::text) = $2::text
     and s.starts_at is not null
     and s.starts_at > rw."nowUtc"
     and s.starts_at <= rw."leadUntilUtc"
    left join church_checkins ci
      on ci.service_id = s.id
     and ci.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and ci.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'SUNDAY_SERVICE_REMINDER'
          and coalesce(n.data_json, n.data)::jsonb ->> 'serviceId' = s.id::text
      )
    order by m.id, s.id, s.starts_at asc
    `,
    [leadMinutes, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  let sent = 0;
  let externalSent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const serviceLabel = String(member.serviceName || "").trim() || "today's service";
    const churchName = String(member.churchName || "your church").trim() || "your church";
    const body = name
      ? `Hi ${name}, ${serviceLabel} starts in about an hour. Tap Check in or Can't attend.`
      : `${serviceLabel} starts in about an hour. Tap Check in or Can't attend.`;
    await createNotification({
      memberId: member.id,
      type: "SUNDAY_SERVICE_REMINDER",
      title: "Service starts soon",
      body,
      // Avoid a second WhatsApp delivery from the generic notification outbox.
      sendWhatsApp: false,
      data: {
        timezone,
        kind: "sunday_service_reminder",
        categoryId: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        categoryIdentifier: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        ...serviceActionNotificationData(member.serviceId, "checkin"),
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
        startsAt: member.startsAt || null,
        imageUrl: reminderPosterUrl(member),
      },
    });
    const externalResult = await sendExternalReminder({
      churchId: member.churchId,
      memberPk: member.id,
      templateKey: "sunday_checkin_reminder",
      vars: {
        firstName: name || "Friend",
        churchName,
        serviceName: serviceLabel,
      },
      title: "Service starts soon",
      body,
    });
    if (externalResult?.ok) externalSent += 1;
    sent += 1;
  }

  return {
    ok: true,
    sent,
    externalSent,
    eligibleRecipients: members.length,
    serviceCount: Number(serviceSummary?.serviceCount || 0),
    leadMinutes,
  };
}

/** The day before anything on the calendar, so people can answer while they can still plan around it.
 *  The existing service reminder fires about an hour ahead, which is too late to say whether you are coming.
 *  This one covers every published service, not just the main Sunday one, because midweek meetings are exactly
 *  what people need notice of. One notification per member per service, skipping anyone who already answered. */
/** "Tomorrow" reminders wait for the evening before (17:00 church time by default); the job runs every minute,
 *  so without this gate the first tick after midnight would wake people up. */
async function dayBeforeReminderDue(timezone) {
  const hourLocal = Math.min(Math.max(parseIntEnv("DAY_BEFORE_REMINDER_HOUR_LOCAL", 17), 0), 23);
  const local = await db.one(`select extract(hour from (now() at time zone $1::text))::int as hour`, [timezone]);
  return Number(local.hour) >= hourLocal;
}

export async function runDayBeforeServiceReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.DAY_BEFORE_SERVICE_REMINDER_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };
  if (!(await dayBeforeReminderDue(timezone))) return { ok: true, skipped: true, reason: "not_due", sent: 0 };

  const members = await db.manyOrNone(
    `
    select distinct on (m.id, s.id)
      m.id,
      m.church_id as "churchId",
      m.full_name as "fullName",
      c.name as "churchName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate",
      s.starts_at as "startsAt",
      s.is_online as "isOnline",
      s.online_url as "onlineUrl",
      s.location,
      (select sp.updated_at from church_service_posters sp where sp.service_id = s.id) as "posterAt",
      (select ap.updated_at from church_all_services_posters ap where ap.church_id = s.church_id) as "allPosterAt"
    from members m
    join churches c
      on c.id = m.church_id
     and coalesce(c.active, true) = true
    join church_services s
      on s.church_id = m.church_id
     and s.published = true
     and s.starts_at is not null
     -- "tomorrow" in the church's own day, so a daily run catches each service exactly once
     and (s.starts_at at time zone $1::text)::date = ((now() at time zone $1::text)::date + 1)
    left join church_service_rsvps rs
      on rs.service_id = s.id
     and rs.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and m.church_id is not null
      and lower(m.role) = 'member'
      and m.deleted_at is null
      and rs.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'SERVICE_DAY_BEFORE_REMINDER'
          and coalesce(n.data_json, n.data)::jsonb ->> 'serviceId' = s.id::text
      )
    order by m.id, s.id, s.starts_at asc
    `,
    [timezone]
  );

  let sent = 0;
  let externalSent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const label = String(member.serviceName || "").trim() || "a service";
    const churchName = String(member.churchName || "your church").trim() || "your church";
    const time = member.startsAt
      ? new Date(member.startsAt).toLocaleTimeString("en-ZA", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: timezone })
      : null;
    const where = member.isOnline === true ? "online" : String(member.location || "").trim();
    const detail = [time ? `at ${time}` : null, where ? (member.isOnline === true ? "online" : `at ${where}`) : null].filter(Boolean).join(", ");
    const body = `${name ? `Hi ${name}, ` : ""}${label} is tomorrow${detail ? ` ${detail}` : ""}. Are you coming?`;

    await createNotification({
      memberId: member.id,
      type: "SERVICE_DAY_BEFORE_REMINDER",
      title: `${label} is tomorrow`,
      body,
      sendWhatsApp: false,
      data: {
        timezone,
        kind: "service_day_before_reminder",
        categoryId: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        categoryIdentifier: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        ...serviceRsvpNotificationData(member.serviceId),
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
        startsAt: member.startsAt || null,
        isOnline: member.isOnline === true,
        onlineUrl: member.onlineUrl || null,
        imageUrl: reminderPosterUrl(member),
      },
    });
    const externalResult = await sendExternalReminder({
      churchId: member.churchId,
      memberPk: member.id,
      // The registry (and WhatsApp's approved list) has no day-before template; service_reminder takes the same fields.
      templateKey: "service_reminder",
      vars: { firstName: name || "Friend", churchName, serviceName: label },
      title: `${label} is tomorrow`,
      body,
    });
    if (externalResult?.ok) externalSent += 1;
    sent += 1;
  }

  return { ok: true, sent, externalSent, eligibleRecipients: members.length };
}

/** Church Life › Calendar activities that are not services — prayer and fasting, meetings, outreach, camps —
 *  get the same "is tomorrow" nudge as services. Services made from the calendar already have a service row and
 *  are covered by runDayBeforeServiceReminder, so an activity with a service on that day is skipped here. */
export async function runDayBeforeCalendarActivityReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.DAY_BEFORE_ACTIVITY_REMINDER_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };
  if (!(await dayBeforeReminderDue(timezone))) return { ok: true, skipped: true, reason: "not_due", sent: 0 };

  const day = await db.one(`select ((now() at time zone $1::text)::date + 1)::text as tomorrow`, [timezone]);
  const tomorrow = String(day.tomorrow);
  const activities = await db.manyOrNone(
    `
    select
      a.id, a.church_id as "churchId", a.title, a.kind, a.starts_on::text as "startsOn", a.ends_on::text as "endsOn",
      a.start_time as "startTime", a.venue, a.is_online as "isOnline", a.online_url as "onlineUrl",
      a.recurrence, a.recurrence_until::text as "recurrenceUntil",
      c.name as "churchName",
      (select p.updated_at from church_calendar_activity_photos p where p.activity_id = a.id) as "photoAt",
      (select ap.updated_at from church_all_services_posters ap where ap.church_id = a.church_id) as "allPosterAt"
    from church_calendar_activities a
    join churches c
      on c.id = a.church_id
     and coalesce(c.active, true) = true
    where
      a.status = 'ACTIVE'
      and a.visible_to_members = true
      and a.starts_on <= $1::date
      and (a.recurrence_until is null or a.recurrence_until >= $1::date)
      and (a.recurrence <> 'NONE' or a.starts_on = $1::date or (a.ends_on is not null and a.ends_on >= $1::date))
      and not exists (
        select 1 from church_services s
        where s.calendar_activity_id = a.id and s.service_date = $1::date
      )
    `,
    [tomorrow]
  );

  let sent = 0;
  let externalSent = 0;
  let activitiesDue = 0;
  for (const activity of activities) {
    const recurrence = String(activity.recurrence || "NONE").toUpperCase();
    const happensTomorrow = recurrence === "NONE"
      ? activity.startsOn === tomorrow || (activity.endsOn && activity.startsOn <= tomorrow && tomorrow <= activity.endsOn)
      : activityOccurrences({ starts_on: activity.startsOn, recurrence, recurrence_until: activity.recurrenceUntil }, tomorrow, tomorrow).length > 0;
    if (!happensTomorrow) continue;
    activitiesDue += 1;

    const members = await db.manyOrNone(
      `
      select m.id, m.full_name as "fullName"
      from members m
      where
        -- deceased and left church get no reminders or wishes from it (member-departures.js)
        ${notDepartedSql("m")}
        and m.church_id = $1
        and lower(m.role) = 'member'
        and m.deleted_at is null
        and not exists (
          select 1
          from notifications n
          where
            n.member_id = m.id
            and n.type = 'CALENDAR_ACTIVITY_REMINDER'
            and coalesce(n.data_json, n.data)::jsonb ->> 'activityId' = $2::text
            and coalesce(n.data_json, n.data)::jsonb ->> 'date' = $3::text
        )
      `,
      [activity.churchId, activity.id, tomorrow]
    );

    const label = String(activity.title || "").trim() || "An activity";
    const where = activity.isOnline === true ? "online" : String(activity.venue || "").trim();
    const detail = [activity.startTime ? `at ${activity.startTime}` : null, where ? (activity.isOnline === true ? "online" : `at ${where}`) : null].filter(Boolean).join(", ");
    for (const member of members) {
      const name = firstName(member.fullName);
      const reminderBody = `${name ? `Hi ${name}, ` : ""}${label} is tomorrow${detail ? ` ${detail}` : ""}. See the church calendar for the details.`;
      await createNotification({
        churchId: activity.churchId,
        memberId: member.id,
        type: "CALENDAR_ACTIVITY_REMINDER",
        title: `${label} is tomorrow`,
        body: reminderBody,
        sendWhatsApp: false,
        data: {
          timezone,
          kind: "calendar_activity_reminder",
          activityId: activity.id,
          activityKind: activity.kind,
          date: tomorrow,
          time: activity.startTime || null,
          venue: activity.venue || null,
          isOnline: activity.isOnline === true,
          onlineUrl: activity.onlineUrl || null,
          churchName: activity.churchName,
          imageUrl: reminderPosterUrl({ activityId: activity.id, photoAt: activity.photoAt, churchId: activity.churchId, allPosterAt: activity.kind === "SERVICE" ? activity.allPosterAt : null }),
          deepLink: "churpaydemo://calendar",
        },
      });
      // The push is created above with WhatsApp off; the day-before message goes out here on WhatsApp or SMS,
      // the same way the service and RSVP reminders do, so members without the app still hear about tomorrow.
      const externalResult = await sendExternalReminder({
        churchId: activity.churchId,
        memberPk: member.id,
        templateKey: "service_reminder",
        vars: { firstName: name || "Friend", churchName: String(activity.churchName || "your church").trim() || "your church", serviceName: label },
        title: `${label} is tomorrow`,
        body: reminderBody,
      });
      if (externalResult?.ok) externalSent += 1;
      sent += 1;
    }
  }
  return { ok: true, sent, externalSent, activitiesDue, tomorrow };
}

/* Pastors' diary reminders (founder 2026-09-29: "do pastors get reminders for their diaries?" → "build them").
   App notifications only, which cost the church nothing. Two nudges, both to the pastor whose diary it is:
   the evening before (the day-before gate, 17:00 church time) one message with all of tomorrow's engagements, and
   about an hour before anything with a start time. Cancelled engagements never remind; each nudge is sent once. */
// WhatsApp (SMS as the fallback) goes through sendExternalReminder, which keeps to the pastor's opt-in and the church's
// message allowance; the app notification itself queues no second WhatsApp.
const clip = (text, max) => { const v = String(text || "").replace(/\s+/g, " ").trim(); return v.length > max ? `${v.slice(0, max - 1).trim()}…` : v; };
function diaryLine(e) {
  const time = e.startTime ? String(e.startTime).slice(0, 5) : "";
  const where = e.isOnline ? "online" : String(e.venue || "").trim();
  return [String(e.title || "").trim(), time ? `at ${time}` : "", where ? (e.isOnline ? "online" : `at ${where}`) : ""].filter(Boolean).join(" ");
}

export async function runPastorDiaryReminders({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  if (!parseBool(process.env.PASTOR_DIARY_REMINDERS_ENABLED, true)) return { ok: true, skipped: true, sent: 0 };
  let dayBefore = 0;
  let soon = 0;
  let externalSent = 0;
  try {
    if (await dayBeforeReminderDue(timezone)) {
      const rows = await db.manyOrNone(
        `select e.pastor_member_pk as "pastorPk", e.church_id as "churchId", c.name as "churchName", m.full_name as "fullName", e.starts_on::text as "date",
                e.id, e.title, e.start_time::text as "startTime", e.venue, e.is_online as "isOnline"
           from church_pastor_engagements e
           join members m on m.id = e.pastor_member_pk and m.deleted_at is null and m.church_id = e.church_id
           join churches c on c.id = e.church_id and coalesce(c.active, true) = true
          where e.status = 'ACTIVE'
            and e.starts_on = ((now() at time zone $1::text)::date + 1)
            and not exists (
              select 1 from notifications n
               where n.member_id = e.pastor_member_pk and n.type = 'PASTOR_DIARY_DAY_BEFORE'
                 and coalesce(n.data_json, n.data)::jsonb ->> 'date' = e.starts_on::text)
          order by e.pastor_member_pk, e.start_time nulls first, e.created_at`,
        [timezone]
      );
      const byPastor = new Map();
      for (const r of rows) {
        if (!byPastor.has(r.pastorPk)) byPastor.set(r.pastorPk, []);
        byPastor.get(r.pastorPk).push(r);
      }
      for (const [pastorPk, list] of byPastor) {
        const name = firstName(list[0].fullName);
        const shown = list.slice(0, 4).map(diaryLine);
        const more = list.length > 4 ? ` and ${list.length - 4} more` : "";
        await createNotification({
          memberId: pastorPk,
          type: "PASTOR_DIARY_DAY_BEFORE",
          title: list.length === 1 ? `Tomorrow: ${list[0].title}` : `Tomorrow: ${list.length} engagements`,
          body: `${name ? `Hi ${name}, ` : ""}tomorrow in your diary: ${shown.join("; ")}${more}.`,
          sendWhatsApp: false,
          data: { kind: "pastor_diary_reminder", date: list[0].date, engagementIds: list.map((x) => x.id) },
        });
        const external = await sendExternalReminder({
          churchId: list[0].churchId,
          memberPk: pastorPk,
          templateKey: "pastor_diary_reminder",
          vars: { firstName: clip(name || "Pastor", 20), churchName: clip(list[0].churchName || "your church", 40), summary: clip(`Tomorrow: ${shown.join("; ")}${more}`, 85) },
          title: list.length === 1 ? `Tomorrow: ${list[0].title}` : `Tomorrow: ${list.length} engagements`,
          body: `Tomorrow in your diary: ${shown.join("; ")}${more}.`,
        });
        if (external?.ok) externalSent += 1;
        dayBefore += 1;
      }
    }

    const leadMinutes = Math.min(Math.max(parseIntEnv("PASTOR_DIARY_LEAD_MINUTES", 60), 10), 240);
    const upcoming = await db.manyOrNone(
      `select e.id, e.pastor_member_pk as "pastorPk", e.church_id as "churchId", c.name as "churchName", m.full_name as "fullName", e.title, e.start_time::text as "startTime",
              e.venue, e.is_online as "isOnline", e.online_url as "onlineUrl", e.starts_on::text as "date",
              greatest(0, round(extract(epoch from ((e.starts_on + e.start_time) at time zone $1::text) - now()) / 60))::int as "minutes"
         from church_pastor_engagements e
         join members m on m.id = e.pastor_member_pk and m.deleted_at is null and m.church_id = e.church_id
         join churches c on c.id = e.church_id and coalesce(c.active, true) = true
        where e.status = 'ACTIVE' and e.start_time is not null
          and ((e.starts_on + e.start_time) at time zone $1::text) > now()
          and ((e.starts_on + e.start_time) at time zone $1::text) <= now() + make_interval(mins => $2::int)
          and not exists (
            select 1 from notifications n
             where n.member_id = e.pastor_member_pk and n.type = 'PASTOR_DIARY_SOON'
               and coalesce(n.data_json, n.data)::jsonb ->> 'engagementId' = e.id::text)`,
      [timezone, leadMinutes]
    );
    for (const e of upcoming) {
      const when = e.minutes >= 55 ? "in an hour" : e.minutes <= 1 ? "now" : `in ${e.minutes} minutes`;
      const where = e.isOnline ? "online" : String(e.venue || "").trim();
      await createNotification({
        memberId: e.pastorPk,
        type: "PASTOR_DIARY_SOON",
        title: `${String(e.title || "Engagement").trim()} ${when}`,
        body: [`${String(e.startTime).slice(0, 5)}`, where ? (e.isOnline ? "online" : `at ${where}`) : null].filter(Boolean).join(" ") + ". From your diary.",
        sendWhatsApp: false,
        data: { kind: "pastor_diary_reminder", engagementId: e.id, date: e.date, onlineUrl: e.isOnline ? e.onlineUrl || null : null },
      });
      const soonLine = `${String(e.title || "Engagement").trim()} ${when}, ${String(e.startTime).slice(0, 5)}${where ? (e.isOnline ? " online" : ` at ${where}`) : ""}`;
      const external = await sendExternalReminder({
        churchId: e.churchId,
        memberPk: e.pastorPk,
        templateKey: "pastor_diary_reminder",
        vars: { firstName: clip(firstName(e.fullName) || "Pastor", 20), churchName: clip(e.churchName || "your church", 40), summary: clip(soonLine, 85) },
        title: `${String(e.title || "Engagement").trim()} ${when}`,
        body: `${soonLine}.`,
      });
      if (external?.ok) externalSent += 1;
      soon += 1;
    }
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, reason: "diary_not_ready", sent: 0 };
    // Never stop the other reminders that run after this one.
    console.error("[jobs] pastor diary reminders failed", err?.message || err);
    return { ok: false, sent: dayBefore + soon, error: err?.message || String(err) };
  }
  return { ok: true, sent: dayBefore + soon, dayBefore, soon, externalSent };
}

export async function runConnectGroupServiceReminder({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.CONNECT_GROUP_SERVICE_REMINDER_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const leadMinutes = Math.max(1, Math.min(180, parseIntEnv("SERVICE_REMINDER_LEAD_MINUTES", 60)));

  const serviceSummary = await db.one(
    `
    with reminder_window as (
      select
        now() as "nowUtc",
        (now() + ($1::int * interval '1 minute')) as "leadUntilUtc"
    )
    select count(*)::int as "serviceCount"
    from reminder_window rw
    join church_services s
      on s.published = true
     and coalesce(s.service_category, $2::text) = $2::text
     and s.starts_at is not null
     and s.starts_at > rw."nowUtc"
     and s.starts_at <= rw."leadUntilUtc"
    join churches c
      on c.id = s.church_id
     and coalesce(c.active, true) = true
    `,
    [leadMinutes, CHURCH_SERVICE_CONNECT_GROUP_CATEGORY]
  );

  const members = await db.manyOrNone(
    `
    with reminder_window as (
      select
        now() as "nowUtc",
        (now() + ($1::int * interval '1 minute')) as "leadUntilUtc"
    )
    select distinct on (m.id, s.id)
      m.id,
      m.church_id as "churchId",
      m.full_name as "fullName",
      c.name as "churchName",
      g.name as "groupName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate",
      s.starts_at as "startsAt"
    from reminder_window rw
    join church_services s
      on s.published = true
     and coalesce(s.service_category, $2::text) = $2::text
     and s.starts_at is not null
     and s.starts_at > rw."nowUtc"
     and s.starts_at <= rw."leadUntilUtc"
    join church_group_meetings gm
      on gm.service_id = s.id
     and gm.church_id = s.church_id
    join church_groups g
      on g.id = gm.group_id
     and g.church_id = gm.church_id
     and coalesce(g.active, true) = true
    join church_group_members gmem
      on gmem.group_id = g.id
     and gmem.church_id = g.church_id
     and coalesce(gmem.active, true) = true
    join members m
      on m.id = gmem.member_pk
     and m.church_id = gmem.church_id
    join churches c
      on c.id = m.church_id
     and coalesce(c.active, true) = true
    left join church_checkins ci
      on ci.service_id = s.id
     and ci.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and m.church_id is not null
      and ci.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type = 'CONNECT_GROUP_REMINDER'
          and coalesce(n.data_json, n.data)::jsonb ->> 'serviceId' = s.id::text
      )
    order by m.id, s.id, coalesce(s.starts_at, s.created_at) asc
    `,
    [leadMinutes, CHURCH_SERVICE_CONNECT_GROUP_CATEGORY]
  );

  let sent = 0;
  let externalSent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const serviceLabel = String(member.groupName || member.serviceName || "").trim() || "your connect group";
    const churchName = String(member.churchName || "your church").trim() || "your church";
    const body = name
      ? `Hi ${name}, ${serviceLabel} starts in about an hour. Tap Check in or Can't attend.`
      : `${serviceLabel} starts in about an hour. Tap Check in or Can't attend.`;
    await createNotification({
      memberId: member.id,
      type: "CONNECT_GROUP_REMINDER",
      title: "Connect group starts soon",
      body,
      // Avoid a second WhatsApp delivery from the generic notification outbox.
      sendWhatsApp: false,
      data: {
        timezone,
        kind: "connect_group_reminder",
        categoryId: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        categoryIdentifier: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        ...serviceActionNotificationData(member.serviceId, "checkin"),
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
        startsAt: member.startsAt || null,
      },
    });
    const externalResult = await sendExternalReminder({
      churchId: member.churchId,
      memberPk: member.id,
      templateKey: "service_reminder",
      vars: {
        firstName: name || "Friend",
        churchName,
        serviceName: serviceLabel,
      },
      title: "Connect group starts soon",
      body,
    });
    if (externalResult?.ok) externalSent += 1;
    sent += 1;
  }

  return {
    ok: true,
    sent,
    externalSent,
    eligibleRecipients: members.length,
    serviceCount: Number(serviceSummary?.serviceCount || 0),
    leadMinutes,
  };
}

export async function runLiveServiceCheckInNotifications({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.SERVICE_LIVE_CHECKIN_NOTIFICATION_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };

  const liveWindowMinutes = Math.max(1, Math.min(120, parseIntEnv("SERVICE_LIVE_CHECKIN_WINDOW_MINUTES", 20)));
  const serviceSummary = await db.one(
    `
    with live_window as (
      select
        (now() at time zone $1::text)::date as "localDate",
        now() as "nowUtc",
        (now() - ($2::int * interval '1 minute')) as "windowStartUtc"
    )
    select count(*)::int as "serviceCount"
    from live_window lw
    join church_services s
      on s.published = true
     and coalesce(s.service_category, $3::text) = $3::text
     and s.service_date = lw."localDate"
     and s.starts_at is not null
     and s.starts_at <= lw."nowUtc"
     and s.starts_at > lw."windowStartUtc"
    join churches c
      on c.id = s.church_id
     and coalesce(c.active, true) = true
    `,
    [timezone, liveWindowMinutes, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  const members = await db.manyOrNone(
    `
    with live_window as (
      select
        now() as "nowUtc",
        (now() at time zone $1::text)::date as "localDate",
        (now() - ($2::int * interval '1 minute')) as "windowStartUtc"
    )
    select distinct on (m.id, s.id)
      m.id,
      m.full_name as "fullName",
      s.id as "serviceId",
      s.service_name as "serviceName",
      s.service_date as "serviceDate",
      s.starts_at as "startsAt",
      s.starts_at <= lw."nowUtc" as "isLiveNow"
    from live_window lw
    join members m
      on m.church_id is not null
     and lower(m.role) = 'member'
    join church_services s
      on s.church_id = m.church_id
     and s.published = true
     and coalesce(s.service_category, $3::text) = $3::text
     and s.service_date = lw."localDate"
     and s.starts_at is not null
     and s.starts_at <= lw."nowUtc"
     and s.starts_at > lw."windowStartUtc"
    left join church_checkins ci
      on ci.service_id = s.id
     and ci.member_pk = m.id
    left join church_apologies ap
      on ap.service_id = s.id
     and ap.member_pk = m.id
    where
      -- deceased and left church get no reminders or wishes from it (member-departures.js)
      ${notDepartedSql("m")}
      and ci.id is null
      and ap.id is null
      and not exists (
        select 1
        from notifications n
        where
          n.member_id = m.id
          and n.type in ('SERVICE_LIVE_CHECKIN', 'SUNDAY_SERVICE_REMINDER')
          and coalesce(n.data_json, n.data)::jsonb ->> 'serviceId' = s.id::text
      )
    order by m.id, s.id, s.starts_at asc
    `,
    [timezone, liveWindowMinutes, CHURCH_SERVICE_MAIN_CATEGORY]
  );

  let sent = 0;
  for (const member of members) {
    const name = firstName(member.fullName);
    const serviceLabel = String(member.serviceName || "").trim() || "your service";
    await createNotification({
      memberId: member.id,
      type: "SERVICE_LIVE_CHECKIN",
      title: "Service is live",
      body: name
        ? `Hi ${name}, ${serviceLabel} is live now. Tap Check in or Can't attend.`
        : `${serviceLabel} is live now. Tap Check in or Can't attend.`,
      data: {
        timezone,
        kind: "service_live_checkin",
        categoryId: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        categoryIdentifier: SERVICE_ACTION_NOTIFICATION_CATEGORY,
        ...serviceActionNotificationData(member.serviceId, "checkin"),
        serviceId: member.serviceId || null,
        serviceDate: member.serviceDate || null,
        startsAt: member.startsAt || null,
      },
    });
    sent += 1;
  }

  return {
    ok: true,
    sent,
    eligibleRecipients: members.length,
    serviceCount: Number(serviceSummary?.serviceCount || 0),
    liveWindowMinutes,
  };
}

/* Reminders are about a day; once that day has passed they should not sit unread and bury the real alerts.
   Marks reminder-type notifications read after REMINDER_EXPIRY_DAYS (default 3). */
export const REMINDER_NOTIFICATION_TYPES = Object.freeze([
  "CASH_REMINDER",
  "SUNDAY_SERVICE_REMINDER",
  "SERVICE_LIVE_CHECKIN",
  "CHECKIN_APOLOGY_REMINDER",
  "CONNECT_GROUP_REMINDER",
  "SERVICE_DAY_BEFORE_REMINDER",
  "CALENDAR_ACTIVITY_REMINDER",
  "BIRTHDAY",
]);
export async function runReminderExpiry() {
  const days = Math.min(Math.max(parseIntEnv("REMINDER_EXPIRY_DAYS", 3), 1), 60);
  try {
    const result = await db.result(
      `update notifications set read_at = now()
       where read_at is null and type = any($1::text[]) and created_at < now() - ($2::int * interval '1 day')`,
      [REMINDER_NOTIFICATION_TYPES, days]
    );
    return { ok: true, expired: Number(result?.rowCount || 0), days };
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, reason: "notifications_table_missing" };
    throw err;
  }
}

/* The morning FICA review email: one row per church waiting, longest wait first. Exported so
   scripts/send-fica-review-test.mjs sends exactly what the job sends. */
export function buildOnboardingReviewNudgeEmail(rows) {
  const waited = (h) => (h >= 48 ? `${Math.floor(h / 24)} days` : `${h} hours`);
  const apiBase = String(process.env.PUBLIC_BASE_URL || process.env.API_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  return buildBrandedInfoEmail({
    subject: `${rows.length} church${rows.length === 1 ? "" : "es"} waiting for FICA review`,
    recipientName: "Churpay team",
    headline: "Churches waiting for FICA review",
    intro: `${rows.length === 1 ? "This church" : `These ${rows.length} churches`} signed up more than a day ago and ${rows.length === 1 ? "is" : "are"} still waiting to be verified. The website promises verification in a day, so start with the longest wait.`,
    statusPill: `${rows.length} WAITING`,
    details: rows.map((r) => [
      r.churchName || "Church",
      `${[r.adminName, r.adminEmail].filter(Boolean).join(" · ")} · waiting ${waited(Number(r.hoursWaiting) || 0)} · ${String(r.status || "pending").replace(/_/g, " ")}`,
    ]),
    notes: ["Check the FICA documents and bank proof, then approve or ask the church for what is missing."],
    actionLabel: "Open the FICA review queue",
    actionUrl: `${apiBase}/super/portal#churches/onboarding`,
    webBaseUrl: normalizeWebBaseUrl(),
  });
}

/* Churches waiting for FICA review: one email a morning to the people who verify onboarding, listing
   every request older than a day. The website promises "verified in a day", so a request that has waited
   longer than that is the thing to look at first. Resend's idempotency key keeps it to one email per day
   however often the job runner ticks. */
export async function runOnboardingReviewNudge({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  const enabled = parseBool(process.env.ONBOARDING_REVIEW_NUDGE_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, sent: 0 };
  const hourLocal = Math.min(Math.max(parseIntEnv("ONBOARDING_REVIEW_NUDGE_HOUR_LOCAL", 8), 0), 23);
  const local = await db.one(
    `select extract(hour from (now() at time zone $1::text))::int as hour, to_char(now() at time zone $1::text, 'YYYY-MM-DD') as day`,
    [timezone]
  );
  if (Number(local.hour) !== hourLocal) return { ok: true, skipped: true, reason: "not_due", sent: 0 };
  let rows = [];
  try {
    rows = await db.manyOrNone(
      `
      select id, church_name as "churchName", admin_full_name as "adminName", admin_email as "adminEmail",
             verification_status as "status", created_at as "createdAt",
             round(extract(epoch from (now() - created_at)) / 3600)::int as "hoursWaiting"
      from church_onboarding_requests
      where lower(coalesce(verification_status, 'pending')) in ('pending', 'proof_uploaded', 'payment_review')
        and approved_church_id is null
        and created_at < now() - interval '24 hours'
      order by created_at asc
      limit 50
      `
    );
  } catch (err) {
    if (err?.code === "42P01") return { ok: true, skipped: true, reason: "no_table", sent: 0 };
    throw err;
  }
  if (!rows.length) return { ok: true, skipped: true, reason: "nothing_waiting", sent: 0 };
  const recipients = String(
    process.env.ONBOARDING_NOTIFICATION_EMAILS || process.env.CHURPAY_ONBOARDING_NOTIFICATION_EMAILS || process.env.SUPER_ADMIN_EMAIL || process.env.SUPPORT_EMAIL || "super@churpay.com"
  ).split(/[,;\s]+/).map((v) => v.trim().toLowerCase()).filter(Boolean);
  const { subject, text, html } = buildOnboardingReviewNudgeEmail(rows);
  let sent = 0;
  for (const to of recipients) {
    try {
      await sendEmail({ to, subject, html, text, idempotencyKey: `onboarding-review-nudge:${local.day}:${to}` });
      sent += 1;
    } catch (err) {
      // The job runs every minute of the nudge hour; once today's email is out, Resend answers 409 for the same key
      // (the "waiting N h" text changed). That is "already sent", not a failure.
      if (/invalid_idempotent_request|409/.test(String(err?.message || ""))) continue;
      console.warn("[notification-jobs] onboarding review nudge failed", { to, error: err?.message || err });
    }
  }
  return { ok: true, sent, waiting: rows.length, day: local.day };
}

export async function runNotificationJobs({ tz } = {}) {
  const timezone = tz || resolveTimezone();
  return db.tx(async (lockTx) => {
    const lock = await lockTx.one(
      `
      select pg_try_advisory_xact_lock(
        hashtextextended($1::text, 0)
      ) as locked
      `,
      [NOTIFICATION_JOBS_ADVISORY_LOCK]
    );
    if (lock?.locked !== true) {
      return {
        ok: true,
        skipped: true,
        reason: "already_running",
        timezone,
        jobs: {},
      };
    }

    const results = { ok: true, timezone, jobs: {} };
    results.jobs.sundayMainServiceAutoCreate = await runSundayMainServiceAutoCreate({ tz: timezone });
    results.jobs.connectGroupMeetingAutoCreate = await runConnectGroupMeetingAutoCreate({ tz: timezone });
    results.jobs.dayBeforeServiceReminder = await runDayBeforeServiceReminder({ tz: timezone });
    results.jobs.dayBeforeActivityReminder = await runDayBeforeCalendarActivityReminder({ tz: timezone });
    results.jobs.pastorDiaryReminders = await runPastorDiaryReminders({ tz: timezone });
    results.jobs.servingUnanswered = await runServingUnansweredReminders({ tz: timezone }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
    results.jobs.sundayMorningServiceReminder = await runSundayMorningServiceReminder({ tz: timezone });
    results.jobs.connectGroupServiceReminder = await runConnectGroupServiceReminder({ tz: timezone });
    results.jobs.birthdays = await runBirthdayNotifications({ tz: timezone });
    results.jobs.cashReminder = await runSaturdayCashReminder({ tz: timezone });
    results.jobs.checkInApologyReminder = await runSaturdayCheckInApologyReminder({ tz: timezone });
    results.jobs.liveServiceCheckIn = await runLiveServiceCheckInNotifications({ tz: timezone });
    results.jobs.onboardingReviewNudge = await runOnboardingReviewNudge({ tz: timezone });
    // visitors who said yes at the desk: the thank-you and the Sunday invite, when due (founder 2026-10-19)
    results.jobs.visitorFollowups = await runVisitorFollowups({ dispatchMessage, contentSidFor: resolveTwilioContentSid }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
    // a member who usually comes and has missed two Sundays: one "we missed you", once WhatsApp approved its wording (founder 2026-11-24)
    results.jobs.missedYou = await runMissedYou({ dispatchMessage, contentSidFor: resolveTwilioContentSid }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
    // The day-before demo reminder (runDemoReminders, sales-rep-tools.js) is OFF: reps message churches about demos
    // themselves, because earlier meetings run over and times move (founder 2026-11-03: 'switch it off').
    // the Pastor's month on the 1st from 07:00, a few churches a run (founder 2026-10-21)
    results.jobs.pastorMonth = await runPastorMonthReports({ dispatchMessage, contentSidFor: resolveTwilioContentSid }).catch((err) => ({ ok: false, error: err?.message || String(err) }));
    results.jobs.reminderExpiry = await runReminderExpiry();
    return results;
  });
}

async function getNotificationForOutboxRow(row) {
  const payload = row?.payloadJson && typeof row.payloadJson === "object" ? row.payloadJson : {};
  const notificationId = String(payload.notificationId || "").trim();
  if (notificationId) {
    const notification = await db.oneOrNone(
      `
      select
        id,
        church_id as "churchId",
        member_id as "memberId",
        type,
        title,
        body,
        coalesce(data_json, data) as data,
        created_at as "createdAt",
        read_at as "readAt",
        push_sent_at as "pushSentAt"
      from notifications
      where id=$1
      limit 1
      `,
      [notificationId]
    );
    if (notification) return notification;
  }

  const memberId = String(row?.memberId || payload.memberId || "").trim();
  if (!memberId || !payload.title || !payload.body) return null;
  return {
    id: notificationId || row.id,
    churchId: row?.churchId || payload.churchId || null,
    memberId,
    type: String(payload.type || "GENERIC").trim().toUpperCase() || "GENERIC",
    title: truncate(payload.title, 120),
    body: truncate(payload.body, 500),
    data: payload.data || null,
    createdAt: row?.createdAt || null,
    readAt: null,
    pushSentAt: null,
  };
}

async function recordDeliveryEvent({
  outboxId,
  churchId = null,
  memberId = null,
  channel,
  attemptCount = 0,
  eventType,
  status,
  provider = null,
  providerMessageId = null,
  error = null,
  payload = {},
}) {
  if (!outboxId) return;
  try {
    await db.none(
      `
      insert into notification_delivery_events (
        outbox_id,
        church_id,
        member_id,
        channel,
        attempt_count,
        event_type,
        status,
        provider,
        provider_message_id,
        error,
        payload_json,
        created_at
      )
      values (
        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,now()
      )
      `,
      [
        outboxId,
        churchId,
        memberId,
        channel,
        Math.max(0, Number(attemptCount || 0)),
        truncate(eventType, 80),
        status,
        provider,
        providerMessageId,
        truncate(error, 1000),
        JSON.stringify(payload || {}),
      ]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return;
    throw err;
  }
}

export async function runNotificationOutboxBatch() {
  // Five tries over about half an hour (was three tries inside 45 seconds): a short outage at Expo or Twilio used to
  // lose the notification for good (2026-12-01: Expo answered 503 for under a minute and one push was given up).
  const maxRetries = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_MAX_RETRIES", 5)));
  const batchSize = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_BATCH_SIZE", 50)));
  const retryBaseMs = Math.max(1000, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_RETRY_BASE_MS", 60000)));
  const channels = ["IN_APP", "WHATSAPP"];

  let rows = [];
  try {
    rows = await db.manyOrNone(
      `
      with picked as (
        select id
        from notification_outbox
        where
          channel = any($2::text[])
          and status in ('PENDING', 'RETRY')
          and coalesce(next_attempt_at, created_at) <= now()
        order by created_at asc
        limit $1
        for update skip locked
      )
      update notification_outbox o
      set
        status='RETRY',
        attempt_count=o.attempt_count + 1,
        last_attempted_at=now(),
        -- a lease while this batch sends it: without it the next tick (every 10 s) picked the same row again while
        -- Expo receipts were still being awaited, and people got one notification four times (2026-10-02)
        next_attempt_at=now() + make_interval(secs => $3),
        updated_at=now()
      from picked
      where o.id = picked.id
      returning
        o.id,
        o.church_id as "churchId",
        o.member_id as "memberId",
        o.channel,
        o.to_phone as "toPhone",
        o.template_key as "templateKey",
        o.payload_json as "payloadJson",
        o.attempt_count as "attemptCount",
        o.created_at as "createdAt"
      `,
      [batchSize, channels, Math.max(60, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_LEASE_SECONDS", 300)))]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") {
      return { ok: true, skipped: true, reason: "outbox_table_missing", processed: 0 };
    }
    throw err;
  }

  if (!rows.length) return { ok: true, processed: 0, sent: 0, failed: 0, retried: 0 };

  let sent = 0;
  let failed = 0;
  let retried = 0;

  for (const row of rows) {
    const payload = row?.payloadJson && typeof row.payloadJson === "object" ? row.payloadJson : {};
    const attemptCount = Number(row?.attemptCount || 0);
    const channel = normalizeUpper(row?.channel, "IN_APP");
    let provider = null;
    let providerMessageId = null;
    let successEventType = `${channel}_SENT`;
    let successStatus = "SENT";
    let successPayload = payload;

    try {
      if (channel === "IN_APP") {
        const shouldSendPush = payload.sendPush !== false;
        providerMessageId = `inapp:${payload.notificationId || row.id}`;
        if (shouldSendPush) {
          const notification = await getNotificationForOutboxRow(row);
          if (!notification) {
            const missingNotificationErr = new Error("in-app outbox payload is missing notification context");
            missingNotificationErr.statusCode = 400;
            throw missingNotificationErr;
          }
          const pushOutcome = await sendPushForNotification(notification);
          provider = String(pushOutcome?.provider || "expo")
            .trim()
            .toLowerCase();
          successPayload = {
            ...payload,
            push: {
              sent: Number(pushOutcome?.sent || 0),
              attempted: Number(pushOutcome?.attempted || 0),
              accepted: Number(pushOutcome?.accepted || 0),
              ticketFailed: Number(pushOutcome?.ticketFailed || 0),
              receiptFailed: Number(pushOutcome?.receiptFailed || 0),
              pendingReceipts: Number(pushOutcome?.pendingReceipts || 0),
              failed: Number(pushOutcome?.failed || 0),
              invalid: Number(pushOutcome?.invalid || 0),
              staleRevoked: Number(pushOutcome?.staleRevoked || 0),
              reason: pushOutcome?.reason || null,
              receiptFailures: Array.isArray(pushOutcome?.receiptFailures)
                ? pushOutcome.receiptFailures.slice(0, 5)
                : [],
              receiptTransportFailures: Array.isArray(pushOutcome?.receiptTransportFailures)
                ? pushOutcome.receiptTransportFailures.slice(0, 5)
                : [],
              transportFailures: Array.isArray(pushOutcome?.transportFailures)
                ? pushOutcome.transportFailures.slice(0, 5)
                : [],
            },
          };
          if (pushOutcome?.skipped) {
            successStatus = "SKIPPED";
            successEventType = "IN_APP_PUSH_SKIPPED";
          } else {
            const deliveredCount = Number(pushOutcome?.sent || 0);
            const deliveryFailed = pushOutcome?.ok === false || deliveredCount <= 0;
            if (deliveryFailed) {
              const firstReceiptFailure = Array.isArray(pushOutcome?.receiptFailures)
                ? pushOutcome.receiptFailures.find((entry) => entry?.message || entry?.error)
                : null;
              const firstTransportFailure = Array.isArray(pushOutcome?.transportFailures)
                ? pushOutcome.transportFailures.find((entry) => entry?.message)
                : null;
              const firstReceiptTransportFailure = Array.isArray(pushOutcome?.receiptTransportFailures)
                ? pushOutcome.receiptTransportFailures.find((entry) => entry?.message)
                : null;
              const failureReason = String(
                pushOutcome?.reason ||
                  firstReceiptFailure?.message ||
                  firstReceiptFailure?.error ||
                  firstReceiptTransportFailure?.message ||
                  firstTransportFailure?.message ||
                  "in-app push delivery failed"
              );
              const pushErr = new Error(failureReason);
              pushErr.statusCode = pushOutcome?.retryable ? 503 : 422;
              throw pushErr;
            }
            successEventType = pushOutcome?.partialFailure ? "IN_APP_PUSH_PARTIAL" : "IN_APP_PUSH_SENT";
          }
        } else {
          provider = "in_app";
          successEventType = "IN_APP_STORED";
        }
      } else if (channel === "WHATSAPP") {
        const waPayload = payload?.whatsapp && typeof payload.whatsapp === "object" ? payload.whatsapp : {};
        const toPhone = String(row?.toPhone || waPayload?.toPhone || payload?.toPhone || "").trim();
        if (!toPhone) {
          const missingPhoneErr = new Error("whatsapp destination phone is missing");
          missingPhoneErr.statusCode = 400;
          throw missingPhoneErr;
        }

        const templateKey =
          String(row?.templateKey || waPayload?.templateKey || payload?.templateKey || "GENERIC_NOTIFICATION").trim() ||
          "GENERIC_NOTIFICATION";
        const whatsappTemplate =
          waPayload?.template && typeof waPayload.template === "object"
            ? waPayload.template
            : {
                templateKey,
                providerTemplateName: templateKey,
                locale: "en_ZA",
              };
        const whatsappSettings = {
          provider: normalizeUpper(waPayload?.settings?.provider || waPayload?.provider || "LOG", "LOG"),
          senderName: waPayload?.settings?.senderName || waPayload?.senderName || null,
          fallbackToInApp: waPayload?.fallbackToInApp !== false,
        };

        const deliveryResult = await sendWhatsAppMessage({
          churchId: row?.churchId || payload?.churchId || null,
          memberId: row?.memberId || payload?.memberId || null,
          toPhone,
          templateKey,
          template: whatsappTemplate,
          settings: whatsappSettings,
          payload,
        });

        provider = String(deliveryResult?.provider || whatsappSettings.provider || "whatsapp")
          .trim()
          .toLowerCase();
        providerMessageId =
          String(deliveryResult?.providerMessageId || "").trim() || `whatsapp:${payload.notificationId || row.id}`;
        successEventType = "WHATSAPP_SENT";
        if (provider !== "log") {
          // a real WhatsApp costs money, so it counts against the church's monthly cap
          await recordMessagingUsage({
            churchId: row?.churchId || payload?.churchId || null,
            channel: "WHATSAPP",
            conversationType: deliveryResult?.conversationType || null,
          }).catch((err) => console.error("[notification-jobs] messaging usage count failed", err?.message || err));
        }
      } else {
        const unsupportedChannelErr = new Error(`unsupported notification outbox channel: ${channel}`);
        unsupportedChannelErr.statusCode = 400;
        throw unsupportedChannelErr;
      }

      await db.none(
        `
        update notification_outbox
        set
          status='SENT',
          provider_message_id=coalesce(provider_message_id, $2),
          last_error=null,
          next_attempt_at=now(),
          updated_at=now()
        where id=$1
        `,
        [row.id, providerMessageId]
      );

      await recordDeliveryEvent({
        outboxId: row.id,
        churchId: row?.churchId || null,
        memberId: row?.memberId || null,
        channel,
        attemptCount,
        eventType: successEventType,
        status: successStatus,
        provider,
        providerMessageId,
        payload: successPayload,
      });

      sent += 1;
    } catch (err) {
      const statusCode = Number(err?.statusCode || err?.status || 0);
      const terminalClientError = Number.isFinite(statusCode) && statusCode >= 400 && statusCode < 500;
      const nextStatus = terminalClientError || attemptCount >= maxRetries ? "FAILED" : "RETRY";
      const delayMs = outboxRetryDelayMs(retryBaseMs, attemptCount);
      const errorMessage = truncate(err?.message || err, 1000);
      await db.none(
        `
        update notification_outbox
        set
          status=$2,
          last_error=$3,
          next_attempt_at=case
            when $2='RETRY' then now() + ($4::int * interval '1 millisecond')
            else now()
          end,
          updated_at=now()
        where id=$1
        `,
        [row.id, nextStatus, errorMessage, delayMs]
      );

      await recordDeliveryEvent({
        outboxId: row.id,
        churchId: row?.churchId || null,
        memberId: row?.memberId || null,
        channel,
        attemptCount,
        eventType: `${channel}_DELIVERY_FAILED`,
        status: nextStatus,
        provider,
        providerMessageId,
        error: errorMessage,
        payload,
      });

      const fallbackToInApp =
        channel === "WHATSAPP" &&
        (payload?.whatsapp?.fallbackToInApp !== false || payload?.whatsapp?.settings?.fallbackToInApp !== false);
      if (fallbackToInApp) {
        await recordDeliveryEvent({
          outboxId: row.id,
          churchId: row?.churchId || null,
          memberId: row?.memberId || null,
          channel,
          attemptCount,
          eventType: "WHATSAPP_FALLBACK_IN_APP",
          status: "FALLBACK",
          provider,
          providerMessageId,
          error: errorMessage,
          payload: {
            reason: "whatsapp_failed_non_blocking",
          },
        });
      }

      console.error("[notification-outbox] delivery failed", {
        outboxId: row?.id || null,
        channel,
        status: nextStatus,
        attemptCount,
        error: errorMessage,
      });
      if (nextStatus === "FAILED") failed += 1;
      else retried += 1;
    }
  }

  return {
    ok: true,
    processed: rows.length,
    sent,
    failed,
    retried,
  };
}

// One run at a time in this process: a run that is still sending (Expo receipts take seconds per person) is not joined
// by the next tick or by a "send now" from the portal; the lease above covers other processes.
let outboxRunning = null;
export async function runNotificationOutboxJobs() {
  if (outboxRunning) return outboxRunning;
  outboxRunning = runNotificationOutboxJobsOnce().finally(() => { outboxRunning = null; });
  return outboxRunning;
}

async function runNotificationOutboxJobsOnce() {
  const enabled = parseBool(process.env.NOTIFICATION_OUTBOX_ENABLED, true);
  if (!enabled) return { ok: true, skipped: true, reason: "disabled", processed: 0 };

  const maxBatches = Math.max(1, Math.trunc(parseIntEnv("NOTIFICATION_OUTBOX_MAX_BATCHES_PER_TICK", 3)));
  let processed = 0;
  let sent = 0;
  let failed = 0;
  let retried = 0;

  for (let i = 0; i < maxBatches; i += 1) {
    const result = await runNotificationOutboxBatch();
    if (result?.skipped) {
      return result;
    }
    processed += Number(result?.processed || 0);
    sent += Number(result?.sent || 0);
    failed += Number(result?.failed || 0);
    retried += Number(result?.retried || 0);
    if (!result?.processed) break;
  }

  return { ok: true, processed, sent, failed, retried };
}
