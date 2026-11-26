// Church calendar: the year's activities per church, and the services they create.
// Sundays (and any weekly service time) are "given": they come from the church's weekly service
// schedule (admin_portal_settings.serviceSchedule) and are auto-created by notification-jobs.js.
// Activities of kind SERVICE (Good Friday, a conference, a midweek service) create church_services
// rows immediately, so rosters, plans, the kiosk and the pastors app see them months ahead.
import express from "express";
import { cachedHandler } from "./summary-cache.js";
import { cleanImageDataUrl } from "./church-look.js";

export const CALENDAR_KINDS = ["SERVICE", "EVENT", "MEETING", "OUTREACH", "CAMP", "CONFERENCE", "HOLIDAY", "OTHER"];
export const CALENDAR_RECURRENCES = ["NONE", "WEEKLY", "MONTHLY", "YEARLY"];
const DEFAULT_TIMEZONE = "Africa/Johannesburg";
const MAX_OCCURRENCES = 120;
const DEFAULT_DURATION_MINUTES = 120;
const SCHEDULE_NOTE = "Auto-created from the church weekly service schedule";

const fail = (status, message) => Object.assign(new Error(message), { status });
const str = (v, max = 400) => String(v == null ? "" : v).trim().slice(0, max);
const isoDate = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(str(v, 10)) ? str(v, 10) : null);
const isTime = (v) => /^([01]\d|2[0-3]):[0-5]\d$/.test(str(v, 5));
const uuidLike = (v) => /^[0-9a-f-]{36}$/i.test(String(v || ""));
function addDays(iso, n) { const d = new Date(`${iso}T00:00:00Z`); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); }
/** Services are only created this far ahead; the nightly job rolls recurring activities forward. */
export const SERVICE_HORIZON_DAYS = 120;
function capHorizon(iso) { const cap = addDays(todayIso(), SERVICE_HORIZON_DAYS); const v = isoDate(iso); return !v || v > cap ? cap : v; }
function addMonths(iso, n) {
  const d = new Date(`${iso}T00:00:00Z`); const day = d.getUTCDate();
  d.setUTCDate(1); d.setUTCMonth(d.getUTCMonth() + n);
  const last = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0)).getUTCDate();
  d.setUTCDate(Math.min(day, last)); return d.toISOString().slice(0, 10);
}
function todayIso(timezone = DEFAULT_TIMEZONE) {
  try { return new Intl.DateTimeFormat("en-CA", { timeZone: timezone, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date()); } catch { return new Date().toISOString().slice(0, 10); }
}
export function activityOccurrences(activity, from, to, max = MAX_OCCURRENCES) {
  const start = isoDate(activity.starts_on || activity.startsOn); if (!start) return [];
  const until = isoDate(activity.recurrence_until || activity.recurrenceUntil) || to;
  const recurrence = String(activity.recurrence || "NONE").toUpperCase();
  // every occurrence is measured from the start date, so a 31st stays on the last day of shorter months
  const list = []; let step = 0; let cur = start;
  while (cur <= until && cur <= to && list.length < max && step < 600) {
    if (cur >= from) list.push(cur);
    if (recurrence === "NONE") break;
    step += 1;
    cur = recurrence === "WEEKLY" ? addDays(start, 7 * step) : recurrence === "MONTHLY" ? addMonths(start, step) : addMonths(start, 12 * step);
  }
  return list;
}
function normalizeSchedule(raw) {
  const rows = Array.isArray(raw) ? raw : [];
  return rows.filter((r) => r && typeof r === "object" && Number.isInteger(Number(r.dayOfWeek)) && isTime(r.startTime) && r.active !== false)
    .map((r) => ({ serviceName: str(r.serviceName, 120) || "Main service", dayOfWeek: Number(r.dayOfWeek), startTime: str(r.startTime, 5), durationMinutes: Math.max(15, Math.min(360, Number(r.durationMinutes) || DEFAULT_DURATION_MINUTES)), timezone: str(r.timezone, 80) || DEFAULT_TIMEZONE, autoCreate: r.autoCreate !== false }));
}
function scheduleDatesInYear(entry, year) {
  const out = []; const d = new Date(Date.UTC(year, 0, 1));
  while (d.getUTCDay() !== entry.dayOfWeek) d.setUTCDate(d.getUTCDate() + 1);
  while (d.getUTCFullYear() === year) { out.push(d.toISOString().slice(0, 10)); d.setUTCDate(d.getUTCDate() + 7); }
  return out;
}
// The picture a church chose for an activity/service/event (null = Auto, follows the name and kind).
const cleanIllo = (v) => (/^(ob|il)-[a-z-]{2,30}$/.test(String(v || "").trim()) ? String(v).trim() : null);

function rowToActivity(row) {
  if (!row) return null;
  return {
    id: row.id, churchId: row.church_id, campusId: row.campus_id || null, title: row.title, kind: row.kind, startsOn: row.starts_on, endsOn: row.ends_on || null,
    startTime: row.start_time || null, endTime: row.end_time || null, venue: row.venue || null, notes: row.notes || null, recurrence: row.recurrence || "NONE",
    recurrenceUntil: row.recurrence_until || null, createsService: !!row.creates_service, visibleToMembers: row.visible_to_members !== false, status: row.status || "ACTIVE",
    isOnline: row.is_online === true, onlineUrl: row.online_url || null, illo: cleanIllo(row.illo),
    photoUrl: row.photo_at ? activityPhotoUrl(row.id, row.photo_at) : null,
    createdAt: row.created_at, updatedAt: row.updated_at,
  };
}

// A calendar activity's photo or poster (founder 2026-10-27): kept in church_calendar_activity_photos, served by
// GET /api/public/church-life/calendar/:id/photo (src/church-look.js), so the year's list never carries pictures.
const publicBase = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
function activityPhotoUrl(id, at) {
  return `${publicBase()}/api/public/church-life/calendar/${id}/photo?v=${new Date(at).getTime()}`;
}
// a service's own poster (2026-11-24): church_service_posters, served by GET /api/public/church-life/services/:id/poster
function servicePosterUrl(id, at) {
  return `${publicBase()}/api/public/church-life/services/${id}/poster?v=${new Date(at).getTime()}`;
}
// the poster that runs on every service that has none of its own (2026-11-26): church_all_services_posters
export function allServicesPosterUrl(churchId, at) {
  return `${publicBase()}/api/public/church-life/churches/${churchId}/services-poster?v=${new Date(at).getTime()}`;
}
export { servicePosterUrl, activityPhotoUrl };
/** The picture a reminder carries (founder 2026-11-26: "can the notification show the poster"): the service's own
 *  poster, else the activity's photo, else the poster for all services, else none. */
export function reminderPosterUrl({ serviceId, posterAt, activityId, photoAt, churchId, allPosterAt } = {}) {
  if (serviceId && posterAt) return servicePosterUrl(serviceId, posterAt);
  if (activityId && photoAt) return activityPhotoUrl(activityId, photoAt);
  if (churchId && allPosterAt) return allServicesPosterUrl(churchId, allPosterAt);
  return null;
}
function eventPosterUrl(id) {
  return `${publicBase()}/api/public/church-life/events/${id}/poster-image`;
}
/** body.photo: a data URL sets the picture, null or "" removes it, absent leaves it as it is. */
async function savePhoto(db, churchId, activityId, body) {
  if (!body || !Object.hasOwn(body, "photo")) return;
  if (body.photo === null || body.photo === "") {
    await db.none("delete from church_calendar_activity_photos where activity_id = $1 and church_id = $2", [activityId, churchId]);
    return;
  }
  const dataUrl = cleanImageDataUrl(body.photo);
  await db.none(
    `insert into church_calendar_activity_photos (activity_id, church_id, data_url, updated_at) values ($1, $2, $3, now())
     on conflict (activity_id) do update set data_url = excluded.data_url, updated_at = now()`,
    [activityId, churchId, dataUrl]
  );
}
const PHOTO_AT_SQL = "(select p.updated_at from church_calendar_activity_photos p where p.activity_id = a.id) as photo_at";

/** A join link is only useful if it is a real http(s) address, and it goes in front of members, so anything
 *  else is dropped rather than shown. An online activity with no link is fine: it just says "online". */
function onlineLink(value) {
  const raw = str(value, 500);
  if (!raw) return null;
  try {
    const url = new URL(/^https?:\/\//i.test(raw) ? raw : `https://${raw}`);
    return url.protocol === "http:" || url.protocol === "https:" ? url.toString().slice(0, 500) : null;
  } catch (_e) {
    return null;
  }
}
const asBool = (v) => v === true || v === "true" || v === 1 || v === "1";

/** Create the church_services rows for every SERVICE activity occurrence in [from, to]. Idempotent. */
export async function materializeCalendarServices(db, churchId, { from, to, activityId = null, actorId = null } = {}) {
  const start = isoDate(from) || todayIso();
  const end = isoDate(to) || addDays(start, 365);
  const rows = await db.manyOrNone(
    `select * from church_calendar_activities where church_id=$1 and status='ACTIVE' and kind='SERVICE' and creates_service=true ${activityId ? "and id=$2" : ""} order by starts_on`,
    activityId ? [churchId, activityId] : [churchId]
  );
  const church = await db.oneOrNone(`select id, admin_portal_settings from churches where id=$1`, [churchId]);
  const timezone = str(church?.admin_portal_settings?.timezone, 80) || DEFAULT_TIMEZONE;
  let created = 0;
  for (const activity of rows) {
    const dates = activityOccurrences(activity, start, end);
    for (const date of dates) {
      const startTime = isTime(activity.start_time) ? activity.start_time : "09:00";
      const endTime = isTime(activity.end_time) ? activity.end_time : null;
      const inserted = await db.oneOrNone(
        `
        insert into church_services (church_id, organization_id, campus_id, service_name, service_date, starts_at, ends_at, location, notes, published, created_by, updated_by, calendar_activity_id, is_online, online_url, illo)
        select $1, $2, $3, $4, $5::date,
          (($5::text || ' ' || $6::text)::timestamp at time zone $9),
          case when $7::text is null then (($5::text || ' ' || $6::text)::timestamp + ($10::int * interval '1 minute')) at time zone $9
               else (($5::text || ' ' || $7::text)::timestamp at time zone $9) end,
          $8, $11, true, $12, $12, $13, $14, $15, $16
        where not exists (
          select 1 from church_services s
          where s.church_id=$1 and s.service_date=$5::date
            and (s.calendar_activity_id=$13 or lower(trim(s.service_name)) = lower(trim($4)))
        )
        returning id
        `,
        [churchId, activity.organization_id || churchId, activity.campus_id || null, str(activity.title, 120), date, startTime, endTime, str(activity.venue, 180) || null, timezone, DEFAULT_DURATION_MINUTES, `[CALENDAR:${activity.id}] From the church calendar.`, actorId, activity.id, activity.is_online === true, activity.online_url || null, cleanIllo(activity.illo)]
      );
      if (inserted) created += 1;
    }
  }
  created += await materializeScheduleServices(db, churchId, { from: start, to: end, timezone, actorId });
  return { created };
}

/** The weekly service schedule ("Given" Sundays and midweek services) becomes real service rows up to a week ahead,
 * so the pastors app, the kiosk and the portal see this Sunday before Sunday. The nightly notification job still
 * creates the day-of row and dedupes on date + category, so the two never double up. */
export const SCHEDULE_AHEAD_DAYS = 7;
export async function materializeScheduleServices(db, churchId, { from, to, timezone = DEFAULT_TIMEZONE, actorId = null } = {}) {
  const church = await db.oneOrNone(`select id, admin_portal_settings from churches where id=$1`, [churchId]);
  const schedule = Array.isArray(church?.admin_portal_settings?.serviceSchedule) ? church.admin_portal_settings.serviceSchedule : [];
  const entries = schedule.filter((e) => e && e.active !== false && e.autoCreate !== false && /^[0-6]$/.test(String(e.dayOfWeek)) && isTime(e.startTime));
  if (!entries.length) return 0;
  const start = isoDate(from) || todayIso(timezone);
  const cap = addDays(todayIso(timezone), SCHEDULE_AHEAD_DAYS);
  const end = !isoDate(to) || isoDate(to) > cap ? cap : isoDate(to);
  let created = 0;
  for (let cur = start; cur <= end; cur = addDays(cur, 1)) {
    const dow = new Date(`${cur}T00:00:00Z`).getUTCDay();
    for (const entry of entries) {
      if (Number(entry.dayOfWeek) !== dow) continue;
      const name = str(entry.serviceName, 120) || "Main service";
      const minutes = Math.max(15, Math.min(360, Number(entry.durationMinutes) || 120));
      const tz = str(entry.timezone, 80) || timezone;
      const inserted = await db.oneOrNone(
        `
        insert into church_services (church_id, organization_id, campus_id, service_name, service_date, starts_at, ends_at, location, notes, published, created_by, updated_by)
        select $1, $1, null, $2, $3::date,
          (($3::text || ' ' || $4::text)::timestamp at time zone $5),
          ((($3::text || ' ' || $4::text)::timestamp + ($6::int * interval '1 minute')) at time zone $5),
          null, 'Auto-created from the church weekly service schedule', true, $7, $7
        where not exists (
          select 1 from church_services s
          where s.church_id=$1 and s.service_date=$3::date
            and (lower(trim(s.service_name)) = lower(trim($2)) or coalesce(s.service_category, 'MAIN') = 'MAIN' and s.calendar_activity_id is null and s.notes like 'Auto-created from the church weekly service schedule%')
        )
        returning id
        `,
        [churchId, name, cur, entry.startTime, tz, minutes, actorId]
      );
      if (inserted) created += 1;
    }
  }
  return created;
}

/** Nightly: roll recurring SERVICE activities forward for every active church. */
export async function materializeCalendarServicesForChurches(db, churchIds = [], { horizonDays = SERVICE_HORIZON_DAYS } = {}) {
  let totalCreated = 0;
  for (const churchId of churchIds) {
    try {
      const result = await materializeCalendarServices(db, churchId, { from: todayIso(), to: addDays(todayIso(), horizonDays) });
      totalCreated += Number(result?.created || 0);
    } catch (err) {
      if (err?.code === "42P01" || err?.code === "42703") return { skipped: true, totalCreated };
    }
  }
  return { totalCreated };
}

export function createChurchCalendarRouter({ db, requireAuth, staff, permission, growth }) {
  const r = express.Router();
  const church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try { await fn(req, res); } catch (e) {
      const status = e.status || (["P0001", "23505", "23514"].includes(e.code) ? 409 : 500);
      if (status === 500) console.error("[church-calendar]", e.message);
      if (e?.code === "42P01" || e?.code === "42703") return res.status(503).json({ error: "The church calendar is not available yet. Run migrations and retry." });
      res.status(status).json({ error: status === 500 ? "Could not complete this action. Please retry." : e.message });
    }
  };
  const admin = (method, path, perm, fn) => r[method](path, staff, growth, permission(perm), wrap(fn));
  const member = (method, path, fn) => r[method](path, requireAuth, growth, wrap(fn));

  async function loadYear(churchId, year, { forMembers = false } = {}) {
    const from = `${year}-01-01`, to = `${year}-12-31`;
    const churchRow = await db.oneOrNone(`select admin_portal_settings from churches where id=$1`, [churchId]);
    const schedule = normalizeSchedule(churchRow?.admin_portal_settings?.serviceSchedule);
    const activities = (await db.manyOrNone(
      `select a.*, ${PHOTO_AT_SQL} from church_calendar_activities a where a.church_id=$1 and a.status <> 'DELETED' ${forMembers ? "and a.visible_to_members=true and a.status='ACTIVE'" : ""} and a.starts_on <= $3::date and coalesce(a.recurrence_until, case when a.recurrence='NONE' then a.starts_on else $3::date end) >= $2::date order by a.starts_on, a.start_time`,
      [churchId, from, to]
    )).map(rowToActivity);
    const services = await db.manyOrNone(
      `select s.id, s.service_name as "serviceName", s.illo, s.service_date as "serviceDate", s.starts_at as "startsAt", s.ends_at as "endsAt", s.location, s.notes, s.published, s.calendar_activity_id as "activityId",
              s.is_online as "isOnline", s.online_url as "onlineUrl",
              (select sp.updated_at from church_service_posters sp where sp.service_id = s.id) as "posterAt",
              -- what members have answered, so the church can set out chairs before the day
              (select count(*)::int from church_service_rsvps r where r.service_id=s.id and r.response='COMING') as "comingCount",
              (select coalesce(sum(r.guests),0)::int from church_service_rsvps r where r.service_id=s.id and r.response='COMING') as "guestCount",
              (select count(*)::int from church_service_rsvps r where r.service_id=s.id and r.response='NOT_COMING') as "notComingCount",
              exists(select 1 from church_checkins c where c.service_id=s.id) as "hasCheckIns"
       from church_services s where s.church_id=$1 and s.service_date between $2::date and $3::date order by s.service_date, s.starts_at`,
      [churchId, from, to]
    );
    const events = await db.manyOrNone(
      `select id, title, illo, starts_at as "startsAt", ends_at as "endsAt", venue, status, capacity,
              (coalesce(poster_data_url, '') <> '' or coalesce(poster_url, '') <> '') as "hasPoster" from church_events where church_id=$1 and starts_at is not null and (starts_at at time zone 'UTC')::date between $2::date and $3::date ${forMembers ? "and upper(coalesce(status,'DRAFT'))='PUBLISHED'" : ""} order by starts_at`,
      [churchId, from, to]
    );
    // the poster for all services: a service with its own shows its own, every other service shows this one
    const standing = await db.oneOrNone("select updated_at from church_all_services_posters where church_id = $1", [churchId]).catch((e) => { if (e?.code === "42P01") return null; throw e; });
    const standingUrl = standing ? allServicesPosterUrl(churchId, standing.updated_at) : null;
    const items = [];
    const serviceByActivityDate = new Map();
    services.forEach((s) => { if (s.activityId) serviceByActivityDate.set(`${s.activityId}|${String(s.serviceDate).slice(0, 10)}`, s); });
    activities.forEach((a) => {
      activityOccurrences({ starts_on: a.startsOn, recurrence: a.recurrence, recurrence_until: a.recurrenceUntil }, from, to).forEach((date) => {
        const linked = serviceByActivityDate.get(`${a.id}|${date}`) || null;
        items.push({ type: "activity", kind: a.kind, title: a.title, date, endsOn: a.endsOn, time: a.startTime, endTime: a.endTime, venue: a.venue, notes: a.notes, activityId: a.id, recurrence: a.recurrence, status: a.status, createsService: a.createsService, isOnline: a.isOnline, onlineUrl: a.onlineUrl, illo: (linked && cleanIllo(linked.illo)) || a.illo || null, imageUrl: (linked && linked.posterAt ? servicePosterUrl(linked.id, linked.posterAt) : null) || a.photoUrl || null, allServicesImageUrl: a.kind === "SERVICE" ? standingUrl : null, serviceId: linked ? linked.id : null, hasCheckIns: linked ? !!linked.hasCheckIns : false, comingCount: linked ? Number(linked.comingCount || 0) : 0, guestCount: linked ? Number(linked.guestCount || 0) : 0, notComingCount: linked ? Number(linked.notComingCount || 0) : 0 });
      });
    });
    services.filter((s) => !s.activityId).forEach((s) => {
      const notes = String(s.notes || "");
      const source = notes.includes("[AUTO_EVENT:") ? "event" : notes.startsWith(SCHEDULE_NOTE) ? "schedule" : "manual";
      items.push({ type: "service", kind: "SERVICE", source, title: s.serviceName, date: String(s.serviceDate).slice(0, 10), time: s.startsAt ? new Date(s.startsAt).toLocaleTimeString("en-ZA", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: DEFAULT_TIMEZONE }) : null, venue: s.location, illo: cleanIllo(s.illo), imageUrl: s.posterAt ? servicePosterUrl(s.id, s.posterAt) : null, allServicesImageUrl: source === "event" ? null : standingUrl, endTime: s.endsAt ? new Date(s.endsAt).toLocaleTimeString("en-ZA", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: DEFAULT_TIMEZONE }) : null, notes: s.notes || null, serviceId: s.id, published: s.published !== false, isOnline: s.isOnline === true, onlineUrl: s.onlineUrl || null, hasCheckIns: !!s.hasCheckIns, comingCount: Number(s.comingCount || 0), guestCount: Number(s.guestCount || 0), notComingCount: Number(s.notComingCount || 0) });
    });
    events.forEach((e) => {
      items.push({ type: "event", kind: "EVENT", title: e.title, date: new Date(e.startsAt).toLocaleDateString("en-CA", { timeZone: DEFAULT_TIMEZONE }), time: new Date(e.startsAt).toLocaleTimeString("en-ZA", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: DEFAULT_TIMEZONE }), venue: e.venue, illo: cleanIllo(e.illo), imageUrl: e.hasPoster && String(e.status || "").toUpperCase() === "PUBLISHED" ? eventPosterUrl(e.id) : null, eventId: e.id, status: e.status, capacity: e.capacity });
    });
    // weekly schedule days that have no service row yet are still "given"
    const haveService = new Set(services.map((s) => `${String(s.serviceDate).slice(0, 10)}|${String(s.serviceName || "").trim().toLowerCase()}`));
    const today = todayIso();
    schedule.filter((e) => e.autoCreate).forEach((entry) => {
      scheduleDatesInYear(entry, Number(year)).forEach((date) => {
        if (date < today) return;
        if (haveService.has(`${date}|${entry.serviceName.trim().toLowerCase()}`)) return;
        items.push({ type: "schedule", kind: "SERVICE", source: "schedule", title: entry.serviceName, date, time: entry.startTime, venue: null, virtual: true, allServicesImageUrl: standingUrl });
      });
    });
    items.sort((a, b) => (a.date + (a.time || "")).localeCompare(b.date + (b.time || "")));
    // The next service to come carries the poster as its own picture too, so it stands among what is coming up
    // once, not once for every Sunday of the year (and app versions from before 2026-11-26 read only imageUrl).
    if (standingUrl) {
      const next = items.find((i) => i.allServicesImageUrl && !i.imageUrl && i.date >= today && i.published !== false && i.status !== "CANCELLED");
      if (next) next.imageUrl = standingUrl;
    }
    return { year: Number(year), schedule, activities, items, allServicesPosterUrl: standingUrl, counts: { activities: activities.length, services: services.length, events: events.length } };
  }

  admin("get", "/admin/church-life/calendar", "services.read", cachedHandler(async (req, res) => {
    const year = Math.min(2100, Math.max(2020, Number(req.query.year) || Number(todayIso().slice(0, 4))));
    await materializeCalendarServices(db, church(req), { from: todayIso(), to: `${year}-12-31` >= todayIso() ? `${year}-12-31` : todayIso(), actorId: req.user.id });
    res.json(Object.assign({ ok: true }, await loadYear(church(req), year)));
  }));

  // A service's poster: a data URL sets it, null or "" removes it. The portal's service form sends it after the
  // service is saved. Members see it on the calendar in the app.
  admin("put", "/admin/church-life/services/:id/poster", "services.write", async (req, res) => {
    const id = String(req.params.id || "");
    if (!/^[0-9a-f-]{36}$/i.test(id)) throw fail(400, "Invalid service.");
    const service = await db.oneOrNone("select id from church_services where id = $1 and church_id = $2", [id, church(req)]);
    if (!service) throw fail(404, "Service not found.");
    const poster = req.body?.poster;
    if (poster === null || poster === "" || poster === undefined) {
      await db.none("delete from church_service_posters where service_id = $1 and church_id = $2", [id, church(req)]);
      return res.json({ ok: true, hasPoster: false });
    }
    const dataUrl = cleanImageDataUrl(poster);
    await db.none(
      `insert into church_service_posters (service_id, church_id, data_url, updated_at) values ($1, $2, $3, now())
       on conflict (service_id) do update set data_url = excluded.data_url, updated_at = now()`,
      [id, church(req), dataUrl]);
    res.json({ ok: true, hasPoster: true });
  });

  // The poster for all services: a data URL sets it, null or "" removes it. Services with their own keep their own.
  admin("put", "/admin/church-life/services-poster", "services.write", async (req, res) => {
    const poster = req.body?.poster;
    if (poster === null || poster === "" || poster === undefined) {
      await db.none("delete from church_all_services_posters where church_id = $1", [church(req)]);
      return res.json({ ok: true, hasPoster: false, allServicesPosterUrl: null });
    }
    const dataUrl = cleanImageDataUrl(poster);
    const row = await db.one(
      `insert into church_all_services_posters (church_id, data_url, updated_by, updated_at) values ($1, $2, $3, now())
       on conflict (church_id) do update set data_url = excluded.data_url, updated_by = excluded.updated_by, updated_at = now()
       returning updated_at`,
      [church(req), dataUrl, req.user.id]);
    res.json({ ok: true, hasPoster: true, allServicesPosterUrl: allServicesPosterUrl(church(req), row.updated_at) });
  });

  admin("post", "/admin/church-life/calendar/activities", "services.write", async (req, res) => {
    const body = req.body || {};
    if (body.photo) cleanImageDataUrl(body.photo); // a bad picture is refused before anything is saved
    const title = str(body.title, 120); if (!title) throw fail(400, "Give the activity a name.");
    const kind = str(body.kind, 20).toUpperCase() || "EVENT"; if (!CALENDAR_KINDS.includes(kind)) throw fail(400, "Choose a kind for the activity.");
    const startsOn = isoDate(body.startsOn || body.date); if (!startsOn) throw fail(400, "Pick a date (YYYY-MM-DD).");
    const endsOn = isoDate(body.endsOn); if (body.endsOn && !endsOn) throw fail(400, "The end date must be YYYY-MM-DD.");
    if (endsOn && endsOn < startsOn) throw fail(400, "The end date is before the start date.");
    const startTime = body.startTime ? str(body.startTime, 5) : null; if (startTime && !isTime(startTime)) throw fail(400, "The start time must be HH:MM.");
    const endTime = body.endTime ? str(body.endTime, 5) : null; if (endTime && !isTime(endTime)) throw fail(400, "The end time must be HH:MM.");
    const recurrence = str(body.recurrence, 10).toUpperCase() || "NONE"; if (!CALENDAR_RECURRENCES.includes(recurrence)) throw fail(400, "Choose how the activity repeats.");
    const recurrenceUntil = recurrence === "NONE" ? null : (isoDate(body.recurrenceUntil) || `${startsOn.slice(0, 4)}-12-31`);
    const createsService = kind === "SERVICE" ? (body.createsService !== false && body.createsService !== "false") : !!(body.createsService === true || body.createsService === "true");
    // a branch of this church only (church data walls check, 2026-11-03: any church's branch id was stored)
    const campusId = uuidLike(body.campusId) ? (await db.oneOrNone("select id from church_campuses where id = $1 and church_id = $2", [body.campusId, church(req)]))?.id || null : null;
    const row = await db.one(
      `insert into church_calendar_activities (church_id, organization_id, campus_id, title, kind, starts_on, ends_on, start_time, end_time, venue, notes, recurrence, recurrence_until, creates_service, visible_to_members, created_by, updated_by, is_online, online_url, illo)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$16,$17,$18,$19) returning *`,
      [church(req), req.user.organization_id || req.user.organizationId || church(req), campusId, title, kind, startsOn, endsOn, startTime, endTime, str(body.venue, 180) || null, str(body.notes, 1000) || null, recurrence, recurrenceUntil, createsService, body.visibleToMembers !== false && body.visibleToMembers !== "false", req.user.id, asBool(body.isOnline), onlineLink(body.onlineUrl), cleanIllo(body.illo)]
    );
    await savePhoto(db, church(req), row.id, body);
    row.photo_at = (await db.oneOrNone("select updated_at from church_calendar_activity_photos where activity_id = $1", [row.id]))?.updated_at || null;
    let servicesCreated = 0;
    if (createsService) {
      const result = await materializeCalendarServices(db, church(req), { from: startsOn, to: capHorizon(recurrenceUntil || startsOn), activityId: row.id, actorId: req.user.id });
      servicesCreated = result.created;
    }
    res.status(201).json({ ok: true, activity: rowToActivity(row), servicesCreated });
  });

  admin("patch", "/admin/church-life/calendar/activities/:id", "services.write", async (req, res) => {
    if (!uuidLike(req.params.id)) throw fail(400, "A valid activity reference is required.");
    const existing = await db.oneOrNone(`select * from church_calendar_activities where id=$1 and church_id=$2 and status <> 'DELETED'`, [req.params.id, church(req)]);
    if (!existing) throw fail(404, "Activity not found.");
    const body = req.body || {};
    if (body.photo) cleanImageDataUrl(body.photo);
    const title = Object.hasOwn(body, "title") ? str(body.title, 120) : existing.title; if (!title) throw fail(400, "Give the activity a name.");
    const venue = Object.hasOwn(body, "venue") ? (str(body.venue, 180) || null) : existing.venue;
    const notes = Object.hasOwn(body, "notes") ? (str(body.notes, 1000) || null) : existing.notes;
    const startTime = Object.hasOwn(body, "startTime") ? (body.startTime ? str(body.startTime, 5) : null) : existing.start_time; if (startTime && !isTime(startTime)) throw fail(400, "The start time must be HH:MM.");
    const endTime = Object.hasOwn(body, "endTime") ? (body.endTime ? str(body.endTime, 5) : null) : existing.end_time; if (endTime && !isTime(endTime)) throw fail(400, "The end time must be HH:MM.");
    const status = Object.hasOwn(body, "status") ? str(body.status, 12).toUpperCase() : existing.status; if (!["ACTIVE", "CANCELLED"].includes(status)) throw fail(400, "Status must be active or cancelled.");
    const visible = Object.hasOwn(body, "visibleToMembers") ? (body.visibleToMembers !== false && body.visibleToMembers !== "false") : existing.visible_to_members;
    // The kind can change (a weekly "service" that is really a prayer meeting). Leaving SERVICE removes the
    // check-in services it created from today on, except ones people already checked in to.
    const kind = Object.hasOwn(body, "kind") ? str(body.kind, 20).toUpperCase() : existing.kind;
    if (!CALENDAR_KINDS.includes(kind)) throw fail(400, "Choose a kind for the activity.");
    const createsService = kind === "SERVICE"
      ? (Object.hasOwn(body, "createsService") ? (body.createsService !== false && body.createsService !== "false") : existing.creates_service !== false)
      : false;
    const wasService = existing.kind === "SERVICE" && existing.creates_service;
    const isOnline = Object.hasOwn(body, "isOnline") ? asBool(body.isOnline) : existing.is_online === true;
    const onlineUrl = Object.hasOwn(body, "onlineUrl") ? onlineLink(body.onlineUrl) : (existing.online_url || null);
    const illo = Object.hasOwn(body, "illo") ? cleanIllo(body.illo) : cleanIllo(existing.illo);
    const row = await db.one(
      `update church_calendar_activities set title=$3, venue=$4, notes=$5, start_time=$6, end_time=$7, status=$8, visible_to_members=$9, updated_by=$10, kind=$11, creates_service=$12, is_online=$13, online_url=$14, illo=$15, updated_at=now() where id=$1 and church_id=$2 returning *`,
      [existing.id, church(req), title, venue, notes, startTime, endTime, status, visible, req.user.id, kind, createsService, isOnline, onlineUrl, illo]
    );
    await savePhoto(db, church(req), existing.id, body);
    row.photo_at = (await db.oneOrNone("select updated_at from church_calendar_activity_photos where activity_id = $1", [existing.id]))?.updated_at || null;
    const today = todayIso();
    let servicesRemoved = 0;
    if (wasService && !createsService) {
      const removed = await db.result(
        `delete from church_services s where s.calendar_activity_id=$1 and s.church_id=$2 and s.service_date >= $3::date and not exists (select 1 from church_checkins c where c.service_id=s.id)`,
        [existing.id, church(req), today]
      );
      servicesRemoved = removed.rowCount || 0;
      await db.none(`update church_services set published=false, updated_at=now() where calendar_activity_id=$1 and church_id=$2 and service_date >= $3::date`, [existing.id, church(req), today]);
    }
    if (status === "CANCELLED") {
      await db.none(`delete from church_services s where s.calendar_activity_id=$1 and s.church_id=$2 and s.service_date >= $3::date and not exists (select 1 from church_checkins c where c.service_id=s.id)`, [existing.id, church(req), today]);
      await db.none(`update church_services set published=false, updated_at=now() where calendar_activity_id=$1 and church_id=$2 and service_date >= $3::date`, [existing.id, church(req), today]);
    } else {
      await db.none(
        `update church_services s set service_name=$3, location=$4,
           starts_at = case when $5::text is null then s.starts_at else ((s.service_date::text || ' ' || $5::text)::timestamp at time zone $6) end,
           ends_at = case when $7::text is null then s.ends_at else ((s.service_date::text || ' ' || $7::text)::timestamp at time zone $6) end,
           is_online = $9, online_url = $10, illo = $11,
           published = true, updated_at=now()
         where s.calendar_activity_id=$1 and s.church_id=$2 and s.service_date >= $8::date and not exists (select 1 from church_checkins c where c.service_id=s.id)`,
        [existing.id, church(req), title, venue, startTime, DEFAULT_TIMEZONE, endTime, today, isOnline, onlineUrl, illo]
      );
      if (row.kind === "SERVICE" && row.creates_service && !(wasService && !createsService)) await materializeCalendarServices(db, church(req), { from: today, to: capHorizon(row.recurrence_until || row.starts_on), activityId: row.id, actorId: req.user.id });
    }
    res.json({ ok: true, activity: rowToActivity(row), servicesRemoved });
  });

  admin("delete", "/admin/church-life/calendar/activities/:id", "services.write", async (req, res) => {
    if (!uuidLike(req.params.id)) throw fail(400, "A valid activity reference is required.");
    const existing = await db.oneOrNone(`select id from church_calendar_activities where id=$1 and church_id=$2 and status <> 'DELETED'`, [req.params.id, church(req)]);
    if (!existing) throw fail(404, "Activity not found.");
    const today = todayIso();
    await db.none(`delete from church_services s where s.calendar_activity_id=$1 and s.church_id=$2 and s.service_date >= $3::date and not exists (select 1 from church_checkins c where c.service_id=s.id)`, [existing.id, church(req), today]);
    await db.none(`update church_calendar_activities set status='DELETED', updated_by=$3, updated_at=now() where id=$1 and church_id=$2`, [existing.id, church(req), req.user.id]);
    res.json({ ok: true, deleted: existing.id });
  });

  // Members: what is on at church this year (published activities, services and events).
  member("get", "/church-life/calendar", async (req, res) => {
    const year = Math.min(2100, Math.max(2020, Number(req.query.year) || Number(todayIso().slice(0, 4))));
    const data = await loadYear(church(req), year, { forMembers: true });
    const items = data.items.filter((i) => i.type !== "service" || i.published !== false);
    // what this member has already answered, so the calendar can show it without a second request
    const serviceIds = items.map((i) => i.serviceId).filter(Boolean);
    const mine = new Map();
    if (serviceIds.length) {
      const rows = await db.manyOrNone(
        `select service_id as "serviceId", response, guests from church_service_rsvps where member_pk=$1 and service_id = any($2::uuid[])`,
        [req.user.id, serviceIds]
      );
      rows.forEach((row) => mine.set(String(row.serviceId), { response: row.response, guests: Number(row.guests || 0) }));
    }
    res.json({
      ok: true,
      year: data.year,
      items: items.map((i) => ({
        type: i.type, kind: i.kind, title: i.title, date: i.date, endsOn: i.endsOn || null, time: i.time || null,
        venue: i.venue || null, isOnline: i.isOnline === true, onlineUrl: i.onlineUrl || null,
        illo: i.illo || null, imageUrl: i.imageUrl || null, allServicesImageUrl: i.allServicesImageUrl || null,
        serviceId: i.serviceId || null, eventId: i.eventId || null,
        myResponse: i.serviceId && mine.has(String(i.serviceId)) ? mine.get(String(i.serviceId)).response : null,
        myGuests: i.serviceId && mine.has(String(i.serviceId)) ? mine.get(String(i.serviceId)).guests : 0,
      })),
    });
  });

  // "I'm coming" / "I can't make it" for one service. One answer per member; answering again replaces it.
  // The apology flow is left alone: it carries a reason and a pastoral follow-up, this is just a headcount.
  member("post", "/church-life/services/:serviceId/rsvp", async (req, res) => {
    const serviceId = str(req.params.serviceId, 40);
    if (!uuidLike(serviceId)) throw fail(400, "A valid service reference is required.");
    const response = str(req.body?.response, 20).toUpperCase() || "COMING";
    if (!["COMING", "NOT_COMING"].includes(response)) throw fail(400, "Answer either coming or not coming.");
    const guests = Math.max(0, Math.min(50, Number(req.body?.guests) || 0));
    const note = str(req.body?.note, 400) || null;
    const source = ["APP", "REMINDER", "PORTAL"].includes(str(req.body?.source, 12).toUpperCase()) ? str(req.body.source, 12).toUpperCase() : "APP";

    const service = await db.oneOrNone(
      `select id, service_name as "serviceName", starts_at as "startsAt" from church_services where id=$1 and church_id=$2 and published = true`,
      [serviceId, church(req)]
    );
    if (!service) throw fail(404, "That service is not on the calendar.");
    // An old reminder or a stale link must not be able to answer for something that has already happened.
    if (service.startsAt && new Date(service.startsAt).getTime() < Date.now()) {
      throw fail(409, "That service has already started, so it can no longer be answered.");
    }

    const row = await db.one(
      `insert into church_service_rsvps (church_id, organization_id, service_id, member_pk, response, guests, note, source)
       values ($1,$2,$3,$4,$5,$6,$7,$8)
       on conflict (service_id, member_pk) do update
         set response=excluded.response, guests=excluded.guests, note=excluded.note, source=excluded.source, updated_at=now()
       returning response, guests`,
      [church(req), req.user.organization_id || req.user.organizationId || church(req), serviceId, req.user.id, response, response === "COMING" ? guests : 0, note, source]
    );
    res.json({
      ok: true,
      serviceId,
      response: row.response,
      guests: Number(row.guests || 0),
      message: row.response === "COMING"
        ? (Number(row.guests || 0) > 0 ? `See you there, with ${row.guests} more.` : "See you there.")
        : "Thanks for letting us know.",
    });
  });

  return r;
}
