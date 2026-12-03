// Reminders for volunteers who have not answered (founder 2026-10-02: "send reminders to volunteer members who
// haven't accepted"). Anyone still only "asked" (ASSIGNED) on a published team for a service gets ONE notification for
// that service — every team they are on in one line — in the app and on WhatsApp when they have agreed to it.
// Automatically at 17:00 church time two days before the service (runServingUnansweredReminders, from the minute job
// under its advisory lock), and from the portal's "Remind" button; nobody is reminded twice within 12 hours.
import { db } from "./db.js";
import { createNotification } from "./notifications.js";
import { dispatchMessage } from "./messaging-router.js";
import { notDepartedSql } from "./member-departures-rules.js";

const TYPE = "SERVING_REMINDER";
const dayWord = (iso) =>
  new Date(`${String(iso).slice(0, 10)}T12:00:00Z`).toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short", timeZone: "UTC" }).replace(/,/g, "");

/** Who on this service has not answered, one row per person (their teams joined), not reminded in the last 12 hours. */
async function unanswered(serviceId, churchId, client = db) {
  return client.manyOrNone(
    `select a.member_pk, m.full_name, s.id as service_id, s.church_id, s.service_name, s.service_date::text as service_date,
            c.name as church_name, string_agg(distinct t.name, ', ' order by t.name) as teams, min(ms.id::text) as schedule_id
       from ministry_schedule_assignments a
       join ministry_schedules ms on ms.id = a.schedule_id and ms.status = 'PUBLISHED'
       join church_ministries t on t.id = ms.ministry_id
       join church_services s on s.id = ms.service_id
       join members m on m.id = a.member_pk and m.deleted_at is null and ${notDepartedSql("m")}
       join churches c on c.id = a.church_id
      where ms.service_id = $1::uuid and a.church_id = $2::uuid and a.status = 'ASSIGNED'
        and not exists (
          select 1 from notifications n
           where n.member_id = a.member_pk and n.type = '${TYPE}'
             and coalesce(n.data_json, n.data)::jsonb ->> 'serviceId' = s.id::text
             and n.created_at > now() - interval '12 hours')
      group by a.member_pk, m.full_name, s.id, s.church_id, s.service_name, s.service_date, c.name`,
    [serviceId, churchId]
  );
}

/** Remind everyone on this service who has not answered. Returns how many people were reminded. */
export async function remindUnansweredServing({ serviceId, churchId }) {
  const rows = await unanswered(serviceId, churchId);
  let reminded = 0;
  for (const r of rows) {
    const when = dayWord(r.service_date);
    try {
      await createNotification({
        churchId: r.church_id,
        memberId: r.member_pk,
        type: TYPE,
        title: `Please answer: you are serving ${when}`,
        body: `${r.teams} · ${r.service_name}. Open Serving to accept or say you can't.`,
        data: { serviceId: r.service_id, scheduleId: r.schedule_id, teamName: r.teams, serviceName: r.service_name, serviceDate: when, kind: "serving_reminder" },
        sendWhatsApp: false,
      });
      await dispatchMessage({
        churchId: r.church_id,
        memberPk: r.member_pk,
        templateKey: "serving_scheduled",
        vars: { churchName: r.church_name, teamName: String(r.teams || "").slice(0, 30), serviceName: r.service_name, serviceDate: when },
        preferredChannels: ["WHATSAPP", "SMS"],
      }).catch(() => {});
      reminded += 1;
    } catch (err) {
      console.error("[serving-reminders] remind failed", r.member_pk, err?.message || err);
    }
  }
  return { reminded, waiting: rows.length };
}

/** 17:00 church time, two days before: every published service with someone still not answered. */
export async function runServingUnansweredReminders({ tz } = {}) {
  const timezone = tz || "Africa/Johannesburg";
  if (["0", "false", "no", "off"].includes(String(process.env.SERVING_REMINDER_ENABLED || "").toLowerCase())) return { ok: true, skipped: true };
  const local = await db.one(`select extract(hour from (now() at time zone $1::text))::int as hour`, [timezone]);
  if (Number(local.hour) < 17) return { ok: true, skipped: true, reason: "not_due" };
  try {
    const services = await db.manyOrNone(
      `select distinct s.id, s.church_id
         from church_services s
         join ministry_schedules ms on ms.service_id = s.id and ms.status = 'PUBLISHED'
         join ministry_schedule_assignments a on a.schedule_id = ms.id and a.status = 'ASSIGNED'
        where s.service_date = (now() at time zone $1::text)::date + 2`,
      [timezone]
    );
    let reminded = 0;
    for (const s of services) reminded += (await remindUnansweredServing({ serviceId: s.id, churchId: s.church_id })).reminded;
    return { ok: true, services: services.length, reminded };
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703") return { ok: true, skipped: true, reason: "tables_missing" };
    throw err;
  }
}
