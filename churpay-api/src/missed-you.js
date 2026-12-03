// "We missed you" (founder 2026-11-24: "on whatsapp add we missed you personal texted when member didnt come to
// church"). A member who usually comes and has now missed two Sundays in a row gets ONE warm WhatsApp message from
// their church. Churpay sends it and reports it to the church (Church Life, Care); nobody has to do anything.
//
// Who gets it, and who never does:
// - The church really uses check-in: both of the last two Sundays had at least MIN_CHECKED_IN people checked in, one
//   week apart. A church that does not check people in would otherwise tell everyone they were missed.
// - The member usually checks in: at least REGULAR_SUNDAYS of the six Sundays before. Someone who comes but never
//   checks in is not told they were missed while sitting in church.
// - They checked in to nothing (in the building or online) since the first missed Sunday, and sent no apology.
// - An adult member, not a visitor (visitors have their own messages), who agreed to WhatsApp and has not said STOP.
// - Once per absence, and never again within REPEAT_DAYS days.
// - Only once WhatsApp has approved the wording. Until then nothing is planned, so nothing piles up.
// It goes on the Tuesday morning after the second missed Sunday, and is dropped if they came back before then.
import { db } from "./db.js";
import { whatsappTemplateApproved } from "./visitor-followups.js";
import { notDepartedFromSql, notDepartedSql } from "./member-departures-rules.js";

const TZ = "Africa/Johannesburg";
export const MISSED_YOU_TEMPLATE = "member_missed_you";
export const MISSED_YOU_RULES = Object.freeze({ MIN_CHECKED_IN: 5, REGULAR_SUNDAYS: 2, LOOK_BACK_SUNDAYS: 6, REPEAT_DAYS: 56, PLAN_WITHIN_DAYS: 3 });

// a Sunday in the building: the main service, not a connect group and not an online-only service
const SUNDAY = (s) => `extract(isodow from ${s}.service_date) = 7 and coalesce(${s}.service_category, 'MAIN') = 'MAIN' and not coalesce(${s}.is_online, false)`;
const NOT_VISITOR =
  "not (case when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'MEMBER' then false when upper(coalesce(to_jsonb(p)->>'profile_type', '')) = 'VISITOR' then true else exists (select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value) where lower(tag.value) = any('{visitor,visitors}'::text[])) end)";

/** Plans the message for everyone who has just missed their second Sunday. Returns how many were planned. */
export async function planMissedYou({ contentSidFor, approved = whatsappTemplateApproved, now = new Date() } = {}) {
  const sid = contentSidFor ? contentSidFor(MISSED_YOU_TEMPLATE) : null;
  if (!sid || !(await approved(sid))) return 0;
  const R = MISSED_YOU_RULES;
  const rows = await db.any(
    `with today as (select ($1::timestamptz at time zone '${TZ}')::date as d),
     sundays as (
       select s.church_id, s.service_date as d
         from church_services s join church_checkins c on c.service_id = s.id, today
        where ${SUNDAY("s")} and s.service_date between today.d - 70 and today.d
        group by 1, 2 having count(distinct c.member_pk) >= ${R.MIN_CHECKED_IN}
     ),
     last as (select church_id, max(d) as l1 from sundays group by 1),
     ok as (
       select l.church_id, l.l1, l.l1 - 7 as l2 from last l, today
        where l.l1 >= today.d - ${R.PLAN_WITHIN_DAYS}
          and exists (select 1 from sundays s where s.church_id = l.church_id and s.d = l.l1 - 7)
     ),
     regular as (
       select o.church_id, c.member_pk, o.l1, o.l2
         from ok o
         join church_services s on s.church_id = o.church_id and ${SUNDAY("s")} and s.service_date between o.l2 - ${R.LOOK_BACK_SUNDAYS * 7} and o.l2 - 7
         join church_checkins c on c.service_id = s.id
        group by 1, 2, 3, 4 having count(distinct s.service_date) >= ${R.REGULAR_SUNDAYS}
     )
     insert into member_missed_you (church_id, member_pk, missed_since, due_at)
     select r.church_id, r.member_pk, r.l2, ((r.l1 + 2)::timestamp + interval '10 hours') at time zone '${TZ}'
       from regular r
       join members m on m.id = r.member_pk and m.church_id = r.church_id and m.deleted_at is null and ${notDepartedSql("m")}
       join member_message_consent mmc on mmc.member_id = m.id and mmc.church_id = m.church_id and mmc.whatsapp_opt_in and mmc.opted_out_at is null
       left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
       cross join today
      where coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
        and ${NOT_VISITOR}
        and (m.date_of_birth is null or m.date_of_birth <= today.d - interval '18 years')
        and not exists (select 1 from church_checkins c join church_services s on s.id = c.service_id
                         where c.church_id = r.church_id and c.member_pk = r.member_pk and s.service_date >= r.l2)
        and not exists (select 1 from church_service_stream_checkins sc
                         where sc.church_id = r.church_id and sc.member_pk = r.member_pk and sc.submitted_at >= r.l2::timestamp at time zone '${TZ}')
        and not exists (select 1 from church_apologies a left join church_services s on s.id = a.service_id
                         where a.church_id = r.church_id and a.member_pk = r.member_pk and (s.service_date >= r.l2 or a.until_date >= r.l2))
        and not exists (select 1 from member_missed_you x where x.member_pk = r.member_pk and x.created_at > $1::timestamptz - interval '${R.REPEAT_DAYS} days')
     on conflict (member_pk, missed_since) do nothing
     returning id`, [now]).catch((err) => { if (err?.code !== "42P01" && err?.code !== "42703") throw err; return []; });
  return rows.length;
}

/** The job: plan, then send what is due to people who still agree and have not come back. Never twice. */
export async function runMissedYou({ dispatchMessage, contentSidFor, approved = whatsappTemplateApproved, now = new Date(), limit = 50 } = {}) {
  const planned = await planMissedYou({ contentSidFor, approved, now }).catch((err) => { console.error("[missed-you] plan", err?.message || err); return 0; });
  const due = await db.any(
    `select f.id, f.due_at as "dueAt", f.church_id as "churchId", f.member_pk as "memberPk", f.created_at as "plannedAt",
            m.full_name as "fullName", c.name as "churchName",
            coalesce(mmc.whatsapp_opt_in, false) and mmc.opted_out_at is null as "stillAgrees"
       from member_missed_you f join members m on m.id = f.member_pk join churches c on c.id = f.church_id
       left join member_message_consent mmc on mmc.member_id = f.member_pk and mmc.church_id = f.church_id
      where f.status = 'PENDING' and f.due_at <= $1 and m.deleted_at is null and ${notDepartedFromSql("f.member_pk", "f.church_id")}
      order by f.due_at limit $2`, [now, limit]).catch((err) => { if (err?.code !== "42P01") throw err; return []; });
  let sent = 0, skipped = 0;
  const sid = contentSidFor ? contentSidFor(MISSED_YOU_TEMPLATE) : null;
  for (const f of due) {
    if (!sid || !(await approved(sid))) {
      if (now.getTime() - new Date(f.dueAt).getTime() > 2 * 864e5) await db.none(`update member_missed_you set status = 'SKIPPED', reason = 'TEMPLATE_NOT_APPROVED' where id = $1 and status = 'PENDING'`, [f.id]).then(() => { skipped += 1; });
      continue;
    }
    // claimed first, so two workers never send the same one
    const claimed = await db.oneOrNone(`update member_missed_you set status = 'SENT', sent_at = now() where id = $1 and status = 'PENDING' returning id`, [f.id]);
    if (!claimed) continue;
    const undo = (reason) => db.none(`update member_missed_you set status = 'SKIPPED', reason = $2, sent_at = null where id = $1`, [f.id, reason]).then(() => { skipped += 1; });
    if (!f.stillAgrees) { await undo("NO_CONSENT"); continue; }
    // they came (or joined online, or sent an apology) between the plan and the send: nothing to say
    const back = await db.oneOrNone(
      `select 1 as yes where exists (select 1 from church_checkins where church_id = $1 and member_pk = $2 and checked_in_at > $3)
          or exists (select 1 from church_service_stream_checkins where church_id = $1 and member_pk = $2 and submitted_at > $3)
          or exists (select 1 from church_apologies where church_id = $1 and member_pk = $2 and created_at > $3)`, [f.churchId, f.memberPk, f.plannedAt]).catch(() => null);
    if (back) { await undo("CAME_BACK"); continue; }
    const firstName = String(f.fullName || "Friend").trim().split(/\s+/)[0].slice(0, 20) || "Friend";
    const churchName = String(f.churchName || "your church").trim().slice(0, 40);
    try {
      const r = await dispatchMessage({ churchId: f.churchId, memberPk: f.memberPk, templateKey: MISSED_YOU_TEMPLATE, vars: { firstName, churchName }, preferredChannels: ["WHATSAPP"] });
      if (r && r.ok === false) { await undo(String(r.reason || r.error || "NOT_SENT").slice(0, 80)); continue; }
      sent += 1;
    } catch (err) {
      await undo(String(err?.message || "SEND_FAILED").slice(0, 80));
    }
  }
  return { ok: true, planned, due: due.length, sent, skipped };
}
