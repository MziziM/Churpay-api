// Deceased and left church (founder 2026-12-03: "i want to add deceased and left church button on members and tab").
// The church marks a member as Deceased or Left church. They leave the members list for "Deceased & left", and
// "Return to members" undoes it. Churpay then does the work itself and reports what it did:
// - both: their recurring gifts to this church are cancelled, this church's automatic messages to them stop, they come
//   off future serving rosters and volunteer teams, and their open follow-ups close with a result note;
// - deceased only: they are signed out of the app everywhere and cannot sign in (403 ACCOUNT_CLOSED).
// Giving history, statements and 18A certificates are never touched, the household stays as it is, and money that
// still comes in from them records as before. Returning them lifts the mark (and the sign-in block); cancelled
// recurring gifts stay cancelled, the member sets them up again.
// The rules shared with the senders and the sign-in live in member-departures-rules.js.
import express from "express";
import { branchFilterIds, branchScopeForRequest } from "./church-branches.js";
import {
  departureStopsMessage,
  followupClosedNote,
  frequencyWord,
  randAmount,
  readDepartureInput,
  todayInSouthAfrica,
} from "./member-departures-rules.js";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const OPEN_GIFT_SQL = "rg.status not in ('CANCELLED', 'COMPLETED')";
const OPEN_TERM_SQL = "v.status in ('ACTIVE', 'REVIEW_DUE')";
const OPEN_FOLLOWUP_SQL = "f.status in ('OPEN', 'IN_PROGRESS')";
const FUTURE_SLOT_SQL = "ms.schedule_date >= $3::date and a.status in ('ASSIGNED', 'CONFIRMED')";

function fail(status, code, message) {
  return Object.assign(new Error(message), { status, code });
}

const personName = (row) => String(row?.full_name || row?.fullName || "").trim() || "Member";

/**
 * Cancels one recurring gift the way a member or the church cancels it today (POST /recurring-givings/:id/cancel):
 * the status goes to CANCELLED and the charge job (recurring-giving-jobs.js) never charges it again. Paystack gifts
 * are charged by Churpay from the saved card, so there is no subscription at Paystack to switch off; PayFast is
 * retired. Kept as its own step, run after the mark is saved, so a provider call added here later can never hold the
 * database open or undo the mark.
 */
export async function cancelRecurringGiftForDeparture(db, { id, churchId }) {
  const row = await db.oneOrNone(
    `update recurring_givings set status = 'CANCELLED', cancelled_at = now(), updated_at = now()
      where id = $1 and church_id = $2 and status not in ('CANCELLED', 'COMPLETED')
      returning id`,
    [id, churchId]
  );
  if (row) return true;
  // already cancelled (by the member at the same moment): that is the outcome wanted
  const now = await db.oneOrNone("select status from recurring_givings where id = $1 and church_id = $2", [id, churchId]);
  return ["CANCELLED", "COMPLETED"].includes(String(now?.status || ""));
}

async function findPerson(conn, churchId, memberPk, { lock = false } = {}) {
  if (!UUID_RE.test(String(memberPk || ""))) return null;
  return conn.oneOrNone(
    `select m.id, m.full_name, m.role, m.church_id
       from members m
      where m.id = $2 and m.church_id = $1 and m.deleted_at is null
        and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')
      ${lock ? "for update" : ""}`,
    [churchId, memberPk]
  );
}

/** The connect groups they are in or lead, by name, with whether they lead it. */
async function openGroups(conn, churchId, memberPk) {
  return conn.manyOrNone(
    `select g.name, bool_or(g.leader_member_pk = $2) as leads
       from church_groups g
      where g.church_id = $1
        and (g.leader_member_pk = $2
             or exists (select 1 from church_group_members gm where gm.group_id = g.id and gm.church_id = $1 and gm.member_pk = $2 and gm.active))
      group by g.id, g.name
      order by g.name, g.id`,
    [churchId, memberPk]
  );
}

async function openGifts(conn, churchId, memberPk) {
  const rows = await conn.manyOrNone(
    `select rg.id, rg.donation_amount as amount, rg.frequency, f.name as "fundName"
       from recurring_givings rg
       left join funds f on f.id = rg.fund_id
      where rg.church_id = $1 and rg.member_id = $2 and ${OPEN_GIFT_SQL}
      order by rg.created_at, rg.id`,
    [churchId, memberPk]
  );
  return rows.map((r) => ({ id: r.id, amount: randAmount(r.amount), frequency: frequencyWord(r.frequency), fundName: r.fundName || null }));
}

/** What marking this person would do, for the office to read before it confirms. */
export async function departurePreview(db, { churchId, memberPk, today = todayInSouthAfrica() }) {
  const person = await findPerson(db, churchId, memberPk);
  if (!person) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
  const [recurring, counts, teams, app, groups] = await Promise.all([
    openGifts(db, churchId, memberPk),
    db.one(
      `select
         (select count(*)::int from church_followups f where f.church_id = $1 and f.member_pk = $2 and ${OPEN_FOLLOWUP_SQL}) as followups,
         (select count(*)::int from ministry_schedule_assignments a join ministry_schedules ms on ms.id = a.schedule_id
           where a.church_id = $1 and a.member_pk = $2 and ${FUTURE_SLOT_SQL}) as slots`,
      [churchId, memberPk, today]
    ),
    db.manyOrNone(
      `select distinct cm.name from volunteer_role_terms v join church_ministries cm on cm.id = v.ministry_id
        where v.church_id = $1 and v.member_pk = $2 and ${OPEN_TERM_SQL} order by cm.name`,
      [churchId, memberPk]
    ),
    db.one(
      `select (m.terms_accepted_at is not null or coalesce(m.apple_user_id, '') <> '' or m.last_active_at is not null) as "appUser"
         from members m where m.id = $1`,
      [memberPk]
    ),
    openGroups(db, churchId, memberPk),
  ]);
  return {
    member: { memberPk: person.id, name: personName(person) },
    recurring,
    openFollowups: Number(counts.followups || 0),
    futureRosterSlots: Number(counts.slots || 0),
    volunteerTeams: teams.map((t) => t.name),
    connectGroups: groups.map((g) => g.name),
    groupsTheyLead: groups.filter((g) => g.leads).map((g) => g.name),
    appUser: app.appUser === true,
  };
}

/**
 * Marks the person and does everything the mark means, in one transaction. Recurring gifts are cancelled after it
 * commits, one by one: a gift that cannot be cancelled is reported with ok:false and kept on the mark's record, and
 * the save stands.
 */
export async function markDeparture(db, { churchId, memberPk, actorId, input, isStaffRole = () => false, cancelGift, today = todayInSouthAfrica() }) {
  const person = await findPerson(db, churchId, memberPk);
  if (!person) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
  if (actorId && String(actorId) === String(memberPk)) throw fail(422, "CANNOT_MARK_SELF", "You cannot mark your own account.");
  if (isStaffRole(person.role)) {
    throw fail(422, "HAS_STAFF_ROLE", "This person has a church role. Change their role to member first, then mark them.");
  }
  const { kind, date, note } = input;
  const deceased = kind === "DECEASED";
  const resultNote = followupClosedNote(kind);

  const saved = await db.tx(async (t) => {
    const locked = await findPerson(t, churchId, memberPk, { lock: true });
    if (!locked) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
    const already = await t.oneOrNone("select id from member_departures where church_id = $1 and member_pk = $2 and returned_at is null", [churchId, memberPk]);
    if (already) throw fail(422, "ALREADY_MARKED", "This person is already marked as deceased or left.");
    let row;
    try {
      row = await t.one(
        `insert into member_departures (church_id, member_pk, kind, departed_on, note, recorded_by)
         values ($1, $2, $3, $4::date, $5, $6)
         returning id, departed_on as "date", recorded_at as "recordedAt"`,
        [churchId, memberPk, kind, date, note, actorId || null]
      );
    } catch (err) {
      if (err?.code === "23505") throw fail(422, "ALREADY_MARKED", "This person is already marked as deceased or left.");
      throw err;
    }

    // open follow-ups about them close with the reason; their tasks are cancelled; any they were given go back unassigned
    const closed = await t.manyOrNone(
      `update church_followups f
          set status = 'CLOSED', completed_at = coalesce(f.completed_at, now()), closed_by = $3::uuid, updated_by = $3::uuid, updated_at = now(),
              notes = $4 || case when coalesce(f.notes, '') <> '' then E'\\n' || f.notes else '' end
        where f.church_id = $1 and f.member_pk = $2 and ${OPEN_FOLLOWUP_SQL}
        returning f.id`,
      [churchId, memberPk, actorId || null, resultNote]
    );
    if (closed.length) {
      await t.none(
        `update church_followup_tasks set status = 'CANCELLED', updated_by = $3::uuid, updated_at = now()
          where church_id = $1 and followup_id = any($2::uuid[]) and status in ('TODO', 'IN_PROGRESS')`,
        [churchId, closed.map((r) => r.id), actorId || null]
      );
    }
    await t.none(
      `update church_followups set assigned_member_id = null, updated_by = $3::uuid, updated_at = now()
        where church_id = $1 and assigned_member_id = $2 and status in ('OPEN', 'IN_PROGRESS')`,
      [churchId, memberPk, actorId || null]
    );
    await t.none(
      `update church_followup_tasks set assigned_member_id = null, updated_by = $3::uuid, updated_at = now()
        where church_id = $1 and assigned_member_id = $2 and status in ('TODO', 'IN_PROGRESS')`,
      [churchId, memberPk, actorId || null]
    );

    // future serving rosters: their places go (as "remove from the service" does); served and past places stay
    const slots = await t.manyOrNone(
      `delete from ministry_schedule_assignments a using ministry_schedules ms
        where ms.id = a.schedule_id and a.church_id = $1 and a.member_pk = $2 and ${FUTURE_SLOT_SQL}
        returning a.id`,
      [churchId, memberPk, today]
    );

    // volunteer teams: ended as "remove from team" does (routes.readiness.js), and the team's tag leaves their profile
    const terms = await t.manyOrNone(
      `update volunteer_role_terms v
          set status = 'ENDED', end_reason = 'ENDED',
              end_date = greatest(v.start_date, least(coalesce(v.end_date, current_date), current_date)),
              updated_by = $3::uuid, updated_at = now()
         from church_ministries cm
        where cm.id = v.ministry_id and v.church_id = $1 and v.member_pk = $2 and ${OPEN_TERM_SQL}
        returning v.id, cm.name`,
      [churchId, memberPk, actorId || null]
    );
    const teamsLeft = [...new Set(terms.map((r) => r.name))].sort((a, b) => a.localeCompare(b));
    for (const name of teamsLeft) {
      await t.none(
        `update church_member_profiles set ministry_tags = coalesce((select jsonb_agg(x.v) from jsonb_array_elements_text(coalesce(ministry_tags, '[]'::jsonb)) x(v) where lower(trim(x.v)) <> lower($3)), '[]'::jsonb), updated_at = now()
          where church_id = $1 and member_pk = $2`,
        [churchId, memberPk, name]
      );
    }
    for (const term of terms) {
      await t.none(
        "insert into church_workflow_audit (church_id, actor_id, action, entity_id, details) values ($1, $2, 'SERVING_TERM_ENDED', $3, $4::jsonb)",
        [churchId, actorId || null, term.id, JSON.stringify({ reason: kind })]
      );
    }

    // connect groups (founder 2026-12-03, "end connect group too"): they leave every group the way "leave group"
    // does (routes.group-workspace.js: active false, join requests cancelled). A group they led is left without a
    // leader, so it never shows a deceased or departed person in charge; the report names it so the church appoints one.
    const groupsBefore = await openGroups(t, churchId, memberPk);
    await t.none(
      "update church_group_members set active = false, updated_by = $3::uuid, updated_at = now() where church_id = $1 and member_pk = $2 and active",
      [churchId, memberPk, actorId || null]
    );
    await t.none(
      "update church_group_join_requests set status = 'CANCELLED', updated_at = now() where church_id = $1 and member_pk = $2 and status = 'PENDING'",
      [churchId, memberPk]
    );
    await t.none(
      "update church_groups set leader_member_pk = null, updated_by = $3::uuid, updated_at = now() where church_id = $1 and leader_member_pk = $2",
      [churchId, memberPk, actorId || null]
    );
    const groupsLeft = groupsBefore.map((g) => g.name);
    const groupsWithoutLeader = groupsBefore.filter((g) => g.leads).map((g) => g.name);

    // messages already waiting for them from this church do not go. They are taken out of the queue, not marked
    // FAILED: a failure would raise "delivery failures" on the church's message health page for a stop that was meant.
    // Someone who left keeps what they caused themselves (a receipt, a ticket, their child's check-in).
    const waiting = await t.any(
      `select id, payload_json->>'type' as type, template_key as "templateKey" from notification_outbox
        where church_id = $1 and member_id = $2 and status in ('PENDING', 'RETRY')`,
      [churchId, memberPk]
    );
    const stopIds = waiting.filter((row) => departureStopsMessage({ kind }, row)).map((row) => row.id);
    if (stopIds.length) {
      await t.none("delete from notification_outbox where id = any($1::uuid[])", [stopIds]);
    }
    await t.none(
      "update visitor_followups set status = 'CANCELLED', reason = $3 where church_id = $1 and member_pk = $2 and status = 'PENDING'",
      [churchId, memberPk, `DEPARTED_${kind}`]
    );
    await t.none(
      "update member_missed_you set status = 'SKIPPED', reason = $3 where church_id = $1 and member_pk = $2 and status = 'PENDING'",
      [churchId, memberPk, `DEPARTED_${kind}`]
    );

    // deceased: signed out everywhere (the existing way: a new session version) and no more pushes to their phones
    let signedOut = false;
    if (deceased) {
      await t.none(
        "update members set sessions_revoked_at = now(), session_version = coalesce(session_version, 0) + 1, updated_at = now() where id = $1",
        [memberPk]
      );
      await t.none("update push_tokens set revoked_at = now() where member_id = $1 and revoked_at is null", [memberPk]);
      signedOut = true;
    }

    const gifts = await openGifts(t, churchId, memberPk);
    await t.none(
      "insert into church_workflow_audit (church_id, actor_id, action, entity_id, details) values ($1, $2, 'MEMBER_DEPARTED', $3, $4::jsonb)",
      [churchId, actorId || null, memberPk, JSON.stringify({ kind, date, departureId: row.id, followupsClosed: closed.length, rosterSlotsRemoved: slots.length, teamsLeft, groupsLeft, groupsWithoutLeader })]
    );
    const recorder = actorId ? await t.oneOrNone("select full_name from members where id = $1", [actorId]) : null;
    return {
      row,
      gifts,
      recordedByName: recorder ? personName(recorder) : null,
      done: { followupsClosed: closed.length, rosterSlotsRemoved: slots.length, teamsLeft, groupsLeft, groupsWithoutLeader, signedOut },
    };
  });

  // after the commit: each recurring gift on its own, never failing the save
  const cancel = cancelGift || ((gift) => cancelRecurringGiftForDeparture(db, { id: gift.id, churchId }));
  const recurringCancelled = [];
  for (const gift of saved.gifts) {
    let ok = false;
    let error = null;
    try {
      ok = (await cancel(gift)) !== false;
    } catch (err) {
      error = String(err?.message || err || "Could not cancel").slice(0, 200);
      console.error("[people/departure] recurring gift cancel failed", gift.id, error);
    }
    recurringCancelled.push({ ...gift, ok, ...(ok ? {} : { error: error || "Could not cancel" }) });
  }
  const done = { recurringCancelled: recurringCancelled.map(({ error, ...g }) => g), ...saved.done, messagesStopped: true };
  // the record of what was done stays with the mark (a gift that could not be cancelled shows here with ok:false)
  await db
    .none("update member_departures set done = $2::jsonb where id = $1", [saved.row.id, JSON.stringify({ ...done, recurringCancelled })])
    .catch((err) => console.error("[people/departure] could not keep the record of what was done", err?.message || err));

  return {
    departure: {
      memberPk: person.id,
      name: personName(person),
      kind,
      date: saved.row.date,
      note,
      recordedAt: saved.row.recordedAt,
      recordedByName: saved.recordedByName,
    },
    done,
  };
}

/** Return to members: the mark is lifted (kept as history). Cancelled recurring gifts stay cancelled. */
export async function returnToMembers(db, { churchId, memberPk, actorId }) {
  const person = await findPerson(db, churchId, memberPk);
  if (!person) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
  await db.tx(async (t) => {
    const open = await t.oneOrNone(
      "select id, kind from member_departures where church_id = $1 and member_pk = $2 and returned_at is null for update",
      [churchId, memberPk]
    );
    if (!open) throw fail(404, "NOT_MARKED", "This person is not marked as deceased or left.");
    await t.none("update member_departures set returned_at = now(), returned_by = $2 where id = $1", [open.id, actorId || null]);
    await t.none(
      "insert into church_workflow_audit (church_id, actor_id, action, entity_id, details) values ($1, $2, 'MEMBER_RETURNED', $3, $4::jsonb)",
      [churchId, actorId || null, memberPk, JSON.stringify({ departureId: open.id, kind: open.kind })]
    );
  });
  return { returned: true, memberPk: person.id, name: personName(person) };
}

/** The "Deceased & left" list: newest date first, then the newest recorded, then the id, so the order never moves. */
export async function listDeparted(db, { churchId, search = "", limit = 50, offset = 0, branchIds = null }) {
  const q = String(search || "").trim().slice(0, 80);
  const words = q.split(/\s+/).filter(Boolean).slice(0, 6);
  const rows = await db.manyOrNone(
    `select d.member_pk as "memberPk", m.full_name as name, m.phone, p.household_name as "householdName",
            d.kind, d.departed_on as "date", d.note, d.recorded_at as "recordedAt", rb.full_name as "recordedByName",
            count(*) over()::int as "__total"
       from member_departures d
       join members m on m.id = d.member_pk and m.church_id = d.church_id and m.deleted_at is null
       left join church_member_profiles p on p.church_id = d.church_id and p.member_pk = d.member_pk
       left join members rb on rb.id = d.recorded_by
      where d.church_id = $1 and d.returned_at is null
        and ($2 = '' or m.full_name ilike '%' || $2 || '%' or coalesce(m.phone, '') ilike '%' || $2 || '%' or coalesce(m.email, '') ilike '%' || $2 || '%'
             or (cardinality($5::text[]) > 1 and (select bool_and(m.full_name ilike '%' || w || '%') from unnest($5::text[]) as w)))
        and ($6::uuid[] is null or coalesce(p.campus_id, churpay_main_campus(m.church_id)) = any($6::uuid[]))
      order by d.departed_on desc, d.recorded_at desc, d.id desc
      limit $3 offset $4`,
    [churchId, q, limit, offset, words, branchIds]
  );
  let total = rows[0]?.__total;
  if (total === undefined) {
    total = offset > 0
      ? (await db.one(
          `select count(*)::int as n from member_departures d
             join members m on m.id = d.member_pk and m.church_id = d.church_id and m.deleted_at is null
             left join church_member_profiles p on p.church_id = d.church_id and p.member_pk = d.member_pk
            where d.church_id = $1 and d.returned_at is null
              and ($2 = '' or m.full_name ilike '%' || $2 || '%' or coalesce(m.phone, '') ilike '%' || $2 || '%' or coalesce(m.email, '') ilike '%' || $2 || '%'
                   or (cardinality($3::text[]) > 1 and (select bool_and(m.full_name ilike '%' || w || '%') from unnest($3::text[]) as w)))
              and ($4::uuid[] is null or coalesce(p.campus_id, churpay_main_campus(m.church_id)) = any($4::uuid[]))`,
          [churchId, q, words, branchIds]
        )).n
      : 0;
  }
  return {
    people: rows.map((r) => ({
      memberPk: r.memberPk,
      name: String(r.name || "").trim() || "Member",
      phone: r.phone || null,
      householdName: r.householdName || null,
      kind: r.kind,
      date: r.date,
      note: r.note || null,
      recordedAt: r.recordedAt,
      recordedByName: r.recordedByName || null,
    })),
    total: Number(total || 0),
  };
}

const intIn = (value, fallback, min, max) => {
  const n = Number.parseInt(String(value ?? ""), 10);
  return Number.isFinite(n) ? Math.min(Math.max(n, min), max) : fallback;
};

export function createMemberDeparturesRouter({ db, guards, isStaffRole = () => false, cancelGift = null }) {
  const router = express.Router();
  const church = (req) => String(req.user?.church_id || req.user?.churchId || "");
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (err) {
      if (err?.status) return res.status(err.status).json({ error: err.message, code: err.code });
      if (err?.code === "42P01" || err?.code === "42703") {
        return res.status(503).json({ error: "Deceased and left church is not available yet. Run migrations and retry." });
      }
      console.error("[people/departure]", err?.message || err, err?.stack);
      return res.status(500).json({ error: "Could not complete this. Nothing was changed. Please retry." });
    }
  };
  const memberPkOf = (req) => {
    const memberPk = String(req.params?.memberPk || "").trim();
    // a bad id names nobody in this church
    if (!UUID_RE.test(memberPk)) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
    return memberPk;
  };

  router.get("/admin/people/departed", ...guards, wrap(async (req, res) => {
    const churchId = church(req);
    const branchIds = branchFilterIds(await branchScopeForRequest(req, churchId), req.query?.campusId);
    const out = await listDeparted(db, {
      churchId,
      search: req.query?.search,
      limit: intIn(req.query?.limit, 50, 1, 300),
      offset: intIn(req.query?.offset, 0, 0, 1000000),
      branchIds,
    });
    res.json(out);
  }));

  router.get("/admin/people/:memberPk/departure-preview", ...guards, wrap(async (req, res) => {
    res.json(await departurePreview(db, { churchId: church(req), memberPk: memberPkOf(req) }));
  }));

  router.post("/admin/people/:memberPk/departure", ...guards, wrap(async (req, res) => {
    const churchId = church(req);
    const memberPk = memberPkOf(req);
    // the person must be this church's before anything about the request is answered
    if (!(await findPerson(db, churchId, memberPk))) throw fail(404, "MEMBER_NOT_FOUND", "Member not found in this church.");
    const input = readDepartureInput(req.body || {});
    if (input.error) return res.status(422).json({ error: input.error.message, code: input.error.code });
    res.json(await markDeparture(db, { churchId, memberPk, actorId: req.user?.id || null, input, isStaffRole, cancelGift }));
  }));

  router.delete("/admin/people/:memberPk/departure", ...guards, wrap(async (req, res) => {
    res.json(await returnToMembers(db, { churchId: church(req), memberPk: memberPkOf(req), actorId: req.user?.id || null }));
  }));

  return router;
}

