import express from "express";
import crypto from "node:crypto";
const fail = (status, message) => Object.assign(new Error(message), { status });
const uuid = (v) => typeof v === "string" && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(v);
const page = (req) => {
  const offset = Number(req.query.offset || 0);
  if (!Number.isSafeInteger(offset) || offset < 0) throw fail(400, "Invalid page.");
  return offset;
};

export function createEventHouseholdsRouter({
  db,
  requireAuth,
  requireAdmin,
  growth,
  findEvent,
  countActive,
  assignSeat,
  buildTicket,
}) {
  const r = express.Router();
  const route = (method, path, staff, fn) =>
    r[method](path, staff ? requireAdmin : requireAuth, growth, async (req, res) => {
      try {
        await fn(req, res);
      } catch (e) {
        const status = e.status || e.statusCode || 500;
        if (status === 500) console.error("[event-households]", e.message);
        res.status(status).json({
          error: status === 500 ? "Could not save the household event action. Refresh and retry." : e.message,
        });
      }
    });
  const audit = (t, req, action, id, details) =>
    t.none(
      "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,$3,$4,$5::jsonb)",
      [req.user.church_id, req.user.id, action, id, JSON.stringify(details)]
    );
  async function event(t, req, lock = false) {
    if (!uuid(req.params.eventId)) throw fail(400, "Invalid event.");
    const row = await t.oneOrNone(
      "select * from church_events where church_id=$1 and id=$2" + (lock ? " for update" : ""),
      [req.user.church_id, req.params.eventId]
    );
    if (!row) throw fail(404, "Event not found.");
    return row;
  }
  function open(e) {
    if (!e.household_registration_enabled) throw fail(409, "Household registration is not enabled for this event.");
    if (e.status !== "PUBLISHED" || new Date(e.ends_at || e.starts_at).getTime() <= Date.now())
      throw fail(409, "This event is not open for registration.");
    if (e.is_ticketed && Number(e.price) > 0)
      throw fail(409, "Paid household checkout is not available for this event.");
  }
  const options = (e) => ({
    enabled: e.household_registration_enabled,
    open: e.status === "PUBLISHED" && new Date(e.ends_at || e.starts_at).getTime() > Date.now(),
    eventStatus: e.status,
    waitlistEnabled: e.household_waitlist_enabled,
    consentText: e.registration_consent,
    version: e.registration_version,
  });
  async function eligible(t, churchId, ownerId) {
    return t.manyOrNone(
      `select distinct m.id,m.full_name,m.member_id from members m where m.church_id=$1 and m.deleted_at is null and
      (m.id=$2 or exists(select 1 from church_household_children h where h.church_id=$1 and h.parent_member_pk=$2 and h.child_member_pk=m.id and h.active)) order by m.full_name,m.id`,
      [churchId, ownerId]
    );
  }
  async function booking(t, req, { staff = false } = {}) {
    if (!uuid(req.params.bookingId)) throw fail(400, "Invalid booking.");
    const b = await t.oneOrNone(
      "select * from church_event_household_bookings where id=$1 and church_id=$2 and event_id=$3" +
        (staff ? "" : " and owner_id=$4"),
      staff
        ? [req.params.bookingId, req.user.church_id, req.params.eventId]
        : [req.params.bookingId, req.user.church_id, req.params.eventId, req.user.id]
    );
    if (!b) throw fail(404, "Household booking not found.");
    return b;
  }
  function version(req, b) {
    if (!Number.isInteger(req.body.version) || req.body.version !== b.version)
      throw fail(409, "This booking changed. Refresh and review it again.");
  }
  function consent(req, e) {
    if (req.body.optionsVersion !== e.registration_version || req.body.consentAccepted !== true)
      throw fail(409, "Review the current event information and confirm your selection.");
  }
  async function capacity(t, e) {
    const counts = await countActive(e.church_id, e.id, { tx: t });
    let limit = Number(e.capacity) > 0 ? Number(e.capacity) : Infinity;
    if (e.seating_mode === "ASSIGNED" && e.seating_auto_assign !== false)
      limit = Math.min(limit, Number(e.seating_rows) * Number(e.seating_seats_per_row));
    return Math.max(0, limit - counts.totalCount);
  }
  async function notify(t, b, title, body) {
    await t.none(
      `insert into notifications(church_id,member_id,type,title,body,data,data_json)values($1,$2,'EVENT_HOUSEHOLD_BOOKING',$3,$4,$5::jsonb,$5::jsonb)`,
      [b.church_id, b.owner_id, title, body, JSON.stringify({ eventId: b.event_id, bookingId: b.id })]
    );
  }
  async function confirm(t, req, e, b) {
    open(e);
    if (b.consent_version !== e.registration_version)
      throw fail(409, "The first waiting household must review the updated event information before confirmation.");
    const attendees = await t.manyOrNone(
      "select member_pk from church_event_household_attendees where booking_id=$1 order by member_pk",
      [b.id]
    );
    const allowed = new Set((await eligible(t, b.church_id, b.owner_id)).map((x) => x.id));
    if (attendees.some((a) => !allowed.has(a.member_pk)))
      throw fail(409, "A household link changed. The booking owner must cancel and review their attendees.");
    if ((await capacity(t, e)) < attendees.length)
      throw fail(409, "There are not enough places for the whole household.");
    const eventRow = await findEvent(e.church_id, e.id, { tx: t });
    await t.none(
      "update church_event_household_bookings set status='CONFIRMED',version=version+1,updated_at=now() where id=$1",
      [b.id]
    );
    for (const a of attendees) {
      const existing = await t.oneOrNone(
        "select id,status from church_event_registrations where event_id=$1 and member_pk=$2 for update",
        [e.id, a.member_pk]
      );
      if (existing && existing.status !== "CANCELLED")
        throw fail(409, "An attendee already has an active registration. Review this household booking.");
      const saved = await t.one(
        `insert into church_event_registrations(church_id,event_id,member_pk,member_id,status,created_by,updated_by)
        select $1,$2,m.id,m.member_id,'REGISTERED',$4,$4 from members m where m.id=$3 and m.church_id=$1
        on conflict(event_id,member_pk)do update set status='REGISTERED',checked_in_at=null,canceled_at=null,updated_by=excluded.updated_by,updated_at=now() returning id`,
        [e.church_id, e.id, a.member_pk, req.user.id]
      );
      await t.none(
        "update church_event_household_attendees set registration_id=$3 where booking_id=$1 and member_pk=$2",
        [b.id, a.member_pk, saved.id]
      );
      await assignSeat(t, { churchId: e.church_id, eventRow, registrationKind: "MEMBER", registrationId: saved.id });
    }
    await audit(t, req, "EVENT_HOUSEHOLD_CONFIRMED", b.id, { eventId: e.id, attendeeCount: attendees.length });
    await notify(t, b, "Household event places confirmed", e.title + ". Open Events to view each attendee’s ticket.");
  }
  async function serialize(t, b, { tickets = false } = {}) {
    const rows = await t.manyOrNone(
      `select a.member_pk,m.full_name,r.id,r.status,r.checked_in_at,r.seat_section,r.seat_row,r.seat_number,r.seat_label
      from church_event_household_attendees a join members m on m.id=a.member_pk left join church_event_registrations r on r.id=a.registration_id where a.booking_id=$1 order by m.full_name,m.id`,
      [b.id]
    );
    const eventRow = tickets ? await findEvent(b.church_id, b.event_id, { tx: t }) : null;
    const allowed = tickets ? new Set((await eligible(t, b.church_id, b.owner_id)).map((x) => x.id)) : new Set();
    return {
      id: b.id,
      eventId: b.event_id,
      status: b.status,
      version: b.version,
      consentVersion: b.consent_version,
      createdAt: b.created_at,
      attendees: rows.map((a) => ({
        memberPk: a.member_pk,
        name: a.full_name,
        status: b.status === "CONFIRMED" ? a.status : b.status,
        seatLabel: a.seat_label,
        ticket:
          tickets &&
          eventRow.status === "PUBLISHED" &&
          b.status === "CONFIRMED" &&
          ["REGISTERED", "CHECKED_IN"].includes(a.status) &&
          allowed.has(a.member_pk)
            ? buildTicket({
                eventRow,
                registrationRow: {
                  id: a.id,
                  churchId: b.church_id,
                  eventId: b.event_id,
                  memberPk: a.member_pk,
                  memberName: a.full_name,
                  status: a.status,
                  checkedInAt: a.checked_in_at,
                  seatSection: a.seat_section,
                  seatRow: a.seat_row,
                  seatNumber: a.seat_number,
                  seatLabel: a.seat_label,
                },
              })
            : null,
      })),
    };
  }
  route("get", "/church-life/event-household-bookings", false, async (req, res) => {
    const offset = page(req);
    const events = await db.manyOrNone(
      `select e.id,e.title,e.status,count(*)::int booking_count from church_event_household_bookings b join church_events e on e.id=b.event_id
      where b.church_id=$1 and b.owner_id=$2 and b.status<>'CANCELLED' group by e.id order by e.starts_at desc,e.id limit 50 offset $3`,
      [req.user.church_id, req.user.id, offset]
    );
    const count = await db.one(
      "select count(distinct event_id)::int total from church_event_household_bookings where church_id=$1 and owner_id=$2 and status<>'CANCELLED'",
      [req.user.church_id, req.user.id]
    );
    res.json({ events, total: count.total, offset });
  });
  route("get", "/church-life/events/:eventId/household", false, async (req, res) => {
    const e = await event(db, req);
    const rows = await db.manyOrNone(
      "select * from church_event_household_bookings where church_id=$1 and event_id=$2 and owner_id=$3 and status<>'CANCELLED' order by created_at,id",
      [e.church_id, e.id, req.user.id]
    );
    if (e.status !== "PUBLISHED" && !rows.length) throw fail(404, "Event not found.");
    res.json({
      options: options(e),
      eligible: e.household_registration_enabled ? await eligible(db, e.church_id, req.user.id) : [],
      bookings: await Promise.all(rows.map((b) => serialize(db, b, { tickets: true }))),
    });
  });
  route("post", "/church-life/events/:eventId/household", false, async (req, res) => {
    if (!uuid(req.body.clientActionId)) throw fail(400, "A retry reference is required. Refresh and try again.");
    const ids = req.body.memberIds;
    if (
      !Array.isArray(ids) ||
      ids.length < 1 ||
      ids.length > 20 ||
      ids.some((x) => !uuid(x)) ||
      new Set(ids).size !== ids.length
    )
      throw fail(400, "Choose between one and twenty distinct household attendees.");
    const fingerprint = crypto
      .createHash("sha256")
      .update(
        JSON.stringify({
          eventId: req.params.eventId,
          ids: [...ids].sort(),
          optionsVersion: req.body.optionsVersion,
          consentAccepted: req.body.consentAccepted,
          joinWaitlist: req.body.joinWaitlist === true,
        })
      )
      .digest("hex");
    const outcome = await db.tx(async (t) => {
      const e = await event(t, req, true);
      const prior = await t.oneOrNone(
        "select * from church_event_household_bookings where church_id=$1 and owner_id=$2 and client_action_id=$3",
        [e.church_id, req.user.id, req.body.clientActionId]
      );
      if (prior) {
        if (prior.fingerprint !== fingerprint)
          throw fail(
            409,
            "This retry reference was already used for a different selection. Refresh before booking again."
          );
        return { booking: await serialize(t, prior, { tickets: true }), idempotent: true };
      }
      open(e);
      consent(req, e);
      const allowed = new Set((await eligible(t, e.church_id, req.user.id)).map((x) => x.id));
      if (ids.some((id) => !allowed.has(id)))
        throw fail(403, "Choose only yourself and children currently linked to your household.");
      const conflict = await t.oneOrNone(
        `select a.member_pk from church_event_household_attendees a join church_event_household_bookings b on b.id=a.booking_id where b.church_id=$1 and b.event_id=$2 and b.status<>'CANCELLED' and a.member_pk=any($3::uuid[]) limit 1`,
        [e.church_id, e.id, ids]
      );
      const existing = await t.oneOrNone(
        "select id from church_event_registrations where church_id=$1 and event_id=$2 and member_pk=any($3::uuid[]) and status in ('REGISTERED','CHECKED_IN') limit 1",
        [e.church_id, e.id, ids]
      );
      if (conflict || existing)
        throw fail(
          409,
          "An attendee is already registered or waiting. Review your current bookings before selecting them again."
        );
      const first = await t.oneOrNone(
        "select id from church_event_household_bookings where church_id=$1 and event_id=$2 and status='WAITLISTED' order by created_at,id limit 1",
        [e.church_id, e.id]
      );
      const waiting = !!first || (await capacity(t, e)) < ids.length;
      if (waiting && (!e.household_waitlist_enabled || req.body.joinWaitlist !== true))
        throw fail(
          409,
          e.household_waitlist_enabled
            ? "There are not enough available places. Choose the waitlist to keep your household together."
            : "There are not enough places for the whole household."
        );
      const b = await t.one(
        `insert into church_event_household_bookings(church_id,event_id,owner_id,client_action_id,fingerprint,status,consent_version,consent_text)values($1,$2,$3,$4,$5,'WAITLISTED',$6,$7)returning *`,
        [
          e.church_id,
          e.id,
          req.user.id,
          req.body.clientActionId,
          fingerprint,
          e.registration_version,
          e.registration_consent,
        ]
      );
      for (const id of ids)
        await t.none("insert into church_event_household_attendees(booking_id,member_pk)values($1,$2)", [b.id, id]);
      await audit(t, req, "EVENT_HOUSEHOLD_CREATED", b.id, {
        eventId: e.id,
        attendeeCount: ids.length,
        consentVersion: e.registration_version,
        waiting,
      });
      if (!waiting) await confirm(t, req, e, b);
      else
        await notify(
          t,
          b,
          "Household added to the event waitlist",
          e.title + ". The church will confirm all places together when available."
        );
      const saved = await t.one("select * from church_event_household_bookings where id=$1", [b.id]);
      return { booking: await serialize(t, saved, { tickets: true }), idempotent: false };
    });
    res.status(outcome.idempotent ? 200 : 201).json(outcome);
  });
  route("post", "/church-life/events/:eventId/household/:bookingId/review", false, async (req, res) => {
    const saved = await db.tx(async (t) => {
      const e = await event(t, req, true),
        b = await booking(t, req);
      open(e);
      version(req, b);
      consent(req, e);
      if (b.status !== "WAITLISTED") throw fail(409, "Only a waiting booking needs this review.");
      const row = await t.one(
        "update church_event_household_bookings set consent_version=$2,consent_text=$3,consent_at=now(),version=version+1,updated_at=now() where id=$1 returning *",
        [b.id, e.registration_version, e.registration_consent]
      );
      await audit(t, req, "EVENT_HOUSEHOLD_CONSENT_REVIEWED", b.id, { consentVersion: e.registration_version });
      return serialize(t, row);
    });
    res.json({ booking: saved });
  });
  async function cancel(req, res, staff = false) {
    const result = await db.tx(async (t) => {
      const e = await event(t, req, true),
        b = await booking(t, req, { staff });
      if (b.status === "CANCELLED") return { booking: await serialize(t, b), idempotent: true };
      version(req, b);
      const attended = await t.oneOrNone(
        "select r.id from church_event_household_attendees a join church_event_registrations r on r.id=a.registration_id where a.booking_id=$1 and r.status='CHECKED_IN' limit 1",
        [b.id]
      );
      if (attended)
        throw fail(
          409,
          "An attendee has already checked in. Ask the event team to review attendance before cancelling."
        );
      const saved = await t.one(
        "update church_event_household_bookings set status='CANCELLED',version=version+1,updated_at=now() where id=$1 returning *",
        [b.id]
      );
      if (b.status === "CONFIRMED") {
        await t.none(
          "delete from church_event_seat_assignments s using church_event_household_attendees a where a.booking_id=$1 and s.member_registration_id=a.registration_id",
          [b.id]
        );
        await t.none(
          "update church_event_registrations r set status='CANCELLED',canceled_at=now(),seat_section=null,seat_row=null,seat_number=null,seat_label=null,updated_by=$2,updated_at=now() from church_event_household_attendees a where a.booking_id=$1 and r.id=a.registration_id",
          [b.id, req.user.id]
        );
      }
      await audit(t, req, "EVENT_HOUSEHOLD_CANCELLED", b.id, { eventId: e.id, previousStatus: b.status });
      await notify(
        t,
        b,
        "Household event booking cancelled",
        e.title + ". All attendees in this booking have been cancelled."
      );
      return { booking: await serialize(t, saved), idempotent: false };
    });
    res.json(result);
  }
  route("post", "/church-life/events/:eventId/household/:bookingId/cancel", false, (req, res) => cancel(req, res));
  route("post", "/admin/event-households/:eventId/bookings/:bookingId/cancel", true, (req, res) =>
    cancel(req, res, true)
  );
  route("get", "/admin/event-households", true, async (req, res) => {
    const offset = page(req),
      search = String(req.query.search || "")
        .trim()
        .slice(0, 200);
    const rows = await db.manyOrNone(
      "select id,title,status,starts_at,is_ticketed,price,household_registration_enabled from church_events where church_id=$1 and title ilike '%'||$2||'%' order by starts_at desc,id limit 50 offset $3",
      [req.user.church_id, search, offset]
    );
    const count = await db.one(
      "select count(*)::int total from church_events where church_id=$1 and title ilike '%'||$2||'%'",
      [req.user.church_id, search]
    );
    res.json({ events: rows, total: count.total, offset });
  });
  route("get", "/admin/event-households/:eventId", true, async (req, res) => {
    const e = await event(db, req),
      offset = page(req);
    const rows = await db.manyOrNone(
      "select b.*,m.full_name owner_name from church_event_household_bookings b join members m on m.id=b.owner_id where b.church_id=$1 and b.event_id=$2 and b.status<>'CANCELLED' order by case when b.status='WAITLISTED' then 0 else 1 end,b.created_at,b.id limit 50 offset $3",
      [e.church_id, e.id, offset]
    );
    const count = await db.one(
      "select count(*)::int total from church_event_household_bookings where church_id=$1 and event_id=$2 and status<>'CANCELLED'",
      [e.church_id, e.id]
    );
    const available = await capacity(db, e);
    res.json({
      event: { id: e.id, title: e.title },
      options: options(e),
      available: available === Infinity ? null : available,
      bookings: await Promise.all(rows.map(async (b) => ({ ...(await serialize(db, b)), ownerName: b.owner_name }))),
      total: count.total,
      offset,
    });
  });
  route("put", "/admin/event-households/:eventId/options", true, async (req, res) => {
    const saved = await db.tx(async (t) => {
      const e = await event(t, req, true);
      if (req.body.version !== e.registration_version)
        throw fail(409, "The event options changed. Refresh and review again.");
      if (
        typeof req.body.enabled !== "boolean" ||
        typeof req.body.waitlistEnabled !== "boolean" ||
        typeof req.body.consentText !== "string" ||
        req.body.consentText.length > 6000
      )
        throw fail(400, "Check the event options and keep the consent text within 6,000 characters.");
      if (req.body.enabled && e.is_ticketed && Number(e.price) > 0)
        throw fail(400, "Household registration currently requires a free event.");
      if (req.body.enabled && !e.household_registration_enabled) {
        const paid = await t.oneOrNone(
          "select id from payment_intents where church_id=$1 and source='EVENT_TICKET' and (metadata->>'eventId'=$2 or notes like '%'||$2||'%') limit 1",
          [e.church_id, e.id]
        );
        if (paid)
          throw fail(
            409,
            "This event has ticket payment history. Keep its existing checkout until payment reconciliation is complete."
          );
      }
      if (!req.body.enabled && e.household_registration_enabled) {
        const active = await t.oneOrNone(
          "select id from church_event_household_bookings where event_id=$1 and status<>'CANCELLED' limit 1",
          [e.id]
        );
        if (active) throw fail(409, "Cancel active household bookings before disabling household registration.");
      }
      const row = await t.one(
        "update church_events set household_registration_enabled=$3,household_waitlist_enabled=$4,registration_consent=$5,updated_at=now() where church_id=$1 and id=$2 returning *",
        [e.church_id, e.id, req.body.enabled, req.body.waitlistEnabled, req.body.consentText.trim()]
      );
      await audit(t, req, "EVENT_HOUSEHOLD_OPTIONS_UPDATED", e.id, {
        version: row.registration_version,
        enabled: row.household_registration_enabled,
        waitlistEnabled: row.household_waitlist_enabled,
      });
      return options(row);
    });
    res.json({ options: saved });
  });
  route("post", "/admin/event-households/:eventId/bookings/:bookingId/confirm", true, async (req, res) => {
    const saved = await db.tx(async (t) => {
      const e = await event(t, req, true),
        b = await booking(t, req, { staff: true });
      if (b.status === "CONFIRMED") return serialize(t, b);
      version(req, b);
      if (b.status !== "WAITLISTED") throw fail(409, "This household is no longer waiting.");
      const first = await t.oneOrNone(
        "select id from church_event_household_bookings where event_id=$1 and status='WAITLISTED' order by created_at,id limit 1",
        [e.id]
      );
      if (first?.id !== b.id) throw fail(409, "Confirm the first waiting household before later bookings.");
      await confirm(t, req, e, b);
      return serialize(t, await t.one("select * from church_event_household_bookings where id=$1", [b.id]));
    });
    res.json({ booking: saved });
  });
  return r;
}
