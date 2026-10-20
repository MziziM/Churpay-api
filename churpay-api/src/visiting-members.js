import express from "express";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";
import { signChurpayPassToken, verifyChurpayPassToken } from "./auth.js";
import { resolveTwilioContentSid, sendWhatsAppContentViaTwilio } from "./messaging-twilio.js";
import { recordMessagingUsage, sendProviderSms } from "./messaging-router.js";
import { mayUseMessagingCredits } from "./messaging-cap.js";

// A Churpay member visiting another church checks in with their own identity instead of being typed in again.
//
// Two ways in, and neither lets a church look anyone up:
//   · PASS — they show the Churpay pass from their app; showing it is the consent.
//   · ASK  — the usher types their number and Churpay asks them "is this you?" on their own phone.
// The visiting church only ever holds a thin visitor row of its own (name only), linked to the person's real record.
// Phone, birthday, address and giving stay with the home church unless the person chooses to let this church call.

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const ASK_RESEND_MS = 60 * 1000;
const ASKS_PER_CHURCH_PER_10_MIN = 30;
import { recordVisitorKeepInTouch } from "./visitor-followups.js";

export const ASK_TEMPLATE_KEY = "visiting_checkin_ask";

function fail(status, message, code) {
  return Object.assign(new Error(message), { status, code });
}

function firstName(fullName) {
  return String(fullName || "").trim().split(/\s+/)[0] || "Friend";
}

/** The last nine digits: 082 555 0147, 0825550147 and +27 82 555 0147 are the same number. */
export function phoneTail(value) {
  const digits = String(value || "").replace(/\D/g, "");
  return digits.length >= 9 ? digits.slice(-9) : null;
}

/**
 * What a kiosk is told about an ask. Declined and expired read the same, and an ask that matched nobody stays
 * pending until it expires — so no answer ever says whether a number belongs to someone.
 */
export function kioskViewOfRequest(row, now = new Date()) {
  if (!row) return null;
  if (row.status === "CONFIRMED") {
    return {
      status: "CONFIRMED",
      name: row.person_name || null,
      homeChurchName: row.home_church_name || null,
      checkedInAt: row.responded_at || null,
    };
  }
  const open = row.status === "PENDING" && new Date(row.expires_at).getTime() > now.getTime();
  return open ? { status: "PENDING", expiresAt: row.expires_at } : { status: "NOT_CONFIRMED" };
}

export function createVisitingMembersRouter({ db, requireAuth, usher, helpers }) {
  const r = express.Router();
  const {
    findChurchServiceById,
    isChurchServiceClosed,
    trySyncChurchAttendanceFromCheckins,
    createChurchMemberFromImportRow,
    ensureChurchMemberIdentifiers,
    upsertVisitorIntakeFollowupFromDoorCheckIn,
    createNotification,
    isMemberCapacityLimitError,
  } = helpers;

  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      if (isMemberCapacityLimitError?.(e)) {
        return res.status(409).json({ error: "This church has reached its member limit, so a visitor cannot be added.", code: "MEMBER_LIMIT" });
      }
      if (e?.code === "42P01" || e?.code === "42703") {
        return res.status(503).json({ error: "Visiting check-in is not available yet. Run migrations and retry." });
      }
      const status = e.status || 500;
      if (status === 500) console.error("[visiting-members]", e?.message || e, e?.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete this check-in. Please retry." : e.message, code: e.code });
    }
  };
  const churchOf = (req) => String(req.user?.church_id || req.user?.churchId || "").trim();

  async function loadPerson(memberPk) {
    if (!UUID.test(String(memberPk || ""))) return null;
    return db.oneOrNone(
      `select m.id, m.full_name, m.phone, m.church_id, m.member_id, c.name as church_name
       from members m left join churches c on c.id = m.church_id
       where m.id = $1 and m.deleted_at is null`,
      [memberPk]
    );
  }

  async function loadOpenService(churchId, serviceId) {
    if (!UUID.test(String(serviceId || ""))) throw fail(400, "Choose today's service first.");
    const service = await findChurchServiceById(churchId, serviceId);
    if (!service) throw fail(404, "Service not found.");
    if (!service.published) throw fail(400, "This service is not open for check-in.");
    if (isChurchServiceClosed(service)) throw fail(409, "This service is closed because its date has passed.", "SERVICE_CLOSED");
    return service;
  }

  /** The visiting church's own row for this person: reused on every visit, never a copy of the home record. */
  async function visitorRowFor(churchId, person, actorId) {
    const existing = await db.oneOrNone(
      `select * from members where church_id = $1 and linked_member_pk = $2 and deleted_at is null limit 1`,
      [churchId, person.id]
    );
    if (existing) return existing;

    const created = await createChurchMemberFromImportRow({
      churchId,
      actorId: actorId || null,
      placeholderPasswordHash: await bcrypt.hash(crypto.randomUUID(), 10),
      row: {
        memberPatch: { fullName: person.full_name, phone: null, email: null, dateOfBirth: null },
        profilePatch: {
          joinDate: new Date().toISOString().slice(0, 10),
          ministryTags: ["visitors"],
          profileType: "VISITOR",
          notes: `Visiting member from ${person.church_name || "another church"}. Checked in with Churpay; their details stay with their home church.`,
        },
      },
    });
    try {
      await db.none(`update members set linked_member_pk = $2, updated_at = now() where id = $1`, [created.id, person.id]);
    } catch (err) {
      if (err?.code !== "23505") throw err;
      // Two scans at once: the other one linked first. Drop this brand-new, empty row and use theirs.
      await db.none(`delete from members where id = $1`, [created.id]);
      return db.one(`select * from members where church_id = $1 and linked_member_pk = $2 limit 1`, [churchId, person.id]);
    }
    try {
      await ensureChurchMemberIdentifiers(churchId);
    } catch (err) {
      if (err?.code !== "42P01" && err?.code !== "42703") throw err;
    }
    return db.one(`select * from members where id = $1`, [created.id]);
  }

  async function followupContact({ churchId, visitorPk, phone }) {
    await db.none(
      `update church_followups set visitor_contact = $3, updated_at = now()
       where church_id = $1 and member_pk = $2 and followup_type = 'VISITOR_CALL' and status in ('OPEN', 'IN_PROGRESS')`,
      [churchId, visitorPk, phone || null]
    );
  }

  /** One check-in, whichever way they came in. Their own church checks them in as themselves. */
  async function checkIn({ churchId, service, person, method, allowContact, actorId }) {
    const sameChurch = person.church_id === churchId;
    const subject = sameChurch ? person : await visitorRowFor(churchId, person, actorId);
    const row = await db.one(
      `with inserted as (
         insert into church_checkins (church_id, campus_id, service_id, member_pk, member_id, method, checked_in_at, created_by, notes)
         values ($1, $2, $3, $4, $5, $6, now(), $7, $8)
         on conflict (church_id, service_id, member_pk) do nothing
         returning id, checked_in_at, false as idempotent
       )
       select * from inserted
       union all
       select id, checked_in_at, true as idempotent from church_checkins
       where church_id = $1 and service_id = $3 and member_pk = $4 and not exists (select 1 from inserted)
       limit 1`,
      [
        churchId,
        service.campusId || null,
        service.id,
        subject.id,
        subject.member_id || null,
        method,
        UUID.test(String(actorId || "")) ? actorId : null,
        sameChurch ? null : `Visiting from ${person.church_name || "another church"}.`,
      ]
    );
    await trySyncChurchAttendanceFromCheckins({ churchId, serviceId: service.id, actorId: actorId || null });

    if (!sameChurch && !row.idempotent) {
      try {
        await upsertVisitorIntakeFollowupFromDoorCheckIn({
          churchId,
          campusId: service.campusId || null,
          serviceId: service.id,
          member: subject,
          visitorName: person.full_name,
          visitorPhone: allowContact ? person.phone : null,
          sourceLabel: `a Churpay check-in · member at ${person.church_name || "another church"}`,
          actorId: actorId || null,
        });
      } catch (err) {
        console.error("[visiting-members] follow-up upsert failed", err?.message || err);
      }
    }
    return { checkInId: row.id, idempotent: row.idempotent === true, visitorPk: subject.id, sameChurch };
  }

  async function churchName(churchId) {
    const row = await db.oneOrNone(`select name from churches where id = $1`, [churchId]);
    return row?.name || "A church";
  }

  /** Push and the in-app row always; WhatsApp once Meta has approved the template, else SMS when push cannot reach. */
  async function sendAsk({ request, person, service, visitingChurchName }) {
    const title = `${visitingChurchName} · is this you checking in?`;
    const serviceLabel = service.serviceName || "today's service";
    await createNotification({
      churchId: request.church_id,
      memberId: person.id,
      type: "VISITING_CHECKIN_ASK",
      title,
      body: `${serviceLabel} · they'll see your name and ${person.church_name || "your church"}. Nothing else is shared.`,
      data: {
        kind: "visiting_checkin_ask",
        requestId: request.id,
        senderName: visitingChurchName,
        churchName: visitingChurchName,
        serviceName: serviceLabel,
        homeChurchName: person.church_name || null,
        expiresAt: request.expires_at,
      },
      sendPush: true,
      sendWhatsApp: false,
    });

    const phone = String(person.phone || "").trim();
    if (!phone) return;
    const vars = { firstName: firstName(person.full_name).slice(0, 20), churchName: visitingChurchName.slice(0, 40) };
    try {
      const reach = await db.one(
        `select
           exists (select 1 from push_tokens pt where pt.member_id = $1 and pt.revoked_at is null) as "hasPush",
           (coalesce((select whatsapp_consent from church_member_profiles where member_pk = $1 and church_id = $2 limit 1), false)
             or coalesce((select whatsapp_opt_in from member_message_consent where member_id = $1 and church_id = $2 limit 1), false)) as "whatsApp"`,
        [person.id, person.church_id]
      );
      // the member's home church pays for the message, within its monthly WhatsApp/SMS cap
      if (!(await mayUseMessagingCredits(person.church_id, ASK_TEMPLATE_KEY))) return;
      if (reach.whatsApp && resolveTwilioContentSid(ASK_TEMPLATE_KEY)) {
        const sent = await sendWhatsAppContentViaTwilio({ to: phone, templateKey: ASK_TEMPLATE_KEY, vars });
        if (sent?.ok) {
          await recordMessagingUsage({ churchId: person.church_id, channel: "WHATSAPP", conversationType: sent.conversationType || null });
          return;
        }
      }
      if (!reach.hasPush) {
        const sms = await sendProviderSms({ to: phone, templateKey: ASK_TEMPLATE_KEY, vars });
        if (sms?.ok) await recordMessagingUsage({ churchId: person.church_id, channel: "SMS" });
      }
    } catch (err) {
      console.error("[visiting-members] ask delivery failed", err?.message || err);
    }
  }

  /** Records an ask and, when the number or email belongs to someone, asks them. Exported for the usher route. */
  async function ask({ churchId, service, person, actorId, visitorPk = null }) {
    const request = await db.one(
      `insert into visiting_checkin_requests (church_id, service_id, member_pk, method, created_by, visitor_member_pk)
       values ($1, $2, $3, 'ASK', $4, $5) returning *`,
      [churchId, service.id, person?.id || null, UUID.test(String(actorId || "")) ? actorId : null, visitorPk]
    );
    if (person) await sendAsk({ request, person, service, visitingChurchName: await churchName(churchId) });
    return request;
  }

  async function findPersonByPhone(phone) {
    const tail = phoneTail(phone);
    if (!tail) return null;
    // Only someone who can answer: not a visitor another kiosk typed in (no app, no account), and not a kiosk device.
    const rows = await db.any(
      `select m.id from members m
       left join church_member_profiles p on p.member_pk = m.id and p.church_id = m.church_id
       where m.phone is not null and m.deleted_at is null and m.linked_member_pk is null
         and upper(coalesce(m.account_type, '')) not in ('DEVICE', 'OFFICE')
         and not exists (
           select 1 from jsonb_array_elements_text(coalesce(p.ministry_tags, '[]'::jsonb)) tag(value)
           where lower(tag.value) = any('{visitor,visitors}'::text[])
         )
         and right(regexp_replace(m.phone, '\\D', '', 'g'), 9) = $1
       limit 2`,
      [tail]
    );
    // Two different people ending in the same nine digits: ask nobody rather than the wrong one.
    return rows.length === 1 ? loadPerson(rows[0].id) : null;
  }

  async function askedTooOften(churchId) {
    const row = await db.one(
      `select count(*)::int as n from visiting_checkin_requests
       where church_id = $1 and method = 'ASK' and created_at > now() - interval '10 minutes'`,
      [churchId]
    );
    return row.n >= ASKS_PER_CHURCH_PER_10_MIN;
  }

  async function loadRequestForKiosk(churchId, requestId) {
    if (!UUID.test(String(requestId || ""))) return null;
    return db.oneOrNone(
      `select r.*, p.full_name as person_name, hc.name as home_church_name
       from visiting_checkin_requests r
       left join members p on p.id = r.member_pk
       left join churches hc on hc.id = p.church_id
       where r.id = $1 and r.church_id = $2`,
      [requestId, churchId]
    );
  }

  // ---------------------------------------------------------------- member app

  r.get("/members/me/churpay-pass", requireAuth, wrap(async (req, res) => {
    const person = await loadPerson(req.user.id);
    if (!person) throw fail(404, "Account not found.");
    res.json({
      token: signChurpayPassToken({ memberId: person.id }),
      expiresAt: new Date(Date.now() + 15 * 60 * 1000).toISOString(),
      name: person.full_name,
      churchName: person.church_name || null,
    });
  }));

  r.post("/members/me/visiting-requests/:requestId/answer", requireAuth, wrap(async (req, res) => {
    const answer = String(req.body?.answer || "").trim().toUpperCase();
    if (!["YES", "NO"].includes(answer)) throw fail(400, "Answer yes or no.");
    const request = await db.oneOrNone(
      `select * from visiting_checkin_requests where id = $1 and member_pk = $2`,
      [String(req.params.requestId || ""), req.user.id]
    );
    if (!request) throw fail(404, "This check-in request was not found.");
    if (request.status === "CONFIRMED" && answer === "YES") {
      return res.json({ ok: true, status: "CONFIRMED", requestId: request.id, churchName: await churchName(request.church_id), allowContact: request.allow_contact });
    }
    if (request.status !== "PENDING" || new Date(request.expires_at).getTime() <= Date.now()) {
      throw fail(410, "This check-in request has expired. Ask the usher to send it again.", "EXPIRED");
    }
    if (answer === "NO") {
      await db.none(`update visiting_checkin_requests set status = 'DECLINED', responded_at = now() where id = $1`, [request.id]);
      return res.json({ ok: true, status: "DECLINED" });
    }

    const person = await loadPerson(req.user.id);
    const service = await loadOpenService(request.church_id, request.service_id);
    if (request.visitor_member_pk && person.church_id !== request.church_id) {
      // The usher registered them as a new visitor before we knew. Link that row rather than make a second one.
      try {
        await db.none(
          `update members set linked_member_pk = $3, updated_at = now()
           where id = $1 and church_id = $2 and linked_member_pk is null`,
          [request.visitor_member_pk, request.church_id, person.id]
        );
      } catch (err) {
        if (err?.code !== "23505") throw err; // already linked to another row in this church; that one wins
      }
    }
    const result = await checkIn({ churchId: request.church_id, service, person, method: "USHER", allowContact: false, actorId: request.created_by });
    await db.none(
      `update visiting_checkin_requests
       set status = 'CONFIRMED', responded_at = now(), visitor_member_pk = $2, checkin_id = $3
       where id = $1`,
      [request.id, result.visitorPk, result.checkInId]
    );
    res.json({
      ok: true,
      status: "CONFIRMED",
      requestId: request.id,
      churchName: await churchName(request.church_id),
      serviceName: service.serviceName || null,
      startsAt: service.startsAt || null,
      homeChurchName: person.church_name || null,
      allowContact: false,
    });
  }));

  /** After yes, the person decides whether the church they visited may call them. Off unless they turn it on. */
  r.post("/members/me/visiting-requests/:requestId/contact", requireAuth, wrap(async (req, res) => {
    const allowContact = req.body?.allowContact === true || req.body?.allowContact === "true";
    const request = await db.oneOrNone(
      `select * from visiting_checkin_requests where id = $1 and member_pk = $2 and status = 'CONFIRMED'`,
      [String(req.params.requestId || ""), req.user.id]
    );
    if (!request) throw fail(404, "This check-in was not found.");
    await db.none(`update visiting_checkin_requests set allow_contact = $2 where id = $1`, [request.id, allowContact]);
    const person = await loadPerson(req.user.id);
    if (request.visitor_member_pk && person && person.church_id !== request.church_id) {
      await followupContact({ churchId: request.church_id, visitorPk: request.visitor_member_pk, phone: allowContact ? person.phone : null });
    }
    res.json({ ok: true, allowContact });
  }));

  // ---------------------------------------------------------------- kiosk

  /** Who the scanned pass belongs to, before anything is saved. Showing the pass is the consent to show this. */
  r.post("/admin/church-life/check-ins/pass/resolve", ...usher, wrap(async (req, res) => {
    const payload = verifyChurpayPassToken(req.body?.passToken);
    if (!payload) throw fail(400, "This pass has expired or is not a Churpay pass. Ask them to open it again.", "PASS_INVALID");
    const person = await loadPerson(payload.memberId);
    if (!person) throw fail(404, "This pass is no longer valid.", "PASS_INVALID");
    const churchId = churchOf(req);
    if (person.church_id === churchId) {
      return res.json({ kind: "MEMBER", memberRef: person.id, name: person.full_name, homeChurchName: person.church_name || null });
    }
    res.json({ kind: "VISITOR", name: person.full_name, homeChurchName: person.church_name || null });
  }));

  r.post("/admin/church-life/check-ins/pass", ...usher, wrap(async (req, res) => {
    const churchId = churchOf(req);
    const payload = verifyChurpayPassToken(req.body?.passToken);
    if (!payload) throw fail(400, "This pass has expired or is not a Churpay pass. Ask them to open it again.", "PASS_INVALID");
    const person = await loadPerson(payload.memberId);
    if (!person) throw fail(404, "This pass is no longer valid.", "PASS_INVALID");
    const service = await loadOpenService(churchId, req.body?.serviceId);
    const allowContact = req.body?.allowContact === true || req.body?.allowContact === "true";
    const result = await checkIn({ churchId, service, person, method: "QR", allowContact, actorId: req.user?.id });
    if (!result.sameChurch && !result.idempotent) {
      await db.none(
        `insert into visiting_checkin_requests
           (church_id, service_id, member_pk, method, status, allow_contact, visitor_member_pk, checkin_id, created_by, responded_at)
         values ($1, $2, $3, 'PASS', 'CONFIRMED', $4, $5, $6, $7, now())`,
        [churchId, service.id, person.id, allowContact, result.visitorPk, result.checkInId, UUID.test(String(req.user?.id || "")) ? req.user.id : null]
      );
    }
    res.status(result.idempotent ? 200 : 201).json({
      ok: true,
      idempotent: result.idempotent,
      kind: result.sameChurch ? "MEMBER" : "VISITOR",
      name: person.full_name,
      homeChurchName: person.church_name || null,
      serviceName: service.serviceName || null,
    });
  }));

  /* Online, the pass is the member's own sign-in (founder 2026-10-14: 'why when members have churpay account no use my
     pass when as guest to online churches', 'yes build'). A member of another church opens a church's online service
     link in the app and checks in with one tap: the host church gets its visiting row for them (name only, linked to
     their real record, the same row the pass makes at the door) and an online check-in that counts as a visitor. Their
     phone goes to the host church only when they say so. */
  r.post("/church-life/online-visit", requireAuth, wrap(async (req, res) => {
    const serviceId = String(req.body?.serviceId || "").trim();
    if (!UUID.test(serviceId)) throw fail(400, "Open the church's online service link again.");
    const host = await db.oneOrNone("select church_id from church_services where id = $1 and published = true", [serviceId]);
    if (!host) throw fail(404, "This online service is not open for check-in.", "SERVICE_NOT_FOUND");
    const churchId = String(host.church_id);
    const person = await loadPerson(req.user?.id);
    if (!person) throw fail(403, "Sign in to check in with Churpay.");
    if (String(person.church_id || "") === churchId) {
      throw fail(409, "This is your own church's service. Check in from Church Life.", "SAME_CHURCH");
    }
    const service = await loadOpenService(churchId, serviceId);
    const allowContact = req.body?.allowContact === true || req.body?.allowContact === "true";
    // No person is made at the church they visit (founder 2026-10-15: 'why visitors on stream link you add them as
    // members' → 'stop adding'): like a stream-link visitor, the visit is only an online check-in that counts as a visitor.
    const platform = helpers.normalizeStreamPlatform(helpers.streamPlatformFromUrl(service.onlineUrl) || "OTHER");
    const row = await db.one(
      `with inserted as (
         insert into church_service_stream_checkins (church_id, service_id, member_pk, attendee_type, full_name, phone, email,
           stream_platform, viewer_location, source_label, notes, dedupe_key, submitted_at, created_at, updated_at)
         values ($1,$2,null,'VISITOR',$3,$4,null,$5,null,'VISITING_APP',$6,$7,now(),now(),now())
         on conflict (church_id, service_id, dedupe_key) do nothing
         returning id, false as idempotent
       )
       select * from inserted
       union all
       select id, true as idempotent from church_service_stream_checkins where church_id = $1 and service_id = $2 and dedupe_key = $7
       limit 1`,
      [churchId, service.id, person.full_name, allowContact ? person.phone || null : null, platform,
        `Visiting from ${person.church_name || "another church"}. Checked in with Churpay.`, `VISITING_PERSON:${person.id}`]
    );
    if (!row.idempotent) await trySyncChurchAttendanceFromCheckins({ churchId, serviceId: service.id, actorId: null });
    res.status(row.idempotent ? 200 : 201).json({
      ok: true,
      idempotent: row.idempotent === true,
      churchName: await churchName(churchId),
      serviceName: service.serviceName || null,
      onlineUrl: service.onlineUrl || null,
      platform,
      sharedContact: allowContact,
    });
  }));

  /** The usher typed a number. The answer is the same whether it matched someone or not. */
  r.post("/admin/church-life/check-ins/visiting-ask", ...usher, wrap(async (req, res) => {
    const churchId = churchOf(req);
    if (!phoneTail(req.body?.phone)) throw fail(400, "Type their full cellphone number.");
    const service = await loadOpenService(churchId, req.body?.serviceId);
    if (await askedTooOften(churchId)) throw fail(429, "Too many asks in the last few minutes. Wait a moment and try again.");
    const request = await ask({ churchId, service, person: await findPersonByPhone(req.body?.phone), actorId: req.user?.id });
    res.status(202).json({ requestId: request.id, expiresAt: request.expires_at });
  }));

  r.post("/admin/church-life/check-ins/visiting-ask/:requestId/resend", ...usher, wrap(async (req, res) => {
    const churchId = churchOf(req);
    const request = await loadRequestForKiosk(churchId, req.params.requestId);
    if (!request) throw fail(404, "This ask was not found.");
    if (request.status !== "PENDING") return res.json({ requestId: request.id, ...kioskViewOfRequest(request) });
    const again = Date.now() - new Date(request.asked_at).getTime() >= ASK_RESEND_MS;
    const updated = await db.one(
      `update visiting_checkin_requests
       set expires_at = now() + interval '10 minutes', asked_at = case when $2 then now() else asked_at end
       where id = $1 returning *`,
      [request.id, again]
    );
    if (again && request.member_pk) {
      const person = await loadPerson(request.member_pk);
      const service = await loadOpenService(churchId, request.service_id);
      if (person) await sendAsk({ request: updated, person, service, visitingChurchName: await churchName(churchId) });
    }
    res.status(202).json({ requestId: updated.id, expiresAt: updated.expires_at });
  }));

  r.get("/admin/church-life/check-ins/visiting-ask/:requestId", ...usher, wrap(async (req, res) => {
    const request = await loadRequestForKiosk(churchOf(req), req.params.requestId);
    if (!request) throw fail(404, "This ask was not found.");
    res.json({ requestId: request.id, ...kioskViewOfRequest(request) });
  }));

  /** This church's linked row for whoever owns the number, so a repeat visitor registered by hand is not copied again. */
  async function linkedRowForPhone(churchId, phone) {
    const person = await findPersonByPhone(phone);
    if (!person || person.church_id === churchId) return null;
    return db.oneOrNone(
      `select * from members where church_id = $1 and linked_member_pk = $2 and deleted_at is null limit 1`,
      [churchId, person.id]
    );
  }

  /**
   * After a hand registration, quietly ask the person whether it was them. The kiosk's answer never changes, so it
   * learns nothing; a yes links the row the usher made. Never throws: this must not fail a check-in.
   */
  async function askToLink({ churchId, service, visitorPk, phone, actorId }) {
    try {
      const person = await findPersonByPhone(phone);
      if (!person || person.church_id === churchId) return null;
      return await ask({ churchId, service, person, actorId, visitorPk });
    } catch (err) {
      console.error("[visiting-members] ask to link failed", err?.message || err);
      return null;
    }
  }

  /** Whoever owns the number, when that is someone at another church; null for this church's own people or nobody. */
  async function findPersonInAnotherChurch(churchId, phone) {
    const person = await findPersonByPhone(phone);
    return person && person.church_id !== churchId ? person : null;
  }

  /* ---- Church QR codes, scanned by people themselves (founder 2026-10-20: 'lets fix the flow of visitors using qr
     codes in church for checking in and for giving when someone when they have app as visiting other churches and when
     not having app'). A printed QR names a service, or a church (and campus) and means "today's service". ---- */
  const TZ = "Africa/Johannesburg";
  const publicBase = () => String(process.env.PUBLIC_WEB_BASE_URL || "https://churpay.com").replace(/\/+$/, "");
  /** the church's open service for a church QR: today's, the one on now or next, never a closed or online-only one */
  async function todaysService(churchId, campusId = null) {
    const rows = await db.any(
      `select id from church_services
        where church_id = $1 and coalesce(published, false) and not coalesce(is_online, false)
          and ($2::uuid is null or campus_id is null or campus_id = $2::uuid)
          and coalesce(service_date, (starts_at at time zone '${TZ}')::date) = (now() at time zone '${TZ}')::date
        order by case when coalesce(ends_at, starts_at + interval '3 hours') >= now() then 0 else 1 end, starts_at asc nulls last
        limit 5`, [churchId, UUID.test(String(campusId || "")) ? campusId : null]);
    for (const row of rows) {
      const service = await findChurchServiceById(churchId, row.id);
      if (service && service.published && !isChurchServiceClosed(service)) return service;
    }
    return null;
  }
  /** what a QR points at: the service named, or the church's service today */
  async function serviceForQr({ serviceId, churchId, campusId }) {
    if (UUID.test(String(serviceId || ""))) {
      const host = await db.oneOrNone(`select church_id from church_services where id = $1 and published = true`, [serviceId]);
      if (!host) throw fail(404, "This check-in code is for a service that is not open. Ask the church team.", "SERVICE_NOT_FOUND");
      return { churchId: String(host.church_id), service: await loadOpenService(String(host.church_id), serviceId) };
    }
    if (!UUID.test(String(churchId || ""))) throw fail(400, "This check-in code has no church on it. Ask the church team for a fresh one.");
    const service = await todaysService(churchId, campusId);
    if (!service) throw fail(409, "There is no service open for check-in today.", "NO_SERVICE_TODAY");
    return { churchId: String(churchId), service };
  }
  async function churchCard(churchId) {
    const ch = await db.oneOrNone(`select name, join_code as "joinCode" from churches where id = $1`, [churchId]);
    const code = String(ch?.joinCode || "").trim().toUpperCase();
    return { name: ch?.name || "This church", joinCode: code || null,
      giveUrl: code ? `${publicBase()}/g/${encodeURIComponent(code)}` : null,
      appUrl: code ? `${publicBase()}/app?church=${encodeURIComponent(code)}` : `${publicBase()}/app` };
  }

  /** The page and the app read who the QR is for before anyone types anything. */
  r.get("/public/church-life/visit-context", wrap(async (req, res) => {
    const q = req.query || {};
    let churchId = String(q.churchId || q.organizationId || "").trim();
    let service = null; let closedReason = null;
    try { const found = await serviceForQr({ serviceId: q.serviceId, churchId, campusId: q.campusId }); churchId = found.churchId; service = found.service; }
    catch (e) {
      if (!e.status || e.status >= 500) throw e;
      closedReason = e.message;
      if (UUID.test(String(q.serviceId || ""))) {
        const host = await db.oneOrNone(`select church_id from church_services where id = $1`, [q.serviceId]);
        if (host) churchId = String(host.church_id);
      }
    }
    if (!UUID.test(churchId) || !(await db.oneOrNone(`select 1 from churches where id = $1`, [churchId]))) throw fail(404, "This check-in code is not for a church on Churpay.");
    res.json({ ok: true, church: { id: churchId, ...(await churchCard(churchId)) },
      service: service ? { id: service.id, name: service.serviceName || "Service", startsAt: service.startsAt || null } : null,
      closedReason });
  }));

  /** In the app: a member of another church checks in at the church they are visiting, as a visitor, with one tap. */
  r.post("/church-life/visit-checkin", requireAuth, wrap(async (req, res) => {
    const person = await loadPerson(req.user?.id);
    if (!person) throw fail(403, "Sign in to check in with Churpay.");
    if (String(req.body?.churchId || "") && String(person.church_id || "") === String(req.body.churchId)) throw fail(409, "This is your own church. Check in from Church Life.", "SAME_CHURCH");
    const { churchId, service } = await serviceForQr({ serviceId: req.body?.serviceId, churchId: req.body?.churchId, campusId: req.body?.campusId });
    if (String(person.church_id || "") === churchId) throw fail(409, "This is your own church's service. Check in from Church Life.", "SAME_CHURCH");
    const allowContact = req.body?.allowContact === true || req.body?.allowContact === "true";
    const result = await checkIn({ churchId, service, person, method: "QR", allowContact, actorId: null });
    if (!result.idempotent) {
      await db.none(
        `insert into visiting_checkin_requests (church_id, service_id, member_pk, method, status, allow_contact, visitor_member_pk, checkin_id, responded_at)
         values ($1, $2, $3, 'SELF_QR', 'CONFIRMED', $4, $5, $6, now())`,
        [churchId, service.id, person.id, allowContact, result.visitorPk, result.checkInId]);
    }
    const church = await churchCard(churchId);
    res.status(result.idempotent ? 200 : 201).json({ ok: true, idempotent: result.idempotent, churchName: church.name, joinCode: church.joinCode, serviceName: service.serviceName || null, sharedContact: allowContact });
  }));

  /** On the web, no app: check in at the door with a name and a number. A member of this church is found by number; a
   *  member of another church gets a name-only row here and a quiet "is this you?" (as at the tablet); anyone else is
   *  added as a visitor, with the church's follow-up, and their yes to WhatsApp kept with its words. */
  const doorHits = new Map();
  function tooManyFrom(ip) {
    const now = Date.now(); const list = (doorHits.get(ip) || []).filter((t) => now - t < 10 * 60e3);
    list.push(now); doorHits.set(ip, list);
    if (doorHits.size > 5000) doorHits.clear();
    return list.length > 8;
  }
  r.post("/public/church-life/door-checkin", wrap(async (req, res) => {
    if (tooManyFrom(String(req.ip || req.headers["x-forwarded-for"] || "?"))) throw fail(429, "Too many check-ins from this phone. Ask an usher at the door.");
    const b = req.body || {};
    const { churchId, service } = await serviceForQr({ serviceId: b.serviceId, churchId: b.churchId, campusId: b.campusId });
    const fullName = String(b.fullName || "").replace(/\s+/g, " ").trim().slice(0, 120);
    const tail = phoneTail(b.phone);
    if (!tail) throw fail(400, "Type your cellphone number.");
    const phone = `0${tail}`;
    const asMember = String(b.attendeeType || "").toUpperCase() === "MEMBER";
    // someone of this church with this number: a member, or a visitor who came before
    const here = await db.oneOrNone(
      `select * from members where church_id = $1 and deleted_at is null and upper(coalesce(account_type, '')) not in ('DEVICE', 'OFFICE')
         and right(regexp_replace(coalesce(phone, ''), '\\D', '', 'g'), 9) = $2 order by created_at limit 1`, [churchId, tail]);
    if (!here && asMember) throw fail(404, "That number is not on the church's members list. Check it, or check in as a visitor.", "NOT_A_MEMBER");
    if (!here && fullName.length < 2) throw fail(400, "Type your name.");
    let subject = here; let kind = here ? "MEMBER" : "VISITOR"; let created = false;
    if (here) {
      const tags = await db.oneOrNone(`select ministry_tags from church_member_profiles where member_pk = $1 and church_id = $2`, [here.id, churchId]);
      if ((tags?.ministry_tags || []).some((t) => /^visitors?$/i.test(String(t)))) kind = "VISITOR";
    } else {
      const elsewhere = await findPersonInAnotherChurch(churchId, phone);
      subject = elsewhere ? await linkedRowForPhone(churchId, phone) : null;
      if (!subject) {
        subject = await createChurchMemberFromImportRow({
          churchId, actorId: null, placeholderPasswordHash: await bcrypt.hash(crypto.randomUUID(), 10),
          row: {
            // a member of another church keeps their number at home; this row is linked once they say yes in the app
            memberPatch: { fullName, phone: elsewhere ? null : phone, email: null, dateOfBirth: null },
            profilePatch: { joinDate: new Date().toISOString().slice(0, 10), ministryTags: ["visitors"], profileType: "VISITOR",
              notes: elsewhere ? "Checked in with the church's QR code; a member of another church on Churpay." : "Checked in with the church's QR code." },
          },
        });
        created = true;
        try { await ensureChurchMemberIdentifiers(churchId); } catch (e) { if (e?.code !== "42P01" && e?.code !== "42703") throw e; }
        if (elsewhere) await askToLink({ churchId, service, visitorPk: subject.id, phone, actorId: null });
      }
    }
    const row = await db.one(
      `with inserted as (
         insert into church_checkins (church_id, campus_id, service_id, member_pk, member_id, method, checked_in_at, notes)
         values ($1, $2, $3, $4, $5, 'QR', now(), $6)
         on conflict (church_id, service_id, member_pk) do nothing returning id, false as idempotent)
       select * from inserted union all
       select id, true from church_checkins where church_id = $1 and service_id = $3 and member_pk = $4 and not exists (select 1 from inserted) limit 1`,
      [churchId, service.campusId || null, service.id, subject.id, subject.member_id || null, kind === "VISITOR" ? "Checked in with the church's QR code." : null]);
    if (!row.idempotent) await trySyncChurchAttendanceFromCheckins({ churchId, serviceId: service.id, actorId: null });
    if (kind === "VISITOR" && created) {
      await upsertVisitorIntakeFollowupFromDoorCheckIn({ churchId, campusId: service.campusId || null, serviceId: service.id, member: subject,
        visitorName: fullName, visitorPhone: subject.phone ? phone : null, sourceLabel: "the church's QR code", actorId: null })
        .catch((e) => console.error("[door-checkin] follow-up", e?.message || e));
      if ((b.keepInTouch === true || b.keepInTouch === "true") && subject.phone) {
        await recordVisitorKeepInTouch({ churchId, memberPk: subject.id, consentText: b.consentText, device: "Church QR code" })
          .catch((e) => console.error("[door-checkin] keep in touch", e?.message || e));
      }
    }
    const church = await churchCard(churchId);
    res.status(row.idempotent ? 200 : 201).json({ ok: true, idempotent: row.idempotent, kind, firstName: firstName(subject.full_name || fullName),
      churchName: church.name, serviceName: service.serviceName || null, giveUrl: church.giveUrl, appUrl: church.appUrl });
  }));

  r.visiting = { ask, askToLink, findPersonInAnotherChurch, linkedRowForPhone, loadPerson, loadOpenService };
  return r;
}
