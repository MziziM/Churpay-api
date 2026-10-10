// Testimonies (founder 2026-09-29: "add testimony tab on serve so that it can be part of service plan so member can
// send churches their testimonies and when they want to share a calendar that shows if that sunday is taken … and
// churches can also approve testimony or decline"). A member writes one and may ask for a service; each service takes
// one testimony (a pending request holds it). The church approves (it joins that service's running order as a
// Testimony item) or declines with a reason; the member is told in the app either way.
import express from "express";
import { createNotification } from "./notifications.js";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const HORIZON_DAYS = 120;
const fail = (status, message) => Object.assign(new Error(message), { status });
const text = (v, max) => {
  const s = String(v ?? "").trim();
  return s ? s.slice(0, max) : null;
};
const firstName = (n) => String(n || "").trim().split(/\s+/)[0] || "";
// a recording from the app: base64 (a data URL or bare), an audio type, up to 6 MB and 5 minutes
const AUDIO_MIME = /^audio\/(mp4|m4a|aac|x-m4a|mpeg|mp3|webm|ogg|wav|x-wav|3gpp|amr|x-caf)$/i;
function sniffAudio(b) {
  const head4 = b.subarray(0, 4).toString("latin1"), brand = b.subarray(8, 12).toString("latin1");
  if (b.subarray(4, 8).toString("latin1") === "ftyp") return /^3g/.test(brand) ? "audio/3gpp" : "audio/mp4";
  if (head4 === "OggS") return "audio/ogg";
  if (b.subarray(0, 4).toString("hex") === "1a45dfa3") return "audio/webm";
  if (head4 === "RIFF") return "audio/wav";
  if (b.subarray(0, 3).toString("latin1") === "ID3" || (b[0] === 0xff && (b[1] & 0xe0) === 0xe0)) return "audio/mpeg";
  if (head4 === "caff") return "audio/x-caf";
  if (b.subarray(0, 5).toString("latin1") === "#!AMR") return "audio/amr";
  return null;
}
function readAudio(a) {
  if (!a || typeof a !== "object") return null;
  const raw = String(a.base64 || a.dataUrl || a.data || "").trim();
  if (!raw) return null;
  const m = raw.match(/^data:([^;]+);base64,(.*)$/s);
  const mime = String(a.mime || (m ? m[1] : "") || "audio/mp4").toLowerCase();
  if (!AUDIO_MIME.test(mime)) throw fail(400, "That recording type is not supported.");
  let bytes;
  try { bytes = Buffer.from(m ? m[2] : raw, "base64"); } catch { throw fail(400, "The recording could not be read."); }
  if (!bytes.length) throw fail(400, "The recording is empty.");
  // the bytes say what the file is, whatever the phone called it (an Android 3GP/AMR file arrived as "audio/mp4")
  const sniffed = sniffAudio(bytes);
  if (sniffed) a.mime = sniffed;
  if (bytes.length > 6 * 1024 * 1024) throw fail(413, "The recording is too long. Keep it under five minutes.");
  const seconds = Number(a.seconds);
  const finalMime = String(a.mime || mime).toLowerCase();
  return { mime: finalMime, bytes, seconds: Number.isFinite(seconds) && seconds > 0 ? Math.min(600, Math.round(seconds)) : null };
}

function serialize(r) {
  return {
    id: r.id,
    title: r.title,
    story: r.story,
    status: r.status,
    declineReason: r.decline_reason || null,
    serviceId: r.service_id || null,
    serviceName: r.service_name || null,
    serviceDate: r.service_date ? String(r.service_date).slice(0, 10) : null,
    startsAt: r.starts_at || null,
    hasAudio: !!r.audio_mime,
    audioMime: r.audio_mime || null,
    audioSeconds: r.audio_seconds == null ? null : Number(r.audio_seconds),
    memberPk: r.member_pk,
    memberName: r.member_name || null,
    reviewedByName: r.reviewed_by_name || null,
    reviewedAt: r.reviewed_at || null,
    createdAt: r.created_at,
  };
}

// the recording itself is never in a list (it can be megabytes); hasAudio says it is there, /audio streams it
const SELECT = `select t.id, t.church_id, t.member_pk, t.title, t.story, t.service_id, t.status, t.decline_reason, t.reviewed_by, t.reviewed_at, t.created_at, t.updated_at,
  t.audio_mime, t.audio_seconds, t.audio_size, s.service_name, s.service_date, s.starts_at, m.full_name as member_name, rv.full_name as reviewed_by_name
  from church_testimonies t
  left join church_services s on s.id = t.service_id
  join members m on m.id = t.member_pk
  left join members rv on rv.id = t.reviewed_by`;

/** Upcoming services and whether each already has a testimony (pending or approved). */
async function servicesWithSlots(db, churchId, exceptTestimonyId = null) {
  return db.manyOrNone(
    `select s.id, s.service_name as "serviceName", s.service_date::text as "serviceDate", s.starts_at as "startsAt",
            exists (select 1 from church_testimonies t where t.service_id = s.id and t.status in ('PENDING','APPROVED')
                     and ($3::uuid is null or t.id <> $3::uuid)) as taken
       from church_services s
      where s.church_id = $1 and s.service_date >= (now() at time zone 'Africa/Johannesburg')::date
        and s.service_date <= (now() at time zone 'Africa/Johannesburg')::date + $2::int
      order by s.service_date, s.starts_at nulls last limit 60`,
    [churchId, HORIZON_DAYS, exceptTestimonyId]
  );
}

/** Put the approved testimony on its service's running order (once), as a five-minute Testimony item. */
async function addToRunningOrder(t, row, memberName, userId, minutes = 5) {
  if (!row.service_id) return false;
  const plan = await t.oneOrNone("select items from church_service_plans where service_id = $1 for update", [row.service_id]);
  const items = Array.isArray(plan?.items) ? plan.items : [];
  const existing = items.findIndex((x) => x && x.testimonyId === row.id);
  if (existing >= 0) {
    // already on the plan: keep its place, take the time the church gave it now
    if (Number(items[existing].durationSeconds) !== minutes * 60) {
      const next = items.map((x, i) => (i === existing ? { ...x, durationSeconds: minutes * 60 } : x));
      await t.none("update church_service_plans set items = $2::jsonb, updated_by = $3, updated_at = now(), version = version + 1 where service_id = $1", [row.service_id, JSON.stringify(next), userId]);
    }
    return false;
  }
  const item = {
    title: `Testimony · ${memberName}`,
    durationSeconds: minutes * 60,
    kind: "TESTIMONY",
    songId: null,
    key: null,
    arrangement: null,
    leader: memberName,
    notes: row.title,
    resources: [],
    illo: null,
    illoPicked: false,
    testimonyId: row.id,
  };
  // before the message when there is one, else at the end
  const at = items.findIndex((x) => x && x.kind === "MESSAGE");
  const next = at >= 0 ? [...items.slice(0, at), item, ...items.slice(at)] : [...items, item];
  await t.none(
    `insert into church_service_plans(service_id, church_id, items, updated_by) values ($1, $2, $3::jsonb, $4)
     on conflict (service_id) do update set items = excluded.items, updated_by = excluded.updated_by, updated_at = now(),
       version = church_service_plans.version + 1`,
    [row.service_id, row.church_id, JSON.stringify(next), userId]
  );
  return true;
}
async function removeFromRunningOrder(t, row, userId) {
  if (!row.service_id) return;
  const plan = await t.oneOrNone("select items from church_service_plans where service_id = $1 for update", [row.service_id]);
  const items = Array.isArray(plan?.items) ? plan.items : [];
  const next = items.filter((x) => !(x && x.testimonyId === row.id));
  if (next.length !== items.length)
    await t.none("update church_service_plans set items = $2::jsonb, updated_by = $3, updated_at = now(), version = version + 1 where service_id = $1", [row.service_id, JSON.stringify(next), userId]);
}

export function createTestimoniesRouter({ db, requireAuth, staff, permission, growth }) {
  const r = express.Router();
  const church = (req) => String(req.user?.church_id || req.user?.churchId || "");
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      if (e?.code === "23505") return res.status(409).json({ error: "Someone has just asked for that service. Choose another date." });
      if (e?.code === "42P01" || e?.code === "42703") return res.status(503).json({ error: "Testimonies are not available yet." });
      const status = e.status || 500;
      if (status === 500) console.error("[testimonies]", e?.message || e);
      res.status(status).json({ error: status === 500 ? "Could not complete this. Please retry." : e.message });
    }
  };
  const serviceIn = async (t, churchId, serviceId) => {
    if (!serviceId) return null;
    if (!UUID_RE.test(String(serviceId))) throw fail(400, "Choose a service from the list.");
    const s = await t.oneOrNone(
      "select id, service_date from church_services where id = $1 and church_id = $2 and service_date >= (now() at time zone 'Africa/Johannesburg')::date",
      [serviceId, churchId]
    );
    if (!s) throw fail(400, "That service has passed or is not in this church.");
    return s.id;
  };

  // ---------- members (Serve › Testimonies in the app) ----------
  r.get("/church-life/testimonies", requireAuth, growth, wrap(async (req, res) => {
    const c = church(req);
    if (!c) return res.json({ testimonies: [], services: [] });
    const [mine, services] = await Promise.all([
      db.manyOrNone(`${SELECT} where t.church_id = $1 and t.member_pk = $2 and t.status <> 'WITHDRAWN' order by t.created_at desc limit 30`, [c, req.user.id]),
      servicesWithSlots(db, c),
    ]);
    // the member sees which dates are free, never whose testimony holds a taken one
    res.json({ testimonies: mine.map(serialize), services });
  }));

  r.post("/church-life/testimonies", requireAuth, growth, wrap(async (req, res) => {
    const c = church(req);
    if (!c) throw fail(400, "Join a church first.");
    const title = text(req.body?.title, 140);
    const story = text(req.body?.story, 5000);
    const audio = readAudio(req.body?.audio); // a voice testimony (founder 2026-10-10); the story may then be empty
    if (!title) throw fail(400, "Give your testimony a short title.");
    if (!story && !audio) throw fail(400, "Tell the church what happened, or record it.");
    if (!req.body?.serviceId) throw fail(400, "Choose the service where you would like to share it.");
    const saved = await db.tx(async (t) => {
      const serviceId = await serviceIn(t, c, req.body?.serviceId);
      return t.one(
        `insert into church_testimonies (church_id, member_pk, title, story, service_id, audio_mime, audio_bytes, audio_seconds, audio_size)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9) returning id`,
        [c, req.user.id, title, story || "", serviceId, audio?.mime || null, audio?.bytes || null, audio?.seconds ?? null, audio ? audio.bytes.length : null]
      );
    });
    const row = await db.one(`${SELECT} where t.id = $1`, [saved.id]);
    // Tell the church office in the portal (founder 2026-09-29: "should not send to members, only the portal"): the
    // pastors and admins get it in the portal's Alerts, with no push to anyone's phone.
    const leaders = await db.manyOrNone(
      `select id from members where church_id = $1 and deleted_at is null and lower(coalesce(role, '')) in ('pastor', 'admin')`,
      [c]
    );
    for (const p of leaders) {
      if (p.id === req.user.id) continue;
      await createNotification({
        churchId: c,
        memberId: p.id,
        type: "TESTIMONY_SUBMITTED",
        title: "A new testimony",
        body: `${row.member_name || "A member"}: "${row.title}"${row.service_date ? ` · asks for ${new Date(`${String(row.service_date).slice(0, 10)}T12:00:00`).toLocaleDateString("en-ZA", { weekday: "short", day: "numeric", month: "short" }).replace(/,/g, "")}` : ""}. Accept or decline it.`,
        sendWhatsApp: false,
        sendPush: false,
        data: { kind: "testimony_review", testimonyId: row.id },
      }).catch(() => {});
    }
    res.status(201).json({ testimony: serialize(row) });
  }));

  const streamAudio = async (res, row) => {
    if (!row?.audio_bytes) throw fail(404, "No recording on this testimony.");
    res.setHeader("Content-Type", row.audio_mime || "audio/mp4");
    res.setHeader("Content-Length", String(row.audio_bytes.length));
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Cache-Control", "private, max-age=3600");
    res.setHeader("Accept-Ranges", "none");
    res.end(row.audio_bytes);
  };
  r.get("/church-life/testimonies/:id/audio", requireAuth, growth, wrap(async (req, res) => {
    const c = church(req);
    const row = await db.oneOrNone("select audio_mime, audio_bytes from church_testimonies where id = $1 and church_id = $2 and member_pk = $3",
      [UUID_RE.test(req.params.id) ? req.params.id : null, c, req.user.id]);
    await streamAudio(res, row);
  }));
  r.get("/admin/church-life/testimonies/:id/audio", staff, growth, permission("services.read"), wrap(async (req, res) => {
    const c = church(req);
    const row = await db.oneOrNone("select audio_mime, audio_bytes from church_testimonies where id = $1 and church_id = $2", [UUID_RE.test(req.params.id) ? req.params.id : null, c]);
    await streamAudio(res, row);
  }));

  r.post("/church-life/testimonies/:id/withdraw", requireAuth, growth, wrap(async (req, res) => {
    const c = church(req);
    const row = await db.oneOrNone(
      "update church_testimonies set status = 'WITHDRAWN', updated_at = now() where id = $1 and church_id = $2 and member_pk = $3 and status = 'PENDING' returning id",
      [UUID_RE.test(req.params.id) ? req.params.id : null, c, req.user.id]
    );
    if (!row) throw fail(409, "Only a testimony still waiting for the church can be withdrawn.");
    res.json({ ok: true });
  }));

  // ---------- the church (portal Church Life › Testimonies, pastors) ----------
  r.get("/admin/church-life/testimonies", staff, growth, permission("services.read"), wrap(async (req, res) => {
    const c = church(req);
    const [rows, services] = await Promise.all([
      db.manyOrNone(`${SELECT} where t.church_id = $1 and t.status <> 'WITHDRAWN' order by (t.status = 'PENDING') desc, t.created_at desc limit 200`, [c]),
      servicesWithSlots(db, c),
    ]);
    res.json({ testimonies: rows.map(serialize), services });
  }));

  r.post("/admin/church-life/testimonies/:id/approve", staff, growth, permission("services.write"), wrap(async (req, res) => {
    const c = church(req);
    const out = await db.tx(async (t) => {
      const row = await t.oneOrNone("select * from church_testimonies where id = $1 and church_id = $2 for update", [UUID_RE.test(req.params.id) ? req.params.id : null, c]);
      if (!row) throw fail(404, "Testimony not found.");
      if (row.status === "WITHDRAWN") throw fail(409, "The member withdrew this testimony.");
      // the church may move it to another service (or approve it without one: read, not shared)
      let serviceId = row.service_id;
      if (req.body && Object.prototype.hasOwnProperty.call(req.body, "serviceId")) serviceId = req.body.serviceId ? await serviceIn(t, c, req.body.serviceId) : null;
      if (row.status === "APPROVED" && row.service_id && row.service_id !== serviceId) await removeFromRunningOrder(t, row, req.user.id);
      const next = await t.one(
        "update church_testimonies set status = 'APPROVED', service_id = $3, decline_reason = null, reviewed_by = $4, reviewed_at = now(), updated_at = now() where id = $1 and church_id = $2 returning *",
        [row.id, c, serviceId, req.user.id]
      );
      const member = await t.one("select full_name from members where id = $1", [row.member_pk]);
      // the time the church gives it on the running order (founder: "time allocation"), 1 to 30 minutes, 5 by default
      const minutes = Math.min(30, Math.max(1, Math.round(Number(req.body?.minutes) || 5)));
      const added = await addToRunningOrder(t, next, member.full_name, req.user.id, minutes);
      return { next, added };
    });
    const row = await db.one(`${SELECT} where t.id = $1`, [out.next.id]);
    const when = row.service_date ? new Date(`${String(row.service_date).slice(0, 10)}T12:00:00`).toLocaleDateString("en-ZA", { weekday: "long", day: "numeric", month: "long" }) : null;
    await createNotification({
      churchId: c,
      memberId: row.member_pk,
      type: "TESTIMONY_APPROVED",
      title: "Your testimony was approved",
      body: when ? `Hi ${firstName(row.member_name)}, you will share "${row.title}" at ${row.service_name || "the service"} on ${when}.` : `Hi ${firstName(row.member_name)}, the church received "${row.title}". Thank you for sharing it.`,
      sendWhatsApp: false,
      data: { kind: "testimony", testimonyId: row.id, serviceId: row.service_id || null },
    }).catch(() => {});
    res.json({ testimony: serialize(row), addedToRunningOrder: out.added });
  }));

  r.post("/admin/church-life/testimonies/:id/decline", staff, growth, permission("services.write"), wrap(async (req, res) => {
    const c = church(req);
    const reason = text(req.body?.reason, 500);
    const next = await db.tx(async (t) => {
      const row = await t.oneOrNone("select * from church_testimonies where id = $1 and church_id = $2 for update", [UUID_RE.test(req.params.id) ? req.params.id : null, c]);
      if (!row) throw fail(404, "Testimony not found.");
      if (row.status === "WITHDRAWN") throw fail(409, "The member withdrew this testimony.");
      if (row.status === "APPROVED") await removeFromRunningOrder(t, row, req.user.id);
      return t.one(
        "update church_testimonies set status = 'DECLINED', decline_reason = $3, reviewed_by = $4, reviewed_at = now(), updated_at = now() where id = $1 and church_id = $2 returning *",
        [row.id, c, reason, req.user.id]
      );
    });
    const row = await db.one(`${SELECT} where t.id = $1`, [next.id]);
    await createNotification({
      churchId: c,
      memberId: row.member_pk,
      type: "TESTIMONY_DECLINED",
      title: "About your testimony",
      body: `Hi ${firstName(row.member_name)}, the church could not take "${row.title}" this time.${reason ? ` ${reason}` : ""}`,
      sendWhatsApp: false,
      data: { kind: "testimony", testimonyId: row.id },
    }).catch(() => {});
    res.json({ testimony: serialize(row) });
  }));

  return r;
}
