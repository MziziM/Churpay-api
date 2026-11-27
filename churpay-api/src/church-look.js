// The church's own look in the member app (founder 2026-10-27: "yes build all"): a cover photo across the top of
// member Home, one welcome line, and the church's links (watch live, website, Facebook, Instagram, YouTube). The
// logo stays where it is (churches.logo_url). Pictures are data URLs kept out of every list query and served by
// their own public image routes, so the app loads them like any picture.
import express from "express";

export const LOOK_LINK_KINDS = Object.freeze(["live", "website", "facebook", "instagram", "youtube"]);
const LINK_LABELS = { live: "Watch live", website: "Website", facebook: "Facebook", instagram: "Instagram", youtube: "YouTube" };
export const LOOK_IMAGE_MAX_LENGTH = 1_600_000; // about 1,2 MB of picture; the portal shrinks photos before sending

const fail = (status, message) => Object.assign(new Error(message), { status });

export function cleanLookLink(value) {
  const raw = String(value || "").trim();
  if (!raw) return null;
  const withScheme = /^https?:\/\//i.test(raw) ? raw : `https://${raw}`;
  try {
    const url = new URL(withScheme);
    if (!/^https?:$/.test(url.protocol) || !url.hostname.includes(".")) return null;
    return url.toString().slice(0, 400);
  } catch {
    return null;
  }
}

export function cleanImageDataUrl(value, max = LOOK_IMAGE_MAX_LENGTH) {
  const raw = String(value || "").trim();
  if (!/^data:image\/(jpeg|jpg|png|webp);base64,[A-Za-z0-9+/=\s]+$/i.test(raw)) throw fail(400, "Use a JPG, PNG or WebP picture.");
  if (raw.length > max) throw fail(413, "That picture is too large. Use one under 1 MB.");
  // the label alone proves nothing: a text file called a JPG was saved as a poster (2026-11-27 break test)
  if (!looksLikePicture(raw)) throw fail(400, "Use a JPG, PNG or WebP picture.");
  return raw;
}

/** The first bytes say what a file is: JPEG FF D8 FF, PNG 89 50 4E 47, WebP RIFF....WEBP. */
export function looksLikePicture(dataUrl) {
  const text = String(dataUrl || "");
  const b64 = text.slice(text.indexOf(",") + 1).replace(/\s+/g, "").slice(0, 24);
  const head = Buffer.from(b64, "base64");
  if (head.length < 12) return false;
  if (head[0] === 0xff && head[1] === 0xd8 && head[2] === 0xff) return true;
  if (head[0] === 0x89 && head[1] === 0x50 && head[2] === 0x4e && head[3] === 0x47) return true;
  return head.toString("latin1", 0, 4) === "RIFF" && head.toString("latin1", 8, 12) === "WEBP";
}

export function parseImageDataUrl(value) {
  const m = /^data:(image\/(?:jpeg|jpg|png|webp));base64,(.+)$/is.exec(String(value || ""));
  if (!m) return null;
  return { mimeType: m[1].toLowerCase().replace("jpg", "jpeg"), buffer: Buffer.from(m[2].replace(/\s+/g, ""), "base64") };
}

// The sign-up form's optional cover photo and welcome line (2026-10-28). A bad picture is refused like in the portal.
export function cleanOnboardingLook(body = {}) {
  const rawCover = String(body.churchCoverPhoto || "").trim();
  const cover = rawCover ? cleanImageDataUrl(rawCover) : null;
  const welcome = String(body.welcomeLine || "").trim().replace(/\s+/g, " ").slice(0, 140) || null;
  const f = body.churchCoverFocus && typeof body.churchCoverFocus === "object" ? body.churchCoverFocus : {};
  return { cover, welcome, focus: cover ? { x: focusPct(f.x), y: focusPct(f.y) } : null };
}

// At approval: the new church starts with what it gave on the form.
export async function applyOnboardingLook(db, churchId, { cover, welcome, focus } = {}) {
  if (!cover && !welcome) return false;
  await db.none(
    `insert into church_looks (church_id, cover_data_url, cover_updated_at, cover_focus_x, cover_focus_y, welcome_line, updated_at)
     values ($1, $2, $3, $4, $5, $6, now())
     on conflict (church_id) do update set
       cover_data_url = coalesce(church_looks.cover_data_url, excluded.cover_data_url),
       cover_focus_x = case when church_looks.cover_data_url is null then excluded.cover_focus_x else church_looks.cover_focus_x end,
       cover_focus_y = case when church_looks.cover_data_url is null then excluded.cover_focus_y else church_looks.cover_focus_y end,
       cover_updated_at = coalesce(church_looks.cover_updated_at, excluded.cover_updated_at),
       welcome_line = coalesce(church_looks.welcome_line, excluded.welcome_line), updated_at = now()`,
    [churchId, cover || null, cover ? new Date() : null, focusPct(focus?.x), focusPct(focus?.y), welcome || null]
  );
  return true;
}

const publicBase = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");

// where the cover photo is held: percent across and down, 50/50 = the middle
export function focusPct(value) {
  const n = Math.round(Number(value));
  return Number.isFinite(n) && value !== null && value !== "" ? Math.min(100, Math.max(0, n)) : 50;
}

export function shapeLook(churchId, row) {
  const links = row?.links && typeof row.links === "object" ? row.links : {};
  return {
    coverUrl: row?.cover_updated_at ? `${publicBase()}/api/public/churches/${churchId}/cover-image?v=${new Date(row.cover_updated_at).getTime()}` : null,
    welcomeLine: row?.welcome_line || null,
    coverFocus: { x: focusPct(row?.cover_focus_x), y: focusPct(row?.cover_focus_y) },
    links: LOOK_LINK_KINDS.filter((k) => links[k]).map((k) => ({ kind: k, label: LINK_LABELS[k], url: links[k] })),
  };
}

export async function loadChurchLook(db, churchId) {
  const row = await db.oneOrNone("select cover_updated_at, cover_focus_x, cover_focus_y, welcome_line, links from church_looks where church_id = $1", [churchId]).catch((err) => {
    if (err?.code === "42P01") return null;
    throw err;
  });
  return shapeLook(churchId, row);
}

export function createChurchLookRouter({ db, requireStaff }) {
  const r = express.Router();
  const wrap = (fn) => async (req, res) => {
    try { await fn(req, res); } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[church-look]", e?.message || e);
      res.status(status).json({ error: status === 500 ? "Could not save the church's look. Please retry." : e.message });
    }
  };
  const office = (req) => ["admin", "super", "pastor"].includes(String(req.user?.role || "").toLowerCase());

  r.get("/admin/church-look", requireStaff, wrap(async (req, res) => {
    res.json({ ok: true, look: await loadChurchLook(db, req.user.church_id) });
  }));

  // body: cover (data URL to set, null to remove, absent to keep), welcomeLine, links { live, website, ... }
  r.put("/admin/church-look", requireStaff, wrap(async (req, res) => {
    if (!office(req)) throw fail(403, "Only the church office or the pastor can change how the app looks.");
    const churchId = req.user.church_id;
    const body = req.body || {};
    const current = await db.oneOrNone("select * from church_looks where church_id = $1", [churchId]);
    const welcome = Object.hasOwn(body, "welcomeLine") ? (String(body.welcomeLine || "").trim().replace(/\s+/g, " ").slice(0, 140) || null) : (current?.welcome_line || null);
    const links = { ...(current?.links || {}) };
    if (body.links && typeof body.links === "object") {
      for (const kind of LOOK_LINK_KINDS) {
        if (!Object.hasOwn(body.links, kind)) continue;
        const raw = String(body.links[kind] || "").trim();
        const clean = cleanLookLink(raw);
        if (raw && !clean) throw fail(400, `The ${LINK_LABELS[kind]} link is not a web address.`);
        if (clean) links[kind] = clean; else delete links[kind];
      }
    }
    let cover = current?.cover_data_url || null;
    let coverAt = current?.cover_updated_at || null;
    if (Object.hasOwn(body, "cover")) {
      if (body.cover === null || body.cover === "") { cover = null; coverAt = null; }
      else { cover = cleanImageDataUrl(body.cover); coverAt = new Date(); }
    }
    // coverFocus { x, y } in percent: where the photo is held (absent keeps it; a new or removed photo starts in the middle)
    const focus = body.coverFocus && typeof body.coverFocus === "object"
      ? { x: focusPct(body.coverFocus.x), y: focusPct(body.coverFocus.y) }
      : Object.hasOwn(body, "cover") ? { x: 50, y: 50 } : { x: focusPct(current?.cover_focus_x), y: focusPct(current?.cover_focus_y) };
    const row = await db.one(
      `insert into church_looks (church_id, cover_data_url, cover_updated_at, cover_focus_x, cover_focus_y, welcome_line, links, updated_by, updated_at)
       values ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, now())
       on conflict (church_id) do update set cover_data_url = excluded.cover_data_url, cover_updated_at = excluded.cover_updated_at,
         cover_focus_x = excluded.cover_focus_x, cover_focus_y = excluded.cover_focus_y,
         welcome_line = excluded.welcome_line, links = excluded.links, updated_by = excluded.updated_by, updated_at = now()
       returning cover_updated_at, cover_focus_x, cover_focus_y, welcome_line, links`,
      [churchId, cover, coverAt, focus.x, focus.y, welcome, JSON.stringify(links), req.user.id]
    );
    res.json({ ok: true, look: shapeLook(churchId, row) });
  }));

  return r;
}

/** Public picture routes: the cover photo and a calendar activity's photo, for an active church. */
export function createChurchLookPublicRouter({ db }) {
  const r = express.Router();
  const uuid = (v) => /^[0-9a-f-]{36}$/i.test(String(v || ""));
  const send = (res, dataUrl) => {
    const image = parseImageDataUrl(dataUrl);
    if (!image?.buffer?.length) return res.status(404).send("Image not found");
    res.setHeader("Content-Type", image.mimeType);
    res.setHeader("Cache-Control", "public, max-age=86400");
    return res.status(200).send(image.buffer);
  };
  r.get("/public/churches/:churchId/cover-image", async (req, res) => {
    try {
      if (!uuid(req.params.churchId)) return res.status(404).send("Image not found");
      const row = await db.oneOrNone(
        `select l.cover_data_url from church_looks l join churches c on c.id = l.church_id and coalesce(c.active, true) where l.church_id = $1`,
        [req.params.churchId]
      );
      return send(res, row?.cover_data_url);
    } catch (err) {
      console.error("[church-look/cover-image]", err?.message || err);
      return res.status(500).send("Image unavailable");
    }
  });
  r.get("/public/forms/:formId/poster", async (req, res) => {
    try {
      if (!uuid(req.params.formId)) return res.status(404).send("Image not found");
      const row = await db.oneOrNone(
        `select p.data_url from churpay_form_posters p
           join churpay_forms f on f.id = p.form_id and f.status = 'PUBLISHED' and f.visibility = 'PUBLIC'
           join churches c on c.id = f.church_id and coalesce(c.active, true)
          where p.form_id = $1`,
        [req.params.formId]
      );
      return send(res, row?.data_url);
    } catch (err) {
      console.error("[church-look/form-poster]", err?.message || err);
      return res.status(500).send("Image unavailable");
    }
  });
  r.get("/public/church-life/services/:serviceId/poster", async (req, res) => {
    try {
      if (!uuid(req.params.serviceId)) return res.status(404).send("Image not found");
      const row = await db.oneOrNone(
        `select p.data_url from church_service_posters p
           join church_services s on s.id = p.service_id and coalesce(s.published, true)
           join churches c on c.id = s.church_id and coalesce(c.active, true)
          where p.service_id = $1`,
        [req.params.serviceId]
      );
      return send(res, row?.data_url);
    } catch (err) {
      console.error("[church-look/service-poster]", err?.message || err);
      return res.status(500).send("Image unavailable");
    }
  });
  // the poster that runs on every service of a church (church_all_services_posters)
  r.get("/public/church-life/churches/:churchId/services-poster", async (req, res) => {
    try {
      if (!uuid(req.params.churchId)) return res.status(404).send("Image not found");
      const row = await db.oneOrNone(
        `select p.data_url from church_all_services_posters p
           join churches c on c.id = p.church_id and coalesce(c.active, true)
          where p.church_id = $1`,
        [req.params.churchId]
      );
      return send(res, row?.data_url);
    } catch (err) {
      console.error("[church-look/all-services-poster]", err?.message || err);
      return res.status(500).send("Image unavailable");
    }
  });
  r.get("/public/church-life/calendar/:activityId/photo", async (req, res) => {
    try {
      if (!uuid(req.params.activityId)) return res.status(404).send("Image not found");
      const row = await db.oneOrNone(
        `select p.data_url from church_calendar_activity_photos p
           join church_calendar_activities a on a.id = p.activity_id and a.status = 'ACTIVE' and a.visible_to_members
           join churches c on c.id = a.church_id and coalesce(c.active, true)
          where p.activity_id = $1`,
        [req.params.activityId]
      );
      return send(res, row?.data_url);
    } catch (err) {
      console.error("[church-look/calendar-photo]", err?.message || err);
      return res.status(500).send("Image unavailable");
    }
  });
  return r;
}
