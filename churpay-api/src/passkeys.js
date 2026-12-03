// Passkeys for the portals (founder 2026-10-09: "biometric on portals and passkey").
//
// A church admin (admin portal), the owner, a rep or a staff member (owner, sales and staff portals) adds the device
// they are signed in on; from then on that device signs in with Face ID, Touch ID or Windows Hello. A passkey proves
// the device and the person at once, so the sign-in skips the emailed code. Passwords keep working beside it.
//
//   POST /api/passkeys/register/options   (signed in)  → { challengeId, options }  for navigator.credentials.create
//   POST /api/passkeys/register/verify    (signed in)  { challengeId, label, response } → { ok, passkey }
//   GET  /api/passkeys                    (signed in)  → { passkeys: [...] }   this person's devices
//   DELETE /api/passkeys/:id              (signed in)  → { ok }                removes one
//   POST /api/passkeys/login/options      { portal: "admin" | "super" } → { challengeId, options } for credentials.get
//   POST /api/passkeys/login/verify       { challengeId, response } → the same payload a password sign-in returns
import express from "express";
import jwt from "jsonwebtoken";
import {
  generateAuthenticationOptions,
  generateRegistrationOptions,
  verifyAuthenticationResponse,
  verifyRegistrationResponse,
} from "@simplewebauthn/server";
import { db } from "./db.js";
import { requireAuth, requireSuperRole, signUserToken, superSessionForEmail } from "./auth.js";
import { fetchMember, toProfile, isAdminRole, touchMemberLastActive } from "./routes.auth.js";

const isProduction = process.env.NODE_ENV === "production";
const RP_NAME = "Churpay";
// The relying party is the host the portals are served from. Browsers refuse a passkey whose rpID is not the page's
// domain (or a parent of it), so this must be api.churpay.com in production and localhost on the harness.
function rpIdFor(req) {
  const explicit = String(process.env.PASSKEY_RP_ID || "").trim();
  if (explicit) return explicit;
  if (!isProduction) return "localhost";
  try {
    return new URL(String(process.env.PUBLIC_API_BASE_URL || "https://api.churpay.com")).hostname;
  } catch {
    return "api.churpay.com";
  }
}
// The origin the browser signs over must be the page's own origin, and that page must live on the rpID host.
function expectedOriginFor(req, rpID) {
  const origin = String(req.headers.origin || "").trim();
  if (!origin) throw fail(400, "This page did not say where it is running.");
  let host;
  try {
    host = new URL(origin).hostname;
  } catch {
    throw fail(400, "Bad origin.");
  }
  if (host !== rpID && !host.endsWith(`.${rpID}`)) throw fail(400, "Passkeys only work on the portal's own address.");
  return origin;
}

function fail(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const wrap = (fn) => (req, res) =>
  fn(req, res).catch((err) => {
    if (!err?.status) console.error("[passkeys]", err?.message || err, err?.stack);
    res.status(err?.status || 500).json({ error: err?.status ? err.message : "Something went wrong with the passkey.", ...(err?.code === "ACCOUNT_CLOSED" ? { code: err.code } : {}) });
  });

// Who is asking: a super token (owner, rep, staff) or a church admin's member token. Both kinds of portal share this
// router, so the token itself says which guard applies.
const SUPER_ROLES = ["OWNER", "SUPPORT", "SALES", "ACCOUNTANT", "HR", "STANDBY"];
const superGuard = requireSuperRole(...SUPER_ROLES);
function identify(req, res, next) {
  const raw = String(req.headers.authorization || "").replace(/^Bearer\s+/i, "").trim();
  const decoded = raw ? jwt.decode(raw) : null;
  if (decoded && (decoded.role === "super" || decoded.role === "super_admin") && !decoded.id) {
    return superGuard(req, res, () => {
      const email = String(req.superAdmin?.email || "").toLowerCase().trim();
      req.passkeySubject = { kind: "SUPER", id: email, portal: "super", userName: email, displayName: email };
      next();
    });
  }
  return requireAuth(req, res, async () => {
    if (!isAdminRole(req.user?.role)) return res.status(403).json({ error: "Passkeys are for portal sign-ins." });
    const member = await fetchMember(req.user.id).catch(() => null);
    if (!member) return res.status(401).json({ error: "Unauthorized" });
    const userName = member.email || member.phone || member.username || String(member.id);
    req.passkeySubject = { kind: "MEMBER", id: String(member.id), portal: "admin", userName, displayName: member.full_name || userName };
    next();
  });
}

// A few sign-in attempts a minute per address: a passkey challenge is single-use and short-lived, this just stops noise.
const attempts = new Map();
function throttle(req, res, next) {
  const key = String(req.ip || req.headers["x-forwarded-for"] || "?");
  const now = Date.now();
  const slot = attempts.get(key) || { start: now, n: 0 };
  if (now - slot.start > 60000) { slot.start = now; slot.n = 0; }
  slot.n += 1;
  attempts.set(key, slot);
  if (attempts.size > 5000) attempts.clear();
  if (slot.n > 20) return res.status(429).json({ error: "Too many attempts. Try again in a minute." });
  next();
}

function publicRow(r) {
  return {
    id: r.id, label: r.label || "", deviceType: r.device_type || null, backedUp: !!r.backed_up,
    createdAt: r.created_at, lastUsedAt: r.last_used_at,
  };
}

async function liveCredentials(subject) {
  return db.manyOrNone(
    `select id, credential_id, public_key, counter, transports, device_type, backed_up, label, created_at, last_used_at
       from passkeys where subject_kind = $1 and subject_id = $2 and revoked_at is null order by created_at`,
    [subject.kind, subject.id]
  );
}

async function takeChallenge(id, kind) {
  if (!UUID_RE.test(String(id || ""))) throw fail(400, "Start again.");
  const row = await db.oneOrNone(
    `update passkey_challenges set used_at = now() where id = $1 and kind = $2 and used_at is null and expires_at > now() returning *`,
    [id, kind]
  );
  if (!row) throw fail(400, "That passkey request has expired. Try again.");
  return row;
}

export function createPasskeysRouter() {
  const router = express.Router();
  router.use(express.json({ limit: "64kb" }));

  router.post("/register/options", identify, wrap(async (req, res) => {
    const subject = req.passkeySubject;
    const rpID = rpIdFor(req);
    const existing = await liveCredentials(subject);
    const options = await generateRegistrationOptions({
      rpName: RP_NAME,
      rpID,
      userName: subject.userName,
      userDisplayName: subject.displayName,
      attestationType: "none",
      excludeCredentials: existing.map((c) => ({ id: c.credential_id, transports: c.transports || [] })),
      // a discoverable key with the person verified: the sign-in page needs no email typed, and the device asks for
      // the face, finger or PIN every time
      authenticatorSelection: { residentKey: "required", userVerification: "required" },
    });
    const challenge = await db.one(
      `insert into passkey_challenges (kind, portal, subject_kind, subject_id, challenge) values ('REGISTER', $1, $2, $3, $4) returning id`,
      [subject.portal, subject.kind, subject.id, options.challenge]
    );
    res.json({ challengeId: challenge.id, options });
  }));

  router.post("/register/verify", identify, wrap(async (req, res) => {
    const subject = req.passkeySubject;
    const rpID = rpIdFor(req);
    const challenge = await takeChallenge(req.body?.challengeId, "REGISTER");
    if (challenge.subject_kind !== subject.kind || challenge.subject_id !== subject.id) throw fail(400, "Start again.");
    let verification;
    try {
      verification = await verifyRegistrationResponse({
        response: req.body?.response,
        expectedChallenge: challenge.challenge,
        expectedOrigin: expectedOriginFor(req, rpID),
        expectedRPID: rpID,
        requireUserVerification: true,
      });
    } catch (err) {
      throw fail(400, `The device did not finish the passkey: ${err?.message || err}`);
    }
    if (!verification.verified || !verification.registrationInfo) throw fail(400, "The passkey could not be verified.");
    const { credential, credentialDeviceType, credentialBackedUp } = verification.registrationInfo;
    const label = String(req.body?.label || "").trim().slice(0, 80) || null;
    const row = await db.one(
      `insert into passkeys (subject_kind, subject_id, credential_id, public_key, counter, transports, device_type, backed_up, label, user_agent)
       values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       on conflict (credential_id) do update set revoked_at = null, subject_kind = excluded.subject_kind, subject_id = excluded.subject_id,
         public_key = excluded.public_key, counter = excluded.counter, label = coalesce(excluded.label, passkeys.label)
       returning *`,
      [subject.kind, subject.id, credential.id, Buffer.from(credential.publicKey), Number(credential.counter || 0),
        credential.transports || [], credentialDeviceType || null, !!credentialBackedUp, label, String(req.headers["user-agent"] || "").slice(0, 300) || null]
    );
    res.status(201).json({ ok: true, passkey: publicRow(row) });
  }));

  router.get("/", identify, wrap(async (req, res) => {
    const rows = await liveCredentials(req.passkeySubject);
    res.json({ passkeys: rows.map(publicRow) });
  }));

  router.delete("/:id", identify, wrap(async (req, res) => {
    if (!UUID_RE.test(String(req.params.id || ""))) throw fail(404, "Passkey not found.");
    const subject = req.passkeySubject;
    const row = await db.oneOrNone(
      `update passkeys set revoked_at = now() where id = $1 and subject_kind = $2 and subject_id = $3 and revoked_at is null returning id`,
      [req.params.id, subject.kind, subject.id]
    );
    if (!row) throw fail(404, "Passkey not found.");
    res.json({ ok: true });
  }));

  router.post("/login/options", throttle, wrap(async (req, res) => {
    const portal = req.body?.portal === "super" ? "super" : "admin";
    const rpID = rpIdFor(req);
    const options = await generateAuthenticationOptions({ rpID, userVerification: "required" });
    const challenge = await db.one(
      `insert into passkey_challenges (kind, portal, challenge) values ('LOGIN', $1, $2) returning id`,
      [portal, options.challenge]
    );
    res.json({ challengeId: challenge.id, options });
  }));

  router.post("/login/verify", throttle, wrap(async (req, res) => {
    const rpID = rpIdFor(req);
    const challenge = await takeChallenge(req.body?.challengeId, "LOGIN");
    const response = req.body?.response;
    const credentialId = String(response?.id || "").trim();
    if (!credentialId) throw fail(400, "No passkey was offered.");
    const stored = await db.oneOrNone(`select * from passkeys where credential_id = $1 and revoked_at is null`, [credentialId]);
    if (!stored) throw fail(401, "That passkey is not registered any more. Sign in with your password and add it again.");
    const wantKind = challenge.portal === "super" ? "SUPER" : "MEMBER";
    if (stored.subject_kind !== wantKind) throw fail(401, challenge.portal === "super" ? "That passkey belongs to a church admin sign-in. Use the admin portal." : "That passkey belongs to a Churpay team sign-in. Use churpay.com/super/login.");
    let verification;
    try {
      verification = await verifyAuthenticationResponse({
        response,
        expectedChallenge: challenge.challenge,
        expectedOrigin: expectedOriginFor(req, rpID),
        expectedRPID: rpID,
        requireUserVerification: true,
        credential: {
          id: stored.credential_id,
          publicKey: new Uint8Array(stored.public_key),
          counter: Number(stored.counter || 0),
          transports: stored.transports || [],
        },
      });
    } catch (err) {
      throw fail(401, `The passkey did not verify: ${err?.message || err}`);
    }
    if (!verification.verified) throw fail(401, "The passkey did not verify.");
    await db.none(`update passkeys set counter = $2, last_used_at = now() where id = $1`, [stored.id, Number(verification.authenticationInfo?.newCounter || 0)]);

    if (stored.subject_kind === "SUPER") {
      const session = await superSessionForEmail(stored.subject_id);
      if (!session.ok) return res.status(session.status || 401).json({ error: session.error });
      return res.json({ ok: true, token: session.token, profile: session.profile, viaPasskey: true });
    }
    const member = await fetchMember(stored.subject_id).catch(() => null);
    if (!member || member.deleted_at) throw fail(401, "This sign-in is no longer active.");
    if (!isAdminRole(member.role)) throw fail(403, "Admin login required");
    await touchMemberLastActive(member.id);
    const profile = toProfile(member);
    const token = await signUserToken(member);
    return res.json({ ok: true, token, profile, member: profile, viaPasskey: true });
  }));

  return router;
}
