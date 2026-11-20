// The sign-up form confirms the admin's email with a code before the application can be sent (founder 2026-11-20).
// Before this the application was saved first and the code emailed afterwards, so a mistyped or dead address left a
// church stuck with an application nobody could approve, and no way to fix the address themselves.
//
//   startEmailCheck   a new 6-digit code for this email (30 s between sends, 6 sends an hour)
//   confirmEmailCheck the code typed back: 5 tries per code; success returns a proof, valid for 24 hours
//   hasEmailProof     the application's POST checks the proof belongs to the email it carries
//
// Only hashes are stored. The proof is tied to one email: change the email in the form and it must be confirmed again.
import crypto from "node:crypto";
import { hashVerificationValue } from "./email-verification.js";

export const EMAIL_CODE_TTL_MS = 15 * 60 * 1000;
export const EMAIL_PROOF_TTL_MS = 24 * 60 * 60 * 1000;
export const EMAIL_CODE_GAP_MS = 30 * 1000;
export const EMAIL_CODE_SENDS_PER_HOUR = 6;
export const EMAIL_CODE_TRIES = 5;

const key = (email) => String(email || "").trim().toLowerCase();
const fail = (status, message, code) => Object.assign(new Error(message), { status, code });

export function makeEmailCode(pick = () => crypto.randomInt(0, 1000000)) {
  return String(Math.trunc(Number(pick())) % 1000000).padStart(6, "0");
}

// What the next send is allowed to do, from the row as it stands. Pure.
export function sendAllowance(row, now = Date.now()) {
  if (!row) return { ok: true, sends: 1, windowStartedAt: new Date(now) };
  const last = row.last_sent_at ? new Date(row.last_sent_at).getTime() : 0;
  if (last && now - last < EMAIL_CODE_GAP_MS) {
    return { ok: false, waitSeconds: Math.ceil((EMAIL_CODE_GAP_MS - (now - last)) / 1000), reason: "gap" };
  }
  const started = row.window_started_at ? new Date(row.window_started_at).getTime() : 0;
  const inWindow = started && now - started < 60 * 60 * 1000;
  const sends = inWindow ? Number(row.sends || 0) + 1 : 1;
  if (sends > EMAIL_CODE_SENDS_PER_HOUR) return { ok: false, reason: "hour" };
  return { ok: true, sends, windowStartedAt: inWindow ? new Date(started) : new Date(now) };
}

export async function startEmailCheck(db, email, { now = Date.now(), pick } = {}) {
  const address = key(email);
  if (!address) throw fail(400, "Type a valid email address.", "EMAIL_INVALID");
  const row = await db.oneOrNone("select * from onboarding_email_checks where email = $1", [address]);
  const allowance = sendAllowance(row, now);
  if (!allowance.ok) {
    throw allowance.reason === "gap"
      ? fail(429, `We just sent a code. Wait ${allowance.waitSeconds} seconds, then ask again.`, "EMAIL_CODE_WAIT")
      : fail(429, "Too many codes were asked for this email. Try again in an hour.", "EMAIL_CODE_LIMIT");
  }
  const code = makeEmailCode(pick);
  const expiresAt = new Date(now + EMAIL_CODE_TTL_MS);
  await db.none(
    `insert into onboarding_email_checks (email, code_hash, code_expires_at, attempts, sends, window_started_at, last_sent_at, proof_hash, proof_expires_at, confirmed_at, updated_at)
     values ($1, $2, $3, 0, $4, $5, $6, null, null, null, now())
     on conflict (email) do update set code_hash = excluded.code_hash, code_expires_at = excluded.code_expires_at, attempts = 0,
       sends = excluded.sends, window_started_at = excluded.window_started_at, last_sent_at = excluded.last_sent_at,
       proof_hash = null, proof_expires_at = null, confirmed_at = null, updated_at = now()`,
    [address, hashVerificationValue(code), expiresAt, allowance.sends, allowance.windowStartedAt, new Date(now)]
  );
  return { email: address, code, expiresAt };
}

export async function confirmEmailCheck(db, email, code, { now = Date.now() } = {}) {
  const address = key(email);
  const typed = String(code || "").replace(/\D+/g, "");
  if (!address || typed.length !== 6) throw fail(400, "Type the 6-digit code from the email.", "EMAIL_CODE_INVALID");
  const row = await db.oneOrNone("select * from onboarding_email_checks where email = $1", [address]);
  if (!row || !row.code_hash) throw fail(400, "Ask for a new code.", "EMAIL_CODE_NONE");
  if (new Date(row.code_expires_at).getTime() < now) throw fail(400, "That code has expired. Ask for a new one.", "EMAIL_CODE_EXPIRED");
  if (Number(row.attempts || 0) >= EMAIL_CODE_TRIES) throw fail(429, "Too many wrong codes. Ask for a new one.", "EMAIL_CODE_TRIES");
  if (hashVerificationValue(typed) !== row.code_hash) {
    await db.none("update onboarding_email_checks set attempts = attempts + 1, updated_at = now() where email = $1", [address]);
    throw fail(400, "That code is not right.", "EMAIL_CODE_WRONG");
  }
  const proof = crypto.randomBytes(24).toString("hex");
  const proofExpiresAt = new Date(now + EMAIL_PROOF_TTL_MS);
  await db.none(
    `update onboarding_email_checks set code_hash = null, code_expires_at = null, attempts = 0, proof_hash = $2,
       proof_expires_at = $3, confirmed_at = now(), updated_at = now() where email = $1`,
    [address, hashVerificationValue(proof), proofExpiresAt]
  );
  return { email: address, proof, proofExpiresAt };
}

export async function hasEmailProof(db, email, proof, { now = Date.now() } = {}) {
  const address = key(email);
  const token = String(proof || "").trim();
  if (!address || !/^[a-f0-9]{48}$/.test(token)) return false;
  const row = await db.oneOrNone("select proof_hash, proof_expires_at from onboarding_email_checks where email = $1", [address]).catch((err) => {
    if (err?.code === "42P01") return null; // table not made yet
    throw err;
  });
  if (!row?.proof_hash || !row.proof_expires_at) return false;
  if (new Date(row.proof_expires_at).getTime() < now) return false;
  return hashVerificationValue(token) === row.proof_hash;
}
