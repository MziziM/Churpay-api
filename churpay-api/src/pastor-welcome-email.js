// A pastor's own profile is made by Churpay when their church is approved, with a password nobody knows. Nothing told
// the pastor, so they could not sign in (founder 2026-11-21: "why pastor at The saint cant login?" ... "please do coz
// the pastor cant login now"). They are now emailed a link to choose their password. Signing up cannot take the profile
// over, on purpose: anyone who knew the pastor's phone could then sign up as the pastor. The link proves the inbox.
import { createVerificationChallenge } from "./email-verification.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { sendEmail } from "./email-delivery.js";

export const PASTOR_SET_PASSWORD_DAYS = 7;

function publicBase() {
  return String(process.env.PUBLIC_BASE_URL || process.env.API_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
}

/** the link the email carries: the portal's sign-in page, which asks for the new password (public/admin/app.js) */
export function pastorSetPasswordLink(email, token, base = publicBase()) {
  return `${base}/admin/?churchLogin=${encodeURIComponent(email)}&setToken=${encodeURIComponent(token)}&own=1`;
}

/** the words of the email */
export function pastorWelcomeParts({ pastorName, churchName, email, link }) {
  const first = String(pastorName || "").trim().split(/\s+/)[0] || "Pastor";
  const church = String(churchName || "your church").trim();
  return {
    subject: `Your pastor profile at ${church} is ready`,
    recipientName: first,
    headline: "Choose your password",
    intro: `${church} is on Churpay, and your own pastor profile is ready. Choose a password to sign in to the Churpay app and the admin portal.`,
    statusPill: "Pastor profile",
    details: [["Church", church], ["Sign in with", email]],
    notes: [
      `The link works for ${PASTOR_SET_PASSWORD_DAYS} days and only once. After that, press Forgot password on the sign-in screen.`,
      "If you did not expect this email, ignore it.",
    ],
    actionLabel: "Choose my password",
    actionUrl: link,
    webBaseUrl: publicBase(),
  };
}

/** Is this a pastor who has never signed in? Only they are written to. */
export function pastorNeedsWelcome(row) {
  if (!row || row.deleted_at) return { ok: false, why: "Not found" };
  if (String(row.role || "").toLowerCase() !== "pastor") return { ok: false, why: "Not a pastor" };
  if (["DEVICE", "OFFICE"].includes(String(row.account_type || "").toUpperCase())) return { ok: false, why: "A church login, not a person" };
  if (!String(row.email || "").trim()) return { ok: false, why: "No email on the profile" };
  // "Has signed in" is read from what only a person does: claiming the profile, accepting the terms, choosing a
  // password, or being active after the day the profile was made. last_active_at alone proves nothing: the database
  // fills it in when the row is made.
  const made = row.created_at ? new Date(row.created_at).getTime() : 0;
  const active = row.last_active_at ? new Date(row.last_active_at).getTime() : 0;
  const activeLater = Boolean(active && made && active - made > 5 * 60 * 1000) || Boolean(active && !made);
  if (row.profile_claimed_at || row.terms_accepted_at || row.password_reset_used_at || activeLater) return { ok: false, why: "Has signed in before" };
  return { ok: true, why: "" };
}

/**
 * The pastor's email from the church's sign-up form, when their own profile has none. At approval the profile is made
 * without the email if the church's sign-in holds it; once the sign-in moves to another address the email is free, and
 * nothing gave it to the pastor (founder 2026-11-27, Faith Tabernacle: "when pastor regiter on sign uo form we add
 * their email it is there"). Only when the church has one pastor without an email, and nobody else holds the address.
 * Reads only. Returns { email, why }.
 */
export async function pastorSignupEmail(db, memberId) {
  const row = await db.oneOrNone(
    `select m.id, m.church_id, m.email, lower(nullif(trim(c.pastor_email), '')) as signup_email
       from members m join churches c on c.id = m.church_id
      where m.id = $1 and m.deleted_at is null and lower(coalesce(m.role, '')) = 'pastor'
        and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')`, [memberId]);
  if (!row) return { email: null, why: "Not found" };
  if (String(row.email || "").trim()) return { email: null, why: "The profile has an email" };
  if (!row.signup_email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(row.signup_email)) return { email: null, why: "No pastor email on the church's sign-up" };
  const others = await db.one(
    `select count(*)::int as n from members
      where church_id = $1 and id <> $2 and deleted_at is null and lower(coalesce(role, '')) = 'pastor'
        and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE') and coalesce(trim(email), '') = ''`, [row.church_id, row.id]);
  if (others.n > 0) return { email: null, why: "More than one pastor here has no email" };
  const holder = await db.oneOrNone(
    `select m.full_name, m.account_type from members m where lower(m.email) = $1 or lower(coalesce(to_jsonb(m)->>'pending_email', '')) = $1 limit 1`, [row.signup_email]);
  if (holder) return { email: null, why: `The sign-up email is still used by ${holder.full_name}` };
  return { email: row.signup_email, why: "" };
}

/** Sends the email to one pastor. Returns { sent, why, to }. Never throws for a pastor it should not write to. */
export async function sendPastorWelcome(db, memberId, { send = sendEmail } = {}) {
  const fromSignup = await pastorSignupEmail(db, memberId).catch(() => ({ email: null }));
  if (fromSignup.email) {
    try { await db.none("update members set email = $2, updated_at = now() where id = $1 and coalesce(trim(email), '') = ''", [memberId, fromSignup.email]); }
    catch (err) { if (err?.code !== "23505") throw err; }
  }
  const row = await db.oneOrNone(
    `select m.id, m.full_name, m.email, m.role, m.account_type, m.deleted_at,
            to_jsonb(m)->>'profile_claimed_at' as profile_claimed_at, to_jsonb(m)->>'last_active_at' as last_active_at,
            to_jsonb(m)->>'terms_accepted_at' as terms_accepted_at, to_jsonb(m)->>'password_reset_used_at' as password_reset_used_at,
            m.created_at, c.name as church_name
       from members m left join churches c on c.id = m.church_id where m.id = $1`, [memberId]);
  const need = pastorNeedsWelcome(row);
  if (!need.ok) return { sent: false, why: need.why, to: row?.email || null };
  const challenge = createVerificationChallenge();
  const expiresAt = new Date(Date.now() + PASTOR_SET_PASSWORD_DAYS * 864e5);
  await db.none(
    `update members set password_reset_token_hash = $2, password_reset_code_hash = $3, password_reset_expires_at = $4,
            password_reset_sent_at = now(), password_reset_used_at = null, password_reset_attempts = 0, updated_at = now()
      where id = $1`,
    [row.id, challenge.tokenHash, challenge.codeHash, expiresAt]
  );
  const email = String(row.email).trim().toLowerCase();
  const mail = buildBrandedInfoEmail(pastorWelcomeParts({ pastorName: row.full_name, churchName: row.church_name, email, link: pastorSetPasswordLink(email, challenge.token) }));
  await send({ to: email, ...mail });
  return { sent: true, why: "", to: email };
}
