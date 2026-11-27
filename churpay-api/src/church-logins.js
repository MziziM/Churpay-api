// Church logins (founder 2026-10-14: 'on newlife i want to add angel as admin … she wants to use churches email as
// admin@newlife', 'small or no small we go that way'). Admin access belongs to the church, not to a person's own
// account: a login with the church's email and its own password, the access it gives, and who uses it.
//
// A church login is a members row with account_type 'OFFICE'. Everything that keeps kiosk logins out of people lists,
// counts and giving keeps it out too, and sign-in only lets it into the admin portal and the admin app (routes.auth.js).
// Nobody types a password for anyone: the church's email gets a link to set it, which also proves the church reads
// that inbox. Handing it to someone else resets the password, ends every session and removes passkeys.
import crypto from "node:crypto";
import { sendPastorWelcome } from "./pastor-welcome-email.js";
import bcrypt from "bcryptjs";
import { createVerificationChallenge } from "./email-verification.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import { sendEmail } from "./email-delivery.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
// the access a church login can give; the same names as Staff access
export const CHURCH_LOGIN_ROLES = {
  admin: "Admin · full access",
  finance: "Finance · accountant",
  pastor: "Pastor",
  secretary: "Secretary · pastors’ diaries",
  comms: "Communications",
  kids_team: "Kids team",
  connect_group_leader: "Connect group leader",
  prayer_team_lead: "Prayer team lead",
};
const SET_PASSWORD_DAYS = 3;
export const EMAIL_CHANGE_DAYS = 3;

const clean = (v, n) => String(v == null ? "" : v).replace(/\s+/g, " ").trim().slice(0, n);
const normalizeEmail = (v) => {
  const e = String(v || "").trim().toLowerCase();
  return /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(e) && e.length <= 160 ? e : "";
};
function fail(message, status = 400, code = "CHURCH_LOGIN_INVALID") {
  return Object.assign(new Error(message), { status, code });
}
function publicBase() {
  return String(process.env.PUBLIC_BASE_URL || process.env.API_BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
}

async function loadLogins(db, churchId) {
  const rows = await db.manyOrNone(
    `select m.id, m.full_name as label, m.email, lower(m.role) as role, m.login_disabled_at as "disabledAt",
            m.password_reset_sent_at as "linkSentAt", m.created_at as "createdAt",
            (m.password_reset_used_at is not null) as "passwordSet",
            m.used_by_member_pk as "usedByMemberPk", u.full_name as "usedByName",
            case when m.pending_email_expires_at > now() then m.pending_email end as "pendingEmail",
            (select h.started_at from church_login_holders h where h.login_member_pk = m.id and h.ended_at is null order by h.started_at desc limit 1) as "usedSince"
       from members m
       left join members u on u.id = m.used_by_member_pk
      where m.church_id = $1 and m.account_type = 'OFFICE' and m.deleted_at is null
      order by m.login_disabled_at nulls first, m.created_at`,
    [churchId]
  );
  // passwordSet: the person using it has opened the link and chosen a password
  return rows.map((r) => ({ ...r, roleLabel: CHURCH_LOGIN_ROLES[r.role] || r.role }));
}

/** Members who hold Admin or Finance on their own account: the portal offers to move each to a church login. */
async function loadPersonalAdmins(db, churchId) {
  return db.manyOrNone(
    `select id, full_name as "fullName", email, lower(role) as role
       from members
      where church_id = $1 and deleted_at is null and coalesce(account_type, 'PERSONAL') = 'PERSONAL'
        and lower(coalesce(role, 'member')) in ('admin', 'finance', 'accountant')
      order by full_name`,
    [churchId]
  );
}

async function sendSetPasswordLink(db, login, { churchName, usedByName, reason = "NEW" }) {
  const challenge = createVerificationChallenge();
  const expiresAt = new Date(Date.now() + SET_PASSWORD_DAYS * 864e5);
  await db.none(
    `update members set password_reset_token_hash = $2, password_reset_code_hash = $3, password_reset_expires_at = $4,
            password_reset_sent_at = now(), password_reset_used_at = null, password_reset_attempts = 0, updated_at = now()
      where id = $1`,
    [login.id, challenge.tokenHash, challenge.codeHash, expiresAt]
  );
  const link = `${publicBase()}/admin/?churchLogin=${encodeURIComponent(login.email)}&setToken=${encodeURIComponent(challenge.token)}`;
  const mail = buildBrandedInfoEmail({
    subject: `Set the password for ${login.email}`,
    recipientName: usedByName || "there",
    headline: reason === "HANDOVER" ? "This church login is now yours" : "Your church login",
    intro:
      reason === "HANDOVER"
        ? `${churchName} handed its login ${login.email} to you. Set a new password to sign in to the Churpay admin portal.`
        : `${churchName} set up ${login.email} as its Churpay admin login${usedByName ? `, for ${usedByName} to use` : ""}. Set its password to sign in.`,
    statusPill: "Church login",
    details: [
      ["Login", login.email],
      ["Church", churchName],
      ["Access", CHURCH_LOGIN_ROLES[String(login.role || "").toLowerCase()] || login.role],
    ],
    notes: [
      `The link works for ${SET_PASSWORD_DAYS} days and only once.`,
      "This login belongs to the church. Your own Churpay account stays yours for giving and the app.",
      "If you did not expect this email, ignore it.",
    ],
    actionLabel: "Set the password",
    actionUrl: link,
    webBaseUrl: publicBase(),
  });
  await sendEmail({ to: login.email, ...mail });
  return { sentAt: new Date().toISOString() };
}

// ---- changing a login's email (founder 2026-11-20) --------------------------------------------------------------
// The portal asks; the NEW address gets a link; the email changes only when that link is confirmed. So a typo never
// locks the church out (the login keeps working with the old email meanwhile), and the password stays the same.
export const hashEmailChangeToken = (token) => crypto.createHash("sha256").update(String(token || "")).digest("hex");
export const emailChangeTokenLooksRight = (token) => /^[A-Za-z0-9_-]{24,64}$/.test(String(token || ""));
export const emailChangeLink = (token) => `${publicBase()}/f/e/${token}`;

/** The email to the new address: confirm it. */
export function emailChangeAskParts({ churchName, currentEmail, newEmail, link }) {
  return {
    subject: `Confirm the new email for ${churchName}'s Churpay login`,
    recipientName: "there",
    headline: "Confirm this email",
    intro: `${churchName} wants its Churpay admin login to sign in with this address in place of ${currentEmail}.`,
    statusPill: "Church login",
    details: [["Church", churchName], ["Signs in with now", currentEmail], ["New email", newEmail]],
    notes: [
      `The link works for ${EMAIL_CHANGE_DAYS} days. Until you confirm, nothing changes.`,
      "The password stays the same.",
      "If you did not expect this email, ignore it.",
    ],
    actionLabel: "Confirm this email",
    actionUrl: link,
    webBaseUrl: publicBase(),
  };
}
/** The email to the old address once it has changed, so a change nobody asked for is seen at once. */
export function emailChangedNoticeParts({ churchName, oldEmail, newEmail }) {
  return {
    subject: `${churchName}'s Churpay login has a new email`,
    recipientName: "there",
    headline: "This address no longer signs in",
    intro: `${churchName}'s Churpay admin login now signs in with ${newEmail}. ${oldEmail} no longer signs in to the admin portal.`,
    statusPill: "Church login",
    details: [["Church", churchName], ["New email", newEmail]],
    notes: ["If your church did not ask for this, write to support@churpay.com at once."],
    webBaseUrl: publicBase(),
  };
}

/** The page the new address opens (/f/e/<token>): what will change, and the confirmation itself. No sign-in. */
export function createChurchLoginEmailPublicRouter({ db, express }) {
  const router = express.Router();
  const find = (t, token) => t.oneOrNone(
    `select m.id, m.email, m.pending_email as "newEmail", m.church_id as "churchId", c.name as "churchName"
       from members m join churches c on c.id = m.church_id
      where m.pending_email_token_hash = $1 and m.pending_email_expires_at > now()
        and m.account_type = 'OFFICE' and m.deleted_at is null`,
    [hashEmailChangeToken(token)]
  );
  const gone = (res) => res.status(404).json({ error: "This link has been used or is too old. Ask your church to change the email again." });
  router.get("/:token", async (req, res) => {
    try {
      if (!emailChangeTokenLooksRight(req.params.token)) return gone(res);
      const row = await find(db, req.params.token);
      if (!row) return gone(res);
      return res.json({ ok: true, churchName: row.churchName, currentEmail: row.email, newEmail: row.newEmail });
    } catch (err) {
      console.error("[public/church-login-email]", err?.message || err);
      return res.status(500).json({ error: "We could not open this page. Please try again." });
    }
  });
  router.post("/:token", async (req, res) => {
    try {
      if (!emailChangeTokenLooksRight(req.params.token)) return gone(res);
      const done = await db.tx(async (t) => {
        const row = await find(t, req.params.token);
        if (!row) return null;
        const taken = await t.oneOrNone("select 1 from members where lower(email) = lower($1) and id <> $2 limit 1", [row.newEmail, row.id]);
        if (taken) return { taken: true };
        await t.none(
          `update members set email = pending_email, email_verified = true, email_verified_at = now(),
                  pending_email = null, pending_email_token_hash = null, pending_email_expires_at = null, pending_email_requested_by = null, updated_at = now()
            where id = $1`,
          [row.id]
        );
        await t.none("insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,null,$2,$3,$4::jsonb)", [row.churchId, "CHURCH_LOGIN_EMAIL_CHANGED", row.id, JSON.stringify({ from: row.email, to: row.newEmail })]);
        return row;
      });
      if (!done) return gone(res);
      if (done.taken) return res.status(409).json({ error: "That email now belongs to another Churpay account. Ask your church to choose a different address." });
      try { await sendEmail({ to: done.email, ...buildBrandedInfoEmail(emailChangedNoticeParts({ churchName: done.churchName, oldEmail: done.email, newEmail: done.newEmail })) }); }
      catch (err) { console.error("[public/church-login-email] notice to the old address failed", err?.message || err); }
      // The old address may be the pastor's own, given at sign-up: it is free now, so the pastor's profile takes it
      // and the pastor is emailed the link to choose a password (founder 2026-11-27). Never in the way of the change.
      db.any(
        `select m.id from members m join churches c on c.id = m.church_id
          where m.church_id = $1 and m.deleted_at is null and lower(coalesce(m.role, '')) = 'pastor'
            and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE') and coalesce(trim(m.email), '') = ''
            and lower(nullif(trim(c.pastor_email), '')) = lower($2)`, [done.churchId, done.email])
        .then((rows) => Promise.all(rows.map((r) => sendPastorWelcome(db, r.id))))
        .then((out) => { for (const r of out) if (!r.sent) console.log("[public/church-login-email] pastor welcome not sent:", r.why); })
        .catch((err) => console.error("[public/church-login-email] pastor welcome", err?.message || err));
      return res.json({ ok: true, churchName: done.churchName, newEmail: done.newEmail });
    } catch (err) {
      if (err?.code === "23505") return res.status(409).json({ error: "That email now belongs to another Churpay account. Ask your church to choose a different address." });
      console.error("[public/church-login-email]", err?.message || err);
      return res.status(500).json({ error: "We could not save this. Please try again." });
    }
  });
  return router;
}

export function createChurchLoginsRouter({ db, express, requireAdmin, resolveChurchId }) {
  const router = express.Router();
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (err) {
      if (err?.code === "42P01" || err?.code === "42703") return res.status(503).json({ error: "Church logins are not available yet. Run migrations and retry." });
      if (err?.status >= 400 && err?.status < 500) return res.status(err.status).json({ error: err.message, code: err.code });
      console.error("[admin/church-logins]", err?.message || err, err?.stack);
      return res.status(500).json({ error: "Internal server error" });
    }
  };
  const churchOf = async (churchId) => db.one("select id, name from churches where id = $1", [churchId]);
  const memberOfChurch = async (churchId, memberPk) => {
    if (!UUID.test(String(memberPk || ""))) throw fail("Choose who uses this login.");
    const m = await db.oneOrNone(
      `select id, full_name from members where id = $1 and church_id = $2 and deleted_at is null and coalesce(account_type, 'PERSONAL') = 'PERSONAL'`,
      [memberPk, churchId]
    );
    if (!m) throw fail("That person is not a member of this church.", 404, "MEMBER_NOT_FOUND");
    return m;
  };
  const loginOf = async (churchId, id) => {
    if (!UUID.test(String(id || ""))) throw fail("Invalid login.", 400);
    const row = await db.oneOrNone(
      "select id, email, role, full_name, used_by_member_pk, login_disabled_at from members where id = $1 and church_id = $2 and account_type = 'OFFICE' and deleted_at is null",
      [id, churchId]
    );
    if (!row) throw fail("Church login not found.", 404, "CHURCH_LOGIN_NOT_FOUND");
    return row;
  };
  const audit = (t, churchId, actorId, action, entityId, details) =>
    t.none("insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,$3,$4,$5::jsonb)", [churchId, actorId || null, action, entityId, JSON.stringify(details || {})]);
  const randomHash = () => bcrypt.hash(crypto.randomBytes(24).toString("hex"), 10);
  const reply = async (res, churchId, extra = {}, status = 200) =>
    res.status(status).json({ ok: true, logins: await loadLogins(db, churchId), personalAdmins: await loadPersonalAdmins(db, churchId), roles: CHURCH_LOGIN_ROLES, ...extra });

  router.get("/admin/church-logins", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    return reply(res, churchId);
  }));

  router.post("/admin/church-logins", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const email = normalizeEmail(req.body?.email);
    if (!email) throw fail("Type the church's email address, like admin@yourchurch.org.");
    const role = String(req.body?.role || "admin").toLowerCase();
    if (!CHURCH_LOGIN_ROLES[role]) throw fail("Choose the access this login gives.");
    const user = await memberOfChurch(churchId, req.body?.usedByMemberPk);
    const church = await churchOf(churchId);
    const label = clean(req.body?.label, 80) || `${church.name} ${role === "admin" ? "admin" : CHURCH_LOGIN_ROLES[role].split(" · ")[0].toLowerCase()}`;
    const taken = await db.oneOrNone("select id, church_id, account_type from members where lower(email) = $1 limit 1", [email]);
    if (taken) {
      throw fail(
        taken.account_type === "OFFICE" && taken.church_id === churchId
          ? "This church already has a login with that email."
          : "That email already belongs to a Churpay account, maybe someone's own. Use an address only the church uses, like admin@ or office@ your church.",
        409,
        "EMAIL_TAKEN"
      );
    }
    const hash = await randomHash();
    const removePersonal = req.body?.removePersonalAccess === true;
    const login = await db.tx(async (t) => {
      const row = await t.one(
        `insert into members (church_id, full_name, email, password_hash, role, account_type, used_by_member_pk, email_verified, created_at, updated_at)
         values ($1,$2,$3,$4,$5,'OFFICE',$6,false,now(),now()) returning id, email, role, full_name`,
        [churchId, label, email, hash, role, user.id]
      );
      await t.none("insert into church_login_holders (church_id, login_member_pk, member_pk, member_name, changed_by) values ($1,$2,$3,$4,$5)", [churchId, row.id, user.id, user.full_name, req.user?.id || null]);
      // moving someone's admin access off their own account: they stay a member there (the church login is an admin, so
      // the church never loses its last admin)
      if (removePersonal) {
        await t.none(
          "update members set role = 'member', staff_title = null, updated_at = now() where id = $1 and church_id = $2 and lower(role) in ('admin','finance','accountant') and id <> $3",
          [user.id, churchId, req.user?.id || "00000000-0000-0000-0000-000000000000"]
        );
      }
      await audit(t, churchId, req.user?.id, "CHURCH_LOGIN_CREATED", row.id, { email, role, usedBy: user.full_name, removedPersonalAccess: removePersonal });
      return row;
    });
    let emailed = true;
    try {
      await sendSetPasswordLink(db, login, { churchName: church.name, usedByName: user.full_name });
    } catch (err) {
      emailed = false;
      console.error("[admin/church-logins] set-password email failed", err?.message || err);
    }
    return reply(res, churchId, { created: { id: login.id, email }, emailed }, 201);
  }));

  // change the access, or hand the login to someone else (new password, every session ends, passkeys removed)
  router.patch("/admin/church-logins/:id", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const login = await loginOf(churchId, req.params.id);
    const church = await churchOf(churchId);
    const changes = {};
    if (req.body?.role !== undefined) {
      const role = String(req.body.role || "").toLowerCase();
      if (!CHURCH_LOGIN_ROLES[role]) throw fail("Choose the access this login gives.");
      if (String(req.user?.id || "") === String(login.id) && role !== String(login.role).toLowerCase()) {
        throw fail("You cannot change the access of the login you are signed in with.", 409, "SELF");
      }
      if (String(login.role).toLowerCase() === "admin" && role !== "admin") {
        const others = await db.one("select count(*)::int as n from members where church_id = $1 and lower(role) = 'admin' and deleted_at is null and login_disabled_at is null and id <> $2", [churchId, login.id]);
        if (!others.n) throw fail("This is the church's last admin. Give admin access to another login first.", 409, "LAST_ADMIN");
      }
      changes.role = role;
    }
    let handedTo = null;
    if (req.body?.usedByMemberPk !== undefined && req.body.usedByMemberPk !== login.used_by_member_pk) {
      handedTo = await memberOfChurch(churchId, req.body.usedByMemberPk);
    }
    if (req.body?.label !== undefined) changes.label = clean(req.body.label, 80) || login.full_name;
    await db.tx(async (t) => {
      if (changes.role) await t.none("update members set role = $2, updated_at = now() where id = $1", [login.id, changes.role]);
      if (changes.label) await t.none("update members set full_name = $2, updated_at = now() where id = $1", [login.id, changes.label]);
      if (handedTo) {
        await t.none("update members set used_by_member_pk = $2, password_hash = $3, updated_at = now() where id = $1", [login.id, handedTo.id, await randomHash()]);
        await t.none("update passkeys set revoked_at = now() where subject_kind = 'MEMBER' and subject_id = $1 and revoked_at is null", [String(login.id)]).catch(() => null);
        await t.none("update church_login_holders set ended_at = now() where login_member_pk = $1 and ended_at is null", [login.id]);
        await t.none("insert into church_login_holders (church_id, login_member_pk, member_pk, member_name, changed_by) values ($1,$2,$3,$4,$5)", [churchId, login.id, handedTo.id, handedTo.full_name, req.user?.id || null]);
      }
      await audit(t, churchId, req.user?.id, "CHURCH_LOGIN_CHANGED", login.id, { email: login.email, role: changes.role || null, handedTo: handedTo?.full_name || null });
    });
    let emailed = null;
    if (handedTo) {
      try {
        await sendSetPasswordLink(db, { ...login, role: changes.role || login.role }, { churchName: church.name, usedByName: handedTo.full_name, reason: "HANDOVER" });
        emailed = true;
      } catch (err) {
        emailed = false;
        console.error("[admin/church-logins] handover email failed", err?.message || err);
      }
    }
    return reply(res, churchId, { emailed });
  }));

  // change the login's email: the new address gets a link, and the email changes when that link is confirmed
  router.post("/admin/church-logins/:id/email", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const login = await loginOf(churchId, req.params.id);
    if (login.login_disabled_at) throw fail("Switch this login on first.", 409, "CHURCH_LOGIN_OFF");
    const email = normalizeEmail(req.body?.email);
    if (!email) throw fail("Type the church's email address, like admin@yourchurch.org.", 422);
    if (email === String(login.email || "").toLowerCase()) throw fail("That is the email this login already uses.", 422, "SAME_EMAIL");
    const taken = await db.oneOrNone(
      `select 1 from members where id <> $2 and (lower(email) = $1 or (lower(pending_email) = $1 and pending_email_expires_at > now())) limit 1`,
      [email, login.id]
    );
    if (taken) throw fail("That email already belongs to a Churpay account, maybe someone's own. Use an address only the church uses, like admin@ or office@ your church.", 409, "CHURCH_EMAIL_TAKEN");
    const church = await churchOf(churchId);
    const token = crypto.randomBytes(24).toString("base64url");
    await db.tx(async (t) => {
      await t.none(
        `update members set pending_email = $2, pending_email_token_hash = $3, pending_email_expires_at = now() + interval '${EMAIL_CHANGE_DAYS} days',
                pending_email_requested_by = $4, updated_at = now() where id = $1`,
        [login.id, email, hashEmailChangeToken(token), req.user?.id || null]
      );
      await audit(t, churchId, req.user?.id, "CHURCH_LOGIN_EMAIL_CHANGE_ASKED", login.id, { from: login.email, to: email });
    });
    try {
      await sendEmail({ to: email, ...buildBrandedInfoEmail(emailChangeAskParts({ churchName: church.name, currentEmail: login.email, newEmail: email, link: emailChangeLink(token) })) });
    } catch (err) {
      // nobody can confirm a link that never arrived: take the change back and say so
      await db.none("update members set pending_email = null, pending_email_token_hash = null, pending_email_expires_at = null, pending_email_requested_by = null where id = $1", [login.id]);
      console.error("[admin/church-logins] email-change email failed", err?.message || err);
      throw fail("The confirmation email did not go out. Nothing was changed. Please try again.", 502, "EMAIL_NOT_SENT");
    }
    return reply(res, churchId, { emailed: true, pendingEmail: email });
  }));

  router.post("/admin/church-logins/:id/email/cancel", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const login = await loginOf(churchId, req.params.id);
    await db.tx(async (t) => {
      await t.none("update members set pending_email = null, pending_email_token_hash = null, pending_email_expires_at = null, pending_email_requested_by = null, updated_at = now() where id = $1", [login.id]);
      await audit(t, churchId, req.user?.id, "CHURCH_LOGIN_EMAIL_CHANGE_CANCELLED", login.id, { email: login.email });
    });
    return reply(res, churchId);
  }));

  router.post("/admin/church-logins/:id/send-link", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const login = await loginOf(churchId, req.params.id);
    if (login.login_disabled_at) throw fail("Switch this login on first.", 409, "CHURCH_LOGIN_OFF");
    const church = await churchOf(churchId);
    const user = login.used_by_member_pk ? await db.oneOrNone("select full_name from members where id = $1", [login.used_by_member_pk]) : null;
    await sendSetPasswordLink(db, login, { churchName: church.name, usedByName: user?.full_name || "" });
    return reply(res, churchId, { emailed: true });
  }));

  // switch off: nobody can sign in with it, every session ends; switch on again keeps everything as it was
  router.post("/admin/church-logins/:id/:state(off|on)", requireAdmin, wrap(async (req, res) => {
    const churchId = resolveChurchId(req, res, "me");
    if (!churchId) return;
    const login = await loginOf(churchId, req.params.id);
    const off = req.params.state === "off";
    if (off && String(login.role).toLowerCase() === "admin") {
      const others = await db.one("select count(*)::int as n from members where church_id = $1 and lower(role) = 'admin' and deleted_at is null and login_disabled_at is null and id <> $2", [churchId, login.id]);
      if (!others.n) throw fail("This is the church's last admin. Add another admin login first.", 409, "LAST_ADMIN");
    }
    if (off && String(req.user?.id || "") === String(login.id)) throw fail("You cannot switch off the login you are signed in with.", 409, "SELF");
    await db.tx(async (t) => {
      if (off) {
        await t.none("update members set login_disabled_at = now(), password_hash = $2, updated_at = now() where id = $1", [login.id, await randomHash()]);
        await t.none("update passkeys set revoked_at = now() where subject_kind = 'MEMBER' and subject_id = $1 and revoked_at is null", [String(login.id)]).catch(() => null);
        await t.none("update church_login_holders set ended_at = now() where login_member_pk = $1 and ended_at is null", [login.id]);
      } else {
        await t.none("update members set login_disabled_at = null, updated_at = now() where id = $1", [login.id]);
      }
      await audit(t, churchId, req.user?.id, off ? "CHURCH_LOGIN_SWITCHED_OFF" : "CHURCH_LOGIN_SWITCHED_ON", login.id, { email: login.email });
    });
    // switching off changed the password, so switching on sends a fresh link to set one
    let emailed = null;
    if (!off) {
      const church = await churchOf(churchId);
      const user = login.used_by_member_pk ? await db.oneOrNone("select full_name from members where id = $1", [login.used_by_member_pk]) : null;
      if (user) await db.none("insert into church_login_holders (church_id, login_member_pk, member_pk, member_name, changed_by) values ($1,$2,$3,$4,$5)", [churchId, login.id, login.used_by_member_pk, user.full_name, req.user?.id || null]);
      try { await sendSetPasswordLink(db, login, { churchName: church.name, usedByName: user?.full_name || "" }); emailed = true; } catch (err) { emailed = false; console.error("[admin/church-logins] switch-on email failed", err?.message || err); }
    }
    return reply(res, churchId, { emailed });
  }));

  return router;
}
