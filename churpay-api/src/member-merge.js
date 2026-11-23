// Duplicate people (founder 2026-09-29: "lesedi accounts are duplicates"). The office sees records that look like the
// same person (same name, same phone or same email), picks the one to keep, and merges: every record that points at
// the duplicate (gifts, check-ins, households, teams, forms, messages…) moves onto the person kept, empty details on
// the kept record are filled from the duplicate, and the duplicate is closed. What it held is kept in member_merges.
import express from "express";

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
// Member ids in columns without a foreign key (older tables) — matched by name, uuid columns only.
const LOOSE_COLUMN_RE = /(^|_)member_pk$|(^|_)member_id$|^(created_by|updated_by|recorded_by|approved_by|assigned_to|reviewed_by|rated_by)$/;

function fail(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

export const nameKey = (name) => String(name || "").trim().toLowerCase().replace(/\s+/g, " ");
export const phoneKey = (phone) => {
  const digits = String(phone || "").replace(/\D/g, "");
  return digits.length >= 9 ? digits.slice(-9) : "";
};
export const emailKey = (email) => String(email || "").trim().toLowerCase();

/** People joined by any shared name, phone or email, as groups of two or more (union–find over the keys). */
export function groupDuplicates(people) {
  const parent = new Map(people.map((p) => [p.id, p.id]));
  const find = (x) => { while (parent.get(x) !== x) { parent.set(x, parent.get(parent.get(x))); x = parent.get(x); } return x; };
  const join = (a, b) => { const ra = find(a), rb = find(b); if (ra !== rb) parent.set(ra, rb); };
  const reasons = new Map();
  const byKey = new Map();
  for (const p of people) {
    const keys = [];
    if (nameKey(p.full_name).length >= 3) keys.push(["name", nameKey(p.full_name)]);
    if (phoneKey(p.phone)) keys.push(["phone", phoneKey(p.phone)]);
    if (emailKey(p.email).includes("@")) keys.push(["email", emailKey(p.email)]);
    for (const [kind, value] of keys) {
      const k = `${kind}:${value}`;
      if (byKey.has(k)) { join(p.id, byKey.get(k)); reasons.set(k, kind); } else byKey.set(k, p.id);
    }
  }
  const groups = new Map();
  for (const p of people) {
    const root = find(p.id);
    if (!groups.has(root)) groups.set(root, []);
    groups.get(root).push(p);
  }
  return Array.from(groups.values())
    .filter((g) => g.length > 1)
    .map((g) => {
      const why = new Set();
      for (const p of g) {
        for (const [kind, value] of [["name", nameKey(p.full_name)], ["phone", phoneKey(p.phone)], ["email", emailKey(p.email)]]) {
          if (value && g.filter((o) => (kind === "name" ? nameKey(o.full_name) : kind === "phone" ? phoneKey(o.phone) : emailKey(o.email)) === value).length > 1) why.add(kind);
        }
      }
      return { key: g.map((p) => p.id).sort().join(","), reasons: Array.from(why), people: g };
    });
}

/** Who to keep by default: the one that can sign in, then the most recently active, then the most giving, then the oldest. */
export function recommendedKeeper(people) {
  return people.slice().sort((a, b) =>
    (b.canSignIn ? 1 : 0) - (a.canSignIn ? 1 : 0) ||
    new Date(b.lastActiveAt || 0) - new Date(a.lastActiveAt || 0) ||
    Number(b.giftCount || 0) - Number(a.giftCount || 0) ||
    new Date(a.createdAt || 0) - new Date(b.createdAt || 0)
  )[0]?.id || null;
}

async function referenceColumns(t) {
  const fk = await t.manyOrNone(
    `select c.conrelid::regclass::text as tbl, a.attname as col
       from pg_constraint c join pg_attribute a on a.attrelid = c.conrelid and a.attnum = any(c.conkey)
      where c.contype = 'f' and c.confrelid = 'members'::regclass and array_length(c.conkey, 1) = 1`
  );
  const loose = await t.manyOrNone(
    `select table_name as tbl, column_name as col from information_schema.columns
      where table_schema = 'public' and data_type = 'uuid' and table_name not in ('members', 'member_merges', 'member_duplicate_dismissals')`
  );
  const seen = new Set();
  const out = [];
  for (const r of [...fk, ...loose.filter((r) => LOOSE_COLUMN_RE.test(r.col))]) {
    const tbl = String(r.tbl).replace(/^public\./, "").replace(/"/g, "");
    // members' own links are handled by mergeMembers; the merge records name both people on purpose.
    if (tbl === "members" || tbl === "member_merges" || tbl === "member_duplicate_dismissals") continue;
    const k = `${tbl}.${r.col}`;
    if (seen.has(k)) continue;
    seen.add(k);
    out.push({ tbl, col: r.col });
  }
  return out;
}

const q = (ident) => `"${String(ident).replace(/"/g, '""')}"`;

/** Point every reference at `from` to `to`. A row that would then clash with one the kept person already has
    (a unique or check rule) is the duplicate's copy of something they share, so it is removed. */
async function moveReferences(t, cols, from, to, movedIds = null) {
  const moved = {};
  const withId = movedIds
    ? new Set((await t.manyOrNone("select table_name from information_schema.columns where table_schema = 'public' and column_name = 'id'")).map((r) => r.table_name))
    : new Set();
  for (const { tbl, col } of cols) {
    // which rows move, so an undo can move exactly those back
    if (movedIds && withId.has(tbl)) {
      const ids = (await t.manyOrNone(`select id::text as id from ${q(tbl)} where ${q(col)} = $1`, [from])).map((r) => r.id);
      if (ids.length) movedIds[`${tbl}.${col}`] = ids;
    }
    await t.none("savepoint merge_col");
    try {
      const r = await t.result(`update ${q(tbl)} set ${q(col)} = $2 where ${q(col)} = $1`, [from, to]);
      await t.none("release savepoint merge_col");
      if (r.rowCount) moved[`${tbl}.${col}`] = r.rowCount;
      continue;
    } catch (err) {
      await t.none("rollback to savepoint merge_col");
      // A record the database will not let change (an append-only log) keeps pointing at the closed duplicate.
      if (err.code === "P0001") { moved[`${tbl}.${col}:left_on_duplicate`] = true; continue; }
      if (!["23505", "23514"].includes(err.code)) throw err;
    }
    const rows = await t.manyOrNone(`select ctid::text as ctid from ${q(tbl)} where ${q(col)} = $1`, [from]);
    let n = 0, dropped = 0;
    for (const row of rows) {
      await t.none("savepoint merge_row");
      try {
        await t.none(`update ${q(tbl)} set ${q(col)} = $2 where ctid = $1::tid`, [row.ctid, to]);
        await t.none("release savepoint merge_row");
        n += 1;
      } catch (err) {
        await t.none("rollback to savepoint merge_row");
        if (!["23505", "23514"].includes(err.code)) throw err;
        await t.none(`delete from ${q(tbl)} where ctid = $1::tid`, [row.ctid]);
        dropped += 1;
      }
    }
    if (n) moved[`${tbl}.${col}`] = n;
    if (dropped) moved[`${tbl}.${col}:already_had`] = dropped;
  }
  return moved;
}

/** Fill the kept person's empty profile details from the duplicate's profile, then drop the duplicate's. */
async function mergeProfiles(t, churchId, keep, dup) {
  const both = await t.manyOrNone("select member_pk from church_member_profiles where church_id = $1 and member_pk = any($2::uuid[])", [churchId, [keep, dup]]);
  if (both.length < 2) return;
  const cols = await t.manyOrNone(
    `select column_name, data_type from information_schema.columns
      where table_schema = 'public' and table_name = 'church_member_profiles'
        and column_name not in ('id', 'church_id', 'member_pk', 'created_at', 'updated_at')`
  );
  if (!cols.length) return;
  const sets = cols.map(({ column_name: c, data_type: type }) =>
    type === "text" || type === "character varying"
      ? `${q(c)} = coalesce(nullif(k.${q(c)}, ''), d.${q(c)})`
      : type === "jsonb"
      ? `${q(c)} = case when k.${q(c)} is null or k.${q(c)} in ('[]'::jsonb, '{}'::jsonb) then d.${q(c)} else k.${q(c)} end`
      : `${q(c)} = coalesce(k.${q(c)}, d.${q(c)})`
  );
  await t.none(
    `update church_member_profiles k set ${sets.join(", ")}, updated_at = now()
       from church_member_profiles d
      where k.church_id = $1 and k.member_pk = $2 and d.church_id = $1 and d.member_pk = $3`,
    [churchId, keep, dup]
  );
  await t.none("delete from church_member_profiles where church_id = $1 and member_pk = $2", [churchId, dup]);
}

const ROLE_RANK = { member: 0, volunteer: 1, secretary: 2, finance: 2, accountant: 2, staff: 2, pastor: 3, admin: 4, owner: 5 };

export async function mergeMembers(t, { churchId, keepPk, mergePk, actorId }) {
  if (keepPk === mergePk) throw fail(400, "Choose two different people.");
  const rows = await t.manyOrNone(
    `select * from members where id = any($1::uuid[]) and church_id = $2 and deleted_at is null
       and coalesce(account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE') for update`,
    [[keepPk, mergePk], churchId]
  );
  const keep = rows.find((r) => r.id === keepPk);
  const dup = rows.find((r) => r.id === mergePk);
  if (!keep || !dup) throw fail(404, "One of these people is no longer in the church.");
  // Every record has a password hash (the office's get a random one), so "uses the app" is: accepted the terms when
  // signing up, or signs in with Apple.
  // ...or has signed in at all: a pastor who only ever uses the portal never accepts the app's terms, and treating
  // that record as an office record moved his sign-in (phone, email and password) onto the other record
  // (founder 2026-09-29/30).
  const canSignIn = (m) => !!(m.terms_accepted_at || String(m.apple_user_id || "").trim() || m.last_active_at);
  // Everything an undo needs, as it was before anything changes (kept private in member_merges.restore_data).
  const profilesBefore = await t.manyOrNone("select * from church_member_profiles where church_id = $1 and member_pk = any($2::uuid[])", [churchId, [keep.id, dup.id]]);
  const linkedFrom = (await t.manyOrNone("select id::text as id from members where linked_member_pk = $1 and id <> $2", [dup.id, keep.id])).map((r) => r.id);
  const restore = {
    keeper: keep,
    merged: dup,
    keeperProfile: profilesBefore.find((p) => p.member_pk === keep.id) || null,
    mergedProfile: profilesBefore.find((p) => p.member_pk === dup.id) || null,
    linkedFrom,
    movedIds: {},
  };

  // Free the duplicate's unique details first so the kept person can take the ones they are missing.
  await t.none(
    `update members set phone = null, email = null, username = null, apple_user_id = null, member_id = null,
       payfast_adhoc_token = null, paystack_authorization_signature = null, linked_member_pk = null where id = $1`,
    [dup.id]
  );
  const takeSignIn = !canSignIn(keep) && canSignIn(dup);
  // Which email the kept record ends with: the sign-in's first when the app sign-in comes across, but a real address
  // always beats an Apple "Hide my email" relay (founder 2026-09-30: Tshiamo's Gmail was replaced by a relay address).
  // Apple sign-in itself uses apple_user_id, not the email, so nothing stops working.
  const isRelay = (e) => /@privaterelay\.appleid\.com$/i.test(String(e || ""));
  const emailOrder = (takeSignIn ? [dup.email, keep.email] : [keep.email, dup.email]).filter(Boolean);
  const keptEmail = emailOrder.find((e) => !isRelay(e)) || emailOrder[0] || null;
  const takeCard = !keep.paystack_authorization_code && !!dup.paystack_authorization_code;
  // Same name typed twice: keep the tidier spelling (single spaces, capitals), e.g. "Lesedi Mokoena" over "Lesedi  mokoena".
  const tidy = (n) => String(n || "").trim().replace(/\s+/g, " ");
  const capitals = (n) => (tidy(n).match(/[A-Z]/g) || []).length;
  const fullName = nameKey(keep.full_name) === nameKey(dup.full_name) && capitals(dup.full_name) > capitals(keep.full_name) ? tidy(dup.full_name) : tidy(keep.full_name) || keep.full_name;
  const role = (ROLE_RANK[String(dup.role || "").toLowerCase()] || 0) > (ROLE_RANK[String(keep.role || "").toLowerCase()] || 0) ? dup.role : keep.role;
  await t.none(
    `update members k set
        phone = case when $14 then coalesce($2, k.phone) else coalesce(k.phone, $2) end,
        email = coalesce($24, $3::text), date_of_birth = coalesce(k.date_of_birth, $4),
        member_id = coalesce(nullif(k.member_id, ''), $5), staff_title = coalesce(nullif(k.staff_title, ''), $6),
        linked_member_pk = coalesce(k.linked_member_pk, $7), role = $8, full_name = $23,
        created_at = least(k.created_at, $9), last_active_at = greatest(k.last_active_at, $10),
        terms_accepted_at = coalesce(k.terms_accepted_at, $11), terms_version = coalesce(k.terms_version, $12),
        profile_claimed_at = coalesce(k.profile_claimed_at, $13),
        password_hash = case when $14 then $15 else k.password_hash end,
        username = case when $14 then coalesce(k.username, $16) else k.username end,
        apple_user_id = case when $14 then coalesce(k.apple_user_id, $17) else k.apple_user_id end,
        payfast_adhoc_token = coalesce(k.payfast_adhoc_token, $22),
        -- the usher's or counter's PIN goes with the person (founder 2026-11-23: Lesedi was no longer offered as a
        -- witness: her PIN was on the record a merge closed, and the record kept had none)
        counter_pin_hash = coalesce(k.counter_pin_hash, $25),
        paystack_authorization_code = case when $18 then $19 else k.paystack_authorization_code end,
        paystack_authorization_email = case when $18 then $20 else k.paystack_authorization_email end,
        paystack_authorization_signature = case when $18 then $21 else k.paystack_authorization_signature end,
        updated_at = now()
      where k.id = $1`,
    [keep.id, dup.phone, dup.email, dup.date_of_birth, dup.member_id, dup.staff_title, dup.linked_member_pk === keep.id ? null : dup.linked_member_pk, role,
     dup.created_at, dup.last_active_at, dup.terms_accepted_at, dup.terms_version, dup.profile_claimed_at,
     takeSignIn, dup.password_hash, dup.username, dup.apple_user_id, takeCard, dup.paystack_authorization_code, dup.paystack_authorization_email, dup.paystack_authorization_signature, dup.payfast_adhoc_token, fullName, keptEmail, dup.counter_pin_hash || null]
  );
  if (takeCard) {
    await t.none(
      `update members k set paystack_card_type = d.paystack_card_type, paystack_card_brand = d.paystack_card_brand, paystack_card_last4 = d.paystack_card_last4,
          paystack_card_exp_month = d.paystack_card_exp_month, paystack_card_exp_year = d.paystack_card_exp_year, paystack_authorization_created_at = d.paystack_authorization_created_at
        from members d where k.id = $1 and d.id = $2`,
      [keep.id, dup.id]
    );
  }

  // Two phone numbers: the one that stays the sign-in is the main phone, the other is kept as their other number,
  // never dropped (founder 2026-09-29: a merge lost the number he signs in to the pastors app with).
  if (keep.phone && dup.phone && keep.phone !== dup.phone) {
    await t.none(
      `insert into church_member_profiles (church_id, member_pk, alternate_phone) values ($1, $2, $3)
       on conflict (church_id, member_pk) do update set alternate_phone = coalesce(nullif(church_member_profiles.alternate_phone, ''), excluded.alternate_phone), updated_at = now()`,
      [churchId, keep.id, takeSignIn ? keep.phone : dup.phone]
    );
  }
  // Two emails likewise: the one not kept as the main email stays as their other email, and still signs in.
  const otherEmail = [keep.email, dup.email].filter(Boolean).find((e) => String(e).toLowerCase() !== String(keptEmail || "").toLowerCase());
  if (otherEmail) {
    await t.none("savepoint merge_alt_email");
    try {
      await t.none(
        `insert into church_member_profiles (church_id, member_pk, alternate_email) values ($1, $2, $3)
         on conflict (church_id, member_pk) do update set alternate_email = coalesce(nullif(church_member_profiles.alternate_email, ''), excluded.alternate_email), updated_at = now()`,
        [churchId, keep.id, otherEmail]
      );
      await t.none("release savepoint merge_alt_email");
    } catch (err) {
      await t.none("rollback to savepoint merge_alt_email");
      if (err.code !== "42703") throw err; // before the migration
    }
  }
  await mergeProfiles(t, churchId, keep.id, dup.id);
  // App gifts name their giver in the payment's metadata (memberId), not in a column: move those too.
  const metaIntents = (await t.manyOrNone(
    "select id::text as id from payment_intents where church_id = $1 and metadata->>'memberId' = $2::text",
    [churchId, dup.id]
  )).map((r) => r.id);
  if (metaIntents.length) {
    await t.none(
      "update payment_intents set metadata = jsonb_set(metadata, '{memberId}', to_jsonb($2::text)) where id::text = any($1::text[])",
      [metaIntents, keep.id]
    );
    restore.metadataIntentIds = metaIntents;
  }
  const moved = await moveReferences(t, await referenceColumns(t), dup.id, keep.id, restore.movedIds);
  if (restore.metadataIntentIds) moved["payment_intents.metadata.memberId"] = restore.metadataIntentIds.length;
  // Other people's links to the duplicate (members.linked_member_pk) follow it too.
  await t.none("savepoint merge_links");
  try {
    await t.none("update members set linked_member_pk = $2 where linked_member_pk = $1 and id <> $2", [dup.id, keep.id]);
    await t.none("release savepoint merge_links");
  } catch (err) {
    await t.none("rollback to savepoint merge_links");
    if (err.code !== "23505") throw err;
  }

  // Close the duplicate: no sign-in, no sessions, gone from every list.
  await t.none(
    `update members set deleted_at = now(), password_hash = '!merged-' || gen_random_uuid()::text, sessions_revoked_at = now(),
       session_version = coalesce(session_version, 0) + 1, updated_at = now() where id = $1`,
    [dup.id]
  );
  const snapshot = { ...dup };
  for (const secret of ["password_hash", "email_verification_token_hash", "email_verification_code_hash", "password_reset_token_hash", "password_reset_code_hash", "counter_pin_hash", "payfast_adhoc_token", "paystack_authorization_code", "paystack_authorization_signature"]) {
    if (snapshot[secret]) snapshot[secret] = "(kept private)";
  }
  const record = await t.one(
    `insert into member_merges (church_id, kept_member_pk, merged_member_pk, merged_by, merged_snapshot, moved, restore_data)
     values ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb) returning id, created_at`,
    [churchId, keep.id, dup.id, actorId || null, JSON.stringify(snapshot), JSON.stringify(moved), JSON.stringify(restore)]
  );
  return { id: record.id, keptMemberPk: keep.id, mergedMemberPk: dup.id, tookSignIn: takeSignIn, moved };
}

const MEMBER_RESTORE_FIELDS = ["full_name", "phone", "email", "date_of_birth", "member_id", "staff_title", "linked_member_pk", "role",
  "created_at", "last_active_at", "terms_accepted_at", "terms_version", "profile_claimed_at", "password_hash", "username", "apple_user_id",
  "payfast_adhoc_token", "paystack_authorization_code", "paystack_authorization_email", "paystack_authorization_signature", "paystack_card_type",
  "paystack_card_brand", "paystack_card_last4", "paystack_card_exp_month", "paystack_card_exp_year", "paystack_authorization_created_at",
  "counter_pin_hash"]; // undoing a merge takes the carried PIN back off the kept record

async function setMemberFrom(t, id, before) {
  const cols = MEMBER_RESTORE_FIELDS.filter((c) => Object.prototype.hasOwnProperty.call(before, c));
  await t.none(
    `update members m set ${cols.map((c) => `${q(c)} = r.${q(c)}`).join(", ")}, updated_at = now()
       from jsonb_populate_record(null::members, $2::jsonb) r where m.id = $1`,
    [id, JSON.stringify(before)]
  );
}
async function setProfileFrom(t, before) {
  const cols = (await t.manyOrNone(
    "select column_name from information_schema.columns where table_schema = 'public' and table_name = 'church_member_profiles' and column_name <> 'id'"
  )).map((r) => r.column_name).filter((c) => Object.prototype.hasOwnProperty.call(before, c));
  const exists = await t.oneOrNone("select 1 from church_member_profiles where church_id = $1 and member_pk = $2", [before.church_id, before.member_pk]);
  if (exists) {
    await t.none(
      `update church_member_profiles p set ${cols.map((c) => `${q(c)} = r.${q(c)}`).join(", ")}
         from jsonb_populate_record(null::church_member_profiles, $1::jsonb) r where p.church_id = r.church_id and p.member_pk = r.member_pk`,
      [JSON.stringify(before)]
    );
  } else {
    await t.none(
      `insert into church_member_profiles (${cols.map(q).join(", ")}) select ${cols.map(q).join(", ")} from jsonb_populate_record(null::church_member_profiles, $1::jsonb)`,
      [JSON.stringify(before)]
    );
  }
}

/** A merge made before undo existed kept no password or moved-row list. Separating it brings the closed record back
 *  with its phone, email, role and member number (taken back from the kept person when the merge had moved them
 *  there), and a fresh unusable password: they sign in again after Forgot password. Gifts and records stay with the
 *  person kept. (Founder 2026-09-30: lost his pastor sign-in to such a merge.) */
async function separateOlderMerge(t, m, actorId) {
  const snap = m.merged_snapshot || {};
  const keepId = m.kept_member_pk, dupId = m.merged_member_pk;
  const keep = await t.one("select id, phone, email, member_id from members where id = $1 for update", [keepId]);
  // what the merge moved onto the kept person comes back to its owner
  await t.none(
    `update members set phone = case when phone is not distinct from $2 then null else phone end,
                        email = case when lower(coalesce(email, '')) = lower(coalesce($3, '')) and $3 is not null then null else email end,
                        member_id = case when member_id is not distinct from $4 then null else member_id end, updated_at = now()
      where id = $1`,
    [keepId, snap.phone || null, snap.email || null, snap.member_id || null]
  );
  const free = async (col, value) => {
    if (!value) return null;
    const taken = await t.oneOrNone(`select 1 from members where id <> $1 and deleted_at is null and ${col === "email" ? "lower(email) = lower($2)" : `${q(col)} = $2`} limit 1`, [dupId, value]);
    return taken ? null : value;
  };
  await t.none(
    `update members set deleted_at = null, phone = $2, email = $3, member_id = $4, role = coalesce($5, role),
        password_hash = '!separated-' || gen_random_uuid()::text, sessions_revoked_at = now(),
        session_version = coalesce(session_version, 0) + 1, updated_at = now()
      where id = $1`,
    [dupId, await free("phone", snap.phone), await free("email", snap.email), await free("member_id", snap.member_id), snap.role || null]
  );
  await t.none("update member_merges set undone_at = now(), undone_by = $2 where id = $1", [m.id, actorId || null]);
  return { keptMemberPk: keepId, restoredMemberPk: dupId, separatedOnly: true, keptHadPhone: !!keep.phone };
}

/** Undo a merge (within 30 days): both people as they were, with their own sign-ins, and the moved records back. */
export async function undoMerge(t, { churchId, mergeId, actorId }) {
  const m = await t.oneOrNone("select * from member_merges where id = $1 and church_id = $2 for update", [mergeId, churchId]);
  if (!m) throw fail(404, "Merge not found.");
  if (m.undone_at) throw fail(409, "This merge was already undone.");
  if (Date.now() - new Date(m.created_at).getTime() > 30 * 86400000) throw fail(409, "Merges can be undone for 30 days.");
  if (!m.restore_data) return separateOlderMerge(t, m, actorId);
  const r = m.restore_data;
  const keepId = m.kept_member_pk, dupId = m.merged_member_pk;
  await t.manyOrNone("select id from members where id = any($1::uuid[]) for update", [[keepId, dupId]]);
  // records back first, while both ids still exist
  for (const [key, ids] of Object.entries(r.movedIds || {})) {
    const [tbl, col] = key.split(".");
    await t.none("savepoint undo_col");
    try {
      await t.none(`update ${q(tbl)} set ${q(col)} = $1 where id::text = any($2::text[]) and ${q(col)} = $3`, [dupId, ids, keepId]);
      await t.none("release savepoint undo_col");
    } catch (err) {
      await t.none("rollback to savepoint undo_col");
      if (!["23505", "23514", "P0001"].includes(err.code)) throw err;
    }
  }
  if (Array.isArray(r.metadataIntentIds) && r.metadataIntentIds.length)
    await t.none(
      "update payment_intents set metadata = jsonb_set(metadata, '{memberId}', to_jsonb($2::text)) where id::text = any($1::text[]) and metadata->>'memberId' = $3::text",
      [r.metadataIntentIds, dupId, keepId]
    );
  if (Array.isArray(r.linkedFrom) && r.linkedFrom.length)
    await t.none("update members set linked_member_pk = $1 where id::text = any($2::text[])", [dupId, r.linkedFrom]);
  // the kept person first (frees any phone or email that came from the other record), then the other one reopens
  await setMemberFrom(t, keepId, r.keeper);
  await t.none(
    "update members set deleted_at = null, sessions_revoked_at = now(), session_version = coalesce(session_version, 0) + 1 where id = $1",
    [dupId]
  );
  await setMemberFrom(t, dupId, r.merged);
  // the kept person had no profile before: the one the merge made (from the other's details) goes
  if (r.keeperProfile) await setProfileFrom(t, r.keeperProfile);
  else await t.none("delete from church_member_profiles where church_id = $1 and member_pk = $2", [churchId, keepId]);
  if (r.mergedProfile) await setProfileFrom(t, r.mergedProfile);
  await t.none("update member_merges set undone_at = now(), undone_by = $2 where id = $1", [m.id, actorId || null]);
  return { keptMemberPk: keepId, restoredMemberPk: dupId };
}

export function createMemberMergeRouter({ db, guards }) {
  const router = express.Router();
  const church = (req) => String(req.user?.church_id || req.user?.churchId || "");
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (err) {
      if (!err.status) console.error("[people/merge]", err?.message || err, err?.stack);
      res.status(err.status || 500).json({ error: err.status ? err.message : "Could not merge these people. Nothing was changed." });
    }
  };

  router.get("/admin/people/duplicates", ...guards, wrap(async (req, res) => {
    const churchId = church(req);
    const people = await db.manyOrNone(
      `select m.id, m.full_name, m.phone, m.email, m.member_id, m.role, m.created_at, m.last_active_at,
              (m.terms_accepted_at is not null or coalesce(m.apple_user_id, '') <> '' or m.last_active_at is not null) as can_sign_in
         from members m
        where m.church_id = $1 and m.deleted_at is null and coalesce(m.account_type, 'PERSONAL') not in ('DEVICE', 'OFFICE')`,
      [churchId]
    );
    const dismissed = new Set((await db.manyOrNone("select group_key from member_duplicate_dismissals where church_id = $1", [churchId])).map((r) => r.group_key));
    // Asked from one person's own page (?memberPk=): their group even if it was once marked "not the same person",
    // since the office is now asking on purpose (founder 2026-09-30: "no records look like this person").
    const forPk = UUID_RE.test(String(req.query?.memberPk || "")) ? String(req.query.memberPk) : null;
    const groups = forPk
      ? groupDuplicates(people).filter((g) => g.people.some((p) => p.id === forPk)).map((g) => ({ ...g, wasKeptApart: dismissed.has(g.key) }))
      : groupDuplicates(people).filter((g) => !dismissed.has(g.key)).slice(0, 100);
    const ids = groups.flatMap((g) => g.people.map((p) => p.id));
    const gifts = ids.length
      ? await db.manyOrNone(
          // app gifts name their giver in the payment's metadata (production's transactions has no member_id)
          `select pi.metadata->>'memberId' as id, count(*)::int as n, coalesce(sum(t.amount), 0)::float as total
             from transactions t join payment_intents pi on pi.id = t.payment_intent_id
            where t.church_id = $1 and pi.metadata->>'memberId' = any($2::text[]) group by 1`,
          [churchId, ids.map(String)]
        ).catch(() => [])
      : [];
    const giftBy = new Map(gifts.map((g) => [g.id, g]));
    res.json({
      groups: groups.map((g) => {
        const people_ = g.people.map((p) => ({
          id: p.id, fullName: p.full_name, phone: p.phone, email: p.email, memberId: p.member_id, role: p.role,
          createdAt: p.created_at, lastActiveAt: p.last_active_at, canSignIn: p.can_sign_in,
          giftCount: giftBy.get(p.id)?.n || 0, giftTotal: giftBy.get(p.id)?.total || 0,
        }));
        return { key: g.key, reasons: g.reasons, people: people_, recommendedKeepId: recommendedKeeper(people_), wasKeptApart: !!g.wasKeptApart };
      }),
    });
  }));

  router.post("/admin/people/duplicates/dismiss", ...guards, wrap(async (req, res) => {
    const key = String(req.body?.key || "");
    if (!key.split(",").every((id) => UUID_RE.test(id)) || key.split(",").length < 2) throw fail(400, "Choose a group to keep apart.");
    await db.none(
      "insert into member_duplicate_dismissals (church_id, group_key, dismissed_by) values ($1, $2, $3) on conflict do nothing",
      [church(req), key, req.user.id]
    );
    res.json({ ok: true });
  }));

  router.get("/admin/people/merges", ...guards, wrap(async (req, res) => {
    const rows = await db.manyOrNone(
      `select mm.id, mm.created_at as "createdAt", k.full_name as "keptName", mm.merged_snapshot->>'full_name' as "mergedName",
              mm.merged_snapshot->>'phone' as "mergedPhone", mm.merged_snapshot->>'email' as "mergedEmail",
              (mm.restore_data is not null) as "canUndo", by_.full_name as "mergedBy"
         from member_merges mm join members k on k.id = mm.kept_member_pk left join members by_ on by_.id = mm.merged_by
        where mm.church_id = $1 and mm.undone_at is null and mm.created_at > now() - interval '30 days'
        order by mm.created_at desc limit 30`,
      [church(req)]
    );
    res.json({ merges: rows });
  }));

  router.post("/admin/people/merges/:mergeId/undo", ...guards, wrap(async (req, res) => {
    if (!UUID_RE.test(String(req.params.mergeId || ""))) throw fail(400, "Choose a merge.");
    const out = await db.tx(async (t) => {
      const result = await undoMerge(t, { churchId: church(req), mergeId: req.params.mergeId, actorId: req.user.id });
      await t.none(
        "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details) values($1,$2,'PEOPLE_MERGE_UNDONE',$3,$4::jsonb)",
        [church(req), req.user.id, result.keptMemberPk, JSON.stringify({ mergeId: req.params.mergeId, restored: result.restoredMemberPk })]
      );
      return result;
    });
    res.json({ ok: true, ...out });
  }));

  router.post("/admin/people/merge", ...guards, wrap(async (req, res) => {
    const churchId = church(req);
    const keepPk = String(req.body?.keepMemberPk || "");
    const mergePks = Array.from(new Set((Array.isArray(req.body?.mergeMemberPks) ? req.body.mergeMemberPks : [req.body?.mergeMemberPk]).map(String)));
    if (!UUID_RE.test(keepPk) || !mergePks.length || !mergePks.every((id) => UUID_RE.test(id))) throw fail(400, "Choose who to keep and who to merge into them.");
    if (mergePks.includes(keepPk)) throw fail(400, "The person kept cannot also be merged away.");
    if (mergePks.includes(String(req.user.id))) {
      // say which login this session is, so the person knows to sign in with the record they want to keep
      const me = await db.oneOrNone("select phone, email from members where id = $1", [req.user.id]).catch(() => null);
      const as = [me?.phone, me?.email].filter(Boolean).join(" / ");
      const keep = await db.oneOrNone("select phone, email from members where id = $1", [keepPk]).catch(() => null);
      const keepLogin = [keep?.phone, keep?.email].filter(Boolean)[0];
      throw fail(400, `You are signed in to the portal${as ? " as " + as : ""}, the record this would close. Sign out, sign in${keepLogin ? " with " + keepLogin : " as the record you keep"}, then merge again.`);
    }
    const results = await db.tx(async (t) => {
      const out = [];
      for (const mergePk of mergePks) out.push(await mergeMembers(t, { churchId, keepPk, mergePk, actorId: req.user.id }));
      await t.none(
        "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details) values($1,$2,'PEOPLE_MERGED',$3,$4::jsonb)",
        [churchId, req.user.id, keepPk, JSON.stringify({ merged: mergePks })]
      );
      return out;
    });
    res.json({ ok: true, merges: results });
  }));

  return router;
}
