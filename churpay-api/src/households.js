// Households (2026-09-13). One record per home; members join by confirmation. The address engine
// groups members who share a normalised address: same surname (or a parent-child link) joins
// automatically, a different surname becomes a suggestion for the member or an admin to confirm.

const ABBREVIATIONS = [
  [/\bst\b\.?/g, "street"], [/\bstr\b\.?/g, "street"], [/\brd\b\.?/g, "road"], [/\bave?\b\.?/g, "avenue"], [/\bdr\b\.?/g, "drive"],
  [/\bcres\b\.?/g, "crescent"], [/\bln\b\.?/g, "lane"], [/\bpl\b\.?/g, "place"], [/\bblvd\b\.?/g, "boulevard"], [/\bext\b\.?/g, "extension"],
  [/\b(flat|apt|apartment|unit|door|room)\b\.?/g, "unit"], [/\b(no|nr|number)\b\.?/g, ""], [/\bnorth\b/g, "n"], [/\bsouth\b/g, "s"], [/\beast\b/g, "e"], [/\bwest\b/g, "w"],
];

export function normalizeAddressPart(value) {
  let text = String(value || "").toLowerCase().normalize("NFKD").replace(/[̀-ͯ]/g, "");
  text = text.replace(/[^a-z0-9\s]/g, " ");
  for (const [pattern, word] of ABBREVIATIONS) text = text.replace(pattern, word);
  return text.replace(/\s+/g, " ").trim();
}

/** Deterministic key for "the same home". Needs a street line with a number or at least two words. */
export function addressKey({ addressLine1, addressLine2, suburb, city, postalCode } = {}) {
  const line = normalizeAddressPart(`${addressLine1 || ""} ${addressLine2 || ""}`);
  if (!line) return null;
  const tokens = line.split(" ").filter(Boolean);
  if (!(/\d/.test(line) || tokens.length >= 2)) return null;
  const area = normalizeAddressPart(suburb || city || "");
  const postal = String(postalCode || "").replace(/\D/g, "");
  return [tokens.sort().join(" "), area, postal].filter(Boolean).join("|");
}

export function surnameOf(fullName) {
  const parts = String(fullName || "").trim().split(/\s+/).filter(Boolean);
  if (parts.length < 2) return "";
  return parts[parts.length - 1].toLowerCase().replace(/[^a-z]/g, "");
}

export function householdNameFor(fullName) {
  const parts = String(fullName || "").trim().split(/\s+/).filter(Boolean);
  const surname = parts.length > 1 ? parts[parts.length - 1] : parts[0] || "";
  return surname ? `${surname} household` : "Household";
}

const ROLES = new Set(["HEAD", "SPOUSE", "CHILD", "PARENT", "RELATIVE", "LODGER", "MEMBER"]);
export function normalizeHouseholdRole(value, fallback = "MEMBER") {
  const role = String(value || "").trim().toUpperCase();
  return ROLES.has(role) ? role : fallback;
}

// church_household_children holds everyone attached to a member of the home, and says which they are in
// its free-text `relationship` column. The table's name is the only thing that says "child"; a spouse
// recorded there is still a spouse. Reading the row without this map is what put a wife in the kids list.
const RELATIONSHIP_WORDS = [
  [/^(spouse|wife|husband|partner|married|umkhwenyana|umfazi)/i, "SPOUSE"],
  [/^(parent|mother|father|mom|mum|dad|ma|pa|gogo|mkhulu|grand)/i, "PARENT"],
  [/^(child|son|daughter|kid|step[\s_-]?child|foster|ward|dependant|dependent)/i, "CHILD"],
  [/^(sibling|brother|sister|cousin|aunt|uncle|niece|nephew|relative|in[\s_-]?law)/i, "RELATIVE"],
  [/^(lodger|tenant|boarder)/i, "LODGER"],
];
/** The household role a `church_household_children.relationship` describes. Blank still means CHILD,
 *  because that is the column's own default and how every row written before this existed. */
export function householdRoleFromRelationship(value, fallback = "CHILD") {
  const raw = String(value || "").trim();
  if (!raw) return fallback;
  const direct = normalizeHouseholdRole(raw, "");
  if (direct && direct !== "HEAD") return direct;
  for (const [pattern, role] of RELATIONSHIP_WORDS) if (pattern.test(raw)) return role;
  return fallback;
}

function addressFromProfile(p) {
  return { addressLine1: p.addressLine1, addressLine2: p.addressLine2, suburb: p.suburb, city: p.city, province: p.province, postalCode: p.postalCode };
}

/* ---------- queries ---------- */

async function loadProfiles(db, churchId) {
  return db.manyOrNone(
    `
    select p.member_pk as "memberPk", m.full_name as "fullName", m.phone, m.email, m.created_at as "joinedAt",
      p.address_line1 as "addressLine1", p.address_line2 as "addressLine2", p.suburb, p.city, p.province, p.postal_code as "postalCode",
      p.household_name as "householdName", p.household_role as "householdRole"
    from church_member_profiles p
    join members m on m.id = p.member_pk
    where p.church_id = $1 and p.member_pk is not null and m.deleted_at is null
    `,
    [churchId]
  );
}

async function loadHouseholds(db, churchId) {
  const households = await db.manyOrNone(`select * from church_households where church_id = $1 order by updated_at desc`, [churchId]);
  const members = await db.manyOrNone(
    `select hm.*, m.full_name as "fullName", m.phone, m.email
     from church_household_members hm join members m on m.id = hm.member_pk
     where hm.church_id = $1 order by (case hm.role when 'HEAD' then 0 when 'SPOUSE' then 1 when 'PARENT' then 2 else 3 end), m.full_name`,
    [churchId]
  );
  const byHousehold = new Map();
  for (const h of households) byHousehold.set(h.id, { ...h, members: [] });
  for (const m of members) byHousehold.get(m.household_id)?.members.push(m);
  return Array.from(byHousehold.values());
}

// Only a member of the household's own church can join it: another church's member id is ignored (church data walls
// check, 2026-11-03: a staff member could add another church's member, whose details then showed in their portal).
// Every parameter is cast: Postgres can't guess types in an insert … select, and $3 once read as both uuid and text
// ("inconsistent types deduced for parameter $3", 2026-11-04).
export const ADD_MEMBERSHIP_SQL = `insert into church_household_members (household_id, church_id, member_pk, role, status, suggested_reason, added_by, confirmed_at)
     select $1::uuid, $2::uuid, m.id, $4::text, $5::text, $6::text, $7::uuid, case when $5::text = 'CONFIRMED' then now() else null end
       from members m where m.id::text = $3::text and m.church_id = $2::uuid
     on conflict (household_id, member_pk) do update set
       status = case when church_household_members.status = 'CONFIRMED' then 'CONFIRMED' else excluded.status end,
       role = case when church_household_members.status = 'CONFIRMED' then church_household_members.role else excluded.role end,
       suggested_reason = coalesce(church_household_members.suggested_reason, excluded.suggested_reason),
       confirmed_at = coalesce(church_household_members.confirmed_at, excluded.confirmed_at),
       updated_at = now()`;
async function addMembership(db, { householdId, churchId, memberPk, role, status, reason, addedBy }) {
  await db.none(ADD_MEMBERSHIP_SQL,
    [householdId, churchId, memberPk, normalizeHouseholdRole(role), status === "SUGGESTED" ? "SUGGESTED" : "CONFIRMED", reason || null, addedBy || null]
  );
}

async function createHousehold(db, { churchId, name, address = {}, headMemberPk, source = "ADMIN", status = "CONFIRMED", createdBy }) {
  return db.one(
    `insert into church_households (church_id, name, address_line1, address_line2, suburb, city, province, postal_code, address_key, head_member_pk, source, status, confirmed_at, confirmed_by, created_by)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9,
             (select m.id from members m where m.id::text = $10::text and m.church_id = $1), -- head only from this church
             $11, $12, case when $12 = 'CONFIRMED' then now() else null end, $13, $13)
     returning *`,
    [churchId, String(name || "Household").slice(0, 120), address.addressLine1 || null, address.addressLine2 || null, address.suburb || null, address.city || null, address.province || null, address.postalCode || null, addressKey(address), headMemberPk || null, source, status, createdBy || null]
  );
}

/** Copies a household's address onto every confirmed member's profile, so one edit reaches everyone. */
async function syncHouseholdAddressToProfiles(db, household) {
  if (!household?.address_line1 && !household?.suburb) return;
  await db.none(
    `update church_member_profiles p set address_line1 = $2, address_line2 = $3, suburb = $4, city = $5, province = $6, postal_code = $7, updated_at = now()
     from church_household_members hm
     where hm.household_id = $1 and hm.status = 'CONFIRMED' and p.church_id = hm.church_id and p.member_pk = hm.member_pk`,
    [household.id, household.address_line1, household.address_line2, household.suburb, household.city, household.province, household.postal_code]
  );
}

/* ---------- the engine ---------- */

/**
 * Looks at every member of the church and, without ever moving anyone out of a confirmed household:
 *  - links kids records (parent -> child member) into the parent's household as CHILD,
 *  - groups members who share an address key: same surname as the head joins confirmed, others are suggested,
 *  - suggests membership of an existing household at the same address.
 * Returns counts. Safe to run repeatedly.
 */
/**
 * A household saved without an address (before 2026-09-27 the head's address was ignored) takes its head's profile
 * address, or a confirmed member's when the head has none. The address then fills the profiles of confirmed members
 * that have no address; an address someone already has is never overwritten. Only blank households change, so it is
 * safe to run as often as needed. churchId null = every church. Returns how many households were filled.
 */
export async function fillMissingHouseholdAddresses(db, churchId = null) {
  const rows = await db.manyOrNone(
    `select h.id, src.address_line1, src.address_line2, src.suburb, src.city, src.province, src.postal_code
       from church_households h
       join lateral (
         select p.address_line1, p.address_line2, p.suburb, p.city, p.province, p.postal_code
           from church_household_members hm
           join church_member_profiles p on p.church_id = hm.church_id and p.member_pk = hm.member_pk
          where hm.household_id = h.id and hm.status = 'CONFIRMED'
            and (coalesce(p.address_line1, '') <> '' or coalesce(p.suburb, '') <> '')
          order by (hm.member_pk = h.head_member_pk) desc, hm.created_at
          limit 1
       ) src on true
      where coalesce(h.address_line1, '') = '' and coalesce(h.suburb, '') = ''
        and ($1::uuid is null or h.church_id = $1)`,
    [churchId]
  );
  let filled = 0;
  for (const r of rows) {
    const a = { addressLine1: r.address_line1, addressLine2: r.address_line2, suburb: r.suburb, city: r.city, province: r.province, postalCode: r.postal_code };
    const done = await db.oneOrNone(
      `update church_households set address_line1 = $2, address_line2 = $3, suburb = $4, city = $5, province = $6, postal_code = $7, address_key = $8, updated_at = now()
        where id = $1 and coalesce(address_line1, '') = '' and coalesce(suburb, '') = '' returning id`,
      [r.id, a.addressLine1 || null, a.addressLine2 || null, a.suburb || null, a.city || null, a.province || null, a.postalCode || null, addressKey(a)]
    );
    if (!done) continue;
    filled += 1;
    await db.none(
      `update church_member_profiles p set address_line1 = $2, address_line2 = $3, suburb = $4, city = $5, province = $6, postal_code = $7, updated_at = now()
         from church_household_members hm
        where hm.household_id = $1 and hm.status = 'CONFIRMED' and p.church_id = hm.church_id and p.member_pk = hm.member_pk
          and coalesce(p.address_line1, '') = '' and coalesce(p.suburb, '') = ''`,
      [r.id, a.addressLine1 || null, a.addressLine2 || null, a.suburb || null, a.city || null, a.province || null, a.postalCode || null]
    );
  }
  return filled;
}

export async function reconcileHouseholds(db, churchId, { actorId = null } = {}) {
  try { await fillMissingHouseholdAddresses(db, churchId); } catch (err) { if (err?.code !== "42P01") console.error("[households] fill addresses", err?.message || err); }
  const profiles = await loadProfiles(db, churchId);
  const households = await loadHouseholds(db, churchId);
  const membershipOf = new Map(); // memberPk -> { householdId, status }
  for (const h of households) for (const m of h.members) {
    const prev = membershipOf.get(m.member_pk);
    if (!prev || (m.status === "CONFIRMED" && prev.status !== "CONFIRMED")) membershipOf.set(m.member_pk, { householdId: h.id, status: m.status });
  }
  const byKey = new Map(); // address_key -> household (confirmed)
  for (const h of households) if (h.address_key && h.status === "CONFIRMED" && !byKey.has(h.address_key)) byKey.set(h.address_key, h);
  const counts = { created: 0, joined: 0, suggested: 0, kidsLinked: 0 };
  const profileByPk = new Map(profiles.map((p) => [p.memberPk, p]));
  const headSurname = (h) => {
    const head = h.members.find((m) => m.member_pk === h.head_member_pk) || h.members.find((m) => m.status === "CONFIRMED");
    return surnameOf(head?.fullName || profileByPk.get(h.head_member_pk)?.fullName || h.name);
  };
  const confirmedSurnames = (h) => new Set(h.members.filter((m) => m.status === "CONFIRMED").map((m) => surnameOf(m.fullName)).filter(Boolean));

  // 1. kids records: a child who is also a member belongs with the parent
  const kidLinks = await db.manyOrNone(
    `select parent_member_pk as "parentPk", child_member_pk as "childPk", relationship from church_household_children
     where church_id = $1 and active = true and child_member_pk is not null and parent_member_pk is not null`,
    [churchId]
  );
  for (const link of kidLinks) {
    let parent = membershipOf.get(link.parentPk);
    if (!parent || parent.status !== "CONFIRMED") {
      const p = profileByPk.get(link.parentPk);
      if (!p) continue;
      const created = await createHousehold(db, { churchId, name: householdNameFor(p.fullName), address: addressFromProfile(p), headMemberPk: p.memberPk, source: "AUTO", createdBy: actorId });
      await addMembership(db, { householdId: created.id, churchId, memberPk: p.memberPk, role: "HEAD", status: "CONFIRMED", reason: "kids", addedBy: actorId });
      households.push({ ...created, members: [{ member_pk: p.memberPk, status: "CONFIRMED", role: "HEAD", fullName: p.fullName }] });
      if (created.address_key && !byKey.has(created.address_key)) byKey.set(created.address_key, households[households.length - 1]);
      parent = { householdId: created.id, status: "CONFIRMED" };
      membershipOf.set(p.memberPk, parent);
      counts.created += 1;
    }
    const child = membershipOf.get(link.childPk);
    if (child && child.status === "CONFIRMED") continue;
    const linkRole = householdRoleFromRelationship(link.relationship);
    await addMembership(db, { householdId: parent.householdId, churchId, memberPk: link.childPk, role: linkRole, status: "CONFIRMED", reason: "kids", addedBy: actorId });
    membershipOf.set(link.childPk, { householdId: parent.householdId, status: "CONFIRMED" });
    const h = households.find((x) => x.id === parent.householdId);
    if (h) h.members.push({ member_pk: link.childPk, status: "CONFIRMED", role: linkRole, fullName: profileByPk.get(link.childPk)?.fullName || "" });
    counts.kidsLinked += 1;
  }

  // 2. addresses
  const groups = new Map(); // key -> profiles
  for (const p of profiles) {
    const key = addressKey(addressFromProfile(p));
    if (!key) continue;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(p);
  }
  for (const [key, group] of groups) {
    let household = byKey.get(key) || null;
    if (!household) {
      // a household already confirmed for one of these members (address changed) adopts the key
      const anchored = group.map((p) => membershipOf.get(p.memberPk)).find((m) => m && m.status === "CONFIRMED");
      if (anchored) {
        household = households.find((h) => h.id === anchored.householdId) || null;
        if (household && !household.address_key) {
          const p = group.find((x) => membershipOf.get(x.memberPk)?.householdId === household.id);
          await db.none(`update church_households set address_line1 = $2, address_line2 = $3, suburb = $4, city = $5, province = $6, postal_code = $7, address_key = $8, updated_at = now() where id = $1`,
            [household.id, p.addressLine1, p.addressLine2, p.suburb, p.city, p.province, p.postalCode, key]);
          household.address_key = key;
          byKey.set(key, household);
        }
      }
    }
    const unplaced = group.filter((p) => !(membershipOf.get(p.memberPk)?.status === "CONFIRMED"));
    if (!household) {
      if (group.length < 2 || unplaced.length < 2) continue; // one person at an address is not a household yet
      const head = unplaced.slice().sort((a, b) => new Date(a.joinedAt) - new Date(b.joinedAt))[0];
      const created = await createHousehold(db, { churchId, name: householdNameFor(head.fullName), address: addressFromProfile(head), headMemberPk: head.memberPk, source: "AUTO", createdBy: actorId });
      household = { ...created, members: [] };
      households.push(household);
      byKey.set(key, household);
      await addMembership(db, { householdId: created.id, churchId, memberPk: head.memberPk, role: "HEAD", status: "CONFIRMED", reason: "address", addedBy: actorId });
      household.members.push({ member_pk: head.memberPk, status: "CONFIRMED", role: "HEAD", fullName: head.fullName });
      membershipOf.set(head.memberPk, { householdId: created.id, status: "CONFIRMED" });
      counts.created += 1;
    }
    const surnames = confirmedSurnames(household);
    if (!surnames.size) { const s = headSurname(household); if (s) surnames.add(s); }
    for (const p of unplaced) {
      if (membershipOf.get(p.memberPk)?.householdId === household.id && membershipOf.get(p.memberPk)?.status === "CONFIRMED") continue;
      const surname = surnameOf(p.fullName);
      const family = surname && surnames.has(surname);
      const role = normalizeHouseholdRole(p.householdRole, family ? "MEMBER" : "MEMBER");
      await addMembership(db, { householdId: household.id, churchId, memberPk: p.memberPk, role: role === "HEAD" ? "MEMBER" : role, status: family ? "CONFIRMED" : "SUGGESTED", reason: family ? "surname" : "address", addedBy: actorId });
      household.members.push({ member_pk: p.memberPk, status: family ? "CONFIRMED" : "SUGGESTED", role, fullName: p.fullName });
      membershipOf.set(p.memberPk, { householdId: household.id, status: family ? "CONFIRMED" : "SUGGESTED" });
      if (family) counts.joined += 1; else counts.suggested += 1;
    }
  }
  try {
    const matched = await matchHouseholdInvites(db, churchId);
    counts.invitesMatched = matched.length;
    counts.matchedInvites = matched;
  } catch (err) {
    if (err?.code !== "42P01") throw err;
  }
  return counts;
}

/* ---------- invites for people not on Churpay yet ---------- */
export function phoneDigits(value) {
  return String(value || "").replace(/\D/g, "");
}

/** Pending invites whose phone now belongs to a member of the church become SUGGESTED memberships.
    Returns the matches so the caller can notify them. */
export async function matchHouseholdInvites(db, churchId, { memberPk = null, phone = null } = {}) {
  // One member without a phone matches no invite: with no phone to narrow by, every pending invite in the church
  // would be pinned to them.
  if (memberPk && !phoneDigits(phone)) return [];
  const invites = await db.manyOrNone(
    `select i.*, h.name as "householdName" from church_household_invites i join church_households h on h.id = i.household_id
     where i.church_id = $1 and i.status = 'PENDING' ${phone ? "and right(i.phone_digits, 9) = right($2, 9)" : ""}`,
    // $2 only exists when a phone narrows the search; sending it anyway made Postgres refuse the whole query, so the
    // church-wide match (every household page load) never ran.
    phone ? [churchId, phoneDigits(phone)] : [churchId]
  );
  const matched = [];
  for (const invite of invites) {
    const member = memberPk
      ? await db.oneOrNone(`select id, full_name as "fullName", phone from members where id = $1 and church_id = $2 and deleted_at is null`, [memberPk, churchId])
      : await db.oneOrNone(
          `select id, full_name as "fullName", phone from members where church_id = $1 and deleted_at is null and right(regexp_replace(coalesce(phone, ''), '\\D', '', 'g'), 9) = right($2, 9) order by created_at asc limit 1`,
          [churchId, invite.phone_digits]
        );
    if (!member) continue;
    const already = await db.oneOrNone(`select household_id, status from church_household_members where church_id = $1 and member_pk = $2 and status = 'CONFIRMED' limit 1`, [churchId, member.id]);
    if (!already) {
      await addMembership(db, { householdId: invite.household_id, churchId, memberPk: member.id, role: invite.role, status: "SUGGESTED", reason: "invited", addedBy: invite.invited_by });
    }
    await db.none(`update church_household_invites set status = 'MATCHED', matched_member_pk = $2, matched_at = now(), updated_at = now() where id = $1`, [invite.id, member.id]);
    matched.push({ invite, member, alreadyInHousehold: !!already });
  }
  return matched;
}

export async function listHouseholdInvites(db, householdId) {
  return db.manyOrNone(`select id, phone_digits as "phone", display_name as "displayName", role, status, created_at as "createdAt" from church_household_invites where household_id = $1 and status = 'PENDING' order by created_at`, [householdId]);
}

/* ---------- serialisers ---------- */

export function serializeHousehold(h, { includePhones = true } = {}) {
  const members = (h.members || []).map((m) => ({
    memberPk: m.member_pk,
    name: m.fullName || "",
    ...(includePhones ? { phone: m.phone || "", email: m.email || "" } : {}),
    role: m.role,
    status: m.status,
    reason: m.suggested_reason || "",
    confirmedAt: m.confirmed_at || null,
  }));
  const address = [h.address_line1, h.address_line2, h.suburb, h.city, h.postal_code].filter(Boolean).join(", ");
  return {
    id: h.id,
    name: h.name,
    address,
    addressLine1: h.address_line1 || "",
    addressLine2: h.address_line2 || "",
    suburb: h.suburb || "",
    city: h.city || "",
    province: h.province || "",
    postalCode: h.postal_code || "",
    headMemberPk: h.head_member_pk || null,
    source: h.source,
    status: h.status,
    confirmedAt: h.confirmed_at || null,
    updatedAt: h.updated_at,
    members,
    confirmedCount: members.filter((m) => m.status === "CONFIRMED").length,
    suggestedCount: members.filter((m) => m.status === "SUGGESTED").length,
  };
}

export async function listHouseholdsForChurch(db, churchId) {
  const rows = await loadHouseholds(db, churchId);
  return rows.map((h) => serializeHousehold(h));
}

export async function householdsForMember(db, churchId, memberPk) {
  const rows = await db.manyOrNone(
    `select h.*, hm.status as "myStatus", hm.role as "myRole", hm.suggested_reason as "myReason"
     from church_household_members hm join church_households h on h.id = hm.household_id
     where hm.church_id = $1 and hm.member_pk = $2
     order by (hm.status = 'CONFIRMED') desc, h.updated_at desc`,
    [churchId, memberPk]
  );
  if (!rows.length) return { household: null, suggestions: [] };
  const all = await loadHouseholds(db, churchId);
  const withMembers = (row) => ({ ...(all.find((h) => h.id === row.id) || row), myStatus: row.myStatus, myRole: row.myRole, myReason: row.myReason });
  const confirmed = rows.find((r) => r.myStatus === "CONFIRMED");
  return {
    household: confirmed ? withMembers(confirmed) : null,
    suggestions: rows.filter((r) => r.myStatus === "SUGGESTED").map(withMembers),
  };
}

/**
 * The same child, recorded once under each parent, is one child. The children lookup gathers records from
 * every confirmed adult in the home, so a child entered by both parents came back twice ("check-in shows
 * Boteng twice"). Keyed on the child's own member link when there is one, else name and date of birth.
 * The requester's own record wins, because that is the one their edits and check-ins attach to.
 */
export function dedupeHouseholdChildren(rows = [], requesterPk = null) {
  const keyOf = (row) => {
    const linked = String(row?.childMemberPk || "").trim();
    if (linked) return `m:${linked}`;
    const name = String(row?.childName || row?.childMemberName || "").trim().toLowerCase().replace(/\s+/g, " ");
    return name ? `n:${name}|${String(row?.dateOfBirth || "").slice(0, 10)}` : `id:${row?.id}`;
  };
  const chosen = new Map();
  for (const row of rows) {
    const key = keyOf(row);
    const prev = chosen.get(key);
    if (!prev) { chosen.set(key, row); continue; }
    const mine = requesterPk && String(row?.parentMemberPk || "") === String(requesterPk);
    const prevMine = requesterPk && String(prev?.parentMemberPk || "") === String(requesterPk);
    if (mine && !prevMine) chosen.set(key, row);
  }
  const keep = new Set(chosen.values());
  return rows.filter((row) => keep.has(row));
}

export const householdInternals = { addMembership, createHousehold, syncHouseholdAddressToProfiles, loadHouseholds, loadProfiles };
