// Children who come to church alone (founder 2026-11-20: "some of townships kids come alone in church unlike in city so
// we need to fix this"). A child profile needed a parent who is a member, so a child who walks in alone could not be
// saved. These are the words and sums for a profile with no parent: what the desk may send, the age from the birth year,
// and how a typed name is matched. Kept here so they can be tested without a database.
// Founder's choices the same day: only the child's name is required; after the service the teacher lets the child go.

const clean = (v, max) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);

export const personName = (value) =>
  clean(value, 160)
    .split(" ")
    .map((word) => word.split("-").map((part) => part.split("'").map((p) => (p ? p.charAt(0).toUpperCase() + p.slice(1).toLowerCase() : "")).join("'")).join("-"))
    .join(" ");

const GENDERS = new Set(["MALE", "FEMALE", "OTHER", "UNSPECIFIED"]);
const isoDate = (value) => {
  const text = String(value || "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/.test(text)) return null;
  const d = new Date(`${text}T00:00:00Z`);
  return Number.isNaN(d.getTime()) || d.toISOString().slice(0, 10) !== text ? null : text;
};

/** The year a child was born, from the age said at the desk. A child is 0 to 17. */
export function birthYearFromAge(age, today = new Date()) {
  const n = Number(String(age ?? "").trim());
  if (!Number.isInteger(n) || n < 0 || n > 17) return null;
  return today.getUTCFullYear() - n;
}

/** The age to show: from the birthday when there is one, or from the birth year (right to within a year). */
export function ageOfChild({ dateOfBirth, birthYear }, today = new Date()) {
  const dob = isoDate(String(dateOfBirth || "").slice(0, 10));
  if (dob) {
    const [y, m, d] = dob.split("-").map(Number);
    let age = today.getUTCFullYear() - y;
    if (today.getUTCMonth() + 1 < m || (today.getUTCMonth() + 1 === m && today.getUTCDate() < d)) age -= 1;
    return age >= 0 ? age : null;
  }
  const year = Number(birthYear);
  if (!Number.isInteger(year) || year < 1900) return null;
  const age = today.getUTCFullYear() - year;
  return age >= 0 ? age : null;
}

/**
 * What the desk or the portal sent for a child who comes alone, made safe: { child } or { error }.
 * Only the name is required. `partial` is an edit: only the fields that were sent are returned.
 */
export function readAloneChild(body, { partial = false, today = new Date() } = {}) {
  const has = (key) => Object.prototype.hasOwnProperty.call(body || {}, key);
  const child = {};
  if (!partial || has("childName")) {
    child.childName = personName(body?.childName);
    if (child.childName.length < 2) return { error: "Write the child's name." };
  }
  if (!partial || has("dateOfBirth")) {
    const raw = String(body?.dateOfBirth ?? "").trim();
    child.dateOfBirth = raw ? isoDate(raw) : null;
    if (raw && !child.dateOfBirth) return { error: "The date of birth must be a real date." };
    if (child.dateOfBirth && new Date(`${child.dateOfBirth}T00:00:00Z`) > today) return { error: "The date of birth cannot be in the future." };
  }
  if (!partial || has("age") || has("birthYear")) {
    const rawAge = String(body?.age ?? "").trim();
    const rawYear = String(body?.birthYear ?? "").trim();
    if (rawAge) {
      child.birthYear = birthYearFromAge(rawAge, today);
      if (child.birthYear === null) return { error: "The age must be a number from 0 to 17." };
    } else if (rawYear) {
      const year = Number(rawYear);
      if (!Number.isInteger(year) || year < today.getUTCFullYear() - 17 || year > today.getUTCFullYear()) return { error: "The birth year is not a child's." };
      child.birthYear = year;
    } else child.birthYear = null;
  }
  if (child.dateOfBirth) child.birthYear = Number(child.dateOfBirth.slice(0, 4));
  if (!partial || has("gender")) {
    const gender = String(body?.gender || "UNSPECIFIED").trim().toUpperCase();
    child.gender = GENDERS.has(gender) ? gender : "UNSPECIFIED";
  }
  if (!partial || has("schoolGrade")) child.schoolGrade = clean(body?.schoolGrade, 80) || null;
  if (!partial || has("homeArea")) child.homeArea = clean(body?.homeArea, 200) || null;
  if (!partial || has("adultName")) child.adultName = personName(body?.adultName) || null;
  if (!partial || has("adultPhone")) {
    const phone = clean(body?.adultPhone, 40);
    if (phone && phone.replace(/\D/g, "").length < 9) return { error: "The adult's phone number is too short." };
    child.adultPhone = phone || null;
  }
  if (!partial || has("notes")) child.notes = clean(body?.notes, 1200) || null;
  return { child };
}

/** The words of a typed name as SQL "like" patterns (every word must be in the child's name). [] = nothing to search. */
export function nameWords(query) {
  return clean(query, 80).toLowerCase().split(" ").filter((w) => w.length >= 1).slice(0, 4).map((w) => `%${w.replace(/[%_\\]/g, "\\$&")}%`);
}

/** How a child who comes alone goes home: nobody collects, the teacher or usher who let them go is the record. */
export const LEFT_ALONE_SQL = `exists (select 1 from church_household_children hc
  where hc.id = church_children_checkins.household_child_id and hc.church_id = church_children_checkins.church_id
    and hc.comes_alone and hc.parent_member_pk is null)`;
/** ...or the check-in itself is marked "came alone today" (a child who has a parent but walked in alone this week). */
export const LEFT_ALONE_TODAY_SQL = `(church_children_checkins.came_alone or ${LEFT_ALONE_SQL})`;
