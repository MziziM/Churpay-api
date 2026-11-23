// An adult's gender (founder 2026-11-23: "add them becuase i think churches will want to know attendance reports
// using genders"). Asked on the member and visitor forms and in the app, never required: MALE, FEMALE, or null when
// it was not said. It is kept on the person's profile in their church (church_member_profiles.gender).

export function normalizeMemberGender(value) {
  const key = String(value || "").trim().toUpperCase();
  if (["MALE", "M", "MAN", "BOY"].includes(key)) return "MALE";
  if (["FEMALE", "F", "WOMAN", "GIRL"].includes(key)) return "FEMALE";
  return null;
}

/** Saves it. A person with no profile in this church yet gets one only when a gender was given. Returns what was kept. */
export async function saveMemberGender(db, churchId, memberPk, value) {
  const gender = normalizeMemberGender(value);
  if (!churchId || !memberPk) return gender;
  const done = await db.result("update church_member_profiles set gender = $3, updated_at = now() where church_id = $1 and member_pk = $2", [churchId, memberPk, gender]);
  if (!done.rowCount && gender) {
    await db.none(
      "insert into church_member_profiles (church_id, member_pk, gender) values ($1, $2, $3) on conflict (church_id, member_pk) do update set gender = excluded.gender",
      [churchId, memberPk, gender]
    );
  }
  return gender;
}

/** What is on record for this person in this church: MALE, FEMALE or null. */
export async function readMemberGender(db, churchId, memberPk) {
  if (!churchId || !memberPk) return null;
  const row = await db.oneOrNone("select gender from church_member_profiles where church_id = $1 and member_pk = $2", [churchId, memberPk]);
  return normalizeMemberGender(row?.gender);
}
