// What a member's sheet in the old app says, put where the member form shows it. (Founder 2026-11-24, Faith
// Tabernacle from Disciple Soft: "the form is not complete becuase the information on excel is not on member".)
// A move kept every extra column in the profile's custom fields, which no screen shows. This turns those columns
// into the profile's own fields (gender, ID number, address, occupation, join date, emergency contact, baptism),
// and whatever has no field of its own (marital status, title, a shared phone) becomes a line in the member's Notes.
import { normalizeMemberGender } from "./member-gender.js";

const norm = (x) => String(x || "").toLowerCase().replace(/[_\-./()#:]/g, " ").replace(/\s+/g, " ").trim();
const FIELDS = {
  gender: ["gender", "sex"],
  identification_number: ["id number", "id no", "id num", "identity number", "identity no", "rsa id", "sa id", "id", "national id", "passport", "passport number", "passport no", "id passport", "id passport number"],
  occupation: ["occupation", "career", "profession", "job", "job title", "work", "employment"],
  join_date: ["joined", "date joined", "join date", "membership date", "date of joining", "member since"],
  address_line1: ["address", "residential address", "home address", "physical address", "street address", "street", "address line 1"],
  suburb: ["suburb", "area", "township", "location"],
  city: ["city", "town"],
  province: ["province", "state", "region"],
  postal_code: ["postal code", "postcode", "zip", "post code", "code"],
  whatsapp_number: ["whatsapp", "whatsapp number", "whatsapp no"],
  tax_reference: ["tax reference", "tax number", "tax no", "income tax number", "tax ref"],
  emergency_contact_name: ["emergency contact", "emergency contact name", "next of kin", "next of kin name", "nok", "nok name"],
  emergency_contact_phone: ["emergency contact phone", "emergency contact number", "emergency phone", "emergency number", "next of kin phone", "next of kin number", "next of kin contact", "next of kin cell", "nok number", "nok phone"],
  emergency_contact_relation: ["emergency contact relation", "emergency contact relationship", "emergency relation", "next of kin relationship", "next of kin relation", "relationship", "nok relationship"],
  baptism_status: ["baptised", "baptized", "baptism", "water baptism", "water baptised", "water baptized", "baptism status", "is baptised", "is baptized"],
  baptism_date: ["baptism date", "date baptised", "date baptized", "date of baptism", "water baptism date"],
};
// kept by the move for its own use, never a note
const SKIP = new Set(["source", "nickname"]);
const LOOKUP = new Map(Object.entries(FIELDS).flatMap(([field, names]) => names.map((n) => [n, field])));
const isoDate = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || "").trim()) ? String(v).trim() : null);
const blank = (v) => /^(n\/?a|none|nil|null|-+|\.+|0)$/i.test(String(v || "").trim()) || !String(v || "").trim();

/** customFields → { columns: { gender, address_line1, … }, notes: ["Marital Status: Married", …] } */
export function profileFieldsFrom(customFields) {
  const columns = {}, notes = [], inFields = [], extras = {};
  for (const [key, raw] of Object.entries(customFields || {})) {
    const value = typeof raw === "string" ? raw.trim() : raw == null ? "" : String(raw);
    if (blank(value) || SKIP.has(norm(key))) continue;
    const field = LOOKUP.get(norm(key));
    let kept = null;
    if (field === "gender") kept = normalizeMemberGender(value);
    else if (field === "join_date" || field === "baptism_date") kept = isoDate(value);
    else if (field === "baptism_status") kept = /^(y|yes|true|1|x|baptised|baptized)$/i.test(value) ? "YES" : /^(n|no|false|not baptised|not baptized)$/i.test(value) ? "NO" : isoDate(value) ? "YES" : null;
    else if (field) kept = value.slice(0, field === "address_line1" ? 240 : 180);
    if (field === "baptism_status" && isoDate(value) && !columns.baptism_date) columns.baptism_date = isoDate(value);
    const line = `${String(key).replace(/^./, (c) => c.toUpperCase())}: ${value}`.slice(0, 300);
    if (field && kept != null && columns[field] == null) { columns[field] = kept; inFields.push(line); }
    else { notes.push(line); extras[String(key).replace(/^./, (c) => c.toUpperCase())] = value.slice(0, 300); }
  }
  if (columns.baptism_date && !columns.baptism_status) columns.baptism_status = "YES";
  // inFields: the same lines for columns that now have a field of their own (an earlier run may have put them in Notes)
  return { columns, notes, inFields, extras };
}
export const PROFILE_MOVE_COLUMNS = Object.keys(FIELDS);

/** The details a member carries that the form has no box of its own for (Marital Status, Languages…): { label: value }.
 *  Founder 2026-11-24: "add all the boxes so that all their deteals can appear". */
export function moreDetailsOf(customFields) {
  return profileFieldsFrom(customFields).extras;
}
/** Saves the "more details" boxes back onto the profile. An emptied box removes the detail. A label that is one of the
 *  form's own fields (gender, address…) or the move's own marker is never written here. */
export async function saveMoreDetails(db, churchId, memberPk, details) {
  if (!details || typeof details !== "object" || Array.isArray(details)) return;
  const row = await db.oneOrNone("select custom_fields from church_member_profiles where church_id = $1 and member_pk = $2", [churchId, memberPk]);
  if (!row) return;
  const custom = { ...(row.custom_fields || {}) };
  for (const [label, raw] of Object.entries(details).slice(0, 60)) {
    const name = String(label || "").trim().slice(0, 60);
    if (!name || LOOKUP.has(norm(name)) || SKIP.has(norm(name))) continue;
    const key = Object.keys(custom).find((k) => norm(k) === norm(name)) || name;
    const value = String(raw ?? "").trim().slice(0, 300);
    if (value) custom[key] = value; else delete custom[key];
  }
  await db.none("update church_member_profiles set custom_fields = $3::jsonb, updated_at = now() where church_id = $1 and member_pk = $2", [churchId, memberPk, JSON.stringify(custom)]);
}
