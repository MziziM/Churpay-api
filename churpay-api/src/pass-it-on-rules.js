// Pass it on + Sound and camera rules (founder 2026-10-27; plans DMvtZLz7oVpGomStBqK1tn and BQ6Kqjzf7mVWASRq1BMNac).
// Pure functions, so tests/pass-it-on.unit.test.mjs can check them without a database.

export const COUNCIL_FROM = 5000; // value left on the register from which the council's minute is needed
export const MAX_OPEN_ASKS = 5; // one church cannot ask for everything
export const RELIST_MONTHS = 6; // a received item listed again within this says where it came from
export const OFFICE_ROLES = ["admin", "finance", "accountant"];
export const YES_ROLES = ["pastor", "finance", "accountant", "admin"]; // the pastor or the treasurer agrees to give

export const KINDS = { SOUND: "Sound", MUSIC: "Music", CAMERA: "Camera", SEATING: "Seating", KIDS: "Kids", KITCHEN: "Kitchen", TRANSPORT: "Transport", OTHER: "Other" };
export const CONDITIONS = { WORKING: "Working", NEEDS_FIX: "Needs a fix", FOR_PARTS: "For parts" };

/** Vehicles always need the council; anything worth COUNCIL_FROM or more on the register too. */
export function needsCouncil({ valueLeft, kind }) {
  return kind === "TRANSPORT" || (Number(valueLeft) || 0) >= COUNCIL_FROM;
}

/** Can this person give the yes? Never the person who listed it, unless the church has no one else who could. */
export function canGiveYes({ role, memberId, listedBy, otherApprovers }) {
  if (!YES_ROLES.includes(String(role || "").toLowerCase())) return { ok: false, why: "The pastor or the treasurer agrees to give church property." };
  if (memberId && listedBy && memberId === listedBy && otherApprovers > 0) return { ok: false, why: "Someone other than the person who listed it says yes." };
  return { ok: true };
}

/** Same province first, then the rest of the country; newest first inside each. */
export function sortForChurch(items, province) {
  const p = String(province || "").trim().toLowerCase();
  return [...items].sort((a, b) => {
    const na = p && String(a.province || "").trim().toLowerCase() === p ? 0 : 1;
    const nb = p && String(b.province || "").trim().toLowerCase() === p ? 0 : 1;
    if (na !== nb) return na - nb;
    return String(b.createdAt || "").localeCompare(String(a.createdAt || ""));
  });
}

/** What a listing may say about the condition; "needs a fix" must say what. */
export function checkCondition(condition, note) {
  if (!CONDITIONS[condition]) return "Choose the condition: Working, Needs a fix or For parts.";
  if (condition === "NEEDS_FIX" && !String(note || "").trim()) return "Say what needs fixing.";
  return null;
}

/** Book value left: cost less straight-line depreciation over the useful life, never below the salvage value. */
export function valueLeft(asset, today = new Date()) {
  const cost = (Number(asset.unit_cost) || 0) * (Number(asset.quantity) || 1);
  const salvage = Number(asset.salvage_value) || 0;
  if (asset.depreciation_method === "NONE" || !asset.useful_life_months || !asset.purchase_date) return Math.round(cost * 100) / 100;
  const bought = new Date(asset.purchase_date);
  const months = Math.max(0, (today.getFullYear() - bought.getFullYear()) * 12 + today.getMonth() - bought.getMonth());
  const left = cost - ((cost - salvage) * Math.min(months, asset.useful_life_months)) / asset.useful_life_months;
  return Math.round(Math.max(salvage, left) * 100) / 100;
}

/** GEAR-2026-0007 */
export function gearRef(year, n) {
  return `GEAR-${year}-${String(n).padStart(4, "0")}`;
}
