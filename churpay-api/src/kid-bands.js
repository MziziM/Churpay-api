// Kids wristbands (founder 2026-10-28). Churpay makes the codes, never Excel and never the printer: 5 random characters
// from 31 that can't be mixed up (no 0/O, 1/I/L) and a 6th check character, so one wrong character or two swapped
// neighbours is never another child's band. Shown as TKZ-349; the QR holds CPK:TKZ349 and nothing about the child.
// A church's desk only accepts bands from the packs the owner gave it, and each band is used once.
import crypto from "node:crypto";

export const BAND_ALPHABET = "23456789ABCDEFGHJKMNPQRSTUVWXYZ";
export const BAND_PACK_SIZE = 500;
export const BAND_QR_PREFIX = "CPK:";

const fail = (status, message, code) => Object.assign(new Error(message), { status, code });

export function bandCheckChar(five) {
  let sum = 0;
  for (let i = 0; i < 5; i += 1) {
    const v = BAND_ALPHABET.indexOf(five[i]);
    if (v < 0) return "";
    sum += v * (i + 1);
  }
  return BAND_ALPHABET[sum % BAND_ALPHABET.length];
}

// "TKZ-349", "tkz349", "CPK:TKZ349" → "TKZ349"; anything that is not a real band code → ""
export function normalizeBandCode(value) {
  const raw = String(value || "").trim().toUpperCase().replace(/^CPK:/, "").replace(/[\s-]+/g, "");
  if (raw.length !== 6) return "";
  for (const ch of raw) if (!BAND_ALPHABET.includes(ch)) return "";
  return bandCheckChar(raw.slice(0, 5)) === raw[5] ? raw : "";
}

export const showBandCode = (code) => (code ? `${String(code).slice(0, 3)}-${String(code).slice(3)}` : "");
export const bandQrPayload = (code) => `${BAND_QR_PREFIX}${code}`;

export function makeBandCodes(count, taken = new Set(), randomInt = crypto.randomInt) {
  const out = [];
  const seen = new Set(taken);
  while (out.length < count) {
    let five = "";
    for (let i = 0; i < 5; i += 1) five += BAND_ALPHABET[randomInt(BAND_ALPHABET.length)];
    const code = five + bandCheckChar(five);
    if (seen.has(code)) continue;
    seen.add(code);
    out.push(code);
  }
  return out;
}

export function nextBatchId(lastId) {
  const n = Number(String(lastId || "").replace(/^B/, "")) || 0;
  return `B${String(n + 1).padStart(3, "0")}`;
}
export const packIdFor = (batchId, index) => `${batchId}-P${String(Math.floor(index / BAND_PACK_SIZE) + 1).padStart(2, "0")}`;

// the file the printer gets: a different QR and number on every band and its stub
export function bandPrinterCsv(rows) {
  const lines = ["No.,Band code,Stub code,QR code holds,Pack"];
  rows.forEach((r, i) => lines.push([i + 1, showBandCode(r.code), showBandCode(r.code), bandQrPayload(r.code), r.packId].join(",")));
  return lines.join("\r\n") + "\r\n";
}

export async function kidBandsFor(db, churchId) {
  try {
    const row = await db.oneOrNone(
      `select s.enabled,
              (select count(*)::int from kid_bands b where b.church_id = s.church_id and b.status = 'NEW') as "left"
         from church_kid_band_settings s where s.church_id = $1`,
      [churchId]
    );
    return { enabled: row?.enabled === true, left: Number(row?.left || 0) };
  } catch (err) {
    if (err?.code === "42P01") return { enabled: false, left: 0 }; // before the migration: everyone stays on stickers
    throw err;
  }
}

const dayText = (d) => new Date(d).toLocaleDateString("en-ZA", { day: "numeric", month: "short", timeZone: "Africa/Johannesburg" });

// put a band on a checked-in child: a real code, from this church's packs, never used. A new band on the same child
// (the first one tore) cancels the old one.
export async function attachBand(db, { churchId, checkInId, code }) {
  const band = normalizeBandCode(code);
  if (!band) throw fail(422, "That is not a band code. Check the number on the band.", "BAND_INVALID");
  return db.tx(async (t) => {
    const row = await t.oneOrNone("select code, church_id, status, checkin_id, used_at from kid_bands where code = $1 for update", [band]);
    if (!row) throw fail(409, "This band is not one of Churpay's bands.", "BAND_UNKNOWN");
    if (String(row.church_id || "") !== String(churchId)) throw fail(409, "This band is not from your church's packs. Use one of your own bands.", "BAND_OTHER_CHURCH");
    if (row.status === "USED" && String(row.checkin_id || "") === String(checkInId)) return { bandCode: band, already: true };
    if (row.status === "USED") throw fail(409, `This band was already used on ${dayText(row.used_at)}. Use a new band.`, "BAND_USED");
    if (row.status === "VOID") throw fail(409, "This band was cancelled. Use a new band.", "BAND_VOID");
    const checkIn = await t.oneOrNone(
      "select id, band_code, checked_out_at from church_children_checkins where church_id = $1 and id = $2 for update",
      [churchId, checkInId]
    );
    if (!checkIn) throw fail(404, "Check-in not found.", "NOT_FOUND");
    if (checkIn.checked_out_at) throw fail(409, "This child has already been picked up.", "ALREADY_PICKED_UP");
    if (checkIn.band_code) await t.none("update kid_bands set status = 'VOID' where code = $1 and status = 'USED'", [checkIn.band_code]);
    await t.none("update kid_bands set status = 'USED', checkin_id = $2, used_at = now() where code = $1", [band, checkInId]);
    await t.none("update church_children_checkins set band_code = $3, updated_at = now() where church_id = $1 and id = $2", [churchId, checkInId, band]);
    return { bandCode: band, replaced: checkIn.band_code || null };
  });
}

// at pickup the desk may scan the child's band instead of the parent's code: it opens that child's family code
export async function pickupTokenForBand(db, churchId, value) {
  const band = normalizeBandCode(value);
  if (!band) return null;
  const row = await db.oneOrNone(
    "select pickup_token from church_children_checkins where church_id = $1 and band_code = $2 limit 1",
    [churchId, band]
  ).catch((err) => (err?.code === "42703" ? null : Promise.reject(err)));
  return { band, pickupToken: row?.pickup_token || null };
}
