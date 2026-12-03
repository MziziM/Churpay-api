// Deceased and left church (founder 2026-12-03: "i want to add deceased and left church button on members and tab").
// The rules every part of Churpay shares, with no database or network of their own, so the senders, the sign-in and
// the lists can all use them: who counts as departed, which messages stop, how a date and a note are checked.
//
// A person is departed from a church while member_departures has an open row (returned_at is null) for that church and
// that person. It is per church: someone who later joins another church is not departed there, because every check
// below matches the person's CURRENT church (members.church_id).

export const DEPARTURE_KINDS = Object.freeze(["DECEASED", "LEFT"]);
export const DEPARTURE_NOTE_MAX = 200;
export const DEPARTURE_TZ = "Africa/Johannesburg";

/** SQL: the person in `alias` (a members row) is not marked deceased or left by their current church. */
export function notDepartedSql(alias = "m") {
  return `not exists (select 1 from member_departures md_open where md_open.member_pk = ${alias}.id and md_open.church_id = ${alias}.church_id and md_open.returned_at is null)`;
}

/** SQL: the same, for a member id and a church id held in other columns or parameters. */
export function notDepartedFromSql(memberPkExpr, churchIdExpr) {
  return `not exists (select 1 from member_departures md_open where md_open.member_pk = ${memberPkExpr} and md_open.church_id = ${churchIdExpr} and md_open.returned_at is null)`;
}

// A person who LEFT still gets what they asked for themselves or what keeps a child safe: the receipt for a gift they
// made, their ticket, a child's check-in and pick-up, the answer to their prayer, a visit they make. Everything else
// from that church (reminders, birthday wishes, broadcasts, invites, nudges) stops. A DECEASED person gets nothing.
export const STILL_SENT_AFTER_LEAVING = Object.freeze({
  types: new Set([
    "PAYMENT_COMPLETED",
    "PAYMENT_FAILED",
    "PAYMENT_UPDATED",
    "PAYMENT_CANCELLED",
    "GIVING_CONFIRMED",
    "CASH_CONFIRMED",
    "CASH_RECORDED",
    "CASH_REJECTED",
    "PLEDGE_MADE",
    "CHURCH_EVENT_TICKET_PAID",
    "CHURCH_EVENT_CHECKED_IN",
    "CHILD_CHECKIN_CREATED",
    "CHILD_PICKUP_COMPLETED",
    "PRAYER_REQUEST_RECEIVED",
    "PRAYER_REQUEST_REPLY",
    "VISITING_CHECKIN_ASK",
    "HOUSEHOLD_INVITE",
    "TEST",
  ]),
  templates: new Set(["giving_receipt", "event_ticket", "checkin_confirm", "pickup_code", "pickup_collected_notice"]),
});

/** Does this person's mark stop this message? `departure` is { kind } or null. */
export function departureStopsMessage(departure, { type = null, templateKey = null } = {}) {
  if (!departure) return false;
  const kind = String(departure.kind || "").toUpperCase();
  if (kind === "DECEASED") return true;
  if (kind !== "LEFT") return false;
  if (type && STILL_SENT_AFTER_LEAVING.types.has(String(type).toUpperCase())) return false;
  if (templateKey && STILL_SENT_AFTER_LEAVING.templates.has(String(templateKey))) return false;
  return true;
}

/** The open mark on this person in this church, or null. A database without the table yet answers null. */
export async function openDepartureFor(conn, churchId, memberPk) {
  if (!conn || !churchId || !memberPk) return null;
  try {
    return await conn.oneOrNone(
      `select kind, departed_on as "date" from member_departures where church_id = $1 and member_pk = $2 and returned_at is null limit 1`,
      [churchId, memberPk]
    );
  } catch (err) {
    if (err?.code === "42P01" || err?.code === "42703" || err?.code === "22P02") return null;
    throw err;
  }
}

export const ACCOUNT_CLOSED_MESSAGE = "This account has been closed by the church. If this is a mistake, please contact the church office.";

/** Sign-in is refused (403 ACCOUNT_CLOSED, never 401) for a person their current church marked as deceased. */
export async function signInClosedFor(conn, member) {
  const churchId = member?.church_id || member?.organization_id || member?.churchId || null;
  if (!member?.id || !churchId) return false;
  const open = await openDepartureFor(conn, churchId, member.id);
  return String(open?.kind || "").toUpperCase() === "DECEASED";
}

export function accountClosedError() {
  return Object.assign(new Error(ACCOUNT_CLOSED_MESSAGE), { code: "ACCOUNT_CLOSED", status: 403, statusCode: 403 });
}

// recurring_givings.frequency holds the PayFast codes (parseRecurringFrequency in routes.payments.js)
const FREQUENCY_WORDS = Object.freeze({ 1: "weekly", 2: "biweekly", 3: "monthly", 4: "quarterly", 5: "biannually", 6: "annually" });
export function frequencyWord(code) {
  return FREQUENCY_WORDS[Number(code)] || "monthly";
}

/** Rand as a number, to the cent ("500.00" -> 500, "149.5" -> 149.5). */
export function randAmount(value) {
  const n = Math.round(Number(value || 0) * 100) / 100;
  return Number.isFinite(n) ? n : 0;
}

/** Today in South Africa as YYYY-MM-DD. */
export function todayInSouthAfrica(now = new Date()) {
  return new Intl.DateTimeFormat("en-CA", { timeZone: DEPARTURE_TZ, year: "numeric", month: "2-digit", day: "2-digit" }).format(now);
}

/** Checks what the office typed. Returns { kind, date, note } or { error: { code, message } }. */
export function readDepartureInput(body = {}, now = new Date()) {
  const kind = String(body?.kind || "").trim().toUpperCase();
  if (!DEPARTURE_KINDS.includes(kind)) {
    return { error: { code: "INVALID_KIND", message: "Choose Deceased or Left church." } };
  }
  const date = String(body?.date || "").trim();
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(date);
  const real = match && (() => {
    const d = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
    return d.getUTCFullYear() === Number(match[1]) && d.getUTCMonth() === Number(match[2]) - 1 && d.getUTCDate() === Number(match[3]);
  })();
  if (!real || date < "1900-01-01") {
    return { error: { code: "INVALID_DATE", message: "Enter the date as YYYY-MM-DD." } };
  }
  if (date > todayInSouthAfrica(now)) {
    return { error: { code: "INVALID_DATE", message: "The date cannot be in the future." } };
  }
  const rawNote = body?.note === undefined || body?.note === null ? "" : String(body.note);
  const note = rawNote.trim();
  if (note.length > DEPARTURE_NOTE_MAX) {
    return { error: { code: "NOTE_TOO_LONG", message: `Keep the note to ${DEPARTURE_NOTE_MAX} characters.` } };
  }
  return { kind, date, note: note || null };
}

/** The result note a closed follow-up gets. */
export function followupClosedNote(kind) {
  return String(kind).toUpperCase() === "DECEASED" ? "Closed: marked as deceased" : "Closed: left the church";
}
