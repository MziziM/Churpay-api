import { buildBrandedInfoEmail } from "./email-branding.js";

function normalize(value) {
  return String(value || "").trim();
}

function normalizeIsoDate(value) {
  const date = normalize(value);
  return /^\d{4}-\d{2}-\d{2}$/.test(date) ? date : "";
}

function normalizeIsoTime(value) {
  const raw = normalize(value);
  const match = raw.match(/^([01]\d|2[0-3]):([0-5]\d)(?::[0-5]\d)?$/);
  if (!match) return "";
  return `${match[1]}:${match[2]}`;
}

function normalizeWebBaseUrl(value) {
  const base = normalize(value) || "https://churpay.com";
  return base.replace(/\/+$/, "");
}

function normalizeMode(value) {
  const mode = normalize(value).toLowerCase();
  if (["received", "confirmed", "rejected"].includes(mode)) return mode;
  return "received";
}

const BRAND = {
  navy: "#0f172a",
  teal: "#0ea5b7",
  amber: "#b45309",
};

function parseNoteFromMessage(message) {
  const text = String(message || "");
  const split = text.split(/\nNotes:\s*/i);
  if (split.length < 2) return "";
  return normalize(split.slice(1).join("\nNotes:\n"));
}

export function parseBookDemoMessageDetails(message) {
  const text = String(message || "");
  const slotMatch = text.match(/Preferred\s+slot:\s*(\d{4}-\d{2}-\d{2})(?:\s+([0-2]?\d:[0-5]\d))?/i);
  const timezoneMatch = text.match(/Timezone:\s*(.+)$/im);
  const meetingMatch = text.match(/Meeting\s*type:\s*(.+)$/im);

  return {
    preferredDate: normalizeIsoDate(slotMatch?.[1]),
    preferredTime: normalizeIsoTime(slotMatch?.[2]),
    timezone: normalize(timezoneMatch?.[1]),
    meetingType: normalize(meetingMatch?.[1]),
    notes: parseNoteFromMessage(text),
  };
}

export function resolveBookDemoDetails(input = {}) {
  const parsed = parseBookDemoMessageDetails(input?.message || "");
  return {
    preferredDate: normalizeIsoDate(input?.preferredDate || input?.preferred_date) || parsed.preferredDate || "",
    preferredTime: normalizeIsoTime(input?.preferredTime || input?.preferred_time) || parsed.preferredTime || "",
    timezone: normalize(input?.timezone) || parsed.timezone || "",
    meetingType: normalize(input?.meetingType || input?.meeting_type) || parsed.meetingType || "",
    notes: normalize(input?.notes) || parsed.notes || "",
  };
}

function detailsRows({ churchName, preferredDate, preferredTime, timezone, meetingType, bookingId }) {
  const rows = [];
  if (churchName) rows.push(["Church", churchName]);
  if (preferredDate || preferredTime) rows.push(["Slot", `${preferredDate || "-"} ${preferredTime || ""}`.trim()]);
  if (timezone) rows.push(["Timezone", timezone]);
  if (meetingType) rows.push(["Meeting", meetingType]);
  if (bookingId) rows.push(["Booking ID", bookingId]);
  return rows;
}

export function buildBookDemoCustomerEmail({
  mode = "received",
  fullName = "",
  churchName = "",
  preferredDate = "",
  preferredTime = "",
  timezone = "",
  meetingType = "",
  notes = "",
  bookingId = "",
  webBaseUrl = "https://churpay.com",
}) {
  const safeName = normalize(fullName) || "there";
  const safeMode = normalizeMode(mode);
  const detailRows = detailsRows({ churchName, preferredDate, preferredTime, timezone, meetingType, bookingId });
  const notesList = normalize(notes) ? [normalize(notes)] : [];
  const base = normalizeWebBaseUrl(webBaseUrl);

  if (safeMode === "confirmed") {
    const subject = "Your ChurPay demo booking is confirmed";
    const intro = `Hi ${safeName}, your demo session has been confirmed.`;
    return buildBrandedInfoEmail({
      subject,
      recipientName: safeName,
      headline: "Your Demo Is Confirmed",
      intro,
      statusPill: "CONFIRMED",
      details: detailRows,
      notes: [...notesList, "We look forward to meeting you."],
      actionLabel: "View ChurPay",
      actionUrl: `${base}/`,
      accent: BRAND.teal,
      webBaseUrl: base,
    });
  }

  if (safeMode === "rejected") {
    const subject = "Your ChurPay demo booking needs a new slot";
    const intro = `Hi ${safeName}, your selected slot is no longer available. Please choose another time and we’ll confirm quickly.`;
    return buildBrandedInfoEmail({
      subject,
      recipientName: safeName,
      headline: "Please Pick A New Slot",
      intro,
      statusPill: "REQUIRES NEW SLOT",
      details: detailRows,
      notes: notesList,
      actionLabel: "Book A New Demo",
      actionUrl: `${base}/book-demo`,
      accent: BRAND.amber,
      webBaseUrl: base,
    });
  }

  const subject = "We received your ChurPay demo booking";
  const intro = `Hi ${safeName}, thanks for booking a demo with ChurPay. We’ve received your request and will confirm the slot shortly.`;
  return buildBrandedInfoEmail({
    subject,
    recipientName: safeName,
    headline: "Demo Request Received",
    intro,
    statusPill: "RECEIVED",
    details: detailRows,
    notes: [...notesList, "We’ll email you once confirmed."],
    actionLabel: "Visit ChurPay",
    actionUrl: `${base}/`,
    accent: BRAND.navy,
    webBaseUrl: base,
  });
}

export function buildBookDemoAdminEmail({
  fullName = "",
  churchName = "",
  email = "",
  phone = "",
  preferredDate = "",
  preferredTime = "",
  timezone = "",
  meetingType = "",
  notes = "",
  bookingId = "",
  webBaseUrl = "https://churpay.com",
}) {
  const subject = `ChurPay demo booking request: ${normalize(churchName) || normalize(fullName) || "New lead"}`;
  const detailRows = [
    ["Lead name", normalize(fullName) || "-"],
    ["Church", normalize(churchName) || "-"],
    ["Email", normalize(email) || "-"],
    ["Phone", normalize(phone) || "-"],
    ...detailsRows({ churchName: "", preferredDate, preferredTime, timezone, meetingType, bookingId }),
  ].filter((row) => row[1] && row[1] !== "-");

  return buildBrandedInfoEmail({
    subject,
    recipientName: "Team",
    headline: "New Demo Booking Request",
    intro: "A new demo booking request was submitted and needs follow-up.",
    statusPill: "NEW LEAD",
    details: detailRows,
    notes: normalize(notes) ? [normalize(notes)] : [],
    actionLabel: "Open ChurPay",
    actionUrl: `${normalizeWebBaseUrl(webBaseUrl)}/`,
    accent: BRAND.navy,
    webBaseUrl,
  });
}
