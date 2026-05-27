import crypto from "node:crypto";

// Keep this compatible with legacy UUID-like ids already stored in production.
const UUID_REGEX = /^[0-9a-fA-F-]{36}$/;
const EVENT_TICKET_TOKEN_VERSION = 1;

function normalize(value) {
  return String(value || "").trim();
}

function normalizeKind(value) {
  const key = normalize(value).toUpperCase();
  if (key === "MEMBER" || key === "EXTERNAL") return key;
  return "";
}

function resolveSigningSecret() {
  const explicit = normalize(process.env.EVENT_TICKET_SIGNING_SECRET || process.env.CHURCH_EVENT_TICKET_SIGNING_SECRET);
  if (explicit) return explicit;
  const jwtSecret = normalize(process.env.JWT_SECRET);
  if (jwtSecret) return jwtSecret;
  return "churpay-event-ticket-secret";
}

function signEncodedPayload(encodedPayload) {
  return crypto.createHmac("sha256", resolveSigningSecret()).update(encodedPayload).digest("base64url");
}

export function buildEventTicketToken({
  kind,
  churchId,
  eventId,
  registrationId,
  memberPk = null,
  externalRegistrationId = null,
} = {}) {
  const normalizedKind = normalizeKind(kind);
  const safeChurchId = normalize(churchId);
  const safeEventId = normalize(eventId);
  const safeRegistrationId = normalize(registrationId);
  const safeMemberPk = normalize(memberPk);
  const safeExternalRegistrationId = normalize(externalRegistrationId);

  if (!normalizedKind) throw new Error("kind must be MEMBER or EXTERNAL");
  if (!UUID_REGEX.test(safeChurchId)) throw new Error("churchId is required");
  if (!UUID_REGEX.test(safeEventId)) throw new Error("eventId is required");
  if (!UUID_REGEX.test(safeRegistrationId)) throw new Error("registrationId is required");
  // Legacy rows can miss member/external ids; bind tokens primarily to registration id.

  const payload = {
    v: EVENT_TICKET_TOKEN_VERSION,
    k: normalizedKind === "MEMBER" ? "M" : "E",
    cid: safeChurchId,
    eid: safeEventId,
    rid: safeRegistrationId,
    mpk: normalizedKind === "MEMBER" ? safeMemberPk || null : null,
    xrid: normalizedKind === "EXTERNAL" ? safeExternalRegistrationId || safeRegistrationId : null,
    iat: Date.now(),
  };
  const encodedPayload = Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
  const signature = signEncodedPayload(encodedPayload);
  return `${encodedPayload}.${signature}`;
}

export function parseEventTicketToken(token) {
  const raw = normalize(token);
  if (!raw || !raw.includes(".")) return null;
  const [encodedPayload, signature] = raw.split(".", 2);
  if (!encodedPayload || !signature) return null;
  const expectedSignature = signEncodedPayload(encodedPayload);
  const actualBuffer = Buffer.from(signature);
  const expectedBuffer = Buffer.from(expectedSignature);
  if (actualBuffer.length !== expectedBuffer.length) return null;
  if (!crypto.timingSafeEqual(actualBuffer, expectedBuffer)) return null;

  let parsed;
  try {
    parsed = JSON.parse(Buffer.from(encodedPayload, "base64url").toString("utf8"));
  } catch (_err) {
    return null;
  }
  if (!parsed || Number(parsed.v) !== EVENT_TICKET_TOKEN_VERSION) return null;

  const kind = parsed.k === "M" ? "MEMBER" : parsed.k === "E" ? "EXTERNAL" : "";
  const churchId = normalize(parsed.cid);
  const eventId = normalize(parsed.eid);
  const registrationId = normalize(parsed.rid);
  const memberPk = normalize(parsed.mpk);
  const externalRegistrationId = normalize(parsed.xrid);
  if (!kind || !UUID_REGEX.test(churchId) || !UUID_REGEX.test(eventId) || !UUID_REGEX.test(registrationId)) return null;
  return {
    kind,
    churchId,
    eventId,
    registrationId,
    memberPk: kind === "MEMBER" ? memberPk || null : null,
    externalRegistrationId: kind === "EXTERNAL" ? externalRegistrationId || registrationId : null,
    issuedAt: Number(parsed.iat) || null,
  };
}

export function resolvePublicBaseUrl() {
  const explicit = normalize(process.env.PUBLIC_BASE_URL || process.env.API_BASE_URL);
  if (explicit) return explicit.replace(/\/+$/, "");
  return "https://api.churpay.com";
}

export function buildEventTicketWebUrl(token, baseUrl = resolvePublicBaseUrl()) {
  const safeToken = normalize(token);
  if (!safeToken) return "";
  return `${String(baseUrl || resolvePublicBaseUrl()).replace(/\/+$/, "")}/event-ticket.html?ticket=${encodeURIComponent(safeToken)}`;
}

export function buildEventTicketShortUrl(ticketCode, baseUrl = resolvePublicBaseUrl()) {
  const safeCode = normalize(ticketCode).toUpperCase();
  if (!safeCode) return "";
  return `${String(baseUrl || resolvePublicBaseUrl()).replace(/\/+$/, "")}/api/t/${encodeURIComponent(safeCode)}`;
}

export function buildEventTicketCode(token) {
  const raw = normalize(token);
  if (!raw) return "";
  const digest = crypto.createHash("sha1").update(raw).digest("hex").toUpperCase();
  return `EVT-${digest.slice(0, 4)}-${digest.slice(4, 8)}-${digest.slice(8, 12)}`;
}

export function buildEventTicketQrImageUrl(qrValue) {
  const safe = normalize(qrValue);
  if (!safe) return "";
  return `https://quickchart.io/qr?size=280&margin=1&text=${encodeURIComponent(safe)}`;
}

export function extractEventTicketToken(input) {
  const raw = normalize(input);
  if (!raw) return "";
  if (raw.includes(".") && !/\s/.test(raw)) return raw;
  try {
    const parsed = new URL(raw);
    const fromQuery = normalize(parsed.searchParams.get("ticket"));
    if (fromQuery) return fromQuery;
  } catch (_err) {
    // Ignore URL parsing failures.
  }
  try {
    const parsedRelative = new URL(raw, "https://api.churpay.com");
    const fromRelative = normalize(parsedRelative.searchParams.get("ticket"));
    if (fromRelative) return fromRelative;
  } catch (_err) {
    // Ignore URL parsing failures.
  }
  return "";
}
