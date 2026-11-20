// A sign-up document that is not okay (founder 2026-11-20: "i want automated messages to send churches if documents are
// not okay and the email should have a link for them to update what is needed ... also in support"). The owner or support
// picks the document and a ready-made reason; the church gets an email with a link to a page where it sends the right file.
// The link is the only key: it can replace the documents that were asked for, and nothing else. The sums and words live
// here so they can be tested without a database.
import crypto from "node:crypto";

export const LINK_DAYS = 30;
export const MAX_UPLOADS_PER_DOCUMENT = 5;
export const MAX_DOCUMENT_BYTES = 10 * 1024 * 1024;

// `label` is what the church reads (the names on churpay.com/onboarding); the columns are where the file is kept.
export const ASK_DOCUMENTS = {
  cipc: {
    label: "CIPC or NPO registration",
    columns: ["cipc_document", "cipc_filename", "cipc_mime"],
    fallbackName: "cipc-document",
    reasons: [
      ["WRONG_DOCUMENT", "This is not a CIPC or NPO registration certificate."],
      ["NAME_DIFFERS", "The name on the certificate is not the church's name."],
      ["UNCLEAR", "The picture is not clear enough to read."],
      ["INCOMPLETE", "Pages are missing. Please send the whole certificate."],
    ],
  },
  bank: {
    label: "Proof of bank account",
    columns: ["bank_confirmation_document", "bank_confirmation_filename", "bank_confirmation_mime"],
    fallbackName: "bank-confirmation",
    reasons: [
      ["WRONG_DOCUMENT", "This is not a proof of bank account. Please send the bank's account confirmation letter or a stamped statement."],
      ["NOT_CHURCH_NAME", "The account is not in the church's name."],
      ["TOO_OLD", "The proof is older than three months."],
      ["DETAILS_DIFFER", "The account number on the proof is not the one on your sign-up."],
      ["UNCLEAR", "The picture is not clear enough to read."],
    ],
  },
  "representative-id": {
    label: "Representative's ID",
    columns: ["representative_id_document", "representative_id_filename", "representative_id_mime"],
    fallbackName: "representative-id-document",
    reasons: [
      ["WRONG_DOCUMENT", "This is not an ID document. Please send a South African ID or a passport."],
      ["NOT_THE_PERSON", "The ID is not for the person named on your sign-up."],
      ["EXPIRED", "The ID has expired."],
      ["UNCLEAR", "The picture is not clear enough to read."],
    ],
  },
  "proof-of-address": {
    label: "Proof of address",
    columns: ["proof_of_address_document", "proof_of_address_filename", "proof_of_address_mime"],
    fallbackName: "proof-of-address-document",
    reasons: [
      ["WRONG_DOCUMENT", "This is not a proof of address. Please send a utility bill, a bank statement or a lease."],
      ["TOO_OLD", "The proof is older than three months."],
      ["ADDRESS_DIFFERS", "The address is not the one on your sign-up."],
      ["UNCLEAR", "The picture is not clear enough to read."],
    ],
  },
  "representative-authorization": {
    label: "Authorisation letter or church resolution",
    columns: ["representative_authorization_document", "representative_authorization_filename", "representative_authorization_mime"],
    fallbackName: "representative-authorization-document",
    reasons: [
      ["WRONG_DOCUMENT", "This is not an authorisation letter or a church resolution."],
      ["NOT_SIGNED", "The letter is not signed."],
      ["NOT_THE_PERSON", "The letter does not name the person on your sign-up."],
      ["UNCLEAR", "The picture is not clear enough to read."],
    ],
  },
};
const ALIASES = { authorization: "representative-authorization" };
export const OTHER_REASON = "OTHER";

export function documentKey(value) {
  const key = String(value || "").trim().toLowerCase();
  const real = ALIASES[key] || key;
  return ASK_DOCUMENTS[real] ? real : null;
}

/** The lists the portals show: each document with its ready-made reasons, and "Something else" last. */
export function askCatalogue() {
  return Object.entries(ASK_DOCUMENTS).map(([type, d]) => ({
    type,
    label: d.label,
    reasons: [...d.reasons.map(([code, text]) => ({ code, text })), { code: OTHER_REASON, text: "Something else" }],
  }));
}

const clean = (v, max) => String(v ?? "").replace(/\s+/g, " ").trim().slice(0, max);

/**
 * What the portal sent, made safe: [{ documentType, reasonCode, reason, note }] or { error }.
 * "Something else" needs a note, because the note is then the whole reason.
 */
export function readAsk(body) {
  const list = Array.isArray(body?.items) ? body.items : body?.documentType ? [body] : [];
  if (!list.length) return { error: "Choose the document that is not okay." };
  const seen = new Set();
  const items = [];
  for (const raw of list) {
    const documentType = documentKey(raw?.documentType);
    if (!documentType) return { error: "That document is not one a church uploads." };
    if (seen.has(documentType)) return { error: "Each document can be listed once." };
    seen.add(documentType);
    const reasonCode = String(raw?.reasonCode || "").trim().toUpperCase();
    const note = clean(raw?.note, 400);
    const ready = ASK_DOCUMENTS[documentType].reasons.find(([code]) => code === reasonCode);
    if (!ready && reasonCode !== OTHER_REASON) return { error: "Choose what is wrong with the document." };
    if (!ready && !note) return { error: "Say what is wrong with the document." };
    items.push({ documentType, reasonCode, reason: ready ? ready[1] : note, note: ready ? note : "" });
  }
  return { items };
}

export function newLinkToken() {
  const token = crypto.randomBytes(24).toString("base64url");
  return { token, tokenHash: hashToken(token) };
}
export const hashToken = (token) => crypto.createHash("sha256").update(String(token || "")).digest("hex");
export const tokenLooksRight = (token) => /^[A-Za-z0-9_-]{24,64}$/.test(String(token || ""));
export const askLink = (apiBaseUrl, token) => `${String(apiBaseUrl || "https://api.churpay.com").replace(/\/+$/, "")}/f/d/${token}`;

const ALLOWED = {
  "application/pdf": (b) => b.subarray(0, 5).toString("latin1") === "%PDF-",
  "image/jpeg": (b) => b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff,
  "image/png": (b) => b.subarray(0, 8).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])),
  "image/webp": (b) => b.subarray(0, 4).toString("latin1") === "RIFF" && b.subarray(8, 12).toString("latin1") === "WEBP",
};

/** The file the church sent: { buffer, mime, filename } or { error }. The first bytes must match the type it claims. */
export function readUpload(raw, fallbackName) {
  const mime = String(raw?.mime || raw?.mimeType || "").trim().toLowerCase();
  let base64 = String(raw?.base64 || raw?.data || "").trim();
  const dataUri = base64.match(/^data:([^;]+);base64,(.+)$/i);
  if (dataUri) base64 = dataUri[2];
  if (!base64) return { error: "Choose a file to send." };
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(base64)) return { error: "The file did not arrive whole. Please try again." };
  const buffer = Buffer.from(base64, "base64");
  if (!buffer.length) return { error: "Choose a file to send." };
  if (buffer.length > MAX_DOCUMENT_BYTES) return { error: "The file must be 10 MB or smaller." };
  if (!ALLOWED[mime] || !ALLOWED[mime](buffer)) return { error: "Send a PDF or a picture (JPG, PNG or WEBP)." };
  const filename = String(raw?.filename || raw?.name || "").replace(/[^\w.\- ]+/g, "").trim().slice(0, 120) || fallbackName;
  return { buffer, mime, filename };
}

/** The email to the church. One email lists every document that was asked for, each with its reason. */
export function askEmailParts({ churchName, adminFullName, items, link }) {
  const one = items.length === 1;
  return {
    subject: one ? `${ASK_DOCUMENTS[items[0].documentType].label}: please send it again` : "Your Churpay sign-up: documents to send again",
    recipientName: String(adminFullName || "").trim() || "there",
    headline: one ? "One document to send again" : "Documents to send again",
    intro: `We looked at the sign-up for ${churchName || "your church"}. ${one ? "One document is" : "These documents are"} not right yet, so we cannot approve the church.`,
    details: items.map((it) => [ASK_DOCUMENTS[it.documentType].label, it.note ? `${it.reason} ${it.note}` : it.reason]),
    notes: [`The link works for ${LINK_DAYS} days. Everything else on your sign-up stays as it is.`],
    actionLabel: one ? "Send the right document" : "Send the right documents",
    actionUrl: link,
  };
}

// The link is kept sealed (AES-256-GCM under a key made from the server's own secret) so the portals can offer it again
// as a WhatsApp message. The church's page is still checked against token_hash only.
const sealKey = (secret) => crypto.createHash("sha256").update(`churpay:document-ask-link:${secret}`).digest();
export function sealLinkToken(token, secret) {
  if (!token || !secret) return null;
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", sealKey(secret), iv);
  const body = Buffer.concat([cipher.update(String(token), "utf8"), cipher.final()]);
  return `v1.${iv.toString("base64url")}.${cipher.getAuthTag().toString("base64url")}.${body.toString("base64url")}`;
}
export function openLinkToken(sealed, secret) {
  try {
    const [v, iv, tag, body] = String(sealed || "").split(".");
    if (v !== "v1" || !secret) return "";
    const decipher = crypto.createDecipheriv("aes-256-gcm", sealKey(secret), Buffer.from(iv, "base64url"));
    decipher.setAuthTag(Buffer.from(tag, "base64url"));
    return Buffer.concat([decipher.update(Buffer.from(body, "base64url")), decipher.final()]).toString("utf8");
  } catch (_err) {
    return "";
  }
}

/** A South African number as WhatsApp wants it (27…), or "" when it is not a phone number. */
export function whatsappDigits(phone) {
  let digits = String(phone || "").replace(/\D/g, "");
  if (digits.startsWith("00")) digits = digits.slice(2);
  if (digits.startsWith("0")) digits = `27${digits.slice(1)}`;
  else if (digits.length === 9) digits = `27${digits}`;
  return digits.length >= 11 && digits.length <= 15 ? digits : "";
}

/** The same message as the email, as a WhatsApp link the owner or support opens and sends themselves. "" without a phone. */
export function askWhatsappUrl({ phone, churchName, adminFullName, items, link }) {
  const digits = whatsappDigits(phone);
  if (!digits || !items?.length || !link) return "";
  const name = String(adminFullName || "").trim();
  const lines = [
    `Hello${name ? ` ${name}` : ""}, this is Churpay.`,
    `We looked at the sign-up for ${churchName || "your church"}. ${items.length === 1 ? "One document is" : "These documents are"} not right yet:`,
    ...items.map((it) => `• ${ASK_DOCUMENTS[it.documentType]?.label || "Document"}: ${it.note ? `${it.reason} ${it.note}` : it.reason}`),
    `Please send ${items.length === 1 ? "the right one" : "the right ones"} here: ${link}`,
  ];
  return `https://wa.me/${digits}?text=${encodeURIComponent(lines.join("\n"))}`;
}

/** What a portal shows on a document card: the newest ask for that document, or null. */
export function latestAskByDocument(rows) {
  const by = {};
  for (const r of rows || []) {
    const cur = by[r.documentType];
    if (!cur || new Date(r.askedAt) > new Date(cur.askedAt)) by[r.documentType] = r;
  }
  return by;
}
