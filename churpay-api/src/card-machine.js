// Card machines: Churpay's own app on WAPPoint PrintPOS/MiniPOS terminals (founder 2026-11-05 "start building").
// The app asks WAPPoint's payment app (WiseCashier, Android intent "com.wiseasy.transaction.call") to take the card.
// A gift is only recorded once WAPPoint's server sends the SIGNED result to /webhooks/paycloud: the terminal's own
// "approved" answer is shown to the giver but never trusted on its own (a device account could fake it, and a
// recorded gift becomes an 18A tax certificate).
//
// Off everywhere until switched on: CARD_MACHINE_ENABLED=1 (all churches) or CARD_MACHINE_CHURCH_IDS=<id,id> (pilot).
// PayCloud settings (from WAPPoint once the agreement is signed):
//   PAYCLOUD_APP_ID              the 18-character appId the terminal call needs
//   PAYCLOUD_GATEWAY_PUBLIC_KEY  the gateway RSA public key that signs the result notices (PEM, or the bare base64)
// Docs read 2026-11-05: developers.paycloud.africa SameTerminalAppIntegration, Sign, transaction-result-notification.
// The notice's field list is NOT in the public pages, so readPaycloudNotice() accepts the likely names and the first
// live test must confirm them (see the TODO there).
import crypto from "node:crypto";

export const CARD_MACHINE_DEVICE_MODE = "CARD";
export const CARD_MACHINE_CHANNEL = "card_machine";
export const CARD_MACHINE_PROVIDER = "wappoint";
export const CARD_MACHINE_SOURCE = "CARD_MACHINE";
export const PAYCLOUD_INTENT_ACTION = "com.wiseasy.transaction.call";
export const PAYCLOUD_APPROVED = "00";
// The terminal call takes the amount in cents as a 12-digit string; R50 000 is plenty for one gift on one card.
export const CARD_MACHINE_MAX_GIFT_RAND = 50000;

function envList(value) {
  return String(value || "")
    .split(/[\s,]+/)
    .map((item) => item.trim().toLowerCase())
    .filter(Boolean);
}

export function isCardMachineEnabled(churchId, env = process.env) {
  const flag = String(env.CARD_MACHINE_ENABLED || "").trim().toLowerCase();
  if (["1", "true", "yes", "on"].includes(flag)) return true;
  const id = String(churchId || "").trim().toLowerCase();
  return Boolean(id) && envList(env.CARD_MACHINE_CHURCH_IDS).includes(id);
}

const UUID_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Card giving for one church (founder 2026-11-06): the owner's switch in Owner › Growth › Card giving
// (church_card_giving_settings), or the env overrides above for pilots and tests.
export async function loadCardGiving(db, churchId, env = process.env) {
  let row = null;
  if (UUID_TEXT.test(String(churchId || ""))) {
    try {
      row = await db.oneOrNone(
        `select enabled, merchant_no as "merchantNo", halo_merchant_id as "haloMerchantId"
           from church_card_giving_settings where church_id = $1`,
        [churchId]
      );
    } catch (err) {
      if (err?.code === "42703") {
        // halo column not added yet
        row = await db.oneOrNone(`select enabled, merchant_no as "merchantNo" from church_card_giving_settings where church_id = $1`, [churchId]);
      } else if (err?.code !== "42P01") throw err; // table not made yet: env switches only
    }
  }
  return {
    enabled: isCardMachineEnabled(churchId, env) || row?.enabled === true,
    merchantNo: row?.merchantNo || null,
    haloMerchantId: row?.haloMerchantId || null,
  };
}

// A WAPPoint notice must come from the church's own WAPPoint merchant account, or the money (paid to that account) and
// the gift (recorded for this church) could belong to different churches. Without a stored merchant number only a
// non-production server accepts notices, for local tests.
export function checkNoticeMerchant({ expected, received, production }) {
  const want = String(expected || "").trim();
  const got = String(received || "").trim();
  if (want) return got === want ? { ok: true } : { ok: false, reason: got ? "merchant number differs" : "notice has no merchant number" };
  return production ? { ok: false, reason: "church has no WAPPoint merchant number" } : { ok: true };
}

export function cardMachinePaymentConfig(env = process.env) {
  const base = String(env.PUBLIC_BASE_URL || env.BASE_URL || "https://api.churpay.com").replace(/\/+$/, "");
  const appId = String(env.PAYCLOUD_APP_ID || "").trim();
  return {
    intentAction: PAYCLOUD_INTENT_ACTION,
    version: "A01",
    appId: appId || null,
    paymentScenario: "CARD",
    notifyUrl: `${base}/webhooks/paycloud`,
    ready: appId.length === 18,
  };
}

// R 500,00 -> "000000050000"
export function toPaycloudAmt(rand) {
  const cents = Math.round(Number(rand) * 100);
  if (!Number.isFinite(cents) || cents <= 0 || cents > 999999999999) return null;
  return String(cents).padStart(12, "0");
}

// "000000050000" -> 500
export function fromPaycloudAmt(amt) {
  const digits = String(amt ?? "").trim();
  if (!/^\d{1,12}$/.test(digits)) return null;
  return Math.round(Number(digits)) / 100;
}

// Unique in Churpay's system (PayCloud refuses a repeat with M016). Letters and digits only, 20 characters.
export function makeBusinessOrderNo(now = Date.now()) {
  return `CPM${Number(now).toString(36).toUpperCase()}${crypto.randomBytes(5).toString("hex").toUpperCase()}`.slice(0, 32);
}

// Givers see only the last 4 digits ("082 ••• 4471"), as on the design.
export function maskPhone(phone) {
  const digits = String(phone || "").replace(/\D+/g, "");
  if (digits.length < 7) return "";
  const local = digits.startsWith("27") && digits.length === 11 ? `0${digits.slice(2)}` : digits;
  return `${local.slice(0, 3)} ••• ${local.slice(-4)}`;
}

export function initialsFor(name) {
  const parts = String(name || "")
    .trim()
    .split(/\s+/)
    .filter(Boolean);
  if (!parts.length) return "";
  const first = parts[0][0] || "";
  const last = parts.length > 1 ? parts[parts.length - 1][0] || "" : parts[0][1] || "";
  return `${first}${last}`.toUpperCase();
}

// What WiseCashier handed back to the app. Stored on the gift for support; it never makes a gift PAID.
// WiseCashier result codes (SameTerminalAppIntegration appendix, checked 2026-11-06).
// Stopped before any money moved: the gift can be closed as cancelled.
export const PAYCLOUD_CANCEL_CODES = new Set(["G003", "K026"]); // PIN entry cancelled, cancelled by the operator
// The network or the bank didn't answer: the card MAY have been charged. Never close these gifts from the machine's
// answer; they stay waiting until WAPPoint's signed notice says paid or failed. No answer at all is treated the same.
export const PAYCLOUD_UNCLEAR_CODES = new Set(["J000", "J001", "J002", "J003", "J004", "J005", "J006", "K027", "K037", "N002", "N003", "Z000"]);
export function isUnclearTerminalResult(result) {
  const code = String(result ?? "").trim().toUpperCase();
  return !code || PAYCLOUD_UNCLEAR_CODES.has(code);
}

export function summarizeTerminalResult(input = {}) {
  const result = String(input.result ?? "").trim().slice(0, 8);
  let transData = input.transData;
  if (typeof transData === "string") {
    try {
      transData = JSON.parse(transData);
    } catch (_err) {
      transData = {};
    }
  }
  if (!transData || typeof transData !== "object" || Array.isArray(transData)) transData = {};
  const pick = (key, max = 40) => {
    const value = transData[key];
    return value == null ? null : String(value).trim().slice(0, max) || null;
  };
  const cardNo = pick("cardNo", 19);
  return {
    result: result || null,
    approved: result === PAYCLOUD_APPROVED,
    unclear: result !== "PRACTICE" && result !== PAYCLOUD_APPROVED && isUnclearTerminalResult(result),
    resultMsg: String(input.resultMsg ?? "").trim().slice(0, 160) || null,
    transactionId: pick("transactionID", 40),
    authCode: pick("authCode", 6),
    refNo: pick("refNo", 12),
    // keep only the last 4 digits even if the terminal sends more
    cardLast4: cardNo ? cardNo.replace(/\D+/g, "").slice(-4) || null : null,
    entryMode: pick("entryMode", 2),
    cardType: pick("cardType", 2),
    transDate: pick("transDate", 8),
    transTime: pick("transTime", 6),
    reportedAt: new Date().toISOString(),
  };
}

// PayCloud signing rules: every parameter except `sign` and empty values, sorted by name (ASCII), key=value joined
// with "&"; nested objects as JSON text.
export function buildPaycloudSignContent(params = {}) {
  return Object.keys(params || {})
    .filter((key) => key !== "sign")
    .filter((key) => {
      const value = params[key];
      return value !== null && value !== undefined && String(typeof value === "object" ? JSON.stringify(value) : value) !== "";
    })
    .sort()
    .map((key) => {
      const value = params[key];
      return `${key}=${typeof value === "object" ? JSON.stringify(value) : String(value)}`;
    })
    .join("&");
}

function publicKeyObject(raw) {
  const text = String(raw || "").trim().replace(/\\n/g, "\n");
  if (!text) return null;
  if (text.includes("-----BEGIN")) return crypto.createPublicKey(text);
  const body = text.replace(/\s+/g, "");
  const der = Buffer.from(body, "base64");
  try {
    return crypto.createPublicKey({ key: der, format: "der", type: "spki" });
  } catch (_err) {
    return crypto.createPublicKey({ key: der, format: "der", type: "pkcs1" });
  }
}

// SHA256WithRSA. The docs write base64UrlEncode but their example is plain base64, so both are accepted.
export function verifyPaycloudSignature(params, publicKeyRaw) {
  const sign = String(params?.sign || "").trim();
  if (!sign) return false;
  let key;
  try {
    key = publicKeyObject(publicKeyRaw);
  } catch (_err) {
    return false;
  }
  if (!key) return false;
  const content = Buffer.from(buildPaycloudSignContent(params), "utf8");
  const candidates = [sign.replace(/-/g, "+").replace(/_/g, "/")];
  for (const candidate of candidates) {
    try {
      const signature = Buffer.from(candidate, "base64");
      if (signature.length && crypto.verify("sha256", content, key, signature)) return true;
    } catch (_err) {
      // try the next form
    }
  }
  return false;
}

// The notice body may come as JSON or as a form. Keep the values as text so the signature is checked on what was sent.
export function parsePaycloudNoticeBody(rawBody, contentType = "") {
  const text = Buffer.isBuffer(rawBody) ? rawBody.toString("utf8") : String(rawBody || "");
  const trimmed = text.trim();
  if (!trimmed) return {};
  if (/json/i.test(contentType) || trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed);
      return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
    } catch (_err) {
      return {};
    }
  }
  return Object.fromEntries(new URLSearchParams(trimmed));
}

const SUCCESS_STATUSES = new Set(["00", "2", "SUCCESS", "SUCCEEDED", "PAID", "APPROVED", "TRADE_SUCCESS"]);
// PayCloud TransStatus (gw.paycloud.world/docs dictionary, read 2026-11-06): 9 created, 0 paying or refunding,
// 1 closed, 2 successful, 3 cancelled.
const FAILED_STATUSES = new Set(["1", "3", "FAIL", "FAILED", "CLOSED", "CANCELLED", "CANCELED", "DECLINED", "REVERSED"]);

function firstText(params, keys) {
  for (const key of keys) {
    const value = params?.[key];
    if (value !== null && value !== undefined && String(value).trim() !== "") return String(value).trim();
  }
  return "";
}

// TODO(first live test): confirm the field names against a real WAPPoint notice. The public pages do not list them;
// these are the names PayCloud uses on the terminal call and its gateway API.
export function readPaycloudNotice(params = {}) {
  let inner = params;
  for (const key of ["data", "biz_content", "bizContent", "transData"]) {
    const value = params?.[key];
    if (value && typeof value === "object") inner = { ...params, ...value };
    else if (typeof value === "string" && value.trim().startsWith("{")) {
      try {
        inner = { ...params, ...JSON.parse(value) };
      } catch (_err) {
        // leave as is
      }
    }
  }
  const businessOrderNo = firstText(inner, ["businessOrderNo", "business_order_no", "merchant_order_no", "out_trade_no", "outTradeNo"]);
  const transactionId = firstText(inner, ["transactionID", "transactionId", "transaction_id", "trans_no", "trade_no"]);
  const merchantNo = firstText(inner, ["merchant_no", "merchantNo"]);
  const statusRaw = firstText(inner, ["trans_status", "transStatus", "order_status", "status", "result", "resultCode", "result_code"]).toUpperCase();
  let amountRand = null;
  const amt = firstText(inner, ["amt"]);
  if (amt) amountRand = fromPaycloudAmt(amt);
  if (amountRand === null) {
    const decimal = firstText(inner, ["order_amount", "trans_amount", "total_amount", "amount"]);
    if (decimal && /^\d+(\.\d{1,2})?$/.test(decimal)) amountRand = Number(decimal);
  }
  // PayCloud TransType: 1 purchase, 2 purchase cancellation, 3 refund, 4-7 pre-auth, 11 cash back. Refunds and
  // cancellations are notified too, with trans_status 2 when they succeed, so they must never be read as a payment.
  const transType = firstText(inner, ["trans_type", "transType"]);
  let status = "UNKNOWN";
  if (transType && transType !== "1") status = "NOT_A_PAYMENT";
  else if (SUCCESS_STATUSES.has(statusRaw)) status = "PAID";
  else if (FAILED_STATUSES.has(statusRaw)) status = "FAILED";
  return {
    businessOrderNo,
    transactionId,
    status,
    statusRaw,
    transType: transType || null,
    merchantNo: merchantNo || null,
    amountRand,
    cardLast4: firstText(inner, ["cardNo", "card_no"]).replace(/\D+/g, "").slice(-4) || null,
  };
}
