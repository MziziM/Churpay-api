// Tap on Phone through Halo Dot (WAPPoint's SoftPOS partner; founder 2026-11-06 "Build it now").
// Docs read 2026-11-06 at docs.halodot.io:
//   • Intents › Transaction App to App: our server POSTs /consumer/intentTransaction (x-api-key; merchantId,
//     paymentReference, amount "100.01", timestamp, currencyCode) → { id, token }. The app then opens Halo.Go/Halo.Link
//     with action "za.co.synthesis.halo.transaction" and extras is_tap=true, transaction_id, jwt, and gets back
//     result_transaction_id, result_transaction_type and result_transaction_error_code.
//   • API › Get Transaction Status: GET /consumer/QRCode/:id (x-api-key) → disposition Approved | Declined |
//     UnableToGoOnline | Indeterminate | Voided, amount ("100.01"), currency, paymentReference.
// As with WiseCashier, the phone's answer never records a gift: only Halo's own status, asked by our server, does.
// To confirm on the first test-account call: the amount format (the newer App-to-App page says "Integer") and whether
// packageName is required; both are sent below.

export const HALO_INTENT_ACTION = "za.co.synthesis.halo.transaction";
export const HALO_ROUTE = "halo";
const HALO_ENVS = new Set(["dev", "qa", "prod"]);
const HALO_TIMEOUT_MS = 12000;

export function haloConfig(env = process.env) {
  const haloEnv = String(env.HALO_ENV || "").trim().toLowerCase();
  const apiKey = String(env.HALO_API_KEY || "").trim();
  const ok = HALO_ENVS.has(haloEnv) && apiKey.length >= 8;
  return {
    ready: ok,
    env: ok ? haloEnv : null,
    apiKey: ok ? apiKey : "",
    // HALO_BASE_URL is for local tests only (a fake Halo on this machine); never set on the servers.
    // Live: Halo told WAPPoint to use kernelserver.go.prod (2026-11-10); qa/dev keep the documented addresses.
    base: ok ? String(env.HALO_BASE_URL || (haloEnv === "prod" ? "https://kernelserver.go.prod.haloplus.io" : `https://kernelserver.${haloEnv}.haloplus.io`)).replace(/\/+$/, "") : "",
    packageName: String(env.CARD_MACHINE_APP_PACKAGE || "com.churgroup.cardmachine").trim(),
  };
}

const randText = (value) => (Math.round(Number(value) * 100) / 100).toFixed(2);

async function haloFetch(fetchImpl, url, init) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), HALO_TIMEOUT_MS);
  try {
    const res = await fetchImpl(url, { ...init, signal: ctrl.signal });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch (_err) {
      json = null;
    }
    if (!res.ok) {
      const err = new Error(`Halo ${res.status}: ${String(json?.message || json?.error || text || "").slice(0, 200)}`);
      err.status = res.status;
      throw err;
    }
    return json || {};
  } finally {
    clearTimeout(timer);
  }
}

// Ask Halo for a transaction the phone will then take: returns { id, token } for the intent.
export async function createHaloTransaction({ config, merchantId, reference, amountRand, now = new Date(), fetchImpl = fetch }) {
  if (!config?.ready) throw new Error("Halo is not set up on this server.");
  const body = {
    merchantId: /^\d+$/.test(String(merchantId)) ? Number(merchantId) : String(merchantId),
    paymentReference: String(reference),
    // Halo: ".amount should be number" (live test 2026-11-10), in rand: R5,00 → 5, R100,01 → 100.01
    amount: Number(randText(amountRand)),
    timestamp: now.toISOString(),
    currencyCode: "ZAR",
    packageName: config.packageName,
  };
  const json = await haloFetch(fetchImpl, `${config.base}/consumer/intentTransaction`, {
    method: "POST",
    headers: { "Content-Type": "application/json", "x-api-key": config.apiKey },
    body: JSON.stringify(body),
  });
  const id = String(json.id || "").trim();
  const token = String(json.token || "").trim();
  if (!id || !token) throw new Error("Halo did not return a transaction.");
  return { id, token };
}

// Halo writes our reference back with a try number on the end ("CPMM…7152-1", live Tap on Phone test 2026-11-10).
export function haloRefMatches(ours, theirs) {
  const o = String(ours || "").trim();
  const t = String(theirs || "").trim();
  if (!t) return true; // no reference in the answer: the amount and Halo's own id still have to agree
  return t === o || (t.startsWith(`${o}-`) && /^\d{1,3}$/.test(t.slice(o.length + 1)));
}

// Halo's own word on a transaction, asked by our server.
export async function getHaloStatus({ config, id, fetchImpl = fetch }) {
  if (!config?.ready) throw new Error("Halo is not set up on this server.");
  const json = await haloFetch(fetchImpl, `${config.base}/consumer/QRCode/${encodeURIComponent(String(id))}`, {
    method: "GET",
    headers: { "x-api-key": config.apiKey },
  });
  return readHaloStatus(json);
}

// PAID only on Approved; Declined, UnableToGoOnline (a network decline) and Voided close the gift; Indeterminate and
// anything still in progress keep it waiting (Halo tries to void Indeterminate ones itself).
export function readHaloStatus(json = {}) {
  const disposition = String(json.disposition || "").trim();
  const amount = json.amount === undefined || json.amount === null || json.amount === "" ? null : Number(json.amount);
  let status = "WAITING";
  if (disposition === "Approved") status = "PAID";
  else if (["Declined", "UnableToGoOnline", "Voided"].includes(disposition)) status = "FAILED";
  return {
    status,
    disposition: disposition || null,
    amountRand: Number.isFinite(amount) ? amount : null,
    currency: String(json.currency || "").trim() || null,
    paymentReference: String(json.paymentReference || json.merchantTransactionReference || "").trim() || null,
    transactionId: String(json.transactionId || "").trim() || null,
    responseCode: json.responseCode === undefined ? null : String(json.responseCode),
  };
}

// The phone's answer from Halo.Go/Halo.Link (result_transaction_type). Only for what the usher sees; never records.
const HALO_CANCEL = new Set(["Cancelled", "CardTapTimeOutExpired", "NFCDisabledError"]);
const HALO_UNCLEAR = new Set(["NetworkError", "ProcessingError", "Indeterminate", ""]);
export function readHaloAnswer({ resultCode, type, errorCode, transactionId } = {}) {
  const t = String(type || "").trim();
  const approved = t === "Approved" || (Number(resultCode) === -1 && (!t || t === "Approved"));
  return {
    approved,
    cancelled: !approved && HALO_CANCEL.has(t),
    unclear: !approved && HALO_UNCLEAR.has(t),
    type: t || null,
    errorCode: errorCode === undefined || errorCode === null || errorCode === "" ? null : String(errorCode),
    transactionId: String(transactionId || "").trim() || null,
  };
}
