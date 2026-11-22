// The list of banks hardly ever changes, but it was asked of Paystack on every load of the sign-up form. On 22 Nov
// 2026 Paystack answered "504 Gateway time-out" for a minute and the form had no banks to choose from (founder: "we
// have three errors today"). The list is now kept for 12 hours, and if Paystack does not answer, the last good list
// is used for as long as there is one. Only a server that has never had the list can still fail, and then with a
// short message instead of Paystack's whole error page. No database here, so it can be tested on its own.
const FRESH_MS = 12 * 3600 * 1000;
const cache = new Map(); // key -> { at, banks }

/** Paystack's error pages arrive as HTML: keep the title, drop the page. Any other error is returned as it is. */
export function tidyPaystackError(err) {
  const text = String(err?.message || err || "");
  if (!/<!doctype|<html/i.test(text)) return err;
  const title = /<title>([^<]*)<\/title>/i.exec(text);
  const tidy = new Error(`Paystack did not answer${title ? ` (${title[1].replace(/\s+/g, " ").trim().slice(0, 80)})` : ""}.`);
  tidy.statusCode = Number(err?.statusCode) || 503;
  return tidy;
}

/** `fetchBanks()` asks Paystack and returns the list. Returns the kept list while it is fresh or Paystack is down. */
export async function keptBanks({ key, fetchBanks, now = Date.now() }) {
  const kept = cache.get(key);
  if (kept && kept.banks.length && now - kept.at < FRESH_MS) return kept.banks;
  let banks;
  try {
    banks = await fetchBanks();
  } catch (err) {
    if (kept && kept.banks.length) {
      console.warn("[paystack/banks] Paystack did not answer; using the list kept from", new Date(kept.at).toISOString());
      return kept.banks;
    }
    throw tidyPaystackError(err);
  }
  if (Array.isArray(banks) && banks.length) { cache.set(key, { at: now, banks }); return banks; }
  return kept?.banks || banks || [];
}
