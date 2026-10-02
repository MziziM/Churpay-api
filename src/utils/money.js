// Money as South Africans type it (founder 2026-10-02 "yes fix the comma"): the number pad's comma is cents, so
// "1500,50" is R1 500,50. A comma or point followed by exactly three digits groups thousands ("50,000"); when both
// appear, the last one is the decimal ("1,500.50", "1.500,50"). Same rule as the portal's readMoney.
export function readMoney(value) {
  let raw = String(value == null ? "" : value).replace(/[R\s ']/gi, "");
  if (!raw) return NaN;
  const negative = /^-/.test(raw);
  raw = raw.replace(/[()-]/g, "");
  if (!/^[\d.,]+$/.test(raw)) return NaN;
  const lastComma = raw.lastIndexOf(","), lastDot = raw.lastIndexOf(".");
  let dec = -1;
  if (lastComma >= 0 && lastDot >= 0) dec = Math.max(lastComma, lastDot);
  else if (lastComma >= 0 || lastDot >= 0) {
    const at = Math.max(lastComma, lastDot), sep = raw.charAt(at);
    dec = raw.split(sep).length - 1 === 1 && raw.length - at - 1 !== 3 ? at : -1;
  }
  const whole = dec >= 0 ? raw.slice(0, dec) : raw, cents = dec >= 0 ? raw.slice(dec + 1) : "";
  const n = Number(whole.replace(/[.,]/g, "") + (cents ? "." + cents.replace(/[.,]/g, "") : ""));
  if (!Number.isFinite(n)) return NaN;
  return negative ? -n : n;
}
