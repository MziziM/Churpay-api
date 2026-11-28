// Money as South Africans type it, read the same way in every box (founder 2026-10-02 "yes fix the comma";
// 2026-11-28 test round: "1.500,50" was R1 500,50 in Record expense and R1,50 in Recurring expenses, Purchase, Invoices,
// Fund transfers, Ledger journals and Pass it on, because three files each kept an older copy of the reader).
// The same rules as readMoney in public/admin/beta-app.js:
//   - the number pad's comma is cents: "1 500,50" is 1500.50
//   - a comma or point followed by exactly three digits groups thousands: "50,000", "1.500", "1.500.000"
//   - when both appear, the last one is the decimal: "1,500.50" and "1.500,50" are both 1500.50
// Returns the amount rounded to cents, or NaN when it is not an amount. A real number is passed through as it is.
export function readTypedMoney(value) {
  if (typeof value === "number") return Number.isFinite(value) ? Math.round(value * 100) / 100 : NaN;
  let raw = String(value ?? "").replace(/[R\s  ']/gi, "");
  if (!raw) return NaN;
  const negative = /^-/.test(raw) || /^\(.*\)$/.test(raw);
  raw = raw.replace(/[()\-]/g, "");
  if (!/^[\d.,]+$/.test(raw)) return NaN;
  const lastComma = raw.lastIndexOf(",");
  const lastDot = raw.lastIndexOf(".");
  let dec = -1;
  if (lastComma >= 0 && lastDot >= 0) dec = Math.max(lastComma, lastDot);
  else if (lastComma >= 0 || lastDot >= 0) {
    const at = Math.max(lastComma, lastDot);
    const count = raw.split(raw.charAt(at)).length - 1;
    const after = raw.length - at - 1;
    dec = count === 1 && after !== 3 ? at : -1;
  }
  const whole = dec >= 0 ? raw.slice(0, dec) : raw;
  const cents = dec >= 0 ? raw.slice(dec + 1) : "";
  const n = Number(whole.replace(/[.,]/g, "") + (cents ? "." + cents.replace(/[.,]/g, "") : ""));
  if (!Number.isFinite(n)) return NaN;
  return (negative ? -1 : 1) * (Math.round(n * 100) / 100);
}
