// Invoices the church sends, and its VAT (remaining gaps batches C and D, founder 2026-11-10 "build them").
// Pure where it can be, so the tests read the same rules as the routes.

export const SA_VAT_RATE = 15;
const cents = (n) => Math.round((Number(n) || 0) * 100);
const rand = (c) => c / 100;

/**
 * Invoice lines → totals. Prices are typed as the church charges them; when the church is VAT-registered a line at 15%
 * has VAT added on top (line total excludes VAT). Returns { ok, error, lines, subtotal, vat, total }.
 */
export function invoiceTotals(lines = [], { vatRegistered = false } = {}) {
  if (!Array.isArray(lines) || !lines.length) return { ok: false, error: "Add at least one line." };
  if (lines.length > 40) return { ok: false, error: "An invoice can have up to 40 lines." };
  let sub = 0, vat = 0;
  const out = [];
  for (const [i, l] of lines.entries()) {
    const description = String(l?.description || "").trim().slice(0, 300);
    const qty = Number(String(l?.quantity ?? 1).replace(",", "."));
    const price = Number(String(l?.unitPrice ?? "").replace(/\s+/g, "").replace(/^R/i, "").replace(/,(\d{1,2})$/, ".$1").replace(/,/g, ""));
    const rate = vatRegistered && Number(l?.vatRate) === SA_VAT_RATE ? SA_VAT_RATE : 0;
    if (!description) return { ok: false, error: `Line ${i + 1}: say what it is for.` };
    if (!(qty > 0) || qty > 100000) return { ok: false, error: `Line ${i + 1}: the quantity must be more than 0.` };
    if (!(price >= 0) || !Number.isFinite(price)) return { ok: false, error: `Line ${i + 1}: give the price in rand.` };
    const lineC = Math.round(qty * price * 100);
    const vatC = Math.round((lineC * rate) / 100);
    sub += lineC; vat += vatC;
    out.push({ description, quantity: Math.round(qty * 100) / 100, unitPrice: Math.round(price * 100) / 100, vatRate: rate, lineTotal: rand(lineC), lineVat: rand(vatC) });
  }
  if (sub + vat <= 0) return { ok: false, error: "The invoice total must be more than R0." };
  return { ok: true, lines: out, subtotal: rand(sub), vat: rand(vat), total: rand(sub + vat) };
}

/** What is still owed on an invoice. */
export function invoiceOutstanding(total, paid = 0) {
  return Math.max(0, rand(cents(total) - cents(paid)));
}

/** "INV-2026-0007" style numbers for the church's own invoices (the supplier's numbers are separate). */
export function salesInvoiceNumber(year, n) {
  return `INV-${year}-${String(n).padStart(4, "0")}`;
}

/** The VAT period a day falls in, for a church filing every `months` months starting from `firstMonth`. */
export function vatPeriodFor(dayIso, months = 2, firstMonth = 1) {
  const [y, m] = String(dayIso).slice(0, 10).split("-").map(Number);
  const offset = (((m - firstMonth) % months) + months) % months;
  const startTotal = y * 12 + (m - 1) - offset;
  const endTotal = startTotal + months - 1;
  const sy = Math.floor(startTotal / 12), sm = (startTotal % 12) + 1;
  const ey = Math.floor(endTotal / 12), em = (endTotal % 12) + 1;
  const lastDay = new Date(Date.UTC(ey, em, 0)).getUTCDate();
  return { from: `${sy}-${String(sm).padStart(2, "0")}-01`, to: `${ey}-${String(em).padStart(2, "0")}-${String(lastDay).padStart(2, "0")}` };
}

/** Output VAT less input VAT: positive is payable to SARS, negative is a refund due. */
export function vatSummary({ outputVat = 0, inputVat = 0, salesInclVat = 0, purchasesInclVat = 0 } = {}) {
  const out = cents(outputVat), inp = cents(inputVat);
  return {
    salesInclVat: rand(cents(salesInclVat)),
    outputVat: rand(out),
    purchasesInclVat: rand(cents(purchasesInclVat)),
    inputVat: rand(inp),
    net: rand(out - inp),
    payable: out - inp >= 0,
  };
}
