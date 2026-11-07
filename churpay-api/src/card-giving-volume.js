// Card giving volume per church (founder 2026-11-07: "build it in growth"). Card gifts are the churches' money (WAPPoint
// pays each church directly), so this is a growth measure, never Churpay income.
// WAPPoint's rates and free-rental levels are from its price sheet and Halo offering (received 2026-11-06, ex VAT);
// "turnover" is the church's card giving in a month.

export const WAPPOINT_RATE_BANDS = Object.freeze([
  { upTo: 25000, credit: 2.75, debit: 2.75 },
  { upTo: 50000, credit: 2.65, debit: 2.65 },
  { upTo: 100000, credit: 2.55, debit: 2.55 },
  { upTo: 250000, credit: 2.45, debit: 1.95 },
  { upTo: 500000, credit: 2.4, debit: 1.85 },
  { upTo: 750000, credit: 2.35, debit: 1.75 },
  { upTo: 1000000, credit: 2.3, debit: 1.65 },
  { upTo: Infinity, credit: 2.25, debit: 1.55 },
]);

// the monthly fee (rental, or Halo's R50) falls away above these card-giving levels
export const FREE_ABOVE = Object.freeze([
  { key: "TAP_ON_PHONE", label: "Tap on Phone", above: 5000 },
  { key: "SQUAREPOS", label: "SquarePOS", above: 15000 },
  { key: "MINIPOS", label: "MiniPOS", above: 25000 },
  { key: "PRINTPOS", label: "PrintPOS", above: 45000 },
  { key: "TABLETPOS", label: "TabletPOS", above: 100000 },
]);

export function rateBand(monthRand) {
  const v = Math.max(0, Number(monthRand) || 0);
  const band = WAPPOINT_RATE_BANDS.find((b) => v <= b.upTo);
  return { credit: band.credit, debit: band.debit, upTo: Number.isFinite(band.upTo) ? band.upTo : null };
}

export function freeLevels(monthRand) {
  const v = Math.max(0, Number(monthRand) || 0);
  return FREE_ABOVE.map((f) => ({ ...f, free: v > f.above }));
}

// "YYYY-MM" for this month and the previous `count - 1` months, newest first, in South African time
export function recentMonths(now = new Date(), count = 6) {
  const sast = new Date(now.getTime() + 2 * 60 * 60 * 1000);
  let y = sast.getUTCFullYear();
  let m = sast.getUTCMonth();
  const out = [];
  for (let i = 0; i < count; i += 1) {
    out.push(`${y}-${String(m + 1).padStart(2, "0")}`);
    m -= 1;
    if (m < 0) {
      m = 11;
      y -= 1;
    }
  }
  return out;
}

// rows: { churchId, month: "YYYY-MM", gifts, total } → per church this month / last month + rate band and free levels
// (judged on last month, the latest full month; on this month so far until a church has a full month)
export function churchVolumes(rows, months) {
  const [thisMonth, lastMonth] = months;
  const by = new Map();
  for (const r of rows || []) {
    const id = String(r.churchId);
    if (!by.has(id)) by.set(id, {});
    by.get(id)[r.month] = { gifts: Number(r.gifts) || 0, total: Math.round((Number(r.total) || 0) * 100) / 100 };
  }
  const out = {};
  for (const [id, m] of by) {
    const cur = m[thisMonth] || { gifts: 0, total: 0 };
    const last = m[lastMonth] || { gifts: 0, total: 0 };
    const judged = m[lastMonth] ? last.total : cur.total;
    out[id] = { thisMonth: cur, lastMonth: last, judgedOn: m[lastMonth] ? "lastMonth" : "thisMonth", band: rateBand(judged), free: freeLevels(judged) };
  }
  return out;
}
