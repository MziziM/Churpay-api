// Straight-line depreciation for the church asset register.
// The cost falls evenly, month by month, from the purchase date to the end of the useful life, and never below
// the value the church expects the item to keep (salvage). An asset with no useful life, no purchase date, or the
// method NONE does not depreciate: its value today is its cost.

function money(value) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.round(n * 100) / 100 : 0;
}

function parseDay(value) {
  if (!value) return null;
  const text = value instanceof Date ? value.toISOString().slice(0, 10) : String(value).slice(0, 10);
  const match = text.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!match) return null;
  return { y: Number(match[1]), m: Number(match[2]) - 1, d: Number(match[3]) };
}

/** Whole months from `start` to `asOf` (a month counts once its day of the month has been reached). */
export function wholeMonthsBetween(start, asOf) {
  const a = parseDay(start);
  const b = parseDay(asOf);
  if (!a || !b) return 0;
  const months = (b.y - a.y) * 12 + (b.m - a.m) - (b.d < a.d ? 1 : 0);
  return Math.max(0, months);
}

export function assetDepreciation(row = {}, asOf = new Date()) {
  const quantity = Number(row.quantity ?? 0) || 0;
  const unitCost = Number(row.unitCost ?? row.unit_cost ?? 0) || 0;
  const cost = money(quantity * unitCost);
  const salvage = Math.min(cost, Math.max(0, money(row.salvageValue ?? row.salvage_value ?? 0)));
  const life = Math.floor(Number(row.usefulLifeMonths ?? row.useful_life_months ?? 0) || 0);
  const method = String(row.depreciationMethod ?? row.depreciation_method ?? "STRAIGHT_LINE").trim().toUpperCase();
  const start = parseDay(row.purchaseDate ?? row.purchase_date);

  if (method === "NONE" || life <= 0 || !start || cost <= 0) {
    return { cost, currentValue: cost, accumulatedDepreciation: 0, monthlyDepreciation: 0, monthsElapsed: 0, fullyDepreciatedOn: null, depreciates: false };
  }

  const monthsElapsed = Math.min(life, wholeMonthsBetween(row.purchaseDate ?? row.purchase_date, asOf));
  const monthly = (cost - salvage) / life;
  const accumulated = money(monthly * monthsElapsed);
  const end = new Date(Date.UTC(start.y, start.m + life, start.d));
  return {
    cost,
    currentValue: money(cost - accumulated),
    accumulatedDepreciation: accumulated,
    monthlyDepreciation: monthsElapsed >= life ? 0 : money(monthly),
    monthsElapsed,
    fullyDepreciatedOn: end.toISOString().slice(0, 10),
    depreciates: true,
  };
}

/** Totals for a list of asset rows (only the rows passed in, so filter to active ones first). */
export function summariseDepreciation(rows = [], asOf = new Date()) {
  return rows.reduce(
    (total, row) => {
      const d = assetDepreciation(row, asOf);
      total.cost = money(total.cost + d.cost);
      total.currentValue = money(total.currentValue + d.currentValue);
      total.accumulatedDepreciation = money(total.accumulatedDepreciation + d.accumulatedDepreciation);
      total.monthlyDepreciation = money(total.monthlyDepreciation + d.monthlyDepreciation);
      return total;
    },
    { cost: 0, currentValue: 0, accumulatedDepreciation: 0, monthlyDepreciation: 0 }
  );
}
