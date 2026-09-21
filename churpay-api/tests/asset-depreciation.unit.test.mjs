import assert from "node:assert/strict";
import test from "node:test";
import { assetDepreciation, summariseDepreciation, wholeMonthsBetween } from "../src/asset-depreciation.js";

const speakers = { quantity: 2, unitCost: 6000, purchaseDate: "2025-09-21", usefulLifeMonths: 60, salvageValue: 0, depreciationMethod: "STRAIGHT_LINE" };

test("a sound system loses a fifth of its cost in its first year of five", () => {
  const d = assetDepreciation(speakers, new Date("2026-09-21T10:00:00Z"));
  assert.equal(d.cost, 12000);
  assert.equal(d.monthsElapsed, 12);
  assert.equal(d.monthlyDepreciation, 200);
  assert.equal(d.accumulatedDepreciation, 2400);
  assert.equal(d.currentValue, 9600);
  assert.equal(d.fullyDepreciatedOn, "2030-09-21");
  assert.equal(d.depreciates, true);
});

test("a month only counts once its day of the month is reached", () => {
  assert.equal(wholeMonthsBetween("2026-01-31", "2026-02-28"), 0);
  assert.equal(wholeMonthsBetween("2026-01-15", "2026-02-15"), 1);
  assert.equal(wholeMonthsBetween("2026-09-21", "2026-09-20"), 0);
});

test("value never falls below what the church expects the item to keep", () => {
  const d = assetDepreciation({ ...speakers, salvageValue: 2000 }, new Date("2040-01-01T00:00:00Z"));
  assert.equal(d.monthsElapsed, 60);
  assert.equal(d.currentValue, 2000);
  assert.equal(d.accumulatedDepreciation, 10000);
  assert.equal(d.monthlyDepreciation, 0);
});

test("no useful life, no purchase date or method NONE means the value today is the cost", () => {
  for (const row of [{ ...speakers, usefulLifeMonths: null }, { ...speakers, purchaseDate: null }, { ...speakers, depreciationMethod: "NONE" }]) {
    const d = assetDepreciation(row, new Date("2030-01-01T00:00:00Z"));
    assert.equal(d.currentValue, 12000);
    assert.equal(d.accumulatedDepreciation, 0);
    assert.equal(d.depreciates, false);
  }
});

test("database column names work as well as API names", () => {
  const d = assetDepreciation({ quantity: 1, unit_cost: 1200, purchase_date: "2026-03-21", useful_life_months: 12, salvage_value: 0, depreciation_method: "STRAIGHT_LINE" }, new Date("2026-09-21T00:00:00Z"));
  assert.equal(d.currentValue, 600);
});

test("register totals add up the rows they are given", () => {
  const total = summariseDepreciation([speakers, { quantity: 100, unitCost: 205, purchaseDate: null }], new Date("2026-09-21T10:00:00Z"));
  assert.equal(total.cost, 32500);
  assert.equal(total.accumulatedDepreciation, 2400);
  assert.equal(total.currentValue, 30100);
  assert.equal(total.monthlyDepreciation, 200);
});
