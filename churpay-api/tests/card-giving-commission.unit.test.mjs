// founder 2026-11-20: "the machine sold by sales rep will they get a commission" → R200 a machine, R100 a Tap on
// Phone, earned after the church's first R1 000 of card giving (when WAPPoint pays Churpay its R500 / R200).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const src = fs.readFileSync(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
const body = src.slice(src.indexOf("async function accrueCardCommissions()"), src.indexOf("async function accrueCardCommissions()") + 4200);

test("the amounts the founder chose", () => {
  // read from the file: loading the routes needs a database
  assert.match(src, /CARD_MACHINE: \{ cents: 20000,/);
  assert.match(src, /TAP_ON_PHONE: \{ cents: 10000,/);
  assert.match(src, /export const CARD_COMMISSION_AFTER_RAND = 1000;/);
});

test("earned when that way of taking cards first reaches the mark, from paid card gifts only", () => {
  assert.match(body, /where p\.channel = 'card_machine' and p\.status = 'PAID'/);
  assert.match(body, /sum\(p\.amount\) over \(partition by p\.church_id, \(p\.metadata->>'route' = 'halo'\) order by p\.created_at, p\.id\) as running/);
  assert.match(body, /min\(at\) as at from gifts where running >= \$1/);
});

test("to the lead's owner at that moment, never for a demo church or a church that got there before the lead", () => {
  assert.match(body, /where h\.lead_id = l\.id and h\.from_at <= r\.at order by h\.from_at desc limit 1/);
  assert.match(body, /not coalesce\(ch\.is_demo, false\)/);
  assert.match(body, /r\.at >= l\.created_at/);
  assert.match(body, /const earns = Boolean\(row\.repEmail && row\.earns\);/);
});

test("once per church and per way, kept as a paid line beside church kit so statements and pay runs include it", () => {
  assert.match(body, /where lx\.church_id = \$8 and x\.item_code = \$3/);
  assert.match(body, /insert into sales_hardware_sales/);
  assert.match(body, /1, 0, 0, 0, 'PAID'/, "no price and no cost: it is not kit income");
  assert.match(body, /'EARNED', \$7, 'system', 'DELIVERED'/, "nothing to deliver from stock");
  assert.match(body, /sales_commission_statements st[\s\S]{0,220}then now\(\) else \$5::timestamptz end/, "a paid month is closed");
});

test("it runs with the plan commissions, and a failure never stops them", () => {
  assert.match(src, /await accrueCommissions\(\);\s+await accrueCardCommissions\(\)\.catch\(/);
});
