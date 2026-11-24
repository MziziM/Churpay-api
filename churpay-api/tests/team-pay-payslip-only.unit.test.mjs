// Founder 2026-11-24: "as much as taking payslips as ceo i am not earning anything in finance it shouldnt appear as
// i got paid". A payslip-only team member still gets a payslip; Finance and the bank file leave their pay out.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("a team member can be payslip only, and it is saved", () => {
  assert.match(read("migrations/20261124_0900__team_pay_payslip_only.sql"), /alter table team_pay_employees add column if not exists payslip_only boolean not null default false;/);
  const api = read("src/routes.super-sales.js");
  assert.match(api, /payslip_only as "payslipOnly"`;/);
  assert.match(api, /address=\$21, payslip_only=\$22, updated_at=now\(\) where id=\$23/);
  const ui = read("public/super/team-pay.js");
  assert.match(ui, /\{key:'payslipOnly',label:'Money paid to them',type:'select'/);
  assert.match(ui, /b\.payslipOnly=v\.payslipOnly==='YES'/);
});

test("Finance does not count a payslip-only person's pay as a cost: month costs, sales team pay and office costs", () => {
  const fin = read("src/routes.super-finance.js");
  assert.equal((fin.match(/and not exists \(select 1 from team_pay_employees pe where pe\.id = i\.employee_id and pe\.payslip_only\) group by 1/g) || []).length, 2);
  assert.match(fin, /and coalesce\(e\.payslip_only, false\) = false group by 1/);
  // no sum of team pay is left without the rule
  assert.equal((fin.match(/sum\(i\.gross_cents \+ i\.uif_employer_cents \+ i\.sdl_cents\)/g) || []).length, 3);
});

test("the bank upload file leaves a payslip-only person out", () => {
  const ui = read("public/super/team-pay.js");
  assert.match(ui, /var paid=function\(i\)\{ return Number\(i\.netCents\)>0&&!\(byId\[i\.employeeId\]\|\|\{\}\)\.payslipOnly; \};/);
  assert.match(ui, /run\.items\.filter\(paid\)\.forEach\(/);
});
