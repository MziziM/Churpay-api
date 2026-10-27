// HR's 'Your team' card counts the sales reps on the payroll, not the owner, who sells under their own login
// (founder 2026-10-27: 'sine is the only sales rep').
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("the owner is not counted as a sales rep on the team card", async () => {
  const ui = await readFile(new URL("../public/super/team-pay.js", import.meta.url), "utf8");
  assert.match(ui, /var owners=state\.data\.owners\|\|\[\]; var reps=active\.filter\(function\(e\)\{ return e\.repEmail&&owners\.indexOf\(String\(e\.repEmail\)\.toLowerCase\(\)\)<0; \}\)\.length;/);
  const api = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(api, /res\.json\(\{ settings, employees, runs, reps, offices, owners \}\);/);
});
