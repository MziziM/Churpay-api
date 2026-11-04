// Pastors' ideas for Churpay in the CRM (founder 2026-11-04): where in Churpay is chosen on the form, the server and the
// screen offer the same places, and only the owner changes or removes an idea.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { IDEA_AREAS, ideaInput } from "../src/sales-ideas.js";

const read = (rel) => fs.readFileSync(new URL(rel, import.meta.url), "utf8");

test("an idea needs where in Churpay and what they said", () => {
  assert.equal(ideaInput(null), null);
  assert.equal(ideaInput({ area: "", idea: "  " }), null, "an empty demo section is no idea");
  assert.throws(() => ideaInput({ idea: "Dark mode" }), /where in Churpay/);
  assert.throws(() => ideaInput({ area: "APP" }), /what they suggested/);
  assert.throws(() => ideaInput({ area: "NOWHERE", idea: "x" }), /where in Churpay/);
  assert.deepEqual(ideaInput({ area: "kids", idea: " Print a sticker\n for the parent ", saidBy: "Pastor N.", weight: "must" }),
    { area: "KIDS", idea: "Print a sticker for the parent", saidBy: "Pastor N.", weight: "MUST" });
  assert.equal(ideaInput({ area: "GIVING", idea: "x", weight: "huge" }).weight, "NICE");
});

test("the CRM screen offers the same places as the server", () => {
  const client = read("../public/super/sales-crm.js");
  const list = /var IDEA_AREAS=(\[.*?\]\]);/.exec(client);
  assert.ok(list, "IDEA_AREAS in sales-crm.js");
  const keys = [...list[1].matchAll(/\['([A-Z_]+)',/g)].map((m) => m[1]);
  assert.deepEqual(keys, IDEA_AREAS.map(([k]) => k));
  assert.match(client, /\['ideas','Ideas'\]/, "Ideas sits with the CRM's pills");
  assert.match(client, /Their ideas for Churpay/, "on the church and in the demo form");
});

test("reps log and read ideas; only the owner changes or removes them", () => {
  const routes = read("../src/routes.super-sales.js");
  assert.match(routes, /"\/sales\/ideas",\s*requireSales,/);
  assert.match(routes, /"\/sales\/ideas\/:ideaId",\s*requireOwner,/);
  assert.match(routes, /"\/sales\/ideas\/:ideaId",\s*requireOwner, \/\/ a rep logs; only the owner removes/);
  assert.match(routes, /if \(idea\) await insertIdea\(t, \{ lead, activityId: activity\.id/, "the demo form's idea is saved with the demo");
});
