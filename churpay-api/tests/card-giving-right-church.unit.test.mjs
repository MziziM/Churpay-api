// 2026-11-20: card giving was switched on for a paused duplicate of "The Great Commission Church of Christ" because
// two church records share that name and the picker showed only the name. The real church's machine was then refused.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("the church pickers show the join code and whether the church is paused", () => {
  const api = read("src/routes.super-card-giving.js");
  assert.match(api, /select id, name, join_code as "joinCode", coalesce\(active, true\) as active from churches order by name, coalesce\(active, true\) desc/);
  assert.match(read("src/routes.super-kid-bands.js"), /join_code as "joinCode", coalesce\(active, true\) as active from churches/);
  const js = read("public/super/card-giving.js");
  assert.match(js, /function churchLabel\(c\)\{ return c\.name\+\(c\.joinCode\?' · '\+c\.joinCode:''\)\+\(c\.active===false\?' · paused':''\); \}/);
  assert.match(js, /label:churchLabel\(c\)/);
  assert.match(js, /return churchLabel\(ch\)\+\(ch\.isDemo/, "the table too");
  assert.match(read("public/super/kid-bands.js"), /c\.joinCode\?' · '\+c\.joinCode/);
});

test("a merchant number moves only off a church that is switched off", () => {
  const api = read("src/routes.super-card-giving.js");
  assert.match(api, /if \(other && \(other\.enabled \|\| !enabled\)\) throw fail\(409/, "refused while the other church is on");
  assert.match(api, /set merchant_no = null, updated_by = \$2, updated_at = now\(\) where church_id = \$1 and enabled = false/);
});
