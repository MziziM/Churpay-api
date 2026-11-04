// Broken JSON bodies get a 400 and no error log (2026-11-04: a scanner's junk POST raised an owner alert).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

test("bad JSON answers 400 before the middleware error log", () => {
  const src = fs.readFileSync(new URL("../src/index.js", import.meta.url), "utf8");
  const parse = src.indexOf('if (type === "entity.parse.failed") return res.status(400)');
  const quiet4xx = src.indexOf("if (status >= 400 && status < 500) return res.status(status)");
  const log = src.indexOf('console.error("[api] middleware error:"');
  assert.ok(parse > 0 && quiet4xx > parse && log > quiet4xx, "4xx body errors return before the error log");
});
