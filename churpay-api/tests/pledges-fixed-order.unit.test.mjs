// 2026-12-01: pledges made in one go share a created time, so the list's first twenty changed from one ask to the next
// (the working lock saw two different pages). The order now ends on the pledge's id.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("the pledges list ends its order on the id, with the limit still a separate word", async () => {
  const api = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(api, /p\.target_date asc nulls last,\n\s+p\.created_at desc,\n\s+p\.id\n\s+limit \$\$\{paramIndex\} offset \$\$\{paramIndex \+ 1\}/);
});
