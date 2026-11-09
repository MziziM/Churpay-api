import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// 2026-11-09: '/super/sales/' (a trailing slash) matched the clean-address route but looked the page up with the slash,
// so every portal address ending in '/' was a 500. The lookup now drops the slash.
test("portal addresses with a trailing slash find their page", async () => {
  const src = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(src, /PORTAL_PAGES\[req\.path\] \|\| PORTAL_PAGES\[req\.path\.replace\(\/\\\/\+\$\/, ""\)\]/);
  assert.match(src, /OLD_PORTAL_ADDRESSES\[req\.path\] \|\| OLD_PORTAL_ADDRESSES\[req\.path\.replace\(\/\\\/\+\$\/, ""\)\]/);
  assert.doesNotMatch(src, /path\.join\(PUBLIC_DIR, PORTAL_PAGES\[req\.path\]\)/);
});
