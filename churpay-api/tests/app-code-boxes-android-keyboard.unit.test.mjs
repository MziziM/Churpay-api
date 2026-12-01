// A member, 2026-12-01 (Android): "when i click on the blocks to enter the password it doesn't respond ... I haven't
// been able to log in with my phone". In the sign-in code pop-up the six boxes asked for the keyboard before the
// pop-up was on screen; the phone counted the hidden box as in use, showed no keyboard, and a tap did nothing.
// Reproduced and fixed on an Android emulator: keyboard hidden through three taps before, shown after.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const app = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
const boxes = app.slice(app.indexOf("const CodeBoxes = ("), app.indexOf("function VerifyEmailScreen("));

test("on Android the code boxes ask for the keyboard after the pop-up has settled, not while it opens", () => {
  assert.match(boxes, /autoFocus=\{autoFocus && Platform\.OS !== "android"\}/);
  assert.match(boxes, /if \(!autoFocus \|\| Platform\.OS !== "android"\) return undefined;\s+const timer = setTimeout\(openKeyboard, 450\);\s+return \(\) => clearTimeout\(timer\);/);
});

test("a tap on the boxes lets go of the hidden box first on Android, so the keyboard always opens", () => {
  assert.match(boxes, /if \(Platform\.OS === "android" && input\.isFocused\?\.\(\)\) \{\s+input\.blur\?\.\(\);\s+setTimeout\(\(\) => ref\.current\?\.focus\?\.\(\), 60\);\s+return;\s+\}\s+input\.focus\?\.\(\);/);
  assert.match(boxes, /onPress=\{openKeyboard\}/);
  assert.doesNotMatch(boxes, /onPress=\{\(\) => ref\.current\?\.focus\?\.\(\)\}/);
});

test("all three places that ask for a code use the same boxes", () => {
  assert.equal((app.match(/<CodeBoxes /g) || []).length, 3);
});
