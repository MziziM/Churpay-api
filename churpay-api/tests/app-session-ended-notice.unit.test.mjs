import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// "Signed out to keep you safe" is written to AsyncStorage when the idle timer logs someone out, and the
// login home reads it to explain what happened. It used to be removed ONLY when the person tapped one of
// the three buttons, so force-quitting from that screen left the flag behind and every relaunch told them
// again that they had been away for 15 minutes. On a phone that reads as an app stuck on a sign-out screen.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const screen = fs.readFileSync(path.join(root, "src", "screens", "LoginHomeScreen.js"), "utf8");
const app = fs.readFileSync(path.join(root, "App.js"), "utf8");

test("the signed-out notice is consumed when it is read, so relaunching does not show it again", () => {
  const from = screen.indexOf('AsyncStorage.getItem("churpay.session.ended")');
  assert.notEqual(from, -1, "the login home no longer reads the session-ended notice");
  const to = screen.indexOf("setEnded(notice);", from);
  assert.notEqual(to, -1, "the read no longer ends by showing the notice");
  const block = screen.slice(from, to);
  assert.match(block, /AsyncStorage\.removeItem\("churpay\.session\.ended"\)/, "the notice is not cleared on read");
  // it must be cleared BEFORE the expiry check returns, or an expired notice stays on disk for ever
  const clearAt = block.indexOf('removeItem("churpay.session.ended")');
  const expiryAt = block.indexOf("SESSION_ENDED_NOTICE_MS");
  assert.ok(expiryAt !== -1, "the expiry check is gone");
  assert.ok(clearAt < expiryAt, "an expired notice is left on disk because it returns before clearing");
});

test("a notice from hours ago is dropped rather than shown", () => {
  assert.match(screen, /const SESSION_ENDED_NOTICE_MS = \d+ \* \d+ \* \d+;/);
  assert.match(screen, /if \(notice\?\.at && Date\.now\(\) - notice\.at > SESSION_ENDED_NOTICE_MS\) return;/);
});

test("the buttons still clear the notice, so tapping through cannot leave it behind either", () => {
  assert.match(screen, /const clearEnded = useCallback\(\(\) => \{[\s\S]{0,200}removeItem\("churpay\.session\.ended"\)/);
  for (const action of ["Use another way", "Give without signing in"]) {
    assert.ok(screen.includes(action), `${action} is gone from the signed-out screen`);
  }
});

test("only the idle logout writes the notice, and only while someone is actually signed in", () => {
  // if this were written without a token, a cold start could re-arm the screen it just cleared
  const write = app.match(/const handleAutoLogout = useCallback\(async \(\) => \{[\s\S]{0,900}?\}, \[/);
  assert.ok(write, "handleAutoLogout is gone");
  assert.match(write[0], /if \(!token \|\| autoLogoutInProgressRef\.current\) return;/);
  assert.match(write[0], /setItem\("churpay\.session\.ended"/);
  const writers = app.split('setItem("churpay.session.ended"').length - 1;
  assert.equal(writers, 1, "something else now writes the session-ended notice");
});
