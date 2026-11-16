import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Founder 2026-11-16: "can we fix dark mode on apps and on security of app add button to add biometric".
// The new look had light colours only, so a phone in dark mode showed light pages under a dark tab bar and pop-ups.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const tokens = read("src/components/newlook/tokens.js");
const app = read("App.js");

const block = (name) => {
  const start = tokens.indexOf(`const ${name} = {`);
  const body = tokens.slice(start, tokens.indexOf("};", start));
  return Object.fromEntries([...body.matchAll(/^\s+(\w+): "([^"]+)"/gm)].map((m) => [m[1], m[2]]));
};

test("every new-look colour has a light and a dark value, and C reads the phone's setting", () => {
  const light = block("LIGHT");
  const dark = block("DARK");
  assert.deepEqual(Object.keys(dark).sort(), Object.keys(light).sort());
  // the page, its cards and its words swap together
  assert.equal(light.paper, "#F4F5F3");
  assert.equal(dark.paper, "#121514");
  assert.equal(dark.white, "#1D211F");
  assert.equal(dark.ink, "#F4F5F3");
  assert.match(tokens, /Object\.defineProperty\(C, name, \{ enumerable: true, get: \(\) => \(currentScheme\(\) === "dark" \? DARK : LIGHT\)\[name\] \}\)/);
  // words on a photo or on an always-dark card never change
  assert.equal(block("FIXED").pure, "#FFFFFF");
});

test("colours, drawings and pop-ups all take one answer for light or dark", () => {
  assert.match(read("src/components/ui/theme.js"), /const scheme = forcedSchemeNow\(\) \|\| \(colorScheme === "dark" \? "dark" : "light"\);/);
  assert.match(read("src/illustrations/palette.js"), /darkOverride \?\? ctx\.dark \?\? \(forcedSchemeNow\(\) \|\| phone\) === 'dark'/);
  const notice = read("src/components/ui/notice.js");
  assert.doesNotMatch(notice, /useColorScheme/);
  assert.match(notice, /const scheme = useScheme\(\);/);
  assert.doesNotMatch(read("src/screens/LoginHomeScreen.js"), /dark=\{false\}/);
});

test("the door and kids tablets stay light, set before the colours are read", () => {
  const rootNav = app.slice(app.indexOf("function RootNavigator() {"));
  const force = rootNav.indexOf('setForcedScheme(!!sessionToken && isKioskMode(profile) ? "light" : null);');
  assert.ok(force > 0);
  assert.ok(force < rootNav.indexOf("useTheme()"), "forced before useTheme reads the scheme");
});

test("Security has an Add biometric button (and Remove once it is on), not a switch", () => {
  const start = app.indexOf('{profileWorkspace === "security" ? (');
  const security = app.slice(start, app.indexOf('<Mon>{t("Church")}</Mon>', start));
  assert.match(security, /<SmallButton label=\{t\("Add biometric"\)\} onPress=\{\(\) => onToggleBiometrics\(true\)\}/);
  assert.match(security, /<SmallButton tone="ghost" label=\{t\("Remove"\)\} onPress=\{\(\) => onToggleBiometrics\(false\)\}/);
  // no fingerprint or face on the phone yet: the same button opens the phone's own screen for adding one
  assert.match(security, /<SmallButton label=\{t\("Add biometric"\)\} onPress=\{onOpenBiometricSetup\} \/>/);
  assert.match(app, /"android\.settings\.BIOMETRIC_ENROLL", "android\.settings\.FINGERPRINT_ENROLL", "android\.settings\.SECURITY_SETTINGS"/);
  assert.doesNotMatch(security, /OptToggle title=\{t\("Biometric unlock"\)\}/);
});
