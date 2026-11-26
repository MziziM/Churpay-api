import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// LOCK 2026-11-11 (founder: "Yes, lock it"): the member app's new look, tag lock-2026-11-11-newlook-member.
// See CHURPAY_UI_UX_LOCK.md › "Member app, new look". Change any of this only when the founder asks.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const app = read("App.js");
const top = read("src/components/newlook/ChurchTop.js");
const loginHome = read("src/screens/LoginHomeScreen.js");
const calendar = read("src/screens/CalendarScreen.js");
const parts = read("src/components/newlook/parts.js");
const giveScreen = app.slice(app.indexOf("function GiveScreen("), app.indexOf("\nfunction ", app.indexOf("function GiveScreen(") + 10));
const loginForm = app.slice(app.indexOf("function LoginScreen("), app.indexOf("\nfunction ", app.indexOf("function LoginScreen(") + 10));

test("the church's own top: cover edge to edge at its focus point, logo on its edge, name and welcome line", () => {
  assert.match(top, /<CoverPhoto uri=\{cover\} focus=\{coverFocus\} height=\{coverHeight\} \/>/);
  assert.match(top, /bottom: -logoSize \/ 2/);
  assert.match(top, /\{welcomeLine \? <Text/);
  assert.match(top, /horizontalPadding: 0, contentContainerStyle: \{ paddingTop: 0, paddingHorizontal: pad \}/);
  assert.match(top, /<StatusBar barStyle="light-content" translucent backgroundColor="transparent" \/>/);
});

test("Home is giving only, under the church's top — no welcome line and no tiles on Home", () => {
  assert.ok(!fs.existsSync(path.join(root, "src/screens/member/NewLookHome.js")), "the separate Home page is retired");
  assert.doesNotMatch(app, /NewLookHome/);
  assert.match(giveScreen, /<ChurchTop churchName=\{churchName\} coverUrl=\{churchLook\?\.coverUrl\}/);
  assert.match(giveScreen, /\{t\("Given this year"\)\}/);
  assert.match(giveScreen, /t\("Confirm gift"\)/);
  assert.doesNotMatch(giveScreen, /Welcome back/);
});

test("the sign-in screen: church top, Welcome back to the church, Login in ink, Give in teal, no street drawing", () => {
  assert.match(loginHome, /<ChurchTop churchName=\{church\.name\} coverUrl=\{visit\?\.look\?\.coverUrl\}/);
  assert.match(loginHome, /\{t\("Welcome back to"\)\}/);
  assert.match(loginHome, /tone="action"/);
  assert.match(loginHome, /tone=\{tile\.key === "give" \? "give" : "default"\}/);
  assert.doesNotMatch(loginHome, /<Illo id="il-hero"/);
  // the cover reaches sign-in through the public visit endpoint
  assert.match(read("churpay-api/src/routes.public.js"), /look: look \? \{ coverUrl: look\.coverUrl, coverFocus: look\.coverFocus, welcomeLine: look\.welcomeLine \} : null/);
});

test("the sign-in form: church top and just Sign in", () => {
  assert.match(loginForm, /<ChurchTop\s+churchName=\{loginChurchName\}/);
  assert.match(loginForm, />\{t\("Sign in"\)\}<\/Text>/);
  assert.doesNotMatch(loginForm, /Sign in to \{loginChurchName\}/);
});

test("What's on shows the church's photos and posters on its rows", () => {
  // 2026-11-26: its own poster, else the poster the church runs on all services (pictureOf)
  assert.match(calendar, /image=\{pictureOf\(item\) \|\| undefined\}/);
  assert.match(parts, /\{image \? \(\s*<Image source=\{\{ uri: image \}\}/);
});

test("the new look's rules: teal drawings for every church, Alerts in the tab bar, fees only when paid", () => {
  assert.match(read("src/illustrations/palette.js"), /c\.plate = PLATES\['churpay-teal'\];/);
  assert.match(app, /\{ key: "Notifications", label: t\("Alerts"\) \}/);
  assert.match(app, /const showFeeTable = !pricingPreviewPending && \(Number\(pricing\.churpayFee \|\| 0\) > 0 \|\| coverAmount > 0\);/);
  assert.match(app, /<Ttl title=\{t\("Monthly giving"\)\}/);
  assert.match(read("src/screens/PledgesScreen.js"), /<Ttl title=\{t\("Pledges"\)\}/);
});

test("giving history can be found: a button on Home and a row in Profile (founder 2026-11-18: 'it disappeared')", () => {
  assert.match(giveScreen, /<NL\.SmallButton onPress=\{\(\) => navigation\.navigate\("MemberTransactions"\)\}>\{t\("Giving history"\)\}<\/NL\.SmallButton>/);
  assert.match(app, /<NL\.Row first illo="ob-statement" title=\{t\("Giving history"\)\} onPress=\{\(\) => navigation\.navigate\("MemberTransactions"\)\}/);
});
