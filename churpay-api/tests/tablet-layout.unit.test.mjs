import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const SCALE = new URL("../../src/components/ui/scale.js", import.meta.url);
const SCREEN = new URL("../../src/components/ui/Screen.js", import.meta.url);
const APP = new URL("../../App.js", import.meta.url);
const LOGIN_HOME = new URL("../../src/screens/LoginHomeScreen.js", import.meta.url);

test("a tablet is wide AND tall, so a folding phone never gets the iPad layout", async () => {
  const scale = await readFile(SCALE, "utf8");
  // an open Pixel Fold is about 841 x 740 points: wide enough, nowhere near tall enough
  assert.match(scale, /UI_TABLET_MIN_WIDTH = 820/);
  assert.match(scale, /UI_TABLET_MIN_HEIGHT = 980/);
  assert.match(scale, /isTabletWindow = \(\) =>\s*windowWidth\(\) >= UI_TABLET_MIN_WIDTH && windowHeight\(\) >= UI_TABLET_MIN_HEIGHT/);
});

test("the two columns split where the mockup put them, and the page keeps a gutter", async () => {
  const scale = await readFile(SCALE, "utf8");
  assert.match(scale, /UI_TABLET_LEFT_SHARE = 0\.615/);
  assert.match(scale, /export const tabletColumns = \(width\) => \{/);
  // 13" iPad: 1032 points wide -> 28 padding, 26 gap, 584 left, 366 right
  const pad = Math.max(20, Math.min(34, Math.round(1032 * 0.027)));
  const gap = Math.max(18, Math.min(30, Math.round(1032 * 0.025)));
  const inner = 1032 - pad * 2 - gap;
  const left = Math.round(inner * 0.615);
  assert.equal(pad, 28);
  assert.equal(gap, 26);
  assert.equal(left, 584);
  assert.equal(inner - left, 366);
});

test("type and touch targets grow on a tablet instead of staying at phone size", async () => {
  const scale = await readFile(SCALE, "utf8");
  assert.match(scale, /UI_TABLET_MAX_SCALE = 1\.35/);
  assert.match(scale, /const most = isTabletWindow\(\) \? UI_TABLET_MAX_SCALE :/);
});

test("only a screen that opted in takes the whole width, so unconverted screens are not stretched", async () => {
  const screen = await readFile(SCREEN, "utf8");
  assert.match(screen, /tabletWide = false/);
  assert.match(screen, /const onTablet = useIsTablet\(\);/);
  assert.match(screen, /const isTablet = onTablet && tabletWide;/);
  // centring does not need the wide page: a form keeps its readable column and just sits in the middle
  assert.match(screen, /\.\.\.\(onTablet && tabletCenter \?/);
  assert.match(screen, /export const TwoColumns = \(\{ left, right, rightOnlyOnTablet = false \}\) =>/);
  // below tablet size the phone keeps the screen it has today: either the halves stack, or the screen placed
  // the right-hand pieces itself (rightOnlyOnTablet) so nothing is reordered
  assert.match(screen, /if \(!isTablet\) \{[\s\S]{0,420}\{rightOnlyOnTablet \? null : right\}/);
});

test("every member page with the tab bar is laid out in two columns", async () => {
  const app = await readFile(APP, "utf8");
  assert.match(app, /import \{ Screen, TwoColumns \} from "\.\/src\/components\/ui\/Screen";/);
  // Give, Your giving, Church Life, Projects, Notifications, Profile, Recurring plans, sign-in — and, since
  // 2026-09-23, every Church Life tool page (check in, can't attend, prayer, events, volunteer, kids check-in,
  // add a child), which were a phone column in the middle of an iPad.
  // Guest giving is deliberately left out: it builds its body as one variable across several picker states.
  assert.equal((app.match(/<TwoColumns/g) || []).length, 9);
  // seven opt in outright (the tool pages are the seventh); Profile only in its overview, not in its forms
  assert.equal((app.match(/^\s*tabletWide$/gm) || []).length, 7);
  assert.match(app, /tabletWide=\{profileWorkspace === "overview" && !requireCompletion\}/);
});

test("the phone screens keep their order: the year card stays near the top, not under the giving", async () => {
  const app = await readFile(APP, "utf8");
  // Give and Your giving move two cards to the tablet's right column, so on a phone they place them themselves.
  // The tool pages' right column (this Sunday, your history, your family) is tablet-only for the same reason:
  // on a phone it would push the tool itself down the screen.
  assert.equal((app.match(/^\s*rightOnlyOnTablet$/gm) || []).length, 4);
  assert.match(app, /\{isTabletLayout \? null : givenThisYearCard\}/);
  assert.match(app, /\{isTabletLayout \? null : lastGiftCard\}/);
  assert.match(app, /\{isTabletLayout \? null : givenThisYearPanel\}/);
  assert.match(app, /\{isTabletLayout \? null : notificationStatusPanel\}/);
});

test("the logged-out welcome screen — the first thing a tablet shows — is not a phone column either", async () => {
  const home = await readFile(LOGIN_HOME, "utf8");
  assert.match(home, /<Screen tabletWide/);
  assert.match(home, /<TwoColumns/);
  // il-hero is 392 x 190: at a tablet's full width the fixed 232-point band would cut the church's roof off
  assert.match(home, /const heroHeight = isTabletLayout \? Math\.round\(width \* \(190 \/ 392\)\) \+ ui\(34\) : ui\(232\);/);
  assert.match(home, /height: heroHeight/);
});

test("sign-in keeps a phone-width column for its fields and says the greeting only once", async () => {
  const app = await readFile(APP, "utf8");
  const home = await readFile(LOGIN_HOME, "utf8");
  assert.match(app, /<Screen tabletWide tabletCenter/);
  // the welcome screen already greeted the person one tap earlier
  assert.match(home, /Welcome back to your church\./);
  assert.doesNotMatch(app, /\{t\("Welcome back"\)\}/);
  assert.doesNotMatch(app, /Sign in to your church\./);
  assert.match(app, /loginChurchName \? `Sign in to \$\{loginChurchName\}\.` : t\("Sign in\."\)/);
});

test("sign-up asks only for what it needs; the rest waits for the profile, which already collects it", async () => {
  const app = await readFile(APP, "utf8");
  const step3 = app.slice(app.indexOf("{registerStep === 3 ? ("), app.indexOf('label={loading ? "Creating…" : t("Create account")}'));
  assert.match(step3, /Your birthday, then you\\u2019re in\./); // the source keeps the apostrophe as an escape
  assert.match(step3, /I accept the Terms and Privacy/);
  // date of birth earns its place: a job wishes members well on the day, and church reports group by age
  assert.match(step3, /label=\{t\("Date of birth"\)\}/);
  for (const gone of ['label={t("Address line 1")}', 'label={t("Occupation")}', 'label={t("Emergency contact', "Baptism"]) {
    assert.ok(!step3.includes(gone), `sign-up step 3 still asks for ${gone}`);
  }
  // those fields did not vanish from the app: Profile › Personal details still has them
  const profile = app.slice(app.indexOf("function ProfileScreen("));
  for (const kept of ['label={t("Address line 1")}', 'label={t("Occupation")}', 'label={t("Emergency contact name")}', 'label={t("Date of birth")}']) {
    assert.ok(profile.includes(kept), `profile lost ${kept}`);
  }
});
