import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const SCALE = new URL("../../src/components/ui/scale.js", import.meta.url);
const SCREEN = new URL("../../src/components/ui/Screen.js", import.meta.url);
const APP = new URL("../../App.js", import.meta.url);
const LOGIN_HOME = new URL("../../src/screens/LoginHomeScreen.js", import.meta.url);

test("every tablet is wide either way up — iPad and Android alike — and a folding phone never is", async () => {
  const scale = await readFile(SCALE, "utf8");
  // 2026-09-23: the old "820 wide AND 980 tall" rule left a 10" Android tablet (800 x 1280) and an iPad on its side
  // in the phone column. Judged by shape now: short side >= 600 and clearly oblong.
  const shortMin = Number(scale.match(/UI_TABLET_MIN_SHORT_SIDE = (\d+)/)?.[1]);
  const aspect = Number(scale.match(/UI_TABLET_MIN_ASPECT = ([\d.]+)/)?.[1]);
  assert.equal(shortMin, 600);
  assert.equal(aspect, 1.3);
  assert.match(scale, /shortSide >= UI_TABLET_MIN_SHORT_SIDE && longSide >= shortSide \* UI_TABLET_MIN_ASPECT/);
  assert.match(scale, /isTabletWindow = \(\) => isTabletSize\(windowWidth\(\), windowHeight\(\)\)/);
  assert.match(scale, /return isTabletSize\(width, height\);/); // the live hook agrees with the helper

  const isTablet = (w, h) => Math.min(w, h) >= shortMin && Math.max(w, h) >= Math.min(w, h) * aspect;
  const tablets = {
    "10-inch Android tablet": [800, 1280],
    "Galaxy Tab S9": [712, 1138],
    "8.7-inch Galaxy Tab A7 Lite": [600, 1005],
    "iPad mini": [744, 1133],
    "iPad 10th gen / Air 11": [820, 1180],
    "iPad Pro 11": [834, 1194],
    "iPad Pro 13": [1032, 1376],
  };
  for (const [name, [w, h]] of Object.entries(tablets)) {
    assert.equal(isTablet(w, h), true, `${name} upright`);
    assert.equal(isTablet(h, w), true, `${name} on its side`);
  }
  const notTablets = {
    "open Pixel Fold": [841, 701],
    "open Pixel 9 Pro Fold": [820, 790],
    "open Galaxy Z Fold": [690, 829],
    "iPhone 16 Pro Max": [440, 956],
    "large Android phone": [412, 915],
  };
  for (const [name, [w, h]] of Object.entries(notTablets)) {
    assert.equal(isTablet(w, h), false, `${name} upright`);
    assert.equal(isTablet(h, w), false, `${name} on its side`);
  }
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

test("every page on a tablet is one wide column, in the same order as on a phone", async () => {
  // 2026-09-23, founder: "on iPad all apps let them be wide instead of moving things to left or right, as it
  // leaves too much space". A short right column beside a long left one left a block of nothing. So a tablet
  // page is now the phone page at full width: every page takes the whole width, and TwoColumns lays out as on a
  // phone (left, then right; pieces marked rightOnlyOnTablet only existed to fill the old side column).
  const screen = await readFile(SCREEN, "utf8");
  assert.match(screen, /const onTablet = useIsTablet\(\);/);
  assert.match(screen, /const isTablet = onTablet;/);
  assert.match(screen, /\.\.\.\(onTablet && tabletCenter \?/);
  assert.match(screen, /export const TwoColumns = \(\{ left, right, rightOnlyOnTablet = false \}\) => \(/);
  assert.match(screen, /\{rightOnlyOnTablet \? null : right\}/);
  // no side-by-side row anywhere in it any more
  const two = screen.slice(screen.indexOf("export const TwoColumns"), screen.indexOf("export const Screen"));
  assert.doesNotMatch(two, /flexDirection: "row"/);
});

test("every member page with the tab bar is laid out in two columns", async () => {
  const app = await readFile(APP, "utf8");
  assert.match(app, /import \{ Screen, TwoColumns \} from "\.\/src\/components\/ui\/Screen";/);
  // Give, Your giving, Church Life, Projects, Notifications, Profile, Recurring plans, sign-in — and, since
  // 2026-09-23, every Church Life tool page (check in, can't attend, prayer, events, volunteer, kids check-in,
  // add a child), which were a phone column in the middle of an iPad.
  // Guest giving is deliberately left out: it builds its body as one variable across several picker states.
  // + the admin pages (Funds, Transactions, QR, Church profile) since 2026-09-23
  // + Forgot password since 2026-09-30, laid out like sign-in
  // new look 2026-11-11: the Give tab is Home (one card) and GiveForm a single column, as the artifact
  // new look 2026-11-11 (later): Monthly giving and Projects are one column of cards, as the artifact
  assert.equal((app.match(/<TwoColumns/g) || []).length, 11); // still used; on a tablet it is one column now
  // seven opt in outright (the tool pages are the seventh); Profile only in its overview, not in its forms
  // + the four admin pages since 2026-09-23
  assert.equal((app.match(/^\s*tabletWide$/gm) || []).length, 10);
  assert.match(app, /tabletWide=\{profileWorkspace === "overview" && !requireCompletion\}/);
});

test("the cards the old side column carried are placed inline, so nothing goes missing on a tablet", async () => {
  const app = await readFile(APP, "utf8");
  // Give, Your giving and Notifications keep a tablet-only right column that TwoColumns now leaves out, so the
  // cards in it must render inline on every device — or a tablet would lose them.
  assert.equal((app.match(/^\s*rightOnlyOnTablet$/gm) || []).length, 2);
  for (const card of ["givenThisYearCard", "lastGiftCard", "givenThisYearPanel", "notificationStatusPanel"]) {
    assert.doesNotMatch(app, new RegExp(`\\{isTabletLayout \\? null : ${card}\\}`), `${card} is hidden on a tablet`);
  }
});

test("the logged-out welcome screen — the first thing a tablet shows — is not a phone column either", async () => {
  const home = await readFile(LOGIN_HOME, "utf8");
  assert.match(home, /<Screen tabletWide/);
  assert.match(home, /<TwoColumns/);
  // new look 2026-11-11 ("the login screen also", "uniformity is the order of the day"): the street drawing is gone;
  // the sign-in screen opens with the church's own top, the same piece as member Home
  assert.match(home, /<ChurchTop churchName=\{church\.name\} coverUrl=\{visit\?\.look\?\.coverUrl\}/);
  assert.doesNotMatch(home, /<Illo id="il-hero"/);
});

test("sign-in keeps a phone-width column for its fields and says the greeting only once", async () => {
  const app = await readFile(APP, "utf8");
  const home = await readFile(LOGIN_HOME, "utf8");
  assert.match(app, /<Screen tabletWide tabletCenter/);
  // the welcome screen already greeted the person one tap earlier
  assert.match(home, /Welcome back to your church\./);
  assert.doesNotMatch(app, /\{t\("Welcome back"\)\}/);
  assert.doesNotMatch(app, /Sign in to your church\./);
  // founder 2026-11-11: "needs church branding also and just say sign in" — the church's top, then just Sign in
  assert.match(app, /fontSize: nls\(34\)[^>]*>\{t\("Sign in"\)\}<\/Text>/);
  assert.match(app, /<ChurchTop\s+churchName=\{loginChurchName\}/);
});

test("sign-up asks only for what it needs; the rest waits for the profile, which already collects it", async () => {
  const app = await readFile(APP, "utf8");
  const step3 = app.slice(app.indexOf("{registerStep === 3 ? ("), app.indexOf('label={loading ? t("Creating…") : t("Create account")}'));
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

test("a camera on a tablet's long edge is kept clear on both sides, so the wide page stays centred", async () => {
  // Found on the Android tablet emulator held upright: an 80-point cutout on the left pushed every page across.
  const screen = await readFile(SCREEN, "utf8");
  const scale = await readFile(SCALE, "utf8");
  assert.match(screen, /const sideInset = mirrorSides \? Math\.max\(insets\.left \|\| 0, insets\.right \|\| 0\) : 0;/);
  assert.match(screen, /requestedEdges\.filter\(\(edge\) => edge !== "left" && edge !== "right"\)/);
  assert.match(screen, /paddingHorizontal: sideInset/);
  // widths worked out from the window leave the inset out too, or tiles and pictures run under it
  assert.match(scale, /w - tabletColumns\(w\)\.pad \* 2 - safeSideInset \* 2/);
});

test("the church's cover reaches both edges of the phone on Home and sign-in, and the tab bar keeps its margin", async () => {
  const top = await readFile(new URL("../../src/components/newlook/ChurchTop.js", import.meta.url), "utf8");
  // Screen pads outside its scroll view, where nothing can reach past: a cover page moves the padding inside it
  assert.match(top, /horizontalPadding: 0, contentContainerStyle: \{ paddingTop: 0, paddingHorizontal: pad \}, bottomBarContainerStyle: \{ paddingHorizontal: pad \}/);
  assert.match(top, /<CoverPhoto uri=\{cover\} focus=\{coverFocus\}/); // held where the church set it
});
