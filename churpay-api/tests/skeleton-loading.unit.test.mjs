import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const api = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (p) => fs.readFileSync(path.join(api, p), "utf8");
const app = (p) => fs.readFileSync(path.join(api, "..", p), "utf8");

// Founder 2026-11-20: "when apps and portals are loading pages please make sure they are using skeleton loading".
test("every portal loads the skeleton script and its styles", () => {
  for (const page of ["public/admin/beta.html", "public/super/beta.html", "public/super/support-beta.html", "public/super/sales-beta.html", "public/super/team-beta.html"]) {
    const html = read(page);
    assert.match(html, /<script src="\/admin\/skeleton\.js[^"]*"><\/script>/, page);
    assert.match(html, /\/admin\/beta-sunset\.css/, page);
  }
  const css = read("public/admin/beta-sunset.css");
  for (const piece of [".is-skel:not(#_)", ".is-skel-block:not(#_)", ".skel-rows", ".skel-card", "@keyframes skel-breathe"]) assert.ok(css.includes(piece), piece);
  // the bars stop breathing when the computer asks for less motion
  assert.match(css, /prefers-reduced-motion:reduce\)\{\.is-skel/);
});

test("a Loading placeholder becomes bars, and buttons keep their words", () => {
  const js = read("public/admin/skeleton.js");
  assert.match(js, /var LOADING = \/\^\(loading\\b/);
  assert.match(js, /var SKIP = 'button,a,/);
  assert.match(js, /MutationObserver/);
  // the words stay in the page for screen readers: the script marks the element, it never deletes the text
  assert.doesNotMatch(js, /textContent\s*=\s*''/);
});

test("a tab loading for the first time shows its cards in outline, not zeros or an empty page", () => {
  const kit = read("public/admin/beta-sunset.js");
  assert.match(kit, /function firstLoadPending\(\)/);
  assert.match(kit, /firstLoadPending\(\) \? skeletonOverview\(panelName, false\) : OVERVIEWS\[panelName\]\(\)/);
  assert.match(kit, /if \(!html && firstLoadPending\(\)\) html = skeletonOverview\('', false\);/);
  // never a skeleton that waits for ever: a failed load or a signed-out page is not "loading"
  assert.match(kit, /return !\(l\.signedOut \|\| document\.body\.classList\.contains\('has-live-errors'\)\);/);
  assert.match(read("public/super/today.js"), /ChurpaySkeleton\.cards\(3\)/);
  assert.match(read("public/admin/beta-reports.js"), /ChurpaySkeleton\.cards\(3\)/);
});

test("the apps load with skeleton cards, not a spinner or a Loading line", () => {
  const skeleton = app("src/components/ui/skeleton.js");
  assert.match(skeleton, /export const SkeletonCards/);
  assert.match(skeleton, /isReduceMotionEnabled/);
  assert.match(app("App.js"), /const LoadingCards = \(\{ count = 3 \}\) => <SkeletonCards count=\{count\} \/>;/);
  assert.match(app("src/screens/PastorScreens.js"), /const LoadingCards = \(\{ count = 3 \}\) => <SkeletonCards count=\{count\} \/>;/);
  for (const screen of ["CalendarScreen", "GuestGiveScreen", "MyTeamScreen", "PledgesScreen", "TestimoniesScreen", "VolunteerDetail", "PurchaseScreen", "HelpNeededScreen", "ChurpayPassScreen"]) {
    const src = app(`src/screens/${screen}.js`);
    assert.match(src, /<SkeletonCards count=\{\d\} \/>/, screen);
    assert.doesNotMatch(src, /t\("Loading[^"]*"\)/, screen);
    assert.doesNotMatch(src, /<ActivityIndicator/, screen);
  }
});
