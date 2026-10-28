// The church's own look in the app and calendar photos (founder 2026-10-27: "yes build all").
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { applyOnboardingLook, cleanLookLink, focusPct, cleanImageDataUrl, cleanOnboardingLook, parseImageDataUrl, shapeLook, LOOK_LINK_KINDS } from "../src/church-look.js";

const PNG = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

test("links: web addresses only, https added when missing", () => {
  assert.equal(cleanLookLink("youtube.com/@grace/live"), "https://youtube.com/@grace/live");
  assert.equal(cleanLookLink("http://grace.co.za"), "http://grace.co.za/");
  assert.equal(cleanLookLink("javascript:alert(1)"), null);
  assert.equal(cleanLookLink("not a link"), null);
  assert.equal(cleanLookLink(""), null);
});

test("pictures: JPG, PNG or WebP data, not too large", () => {
  assert.equal(cleanImageDataUrl(PNG), PNG);
  assert.throws(() => cleanImageDataUrl("data:image/svg+xml;base64,PHN2Zz4="), /JPG, PNG or WebP/);
  assert.throws(() => cleanImageDataUrl("https://example.com/a.png"), /JPG, PNG or WebP/);
  assert.throws(() => cleanImageDataUrl(`data:image/jpeg;base64,${"A".repeat(1_700_000)}`), /too large/);
  assert.equal(parseImageDataUrl(PNG).mimeType, "image/png");
  assert.ok(parseImageDataUrl(PNG).buffer.length > 10);
});

test("the look members get: cover address, welcome line and links in a set order", () => {
  const look = shapeLook("11111111-1111-4111-8111-111111111111", {
    cover_updated_at: "2026-10-27T10:00:00Z", welcome_line: "Welcome home.", links: { website: "https://a.co.za/", live: "https://youtube.com/x" },
  });
  assert.match(look.coverUrl, /\/api\/public\/churches\/11111111-1111-4111-8111-111111111111\/cover-image\?v=\d+$/);
  assert.equal(look.welcomeLine, "Welcome home.");
  assert.deepEqual(look.links.map((l) => l.kind), ["live", "website"]);
  assert.deepEqual(LOOK_LINK_KINDS, ["live", "website", "facebook", "instagram", "youtube"]);
  assert.deepEqual(shapeLook("x", null), { coverUrl: null, welcomeLine: null, coverFocus: { x: 50, y: 50 }, links: [] });
});

test("calendar: photos are checked before saving, never loaded with the year, and reach members", async () => {
  const src = await readFile(new URL("../src/church-calendar.js", import.meta.url), "utf8");
  assert.equal((src.match(/if \(body\.photo\) cleanImageDataUrl\(body\.photo\);/g) || []).length, 2);
  assert.match(src, /select a\.\*, \$\{PHOTO_AT_SQL\} from church_calendar_activities a/);
  assert.match(src, /illo: i\.illo \|\| null, imageUrl: i\.imageUrl \|\| null,/);
  assert.match(src, /imageUrl: e\.hasPoster && String\(e\.status/);
  const auth = await readFile(new URL("../src/routes.auth.js", import.meta.url), "utf8");
  assert.match(auth, /loadChurchLook\(db, member\.church_id\)/);
});

test("sign-up form: optional cover photo and welcome line, given to the church at approval (2026-10-28)", async () => {
  assert.deepEqual(cleanOnboardingLook({}), { cover: null, welcome: null, focus: null });
  assert.deepEqual(cleanOnboardingLook({ churchCoverPhoto: PNG, welcomeLine: "  Welcome   home. " }), { cover: PNG, welcome: "Welcome home.", focus: { x: 50, y: 50 } });
  assert.deepEqual(cleanOnboardingLook({ churchCoverPhoto: PNG, churchCoverFocus: { x: 10, y: 140 } }).focus, { x: 10, y: 100 }, "the sign-up drag is kept");
  assert.equal(cleanOnboardingLook({ welcomeLine: "x".repeat(200) }).welcome.length, 140);
  assert.throws(() => cleanOnboardingLook({ churchCoverPhoto: "data:image/svg+xml;base64,PHN2Zz4=" }), /JPG, PNG or WebP/);

  const calls = [];
  const db = { none: async (sql, params) => { calls.push({ sql, params }); } };
  assert.equal(await applyOnboardingLook(db, "c1", { cover: null, welcome: null }), false);
  assert.equal(calls.length, 0, "nothing given, nothing written");
  assert.equal(await applyOnboardingLook(db, "c1", { cover: PNG, welcome: "Welcome home.", focus: { x: 20, y: 70 } }), true);
  assert.match(calls[0].sql, /insert into church_looks/);
  assert.match(calls[0].sql, /coalesce\(church_looks\.cover_data_url/, "never overwrites a look the church already set");
  assert.equal(calls[0].params[1], PNG);
  assert.deepEqual([calls[0].params[3], calls[0].params[4]], [20, 70]);
  assert.equal(calls[0].params[5], "Welcome home.");

  const pub = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
  assert.match(pub, /cleanOnboardingLook\(req\.body\)/);
  assert.match(pub, /church_cover_data_url = \$2, welcome_line = \$3/);
  const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(sup, /applyOnboardingLook\(t, churchId, \{ cover: request\.church_cover_data_url, welcome: request\.welcome_line, focus: \{ x: request\.church_cover_focus_x, y: request\.church_cover_focus_y \} \}\)/);
  const site = await readFile(new URL("../../churpay-site/src/components/Onboarding.astro", import.meta.url), "utf8");
  assert.match(site, /name="churchCoverPhoto"/);
  assert.match(site, /name="welcomeLine" type="text" maxlength="140"/);
  assert.match(site, /churchCoverPhoto: cover, churchCoverFocus: \{ x: coverFocus\.x, y: coverFocus\.y \}, welcomeLine: val\('welcomeLine'\)/);
  assert.match(site, /data-ob-cover/, "the sign-up form shows the app and portal previews to drag");
});

test("cover photo: dragged to choose what shows, kept as percent and used everywhere (2026-10-28)", async () => {
  assert.equal(focusPct(undefined), 50);
  assert.equal(focusPct(null), 50);
  assert.equal(focusPct(130), 100);
  assert.equal(focusPct(-4), 0);
  assert.equal(focusPct("33.6"), 34);
  assert.deepEqual(shapeLook("c1", { cover_updated_at: "2026-10-28T08:00:00Z", cover_focus_x: 20, cover_focus_y: 80 }).coverFocus, { x: 20, y: 80 });
  assert.deepEqual(shapeLook("c1", null).coverFocus, { x: 50, y: 50 });

  const modal = await readFile(new URL("../public/admin/beta-church-look.js", import.meta.url), "utf8");
  assert.match(modal, /pointerdown/, "the preview is dragged");
  assert.match(modal, /On the portal\\'s Home/, "a portal preview beside the app one");
  assert.match(modal, /coverFocus: \{ x: focus\.x, y: focus\.y \}/);
  assert.doesNotMatch(modal, /type="checkbox"/, "no tick box: Remove is a button");
  assert.match(modal, /class="modal look-modal"/, "the sunset modal, like the calendar");
  const html = await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8");
  assert.match(html, /beta-church-look\.js/);
  const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
  assert.match(app, /action === 'saveChurchLook' && !options\.fields && window\.ChurpayChurchLook/);
  const give = await readFile(new URL("../public/assets/brand/give-sunset.js", import.meta.url), "utf8");
  assert.match(give, /background-position:' \+ focusPos\(c\.coverFocus\)/);
  const hero = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
  assert.match(hero, /background-position:' \+ esc\(ownLook\.focus\)/);
  const header = await readFile(new URL("../../src/components/ui/ChurchHeader.js", import.meta.url), "utf8");
  assert.match(header, /<CoverPhoto uri=\{cover\} focus=\{coverFocus\}/);
});
