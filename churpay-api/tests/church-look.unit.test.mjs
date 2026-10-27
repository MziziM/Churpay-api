// The church's own look in the app and calendar photos (founder 2026-10-27: "yes build all").
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { cleanLookLink, cleanImageDataUrl, parseImageDataUrl, shapeLook, LOOK_LINK_KINDS } from "../src/church-look.js";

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
  assert.deepEqual(shapeLook("x", null), { coverUrl: null, welcomeLine: null, links: [] });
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
