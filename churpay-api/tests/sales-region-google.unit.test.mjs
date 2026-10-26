// Provinces filled in by themselves when churches are uploaded (founder 2026-10-26): the town list first, then Google
// Maps for an address it does not know; never a lookup on a church's name alone.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("readRegion: known towns need no lookup; unknown addresses ask Google; a name alone is never looked up", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const body = src.slice(src.indexOf("export async function readRegion"), src.indexOf("function parseWhen"));
  assert.match(body, /if \(read\.province \|\| normalizeProvince\(province\)\) return read;/);
  assert.match(body, /const ask = hasPlace \? \[area, town\]/);
  assert.match(body, /: "";/);
  assert.match(body, /catch \{ return \{ \.\.\.read, retry: true \}; \}/);
  assert.match(src, /export async function fillRegion[\s\S]*?await readRegion\(\{ town, area, name, province \}\)/);
  assert.match(src, /province is null and region_read_at < '2026-10-26T17:00:00\+02:00'\)/);
  assert.match(src, /region_read_at = case when \$4 then null else now\(\) end/);
  const finder = await readFile(new URL("../src/church-finder.js", import.meta.url), "utf8");
  assert.match(finder, /export async function regionByGoogle/);
  assert.match(finder, /"X-Goog-FieldMask": "places\.addressComponents"/);
});

test("regionByGoogle reads the province from Google's address parts, South Africa only", async () => {
  const { regionByGoogle } = await import("../src/church-finder.js");
  const fake = (components) => async () => ({ ok: true, json: async () => ({ places: [{ addressComponents: components }] }) });
  const env = { GOOGLE_PLACES_API_KEY: "test" };
  const delmas = await regionByGoogle("13 Sarel Cilliers, Delmas West, Delmas", { env, fetchImpl: fake([
    { longText: "Delmas", types: ["locality"] }, { longText: "Mpumalanga", types: ["administrative_area_level_1"] }, { longText: "South Africa", shortText: "ZA", types: ["country"] }]) });
  assert.equal(delmas.province, "Mpumalanga");
  const abroad = await regionByGoogle("Delmas, Haiti", { env, fetchImpl: fake([{ longText: "Ouest", types: ["administrative_area_level_1"] }, { longText: "Haiti", shortText: "HT", types: ["country"] }]) });
  assert.equal(abroad, null);
  assert.equal(await regionByGoogle("anything", { env: {} }), null);
});

test("when Google refuses (unpaid billing, 2026-10-26) the church stays unread and is asked again", async () => {
  const { regionByGoogle } = await import("../src/church-finder.js");
  const env = { GOOGLE_PLACES_API_KEY: "test" };
  let calls = 0;
  const refuse = async () => { calls += 1; return { ok: false, status: 403, json: async () => ({}) }; };
  await assert.rejects(regionByGoogle("Mokalamosesane", { env, fetchImpl: refuse }));
  await assert.rejects(regionByGoogle("Mokalamosesane", { env, fetchImpl: refuse }));
  assert.equal(calls, 2, "a refusal is not remembered");
  const { readRegion } = await import("../src/routes.super-sales.js").catch(() => ({}));
  if (readRegion) {
    const r = await readRegion({ area: "Somewhere unknown" }, { google: async () => { throw new Error("403"); } });
    assert.equal(r.retry, true);
  }
});

test("the town list knows the places October's uploads were missing, and a suburb after a street name", async () => {
  const { regionFromText } = await import("../src/sa-regions.js");
  assert.equal(regionFromText("Delmas West", "13 Sarel Cilliers, Delmas West, Delmas").province, "Mpumalanga");
  assert.equal(regionFromText("Port Alfred", "CNR Galpin & North Street, Port Alfred").province, "Eastern Cape");
  assert.equal(regionFromText("01621 Sobuza Street Dube", "Mampuru Hall, 01621 Sobuza Street Dube").province, "Gauteng");
  assert.equal(regionFromText("Madidi").province, "North West");
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(src, /if \(!read\.province && hasPlace && String\(name \|\| ""\)\.trim\(\)\) \{ const byName = regionFromText\(name\);/);
});
