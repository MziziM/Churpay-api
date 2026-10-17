import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { regionFromText, normalizeProvince } from "../src/sa-regions.js";
import { regionFromGoogle } from "../src/church-finder.js";

// founder 2026-10-17: 'can we filter churches in crm with city and provinces … the regions our sales rep will be servicing'
test("a church's city and province are read from its town and address", () => {
  const r = (...t) => regionFromText(...t);
  assert.deepEqual(r("Protea Glen", ""), { city: "Johannesburg", province: "Gauteng" });
  assert.deepEqual(r("", "12 Main Rd, Tembisa, 1632, South Africa"), { city: "Ekurhuleni", province: "Gauteng" });
  assert.deepEqual(r("", "Umlazi Section AA, Durban"), { city: "Durban", province: "KwaZulu-Natal" });
  assert.deepEqual(r("", "Khayelitsha Site C"), { city: "Cape Town", province: "Western Cape" });
  assert.deepEqual(r("Soshanguve Block L", ""), { city: "Pretoria", province: "Gauteng" });
  assert.deepEqual(r("", "45 George Street, Benoni"), { city: "Ekurhuleni", province: "Gauteng" }, "a street named George is not the town George");
  assert.deepEqual(r("", "Some Farm, Limpopo"), { city: null, province: "Limpopo" });
  assert.deepEqual(r("", "123 Church St, Somewhere, 4001"), { city: null, province: "KwaZulu-Natal" }, "the postcode gives the province");
  assert.deepEqual(r("", ""), { city: null, province: null });
  assert.equal(normalizeProvince("kzn"), "KwaZulu-Natal");
  assert.equal(normalizeProvince("free state"), "Free State");
  assert.equal(normalizeProvince("nowhere"), null);
});

test("Google Maps' address parts give the city and province", () => {
  assert.deepEqual(regionFromGoogle([{ longText: "Soweto", types: ["sublocality_level_1"] }, { longText: "Johannesburg", types: ["locality"] }, { longText: "Gauteng", types: ["administrative_area_level_1"] }]),
    { city: "Johannesburg", province: "Gauteng" });
  assert.deepEqual(regionFromGoogle([{ longText: "Kimberley", types: ["locality"] }, { longText: "Northern Cape", types: ["administrative_area_level_1"] }]), { city: "Kimberley", province: "Northern Cape" });
});

test("the pipeline filters by province and city", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(src, /for \(const \[key, col\] of \[\["province", "l\.province"\], \["city", "l\.city"\]\]\)/);
  assert.match(src, /res\.json\(\{ view, counts, leads: leads\.map\(present\), regions \}\)/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /&province='\+encodeURIComponent\(state\.province\)/);
});

test("suburb extensions, hyphens and street-line postcodes are read (production misses, 2026-10-17)", () => {
  assert.equal(regionFromText("Naledi Ext 2", "940 Tau street, Naledi ext 2").city, "Johannesburg");
  assert.equal(regionFromText("Overline Kwa-Thema", "").city, "Ekurhuleni");
  assert.equal(regionFromText("Phase 4 Tshepisong", "").city, "Johannesburg");
  assert.equal(regionFromText("", "3358 Slovenia Street 2188").province, "Gauteng");
  assert.equal(regionFromText("", "Stand 1234").province, null, "a stand number is not a postcode");
});

test("a rep's regions: the city first, then the whole province (founder 2026-10-17: 'yes build regions')", async () => {
  const { regionMatch } = await import("../src/sa-regions.js");
  const regions = [{ province: "Gauteng", city: "Ekurhuleni" }, { province: "KwaZulu-Natal", city: null }];
  assert.equal(regionMatch(regions, { province: "Gauteng", city: "Ekurhuleni" }), "city");
  assert.equal(regionMatch(regions, { province: "Gauteng", city: "Pretoria" }), null);
  assert.equal(regionMatch(regions, { province: "KwaZulu-Natal", city: "Durban" }), "province");
  assert.equal(regionMatch(regions, { province: null, city: null }), null);
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const assign = src.slice(src.indexOf("async function assignInbound"), src.indexOf("async function assignInbound") + 2500);
  assert.match(assign, /const pool = byCity\.length \? byCity : byProvince\.length \? byProvince : reps\.filter\(\(r\) => r\.takesInbound\)/);
  assert.match(src, /"\/sales\/regions",\s*requireOwner/);
});
