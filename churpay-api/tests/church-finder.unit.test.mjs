import test from "node:test";
import assert from "node:assert/strict";
import { saPhone, areaFromAddress, googleQuery, searchGoogle, searchFacebook, finderConfig } from "../src/church-finder.js";

test("phones, addresses and the search text (founder 2026-10-16)", () => {
  assert.equal(saPhone("+27 11 234 5678"), "011 234 5678");
  assert.equal(saPhone("082 123 4567"), "082 123 4567");
  assert.equal(areaFromAddress("12 Main Rd, Tembisa, 1632, South Africa"), "12 Main Rd, Tembisa");
  assert.equal(googleQuery("Tembisa"), "churches in Tembisa");
  assert.equal(googleQuery("Bethel Assembly"), "Bethel Assembly");
});

test("Google Maps results become church rows; closed churches are left out", async () => {
  let sent = null;
  const fetchImpl = async (url, opts) => { sent = { url, opts }; return { ok: true, json: async () => ({ places: [
    { id: "a", displayName: { text: "Holy Hill Church" }, formattedAddress: "5 Church St, Tembisa, 1632, South Africa", nationalPhoneNumber: "011 920 1234", googleMapsUri: "https://maps.google.com/?cid=1", rating: 4.6, userRatingCount: 23 },
    { id: "b", displayName: { text: "Old Chapel" }, businessStatus: "CLOSED_PERMANENTLY" },
  ], nextPageToken: "n1" }) }; };
  const out = await searchGoogle("Tembisa", { fetchImpl, env: { GOOGLE_PLACES_API_KEY: "k" } });
  assert.equal(JSON.parse(sent.opts.body).textQuery, "churches in Tembisa");
  assert.equal(sent.opts.headers["X-Goog-Api-Key"], "k");
  assert.deepEqual(out.results.map((r) => [r.name, r.area, r.phone, r.link]), [["Holy Hill Church", "5 Church St, Tembisa", "011 920 1234", "https://maps.google.com/?cid=1"]]);
  assert.equal(out.nextPageToken, "n1");
});

test("a source without its key says what it is waiting for", async () => {
  assert.deepEqual(finderConfig({}), { google: false, facebook: false });
  await assert.rejects(searchGoogle("Tembisa", { env: {} }), /not switched on/);
  await assert.rejects(searchFacebook("Tembisa", { env: {} }), /waiting for Meta/);
});
