import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { normalizeLink, nameFromLink, linksFromText } from "../src/sales-lead-links.js";

test("a Facebook link is tidied so the same page is the same link (founder 2026-10-16)", () => {
  assert.equal(normalizeLink("https://m.facebook.com/RhemaBibleChurchNorth/?ref=page_internal"), "https://www.facebook.com/RhemaBibleChurchNorth");
  assert.equal(normalizeLink("facebook.com/grace.family.church.jhb/"), "https://www.facebook.com/grace.family.church.jhb");
  assert.equal(normalizeLink("https://web.facebook.com/profile.php?id=100064123456&mibextid=x"), "https://www.facebook.com/profile.php?id=100064123456");
  assert.equal(normalizeLink("https://www.facebook.com/people/Holy-Ghost-Ministries/100090/"), "https://www.facebook.com/people/Holy-Ghost-Ministries/100090");
  assert.equal(normalizeLink("not a link"), null);
});

test("the church's name is read from the page address", () => {
  assert.equal(nameFromLink("https://www.facebook.com/RhemaBibleChurchNorth"), "Rhema Bible Church North");
  assert.equal(nameFromLink("https://www.facebook.com/AFMTembisa2"), "AFM Tembisa 2");
  assert.equal(nameFromLink("https://www.facebook.com/pages/Bethel-Assembly-Soweto/123456789"), "Bethel Assembly Soweto");
  assert.equal(nameFromLink("https://www.facebook.com/profile.php?id=1000"), null);
  assert.equal(nameFromLink("https://www.facebook.com/share/1Abc9xYz"), null);
});

test("every link in pasted text, each once", () => {
  assert.deepEqual(linksFromText("facebook.com/abc.church\nhttps://www.facebook.com/abc.church/\nhttps://fb.com/XYZ"), ["https://www.facebook.com/abc.church", "https://www.facebook.com/XYZ"]);
});

test("a pasted Intro gives the phone, email and address, never the phone as the address", async () => {
  const src = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  const read = new Function(src.slice(src.indexOf("  function readFacebookIntro("), src.indexOf("  function leadPayload(")) + "; return readFacebookIntro;")();
  assert.deepEqual(read("Page · Religious organization\n12 Main Road, Tembisa, South Africa, 1632\n082 123 4567\ninfo@gracechurch.co.za\ngracechurch.co.za"),
    { phone: "082 123 4567", email: "info@gracechurch.co.za", area: "12 Main Road, Tembisa", website: "gracechurch.co.za" });
  assert.deepEqual(read("+27 11 234 5678\nSection 4, Soshanguve, Pretoria, South Africa\npastor.m@gmail.com"),
    { phone: "011 234 5678", email: "pastor.m@gmail.com", area: "Section 4, Soshanguve, Pretoria" });
  // a postcode starting with 0 above the number is not part of it
  assert.equal(read("45 Church St, Mamelodi East, Pretoria, South Africa, 0122\n072 000 1111").phone, "072 000 1111");
});
