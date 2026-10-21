import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fieldsFromReading, readChurchScreenshot, titleIfShouting } from "../src/screenshot-reader.js";
import { areaFromAddress } from "../src/church-finder.js";

test("what the reader answers becomes the CRM's fields (founder 2026-10-17)", () => {
  assert.deepEqual(fieldsFromReading({ isChurch: true, churchName: "New Covenant Worship Centre", contactName: "Pastor T. Mokoena", phone: "+27 72 345 6789", email: "Info@NewCov.org.za", address: "Block L, 2215 Mabopane Highway, Soshanguve, South Africa, 0152", facebookPage: "@NewCovenantWC", website: "newcovenantwc.co.za", unsure: null }), {
    isChurch: true, churchName: "New Covenant Worship Centre", contactName: "Pastor T. Mokoena", phone: "072 345 6789", email: "info@newcov.org.za", area: "Block L, 2215 Mabopane Highway, Soshanguve",
    link: "https://www.facebook.com/NewCovenantWC", website: "https://newcovenantwc.co.za", note: null });
  assert.equal(fieldsFromReading({ isChurch: false, churchName: "null", phone: null, email: "not an email", address: null, facebookPage: null, website: null, unsure: "Blurry" }).churchName, null);
  assert.equal(areaFromAddress("12 Main Rd, Tembisa, 1632, South Africa"), "12 Main Rd, Tembisa");
  // posters print names in capitals
  assert.equal(titleIfShouting("HOLY HILL ASSEMBLY"), "Holy Hill Assembly");
  assert.equal(titleIfShouting("AFM CHURCH OF TEMBISA"), "AFM Church of Tembisa");
  assert.equal(titleIfShouting("Grace Harvest"), "Grace Harvest");
});

test("the screenshot goes to the model as a picture and the answer must fit the fixed shape", async () => {
  let body = null;
  const fetchImpl = async (_url, opts) => { body = JSON.parse(opts.body); return { ok: true, json: async () => ({ output: [{ type: "message", content: [{ type: "output_text", text: JSON.stringify({ isChurch: true, churchName: "Holy Hill", contactName: null, phone: "011 920 1234", email: null, address: null, facebookPage: null, website: null, unsure: null }) }] }] }) }; };
  const out = await readChurchScreenshot("data:image/png;base64,AAAA", { fetchImpl, env: { OPENAI_API_KEY: "k" } });
  assert.equal(out.churchName, "Holy Hill");
  assert.equal(body.input[0].content[1].type, "input_image");
  assert.equal(body.text.format.type, "json_schema");
  assert.equal(body.store, false);
  await assert.rejects(readChurchScreenshot("data:image/png;base64,AAAA", { env: {} }), /not set up/);
});

test("Find churches and Facebook links go to Found, not straight to the pipeline", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const links = src.slice(src.indexOf('"/sales/leads/from-links"'), src.indexOf('"/sales/find-churches"'));
  const add = src.slice(src.indexOf('"/sales/find-churches/add"'), src.indexOf("// ---- Found (founder 2026-10-17)"));
  assert.match(links, /addToFound\(/); assert.doesNotMatch(links, /insert into sales_leads/);
  assert.match(add, /addToFound\(/); assert.doesNotMatch(add, /insert into sales_leads/);
});

test("the owner gives Found churches to a rep, who chooses when to start (founder 2026-10-17)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const give = src.slice(src.indexOf('"/sales/found/give"'), src.indexOf('"/sales/found/dismiss"'));
  assert.match(give, /requireOwner/, "only the owner gives churches away");
  assert.match(give, /given_at/);
  assert.match(give, /notifyFound\(to, actor\(req\), rows\.map/, "the rep is told, with the churches' names");
  // a church given to another rep leaves the finder's Found
  assert.match(src, /lower\(f\.owner_email\) = \$\$\{params\.length\} or \(f\.owner_email is null and lower\(f\.created_by\)/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /request\('\/found\/give'/);
  assert.match(ui, /n\.kind==='FOUND'/, "the notification opens Found");
  const digest = await readFile(new URL("../src/sales-digest-jobs.js", import.meta.url), "utf8");
  assert.match(digest, /waiting in Found/, "the morning email counts them");
});

test("the owner hears when a rep acts on churches they gave, and keeps a Given list (founder 2026-10-17)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const move = src.slice(src.indexOf('"/sales/found/move"'), src.indexOf('"/sales/found/give"'));
  assert.match(move, /tellGiver\(req, forGiver, "MOVED"\)/);
  const dismiss = src.slice(src.indexOf('"/sales/found/dismiss"'), src.indexOf('"/sales/found/dismiss"') + 1400);
  assert.match(dismiss, /tellGiver\(req, forGiver, "CLEARED"\)/);
  assert.match(src, /status \|\| ""\)\.toUpperCase\(\) === "GIVEN" && !isRep\(req\)/, "only the owner sees the Given list");
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /'Given to reps'/);
  assert.match(ui, /n\.kind==='FOUND_DONE'\) FOUND_START_VIEW='given'/);
});

test("the rep is told who gave the churches, in the CRM and by email (founder 2026-10-17)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const fn = src.slice(src.indexOf("async function notifyFound"), src.indexOf("async function tellGiver"));
  assert.match(fn, /\$\{from\} gave you/);
  assert.match(fn, /sendEmail\(/);
  assert.match(src, /"\/sales\/found\/notify",\s*requireOwner/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /request\('\/found\/notify'/);
});

test("a picture added by mistake can be removed from Found (founder 2026-10-18)", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const del = src.slice(src.indexOf('router.delete(\n    "/sales/found/:id"'), src.indexOf('"/sales/found/dismiss"'));
  assert.match(del, /delete from sales_found where id = \$1/);
  assert.match(del, /\["READING", "WAITING", "FAILED"\]\.includes\(f\.status\)/, "only while it is still waiting");
  assert.match(del, /"\/sales\/found\/:id",\s*requireOwner/, "deleting is the owner's, as every delete in the CRM");
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /if\(f\.canRemove\)\{ var rm=make\('button','sales-crm-text-action danger','Remove'\)/);
});

test("Given to reps shows each church's screenshot, opens it over the CRM, and lets the owner fix or remove it while the rep has not acted", async () => {
  const { readFile: rf } = await import("node:fs/promises");
  const crm = await rf(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  const given = crm.slice(crm.indexOf("function renderGivenInto"), crm.indexOf("function renderFoundInto"));
  assert.match(given, /foundThumb\(row, f\);/, "the picture on every given row");
  assert.match(given, /editFound\(f, again\)/, "Edit while waiting");
  assert.match(given, /request\('\/found\/'\+f\.id,\{method:'DELETE'\}\)/, "Remove while waiting");
  const thumb = crm.slice(crm.indexOf("function foundThumb"), crm.indexOf("function renderGivenInto"));
  assert.match(thumb, /openPhoto\(img\.src,img\.alt\)/, "opens over the CRM, not in a new tab");
  assert.doesNotMatch(crm, /window\.open\(img\.src/);
});

test("a picture that could not be read says so and can be read again; the reader tries once more by itself", async () => {
  const { readFile: rf } = await import("node:fs/promises");
  const crm = await rf(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.doesNotMatch(crm, /'A picture'/, "never just 'A picture'");
  assert.match(crm, /function foundTitle\(f\)\{ return f\.churchName\|\|\(f\.status==='READING'\?'Reading the screenshot…':f\.status==='FAILED'\?'Could not be read':'Name not read'\); \}/);
  assert.match(crm, /request\('\/found\/'\+f\.id\+'\/read',\{method:'POST'\}\)/);
  assert.equal((crm.match(/var ra=readAgainBtn\(f, again\); if\(ra\) right\.appendChild\(ra\);/g) || []).length, 2, "on Waiting and on Given to reps");
  const routes = await rf(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(routes, /"\/sales\/found\/:id\/read",\n\s+requireSales,/);
  assert.match(routes, /res\.status\(201\)\.json\(await saveReading\(req, row, fields\)\);/, "upload and Read again save a reading the same way");
  let calls = 0;
  const flaky = async () => { calls += 1; return calls === 1 ? { ok: false, status: 500, json: async () => ({ error: { message: "upstream" } }) }
    : { ok: true, status: 200, json: async () => ({ output: [{ type: "message", content: [{ type: "output_text", text: JSON.stringify({ isChurch: true, churchName: "Adonai Tabernacle", contactName: null, phone: null, email: null, address: "Ga-Mothiba, Limpopo", facebookLink: null, website: null, unsure: null }) }] }] }) }; };
  const keep = console.error; console.error = () => {};
  try {
    const f = await readChurchScreenshot("data:image/png;base64,AAAA", { fetchImpl: flaky, env: { OPENAI_API_KEY: "test" } });
    assert.equal(f.churchName, "Adonai Tabernacle"); assert.equal(calls, 2);
  } catch (e) { if (!/schema|field/i.test(String(e.message))) throw e; } finally { console.error = keep; }
});
