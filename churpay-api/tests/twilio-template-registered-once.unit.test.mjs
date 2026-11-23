// 2026-11-23: Twilio listed 94 template registrations and only 3 had a name. The registering script passed the name as
// friendlyName, which Twilio's create ignores, so a later run could not find what it had already registered and made
// each missing template again.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const src = fs.readFileSync(new URL("../scripts/setup-twilio-content-templates.mjs", import.meta.url), "utf8");

test("a new registration is named in Twilio's own spelling", () => {
  assert.match(src, /friendly_name: contentFriendlyName\(templateKey\),/);
  assert.doesNotMatch(src, /\n\s+friendlyName: contentFriendlyName\(templateKey\),/);
});

test("an unnamed registration is found again by its words, so it is not registered twice", () => {
  const fnSrc = src.slice(src.indexOf("const wordsOf ="), src.indexOf("async function", src.indexOf("function findReusableContent")));
  const findReusableContent = new Function(fnSrc + "; return findReusableContent;")();
  const named = new Map([["churpay_event_invite_20261020", { sid: "HXnamed", friendlyName: "churpay_event_invite_20261020", dateCreated: "2026-10-20" }]]);
  named.everything = [
    { sid: "HXold", friendlyName: "", dateCreated: "2026-11-01", types: { "twilio/text": { body: "Hi {{firstName}}, thank you." } } },
    { sid: "HXnew", friendlyName: "", dateCreated: "2026-11-23", types: { "twilio/text": { body: "Hi {{firstName}}, thank you." } } },
    { sid: "HXother", friendlyName: "", dateCreated: "2026-11-23", types: { "twilio/text": { body: "Something else." } } },
  ];
  assert.equal(findReusableContent(named, "churpay_visitor_thanks_warm", "Hi {{firstName}}, thank you.").sid, "HXnew"); // the newest with these words
  assert.equal(findReusableContent(named, "churpay_event_invite", "no such words").sid, "HXnamed"); // a named one is still found by name
  assert.equal(findReusableContent(named, "churpay_brand_new", "Never registered."), null);
  assert.equal(findReusableContent(named, "churpay_brand_new", ""), null); // no words given: nothing matches by accident
});
