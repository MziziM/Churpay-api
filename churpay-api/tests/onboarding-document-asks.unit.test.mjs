import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  ASK_DOCUMENTS, askCatalogue, askEmailParts, askLink, askWhatsappUrl, openLinkToken, sealLinkToken, whatsappDigits, documentKey, hashToken, newLinkToken, readAsk, readUpload, tokenLooksRight,
} from "../src/onboarding-document-asks.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");

// Founder 2026-11-20: "i want automated messages to send churches if documents are not okay and the email should have a
// link for them to update what is needed ... also in support".
test("every sign-up document has ready-made reasons and Something else", () => {
  const cat = askCatalogue();
  assert.deepEqual(cat.map((d) => d.type), ["cipc", "bank", "representative-id", "proof-of-address", "representative-authorization"]);
  for (const d of cat) {
    assert.ok(d.reasons.length >= 4, d.type);
    assert.equal(d.reasons.at(-1).code, "OTHER");
  }
  assert.equal(documentKey("authorization"), "representative-authorization");
  assert.equal(documentKey("logo"), null);
});

test("an ask needs a known document and a reason; Something else needs the words", () => {
  assert.ok(readAsk({}).error);
  assert.ok(readAsk({ documentType: "logo", reasonCode: "UNCLEAR" }).error);
  assert.ok(readAsk({ documentType: "bank", reasonCode: "NOPE" }).error);
  assert.ok(readAsk({ documentType: "bank", reasonCode: "OTHER" }).error);
  assert.deepEqual(readAsk({ documentType: "bank", reasonCode: "OTHER", note: "  It is a till slip. " }).items, [
    { documentType: "bank", reasonCode: "OTHER", reason: "It is a till slip.", note: "" },
  ]);
  const two = readAsk({ items: [{ documentType: "bank", reasonCode: "TOO_OLD", note: "Dated March." }, { documentType: "cipc", reasonCode: "UNCLEAR" }] });
  assert.equal(two.items.length, 2);
  assert.equal(two.items[0].reason, "The proof is older than three months.");
  assert.ok(readAsk({ items: [{ documentType: "bank", reasonCode: "TOO_OLD" }, { documentType: "bank", reasonCode: "UNCLEAR" }] }).error);
});

test("the link is unguessable and only its hash is kept", () => {
  const a = newLinkToken();
  const b = newLinkToken();
  assert.notEqual(a.token, b.token);
  assert.ok(tokenLooksRight(a.token));
  assert.equal(a.tokenHash, hashToken(a.token));
  assert.ok(!tokenLooksRight("short"));
  assert.equal(askLink("https://api.churpay.com/", "abc"), "https://api.churpay.com/f/d/abc");
  const routes = read("src/routes.onboarding-document-asks.js");
  assert.match(routes, /token_hash = \$1/);
  assert.doesNotMatch(routes, /insert into church_onboarding_document_asks[^;]*\btoken\b[^_]/);
});

test("the church's file must be what it says it is", () => {
  const pdf = Buffer.from("%PDF-1.4 hello").toString("base64");
  assert.equal(readUpload({ filename: "letter.pdf", mime: "application/pdf", base64: pdf }, "x").mime, "application/pdf");
  assert.ok(readUpload({ filename: "letter.pdf", mime: "application/pdf", base64: Buffer.from("MZ exe").toString("base64") }, "x").error);
  assert.ok(readUpload({ filename: "a.html", mime: "text/html", base64: pdf }, "x").error);
  assert.ok(readUpload({}, "x").error);
  assert.equal(readUpload({ filename: "../../etc/pass wd.pdf", mime: "application/pdf", base64: pdf }, "x").filename, "....etcpass wd.pdf");
});

test("the email names the document, the reason and the link", () => {
  const { items } = readAsk({ documentType: "bank", reasonCode: "WRONG_DOCUMENT" });
  const mail = askEmailParts({ churchName: "Faith Tabernacle", adminFullName: "Thabo Nkosi", items, link: "https://api.churpay.com/f/d/abc" });
  assert.match(mail.subject, /Proof of bank account/);
  assert.match(mail.intro, /Faith Tabernacle/);
  assert.equal(mail.details[0][0], ASK_DOCUMENTS.bank.label);
  assert.equal(mail.actionUrl, "https://api.churpay.com/f/d/abc");
});

test("owner and support can ask; the church's page sits where the servers already let it through", () => {
  const routes = read("src/routes.onboarding-document-asks.js");
  assert.match(routes, /router\.post\("\/church-onboarding\/:requestId\/document-asks", requireSuperAdmin/);
  assert.match(routes, /church_onboarding\.document_ask/);
  const index = read("src/index.js");
  assert.ok(index.indexOf('app.get("/f/d/:token"') > 0 && index.indexOf('app.get("/f/d/:token"') < index.indexOf('app.get("/f/:token"'));
  assert.match(read("deploy/nginx.churpay-api.conf"), /location \/f\/ \{/);
  assert.match(read("public/super/beta.html"), /'Not okay','doc-ask'/);
  assert.match(read("public/super/support-beta.html"), /'data-onb-action','doc-ask'/);
  // a sign-up with a document asked for again reads as waiting on the church in support
  assert.match(read("public/super/support-sunset.js"), /documentsWaiting\) > 0\) return 'needsinfo'/);
});

// Founder 2026-11-20: "add whatsapp message link too". The owner or support opens it and sends it themselves.
test("the same message opens in WhatsApp for the church's number", () => {
  assert.equal(whatsappDigits("082 555 0192"), "27825550192");
  assert.equal(whatsappDigits("+27 82 555 0192"), "27825550192");
  assert.equal(whatsappDigits("12345"), "");
  const { items } = readAsk({ documentType: "bank", reasonCode: "TOO_OLD" });
  const url = askWhatsappUrl({ phone: "0825550192", churchName: "Faith Tabernacle", adminFullName: "Thabo", items, link: "https://api.churpay.com/f/d/abc" });
  assert.ok(url.startsWith("https://wa.me/27825550192?text="));
  const text = decodeURIComponent(url.split("text=")[1]);
  assert.match(text, /Faith Tabernacle/);
  assert.match(text, /Proof of bank account: The proof is older than three months\./);
  assert.match(text, /https:\/\/api\.churpay\.com\/f\/d\/abc/);
  assert.equal(askWhatsappUrl({ phone: "", churchName: "x", items, link: "y" }), "");
  // the link is kept encrypted, never in the clear
  const routes = read("src/routes.onboarding-document-asks.js");
  assert.match(routes, /sealLinkToken\(token, linkSecret\(\)\)/);
  const sealed = sealLinkToken("abc123", "secret-one");
  assert.ok(!sealed.includes("abc123"));
  assert.equal(openLinkToken(sealed, "secret-one"), "abc123");
  assert.equal(openLinkToken(sealed, "secret-two"), "");
  assert.equal(openLinkToken("rubbish", "secret-one"), "");
  assert.match(read("public/super/beta.html"), /ask\.whatsappUrl/);
  assert.match(read("public/super/support-beta.html"), /ask\.whatsappUrl/);
});
