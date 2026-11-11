import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";
import { buildBrandedInfoEmail } from "../src/email-branding.js";

// LOCK 2026-11-11 (founder: "Yes, do that"): the public pages and the emails in the new look, copied from the public
// pages demo BYrtXLFuHsi46SqeyeFgJq and the emails demo 4M92D8877bLHY6hR7mrBEQ. Tag lock-2026-11-11-newlook-public.
// See CHURPAY_UI_UX_LOCK.md › "Public pages and emails, new look". Change any of this only when the founder asks.
const pub = (p) => fs.readFileSync(new URL(`../public/${p}`, import.meta.url), "utf8");

test("church pages open with the church's own card (cover, logo, name, town), loaded before the page's script", () => {
  const js = pub("assets/newlook/church-card.js");
  assert.match(js, /window\.ChurpayChurchCard = \{ mount: mount \};/);
  assert.match(js, /fetch\(base \+ "\/visit"\)/);
  for (const page of ["check-in.html", "stream-checkin.html", "giving-link.html", "event-register.html"]) {
    const html = pub(page);
    const head = html.slice(0, html.indexOf("</head>"));
    assert.match(head, /<script src="\/assets\/newlook\/church-card\.js\?v=[0-9a-f]{12}"><\/script>/, `${page} loads the card script in <head>`);
    assert.match(html, /ChurpayChurchCard\.mount\(/, `${page} mounts the church card`);
  }
});

test("the shared look: paper, white cards with a hairline, teal choices, labels above fields, the one black button", () => {
  const css = pub("assets/newlook/public-pages.css");
  assert.match(css, /--bg:#F4F5F3;--card:#FFFFFF;--line:#E1E4E1;--ink:#121514/);
  assert.match(css, /\.chips input:checked\+span\{background:var\(--teal-soft\)!important;border-color:var\(--teal\)!important/);
  assert.match(css, /\.nl-church \.cov\{height:150px/);
  for (const page of ["check-in.html", "stream-checkin.html", "supplier.html", "proposal.html", "giving-link.html", "event-register.html"]) {
    assert.match(pub(page), /\/assets\/newlook\/public-pages\.css\?v=[0-9a-f]{12}/, `${page} uses the shared look`);
  }
});

test("the give page: the church card, the form in one white card, teal chosen, black Give; never the freeze", () => {
  const css = pub("assets/brand/give-sunset.css");
  assert.match(css, /#giveForm\{background:var\(--cp-surface\);border:1px solid var\(--cp-line\);border-radius:22px/);
  assert.match(css, /\.frequency-tab\.is-active\{background:var\(--cp-teal-soft\)!important/);
  assert.match(css, /\.btn,#payBtn,\.project-mode \.btn\{background:var\(--cp-action\)!important/);
  assert.match(pub("assets/brand/give-sunset.js"), /if \(sub\.textContent !== c\.welcomeLine\) sub\.textContent = c\.welcomeLine;/);
});

test("forms, order tracking and the rating page in the same look; the rating page shows numbered boxes", () => {
  assert.match(pub("forms.html"), /label\.fld input,label\.fld select,label\.fld textarea\{background:#fff;border:1\.5px solid var\(--cp-line\)/);
  assert.match(pub("order.html"), /\.card\{border-radius:22px;box-shadow:none;padding:20px\}/);
  const rate = pub("feedback.html");
  assert.match(rate, /<h1 id="title">How did <b>we do\?<\/b><\/h1>/);
  assert.match(rate, /'\" \/><span>' \+ i \+ '<\/span>'/);
});

test("emails: the wordmark above a white card, a drawing, the status as a word, hairline rows, one pill button", () => {
  const { html } = buildBrandedInfoEmail({ headline: "Thank You for Giving", intro: "Received.", statusPill: "PAYMENT CONFIRMED", details: [["Amount", "R500,00"]], actionLabel: "View", actionUrl: "https://churpay.com" });
  assert.match(html, /border:1px solid #E1E4E1;border-radius:22px/);
  assert.match(html, /assets\/brand\/email\/nl-heart\.png/);
  assert.match(html, /display:inline-block;padding:14px 26px;background:#121514/);
  assert.doesNotMatch(html, /IBM Plex Mono/);
});
