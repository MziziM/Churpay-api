import assert from "node:assert/strict";
import test from "node:test";
import { buildBrandedInfoEmail, buildBrandedCodeEmail } from "../src/email-branding.js";

// 2026-11-11 (emails and documents demo 4M92D8877bLHY6hR7mrBEQ): every branded email is the wordmark above a white
// card with a hairline; in the card a Sunday objects drawing, the status as a small mono word, the headline, the words,
// hairline rows and one pill button; the footer under the card. The words are each caller's own.
test("branded emails wear the new look and keep their words", () => {
  const { html, text, subject } = buildBrandedInfoEmail({ subject: "Giving confirmed", headline: "Thank You for Giving", intro: "Hi Lerato, your gift has been received.", statusPill: "PAYMENT CONFIRMED", details: [["Amount", "R500,00"]], actionLabel: "View Giving History", actionUrl: "https://churpay.com/app" });
  assert.equal(subject, "Giving confirmed");
  assert.match(html, /background:#F4F5F3/);
  assert.match(html, /border:1px solid #E1E4E1;border-radius:22px/);
  assert.match(html, /assets\/brand\/email\/nl-heart\.png/);
  assert.match(html, /text-transform:uppercase;color:#5B6360;margin:0 0 8px;">PAYMENT CONFIRMED/);
  assert.match(html, /border-top:1px solid #E1E4E1;color:#5B6360;font-size:14px;width:38%/);
  assert.match(html, /display:inline-block;padding:14px 26px;background:#121514/);
  assert.match(text, /Hi Lerato, your gift has been received\./);
  const code = buildBrandedCodeEmail({ headline: "Verify Your Email", intro: "Use this code.", code: "482913", codeLabel: "Verification code" });
  assert.match(code.html, /4 8 2 9 1 3/);
  assert.match(code.html, /assets\/brand\/email\/nl-cert\.png/);
});
