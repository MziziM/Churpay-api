import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const GIVE_HTML = fs.readFileSync(path.resolve(HERE, "../public/give.html"), "utf8");

test("public giving identifies the Churpay fee without implying provider fees are included", () => {
  assert.match(GIVE_HTML, /Churpay platform fee/);
  assert.match(GIVE_HTML, /Payment-provider fees are separate/);
  assert.doesNotMatch(GIVE_HTML, /<li><span>Processing fee<\/span>/);
});

test("public giving leaves the one-time payment choice to Paystack", () => {
  assert.match(GIVE_HTML, /methodSelect\.value = "paystack"/);
  assert.doesNotMatch(GIVE_HTML, /methodSelect\.value = preferredMethod/);
  assert.match(GIVE_HTML, /class="field payment-method-field"/);
});

test("public giving keeps PayShap disabled until a provider reports it available", () => {
  assert.match(GIVE_HTML, /<option value="payshap" disabled>PayShap \(coming soon\)<\/option>/);
  assert.match(GIVE_HTML, /byKey\.payshap && byKey\.payshap\.available/);
});

test("public giving prevents unintended iOS input and keypad zoom", () => {
  assert.match(GIVE_HTML, /font-size: 16px !important;/);
  assert.match(GIVE_HTML, /touch-action: manipulation;/);
  assert.match(
    GIVE_HTML,
    /\.native-amount-input \{[\s\S]*?font-size: 16px;[\s\S]*?line-height: 16px;/
  );
  assert.doesNotMatch(GIVE_HTML, /maximum-scale=1|user-scalable=no/);
});
