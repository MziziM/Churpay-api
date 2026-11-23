// Founder 2026-11-23: "i think on sign up we should add an option to tick chuch life only while the finances shows
// but not active until they want to use it".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("sign-up: a church that ticks Church Life only is asked nothing about a bank", () => {
  const pub = read("src/routes.public.js");
  assert.match(pub, /const churchLifeOnly = parseBool\(req\.body\?\.churchLifeOnly \?\? req\.body\?\.lifeOnly, false\) === true;/);
  assert.match(pub, /const paystackConnectRequested = churchLifeOnly\n      \? false\n      : parseBool\(/);
  // every bank rule hangs on paystackConnectRequested, so none applies
  for (const rule of ["if (paystackConnectRequested && !bankProofDocument)", "if (paystackConnectRequested && !bankProofFreshnessConfirmed)", "if (paystackConnectRequested && (!settlementBankName || !settlementAccountName || !settlementAccountNumber))"]) assert.ok(pub.includes(rule), rule);
  assert.match(pub, /if \(churchLifeOnly && hasOnboardingChurchLifeOnly\) \{/);
  assert.match(read("migrations/20261123_1000__onboarding_church_life_only.sql"), /add column if not exists church_life_only boolean not null default false/);
});

test("approval carries the choice onto the church", () => {
  const sup = read("src/routes.super.js");
  assert.match(sup, /select to_jsonb\(r\)->>'church_life_only' as v from church_onboarding_requests r where r\.id = \$1/);
  assert.match(sup, /jsonb_set\(coalesce\(admin_portal_settings, '\{\}'::jsonb\), '\{churchLifeOnly\}', 'true'::jsonb, true\)/);
});

test("the portal is told, and a church can end it but never put itself back", () => {
  const api = read("src/routes.payments.js");
  assert.match(api, /churchLifeOnly: settings\?\.churchLifeOnly === true,/);
  assert.match(api, /if \(toBoolean\(body\.churchLifeOnly\) === true && existing\?\.churchLifeOnly !== true\) return \{ error:/);
});

test("Finance shows one card with Switch on giving; Home leaves the money cards and bank reminders out", () => {
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /function givingOff\(\) \{ var ps = live\(\)\.portalSettings \|\| \{\}; ps = ps\.settings \|\| ps; return ps\.churchLifeOnly === true; \}/);
  assert.match(sunset, /<b>Giving is not switched on<\/b>/);
  assert.match(sunset, /data-giving-on>Switch on giving<\/button>/);
  assert.match(sunset, /else if \(givingOff\(\)\) MONEY_BLOCKS\.forEach\(function \(k\) \{ if \(k !== 'awaiting'\) delete blocks\[k\]; \}\);/);
  assert.match(sunset, /if \(pay\.connected === false && !givingOff\(\)\) items\.unshift/);
  assert.match(sunset, /items = items\.filter\(function \(i\) \{ return !\/funds\|paystack\|18a\/i\.test\(i\.title\); \}\);/);
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /\.panel\[data-panel="giving"\]\.giving-off > \*:not\(\.greet\):not\(\.giving-off-card\)\{display:none!important\}/);
  const app = read("public/admin/beta-app.js");
  assert.match(app, /apiRequest\('\/api\/admin\/portal-settings', \{ method:'PATCH', body:\{ churchLifeOnly:false \} \}\)/);
  assert.match(app, /jumpToSection\('admin', 'integrations'\);/);
});

test("the website's sign-up form has the tick, and with it on asks for and sends nothing about a bank", () => {
  const form = read("../churpay-site/src/components/Onboarding.astro");
  assert.match(form, /<input type="checkbox" name="churchLifeOnly" \/><span><b>Church Life only for now\.<\/b> No bank account is asked for\. You switch giving on later, in the portal\.<\/span>/);
  // the bank account, the funds, the proof of bank account and its tick belong to giving
  assert.equal((form.match(/ data-giving>/g) || []).length, 5);
  assert.match(form, /form\.querySelectorAll\('\[data-giving\] input, \[data-giving\] select'\)\.forEach\(\(el\) => \{ el\.required = !on && el\.dataset\.req === '1'; \}\);/);
  assert.match(form, /if \(lifeOnly\(\)\) return true; \/\/ no bank account to check/);
  assert.match(form, /churchLifeOnly: !giving, activatePayments: giving, paymentProvider: 'paystack', paystackConnectRequested: giving,/);
  assert.match(form, /\.\.\.\(giving \? \{ settlementBankName: /);
  assert.match(form, /filePayload\(lifeOnly\(\) \? null : fileOf\('bankProofDocument'\), 'Bank proof'\)/);
  // a draft that was saved with the tick on comes back with the bank parts put away
  assert.match(form, /if \(!only\) \{ applyLifeOnly\(\);/);
});
