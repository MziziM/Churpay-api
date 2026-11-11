import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const sunset = await read("../public/admin/beta-sunset.js");
const plans = await read("../public/admin/beta-plans.js");
const beta = (await read("../public/admin/beta.html")) + (await read("../public/admin/beta-app.js"));
const calendar = await read("../src/church-calendar.js");
const payments = await read("../src/routes.payments.js");
const publicRoutes = await read("../src/routes.public.js");
// The pastors app translates its words (2026-09-28, t()/tk() from src/lib/i18n). Read it with the wrappers
// peeled off, so these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const pastor = untranslated(await read("../../src/screens/PastorScreens.js"));
const loginPrefs = await read("../../src/lib/loginPrefs.js");
const loginHome = await read("../../src/screens/LoginHomeScreen.js");
const sunsetUi = await read("../../src/components/ui/sunset.js");

test("Church Life keeps the lock's pills and folds the other beta pages into page pills", () => {
  for (const key of ["attendance", "services", "check-in", "children", "care", "groups", "volunteers"]) assert.match(sunset, new RegExp(`\\['${key}', '`));
  assert.match(sunset, /\['volunteers', 'Serving'/);
  assert.match(sunset, /\['planning', 'Service plans'\]/);
  assert.match(sunset, /function placeSubnav\(\)/);
  assert.match(sunset, /chip: 'Service plan', go: \['life', 'Service plans'\]/);
  assert.doesNotMatch(sunset, /check-in opens 08:15/);
  assert.match(sunset, /Cash count · recorder \+ witness/);
  assert.match(sunset, /\/api\/admin\/children\/rooms/);
});

test("Service plans page is the sunset module and the pastors app reads the running order", () => {
  assert.match(beta, /window\.ChurpaySunsetPlans\.render\(card/);
  assert.match(beta, /beta-plans\.js/);
  assert.match(plans, /\/api\/admin\/planning\/services\/' \+ state\.serviceId, \{ method: 'PUT'/);
  assert.match(plans, /Save as template/);
  assert.match(pastor, /getChurchLifeServicePlan\(thisSunday\.id\)/);
  assert.match(pastor, /<PMon>Running order<\/PMon>/);
  assert.match(beta, /title:'Follow-ups'/);
});

test("services show local times, the nearest service is live, and calendar services stop at the horizon", () => {
  assert.match(beta, /if\(rawMatch && !\/\(\?:Z\|\[\+-\]\\d\{2\}:\?\\d\{2\}\)\$\/i\.test\(raw\)\) return rawMatch\[1\];/);
  assert.match(beta, /function sortServicesNearestFirst\(rows\)/);
  assert.match(payments, /\(s\.service_date >= current_date\) desc,/);
  assert.match(calendar, /SERVICE_HORIZON_DAYS = 120/);
  assert.match(calendar, /to: capHorizon\(row\.recurrence_until \|\| row\.starts_on\)/);
  assert.match(beta, /function parentDeliveryReason\(row\)/);
});

test("Find church is not a login shortcut and church logos appear where the lock has a slot", () => {
  assert.doesNotMatch(loginPrefs, /key: "find"/);
  assert.match(loginPrefs, /DEFAULT_SHORTCUTS = \["give", "scan", "apologies", "checkin", "prayer"\]/);
  assert.match(loginHome, /logoUri=\{church\.logoUrl\}/); // new look 2026-11-11: the logo sits on the church top, as on Home
  assert.match(sunsetUi, /image \? \(\s*<Image source=\{\{ uri: image \}\}/); // new look 2026-11-11: the photo in a row
  assert.match(publicRoutes, /nullif\(trim\(coalesce\(logo_url, ''\)\), ''\) as "logoUrl"/);
});
