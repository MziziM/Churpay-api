// Founder 2026-11-26: "ui/ux please lock it so that you dont just change it". The church calendar's form, in the
// portal and in the app, as he saw and accepted it that day (CHURPAY_UI_UX_LOCK.md, tag lock-2026-11-26-ui).
// If this fails, the look was changed: put it back, or change it only on the founder's own ask, shown first.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const page = read("public/admin/beta-calendar.js");
const css = read("public/admin/beta-sunset.css");
const screen = read("../src/screens/CalendarScreen.js");
const lock = read("../CHURPAY_UI_UX_LOCK.md");

test("the lock is written down", () => {
  assert.match(lock, /### Every surface, as it stands \(LOCKED 2026-11-26, tag lock-2026-11-26-ui\)/);
  assert.match(lock, /### Church calendar, portal and app \(LOCKED 2026-11-26/);
});

test("portal: opens on Month, and Month is Coming up, the month beside the day, then the three cards", () => {
  assert.match(page, /\? v : 'month'; \} catch \(e\) \{ return 'month'; \}/);
  assert.match(page, /state\.view === 'month' \? up \+ grid \+ cards : up \+ cards \+ grid/);
  assert.match(page, /var cards = '<div class="nv-grid hy">' \+ focus \+ year \+ times \+ '<\/div>';/);
  assert.match(page, /grid = '<div class="cal-m">' \+ monthCard \+ dayCard \+ '<\/div>';/);
  assert.match(page, /\[\['year', 'Year'\], \['month', 'Month'\], \['week', 'Week'\]\]/);
});

test("portal: Coming up is at most 8 tiles, a poster or our own drawing, never a coloured tile", () => {
  assert.match(page, /it\.status !== 'CANCELLED'; \}\)\.slice\(0, 8\);/);
  assert.match(page, /\(it\.imageUrl \? '<img src="' \+ esc\(it\.imageUrl\) \+ '" alt="" loading="lazy">' : '<span class="cal-poster-illo">' \+ svg\(itemIllo\(it\)\) \+ '<\/span>'\)/);
  assert.match(css, /\.cal-poster img\{width:150px;height:190px;border-radius:14px;object-fit:cover;/);
  assert.match(css, /\.cal-poster-illo\{width:150px;height:190px;border-radius:14px;background:var\(--card\);/);
});

test("portal: the month is Monday first, with a teal mark, today outlined and the picked day filled", () => {
  assert.match(page, /\['M', 'T', 'W', 'T', 'F', 'S', 'S'\]/);
  assert.match(css, /\.cal-m\{display:grid;grid-template-columns:minmax\(0,400px\) minmax\(0,1fr\);gap:14px;/);
  assert.match(css, /\.cal-day\.has span:after\{background:var\(--teal\)\}/);
  assert.match(css, /\.cal-day\.today span\{box-shadow:inset 0 0 0 1px var\(--ink\);font-weight:600\}/);
  assert.match(css, /\.cal-day\.on span\{background:var\(--ink\);color:var\(--card\);font-weight:600;box-shadow:none\}/);
});

test("portal: a row's picture is the poster, else its drawing; rows open what they are", () => {
  assert.match(page, /\(pic \? '<img class="ph" src="' \+ esc\(pic\) \+ '" alt="" loading="lazy">' : svg\(itemIllo\(it\)\)\)/);
  assert.match(page, /it\.activityId \? ' data-cal-activity="' \+ it\.activityId \+ '"' : opensService\(it\) \? ' data-cal-service="' \+ it\.serviceId \+ '"' : ''/);
  assert.match(page, /<b>Poster for all services<\/b><small>' \+ \(allPoster \? 'Every service' : 'None yet'\) \+ '<\/small><\/span>' \+ stw\(allPoster \? 'ok' : 'off', allPoster \? 'Running' : 'None'\)/);
});

test("app: What's on is Month and List; Month is Coming up, the month, the day picked", () => {
  assert.match(screen, /options=\{\[\{ value: "month", label: t\("Month"\) \}, \{ value: "list", label: t\("List"\) \}\]\}/);
  assert.match(screen, /const \[view, setView\] = useState\("month"\);/);
  assert.match(screen, /<NL\.Label>\{t\("Coming up"\)\}<\/NL\.Label>/);
  assert.match(screen, /style=\{\{ width: nls\(150\), height: nls\(190\), borderRadius: nls\(14\), backgroundColor: NLC\.soft \}\} resizeMode="cover"/);
  assert.match(screen, /<NL\.Drawing id=\{item\.illo \|\| KIND_ICON\[item\.kind\] \|\| "ob-cal"\} width=\{nls\(96\)\} paper=\{NLC\.soft\} \/>/);
  assert.match(screen, /const WEEKDAYS = \["M", "T", "W", "T", "F", "S", "S"\];/);
  assert.match(screen, /backgroundColor: has \? \(on \? NLC\.white : NLC\.teal\) : "transparent"/);
  assert.match(screen, /t\("Nothing on this day"\)/);
});
