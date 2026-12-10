import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-11-16: "in portal admin please make sure graphs and bars are consistent". One look for the church
// portal's charts, the same as the owner and CRM pages.
const read = (p) => readFile(new URL(`../public/admin/${p}`, import.meta.url), "utf8");
const [css, sunset, reports] = await Promise.all([read("beta-sunset.css"), read("beta-sunset.js"), read("beta-reports.js")]);

test("church portal graphs are lines that fill their tile, never columns (founder 2026-12-10)", async () => {
  assert.ok(!/class="bars/.test(sunset), "no column chart left on the portal pages");
  assert.match(sunset, /function barsOf\(series, label, value, fmt\) \{\n\s+return lineChart\(/);
  assert.match(reports, /if \(spec\.bars\) \{ spec = Object\.assign\(\{\}, spec, \{ bars: false, stack: false/);
  assert.match(reports, /var H = printing \? base : Math\.max\(base, Math\.floor\(host\.clientHeight \|\| 0\)\);/);
  const rcss = await (await import("node:fs/promises")).readFile(new URL("../public/admin/beta-reports.css", import.meta.url), "utf8");
  assert.match(rcss, /\.card:has\(> \.rp-chart\)\{display:flex;flex-direction:column\}/);
});

test("report bars stand on the baseline, rounded at the top only", () => {
  assert.match(reports, /if \(!spec\.stack && y1 - y0 > 3\) node\('rect', \{[^}]*'pointer-events': 'none'/);
});

test("bars that compare amounts are 10px pills on the soft track, lead teal and the rest pale teal", () => {
  assert.match(css, /\.br-bars span\{height:10px!important;border-radius:999px!important/);
  assert.match(css, /\.br-bars \.out,\.br-key i\.out\{background:var\(--chart-data-mid,#9ED9CF\)!important\}/);
  assert.match(css, /\.rp-share \.t\{background:var\(--chart-fill,#F0F2F0\)!important\}/);
  assert.match(css, /\.rp-share > div:first-child \.t i\{background:var\(--chart-data,#09A895\)!important\}/);
});

test("progress to a target is the 8px segmented bar everywhere", () => {
  assert.match(css, /\.panel \.bricks:not\(\.wide\)\{height:8px!important\}/);
  assert.match(css, /\.money-progress__bar\{height:8px!important/);
});

// Founder 2026-11-16 ("Yes, match Home"): over time, a report's lead series is pale teal with only the latest period
// in teal; a chart of groups (ages) has no latest and stays teal.
test("report bars over time highlight only the latest period", () => {
  assert.match(reports, /var tone = !spec\.stack && spec\.titles && s\.color === '--chart-data' && i < labels\.length - 1 \? '--chart-data-mid' : s\.color;/);
  assert.equal((reports.match(/fill: css\(tone, /g) || []).length, 2);
});

test("comparisons are pies that fill their tile, never bars (founder 2026-12-10: \"replace all bars pie graphs\")", async () => {
  assert.match(reports, /function shares\(items, fmt, word\) \{ return pie\(items, fmt, word\); \}/);
  assert.match(reports, /pie\(p\.ages\.map\(/, "the ages are a pie");
  assert.ok(!/class="rp-funnel"/.test(reports), "the visitor steps are a pie");
  assert.match(reports, /var size = Math\.floor\(stack \? Math\.min\(W - 24, H - keyH\) : Math\.min\(H - 8, W \* 0\.5\)\)/, "the ring grows with its tile");
  assert.ok(!/class="br-bars"/.test(sunset), "the branch table has a small pie, not bars");
});

// Founder 2026-11-16: "these inconsistency in blocks, use our bigger blocks". A page's figures are the same block as
// its cards, and an overview's own buttons go on the header card like every other page's.
test("figure tiles are the bigger card block, and overview buttons dock on the header card", () => {
  assert.match(css, /\.panel \.ov-tile\{border:0!important;border-radius:22px!important;box-shadow:var\(--shadow\)!important;padding:16px 18px!important/);
  assert.match(css, /\.panel \.ov-tiles\{gap:14px!important/);
  assert.match(css, /\.sunset-page-head:has\(> \.acts\.hd-docked\)\{display:none!important\}/);
  assert.match(sunset, /if \(!r\) r = \$\$\(':scope > \.sunset-overview > \.sunset-page-head > \.acts', panel\)/);
  assert.match(sunset, /\$\$\('button, a\.btn, a\.chip', rowA\)/);
});

// Founder 2026-11-16, pointing at Home ("this design remains best", then choosing "Home, top to bottom"): Finance
// Overview, Attendance and Members are laid out like Home: three tall blocks (title, corner button, one large figure,
// rows), then the wide graph card with its figures inside and a side block. No separate row of figure tiles.
test("overview pages follow Home: three tall blocks, then the wide graph with its figures inside", () => {
  assert.match(sunset, /function bigCard\(title, big, line, rowsHtml, attr\) \{/);
  assert.match(sunset, /function figKpis\(items\) \{ return '<div class="kpis"/);
  assert.equal((sunset.match(/\n      bigCard\('/g) || []).length, 8);
  assert.equal((sunset.match(/\n      fig(Tiles|Blocks)\(\[/g) || []).length, 0);
  for (const piece of ["bigCard('Given in ' + monthName()", "bigCard('Paid out to the bank'", "bigCard('Recurring'", "bigCard('Last Sunday'", "bigCard('Kids in rooms'", "bigCard('Members'", "bigCard('Visitors this month'", "'Waiting to be counted'", "'Average gift'", "'Households'", "'Children'", "'Average a Sunday'"]) assert.ok(sunset.includes(piece), piece);
  assert.equal((sunset.match(/card\('', '(Giving by week|Sunday attendance)', [^\n]*figKpis\(\[/g) || []).length, 2);
  assert.match(css, /\.close-num b\{white-space:nowrap\}/);
});
