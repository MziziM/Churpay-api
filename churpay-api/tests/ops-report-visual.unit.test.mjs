import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://localhost/unused";
const { renderReportVisual } = await import("../src/ops-reports.js");

// Founder 2026-11-16: owner report emails are visual (tiles, bars, rows), not lines of text.
const sample = [
  { type: "tiles", items: [{ label: "Given", value: "R7 766,80", sub: "Up 88% on last week" }, { label: "Open errors", value: "2", tone: "bad" }] },
  { type: "rows", items: [["Biggest win", "first gifts"]] },
  { type: "bars", title: "By church", items: [{ label: "A", value: "R10,00", pct: 100 }, { label: "B", value: "R1,00", pct: 10 }] },
  { type: "split", title: "Card and cash", items: [{ label: "Card", value: "R9,00", pct: 90 }, { label: "Cash", value: "R1,00", pct: 10 }] },
  { type: "list", title: "Waiting for you", items: ["Approve a church"], tone: "bad" },
];

test("visual report is email-safe tables with no svg or script", () => {
  const html = renderReportVisual(sample);
  assert.match(html, /<table/);
  assert.doesNotMatch(html, /<svg|<script|<style|class="[^"]*flex/i);
  for (const t of ["R7 766,80", "Biggest win", "By church", "Card and cash", "Waiting for you", "Approve a church"]) assert.ok(html.includes(t), t);
  assert.ok(html.includes("#B3261E"), "red only for problems");
});

test("visual report escapes text", () => {
  const html = renderReportVisual([{ type: "rows", items: [["<b>x</b>", "a & b"]] }]);
  assert.ok(!html.includes("<b>x</b>"));
  assert.ok(html.includes("&amp;"));
});

test("all three reports send the visual and keep every line in plain text", async () => {
  const src = await readFile(new URL("../src/ops-reports.js", import.meta.url), "utf8");
  assert.match(src, /extraHtml: report\.visual \? renderReportVisual\(report\.visual\)/);
  assert.match(src, /extraText: report\.visual \? \[\.\.\.report\.facts/);
  assert.equal((src.match(/\bvisual[,:]/g) || []).length >= 3, true);
});

// Founder 2026-11-16: "it is narrow instead of being wide". Reports use a 760 card with four tiles across;
// phones fold the tiles to two across. Since 2026-11-17 ("make all the emails wide") every email is 760.
test("report emails are wide, and so is every other email", async () => {
  const { buildBrandedInfoEmail } = await import("../src/email-branding.js");
  const wide = buildBrandedInfoEmail({ headline: "x", intro: "y", extraHtml: renderReportVisual(sample), wide: true }).html;
  assert.ok(wide.includes('width="760"') && !wide.includes('width="560"'));
  assert.ok(wide.includes('class="email-tile" width="25%"'));
  assert.match(wide, /max-width: 620px\) \{\s*\.email-tile \{ display: inline-block/);
  const normal = buildBrandedInfoEmail({ headline: "x", intro: "y" }).html;
  assert.ok(normal.includes('width="760"') && !normal.includes('width="560"'));
  const { buildBrandedCodeEmail, buildRatingAskEmail } = await import("../src/email-branding.js");
  assert.ok(buildBrandedCodeEmail({ code: "123456" }).html.includes('width="760"'));
  assert.ok(buildRatingAskEmail({}).html.includes('max-width:760px'));
  const ticket = await readFile(new URL("../src/ticket-email.js", import.meta.url), "utf8");
  assert.match(ticket, /style="max-width:760px;">/);
  const src = await readFile(new URL("../src/ops-reports.js", import.meta.url), "utf8");
  assert.match(src, /wide: !!report\.visual/);
});

// Founder 2026-11-17: Huawei AppGallery approved the app; "add to emails too and on home screen".
test("the app's three stores are in the email and on the website's home page", async () => {
  const { buildRatingAskEmail } = await import("../src/email-branding.js");
  const html = buildRatingAskEmail({}).html;
  for (const link of ["https://apps.apple.com/app/id6759453825", "https://play.google.com/store/apps/details?id=com.churgroup.churpaydemo", "https://appgallery.huawei.com/app/C119698985"]) assert.ok(html.includes(link), link);
  assert.match(html, /store-appgallery\.png\?v=20261117b" alt="Explore it on AppGallery"/);
  // the badges are the brand black (#121514) since 2026-11-17 ("Yes, make them black"); a new stamp so mail apps fetch them again
  assert.equal((html.match(/store-[a-z-]+\.png\?v=20261117b/g) || []).length, 3);
  await readFile(new URL("../public/assets/brand/store-appgallery.png", import.meta.url));
  const links = await readFile(new URL("../../churpay-site/src/components/AppLinks.astro", import.meta.url), "utf8");
  assert.match(links, /const huawei = 'https:\/\/appgallery\.huawei\.com\/app\/C119698985';/);
  const home = await readFile(new URL("../../churpay-site/src/pages/index.astro", import.meta.url), "utf8");
  assert.match(home, /<div class="app-stores"><AppLinks \/><\/div>/);
});
