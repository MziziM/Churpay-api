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
