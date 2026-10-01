import assert from "node:assert/strict";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://test:test@127.0.0.1:5432/churpay_test";
const { cleanFigures, factLines, printHtml, monthLabel } = await import("../src/month-summary.js");

test("month summary keeps only numbers and short labels from what the portal sends", () => {
  const f = cleanFigures({ giving: { gross: "39075", gifts: 20.7 }, byFund: Array.from({ length: 20 }, (_, i) => ({ name: `<b>Fund ${i}</b>`, gross: i })), extra: "ignored" });
  assert.equal(f.giving.gross, 39075);
  assert.equal(f.giving.gifts, 20);
  assert.equal(f.byFund.length, 12);
  assert.equal(f.extra, undefined);
});

test("CHUR AI is told the liabilities total is for all of them, not the overdue ones", () => {
  const lines = factLines(cleanFigures({ liabilities: { outstanding: 963100, overdue: 3 } }));
  assert.match(lines, /total still owed on ALL of them R 963 100,00; 3 of them are overdue \(the overdue amount is not known\)/);
});

test("the printed page escapes names and keeps amounts on one line", () => {
  const html = printHtml({ church: { name: "<script>x</script> Church" }, month: "2026-09", figures: cleanFigures({}), summary: "## The month in brief\nR 963 100,00 is owed.\n## Worth a look\n- Nothing", createdAt: null, createdBy: null });
  assert.doesNotMatch(html, /<script>x<\/script>/);
  assert.match(html, /R 963 100,00 is owed/);
  assert.equal(monthLabel("2026-09"), "September 2026");
});
