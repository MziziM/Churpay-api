import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");

// Founder 2026-11-23: "i need a training manual for churches", then "do 2 and 3": a PDF to send, and the same PDF
// in the church portal under Admin › Support. Rebuild it from brand/documents/church-training-manual.src.html.
test("the church training manual is a PDF the portal opens from Admin › Support", () => {
  const pdf = fs.readFileSync(path.join(root, "public/assets/docs/church-training-manual.pdf"));
  assert.equal(pdf.subarray(0, 5).toString(), "%PDF-");
  assert.ok(pdf.length > 500000, "the manual carries its screenshots");
  const sunset = read("public/admin/beta-sunset.js");
  assert.ok(sunset.includes("row('ob-statement', 'Training manual', 'PDF · 36 slides', 'ok', 'Open', ' data-open-manual')"));
  assert.ok(sunset.includes("if (e.target.closest('[data-open-manual]')) { window.open('/assets/docs/church-training-manual.pdf', '_blank', 'noopener'); return; }"));
});
