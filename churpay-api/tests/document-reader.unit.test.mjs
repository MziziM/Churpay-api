// Reading receipts and supplier invoices (finance gaps step 5, founder 2026-11-10: CHUR AI's service, one CHUR AI use
// per read). The request shape, the checks on what comes back, and the wiring. No real call is made here.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fieldsFromDocument, documentInput, readFinanceDocument } from "../src/document-reader.js";

test("what is read is checked before it reaches the form", () => {
  const f = fieldsFromDocument({ isFinanceDocument: true, supplierName: "City Power", documentNumber: "INV 2231", date: "2026-10-31", dueDate: "2026-11-14", total: "1 250,50", vat: 163.11, vatNumber: "4123456789", currency: "ZAR", category: "Electricity", description: "October electricity", unsure: null });
  assert.equal(f.total, 1250.5, "a comma is the cents");
  assert.equal(f.vat, 163.11);
  assert.equal(f.date, "2026-10-31");
  assert.equal(f.dueDate, "2026-11-14");
  assert.deepEqual(f.notes, []);
  const bad = fieldsFromDocument({ isFinanceDocument: true, supplierName: "null", documentNumber: null, date: "2026-02-31", dueDate: "2026-01-01", total: 100, vat: 150, vatNumber: null, currency: "USD", category: null, description: null, unsure: "The total is smudged." });
  assert.equal(bad.supplierName, null);
  assert.equal(bad.date, null, "not a real day");
  assert.equal(bad.vat, null, "VAT cannot be more than the total");
  assert.match(bad.notes.join(" "), /The total is smudged\..*not less than the total.*USD, not rand/);
  assert.equal(fieldsFromDocument(null), null);
});

test("a PDF goes as a file, a photo as an image; other files are refused", () => {
  assert.equal(documentInput({ name: "inv.pdf", data: "data:application/pdf;base64,JVBERi0=" }).type, "input_file");
  assert.equal(documentInput({ data: "data:image/jpeg;base64,/9j/4A==" }).type, "input_image");
  assert.throws(() => documentInput({ data: "data:text/plain;base64,aGk=" }), /Only a PDF or a photo/);
  assert.throws(() => documentInput({ data: "nope" }), /Attach the receipt or invoice/);
  assert.throws(() => documentInput({ data: "data:image/png;base64," + "A".repeat(12 * 1024 * 1024) }), /too big/);
});

test("the request asks for the fixed shape, stores nothing, and says it is CHUR AI", async () => {
  let sent = null;
  const fetchImpl = async (url, init) => {
    sent = { url, body: JSON.parse(init.body) };
    return { ok: true, json: async () => ({ model: "gpt-test", usage: { input_tokens: 900, output_tokens: 80, total_tokens: 980 }, output: [{ type: "message", content: [{ type: "output_text", text: JSON.stringify({ isFinanceDocument: true, supplierName: "Music World", documentNumber: "INV-1042", date: "2026-11-02", dueDate: null, total: 18500, vat: 2413.04, vatNumber: null, currency: "ZAR", category: "Sound equipment", description: "Mixer", unsure: null }) }] }] }) };
  };
  const r = await readFinanceDocument({ name: "inv.pdf", data: "data:application/pdf;base64,JVBERi0=" }, { fetchImpl, env: { OPENAI_API_KEY: "test" }, kind: "INVOICE" });
  assert.equal(sent.url, "https://api.openai.com/v1/responses");
  assert.equal(sent.body.store, false);
  assert.equal(sent.body.text.format.strict, true);
  assert.equal(sent.body.metadata.surface, "document_reader");
  assert.equal(sent.body.input[0].content[1].type, "input_file");
  assert.match(sent.body.input[0].content[0].text, /supplier's invoice/);
  assert.equal(r.fields.documentNumber, "INV-1042");
  assert.equal(r.usage.total_tokens, 980);
  await assert.rejects(readFinanceDocument({ data: "data:image/png;base64,AA==" }, { fetchImpl, env: {} }), /not set up on the server/);
});

test("wiring: the route counts a CHUR AI use, the portal fills the forms", async () => {
  const read = (rel) => readFile(new URL("../" + rel, import.meta.url), "utf8");
  const router = await read("src/routes.finance-close.js");
  assert.match(router, /r\.post\("\/admin\/finance\/read-document"/);
  assert.match(router, /if \(allowance\?\.capped\)/, "the monthly CHUR AI limit applies");
  assert.match(router, /await recordChurAiUsage\(/, "every read is one use");
  const app = await read("public/admin/beta-app.js");
  assert.match(app, /actions:\['recordExpense','readReceipt'\]/);
  assert.match(app, /pendingReadReceipt = \{ fileName:fileName/);
  const pu = await read("public/admin/beta-purchase.js");
  assert.match(pu, /data-pu-readinv/);
});
