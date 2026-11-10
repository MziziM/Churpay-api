// Reads a receipt or a supplier's invoice (finance gaps step 5, founder 2026-11-10: "CHUR AI's service", one CHUR AI
// use per read). A PDF or a photo goes to the model CHUR AI already uses (OpenAI Responses API, the same key, the same
// pattern as src/screenshot-reader.js) and comes back in a fixed shape. Nothing is saved here: the portal fills the
// form with what was read and the person checks it before saving.

const RESPONSES_URL = "https://api.openai.com/v1/responses";
const MODEL = () => String(process.env.DOCUMENT_READER_MODEL || process.env.CHUR_AI_MODEL || "gpt-5.6-luna").trim();

const SCHEMA = {
  type: "object",
  additionalProperties: false,
  required: ["isFinanceDocument", "supplierName", "documentNumber", "date", "dueDate", "total", "vat", "vatNumber", "currency", "category", "description", "unsure"],
  properties: {
    isFinanceDocument: { type: "boolean", description: "True when the picture or PDF is a receipt, till slip, tax invoice or invoice" },
    supplierName: { type: ["string", "null"], description: "The shop or company that issued it, as printed" },
    documentNumber: { type: ["string", "null"], description: "The invoice or receipt number; null on a till slip without one" },
    date: { type: ["string", "null"], description: "The invoice or receipt date as YYYY-MM-DD" },
    dueDate: { type: ["string", "null"], description: "The date payment is due as YYYY-MM-DD, only when printed" },
    total: { type: ["number", "null"], description: "The amount to pay, VAT included, in the document's currency" },
    vat: { type: ["number", "null"], description: "The VAT amount printed; 0 when it says no VAT; null when not shown" },
    vatNumber: { type: ["string", "null"], description: "The supplier's VAT registration number when printed" },
    currency: { type: ["string", "null"], description: "Three-letter currency code; ZAR for rand" },
    category: { type: ["string", "null"], description: "One short expense category a church would use, e.g. Electricity, Cleaning, Sound equipment, Catering, Fuel, Stationery" },
    description: { type: ["string", "null"], description: "A few words on what was bought" },
    unsure: { type: ["string", "null"], description: "One short sentence on anything that could not be read clearly, else null" },
  },
};
const PROMPT = "This is a receipt, till slip or supplier invoice that a church in South Africa paid or must pay. Read only what is printed: who issued it, its number, the date, the due date if printed, the total to pay including VAT, the VAT amount, the supplier's VAT number and what was bought. Amounts in South Africa often use a comma for cents (R1 250,50 is one thousand two hundred and fifty rand fifty) and spaces between thousands. Never guess or invent a value; use null when it is not shown. Give dates as YYYY-MM-DD.";

export const READER_MAX_BYTES = 8 * 1024 * 1024;

export function documentReaderConfigured(env = process.env) { return Boolean(String(env.OPENAI_API_KEY || "").trim()); }

function outputText(data) {
  return (Array.isArray(data?.output) ? data.output : [])
    .filter((o) => o?.type === "message" && Array.isArray(o.content))
    .flatMap((o) => o.content).filter((c) => c?.type === "output_text" && typeof c.text === "string").map((c) => c.text).join("").trim();
}

const isoDay = (v) => {
  const s = typeof v === "string" ? v.trim().slice(0, 10) : "";
  if (!/^\d{4}-\d{2}-\d{2}$/.test(s)) return null;
  const d = new Date(`${s}T00:00:00Z`);
  return Number.isFinite(d.getTime()) && d.toISOString().slice(0, 10) === s ? s : null;
};
const amount = (v) => {
  const n = typeof v === "number" ? v : Number(String(v ?? "").replace(/[^\d.,-]/g, "").replace(/\s/g, "").replace(/,(\d{2})$/, ".$1").replace(/,/g, ""));
  return Number.isFinite(n) && n >= 0 && n < 100000000 ? Math.round(n * 100) / 100 : null;
};

/** What the reader answered → the fields a form uses; checks that the numbers make sense. */
export function fieldsFromDocument(r) {
  if (!r || typeof r !== "object") return null;
  const text = (v, max) => (typeof v === "string" && v.trim() && !/^(null|n\/a|none|not shown)$/i.test(v.trim()) ? v.trim().slice(0, max) : null);
  const total = amount(r.total);
  let vat = amount(r.vat);
  const notes = [];
  if (vat != null && total != null && vat >= total) { vat = null; notes.push("The VAT read was not less than the total, so it was left out."); }
  const date = isoDay(r.date);
  let dueDate = isoDay(r.dueDate);
  if (dueDate && date && dueDate < date) { dueDate = null; notes.push("The due date read was before the invoice date, so it was left out."); }
  const currency = (text(r.currency, 3) || "ZAR").toUpperCase();
  if (currency !== "ZAR") notes.push(`This document is in ${currency}, not rand. Check the amount before saving.`);
  const unsure = text(r.unsure, 300);
  if (unsure) notes.unshift(unsure);
  return {
    isFinanceDocument: r.isFinanceDocument !== false,
    supplierName: text(r.supplierName, 160),
    documentNumber: text(r.documentNumber, 60),
    date,
    dueDate,
    total,
    vat,
    vatNumber: text(r.vatNumber, 30),
    currency,
    category: text(r.category, 80),
    description: text(r.description, 200),
    notes,
  };
}

/** A file from the portal ({ name, type, data: data URL }) → what is printed on it. */
export async function readFinanceDocument(file, opts = {}) {
  for (let attempt = 1; ; attempt += 1) {
    try { return await readOnce(file, opts); }
    catch (err) {
      console.error(`[document-reader] attempt ${attempt}: ${err?.status || ""} ${err?.message || err}${err?.detail ? ` · ${String(err.detail).slice(0, 200)}` : ""}`);
      if (attempt >= 2 || !(err?.status >= 500 && err?.status !== 504)) throw err;
      await new Promise((r) => setTimeout(r, 1500));
    }
  }
}

export function documentInput(file) {
  const dataUrl = String(file?.data || "");
  const m = /^data:([^;,]+);base64,(.+)$/.exec(dataUrl);
  if (!m) throw Object.assign(new Error("Attach the receipt or invoice as a PDF or a photo."), { status: 422 });
  const mime = m[1].toLowerCase();
  const bytes = Math.floor((m[2].length * 3) / 4);
  if (bytes > READER_MAX_BYTES) throw Object.assign(new Error("That file is too big to read. Use a PDF or photo under 8 MB."), { status: 422 });
  if (mime === "application/pdf") return { type: "input_file", filename: String(file?.name || "document.pdf").slice(0, 120), file_data: dataUrl };
  if (/^image\/(png|jpe?g|webp|gif)$/.test(mime)) return { type: "input_image", image_url: dataUrl, detail: "high" };
  throw Object.assign(new Error("Only a PDF or a photo (JPG, PNG or WebP) can be read."), { status: 422 });
}

async function readOnce(file, { fetchImpl = fetch, env = process.env, identity = "churpay-church", kind = "RECEIPT" } = {}) {
  const key = String(env.OPENAI_API_KEY || "").trim();
  if (!key) throw Object.assign(new Error("Reading documents is not set up on the server. Type the numbers in."), { status: 503 });
  const input = documentInput(file);
  const controller = new AbortController(); const timer = setTimeout(() => controller.abort(), 60000);
  try {
    const res = await fetchImpl(RESPONSES_URL, {
      method: "POST",
      headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        model: MODEL(),
        input: [{ role: "user", content: [{ type: "input_text", text: PROMPT + (kind === "INVOICE" ? " It is a supplier's invoice." : "") }, input] }],
        text: { format: { type: "json_schema", name: "finance_document", schema: SCHEMA, strict: true } },
        reasoning: { effort: "low" },
        max_output_tokens: 900,
        store: false,
        safety_identifier: identity,
        metadata: { product: "chur_ai", surface: "document_reader" },
      }),
      signal: controller.signal,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw Object.assign(new Error(res.status === 429 ? "The reader is busy. Try again in a minute, or type the numbers in." : "The document could not be read right now. Type the numbers in."), { status: res.status === 429 ? 429 : 502, detail: data?.error?.message });
    let parsed = null;
    try { parsed = JSON.parse(outputText(data)); } catch { parsed = null; }
    const fields = fieldsFromDocument(parsed);
    if (!fields) throw Object.assign(new Error("Nothing could be read from that document. Type the numbers in."), { status: 422 });
    return { fields, model: data.model || MODEL(), usage: data.usage || null };
  } catch (err) {
    if (err?.name === "AbortError") throw Object.assign(new Error("Reading took too long. Try again, or type the numbers in."), { status: 504 });
    if (!err?.status) throw Object.assign(new Error("The document could not be read right now. Type the numbers in."), { status: 502, detail: String(err?.message || err) });
    throw err;
  } finally { clearTimeout(timer); }
}
