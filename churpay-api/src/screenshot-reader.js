// Reads a screenshot of a church's Facebook page into the CRM's fields (founder 2026-10-17: 'can we use screen shots
// to get church information from facebook'). The picture goes to the model CHUR AI already uses (OpenAI Responses API,
// the same key), which answers in a fixed shape; the rep checks every field in Found before the church moves on.
import { saPhone, areaFromAddress } from "./church-finder.js";
import { normalizeLink } from "./sales-lead-links.js";

const RESPONSES_URL = "https://api.openai.com/v1/responses";
const MODEL = () => String(process.env.FOUND_READER_MODEL || process.env.CHUR_AI_MODEL || "gpt-5.6-luna").trim();

const SCHEMA = {
  type: "object",
  additionalProperties: false,
  required: ["isChurch", "churchName", "phone", "email", "address", "facebookPage", "website", "unsure"],
  properties: {
    isChurch: { type: "boolean", description: "True when the screenshot shows a church, ministry or congregation" },
    churchName: { type: ["string", "null"], description: "The page or church name exactly as shown" },
    phone: { type: ["string", "null"], description: "A phone or WhatsApp number shown on the page" },
    email: { type: ["string", "null"] },
    address: { type: ["string", "null"], description: "The street address or area shown" },
    facebookPage: { type: ["string", "null"], description: "The page's Facebook username or address if visible, e.g. facebook.com/GraceChurch or @GraceChurch" },
    website: { type: ["string", "null"] },
    unsure: { type: ["string", "null"], description: "One short sentence on anything that could not be read clearly, else null" },
  },
};
const PROMPT = "This is a screenshot of a church's Facebook page, taken by a sales rep in South Africa. Read only what is visible on the page: the church's name, phone number, email, address, its Facebook page address or username, and website. Never guess or invent a value; use null when it is not shown. Phone numbers are South African.";

export function readerConfigured(env = process.env) { return Boolean(String(env.OPENAI_API_KEY || "").trim()); }

function outputText(data) {
  return (Array.isArray(data?.output) ? data.output : [])
    .filter((o) => o?.type === "message" && Array.isArray(o.content))
    .flatMap((o) => o.content).filter((c) => c?.type === "output_text" && typeof c.text === "string").map((c) => c.text).join("").trim();
}

/** What the reader answered → the CRM's fields. */
export function fieldsFromReading(r) {
  if (!r || typeof r !== "object") return null;
  const clean = (v, max) => (typeof v === "string" && v.trim() && !/^(null|n\/a|none|not shown)$/i.test(v.trim()) ? v.trim().slice(0, max) : null);
  const page = clean(r.facebookPage, 200);
  const fbLink = page ? normalizeLink(/facebook\.com|fb\.com/i.test(page) ? page : `facebook.com/${page.replace(/^@/, "").replace(/\s+/g, "")}`) : null;
  const site = clean(r.website, 200);
  const mail = clean(r.email, 200);
  return {
    isChurch: r.isChurch !== false,
    churchName: clean(r.churchName, 160),
    phone: r.phone ? saPhone(r.phone) : null,
    email: mail && /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(mail) ? mail.toLowerCase() : null,
    area: areaFromAddress(clean(r.address, 200)),
    link: fbLink,
    website: site ? normalizeLink(site) : null,
    note: clean(r.unsure, 300),
  };
}

/** A data URL of the screenshot → the church's fields, or an error the rep can read. */
export async function readChurchScreenshot(dataUrl, { fetchImpl = fetch, env = process.env, identity = "churpay-crm" } = {}) {
  const key = String(env.OPENAI_API_KEY || "").trim();
  if (!key) throw Object.assign(new Error("The screenshot reader is not set up on the server."), { status: 503 });
  const controller = new AbortController(); const timer = setTimeout(() => controller.abort(), 60000);
  try {
    const res = await fetchImpl(RESPONSES_URL, {
      method: "POST",
      headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        model: MODEL(),
        input: [{ role: "user", content: [{ type: "input_text", text: PROMPT }, { type: "input_image", image_url: dataUrl, detail: "high" }] }],
        text: { format: { type: "json_schema", name: "church_page", schema: SCHEMA, strict: true } },
        reasoning: { effort: "low" },
        max_output_tokens: 800,
        store: false,
        safety_identifier: identity,
        metadata: { product: "chur_ai", surface: "crm_found_screenshot" },
      }),
      signal: controller.signal,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw Object.assign(new Error(res.status === 429 ? "The screenshot reader is busy. Try again in a minute." : "The screenshot could not be read right now."), { status: res.status === 429 ? 429 : 502, detail: data?.error?.message });
    let parsed = null;
    try { parsed = JSON.parse(outputText(data)); } catch { parsed = null; }
    const fields = fieldsFromReading(parsed);
    if (!fields) throw Object.assign(new Error("Nothing could be read from that screenshot."), { status: 422 });
    return fields;
  } catch (err) {
    if (err?.name === "AbortError") throw Object.assign(new Error("Reading the screenshot took too long. Try again."), { status: 504 });
    throw err;
  } finally { clearTimeout(timer); }
}
