// The working lock (founder 2026-11-28: "we need measures that will help us to not break as we fix and that will
// protect what is working"). Pure helpers: how two answers to the same request are compared, and how a difference is
// matched to a line in expected-changes.txt. Used by scripts/working-lock.mjs.
import crypto from "node:crypto";

const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi;
const STAMP = /\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?/g;

// in files (CSV, pages) made after the saves: a new record's reference (CASH-2292E60D07CF6ADE) and its written-out time
const REFERENCE = /\b[A-Z]{2,8}-[0-9A-F]{8,}\b/g;
const LONG_DATE = /\b(Mon|Tue|Wed|Thu|Fri|Sat|Sun) [A-Z][a-z]{2} \d{2} \d{4} \d{2}:\d{2}:\d{2} GMT[^,"\n<]*/g;

/** The fields of an answer and their kinds, without the values: {a: number, b: [ {c: string} ]}. */
export function shapeOf(value, depth = 0) {
  if (value === null || value === undefined) return "null";
  if (Array.isArray(value)) {
    if (!value.length || depth > 6) return "[]";
    const kinds = new Set(value.slice(0, 5).map((v) => JSON.stringify(shapeOf(v, depth + 1))));
    return [[...kinds].sort().map((k) => JSON.parse(k))];
  }
  if (typeof value === "object") {
    if (depth > 6) return "{}";
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = shapeOf(value[key], depth + 1);
    return out;
  }
  return typeof value;
}

/**
 * Every field of an answer as a path with its kind ("rows[].amount:number"), and the paths where nothing is there
 * (null, an empty list, an empty object). An empty list against a full one is then not a change of fields.
 */
export function paths(value, at = "", out = { leaves: new Set(), empties: new Set() }, depth = 0) {
  if (value === null || value === undefined) out.empties.add(at);
  else if (Array.isArray(value)) {
    if (!value.length || depth > 6) out.empties.add(at);
    else for (const v of value.slice(0, 5)) paths(v, at + "[]", out, depth + 1);
  } else if (typeof value === "object") {
    const keys = Object.keys(value);
    if (!keys.length || depth > 6) out.empties.add(at);
    else for (const k of keys) paths(value[k], at ? at + "." + k : k, out, depth + 1);
  } else out.leaves.add(at + ":" + typeof value);
  return out;
}

const under = (path, empties) => { for (const e of empties) if (path === e || path.startsWith(e + ".") || path.startsWith(e + "[")) return true; return false; };
function fieldsDiffer(a, b) {
  if (!a.leaves || !b.leaves) return a.shape !== b.shape;
  for (const [x, y] of [[a, b], [b, a]]) {
    for (const leaf of x.leaves) if (!y.leaves.has(leaf) && !under(leaf.slice(0, leaf.lastIndexOf(":")), y.empties)) return true;
    for (const e of x.empties) if (!y.empties.has(e) && !under(e, y.empties) && ![...y.leaves].some((l) => l.startsWith(e + ":") || l.startsWith(e + ".") || l.startsWith(e + "["))) return true;
  }
  return false;
}

const short = (text) => crypto.createHash("sha1").update(text).digest("hex").slice(0, 16);

/**
 * What is kept of one answer. `masked` hides record ids and times, for answers read after the two copies have each
 * saved their own new records (same records, different ids).
 */
export function digest({ status, type, text }, { masked = false } = {}) {
  const kind = /json/.test(type || "") ? "json" : /pdf|zip|octet|image|font|spreadsheet/.test(type || "") ? "file" : "text";
  const out = { status, kind };
  if (status === 0) return { ...out, kind: "none" };
  if (kind === "file") return out;
  let body = masked ? String(text).replace(UUID, "<id>").replace(STAMP, "<time>").replace(REFERENCE, "<ref>").replace(LONG_DATE, "<time>") : String(text);
  if (kind === "json") {
    try {
      const parsed = JSON.parse(text);
      const shape = shapeOf(parsed);
      out.shape = short(JSON.stringify(shape));
      Object.assign(out, paths(parsed));
      if (masked) body = JSON.stringify(skeleton(parsed));
    } catch {
      out.shape = "unreadable";
    }
  }
  out.value = short(body);
  return out;
}

/** The answer with its words taken out: how many records, and every figure, but no ids, codes, names or times. */
export function skeleton(value) {
  if (Array.isArray(value)) return value.map(skeleton);
  if (value && typeof value === "object") return Object.fromEntries(Object.keys(value).sort().map((k) => [k, skeleton(value[k])]));
  // money written as text ("100.00") is a figure; a whole number as text is a phone number or a new pick-up code
  if (typeof value === "string") return /^-?\d+[.,]\d+$/.test(value) ? value : "s";
  if (typeof value === "number") return Math.abs(value) > 1e11 ? "t" : value;
  return value;
}

/** null when the two answers agree, otherwise what kind of difference it is. */
export function difference(before, after, { values = true } = {}) {
  if (before.status !== after.status) return "code";
  if (before.kind !== after.kind) return "kind";
  if (fieldsDiffer(before, after)) return "fields";
  if (values && before.value !== after.value) return "content";
  return null;
}

export const WORDS = {
  code: "answers differently",
  kind: "sends a different kind of answer",
  fields: "has different fields",
  content: "shows different figures or words",
  screen: "screen changed",
  failing: "newly fails",
};

/** Lines of expected-changes.txt: `<who> <METHOD> <address>   # why`. `*` is any person; the address may end in `*`. */
export function parseExpected(text) {
  const lines = [];
  for (const [i, raw] of String(text).split("\n").entries()) {
    const line = raw.replace(/#.*$/, "").trim();
    if (!line) continue;
    const [who, method, ...rest] = line.split(/\s+/);
    const address = rest.join(" ");
    if (!who || !method || !address) throw new Error(`expected-changes.txt line ${i + 1} is not "<who> <METHOD> <address>"`);
    lines.push({ who, method: method.toUpperCase(), address, line: i + 1, raw: raw.trim(), used: 0 });
  }
  return lines;
}

export function expectedLineFor(lines, { who, method, address }) {
  return lines.find((l) =>
    (l.who === "*" || l.who === who) &&
    (l.method === "*" || l.method === method) &&
    (l.address.endsWith("*") ? address.startsWith(l.address.slice(0, -1)) : l.address === address)) || null;
}

/** Splits differences into the ones a line in the file names and the ones nobody announced; lists lines that named nothing. */
export function judge(differences, lines) {
  const surprise = [];
  const expected = [];
  for (const d of differences) {
    const line = expectedLineFor(lines, d);
    if (line) { line.used += 1; expected.push({ ...d, line: line.line }); } else surprise.push(d);
  }
  return { surprise, expected, stale: lines.filter((l) => !l.used) };
}

/** The answer with every list sorted: two answers that hold the same records in another order come out equal. */
export function unordered(text) {
  const sort = (v) => {
    if (Array.isArray(v)) return v.map(sort).map((x) => JSON.stringify(x)).sort();
    if (v && typeof v === "object") return Object.fromEntries(Object.keys(v).sort().map((k) => [k, sort(v[k])]));
    return v;
  };
  // a page's table rows count as lines too: two gifts made in the same minute print in either order (2026-12-09)
  try { return JSON.stringify(sort(JSON.parse(text))); } catch { return String(text).split(/\n|(?=<tr[\s>])/).sort().join("\n"); }
}

/** After the saves: the answer with ids, times, references and words taken out, and every list sorted. */
export function maskedUnordered(text) {
  try { return unordered(JSON.stringify(skeleton(JSON.parse(text)))); } catch { return unordered(String(text).replace(UUID, "<id>").replace(STAMP, "<time>").replace(REFERENCE, "<ref>").replace(LONG_DATE, "<time>")); }
}
