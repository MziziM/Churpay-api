// Every string the app asks for with t("...") must exist in en/zu/st, or t() silently falls back to the
// English literal and the screen reads English for an isiZulu or Sesotho member. That is how ~40% of the
// app was untranslated while the three tables looked complete: they were in step with each other, but not
// with the code. This lists what the code asks for and what the tables are missing.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const files = [];
(function walk(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) { if (!/node_modules|\.git/.test(full)) walk(full); }
    else if (/\.jsx?$/.test(entry.name)) files.push(full);
  }
})(path.join(root, "src"));
files.push(path.join(root, "App.js"));

// The source writes escapes ("Notes \\u00b7 optional"), but t() is handed the DECODED string at runtime.
// Comparing the raw source text against the tables makes every escaped string look permanently missing.
function unescapeJs(raw) {
  return raw.replace(/\\u([0-9a-fA-F]{4})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)))
    .replace(/\\n/g, "\n").replace(/\\t/g, "\t").replace(/\\"/g, '"').replace(/\\\\/g, "\\");
}

export function keysAskedForByTheApp() {
  const keys = new Set();
  for (const file of files) {
    const source = fs.readFileSync(file, "utf8");
    for (const m of source.matchAll(/\bt\(\s*"((?:[^"\\]|\\.){3,160})"\s*[,)]/g)) {
      keys.add(unescapeJs(m[1]));
    }
  }
  return keys;
}

export function table(lang) {
  return JSON.parse(fs.readFileSync(path.join(root, "src", "i18n", `${lang}.json`), "utf8"));
}

export function untranslated() {
  const en = table("en");
  return [...keysAskedForByTheApp()].filter((k) => !(k in en)).sort();
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const missing = untranslated();
  console.log(`${keysAskedForByTheApp().size} strings asked for, ${missing.length} missing from the tables`);
  for (const k of missing) console.log("  " + JSON.stringify(k));
}
