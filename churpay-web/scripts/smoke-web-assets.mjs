#!/usr/bin/env node
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT_DIR = path.resolve(__dirname, "..");

const WEB_BASE_URL = normalizeBaseUrl(process.env.WEB_BASE_URL || "https://churpay.com");
const API_BASE_URL = normalizeBaseUrl(process.env.API_BASE_URL || "https://api.churpay.com");
const TIMEOUT_MS = parseInteger(process.env.WEB_SMOKE_TIMEOUT_MS, 15000, { min: 1000, max: 60000 });
const COMPARE_DIST = parseBool(process.env.WEB_SMOKE_COMPARE_DIST, false);

function normalize(value) {
  return String(value || "").trim();
}

function normalizeBaseUrl(value) {
  const raw = normalize(value) || "https://churpay.com";
  return raw.replace(/\/+$/, "");
}

function parseInteger(value, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(parsed)));
}

function parseBool(value, fallback = false) {
  if (typeof value === "undefined" || value === null || value === "") return fallback;
  return ["1", "true", "yes", "on"].includes(normalize(value).toLowerCase());
}

function compact(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .slice(0, 220);
}

function resolveUrl(base, assetPath) {
  return new URL(assetPath, `${base}/`).toString();
}

function extractAssetPaths(html, patterns) {
  const found = new Set();
  for (const pattern of patterns) {
    for (const match of html.matchAll(pattern)) {
      found.add(match[1] || match[0]);
    }
  }
  return [...found].sort();
}

async function fetchText(url, { expectedStatus = 200 } = {}) {
  const response = await fetchWithTimeout(url, { headers: { accept: "text/html,application/xhtml+xml" } });
  const text = await response.text();
  if (response.status !== expectedStatus) {
    throw new Error(`${url} returned HTTP ${response.status}, expected ${expectedStatus}: ${compact(text)}`);
  }
  return { response, text };
}

async function fetchWithTimeout(url, options = {}) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), TIMEOUT_MS);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timeout);
  }
}

async function assertAsset(url) {
  const response = await fetchWithTimeout(url, { method: "HEAD" });
  if (response.status >= 200 && response.status < 400) {
    console.log(`[pass] asset ${response.status} ${url}`);
    return;
  }

  const fallback = await fetchWithTimeout(url, { method: "GET" });
  if (fallback.status >= 200 && fallback.status < 400) {
    console.log(`[pass] asset ${fallback.status} ${url}`);
    return;
  }
  throw new Error(`${url} returned HTTP ${fallback.status}`);
}

function readDistAssetPaths() {
  const distIndex = path.join(ROOT_DIR, "dist", "index.html");
  if (!fs.existsSync(distIndex)) return [];
  const html = fs.readFileSync(distIndex, "utf8");
  return extractAssetPaths(html, [/["'](\/assets\/[^"'<>\s]+)["']/g]);
}

function compareDistAssets(liveAssets) {
  if (!COMPARE_DIST) return;
  const distAssets = readDistAssetPaths();
  if (!distAssets.length) throw new Error("WEB_SMOKE_COMPARE_DIST=1 but dist/index.html has no asset references");
  const live = new Set(liveAssets);
  const missing = distAssets.filter((asset) => !live.has(asset));
  if (missing.length) {
    throw new Error(`live site does not reference current dist assets: ${missing.join(", ")}`);
  }
  console.log("[pass] live web shell references current dist assets");
}

async function main() {
  console.log(`[smoke:web] web_base_url=${WEB_BASE_URL}`);
  console.log(`[smoke:web] api_base_url=${API_BASE_URL}`);

  const home = await fetchText(`${WEB_BASE_URL}/`);
  console.log("[pass] web shell HTTP 200");

  const webAssets = extractAssetPaths(home.text, [/["'](\/assets\/[^"'<>\s]+)["']/g]);
  if (!webAssets.length) throw new Error("web shell has no /assets references");
  compareDistAssets(webAssets);
  for (const asset of webAssets) {
    await assertAsset(resolveUrl(WEB_BASE_URL, asset));
  }

  const apiAdmin = await fetchText(`${API_BASE_URL}/admin/`);
  console.log("[pass] API admin shell HTTP 200");

  const adminAssets = extractAssetPaths(apiAdmin.text, [/["'](\/admin\/(?:app\.js|styles\.css)\?v=[0-9A-Za-z._-]+)["']/g]);
  if (adminAssets.length < 2) {
    throw new Error(`API admin shell did not expose both app.js and styles.css assets: ${adminAssets.join(", ")}`);
  }
  for (const asset of adminAssets) {
    await assertAsset(resolveUrl(API_BASE_URL, asset));
  }

  console.log("[smoke:web] COMPLETE");
}

main().catch((err) => {
  console.error(`[smoke:web] FAILED: ${err?.message || err}`);
  process.exit(1);
});
