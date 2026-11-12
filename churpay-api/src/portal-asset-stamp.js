// Portal scripts and stylesheets (/admin/*, /super/*) are served `immutable` for a year, so a page that still
// asks for `app.js?v=<old>` keeps running last month's code. Hand-bumped ?v= stamps drifted (13 files were
// stale on 2026-09-23), so every portal page is now served with each local asset's ?v= replaced by a hash of
// the file's current content: a deploy that changes a file changes its URL, and nothing else does.
import { createHash } from "node:crypto";
import { readFile, stat } from "node:fs/promises";
import path from "node:path";

// /brand and /assets stylesheets and scripts too (founder 2026-11-12: "why pages in portals take long to load"): they had no
// stamp, so the browser asked the server again on every visit and the page could not draw until all of them answered
const ASSET_REF = /((?:src|href)=")(\/(?:admin|super|brand|assets)\/[^"?#]+\.(?:js|css))(?:\?v=[^"#]*)?(")/g;

const assetHashes = new Map(); // absolute path -> { key, hash }

async function assetHash(absPath) {
  const info = await stat(absPath);
  const key = `${info.mtimeMs}:${info.size}`;
  const cached = assetHashes.get(absPath);
  if (cached && cached.key === key) return cached.hash;
  const hash = createHash("sha1").update(await readFile(absPath)).digest("hex").slice(0, 12);
  assetHashes.set(absPath, { key, hash });
  return hash;
}

function insidePublic(publicDir, absPath) {
  const root = path.resolve(publicDir);
  const resolved = path.resolve(absPath);
  return resolved.startsWith(root + path.sep);
}

/** Replace the ?v= of every local /admin or /super script and stylesheet in `html` with its content hash. */
export async function stampPortalAssets(html, publicDir) {
  const refs = [...String(html).matchAll(ASSET_REF)];
  if (!refs.length) return html;
  const hashes = new Map();
  await Promise.all(
    [...new Set(refs.map((m) => m[2]))].map(async (urlPath) => {
      const absPath = path.join(publicDir, urlPath);
      if (!insidePublic(publicDir, absPath)) return;
      try {
        hashes.set(urlPath, await assetHash(absPath));
      } catch {
        // a missing file keeps whatever the page asked for; the 404 is the page's problem, not the stamp's
      }
    })
  );
  return String(html).replace(ASSET_REF, (whole, open, urlPath, close) => {
    const hash = hashes.get(urlPath);
    return hash ? `${open}${urlPath}?v=${hash}${close}` : whole;
  });
}

/** Read a portal page and stamp its assets (asset hashes are cached until the file's mtime or size moves). */
export async function renderPortalHtml(absPath, publicDir, transform = (html) => html) {
  return stampPortalAssets(transform(await readFile(absPath, "utf8")), publicDir);
}
