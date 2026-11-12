import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, writeFile, readFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { stampPortalAssets, renderPortalHtml } from "../src/portal-asset-stamp.js";

// Portal assets are served immutable for a year. On 2026-09-23, 13 of them had changed since the ?v= their
// pages asked for, so browsers kept old code; the server now stamps ?v= from the file's content.
const makePublic = async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "stamp-"));
  await mkdir(path.join(dir, "admin"), { recursive: true });
  await mkdir(path.join(dir, "super"), { recursive: true });
  await writeFile(path.join(dir, "admin", "app.js"), "console.log(1);\n");
  await writeFile(path.join(dir, "super", "look.css"), "body{}\n");
  return dir;
};

test("every local portal script and stylesheet gets its content hash, whatever the page asked for", async () => {
  const dir = await makePublic();
  const html = '<link href="/super/look.css?v=20260101old1"><script src="/admin/app.js?v=20260915subscription1"></script><script src="/admin/app.js"></script>';
  const out = await stampPortalAssets(html, dir);
  const hashes = [...out.matchAll(/\?v=([0-9a-f]{12})"/g)].map((m) => m[1]);
  assert.equal(hashes.length, 3);
  assert.equal(hashes[1], hashes[2], "the same file gets the same stamp, versioned or not");
  assert.doesNotMatch(out, /20260915subscription1|20260101old1/);
});

test("changing a file changes its stamp; leaving it alone keeps it", async () => {
  const dir = await makePublic();
  const html = '<script src="/admin/app.js?v=x"></script>';
  const first = await stampPortalAssets(html, dir);
  assert.equal(await stampPortalAssets(html, dir), first);
  await new Promise((resolve) => setTimeout(resolve, 20));
  await writeFile(path.join(dir, "admin", "app.js"), "console.log(2); // a deploy\n");
  assert.notEqual(await stampPortalAssets(html, dir), first);
});

test("other hosts, other folders, missing files and escapes are left exactly as written", async () => {
  const dir = await makePublic();
  const html = [
    '<script src="https://cdn.example.com/admin/app.js?v=1"></script>',
    '<link href="/brand/tokens.css?v=20260910">',
    '<script src="/admin/missing.js?v=keep1"></script>',
    '<script src="/admin/../../etc/passwd.js?v=1"></script>',
  ].join("");
  assert.equal(await stampPortalAssets(html, dir), html);
});

test("the server serves every portal page through the stamp", async () => {
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /import \{ renderPortalHtml, stampPortalAssets \} from "\.\/portal-asset-stamp\.js";/);
  assert.match(index, /if \(!\/\^\\\/\(\?:admin\|super\)\\\/\/\.test\(pathname\)\) return next\(\);/); // /admin/*.html and /super/**/*.html
  assert.match(index, /return renderPortalHtml\(path\.join\(PUBLIC_DIR, portal, "index\.html"\), PUBLIC_DIR\)/); // /admin/home and friends
  // beta.html: stamped on every request, so a changed beta-sunset.js is picked up without beta.html changing
  assert.match(index, /betaShellCache = \{ key, shell: shell\.replace\(\/__BETA_APP_V__\/g, version\) \};/);
  assert.match(index, /return stampPortalAssets\(betaShellCache\.shell, PUBLIC_DIR\);/);
  const stampAt = index.indexOf("await renderPortalHtml(absPath, PUBLIC_DIR)");
  assert.ok(stampAt > 0 && stampAt < index.indexOf("express.static(PUBLIC_DIR"), "the stamp must run before express.static");
  const rendered = await renderPortalHtml(new URL("../public/admin/index.html", import.meta.url).pathname, new URL("../public", import.meta.url).pathname);
  assert.match(rendered, /\/admin\/app\.js\?v=[0-9a-f]{12}"/);
});

test("brand and assets stylesheets get a stamp and are kept a year only when stamped (founder 2026-11-12)", async () => {
  const { stampPortalAssets } = await import("../src/portal-asset-stamp.js");
  const { mkdtemp, mkdir, writeFile } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const p = await import("node:path");
  const dir = await mkdtemp(p.join(tmpdir(), "stamp-brand-"));
  await mkdir(p.join(dir, "brand"), { recursive: true }); await mkdir(p.join(dir, "assets", "newlook"), { recursive: true });
  await writeFile(p.join(dir, "brand", "tokens.css"), ":root{--x:1}"); await writeFile(p.join(dir, "assets", "newlook", "forms.css"), "a{b:c}");
  const out = await stampPortalAssets('<link href="/brand/tokens.css"><link href="/assets/newlook/forms.css?v=old1">', dir);
  assert.match(out, /\/brand\/tokens\.css\?v=[0-9a-f]{12}"/);
  assert.match(out, /\/assets\/newlook\/forms\.css\?v=[0-9a-f]{12}"/);
  const index = await (await import("node:fs/promises")).readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /const stamped = \/\^\(\?:brand\|assets\)\\\/\/\.test\(relPath\)/);
  assert.doesNotMatch(index, /relPath === "admin\/dashboard\.css"/, "dashboard.css is stamped, so it is kept");
  assert.match(index, /else if \(\/\^assets\\\/\(\?:fonts\|brand\)\\\/\/\.test\(relPath\)\) res\.setHeader\("Cache-Control", "public, max-age=86400"\);/);
});
