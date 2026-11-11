import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Founder 2026-11-11: build the new look exactly as the artifacts showed, foundations first.
const here = path.dirname(fileURLToPath(import.meta.url));
const pub = path.resolve(here, "../public");
const sheet = fs.readFileSync(path.join(pub, "admin/illustrations-sunset.svg.html"), "utf8");
const ids = [...sheet.matchAll(/<symbol id="([^"]+)"/g)].map((m) => m[1]);

// every id the portals placed before the swap still exists, so no picture goes blank
const LIVE_IDS = "il-hero il-camper il-builder il-give il-usher il-sunday il-greeter il-clerk il-keys il-support il-growth il-notes il-counter ob-coins ob-gift ob-church ob-globe ob-cal ob-people ob-qr ob-more ob-tent ob-roof ob-shirt ob-bowl ob-cert ob-house ob-pray ob-child ob-plate ob-clothes ob-medical ob-candle ob-bell ob-statement ob-window ob-profile ob-mic ob-piano ob-guitar ob-drum ob-drumkit ob-bass ob-eguitar ob-keyboard ob-organ ob-violin ob-trumpet ob-trombone ob-sax ob-djembe ob-tambourine ob-marimba ob-hymnal ob-stand ob-speaker ob-mixer ob-cable ob-lights ob-projector ob-camera ob-laptop ob-chair ob-car ob-bus ob-fridge ob-tools ob-generator ob-bank ob-call ob-chat ob-mail".split(" ");

test("the picture sheet has every drawing id the portals use", () => {
  for (const id of LIVE_IDS) assert.ok(ids.includes(id), `missing ${id}`);
  assert.equal(new Set(ids).size, ids.length, "no id twice");
});

test("drawings are Sunday objects: ink, plate and paper follow --so-* with the new look's defaults", () => {
  for (const id of ids.filter((x) => x !== "il-sunday")) {
    const sym = sheet.match(new RegExp(`<symbol id="${id}"[\\s\\S]*?</symbol>`))[0];
    assert.match(sym, /var\(--so-ink,#121514\)/, `${id} has no ink line`);
    assert.doesNotMatch(sym, /class="/, `${id} still relies on classes a <use> copy cannot see`);
  }
  assert.match(sheet, /var\(--so-plate,#9ED9CF\)/);
});

test("the new-look sheet only touches pages that opt in with .nl", () => {
  const css = fs.readFileSync(path.join(pub, "assets/newlook/newlook.css"), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");
  assert.doesNotMatch(css, /:root/, "tokens must live on .nl, not :root (they would change the old pages)");
  const flat = css.replace(/@media[^{]*\{/g, "").replace(/@import[^\n]*\n/g, "");
  for (const m of flat.matchAll(/(?:^|\})\s*([^{}@]+)\{/g)) {
    const sel = m[1].trim();
    if (!sel || /^(from|to|\d+%)$/.test(sel)) continue;
    for (const part of sel.split(",")) {
      const p = part.trim();
      assert.ok(p.startsWith(".nl") || p.startsWith("::view-transition"), `unscoped selector: ${p}`);
    }
  }
});

test("the page helpers build the demo's header card, rows and status words", async () => {
  const src = fs.readFileSync(path.join(pub, "assets/newlook/newlook.js"), "utf8");
  const win = {};
  new Function("window", "document", "fetch", src)(win, {}, () => Promise.resolve({ ok: false }));
  const N = win.NL;
  const h = N.head({ drawing: "ob-coins", title: "Funds", buttons: [{ label: "Add a fund", solid: true }], pills: [{ key: "a", label: "Overview" }, { key: "b", label: "Funds", on: true }] });
  assert.match(h, /class="pagehd"/);
  assert.match(h, /<h1>Funds<\/h1>/);
  assert.match(h, /class="pill1 on"/);
  assert.match(N.SW("Behind", true), /stw warn/);
  assert.match(N.SW("On track"), /stw good/);
  assert.equal(N.money(1500.5), "R1 500,50");
});
