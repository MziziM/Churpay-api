import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

// The CRM's church modal is the portal standard: a centred sheet with the fields laid out in columns.
// Everything except admin's #actionDrawer was already centred by .beta-modal-backdrop; the drawer was
// a 390px panel pinned to the right edge, so the same action looked like a different product depending
// on which portal opened it.
const sunset = fs.readFileSync(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
const dashboard = fs.readFileSync(new URL("../public/admin/dashboard.css", import.meta.url), "utf8");

// A selector is usually declared more than once (a surface pass, then a later geometry pass), so
// collect every block for it rather than the first — reading only the first is how a dead rule gets
// mistaken for the live one.
const ruleFor = (css, selector) => {
  const bodies = [];
  for (let at = css.indexOf(`${selector}{`); at !== -1; at = css.indexOf(`${selector}{`, at + 1)) {
    const before = at === 0 ? "" : css[at - 1];
    if (before && !"};\n".includes(before)) continue; // a longer selector that merely ends with ours
    bodies.push(css.slice(at + selector.length + 1, css.indexOf("}", at)));
  }
  return bodies.length ? bodies.join(";") : null;
};

test("the shared action drawer opens as a centred sheet, like the CRM's modal", () => {
  const body = ruleFor(sunset, ".panel.has-sunset .drawer,body .drawer#actionDrawer");
  assert.ok(body, "the sunset layer no longer sizes the action drawer");
  // inset + margin:auto is what centres it; the old panel pinned top/right/bottom with a fixed width.
  assert.match(body, /inset:16px!important/);
  assert.match(body, /margin:auto!important/);
  assert.match(body, /max-height:calc\(100dvh - 32px\)!important/);
  // it must never be wider than the viewport on a phone
  assert.match(body, /width:min\(\d+px,calc\(100vw - 32px\)\)!important/);
});

test("the drawer still slides out of the way when closed and is reachable when open", () => {
  const closed = ruleFor(sunset, ".panel.has-sunset .drawer,body .drawer#actionDrawer");
  const open = ruleFor(sunset, ".panel.has-sunset .drawer.open,body .drawer#actionDrawer.open");
  assert.ok(open, "nothing restores the drawer when it opens, so it would stay invisible");
  assert.match(closed, /opacity:0/);
  assert.match(open, /opacity:1/);
  // dashboard.css keeps pointer-events off until .open; losing that would leave an invisible click trap
  assert.match(dashboard, /\.drawer\{[^}]*pointer-events:none/);
  assert.match(dashboard, /\.drawer\.open\{[^}]*pointer-events:auto/);
});

test("every modal's form flows into columns, not only the CRM's", () => {
  const form = ruleFor(sunset, ".drawer-form");
  assert.ok(form, "the shared form rule is gone");
  assert.match(form, /grid-template-columns:repeat\(auto-fit,minmax\(\d+px,1fr\)\)!important/);
});

test("long answers and tick boxes still get the full width of the sheet", () => {
  // a textarea or a checkbox row squeezed into one column of a grid reads as a broken field
  const spans = sunset.match(/\.drawer-form label:has\(textarea\)[^{]*\{([^}]*)\}/);
  assert.ok(spans, "nothing spans the wide fields across the form's columns");
  assert.match(spans[1], /grid-column:1\/-1!important/);
  for (const needed of ["label:has(input[type=\"checkbox\"])", ".field-wide", ".beta-form-section-title"]) {
    assert.ok(spans[0].includes(needed), `${needed} should span the full width too`);
  }
});
