// Founder 2026-11-24: "do our forms add posters?" → "add it". A church form can carry a poster, shown at the top of
// the form page people open.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const pub = read("src/routes.public.js");
const look = read("src/church-look.js");
const page = read("public/forms.html");
const app = read("public/admin/beta-app.js");

test("only the church's own form, only a real picture, one poster a form", () => {
  const route = api.slice(api.indexOf('router.put("/admin/forms/:id/poster"'), api.indexOf('router.patch("/admin/forms/:id"'));
  assert.match(route, /requireStaff, requireAdminPortalTabsAny\("forms", "projects"\)/);
  assert.match(route, /select id from churpay_forms where id = \$1 and church_id = \$2 and owner_type = 'CHURCH'/);
  assert.match(route, /dataUrl = cleanImageDataUrl\(poster\);/);
  assert.match(route, /delete from churpay_form_posters where form_id = \$1 and church_id = \$2/);
  assert.match(read("migrations/20261125_1300__churpay_form_posters.sql"), /form_id uuid primary key references churpay_forms\(id\) on delete cascade/);
});

test("the picture is served only for a published, public form of an active church", () => {
  const route = look.slice(look.indexOf('"/public/forms/:formId/poster"'), look.indexOf('"/public/church-life/services/:serviceId/poster"'));
  assert.match(route, /join churpay_forms f on f\.id = p\.form_id and f\.status = 'PUBLISHED' and f\.visibility = 'PUBLIC'/);
  assert.match(route, /join churches c on c\.id = f\.church_id and coalesce\(c\.active, true\)/);
});

test("the form page is told where the poster is and shows it whole above the title", () => {
  assert.match(pub, /posterUrl: posterRow \? `\/api\/public\/forms\/\$\{row\.id\}\/poster\?v=\$\{new Date\(posterRow\.updated_at\)\.getTime\(\)\}` : null,/);
  assert.match(page, /<img id="formPoster" class="form-poster" alt="" hidden \/>\s*<p id="eyebrow" class="kicker">/);
  assert.match(page, /\.form-poster\{display:block;width:100%;max-height:440px;object-fit:contain;/);
  assert.match(page, /if \(formContext\.meta\.posterUrl\) \{ poster\.onerror = function \(\) \{ poster\.hidden = true; \};/);
  // a form without one shows no empty box
  assert.match(page, /else \{ poster\.hidden = true; poster\.removeAttribute\("src"\); \}/);
});

test("the portal's form builder takes a poster, and an edit can remove it", () => {
  const fields = app.slice(app.indexOf("createChurchForm:{ title:'Create church form'"), app.indexOf("createOrganizerForm:{"));
  assert.match(fields, /\{label:'Poster', name:'posterFile', inputType:'file', accept:'image\/png,image\/jpeg,image\/webp'\}/);
  assert.match(fields, /\{label:'Poster now', name:'posterKeep', type:'select'/);
  assert.match(app, /return saveFormPoster\(\(form && form\.id\) \|\| formId, payload\.posterFile, formId && String\(payload\.posterKeep \|\| ''\) === 'remove'\)/);
  assert.match(api, /hasPoster: row\.hasPoster === true,\n\s+formType:/);
});
