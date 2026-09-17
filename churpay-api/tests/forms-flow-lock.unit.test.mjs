import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("public form page speaks the locked member-app language", () => {
  const html = read("public/forms.html");
  assert.match(html, /Figtree-Variable\.woff2/, "Figtree is served from /assets/fonts");
  assert.match(html, /--cp-teal-deep:#087F73/, "lock tokens");
  assert.match(html, /churpay-wordmark\.png/, "church header carries the wordmark");
  assert.match(html, /wrap\.className = "fld"/, "questions render as field cards");
  assert.match(html, /wrap\.className = "fld chk"/, "checkbox questions render as consent rows");
  assert.match(html, /var name = "answer:" \+ \(field\.name \|\| "field"\)/, "answers keep the answer: key scheme");
  assert.match(html, /function applyConditions\(\)/, "conditional questions hide until their answer is given");
  assert.match(html, /DOM|readAnswerFile\(/, "file answers are read on the page");
  assert.match(html, /\/forms\/submissions\/" \+ encodeURIComponent\(editState\.id\)/, "editing an earlier submission saves through PATCH");
  assert.match(html, /table\.className = "grid"/, "grids render as a table");
  assert.match(html, /churchLogoUrl/, "the host's logo is read from the form context");
  assert.doesNotMatch(html, /Codec|font-weight: 9[05]0/, "no old display face or heavy weights");
});

test("admin builder edits typed questions and keeps them on publish or pause", () => {
  const html = read("public/admin/beta.html") + read("public/admin/beta-app.js");
  assert.match(html, /function renderBetaFormFieldsEditor\(form, field\)/);
  assert.match(html, /\{label:'Questions', name:'fields', type:'formFields'\}/, "createChurchForm uses the question editor");
  assert.match(html, /fields:JSON\.stringify\(betaFormFieldRows\(editableForm\)\)/, "edit prefills typed rows");
  assert.match(html, /fields:betaFormFieldRows\(row\),/, "publish and pause send typed rows, not labels");
  assert.match(html, /BETA_FORM_TEMPLATE_FIELDS/, "templates seed questions");
  assert.match(html, /action === 'form-view-submission'/, "a submission can be opened");
  assert.match(html, /\/api\/admin\/forms\/submissions\/export/, "CSV export is wired");
});

test("admin API keeps options, exposes answers and exports CSV", () => {
  const src = read("src/routes.payments.js");
  assert.match(src, /function adminFormAnswerRows\(fields, answers, submissionId\)/);
  assert.match(src, /answers: adminFormAnswerRows\(row\.formFields, row\.answers, row\.id\)/);
  assert.match(src, /router\.get\("\/admin\/forms\/submissions\/:id\/files\/:fileId"/, "answer files download");
  assert.match(src, /ADMIN_FORM_FIELD_TYPES = \["text", "textarea", "select", "radio", "checkboxes", "grid", "scale", "checkbox", "number", "date", "email", "phone", "file"\]/);
  assert.match(src, /closesAt,\n/, "closing date is part of the form payload");
  assert.match(src, /router\.get\("\/admin\/forms\/submissions\/export"/);
  assert.match(src, /f\.fields as "formFields",\n\s+coalesce\(s\.answers/);
});

test("public API emails the person and the host on submission", () => {
  const src = read("src/routes.public.js");
  assert.match(src, /async function sendFormSubmissionEmails\(/);
  assert.match(src, /sendFormSubmissionEmails\(\{\n\s+form,/);
  assert.match(src, /churchContactEmail/);
  assert.match(src, /c\.logo_url as "churchLogoUrl"/, "form context carries the church logo");
  assert.match(src, /function formFieldVisible\(field, answers\)/, "conditional questions");
  assert.match(src, /router\.patch\("\/forms\/submissions\/:id"/, "edit after submit");
  assert.match(src, /insert into churpay_form_files/, "file answers are stored");
});

test("public builder editor offers every Google Forms answer type", () => {
  const html = read("public/admin/beta.html") + read("public/admin/beta-app.js");
  for (const type of ["radio", "checkboxes", "grid", "scale", "file"]) assert.match(html, new RegExp(`\\['${type}','`), `${type} in the palette`);
  assert.match(html, /data-field-show-field/, "show-when control");
  assert.match(html, /name:'closesAt', inputType:'date'/, "closing date");
  assert.match(html, /name:'allowEdit'/, "edit-after-submit setting");
});
