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
  assert.match(html, /label\.className = "fld"/, "questions render as field cards");
  assert.match(html, /label\.className = "fld chk"/, "checkbox questions render as consent rows");
  assert.match(html, /input\.name = "answer:" \+ \(field\.name \|\| "field"\)/, "answers keep the answer: key scheme");
  assert.match(html, /churchLogoUrl/, "the host's logo is read from the form context");
  assert.doesNotMatch(html, /Codec|font-weight: 9[05]0/, "no old display face or heavy weights");
});

test("admin builder edits typed questions and keeps them on publish or pause", () => {
  const html = read("public/admin/beta.html");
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
  assert.match(src, /function adminFormAnswerRows\(fields, answers\)/);
  assert.match(src, /answers: adminFormAnswerRows\(row\.formFields, row\.answers\)/);
  assert.match(src, /router\.get\("\/admin\/forms\/submissions\/export"/);
  assert.match(src, /f\.fields as "formFields",\n\s+coalesce\(s\.answers/);
});

test("public API emails the person and the host on submission", () => {
  const src = read("src/routes.public.js");
  assert.match(src, /async function sendFormSubmissionEmails\(/);
  assert.match(src, /sendFormSubmissionEmails\(\{\n\s+form,/);
  assert.match(src, /churchContactEmail/);
  assert.match(src, /c\.logo_url as "churchLogoUrl"/, "form context carries the church logo");
});
