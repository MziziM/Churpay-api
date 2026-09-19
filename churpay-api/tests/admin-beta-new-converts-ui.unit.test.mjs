import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const betaSource = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const routesSource = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("Beta Home and Church Life expose New Converts", () => {
  assert.match(betaSource, /id="betaHomeSnapshotNewConverts"/);
  assert.match(betaSource, /<span class="qa-label">New Converts<\/span>/);
  assert.match(betaSource, /function newConvertMetrics\(\)/);
  assert.match(betaSource, /function renderNewConvertsPage\(card\)/);
  assert.match(betaSource, /data-new-converts-jump/);
});

test("Beta monthly New Converts count uses the recorded decision date", () => {
  assert.match(betaSource, /function newConvertDecisionDate\(row\)/);
  assert.match(betaSource, /First-time decision recorded on\\s\+\(\\d\{4\}-\\d\{2\}-\\d\{2\}\)/);
  assert.match(betaSource, /var decisionValue=newConvertDecisionDate\(row\)/);
  assert.doesNotMatch(betaSource, /var created=row && row\.createdAt \? new Date\(row\.createdAt\) : null/);
});

test("Beta People summary tile shows the linked New Convert profile count", () => {
  assert.match(betaSource, /\['New converts', formatCount\(converts\.profiles\.length\), 'new-converts'\]/);
});

test("Beta labels convert profiles and offers a confirmed delete action", () => {
  assert.match(betaSource, /function profileIsNewConvert\(row\)/);
  assert.match(betaSource, /convert = profileIsNewConvert\(row\)/);
  assert.match(betaSource, /convert \? 'Delete convert' : 'Delete'/);
  assert.match(betaSource, /Delete test convert/);
  assert.match(betaSource, /linked New Converts care record/);
});

test("member deletion also removes linked New Converts follow-ups", () => {
  assert.match(
    routesSource,
    /delete from church_followups[\s\S]*member_pk = \$2[\s\S]*followup_type = 'NEW_CONVERTS'/
  );
  assert.match(routesSource, /removedNewConvertFollowups/);
  assert.match(routesSource, /newConvertFollowups: removedNewConvertFollowups/);
});

test("Beta inline scripts compile", () => {
  const scripts = [...betaSource.matchAll(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/gi)]
    .map((match) => match[1])
    .filter((source) => source.trim());

  assert.ok(scripts.length >= 1);
  scripts.forEach((source) => {
    assert.doesNotThrow(() => new Function(source));
  });
});
