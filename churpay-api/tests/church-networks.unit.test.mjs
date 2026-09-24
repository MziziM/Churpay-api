import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Branches stage 4 (founder 2026-09-24): networks of separate churches under one head office.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const migration = await read("../migrations/20260924_2200__church_networks.sql");
const routes = await read("../src/routes.payments.js");
const app = await read("../public/admin/beta-app.js");
const shell = await read("../public/admin/beta.html");

test("a church joins only by accepting, can leave, and one church heads at most one network", () => {
  assert.match(migration, /status in \('INVITED', 'ACTIVE', 'DECLINED', 'LEFT', 'REMOVED'\)/);
  assert.match(migration, /create unique index if not exists uq_church_networks_head on church_networks \(head_church_id\)/);
  assert.match(routes, /where network_id = \$1 and church_id = \$2 and status = 'INVITED' returning network_id/);
  assert.match(routes, /The head office cannot leave its own network\./);
  assert.match(routes, /The demo church cannot join a real network\./);
});

test("head office sees totals only, for active assemblies, by the Finance totals' rules", () => {
  const figures = routes.slice(routes.indexOf("async function networkChurchFigures"), routes.indexOf("function shapeLevy"));
  assert.match(figures, /\$\{TX_STATUS_EXPR\} = any\(\$2\) and \$\{NON_TICKET_INTENT_SQL\}/);
  assert.doesNotMatch(figures, /full_name|phone|email/, "no member details");
  assert.match(routes, /figures: m\.status === "ACTIVE" \? figures\.get\(m\.churchId\) : null/);
});

test("levies: worked out from tithes and offerings or all giving, never over a paid one, marked by head office", () => {
  assert.match(routes, /const basis = head\.levy_basis === "ALL_GIVING" \? f\.giving : f\.tithesOfferings;/);
  assert.match(routes, /where church_network_levies\.status = 'DUE'/);
  assert.match(routes, /Only the head office can mark levies\./);
});

test("the portal has a Network page whose buttons show only when they apply", () => {
  assert.match(shell, /data-section="network"/);
  assert.match(app, /network:\{ title:'Network'/);
  assert.match(app, /return typeof c\.when !== 'function' \|\| c\.when\(\);/);
});
