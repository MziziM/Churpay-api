import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
const pastor = fs.readFileSync(path.join(root, "src", "screens", "PastorScreens.js"), "utf8");

const OLD = /<Card\b|<PrimaryButton|<TextField\b|TopHeroHeader|PastorHeaderRow|<SectionTitle\b|EmptyStateCard|StatusChip/;
const block = (source, from, to) => {
  const a = source.indexOf(from);
  assert.notEqual(a, -1, `${from} is gone`);
  const b = source.indexOf(to, a + from.length);
  return source.slice(a, b === -1 ? undefined : b);
};

test("Church Life tool pages take a tablet's full width, with no side panel beside the tool", () => {
  const tools = block(app, "if (!loading && status?.active && churchLifeActionOpen) {", "\n  }\n");
  assert.match(tools, /<Screen\s+tabletWide/);
  // the side panel was dropped 2026-09-23 when tablet pages became one wide column
  assert.doesNotMatch(app, /renderLifeToolContext/);
  // Volunteer shows your serving dates inline on every device now there is no side column to carry them
  assert.match(app, /\{upcomingVolunteerSchedules\.length \? \(/);
});

test("Events, Volunteer, Add a child and My groups use only the lock's components", () => {
  for (const [name, from, to] of [
    ["Events", '        {activeAction === "events" ? (', '        {activeAction === "events" && !kioskMode ? ('],
    ["Volunteer", '        {activeAction === "volunteer" ? (', '        {activeAction === "volunteer" && !kioskMode ? ('],
    ["Add a child", '        {activeAction === "household" ? (', '        {activeAction === "groups" ? ('],
    ["My groups", '        {activeAction === "groups" ? (', '        {activeAction === "groups" && !kioskMode ? ('],
  ]) {
    const b = block(app, from, to);
    assert.doesNotMatch(b, OLD, `${name} still uses an old component`);
  }
});

test("every pastors tab uses the tablet's width", () => {
  for (const name of ["PastorHomeScreen", "PastorServicesScreen", "PastorCareScreen", "PastorCommsScreen", "PastorMoreScreen", "PastorFinanceScreen", "PastorVolunteersScreen"]) {
    const b = block(pastor, `function ${name}(`, "\nfunction ");
    // a page without tabletWide is capped at phone width on an iPad — and so is its tab bar
    assert.match(b, /tabletWide/, `${name} is a phone column on an iPad`);
  }
  for (const name of ["PastorHomeScreen", "PastorServicesScreen", "PastorCareScreen", "PastorCommsScreen", "PastorMoreScreen", "PastorFinanceScreen"]) {
    assert.match(block(pastor, `function ${name}(`, "\nfunction "), /<TwoColumns/, `${name} does not split on a tablet`);
  }
});

test("the pastors screens one tap deep are in the lock's language too", () => {
  for (const name of ["CareDetailScreen", "ServiceComposerScreen", "BroadcastComposerScreen", "AddExpenseModal", "PastorFinanceLegacyScreen"]) {
    assert.doesNotMatch(block(pastor, `function ${name}(`, "\nfunction "), OLD, `${name} still uses an old component`);
  }
});

test("Care detail does not offer a note on a follow-up, because saving one would erase the existing notes", () => {
  // PATCH /admin/church-life/followups/:id replaces `notes` wholesale, and this screen does not hold them
  const care = block(pastor, "function CareDetailScreen(", "\nfunction ");
  assert.doesNotMatch(care, /updateAdminChurchLifeFollowup\([^)]*notes/);
  assert.match(care, /right=\{isPrayer \|\| isApology \? \(/);
});
