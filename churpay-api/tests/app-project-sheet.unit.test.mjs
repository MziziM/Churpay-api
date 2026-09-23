import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Founder, 2026-09-23: "projects have no modal in app". Tapping a project went straight to giving, so a member
// could never read what they were giving to. A project now opens in a sheet first.
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
const projects = app.slice(app.indexOf("function ProjectsScreen"), app.indexOf("\nfunction ", app.indexOf("function ProjectsScreen") + 10));

test("tapping a project opens it, rather than jumping straight to giving", () => {
  assert.match(projects, /const \[openProject, setOpenProject\] = useState\(null\);/);
  // the featured card and every other project open the sheet
  assert.ok((projects.match(/setOpenProject\(heroProject\)/g) || []).length >= 1, "the featured project does not open");
  assert.match(projects, /onPress=\{\(\) => \{ setOpenProjectPage\(0\); setOpenProject\(project\); \}\}/);
  assert.doesNotMatch(projects, /onPress=\{\(\) => supportProject\(project\)\}/);
});

test("the project sheet shows the whole project and gives from there", () => {
  const sheet = projects.slice(projects.indexOf('<Modal visible={!!openProject}'));
  for (const bit of ["pagingEnabled", "openProject?.story", "openProject?.summary", "openProject?.giverCount", "openProject?.endsAt", "SunsetBricks", "supportProject(p)", "shareProject(openProject)"]) {
    assert.ok(sheet.includes(bit), `the sheet is missing ${bit}`);
  }
});

test("the project figures are translated, including on the cards that wrote them as raw English", () => {
  assert.doesNotMatch(projects, /\} raised · `\}|\} to go`\}|% there`\}/);
  assert.match(projects, /\$\{t\("raised"\)\}/);
  assert.match(projects, /\$\{t\("to go"\)\}/);
});
