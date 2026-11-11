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
  // new look 2026-11-11 (artifact "projects"): no featured card any more; every project card opens the sheet
  assert.match(projects, /onPress=\{\(\) => \{ setOpenProjectPage\(0\); setOpenProject\(project\); \}\}/);
  assert.doesNotMatch(projects, /onPress=\{\(\) => supportProject\(project\)\}/);
});

test("the project sheet shows the whole project and gives from there", () => {
  const sheet = projects.slice(projects.indexOf('<Modal visible={!!openProject}'));
  for (const bit of ["pagingEnabled", "openProject?.story", "openProject?.summary", "openProject?.giverCount", "openProject?.endsAt", "backgroundColor: NLC.teal", "supportProject(p)", "shareProject(openProject)"]) {
    assert.ok(sheet.includes(bit), `the sheet is missing ${bit}`);
  }
});

test("the project figures are translated, including on the cards that wrote them as raw English", () => {
  assert.doesNotMatch(projects, /\} raised · `\}|\} to go`\}|% there`\}/);
  assert.match(projects, /\$\{t\("raised"\)\}/);
  assert.match(projects, /\$\{t\("to go"\)\}/);
});

test("project pictures can be opened full screen from the card and from the project sheet", () => {
  // the sheet took over the hero photo's tap and its own pager had no way to enlarge a picture,
  // so members could no longer see a project's pictures at all
  const app = fs.readFileSync(path.join(root, "App.js"), "utf8");
  const screen = app.slice(app.indexOf("function ProjectsScreen"));
  // new look 2026-11-11: the card shows the church's first photo and opens the sheet, where every photo enlarges
  assert.match(screen, /images\.length \? <Image source=\{\{ uri: images\[0\] \}\}/, "the card shows the project's photo");
  assert.match(screen, /onPress=\{\(\) => setProjectPhotoAt\(index\)\}/, "each sheet photo opens full screen");
  assert.match(screen, /projectPhotoAt !== null && images\.length \? \(\s*<View style=\{\[StyleSheet\.absoluteFillObject/, "the viewer is drawn inside the sheet, not a second modal");
  assert.match(screen, /resizeMode="contain"/, "full-screen pictures are shown whole, not cropped");
  assert.match(screen, /setProjectSheetWidth\(/, "the pager measures the sheet, which is narrower than an iPad window");
});
