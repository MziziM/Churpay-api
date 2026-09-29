import assert from "node:assert/strict";
import fs from "node:fs";
import { createRequire } from "node:module";
import test from "node:test";

// Founder 2026-09-28: every screen follows the language setting. A t("…") that reaches something other than the
// translator (a date or a timer that happens to be called t, or no binding at all) crashes that screen only when it
// opens, so it must fail here: every t() call binds to useI18n() or to the tr import, and every t/tk is defined.
const requireRoot = createRequire(new URL("../../package.json", import.meta.url));
const babel = requireRoot("@babel/core");
const traverse = requireRoot("@babel/traverse").default;
const files = ["App.js", "src/screens/PastorScreens.js", "src/screens/AdminWorkspaceScreens.js", "src/screens/ServingScheduleScreen.js",
  "src/screens/ChildSafetyScreen.js", "src/screens/EventHouseholdScreen.js", "src/screens/GroupWorkspaceScreen.js", "src/kiosk/ChurchLifeKioskRedesign.js"];

test("every t() in the app reaches the translator", () => {
  for (const file of files) {
    const source = fs.readFileSync(new URL(`../../${file}`, import.meta.url), "utf8");
    const ast = babel.parseSync(source, { filename: file, presets: ["babel-preset-expo"], cwd: new URL("../../", import.meta.url).pathname });
    const problems = [];
    traverse(ast, {
      CallExpression(p) {
        const callee = p.node.callee;
        if (callee.type !== "Identifier" || (callee.name !== "t" && callee.name !== "tk")) return;
        const binding = p.scope.getBinding(callee.name);
        if (!binding) return problems.push(`${callee.name} unbound at ${p.node.loc.start.line}`);
        const fromHook = binding.path.isVariableDeclarator() && binding.path.node.init?.type === "CallExpression" && binding.path.node.init.callee.name === "useI18n";
        if (binding.kind !== "module" && !fromHook) problems.push(`${callee.name} at ${p.node.loc.start.line} is a ${binding.kind}, not the translator`);
        // a t() outside any function runs once when the app loads, so it would stay in that first language forever
        if (callee.name === "t" && !p.getFunctionParent()) problems.push(`t at ${p.node.loc.start.line} runs at load; mark it tk() and translate where shown`);
      },
    });
    assert.deepEqual(problems, [], `${file}: ${problems.slice(0, 5).join("; ")}`);
  }
});
