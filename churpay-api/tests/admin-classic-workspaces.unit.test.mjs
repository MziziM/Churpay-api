import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import test from "node:test";
const source = fs.readFileSync(
  new URL("../public/admin/classic-workspaces.js", import.meta.url),
  "utf8",
);
class Element {
  constructor(tag) {
    this.tagName = tag;
    this.children = [];
    this.dataset = {};
    this.attributes = {};
    this.classes = new Set();
    this.classList = {
      add: (x) => this.classes.add(x),
      remove: (x) => this.classes.delete(x),
      contains: (x) => this.classes.has(x),
    };
  }
  append(...nodes) {
    for (const n of nodes) {
      n.parent = this;
      this.children.push(n);
    }
  }
  prepend(n) {
    n.parent = this;
    this.children.unshift(n);
  }
  replaceChildren(...nodes) {
    for (const n of this.children) n.parent = null;
    this.children = [];
    this.append(...nodes);
  }
  remove() {
    if (this.parent)
      this.parent.children = this.parent.children.filter((n) => n !== this);
    this.parent = null;
  }
  setAttribute(k, v) {
    this.attributes[k] = v;
  }
  focus() {}
  scrollIntoView() {}
}
function setup(role = "admin", request = async () => ({ ok: true })) {
  const panels = Object.fromEntries(
    ["operations", "members", "finance", "settings"].map((tab) => [
      "panel-" + tab,
      new Element("section"),
    ]),
  );
  for (const p of Object.values(panels)) p.append(new Element("native"));
  const document = {
    createElement: (tag) => new Element(tag),
    getElementById: (id) => panels[id],
  };
  const window = { document };
  vm.runInNewContext(source, { window });
  const context = {
    token: "session-a",
    profile: { role },
    canAccess: () => true,
    advancedFinance: true,
  };
  const calls = [],
    routes = [],
    modules = {};
  for (const feature of window.ChurpayClassicWorkspaces.features)
    modules[feature.module] = {
      render: (...args) => calls.push({ args, context: args.at(-1) }),
    };
  const controller = window.ChurpayClassicWorkspaces.create({
    getContext: () => context,
    request,
    navigate: (...args) => routes.push(args),
    document,
    modules,
  });
  controller.refreshNavigation();
  return { controller, context, panels, calls, routes, modules };
}
test("every new workspace mounts its shared module and restores the native panel", () => {
  const s = setup();
  for (const f of s.controller.features) {
    assert.equal(s.controller.open(f.key, f.tab), true);
    assert.equal(s.controller.current, f.key);
    const call = s.calls.at(-1);
    assert.equal(call.args.length, f.kind ? 3 : 2);
    if (f.kind) assert.equal(call.args[1], f.kind);
    assert.equal(
      s.panels["panel-" + f.tab].classList.contains("classic-workspace-open"),
      true,
    );
    s.controller.close();
    assert.equal(
      s.panels["panel-" + f.tab].children.filter((n) => n.tagName === "native")
        .length,
      1,
    );
    assert.equal(s.panels["panel-" + f.tab].children.length, 2);
  }
});
test("direct links cannot bypass role, parent-tab, or finance-tier access", () => {
  const s = setup("pastor");
  assert.equal(s.controller.open("child-safety", "operations"), false);
  assert.equal(s.controller.open("migration", "members"), false);
  assert.equal(s.controller.open("service-plans", "operations"), true);
  s.controller.close();
  s.context.profile.role = "admin";
  s.context.canAccess = () => false;
  assert.equal(s.controller.open("service-plans", "operations"), false);
  s.context.canAccess = () => true;
  s.context.advancedFinance = false;
  assert.equal(s.controller.open("event-refunds", "finance"), false);
  assert.equal(s.controller.open("migration", "operations"), false);
  assert.equal(s.controller.open("unknown", "settings"), false);
});
test("navigation invalidates in-flight responses, blocks stale writes, and removes owned dialogs", async () => {
  let resolve,
    requests = 0;
  const s = setup("admin", () => {
    requests++;
    return new Promise((r) => (resolve = r));
  });
  s.controller.open("service-plans", "operations");
  const old = s.calls.at(-1).context;
  let cleaned = 0;
  old.registerCleanup(() => cleaned++);
  const pending = old.request("/read");
  s.controller.open("migration", "members");
  resolve({ ok: true });
  await assert.rejects(pending, /workspace changed/);
  await assert.rejects(
    old.request("/write", { method: "POST" }),
    /no longer active/,
  );
  assert.equal(requests, 1);
  assert.equal(cleaned, 1);
  old.registerCleanup(() => cleaned++);
  assert.equal(cleaned, 2);
});
test("identity and access changes invalidate a mounted workspace request", async () => {
  const s = setup();
  s.controller.open("migration", "members");
  const old = s.calls.at(-1).context;
  s.context.token = "session-b";
  await assert.rejects(
    old.request("/write", { method: "POST" }),
    /no longer active/,
  );
  s.context.token = "session-a";
  s.context.profile.role = "pastor";
  await assert.rejects(old.request("/write"), /no longer active/);
});
test("missing module offers retry and navigation buttons use the classic destination", async () => {
  const s = setup();
  delete s.modules.ChurpayMigrations;
  s.controller.open("migration", "members");
  await Promise.resolve();
  const panel = s.panels["panel-members"],
    host = panel.children.at(-1),
    body = host.children[1];
  assert.equal(body.children[0].attributes.role, "alert");
  assert.match(body.children[1].textContent, /Retry loading/);
  s.modules.ChurpayMigrations = { render: (...args) => s.calls.push({ args }) };
  body.children[1].onclick();
  assert.equal(s.calls.length, 1);
  host.children[0].children[0].onclick();
  assert.deepEqual(s.routes.at(-1), ["members"]);
  panel.children[0].children[0].onclick();
  assert.deepEqual(s.routes.at(-1), ["members", "migration"]);
});
