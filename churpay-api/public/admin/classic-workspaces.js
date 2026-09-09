(function () {
  "use strict";
  const administrators = ["admin", "super"];
  const planningReaders = [
    ...administrators,
    "pastor",
    "finance",
    "accountant",
    "kids_team",
    "connect_group_leader",
    "prayer_team_lead",
    "volunteer",
    "usher",
    "teacher",
  ];
  const features = [
    {
      key: "service-plans",
      tab: "operations",
      title: "Service plans",
      module: "ChurpayPlanning",
      kind: "plans",
      roles: planningReaders,
    },
    {
      key: "volunteer-coordination",
      tab: "operations",
      title: "Volunteer coordination",
      module: "ChurpayPlanning",
      kind: "volunteers",
      roles: planningReaders,
    },
    {
      key: "rooms-equipment",
      tab: "operations",
      title: "Rooms and equipment",
      module: "ChurpayPlanning",
      kind: "resources",
      roles: planningReaders,
    },
    {
      key: "child-safety",
      tab: "operations",
      title: "Child safety",
      module: "ChurpayChildSafety",
      roles: [...administrators, "kids_team", "teacher"],
    },
    {
      key: "group-workspace",
      tab: "operations",
      title: "Group discussions and approvals",
      module: "ChurpayGroupWorkspace",
    },
    {
      key: "household-events",
      tab: "operations",
      title: "Household events and waitlist",
      module: "ChurpayEventHouseholds",
      roles: administrators,
    },
    {
      key: "migration",
      tab: "members",
      title: "Migration",
      module: "ChurpayMigrations",
      roles: administrators,
    },
    {
      key: "event-refunds",
      tab: "finance",
      title: "Event ticket refunds",
      module: "ChurpayEventRefunds",
      roles: [...administrators, "finance", "accountant"],
      advancedFinance: true,
    },
    {
      key: "support",
      tab: "settings",
      title: "Support",
      module: "ChurpaySupportContinuity",
      kind: "support",
      roles: administrators,
    },
    {
      key: "activation",
      tab: "settings",
      title: "Activation checklist",
      module: "ChurpaySupportContinuity",
      kind: "activation",
      roles: administrators,
    },
  ];
  const titles = {
    operations: "Church Life",
    members: "People",
    finance: "Finance",
    settings: "Setup",
  };
  function create({
    getContext,
    request,
    navigate,
    document = window.document,
    modules = window,
  }) {
    let active = null,
      generation = 0;
    const navs = new Map();
    const node = (tag, text) => {
      const n = document.createElement(tag);
      if (text !== undefined) n.textContent = text;
      return n;
    };
    const visible = (feature) => {
      const context = getContext();
      return (
        !!context.token &&
        !!context.profile &&
        context.canAccess(feature.tab) &&
        (!feature.roles ||
          feature.roles.includes(String(context.profile.role).toLowerCase())) &&
        (!feature.advancedFinance || context.advancedFinance)
      );
    };
    function button(label, action) {
      const n = node("button", label);
      n.type = "button";
      n.className = "btn ghost";
      n.onclick = action;
      return n;
    }
    function refreshNavigation() {
      for (const tab of Object.keys(titles)) {
        const panel = document.getElementById("panel-" + tab);
        if (!panel) continue;
        let nav = navs.get(tab);
        if (!nav) {
          nav = node("nav");
          nav.className = "classic-workspace-nav";
          nav.setAttribute("aria-label", titles[tab] + " workspaces");
          panel.prepend(nav);
          navs.set(tab, nav);
        }
        nav.replaceChildren();
        const items = features.filter((f) => f.tab === tab && visible(f));
        nav.hidden = !items.length;
        for (const feature of items) {
          const b = button(feature.title, () =>
            navigate(feature.tab, feature.key),
          );
          b.dataset.classicWorkspace = feature.key;
          if (active?.key === feature.key)
            b.setAttribute("aria-current", "page");
          nav.append(b);
        }
      }
    }
    function close() {
      generation++;
      if (active) {
        for (const cleanup of active.cleanups) cleanup();
        active.host.remove();
        active.panel.classList.remove("classic-workspace-open");
      }
      active = null;
      refreshNavigation();
    }
    function open(key, tab) {
      const feature = features.find((f) => f.key === key && f.tab === tab);
      if (!feature || !visible(feature)) return false;
      close();
      const context = getContext(),
        panel = document.getElementById("panel-" + tab);
      if (!panel) return false;
      const host = node("section");
      host.className = "classic-workspace-host";
      const header = node("header"),
        heading = node("h2", feature.title);
      heading.tabIndex = -1;
      heading.id = "classic-workspace-title";
      host.setAttribute("aria-labelledby", heading.id);
      header.append(
        button("Back to " + titles[tab], () => navigate(tab)),
        heading,
      );
      const body = node("div");
      body.className = "classic-workspace-content";
      host.append(header, body);
      panel.append(host);
      panel.classList.add("classic-workspace-open");
      active = { key, panel, host, cleanups: [] };
      const turn = generation,
        token = context.token;
      refreshNavigation();
      heading.focus({ preventScroll: true });
      const current = () =>
        active?.host === host &&
        turn === generation &&
        getContext().token === token &&
        visible(feature);
      const guardedRequest = async (path, options) => {
        if (!current())
          throw new Error(
            "This workspace is no longer active. Open it again before continuing.",
          );
        const result = await request(path, options);
        if (!current())
          throw new Error(
            "The workspace changed while loading. Open it again to refresh.",
          );
        return result;
      };
      const render = async () => {
        try {
          const module = modules[feature.module];
          if (!module?.render)
            throw new Error(
              "This workspace could not load. Refresh the portal to retry.",
            );
          const args = [
            body,
            ...(feature.kind ? [feature.kind] : []),
            {
              request: guardedRequest,
              profile: { ...context.profile },
              registerCleanup: (cleanup) => {
                if (current()) active.cleanups.push(cleanup);
                else cleanup();
              },
            },
          ];
          await module.render(...args);
        } catch (error) {
          if (!current()) return;
          body.replaceChildren();
          const notice = node("p", error.message);
          notice.setAttribute("role", "alert");
          body.append(
            notice,
            button("Retry loading " + feature.title, () => open(key, tab)),
          );
        }
      };
      void render();
      return true;
    }
    return {
      open,
      close,
      refreshNavigation,
      get current() {
        return active?.key || null;
      },
      features,
    };
  }
  window.ChurpayClassicWorkspaces = { create, features };
})();
