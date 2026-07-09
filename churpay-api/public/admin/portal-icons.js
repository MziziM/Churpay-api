(function () {
  "use strict";

  const ICONS = {
    home: '<path d="M3 10.5 12 3l9 7.5"/><path d="M5 10v10h5v-6h4v6h5V10"/>',
    finance: '<rect x="3" y="6" width="18" height="12" rx="3"/><path d="M3 10h18"/><path d="M7 15h4"/>',
    people: '<path d="M16 20v-2a4 4 0 0 0-4-4H7a4 4 0 0 0-4 4v2"/><circle cx="9.5" cy="7" r="4"/><path d="M22 20v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/>',
    church: '<path d="M12 3v18"/><path d="M8 7h8"/><path d="M5 21V11l7-4 7 4v10"/><path d="M9 21v-5a3 3 0 0 1 6 0v5"/>',
    comms: '<rect x="3" y="5" width="18" height="14" rx="3"/><path d="m4 7 8 6 8-6"/>',
    setup: '<path d="M4 21v-7"/><path d="M4 10V3"/><path d="M12 21v-9"/><path d="M12 8V3"/><path d="M20 21v-5"/><path d="M20 12V3"/><path d="M2 14h4"/><path d="M10 8h4"/><path d="M18 16h4"/>',
    overview: '<path d="M4 13h6V4H4z"/><path d="M14 20h6V4h-6z"/><path d="M4 20h6v-3H4z"/>',
    revenue: '<path d="M3 17 9 11l4 4 8-8"/><path d="M14 7h7v7"/>',
    churches: '<path d="M12 3v18"/><path d="M8 7h8"/><path d="M4 21V11l8-5 8 5v10"/>',
    onboarding: '<rect x="6" y="4" width="12" height="17" rx="2"/><path d="M9 4.5A2.5 2.5 0 0 1 11.5 2h1A2.5 2.5 0 0 1 15 4.5"/><path d="M9 11h6"/><path d="M9 15h4"/>',
    growth: '<path d="M12 3v4"/><path d="M12 17v4"/><path d="M3 12h4"/><path d="M17 12h4"/><path d="m5.6 5.6 2.8 2.8"/><path d="m15.6 15.6 2.8 2.8"/><path d="m18.4 5.6-2.8 2.8"/><path d="m8.4 15.6-2.8 2.8"/>',
    transactions: '<path d="M7 3h10v18l-2-1-2 1-2-1-2 1-2-1z"/><path d="M9 8h6"/><path d="M9 12h6"/><path d="M9 16h4"/>',
    funds: '<path d="M4 7h16v12H4z"/><path d="M4 10h16"/><path d="M8 15h2"/><path d="M16 15h.01"/>',
    forms: '<rect x="5" y="3" width="14" height="18" rx="2"/><path d="M9 7h6"/><path d="M9 11h6"/><path d="M9 15h3"/><path d="m14 15 1.5 1.5L19 13"/>',
    jobs: '<rect x="3" y="7" width="18" height="13" rx="3"/><path d="M9 7V5a2 2 0 0 1 2-2h2a2 2 0 0 1 2 2v2"/><path d="M3 12h18"/>',
    members: '<path d="M17 21v-2a5 5 0 0 0-5-5H7a5 5 0 0 0-5 5v2"/><circle cx="9.5" cy="7" r="4"/><path d="M19 8v6"/><path d="M22 11h-6"/>',
    details: '<path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/>',
    "member-check": '<path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="m16 11 2 2 4-4"/>',
    trash: '<path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v6"/><path d="M14 11v6"/>',
    audit: '<path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10"/><path d="m9 12 2 2 4-4"/>',
    qr: '<path d="M4 4h6v6H4z"/><path d="M14 4h6v6h-6z"/><path d="M4 14h6v6H4z"/><path d="M14 14h2"/><path d="M18 14h2v2"/><path d="M14 18h6"/>',
    checkin: '<path d="M15 3h4a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2h-4"/><path d="m10 17 5-5-5-5"/><path d="M15 12H3"/>',
    service: '<rect x="4" y="5" width="16" height="16" rx="3"/><path d="M8 3v4"/><path d="M16 3v4"/><path d="M4 10h16"/>',
    broadcast: '<path d="M4 13h3l9 5V6l-9 5H4z"/><path d="M18 9a4 4 0 0 1 0 6"/>',
    visitor: '<path d="M16 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="10" cy="7" r="4"/><path d="M19 8v6"/><path d="M22 11h-6"/>',
  };

  function iconMarkup(name) {
    const paths = ICONS[name];
    if (!paths) return "";
    return `<span class="portal-icon" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.15" stroke-linecap="round" stroke-linejoin="round">${paths}</svg></span>`;
  }

  function decorate(root) {
    const scope = root && root.querySelectorAll ? root : document;
    scope.querySelectorAll("[data-icon]").forEach((node) => {
      if (node.querySelector(":scope > .portal-icon")) return;
      const markup = iconMarkup(node.getAttribute("data-icon"));
      if (!markup) return;
      node.insertAdjacentHTML("afterbegin", markup);
      node.classList.add("has-portal-icon");
    });
  }

  window.decoratePortalIcons = decorate;

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => decorate(document));
  } else {
    decorate(document);
  }

  new MutationObserver((mutations) => {
    for (const mutation of mutations) {
      mutation.addedNodes.forEach((node) => {
        if (node.nodeType === 1) decorate(node);
      });
    }
  }).observe(document.documentElement, { childList: true, subtree: true });
})();
