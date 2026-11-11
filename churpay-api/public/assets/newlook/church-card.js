/* The church's own card on a church's public pages (public pages demo, founder 2026-11-11): its cover edge to edge
   (held where the church set it), its logo on the cover's edge, its name and town. Reads only public endpoints.
   ChurpayChurchCard.mount(element, churchId, { replace: headerElement }) — the Churpay bar gives way once it shows. */
(function () {
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function initials(name) { return String(name || "").trim().split(/\s+/).filter(Boolean).slice(0, 2).map(function (w) { return w[0]; }).join("").toUpperCase() || "C"; }
  function mount(el, churchId, opts) {
    opts = opts || {};
    if (!el || !churchId) return;
    var base = "/api/public/churches/" + encodeURIComponent(churchId);
    fetch(base + "/visit").then(function (r) { return r.ok ? r.json() : null; }).then(function (d) {
      if (!d || !d.church) return;
      var c = d.church, look = d.look || {};
      var place = [c.city, c.province].filter(Boolean).join(", ");
      var cover = look.coverUrl ? String(look.coverUrl) : "";
      var focus = look.coverFocus || {};
      var pos = (Number.isFinite(+focus.x) ? +focus.x : 50) + "% " + (Number.isFinite(+focus.y) ? +focus.y : 50) + "%";
      el.className = "nl-church" + (cover ? " has-cover" : "");
      el.innerHTML = (cover ? '<div class="cov" style="background-image:url(\'' + esc(cover).replace(/'/g, "%27") + '\');background-position:' + pos + '"></div>' : "") +
        '<div class="logo"><img alt="" src="' + base + '/logo" onerror="var p=this.parentNode;p.textContent=\'' + esc(initials(c.name)) + '\'"></div>' +
        "<b>" + esc(c.name) + "</b><span>" + esc(place || look.welcomeLine || "") + "</span>";
      el.hidden = false;
      // a page's own display rule can beat [hidden]; the Churpay bar gives way for good
      if (opts.replace) { opts.replace.hidden = true; opts.replace.style.display = "none"; }
    }).catch(function () {});
  }
  window.ChurpayChurchCard = { mount: mount };
})();
