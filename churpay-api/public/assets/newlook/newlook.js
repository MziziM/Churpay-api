/* The new look's page builders for the portals (founder 2026-11-11: "build exactly how you showed me on artifacts").
   The same helpers the church portal demo used (portal2/pages.js and index.html), so a rebuilt page is the demo's
   markup: R (a row), P (a panel of rows), T (tiles), TB (a table), SW (a status word), BT (a pill button),
   head (the header card: drawing, page name in bold, buttons, then the section's page pills), soft (the quiet page
   change). Drawings come from the Sunday objects picture sheet by id. Use inside an element with class "nl"
   (public/assets/newlook/newlook.css). Nothing here runs by itself. */
(function () {
  var SHEET = '/admin/illustrations-sunset.svg.html?v=20261111so';
  function E(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }

  // the picture sheet, once per page
  function loadDrawings() {
    if (document.getElementById('sunsetSprite') || document.getElementById('nlSprite')) return Promise.resolve();
    return fetch(SHEET, { cache: 'force-cache' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
      if (!t) return; var host = document.createElement('div'); host.id = 'nlSprite'; host.innerHTML = t; document.body.insertBefore(host, document.body.firstChild);
    }).catch(function () {});
  }
  // a drawing by id (the sheet keeps each drawing's own viewBox)
  function art(id, label) { return '<svg class="so" viewBox="0 0 96 96"' + (label ? ' role="img" aria-label="' + E(label) + '"' : ' aria-hidden="true"') + '><use href="#' + E(id) + '"/></svg>'; }
  function ic(id) { return '<span class="ic">' + art(id) + '</span>'; }

  // status is a word: grey when fine, ink when someone is needed
  function SW(word, need) { return '<span class="stw ' + (need ? 'warn' : 'good') + '">' + E(word) + '</span>'; }
  // words that do something are pill buttons; black only for the main action
  function BT(word, solid, attrs) { return '<button type="button" class="rbtn' + (solid ? ' solid' : '') + '"' + (attrs || '') + '>' + E(word) + '</button>'; }
  // a row: drawing, title, status word, detail, one button
  function R(id, title, word, need, sub, button) {
    return '<div class="row">' + ic(id) + '<div><b>' + E(title) + '</b><span class="s">' + (word ? SW(word, need) + ' · ' : '') + E(sub || '') + '</span></div>' + (button || '') + '</div>';
  }
  function P(h, p, rows, link, foot) {
    return '<section class="panel"><div class="ph"><div><h2>' + E(h) + '</h2>' + (p ? '<p>' + E(p) + '</p>' : '') + '</div>' + (link || '') + '</div><div class="rows">' + (rows || []).join('') + '</div>' + (foot || '') + '</section>';
  }
  function T(items) { return '<div class="tiles pg">' + (items || []).map(function (x) { return '<div class="tile"><span>' + E(x[0]) + '</span><b class="num">' + E(x[1]) + '</b>' + (x[2] ? '<small>' + E(x[2]) + '</small>' : '') + '</div>'; }).join('') + '</div>'; }
  function TB(cols, rows, right) {
    right = right || [];
    return '<div class="tablewrap"><table><thead><tr>' + cols.map(function (c, i) { return '<th' + (right.indexOf(i) >= 0 ? ' class="amt"' : '') + '>' + E(c) + '</th>'; }).join('') + '</tr></thead><tbody>' +
      rows.map(function (r) { return '<tr>' + r.map(function (c, i) { return '<td' + (right.indexOf(i) >= 0 ? ' class="amt"' : '') + '>' + c + '</td>'; }).join('') + '</tr>'; }).join('') + '</tbody></table></div>';
  }

  // the header card: the page's drawing and name in bold, its buttons, then the section's page pills
  // pills: [{ key, label, on, sub: [{ key, label, on }] }]
  function pills(list) {
    var on = null; (list || []).forEach(function (g) { if (g.on) on = g; });
    var h = '<nav class="pp' + (on && on.sub ? ' has-sub' : '') + '">' + (list || []).map(function (g) { return '<button type="button" class="pill1' + (g.on ? ' on' : '') + '" data-nl-go="' + E(g.key) + '">' + E(g.label) + '</button>'; }).join('') + '</nav>';
    if (on && on.sub) h += '<nav class="pp2">' + on.sub.map(function (p) { return '<button type="button" class="pill2' + (p.on ? ' on' : '') + '" data-nl-go="' + E(p.key) + '">' + E(p.label) + '</button>'; }).join('') + '</nav>';
    return h;
  }
  function head(opts) {
    opts = opts || {};
    var btns = (opts.buttons || []).map(function (b) { return '<button type="button" class="btn ' + (b.solid ? 'solid' : 'ghost') + '"' + (b.attrs || '') + '>' + E(b.label) + '</button>'; }).join('');
    return '<section class="pagehd"><div class="hd1"><span class="art">' + art(opts.drawing || 'ob-church') + '</span><h1>' + E(opts.title || '') + '</h1><div class="hello-btns">' + btns + '</div></div>' +
      (opts.pills && opts.pills.length > 1 ? '<div class="hd2">' + pills(opts.pills) + '</div>' : '') + '</section>';
  }

  // the quiet page change: the browser cross-fades the old page into the new one; the header card stays put
  function soft(fn, view) {
    var still = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    var h = view ? view.offsetHeight : 0; if (view) view.style.minHeight = h + 'px';
    var done = function () { requestAnimationFrame(function () { if (view) view.style.minHeight = ''; }); };
    if (document.startViewTransition && !still) { var t = document.startViewTransition(fn); t.finished.then(done, done); }
    else { fn(); done(); }
  }

  // money as South Africans write it: R1 500,50
  function money(n) { var p = Number(n || 0).toFixed(2).split('.'); return 'R' + Number(p[0]).toLocaleString('en-ZA').replace(/[,  ]/g, ' ') + ',' + p[1]; }

  window.NL = { E: E, art: art, ic: ic, SW: SW, BT: BT, R: R, P: P, T: T, TB: TB, head: head, pills: pills, soft: soft, money: money, loadDrawings: loadDrawings };
})();
