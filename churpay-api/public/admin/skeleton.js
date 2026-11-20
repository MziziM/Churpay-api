/* Skeleton loading for every portal (founder 2026-11-20: "when apps and portals are loading pages please make sure they
   are using skeleton loading"). The portals mark what is still coming with the word "Loading…" in some 150 places: a
   line under a title, a row in a table, a figure in a card. This file turns each of those into the shape of what is
   coming (bars that breathe) the moment it appears, and puts the real thing back the moment the page writes it.
   Nothing else changes: the page's own code still writes and replaces its placeholders exactly as before, the words
   stay in the page for screen readers, and buttons that say "Loading…" keep their words. Styles: beta-sunset.css. */
(function () {
  'use strict';
  if (window.ChurpaySkeleton) return;
  var LOADING = /^(loading\b|updating…$|…$|\.\.\.$)/i;
  var SKIP = 'button,a,option,select,textarea,input,label,title,script,style,[data-no-skeleton],.sunset-toast,[role="status"].toast';
  var BLOCK = 'p,div,td,th,li';

  function ownText(el) {
    var out = '';
    for (var n = el.firstChild; n; n = n.nextSibling) if (n.nodeType === 3) out += n.nodeValue;
    return out.replace(/\s+/g, ' ').trim();
  }
  function rows(count, table) {
    var wrap = document.createElement('span'); wrap.className = 'skel-rows' + (table ? ' is-table' : ''); wrap.setAttribute('aria-hidden', 'true');
    for (var i = 0; i < count; i++) {
      var row = document.createElement('span'); row.className = 'skel-row';
      if (!table) row.appendChild(document.createElement('i')).className = 'skel-sq';
      var lines = row.appendChild(document.createElement('span')); lines.className = 'skel-lines';
      lines.appendChild(document.createElement('i')).className = 'skel-l1';
      lines.appendChild(document.createElement('i')).className = 'skel-l2';
      if (table) row.appendChild(document.createElement('i')).className = 'skel-end';
      wrap.appendChild(row);
    }
    return wrap;
  }
  // a placeholder standing alone where a list, a table or a card's content will be: show rows, not one bar
  function standsAlone(el) {
    if (el.matches('td[colspan],th[colspan]')) return true;
    if (!el.matches(BLOCK)) return false;
    var parent = el.parentElement; if (!parent) return false;
    for (var n = parent.firstElementChild; n; n = n.nextElementSibling) if (n !== el) return false;
    return true;
  }
  function mark(el) {
    if (el.classList.contains('is-skel') || el.classList.contains('is-skel-block')) return;
    if (el.closest(SKIP) || el.closest('.skel-rows')) return;
    el.setAttribute('aria-busy', 'true');
    if (standsAlone(el)) {
      var table = el.matches('td,th');
      el.classList.add('is-skel-block');
      el.appendChild(rows(3, table));
    } else {
      el.classList.add('is-skel');
    }
  }
  function unmark(el) {
    el.classList.remove('is-skel', 'is-skel-block');
    el.removeAttribute('aria-busy');
    var extra = el.querySelectorAll(':scope > .skel-rows');
    for (var i = 0; i < extra.length; i++) extra[i].remove();
  }
  function scan(root) {
    if (!root || root.nodeType !== 1) return;
    var marked = root.querySelectorAll('.is-skel,.is-skel-block');
    for (var i = 0; i < marked.length; i++) if (!LOADING.test(ownText(marked[i]))) unmark(marked[i]);
    if (root.classList && (root.classList.contains('is-skel') || root.classList.contains('is-skel-block')) && !LOADING.test(ownText(root))) unmark(root);
    var walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, null);
    var found = [];
    for (var node = walker.nextNode(); node; node = walker.nextNode()) {
      var value = node.nodeValue;
      if (!value || value.length > 80) continue;
      if (LOADING.test(value.replace(/\s+/g, ' ').trim()) && node.parentElement) found.push(node.parentElement);
    }
    for (var k = 0; k < found.length; k++) if (LOADING.test(ownText(found[k]))) mark(found[k]);
  }

  var pending = new Set(), queued = false;
  function flush() {
    queued = false;
    var list = Array.from(pending); pending.clear();
    for (var i = 0; i < list.length; i++) if (list[i].isConnected) scan(list[i]);
  }
  function queue(node) {
    var el = node && (node.nodeType === 1 ? node : node.parentElement);
    if (!el) return;
    // a write inside a marked placeholder is judged from the placeholder itself
    var host = el.closest && el.closest('.is-skel,.is-skel-block');
    pending.add(host || el);
    if (!queued) { queued = true; (window.requestAnimationFrame || window.setTimeout)(flush); }
  }
  function start() {
    scan(document.body);
    new MutationObserver(function (records) {
      for (var i = 0; i < records.length; i++) {
        var r = records[i];
        if (r.type === 'characterData') { queue(r.target); continue; }
        queue(r.target);
        for (var k = 0; k < r.addedNodes.length; k++) if (r.addedNodes[k].nodeType === 1 && !(r.addedNodes[k].classList && r.addedNodes[k].classList.contains('skel-rows'))) queue(r.addedNodes[k]);
      }
    }).observe(document.body, { childList: true, subtree: true, characterData: true });
  }
  // a page of cards that is still loading: the cards in outline (the same shape beta-sunset.js uses for a whole tab)
  function cards(count) {
    var grid = document.createElement('div'); grid.className = 'nv-grid hy skel-grid'; grid.setAttribute('aria-busy', 'true'); grid.setAttribute('aria-label', 'Loading');
    for (var i = 0; i < (count || 3); i++) {
      var card = document.createElement('section'); card.className = 'card sunset skel-card';
      card.appendChild(document.createElement('i')).className = 'skel-title';
      card.appendChild(document.createElement('i')).className = 'skel-big';
      card.appendChild(rows(3, false));
      grid.appendChild(card);
    }
    return grid;
  }
  window.ChurpaySkeleton = { rows: rows, cards: cards, scan: function (root) { scan(root || document.body); } };
  if (document.body) start(); else document.addEventListener('DOMContentLoaded', start);
})();
