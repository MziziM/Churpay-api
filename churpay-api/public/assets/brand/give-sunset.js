/* give-sunset.js — dresses the hosted giving page in the locked member-app language: the church header
   (wordmark + the church's logo), fund chips with illustrations, quick amounts, the amount with cents, and the
   "ways to pay" line. It never replaces the page script: chips drive #fundSelect, quick amounts drive #amount. */
(function () {
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html?v=20261111so';
  var FUND_ILLOS = [[/tithe/i, 'ob-coins'], [/offering|general/i, 'ob-gift'], [/build|church|campus|venue/i, 'ob-church'], [/mission|outreach|global|world/i, 'ob-globe'], [/youth|kids|children|camp/i, 'ob-tent'], [/benevolence|welfare|care|love|need/i, 'il-give'], [/project/i, 'ob-cert'], [/event|conference/i, 'ob-cal']];
  var QUICK = [50, 100, 200, 500];
  var state = { church: null };

  function $(s, r) { return (r || document).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function el(html) { var t = document.createElement('template'); t.innerHTML = html.trim(); return t.content.firstChild; }
  function illoFor(name) { for (var i = 0; i < FUND_ILLOS.length; i++) if (FUND_ILLOS[i][0].test(String(name || ''))) return FUND_ILLOS[i][1]; return 'ob-more'; }
  function injectSprite() {
    if (document.getElementById('sunsetSprite')) return;
    fetch(SPRITE_URL, { cache: 'force-cache' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
      if (!t) return; var host = document.createElement('div'); host.id = 'sunsetSprite'; host.setAttribute('aria-hidden', 'true'); host.style.cssText = 'position:absolute;width:0;height:0;overflow:hidden'; host.innerHTML = t; document.body.insertBefore(host, document.body.firstChild);
    }).catch(function () {});
  }

  /* ---------- church header: learns the church from the page's own context call ---------- */
  function watchContext() {
    var nativeFetch = window.fetch;
    window.fetch = function (input, init) {
      var url = typeof input === 'string' ? input : (input && input.url) || '';
      var p = nativeFetch.apply(this, arguments);
      if (/\/api\/public\/give\/context\?/.test(url)) {
        p.then(function (res) { try { res.clone().json().then(function (json) { var c = json && json.data && json.data.church; if (c) { state.church = c; renderHeader(); } }).catch(function () {}); } catch (e) {} });
      }
      return p;
    };
  }
  function sentence(v) { var t = String(v || '').trim(); return t && t === t.toUpperCase() && /[A-Z]/.test(t) ? t.charAt(0) + t.slice(1).toLowerCase() : t; }
  function loadChurch() {
    var m = window.location.pathname.match(/^\/g\/([^/?#]+)/i); if (!m) return;
    fetch('/api/public/give/context?joinCode=' + encodeURIComponent(decodeURIComponent(m[1]))).then(function (r) { return r.ok ? r.json() : null; }).then(function (json) { var c = json && json.data && json.data.church; if (c) { state.church = c; renderHeader(); } }).catch(function () {});
  }
  function renderHeader() {
    var card = $('.grid > .card'); if (!card) return;
    var hd = $('.sun-church-hd', card);
    var c = state.church || {};
    if (!c.name) { var st = $('#subtitle'); var t = st ? st.textContent.trim() : ''; if (t && !/loading|fetching/i.test(t)) c = { name: t.replace(/^Secure giving for\s+/i, '') }; }
    var logo = c.logoUrl ? '<img src="' + esc(c.logoUrl) + '" alt="' + esc(c.name || '') + '" />' : svg('ob-church');
    // a church with a logo leads with it, large: the visitor sees whose church this is (founder 2026-10-27)
    // the same church header as the app: the cover photo when the church has one, its logo large on it (2026-10-27),
    // held where the church dragged it in the portal (2026-10-28)
    function focusPos(f) { var n = function (v) { v = Math.round(Number(v)); return isFinite(v) ? Math.max(0, Math.min(100, v)) : 50; }; return f ? n(f.x) + '% ' + n(f.y) + '%' : '50% 50%'; }
    var hero = !!(c.logoUrl || c.coverUrl);
    var html = hero
      ? '<div class="sun-church-hd has-logo' + (c.coverUrl ? ' has-cover' : '') + '"><img class="wm" src="/assets/brand/churpay-wordmark.png" alt="Churpay" />' + (c.coverUrl ? '<div class="cover" style="background-image:url(\'' + esc(c.coverUrl) + '\');background-position:' + focusPos(c.coverFocus) + '"></div>' : '') + '<span class="big">' + logo + '</span></div>'
      : '<div class="sun-church-hd"><img class="wm" src="/assets/brand/churpay-wordmark.png" alt="Churpay" /><span class="lg">' + logo + '</span></div>';
    document.body.classList.toggle('sun-has-logo', hero);
    if (!hd) card.insertBefore(el(html), card.firstChild); else if (hd.getAttribute('data-html') !== html) hd.replaceWith(el(html));
    $('.sun-church-hd', card).setAttribute('data-html', html);
    var title = $('#title'), sub = $('#subtitle');
    if (title && c.name && !document.body.classList.contains('project-mode')) {
      // write only when the words change: a watcher on the subtitle re-runs this header, so writing the same
      // welcome line again set it off again and froze the page for every church with a welcome line (2026-11-11)
      if (title.textContent !== 'Give to ' + c.name) title.textContent = 'Give to ' + c.name;
      if (sub && c.welcomeLine) { if (sub.textContent !== c.welcomeLine) sub.textContent = c.welcomeLine; sub.classList.remove('sun-hide'); } else if (sub) sub.classList.add('sun-hide');
    }
  }

  /* ---------- funds as chips ---------- */
  function renderFunds() {
    var select = $('#fundSelect'); if (!select) return;
    var wrap = $('.fund-panel.fund-field') || select.parentNode;
    var opts = $$('option', select).filter(function (o) { return o.value; });
    var host = $('.sun-funds', wrap);
    if (!opts.length) { if (host) host.remove(); return; }
    var html = '<div class="sun-funds' + (opts.length > 4 ? ' many' : '') + '" role="radiogroup" aria-label="Fund">' + opts.map(function (o) { return '<button type="button" class="sun-fund' + (o.value === select.value ? ' on' : '') + '" data-fund="' + esc(o.value) + '" role="radio" aria-checked="' + (o.value === select.value) + '">' + svg(illoFor(o.textContent)) + '<span>' + esc(sentence(o.textContent)) + '</span></button>'; }).join('') + '</div>';
    if (!host) { host = el(html); wrap.appendChild(host); } else if (host.getAttribute('data-html') !== html) { var fresh = el(html); host.replaceWith(fresh); host = fresh; }
    host.setAttribute('data-html', html);
  }

  /* ---------- amount: quick amounts and cents ---------- */
  function renderQuick() {
    var stage = $('.amount-stage'); if (!stage || $('.sun-quick')) return;
    var q = el('<div class="sun-quick" aria-label="Quick amounts">' + QUICK.map(function (v) { return '<button type="button" data-quick="' + v + '">R' + v + '</button>'; }).join('') + '</div>');
    stage.parentNode.insertBefore(q, stage.nextSibling);
  }
  function syncQuick() {
    var input = $('#amount'); var v = input ? Number(String(input.value || '').replace(/[^\d.]/g, '')) : 0;
    $$('.sun-quick button').forEach(function (b) { b.classList.toggle('on', Number(b.getAttribute('data-quick')) === v); });
  }
  function formatCents() {
    var node = $('#amountDisplay'); if (!node) return;
    var text = node.textContent || '';
    if (node.getAttribute('data-sun') === text) return;
    var m = text.match(/^(.*?)[.,](\d{1,2})$/);
    if (m) { node.innerHTML = esc(m[1]) + '<i>,' + esc(m[2].length === 1 ? m[2] + '0' : m[2]) + '</i>'; node.setAttribute('data-sun', node.textContent); }
    else node.removeAttribute('data-sun');
  }
  function renderAlt() {
    var pay = $('#payBtn'); if (!pay || $('.sun-alt')) return;
    pay.parentNode.insertBefore(el('<p class="sun-alt">Card · receipt emailed</p>'), pay.nextSibling);
    if (pay.textContent.trim() === 'Continue') pay.textContent = 'Continue to pay';
  }

  function bind() {
    document.addEventListener('click', function (e) {
      var f = e.target.closest('.sun-fund');
      if (f) { var select = $('#fundSelect'); if (select) { select.value = f.getAttribute('data-fund'); select.dispatchEvent(new Event('change', { bubbles: true })); renderFunds(); } return; }
      var q = e.target.closest('[data-quick]');
      if (q) { var input = $('#amount'); if (input) { input.value = q.getAttribute('data-quick'); input.dispatchEvent(new Event('input', { bubbles: true })); syncQuick(); formatCents(); } return; }
      if (e.target.closest('.amount-display')) { var inp = $('#amount'); if (inp) inp.focus(); }
    });
    document.addEventListener('input', function (e) { if (e.target && e.target.id === 'amount') { syncQuick(); window.setTimeout(formatCents, 0); } });
    var select = $('#fundSelect');
    if (select) { new MutationObserver(renderFunds).observe(select, { childList: true }); select.addEventListener('change', renderFunds); }
    var display = $('#amountDisplay');
    if (display) new MutationObserver(function () { formatCents(); }).observe(display, { childList: true, characterData: true, subtree: true });
    var sub = $('#subtitle');
    if (sub) new MutationObserver(function () { renderHeader(); }).observe(sub, { childList: true, characterData: true, subtree: true });
    var pay = $('#payBtn');
    if (pay) new MutationObserver(function () { if (pay.textContent.trim() === 'Continue') pay.textContent = 'Continue to pay'; }).observe(pay, { childList: true, characterData: true, subtree: true });
  }

  function boot() { watchContext(); injectSprite(); loadChurch(); renderHeader(); renderFunds(); renderQuick(); renderAlt(); bind(); formatCents(); syncQuick(); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
