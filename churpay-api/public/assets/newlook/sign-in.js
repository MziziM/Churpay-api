/* sign-in.js: the portal sign-in pages in the new look (founder 2026-11-11). Puts each workspace's Sunday object on the
   page (church admin = church, owner = growth board, support = headset, sales = checklist), a drawing and ✕ on the
   sign-in pop-ups, and a plain show/hide eye on every password box. Never touches the ids the login scripts use. */
(function () {
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html?v=20261111so';
  var ART = { admin: 'ob-church', owner: 'il-growth', support: 'il-support', sales: 'ob-checklist' };
  function svg(id) { var wide = id.indexOf('il-') === 0; return '<svg viewBox="' + (wide ? '0 0 150 104' : '0 0 96 96') + '" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function injectSprite() {
    if (document.getElementById('sunsetSprite')) return;
    fetch(SPRITE_URL, { cache: 'force-cache' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
      if (!t) return; var host = document.createElement('div'); host.id = 'sunsetSprite'; host.setAttribute('aria-hidden', 'true');
      host.style.cssText = 'position:absolute;width:0;height:0;overflow:hidden'; host.innerHTML = t; document.body.insertBefore(host, document.body.firstChild);
    }).catch(function () {});
  }
  function paintArt(view) {
    var id = ART[view.getAttribute('data-for')] || ART.admin;
    Array.prototype.forEach.call(view.querySelectorAll('[data-art]'), function (slot) {
      if (slot.getAttribute('data-art-id') === id) return;
      slot.setAttribute('data-art-id', id); slot.innerHTML = svg(id);
    });
  }
  /* pop-ups: the forgot-password one shows a person asking, the new-password one the keys; ✕ cancels like Cancel */
  var X = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M6 6l12 12M18 6L6 18"/></svg>';
  function dressDialogs() {
    Array.prototype.forEach.call(document.querySelectorAll('dialog.workspace-prompt-dialog'), function (dlg) {
      var head = dlg.querySelector('.dialog-head'); if (!head || head.getAttribute('data-nl')) return;
      head.setAttribute('data-nl', '1');
      var art = document.createElement('span'); art.className = 'nl-dlg-art'; head.insertBefore(art, head.firstChild);
      var x = document.createElement('button'); x.type = 'button'; x.className = 'nl-dlg-x'; x.setAttribute('aria-label', 'Close'); x.innerHTML = X;
      x.addEventListener('click', function () { var c = dlg.querySelector('[value="cancel"]'); if (c && !c.classList.contains('hidden')) c.click(); else dlg.close('cancel'); });
      var title = head.querySelector('h3'); if (title && title.nextSibling) head.insertBefore(x, title.nextSibling); else head.appendChild(x);
      var paint = function () {
        var input = dlg.querySelector('input');
        var id = dlg.id === 'promptDialog' ? (input && input.type === 'password' ? 'il-keys' : 'ob-ask') : 'ob-checklist';
        art.innerHTML = svg(id);
      };
      new MutationObserver(function () { if (dlg.open) paint(); }).observe(dlg, { attributes: true, attributeFilter: ['open'] });
      paint();
    });
  }
  /* show / hide on every password box, including the pop-ups */
  var EYE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 12s3.6-7 10-7 10 7 10 7-3.6 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>';
  var EYE_OFF = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3l18 18"/><path d="M10.6 5.1A10.9 10.9 0 0 1 12 5c6.4 0 10 7 10 7a17.6 17.6 0 0 1-3.2 4.1M6.6 6.6C3.8 8.4 2 12 2 12s3.6 7 10 7a9.7 9.7 0 0 0 5.4-1.6"/><path d="M9.9 9.9a3 3 0 0 0 4.2 4.2"/></svg>';
  function pwEyes() {
    if (!document.getElementById('pwEyeStyle')) {
      var st = document.createElement('style'); st.id = 'pwEyeStyle';
      st.textContent = '.pw-eye-wrap{position:relative;display:block;width:100%}.pw-eye-wrap>input{width:100%;box-sizing:border-box;padding-right:48px!important}' +
        '.pw-eye{position:absolute;right:5px;top:50%;transform:translateY(-50%);width:38px;height:38px;border:0;background:transparent;display:grid;place-items:center;cursor:pointer;border-radius:10px;padding:0}' +
        '.pw-eye svg{width:20px;height:20px;display:block}.pw-eye[hidden]{display:none}';
      document.head.appendChild(st);
    }
    Array.prototype.forEach.call(document.querySelectorAll('input[type="password"]:not([data-pw-eye])'), function (inp) {
      inp.setAttribute('data-pw-eye', '1');
      var wrap = document.createElement('span'); wrap.className = 'pw-eye-wrap';
      inp.parentNode.insertBefore(wrap, inp); wrap.appendChild(inp);
      var b = document.createElement('button'); b.type = 'button'; b.className = 'pw-eye'; b.setAttribute('aria-label', 'Show password'); b.setAttribute('aria-pressed', 'false'); b.innerHTML = EYE;
      b.addEventListener('click', function () {
        var show = inp.type === 'password'; inp.type = show ? 'text' : 'password';
        b.setAttribute('aria-label', show ? 'Hide password' : 'Show password'); b.setAttribute('aria-pressed', show ? 'true' : 'false'); b.innerHTML = show ? EYE_OFF : EYE; inp.focus();
      });
      if (inp.form) inp.form.addEventListener('submit', function () { if (inp.type === 'text' && b.getAttribute('aria-pressed') === 'true') b.click(); }, true);
      wrap.appendChild(b);
      // the shared pop-up input is reused for email and password prompts: the eye shows only for a password
      new MutationObserver(function () {
        if (inp.type === 'password') { b.hidden = false; b.setAttribute('aria-pressed', 'false'); b.setAttribute('aria-label', 'Show password'); b.innerHTML = EYE; }
        else if (b.getAttribute('aria-pressed') !== 'true') b.hidden = true;
      }).observe(inp, { attributes: true, attributeFilter: ['type'] });
    });
  }
  function boot() {
    injectSprite();
    var view = document.querySelector('section.nl-auth');
    if (view) { paintArt(view); new MutationObserver(function () { paintArt(view); }).observe(view, { attributes: true, attributeFilter: ['data-for'] }); }
    dressDialogs();
    pwEyes();
    var pending = 0;
    new MutationObserver(function () { if (pending) return; pending = setTimeout(function () { pending = 0; pwEyes(); }, 40); }).observe(document.body, { childList: true, subtree: true });
    // a prompt can turn its input into a password box after the page has loaded
    Array.prototype.forEach.call(document.querySelectorAll('dialog.workspace-prompt-dialog input:not([data-pw-eye])'), function (inp) {
      var mo = new MutationObserver(function () { if (inp.type === 'password') { mo.disconnect(); pwEyes(); } });
      mo.observe(inp, { attributes: true, attributeFilter: ['type'] });
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
