/* portal-auth-sunset.js — dresses the portal sign-in view in the locked sunset language: the illustration
   sprite, the wordmark, the church circle and the art panel. It never touches the ids the login scripts use. */
(function () {
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html?v=20261111so';
  function $(s, r) { return (r || document).querySelector(s); }
  function svg(id, vb) { return '<svg viewBox="' + (vb || '0 0 64 60') + '" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function el(html) { var t = document.createElement('template'); t.innerHTML = html.trim(); return t.content.firstChild; }
  function injectSprite() {
    if (document.getElementById('sunsetSprite')) return Promise.resolve();
    return fetch(SPRITE_URL, { cache: 'force-cache' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
      if (!t) return; var host = document.createElement('div'); host.id = 'sunsetSprite'; host.setAttribute('aria-hidden', 'true'); host.style.cssText = 'position:absolute;width:0;height:0;overflow:hidden'; host.innerHTML = t; document.body.insertBefore(host, document.body.firstChild);
    }).catch(function () {});
  }
  function isDark() { return document.documentElement.getAttribute('data-theme') === 'dark'; }
  function dress() {
    var view = $('#authView.portal-auth, #workspaceAuthView.portal-auth'); if (!view || view.getAttribute('data-sunset')) return;
    view.setAttribute('data-sunset', '1');
    var visual = $('.portal-auth-visual', view);
    if (visual && !$('.sun-art', visual)) visual.appendChild(el('<div class="sun-art">' + svg('il-sunday', '0 0 392 150') + '</div>'));
    var lockup = $('.auth-brand-lockup', view);
    if (lockup) {
      var img = $('img', lockup);
      if (img) { img.src = isDark() ? '/assets/brand/churpay-wordmark-light.png' : '/assets/brand/churpay-wordmark.png'; img.alt = 'Churpay'; }
      if (!$('.sun-church', lockup)) lockup.appendChild(el('<span class="sun-church">' + svg('ob-church') + '</span>'));
    }
    var card = $('.auth-card', view);
    if (card && !$('.sun-foot', card)) card.appendChild(el('<div class="sun-foot">' + svg('il-usher', '0 0 150 104') + '</div>'));
  }
  /* Show / hide on every password box (sign-in, change password, PINs), including forms drawn later. */
  var PW_EYE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 12s3.6-7 10-7 10 7 10 7-3.6 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>';
  var PW_EYE_OFF = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3l18 18"/><path d="M10.6 5.1A10.9 10.9 0 0 1 12 5c6.4 0 10 7 10 7a17.6 17.6 0 0 1-3.2 4.1M6.6 6.6C3.8 8.4 2 12 2 12s3.6 7 10 7a9.7 9.7 0 0 0 5.4-1.6"/><path d="M9.9 9.9a3 3 0 0 0 4.2 4.2"/></svg>';
  function pwEyes(root) {
    if (!document.getElementById('pwEyeStyle')) {
      var st = document.createElement('style'); st.id = 'pwEyeStyle';
      st.textContent = '.pw-eye-wrap{position:relative;display:block;width:100%}.pw-eye-wrap>input{width:100%;box-sizing:border-box;padding-right:48px!important}' +
        '.pw-eye{position:absolute;right:6px;top:50%;transform:translateY(-50%);width:38px;height:38px;border:0;background:transparent;color:inherit;opacity:.6;display:grid;place-items:center;cursor:pointer;border-radius:10px;padding:0}' +
        '.pw-eye:hover{opacity:1}.pw-eye:focus-visible{outline:2px solid #087F73;outline-offset:2px;opacity:1}.pw-eye svg{width:20px;height:20px;display:block}';
      document.head.appendChild(st);
    }
    Array.prototype.forEach.call((root || document).querySelectorAll('input[type="password"]:not([data-pw-eye])'), function (inp) {
      inp.setAttribute('data-pw-eye', '1');
      var wrap = document.createElement('span'); wrap.className = 'pw-eye-wrap';
      inp.parentNode.insertBefore(wrap, inp); wrap.appendChild(inp);
      var b = document.createElement('button'); b.type = 'button'; b.className = 'pw-eye'; b.setAttribute('aria-label', 'Show password'); b.setAttribute('aria-pressed', 'false'); b.innerHTML = PW_EYE;
      b.addEventListener('click', function () {
        var show = inp.type === 'password'; inp.type = show ? 'text' : 'password';
        b.setAttribute('aria-label', show ? 'Hide password' : 'Show password'); b.setAttribute('aria-pressed', show ? 'true' : 'false'); b.innerHTML = show ? PW_EYE_OFF : PW_EYE; inp.focus();
      });
      // never leave a password showing once the form is sent
      if (inp.form) inp.form.addEventListener('submit', function () { if (inp.type === 'text') b.click(); }, true);
      wrap.appendChild(b);
    });
  }
  function watchPwEyes() {
    pwEyes(document);
    var pending = 0;
    new MutationObserver(function (muts) {
      if (pending) return;
      for (var i = 0; i < muts.length; i++) { var m = muts[i]; for (var j = 0; j < m.addedNodes.length; j++) { var n = m.addedNodes[j]; if (n.nodeType === 1 && (n.matches('input[type="password"]') || n.querySelector('input[type="password"]:not([data-pw-eye])'))) { pending = setTimeout(function () { pending = 0; pwEyes(document); }, 30); return; } } }
    }).observe(document.body, { childList: true, subtree: true });
  }
  function boot() { injectSprite().then(dress); dress(); watchPwEyes(); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
