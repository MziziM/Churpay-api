/* portal-auth-sunset.js — dresses the portal sign-in view in the locked sunset language: the illustration
   sprite, the wordmark, the church circle and the art panel. It never touches the ids the login scripts use. */
(function () {
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html';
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
  function boot() { injectSprite().then(dress); dress(); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
