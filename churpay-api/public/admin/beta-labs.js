/* beta-labs.js — features under test (founder 2026-10-27: "should not be public let them be tested by me only").
   The owner switches them on per church (owner portal › church › Test features); the portal shows their pills only
   when /api/admin/labs lists them. Fires 'churpay:labs' so beta-app re-checks which pills to show. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var labs = { codes: [], has: function (code) { return labs.codes.indexOf(code) >= 0; } };
  window.ChurpayLabs = labs;
  // a refresh on #life/pass-it-on or #giving/gear: the portal restores its route before these pills exist, so open it here
  var wanted = /^#(life|giving)\/(pass-it-on|gear)$/.exec(window.location.hash || '');
  function reopen() {
    if (!wanted) return;
    var tries = 0;
    var timer = window.setInterval(function () {
      tries += 1;
      var nav = document.querySelector('#nav button[data-tab="' + wanted[1] + '"]');
      var pill = document.querySelector('.panel[data-panel="' + wanted[1] + '"] .section-tabs button[data-section="' + wanted[2] + '"]');
      if (nav && !nav.hidden && pill && !pill.hidden) {
        window.clearInterval(timer);
        if (!nav.classList.contains('active')) nav.click();
        window.setTimeout(function () { pill.click(); }, 150);
        wanted = null;
      } else if (tries > 40) window.clearInterval(timer);
    }, 250);
  }
  function load() {
    var token = ''; try { token = localStorage.getItem(TOKEN_KEY) || ''; } catch (e) {}
    if (!token) return;
    fetch('/api/admin/labs', { headers: { Authorization: 'Bearer ' + token }, credentials: 'same-origin' })
      .then(function (res) { return res.ok ? res.json() : { codes: [] }; })
      .then(function (json) { labs.codes = (json && json.codes) || []; window.dispatchEvent(new Event('churpay:labs')); reopen(); })
      .catch(function () {});
  }
  load();
  window.addEventListener('storage', function (e) { if (e.key === TOKEN_KEY) load(); });
})();
