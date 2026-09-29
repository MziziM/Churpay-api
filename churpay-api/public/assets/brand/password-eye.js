/* Show / hide eye on every password box of a page, including boxes drawn later (same as the portal sign-in). */
(function () {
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
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', watchPwEyes); else watchPwEyes();
})();
