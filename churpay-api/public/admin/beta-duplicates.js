/* beta-duplicates.js — People › possible duplicates (founder 2026-09-29: "lesedi accounts are duplicates").
   Records that share a name, phone or email show as one card above the directory. Review opens the portal's centred
   sheet: pick the one to keep (the app sign-in is suggested) and merge — everything on the others moves onto them. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || json.message || ('HTTP ' + res.status)); err.status = res.status; throw err; } return json; }); });
  }
  function dayWord(iso) { if (!iso) return ''; var d = new Date(iso); return isNaN(d) ? '' : d.getDate() + ' ' + ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][d.getMonth()] + ' ' + d.getFullYear(); }
  function money(n) { return 'R' + Math.round(Number(n || 0)).toLocaleString('en-ZA').replace(/[, ]/g, ' '); }
  var REASON = { name: 'same name', phone: 'same phone', email: 'same email' };
  function reasonsWord(g) { return g.reasons.map(function (r) { return REASON[r] || r; }).join(', '); }

  // The name the merge keeps: the same name typed twice keeps the tidier spelling, as the server does.
  function tidy(n) { return String(n || '').trim().replace(/\s+/g, ' '); }
  function caps(n) { return (tidy(n).match(/[A-Z]/g) || []).length; }
  function keptName(kept, people) {
    var best = tidy(kept.fullName);
    people.forEach(function (p) { if (tidy(p.fullName).toLowerCase() === best.toLowerCase() && caps(p.fullName) > caps(best)) best = tidy(p.fullName); });
    return best;
  }
  function closeModal() { var m = document.getElementById('betaDupModal'); if (m) m.remove(); }
  function openReview(group, done) {
    closeModal();
    var keep = group.recommendedKeepId || group.people[0].id;
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaDupModal';
    function personRow(p) {
      var facts = [p.phone, p.email, p.memberId ? 'No. ' + p.memberId : null, 'added ' + dayWord(p.createdAt), p.giftCount ? p.giftCount + (p.giftCount === 1 ? ' gift' : ' gifts') + ' · ' + money(p.giftTotal) : 'no giving yet'].filter(Boolean).join(' · ');
      var on = p.id === keep;
      return '<div class="act" role="radio" tabindex="0" aria-checked="' + on + '" data-keep="' + esc(p.id) + '">' + svg('ob-profile') +
        '<span><b>' + esc(p.fullName) + (p.id === group.recommendedKeepId ? ' · suggested' : '') + '</b><small>' + esc(facts) + '</small></span>' +
        '<span class="rw-pair" style="display:inline-flex;gap:8px;align-items:center">' + (p.canSignIn ? stw('ok', 'Uses the app') : stw('off', 'Office record')) +
        '<i class="ti ' + (on ? 'ti-circle-dot-filled' : 'ti-circle') + '" aria-hidden="true"></i></span></div>';
    }
    function paint() {
      var kept = group.people.filter(function (p) { return p.id === keep; })[0];
      var signInMoves = kept && !kept.canSignIn && group.people.some(function (p) { return p.canSignIn && p.id !== keep; });
      wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>Is this the same person?</b><span>' + esc(group.people.length + ' records · ' + reasonsWord(group)) + '</span></div><i class="ti ti-x" data-dup-close></i></div>' +
        '<p class="tiny">Tap the record to keep. Everything on the others (giving, saved cards, check-ins, households, teams, forms and messages) moves onto it, and details it is missing are filled from them. The others are closed and can no longer sign in. This cannot be undone.</p>' +
        '<div class="rows serve-pick">' + group.people.map(personRow).join('') + '</div>' +
        (signInMoves ? '<p class="tiny">The app sign-in on the other record comes across, so they keep signing in with the same phone.</p>' : '') +
        (kept && kept.canSignIn && group.people.some(function (p) { return p.canSignIn && p.id !== keep; }) ? '<p class="tiny">More than one of these uses the app. Only the kept one\u2019s sign-in (' + esc(kept.phone || kept.email || 'its phone') + ') keeps working; tell them to sign in with it.</p>' : '') +
        '<div class="cal-error" hidden></div>' +
        '<div class="mf"><button type="button" class="btn ghost sm" data-dup-apart>Not the same person</button><button type="button" class="btn ghost sm" data-dup-close>Cancel</button><button type="submit" class="chip dark">Merge into ' + esc(kept ? keptName(kept, group.people) : 'this record') + '</button></div></form>';
    }
    paint();
    document.body.appendChild(wrap);
    function showError(err) { var box = $('.cal-error', wrap); if (box) { box.hidden = false; box.textContent = err.message || 'Could not merge.'; } }
    function pick(id) { keep = id; paint(); var r = wrap.querySelector('[data-keep="' + id + '"]'); if (r) r.focus(); }
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-dup-close]')) { closeModal(); return; }
      var r = e.target.closest('[data-keep]'); if (r) { pick(r.getAttribute('data-keep')); return; }
      var apart = e.target.closest('[data-dup-apart]');
      if (apart) { apart.disabled = true; api('/api/admin/people/duplicates/dismiss', { method: 'POST', body: { key: group.key } }).then(function () { closeModal(); done('', true); }).catch(function (err) { apart.disabled = false; showError(err); }); }
    });
    wrap.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-keep]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); pick(r.getAttribute('data-keep')); } });
    wrap.addEventListener('submit', function (e) {
      e.preventDefault();
      var kept = group.people.filter(function (p) { return p.id === keep; })[0];
      var others = group.people.filter(function (p) { return p.id !== keep; });
      var name = keptName(kept, group.people);
      if (!window.confirm('Merge ' + others.map(function (p) { return tidy(p.fullName); }).join(', ') + ' into one record for ' + name + '? This cannot be undone.')) return;
      var btn = $('button[type="submit"]', wrap); btn.disabled = true; btn.textContent = 'Merging…';
      api('/api/admin/people/merge', { method: 'POST', body: { keepMemberPk: keep, mergeMemberPks: others.map(function (p) { return p.id; }) } })
        .then(function () { closeModal(); done(name); })
        .catch(function (err) { btn.disabled = false; btn.textContent = 'Merge into ' + name; showError(err); });
    });
  }

  function render(host, opts) {
    opts = opts || {};
    api('/api/admin/people/duplicates').then(function (d) {
      var groups = (d && d.groups) || [];
      if (!groups.length) { host.innerHTML = ''; return; }
      host.innerHTML = '<section class="card sunset" style="margin-bottom:14px"><h3>Possible duplicates</h3><div class="sub">' + esc(groups.length === 1 ? 'One person looks like they are on Churpay twice' : groups.length + ' people look like they are on Churpay twice') + '</div><div class="rows">' +
        groups.map(function (g, i) {
          var names = g.people.map(function (p) { return p.fullName; });
          return '<div>' + svg('ob-people') + '<span><b>' + esc(names[0]) + '</b><small>' + esc(g.people.length + ' records · ' + reasonsWord(g) + (g.people.some(function (p) { return p.canSignIn; }) ? ' · one uses the app' : '')) + '</small></span><span class="row-acts"><button type="button" data-dup-review="' + i + '">Review</button></span></div>';
        }).join('') + '</div></section>';
      host.onclick = function (e) {
        var b = e.target.closest('[data-dup-review]'); if (!b) return;
        openReview(groups[Number(b.getAttribute('data-dup-review'))], function (name, apart) {
          if (typeof opts.toast === 'function') opts.toast(apart ? 'Kept apart. They will not be suggested again.' : 'Merged into ' + name + '.');
          render(host, opts);
          if (!apart && typeof opts.onMerged === 'function') opts.onMerged();
        });
      };
    }).catch(function () { host.innerHTML = ''; });
  }
  window.ChurpayDuplicates = { render: render };
})();
