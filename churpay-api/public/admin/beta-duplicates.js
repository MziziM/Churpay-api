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
  // the portal's own confirm sheet (beta-app.js betaConfirm), never the browser's "api.churpay.com says" pop-up
  function ask(message, title, confirmText) {
    return window.betaConfirm ? window.betaConfirm(message, { title: title, confirmText: confirmText }) : Promise.resolve(window.confirm(message));
  }
  function note(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3600); }
  function closeModal() { var m = document.getElementById('betaDupModal'); if (m) m.remove(); }
  function openReview(group, done) {
    closeModal();
    var keep = group.recommendedKeepId || group.people[0].id;
    var bothApp = false;
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaDupModal';
    function personRow(p) {
      var facts = [p.role ? String(p.role).charAt(0).toUpperCase() + String(p.role).slice(1).replace(/_/g, ' ') : null, p.phone, p.email, p.memberId ? 'No. ' + p.memberId : null, 'added ' + dayWord(p.createdAt), p.giftCount ? p.giftCount + (p.giftCount === 1 ? ' gift' : ' gifts') + ' · ' + money(p.giftTotal) : 'no giving yet'].filter(Boolean).join(' · ');
      var on = p.id === keep;
      return '<div class="act" role="radio" tabindex="0" aria-checked="' + on + '" data-keep="' + esc(p.id) + '">' + svg('ob-profile') +
        '<span><b>' + esc(p.fullName) + (p.id === group.recommendedKeepId ? ' · suggested' : '') + '</b><small>' + esc(facts) + '</small></span>' +
        '<span class="rw-pair" style="display:inline-flex;gap:8px;align-items:center">' + (p.canSignIn ? stw('ok', 'Signs in') : stw('off', 'Office record')) +
        '<i class="ti ' + (on ? 'ti-circle-dot-filled' : 'ti-circle') + '" aria-hidden="true"></i></span></div>';
    }
    function paint() {
      var kept = group.people.filter(function (p) { return p.id === keep; })[0];
      var others = group.people.filter(function (p) { return p.id !== keep; });
      var appOther = others.filter(function (p) { return p.canSignIn; })[0];
      var signInMoves = kept && !kept.canSignIn && !!appOther;
      // what they sign in with afterwards, worked out the way the server merges (founder 2026-09-29: a merge lost his login)
      var loginPhone = signInMoves ? (appOther.phone || kept.phone) : (kept && (kept.phone || (others.filter(function (p) { return p.phone; })[0] || {}).phone));
      var loginEmail = signInMoves ? (appOther.email || kept.email) : (kept && (kept.email || (others.filter(function (p) { return p.email; })[0] || {}).email));
      var loginWith = [loginPhone, loginEmail].filter(Boolean).join(' or ') || 'no phone or email yet';
      var passwordOf = signInMoves ? 'the password of the record that signs in' : 'the kept record\u2019s password';
      bothApp = !!(kept && kept.canSignIn && appOther);
      wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>Is this the same person?</b><span>' + esc(group.people.length + ' records · ' + reasonsWord(group)) + '</span></div><i class="ti ti-x" data-dup-close></i></div>' +
        '<p class="tiny">Tap the record to keep. Everything on the others (giving, saved cards, check-ins, households, teams, forms and messages) moves onto it, and details it is missing are filled from them. The others are closed. You can undo a merge for 30 days.</p>' +
        '<div class="rows serve-pick">' + group.people.map(personRow).join('') + '</div>' +
        '<div style="display:block;margin:10px 0;padding:12px 14px;border-radius:14px;background:var(--page);color:var(--ink);font-size:13px;line-height:1.5"><b>After merging they sign in with ' + esc(loginWith) + '</b> and ' + esc(passwordOf) + '.' +
        (bothApp ? ' ' + esc(appOther.phone || appOther.email || 'The other login') + ' is kept as their other ' + (appOther.phone ? 'number' : 'email') + ' and still signs in, with the kept record\u2019s password; the other record\u2019s own password stops working.' : '') + '</div>' +
        (bothApp ? '<label class="fld check"><input type="checkbox" name="understood"> <span>I understand ' + esc(appOther.phone || appOther.email || 'the other login') + ' will sign in with the kept record\u2019s password</span></label>' : '') +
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
      var tick = wrap.querySelector('input[name="understood"]');
      if (bothApp && tick && !tick.checked) { showError(new Error('Tick that you understand which password the other login uses from now on.')); return; }
      var btn = $('button[type="submit"]', wrap);
      ask('Merge ' + others.map(function (p) { return tidy(p.fullName); }).join(', ') + ' into one record for ' + name + '? You can undo it for 30 days.', 'Merge these records', 'Merge').then(function (ok) {
        if (!ok) return;
        btn.disabled = true; btn.textContent = 'Merging…';
        api('/api/admin/people/merge', { method: 'POST', body: { keepMemberPk: keep, mergeMemberPks: others.map(function (p) { return p.id; }) } })
          .then(function () { closeModal(); done(name); })
          .catch(function (err) { btn.disabled = false; btn.textContent = 'Merge into ' + name; showError(err); });
      });
    });
  }

  function dayWord2(iso) { var d = new Date(iso); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function render(host, opts) {
    opts = opts || {};
    Promise.all([api('/api/admin/people/duplicates'), api('/api/admin/people/merges').catch(function () { return { merges: [] }; })]).then(function (res) {
      var d = res[0], merges = (res[1] && res[1].merges) || [];
      var groups = (d && d.groups) || [];
      // Merges from the last 30 days, each with Undo (both people back with their own logins)
      var mergesCard = merges.length ? '<section class="card sunset" style="margin-bottom:14px"><h3>Recent merges</h3><div class="sub">Undo within 30 days · both people come back with their own logins</div><div class="rows">' +
        merges.map(function (m) {
          return '<div>' + svg('ob-people') + '<span><b>' + esc(m.mergedName || 'Someone') + ' into ' + esc(m.keptName || 'someone') + '</b><small>' + esc([dayWord2(m.createdAt), m.mergedPhone, m.mergedEmail, m.mergedBy ? 'by ' + m.mergedBy : null].filter(Boolean).join(' · ')) + '</small></span>' +
            '<span class="row-acts"><button type="button" data-dup-undo="' + esc(m.id) + '" data-name="' + esc(m.mergedName || '') + '"' + (m.canUndo ? '' : ' data-older="1"') + '>' + (m.canUndo ? 'Undo' : 'Separate') + '</button></span></div>';
        }).join('') + '</div></section>' : '';
      if (!groups.length) { host.innerHTML = mergesCard; bindHost(host, opts, groups); return; }
      host.innerHTML = mergesCard + '<section class="card sunset" style="margin-bottom:14px"><h3>Possible duplicates</h3><div class="sub">' + esc(groups.length === 1 ? 'One person looks like they are on Churpay twice' : groups.length + ' people look like they are on Churpay twice') + '</div><div class="rows">' +
        groups.map(function (g, i) {
          var names = g.people.map(function (p) { return p.fullName; });
          return '<div>' + svg('ob-people') + '<span><b>' + esc(names[0]) + '</b><small>' + esc(g.people.length + ' records · ' + reasonsWord(g) + (g.people.some(function (p) { return p.canSignIn; }) ? ' · one uses the app' : '')) + '</small></span><span class="row-acts"><button type="button" data-dup-review="' + i + '">Review</button></span></div>';
        }).join('') + '</div></section>';
      bindHost(host, opts, groups);
    }).catch(function () { host.innerHTML = ''; });
  }
  function bindHost(host, opts, groups) {
    host.onclick = function (e) {
      var u = e.target.closest('[data-dup-undo]');
      if (u) {
        var older = u.getAttribute('data-older') === '1';
        ask(older
          ? 'Separate ' + (u.getAttribute('data-name') || 'this record') + ' again? It comes back with its phone and email so it can sign in again (they set a new password with Forgot password). Gifts and records stay with the person you kept, because this merge was made before undo existed.'
          : 'Undo this merge? ' + (u.getAttribute('data-name') || 'The closed record') + ' comes back with their own login and their records, and the kept person returns to how they were before the merge.',
          older ? 'Separate the records' : 'Undo the merge', older ? 'Separate' : 'Undo').then(function (ok) {
          if (!ok) return;
          u.disabled = true;
          api('/api/admin/people/merges/' + u.getAttribute('data-dup-undo') + '/undo', { method: 'POST', body: {} })
            .then(function (d) { note(d && d.separatedOnly ? 'Separated. They sign in again after Forgot password.' : 'Merge undone. Both records are back.'); render(host, opts); if (typeof opts.onMerged === 'function') opts.onMerged(); })
            .catch(function (err) { u.disabled = false; note(err.message || 'Could not undo the merge.'); });
        });
        return;
      }
      var b = e.target.closest('[data-dup-review]'); if (!b) return;
      openReview(groups[Number(b.getAttribute('data-dup-review'))], function (name, apart) {
        if (typeof opts.toast === 'function') opts.toast(apart ? 'Kept apart. They will not be suggested again.' : 'Merged into ' + name + '. You can undo it for 30 days.');
        render(host, opts);
        if (!apart && typeof opts.onMerged === 'function') opts.onMerged();
      });
    };
  }
  // From a person's own page: the records that look like them, in the same sheet, with them already chosen to keep.
  function reviewFor(memberPk, opts) {
    opts = opts || {};
    return api('/api/admin/people/duplicates?memberPk=' + encodeURIComponent(memberPk)).then(function (d) {
      var group = ((d && d.groups) || []).filter(function (g) { return g.people.some(function (p) { return p.id === memberPk; }); })[0];
      if (!group) { note('No other record looks like this person (same name, phone or email).'); return false; }
      if (group.wasKeptApart) note('These records were once marked as different people. Merge only if they are the same person.');
      group = Object.assign({}, group, { recommendedKeepId: memberPk });
      openReview(group, function (name, keptApart) { note(keptApart ? 'Kept apart. They will not be suggested again.' : 'Merged into ' + name + '.'); if (opts.onMerged) opts.onMerged(); });
      return true;
    }).catch(function (err) { note(err.message || 'Could not look for other records.'); return false; });
  }
  window.ChurpayDuplicates = { render: render, reviewFor: reviewFor };
})();
