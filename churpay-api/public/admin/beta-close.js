/* beta-close.js — Finance › Reports › "Close and export" (finance gaps step 1, founder 2026-11-10).
   Close the books up to a day (nothing dated on or before it can change: expenses, other income, approved pay runs),
   open them again with a reason (admin only), set the accountant's own account codes, and download the journal for
   Xero, Sage or Pastel. API: /api/admin/finance/close, /api/admin/finance/account-codes (src/routes.finance-close.js);
   the journal comes from /api/admin/reports/accounting-workbook?format=journal. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var data = null;
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function headers() {
    var h = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) h.Authorization = 'Bearer ' + token; } catch (e) {}
    return h;
  }
  function api(path, options) {
    options = options || {};
    return fetch(path, { method: options.method || 'GET', headers: headers(), body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || ('Could not complete that (' + res.status + ')')); return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function lastDayOfPreviousMonth() { var d = new Date(); d.setDate(0); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }

  /* centred, never closed by a tap outside */
  function closeModal() { var m = document.getElementById('betaCloseModal'); if (m) m.remove(); }
  function modal(inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaCloseModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>Close and export</b><span>Close the books, and give the accountant their file</span></div><i class="ti ti-x" data-close-x></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-close-x]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }

  function render(period) {
    var d = data;
    var closed = d.lockedUntil;
    var lockRow = '<div class="rows">' + (closed
      ? '<div>' + svg('ob-clock') + '<span><b>Closed up to ' + esc(day(closed)) + '</b><small>' + esc([d.lockedByName ? 'by ' + d.lockedByName : '', d.lockedAt ? day(d.lockedAt) : '', d.note].filter(Boolean).join(' · ')) + '</small></span>' + stw('ok', 'Closed') + '</div>'
      : '<div>' + svg('ob-clock') + '<span><b>The books are open</b><small>Any month can still be changed</small></span>' + stw('off', 'Open') + '</div>') + '</div>';
    var lockForm = d.canLock
      ? '<div class="fld"><span>Close the books up to</span><div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap"><input name="until" type="date" max="' + esc(d.today) + '" value="' + esc(closed && closed > lastDayOfPreviousMonth() ? closed : lastDayOfPreviousMonth()) + '" style="max-width:190px"><button type="button" class="chip dark" data-close-lock>Close</button></div>' +
        '<input name="note" maxlength="300" placeholder="Note (optional), e.g. October checked by the treasurer" style="margin-top:8px">' +
        '<p class="quiet" style="margin:6px 0 0;font-size:12px">Nothing dated on or before that day can be added, changed or removed: expenses, other income and approved pay runs. Matching to the bank still works.</p></div>'
      : '';
    var openForm = closed && d.canOpen
      ? '<div class="fld"><span>Open the books again</span><input name="reason" maxlength="300" placeholder="Why (the auditor sees it)"><div style="display:flex;gap:8px;margin-top:8px;flex-wrap:wrap"><input name="openTo" type="date" max="' + esc(closed) + '" style="max-width:190px" title="Keep closed up to (leave empty to open everything)"><button type="button" class="btn ghost sm" data-close-open>Open again</button></div>' +
        '<p class="quiet" style="margin:6px 0 0;font-size:12px">Leave the date empty to open everything, or choose an earlier day to keep the months before it closed.</p></div>'
      : '';
    var history = (d.events || []).length
      ? '<div class="fld"><span>History</span><div class="rows">' + d.events.slice(0, 6).map(function (e) {
          return '<div>' + svg(e.action === 'OPEN' ? 'ob-ask' : 'ob-cert') + '<span><b>' + (e.action === 'OPEN' ? 'Opened' + (e.lockedUntil ? ', closed up to ' + esc(day(e.lockedUntil)) : '') : 'Closed up to ' + esc(day(e.lockedUntil))) + '</b><small>' + esc([e.actorName, day(e.createdAt), e.reason].filter(Boolean).join(' · ')) + '</small></span>' + stw(e.action === 'OPEN' ? 'wait' : 'ok', e.action === 'OPEN' ? 'Opened' : 'Closed') + '</div>';
        }).join('') + '</div></div>'
      : '';
    var targets = (d.targets || []).map(function (t) { return '<option value="' + esc(t.id) + '">' + esc(t.label) + '</option>'; }).join('');
    var exportForm = '<div class="fld"><span>Journal for the accountant · ' + esc(day(period.from)) + ' to ' + esc(day(period.to)) + '</span>' +
      '<div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap"><select name="target" style="max-width:240px">' + targets + '</select><button type="button" class="chip dark" data-close-export><i class="ti ti-download"></i> Download</button></div>' +
      '<p class="quiet" style="margin:6px 0 0;font-size:12px">Uses the period chosen on the Reports page. Every gift, fee, payout, refund, expense and other income as balanced journal lines.</p></div>';
    var codes = '<div class="fld"><span>The accountant\'s account codes (optional)</span><div class="page-table-wrap"><table class="opt-tbl" style="width:100%"><thead><tr><th>Churpay account</th><th>Their code</th><th>Their name</th></tr></thead><tbody>' +
      d.accounts.map(function (a) {
        return '<tr><td><b>' + esc(a.code) + '</b> ' + esc(a.name) + '</td><td><input name="code-' + esc(a.code) + '" value="' + esc(a.theirCode) + '" maxlength="40" placeholder="' + esc(a.code) + '"' + (d.canLock ? '' : ' disabled') + '></td><td><input name="name-' + esc(a.code) + '" value="' + esc(a.theirName) + '" maxlength="120"' + (d.canLock ? '' : ' disabled') + '></td></tr>';
      }).join('') + '</tbody></table></div>' +
      (d.canLock ? '<div style="margin-top:8px"><button type="button" class="btn ghost sm" data-close-codes>Save the codes</button></div>' : '') +
      '<p class="quiet" style="margin:6px 0 0;font-size:12px">Empty means the Churpay code is used. Ask the accountant for the codes in their Pastel, Sage or Xero.</p></div>';
    var wrap = modal(lockRow + lockForm + openForm + history + exportForm + codes + '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-close-x>Done</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) { e.preventDefault(); });
    function save(body, button, message) {
      button.disabled = true;
      return api('/api/admin/finance/close', { method: 'PUT', body: body })
        .then(function (r) { data = r; toast(message); render(period); })
        .catch(function (err) { button.disabled = false; showError(wrap, err); });
    }
    var lockBtn = $('[data-close-lock]', wrap);
    if (lockBtn) lockBtn.addEventListener('click', function () {
      if (!form.until.value) return showError(wrap, new Error('Choose the last day to close.'));
      // ask first: the button says only "Close", and one click used to lock the church's books (2026-11-28 test round)
      var until = form.until.value, note = form.note.value;
      var ask = window.betaConfirm
        ? window.betaConfirm('Nothing dated on or before ' + day(until) + ' can be changed after this. The books can be opened again here.', { title: 'Close the books up to ' + day(until) + '?', confirmText: 'Close the books' })
        : Promise.resolve(true);
      ask.then(function (yes) { if (yes) save({ lockedUntil: until, note: note }, lockBtn, 'Books closed up to ' + day(until)); });
    });
    var openBtn = $('[data-close-open]', wrap);
    if (openBtn) openBtn.addEventListener('click', function () {
      save({ lockedUntil: form.openTo.value || null, reason: form.reason.value }, openBtn, form.openTo.value ? 'Closed up to ' + day(form.openTo.value) + ' only' : 'Books open again');
    });
    var codesBtn = $('[data-close-codes]', wrap);
    if (codesBtn) codesBtn.addEventListener('click', function () {
      codesBtn.disabled = true;
      var accounts = d.accounts.map(function (a) { return { code: a.code, theirCode: form['code-' + a.code].value, theirName: form['name-' + a.code].value }; });
      api('/api/admin/finance/account-codes', { method: 'PUT', body: { accounts: accounts } })
        .then(function (r) { data = r; toast('Account codes saved'); render(period); })
        .catch(function (err) { codesBtn.disabled = false; showError(wrap, err); });
    });
    $('[data-close-export]', wrap).addEventListener('click', function () {
      var btn = this; btn.disabled = true;
      var q = '?format=journal&target=' + encodeURIComponent(form.target.value) + '&from=' + encodeURIComponent(period.from) + '&to=' + encodeURIComponent(period.to) + (period.fundId ? '&fundId=' + encodeURIComponent(period.fundId) : '');
      fetch('/api/admin/reports/accounting-workbook' + q, { headers: headers(), credentials: 'same-origin' })
        .then(function (res) {
          if (!res.ok) return res.json().catch(function () { return {}; }).then(function (j) { throw new Error(j.error || 'Could not make the file.'); });
          var name = (/filename="([^"]+)"/.exec(res.headers.get('Content-Disposition') || '') || [])[1] || 'journal.csv';
          return res.blob().then(function (blob) {
            var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = name; document.body.appendChild(a); a.click(); a.remove();
            btn.disabled = false; toast('Journal downloaded');
          });
        })
        .catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }

  /** Opened from the Reports page with its period: { from, to, fundId }. */
  function open(period) {
    period = period || {};
    return api('/api/admin/finance/close').then(function (r) { data = r; render(period); }).catch(function (err) { toast((err && err.message) || 'Could not open that.'); });
  }
  window.betaFinanceClose = { open: open };
})();
