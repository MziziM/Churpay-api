/* beta-ledger.js — Finance › Ledger (finance gaps step 6a, founder 2026-11-10). The church's own chart of accounts,
   which account each expense and income category posts to, and manual journals (opening balances, adjustments) that
   are reversed, never edited. Gifts, expenses, payouts and refunds still post themselves; the trial balance, the
   journal export and the balance sheet (Finance › Reports) read the accounts set here.
   API: /api/admin/finance/ledger (src/routes.finance-close.js); rules in src/general-ledger.js. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var state = { host: null, data: null, tab: 'accounts', error: '' };
  var TYPE = { ASSET: 'Asset', LIABILITY: 'Debt (liability)', EQUITY: 'Fund balance', INCOME: 'Income', EXPENSE: 'Expense' };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function randCents(n) { var v = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split('.'); return 'R' + Number(v[0]).toLocaleString('en-ZA').replace(/[  ,]/g, ' ') + ',' + v[1]; }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || ('Could not complete that (' + res.status + ')')); return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function opts(list, value, blank) { return (blank != null ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }
  function accounts() { return (state.data && state.data.accounts) || []; }
  function canEdit() { return !!(state.data && state.data.canEdit); }
  function parseMoney(v) { var s = String(v == null ? '' : v).replace(/\s+/g, '').replace(/^R/i, ''); var n = Number(s.indexOf(',') >= 0 && s.indexOf('.') < 0 ? s.replace(',', '.') : s.replace(/,/g, '')); return isFinite(n) ? Math.round(n * 100) / 100 : 0; }

  /* centred, never closed by a tap outside */
  function closeModal() { var m = document.getElementById('betaLedgerModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaLedgerModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-gl-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-gl-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var tabs = [['accounts', 'Accounts'], ['categories', 'Where categories go'], ['journals', 'Journals']].map(function (t) { return '<button type="button" class="chip' + (state.tab === t[0] ? ' on' : '') + '" data-gl-tab="' + t[0] + '">' + esc(t[1]) + '</button>'; }).join('');
    var body = state.tab === 'categories' ? categoriesView() : state.tab === 'journals' ? journalsView() : accountsView();
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<section class="card sunset"><h3>Ledger</h3><div class="sub">The church’s own accounts and journals · the trial balance, the accountant’s journal and the balance sheet use them</div>' +
      '<div class="fopts" style="margin:10px 0 4px">' + tabs + '</div>' + body + '</section></div>';
  }
  function accountsView() {
    var groups = ['ASSET', 'LIABILITY', 'EQUITY', 'INCOME', 'EXPENSE'].map(function (t) {
      var list = accounts().filter(function (a) { return a.type === t; });
      if (!list.length) return '';
      return '<h3 style="margin-top:14px">' + esc(TYPE[t]) + '</h3><div class="rows">' + list.map(function (a) {
        var small = [a.churpayCode ? 'Gifts, expenses and payouts post here' : 'Your own account', a.journalAllowed ? '' : 'moves only with real money, not by journal', a.used ? 'used in journals' : ''].filter(Boolean).join(' · ');
        return row(t === 'ASSET' ? 'ob-bank' : t === 'LIABILITY' ? 'ob-statement' : t === 'INCOME' ? 'ob-coins' : t === 'EXPENSE' ? 'ob-checklist' : 'ob-cert', a.code + ' · ' + a.name, small, a.active ? 'ok' : 'off', a.active ? 'On' : 'Off', canEdit() ? ' class="act" role="button" tabindex="0" data-gl-account="' + esc(a.id) + '"' : '');
      }).join('') + '</div>';
    }).join('');
    return '<p class="tiny" style="margin:6px 0 4px">Give the accounts your accountant’s codes and names. Add accounts for the costs you want apart, then send categories to them.</p>' + groups +
      (canEdit() ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip" data-gl-account="">Add an account</button></div>' : '');
  }
  function categoriesView() {
    var d = state.data;
    var map = {}; (d.categoryAccounts || []).forEach(function (c) { map[c.kind + '|' + String(c.category).toLowerCase()] = c.accountId; });
    function picker(kind, cat) {
      var allowed = accounts().filter(function (a) { return a.active && (kind === 'INCOME' ? a.type === 'INCOME' : (a.type === 'EXPENSE' || a.type === 'ASSET') && a.journalAllowed); });
      var main = kind === 'INCOME' ? 'The main other-income account' : 'The main expense account';
      return '<select data-gl-cat="' + kind + '" data-cat="' + esc(cat) + '"' + (canEdit() ? '' : ' disabled') + '>' + opts(allowed.map(function (a) { return [a.id, a.code + ' ' + a.name]; }), map[kind + '|' + String(cat).toLowerCase()] || '', main) + '</select>';
    }
    function table(kind, list, title) {
      if (!list.length) return '<h3 style="margin-top:14px">' + esc(title) + '</h3><p class="tiny">None yet.</p>';
      return '<h3 style="margin-top:14px">' + esc(title) + '</h3><div class="page-table-wrap"><table class="opt-tbl" style="width:100%"><thead><tr><th>Category</th><th>Posts to</th></tr></thead><tbody>' +
        list.map(function (c) { return '<tr><td>' + esc(c) + '</td><td>' + picker(kind, c) + '</td></tr>'; }).join('') + '</tbody></table></div>';
    }
    return '<p class="tiny" style="margin:6px 0 4px">Each category the church uses, and the account its money posts to. Equipment bought can go to an asset account.</p>' +
      table('EXPENSE', d.categories.EXPENSE, 'Expense categories') + table('INCOME', d.categories.INCOME, 'Other income categories') +
      (canEdit() ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-gl-savecats>Save where categories go</button></div>' : '');
  }
  function journalsView() {
    var list = (state.data.journals || []).map(function (j) {
      var total = j.lines.reduce(function (s, l) { return s + Number(l.debit || 0); }, 0);
      var kind = j.kind === 'OPENING' ? ['new', 'Opening'] : j.kind === 'REVERSAL' ? ['off', 'Reversal'] : j.reversedBy ? ['off', 'Reversed'] : ['ok', 'Posted'];
      return row('ob-statement', j.ref + ' · ' + j.description, [day(j.journalDate), randCents(total), j.lines.length + ' lines', j.createdByName, j.reversedBy ? 'reversed by ' + j.reversedBy : ''].filter(Boolean).join(' · '), kind[0], kind[1], ' class="act" role="button" tabindex="0" data-gl-journal="' + esc(j.id) + '"');
    }).join('') || '<div class="quiet">' + svg('ob-statement') + '<span><b>No journals yet</b><small>Opening balances when you move from Pastel or Sage, and adjustments the accountant asks for</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<p class="tiny" style="margin:6px 0 4px">A journal is never edited or removed: reverse it and post a new one. The bank and Paystack accounts move only with real money.</p><div class="rows">' + list + '</div>' +
      (canEdit() ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-gl-newjournal="MANUAL">New journal</button><button type="button" class="chip" data-gl-newjournal="OPENING">Opening balances</button></div>' : '');
  }

  function accountForm(a) {
    a = a || {};
    var system = !!a.churpayCode;
    var wrap = modal(a.id ? a.code + ' · ' + a.name : 'Add an account', a.id ? (system ? 'Gifts, expenses and payouts post here; its kind stays' : 'Your own account') : 'Use your accountant’s code',
      '<div class="fld"><span>Code and name</span><div style="display:grid;gap:8px;grid-template-columns:1fr 2fr"><input name="code" maxlength="20" required value="' + esc(a.code || '') + '" placeholder="5100"><input name="name" maxlength="120" required value="' + esc(a.name || '') + '" placeholder="Electricity and water"></div></div>' +
      '<label class="fld"><span>Kind</span><select name="type"' + (system ? ' disabled' : '') + '>' + opts(Object.keys(TYPE).map(function (k) { return [k, TYPE[k]]; }), a.type || 'EXPENSE') + '</select></label>' +
      (a.id && !system ? '<label class="fld"><span>In use</span><select name="active">' + opts([['true', 'On'], ['false', 'Off · no new journals or categories']], a.active === false ? 'false' : 'true') + '</select></label>' : '') +
      '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-gl-close>Cancel</button><button type="submit" class="chip dark">Save</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      var body = { code: form.code.value, name: form.name.value, type: form.type.value, active: form.active ? form.active.value === 'true' : true };
      api(a.id ? '/api/admin/finance/ledger/accounts/' + a.id : '/api/admin/finance/ledger/accounts', { method: a.id ? 'PATCH' : 'POST', body: body })
        .then(function (d) { state.data = d; closeModal(); toast('Account saved'); render(); }).catch(function (err) { b.disabled = false; showError(wrap, err); });
    });
  }
  function journalForm(kind) {
    var usable = accounts().filter(function (a) { return a.active && a.journalAllowed; });
    var acctOpts = opts(usable.map(function (a) { return [a.id, a.code + ' ' + a.name]; }), '', 'Choose the account');
    var funds = (state.data.funds || []).map(function (f) { return [f.id, f.name]; });
    function lineHtml() { return '<div class="gl-line" style="display:grid;gap:6px;grid-template-columns:minmax(0,2.4fr) minmax(0,1fr) minmax(0,1fr) minmax(0,1.4fr);margin-top:6px"><select name="acct">' + acctOpts + '</select><input name="dr" inputmode="decimal" placeholder="Debit R"><input name="cr" inputmode="decimal" placeholder="Credit R"><select name="fund">' + opts(funds, '', 'No fund') + '</select></div>'; }
    var wrap = modal(kind === 'OPENING' ? 'Opening balances' : 'New journal', kind === 'OPENING' ? 'What the old books showed on the day you start with Churpay' : 'For what has no record of its own: an accrual, a correction, a reclassification',
      '<div class="fld"><span>Day and what it is for</span><div style="display:grid;gap:8px;grid-template-columns:1fr 2fr"><input name="journalDate" type="date" max="' + esc(state.data.today) + '" value="' + esc(state.data.today) + '"><input name="description" maxlength="500" placeholder="' + (kind === 'OPENING' ? 'Opening balances from Pastel, 28 Feb 2027' : 'Audit fee for 2026 owed, per the accountant') + '"></div></div>' +
      '<div class="fld"><span>Lines · debits must equal credits</span><div data-gl-lines>' + lineHtml() + lineHtml() + '</div><div style="display:flex;gap:8px;align-items:center;margin-top:8px"><button type="button" class="btn ghost sm" data-gl-addline>Add a line</button><span class="tiny" data-gl-sum></span></div></div>' +
      '<p class="tiny" style="margin:4px">Bank and Paystack are not in the list: they move only with real money. Put the old bank balance in through the first bank statement instead.</p>' +
      '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-gl-close>Cancel</button><button type="submit" class="chip dark">Post the journal</button></div>');
    var form = $('form', wrap);
    function sum() {
      var dr = 0, cr = 0; wrap.querySelectorAll('.gl-line').forEach(function (l) { dr += parseMoney($('[name="dr"]', l).value); cr += parseMoney($('[name="cr"]', l).value); });
      var el = $('[data-gl-sum]', wrap); el.textContent = 'Debits ' + randCents(dr) + ' · credits ' + randCents(cr) + (Math.round(dr * 100) === Math.round(cr * 100) && dr > 0 ? ' · balanced' : ' · not balanced yet');
    }
    form.addEventListener('input', sum); sum();
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-gl-addline]')) { $('[data-gl-lines]', wrap).insertAdjacentHTML('beforeend', lineHtml()); } });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      var lines = []; wrap.querySelectorAll('.gl-line').forEach(function (l) { var a = $('[name="acct"]', l).value, dr = $('[name="dr"]', l).value, cr = $('[name="cr"]', l).value; if (a || dr || cr) lines.push({ accountId: a, debit: dr, credit: cr, fundId: $('[name="fund"]', l).value }); });
      api('/api/admin/finance/ledger/journals', { method: 'POST', body: { kind: kind, journalDate: form.journalDate.value, description: form.description.value, lines: lines } })
        .then(function (r) { closeModal(); toast(r.ref + ' posted · ' + randCents(r.total)); state.tab = 'journals'; load(); }).catch(function (err) { b.disabled = false; showError(wrap, err); });
    });
  }
  function openJournal(j) {
    var lines = '<div class="page-table-wrap"><table class="opt-tbl" style="width:100%"><thead><tr><th>Account</th><th>Debit</th><th>Credit</th><th>Fund</th></tr></thead><tbody>' +
      j.lines.map(function (l) { return '<tr><td>' + esc(l.code + ' ' + l.name) + '</td><td class="num">' + (l.debit ? randCents(l.debit) : '') + '</td><td class="num">' + (l.credit ? randCents(l.credit) : '') + '</td><td>' + esc(l.fundName || '') + '</td></tr>'; }).join('') + '</tbody></table></div>';
    var mayReverse = canEdit() && j.kind !== 'REVERSAL' && !j.reversedBy;
    var wrap = modal(j.ref + ' · ' + day(j.journalDate), j.description, '<div class="fld"><span>' + esc([j.kind === 'OPENING' ? 'Opening balances' : j.kind === 'REVERSAL' ? 'Reversal' : 'Journal', j.createdByName, j.reversedBy ? 'reversed by ' + j.reversedBy : ''].filter(Boolean).join(' · ')) + '</span>' + lines + '</div>' +
      (mayReverse ? '<div class="fld"><span>Reverse it</span><div style="display:grid;gap:8px;grid-template-columns:1fr 2fr"><input name="revDate" type="date" max="' + esc(state.data.today) + '" value="' + esc(state.data.today) + '"><input name="revReason" maxlength="500" placeholder="Why, e.g. posted to the wrong account"></div></div>' : '') +
      '<div class="cal-error" hidden></div><div class="mf">' + (mayReverse ? '<button type="button" class="btn ghost sm danger" data-gl-reverse>Reverse the journal</button>' : '') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-gl-close>Close</button></div>');
    var form = $('form', wrap); form.addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('[data-gl-reverse]'); if (!t) return;
      if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to reverse it'; return; }
      t.disabled = true;
      api('/api/admin/finance/ledger/journals/' + j.id + '/reverse', { method: 'POST', body: { journalDate: form.revDate.value, reason: form.revReason.value } })
        .then(function (r) { closeModal(); toast(r.ref + ' reverses ' + j.ref); load(); }).catch(function (err) { t.disabled = false; showError(wrap, err); });
    });
  }

  function load() {
    return api('/api/admin/finance/ledger').then(function (d) { state.data = d; state.error = ''; render(); })
      .catch(function (err) { state.error = err.message || 'Could not load the ledger'; if (!state.data) state.data = null; render(); });
  }
  var bound = null;
  function bind(host) {
    if (bound === host) return; bound = host;
    host.addEventListener('click', function (e) {
      var t = e.target.closest('[data-gl-tab]'); if (t) { state.tab = t.getAttribute('data-gl-tab'); render(); return; }
      var a = e.target.closest('[data-gl-account]'); if (a) { var id = a.getAttribute('data-gl-account'); accountForm(id ? accounts().filter(function (x) { return x.id === id; })[0] : null); return; }
      var n = e.target.closest('[data-gl-newjournal]'); if (n) { journalForm(n.getAttribute('data-gl-newjournal')); return; }
      var j = e.target.closest('[data-gl-journal]'); if (j) { var jid = j.getAttribute('data-gl-journal'); var found = (state.data.journals || []).filter(function (x) { return x.id === jid; })[0]; if (found) openJournal(found); return; }
      var s = e.target.closest('[data-gl-savecats]'); if (s) {
        s.disabled = true;
        var list = []; host.querySelectorAll('select[data-gl-cat]').forEach(function (sel) { list.push({ kind: sel.getAttribute('data-gl-cat'), category: sel.getAttribute('data-cat'), accountId: sel.value || null }); });
        api('/api/admin/finance/ledger/categories', { method: 'PUT', body: { categories: list } }).then(function (d) { state.data = d; toast('Saved · the reports post each category to its account'); render(); }).catch(function (err) { s.disabled = false; toast(err.message); });
      }
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-gl-account],[data-gl-journal]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpayLedger = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
