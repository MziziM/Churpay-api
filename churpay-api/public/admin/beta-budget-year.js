/* beta-budget-year.js — Finance › Budget: the year's budget (founder 2026-11-18: "how budget should work for
   organizations, is our budget budgeting?" then "build all").
   Twelve months from the church's financial-year start; money in (by fund or kind of income) and money out (by
   category, and by ministry or branch when a line belongs to one); the board approves it once; a change to an
   approved line needs a reason and is kept as a revision; every line reads as budget, actual to date and a forecast.
   API: /api/admin/budgets/year (src/routes.budget-year.js). Drawn inside the Budget page by beta-sunset.js (subBudget),
   which calls window.betaBudgetYear.html(). Figures and tables only: no progress bars. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var data = null, loading = false, failed = '', askedFy = '';
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function K() { return window.BetaSunsetKit || {}; }
  function num(v) { var n = Number(v); return isFinite(n) ? n : 0; }
  function money(v) { var n = Math.round(num(v)); return (n < 0 ? '−R' : 'R') + Math.abs(n).toLocaleString('en-ZA').replace(/,/g, ' ').replace(/ /g, ' '); }
  function stw(kind, text) { return K().stw ? K().stw(kind, text) : '<em class="stw ' + kind + '">' + esc(text) + '</em>'; }
  function headers() { var h = { 'Content-Type': 'application/json' }; try { var token = localStorage.getItem(TOKEN_KEY); if (token) h.Authorization = 'Bearer ' + token; } catch (e) {} return h; }
  function api(path, options) {
    options = options || {};
    return fetch(path, { method: options.method || 'GET', headers: headers(), body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || 'Could not complete that.'); return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function redraw() { try { document.dispatchEvent(new CustomEvent('beta:live-rendered', { detail: { panel: 'giving' } })); } catch (e) {} }
  function role() { try { var l = K().live ? K().live() : null; return String((l && l.profile && l.profile.role) || '').toLowerCase(); } catch (e) { return ''; } }
  function canEdit() { var r = role(); return !r || r === 'admin' || r === 'finance' || r === 'accountant' || r === 'super'; }
  function canApprove() { var r = role(); return !r || r === 'admin' || r === 'super'; }

  function load(fy) {
    if (loading) return;
    loading = true; failed = '';
    if (fy !== undefined) askedFy = fy || '';
    api('/api/admin/budgets/year' + (askedFy ? '?fy=' + encodeURIComponent(askedFy) : ''))
      .then(function (d) { data = d; })
      .catch(function (err) { failed = (err && err.message) || 'The year\'s budget could not load.'; })
      .then(function () { loading = false; redraw(); });
  }

  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sept', 'Oct', 'Nov', 'Dec'];
  var MONTHS_LONG = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  function mon(ym) { return MONTHS[Number(String(ym).slice(5, 7)) - 1] || ''; }
  function yearLabel(d) { var a = d.months[0], b = d.months[11]; return mon(a) + ' ' + a.slice(0, 4) + ' to ' + mon(b) + ' ' + b.slice(0, 4); }
  function lineName(l) { return [l.category, l.ministryName, l.branchName].filter(Boolean).join(' · '); }
  function shift(d, years) { var y = Number(d.fyStart.slice(0, 4)) + years; return y + '-' + d.fyStart.slice(5, 7); }

  /* how a line is doing, as a word: money in below budget is "Behind", money out above budget is "Over" */
  function lineWord(l) {
    if (l.status === 'DRAFT') return stw('wait', 'Draft');
    if (data.monthIndex < 0) return stw('off', 'Not started');
    if (l.behind) return stw('late', l.kind === 'INCOME' ? 'Behind' : 'Over');
    return stw('ok', 'On track');
  }
  function diff(v) { return (num(v) > 0.004 ? '+' : '') + money(v); }

  function table(title, sub, head, rows) {
    return '<section class="card" style="margin-top:14px"><h3>' + esc(title) + '</h3>' + (sub ? '<div class="sub">' + esc(sub) + '</div>' : '') +
      '<div style="overflow-x:auto"><table class="tbl full"><thead><tr>' + head.map(function (h, i) { return '<th' + (i ? ' class="r"' : '') + '>' + esc(h) + '</th>'; }).join('') + '</tr></thead><tbody>' + rows.join('') + '</tbody></table></div></section>';
  }
  function lineRow(l) {
    var name = '<span class="name">' + esc(lineName(l)) + '</span>' + (l.revised ? ' <em class="stw off">revised from ' + esc(money(l.originalYear)) + '</em>' : '');
    return '<tr><td>' + name + '</td><td class="r num">' + money(l.budgetYear) + '</td><td class="r num">' + money(l.budgetToDate) + '</td><td class="r num">' + money(l.actualToDate) + '</td><td class="r num">' + diff(l.variance) + '</td><td class="r num">' + money(l.forecast) + '</td><td class="r">' + lineWord(l) + '</td><td class="r">' +
      (canEdit() ? '<button type="button" class="chip" data-by-edit="' + esc(l.id) + '">Change</button>' : '') + '</td></tr>';
  }
  function totalRow(label, t) {
    return '<tr><td><b>' + esc(label) + '</b></td><td class="r num"><b>' + money(t.budgetYear) + '</b></td><td class="r num"><b>' + money(t.budgetToDate) + '</b></td><td class="r num"><b>' + money(t.actualToDate) + '</b></td><td class="r num"><b>' + diff(t.variance) + '</b></td><td class="r num"><b>' + money(t.forecast) + '</b></td><td></td><td></td></tr>';
  }

  /** The year block for the Budget page. Called on every draw of the page; it only reads what is loaded. */
  function html() {
    if (!data && !loading && !failed) load();
    var card = K().card || function (c, t, s, b) { return '<section class="card"><h3>' + esc(t) + '</h3><div class="sub">' + esc(s) + '</div>' + b + '</section>'; };
    if (failed && !data) return '<div class="nv-grid hy" style="grid-template-columns:1fr">' + card('', 'The year\'s budget', failed, '<button type="button" class="btn ghost sm" data-by-retry>Try again</button>') + '</div>';
    if (!data) return '<div class="nv-grid hy" style="grid-template-columns:1fr">' + card('', 'The year\'s budget', 'Loading…', '') + '</div>';
    var d = data, t = d.totals, inn = d.lines.filter(function (l) { return l.kind === 'INCOME'; }), out = d.lines.filter(function (l) { return l.kind === 'EXPENSE'; });
    var upTo = d.monthIndex < 0 ? 'The year has not started' : 'To the end of ' + MONTHS_LONG[Number(d.months[d.monthIndex].slice(5, 7)) - 1];
    var word = d.status === 'APPROVED' ? stw('ok', 'Approved') : d.status === 'DRAFT' ? stw('wait', d.draftCount + ' to approve') : stw('off', 'Not set');
    var acts = '<div class="fopts" style="margin-top:12px">' +
      '<button type="button" class="chip" data-by-year="' + esc(shift(d, -1)) + '">Previous year</button>' +
      '<button type="button" class="chip" data-by-year="' + esc(shift(d, 1)) + '">Next year</button>' +
      (canEdit() ? '<button type="button" class="chip" data-by-add="INCOME">Add money in</button><button type="button" class="chip" data-by-add="EXPENSE">Add money out</button><button type="button" class="chip" data-by-start>Year starts in ' + esc(MONTHS_LONG[d.fyStartMonth - 1]) + '</button>' : '') +
      (canEdit() && d.previousYearLines ? '<button type="button" class="chip" data-by-copy>Copy last year\'s budget</button>' : '') +
      (d.lines.length ? '<button type="button" class="chip" data-by-print>Print for the board</button>' : '') +
      (canApprove() && d.draftCount ? '<button type="button" class="chip dark" data-by-approve>Approve the budget</button>' : '') + '</div>';
    var kpis = '<div class="kpis" style="grid-template-columns:repeat(4,minmax(0,1fr));margin:12px 0 0">' + [
      ['Money in', money(t.income.budgetYear), 'budget'],
      ['Money out', money(t.expense.budgetYear), 'budget'],
      ['Surplus', money(t.surplusBudget), 'budget'],
      ['Surplus', money(t.surplusForecast), 'forecast']
    ].map(function (x) { return '<div><span>' + esc(x[0]) + '</span><b class="num">' + esc(x[1]) + '</b><small>' + esc(x[2]) + '</small></div>'; }).join('') + '</div>';
    var top = '<div class="nv-grid hy" style="grid-template-columns:1fr">' + card('', 'The year\'s budget', yearLabel(d) + ' · ' + (d.lines.length ? d.lines.length + ' line' + (d.lines.length === 1 ? '' : 's') : 'no lines yet'), '<div style="margin-top:8px">' + word + '</div>' + kpis + acts) + '</div>';
    if (!d.lines.length) return top;

    var head = ['Line', 'Year', 'Budget to date', 'Actual to date', 'Difference', 'Forecast for the year', 'Status', ''];
    var rows = [];
    // money that came in or went out with no line in the budget, so the totals can be followed
    var loose = function (v) { return num(v) > 0.004 ? '<tr><td>Not in the budget</td><td class="r num"></td><td class="r num"></td><td class="r num">' + money(v) + '</td><td></td><td></td><td></td><td></td></tr>' : ''; };
    if (inn.length) { rows.push('<tr><td colspan="8"><b>Money in</b></td></tr>'); inn.forEach(function (l) { rows.push(lineRow(l)); }); rows.push(loose(t.income.unbudgetedToDate)); rows.push(totalRow('All money in', t.income)); }
    if (out.length) { rows.push('<tr><td colspan="8"><b>Money out</b></td></tr>'); out.forEach(function (l) { rows.push(lineRow(l)); }); rows.push(loose(t.expense.unbudgetedToDate)); rows.push(totalRow('All money out', t.expense)); }
    var ytd = table('Budget against actual', upTo, head, rows);

    var mHead = [''].concat(d.months.map(mon));
    var mRow = function (label, list, bold) { return '<tr><td>' + (bold ? '<b>' + esc(label) + '</b>' : esc(label)) + '</td>' + list.map(function (v, i) { return '<td class="r num"' + (i > d.monthIndex ? ' style="color:var(--faint)"' : '') + '>' + money(v) + '</td>'; }).join('') + '</tr>'; };
    var byMonth = table('Month by month', '', mHead, [
      mRow('Money in · budget', t.income.months, true), mRow('Money in · actual', t.income.actualMonths),
      mRow('Money out · budget', t.expense.months, true), mRow('Money out · actual', t.expense.actualMonths)
    ]);

    var kitRow = K().row || function (i, title, sub) { return '<div><span><b>' + esc(title) + '</b><small>' + esc(sub) + '</small></span></div>'; };
    var revs = (d.revisions || []).length ? '<section class="card" style="margin-top:14px"><h3>Changes since approval</h3><div class="rows">' + d.revisions.slice(0, 12).map(function (v) {
      var a = (v.oldMonths || []).reduce(function (s, x) { return s + num(x); }, 0), b = (v.newMonths || []).reduce(function (s, x) { return s + num(x); }, 0);
      var when = v.changedAt ? new Date(v.changedAt).toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }) : '';
      return kitRow('ob-statement', v.label + ' · ' + money(a) + ' to ' + money(b), [v.reason, v.byName, when].filter(Boolean).join(' · '));
    }).join('') + '</div></section>' : '';
    return top + ytd + byMonth + revs;
  }

  /* ---------- forms: centred, never closed by a tap outside ---------- */
  function closeModal() { var m = document.getElementById('betaBudgetYearModal'); if (m) m.remove(); }
  function modal(title, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaBudgetYearModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b></div><i class="ti ti-x" data-by-close></i></div>' + inner + '<div class="cal-error" hidden></div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-by-close]')) closeModal(); });
    $('form', wrap).addEventListener('submit', function (e) { e.preventDefault(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }
  function options(list, picked) { return list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(picked || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function monthFields(months, values) {
    return '<div class="fld"><span>Each month</span><div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(110px,1fr));gap:8px">' + months.map(function (ym, i) {
      return '<label style="display:grid;gap:4px"><small>' + esc(mon(ym) + ' ' + ym.slice(0, 4)) + '</small><input name="m' + i + '" inputmode="decimal" value="' + esc(values ? String(values[i]).replace('.', ',') : '') + '" placeholder="0"></label>';
    }).join('') + '</div></div>';
  }
  function readForm(form) {
    var months = [];
    var any = false;
    for (var i = 0; i < 12; i++) { var v = String(form['m' + i].value || '').trim(); if (v) any = true; months.push(v || '0'); }
    var annual = String(form.annual ? form.annual.value : '').trim();
    return any ? { months: months } : { annual: annual };
  }
  function save(wrap, body, button, message) {
    button.disabled = true;
    api('/api/admin/budgets/year/line', { method: 'PUT', body: body })
      .then(function (d) { data = d; closeModal(); toast(message); redraw(); })
      .catch(function (err) { button.disabled = false; showError(wrap, err); });
  }

  function openAdd(kind) {
    var d = data, c = d.choices, income = kind === 'INCOME';
    var what = income
      ? '<div class="fld"><span>Fund or kind of income</span><select name="what"><optgroup label="Giving to a fund">' + options(c.funds.map(function (f) { return ['fund:' + f.id, f.name]; })) + '</optgroup><optgroup label="Other income">' + options(c.incomeCategories.map(function (n) { return ['cat:' + n, n]; })) + '</optgroup></select></div>'
      : '<div class="fld"><span>Category</span><select name="what">' + options(c.expenseCategories.map(function (n) { return ['cat:' + n, n]; })) + '</select></div>' +
        '<div class="fld"><span>Ministry</span><select name="ministryId">' + options([['', 'Whole church']].concat(c.ministries.map(function (m) { return [m.id, m.name]; }))) + '</select></div>';
    var branch = c.branches.length > 1 ? '<div class="fld"><span>Branch</span><select name="campusId">' + options([['', 'All branches']].concat(c.branches.map(function (b) { return [b.id, b.name]; }))) + '</select></div>' : '';
    var wrap = modal(income ? 'Add money in' : 'Add money out', what + branch +
      '<div class="fld"><span>Amount for the year</span><input name="annual" inputmode="decimal" placeholder="0"></div>' + monthFields(d.months, null) +
      '<div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-by-close>Cancel</button><button type="button" class="btn primary sm" data-by-save>Add to the budget</button></div>');
    var form = $('form', wrap);
    $('[data-by-save]', wrap).addEventListener('click', function () {
      var pick = String(form.what.value || '');
      var body = readForm(form);
      body.fy = d.fyStart.slice(0, 7); body.kind = kind;
      if (pick.indexOf('fund:') === 0) body.fundId = pick.slice(5); else body.category = pick.replace(/^cat:/, '');
      if (form.ministryId) body.ministryId = form.ministryId.value;
      if (form.campusId) body.campusId = form.campusId.value;
      save(wrap, body, this, 'Added to the budget');
    });
  }

  function openEdit(id) {
    var d = data, l = d.lines.filter(function (x) { return x.id === id; })[0]; if (!l) return;
    var approved = l.status === 'APPROVED';
    var wrap = modal(lineName(l), monthFields(d.months, l.months) +
      (approved ? '<div class="fld"><span>Reason for the change</span><input name="reason" maxlength="300"></div>' : '') +
      '<div class="mf">' + (approved ? '' : '<button type="button" class="btn danger sm" data-by-remove>Remove</button>') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-by-close>Cancel</button><button type="button" class="btn primary sm" data-by-save>Save</button></div>');
    var form = $('form', wrap);
    $('[data-by-save]', wrap).addEventListener('click', function () {
      var body = readForm(form); body.id = l.id;
      if (form.reason) body.reason = form.reason.value;
      save(wrap, body, this, approved ? 'Budget changed · kept as a revision' : 'Saved');
    });
    var rm = $('[data-by-remove]', wrap);
    if (rm) rm.addEventListener('click', function () {
      rm.disabled = true;
      api('/api/admin/budgets/year/line/' + encodeURIComponent(l.id), { method: 'DELETE' })
        .then(function (r) { data = r; closeModal(); toast('Line removed'); redraw(); })
        .catch(function (err) { rm.disabled = false; showError(wrap, err); });
    });
  }

  function openStart() {
    var d = data;
    var wrap = modal('Financial year', '<div class="fld"><span>The year starts in</span><select name="month">' + options(MONTHS_LONG.map(function (n, i) { return [i + 1, n]; }), d.fyStartMonth) + '</select></div>' +
      '<div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-by-close>Cancel</button><button type="button" class="btn primary sm" data-by-save>Save</button></div>');
    var form = $('form', wrap);
    $('[data-by-save]', wrap).addEventListener('click', function () {
      var btn = this; btn.disabled = true;
      api('/api/admin/budgets/year/settings', { method: 'PUT', body: { fyStartMonth: Number(form.month.value) } })
        .then(function (r) { data = r; askedFy = ''; closeModal(); toast('Financial year saved'); redraw(); })
        .catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }

  function approve(button) {
    var d = data;
    var wrap = modal('Approve the budget', '<div class="rows"><div><span><b>' + esc(yearLabel(d)) + '</b><small>' + esc(d.draftCount + ' line' + (d.draftCount === 1 ? '' : 's') + ' to approve · ' + money(d.totals.income.budgetYear) + ' in · ' + money(d.totals.expense.budgetYear) + ' out') + '</small></span></div></div>' +
      '<div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-by-close>Cancel</button><button type="button" class="btn primary sm" data-by-save>Approve</button></div>');
    $('[data-by-save]', wrap).addEventListener('click', function () {
      var btn = this; btn.disabled = true;
      api('/api/admin/budgets/year/approve', { method: 'POST', body: { fy: d.fyStart.slice(0, 7) } })
        .then(function (r) { data = r; closeModal(); toast('Budget approved'); redraw(); })
        .catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
    void button;
  }

  /* Start this year from last year's lines: they come in as drafts with last year's amounts. */
  function copyLastYear(button) {
    button.disabled = true;
    api('/api/admin/budgets/year/copy', { method: 'POST', body: { fy: data.fyStart.slice(0, 7) } })
      .then(function (r) { data = r; toast(r.copiedCount + ' line' + (r.copiedCount === 1 ? '' : 's') + ' copied from last year'); redraw(); })
      .catch(function (err) { button.disabled = false; toast((err && err.message) || 'Could not copy last year\'s budget.'); });
  }

  /* The year's budget on paper for the board: the same figures as the page, with room to sign. */
  function printYear() {
    var D = window.ChurpayPrintDoc;
    if (!D) return toast('Printing is not available on this page.');
    var popup = window.open('about:blank', '_blank');
    if (!popup) return toast('Allow pop-ups to print the budget.');
    var d = data, t = d.totals, l = K().live ? (K().live() || {}) : {};
    var churchData = (l.budgets && l.budgets.church) || l.church || {};
    var churchName = churchData.name || (l.profile && l.profile.churchName) || 'Church';
    var address = [churchData.addressLine1, churchData.addressLine2, churchData.city, churchData.province, churchData.postalCode].filter(Boolean).join(', ');
    var head = ['Line', 'Year', 'Budget to date', 'Actual to date', 'Difference', 'Forecast'];
    var block = function (lines, totals, label) {
      var rows = lines.map(function (x) { return [lineName(x) + (x.revised ? ' (revised from ' + money(x.originalYear) + ')' : '') + (x.status === 'DRAFT' ? ' (draft)' : ''), money(x.budgetYear), money(x.budgetToDate), money(x.actualToDate), diff(x.variance), money(x.forecast)]; });
      if (num(totals.unbudgetedToDate) > 0.004) rows.push(['Not in the budget', '', '', money(totals.unbudgetedToDate), '', '']);
      var total = [label, money(totals.budgetYear), money(totals.budgetToDate), money(totals.actualToDate), diff(totals.variance), money(totals.forecast)]; total.total = true;
      rows.push(total);
      return rows;
    };
    var inn = d.lines.filter(function (x) { return x.kind === 'INCOME'; }), out = d.lines.filter(function (x) { return x.kind === 'EXPENSE'; });
    var upTo = d.monthIndex < 0 ? 'the year has not started' : 'to the end of ' + MONTHS_LONG[Number(d.months[d.monthIndex].slice(5, 7)) - 1];
    var half = function (from) { return [''].concat(d.months.slice(from, from + 6).map(mon)); };
    var halfRows = function (from) { return [['Money in · budget', t.income.months], ['Money in · actual', t.income.actualMonths], ['Money out · budget', t.expense.months], ['Money out · actual', t.expense.actualMonths]].map(function (r) { return [r[0]].concat(r[1].slice(from, from + 6).map(money)); }); };
    var body = D.table('Money in · ' + upTo, head, block(inn, t.income, 'All money in'), { empty: 'No money-in lines in this budget.' }) +
      D.table('Money out · ' + upTo, head, block(out, t.expense, 'All money out'), { empty: 'No money-out lines in this budget.' }) +
      D.table('Month by month · first half', half(0), halfRows(0)) + D.table('Month by month · second half', half(6), halfRows(6)) +
      ((d.revisions || []).length ? D.table('Changes since approval', ['Line', 'From', 'To', 'Reason', 'By'], d.revisions.map(function (v) {
        var a = (v.oldMonths || []).reduce(function (s2, x) { return s2 + num(x); }, 0), b = (v.newMonths || []).reduce(function (s2, x) { return s2 + num(x); }, 0);
        return [v.label, money(a), money(b), v.reason || '', v.byName || ''];
      })) : '') +
      '<section class="doc-sec"><h2>Governing-body approval</h2><p style="color:#121514">The governing body approves this budget as the authorised financial plan for the stated year. Changes after approval are recorded with their reason.</p></section>';
    D.write(popup, {
      org: churchName,
      orgSub: address,
      kind: 'Year budget', title: yearLabel(d), meta: d.status === 'APPROVED' ? 'Approved' : d.status === 'DRAFT' ? 'Draft · ' + d.draftCount + ' to approve' : 'Not set',
      docTitle: churchName + ' budget — ' + yearLabel(d),
      bar: 'The year\'s budget is ready.',
      facts: [
        ['Money in · budget', money(t.income.budgetYear)], ['Money out · budget', money(t.expense.budgetYear)], ['Surplus · budget', money(t.surplusBudget)],
        ['Money in · actual', money(t.income.actualToDate)], ['Money out · actual', money(t.expense.actualToDate)], ['Surplus · forecast', money(t.surplusForecast)]
      ], factCols: 3,
      body: body,
      signs: '<div class="doc-signs"><div><b>Chairperson / Pastor</b>Signature and date</div><div><b>Treasurer / Board representative</b>Signature and date</div></div>',
      note: 'The forecast is what has happened so far plus what is still budgeted for the months to come. This management budget does not replace annual financial statements.',
      foot: 'Printed ' + new Date().toLocaleString()
    });
    popup.opener = null;
  }

  document.addEventListener('click', function (e) {
    var t = e.target && e.target.closest ? e.target.closest('[data-by-year],[data-by-add],[data-by-edit],[data-by-start],[data-by-approve],[data-by-retry],[data-by-copy],[data-by-print]') : null;
    if (!t || t.closest('#betaBudgetYearModal')) return;
    if (t.hasAttribute('data-by-retry')) return load();
    if (!data) return;
    if (t.hasAttribute('data-by-year')) return load(t.getAttribute('data-by-year'));
    if (t.hasAttribute('data-by-add')) return openAdd(t.getAttribute('data-by-add'));
    if (t.hasAttribute('data-by-edit')) return openEdit(t.getAttribute('data-by-edit'));
    if (t.hasAttribute('data-by-start')) return openStart();
    if (t.hasAttribute('data-by-approve')) return approve(t);
    if (t.hasAttribute('data-by-copy')) return copyLastYear(t);
    if (t.hasAttribute('data-by-print')) return printYear();
  });

  window.betaBudgetYear = { html: html, reload: function () { load(); } };
})();
