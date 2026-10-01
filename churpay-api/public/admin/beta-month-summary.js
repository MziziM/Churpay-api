/* beta-month-summary.js — Finance › Reports › Month-end summary (2026-10-01). Gathers the month's figures from the
   finance pack (this month and last), pledges and approved cash not yet banked; CHUR AI writes the commentary from
   those figures only (POST /api/admin/ai/month-summary, one answer); the saved page is shown in the statement's print
   design and prints from here. Opening a saved month again costs nothing. Server: src/month-summary.js. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function token() { try { return localStorage.getItem(TOKEN_KEY) || ''; } catch (e) { return ''; } }
  function call(path, options) {
    options = options || {};
    var headers = { Authorization: 'Bearer ' + token() };
    if (options.body) headers['Content-Type'] = 'application/json';
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) {
        return res.text().then(function (text) {
          if (options.raw && res.ok) return text;
          var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; }
          if (!res.ok) { var err = new Error(json.error || ('HTTP ' + res.status)); err.status = res.status; err.code = json.code; throw err; }
          return json;
        });
      });
  }
  function num(v) { var n = Number(v); return isFinite(n) ? n : 0; }
  function lastDay(month) { var p = month.split('-'); return new Date(Date.UTC(+p[0], +p[1], 0)).toISOString().slice(0, 10); }
  function prevMonth(month) { var p = month.split('-'); var d = new Date(Date.UTC(+p[0], +p[1] - 2, 1)); return d.toISOString().slice(0, 7); }
  function label(month) { return new Date(month + '-15T12:00:00Z').toLocaleDateString('en-ZA', { month: 'long', year: 'numeric', timeZone: 'UTC' }); }
  var SOURCE = { CASH_COUNT: 'Cash', CASH: 'Cash', ADMIN_STATEMENT_IMPORT: 'EFT from the bank statement', ADMIN_MANUAL: 'Recorded by the office', DIRECT_APP: 'App and card', GIVING_LINK: 'Giving links', EXTERNAL_GIVING: 'Visitors from other churches', RECURRING: 'Recurring giving', KIOSK: 'Kiosk' };
  function sourceLabel(r) { var k = String(r.paymentSource || r.source || '').toUpperCase(); return SOURCE[k] || (k ? k.charAt(0) + k.slice(1).toLowerCase().replace(/_/g, ' ') : 'Other'); }

  function gather(month) {
    var prev = prevMonth(month);
    var pack = function (m) { return call('/api/admin/reports/finance-pack?from=' + m + '-01&to=' + lastDay(m)); };
    return Promise.all([
      pack(month),
      pack(prev).catch(function () { return {}; }),
      call('/api/admin/pledges?limit=100&offset=0').catch(function () { return {}; }),
      call('/api/admin/cash-deposits/count-candidates').catch(function () { return {}; })
    ]).then(function (r) {
      var cur = r[0] || {}, old = r[1] || {}, sm = cur.summary || {}, ps = old.summary || {};
      var prevByFund = {}; (old.byFund || []).forEach(function (f) { prevByFund[f.fundId || f.fundName] = num(f.gross); });
      var sources = {}; (cur.bySource || []).forEach(function (s) { var k = sourceLabel(s); sources[k] = sources[k] || { label: k, gross: 0, count: 0 }; sources[k].gross += num(s.gross); sources[k].count += num(s.count); });
      var end = new Date(lastDay(month) + 'T23:59:59Z');
      var pledges = (r[2].pledges || []).filter(function (p) { return String(p.status || '').toUpperCase() === 'ACTIVE'; });
      var behind = pledges.filter(function (p) {
        var start = new Date(String(p.startDate || '').slice(0, 10) + 'T00:00:00Z'), due = p.targetDate ? new Date(String(p.targetDate).slice(0, 10) + 'T23:59:59Z') : null;
        if (num(p.remainingAmount) <= 0) return false;
        if (due && due < end) return true;
        if (!due || !(due > start)) return false;
        var share = Math.min(1, Math.max(0, (end - start) / (due - start)));
        return num(p.receivedAmount) < num(p.pledgedAmount) * share * 0.8;
      });
      var cash = (r[3].cashCounts || []);
      return {
        giving: { gross: sm.grossGiving, net: sm.netToChurchAfterRefunds != null ? sm.netToChurchAfterRefunds : sm.netToChurch, fees: num(sm.platformFees) + num(sm.providerFees), gifts: sm.transactionCount, givers: sm.uniqueGivers, refunds: sm.refundGiving },
        previous: { gross: ps.grossGiving, net: ps.netToChurch, gifts: ps.transactionCount, expenses: ps.expenseTotal },
        byFund: (cur.byFund || []).map(function (f) { return { name: f.fundName || f.fundCode || 'Fund', gross: f.gross, prevGross: prevByFund[f.fundId || f.fundName] || 0, count: f.count }; }),
        bySource: Object.keys(sources).map(function (k) { return sources[k]; }).sort(function (a, b) { return b.gross - a.gross; }),
        expenses: { total: sm.expenseTotal, count: sm.expenseCount, pendingCount: sm.pendingReviewExpenseCount, pendingTotal: sm.pendingReviewExpenseTotal, byCategory: (cur.expensesByCategory || []).map(function (e) { return { name: e.category || 'Uncategorised', amount: e.amount }; }) },
        surplus: sm.surplus,
        liabilities: { outstanding: sm.liabilityOutstanding, overdue: sm.overdueLiabilityCount },
        cashToBank: { count: cash.length, amount: cash.reduce(function (t, c) { return t + num(c.amount || c.total || c.countedTotal || c.totalAmount); }, 0) },
        pledges: { active: pledges.length, remaining: pledges.reduce(function (t, p) { return t + num(p.remainingAmount); }, 0), behind: behind.length, behindRemaining: behind.reduce(function (t, p) { return t + num(p.remainingAmount); }, 0) },
        projects: (cur.projects || []).map(function (p) { return { title: p.title, raised: p.gross, target: p.targetAmount }; })
      };
    });
  }

  function close() { var m = document.getElementById('betaMonthSummary'); if (m) m.remove(); }
  function sheet(month) {
    close();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaMonthSummary';
    wrap.innerHTML = '<div class="modal" style="width:min(980px,96vw);max-height:92vh;display:flex;flex-direction:column"><div class="mh"><div><b>Month-end summary · ' + esc(label(month)) + '</b><span>For the treasurer and the council</span></div><i class="ti ti-x" data-ms-close></i></div>' +
      '<div class="ms-body" style="flex:1;min-height:0;overflow:auto"></div>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-ms-close>Close</button><span class="sp"></span><span class="ms-acts"></span></div></div>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-ms-close]')) close(); });
    return wrap;
  }
  function body(wrap, html) { wrap.querySelector('.ms-body').innerHTML = html; }
  function acts(wrap, html) { wrap.querySelector('.ms-acts').innerHTML = html; }
  function showError(wrap, err) { var box = wrap.querySelector('.cal-error'); box.hidden = false; box.textContent = (err && err.message) || 'Could not complete the summary.'; }
  function waiting(text) { return '<div class="rows" style="padding:18px 4px"><div><span><b>' + esc(text) + '</b><small>This takes a few seconds</small></span></div></div>'; }

  function showSaved(wrap, month, allowance) {
    body(wrap, waiting('Opening the summary'));
    return call('/api/admin/ai/month-summary/print?month=' + month, { raw: true }).then(function (html) {
      body(wrap, '<iframe title="Month-end summary" style="width:100%;height:68vh;border:0;border-radius:12px;background:#F1F2F3"></iframe>');
      var frame = wrap.querySelector('iframe'); frame.srcdoc = html;
      acts(wrap, '<button type="button" class="btn ghost sm" data-ms-write>Write again' + (allowance ? ' · ' + allowance.used + ' of ' + allowance.limit + ' answers used' : '') + '</button> <button type="button" class="chip dark" data-ms-print>Print or save PDF</button>');
      wrap.querySelector('[data-ms-print]').onclick = function () { try { frame.contentWindow.focus(); frame.contentWindow.print(); } catch (e) { showError(wrap, e); } };
      wrap.querySelector('[data-ms-write]').onclick = function () { write(wrap, month); };
    });
  }
  function write(wrap, month) {
    wrap.querySelector('.cal-error').hidden = true;
    acts(wrap, '');
    body(wrap, waiting('Reading ' + label(month) + '’s figures and writing the summary'));
    return gather(month)
      .then(function (figures) { return call('/api/admin/ai/month-summary', { method: 'POST', body: { month: month, figures: figures } }); })
      .then(function () { return call('/api/admin/ai/month-summary?month=' + month); })
      .then(function (d) { return showSaved(wrap, month, d.allowance); })
      .catch(function (err) { body(wrap, ''); showError(wrap, err); acts(wrap, '<button type="button" class="chip dark" data-ms-write>Try again</button>'); wrap.querySelector('[data-ms-write]').onclick = function () { write(wrap, month); }; });
  }
  function open(month) {
    var wrap = sheet(month);
    body(wrap, waiting('Looking for a saved summary'));
    call('/api/admin/ai/month-summary?month=' + month).then(function (d) {
      if (d.summary) return showSaved(wrap, month, d.allowance);
      body(wrap, '<div class="rows" style="padding:8px 2px"><div><span><b>Not written yet</b><small>CHUR AI reads ' + esc(label(month)) + '’s figures (giving by fund and method, expenses, cash not yet banked, pledges and what is owed) and writes one page for the council: the month in brief, what is worth a look, and points for the council. The figures are printed as they are in Churpay.</small></span></div></div>');
      acts(wrap, '<button type="button" class="chip dark" data-ms-write>Write summary' + (d.allowance ? ' · uses 1 of ' + (d.allowance.limit - d.allowance.used) + ' answers left' : '') + '</button>');
      wrap.querySelector('[data-ms-write]').onclick = function () { write(wrap, month); };
    }).catch(function (err) { body(wrap, ''); showError(wrap, err); });
  }
  document.addEventListener('click', function (e) {
    var t = e.target.closest && e.target.closest('[data-month-summary]');
    if (!t) return;
    e.preventDefault(); e.stopPropagation();
    open(t.getAttribute('data-month-summary'));
  }, true);
  window.ChurpayMonthSummary = { open: open };
})();
