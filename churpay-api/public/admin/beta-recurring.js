/* beta-recurring.js — Finance › Expenses › Recurring expenses (remaining gaps batch B, founder 2026-11-10). Rent,
   insurance, the copier lease: set up once; each morning one whose day has come becomes a pending expense that goes
   through approval like any other. API: /api/admin/finance/recurring-expenses (src/routes.finance-close.js);
   the morning job is src/recurring-expenses.js. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var FREQ = { MONTHLY: 'Every month', QUARTERLY: 'Every three months', YEARLY: 'Every year' };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function randCents(n) { var v = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split('.'); return 'R' + Number(v[0]).toLocaleString('en-ZA').replace(/[  ,]/g, ' ') + ',' + v[1]; }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function opts(list, value, blank) { return (blank != null ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || ('Could not complete that (' + res.status + ')')); return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function closeModal() { var m = document.getElementById('betaRecurringModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaRecurringModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-rx-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-rx-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }

  function draw(host, list, ctx) {
    var rows = list.map(function (r) {
      var small = [FREQ[r.frequency] + ' on the ' + r.dayOfMonth + (r.dayOfMonth === 1 ? 'st' : r.dayOfMonth === 2 ? 'nd' : r.dayOfMonth === 3 ? 'rd' : 'th'), r.category, r.fundName, r.active ? 'next ' + day(r.nextDate) : 'stopped', r.endsOn ? 'until ' + day(r.endsOn) : '', r.lastError || ''].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-rx-open="' + esc(r.id) + '">' + svg('ob-clock') + '<span><b>' + esc(r.payee + ' · ' + randCents(r.amount)) + '</b><small>' + esc(small) + '</small></span>' + (r.lastError ? stw('late', 'Look') : r.active ? stw('ok', 'Running') : stw('off', 'Stopped')) + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-clock') + '<span><b>No recurring expenses</b><small>Rent, insurance, the copier lease: set them up once</small></span>' + stw('off', 'Quiet') + '</div>';
    host.innerHTML = '<h4>Recurring expenses</h4><p>Each one becomes a pending expense on its day, for approval like any other.</p><div class="rows">' + rows + '</div><div class="fopts" style="margin-top:10px"><button type="button" class="chip" data-rx-new>Add a recurring expense</button></div>';
    host.onclick = function (e) {
      if (e.target.closest('[data-rx-new]')) { form(host, null, ctx); return; }
      var o = e.target.closest('[data-rx-open]'); if (o) { var id = o.getAttribute('data-rx-open'); form(host, list.filter(function (x) { return x.id === id; })[0], ctx); }
    };
  }
  function form(host, r, ctx) {
    var cats = (ctx.categories || []).map(function (c) { return [c, c]; });
    var funds = (ctx.funds || []).map(function (f) { return [f.id, f.name]; });
    var editing = !!(r && r.id);
    var wrap = modal(editing ? r.payee : 'Add a recurring expense', editing ? FREQ[r.frequency] + ' · next ' + day(r.nextDate) : 'Set up once; it is created on its day for approval',
      (editing ? '<label class="fld"><span>Amount (R)</span><input name="amount" inputmode="decimal" value="' + esc(r.amount) + '"></label>' +
        '<label class="fld"><span>Last time (optional)</span><input name="endsOn" type="date" value="' + esc(r.endsOn || '') + '"></label>' +
        '<label class="fld"><span>Running</span><select name="active">' + opts([['true', 'Yes'], ['false', 'Stopped']], r.active ? 'true' : 'false') + '</select></label>'
      : '<label class="fld"><span>Who is paid</span><input name="payee" maxlength="180" required placeholder="Landlord, insurer, copier company"></label>' +
        '<label class="fld"><span>Category</span>' + (cats.length ? '<select name="category" required>' + opts(cats, '', 'Choose a category') + '</select>' : '<input name="category" maxlength="120" required placeholder="Rent">') + '</label>' +
        '<div class="fld"><span>Amount and VAT (R)</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="amount" inputmode="decimal" required placeholder="8500"><input name="vatAmount" inputmode="decimal" placeholder="VAT, 0 if none"></div></div>' +
        '<div class="fld"><span>How often, and on which day of the month</span><div style="display:grid;gap:8px;grid-template-columns:2fr 1fr"><select name="frequency">' + opts(Object.keys(FREQ).map(function (k) { return [k, FREQ[k]]; }), 'MONTHLY') + '</select><input name="dayOfMonth" inputmode="numeric" value="1" maxlength="2"></div></div>' +
        '<div class="fld"><span>From, and until (optional)</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="startsOn" type="date" value="' + new Date().toISOString().slice(0, 10) + '"><input name="endsOn" type="date"></div></div>' +
        (funds.length ? '<label class="fld"><span>Paid from fund (optional)</span><select name="fundId">' + opts(funds, '', 'Not from one fund') + '</select></label>' : '') +
        '<label class="fld"><span>Description (optional)</span><input name="description" maxlength="500" placeholder="Hall rent, monthly"></label>') +
      '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-rx-close>Cancel</button><button type="submit" class="chip dark">Save</button></div>');
    var f = $('form', wrap);
    f.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      var req = editing
        ? api('/api/admin/finance/recurring-expenses/' + r.id, { method: 'PATCH', body: { amount: f.amount.value, endsOn: f.endsOn.value || null, active: f.active.value === 'true' } })
        : api('/api/admin/finance/recurring-expenses', { method: 'POST', body: { payee: f.payee.value, category: f.category.value, amount: f.amount.value, vatAmount: f.vatAmount.value, frequency: f.frequency.value, dayOfMonth: f.dayOfMonth.value, startsOn: f.startsOn.value, endsOn: f.endsOn.value || null, fundId: f.fundId ? f.fundId.value : null, description: f.description.value } });
      req.then(function (d) { closeModal(); toast(editing ? 'Saved' : 'Set up · first one on ' + day(d.nextDate)); draw(host, d.recurring || [], ctx); })
        .catch(function (err) { b.disabled = false; showError(wrap, err); });
    });
  }
  window.ChurpayRecurringExpenses = {
    render: function (host, ctx) {
      host.innerHTML = '<h4>Recurring expenses</h4><div class="rows skel"><div></div></div>';
      api('/api/admin/finance/recurring-expenses').then(function (d) { draw(host, d.recurring || [], ctx || {}); }).catch(function (err) { host.innerHTML = '<h4>Recurring expenses</h4><p class="tiny">' + esc(err.message) + '</p>'; });
    }
  };
})();
