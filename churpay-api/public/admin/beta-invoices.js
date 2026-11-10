/* beta-invoices.js — Finance › Invoices (remaining gaps batches C and D, founder 2026-11-10 "build them").
   Invoices the church sends (hall hire, school fees, conference groups), money received against them (other income,
   so the bank inbox matches it), what is owed to the church by due date, and VAT for a VAT-registered church.
   API: /api/admin/finance/invoices, /customers, /vat (src/routes.finance-close.js); rules in src/sales-invoices.js. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var state = { host: null, data: null, vat: null, tab: 'invoices', error: '' };
  var STATE = { OPEN: ['wait', 'Owed'], PART_PAID: ['wait', 'Part paid'], PAID: ['ok', 'Paid'], VOIDED: ['off', 'Cancelled'] };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function randCents(n) { var v = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split('.'); return 'R' + Number(v[0]).toLocaleString('en-ZA').replace(/[  ,]/g, ' ') + ',' + v[1]; }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function opts(list, value, blank) { return (blank != null ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }
  function headers() { var h = { 'Content-Type': 'application/json' }; try { var t = localStorage.getItem(TOKEN_KEY); if (t) h.Authorization = 'Bearer ' + t; } catch (e) {} return h; }
  function api(path, options) {
    options = options || {};
    return fetch(path, { method: options.method || 'GET', headers: headers(), body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || ('Could not complete that (' + res.status + ')')); return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function closeModal() { var m = document.getElementById('betaInvoiceModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaInvoiceModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-iv-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-iv-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }
  function table(head, rows) { return '<div class="page-table-wrap"><table class="opt-tbl" style="width:100%"><thead><tr>' + head.map(function (h) { return '<th>' + esc(h) + '</th>'; }).join('') + '</tr></thead><tbody>' + rows.join('') + '</tbody></table></div>'; }
  function openHtml(path) {
    var w = window.open('', '_blank'); if (!w) { toast('Allow pop-ups to open the invoice.'); return; }
    fetch(path, { headers: headers(), credentials: 'same-origin' }).then(function (r) { if (!r.ok) throw new Error('Could not open it.'); return r.text(); })
      .then(function (html) { w.document.open(); w.document.write(html); w.document.close(); }).catch(function (err) { w.close(); toast(err.message); });
  }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var d = state.data;
    var tabs = [['invoices', 'Invoices'], ['owed', 'Who owes the church'], ['customers', 'Customers'], ['vat', 'VAT']].map(function (t) { return '<button type="button" class="chip' + (state.tab === t[0] ? ' on' : '') + '" data-iv-tab="' + t[0] + '">' + esc(t[1]) + '</button>'; }).join('');
    var body = state.tab === 'owed' ? owedView() : state.tab === 'customers' ? customersView() : state.tab === 'vat' ? vatView() : invoicesView();
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<section class="card sunset"><h3>Invoices</h3><div class="sub">Hall hire, school fees, conference groups · ' + randCents(d.owedToChurch) + ' owed to the church</div>' +
      '<div class="fopts" style="margin:10px 0 4px">' + tabs + '</div>' + body + '</section></div>';
  }
  function invoicesView() {
    var list = state.data.invoices.map(function (i) {
      var st = STATE[i.state] || ['off', i.state];
      var late = i.outstanding > 0 && i.daysLate > 0;
      return row('ob-statement', i.number + ' · ' + i.customerName + ' · ' + randCents(i.total), [day(i.issueDate), i.category, i.outstanding > 0 ? randCents(i.outstanding) + ' owed · due ' + day(i.dueDate) + (late ? ' (' + i.daysLate + ' day' + (i.daysLate === 1 ? '' : 's') + ' late)' : '') : '', i.sentTo ? 'emailed' : ''].filter(Boolean).join(' · '), late ? 'late' : st[0], late ? 'Late' : st[1], ' class="act" role="button" tabindex="0" data-iv-open="' + esc(i.id) + '"');
    }).join('') || '<div class="quiet">' + svg('ob-statement') + '<span><b>No invoices yet</b><small>For hall hire, school fees, conference groups and anyone who pays the church later</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<div class="rows">' + list + '</div>' + (state.data.canEdit ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-iv-new>New invoice</button></div>' : '');
  }
  function owedView() {
    var d = state.data;
    var open = d.invoices.filter(function (i) { return i.outstanding > 0; }).sort(function (a, b) { return String(a.dueDate).localeCompare(String(b.dueDate)); });
    if (!open.length) return '<div class="rows"><div class="quiet">' + svg('ob-coins') + '<span><b>Nobody owes the church</b><small>Every invoice is paid</small></span>' + stw('ok', 'Clear') + '</div></div>';
    var buckets = '<div class="rows">' + d.buckets.filter(function (b) { return b.count; }).map(function (b) { return row(b.key === 'notDue' ? 'ob-clock' : 'ob-statement', b.label + ' · ' + randCents(b.total), b.count + ' invoice' + (b.count === 1 ? '' : 's'), b.key === 'notDue' ? 'ok' : b.key === 'd30' ? 'wait' : 'late', b.key === 'notDue' ? 'On time' : 'Late'); }).join('') + '</div>';
    return buckets + '<h3 style="margin-top:14px">By due date</h3>' + table(['Due', 'Customer', 'Invoice', 'Owed'], open.map(function (i) {
      return '<tr class="act" data-iv-open="' + esc(i.id) + '" style="cursor:pointer"><td>' + esc(day(i.dueDate) + (i.daysLate > 0 ? ' · ' + i.daysLate + ' day' + (i.daysLate === 1 ? '' : 's') + ' late' : '')) + '</td><td>' + esc(i.customerName) + '</td><td>' + esc(i.number) + '</td><td class="num">' + randCents(i.outstanding) + '</td></tr>';
    }));
  }
  function customersView() {
    var list = state.data.customers.map(function (c) { return row('ob-people', c.name, [c.email, c.phone, c.vatNumber ? 'VAT ' + c.vatNumber : ''].filter(Boolean).join(' · ') || 'No details', 'ok', 'Customer'); }).join('') || '<p class="tiny">No customers yet.</p>';
    return '<div class="rows">' + list + '</div>' + (state.data.canEdit ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip" data-iv-customer>Add a customer</button></div>' : '');
  }
  function vatView() {
    var v = state.vat;
    if (!v) { api('/api/admin/finance/vat').then(function (r) { state.vat = r; render(); }).catch(function (err) { state.vat = { error: err.message }; render(); }); return '<div class="rows skel"><div></div></div>'; }
    if (v.error) return '<p class="tiny">' + esc(v.error) + '</p>';
    var s = v.settings;
    var settings = '<form class="iv-vat" style="display:grid;gap:8px;max-width:520px;margin-top:8px">' +
      '<label class="fld"><span>Is the church registered for VAT?</span><select name="registered"' + (v.canEdit ? '' : ' disabled') + '>' + opts([['false', 'No (most churches)'], ['true', 'Yes']], s.registered ? 'true' : 'false') + '</select></label>' +
      '<div class="fld"><span>VAT number · files every · first month of a period</span><div style="display:grid;gap:8px;grid-template-columns:2fr 1fr 1fr"><input name="vatNumber" maxlength="12" value="' + esc(s.vatNumber) + '" placeholder="4123456789"' + (v.canEdit ? '' : ' disabled') + '><select name="periodMonths"' + (v.canEdit ? '' : ' disabled') + '>' + opts([['1', '1 month'], ['2', '2 months'], ['4', '4 months'], ['6', '6 months'], ['12', '12 months']], String(s.periodMonths)) + '</select><select name="firstPeriodMonth"' + (v.canEdit ? '' : ' disabled') + '>' + opts([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].map(function (m) { return [String(m), new Date(2026, m - 1, 1).toLocaleDateString('en-ZA', { month: 'long' })]; }), String(s.firstPeriodMonth)) + '</select></div></div>' +
      (v.canEdit ? '<div><button type="submit" class="chip">Save</button></div>' : '') + '<div class="cal-error" hidden></div></form>';
    if (!s.registered) return '<p class="tiny" style="margin:6px 0">Only a church registered for VAT charges it on invoices and files a VAT201. Most churches are not.</p>' + settings;
    var m = v.summary;
    var summary = '<div class="rows" style="margin-top:12px">' +
      row('ob-coins', 'Output VAT · ' + randCents(m.outputVat), 'On ' + randCents(m.salesInclVat) + ' of invoices issued (VAT included)', 'ok', 'Sales') +
      row('ob-checklist', 'Input VAT · ' + randCents(m.inputVat), 'On ' + randCents(m.purchasesInclVat) + ' of approved expenses with VAT on a tax invoice', 'ok', 'Purchases') +
      row('ob-bank', (m.payable ? 'Pay SARS ' : 'SARS refunds ') + randCents(Math.abs(m.net)), 'For ' + day(v.period.from) + ' to ' + day(v.period.to) + ' · check the documents below before filing on eFiling', m.payable ? 'wait' : 'ok', m.payable ? 'Payable' : 'Refund') + '</div>';
    var picker = '<div class="fopts" style="margin-top:12px"><input type="date" name="vatFrom" value="' + esc(v.period.from) + '" style="height:32px"><input type="date" name="vatTo" value="' + esc(v.period.to) + '" style="height:32px"><button type="button" class="btn ghost sm" data-iv-vatperiod>Show</button><button type="button" class="chip" data-iv-vatcsv><i class="ti ti-download"></i> Download (CSV)</button></div>';
    var docs = table(['Kind', 'Date', 'Reference', 'Customer or supplier', 'Incl VAT', 'VAT'], v.sales.map(function (x) { return '<tr><td>Sale</td><td>' + esc(day(x.day)) + '</td><td>' + esc(x.ref) + '</td><td>' + esc(x.party) + '</td><td class="num">' + randCents(x.total) + '</td><td class="num">' + randCents(x.vat) + '</td></tr>'; })
      .concat(v.purchases.map(function (x) { return '<tr><td>Purchase</td><td>' + esc(day(x.day)) + '</td><td>' + esc(x.ref) + '</td><td>' + esc(x.party) + '</td><td class="num">' + randCents(x.total) + '</td><td class="num">' + randCents(x.vat) + '</td></tr>'; })));
    return settings + picker + summary + '<h3 style="margin-top:14px">The documents</h3>' + docs + '<p class="tiny" style="margin:8px 0 0">A summary to help fill in the VAT201 on SARS eFiling. Your accountant or tax practitioner should check it before you submit.</p>';
  }

  function invoiceForm() {
    var d = state.data;
    var customers = d.customers.map(function (c) { return [c.id, c.name]; });
    var cats = (d.incomeCategories || []).map(function (c) { return [c, c]; });
    var vatOn = state.vat && state.vat.settings ? state.vat.settings.registered : null;
    function lineHtml() { return '<div class="iv-line" style="display:grid;gap:6px;grid-template-columns:minmax(0,3fr) minmax(0,1fr) minmax(0,1.3fr)' + (vatOn !== false ? ' minmax(0,1fr)' : '') + ';margin-top:6px"><input name="desc" maxlength="300" placeholder="Hall hire, Saturday 21 Nov"><input name="qty" inputmode="decimal" value="1"><input name="price" inputmode="decimal" placeholder="Price R">' + (vatOn !== false ? '<select name="vat"><option value="0">No VAT</option><option value="15">15% VAT</option></select>' : '') + '</div>'; }
    var due = new Date(Date.now() + 30 * 86400000).toISOString().slice(0, 10);
    var wrap = modal('New invoice', 'The church’s invoice to a customer',
      '<label class="fld"><span>Who it is for</span><select name="customerId">' + opts(customers, '', customers.length ? 'Choose the customer' : 'Add a customer first') + '</select></label>' +
      '<div class="fld"><span>Date and due date</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="issueDate" type="date" value="' + esc(d.today) + '"><input name="dueDate" type="date" value="' + due + '"></div></div>' +
      '<label class="fld"><span>Kind of income</span>' + (cats.length ? '<select name="category">' + opts(cats.concat([['Hall hire', 'Hall hire'], ['School fees', 'School fees'], ['Conference', 'Conference']].filter(function (x) { return !cats.some(function (c) { return c[0] === x[0]; }); })), '', 'Choose') + '</select>' : '<input name="category" maxlength="120" placeholder="Hall hire">') + '</label>' +
      '<div class="fld"><span>Lines</span><div data-iv-lines>' + lineHtml() + '</div><button type="button" class="btn ghost sm" data-iv-addline style="margin-top:6px">Add a line</button></div>' +
      '<label class="fld"><span>Note on the invoice (optional)</span><input name="notes" maxlength="1000" placeholder="Thank you for supporting the church"></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-iv-close>Cancel</button><button type="submit" class="chip dark">Make the invoice</button></div>');
    var form = $('form', wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-iv-addline]')) $('[data-iv-lines]', wrap).insertAdjacentHTML('beforeend', lineHtml()); });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      var lines = []; wrap.querySelectorAll('.iv-line').forEach(function (l) { var de = $('[name="desc"]', l).value, pr = $('[name="price"]', l).value; if (de || pr) lines.push({ description: de, quantity: $('[name="qty"]', l).value, unitPrice: pr, vatRate: $('[name="vat"]', l) ? Number($('[name="vat"]', l).value) : 0 }); });
      api('/api/admin/finance/invoices', { method: 'POST', body: { customerId: form.customerId.value, issueDate: form.issueDate.value, dueDate: form.dueDate.value, category: form.category.value, notes: form.notes.value, lines: lines } })
        .then(function (r) { closeModal(); toast(r.number + ' made · ' + randCents(r.total)); state.tab = 'invoices'; load(); })
        .catch(function (err) { b.disabled = false; showError(wrap, err); });
    });
  }
  function customerForm() {
    var wrap = modal('Add a customer', 'Someone the church invoices',
      '<label class="fld"><span>Name</span><input name="name" maxlength="160" required placeholder="Grace Primary School"></label>' +
      '<div class="fld"><span>Email and phone</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="email" maxlength="160" placeholder="accounts@school.co.za"><input name="phone" maxlength="40"></div></div>' +
      '<label class="fld"><span>Address (optional)</span><input name="address" maxlength="300"></label><label class="fld"><span>Their VAT number (optional)</span><input name="vatNumber" maxlength="30"></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-iv-close>Cancel</button><button type="submit" class="chip dark">Save</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      api('/api/admin/finance/customers', { method: 'POST', body: { name: form.name.value, email: form.email.value, phone: form.phone.value, address: form.address.value, vatNumber: form.vatNumber.value } })
        .then(function () { closeModal(); toast('Customer added'); load(); }).catch(function (err) { b.disabled = false; showError(wrap, err); });
    });
  }
  function openInvoice(i) {
    var st = STATE[i.state] || ['off', i.state];
    var lines = table(['Description', 'Qty', 'Price', 'Amount'], i.lines.map(function (l) { return '<tr><td>' + esc(l.description) + (l.vatRate ? ' (15% VAT)' : '') + '</td><td>' + l.quantity + '</td><td class="num">' + randCents(l.unitPrice) + '</td><td class="num">' + randCents(l.lineTotal + l.lineVat) + '</td></tr>'; }));
    var pays = i.payments.length ? '<div class="rows">' + i.payments.map(function (p) { return row('ob-coins', 'Received ' + randCents(p.amount), [day(p.paidOn), p.reference].filter(Boolean).join(' · '), 'ok', 'Paid'); }).join('') + '</div>' : '';
    var canPay = state.data.canEdit && i.outstanding > 0;
    var wrap = modal(i.number + ' · ' + i.customerName, st[1] + ' · ' + randCents(i.total) + (i.outstanding > 0 ? ' · ' + randCents(i.outstanding) + ' owed' : ''),
      '<div class="fld"><span>' + esc([day(i.issueDate), 'due ' + day(i.dueDate), i.category, i.sentTo ? 'emailed to ' + i.sentTo : ''].filter(Boolean).join(' · ')) + '</span>' + lines + '</div>' +
      (pays ? '<div class="fld"><span>Money received</span>' + pays + '</div>' : '') +
      (canPay ? '<div class="fld"><span>Record money received · it goes into the books as income for the bank inbox to match</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr 1fr"><input name="paidOn" type="date" value="' + esc(state.data.today) + '"><input name="payAmount" inputmode="decimal" value="' + esc(i.outstanding) + '"><input name="payRef" maxlength="120" placeholder="Reference"></div><div style="margin-top:8px"><button type="button" class="chip dark" data-iv-pay>Record it</button></div></div>' : '') +
      (state.data.canEdit && i.state === 'OPEN' ? '<div class="fld"><span>Cancel it</span><input name="voidReason" maxlength="500" placeholder="Why, e.g. the booking was cancelled"></div>' : '') +
      '<div class="cal-error" hidden></div><div class="mf">' + (state.data.canEdit && i.state === 'OPEN' ? '<button type="button" class="btn ghost sm danger" data-iv-void>Cancel the invoice</button>' : '') + '<span class="sp"></span>' +
      '<button type="button" class="btn ghost sm" data-iv-print><i class="ti ti-printer"></i> Print or PDF</button>' + (i.state !== 'VOIDED' && state.data.canEdit ? '<button type="button" class="btn ghost sm" data-iv-send>Email it</button>' : '') + '<button type="button" class="btn ghost sm" data-iv-close>Close</button></div>');
    var form = $('form', wrap); form.addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button'); if (!t) return;
      function fail(err) { t.disabled = false; showError(wrap, err); }
      if (t.hasAttribute('data-iv-print')) { openHtml('/api/admin/finance/invoices/' + i.id + '/print'); return; }
      if (t.hasAttribute('data-iv-send')) {
        var email = i.customerEmail || window.prompt('The customer’s email address'); if (!email) return;
        t.disabled = true; api('/api/admin/finance/invoices/' + i.id + '/send', { method: 'POST', body: { email: email } }).then(function (r) { closeModal(); toast('Emailed to ' + r.sentTo); load(); }).catch(fail); return;
      }
      if (t.hasAttribute('data-iv-pay')) {
        t.disabled = true; api('/api/admin/finance/invoices/' + i.id + '/payments', { method: 'POST', body: { paidOn: form.paidOn.value, amount: form.payAmount.value, reference: form.payRef.value } })
          .then(function (r) { closeModal(); toast(r.outstanding > 0 ? 'Recorded · ' + randCents(r.outstanding) + ' still owed' : 'Recorded · paid in full'); load(); }).catch(fail); return;
      }
      if (t.hasAttribute('data-iv-void')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to cancel it'; return; }
        t.disabled = true; api('/api/admin/finance/invoices/' + i.id + '/void', { method: 'POST', body: { reason: form.voidReason.value } }).then(function () { closeModal(); toast('Invoice cancelled'); load(); }).catch(fail);
      }
    });
  }

  function load() {
    return api('/api/admin/finance/invoices').then(function (d) { state.data = d; state.error = ''; render(); }).catch(function (err) { state.error = err.message; render(); });
  }
  var bound = null;
  function bind(host) {
    if (bound === host) return; bound = host;
    host.addEventListener('click', function (e) {
      var t = e.target.closest('[data-iv-tab]'); if (t) { state.tab = t.getAttribute('data-iv-tab'); render(); return; }
      if (e.target.closest('[data-iv-new]')) { if (!state.data.customers.length) { toast('Add the customer first, under Customers.'); state.tab = 'customers'; render(); return; } if (!state.vat) { api('/api/admin/finance/vat').then(function (r) { state.vat = r; invoiceForm(); }).catch(function () { invoiceForm(); }); } else invoiceForm(); return; }
      if (e.target.closest('[data-iv-customer]')) { customerForm(); return; }
      var o = e.target.closest('[data-iv-open]'); if (o) { var id = o.getAttribute('data-iv-open'); var found = state.data.invoices.filter(function (x) { return x.id === id; })[0]; if (found) openInvoice(found); return; }
      if (e.target.closest('[data-iv-vatperiod]')) { var f = host.querySelector('[name="vatFrom"]').value, to = host.querySelector('[name="vatTo"]').value; api('/api/admin/finance/vat?from=' + encodeURIComponent(f) + '&to=' + encodeURIComponent(to)).then(function (r) { state.vat = r; render(); }).catch(function (err) { toast(err.message); }); return; }
      if (e.target.closest('[data-iv-vatcsv]')) {
        var v = state.vat; fetch('/api/admin/finance/vat?format=csv&from=' + v.period.from + '&to=' + v.period.to, { headers: headers(), credentials: 'same-origin' }).then(function (r) { if (!r.ok) throw new Error('Could not make the file.'); return r.blob(); })
          .then(function (blob) { var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = 'vat-' + v.period.from + '-to-' + v.period.to + '.csv'; document.body.appendChild(a); a.click(); a.remove(); }).catch(function (err) { toast(err.message); });
      }
    });
    host.addEventListener('submit', function (e) {
      var f = e.target.closest('.iv-vat'); if (!f) return; e.preventDefault();
      api('/api/admin/finance/vat', { method: 'PUT', body: { registered: f.registered.value === 'true', vatNumber: f.vatNumber.value, periodMonths: f.periodMonths.value, firstPeriodMonth: f.firstPeriodMonth.value } })
        .then(function () { toast('VAT settings saved'); state.vat = null; render(); }).catch(function (err) { var box = $('.cal-error', f); box.hidden = false; box.textContent = err.message; });
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-iv-open]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpayInvoices = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
