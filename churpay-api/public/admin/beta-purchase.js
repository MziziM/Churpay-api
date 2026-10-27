/* beta-purchase.js — Money › Purchase (founder 2026-10-27: e-procurement, named "Purchase"). Step 1: a ministry
   leader or the office asks to buy, the office adds quotes from the church's suppliers, the right people approve by
   amount (treasurer; the pastor from R10 000; the council from R20 000; three quotes from R2 000), and the order goes
   to the supplier by email. A supplier's bank account counts only once a second person confirms it from the bank
   letter. Included on Church+; on Growth it is the Purchase add-on (R199 a month). API: /api/admin/purchase
   (src/routes.purchase.js); rules in src/purchase-rules.js. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  // back from a card payment the portal opens on Money › Purchase, where the payment is checked
  if (/[?&]addonpay=/.test(window.location.search)) {
    // the portal's own route restore runs before Purchase is shown, so open it once its pill appears
    var tries = 0;
    var opener = window.setInterval(function () {
      tries += 1;
      var pill = document.querySelector('.panel[data-panel="giving"] .section-tabs button[data-section="purchase"]');
      var money = document.querySelector('#nav button[data-tab="giving"]');
      if (pill && !pill.hidden && money && !money.hidden) {
        window.clearInterval(opener);
        if (!money.classList.contains('active')) money.click();
        window.setTimeout(function () { pill.click(); }, 150);
      } else if (tries > 80) window.clearInterval(opener);
    }, 250);
  }
  var state = { host: null, data: null, tab: 'waiting', error: '' };
  var STEP = { TREASURER: 'Treasurer', PASTOR: 'Pastor', COUNCIL: 'Council or committee' };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function rand(n) { return 'R' + Math.round(Number(n) || 0).toLocaleString('en-ZA').replace(/[\u00a0\u202f,]/g, ' '); }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || ('Could not complete that (' + res.status + ')')); err.code = json.code; throw err; } return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function me() { return (state.data && state.data.me) || {}; }
  function role() { return String(me().role || '').toLowerCase(); }
  function office() { return ['admin', 'finance', 'accountant'].indexOf(role()) >= 0; }
  function requests() { return (state.data && state.data.requests) || []; }
  function suppliers() { return (state.data && state.data.suppliers) || []; }
  function settings() { return (state.data && state.data.settings) || { quoteFrom: 2000, pastorFrom: 10000, councilFrom: 20000 }; }
  function myTurn(x) { return x.status === 'AWAITING_APPROVAL' && (x.waitingRoles || []).indexOf(role()) >= 0; }
  var STATUS = {
    QUOTING: ['wait', 'Getting quotes'], AWAITING_APPROVAL: ['wait', 'Waiting'], APPROVED: ['new', 'Approved'],
    ORDERED: ['ok', 'Ordered'], PAID: ['ok', 'Paid'], REJECTED: ['late', 'Declined'], CANCELLED: ['off', 'Cancelled']
  };
  var TABS = [
    ['waiting', 'Waiting for approval', function (x) { return x.status === 'AWAITING_APPROVAL'; }],
    ['quoting', 'Getting quotes', function (x) { return x.status === 'QUOTING'; }],
    ['approved', 'Approved', function (x) { return x.status === 'APPROVED'; }],
    ['ordered', 'Ordered', function (x) { return x.status === 'ORDERED'; }],
    ['paid', 'Paid', function (x) { return x.status === 'PAID'; }],
    ['closed', 'Declined or cancelled', function (x) { return x.status === 'REJECTED' || x.status === 'CANCELLED'; }],
    ['suppliers', 'Suppliers', null],
    ['rules', 'Rules', null]
  ];
  function illoFor(x) { var t = String((x.title || '') + ' ' + (x.category || '')).toLowerCase(); if (/mixer|sound|speaker|mic/.test(t)) return 'ob-mixer'; if (/chair/.test(t)) return 'ob-chair'; if (/food|parcel|grocer/.test(t)) return 'ob-bowl'; if (/laptop|computer|printer/.test(t)) return 'ob-laptop'; if (/project|screen/.test(t)) return 'ob-projector'; if (/bus|car|vehicle|fuel/.test(t)) return 'ob-car'; if (/light/.test(t)) return 'ob-lights'; return 'ob-checklist'; }

  /* ---------- page ---------- */
  // Growth (founder 2026-10-27): a free month the church starts itself, then R199 a month or R1 990 a year
  // by card first (founder 2026-10-27: "allow card payment"): Paystack checkout, and the card renews it by itself
  function keepButtons() { return '<button type="button" class="chip dark" data-pu-card="MONTHLY"><i class="ti ti-credit-card"></i> Keep Purchase · R199 a month by card</button><button type="button" class="chip" data-pu-card="ANNUAL">R1 990 a year by card</button><button type="button" class="btn ghost sm" data-pu-keep="MONTHLY">An EFT invoice instead</button>'; }
  function lockedView(access) {
    var s = access.state;
    if (s === 'UPGRADE') return card('Purchase', 'On Church+, or Growth with the Purchase add-on', '<div class="rows">' + row('ob-checklist', 'Ask, compare, approve and order', 'Quotes, approvals by amount and orders to suppliers, all on one trail', 'off', 'Upgrade') + '</div>');
    var what = row('ob-checklist', 'Ask to buy, quotes and approvals', 'Ministry leaders ask; three quotes from ' + rand(settings().quoteFrom) + '; the treasurer, the pastor and the council approve by amount', 'new', 'Add-on') +
      row('ob-mail', 'Orders, invoices and paying', 'Each order gets a number, the invoice is checked against it, and the payment is matched to the bank', 'new', 'Add-on') +
      row('ob-bank', 'Supplier bank accounts checked by two people', 'A new or changed account counts only when someone else confirms it', 'new', 'Add-on');
    if (s === 'TRIAL_ENDED') return card('Purchase', 'Your free month ended on ' + day(access.trialEndsAt), '<div class="rows">' + row('ob-clock', 'Keep Purchase to carry on', 'Everything you entered is kept and opens again as soon as you keep it', 'wait', 'Ended') + what + '</div><div class="fopts" style="margin-top:12px">' + (office() ? keepButtons() : stw('wait', 'The treasurer or an admin keeps it')) + '</div>');
    if (s === 'LAPSED') return card('Purchase', 'The Purchase invoice is not paid', '<div class="rows">' + row('ob-statement', access.openInvoice ? 'Invoice ' + access.openInvoice.invoiceNumber + ' · ' + rand((access.openInvoice.amountCents || 0) / 100) : 'Pay the Purchase invoice', 'Pay it by card now, or by EFT with the invoice number as the reference; Purchase opens again as soon as it is paid', 'late', 'Unpaid') + '</div>' + (office() ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-pu-card=""><i class="ti ti-credit-card"></i> Pay it by card</button></div>' : ''));
    return card('Purchase', 'Try it free for a month · then R199 a month on Growth', '<div class="rows">' + what + '</div><div class="fopts" style="margin-top:12px">' +
      (office() || role() === 'pastor' ? '<button type="button" class="chip dark" data-pu-trial>Start the free month</button>' : stw('wait', 'The church office starts the free month')) + '</div>' +
      '<p class="tiny" style="margin:10px 0 0">Nothing is charged for the free month. Before it ends Churpay emails you; keep Purchase for R199 a month or R1 990 a year, or let it close and keep what you entered.</p>');
  }
  // the line at the top of the page while the free month runs, or while a kept add-on waits for its invoice
  function addonLine(access) {
    if (access.state === 'TRIAL') {
      var left = Math.max(0, Math.ceil((new Date(access.trialEndsAt).getTime() - Date.now()) / 86400000));
      return '<div class="rows" style="margin-bottom:10px">' + row('ob-clock', 'Free month · ' + left + ' day' + (left === 1 ? '' : 's') + ' left', 'It ends on ' + day(access.trialEndsAt) + '. Keep Purchase for R199 a month or R1 990 a year.', 'new', 'Free') + '</div>' + (office() ? '<div class="fopts" style="margin:0 0 12px">' + keepButtons() + '</div>' : '');
    }
    if (access.state === 'ADDON' && access.openInvoice) return '<div class="rows" style="margin-bottom:10px">' + row('ob-statement', 'Invoice ' + access.openInvoice.invoiceNumber + ' · ' + rand((access.openInvoice.amountCents || 0) / 100), 'Due ' + day(access.openInvoice.dueAt) + ' · pay by card, or by EFT with the invoice number as the reference', 'wait', 'To pay') + '</div>' + (office() ? '<div class="fopts" style="margin:0 0 12px"><button type="button" class="chip dark" data-pu-card=""><i class="ti ti-credit-card"></i> Pay it by card</button></div>' : '');
    if (access.state === 'ADDON' && access.card && !access.ownerGranted) return '<div class="rows" style="margin-bottom:12px">' + row('ob-bank', 'Renews by card · ' + access.card.brand + ' ending ' + access.card.last4, access.paidUntil ? 'Paid up to ' + day(access.paidUntil) + ' · the next payment is taken a week before' : 'The next payment is taken a week before the paid time ends', 'ok', 'Paid') + '</div>';
    return '';
  }
  function card(title, sub, body) { return '<section class="card sunset"><h3>' + esc(title) + '</h3><div class="sub">' + esc(sub) + '</div>' + body + '</section>'; }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var access = state.data.access || {};
    if (access.state !== 'INCLUDED' && access.state !== 'ADDON' && access.state !== 'TRIAL') { host.innerHTML = '<div class="sunset-overview plans">' + lockedView(access) + '</div>'; return; }
    var list = requests();
    var counts = {}; TABS.forEach(function (t) { if (t[2]) counts[t[0]] = list.filter(t[2]).length; });
    counts.suppliers = suppliers().length;
    var mine = list.filter(myTurn).length;
    var tabs = TABS.map(function (t) { return '<button type="button" class="chip' + (state.tab === t[0] ? ' on' : '') + '" data-pu-tab="' + t[0] + '">' + esc(t[1]) + (counts[t[0]] != null ? ' · ' + counts[t[0]] : '') + '</button>'; }).join('');
    var body;
    if (state.tab === 'suppliers') body = suppliersView();
    else if (state.tab === 'rules') body = rulesView();
    else {
      var test = TABS.filter(function (t) { return t[0] === state.tab; })[0][2];
      body = list.filter(test).map(function (x) {
        var st = STATUS[x.status] || ['off', x.status];
        var word = myTurn(x) ? stw('wait', 'Your turn') : x.status === 'AWAITING_APPROVAL' ? stw('wait', STEP[x.waitingFor] || 'Waiting') : x.status === 'ORDERED' && x.order ? orderWord(x.order) : stw(st[0], st[1]);
        var bits = [x.ref, x.ministryName || x.category, x.quotes.length + ' of ' + x.quotesNeeded + ' quotes', x.neededBy ? 'needed by ' + day(x.neededBy) : '', x.order ? x.order.poNumber : ''].filter(Boolean).join(' · ');
        return '<div class="act" role="button" tabindex="0" data-pu-open="' + esc(x.id) + '">' + svg(illoFor(x)) + '<span><b>' + esc(x.title) + ' · ' + rand(x.amount) + '</b><small>' + esc(bits) + '</small></span>' + word + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-checklist') + '<span><b>Nothing here</b><small>Press Ask to buy to start one</small></span>' + stw('off', 'Quiet') + '</div>';
      body = '<div class="rows">' + body + '</div>';
    }
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' +
      '<section class="card sunset"><h3>Purchase</h3><div class="sub">' + (mine ? mine + ' waiting for you · ' : '') + 'Ask, quotes, approval, order</div>' + addonLine(access) +
      '<div class="fopts" style="margin:10px 0 4px">' + tabs + '</div>' + body +
      '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-pu-ask><i class="ti ti-plus"></i> Ask to buy</button>' + (office() ? '<button type="button" class="chip" data-pu-supplier="">Add a supplier</button>' : '') + '</div></section>' +
      sideCard() + '</div></div>';
  }
  function sideCard() {
    var s = settings();
    var budgets = (state.data.budgets || []).slice(0, 6).map(function (b) {
      var left = b.budget - b.spent - b.held;
      return row('ob-coins', b.category, rand(b.spent) + ' spent · ' + rand(b.held) + ' held on orders · ' + rand(b.budget) + ' budget', left < 0 ? 'late' : 'ok', left < 0 ? 'Over' : rand(left) + ' left');
    }).join('');
    return '<section class="card sunset"><h3>Who says yes</h3><div class="sub">This church’s amounts · change them under Rules</div><div class="rows">' +
      row('ob-statement', 'Under ' + rand(s.quoteFrom), 'One quote · the treasurer approves', 'ok', 'Treasurer') +
      row('ob-statement', 'From ' + rand(s.quoteFrom), 'Three quotes, or a reason for fewer', 'wait', '3 quotes') +
      row('ob-cert', 'From ' + rand(s.pastorFrom), 'The treasurer, then the pastor', 'wait', 'Pastor') +
      row('ob-people', 'From ' + rand(s.councilFrom), 'Then the council or committee, with the minute', 'wait', 'Council') +
      '</div>' + (budgets ? '<h3 style="margin-top:14px">This month’s budget</h3><div class="rows">' + budgets + '</div>' : '') + '</section>';
  }
  function suppliersView() {
    var rows = suppliers().map(function (s) {
      var bank = s.bankChangePending ? stw('wait', 'Bank to confirm') : s.bankConfirmedAt ? stw('ok', 'Bank confirmed') : stw('off', 'No bank account');
      var bits = [s.category, s.contactName, s.email || s.phone, s.bankName ? s.bankName + ' ···' + s.bankLast4 : ''].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-pu-supplier="' + esc(s.id) + '">' + svg('ob-tools') + '<span><b>' + esc(s.name) + '</b><small>' + esc(bits || 'No details yet') + '</small></span>' + bank + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-tools') + '<span><b>No suppliers yet</b><small>Add the shops and companies the church buys from</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<div class="rows">' + rows + '</div>';
  }
  function rulesView() {
    var s = settings();
    if (!office()) return '<div class="rows">' + row('ob-statement', 'Quotes from ' + rand(s.quoteFrom), 'Pastor from ' + rand(s.pastorFrom) + ' · council from ' + rand(s.councilFrom), 'ok', 'Rules') + '</div>';
    return '<form class="pu-rules" style="display:grid;gap:10px;margin-top:10px;max-width:420px">' +
      '<label class="fld"><span>Three quotes from (R)</span><input name="quoteFrom" inputmode="decimal" value="' + esc(s.quoteFrom) + '"></label>' +
      '<label class="fld"><span>The pastor approves too from (R)</span><input name="pastorFrom" inputmode="decimal" value="' + esc(s.pastorFrom) + '"></label>' +
      '<label class="fld"><span>The council or committee too from (R)</span><input name="councilFrom" inputmode="decimal" value="' + esc(s.councilFrom) + '"></label>' +
      '<div class="cal-error" hidden></div><div><button type="submit" class="chip dark">Save the amounts</button></div></form>';
  }

  /* ---------- modals (centred, never closed by a tap outside) ---------- */
  function closeModal() { var m = document.getElementById('betaPuModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaPuModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-pu-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-pu-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) return; box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }
  function busy(btn, on) { if (btn) btn.disabled = !!on; }
  function opts(list, value, blank) { return (blank ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }

  function askForm() {
    var d = state.data;
    var ministries = (d.ministries || []).map(function (m) { return [m.id, m.name]; });
    var cats = (d.budgets || []).map(function (b) { return [b.category, b.category]; });
    var wrap = modal('Ask to buy', 'It goes to the church office for quotes',
      '<label class="fld"><span>What do you need?</span><input name="title" maxlength="160" required placeholder="Sound mixer, 16 channels"></label>' +
      '<label class="fld"><span>Why</span><textarea name="reason" rows="2" maxlength="1000" placeholder="Youth Sunday and Friday youth nights"></textarea></label>' +
      '<label class="fld"><span>About how much (R)</span><input name="estimate" inputmode="decimal" required placeholder="18500"></label>' +
      '<label class="fld"><span>Needed by</span><input name="neededBy" type="date"></label>' +
      (ministries.length ? '<label class="fld"><span>Ministry</span><select name="ministryId">' + opts(ministries, '', 'Not for one ministry') + '</select></label>' : '') +
      '<label class="fld"><span>Budget line</span>' + (cats.length ? '<select name="category">' + opts(cats, '', 'Not on a budget line') + '</select>' : '<input name="category" maxlength="80" placeholder="Equipment">') + '</label>' +
      '<label class="fld"><span>Details for the supplier (optional)</span><textarea name="details" rows="2" maxlength="2000"></textarea></label>' +
      '<label style="display:flex;align-items:center;gap:8px;font-size:13px;margin:2px 4px"><input type="checkbox" name="emergency" style="width:auto;margin:0"> <span>Emergency: bought first, approved within 7 days</span></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pu-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Send for quotes</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/purchase/requests', { method: 'POST', body: { title: form.title.value, reason: form.reason.value, estimate: form.estimate.value, neededBy: form.neededBy.value || null, ministryId: form.ministryId ? form.ministryId.value : null, category: form.category.value, details: form.details.value, emergency: form.emergency.checked } })
        .then(function (r) { closeModal(); toast('Asked · ' + r.ref); state.tab = 'quoting'; load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }

  function openRequest(x) {
    var s = suppliers();
    var budget = (state.data.budgets || []).filter(function (b) { return String(b.category).toLowerCase() === String(x.category || '').toLowerCase(); })[0];
    var budgetHtml = budget ? '<div class="fld"><span>' + esc(budget.category) + ' budget this month · ' + rand(budget.budget) + '</span><p style="margin:4px 0 0">' + rand(budget.spent) + ' spent · ' + rand(budget.held) + ' held on orders · this ' + rand(x.amount) + ' · ' + (budget.budget - budget.spent - budget.held - (x.order ? 0 : x.amount) < 0 ? '<b>over budget</b>' : rand(budget.budget - budget.spent - budget.held - (x.order ? 0 : x.amount)) + ' left after') + '</p></div>' : '';
    var cheapest = x.quotes.length ? x.quotes[0].amount : 0;
    var quotes = x.quotes.map(function (q) {
      var chosen = x.chosenQuoteId ? x.chosenQuoteId === q.id : q.amount === cheapest;
      var file = q.filename ? ' <button type="button" class="btn ghost sm" data-pu-file="' + esc(q.id) + '"><i class="ti ti-file-text"></i> Open the quote</button>' : '';
      return '<div>' + svg('ob-statement') + '<span><b>' + esc(q.supplierName) + ' · ' + rand(q.amount) + '</b><small>' + esc([q.deliveryDays != null ? q.deliveryDays + ' days to deliver' : '', q.fromSupplier ? 'sent by the supplier' : '', q.note].filter(Boolean).join(' · ')) + file + '</small></span>' +
        (x.status === 'QUOTING' ? '<label class="chip' + (chosen ? ' on' : '') + '" style="cursor:pointer"><input type="radio" name="chosen" value="' + esc(q.id) + '"' + (chosen ? ' checked' : '') + ' style="margin-right:6px">Choose</label>' + (office() || role() === 'pastor' ? '<button type="button" class="btn ghost sm danger" data-pu-unquote="' + esc(q.id) + '">Remove</button>' : '') : (x.chosenQuoteId === q.id ? stw('ok', 'Chosen') : stw('off', 'Not chosen'))) + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-statement') + '<span><b>No quotes yet</b><small>' + x.quotesNeeded + ' needed for this amount</small></span>' + stw('wait', 'Quotes') + '</div>';
    var approvals = x.steps.map(function (step) {
      var a = (x.approvals || []).filter(function (y) { return y.step === step; }).slice(-1)[0];
      return a ? row(step === 'COUNCIL' ? 'ob-people' : 'ob-cert', STEP[step], (a.memberName || 'Someone') + ' · ' + day(a.createdAt) + (a.note ? ' · ' + a.note : ''), a.decision === 'APPROVED' ? 'ok' : 'late', a.decision === 'APPROVED' ? 'Approved' : 'Declined')
        : row(step === 'COUNCIL' ? 'ob-people' : 'ob-cert', STEP[step], x.waitingFor === step ? 'Waiting now' : 'After the step before', x.waitingFor === step ? 'wait' : 'off', x.waitingFor === step ? 'Waiting' : 'Later');
    }).join('');
    var parts = [];
    parts.push('<div class="fld"><span>' + esc([x.ref, x.ministryName, x.category, x.requestedByName ? 'asked by ' + x.requestedByName : '', x.neededBy ? 'needed by ' + day(x.neededBy) : ''].filter(Boolean).join(' · ')) + '</span>' + (x.reason ? '<p style="margin:4px 0 0">' + esc(x.reason) + '</p>' : '') + (x.emergency ? '<p style="margin:4px 0 0">' + stw('late', 'Emergency') + '</p>' : '') + '</div>');
    if (x.splitNote) parts.push('<div class="fld"><span>Look at this</span><p style="margin:4px 0 0">' + stw('late', 'Split order?') + ' ' + esc(x.splitNote) + '</p></div>');
    if (x.oneQuoteReason) parts.push('<div class="fld"><span>Fewer quotes, because</span><p style="margin:4px 0 0">' + esc(x.oneQuoteReason) + '</p></div>');
    if (x.chooseReason) parts.push('<div class="fld"><span>Not the cheapest, because</span><p style="margin:4px 0 0">' + esc(x.chooseReason) + '</p></div>');
    parts.push(budgetHtml);
    parts.push('<div class="fld"><span>Quotes · ' + x.quotes.length + ' of ' + x.quotesNeeded + '</span><div class="rows">' + quotes + '</div></div>');
    if (x.status === 'QUOTING' && (office() || role() === 'pastor')) {
      parts.push('<div class="fld"><span>Add a quote</span><div style="display:grid;gap:8px;grid-template-columns:minmax(0,2fr) minmax(0,1fr) minmax(0,1fr)">' +
        '<select name="supplierId">' + opts(s.map(function (y) { return [y.id, y.name]; }), '', s.length ? 'Choose the supplier' : 'Add a supplier first') + '</select>' +
        '<input name="amount" inputmode="decimal" placeholder="Price R">' + '<input name="deliveryDays" inputmode="numeric" placeholder="Days">' + '</div>' +
        '<input name="qnote" maxlength="500" placeholder="Note (optional)" style="margin-top:8px"><input name="qfile" type="file" accept="application/pdf,image/*" style="margin-top:8px">' +
        '<div style="margin-top:8px"><button type="button" class="chip" data-pu-addquote>Add the quote</button> <button type="button" class="btn ghost sm" data-pu-supplier="">New supplier</button></div></div>');
      parts.push(linksBlock(x, 'QUOTE'));
      parts.push('<label class="fld"><span>If there are fewer quotes than needed, why</span><input name="oneQuoteReason" maxlength="500" placeholder="Only one supplier in town"></label>');
      parts.push('<label class="fld"><span>If the chosen quote is not the cheapest, why</span><input name="chooseReason" maxlength="500" placeholder="Delivers before Youth Sunday"></label>');
    }
    if (x.status !== 'QUOTING') parts.push('<div class="fld"><span>Approvals</span><div class="rows">' + approvals + '</div></div>');
    if (myTurn(x)) {
      parts.push('<div class="fld"><span>Your step · ' + esc(STEP[x.waitingFor]) + '</span>' +
        '<label style="display:flex;gap:8px;align-items:flex-start;margin-top:6px;font-size:13px"><input type="checkbox" name="notRelated" style="width:auto;margin:2px 0 0"> <span>I am not related to this supplier and gain nothing from this purchase</span></label>' +
        (x.waitingFor === 'COUNCIL' ? '<input name="councilMinute" maxlength="500" placeholder="Meeting and minute, e.g. Church council 3 Nov, minute 7" style="margin-top:8px"><input name="councilDate" type="date" style="margin-top:8px">' : '') +
        '<textarea name="note" rows="2" maxlength="1000" placeholder="Note (needed if you decline)" style="margin-top:8px"></textarea></div>');
    }
    if (x.status === 'APPROVED' && office()) {
      var chosen = x.quotes.filter(function (q) { return q.id === x.chosenQuoteId; })[0] || {};
      var sup = s.filter(function (y) { return y.id === chosen.supplierId; })[0] || {};
      parts.push('<label class="fld"><span>Send the order to</span><input name="orderEmail" type="email" value="' + esc(sup.email || '') + '" placeholder="orders@supplier.co.za"></label>');
    }
    if (x.order) parts.push('<div class="fld"><span>Order</span><div class="rows">' + row('ob-mail', x.order.poNumber + ' · ' + rand(x.order.amount), x.order.supplierName + (x.order.sentTo ? ' · emailed to ' + x.order.sentTo + ' on ' + day(x.order.sentAt) : ' · not emailed'), 'ok', 'Ordered') + '</div></div>' + (!x.order.paidAt && (office() || role() === 'pastor') ? linksBlock(x, 'INVOICE') : '') + stepTwo(x));
    parts.push('<div class="fld"><button type="button" class="btn ghost sm" data-pu-history>Show the history</button><div data-pu-events></div></div>');
    var actions = '';
    var canCancel = ['QUOTING', 'AWAITING_APPROVAL', 'APPROVED'].indexOf(x.status) >= 0 && (office() || x.requestedBy === me().id);
    if (canCancel) actions += '<button type="button" class="btn ghost sm danger" data-pu-cancel>Cancel the ask</button>';
    actions += '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Close</button>';
    if (x.status === 'QUOTING' && (office() || role() === 'pastor')) actions += '<button type="button" class="chip dark" data-pu-submit>Send for approval</button>';
    if (myTurn(x)) actions += '<button type="button" class="btn ghost sm danger" data-pu-decide="REJECT">Decline</button><button type="button" class="chip dark" data-pu-decide="APPROVE">Approve</button>';
    if (x.status === 'APPROVED' && office()) actions += '<button type="button" class="chip dark" data-pu-order>Send the order</button>';
    var wrap = modal(x.title + ' · ' + rand(x.amount), (STATUS[x.status] || [0, x.status])[1], parts.join('') + '<div class="cal-error" hidden></div><div class="mf">' + actions + '</div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button, a'); if (!t) return;
      function done(msg) { closeModal(); toast(msg); load(); }
      function fail(err) { busy(t, false); showError(wrap, err); }
      if (t.hasAttribute('data-pu-file')) {
        e.preventDefault();
        var headers = {}; try { var tok = localStorage.getItem(TOKEN_KEY); if (tok) headers.Authorization = 'Bearer ' + tok; } catch (er) {}
        fetch('/api/admin/purchase/requests/' + x.id + '/quotes/' + t.getAttribute('data-pu-file') + '/file', { headers: headers, credentials: 'same-origin' })
          .then(function (r) { if (!r.ok) throw new Error('Could not open the quote'); return r.blob(); })
          .then(function (blob) { var url = URL.createObjectURL(blob); window.open(url, '_blank'); })
          .catch(function (err) { showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-copy')) { copyText(t.getAttribute('data-pu-copy')); return; }
      if (t.hasAttribute('data-pu-wa')) { whatsappTo(x, t.getAttribute('data-pu-wa'), t.getAttribute('data-kind')); return; }
      if (t.hasAttribute('data-pu-link')) {
        var kind = t.getAttribute('data-pu-link'), sid = kind === 'QUOTE' ? (form.linkSupplier ? form.linkSupplier.value : '') : '';
        if (kind === 'QUOTE' && !sid) { showError(wrap, new Error('Choose the supplier first.')); return; }
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/links', { method: 'POST', body: { kind: kind, supplierId: sid, email: t.getAttribute('data-email') === '1' } })
          .then(function (r) { if (!r.emailed && navigator.clipboard) navigator.clipboard.writeText(r.url).catch(function () {}); return reopen(x.id, r.emailed ? 'Link emailed to ' + r.supplierName : 'Link made for ' + r.supplierName + ' · copied'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-doc')) {
        var hd = {}; try { var tk = localStorage.getItem(TOKEN_KEY); if (tk) hd.Authorization = 'Bearer ' + tk; } catch (er) {}
        fetch('/api/admin/purchase/requests/' + x.id + '/document/' + t.getAttribute('data-pu-doc'), { headers: hd, credentials: 'same-origin' })
          .then(function (r) { if (!r.ok) throw new Error('Could not open the file'); return r.blob(); })
          .then(function (blob) { window.open(URL.createObjectURL(blob), '_blank'); })
          .catch(function (err) { showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-receive')) {
        busy(t, true);
        var all = (form.querySelector('input[name="recvAll"]:checked') || {}).value !== '0';
        readFileInput(form.recvFile).then(function (f) {
          return api('/api/admin/purchase/requests/' + x.id + '/receive', { method: 'POST', body: { all: all, note: form.recvNote.value, file: f, addAsset: !!(form.recvAsset && form.recvAsset.checked) } });
        }).then(function () { return reopen(x.id, all ? 'Marked as arrived' : 'Part delivery noted'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-invoice')) {
        busy(t, true);
        readFileInput(form.invFile).then(function (f) {
          return api('/api/admin/purchase/requests/' + x.id + '/invoice', { method: 'POST', body: { invoiceNumber: form.invNumber.value, invoiceDate: form.invDate.value || null, amount: form.invAmount.value, vat: form.invVat.value, file: f, notDuplicate: !!(form.notDuplicate && form.notDuplicate.checked) } });
        }).then(function (r) { return reopen(x.id, r.differs ? 'Invoice added · it differs from the order by more than 5%' : 'Invoice added · it matches the order'); })
          .catch(function (err) { if (err.code === 'MAYBE_DUPLICATE') { var l = wrap.querySelector('[data-pu-notdup]'); if (l) l.style.display = 'flex'; } fail(err); });
        return;
      }
      if (t.hasAttribute('data-pu-accept')) {
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/accept-difference', { method: 'POST', body: { reason: form.diffReason.value } }).then(function () { return reopen(x.id, 'Difference accepted'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-pay')) {
        busy(t, true);
        readFileInput(form.popFile).then(function (f) {
          return api('/api/admin/purchase/requests/' + x.id + '/pay', { method: 'POST', body: { paidOn: form.paidOn.value, reference: form.payRef.value, file: f } });
        }).then(function (r) { state.tab = 'paid'; return reopen(x.id, 'Paid · recorded as an expense' + (r.emailed ? ' · the supplier was emailed' : '') + (r.bankMatched ? ' · matched to the bank statement' : '')); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-supplier')) { supplierForm(null, function () { openRequest(findRequest(x.id) || x); }); return; }
      if (t.hasAttribute('data-pu-history')) {
        api('/api/admin/purchase/requests/' + x.id + '/events').then(function (d) {
          var box = $('[data-pu-events]', wrap); if (!box) return;
          box.innerHTML = '<div class="rows">' + (d.events || []).map(function (ev) { return row('ob-clock', ev.action.toLowerCase().replace(/_/g, ' ').replace(/^./, function (c) { return c.toUpperCase(); }), (ev.memberName || 'Someone') + ' · ' + new Date(ev.createdAt).toLocaleString('en-ZA', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }), 'ok', 'Logged'); }).join('') + '</div>';
          t.remove();
        }).catch(function (err) { showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-addquote')) {
        busy(t, true);
        var file = form.qfile && form.qfile.files && form.qfile.files[0];
        var send = function (filePayload) {
          api('/api/admin/purchase/requests/' + x.id + '/quotes', { method: 'POST', body: { supplierId: form.supplierId.value, amount: form.amount.value, deliveryDays: form.deliveryDays.value, note: form.qnote.value, file: filePayload } })
            .then(function () { toast('Quote added'); return load().then(function () { var y = findRequest(x.id); if (y) openRequest(y); }); })
            .catch(fail);
        };
        if (!file) return send(null);
        if (file.size > 4 * 1024 * 1024) return fail(new Error('Attach a PDF or photo under 4 MB.'));
        var reader = new FileReader();
        reader.onload = function () { send({ name: file.name, type: file.type, data: String(reader.result || '') }); };
        reader.onerror = function () { fail(new Error('Could not read that file.')); };
        reader.readAsDataURL(file);
        return;
      }
      if (t.hasAttribute('data-pu-unquote')) {
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/quotes/' + t.getAttribute('data-pu-unquote'), { method: 'DELETE' })
          .then(function () { return load().then(function () { var y = findRequest(x.id); if (y) openRequest(y); }); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-submit')) {
        busy(t, true);
        var chosen = form.querySelector('input[name="chosen"]:checked');
        api('/api/admin/purchase/requests/' + x.id + '/submit', { method: 'POST', body: { chosenQuoteId: chosen ? chosen.value : null, oneQuoteReason: form.oneQuoteReason ? form.oneQuoteReason.value : '', chooseReason: form.chooseReason ? form.chooseReason.value : '' } })
          .then(function (r) { state.tab = 'waiting'; done('Sent for approval · ' + r.steps.map(function (st) { return STEP[st].toLowerCase(); }).join(', then ')); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-decide')) {
        busy(t, true);
        var decision = t.getAttribute('data-pu-decide');
        api('/api/admin/purchase/requests/' + x.id + '/decide', { method: 'POST', body: { decision: decision, notRelated: form.notRelated ? form.notRelated.checked : false, note: form.note ? form.note.value : '', councilMinute: form.councilMinute ? form.councilMinute.value : '', councilDate: form.councilDate ? form.councilDate.value : '' } })
          .then(function (r) { if (r.status === 'APPROVED') state.tab = 'approved'; done(r.status === 'REJECTED' ? 'Declined' : r.status === 'APPROVED' ? 'Approved · ready to order' : 'Approved · next: ' + STEP[findNext(x, r.step)]); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-order')) {
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/order', { method: 'POST', body: { email: form.orderEmail ? form.orderEmail.value : '' } })
          .then(function (r) { state.tab = 'ordered'; done(r.poNumber + (r.emailed ? ' emailed to ' + r.sentTo : r.sentTo ? ' saved · the email did not send' : ' saved · not emailed')); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-cancel')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to cancel it'; return; }
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/cancel', { method: 'POST', body: {} }).then(function () { done('Cancelled'); }).catch(fail);
      }
    });
  }
  // where an order stands in step 2: ordered, arrived, invoice to check, ready to pay
  function orderStage(o) {
    if (!o) return '';
    if (o.paidAt) return 'PAID';
    if (!o.receivedAll) return o.receivedAt ? 'PART' : 'ORDERED';
    if (!o.invoiceNumber) return 'ARRIVED';
    if (o.invoiceDiffers && !o.differenceAcceptedBy) return 'DIFFERS';
    return 'READY';
  }
  function orderWord(o) {
    var w = { ORDERED: ['wait', 'Ordered'], PART: ['wait', 'Part here'], ARRIVED: ['wait', 'Invoice next'], DIFFERS: ['late', 'Invoice differs'], READY: ['new', 'Ready to pay'], PAID: ['ok', 'Paid'] }[orderStage(o)] || ['ok', 'Ordered'];
    return stw(w[0], w[1]);
  }
  function docButton(kind, label) { return '<button type="button" class="btn ghost sm" data-pu-doc="' + kind + '"><i class="ti ti-file-text"></i> ' + esc(label) + '</button>'; }
  function randCents(n) { var v = (Math.round((Number(n) || 0) * 100) / 100).toFixed(2).split('.'); return 'R' + Number(v[0]).toLocaleString('en-ZA').replace(/[\u00a0\u202f,]/g, ' ') + ',' + v[1]; }
  function stepTwo(x) {
    var o = x.order; if (!o) return '';
    var stage = orderStage(o), parts = [];
    var mayReceive = x.requestedBy === me().id || office() || role() === 'pastor';
    // delivery
    if (o.receivedAll) parts.push('<div class="fld"><span>Delivery</span><div class="rows">' + row('ob-checklist', 'All here', (o.receivedByName || 'Someone') + ' · ' + day(o.receivedAt) + (o.receivedNote ? ' · ' + o.receivedNote : '') + (o.assetId ? ' · added to the asset register' : ''), 'ok', 'Arrived') + '</div>' + (o.deliveryFilename ? docButton('delivery', 'Open the delivery note') : '') + '</div>');
    else if (mayReceive) parts.push('<div class="fld"><span>Delivery' + (o.receivedAt ? ' · part here: ' + esc(o.receivedNote || '') : '') + '</span>' +
      '<label style="display:flex;gap:8px;align-items:center;font-size:13px;margin-top:6px"><input type="radio" name="recvAll" value="1" checked style="width:auto;margin:0"> All of it is here</label>' +
      '<label style="display:flex;gap:8px;align-items:center;font-size:13px;margin-top:4px"><input type="radio" name="recvAll" value="0" style="width:auto;margin:0"> Only part of it came</label>' +
      '<input name="recvNote" maxlength="1000" placeholder="Note (say what is missing if only part came)" style="margin-top:8px">' +
      '<span class="tiny" style="display:block;margin-top:8px">Photo or PDF of the delivery note</span><input name="recvFile" type="file" accept="application/pdf,image/*">' +
      '<label style="display:flex;gap:8px;align-items:center;font-size:13px;margin-top:8px"><input type="checkbox" name="recvAsset" style="width:auto;margin:0"> Add it to the asset register</label>' +
      '<div style="margin-top:8px"><button type="button" class="chip dark" data-pu-receive>Confirm it arrived</button></div></div>');
    else parts.push('<div class="fld"><span>Delivery</span><div class="rows">' + row('ob-clock', 'Not here yet', 'The person who asked confirms it when it arrives', 'wait', 'Waiting') + '</div></div>');
    // invoice and the match
    var inv = o.invoiceNumber ? '<div class="match" style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-top:6px">' +
      '<div class="card" style="padding:8px 10px"><small>Order</small><b style="display:block">' + rand(o.amount) + '</b></div>' +
      '<div class="card" style="padding:8px 10px"><small>Arrived</small><b style="display:block">' + (o.receivedAll ? 'All' : o.receivedAt ? 'Part' : 'Not yet') + '</b></div>' +
      '<div class="card" style="padding:8px 10px"><small>Invoice ' + esc(o.invoiceNumber) + '</small><b style="display:block">' + randCents(o.invoiceAmount) + '</b></div></div>' +
      (o.invoiceDiffers ? (o.differenceAcceptedBy ? '<p class="tiny" style="margin:6px 0 0">' + stw('ok', 'Difference accepted') + ' ' + esc(o.differenceReason || '') + '</p>' : '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'More than 5% different') + ' The treasurer must accept it before it is paid.</p>') : '<p class="tiny" style="margin:6px 0 0">' + stw('ok', 'Matches the order') + '</p>') +
      (o.invoiceFilename ? docButton('invoice', 'Open the invoice') : '') : '';
    if (stage === 'DIFFERS' && ['finance', 'accountant', 'admin'].indexOf(role()) >= 0) inv += '<input name="diffReason" maxlength="500" placeholder="Why the difference is right, e.g. delivery was added" style="margin-top:8px"><div style="margin-top:8px"><button type="button" class="chip" data-pu-accept>Accept the difference</button></div>';
    if (!o.paidAt && office()) inv += '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);margin-top:8px">' +
      '<input name="invNumber" maxlength="60" placeholder="Invoice number" value="' + esc(o.invoiceNumber || '') + '"><input name="invDate" type="date" value="' + esc(o.invoiceDate ? String(o.invoiceDate).slice(0, 10) : '') + '">' +
      '<input name="invAmount" inputmode="decimal" placeholder="Total R" value="' + esc(o.invoiceAmount || '') + '"><input name="invVat" inputmode="decimal" placeholder="VAT R (0 if none)" value="' + esc(o.invoiceVat || '') + '"></div>' +
      '<span class="tiny" style="display:block;margin-top:8px">The invoice as a PDF or photo</span><input name="invFile" type="file" accept="application/pdf,image/*">' +
      '<label data-pu-notdup style="display:none;gap:8px;align-items:center;font-size:13px;margin-top:8px"><input type="checkbox" name="notDuplicate" style="width:auto;margin:0"> This is a different invoice</label>' +
      '<div style="margin-top:8px"><button type="button" class="chip" data-pu-invoice>' + (o.invoiceNumber ? 'Replace the invoice' : 'Add the invoice') + '</button></div>';
    if (inv) parts.push('<div class="fld"><span>Invoice</span>' + inv + '</div>');
    // payment
    if (o.paidAt) parts.push('<div class="fld"><span>Payment</span><div class="rows">' +
      row('ob-bank', 'Paid ' + randCents(o.invoiceAmount) + ' on ' + day(o.paidOn), [o.paidReference, o.paidByName ? 'by ' + o.paidByName : '', 'recorded as an expense'].filter(Boolean).join(' · '), 'ok', 'Paid') +
      row('ob-statement', o.bankMatchedAt ? 'On the bank statement' : 'Waiting for the bank statement', o.bankMatchedAt ? 'Matched ' + day(o.bankMatchedAt) + ' · it left the Bank inbox' : 'It is matched when the statement with this payment is uploaded', o.bankMatchedAt ? 'ok' : 'wait', o.bankMatchedAt ? 'Matched' : 'Waiting') +
      '</div>' + (o.popFilename ? docButton('payment', 'Open the proof of payment') : '') + '</div>');
    else if (stage === 'READY' && office()) {
      var to = o.payTo || {};
      var warn = !o.bankReady ? '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'Bank account not confirmed') + ' A second person confirms it under Suppliers before you pay.</p>'
        : o.bankChangedSinceOrder ? '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'Bank account changed after the order') + ' Phone the supplier on a number you already had to check it before you pay.</p>' : '';
      parts.push('<div class="fld"><span>Pay from the church\u2019s bank</span><div class="rows">' + row('ob-bank', (to.bankName || 'Bank') + ' · ' + (to.accountNumber || '') + (to.branchCode ? ' · branch ' + to.branchCode : ''), (to.accountHolder || '') + ' · ' + randCents(o.invoiceAmount) + ' · reference ' + o.poNumber, o.bankReady ? 'ok' : 'late', o.bankReady ? 'Confirmed' : 'Check') + '</div>' + warn +
        '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);margin-top:8px"><input name="paidOn" type="date" value="' + new Date().toISOString().slice(0, 10) + '"><input name="payRef" maxlength="120" placeholder="Reference used" value="' + esc(o.poNumber) + '"></div>' +
        '<span class="tiny" style="display:block;margin-top:8px">Proof of payment (PDF or photo), sent to the supplier</span><input name="popFile" type="file" accept="application/pdf,image/*">' +
        '<div style="margin-top:8px"><button type="button" class="chip dark" data-pu-pay' + (o.bankReady ? '' : ' disabled') + '>Record the payment</button></div></div>');
    }
    return parts.join('');
  }
  // the links a supplier opens to send a quote or the invoice, with no account (step 3)
  function linksBlock(x, kind) {
    var links = (x.links || []).filter(function (l) { return l.kind === kind; });
    var rows = links.map(function (l) {
      var answered = kind === 'QUOTE' ? x.quotes.some(function (q) { return q.supplierId === l.supplierId && q.fromSupplier; }) : !!(x.order && x.order.invoiceNumber);
      return '<div>' + svg('ob-mail') + '<span><b>' + esc(l.supplierName) + '</b><small>' + (l.usedAt ? 'Sent back ' + esc(day(l.usedAt)) : 'Link made · not answered yet') + '</small></span>' +
        '<button type="button" class="btn ghost sm" data-pu-copy="' + esc(l.url) + '">Copy the link</button>' +
        '<button type="button" class="btn ghost sm" data-pu-wa="' + esc(l.supplierId) + '" data-kind="' + kind + '">WhatsApp</button>' +
        (answered ? stw('ok', kind === 'QUOTE' ? 'Quoted' : 'Invoiced') : stw('wait', 'Waiting')) + '</div>';
    }).join('');
    if (kind === 'INVOICE') {
      if (!links.length) rows = '<div>' + svg('ob-mail') + '<span><b>' + esc(x.order.supplierName) + '</b><small>A link for the supplier to send the invoice</small></span><button type="button" class="btn ghost sm" data-pu-link="INVOICE">Make the link</button></div>';
      return '<div class="fld"><span>Invoice link for the supplier · in the order email too</span><div class="rows">' + rows + '</div></div>';
    }
    var asked = {}; links.forEach(function (l) { asked[l.supplierId] = 1; });
    var free = suppliers().filter(function (y) { return !asked[y.id]; });
    return '<div class="fld"><span>Ask suppliers to quote · they send it from a link, no account</span>' + (rows ? '<div class="rows">' + rows + '</div>' : '') +
      (free.length ? '<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:8px"><select name="linkSupplier" style="flex:1;min-width:160px">' + opts(free.map(function (y) { return [y.id, y.name + (y.email ? '' : ' (no email)')]; }), '', 'Choose a supplier') + '</select>' +
        '<button type="button" class="chip" data-pu-link="QUOTE" data-email="1">Email the link</button><button type="button" class="btn ghost sm" data-pu-link="QUOTE">Make the link</button></div>' : '') + '</div>';
  }
  function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) return navigator.clipboard.writeText(text).then(function () { toast('Link copied'); }, function () { window.prompt('Copy the link', text); });
    window.prompt('Copy the link', text);
  }
  function whatsappTo(x, supplierId, kind) {
    var l = (x.links || []).filter(function (y) { return y.supplierId === supplierId && y.kind === kind; })[0]; if (!l) return;
    var sup = suppliers().filter(function (y) { return y.id === supplierId; })[0] || {};
    var text = kind === 'QUOTE' ? 'Good day, please could you quote for: ' + x.title + '. Send your price here (no account needed): ' + l.url : 'Good day, please send your invoice for ' + (x.order ? x.order.poNumber : x.title) + ' here (no account needed): ' + l.url;
    var phone = String(sup.phone || '').replace(/\D/g, '').replace(/^0/, '27');
    window.open('https://wa.me/' + (phone.length >= 11 ? phone : '') + '?text=' + encodeURIComponent(text), '_blank');
  }
  function readFileInput(input) {
    var file = input && input.files && input.files[0];
    if (!file) return Promise.resolve(null);
    if (file.size > 4 * 1024 * 1024) return Promise.reject(new Error('Attach a PDF or photo under 4 MB.'));
    return new Promise(function (resolve, reject) { var r = new FileReader(); r.onload = function () { resolve({ name: file.name, type: file.type, data: String(r.result || '') }); }; r.onerror = function () { reject(new Error('Could not read that file.')); }; r.readAsDataURL(file); });
  }
  function reopen(id, msg) { if (msg) toast(msg); return load().then(function () { var y = findRequest(id); if (y) openRequest(y); }); }
  function findRequest(id) { return requests().filter(function (y) { return y.id === id; })[0]; }
  function findNext(x, step) { var i = x.steps.indexOf(step); return x.steps[i + 1] || step; }

  function supplierForm(sup, after) {
    var s = sup || {};
    var bankLine = s.id ? (s.bankChangePending ? 'New account waiting: ' + (s.pendingBankName || '') + ' ···' + (s.pendingBankLast4 || '') : s.bankConfirmedAt ? 'In use: ' + s.bankName + ' ···' + s.bankLast4 + ' · confirmed ' + day(s.bankConfirmedAt) : 'No bank account yet') : '';
    var canConfirm = s.bankChangePending && (s.pendingBankBy !== me().id || (state.data && state.data.soleApprover));
    var wrap = modal(s.id ? s.name : 'Add a supplier', s.id ? 'Supplier' : 'Shops and companies the church buys from',
      '<label class="fld"><span>Name</span><input name="name" maxlength="120" required value="' + esc(s.name || '') + '"></label>' +
      '<label class="fld"><span>What they supply</span><input name="category" maxlength="80" value="' + esc(s.category || '') + '" placeholder="Sound equipment"></label>' +
      '<label class="fld"><span>Contact person</span><input name="contactName" maxlength="120" value="' + esc(s.contactName || '') + '"></label>' +
      '<label class="fld"><span>Email (orders go here)</span><input name="email" type="email" maxlength="160" value="' + esc(s.email || '') + '"></label>' +
      '<label class="fld"><span>Phone</span><input name="phone" maxlength="40" value="' + esc(s.phone || '') + '"></label>' +
      '<label class="fld"><span>CIPC registration (optional)</span><input name="cipcNumber" maxlength="40" value="' + esc(s.cipcNumber || '') + '"></label>' +
      (office() ? '<div class="fld"><span>Bank account, from the supplier’s bank letter' + (bankLine ? ' · ' + esc(bankLine) : '') + '</span>' +
        '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><input name="bankName" maxlength="80" placeholder="Bank"><input name="accountNumber" inputmode="numeric" maxlength="30" placeholder="Account number"><input name="branchCode" inputmode="numeric" maxlength="12" placeholder="Branch code"><input name="accountHolder" maxlength="120" placeholder="Account holder"></div>' +
        '<p class="tiny" style="margin:6px 0 0">A new or changed account counts only when someone else confirms it.</p></div>' : '') +
      '<div class="cal-error" hidden></div><div class="mf">' + (s.id && office() ? '<button type="button" class="btn ghost sm danger" data-pu-remove>Remove</button>' : '') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Cancel</button>' +
      (canConfirm ? '<button type="button" class="chip" data-pu-confirm>Confirm the new bank account</button>' : '') + '<button type="submit" class="chip dark">Save</button></div>');
    var form = $('form', wrap);
    function fin(msg) { closeModal(); toast(msg); load().then(function () { if (after) after(); }); }
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button'); if (!t) return;
      if (t.hasAttribute('data-pu-confirm')) { busy(t, true); api('/api/admin/purchase/suppliers/' + s.id + '/bank/confirm', { method: 'POST', body: {} }).then(function () { fin('Bank account confirmed'); }).catch(function (err) { busy(t, false); showError(wrap, err); }); }
      if (t.hasAttribute('data-pu-remove')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to remove'; return; }
        busy(t, true); api('/api/admin/purchase/suppliers/' + s.id, { method: 'DELETE' }).then(function () { fin('Supplier removed'); }).catch(function (err) { busy(t, false); showError(wrap, err); });
      }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      var body = { name: form.name.value, category: form.category.value, contactName: form.contactName.value, email: form.email.value, phone: form.phone.value, cipcNumber: form.cipcNumber.value };
      var bank = form.bankName ? { bankName: form.bankName.value, accountNumber: form.accountNumber.value, branchCode: form.branchCode.value, accountHolder: form.accountHolder.value } : null;
      var hasBank = bank && (bank.bankName || bank.accountNumber);
      var p = s.id
        ? api('/api/admin/purchase/suppliers/' + s.id, { method: 'PATCH', body: body }).then(function () { return hasBank ? api('/api/admin/purchase/suppliers/' + s.id + '/bank', { method: 'POST', body: bank }) : null; })
        : api('/api/admin/purchase/suppliers', { method: 'POST', body: Object.assign(body, hasBank ? bank : {}) });
      p.then(function () { fin(hasBank ? 'Saved · someone else must confirm the bank account' : 'Supplier saved'); }).catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }

  // back from Paystack (?addonpay=CPADD-...): check the payment now, then drop the reference from the address
  var addonReturnChecked = false;
  function checkAddonReturn() {
    if (addonReturnChecked) return Promise.resolve(); addonReturnChecked = true;
    var ref = ''; try { ref = String(new URLSearchParams(window.location.search).get('addonpay') || '').trim(); } catch (e) {}
    if (!ref) return Promise.resolve();
    try { var params = new URLSearchParams(window.location.search); params.delete('addonpay'); params.delete('trxref'); params.delete('reference'); var q = params.toString(); window.history.replaceState(null, '', window.location.pathname + (q ? '?' + q : '') + window.location.hash); } catch (e) {}
    return api('/api/admin/purchase/pay-card/verify', { method: 'POST', body: { reference: ref } })
      .then(function (r) { toast(r.paid ? 'Paid by card · thank you. Purchase renews by card.' : 'The card payment is not through yet. It shows here as soon as Paystack confirms it.'); })
      .catch(function (err) { toast(err.message); });
  }
  function load() {
    return checkAddonReturn().then(function () { return api('/api/admin/purchase'); }).then(function (d) { state.data = d; state.error = ''; render(); })
      .catch(function (err) { state.error = err.message || 'Could not load Purchase'; if (!state.data) state.data = { access: { state: 'INCLUDED' }, requests: [], suppliers: [] }; render(); });
  }
  function bind(host) {
    if (host.__puBound) return; host.__puBound = true;
    host.addEventListener('click', function (e) {
      var b = e.target.closest('[data-pu-tab]'); if (b) { state.tab = b.getAttribute('data-pu-tab'); render(); return; }
      if (e.target.closest('[data-pu-ask]')) { askForm(); return; }
      var sp = e.target.closest('[data-pu-supplier]'); if (sp) { var id = sp.getAttribute('data-pu-supplier'); supplierForm(id ? suppliers().filter(function (y) { return y.id === id; })[0] : null); return; }
      var o = e.target.closest('[data-pu-open]'); if (o) { var x = findRequest(o.getAttribute('data-pu-open')); if (x) openRequest(x); return; }
      var tr = e.target.closest('[data-pu-trial]'); if (tr) {
        tr.disabled = true;
        api('/api/admin/purchase/trial', { method: 'POST', body: {} }).then(function (r) { toast('Your free month has started · it ends on ' + day(r.trialEndsAt)); load(); }).catch(function (err) { tr.disabled = false; toast(err.message); });
        return;
      }
      var cd = e.target.closest('[data-pu-card]'); if (cd) {
        cd.disabled = true;
        api('/api/admin/purchase/pay-card', { method: 'POST', body: { billing: cd.getAttribute('data-pu-card') || null } })
          .then(function (r) { toast('Opening the card payment · ' + rand(r.amountCents / 100)); window.location.href = r.checkoutUrl; })
          .catch(function (err) { cd.disabled = false; toast(err.message); });
        return;
      }
      var kp = e.target.closest('[data-pu-keep]'); if (kp) {
        kp.disabled = true;
        api('/api/admin/purchase/keep', { method: 'POST', body: { billing: kp.getAttribute('data-pu-keep') } }).then(function (r) { toast('Kept · invoice ' + r.invoice.number + ' is in your email, due ' + day(r.invoice.dueAt)); load(); }).catch(function (err) { kp.disabled = false; toast(err.message); });
      }
    });
    host.addEventListener('submit', function (e) {
      var f = e.target.closest('.pu-rules'); if (!f) return; e.preventDefault();
      var b = $('button[type="submit"]', f); busy(b, true);
      api('/api/admin/purchase/settings', { method: 'PUT', body: { quoteFrom: f.quoteFrom.value, pastorFrom: f.pastorFrom.value, councilFrom: f.councilFrom.value } })
        .then(function () { toast('Amounts saved'); load(); }).catch(function (err) { busy(b, false); var box = $('.cal-error', f); box.hidden = false; box.textContent = err.message; });
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-pu-open],[data-pu-supplier]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpayPurchase = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
