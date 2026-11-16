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
  // a change to a sent order waiting for this person's yes (step 3)
  function standing() { return (state.data && state.data.standing) || []; }
  function contracts() { return (state.data && state.data.contracts) || []; }
  function docKinds() { return (state.data && state.data.docKinds) || { BANK_LETTER: 'Bank letter', TAX_CLEARANCE: 'Tax clearance (SARS)', BEE: 'B-BBEE certificate', CIPC: 'CIPC registration', OTHER: 'Other document' }; }
  function myStandingTurn(so) { return so.status === 'AWAITING_APPROVAL' && (so.waitingRoles || []).indexOf(role()) >= 0; }
  function myChangeTurn(x) { return !!x.pendingChange && (x.pendingChange.waitingRoles || []).indexOf(role()) >= 0; }
  var STATUS = {
    QUOTING: ['wait', 'Getting quotes'], AWAITING_APPROVAL: ['wait', 'Waiting'], APPROVED: ['new', 'Approved'],
    ORDERED: ['ok', 'Ordered'], PAID: ['ok', 'Paid'], REJECTED: ['late', 'Declined'], CANCELLED: ['off', 'Cancelled']
  };
  var TABS = [
    ['waiting', 'Waiting for approval', function (x) { return x.status === 'AWAITING_APPROVAL' || !!x.pendingChange; }],
    ['quoting', 'Getting quotes', function (x) { return x.status === 'QUOTING'; }],
    ['approved', 'Approved', function (x) { return x.status === 'APPROVED'; }],
    ['ordered', 'Ordered', function (x) { return x.status === 'ORDERED'; }],
    ['paid', 'Paid', function (x) { return x.status === 'PAID'; }],
    ['closed', 'Declined or cancelled', function (x) { return x.status === 'REJECTED' || x.status === 'CANCELLED'; }],
    ['suppliers', 'Suppliers', null],
    ['owed', 'What we owe', null],
    ['standing', 'Standing orders', null],
    ['contracts', 'Contracts', null],
    ['rules', 'Rules', null],
    ['report', 'AGM report', null]
  ];
  // the page's own pills sit on the header card, under the Finance pills (founder 2026-11-16: "fix this page to be
  // proper and pro using new ui/ux"): the six steps of a request are one page, Requests, with the steps as its filter
  var PAGES = [['requests', 'Requests'], ['suppliers', 'Suppliers'], ['owed', 'What we owe'], ['standing', 'Standing orders'], ['contracts', 'Contracts'], ['rules', 'Rules'], ['report', 'AGM report']];
  function isStep(key) { return TABS.some(function (t) { return t[0] === key && !!t[2]; }); }
  function pageOf(key) { return isStep(key) ? 'requests' : key; }
  function seesPage(key) { return ['report', 'owed', 'standing', 'contracts'].indexOf(key) < 0 || office() || role() === 'pastor'; }
  function pillsNode() { var panel = state.host && state.host.closest('.panel'); return panel ? panel.querySelector(':scope > .page-pills[data-pu-pages]') : null; }
  function purchaseOpen() {
    var panel = state.host && state.host.closest('.panel'); var tabs = panel && panel.querySelector(':scope > .section-tabs');
    var active = tabs && tabs.querySelector('button.active');
    return !!active && active.getAttribute('data-section') === 'purchase' && document.body.contains(state.host);
  }
  // the page's pills leave the header card when another Finance page opens, and stay right under the Finance pills
  function watchPills(panel) {
    if (!panel || panel.__puWatch || !window.MutationObserver) return;
    panel.__puWatch = true;
    var queued = false;
    var keep = function () {
      queued = false;
      var n = pillsNode();
      if (!purchaseOpen()) { if (n) n.remove(); return; }
      if (!n) { if (state.data) render(); return; }
      // the portal puts the open page right after the Finance pills; the page's pills stay between the two
      var tabs = panel.querySelector(':scope > .section-tabs');
      if (tabs && n.previousElementSibling !== tabs) tabs.parentNode.insertBefore(n, tabs.nextSibling);
    };
    // the portal redraws its pills and pages as they open, so this looks again after any change in the tab
    new MutationObserver(function () { if (queued) return; queued = true; window.setTimeout(keep, 0); })
      .observe(panel, { childList: true, subtree: true, attributes: true, attributeFilter: ['class', 'hidden'] });
  }
  function syncPills(counts) {
    var panel = state.host && state.host.closest('.panel'); if (!panel) return;
    var tabs = panel.querySelector(':scope > .section-tabs'); var old = pillsNode();
    watchPills(panel);
    if (!tabs || !counts || !purchaseOpen()) { if (old) old.remove(); return; }
    var open = pageOf(state.tab);
    var html = PAGES.filter(function (pg) { return seesPage(pg[0]); }).map(function (pg) {
      return '<button type="button" class="page-pill' + (open === pg[0] ? ' on' : '') + '" data-pu-page="' + pg[0] + '">' + esc(pg[1]) + (counts[pg[0]] != null ? ' · ' + counts[pg[0]] : '') + '</button>';
    }).join('');
    if (old && old.getAttribute('data-html') === html && old.previousElementSibling === tabs) return;
    var node = document.createElement('div'); node.className = 'page-pills'; node.setAttribute('data-pu-pages', ''); node.setAttribute('data-html', html); node.innerHTML = html;
    node.addEventListener('click', function (e) {
      var b = e.target.closest('[data-pu-page]'); if (!b) return;
      var key = b.getAttribute('data-pu-page'); state.tab = key === 'requests' ? (state.step || 'waiting') : key; render();
    });
    if (old) old.remove();
    tabs.parentNode.insertBefore(node, tabs.nextSibling);
  }
  // the page's buttons: one row at the top of the page, which the portal shows on the header card (dockActions).
  // The row is only redrawn when its buttons change, so the header's buttons keep pressing the real ones.
  function paint(html, acts) {
    var host = state.host;
    var rowEl = host.querySelector(':scope > .page-actions'), body = host.querySelector(':scope > .pu-body');
    if (!rowEl || !body) { host.innerHTML = '<div class="page-actions" data-pu-acts></div><div class="pu-body"></div>'; rowEl = host.querySelector(':scope > .page-actions'); body = host.querySelector(':scope > .pu-body'); }
    var sig = (acts || []).map(function (a) { return a.join('|'); }).join(';');
    if (rowEl.getAttribute('data-pu-sig') !== sig) {
      rowEl.setAttribute('data-pu-sig', sig);
      rowEl.innerHTML = (acts || []).map(function (a) { return '<button type="button" class="btn' + (a[2] ? ' primary' : '') + '" ' + a[1] + '>' + esc(a[0]) + '</button>'; }).join('');
    }
    body.innerHTML = html;
  }
  function illoFor(x) { var t = String((x.title || '') + ' ' + (x.category || '')).toLowerCase(); if (/mixer|sound|speaker|mic/.test(t)) return 'ob-mixer'; if (/chair/.test(t)) return 'ob-chair'; if (/food|parcel|grocer/.test(t)) return 'ob-bowl'; if (/laptop|computer|printer/.test(t)) return 'ob-laptop'; if (/project|screen/.test(t)) return 'ob-projector'; if (/bus|car|vehicle|fuel/.test(t)) return 'ob-car'; if (/light/.test(t)) return 'ob-lights'; return 'ob-checklist'; }

  /* ---------- page ---------- */
  // Growth (founder 2026-10-27): a free month the church starts itself, then R199 a month or R1 990 a year
  // by card first (founder 2026-10-27: "allow card payment"): Paystack checkout, and the card renews it by itself
  function keepButtons() { return '<button type="button" class="chip dark" data-pu-card="MONTHLY"><i class="ti ti-credit-card"></i> Keep Purchase · R199 a month by card</button><button type="button" class="chip" data-pu-card="ANNUAL">R1 990 a year by card</button><button type="button" class="chip" data-pu-keep="MONTHLY">An EFT invoice instead</button>'; }
  function lockedView(access) {
    var s = access.state;
    if (s === 'UPGRADE') return card('Purchase', 'On Church+, or Growth with the Purchase add-on', '<div class="rows">' + row('ob-checklist', 'Ask, compare, approve and order', 'Quotes, approvals by amount and orders to suppliers, all on one trail', 'off', 'Upgrade') + '</div>');
    var what = row('ob-checklist', 'Ask to buy, quotes and approvals', 'Ministry leaders ask; three quotes from ' + rand(settings().quoteFrom) + '; the treasurer, the pastor and the council approve by amount', 'new', 'Add-on') +
      row('ob-mail', 'Orders, invoices and paying', 'Each order gets a number, the invoice is checked against it, and the payment is matched to the bank', 'new', 'Add-on') +
      row('ob-bank', 'Supplier bank accounts checked by two people', 'A new or changed account counts only when someone else confirms it', 'new', 'Add-on');
    if (s === 'STOPPED') return card('Purchase', 'You stopped Purchase on ' + day(access.stoppedAt), '<div class="rows">' + row('ob-clock', 'Keep Purchase again any time', 'Everything you entered is kept and opens again as soon as you keep it', 'off', 'Stopped') + what + '</div><div class="fopts" style="margin-top:12px">' + (office() ? keepButtons() : stw('wait', 'The treasurer or an admin keeps it')) + '</div>');
    if (s === 'TRIAL_ENDED') return card('Purchase', 'Your free month ended on ' + day(access.trialEndsAt), '<div class="rows">' + row('ob-clock', 'Keep Purchase to carry on', 'Everything you entered is kept and opens again as soon as you keep it', 'wait', 'Ended') + what + '</div><div class="fopts" style="margin-top:12px">' + (office() ? keepButtons() : stw('wait', 'The treasurer or an admin keeps it')) + '</div>');
    if (s === 'LAPSED') return card('Purchase', 'The Purchase invoice is not paid', '<div class="rows">' + row('ob-statement', access.openInvoice ? 'Invoice ' + access.openInvoice.invoiceNumber + ' · ' + rand((access.openInvoice.amountCents || 0) / 100) : 'Pay the Purchase invoice', 'Pay it by card now, or by EFT with the invoice number as the reference; Purchase opens again as soon as it is paid', 'late', 'Unpaid') + '</div>' + (office() ? '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-pu-card=""><i class="ti ti-credit-card"></i> Pay it by card</button></div>' : ''));
    return card('Purchase', 'Try it free for a month · then R199 a month on Growth', '<div class="rows">' + what + '</div><div class="fopts" style="margin-top:12px">' +
      (office() || role() === 'pastor' ? '<button type="button" class="chip dark" data-pu-trial>Start the free month</button>' : stw('wait', 'The church office starts the free month')) + '</div>' +
      '<p class="tiny" style="margin:10px 0 0">Nothing is charged for the free month. Before it ends Churpay emails you; keep Purchase for R199 a month or R1 990 a year, or let it close and keep what you entered.</p>');
  }
  // the line at the top of the page while the free month runs, or while a kept add-on waits for its invoice
  // stopping (founder 2026-10-28): works to the end of the paid time; pressed twice, like Remove
  function stopButton(access) { return office() && !access.ownerGranted && !access.stoppedAt ? '<button type="button" class="btn ghost sm danger" data-pu-stop>' + (access.state === 'TRIAL' ? 'Stop the free month' : 'Stop Purchase') + '</button>' : ''; }
  function addonLine(access) {
    if (access.state === 'ADDON' && access.stoppedAt) return '<div class="rows" style="margin-bottom:10px">' + row('ob-clock', 'Stopped · works until ' + day(access.paidUntil), 'Nothing more is invoiced or charged. Keep Purchase again to carry on after that.', 'off', 'Stopped') + '</div>' + (office() ? '<div class="fopts" style="margin:0 0 12px">' + keepButtons() + '</div>' : '');
    if (access.state === 'TRIAL') {
      var left = Math.max(0, Math.ceil((new Date(access.trialEndsAt).getTime() - Date.now()) / 86400000));
      return '<div class="rows" style="margin-bottom:10px">' + row('ob-clock', left + ' day' + (left === 1 ? '' : 's') + ' left', 'Ends ' + day(access.trialEndsAt), 'new', 'Free') + '</div>' + (office() ? '<div class="fopts" style="margin:0 0 12px">' + keepButtons() + stopButton(access) + '</div>' : '');
    }
    if (access.state === 'ADDON' && access.openInvoice) return '<div class="rows" style="margin-bottom:10px">' + row('ob-statement', 'Invoice ' + access.openInvoice.invoiceNumber + ' · ' + rand((access.openInvoice.amountCents || 0) / 100), 'Due ' + day(access.openInvoice.dueAt) + ' · pay by card, or by EFT with the invoice number as the reference', 'wait', 'To pay') + '</div>' + (office() ? '<div class="fopts" style="margin:0 0 12px"><button type="button" class="chip dark" data-pu-card=""><i class="ti ti-credit-card"></i> Pay it by card</button>' + stopButton(access) + '</div>' : '');
    if (access.state === 'ADDON' && access.card && !access.ownerGranted) return '<div class="rows" style="margin-bottom:12px">' + row('ob-bank', 'Renews by card · ' + access.card.brand + ' ending ' + access.card.last4, access.paidUntil ? 'Paid up to ' + day(access.paidUntil) + ' · the next payment is taken a week before' : 'The next payment is taken a week before the paid time ends', 'ok', 'Paid') + '</div>' + (stopButton(access) ? '<div class="fopts" style="margin:-4px 0 12px">' + stopButton(access) + '</div>' : '');
    if (access.state === 'ADDON' && !access.ownerGranted && access.paidUntil) return '<div class="rows" style="margin-bottom:10px">' + row('ob-statement', 'Paid up to ' + day(access.paidUntil), 'The next invoice comes a week before', 'ok', 'Paid') + '</div>' + (stopButton(access) ? '<div class="fopts" style="margin:0 0 12px">' + stopButton(access) + '</div>' : '');
    return '';
  }
  function card(title, sub, body) { return '<section class="card sunset"><h3>' + esc(title) + '</h3><div class="sub">' + esc(sub) + '</div>' + body + '</section>'; }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { syncPills(null); paint('<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>', []); return; }
    var access = state.data.access || {};
    if (access.state !== 'INCLUDED' && access.state !== 'ADDON' && access.state !== 'TRIAL') { syncPills(null); paint('<div class="sunset-overview plans">' + lockedView(access) + '</div>', []); return; }
    var list = requests();
    var counts = {}; TABS.forEach(function (t) { if (t[2]) counts[t[0]] = list.filter(t[2]).length; });
    var mine = list.filter(function (x) { return myTurn(x) || myChangeTurn(x); }).length;
    mine += standing().filter(myStandingTurn).length;
    if (isStep(state.tab)) state.step = state.tab;
    var page = pageOf(state.tab);
    syncPills({
      suppliers: suppliers().length,
      standing: standing().filter(function (so) { return so.status === 'AWAITING_APPROVAL' || so.status === 'ACTIVE'; }).length,
      contracts: contracts().filter(function (c) { return c.state === 'ACT_NOW'; }).length || null
    });
    var title = PAGES.filter(function (pg) { return pg[0] === page; })[0][1];
    var body;
    if (page === 'suppliers') body = suppliersView();
    else if (page === 'rules') body = rulesView();
    else if (page === 'report') body = reportView();
    else if (page === 'owed') body = owedView();
    else if (page === 'standing') body = standingView();
    else if (page === 'contracts') body = contractsView();
    else {
      var steps = TABS.filter(function (t) { return !!t[2]; }).map(function (t) { return '<button type="button" class="chip' + (state.tab === t[0] ? ' on' : '') + '" data-pu-tab="' + t[0] + '">' + esc(t[1]) + ' · ' + counts[t[0]] + '</button>'; }).join('');
      var test = TABS.filter(function (t) { return t[0] === state.tab; })[0][2];
      body = list.filter(test).map(function (x) {
        var st = STATUS[x.status] || ['off', x.status];
        var word = myTurn(x) || myChangeTurn(x) ? stw('wait', 'Your turn') : x.pendingChange ? stw('wait', 'Change waiting') : x.status === 'AWAITING_APPROVAL' ? stw('wait', STEP[x.waitingFor] || 'Waiting') : x.status === 'ORDERED' && x.order ? orderWord(x.order) : stw(st[0], st[1]);
        var bits = [x.ref, x.ministryName || x.category, x.quotes.length + ' of ' + x.quotesNeeded + ' quotes', x.neededBy ? 'needed by ' + day(x.neededBy) : '', x.order ? x.order.label || x.order.poNumber : '', x.pendingChange ? 'change to ' + rand(x.pendingChange.newAmount) : ''].filter(Boolean).join(' · ');
        return '<div class="act" role="button" tabindex="0" data-pu-open="' + esc(x.id) + '">' + svg(illoFor(x)) + '<span><b>' + esc(x.title) + ' · ' + rand(x.amount) + '</b><small>' + esc(bits) + '</small></span>' + word + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-checklist') + '<span><b>Nothing here</b></span>' + stw('off', 'Quiet') + '</div>';
      body = '<div class="fopts pu-steps">' + steps + '</div><div class="rows">' + body + '</div>';
    }
    var acts = [['Ask to buy', 'data-pu-ask', 1]];
    if ((page === 'requests' || page === 'suppliers') && office()) acts.push(['Add a supplier', 'data-pu-supplier=""', 0]);
    if (page === 'standing' && (office() || role() === 'pastor')) acts.push(['New standing order', 'data-pu-standing-new', 0]);
    if (page === 'contracts' && (office() || role() === 'pastor')) acts.push(['Add a contract', 'data-pu-contract=""', 0]);
    paint('<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<div class="nv-grid hy2 pu-grid" style="grid-template-columns:1.6fr 1fr">' +
      '<section class="card sunset"><h3>' + esc(title) + '</h3>' + (mine && page === 'requests' ? '<div class="sub">' + mine + ' waiting for you</div>' : '') + body + '</section>' +
      '<div class="pu-side">' + planCard(access) + sideCard() + '</div></div></div>', acts);
  }
  // the free month, the invoice to pay or the card that renews it: its own card beside the page
  function planCard(access) {
    var line = addonLine(access); if (!line) return '';
    return '<section class="card sunset pu-plan"><h3>' + (access.state === 'TRIAL' ? 'Free month' : 'Purchase add-on') + '</h3>' + line + '</section>';
  }
  function sideCard() {
    var s = settings();
    var budgets = (state.data.budgets || []).slice(0, 6).map(function (b) {
      var left = b.budget - b.spent - b.held;
      return row('ob-coins', b.category, rand(b.spent) + ' spent · ' + rand(b.held) + ' held on orders · ' + rand(b.budget) + ' budget', left < 0 ? 'late' : 'ok', left < 0 ? 'Over' : rand(left) + ' left');
    }).join('');
    return '<section class="card sunset"><h3>Who says yes</h3><div class="rows">' +
      row('ob-statement', 'Under ' + rand(s.quoteFrom), 'One quote · the treasurer approves', 'ok', 'Treasurer') +
      row('ob-statement', 'From ' + rand(s.quoteFrom), 'Three quotes, or a reason for fewer', 'wait', '3 quotes') +
      row('ob-cert', 'From ' + rand(s.pastorFrom), 'The treasurer, then the pastor', 'wait', 'Pastor') +
      row('ob-people', 'From ' + rand(s.councilFrom), 'Then the council or committee, with the minute', 'wait', 'Council') +
      '</div>' + (budgets ? '<h3 style="margin-top:14px">This month’s budget</h3><div class="rows">' + budgets + '</div>' : '') + '</section>';
  }
  function suppliersView() {
    var rows = suppliers().map(function (s) {
      var bank = s.bankChangePending ? stw('wait', 'Bank to confirm') : s.bankConfirmedAt ? stw('ok', 'Bank confirmed') : stw('off', 'No bank account');
      var soon = new Date(Date.now() + 14 * 86400000).toISOString().slice(0, 10);
      var expiring = (s.documents || []).filter(function (d) { return d.expiresOn && String(d.expiresOn).slice(0, 10) <= soon; });
      var bits = [s.category, s.contactName, s.email || s.phone, s.bankName ? s.bankName + ' ···' + s.bankLast4 : '', (s.documents || []).length ? (s.documents.length + ' document' + (s.documents.length === 1 ? '' : 's')) : '', s.detailsFromSupplierAt ? 'details from the supplier ' + day(s.detailsFromSupplierAt) : ''].filter(Boolean).join(' · ');
      var flag = expiring.length ? stw('late', (docKinds()[expiring[0].kind] || 'Document') + ' expires ' + day(expiring[0].expiresOn)) : bank;
      return '<div class="act" role="button" tabindex="0" data-pu-supplier="' + esc(s.id) + '">' + svg('ob-tools') + '<span><b>' + esc(s.name) + '</b><small>' + esc(bits || 'No details yet') + '</small></span>' + flag + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-tools') + '<span><b>No suppliers yet</b><small>Add the shops and companies the church buys from</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<div class="rows">' + rows + '</div>';
  }
  // ---- Step 4: standing orders (approved once for the term, then each month's order inside the limit) ----
  var SO_STATUS = { AWAITING_APPROVAL: ['wait', 'Waiting'], ACTIVE: ['ok', 'Running'], REJECTED: ['late', 'Declined'], ENDED: ['off', 'Ended'], CANCELLED: ['off', 'Cancelled'] };
  function standingView() {
    var list = standing().map(function (so) {
      var st = SO_STATUS[so.status] || ['off', so.status];
      var word = myStandingTurn(so) ? stw('wait', 'Your turn') : so.status === 'AWAITING_APPROVAL' ? stw('wait', STEP[so.waitingFor] || 'Waiting') : stw(st[0], st[1]);
      var bits = [so.ref, so.supplierName, rand(so.monthlyLimit) + ' a month', day(so.startsOn) + ' to ' + day(so.endsOn), so.status === 'ACTIVE' ? rand(so.roomThisMonth) + ' left this month' : ''].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-pu-standing="' + esc(so.id) + '">' + svg('ob-clock') + '<span><b>' + esc(so.title) + '</b><small>' + esc(bits) + '</small></span>' + word + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-clock') + '<span><b>No standing orders</b><small>For regular services: cleaning, security, the garden, the copier lease</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<p class="tiny" style="margin:6px 0 10px">Approved once for the whole term, by the most it can cost. Each month the office raises that month\u2019s order inside the limit; it then goes through order, invoice and pay as usual.</p>' +
      '<div class="rows">' + list + '</div>';
  }
  // ---- Step 4: the contracts register ----
  var C_STATE = { ACT_NOW: ['late', 'Act now'], SOON: ['wait', 'Soon'], OK: ['ok', 'Running'], OPEN: ['ok', 'No end date'], ENDED: ['off', 'Ended'] };
  var C_KIND = { LEASE: 'Lease', INSURANCE: 'Insurance', SERVICE: 'Service', SUPPLY: 'Supply', OTHER: 'Other' };
  function contractsView() {
    var list = contracts().map(function (c) {
      var st = C_STATE[c.state] || ['off', c.state];
      var money = c.amount != null ? rand(c.amount) + (c.amountPeriod === 'MONTH' ? ' a month' : c.amountPeriod === 'YEAR' ? ' a year' : '') : '';
      var bits = [C_KIND[c.kind] || c.kind, c.counterparty || c.supplierName, money, c.endsOn ? (c.autoRenews ? 'renews ' : 'ends ') + day(c.endsOn) : '', c.actBy && c.state !== 'ENDED' ? 'act by ' + day(c.actBy) : ''].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-pu-contract="' + esc(c.id) + '">' + svg('ob-statement') + '<span><b>' + esc(c.title) + '</b><small>' + esc(bits) + '</small></span>' + stw(st[0], st[1]) + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-statement') + '<span><b>No contracts yet</b><small>Leases, insurance and service agreements, with the day to give notice</small></span>' + stw('off', 'Quiet') + '</div>';
    return '<p class="tiny" style="margin:6px 0 10px">The church office gets an email on the day notice must be given, before a contract renews or ends.</p>' +
      '<div class="rows">' + list + '</div>';
  }
  function standingForm() {
    var sup = suppliers().map(function (y) { return [y.id, y.name]; });
    var con = contracts().filter(function (c) { return c.status === 'ACTIVE'; }).map(function (c) { return [c.id, c.title]; });
    var cats = (state.data.budgets || []).map(function (b) { return [b.category, b.category]; });
    var first = new Date(); first.setDate(1); var start = first.toISOString().slice(0, 10);
    var end = new Date(first.getFullYear() + 1, first.getMonth(), 0); var endIso = end.getFullYear() + '-' + String(end.getMonth() + 1).padStart(2, '0') + '-' + String(end.getDate()).padStart(2, '0');
    var wrap = modal('New standing order', 'For a regular service, approved once for the whole term',
      '<label class="fld"><span>What it is for</span><input name="title" maxlength="160" required placeholder="Cleaning the church every week"></label>' +
      '<label class="fld"><span>Supplier</span><select name="supplierId" required>' + opts(sup, '', sup.length ? 'Choose the supplier' : 'Add a supplier first') + '</select></label>' +
      '<label class="fld"><span>The most it may cost in a month (R)</span><input name="monthlyLimit" inputmode="decimal" required placeholder="3500"></label>' +
      '<div class="fld"><span>From and to</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="startsOn" type="date" value="' + start + '"><input name="endsOn" type="date" value="' + endIso + '"></div></div>' +
      '<label class="fld"><span>Budget line</span>' + (cats.length ? '<select name="category">' + opts(cats, '', 'Not on a budget line') + '</select>' : '<input name="category" maxlength="80" placeholder="Cleaning">') + '</label>' +
      (con.length ? '<label class="fld"><span>Contract (optional)</span><select name="contractId">' + opts(con, '', 'No contract') + '</select></label>' : '') +
      '<label class="fld"><span>Details for the supplier (optional)</span><textarea name="details" rows="2" maxlength="2000"></textarea></label>' +
      '<p class="tiny" data-so-total style="margin:4px"></p>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pu-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Send for approval</button></div>');
    var form = $('form', wrap);
    function total() {
      var m = parseFloat(String(form.monthlyLimit.value).replace(/\s/g, '').replace(',', '.')) || 0;
      var a = form.startsOn.value.split('-').map(Number), b = form.endsOn.value.split('-').map(Number);
      var months = a.length === 3 && b.length === 3 ? Math.max(0, (b[0] - a[0]) * 12 + (b[1] - a[1]) + 1) : 0;
      $('[data-so-total]', wrap).textContent = m && months ? 'Up to ' + rand(m * months) + ' over ' + months + ' month' + (months === 1 ? '' : 's') + '. It is approved by that total.' : '';
    }
    form.addEventListener('input', total); total();
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/purchase/standing', { method: 'POST', body: { title: form.title.value, supplierId: form.supplierId.value, monthlyLimit: form.monthlyLimit.value, startsOn: form.startsOn.value, endsOn: form.endsOn.value, category: form.category.value, contractId: form.contractId ? form.contractId.value : null, details: form.details.value } })
        .then(function (r) { closeModal(); toast(r.ref + ' sent for approval · ' + r.steps.map(function (st) { return STEP[st].toLowerCase(); }).join(', then ')); state.tab = 'standing'; load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }
  function openStanding(so) {
    var said = (so.approvals || []).filter(function (a) { return a.decision === 'APPROVED'; });
    var steps = so.steps.map(function (st) {
      var a = said.filter(function (y) { return y.step === st; })[0];
      var no = (so.approvals || []).filter(function (y) { return y.step === st && y.decision === 'REJECTED'; })[0];
      return a ? row('ob-cert', STEP[st], (a.memberName || 'Someone') + ' · ' + day(a.createdAt), 'ok', 'Approved') : no ? row('ob-cert', STEP[st], (no.memberName || 'Someone') + ' · ' + (no.note || ''), 'late', 'Declined') : row('ob-cert', STEP[st], so.waitingFor === st ? 'Waiting now' : 'After the step before', so.waitingFor === st ? 'wait' : 'off', so.waitingFor === st ? 'Waiting' : 'Later');
    }).join('');
    var parts = ['<div class="fld"><span>' + esc([so.ref, so.supplierName, so.category, so.requestedByName ? 'set up by ' + so.requestedByName : ''].filter(Boolean).join(' · ')) + '</span><p style="margin:4px 0 0">' + rand(so.monthlyLimit) + ' a month · ' + day(so.startsOn) + ' to ' + day(so.endsOn) + ' · up to ' + rand(so.totalLimit) + ' in all</p>' + (so.details ? '<p style="margin:4px 0 0">' + esc(so.details) + '</p>' : '') + '</div>',
      '<div class="fld"><span>Approvals · by the total of ' + rand(so.totalLimit) + '</span><div class="rows">' + steps + '</div></div>'];
    if (so.status === 'ACTIVE') {
      parts.push('<div class="fld"><span>This month · ' + rand(so.usedThisMonth) + ' ordered · ' + rand(so.roomThisMonth) + ' left · ' + rand(so.usedTotal) + ' so far in all</span>' +
        (office() && so.roomThisMonth > 0 ? '<div style="display:flex;gap:8px;margin-top:6px"><input name="callAmount" inputmode="decimal" value="' + esc(so.roomThisMonth) + '" style="max-width:160px"><button type="button" class="chip dark" data-pu-calloff>Raise this month\u2019s order</button></div><p class="tiny" style="margin:6px 0 0">It appears under Approved, ready to send to the supplier.</p>' : '') + '</div>');
    }
    if (myStandingTurn(so)) parts.push('<div class="fld"><span>Your step · ' + esc(STEP[so.waitingFor]) + '</span><label style="display:flex;gap:8px;align-items:flex-start;margin-top:6px;font-size:13px"><input type="checkbox" name="notRelated" style="width:auto;margin:2px 0 0"> <span>I am not related to this supplier and gain nothing from this</span></label>' +
      (so.waitingFor === 'COUNCIL' ? '<input name="councilMinute" maxlength="500" placeholder="Meeting and minute" style="margin-top:8px">' : '') + '<textarea name="note" rows="2" maxlength="1000" placeholder="Note (needed if you decline)" style="margin-top:8px"></textarea></div>');
    if ((so.status === 'ACTIVE' || so.status === 'AWAITING_APPROVAL') && office()) parts.push('<div class="fld"><span>End it</span><input name="endReason" maxlength="500" placeholder="Why it ends, e.g. new cleaning company from March"></div>');
    var actions = ((so.status === 'ACTIVE' || so.status === 'AWAITING_APPROVAL') && office() ? '<button type="button" class="btn ghost sm danger" data-pu-standing-end>End the standing order</button>' : '') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Close</button>' +
      (myStandingTurn(so) ? '<button type="button" class="btn ghost sm danger" data-pu-standing-decide="REJECT">Decline</button><button type="button" class="chip dark" data-pu-standing-decide="APPROVE">Approve</button>' : '');
    var st = SO_STATUS[so.status] || ['off', so.status];
    var wrap = modal(so.title, st[1] + ' · standing order', parts.join('') + '<div class="cal-error" hidden></div><div class="mf">' + actions + '</div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button'); if (!t) return;
      function fail(err) { busy(t, false); showError(wrap, err); }
      if (t.hasAttribute('data-pu-standing-decide')) {
        busy(t, true);
        api('/api/admin/purchase/standing/' + so.id + '/decide', { method: 'POST', body: { decision: t.getAttribute('data-pu-standing-decide'), notRelated: form.notRelated ? form.notRelated.checked : false, note: form.note ? form.note.value : '', councilMinute: form.councilMinute ? form.councilMinute.value : '' } })
          .then(function (r) { closeModal(); toast(r.status === 'ACTIVE' ? 'Approved · the standing order is running' : r.status === 'REJECTED' ? 'Declined' : 'Approved · the next step is waiting'); load(); }).catch(fail);
      }
      if (t.hasAttribute('data-pu-calloff')) {
        busy(t, true);
        api('/api/admin/purchase/standing/' + so.id + '/call-off', { method: 'POST', body: { amount: form.callAmount.value } })
          .then(function (r) { closeModal(); toast(r.ref + ' raised · send the order from Approved'); state.tab = 'approved'; load(); }).catch(fail);
      }
      if (t.hasAttribute('data-pu-standing-end')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to end it'; return; }
        busy(t, true);
        api('/api/admin/purchase/standing/' + so.id + '/end', { method: 'POST', body: { reason: form.endReason ? form.endReason.value : '' } })
          .then(function () { closeModal(); toast('Standing order ended'); load(); }).catch(fail);
      }
    });
  }
  function contractForm(c) {
    c = c || {};
    var sup = suppliers().map(function (y) { return [y.id, y.name]; });
    var kinds = Object.keys(C_KIND).map(function (k) { return [k, C_KIND[k]]; });
    var editable = office() || role() === 'pastor';
    var wrap = modal(c.id ? c.title : 'Add a contract', c.id ? (C_STATE[c.state] || ['', ''])[1] + (c.actBy && c.state !== 'ENDED' ? ' · give notice by ' + day(c.actBy) : '') : 'Leases, insurance, service agreements',
      '<label class="fld"><span>Name</span><input name="title" maxlength="160" required value="' + esc(c.title || '') + '" placeholder="Office copier lease"></label>' +
      '<div class="fld"><span>Kind and the other side</span><div style="display:grid;gap:8px;grid-template-columns:1fr 2fr"><select name="kind">' + opts(kinds, c.kind || 'SERVICE') + '</select><input name="counterparty" maxlength="160" value="' + esc(c.counterparty || '') + '" placeholder="Company or person"></div></div>' +
      (sup.length ? '<label class="fld"><span>Supplier (optional)</span><select name="supplierId">' + opts(sup, c.supplierId || '', 'Not one of our suppliers') + '</select></label>' : '') +
      '<div class="fld"><span>From and to</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="startsOn" type="date" value="' + esc(c.startsOn || '') + '"><input name="endsOn" type="date" value="' + esc(c.endsOn || '') + '"></div></div>' +
      '<div class="fld"><span>Notice the other side needs (days) and whether it renews by itself</span><div style="display:grid;gap:8px;grid-template-columns:1fr 2fr"><input name="noticeDays" inputmode="numeric" value="' + esc(c.noticeDays == null ? 30 : c.noticeDays) + '"><select name="autoRenews">' + opts([['false', 'Ends on the end date'], ['true', 'Renews by itself unless we give notice']], c.autoRenews ? 'true' : 'false') + '</select></div></div>' +
      '<div class="fld"><span>What it costs (optional)</span><div style="display:grid;gap:8px;grid-template-columns:1fr 1fr"><input name="amount" inputmode="decimal" value="' + esc(c.amount == null ? '' : c.amount) + '" placeholder="R"><select name="amountPeriod">' + opts([['MONTH', 'a month'], ['YEAR', 'a year'], ['ONCE', 'once']], c.amountPeriod || 'MONTH') + '</select></div></div>' +
      '<label class="fld"><span>Notes</span><textarea name="notes" rows="2" maxlength="2000">' + esc(c.notes || '') + '</textarea></label>' +
      '<div class="fld"><span>The signed contract (PDF or photo)' + (c.filename ? ' · on file: ' + esc(c.filename) : '') + '</span>' + filePick('cFile') + '' + (c.filename ? '<div style="margin-top:6px"><button type="button" class="btn ghost sm" data-pu-cfile><i class="ti ti-file-text"></i> Open the contract</button></div>' : '') + '</div>' +
      '<div class="cal-error" hidden></div><div class="mf">' + (c.id && c.status === 'ACTIVE' && office() ? '<button type="button" class="btn ghost sm danger" data-pu-cend>Mark as ended</button>' : '') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Cancel</button>' + (editable ? '<button type="submit" class="chip dark">Save</button>' : '') + '</div>');
    var form = $('form', wrap);
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button'); if (!t) return;
      if (t.hasAttribute('data-pu-cfile')) { openFile('/api/admin/purchase/contracts/' + c.id + '/file', wrap); }
      if (t.hasAttribute('data-pu-cend')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to mark it ended'; return; }
        busy(t, true); api('/api/admin/purchase/contracts/' + c.id + '/end', { method: 'POST', body: {} }).then(function () { closeModal(); toast('Contract marked as ended'); load(); }).catch(function (err) { busy(t, false); showError(wrap, err); });
      }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      readFileInput(form.cFile).then(function (f) {
        var body = { title: form.title.value, kind: form.kind.value, counterparty: form.counterparty.value, supplierId: form.supplierId ? form.supplierId.value : null, startsOn: form.startsOn.value, endsOn: form.endsOn.value, noticeDays: form.noticeDays.value, autoRenews: form.autoRenews.value === 'true', amount: form.amount.value, amountPeriod: form.amountPeriod.value, notes: form.notes.value, file: f };
        return api(c.id ? '/api/admin/purchase/contracts/' + c.id : '/api/admin/purchase/contracts', { method: c.id ? 'PATCH' : 'POST', body: body });
      }).then(function () { closeModal(); toast('Contract saved'); state.tab = 'contracts'; load(); }).catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }
  function openFile(url, wrap) {
    var hd = {}; try { var tk = localStorage.getItem(TOKEN_KEY); if (tk) hd.Authorization = 'Bearer ' + tk; } catch (er) {}
    fetch(url, { headers: hd, credentials: 'same-origin' }).then(function (r) { if (!r.ok) throw new Error('Could not open the file'); return r.blob(); })
      .then(function (blob) { window.open(URL.createObjectURL(blob), '_blank'); }).catch(function (err) { showError(wrap, err); });
  }
  function rulesView() {
    var s = settings();
    if (!office()) return '<div class="rows">' + row('ob-statement', 'Quotes from ' + rand(s.quoteFrom), 'Pastor from ' + rand(s.pastorFrom) + ' · council from ' + rand(s.councilFrom), 'ok', 'Rules') + '</div>';
    return '<form class="pu-rules" style="display:grid;gap:10px;margin-top:10px;max-width:420px">' +
      '<label class="fld"><span>Three quotes from (R)</span><input name="quoteFrom" inputmode="decimal" value="' + esc(s.quoteFrom) + '"></label>' +
      '<label class="fld"><span>The pastor approves too from (R)</span><input name="pastorFrom" inputmode="decimal" value="' + esc(s.pastorFrom) + '"></label>' +
      '<label class="fld"><span>The council or committee too from (R)</span><input name="councilFrom" inputmode="decimal" value="' + esc(s.councilFrom) + '"></label>' +
      '<label class="fld"><span>The supplier\u2019s invoice may differ from the order by up to (%)</span><input name="tolerancePct" inputmode="decimal" value="' + esc(s.tolerancePct == null ? 5 : s.tolerancePct) + '"></label>' +
      '<label class="fld"><span>An ask over its budget line</span><select name="budgetBlock">' + opts([['false', 'Is marked Over budget for the approvers'], ['true', 'Is stopped until the budget is raised']], s.budgetBlock ? 'true' : 'false') + '</select></label>' +
      '<div class="cal-error" hidden></div><div><button type="submit" class="chip dark">Save the amounts</button></div></form>';
  }

  /* ---------- the AGM report (founder 2026-10-27: "add the agm report") ---------- */
  function ymd(d) { return d.toISOString().slice(0, 10); }
  function periodFor(key) {
    var now = new Date(), y = now.getFullYear();
    if (key === 'last') return [y - 1 + '-01-01', y - 1 + '-12-31'];
    if (key === '12') { var f = new Date(now); f.setFullYear(y - 1); f.setDate(f.getDate() + 1); return [ymd(f), ymd(now)]; }
    return [y + '-01-01', ymd(now)];
  }
  function loadReport(from, to) {
    state.report = { loading: true, from: from, to: to };
    render();
    return api('/api/admin/purchase/report?from=' + encodeURIComponent(from) + '&to=' + encodeURIComponent(to))
      .then(function (r) { state.report = r; render(); })
      .catch(function (err) { state.report = { error: err.message, from: from, to: to }; render(); });
  }
  function moneyCell(n) { return '<td class="num" style="text-align:right;font-variant-numeric:tabular-nums">' + randCents(n) + '</td>'; }
  function table(head, rows) {
    return '<div class="page-table-wrap beta-app-list" style="margin-top:8px;overflow-x:auto"><table class="tbl"><thead><tr>' + head.map(function (h) { return '<th' + (/^(Paid|Amount|Budget for the period)$/.test(h) ? ' style="text-align:right"' : '') + '>' + esc(h) + '</th>'; }).join('') + '</tr></thead><tbody>' +
      (rows.length ? rows.join('') : '<tr><td colspan="' + head.length + '">Nothing in this period.</td></tr>') + '</tbody></table></div>';
  }
  // What the church owes its suppliers, by due date (finance gaps step 3): invoices in, not yet paid
  function owedView() {
    var o = state.owed;
    if (!o) { state.owed = { loading: true }; api('/api/admin/purchase/owed').then(function (r) { state.owed = r; render(); }).catch(function (err) { state.owed = { error: err.message }; render(); }); return '<div class="rows skel"><div></div><div></div></div>'; }
    if (o.loading) return '<div class="rows skel"><div></div><div></div></div>';
    if (o.error) return '<p class="tiny">' + esc(o.error) + '</p>';
    if (!o.items.length) return '<div class="rows"><div class="quiet">' + svg('ob-bank') + '<span><b>Nothing owed</b><small>Every supplier invoice in Purchase is paid</small></span>' + stw('ok', 'Clear') + '</div></div>';
    var buckets = '<div class="rows">' + o.buckets.filter(function (b) { return b.count; }).map(function (b) {
      return row(b.key === 'notDue' ? 'ob-clock' : 'ob-statement', b.label + ' · ' + randCents(b.total), b.count + ' invoice' + (b.count === 1 ? '' : 's'), b.key === 'notDue' ? 'ok' : b.key === 'd30' ? 'wait' : 'late', b.key === 'notDue' ? 'On time' : 'Late');
    }).join('') + '</div>';
    var list = table(['', 'Due', 'Supplier', 'Order', 'Invoice', 'Can pay?', 'Amount'], o.items.map(function (i) {
      var due = day(i.dueDate) + (i.daysLate > 0 ? ' · ' + i.daysLate + ' day' + (i.daysLate === 1 ? '' : 's') + ' late' : '');
      var tick = i.readyToPay && office() ? '<input type="checkbox" data-pu-paytick="' + esc(i.requestId) + '" aria-label="Pay ' + esc(i.label) + '" style="width:auto;margin:0">' : '';
      return '<tr class="act" data-pu-open="' + esc(i.requestId) + '" style="cursor:pointer"><td data-pu-notopen>' + tick + '</td><td>' + esc(due) + '</td><td>' + esc(i.supplierName) + '</td><td>' + esc(i.label + ' · ' + i.title) + '</td><td>' + esc(i.invoiceNumber) + '</td><td>' + (i.readyToPay ? stw('ok', 'Ready') : stw('wait', i.blockers.join(' · '))) + '</td>' + moneyCell(i.amount) + '</tr>';
    }));
    var who = table(['Supplier', 'Invoices', 'Oldest', 'Owed'], o.bySupplier.map(function (b) {
      return '<tr><td>' + esc(b.supplierName) + '</td><td>' + b.count + '</td><td>' + (b.oldestDaysLate > 0 ? b.oldestDaysLate + ' days late' : 'Not yet due') + '</td>' + moneyCell(b.total) + '</tr>';
    }));
    return '<div class="rows">' + row('ob-coins', randCents(o.total) + ' owed to suppliers', o.items.length + ' invoice' + (o.items.length === 1 ? '' : 's') + ' in, not paid · due dates from each supplier\u2019s payment terms (' + o.defaultTermsDays + ' days if none)', 'wait', 'Owed') + '</div>' +
      buckets + '<h3 style="margin-top:16px">By due date</h3>' + list +
      (office() && o.items.some(function (i) { return i.readyToPay; }) ? '<div class="fopts" style="margin-top:10px"><button type="button" class="chip dark" data-pu-payfile><i class="ti ti-download"></i> Payment file for the ticked</button><input type="date" name="batchPaidOn" value="' + new Date().toISOString().slice(0, 10) + '" style="height:32px"><button type="button" class="chip" data-pu-paybatch>Mark the ticked as paid</button></div>' +
        '<p class="tiny" style="margin:6px 0 0">Upload the file to the church\u2019s bank as a bulk payment, then mark the same invoices paid: each becomes an approved expense and the supplier is emailed.</p>' : '') +
      '<h3 style="margin-top:16px">By supplier</h3>' + who;
  }
  function reportView() {
    var r = state.report;
    if (!r) { var p = periodFor('year'); window.setTimeout(function () { loadReport(p[0], p[1]); }, 0); return '<div class="rows skel"><div></div><div></div></div>'; }
    var picker = '<div class="fopts" style="margin:10px 0 4px">' +
      '<button type="button" class="chip" data-pu-period="year">This year</button><button type="button" class="chip" data-pu-period="last">Last year</button><button type="button" class="chip" data-pu-period="12">Last 12 months</button>' +
      '<input type="date" name="repFrom" value="' + esc(r.from || '') + '" style="height:32px"><input type="date" name="repTo" value="' + esc(r.to || '') + '" style="height:32px"><button type="button" class="btn ghost sm" data-pu-period="custom">Show</button></div>';
    if (r.loading) return picker + '<div class="rows skel"><div></div><div></div></div>';
    if (r.error) return picker + '<p class="tiny">' + esc(r.error) + '</p>';
    var m = r.summary, x = r.exceptions;
    var kpis = '<div class="rows">' +
      row('ob-coins', randCents(m.paidTotal) + ' paid · ' + m.paidCount + ' purchase' + (m.paidCount === 1 ? '' : 's'), day(r.from) + ' to ' + day(r.to) + ' · ' + randCents(m.heldTotal) + ' still on ' + m.heldCount + ' open order' + (m.heldCount === 1 ? '' : 's'), 'ok', 'Paid') +
      row('ob-statement', m.threeQuotesKept + ' of ' + m.threeQuotesNeeded + ' had three quotes', 'Purchases from ' + rand(r.settings.quoteFrom) + ' need three quotes, or a reason for fewer', m.threeQuotesKept === m.threeQuotesNeeded ? 'ok' : 'wait', m.threeQuotesKept === m.threeQuotesNeeded ? 'Kept' : 'See below') +
      row('ob-checklist', m.asked + ' asked · ' + m.declined + ' declined · ' + m.cancelled + ' cancelled', 'Every ask in the period, whatever happened to it', 'ok', 'Asks') +
      row('ob-bank', m.bankMatched + ' of ' + m.paidCount + ' matched to the bank statement', 'The rest are paid but not yet on an uploaded statement', m.bankMatched === m.paidCount ? 'ok' : 'wait', m.bankMatched === m.paidCount ? 'Matched' : 'Waiting') + '</div>';
    function groupTable(title, list, withBudget) {
      return '<h3 style="margin-top:16px">' + esc(title) + '</h3>' + table(withBudget ? ['', 'Purchases', 'Paid', 'Budget for the period'] : ['', 'Purchases', 'Paid'], list.map(function (g) {
        return '<tr><td>' + esc(g.name) + '</td><td>' + g.count + '</td>' + moneyCell(g.total) + (withBudget ? (g.budget == null ? '<td>No budget set</td>' : moneyCell(g.budget)) : '') + '</tr>';
      }));
    }
    function exc(title, word, list, fn) { return list.length ? '<h3 style="margin-top:16px">' + esc(title) + ' · ' + list.length + '</h3><div class="rows">' + list.map(function (e) { var v = fn(e); return row('ob-statement', v[0], v[1], v[2] || 'wait', word); }).join('') + '</div>' : ''; }
    var exceptions = exc('Fewer than three quotes', 'Reason', x.fewerQuotes, function (e) { return [e.ref + ' · ' + e.title + ' · ' + randCents(e.amount), e.quotes + ' quote' + (e.quotes === 1 ? '' : 's') + ' · ' + (e.reason || 'no reason given'), e.reason ? 'wait' : 'late']; }) +
      exc('Not the cheapest quote', 'Reason', x.notCheapest, function (e) { return [e.ref + ' · ' + e.title + ' · ' + e.supplier + ' · ' + randCents(e.amount), e.reason]; }) +
      exc('Emergency purchases', 'Emergency', x.emergency, function (e) { return [e.ref + ' · ' + e.title + ' · ' + randCents(e.amount), e.approvedBy || 'Approved after']; }) +
      exc('With the council or committee', 'Minute', x.council, function (e) { return [e.ref + ' · ' + e.title + ' · ' + randCents(e.amount), e.minute + (e.date ? ' · ' + day(e.date) : ''), 'ok']; }) +
      exc('Flagged as a possible split order', 'Flagged', x.split, function (e) { return [e.ref + ' · ' + e.title + ' · ' + randCents(e.amount), e.note, 'late']; }) +
      exc('Invoice differed from the order', 'Accepted', x.differences, function (e) { return [e.ref + ' · ' + e.title, 'Order ' + randCents(e.order) + ' · invoice ' + randCents(e.invoice) + ' · ' + e.reason]; }) +
      exc('Supplier bank accounts typed in or changed', 'Bank', x.bankChanges, function (e) { return [e.supplier + ' · ' + e.bank + ' ···' + e.last4, e.what + ' · ' + day(e.at), e.what.indexOf('Confirmed') === 0 ? 'ok' : 'wait']; });
    var list = '<h3 style="margin-top:16px">Every purchase paid</h3>' + table(['Paid', 'Number', 'What', 'Ministry', 'Supplier', 'Quotes', 'Approved by', 'Amount'], r.purchases.map(function (p) {
      return '<tr><td>' + esc(day(p.paidOn)) + '</td><td>' + esc(p.ref + ' · ' + p.po) + '</td><td>' + esc(p.title) + '</td><td>' + esc(p.ministry || '–') + '</td><td>' + esc(p.supplier) + '</td><td>' + p.quotes + '</td><td>' + esc(p.approvedBy) + '</td>' + moneyCell(p.amount) + '</tr>';
    }));
    return picker + '<div class="fopts" style="margin:6px 0 12px"><button type="button" class="chip dark" data-pu-print><i class="ti ti-printer"></i> Print for the AGM</button><button type="button" class="chip" data-pu-csv><i class="ti ti-download"></i> Download the purchases (CSV)</button></div>' +
      kpis + groupTable('By ministry', r.byMinistry) + groupTable('By budget line', r.byLine, true) + groupTable('By supplier', r.bySupplier) + exceptions + list;
  }
  function printReport() {
    var r = state.report; if (!r || !r.summary) return;
    var w = window.open('', '_blank'); if (!w) { toast('Allow pop-ups to print the report.'); return; }
    var host = document.createElement('div'); host.innerHTML = reportView();
    host.querySelectorAll('.fopts').forEach(function (n) { n.remove(); });
    // printed in the new look (founder 2026-11-11): one A4 page styled by /assets/print-doc.css (ChurpayPrintDoc in beta-app.js)
    window.ChurpayPrintDoc.write(w, {
      org: r.churchName, orgSub: 'For the annual general meeting',
      kind: 'Purchase report', title: day(r.from) + ' – ' + day(r.to), meta: 'Made ' + window.ChurpayPrintDoc.today(),
      docTitle: 'Purchase report · ' + r.churchName,
      bar: 'Purchase report is ready.',
      css: '.doc h3{font-size:14px;font-weight:600;margin:22px 0 6px}.doc .rows>div{display:flex;gap:10px;align-items:center;border-bottom:1px solid #e1e4e1;padding:7px 0}.doc .rows svg,.doc i.ti{display:none}.doc .rows span{flex:1}.doc .rows b{display:block;font-weight:500}.doc .rows small{color:#5b6360}.doc em{font-style:normal;color:#5b6360;font-weight:500}.doc em.late,.doc em.wait{color:#121514;font-weight:600}.doc table{margin-top:6px}.doc .page-table-wrap{overflow:visible!important}',
      body: host.innerHTML,
      note: 'Every ask, quote, approval, order and payment is kept in Churpay with who did it and when.',
      foot: r.churchName + ' · Purchases ' + day(r.from) + ' – ' + day(r.to)
    });
  }
  function downloadCsv() {
    var r = state.report; if (!r || !r.purchases) return;
    var head = ['Paid on', 'Ask', 'Order', 'What', 'Ministry', 'Budget line', 'Supplier', 'Invoice', 'Amount', 'Quotes', 'Approved by', 'Paid by', 'On the bank statement'];
    var q = function (v) { v = String(v == null ? '' : v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
    var lines = [head.join(',')].concat(r.purchases.map(function (p) { return [p.paidOn ? String(p.paidOn).slice(0, 10) : '', p.ref, p.po, p.title, p.ministry, p.line, p.supplier, p.invoice, (Number(p.amount) || 0).toFixed(2), p.quotes, p.approvedBy, p.paidBy, p.onStatement ? 'Yes' : 'No'].map(q).join(','); }));
    var blob = new Blob(['\ufeff' + lines.join('\r\n')], { type: 'text/csv;charset=utf-8' });
    var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = 'purchases-' + r.from + '-to-' + r.to + '.csv'; document.body.appendChild(a); a.click(); a.remove();
  }

  /* ---------- modals (centred, never closed by a tap outside) ---------- */
  function closeModal() { var m = document.getElementById('betaPuModal'); if (m) m.remove(); }
  // a file choice is the portal's own button with the chosen file's name beside it, never the browser's grey one
  // (founder 2026-11-16: the same piece as People › Migration); the input keeps its name, so every form reads it as before
  function filePick(name) { return '<label class="fld pu-file"><span class="mig-pick"><span class="btn ghost sm">Choose file</span><em data-pu-picked>No file chosen</em></span><input name="' + name + '" type="file" accept="application/pdf,image/*" hidden></label>'; }
  document.addEventListener('change', function (e) {
    var inp = e.target; if (!inp || inp.type !== 'file' || !inp.closest || !inp.closest('.pu-file')) return;
    var em = inp.closest('.pu-file').querySelector('[data-pu-picked]'); if (em) em.textContent = inp.files && inp.files[0] ? inp.files[0].name : 'No file chosen';
  });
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
  function hostOf(url) { try { return new URL(url).hostname.replace(/^www\./, ''); } catch (e) { return 'the link'; } }
  function opts(list, value, blank) { return (blank ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }

  function askForm() {
    var d = state.data;
    var ministries = (d.ministries || []).map(function (m) { return [m.id, m.name]; });
    var cats = (d.budgets || []).map(function (b) { return [b.category, b.category]; });
    var wrap = modal('Ask to buy', 'It goes to the church office for quotes',
      '<label class="fld"><span>What do you need?</span><input name="title" maxlength="160" required placeholder="Sound mixer, 16 channels"></label>' +
      '<label class="fld"><span>Why</span><textarea name="reason" rows="2" maxlength="1000" placeholder="Youth Sunday and Friday youth nights"></textarea></label>' +
      '<label class="fld"><span>About how much (R)</span><input name="estimate" inputmode="decimal" required placeholder="18500"></label>' +
      '<label class="fld"><span>Link to it online (optional)</span><input name="link" inputmode="url" maxlength="1000" placeholder="https://www.takealot.com/…"></label>' +
      '<label class="fld"><span>Needed by</span><input name="neededBy" type="date"></label>' +
      (ministries.length ? '<label class="fld"><span>Ministry</span><select name="ministryId">' + opts(ministries, '', 'Not for one ministry') + '</select></label>' : '') +
      '<label class="fld"><span>Budget line</span>' + (cats.length ? '<select name="category">' + opts(cats, '', 'Not on a budget line') + '</select>' : '<input name="category" maxlength="80" placeholder="Equipment">') + '</label>' +
      '<label class="fld"><span>Details for the supplier (optional)</span><textarea name="details" rows="2" maxlength="2000"></textarea></label>' +
      '<label style="display:flex;align-items:center;gap:8px;font-size:13px;margin:2px 4px"><input type="checkbox" name="emergency" style="width:auto;margin:0"> <span>Emergency: bought first, approved within 7 days</span></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pu-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Send for quotes</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/purchase/requests', { method: 'POST', body: { title: form.title.value, reason: form.reason.value, estimate: form.estimate.value, link: form.link ? form.link.value : '', neededBy: form.neededBy.value || null, ministryId: form.ministryId ? form.ministryId.value : null, category: form.category.value, details: form.details.value, emergency: form.emergency.checked } })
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
      // a quote can be a link to the store's page (2026-11-10)
      if (q.linkUrl) file += ' <a class="btn ghost sm" href="' + esc(q.linkUrl) + '" target="_blank" rel="noopener noreferrer">Open ' + esc(hostOf(q.linkUrl)) + '</a>';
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
    if (x.linkUrl) parts.push('<div class="fld"><span>Seen online</span><p style="margin:4px 0 0"><a class="btn ghost sm" href="' + esc(x.linkUrl) + '" target="_blank" rel="noopener noreferrer">Open ' + esc(hostOf(x.linkUrl)) + '</a></p></div>');
    if (x.splitNote) parts.push('<div class="fld"><span>Look at this</span><p style="margin:4px 0 0">' + stw('late', 'Split order?') + ' ' + esc(x.splitNote) + '</p></div>');
    if (x.oneQuoteReason) parts.push('<div class="fld"><span>Fewer quotes, because</span><p style="margin:4px 0 0">' + esc(x.oneQuoteReason) + '</p></div>');
    if (x.chooseReason) parts.push('<div class="fld"><span>Not the cheapest, because</span><p style="margin:4px 0 0">' + esc(x.chooseReason) + '</p></div>');
    parts.push(budgetHtml);
    parts.push('<div class="fld"><span>Quotes · ' + x.quotes.length + ' of ' + x.quotesNeeded + '</span><div class="rows">' + quotes + '</div></div>');
    if (x.status === 'QUOTING' && (office() || role() === 'pastor')) {
      parts.push('<div class="fld"><span>Add a quote</span><div style="display:grid;gap:8px;grid-template-columns:minmax(0,2fr) minmax(0,1fr) minmax(0,1fr)">' +
        '<select name="supplierId">' + opts(s.map(function (y) { return [y.id, y.name]; }), '', s.length ? 'Choose the supplier' : 'Add a supplier first') + '</select>' +
        '<input name="amount" inputmode="decimal" placeholder="Price R">' + '<input name="deliveryDays" inputmode="numeric" placeholder="Days">' + '</div>' +
        '<input name="qnote" maxlength="500" placeholder="Note (optional)" style="margin-top:8px"><input name="qlink" inputmode="url" maxlength="1000" placeholder="Link to the quote or the store\'s page (optional)" style="margin-top:8px">' + filePick('qfile') + '' +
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
    if (x.order) parts.push('<div class="fld"><span>Order</span><div class="rows">' + row('ob-mail', (x.order.label || x.order.poNumber) + ' · ' + rand(x.order.amount), x.order.supplierName + (x.order.sentTo ? ' · emailed to ' + x.order.sentTo + ' on ' + day(x.order.sentAt) : ' · not emailed'), 'ok', 'Ordered') + '</div></div>' + (!x.order.paidAt && (office() || role() === 'pastor') ? linksBlock(x, 'INVOICE') : '') + stepTwo(x));
    if (x.order) parts.push(changesBlock(x));
    parts.push('<div class="fld"><button type="button" class="btn ghost sm" data-pu-history>Show the history</button><div data-pu-events></div></div>');
    var actions = '';
    var canCancel = ['QUOTING', 'AWAITING_APPROVAL', 'APPROVED'].indexOf(x.status) >= 0 && (office() || x.requestedBy === me().id);
    if (canCancel) actions += '<button type="button" class="btn ghost sm danger" data-pu-cancel>Cancel the ask</button>';
    actions += '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Close</button>';
    if (x.status === 'QUOTING' && (office() || role() === 'pastor')) actions += '<button type="button" class="chip dark" data-pu-submit>Send for approval</button>';
    if (myTurn(x)) actions += '<button type="button" class="btn ghost sm danger" data-pu-decide="REJECT">Decline</button><button type="button" class="chip dark" data-pu-decide="APPROVE">Approve</button>';
    if (myChangeTurn(x)) actions += '<button type="button" class="btn ghost sm danger" data-pu-change-decide="REJECT">Decline the change</button><button type="button" class="chip dark" data-pu-change-decide="APPROVE">Approve the change</button>';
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
      if (t.hasAttribute('data-pu-credit')) {
        busy(t, true);
        readFileInput(form.cnFile).then(function (f) {
          return api('/api/admin/purchase/requests/' + x.id + '/credit-note', { method: 'POST', body: { number: form.cnNumber.value, date: form.cnDate.value || null, amount: form.cnAmount.value, reason: form.cnReason.value, file: f } });
        }).then(function (r) { return reopen(x.id, r.afterPayment ? 'Credit note added · the refund is recorded as income' : 'Credit note added · ' + randCents(r.leftToPay) + ' left to pay'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-readinv')) {
        var invF = form.invFile && form.invFile.files && form.invFile.files[0];
        if (!invF) { showError(wrap, new Error('Choose the invoice file first.')); return; }
        if (invF.size > 8 * 1024 * 1024) { showError(wrap, new Error('Use a PDF or photo under 8 MB.')); return; }
        busy(t, true);
        new Promise(function (ok, no) { var r = new FileReader(); r.onload = function () { ok(String(r.result || '')); }; r.onerror = function () { no(new Error('Could not read that file.')); }; r.readAsDataURL(invF); })
          .then(function (dataUrl) { return api('/api/admin/finance/read-document', { method: 'POST', body: { kind: 'INVOICE', file: { name: invF.name, type: invF.type, data: dataUrl } } }); })
          .then(function (r) {
            busy(t, false);
            var f = r.fields || {};
            if (f.documentNumber) form.invNumber.value = f.documentNumber;
            if (f.date) form.invDate.value = f.date;
            if (f.total != null) form.invAmount.value = f.total;
            if (f.vat != null) form.invVat.value = f.vat;
            if (f.dueDate && form.invDue) form.invDue.value = f.dueDate;
            var note = $('[data-pu-readnote]', wrap);
            if (note) note.textContent = 'Read from ' + (f.supplierName || 'the invoice') + '. Check the numbers, then press Add the invoice.' + ((f.notes || []).length ? ' ' + f.notes.join(' ') : '');
          })
          .catch(function (err) { busy(t, false); showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-invoice')) {
        busy(t, true);
        readFileInput(form.invFile).then(function (f) {
          return api('/api/admin/purchase/requests/' + x.id + '/invoice', { method: 'POST', body: { invoiceNumber: form.invNumber.value, invoiceDate: form.invDate.value || null, dueDate: form.invDue ? form.invDue.value || null : null, amount: form.invAmount.value, vat: form.invVat.value, file: f, notDuplicate: !!(form.notDuplicate && form.notDuplicate.checked) } });
        }).then(function (r) { return reopen(x.id, r.differs ? 'Invoice added · it differs from the order by more than ' + settings().tolerancePct + '%' : 'Invoice added · it matches the order'); })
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
          api('/api/admin/purchase/requests/' + x.id + '/quotes', { method: 'POST', body: { supplierId: form.supplierId.value, amount: form.amount.value, deliveryDays: form.deliveryDays.value, note: form.qnote.value, link: form.qlink ? form.qlink.value : '', file: filePayload } })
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
      if (t.hasAttribute('data-pu-change')) {
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/change', { method: 'POST', body: { newAmount: form.chAmount.value, what: form.chWhat.value, reason: form.chReason.value } })
          .then(function (r) { state.tab = 'waiting'; done('Change sent for approval · ' + r.steps.map(function (st) { return STEP[st].toLowerCase(); }).join(', then ')); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-change-decide')) {
        busy(t, true);
        api('/api/admin/purchase/changes/' + x.pendingChange.id + '/decide', { method: 'POST', body: { decision: t.getAttribute('data-pu-change-decide'), notRelated: form.chNotRelated ? form.chNotRelated.checked : false, note: form.chNote ? form.chNote.value : '', councilMinute: form.chMinute ? form.chMinute.value : '' } })
          .then(function (r) { done(r.status === 'REJECTED' ? 'Change declined' : r.status === 'APPROVED' ? 'Change approved · the order is now ' + rand(x.pendingChange.newAmount) + (r.emailed ? ' · the supplier was emailed' : '') : 'Approved · the next step is waiting'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-change-cancel')) {
        busy(t, true);
        api('/api/admin/purchase/changes/' + x.pendingChange.id + '/cancel', { method: 'POST', body: {} }).then(function () { return reopen(x.id, 'Change cancelled'); }).catch(fail);
        return;
      }
      if (t.hasAttribute('data-pu-cancel')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to cancel it'; return; }
        busy(t, true);
        api('/api/admin/purchase/requests/' + x.id + '/cancel', { method: 'POST', body: {} }).then(function () { done('Cancelled'); }).catch(fail);
      }
    });
  }
  // changes to a sent order (finance gaps step 3): the history, the one waiting, and the form to ask for one
  function changesBlock(x) {
    var o = x.order, out = [];
    var done = (x.changes || []).filter(function (c) { return c.status !== 'PENDING'; });
    if (done.length) out.push('<div class="fld"><span>Changes to the order</span><div class="rows">' + done.map(function (c) {
      var kind = c.status === 'APPROVED' ? 'ok' : c.status === 'REJECTED' ? 'late' : 'off';
      var word = c.status === 'APPROVED' ? 'Rev ' + c.revision : c.status === 'REJECTED' ? 'Declined' : 'Cancelled';
      return row('ob-mail', rand(c.oldAmount) + ' → ' + rand(c.newAmount) + ' · ' + c.what, [c.reason, c.requestedByName, day(c.decidedAt), c.rejectedReason ? 'declined: ' + c.rejectedReason : '', c.sentTo ? 'sent to ' + c.sentTo : ''].filter(Boolean).join(' · '), kind, word);
    }).join('') + '</div></div>');
    var c = x.pendingChange;
    if (c) {
      var said = (c.approvals || []).filter(function (a) { return a.decision === 'APPROVED'; });
      out.push('<div class="fld"><span>Change waiting · ' + rand(c.oldAmount) + ' → ' + rand(c.newAmount) + '</span><div class="rows">' +
        row('ob-ask', c.what, [c.reason, c.requestedByName ? 'asked by ' + c.requestedByName : '', day(c.createdAt)].filter(Boolean).join(' · '), 'wait', 'Waiting') +
        c.steps.map(function (st) {
          var a = said.filter(function (y) { return y.step === st; })[0];
          return a ? row('ob-cert', STEP[st], (a.memberName || 'Someone') + ' · ' + day(a.createdAt), 'ok', 'Approved') : row('ob-cert', STEP[st], c.waitingFor === st ? 'Waiting now' : 'After the step before', c.waitingFor === st ? 'wait' : 'off', c.waitingFor === st ? 'Waiting' : 'Later');
        }).join('') + '</div>' +
        (myChangeTurn(x) ? '<label style="display:flex;gap:8px;align-items:flex-start;margin-top:8px;font-size:13px"><input type="checkbox" name="chNotRelated" style="width:auto;margin:2px 0 0"> <span>I am not related to this supplier and gain nothing from this change</span></label>' +
          (c.waitingFor === 'COUNCIL' ? '<input name="chMinute" maxlength="500" placeholder="Meeting and minute, e.g. Church council 3 Nov, minute 7" style="margin-top:8px">' : '') +
          '<textarea name="chNote" rows="2" maxlength="1000" placeholder="Note (needed if you decline)" style="margin-top:8px"></textarea>' : '') +
        (c.requestedBy === me().id || office() ? '<div style="margin-top:8px"><button type="button" class="btn ghost sm danger" data-pu-change-cancel>Cancel the change</button></div>' : '') + '</div>');
    } else if (o.canChange && (office() || role() === 'pastor')) {
      out.push('<div class="fld"><span>Change the order · before the invoice comes in</span>' +
        '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,2fr)"><input name="chAmount" inputmode="decimal" placeholder="New total R" value="' + esc(o.amount || '') + '"><input name="chWhat" maxlength="1000" placeholder="What changes, e.g. 2 more microphones"></div>' +
        '<input name="chReason" maxlength="1000" placeholder="Why, e.g. the youth band grew" style="margin-top:8px">' +
        '<p class="tiny" style="margin:6px 0 0">A bigger total goes through the approvals for the new amount again; a smaller one needs the treasurer. The supplier gets the revised order once it is approved.</p>' +
        '<div style="margin-top:8px"><button type="button" class="chip" data-pu-change>Ask for the change</button></div></div>');
    }
    return out.join('');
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
      '<span class="tiny" style="display:block;margin-top:8px">Photo or PDF of the delivery note</span>' + filePick('recvFile') + '' +
      '<label style="display:flex;gap:8px;align-items:center;font-size:13px;margin-top:8px"><input type="checkbox" name="recvAsset" style="width:auto;margin:0"> Add it to the asset register</label>' +
      '<div style="margin-top:8px"><button type="button" class="chip dark" data-pu-receive>Confirm it arrived</button></div></div>');
    else parts.push('<div class="fld"><span>Delivery</span><div class="rows">' + row('ob-clock', 'Not here yet', 'The person who asked confirms it when it arrives', 'wait', 'Waiting') + '</div></div>');
    // invoice and the match
    var inv = o.invoiceNumber ? '<div class="match" style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-top:6px">' +
      '<div class="card" style="padding:8px 10px"><small>Order</small><b style="display:block">' + rand(o.amount) + '</b></div>' +
      '<div class="card" style="padding:8px 10px"><small>Arrived</small><b style="display:block">' + (o.receivedAll ? 'All' : o.receivedAt ? 'Part' : 'Not yet') + '</b></div>' +
      '<div class="card" style="padding:8px 10px"><small>Invoice ' + esc(o.invoiceNumber) + '</small><b style="display:block">' + randCents(o.invoiceAmount) + '</b></div></div>' +
      (o.invoiceDiffers ? (o.differenceAcceptedBy ? '<p class="tiny" style="margin:6px 0 0">' + stw('ok', 'Difference accepted') + ' ' + esc(o.differenceReason || '') + '</p>' : '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'More than ' + settings().tolerancePct + '% different') + ' The treasurer must accept it before it is paid.</p>') : '<p class="tiny" style="margin:6px 0 0">' + stw('ok', 'Matches the order') + '</p>') +
      (o.invoiceFilename ? docButton('invoice', 'Open the invoice') : '') : '';
    if (stage === 'DIFFERS' && ['finance', 'accountant', 'admin'].indexOf(role()) >= 0) inv += '<input name="diffReason" maxlength="500" placeholder="Why the difference is right, e.g. delivery was added" style="margin-top:8px"><div style="margin-top:8px"><button type="button" class="chip" data-pu-accept>Accept the difference</button></div>';
    if (!o.paidAt && office()) inv += '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);margin-top:8px">' +
      '<input name="invNumber" maxlength="60" placeholder="Invoice number" value="' + esc(o.invoiceNumber || '') + '"><input name="invDate" type="date" value="' + esc(o.invoiceDate ? String(o.invoiceDate).slice(0, 10) : '') + '">' +
      '<input name="invAmount" inputmode="decimal" placeholder="Total R" value="' + esc(o.invoiceAmount || '') + '"><input name="invVat" inputmode="decimal" placeholder="VAT R (0 if none)" value="' + esc(o.invoiceVat || '') + '"></div>' +
      '<label class="tiny" style="display:block;margin-top:8px">Pay by (empty = the supplier\u2019s payment terms)<input name="invDue" type="date" value="' + esc(o.invoiceDueDate || '') + '" style="display:block;margin-top:4px"></label>' +
      '<span class="tiny" style="display:block;margin-top:8px">The invoice as a PDF or photo</span>' + filePick('invFile') + '' +
      '<div style="margin-top:6px"><button type="button" class="btn ghost sm" data-pu-readinv><i class="ti ti-sparkles"></i> Read the invoice</button> <span class="tiny" data-pu-readnote>CHUR AI fills in the numbers for you to check · one CHUR AI use</span></div>' +
      '<label data-pu-notdup style="display:none;gap:8px;align-items:center;font-size:13px;margin-top:8px"><input type="checkbox" name="notDuplicate" style="width:auto;margin:0"> This is a different invoice</label>' +
      '<div style="margin-top:8px"><button type="button" class="chip" data-pu-invoice>' + (o.invoiceNumber ? 'Replace the invoice' : 'Add the invoice') + '</button></div>';
    if (inv) parts.push('<div class="fld"><span>Invoice</span>' + inv + '</div>');
    // the supplier's credit notes (gaps batch B): before payment they lower what is owed; after payment the refund is income
    if (o.invoiceNumber) {
      var notes = (o.creditNotes || []).map(function (c) { return row('ob-statement', 'Credit note ' + c.number + ' · ' + randCents(c.amount), [day(c.date), c.reason, c.afterPayment ? 'refund recorded as income' : 'taken off what is owed'].filter(Boolean).join(' · '), 'ok', 'Credit'); }).join('');
      var left = Math.max(0, (Number(o.invoiceAmount) || 0) - (Number(o.creditTotal) || 0));
      parts.push('<div class="fld"><span>Credit notes' + (Number(o.creditTotal) > 0 && !o.paidAt ? ' · ' + randCents(left) + ' left to pay' : '') + '</span>' + (notes ? '<div class="rows">' + notes + '</div>' : '') +
        (office() ? '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr) minmax(0,1fr);margin-top:8px"><input name="cnNumber" maxlength="60" placeholder="Credit note number"><input name="cnDate" type="date"><input name="cnAmount" inputmode="decimal" placeholder="Amount R"></div>' +
          '<input name="cnReason" maxlength="500" placeholder="What for, e.g. two chairs returned" style="margin-top:8px">' + filePick('cnFile') + '' +
          '<div style="margin-top:8px"><button type="button" class="btn ghost sm" data-pu-credit>Add the credit note</button></div>' : '') + '</div>');
    }
    // payment
    if (o.paidAt) parts.push('<div class="fld"><span>Payment</span><div class="rows">' +
      row('ob-bank', 'Paid ' + randCents(o.invoiceAmount) + ' on ' + day(o.paidOn), [o.paidReference, o.paidByName ? 'by ' + o.paidByName : '', 'recorded as an expense'].filter(Boolean).join(' · '), 'ok', 'Paid') +
      row('ob-statement', o.bankMatchedAt ? 'On the bank statement' : 'Waiting for the bank statement', o.bankMatchedAt ? 'Matched ' + day(o.bankMatchedAt) + ' · it left the Bank inbox' : 'It is matched when the statement with this payment is uploaded', o.bankMatchedAt ? 'ok' : 'wait', o.bankMatchedAt ? 'Matched' : 'Waiting') +
      '</div>' + (o.popFilename ? docButton('payment', 'Open the proof of payment') : '') + '</div>');
    else if (stage === 'READY' && office()) {
      var to = o.payTo || {};
      var warn = !o.bankReady ? '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'Bank account not confirmed') + ' A second person confirms it under Suppliers before you pay.</p>'
        : o.bankChangedSinceOrder ? '<p class="tiny" style="margin:6px 0 0">' + stw('late', 'Bank account changed after the order') + ' Phone the supplier on a number you already had to check it before you pay.</p>' : '';
      parts.push('<div class="fld"><span>Pay from the church\u2019s bank</span><div class="rows">' + row('ob-bank', (to.bankName || 'Bank') + ' · ' + (to.accountNumber || '') + (to.branchCode ? ' · branch ' + to.branchCode : ''), (to.accountHolder || '') + ' · ' + randCents(Math.max(0, (Number(o.invoiceAmount) || 0) - (Number(o.creditTotal) || 0))) + ' · reference ' + o.poNumber, o.bankReady ? 'ok' : 'late', o.bankReady ? 'Confirmed' : 'Check') + '</div>' + warn +
        '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);margin-top:8px"><input name="paidOn" type="date" value="' + new Date().toISOString().slice(0, 10) + '"><input name="payRef" maxlength="120" placeholder="Reference used" value="' + esc(o.poNumber) + '"></div>' +
        '<span class="tiny" style="display:block;margin-top:8px">Proof of payment (PDF or photo), sent to the supplier</span>' + filePick('popFile') + '' +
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
        '<div class="pu-acts">' + (answered ? stw('ok', kind === 'QUOTE' ? 'Quoted' : 'Invoiced') : stw('wait', 'Waiting')) +
        '<button type="button" class="btn ghost sm" data-pu-copy="' + esc(l.url) + '">Copy the link</button>' +
        '<button type="button" class="btn ghost sm" data-pu-wa="' + esc(l.supplierId) + '" data-kind="' + kind + '">WhatsApp</button></div></div>';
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

  // supplier documents with expiry dates, and the link for the supplier to fill in their own details (step 4)
  function supplierDocsBlock(s) {
    var kinds = docKinds();
    var docs = (s.documents || []).map(function (d) {
      var exp = d.expiresOn ? String(d.expiresOn).slice(0, 10) : '';
      var late = exp && exp < new Date().toISOString().slice(0, 10);
      return '<div>' + svg('ob-cert') + '<span><b>' + esc(kinds[d.kind] || d.kind) + '</b><small>' + esc([d.filename, exp ? (late ? 'expired ' : 'expires ') + day(exp) : 'no expiry', d.fromSupplier ? 'from the supplier' : '', day(d.createdAt)].filter(Boolean).join(' · ')) + '</small></span>' +
        '<button type="button" class="btn ghost sm" data-pu-docopen="' + esc(d.id) + '">Open</button>' + (office() ? '<button type="button" class="btn ghost sm danger" data-pu-docdel="' + esc(d.id) + '">Remove</button>' : '') + '</div>';
    }).join('');
    return '<div class="fld"><span>Documents</span>' + (docs ? '<div class="rows">' + docs + '</div>' : '<p class="tiny" style="margin:4px 0 0">None yet.</p>') +
      '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr);margin-top:8px"><select name="docKind">' + opts(Object.keys(kinds).map(function (k) { return [k, kinds[k]]; }), 'TAX_CLEARANCE') + '</select><input name="docExpires" type="date" title="Expires on (optional)"></div>' +
      '' + filePick('docFile') + '<div style="margin-top:8px"><button type="button" class="chip" data-pu-docadd>Add the document</button></div></div>' +
      '<div class="fld"><span>Let the supplier fill in their own details · contact, VAT number, bank account and documents, no account needed' + (s.detailsFromSupplierAt ? ' · last sent back ' + esc(day(s.detailsFromSupplierAt)) : '') + '</span>' +
      '<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:6px">' + (s.email ? '<button type="button" class="chip" data-pu-detailslink data-email="1">Email them the link</button>' : '') + '<button type="button" class="btn ghost sm" data-pu-detailslink>Copy the link</button></div>' +
      '<p class="tiny" style="margin:6px 0 0">A bank account they give still waits for someone here to check it against their bank letter.</p></div>';
  }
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
      '<label class="fld"><span>VAT number (if they charge VAT)</span><input name="vatNumber" maxlength="30" value="' + esc(s.vatNumber || '') + '"></label>' +
      '<label class="fld"><span>Address</span><input name="address" maxlength="300" value="' + esc(s.address || '') + '"></label>' +
      '<label class="fld"><span>Days to pay their invoices (empty = 30)</span><input name="paymentTermsDays" inputmode="numeric" maxlength="3" value="' + esc(s.paymentTermsDays == null ? '' : s.paymentTermsDays) + '" placeholder="30"></label>' +
      (office() ? '<div class="fld"><span>Bank account, from the supplier’s bank letter' + (bankLine ? ' · ' + esc(bankLine) : '') + '</span>' +
        '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><input name="bankName" maxlength="80" placeholder="Bank"><input name="accountNumber" inputmode="numeric" maxlength="30" placeholder="Account number"><input name="branchCode" inputmode="numeric" maxlength="12" placeholder="Branch code"><input name="accountHolder" maxlength="120" placeholder="Account holder"></div>' +
        '<p class="tiny" style="margin:6px 0 0">A new or changed account counts only when someone else confirms it.</p></div>' : '') +
      (s.id ? supplierDocsBlock(s) : '') +
      '<div class="cal-error" hidden></div><div class="mf">' + (s.id && office() ? '<button type="button" class="btn ghost sm danger" data-pu-remove>Remove</button>' : '') + '<span class="sp"></span><button type="button" class="btn ghost sm" data-pu-close>Cancel</button>' +
      (canConfirm ? '<button type="button" class="chip" data-pu-confirm>Confirm the new bank account</button>' : '') + '<button type="submit" class="chip dark">Save</button></div>');
    var form = $('form', wrap);
    function fin(msg) { closeModal(); toast(msg); load().then(function () { if (after) after(); }); }
    wrap.addEventListener('click', function (e) {
      var t = e.target.closest('button'); if (!t) return;
      if (t.hasAttribute('data-pu-docopen')) { openFile('/api/admin/purchase/suppliers/' + s.id + '/documents/' + t.getAttribute('data-pu-docopen'), wrap); return; }
      if (t.hasAttribute('data-pu-docdel')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again'; return; }
        busy(t, true); api('/api/admin/purchase/suppliers/' + s.id + '/documents/' + t.getAttribute('data-pu-docdel'), { method: 'DELETE' }).then(function () { fin('Document removed'); }).catch(function (err) { busy(t, false); showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-docadd')) {
        busy(t, true);
        readFileInput(form.docFile).then(function (f) {
          if (!f) throw new Error('Attach the document as a PDF or a photo.');
          return api('/api/admin/purchase/suppliers/' + s.id + '/documents', { method: 'POST', body: { kind: form.docKind.value, expiresOn: form.docExpires.value || null, file: f } });
        }).then(function () { fin('Document added'); }).catch(function (err) { busy(t, false); showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-detailslink')) {
        busy(t, true);
        api('/api/admin/purchase/suppliers/' + s.id + '/details-link', { method: 'POST', body: { email: t.getAttribute('data-email') === '1' } })
          .then(function (r) { busy(t, false); if (!r.emailed) copyText(r.url); toast(r.emailed ? 'Link emailed to ' + r.supplierName : 'Link copied · send it to ' + r.supplierName); })
          .catch(function (err) { busy(t, false); showError(wrap, err); });
        return;
      }
      if (t.hasAttribute('data-pu-confirm')) { busy(t, true); api('/api/admin/purchase/suppliers/' + s.id + '/bank/confirm', { method: 'POST', body: {} }).then(function () { fin('Bank account confirmed'); }).catch(function (err) { busy(t, false); showError(wrap, err); }); }
      if (t.hasAttribute('data-pu-remove')) {
        if (t.getAttribute('data-confirm') !== '1') { t.setAttribute('data-confirm', '1'); t.textContent = 'Press again to remove'; return; }
        busy(t, true); api('/api/admin/purchase/suppliers/' + s.id, { method: 'DELETE' }).then(function () { fin('Supplier removed'); }).catch(function (err) { busy(t, false); showError(wrap, err); });
      }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      var body = { name: form.name.value, category: form.category.value, contactName: form.contactName.value, email: form.email.value, phone: form.phone.value, cipcNumber: form.cipcNumber.value, paymentTermsDays: form.paymentTermsDays.value, vatNumber: form.vatNumber.value, address: form.address.value };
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
    return checkAddonReturn().then(function () { return api('/api/admin/purchase'); }).then(function (d) { state.data = d; state.error = ''; state.owed = null; render(); })
      .catch(function (err) { state.error = err.message || 'Could not load Purchase'; if (!state.data) state.data = { access: { state: 'INCLUDED' }, requests: [], suppliers: [] }; render(); });
  }
  function bind(host) {
    if (host.__puBound) return; host.__puBound = true;
    host.addEventListener('click', function (e) {
      var b = e.target.closest('[data-pu-tab]'); if (b) { state.tab = b.getAttribute('data-pu-tab'); render(); return; }
      var pp = e.target.closest('[data-pu-period]'); if (pp) {
        var k = pp.getAttribute('data-pu-period');
        if (k === 'custom') { var f = host.querySelector('[name="repFrom"]'), t = host.querySelector('[name="repTo"]'); if (f && t && f.value && t.value) loadReport(f.value, t.value); else toast('Choose both dates.'); }
        else { var per = periodFor(k); loadReport(per[0], per[1]); }
        return;
      }
      if (e.target.closest('[data-pu-print]')) { printReport(); return; }
      if (e.target.closest('[data-pu-csv]')) { downloadCsv(); return; }
      if (e.target.closest('[data-pu-ask]')) { askForm(); return; }
      var sp = e.target.closest('[data-pu-supplier]'); if (sp) { var id = sp.getAttribute('data-pu-supplier'); supplierForm(id ? suppliers().filter(function (y) { return y.id === id; })[0] : null); return; }
      var so = e.target.closest('[data-pu-standing]'); if (so) { var y = standing().filter(function (z) { return z.id === so.getAttribute('data-pu-standing'); })[0]; if (y) openStanding(y); return; }
      if (e.target.closest('[data-pu-standing-new]')) { if (!suppliers().length) { toast('Add the supplier first, under Suppliers.'); return; } standingForm(); return; }
      var co = e.target.closest('[data-pu-contract]'); if (co) { var cid = co.getAttribute('data-pu-contract'); contractForm(cid ? contracts().filter(function (z) { return z.id === cid; })[0] : null); return; }
      if (e.target.closest('[data-pu-notopen]')) return; // the tick box in What we owe
      var pf = e.target.closest('[data-pu-payfile],[data-pu-paybatch]'); if (pf) {
        var ids = [].map.call(host.querySelectorAll('[data-pu-paytick]:checked'), function (c) { return c.getAttribute('data-pu-paytick'); });
        if (!ids.length) { toast('Tick the invoices to pay first.'); return; }
        if (pf.hasAttribute('data-pu-payfile')) {
          var hd = {}; try { var tk = localStorage.getItem(TOKEN_KEY); if (tk) hd.Authorization = 'Bearer ' + tk; } catch (er) {}
          fetch('/api/admin/purchase/payment-file.csv?ids=' + encodeURIComponent(ids.join(',')), { headers: hd, credentials: 'same-origin' })
            .then(function (r) { if (!r.ok) return r.json().catch(function () { return {}; }).then(function (j) { throw new Error(j.error || 'Could not make the file.'); }); return r.blob(); })
            .then(function (blob) { var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = 'supplier-payments-' + new Date().toISOString().slice(0, 10) + '.csv'; document.body.appendChild(a); a.click(); a.remove(); toast('Payment file for ' + ids.length + ' invoice' + (ids.length === 1 ? '' : 's')); })
            .catch(function (err) { toast(err.message); });
          return;
        }
        if (pf.getAttribute('data-confirm') !== '1') { pf.setAttribute('data-confirm', '1'); pf.textContent = 'Press again: ' + ids.length + ' paid'; return; }
        pf.disabled = true;
        var dateIn = host.querySelector('input[name="batchPaidOn"]');
        api('/api/admin/purchase/pay-batch', { method: 'POST', body: { requestIds: ids, paidOn: dateIn ? dateIn.value : '' } })
          .then(function (r) { toast(r.paid + ' paid' + (r.failed.length ? ' · not paid: ' + r.failed.map(function (f) { return f.po + ' (' + f.error + ')'; }).join('; ') : '')); state.owed = null; load(); })
          .catch(function (err) { pf.disabled = false; toast(err.message); });
        return;
      }
      var o = e.target.closest('[data-pu-open]'); if (o) { var x = findRequest(o.getAttribute('data-pu-open')); if (x) openRequest(x); return; }
      var tr = e.target.closest('[data-pu-trial]'); if (tr) {
        tr.disabled = true;
        api('/api/admin/purchase/trial', { method: 'POST', body: {} }).then(function (r) { toast('Your free month has started · it ends on ' + day(r.trialEndsAt)); load(); }).catch(function (err) { tr.disabled = false; toast(err.message); });
        return;
      }
      var sp2 = e.target.closest('[data-pu-stop]'); if (sp2) {
        var acc = (state.data && state.data.access) || {};
        if (sp2.getAttribute('data-confirm') !== '1') {
          sp2.setAttribute('data-confirm', '1');
          sp2.textContent = acc.state === 'TRIAL' ? 'Press again: the free month ends now' : acc.paidUntil ? 'Press again: it works until ' + day(acc.paidUntil) + ', then stops' : 'Press again: Purchase closes now';
          return;
        }
        sp2.disabled = true;
        api('/api/admin/purchase/stop', { method: 'POST', body: {} })
          .then(function (r) { toast(r.worksUntil ? 'Stopped · Purchase works until ' + day(r.worksUntil) + '. Nothing more is charged.' : 'Stopped · Purchase is closed. Everything you entered is kept.'); load(); })
          .catch(function (err) { sp2.disabled = false; toast(err.message); });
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
      api('/api/admin/purchase/settings', { method: 'PUT', body: { quoteFrom: f.quoteFrom.value, pastorFrom: f.pastorFrom.value, councilFrom: f.councilFrom.value, tolerancePct: f.tolerancePct.value, budgetBlock: f.budgetBlock.value === 'true' } })
        .then(function () { toast('Amounts saved'); load(); }).catch(function (err) { busy(b, false); var box = $('.cal-error', f); box.hidden = false; box.textContent = err.message; });
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-pu-open],[data-pu-supplier],[data-pu-standing],[data-pu-contract]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpayPurchase = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
