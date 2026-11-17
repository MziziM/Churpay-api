/* Search (the command palette) and CHUR AI for the owner, support and sales portals — the admin beta's two tools,
   with the same markup and classes (admin/beta.html), fed from what each portal has loaded (window.betaLive).
   The sunset rail's search and sparkle buttons reach these through #portalSearchBtn and #churAiLauncher. */
(function () {
  'use strict';
  var portal = (window.BETA_SUNSET && window.BETA_SUNSET.portal) || 'super';
  var TOKEN_KEY = 'churpay.super.token';
  function make(tag, cls, text) { var n = document.createElement(tag); if (cls) n.className = cls; if (typeof text !== 'undefined' && text !== null) n.textContent = String(text); return n; }
  function live() { return window.betaLive || {}; }
  function arr(v) { return Array.isArray(v) ? v : []; }
  function money(v) { var n = Number(v) || 0; return 'R' + Math.round(n).toLocaleString('en-ZA').replace(/,/g, ' '); }
  function token() { try { return localStorage.getItem(TOKEN_KEY) || ''; } catch (_e) { return ''; } }
  function goTo(tab, section) { var a = make('a'); a.setAttribute('data-go-panel', tab); a.setAttribute('data-go-section', section || ''); a.hidden = true; document.body.appendChild(a); a.click(); a.remove(); }
  function clickId(id, delay) { window.setTimeout(function () { var b = document.getElementById(id); if (b) b.click(); }, delay || 120); }
  function tap(attr, value, delay) { window.setTimeout(function () { var b = document.querySelector('[' + attr + '="' + value + '"]'); if (b) { b.click(); return; } var t = make('button'); t.type = 'button'; t.setAttribute(attr, value); t.hidden = true; document.body.appendChild(t); t.click(); t.remove(); }, delay || 120); }

  /* ---------- what each portal can search and open ---------- */
  var PAGES = {
    super: [['pulse', '', 'Pulse', 'Platform health'], ['finance', 'Income', 'Finance · Income', 'Fees and gross'], ['money', 'Payouts', 'Money · Payouts', 'What is due to churches'], ['money', 'Transactions', 'Money · Transactions', 'Every payment'], ['money', 'Funds', 'Money · Funds', 'Funds across churches'], ['churches', 'Directory', 'Churches · Directory', 'Every church'], ['churches', 'Onboarding', 'Churches · Onboarding', 'FICA review queue'], ['churches', 'Members', 'Churches · Members', 'People across churches'], ['growth', 'Analytics', 'Growth · Analytics', 'Site traffic'], ['crm', '', 'CRM', 'Sales pipeline'], ['growth', 'Marketplace', 'Growth · Marketplace', 'Church jobs'], ['growth', 'Projects', 'Growth · Projects', 'Project reviews'], ['admin', 'Settings', 'Admin · Settings', 'Plans, providers, legal'], ['admin', 'Audit', 'Admin · Audit', 'Every owner and support action'], ['admin', 'Support', 'Admin · Support', 'Support queue'], ['admin', 'Alerts', 'Admin · Alerts', 'Everything that needs someone']],
    support: [['queue', 'Open', 'Queue · Open', 'Open tickets'], ['queue', 'Mine', 'Queue · Mine', 'Assigned to me'], ['queue', 'Resolved', 'Queue · Resolved', 'Closed tickets'], ['church360', 'Overview', 'Church 360', 'One church, everything support may see'], ['onboarding', 'Pending', 'Onboarding review', 'FICA documents waiting'], ['onboarding', 'Needs info', 'Onboarding · Needs info', 'Waiting on the church'], ['notes', '', 'Notes', 'Per-church timeline']],
    sales: [['pipeline', '', 'Pipeline', 'Your leads'], ['commission', '', 'Commission', 'What you have earned'], ['account', '', 'Account', 'Your sign-in and link']]
  };
  var ACTIONS = {
    super: [['Add church', 'Create a church record', 'churches', 'Directory', 'suNewChurchBtn', 'ti-building-church'], ['Add ticket', 'Open a support ticket', 'admin', 'Support', 'suNewSupportTicketBtn', 'ti-inbox'], ['Add lead', 'A church you are speaking to', 'crm', '', null, 'ti-address-book']],
    support: [['Add ticket', 'Open a support ticket', 'queue', 'Open', 'spNewTicketBtn', 'ti-inbox']],
    sales: [['Add lead', 'A church you are speaking to', 'pipeline', '', null, 'ti-address-book']]
  };
  function churchItems(rows, open) {
    return arr(rows).slice(0, 60).map(function (c) { return { type: 'Church', icon: 'ti ti-building-church', title: c.name || 'Church', detail: [c.joinCode, c.city, c.platformFeeTierLabel || c.platformFeeTier].filter(Boolean).join(' · ') || 'Church', run: function () { open(c); } }; });
  }
  function ticketItems(rows, tab, sub) {
    return arr(rows).slice(0, 40).map(function (t) { return { type: 'Ticket', icon: 'ti ti-inbox', title: (t.churchName || 'General') + ' · ' + (t.subject || 'ticket'), detail: [t.status, t.priority, t.assigneeEmail].filter(Boolean).join(' · ').toLowerCase() || 'Support ticket', run: function () { goTo(tab, sub); } }; });
  }
  function onboardingItems(rows, tab, sub) {
    return arr(rows).slice(0, 40).map(function (r) { return { type: 'Onboarding', icon: 'ti ti-file-certificate', title: r.churchName || r.church_name || 'Church', detail: [r.adminFullName || r.admin_full_name, r.verificationStatus || r.status].filter(Boolean).join(' · ') || 'Onboarding request', run: function () { goTo(tab, sub); } }; });
  }
  function leadItems(rows, tab, sub) {
    return arr(rows).slice(0, 60).map(function (l) { return { type: 'Lead', icon: 'ti ti-address-book', title: l.churchName || 'Lead', detail: [l.contactName, l.status && l.status.label, l.ownerName].filter(Boolean).join(' · ') || 'Lead', run: function () { goTo(tab, sub); tap('data-lead-id', l.id, 900); } }; });
  }
  function buildItems() {
    var l = live(); var items = [];
    (ACTIONS[portal] || []).forEach(function (a) { items.push({ type: 'Action', icon: 'ti ' + a[5], title: a[0], detail: a[1], run: function () { goTo(a[2], a[3]); if (a[4]) clickId(a[4], 400); else window.setTimeout(function () { var b = Array.prototype.slice.call(document.querySelectorAll('.sales-crm .page-head-actions .btn')).filter(function (x) { return /Add lead/.test(x.textContent); })[0]; if (b) b.click(); }, 900); } }); });
    (PAGES[portal] || []).forEach(function (p) { items.push({ type: 'Page', icon: 'ti ti-layout-grid', title: p[2], detail: p[3], run: function () { goTo(p[0], p[1]); } }); });
    if (portal === 'super') {
      items = items.concat(churchItems(l.churches && l.churches.churches, function (c) { tap('data-super-open-church', c.id, 50); }));
      items = items.concat(onboardingItems(l.onboarding && l.onboarding.requests, 'churches', 'Onboarding'));
      items = items.concat(ticketItems(l.tickets && l.tickets.tickets, 'admin', 'Support'));
      items = items.concat(leadItems(l.salesLeads && l.salesLeads.leads, 'crm', ''));
    } else if (portal === 'support') {
      items = items.concat(churchItems(l.churches && l.churches.churches, function (c) { goTo('church360', 'Overview'); window.setTimeout(function () { var s = document.getElementById('spChurchSelect'); if (s) { s.value = c.id; s.dispatchEvent(new Event('change', { bubbles: true })); } }, 200); }));
      items = items.concat(onboardingItems(l.onboarding, 'onboarding', 'Pending'));
      items = items.concat(ticketItems(l.tickets, 'queue', 'Open'));
    } else if (portal === 'sales') {
      items = items.concat(leadItems(l.salesLeads && l.salesLeads.leads, 'pipeline', ''));
    }
    items.push({ type: 'Action', icon: 'ti ti-refresh', title: 'Refresh live data', detail: 'Load the feeds again', run: function () { clickId('betaRefreshBtn', 0); } });
    return items;
  }

  /* ---------- the palette (admin/beta-app.js commandPalette, same markup) ---------- */
  var state = { items: [], visible: [], activeIndex: 0 };
  function ensurePalette() {
    if (document.getElementById('commandPaletteBackdrop')) return;
    var backdrop = make('div', 'command-palette-backdrop'); backdrop.id = 'commandPaletteBackdrop'; backdrop.hidden = true;
    backdrop.innerHTML = '<div class="command-palette" role="dialog" aria-modal="true" aria-labelledby="commandPaletteTitle"><div class="command-palette__field"><i class="ti ti-search" aria-hidden="true"></i><input id="commandPaletteInput" type="search" autocomplete="off" placeholder="' + (portal === 'sales' ? 'Search your leads and pages…' : 'Search churches, tickets, leads, pages…') + '" aria-label="Search this portal" /><kbd>Esc</kbd></div><div id="commandPaletteList" class="command-results" role="listbox" aria-labelledby="commandPaletteTitle"></div><span id="commandPaletteTitle" hidden>Search</span></div>';
    document.body.appendChild(backdrop);
    var input = document.getElementById('commandPaletteInput');
    input.addEventListener('input', function (ev) { state.activeIndex = 0; render(ev.target.value); });
    input.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape') { ev.preventDefault(); closePalette(); return; }
      if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') { ev.preventDefault(); var max = state.visible.length; if (!max) return; state.activeIndex = ev.key === 'ArrowDown' ? (state.activeIndex + 1) % max : (state.activeIndex - 1 + max) % max; render(input.value); return; }
      if (ev.key === 'Enter') { ev.preventDefault(); run(state.visible[state.activeIndex]); }
    });
    document.getElementById('commandPaletteList').addEventListener('click', function (ev) { var row = ev.target.closest('[data-command-index]'); if (row) run(state.visible[Number(row.getAttribute('data-command-index'))]); });
    backdrop.addEventListener('click', function (ev) { if (ev.target === backdrop) closePalette(); });
  }
  function matches(item, q) { if (!q) return true; return [item.type, item.title, item.detail].join(' ').toLowerCase().indexOf(q) >= 0; }
  function render(query) {
    var list = document.getElementById('commandPaletteList'); if (!list) return;
    state.items = buildItems(); var q = String(query || '').trim().toLowerCase();
    state.visible = state.items.filter(function (i) { return matches(i, q); }).slice(0, 12);
    if (state.activeIndex >= state.visible.length) state.activeIndex = 0;
    while (list.firstChild) list.removeChild(list.firstChild);
    if (!state.visible.length) { list.appendChild(make('div', 'command-empty', 'Nothing here matches.')); return; }
    state.visible.forEach(function (item, index) {
      var row = make('button', 'command-result' + (index === state.activeIndex ? ' is-active' : '')); row.type = 'button'; row.setAttribute('data-command-index', String(index)); row.setAttribute('role', 'option'); row.setAttribute('aria-selected', index === state.activeIndex ? 'true' : 'false');
      var ic = make('span', 'ic'); ic.appendChild(make('i', item.icon || 'ti ti-search')); row.appendChild(ic);
      var text = make('div'); text.appendChild(make('b', '', item.title)); text.appendChild(make('span', '', item.detail || 'Open')); row.appendChild(text);
      row.appendChild(make('em', '', item.type || 'Go')); list.appendChild(row);
    });
  }
  function openPalette(seed) {
    ensurePalette(); closeChurAi();
    var backdrop = document.getElementById('commandPaletteBackdrop'), input = document.getElementById('commandPaletteInput');
    backdrop.hidden = false; document.body.classList.add('command-palette-open'); state.activeIndex = 0;
    input.value = seed || ''; render(input.value); window.setTimeout(function () { input.focus(); input.select(); }, 30);
  }
  function closePalette() { var b = document.getElementById('commandPaletteBackdrop'); if (b) b.hidden = true; document.body.classList.remove('command-palette-open'); }
  function run(item) { if (!item) return; closePalette(); try { item.run(); } catch (err) { if (window.console) console.warn('palette', err); } }

  /* ---------- CHUR AI (admin/beta-app.js churAi, same markup) ---------- */
  var ai = { messages: [], loading: false, lastFocus: null };
  var PROMPTS = {
    super: [['Which churches need attention this week?', 'Needs attention'], ["Summarise this month's platform income and payouts.", 'Summarise money'], ['How is the sales pipeline looking?', 'Pipeline check']],
    support: [['Which open tickets should I take first?', 'Prioritise tickets'], ['What is waiting in the FICA queue?', 'FICA queue'], ['Draft a short reply to a church whose payout is late.', 'Draft a reply']],
    sales: [['Which of my leads should I call today?', 'Who to call'], ['Summarise my pipeline and what is stuck.', 'Pipeline summary'], ['Draft a WhatsApp to a pastor who missed our demo.', 'Draft a WhatsApp']]
  };
  var WELCOME = { super: 'Ask about churches, payouts, platform income, onboarding, support or the pipeline, from the data this portal has loaded.', support: 'Ask about the queue, a church, or the FICA reviews, from the data this portal has loaded.', sales: 'Ask about your leads, next steps and commission, from the data this workspace has loaded.' };
  function ensureChurAi() {
    if (document.getElementById('churAiDrawer')) return;
    if (!document.getElementById('churAiLauncher')) { var launcher = make('button', 'chur-ai-launcher'); launcher.id = 'churAiLauncher'; launcher.type = 'button'; launcher.hidden = true; launcher.setAttribute('aria-haspopup', 'dialog'); document.body.appendChild(launcher); launcher.addEventListener('click', openChurAi); }
    var backdrop = make('div', 'chur-ai-backdrop'); backdrop.id = 'churAiBackdrop'; backdrop.setAttribute('aria-hidden', 'true'); backdrop.addEventListener('click', closeChurAi); document.body.appendChild(backdrop);
    var drawer = make('aside', 'chur-ai-drawer'); drawer.id = 'churAiDrawer'; drawer.setAttribute('role', 'dialog'); drawer.setAttribute('aria-modal', 'true'); drawer.setAttribute('aria-labelledby', 'churAiTitle'); drawer.setAttribute('aria-hidden', 'true');
    drawer.innerHTML = '<header class="chur-ai-head"><span class="chur-ai-head__mark"><i class="ti ti-sparkles" aria-hidden="true"></i></span><div class="chur-ai-head__copy"><h2 id="churAiTitle">CHUR AI</h2><p>Read-only assistant · powered by Luna</p></div><button id="churAiClose" class="chur-ai-close" type="button" aria-label="Close CHUR AI"><i class="ti ti-x" aria-hidden="true"></i></button></header><div id="churAiThread" class="chur-ai-thread" aria-live="polite"><div class="chur-ai-welcome"><svg class="chur-ai-welcome__illo" viewBox="0 0 64 60" aria-hidden="true"><use href="#ob-ask"></use></svg><div class="chur-ai-welcome__copy"><h3>What needs your attention?</h3><p></p></div></div><div id="churAiPrompts" class="chur-ai-prompts"></div><div id="churAiMessages"></div></div><form id="churAiForm" class="chur-ai-composer"><div class="chur-ai-composer__row"><textarea id="churAiInput" rows="1" maxlength="800" placeholder="Ask CHUR AI…" aria-label="Ask CHUR AI"></textarea><button id="churAiSend" type="submit" aria-label="Send question">Ask <i class="ti ti-arrow-up" aria-hidden="true"></i></button></div><small class="chur-ai-disclaimer">CHUR AI can make mistakes. Review money and people decisions.</small></form>';
    document.body.appendChild(drawer);
    drawer.querySelector('.chur-ai-welcome p').textContent = WELCOME[portal] || WELCOME.super;
    var prompts = document.getElementById('churAiPrompts');
    (PROMPTS[portal] || PROMPTS.super).forEach(function (p) { var b = make('button', '', p[1]); b.type = 'button'; b.setAttribute('data-chur-ai-prompt', p[0]); b.addEventListener('click', function () { ask(p[0]); }); prompts.appendChild(b); });
    document.getElementById('churAiClose').addEventListener('click', closeChurAi);
    document.getElementById('churAiForm').addEventListener('submit', function (ev) { ev.preventDefault(); ask(document.getElementById('churAiInput').value); });
    var input = document.getElementById('churAiInput');
    input.addEventListener('keydown', function (ev) { if (ev.key === 'Enter' && !ev.shiftKey) { ev.preventDefault(); ask(input.value); } });
    input.addEventListener('input', function () { input.style.height = ''; input.style.height = Math.min(118, input.scrollHeight) + 'px'; });
  }
  // on Finance the suggestions are about the company's money
  var FINANCE_PROMPTS = [['Why did costs change this month, and by how much?', 'Costs this month'], ['When is cash at its lowest in the next six months, and why?', 'Cash ahead'], ['What needs a look in Finance, and what should I do about each?', 'Needs a look']];
  function paintPrompts() {
    var prompts = document.getElementById('churAiPrompts'); if (!prompts || ai.messages.length) return;
    var active = document.querySelector('.panel.active'); var onFinance = portal === 'super' && active && active.getAttribute('data-panel') === 'finance' && window.ChurpayFinance && window.ChurpayFinance.snapshot && window.ChurpayFinance.snapshot();
    var list = onFinance ? FINANCE_PROMPTS : (PROMPTS[portal] || PROMPTS.super);
    while (prompts.firstChild) prompts.removeChild(prompts.firstChild);
    list.forEach(function (p) { var b = make('button', '', p[1]); b.type = 'button'; b.setAttribute('data-chur-ai-prompt', p[0]); b.addEventListener('click', function () { ask(p[0]); }); prompts.appendChild(b); });
  }
  function openChurAi() { ensureChurAi(); closePalette(); paintPrompts(); ai.lastFocus = document.activeElement; var d = document.getElementById('churAiDrawer'), b = document.getElementById('churAiBackdrop'); d.classList.add('open'); d.setAttribute('aria-hidden', 'false'); b.classList.add('open'); b.setAttribute('aria-hidden', 'false'); window.setTimeout(function () { var i = document.getElementById('churAiInput'); if (i) i.focus(); }, 180); }
  function closeChurAi() { var d = document.getElementById('churAiDrawer'), b = document.getElementById('churAiBackdrop'); if (d) { d.classList.remove('open'); d.setAttribute('aria-hidden', 'true'); } if (b) { b.classList.remove('open'); b.setAttribute('aria-hidden', 'true'); } if (ai.lastFocus && ai.lastFocus.focus) { try { ai.lastFocus.focus(); } catch (_e) {} } }
  function scrollThread() { var t = document.getElementById('churAiThread'); if (t) t.scrollTop = t.scrollHeight; }
  function message(role, text, meta) { var list = document.getElementById('churAiMessages'); var item = make('div', 'chur-ai-message ' + (role === 'user' ? 'user' : 'assistant')); item.appendChild(make('span', 'chur-ai-message__label', role === 'user' ? 'You' : 'CHUR AI')); item.appendChild(make('div', 'chur-ai-message__body', String(text || ''))); if (meta) item.appendChild(make('span', 'chur-ai-message__meta', meta)); list.appendChild(item); scrollThread(); return item; }
  function thinking() { var list = document.getElementById('churAiMessages'); var item = make('div', 'chur-ai-message assistant'); item.id = 'churAiThinking'; item.appendChild(make('span', 'chur-ai-message__label', 'CHUR AI')); var body = make('div', 'chur-ai-message__body'); var dots = make('span', 'chur-ai-thinking'); dots.setAttribute('aria-label', 'CHUR AI is thinking'); dots.appendChild(make('i')); dots.appendChild(make('i')); dots.appendChild(make('i')); body.appendChild(dots); item.appendChild(body); list.appendChild(item); scrollThread(); return item; }

  // the snapshot: figures and short rows, never documents, tokens or hashes
  function brief(rows, pick) { return arr(rows).slice(0, 20).map(pick); }
  function context() {
    var l = live(); var active = document.querySelector('.panel.active'); var s = (l.summary && l.summary.summary) || {};
    var base = { generatedAt: new Date().toISOString(), portal: portal, currentWorkspace: { panel: active ? active.getAttribute('data-panel') : '', section: (active && (active.querySelector('.section-tabs button.active') || {}).textContent || '').trim() } };
    // the company's own money (founder 2026-11-17: 'add ai on my finance'): Finance's figures, first so they are never cut off
    if (portal === 'super' && window.ChurpayFinance && window.ChurpayFinance.snapshot) { try { var fin = window.ChurpayFinance.snapshot(); if (fin) base.finance = fin; } catch (_e) {} }
    if (portal === 'super') return Object.assign(base, {
      platform: { activeChurches: s.activeChurches, totalProcessed: s.totalProcessed, monthTotal: s.monthTotal, monthFeeTotal: s.monthFeeTotal, totalFeesCollected: s.totalFeesCollected, payoutsDue: s.providerPayoutNetPayable, failedPayments: s.failedPayments, activeSubscriptions: s.activeSubscriptions, trialingSubscriptions: s.trialingSubscriptions, pastDueSubscriptions: s.pastDueSubscriptions, projectedMrr: s.projectedMrr, onboardingPending: s.onboardingPending },
      churches: brief(l.churches && l.churches.churches, function (c) { return { name: c.name, city: c.city, plan: c.platformFeeTierLabel || c.platformFeeTier, subscription: c.operationsSubscriptionStatus, active: c.active !== false, joined: c.createdAt }; }),
      payouts: brief(l.payouts && l.payouts.payouts, function (p) { return { church: p.churchName, status: p.status, net: p.netToChurchAmount, when: p.settlementDate || p.initiatedAt }; }),
      anomalies: brief(l.fn && l.fn.flattenAnomalies ? l.fn.flattenAnomalies(l.anomalies) : [], function (a) { return { church: a.churchName, issue: a._issue, reason: a.reason || a.failureReason }; }),
      onboarding: brief(l.onboarding && l.onboarding.requests, function (r) { return { church: r.churchName, status: r.verificationStatus || r.status, since: r.createdAt }; }),
      tickets: brief(l.tickets && l.tickets.tickets, function (t) { return { church: t.churchName, subject: t.subject, status: t.status, priority: t.priority, assignee: t.assigneeEmail, since: t.createdAt }; }),
      pipeline: { counts: (l.salesLeads && l.salesLeads.counts) || {}, leads: brief(l.salesLeads && l.salesLeads.leads, function (x) { return { church: x.churchName, stage: x.stage, status: x.status && x.status.label, nextStep: x.nextStep, nextStepAt: x.nextStepAt, owner: x.ownerName }; }) },
      recentPayments: brief(l.transactions && l.transactions.transactions, function (t) { return { church: t.churchName, amount: t.amount, status: t.status, provider: t.provider, when: t.createdAt }; })
    });
    if (portal === 'support') return Object.assign(base, {
      churches: brief(l.churches && l.churches.churches, function (c) { return { name: c.name, city: c.city, plan: c.platformFeeTierLabel || c.platformFeeTier, active: c.active !== false }; }),
      tickets: brief(l.tickets, function (t) { return { church: t.churchName, subject: t.subject, status: t.status, priority: t.priority, assignee: t.assigneeEmail, since: t.createdAt }; }),
      onboarding: brief(l.onboarding, function (r) { return { church: r.churchName, status: r.verificationStatus || r.status, since: r.createdAt }; }),
      anomalies: brief(l.anomalies, function (a) { return { church: a.churchName, issue: a._issue, reason: a.reason || a.failureReason }; }),
      church360: l.church360 ? { church: (l.church360.detail && l.church360.detail.church && l.church360.detail.church.name) || '', members: l.church360.memberCount, recentGifts: brief(l.church360.transactions, function (t) { return { amount: t.amount, status: t.status, fund: t.fundName, when: t.createdAt }; }), payouts: brief(l.church360.payouts, function (p) { return { status: p.status, net: p.netToChurchAmount, when: p.settlementDate || p.initiatedAt }; }) } : null
    });
    return Object.assign(base, { pipeline: { counts: (l.salesLeads && l.salesLeads.counts) || {}, leads: brief(l.salesLeads && l.salesLeads.leads, function (x) { return { church: x.churchName, contact: x.contactName, stage: x.stage, status: x.status && x.status.label, nextStep: x.nextStep, nextStepAt: x.nextStepAt, source: x.source }; }) }, commission: l.commission || null });
  }
  function ask(question) {
    question = String(question || '').trim().slice(0, 800); if (question.length < 2 || ai.loading) return;
    var history = ai.messages.slice(-6); ai.messages.push({ role: 'user', text: question }); message('user', question);
    var input = document.getElementById('churAiInput'), send = document.getElementById('churAiSend'), prompts = document.getElementById('churAiPrompts');
    if (input) { input.value = ''; input.style.height = ''; } if (prompts) prompts.hidden = true;
    ai.loading = true; if (send) send.disabled = true; var wait = thinking();
    var controller = typeof AbortController !== 'undefined' ? new AbortController() : null; var timer = controller ? window.setTimeout(function () { controller.abort(); }, 35000) : null;
    fetch('/api/super/ai/ask', { method: 'POST', headers: { Authorization: 'Bearer ' + token(), 'Content-Type': 'application/json' }, credentials: 'same-origin', signal: controller ? controller.signal : undefined, body: JSON.stringify({ question: question, history: history, context: context() }) })
      .then(function (res) { return res.text().then(function (t) { var json = null; try { json = t ? JSON.parse(t) : null; } catch (_e) {} if (!res.ok) throw new Error((json && json.error) || 'CHUR AI could not answer right now.'); return json || {}; }); })
      .then(function (result) { if (wait) wait.remove(); var answer = String(result.answer || '').trim() || 'I could not produce an answer from the available portal data.'; ai.messages.push({ role: 'assistant', text: answer }); var tokens = Number(result.usage && result.usage.totalTokens || 0); message('assistant', answer, tokens ? 'Luna · ' + tokens.toLocaleString('en-ZA') + ' tokens' : 'Luna'); })
      .catch(function (err) { if (wait) wait.remove(); message('assistant', err && err.name === 'AbortError' ? 'CHUR AI took too long to respond.' : (err && err.message) || 'CHUR AI could not answer right now.', 'Not sent'); })
      .then(function () { if (timer) window.clearTimeout(timer); ai.loading = false; if (send) send.disabled = false; if (input) input.focus(); });
  }

  /* ---------- wiring: the rail's buttons, the keyboard ---------- */
  function boot() {
    ensurePalette(); ensureChurAi();
    // the sunset rail's search presses #portalSearchBtn; on these portals that button used to re-run the feeds
    document.addEventListener('click', function (ev) { var b = ev.target.closest('#portalSearchBtn'); if (!b) return; ev.stopImmediatePropagation(); ev.preventDefault(); openPalette(''); }, true);
    if (!document.getElementById('portalSearchBtn')) { var sb = make('button'); sb.id = 'portalSearchBtn'; sb.type = 'button'; sb.hidden = true; document.body.appendChild(sb); }
    document.addEventListener('keydown', function (ev) {
      if ((ev.metaKey || ev.ctrlKey) && String(ev.key || '').toLowerCase() === 'k') { ev.preventDefault(); openPalette(''); return; }
      if (ev.key === 'Escape') { if (document.body.classList.contains('command-palette-open')) { closePalette(); } else { var d = document.getElementById('churAiDrawer'); if (d && d.classList.contains('open')) closeChurAi(); } }
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.PortalTools = { openPalette: openPalette, openChurAi: openChurAi };
})();
