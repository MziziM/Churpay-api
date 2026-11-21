/* beta-sunset.js — the locked admin portal (admin/nexa/{home,finance,people,life,forms,admin}-sunset.html, 2026-09-11)
   built onto the beta. It never touches data calls: it reads window.betaLive (exposed by beta.html), builds the
   Nova rail + pill tab bar + sunset hero + pill sub-nav, and draws the locked overview cards for each tab. */
(function () {
  var cfg = window.BETA_SUNSET || { portal: 'admin' };
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html?v=20261111so';
  var TAB_BY_PANEL = { home: 'home', giving: 'finance', people: 'people', life: 'life', forms: 'forms', admin: 'admin' };
  var IS_ADMIN = (cfg.portal || 'admin') === 'admin';
  // owner, support, sales and team portals carry one set of buttons and tables (beta-sunset.css 'portal-staff')
  try { document.documentElement.classList.add(IS_ADMIN ? 'portal-church' : 'portal-staff'); } catch (_e) {}
  // super and support betas share the shell; their heroes are fixed copy (their data lives in their own engines)
  var STATIC_HERO = {
    super: {
      pulse: { il: 'il-hero', vb: '0 0 392 190', h1: 'Pulse', p: 'Platform health · churches, payouts, income, alerts', ob: 'ob-church', b: 'Payout run', s: 'Review anomalies before the batch goes.', chip: 'Payouts', go: ['money', ''] },
      money: { il: 'il-give', vb: '0 0 160 150', h1: 'Money', p: 'Income, payouts, transactions, funds', ob: 'ob-coins', b: 'Payout batch', s: 'Held churches need an owner before the run.', chip: 'Review batch', go: ['money', ''] },
      churches: { il: 'il-sunday', vb: '0 0 392 150', h1: 'Churches', p: 'Directory, onboarding, members', ob: 'ob-church', b: 'Onboarding', s: 'FICA documents waiting for review.', chip: 'Review queue', go: ['churches', ''] },
      crm: { il: 'il-greeter', vb: '0 0 150 104', h1: 'CRM', p: 'Leads, demos, follow-ups and commission', ob: 'ob-people', b: 'Pipeline', s: 'Demo bookings from the website and the reps.', chip: 'Add lead', act: '#suSalesCrm [data-crm="add"]', go: ['crm', ''] },
      growth: { il: 'il-growth', vb: '0 0 150 104', h1: 'Growth', p: 'Analytics, marketplace, projects', ob: 'ob-globe', b: 'Marketplace', s: 'Church jobs and projects waiting for review.', chip: 'Open marketplace', go: ['growth', 'Marketplace'] },
      hr: { il: 'il-builder', vb: '0 0 150 104', h1: 'HR', p: 'Churpay’s own team: people, pay runs and payslips', ob: 'ob-people', b: 'Your team', s: 'Salaries, reps’ commission and payslips, paid from one run a month.', chip: 'Add team member', act: '#suHrTeam [data-tp="add"]', go: ['hr', ''] },
      company: { il: 'il-notes', vb: '0 0 150 104', h1: 'Company', p: 'Who Churpay is, and what a registered company must have in place', ob: 'ob-cert', b: 'Mission, vision and values', s: 'The company record, policies the team accepts, goals, owners and the board.', chip: '', go: ['company', ''] },
      board: { il: 'il-growth', vb: '0 0 150 104', h1: 'Board', p: 'The numbers a CEO watches and an investor asks for', ob: 'ob-cert', b: 'Scorecard', s: 'MRR, paying churches, giving processed, churn, CAC, LTV, margin and runway, against your targets.', chip: 'Investor update', go: ['board', 'Investor update'] },
      finance: { il: 'il-counter', vb: '0 0 150 104', h1: 'Finance', p: 'Income, costs, cash and the plan investors see', ob: 'ob-bank', b: 'Cash and runway', s: 'Your bank balance, plus every month’s profit and money in since.', chip: 'Add a cost', act: '#suFinOverview [data-fin="add"]', go: ['finance', ''] },
      admin: { il: 'il-keys', vb: '0 0 150 104', h1: 'Admin', p: 'Settings, audit, support', ob: 'ob-cert', b: 'Audit', s: 'Every owner and support action, today.', chip: 'Open audit', go: ['admin', ''] }
    },
    support: {
      queue: { il: 'il-support', vb: '0 0 150 104', h1: 'Support queue', p: 'Open issues across churches', ob: 'ob-gift', b: 'Oldest open', s: 'Escalations go to the owner.', chip: 'Open queue', go: ['queue', ''] },
      church360: { il: 'il-sunday', vb: '0 0 392 150', h1: 'Church 360', p: 'One church, everything support may see and do', ob: 'ob-church', b: 'Actions', s: 'Resend receipt, resend statement, nudge onboarding, resend verification.', chip: '', go: ['church360', ''] },
      onboarding: { il: 'il-builder', vb: '0 0 150 104', h1: 'Onboarding review', p: 'FICA documents waiting', ob: 'ob-cert', b: 'Queue', s: 'Approve, or request a resubmission with a reason.', chip: 'Pending', go: ['onboarding', ''] },
      notes: { il: 'il-notes', vb: '0 0 150 104', h1: 'Notes', p: 'Per-church timeline', ob: 'ob-more', b: 'Latest', s: 'What the last person on the case wrote.', chip: '', go: ['notes', ''] }
    },
    // a sales rep's workspace (super/sales-beta.html): the Growth › CRM pipeline and their own sign-in, nothing else
    sales: {
      pipeline: { il: 'il-growth', vb: '0 0 150 104', h1: 'Pipeline', p: 'Your churches, from the first call to live on Churpay', ob: 'ob-cal', b: 'This week', s: 'Steps that are due and demos that are booked.', chip: '', go: ['pipeline', ''] },
      found: { il: 'il-notes', vb: '0 0 150 104', h1: 'Found', p: 'Churches from your screenshots and searches, waiting to be checked', ob: 'ob-church', b: 'Check, then move', s: 'Fix anything read wrongly, then move each church to your pipeline.', chip: '', go: ['found', ''] },
      commission: { il: 'il-give', vb: '0 0 160 150', h1: 'Commission', p: 'A flat amount per church, earned when its first paid invoice clears', ob: 'ob-coins', b: 'Month by month', s: 'A month is paid after it ends, so a payment on the last day is not missed.', chip: '', go: ['commission', ''] },
      // reps' demo: every tab opens with its header card (Hours, Demo done and Card giving prices had none)
      hours: { il: 'il-builder', vb: '0 0 150 104', h1: 'Hours', p: '', ob: 'ob-clock', b: '', s: '', chip: '', go: ['hours', ''] },
      demodone: { il: 'il-notes', vb: '0 0 150 104', h1: 'Demo done', p: '', ob: 'ob-laptop', b: '', s: '', chip: '', go: ['demodone', ''] },
      cardgiving: { il: 'il-give', vb: '0 0 160 150', h1: 'Card giving prices', p: '', ob: 'ob-machine', b: '', s: '', chip: '', go: ['cardgiving', ''] },
      me: { il: 'il-camper', vb: '0 0 150 104', h1: 'Claims and leave', p: 'Money you spent for Churpay, and time off', ob: 'ob-coins', b: 'Paid back with your pay', s: 'Send a claim with a photo of the slip; approved claims come with your next pay.', chip: '', go: ['me', ''] },
      account: { il: 'il-keys', vb: '0 0 150 104', h1: 'Account', p: 'Your sign-in', ob: 'ob-cert', b: 'Password', s: 'Replace a temporary password with your own.', chip: '', go: ['account', ''] }
    },
    // Churpay's own staff (super/team-beta.html, 2026-10-08): the accountant reads Finance, HR runs HR, the standby
    // person watches Today and the alerts. Each sees only their own tabs.
    team: {
      today: { il: 'il-sunday', vb: '0 0 392 150', h1: 'Today', p: 'What is waiting across Churpay', ob: 'ob-bell', b: 'Late first', s: 'Tell the owner about anything red.', chip: '', go: ['today', ''] },
      alerts: { il: 'il-support', vb: '0 0 150 104', h1: 'Alerts', p: 'Errors the platform noticed', ob: 'ob-gift', b: 'Open', s: 'Most clear by themselves; the morning check looks at them at 06:00.', chip: '', go: ['alerts', ''] },
      finance: { il: 'il-counter', vb: '0 0 150 104', h1: 'Finance', p: 'Churpay\u2019s income, costs and cash', ob: 'ob-coins', b: 'Read only', s: 'The owner adds and changes entries.', chip: '', go: ['finance', ''] },
      hr: { il: 'il-builder', vb: '0 0 150 104', h1: 'HR', p: 'The team, their pay, claims and leave', ob: 'ob-people', b: 'Pay run', s: 'The owner approves the pay run and marks it paid.', chip: '', go: ['hr', ''] },
      account: { il: 'il-keys', vb: '0 0 150 104', h1: 'Account', p: 'Your sign-in', ob: 'ob-cert', b: 'Password', s: 'Replace a temporary password with your own.', chip: '', go: ['account', ''] }
    }
  };

  // Portals other than the church admin one draw their own pages: they register a live hero, an overview per panel,
  // pill counts and which pill is the landing (super/super-sunset.js does). The placing, hiding and re-rendering
  // stay here so every portal behaves the same way.
  var EXT = { hero: null, overviews: {}, subviews: {}, counts: null, firstSection: {}, alerts: null };

  /* ---------- helpers ---------- */
  function $(sel, root) { return (root || document).querySelector(sel); }
  function $$(sel, root) { return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }
  function el(html) { var t = document.createElement('template'); t.innerHTML = html.trim(); return t.content.firstChild; }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function num(v, d) { var n = Number(v); return Number.isFinite(n) ? n : (d || 0); }
  function first(list, d) { for (var i = 0; i < list.length; i++) { var n = Number(list[i]); if (list[i] !== null && list[i] !== undefined && list[i] !== '' && Number.isFinite(n)) return n; } return d || 0; }
  function arr(v) { return Array.isArray(v) ? v : []; }
  function live() { return window.betaLive || {}; }
  function money(v) { var n = num(v); var s = Math.abs(Math.round(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g, ' '); return (n < 0 ? '−' : '') + 'R' + s; }
  function money2(v) { var n = num(v); var p = Math.abs(n).toFixed(2).split('.'); return (n < 0 ? '−' : '') + 'R' + p[0].replace(/\B(?=(\d{3})+(?!\d))/g, ' ') + ',' + p[1]; }
  function pct(a, b) { return b > 0 ? Math.round((a / b) * 100) : 0; }
  function initials(name) { var p = String(name || '').trim().split(/\s+/).filter(Boolean); return ((p[0] || 'N')[0] + (p.length > 1 ? p[p.length - 1][0] : '')).toUpperCase(); }
  function shortName(name) { var p = String(name || '').trim().split(/\s+/).filter(Boolean); return p.length > 1 ? p[0] + ' ' + p[p.length - 1][0] + '.' : (p[0] || 'Member'); }
  function dt(v) { var d = v ? new Date(v) : null; return d && Number.isFinite(d.getTime()) ? d : null; }
  function dayShort(v) { var d = dt(v); return d ? d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short' }).replace(/,/g, '') : ''; }
  function dayWeek(v) { var d = dt(v); return d ? d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, '') : ''; }
  function hhmm(v) { if (/^\d{1,2}:\d{2}/.test(String(v || ''))) return String(v).slice(0, 5); var d = dt(v); return d ? String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0') : ''; }
  function ago(v) { var d = dt(v); if (!d) return ''; var s = Math.max(0, (Date.now() - d.getTime()) / 1000); if (s < 60) return Math.round(s) + 's ago'; if (s < 3600) return Math.round(s / 60) + 'm ago'; if (s < 86400) return Math.round(s / 3600) + 'h ago'; return Math.round(s / 86400) + 'd ago'; }
  function isoWeek(d) { var t = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())); var day = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - day); var y = new Date(Date.UTC(t.getUTCFullYear(), 0, 1)); return Math.ceil(((t - y) / 86400000 + 1) / 7); }
  function weekRange(d) { var s = new Date(d); s.setDate(s.getDate() - ((s.getDay() + 6) % 7)); var e = new Date(s); e.setDate(s.getDate() + 6); var sm = s.toLocaleDateString('en-ZA', { month: 'short' }); var em = e.toLocaleDateString('en-ZA', { month: 'short' }); return (sm === em ? s.getDate() + ' – ' + e.getDate() + ' ' + em : s.getDate() + ' ' + sm + ' – ' + e.getDate() + ' ' + em) + ' ' + e.getFullYear(); }
  // Giving figures are for the admin, finance and the pastor (founder 2026-11-03); beta-app.js marks the rest .no-money
  function noMoney() { return !!(typeof document !== 'undefined' && document.body && document.body.classList.contains('no-money')); }
  function monthName(d) { return (d || new Date()).toLocaleDateString('en-ZA', { month: 'long' }); }
  // A monthly fund target judged against the month's pace, not the full amount: on the 1st nothing is "behind".
  function targetPace(got, target) {
    if (!(target > 0)) return { kind: 'off', word: 'No target' };
    if (got >= target) return { kind: 'ok', word: 'Reached' };
    var now = new Date(), days = new Date(now.getFullYear(), now.getMonth() + 1, 0).getDate();
    var due = target * (now.getDate() - 1) / days;
    if (got >= due) return { kind: 'ok', word: pct(got, target) + '% · on pace' };
    return got >= due * 0.6 ? { kind: 'wait', word: pct(got, target) + '% · a little behind' } : { kind: 'late', word: 'Behind pace' };
  }
  function svg(id, vb) { return '<svg viewBox="' + (vb || '0 0 64 60') + '" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  // Figures only (founder 2026-11-18: "these bars are not consistent and do we need them", "figures only everywhere in portals where there are bars"): the segmented progress bars are gone from every portal. The figure and the
  // percentage beside each one stay; callers keep calling this, and it draws nothing.
  function bricks() { return ''; }
  // A row's end word is either a status ("Planned", "Not yet") or, on a row you can press, an action ("Connect",
  // "Set up"). Actions are drawn as a button and statuses as plain words, so the two never look alike
  // (founder 2026-09-24: "buttons are text that is highlighted").
  // words that do something (founder 2026-10-21: text buttons become buttons); the rest of a row's words say how things are
  var ROW_ACTION_WORD = /^(Activate|Add|Approve|Ask|Assign|Book|Buy|Call|Change|Check in|Choose|Complete|Confirm|Connect|Contact|Copy|Count|Create|Delete|Download|Edit|Export|Finish|Fix|Follow up|Get|Import|Invite|Mark|Match|Message|Move|Open|Pay|Plan|Preview|Print|Publish|Read again|Reconcile|Record|Remind|Remove|Reply|Request|Resend|Retry|Review|Run|Schedule|See|Send|Set a|Set up|Share|Show|Sign|Start|Support|Try|Update|Upgrade|Upload|Use|Verify|View|Write)\b/;
  var ROW_STATUS_WORD = /^(Pay run|Invite sent|Deposit missing|Request only)$/;
  function isRowAction(word) { var w = String(word || '').trim(); return ROW_ACTION_WORD.test(w) && !ROW_STATUS_WORD.test(w); }
  function rowBtn(kind, word) { return '<em class="rowbtn ' + kind + (/^(Remove|Delete)\b/.test(String(word || '')) ? ' danger' : '') + '">' + esc(word) + '<i class="ti ti-chevron-right"></i></em>'; }
  function rowEnd(kind, word, pressable) {
    if (!kind) return '';
    if (pressable && isRowAction(word)) return rowBtn(kind, word);
    return pressable ? stw(kind, word).replace(/<\/em>$/, '<i class="ti ti-chevron-right nav"></i></em>') : stw(kind, word);
  }
  // A row you can press that ends in a status (new look, portal demo): the status moves into the small line (bold when
  // someone must act) and the row ends in a button named after the page it opens — black when the row needs you.
  var GO_WORD = { giving: 'Finance', people: 'People', life: 'Church Life', forms: 'Forms', admin: 'Admin', home: 'Home' };
  function goWord(attrs) {
    var m = /data-go-section="([^"]+)"/.exec(attrs || ''); if (m && m[1]) return m[1].replace(/&amp;/g, '&');
    var p = /data-go-panel="([^"]+)"/.exec(attrs || ''); return (p && GO_WORD[p[1]]) || 'Open';
  }
  function row(illo, title, meta, kind, word, attrs) {
    var pressable = !!attrs, statusOnly = pressable && kind && word && !isRowAction(word);
    var need = kind === 'wait' || kind === 'late';
    var line = statusOnly ? '<small><em class="stw-in' + (need ? ' need' : '') + '">' + esc(word) + '</em>' + (meta ? ' · ' + esc(meta) : '') + '</small>' : (meta ? '<small>' + esc(meta) + '</small>' : '');
    var end = statusOnly ? '<em class="rowbtn' + (need ? ' solid' : '') + '">' + esc(goWord(attrs)) + '</em>' : rowEnd(kind, word, pressable);
    return '<div' + (pressable ? ' class="act" role="button" tabindex="0"' + attrs : '') + '>' + svg(illo) + '<span><b>' + esc(title) + '</b>' + line + '</span>' + end + '</div>';
  }
  function card(cls, title, sub, body, icon) {
    // go() hands over ' data-go-panel=…' with a leading space; it belongs on the button, not in the icon's class
    var raw = String(icon || '').trim(); var attr = /^data-/.test(raw) ? ' ' + raw : ''; if (attr) icon = '';
    var dest = /data-go-section="([^"]*)"/.exec(attr); var own = /data-word="([^"]*)"/.exec(attr);
    // the corner says where it goes; one with no destination opens this page's records below
    var word = own ? own[1] : dest ? dest[1] : 'See all';
    return '<section class="card ' + (cls || '') + '"><h3>' + esc(title) + '</h3>' + (sub ? '<div class="sub">' + esc(sub) + '</div>' : '') + '<div class="ic"><span class="ic-go"' + attr + '><i class="ti ti-' + (icon || 'arrow-up-right') + '"></i><em class="ic-t">' + esc(word) + '</em></span></div>' + body + '</section>';
  }
  function txKind(tx) {
    var raw = String((tx && (tx.status || tx.refundStatus || tx.refund_status)) || '').toLowerCase();
    // every field, not the first one set: cash recorded in the app has channel "app" and provider "cash", so reading
    // only the first made it a card-style "Received" (founder 2026-09-29)
    var channel = [tx && tx.channel, tx && tx.paymentSource, tx && tx.payment_source, tx && tx.provider].filter(Boolean).join(' ').toLowerCase();
    if (raw.indexOf('refund') >= 0) return { kind: 'late', word: 'Refund · needs you' };
    if (raw.indexOf('fail') >= 0 || raw.indexOf('cancel') >= 0 || raw.indexOf('abandon') >= 0) return { kind: 'late', word: "Didn't go through" };
    // cash promised before the service, not handed in yet
    if (raw.indexOf('prepared') >= 0) return { kind: 'wait', word: 'Prepared' };
    if (raw.indexOf('pending') >= 0 || raw.indexOf('created') >= 0 || raw.indexOf('process') >= 0) return { kind: 'wait', word: 'On its way' };
    if (channel.indexOf('cash') >= 0 || raw.indexOf('recorded') >= 0) {
      var counted = tx && (tx.cashVerifiedByAdmin === true || tx.cashVerifiedAt || tx.cash_verified_at);
      return counted ? { kind: 'ok', word: 'Counted' } : { kind: 'wait', word: 'Recorded' }; // recorded by the giver, not yet in a count
    }
    return { kind: 'ok', word: 'Received' };
  }
  // card gifts: the day WAPPoint paid it to the church, from the nightly WAPPoint check (2026-11-09)
  function paidOutText(t) { return t && t.cardPaidOutOn ? ' \u00b7 paid out ' + dayShort(t.cardPaidOutOn) : ''; }
  function methodName(tx) { if (/card_machine|wappoint/i.test(String((tx && (tx.channel || '')) + ' ' + String((tx && tx.provider) || '')))) return 'Card machine'; var m = String((tx && (tx.method || tx.paymentMethod || tx.channel || tx.provider)) || '').toLowerCase(); if (/card_machine|wappoint/.test(m)) return 'Card machine'; if (/payshap/.test(m)) return 'PayShap'; if (/card/.test(m)) return 'Card'; if (/eft|bank/.test(m)) return 'EFT'; if (/cash/.test(m)) return 'Cash'; if (/debit|recurring/.test(m)) return 'Debit order'; if (/paystack/.test(m)) return 'Paystack'; return m ? m.charAt(0).toUpperCase() + m.slice(1) : 'Online'; }
  /* Same rule as the app's fundIllo (src/components/ui/sunset.js) so a fund is drawn the same in both. Accepts a fund or a name. */
  function fundIllo(fund) { var f = typeof fund === 'string' ? { name: fund } : (fund || {}); if (f.iconId && /^(ob|il)-[a-z-]+$/.test(String(f.iconId))) return String(f.iconId); var code = String(f.code || '').toUpperCase(); if (code === 'TITHE') return 'ob-coins'; if (code === 'OFFERING') return 'ob-gift'; if (code === 'BUILDING') return 'ob-church'; if (code === 'MISSIONS') return 'ob-globe'; var n = String(f.name || '').toLowerCase(); if (/camp|youth/.test(n)) return 'ob-tent'; if (/feed|food|meal/.test(n)) return 'ob-bowl'; if (/mission|outreach/.test(n)) return 'ob-globe'; if (/build|roof|sanctuary/.test(n)) return 'ob-church'; if (/kid|child/.test(n)) return 'ob-people'; if (/shirt|merch/.test(n)) return 'ob-shirt'; if (/thanks|gift|offering/.test(n)) return 'ob-gift'; if (/18a|certificate/.test(n)) return 'ob-cert'; if (/event|conference/.test(n)) return 'ob-cal'; if (/tithe/.test(n)) return 'ob-coins'; return 'ob-more'; }
  function serviceDate(s) { return s && (s.serviceDate || s.startsAt || s.startAt || s.date) || ''; }
  function serviceTime(s) { return hhmm(s && (s.startTime || s.startsAt || s.startAt)) || '09:00'; }
  function servicesUpcoming() { var today = new Date(new Date().toDateString()).getTime(); return arr(live().services).filter(function (s) { var d = dt(serviceDate(s)); return d && d.getTime() >= today; }).sort(function (a, b) { return dt(serviceDate(a)) - dt(serviceDate(b)); }); }
  function churchName() { var l = live(); return (l.church && (l.church.name || l.church.churchName)) || (l.profile && (l.profile.churchName || l.profile.organizationName)) || ''; }
  function churchCity() { var c = live().church || {}; return c.city || c.suburb || c.town || ''; }
  function adminName() { var p = live().profile || {}; return p.usedByName || p.fullName || p.name || ''; }
  function firstName(n) { return String(n || '').trim().split(/\s+/)[0] || ''; }
  function goSection(panelName, label) {
    var panel = $('.panel[data-panel="' + panelName + '"]'); if (!panel) return;
    var btn = $$('.section-tabs button', panel).filter(function (b) { return (b.textContent || '').trim().toLowerCase().indexOf(String(label).toLowerCase()) === 0; })[0];
    if (btn) btn.click();
  }
  function goTab(tab) { var b = $('.nav [data-tab="' + tab + '"]'); if (b) b.click(); }
  function sectionKey(btn) { return btn.getAttribute('data-section') || String((btn.querySelector('.qa-label') || btn).textContent || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, '-'); }
  function sectionKeys(panel) { return $$('.section-tabs button', panel).map(sectionKey); }

  /* ---------- sprite ---------- */
  function injectSprite() {
    if (document.getElementById('sunsetSprite')) return;
    fetch(SPRITE_URL, { cache: 'force-cache' }).then(function (r) { return r.ok ? r.text() : ''; }).then(function (t) {
      if (!t) return; var host = document.createElement('div'); host.id = 'sunsetSprite'; host.innerHTML = t; document.body.insertBefore(host, document.body.firstChild);
    }).catch(function () {});
  }

  /* ---------- shell: rail + main + top bar ---------- */
  function buildShell() {
    if ($('.nova')) return;
    var body = document.body;
    var nova = document.createElement('div'); nova.className = 'nova';
    var rail = el('<aside class="rail" aria-label="Portal">' +
      // every icon carries its word underneath: nothing in the rail needs a hover to explain itself
      '<button type="button" data-rail="search" aria-label="Search"><span class="ri"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="11" cy="11" r="6.5"/><path d="M20 20l-4.2-4.2"/></svg></span><span class="rl">Search</span></button>' +
      '<button type="button" data-rail="bell" aria-label="Notifications"><span class="ri"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15z"/><path d="M10 20.5a2.2 2.2 0 0 0 4 0"/></svg><b hidden></b></span><span class="rl">Alerts</span></button>' +
      '<button type="button" data-rail="ai" aria-label="CHUR AI"><span class="ri"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3v4M12 17v4M3 12h4M17 12h4M6.5 6.5l2.5 2.5M15 15l2.5 2.5M6.5 17.5L9 15M15 9l2.5-2.5"/></svg></span><span class="rl">Ask AI</span></button>' +
      // no Theme button: the demo has none and the lock keeps the portals light (CHURPAY_UI_UX_LOCK.md)
      '<button type="button" data-rail="theme" aria-label="Toggle theme" hidden><span class="ri"></span><span class="rl">Theme</span></button>' +
      '<span class="gap"></span>' +
      '<button type="button" data-rail="signout" aria-label="Sign out"><span class="ri"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M14 4h5v16h-5"/><path d="M10 8l-4 4 4 4M6 12h9"/></svg></span><span class="rl">Sign out</span></button>' +
      '</aside>');
    var main = document.createElement('main'); main.className = 'nv-main';
    while (body.firstChild) main.appendChild(body.firstChild);
    nova.appendChild(rail); nova.appendChild(main); body.appendChild(nova);
    // move fixed chrome (drawers, backdrops, modals) back to body so they stack above the grid
    $$('#churAiBackdrop,#churAiDrawer,#commandPaletteBackdrop,#notificationDigest,.beta-modal-backdrop,.modal-backdrop,.toast,.toast-host', main).forEach(function (n) { body.appendChild(n); });
    body.classList.add('sunset');

    // top bar
    var top = el('<div class="nv-top"></div>');
    var nav = $('#nav');
    var topnav = $('.topnav');
    top.appendChild(el('<a class="nv-wordmark" href="/admin/portal" aria-label="Churpay"><img class="light" src="/assets/brand/churpay-wordmark.png?v=20260912sunset1" alt="Churpay" /><img class="dark" src="/assets/brand/churpay-wordmark-light.png?v=20260912sunset1" alt="Churpay" /></a>'));
    if (nav) top.appendChild(nav);
    top.appendChild(el('<span class="sp"></span>'));
    // branch switcher (branches stage 2): shown when the person can see two or more branches
    if (IS_ADMIN) top.appendChild(el('<select class="chip" data-branch-switch hidden aria-label="Show one branch" title="Show one branch: its giving, spending, people, services and attendance"></select>'));
    top.appendChild(el('<button type="button" class="chip" data-week aria-haspopup="true"><i class="ti ti-calendar"></i> <span data-week-label>' + esc(weekRange(new Date())) + '</span> <i class="ti ti-chevron-down"></i></button>'));
    if (IS_ADMIN) top.appendChild(el('<button type="button" class="chip dark" data-record-giving><i class="ti ti-plus"></i> Record giving</button>'));
    top.appendChild(el('<div class="who"><i data-who-initials>NM</i><div><b data-who-name>Admin</b><span data-who-church>Church</span></div></div>'));
    // Owner, support and sales keep their account menu (sign out) in the classic bar; in the sunset bar it opens
    // from the name, the way the locked pages show one identity block and nothing under the logo.
    var accountMenu = IS_ADMIN ? null : $('.topnav .me-menu');
    if (accountMenu) {
      top.appendChild(accountMenu); accountMenu.classList.add('who-menu'); top.classList.add('has-who-menu');
      var whoBlock = $('.who', top); whoBlock.setAttribute('role', 'button'); whoBlock.setAttribute('tabindex', '0'); whoBlock.setAttribute('aria-label', 'Account menu');
      var openAccount = function (e) { e.stopPropagation(); var b = $('#betaUserMenuBtn'); if (b) b.click(); };
      whoBlock.addEventListener('click', openAccount);
      whoBlock.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); openAccount(e); } });
    }
    // Church admins: the name opens a small account menu with Sign out; on a phone (name hidden) an account button does.
    if (IS_ADMIN) {
      top.classList.add('has-admin-acct');
      top.appendChild(el('<div class="admin-acct"><button type="button" class="admin-acct-btn" aria-label="Account" aria-haspopup="true" aria-expanded="false"><i class="ti ti-user-circle"></i></button>' +
        '<div class="admin-acct-pop" role="menu" hidden><b data-acct-name>Admin</b><span data-acct-church>Church</span>' +
        '<button type="button" role="menuitem" data-admin-guides><i class="ti ti-bulb"></i> Show the guides</button>' +
        '<button type="button" role="menuitem" data-admin-signout><i class="ti ti-logout"></i> Sign out</button></div></div>'));
      var who2 = $('.who', top); who2.setAttribute('role', 'button'); who2.setAttribute('tabindex', '0'); who2.setAttribute('aria-label', 'Account menu'); who2.setAttribute('aria-haspopup', 'true');
      var toggleAcct = function (e) { e.stopPropagation(); var pop = $('.admin-acct-pop', top); var open = pop.hidden; pop.hidden = !open; $('.admin-acct-btn', top).setAttribute('aria-expanded', open ? 'true' : 'false'); };
      who2.addEventListener('click', toggleAcct);
      who2.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggleAcct(e); } });
      $('.admin-acct-btn', top).addEventListener('click', toggleAcct);
      $('[data-admin-signout]', top).addEventListener('click', adminSignOut);
      $('[data-admin-guides]', top).addEventListener('click', function () { var pop = $('.admin-acct-pop', top); if (pop) pop.hidden = true; if (window.BetaGuide) { window.BetaGuide.reset(); window.scrollTo({ top: 0, behavior: 'smooth' }); } });
      document.addEventListener('click', function (e) { var pop = $('.admin-acct-pop', top); if (pop && !pop.hidden && !e.target.closest('.admin-acct')) { pop.hidden = true; $('.admin-acct-btn', top).setAttribute('aria-expanded', 'false'); } });
      document.addEventListener('keydown', function (e) { var pop = $('.admin-acct-pop', top); if (e.key === 'Escape' && pop && !pop.hidden) pop.hidden = true; });
    }
    if (topnav && topnav.parentNode) topnav.parentNode.insertBefore(top, topnav); else main.insertBefore(top, main.firstChild);

    rail.addEventListener('click', function (e) {
      var b = e.target.closest('button'); if (!b) return;
      var k = b.getAttribute('data-rail');
      // the reps' portal (reps' demo): Search finds a church in the pipeline, Alerts opens the CRM's notifications,
      // Ask AI opens the CRM's Ask (shown only when CHUR AI is on)
      if (cfg.portal === 'sales' && (k === 'search' || k === 'bell' || k === 'ai')) {
        if (k === 'search') { goTab('pipeline'); window.setTimeout(function () { var i = $('.sales-crm-card .beta-tools input'); if (i) { i.focus(); i.scrollIntoView({ block: 'center', behavior: 'smooth' }); } }, 150); }
        if (k === 'bell') { var nb = $('.sales-crm-notif-btn'); if (nb) nb.click(); }
        if (k === 'ai') { var ab = $('[data-crm="ask"]'); if (ab) ab.click(); }
        return;
      }
      if (k === 'search') { var s = $('#portalSearchBtn'); if (s) { s.click(); } else { document.dispatchEvent(new KeyboardEvent('keydown', { key: 'k', metaKey: true, ctrlKey: true, bubbles: true })); } }
      if (k === 'bell') {
        var n = $('.topnav [data-action="notifications"]'); if (n) { n.click(); return; }
        // owner portal (2026-10-09): the bell is the team's updates — the CRM notifications drawer, from any tab
        if (window.BETA_SUNSET && window.BETA_SUNSET.portal === 'super' && window.SalesCrm && window.SalesCrm.openNotifications) {
          goTab('crm'); var tries = 0; (function waitCrm() { var crm = document.querySelector('.panel[data-panel="crm"] .sales-crm-notif-btn'); if (crm) { window.SalesCrm.openNotifications(); return; } if (tries++ < 30) window.setTimeout(waitCrm, 100); })(); return;
        }
        // support portal has no notifications drawer: the bell opens its alerts page
        var al = EXT.alerts; if (al && al.go) { goTab(al.go[0]); if (al.go[1]) window.setTimeout(function () { goSection(al.go[0], al.go[1]); }, 60); }
      }
      if (k === 'ai') { var a = $('#churAiLauncher'); if (a) a.click(); }
      if (k === 'theme') { var root = document.documentElement; var next = root.getAttribute('data-theme') === 'dark' ? 'light' : 'dark'; root.setAttribute('data-theme', next); try { localStorage.setItem('churpay.admin.theme', next); } catch (err) {} var ic = b.querySelector('i'); if (ic) ic.className = 'ti ' + (next === 'dark' ? 'ti-moon' : 'ti-sun'); }
      if (k === 'signout') { adminSignOut(); return; }
      if (k === 'back') { var portal = window.BETA_SUNSET && window.BETA_SUNSET.portal; location.href = (portal === 'super' || portal === 'support') ? '/super/?classic=1' : '/admin/home?classic=1'; }
    });
    top.addEventListener('click', function (e) {
      if (e.target.closest('[data-week]')) { if ($('.week-menu')) closeWeekMenu(); else openWeekMenu(); return; }
      if (e.target.closest('[data-record-giving]')) { openRecordGiving(); }
    });
    // the portals are light (lock); a dark choice saved before the Theme button left is not brought back
    try { localStorage.removeItem('churpay.admin.theme'); document.documentElement.setAttribute('data-theme', 'light'); } catch (err) {}
  }
  function adminSignOut() {
    // owner, support and sales sign out through their own account menu's button
    if (!IS_ADMIN) { var so = document.getElementById('betaSignOutBtn'); if (so) { so.click(); return; } }
    if (typeof window.betaSignOut === 'function') { window.betaSignOut(); return; }
    try { localStorage.removeItem(IS_ADMIN ? 'churpay.admin.token' : 'churpay.super.token'); } catch (err) {}
    location.replace(IS_ADMIN ? '/admin/' : '/super/login/');
  }
  /* Show / hide on every password box (sign-in, change password, PINs), including forms drawn later. */
  var PW_EYE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M2 12s3.6-7 10-7 10 7 10 7-3.6 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>';
  var PW_EYE_OFF = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 3l18 18"/><path d="M10.6 5.1A10.9 10.9 0 0 1 12 5c6.4 0 10 7 10 7a17.6 17.6 0 0 1-3.2 4.1M6.6 6.6C3.8 8.4 2 12 2 12s3.6 7 10 7a9.7 9.7 0 0 0 5.4-1.6"/><path d="M9.9 9.9a3 3 0 0 0 4.2 4.2"/></svg>';
  function pwEyes(root) {
    if (!document.getElementById('pwEyeStyle')) {
      var st = document.createElement('style'); st.id = 'pwEyeStyle';
      st.textContent = '.pw-eye-wrap{position:relative;display:block;width:100%}.pw-eye-wrap>input{width:100%;box-sizing:border-box;padding-right:48px!important}' +
        '.pw-eye{position:absolute;right:6px;top:50%;transform:translateY(-50%);width:38px;height:38px;border:0;background:transparent;color:inherit;opacity:.6;display:grid;place-items:center;cursor:pointer;border-radius:10px;padding:0}' +
        '.pw-eye:hover{opacity:1}.pw-eye:focus-visible{outline:2px solid #087F73;outline-offset:2px;opacity:1}.pw-eye svg{width:20px;height:20px;display:block}';
      document.head.appendChild(st);
    }
    Array.prototype.forEach.call((root || document).querySelectorAll('input[type="password"]:not([data-pw-eye])'), function (inp) {
      inp.setAttribute('data-pw-eye', '1');
      var wrap = document.createElement('span'); wrap.className = 'pw-eye-wrap';
      inp.parentNode.insertBefore(wrap, inp); wrap.appendChild(inp);
      var b = document.createElement('button'); b.type = 'button'; b.className = 'pw-eye'; b.setAttribute('aria-label', 'Show password'); b.setAttribute('aria-pressed', 'false'); b.innerHTML = PW_EYE;
      b.addEventListener('click', function () {
        var show = inp.type === 'password'; inp.type = show ? 'text' : 'password';
        b.setAttribute('aria-label', show ? 'Hide password' : 'Show password'); b.setAttribute('aria-pressed', show ? 'true' : 'false'); b.innerHTML = show ? PW_EYE_OFF : PW_EYE; inp.focus();
      });
      // never leave a password showing once the form is sent
      if (inp.form) inp.form.addEventListener('submit', function () { if (inp.type === 'text') b.click(); }, true);
      wrap.appendChild(b);
    });
  }
  function watchPwEyes() {
    pwEyes(document);
    var pending = 0;
    new MutationObserver(function (muts) {
      if (pending) return;
      for (var i = 0; i < muts.length; i++) { var m = muts[i]; for (var j = 0; j < m.addedNodes.length; j++) { var n = m.addedNodes[j]; if (n.nodeType === 1 && (n.matches('input[type="password"]') || n.querySelector('input[type="password"]:not([data-pw-eye])'))) { pending = setTimeout(function () { pending = 0; pwEyes(document); }, 30); return; } } }
    }).observe(document.body, { childList: true, subtree: true });
  }
  function refreshWho() {
    if (!IS_ADMIN) {
      var who = document.getElementById('betaWho') || document.querySelector('[data-admin-name]');
      var label = who ? (who.textContent || '').trim() : '';
      var i0 = $('[data-who-initials]'), n0 = $('[data-who-name]'), c0 = $('[data-who-church]');
      var fallback = cfg.portal === 'super' ? 'Churpay owner' : (cfg.portal === 'sales' ? 'Sales' : (cfg.portal === 'team' ? 'Churpay team' : 'Support'));
      if (i0) i0.textContent = initials(label || fallback);
      if (n0) n0.textContent = label || fallback;
      if (c0) c0.textContent = cfg.portal === 'super' ? 'Churpay · owner portal' : (cfg.portal === 'sales' ? 'Churpay · sales' : (cfg.portal === 'team' ? 'Churpay · team' : 'Churpay · support'));
      // the Alerts button: a count from the portal's own alerts, and no button where there is nowhere to go (sales)
      var railBell = $('.rail [data-rail="bell"]'); var al = EXT.alerts;
      // owner portal: the bell is the CRM's notifications (sales-crm.js paints its count and label), not the alerts
      if (railBell && (cfg.portal === 'super' || cfg.portal === 'sales') && window.SalesCrm) { railBell.hidden = false; }
      else if (railBell) {
        railBell.hidden = !(al && al.go);
        var dot = railBell.querySelector('b'); var n0 = 0; try { n0 = al && al.count ? Number(al.count()) || 0 : 0; } catch (err) {}
        if (dot) dot.hidden = !n0;
        railBell.setAttribute('aria-label', n0 ? 'Alerts, ' + n0 + ' open' : 'Alerts');
      }
      return;
    }
    var name = adminName(), church = churchName(), city = churchCity();
    var i = $('[data-who-initials]'), n = $('[data-who-name]'), c = $('[data-who-church]');
    if (i) i.textContent = initials(name || church || 'Admin');
    if (n) n.textContent = name || 'Admin';
    if (c) c.textContent = [church || 'Church workspace', city].filter(Boolean).join(' · ');
    var an = $('[data-acct-name]'), ac = $('[data-acct-church]');
    if (an) an.textContent = name || 'Admin';
    if (ac) ac.textContent = church || 'Church workspace';
    var rec = $('.nv-top [data-record-giving]'); var activeTab = $('#nav button.active'); if (rec) rec.hidden = !!activeTab && activeTab.getAttribute('data-tab') === 'home';
    applyPeriodToTransactions();
    var bell = $('.rail [data-rail="bell"] b'); var unread = num(live().notifications && live().notifications.unreadCount);
    if (bell) bell.hidden = !unread;
  }

  /* ---------- heroes (.greet.sun) ---------- */
  function heroData(tab) {
    var l = live(), church = churchName() || 'Your church', next = servicesUpcoming()[0] || null, total = first([l.totalsSummary && l.totalsSummary.currentMonthTotal, l.growth && l.growth.overview && l.growth.overview.thisMonthAmount], 0);
    var gifts = first([l.totalsSummary && l.totalsSummary.currentMonthCount, l.growth && l.growth.overview && l.growth.overview.thisMonthCount], arr(l.recent).length);
    var awaiting = awaitingItems().length, close = closeProgress();
    var sunday = nextSunday();
    var svcLine = sunday ? serviceTime(sunday) + ' ' + (sunday.serviceName || sunday.name || 'Service') : 'No service planned yet';
    var kids = sunday && (sunday.childrenCheckInOpensAt || sunday.checkInOpensAt) ? ' · kids check-in opens ' + hhmm(sunday.childrenCheckInOpensAt || sunday.checkInOpensAt) : '';
    var people = peopleCounts(), kidsIn = kidsSummary(), care = careCounts(), forms = formsSummary(), setup = setupChecklist();
    var H = {
      home: { il: 'il-usher', vb: '0 0 150 104', h1: 'Welcome back' + (firstName(adminName()) ? ', ' + firstName(adminName()) : '') + '.', p: (PERIOD ? PERIOD.label : 'Week ' + isoWeek(new Date())) + ' · ' + homeHeroLine() + (noMoney() ? '' : (function (n) { return n + (n === 1 ? ' gift received · ' : ' gifts received · '); })(periodGifts() != null ? periodGifts() : gifts)) + awaiting + (awaiting === 1 ? ' item needs you' : ' items need you') + (noMoney() ? '' : ' · ' + monthName() + ' close ' + close.pct + '% there' + (branchPicked() ? ' (' + branchPicked() + '\'s part)' : '')), ob: 'ob-church', b: 'This Sunday' + (sunday ? ' · ' + dayShort(serviceDate(sunday)) : ''), s: svcLine + kids, chip: 'Service plan', go: ['life', 'Service plans'] },
      finance: noMoney() ? { il: 'il-give', vb: '0 0 160 150', h1: 'Finance', p: 'Purchases for your ministry', ob: 'ob-coins', b: 'Purchases', s: 'Ask for what your ministry needs and follow it here.', chip: '', go: ['giving', ''] } : { il: 'il-give', vb: '0 0 160 150', h1: 'Finance', p: monthName() + ' ' + new Date().getFullYear() + ' · all rails · ' + gifts + ' gifts received · ' + onItsWayCount() + ' on their way', ob: 'ob-coins', b: 'Month close · ' + close.pct + '% there', s: close.next + ' · payout batch ' + payoutDay(), chip: 'Open close', go: ['giving', 'Cash giving'] },
      people: { il: 'il-greeter', vb: '0 0 150 104', h1: 'People', p: people.members + ' members · ' + people.visitorsMonth + ' visitors this month · ' + care.openFollowups + ' follow-ups open', ob: 'ob-people', b: 'Last Sunday · ' + people.visitorsLastSunday + ' visitors, ' + care.newConverts + ' new converts', s: 'Welcome calls queued for this week · ' + people.returned + ' visitors came back a second time', chip: 'Follow-ups', go: ['people', 'Follow-ups'] },
      life: { il: 'il-sunday', vb: '0 0 392 150', h1: 'Church Life', p: (lastSunday() ? 'Sunday ' + dayShort(lastSunday().date) + ' · ' + lastSunday().total + ' attended · ' : '') + kidsIn.present + ' children checked in' + (next ? ' · next service in ' + daysUntil(serviceDate(next)) : ''), ob: 'ob-church', b: 'This Sunday' + (sunday ? ' · ' + dayShort(serviceDate(sunday)) : ''), s: svcLine + (sunday && sunday.location ? ' · ' + sunday.location : '') + ' · cash count after', chip: 'Service plan', go: ['life', 'Service plans'] },
      forms: { il: 'il-clerk', vb: '0 0 150 104', h1: 'Forms', p: 'Church forms link to members · organiser forms need KYB before money · payments by Paystack or proof of payment', ob: 'ob-tent', b: forms.lead ? forms.lead.title + ' · ' + forms.lead.count + ' responses' : 'No live form yet', s: forms.lead ? (forms.lead.paid ? money(forms.lead.paid) + ' paid · ' : '') + forms.pendingPayments + ' balances due' : 'Start from a template', chip: 'Responses', go: ['forms', 'Submissions'] },
      admin: { il: 'il-keys', vb: '0 0 150 104', h1: 'Admin', p: church + ' · ' + (planName() || 'Growth plan') + ' · ' + adminCount() + ' admins' + (verifiedAt() ? ' · verified ' + dayShort(verifiedAt()) : ''), ob: 'ob-cert', b: 'Setup · ' + setup.done + ' of ' + setup.items.length + ' done', s: setup.nextLine, chip: 'Checklist', go: ['admin', 'Church profile', 'Setup checklist'] }
    };
    return H[tab];
  }
  function heroLook() { var c = live().church || {}, look = c.look || {}, logo = c.logoUrl || c.logo_url || ''; var f = look.coverFocus || {}; return look.coverUrl || logo ? { cover: look.coverUrl || '', focus: (isFinite(f.x) ? f.x : 50) + '% ' + (isFinite(f.y) ? f.y : 50) + '%', logo: logo, welcome: look.welcomeLine || '' } : null; }
  function placeHeroes() {
    $$('.panel[data-panel]').forEach(function (panel) {
      var panelName = panel.getAttribute('data-panel');
      var d = null;
      if (IS_ADMIN) { var tab = TAB_BY_PANEL[panelName]; if (!tab) return; d = heroData(tab); }
      else {
        d = (STATIC_HERO[cfg.portal] || {})[panelName] || null;
        if (d && EXT.hero) { try { var liveHero = EXT.hero(panelName, d); if (liveHero) d = liveHero; } catch (err) { if (window.console) console.warn('sunset hero', panelName, err); } }
      }
      if (!d) return;
      var hero = $('[data-beta-hero]', panel);
      // Home: the week in small mono caps above the greeting (portal demo: "WEEK 41 · SUNDAY 11 OCTOBER"); the line under
      // the greeting then starts with what happened, not the week again
      var weekLabel = '';
      if (IS_ADMIN && tab === 'home' && !PERIOD) {
        var sun = new Date(); sun.setDate(sun.getDate() + ((7 - sun.getDay()) % 7));
        weekLabel = '<span class="hd-label">Week ' + isoWeek(new Date()) + ' · ' + sun.toLocaleDateString('en-ZA', { weekday: 'long', day: 'numeric', month: 'long' }).replace(/,/g, '') + '</span>';
        d = Object.assign({}, d, { p: String(d.p || '').replace(/^Week \d+ · /, '') });
      }
      var html = '<div>' + weekLabel + '<h1>' + esc(d.h1) + '</h1><p>' + esc(d.p) + '</p><div class="sun-line">' + svg(d.ob) + '<div><b>' + esc(d.b) + '</b><span>' + esc(d.s) + '</span></div>' + (d.chip ? (d.act ? '<a class="chip" data-hero-act="' + esc(d.act) + '">' : '<a class="chip" data-go-panel="' + d.go[0] + '" data-go-section="' + esc(d.go[1]) + '"' + (d.go[2] ? ' data-go-card="' + esc(d.go[2]) + '"' : '') + '>') + esc(d.chip) + '</a>' : '') + '</div></div><div class="greet-art">' + svg(d.il, d.vb) + '</div>';
      // Home (portal demo): the week, the greeting and one line, with Change the look and Service plan beside them —
      // no inner Sunday box (This Sunday is the first card under it)
      if (IS_ADMIN && tab === 'home') {
        var planBtn = d.chip ? (d.act ? '<a class="btn solid" data-hero-act="' + esc(d.act) + '">' : '<a class="btn solid" data-go-panel="' + d.go[0] + '" data-go-section="' + esc(d.go[1]) + '"' + (d.go[2] ? ' data-go-card="' + esc(d.go[2]) + '"' : '') + '>') + esc(d.chip) + '</a>' : '';
        html = '<div class="hello-in"><div>' + weekLabel + '<h1>' + esc(d.h1).replace(/, ([^,]+)$/, ', <b>$1</b>') + '</h1><p>' + esc(d.p) + '</p></div><div class="hello-btns"><a class="btn ghost" data-go-panel="admin" data-go-section="Branding">Change the look</a>' + planBtn + '</div></div><div class="greet-art">' + svg(d.il, d.vb) + '</div>';
      }
      // Home carries the same church header as the member app (founder 2026-10-28): cover photo, logo centred on it, name, welcome line
      var ownLook = IS_ADMIN && tab === 'home' ? heroLook() : null;
      if (ownLook) html = '<div class="church-hd">' + (ownLook.cover ? '<div class="church-cover" style="background-image:url(&quot;' + esc(ownLook.cover) + '&quot;);background-position:' + esc(ownLook.focus) + '"></div>' : '') + (ownLook.logo ? '<div class="church-logo"><img alt="" src="' + esc(ownLook.logo) + '"></div>' : '') + '<b>' + esc(churchName() || 'Your church') + '</b>' + (ownLook.welcome ? '<span>' + esc(ownLook.welcome) + '</span>' : '') + '</div>' + html.replace('<div class="greet-art">' + svg(d.il, d.vb) + '</div>', '');
      // Every other page (new look, founder 2026-11-11, "Yes, it flows"): one header card — the page's drawing and its
      // name in bold — with the page pills inside the same card (CSS joins it to .section-tabs). No summary line.
      // the owner, CRM, reps' and support portals use the same header card (owner demo); the owner's Pulse greets instead
      var greetPanel = !IS_ADMIN && cfg.portal === 'super' && panelName === 'pulse';
      var pageHd = IS_ADMIN ? tab !== 'home' : !greetPanel;
      if (greetPanel) {
        var whoName = String(($('[data-who-name]') || {}).textContent || '').trim().split(/\s+/)[0];
        if (/^(churpay|owner|admin)$/i.test(whoName)) whoName = '';
        var hr = new Date().getHours(); var hi = hr < 12 ? 'Morning' : hr < 18 ? 'Afternoon' : 'Evening';
        var dayLabel = new Date().toLocaleDateString('en-ZA', { weekday: 'long', day: 'numeric', month: 'long' }).replace(/,/g, '');
        var line = String(d.p || '').replace(/^[A-Za-z]+ \d+ [A-Za-z]+ · /, '');
        html = '<div class="hello-card"><span class="hello-art">' + svg('ob-heart') + '</span><div class="hello-words"><span class="hd-label">' + esc(dayLabel) + '</span><h1>' + esc(hi) + (whoName ? ', ' + esc(whoName) : '') + '.</h1><p>' + esc(line) + '</p></div>' +
          '<div class="hello-btns"><a class="btn ghost" data-go-panel="crm" data-go-section="">Open CRM</a><a class="btn solid" data-hero-act=".rail [data-rail=&quot;ai&quot;]">Ask AI</a></div></div>' +
          (d.tiles ? '<div class="ov-tiles">' + d.tiles.map(function (x) { return '<div class="ov-tile"><span>' + esc(x[0]) + '</span><b class="num">' + esc(x[1]) + '</b>' + (x[2] ? '<small>' + esc(x[2]) + '</small>' : '') + '</div>'; }).join('') + '</div>' : '');
      }
      if (pageHd) {
        var on = $('.section-tabs button.active .qa-label', panel) || $('.section-tabs button.active', panel);
        var pageName = on ? on.textContent.replace(/\d[\d\s,R]*$/, '').trim() : '';
        if (!pageName) pageName = d.h1; // the demos name the open pill, Overview included
        html = '<div class="page-hd">' + svg(d.ob || 'ob-more') + '<h1>' + esc(pageName) + '</h1></div>';
      }
      if (!hero) { hero = document.createElement('div'); hero.className = 'greet sun'; hero.setAttribute('data-beta-hero', tab || panelName); panel.insertBefore(hero, panel.firstChild); }
      // the beta shows blocks per section page; the hero belongs to every section of its tab
      var keys = IS_ADMIN ? sectionKeys(panel) : []; if (keys.length && hero.getAttribute('data-section-page') !== keys.join(' ')) hero.setAttribute('data-section-page', keys.join(' '));
      hero.classList.toggle('has-look', !!ownLook); hero.classList.toggle('has-cover', !!(ownLook && ownLook.cover));
      hero.classList.toggle('page-hd-card', !!pageHd);
      hero.classList.toggle('greet-card', !!greetPanel);
      hero.hidden = false; hero.style.display = '';
      if (hero.getAttribute('data-html') !== html) { hero.innerHTML = html; hero.setAttribute('data-html', html); }
    });
  }

  /* ---------- sub-nav counts ---------- */
  function paintCounts(counts, keepZero) {
    Object.keys(counts).forEach(function (panelName) {
      var panel = $('.panel[data-panel="' + panelName + '"]'); if (!panel) return;
      $$('.section-tabs button', panel).forEach(function (b) {
        var label = $('.qa-label', b); var key = label ? label.textContent.trim() : ''; var v = counts[panelName][key];
        var badge = $('b.sunset-count', b);
        if (v === undefined || ((v === 0 || v === '0') && panelName !== keepZero)) { if (badge) badge.remove(); return; }
        if (!badge) { badge = document.createElement('b'); badge.className = 'sunset-count'; b.appendChild(badge); }
        var text = typeof v === 'number' ? v.toLocaleString('en-ZA').replace(/,/g, ' ') : String(v);
        if (badge.textContent !== text) badge.textContent = text;
      });
    });
  }
  function subnavCounts() {
    if (!IS_ADMIN) { if (EXT.counts) { try { paintCounts(EXT.counts() || {}, ''); } catch (err) { if (window.console) console.warn('sunset counts', err); } } return; }
    var l = live(), people = peopleCounts(), kids = kidsSummary(), care = careCounts(), forms = formsSummary();
    var counts = {
      giving: { 'Transactions': first([l.recentMeta && l.recentMeta.total, l.recentMeta && l.recentMeta.count], arr(l.recent).length), 'Cash giving': pendingCash().length, 'Recurring': first([l.recurringGivings && l.recurringGivings.meta && l.recurringGivings.meta.total], arr(l.recurringGivings && l.recurringGivings.recurringGivings).length), 'Funds': arr(l.funds).length, 'Pledges': first([l.pledges && l.pledges.meta && l.pledges.meta.total], arr(l.pledges && l.pledges.pledges).length), '18A': first([l.section18a && l.section18a.summary && l.section18a.summary.certificates, l.section18a && l.section18a.summary && l.section18a.summary.count], arr(l.section18a && l.section18a.donors).length) },
      people: { 'Members': people.members, 'Visitors': people.visitorsMonth, 'Children': arr(l.childrenHousehold && l.childrenHousehold.children).length, 'Follow-ups': care.openFollowups, 'Groups': arr(l.groups).length },
      life: { 'Services': servicesThisWeek().length, 'Children': kids.present, 'Care': care.openFollowups + care.newPrayer, 'Groups': arr(l.groups).length, 'Serving': arr(l.schedules).length },
      forms: { 'Church forms': forms.churchForms, 'Organizer forms': forms.organiserForms, 'Submissions': forms.responses, 'Payments': forms.paymentsTotal ? money(forms.paymentsTotal) : 0 },
      admin: { 'Access': adminCount(), 'Projects': arr(l.projects).length, 'Church Jobs': arr(l.jobs).length }
    };
    paintCounts(counts, ''); // zero counts stay off every tab, like the owner portal (founder 2026-10-02)
  }

  /* ---------- derived data ---------- */
  function pendingCash() { var l = live(); return arr(l.cashGivings && l.cashGivings.cashGivings).filter(function (r) { return !(r.cashVerifiedByAdmin || r.cash_verified_by_admin) && /prepared|recorded|pending/i.test(String(r.status || 'pending')); }); }
  function allCounts() {
    var l = live(); var candidates = arr(l.cashCountCandidates && l.cashCountCandidates.cashCounts); var counts = arr(l.cashCounts && l.cashCounts.cashCounts);
    if (!counts.length) return candidates;
    var byId = {}; candidates.forEach(function (c) { byId[String(c.id || '')] = c; });
    return counts.map(function (c) { var d = byId[String(c.id || '')]; return d ? Object.assign({}, c, { reconciliationStatus: d.reconciliationStatus, cashDepositId: d.cashDepositId, cashDepositStatus: d.cashDepositStatus }) : c; });
  }
  function pendingCounts() { return allCounts().filter(function (r) { return String(r.status || 'PENDING').toUpperCase() === 'PENDING'; }); }
  function pendingPayouts() { var l = live(); return arr(l.payouts && l.payouts.payouts).filter(function (r) { return /pending|queued|scheduled|processing/i.test(String(r.status || '')); }); }
  function refundRequests() { return arr(live().recent).filter(function (t) { return /refund/i.test(String(t.status || t.refundStatus || t.refund_status || '')) && !/refunded|complete/i.test(String(t.status || '')); }); }
  function onItsWayCount() { return arr(live().recent).filter(function (t) { return txKind(t).kind === 'wait'; }).length; }
  function awaitingItems() {
    var items = [];
    refundRequests().slice(0, 1).forEach(function (t) { items.push({ illo: 'ob-gift', title: 'Refund · ' + shortName(t.payerName || t.memberName || t.giverName || 'Member'), meta: money2(t.amount) + ' · asked ' + ago(t.updatedAt || t.createdAt), kind: 'late', word: 'Needs you', go: ['giving', 'Transactions'] }); });
    pendingCounts().slice(0, 1).forEach(function (c) { items.push({ illo: 'ob-coins', title: 'Cash count witness', meta: money2(num(c.totalAmountCents) / 100) + ' · ' + (c.serviceName || 'Sunday') + (c.submittedAt ? ' ' + hhmm(c.submittedAt) : ''), kind: 'wait', word: 'Today', go: ['giving', 'Cash giving'] }); });
    if (pendingCash().length && !pendingCounts().length) items.push({ illo: 'ob-coins', title: pendingCash().length + ' cash gift' + (pendingCash().length === 1 ? '' : 's') + ' to confirm', meta: money2(pendingCash().reduce(function (s, r) { return s + num(r.amount); }, 0)) + ' · from the door and the count', kind: 'wait', word: 'Today', go: ['giving', 'Cash giving'] });
    var care = careCounts(); var today = new Date().toDateString(); var dueToday = care.open.filter(function (r) { var d = dt(r.dueAt); return d && d.toDateString() === today; });
    var peopleItems = [];
    if (care.newPrayer) peopleItems.push({ illo: 'ob-pray', title: care.newPrayer + ' prayer request' + (care.newPrayer === 1 ? '' : 's') + ' waiting', meta: 'Reply from Church Life › Prayer', kind: 'new', word: 'Reply', go: ['life', 'Prayer'] });
    if (dueToday.length) peopleItems.push({ illo: 'ob-people', title: dueToday.length + ' follow-up' + (dueToday.length === 1 ? '' : 's') + ' due today', meta: dueToday.slice(0, 2).map(function (r) { return shortName(r.personName || r.memberName || 'Member'); }).join(', '), kind: 'late', word: 'Today', go: ['people', 'Follow-ups'] });
    if (care.apologies) peopleItems.push({ illo: 'ob-cal', title: care.apologies + ' apolog' + (care.apologies === 1 ? 'y' : 'ies') + ' for Sunday', meta: 'Acknowledge so the family knows', kind: 'wait', word: 'Acknowledge', go: ['life', 'Apologies'] });
    var st = subscriptionState(); var isAdmin = String((live().profile && live().profile.role) || '').toLowerCase() === 'admin';
    if (isAdmin) {
      // Nothing else on this screen matters if the church cannot take a cent. Paystack is connected by hand
      // after onboarding, and until it is the gateway refuses every gift, so say so before a member finds out.
      var pay = live().paystackStatus || {};
      arr(live().networks && live().networks.invites).forEach(function (inv) { items.push({ illo: 'ob-church', title: 'Invitation to ' + (inv.name || 'a network'), meta: 'From ' + (inv.headChurchName || 'head office') + ' · join or decline', kind: 'new', word: 'Open', go: ['admin', 'Network'] }); });
      var msgs = live().messagePacks || {};
      if (msgs.capped) items.push({ illo: 'ob-more', title: msgWords() + ' paused', meta: 'This month\'s ' + num(msgs.allowance) + ' messages are used · members get app notifications until ' + (msgs.resetsOn || 'the 1st'), kind: 'late', word: 'Buy more', go: ['admin', 'Messaging'] });
      else if (msgs.allowance && num(msgs.credits) <= 0 && num(msgs.used) >= Math.ceil(num(msgs.allowance) * 0.8)) items.push({ illo: 'ob-more', title: msgWords() + ' nearly used', meta: num(msgs.remaining) + ' of ' + num(msgs.allowance) + ' left this month', kind: 'wait', word: 'Buy more', go: ['admin', 'Messaging'] });
      // one person, one record: someone who runs the church (pastor, admin, staff) with two records splits their history
      var staffDup = arr(live().peopleDuplicates && live().peopleDuplicates.groups).filter(function (g) { return arr(g.people).some(function (p) { return !/^(member|visitor|child)?$/i.test(String(p.role || '')); }); });
      if (staffDup.length) { var sp = arr(staffDup[0].people).filter(function (p) { return !/^(member|visitor|child)?$/i.test(String(p.role || '')); })[0] || staffDup[0].people[0]; items.push({ illo: 'ob-people', title: shortName(sp.fullName || 'Someone') + ' has ' + arr(staffDup[0].people).length + ' records', meta: (staffDup.length > 1 ? staffDup.length + ' staff members look doubled · ' : '') + 'Merge them so giving and check-ins sit together', kind: 'late', word: 'Review', go: ['people', ''] }); }
      if (pay.connected === false) items.unshift({ illo: 'ob-coins', title: 'Your church cannot receive gifts yet', meta: 'Connect Paystack so giving reaches your bank', kind: 'late', word: 'Connect', go: ['admin', 'Payments'] });
      if (st.status === 'PAST_DUE' || st.status === 'GRACE') items.push({ illo: 'ob-coins', title: 'Churpay plan payment is overdue', meta: st.invoice ? 'Invoice ' + st.invoice.invoiceNumber + ' · ' + money2(st.invoice.amount) : 'Pay by card or get an invoice', kind: 'late', word: 'Pay', go: ['admin', 'Subscription'] });
      else if (st.invoice) items.push({ illo: 'ob-cert', title: 'Invoice ' + st.invoice.invoiceNumber + ' to pay', meta: money2(st.invoice.amount) + ' · due ' + dayShort(st.invoice.dueAt), kind: st.invoice.overdue ? 'late' : 'wait', word: st.invoice.overdue ? 'Overdue' : 'To pay', go: ['admin', 'Subscription'] });
      else if (st.trialDays != null && st.trialDays <= 30) items.push({ illo: 'ob-cal', title: 'Free period ends ' + (st.trialDays <= 0 ? 'today' : st.trialDays === 1 ? 'tomorrow' : 'in ' + st.trialDays + ' days'), meta: 'Choose card, or an invoice to pay by EFT', kind: st.trialDays <= 7 ? 'late' : 'wait', word: 'Choose', go: ['admin', 'Subscription'] });
    }
    items = items.concat(peopleItems); var rank = { late: 0, new: 1, wait: 2 }; items.sort(function (a, b) { return (rank[a.kind] == null ? 3 : rank[a.kind]) - (rank[b.kind] == null ? 3 : rank[b.kind]); });
    pendingPayouts().slice(0, 1).forEach(function (p) { items.push({ illo: 'ob-church', title: 'Payout batch', meta: money2(p.amount || p.totalAmount) + (p.scheduledFor || p.expectedAt ? ' · ' + dayWeek(p.scheduledFor || p.expectedAt) : payoutDay() ? ' · ' + payoutDay() : ' · date not set'), kind: 'wait', word: (payoutDay() || 'Queued').slice(0, 3), go: ['giving', 'Payouts'] }); });
    return items;
  }
  function payoutDay() { var l = live(); var d = dt(l.payoutEstimate && (l.payoutEstimate.nextPayoutAt || l.payoutEstimate.expectedAt || l.payoutEstimate.date)); return d ? d.toLocaleDateString('en-ZA', { weekday: 'long' }) : ''; }
  function closeProgress() {
    var l = live(); var recorded = arr(l.recent).length > 0; var counted = recorded && !pendingCounts().length && !pendingCash().length;
    var recon = reconSummary(); var reconciled = counted && recon.known && recon.pct >= 100; var paid = reconciled && !pendingPayouts().length; var s18 = paid && num(l.section18a && l.section18a.summary && (l.section18a.summary.issued || l.section18a.summary.certificates)) > 0;
    var steps = [{ k: 'Record', done: recorded }, { k: 'Count', done: counted }, { k: 'Reconcile', done: reconciled }, { k: 'Payout', done: paid }, { k: '18A', done: s18 }];
    var done = steps.filter(function (s) { return s.done; }).length; var nowIdx = Math.min(done, steps.length - 1);
    var nowLabel = ['Record giving · ' + arr(l.recent).length + ' gifts so far', 'Cash count · ' + (pendingCounts().length + pendingCash().length) + ' to confirm', recon.known ? 'Reconciliation · ' + recon.pairs + ' pairs to match' : 'Reconciliation · import a bank statement', payoutDay() ? 'Payout · batch ' + payoutDay() : 'Payout · no batch scheduled', '18A certificates · issue in February'][nowIdx];
    var partial = nowIdx === 2 ? (recon.known ? recon.pct / 100 : 0) : nowIdx === 1 ? 0.5 : 0;
    return { steps: steps, done: done, nowIdx: nowIdx, pct: Math.min(100, Math.round(((done + partial) / steps.length) * 100)), now: nowLabel, next: nowLabel };
  }
  function reconSummary() {
    var l = live(); var s = (l.statementSummary && l.statementSummary.summary) || {};
    var matched = first([s.matched, s.matchedCount, s.reconciledCount], 0), total = first([s.total, s.rowCount, s.count, s.lines], 0);
    var bank = first([s.bankTotal, s.statementTotal, s.totalBank], 0), reg = first([s.registerTotal, s.churpayTotal, s.totalRegister, l.totalsSummary && l.totalsSummary.currentMonthTotal], 0);
    var pairs = first([s.suggestedMatches, s.unmatched, s.pending], Math.max(total - matched, 0));
    // No statement rows means nothing has been reconciled yet; that is shown as unknown, never estimated.
    var known = total > 0; var p = known ? pct(matched, total) : 0;
    return { pct: p, known: known, bank: bank, register: reg, diff: known ? Math.abs(reg - bank) : 0, pairs: known ? pairs : 0, account: s.bankAccountMask || s.accountMask || '' };
  }
  function monthlySeries() { var l = live(); var rows = arr(l.growth && l.growth.monthlyTrend).slice().sort(function (a, b) { return new Date(a.monthStart || a.month_start || 0) - new Date(b.monthStart || b.month_start || 0); }).slice(-12); return rows.map(function (r) { return { label: (dt(r.monthStart || r.month_start) || new Date()).toLocaleDateString('en-ZA', { month: 'short' }), value: first([r.income, r.amount, r.total], 0) }; }); }
  /* A visitor registered at the door is a person record with profile type VISITOR (same rule as the classic People page). */
  function isVisitorProfile(p) { return !!p && (p.isVisitorProfile === true || /visitor|guest/i.test(String(p.profileType || p.membershipStatus || p.status || p.type || p.role || ''))); }
  function peopleCounts() {
    var l = live(); var meta = l.peopleMeta || {}; var counts = meta.counts || {}; var profiles = arr(l.profiles);
    var visitors = profiles.filter(isVisitorProfile);
    var members = first([counts.members, counts.memberCount], profiles.length - visitors.length);
    var ov = (l.growth && l.growth.overview) || {}; var ins = (l.insights && l.insights.overview) || {};
    return { members: members, households: first([l.households && l.households.meta && l.households.meta.count, counts.households, l.childrenHousehold && l.childrenHousehold.meta && l.childrenHousehold.meta.households], 0), children: first([l.childrenHousehold && l.childrenHousehold.meta && (l.childrenHousehold.meta.total || l.childrenHousehold.meta.count)], arr(l.childrenHousehold && l.childrenHousehold.children).length), volunteers: arr(l.volunteerTerms).filter(function (t) { return !/ended|closed|inactive|cancel/i.test(String(t.status || 'ACTIVE')); }).length, visitorsMonth: first([counts.visitorsThisMonth, ov.firstTimeVisitorsThisMonth, ins.firstTimeVisitorsThisMonth, counts.visitors], visitors.length), visitorsLastSunday: first([ins.firstTimeVisitorsLastSunday, ov.firstTimeVisitorsLastSunday, (l.operationsOverview && l.operationsOverview.attention && l.operationsOverview.attention.firstTimeGuests)], 0), joined60: first([ins.visitorsJoined60d, ov.visitorsJoined60d, counts.joinedRecently], 0), returned: first([ins.returningVisitors, ov.returningVisitors], 0) };
  }
  function careCounts() {
    var l = live(); var open = arr(l.followups).filter(function (r) { return !/closed|done|completed|cancel/i.test(String(r.status || r.followupStatus || 'OPEN')); });
    var today = new Date().toDateString(); var weekEnd = new Date(); weekEnd.setDate(weekEnd.getDate() + 7);
    var dueWeek = open.filter(function (r) { var d = dt(r.dueAt); return d && d <= weekEnd; }).length;
    var newPrayer = arr(l.prayerRequests).filter(function (r) { return String(r.status || 'NEW').toUpperCase() === 'NEW'; }).length;
    var answered = arr(l.prayerRequests).filter(function (r) { return String(r.status || '').toUpperCase() === 'ANSWERED'; }).length;
    var converts = first([l.operationsOverview && l.operationsOverview.snapshot && l.operationsOverview.snapshot.newConvertsThisSunday, l.operationsOverview && l.operationsOverview.snapshot && l.operationsOverview.snapshot.newConverts], open.filter(function (r) { return /NEW_CONVERT/i.test(String(r.followupType || '')); }).length);
    return { open: open, openFollowups: open.length, dueWeek: dueWeek, newPrayer: newPrayer, answered: answered, newConverts: converts, apologies: arr(l.apologies).length };
  }
  function kidsSummary() { var l = live(); var s = (l.childrenCheckins && l.childrenCheckins.summary) || {}; var rows = arr(l.childrenCheckins && l.childrenCheckins.checkIns); var present = first([s.presentCount, s.open], rows.filter(function (r) { return !r.checkedOutAt; }).length); return { present: present, total: first([s.checkedInCount, s.total, s.count], rows.length), seats: first([s.capacity, s.seats], 60), rows: rows }; }
  /* Attendance rows for Sundays that have happened (future drafts and midweek rows do not count as "last Sunday"). */
  function pastSundayRows() {
    var l = live(); var today = new Date(); today.setHours(23, 59, 59, 999);
    var rows = arr(l.attendance && l.attendance.rows).map(function (r) { return { date: r.serviceDate || r.date || r.attendanceDate, total: first([r.attendanceTotal, r.total, r.totalAttendance, r.checkInsCount], 0) }; })
      .filter(function (r) { var d = dt(r.date); return d && d <= today; }).sort(function (a, b) { return dt(a.date) - dt(b.date); });
    var sundays = rows.filter(function (r) { return dt(r.date).getDay() === 0; });
    return sundays.length ? sundays : rows;
  }
  function lastSunday() { var rows = pastSundayRows(); return rows[rows.length - 1] || null; }
  function attendanceSeries() { return pastSundayRows().slice(-9); }
  function servicesThisWeek() { var next7 = new Date(); next7.setDate(next7.getDate() + 7); return servicesUpcoming().filter(function (s) { return dt(serviceDate(s)) <= next7; }); }
  function isoDay(v) { var d = dt(v); return d ? d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0') : ''; }
  function timeWord(v) { var w = daysUntil(v); return w === 'today' ? 'Today' : w === '1 day' ? 'Tomorrow' : w; }
  function api(path) { var headers = {}; try { var token = localStorage.getItem('churpay.admin.token'); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {} return fetch(path, { headers: headers, credentials: 'same-origin' }).then(function (r) { return r.ok ? r.json() : {}; }); }
  var ROOMS = null;
  /* The church calendar (Church Life › Calendar) is the source of truth for what is on this week. Home and the
     Church Life overview read the same feed the calendar page renders, and the period chip drives all three. */
  var CAL = null, CAL_YEAR = 0;
  function loadCalendar(force) {
    if (!IS_ADMIN) return;
    var year = (PERIOD && Number(String(PERIOD.from).slice(0, 4))) || new Date().getFullYear();
    if (!force && CAL && CAL_YEAR === year) return;
    CAL_YEAR = year;
    api('/api/admin/church-life/calendar?year=' + year).then(function (d) { CAL = arr(d && d.items); placeHeroes(); placeOverviews(); }).catch(function () { CAL = CAL || []; });
  }
  function periodWindow() { if (PERIOD) return { from: PERIOD.from, to: PERIOD.to }; var w = periodPreset('week'); return { from: w.from, to: w.to }; }
  function calendarItems(from, to) { return arr(CAL).filter(function (it) { var d = String(it.date || '').slice(0, 10); return d >= from && d <= to; }).sort(function (a, b) { return String(a.date).localeCompare(String(b.date)) || String(a.time || '').localeCompare(String(b.time || '')); }); }
  function calItemTitle(it) { return it.title || it.serviceName || it.name || (it.type === 'schedule' ? 'Sunday service' : 'Activity'); }
  function calItemIllo(it) { if (it.type === 'schedule' || it.type === 'service' || it.kind === 'SERVICE') return 'ob-church'; if (it.type === 'event' || it.kind === 'EVENT' || it.kind === 'CAMP') return 'ob-tent'; if (it.kind === 'MEETING') return 'ob-people'; if (it.kind === 'OUTREACH') return 'ob-globe'; if (it.kind === 'CONFERENCE') return 'ob-cert'; return 'ob-cal'; }
  function calDay(it) { return String(it.date || '').slice(0, 10) + 'T00:00:00'; }
  /* "This Sunday" is the coming Sunday, never the nearest midweek service. */
  function nextSunday() {
    var sun = servicesUpcoming().filter(function (s) { var d = dt(serviceDate(s)); return d && d.getDay() === 0; })[0];
    if (sun) return sun;
    var today = isoLocal(new Date());
    var cal = arr(CAL).filter(function (it) { var d = String(it.date || '').slice(0, 10); var day = dt(d + 'T00:00:00'); return d >= today && day && day.getDay() === 0 && (it.type === 'service' || it.type === 'schedule' || it.kind === 'SERVICE'); })[0];
    if (cal) return { serviceDate: cal.date, startTime: cal.time || '09:00', serviceName: calItemTitle(cal), location: cal.venue || '', fromCalendar: true };
    return servicesUpcoming()[0] || null;
  }
  function loadRooms() { if (!IS_ADMIN) return; api('/api/admin/children/rooms').then(function (d) { ROOMS = arr(d && d.resources); placeOverviews(); }).catch(function () { ROOMS = []; }); }
  function daysUntil(v) { var d = dt(v); if (!d) return ''; var n = Math.round((new Date(d.toDateString()) - new Date(new Date().toDateString())) / 86400000); return n <= 0 ? 'today' : n === 1 ? '1 day' : n + ' days'; }
  function formsSummary() {
    var l = live(); var f = l.forms || {}; var forms = arr(f.forms), subs = arr(f.submissions), pays = arr(f.payments);
    var church = forms.filter(function (x) { return !/organi[sz]er/i.test(String(x.ownerType || x.owner_type || x.scope || 'church')); }).length;
    var lead = forms.slice().sort(function (a, b) { return num(b.submissions || b.submissionCount || b.responsesCount) - num(a.submissions || a.submissionCount || a.responsesCount); })[0];
    return { churchForms: church, organiserForms: forms.length - church, responses: first([f.meta && f.meta.submissions], subs.length), paymentsTotal: pays.reduce(function (s, p) { return s + num(p.amount); }, 0), pendingPayments: pays.filter(function (p) { return /pending|due|unpaid|pop/i.test(String(p.status || '')); }).length, lead: lead ? { title: lead.title || lead.name || 'Form', count: num(lead.submissions || lead.submissionCount || lead.responsesCount), paid: num(lead.paidTotal) } : null, forms: forms, submissions: subs };
  }
  function adminCount() { var l = live(); var users = arr(l.portalAccess && l.portalAccess.users).length || arr(l.users).length; if (users) return users; return arr(l.profiles).filter(function (p) { return /admin|super|finance|pastor/i.test(String(p.role || '')); }).length || 1; }
  function feePct(fee) { var p = num(fee.percent != null ? fee.percent : fee.pct); if (p > 0 && p < 1) p = p * 100; return String(Math.round(p * 100) / 100).replace('.', ','); }
  function planName() { var l = live(); var s = l.subscription || {}; return s.planName || s.plan || s.tierName || (l.portalAccess && l.portalAccess.platformTier && (l.portalAccess.platformTier.name || l.portalAccess.platformTier.label)) || ''; }
  function verifiedAt() { var c = live().church || {}; return c.verifiedAt || c.kybVerifiedAt || c.ficaVerifiedAt || ''; }
  function setupChecklist() {
    var l = live(); var c = l.church || {}; var pay = l.paystackStatus || {}; var s18 = l.section18aSettings || {};
    var items = [
      { title: 'Profile and bank', ok: !!(c.name && (c.bankAccountNumber || c.bank_account_number || pay.bankAccountCandidates && pay.bankAccountCandidates.length)) },
      { title: 'Funds and QR codes', ok: arr(l.funds).length > 0 },
      { title: 'Invite the pastor', ok: arr(l.profiles).some(function (p) { return /pastor/i.test(String(p.role || '')); }), meta: 'No pastor on this church yet' },
      { title: 'Paystack connected', ok: !!pay.connected },
      { title: 'Section 18A', ok: !!(s18.pboNumber || s18.pbo_number || s18.enabled) },
      { title: 'Kiosk devices', ok: arr(l.deviceAccounts && l.deviceAccounts.accounts).length > 0 }
    ];
    var done = items.filter(function (i) { return i.ok; }).length; var next = items.filter(function (i) { return !i.ok; })[0];
    return { items: items, done: done, nextLine: next ? next.title + ' is still open' + (next.meta ? ' · ' + next.meta : '') : 'Everything is set up' };
  }

  /* ---------- overview: Home ---------- */
  function homeOverview() {
    // the messages bar reads the same feed as these cards, so it follows every Home render (the feed can land late)
    window.setTimeout(function () { try { syncMessageBar(); } catch (_e) {} }, 0);
    loadNews();
    var l = live(); var close = closeProgress(); var awaiting = awaitingItems(); var recon = reconSummary(); var months = monthlySeries(); var rangeKey = homeLayout().range; var series = homeRangeSeries(rangeKey, months);
    var max = Math.max.apply(null, series.map(function (s) { return s.value; }).concat([1]));
    var recent = arr(l.recent).slice(0, 4); var kids = kidsSummary(); var care = careCounts(); var att = lastSunday();
    var okCount = arr(l.recent).filter(function (t) { return txKind(t).kind === 'ok'; }).length; var refunds = refundRequests().length;
    var monthTotal = first([l.totalsSummary && l.totalsSummary.currentMonthTotal], 0);
    var prior = months.slice(0, -1).slice(-3).map(function (s) { return s.value; }).filter(function (v) { return v > 0; });
    var target = num(l.growth && l.growth.overview && (l.growth.overview.monthlyTarget || l.growth.overview.target)) || (prior.length ? Math.round(prior.reduce(function (a, b) { return a + b; }, 0) / prior.length) : 0);
    var prevTotal = months.length > 1 ? months[months.length - 2].value : 0; var delta = prevTotal ? Math.round(((monthTotal - prevTotal) / prevTotal) * 100) : 0;
    var s18 = l.section18a || {}; var s18count = first([s18.summary && s18.summary.certificates, s18.summary && s18.summary.count], arr(s18.donors).length); var givers = first([s18.summary && s18.summary.donors, s18.summary && s18.summary.eligibleDonors], arr(s18.donors).length);
    var checkins = (l.liveCheckins && l.liveCheckins.summary) || {}; var checkedIn = first([checkins.total, checkins.checkedIn, checkins.count], att ? att.total : 0);
    var week = weekDays(); var today = new Date(); var schedule = todaySchedule();
    var lifeRows = care.open.filter(function (r) { return /NEW_CONVERT/i.test(String(r.followupType || '')); }).slice(0, 1).map(function (r) { return row('ob-people', (r.personName || r.memberName || 'Member') + ' · new convert', 'Welcome follow-up' + (r.assignedMemberName ? ' · ' + r.assignedMemberName : ''), 'wait', r.dueAt ? dayWeek(r.dueAt).split(' ')[0] : 'Today'); })
      .concat(arr(l.events).slice(0, 1).map(function (e) { return row(e.illo || 'ob-tent', e.title || 'Event', [dayWeek(e.startsAt || e.starts_at), num(e.capacity) ? num(e.registrationsCount || e.registrations) + ' of ' + e.capacity + ' places' : null].filter(Boolean).join(' · '), 'new', 'Open', go('life', 'Events')); }));
    if (!lifeRows.length) lifeRows.push(row('ob-people', 'Nothing waiting from Sunday', 'Kiosk and app check-ins land here', 'off', 'Quiet'));
    var blocks = {
      sunday: homeSundayBlock(),
      care: homeCareBlock(),
      close: card('', monthName() + ' close', branchPicked() ? branchPicked() + '\'s part: its gifts, counts, statement lines and payouts' : 'Where the month is', '<div class="close-num"><b class="num">' + close.pct + '%</b><span>there</span></div>' + '<div class="nl-segs" aria-hidden="true">' + (function () { var on = Math.round(Math.max(0, Math.min(100, close.pct)) / 10), h = ''; for (var q = 0; q < 10; q++) h += '<i' + (q < on ? ' class="on"' : '') + '></i>'; return h; })() + '</div><div class="nl-stages">' + close.steps.map(function (s, i) { return '<div class="' + (s.done ? 'done' : i === close.nowIdx ? 'now' : '') + '">' + s.k + '</div>'; }).join('') + '</div><div class="nl-now"><span>Now</span><b>' + esc(close.now) + '</b></div>'),
      awaiting: card('', 'Awaiting you', 'Needs someone before Sunday or before money moves', '<div class="big num">' + String(awaiting.length).padStart(2, '0') + '</div><div class="rows">' + (awaiting.length ? awaiting.map(function (a) { return row(a.illo, a.title, a.meta, a.kind, a.word, ' data-go-panel="' + a.go[0] + '" data-go-section="' + esc(a.go[1]) + '"'); }).join('') : row('ob-coins', 'Nothing waiting', 'Counts, refunds and payouts land here', 'ok', 'Clear')) + '</div>' + (awaiting.length ? '<a class="btn block" data-go-panel="' + esc(awaiting[0].go[0]) + '" data-go-section="' + esc(awaiting[0].go[1]) + '">' + (awaiting.length === 1 ? 'Review it' : 'Review all ' + awaiting.length) + '</a>' : '')),
      performance: card('', 'Giving performance', 'Settled and pending by ' + ({ '1W': 'day', '1M': 'week' }[rangeKey] || 'month'), '<div class="range">' + ['1W', '1M', '6M', '1Y'].map(function (r) { return '<span data-range="' + r + '"' + (r === rangeKey ? ' class="on"' : '') + '>' + r + '</span>'; }).join('') + '</div><div class="kpis"><div><span>On target</span><b class="num">' + (target ? Math.min(100, pct(monthTotal, target)) + '%' : '0%') + (delta && Math.abs(delta) < 1000 ? '<em class="' + (delta < 0 ? 'dn' : '') + '">' + (delta > 0 ? '+' : '') + delta + '%</em>' : '') + '</b><i class="ti ti-chart-line"></i></div><div><span>Gifts settled</span><b class="num">' + okCount + '</b><i class="ti ti-chart-line"></i></div><div><span>Refund rate</span><b class="num">' + (arr(l.recent).length ? (Math.round((refunds / arr(l.recent).length) * 1000) / 10).toString().replace('.', ',') : '0') + '%</b><i class="ti ti-chart-line"></i></div></div><div class="bars" style="--n:' + Math.max(1, series.length) + '">' + (series.length ? series.map(function (s, i) { return '<i style="height:' + Math.max(4, Math.round((s.value / max) * 100)) + '%"' + (i === series.length - 1 ? ' class="on"' : '') + ' data-l="' + esc(s.label) + '" data-v="' + esc(money(s.value)) + '"></i>'; }).join('') : '<i style="height:4%"></i>') + '</div><div class="bars-l" style="--n:' + Math.max(1, series.length) + '">' + series.map(function (s) { return '<span>' + esc(s.label) + '</span>'; }).join('') + '</div>'),
      recon: card('', 'Reconciliation', 'Does the bank match the register' + (recon.account ? ' ····' + recon.account.slice(-4) : '') + '?', '<div class="stat-h"><b class="num">' + (recon.known ? recon.pct + '%' : '—') + '</b><div class="lg"><span><i></i>Matched</span><span><i class="b"></i>Awaiting EFT</span><span><i class="c"></i>Unmatched</span></div></div>' + bricks(recon.pct, 17, 'wide') + '<div class="two-num"><div><span>Bank statement</span><b class="num">' + (recon.known ? money(recon.bank) : '—') + '</b></div><div><span>Churpay register</span><b class="num">' + money(recon.register) + '</b></div></div><div class="diff"><span>Difference to explain</span><b class="num">' + (recon.known ? money2(recon.diff) : 'Not calculated') + '</b></div><a class="band" data-go-panel="giving" data-go-section="Bank imports">' + (recon.known ? ('Open suggested matches · ' + recon.pairs + ' pair' + (recon.pairs === 1 ? '' : 's')) : 'Import a bank statement to reconcile') + '</a>'),
      timeline: card('', 'Month-close timeline', '', (onItsWayCount() ? '<div class="alert"><i class="ti ti-alert-circle"></i><div><b>' + onItsWayCount() + ' gift' + (onItsWayCount() === 1 ? '' : 's') + ' still on the way</b><span>They count once the payment is confirmed</span></div></div>' : '<div class="alert"><i class="ti ti-circle-check"></i><div><b>Everything received has settled</b><span>No gifts waiting on the bank</span></div></div>') + '<div class="tl">' + tlRow('Record giving', close.steps[0].done ? 100 : 0, close.steps[0].done ? stw('ok', 'Done') : null) + tlRow('Cash counts witnessed', pendingCounts().length ? 50 : (close.steps[1].done ? 100 : 0)) + tlRow('Bank reconciliation', recon.pct) + tlRow('Payout approved', close.steps[3].done ? 100 : 0, close.steps[3].done ? null : '<span class="num faint">Not yet</span>') + tlRow('18A certificates', close.steps[4].done ? 100 : 0, close.steps[4].done ? null : '<span class="num faint">Not yet</span>') + '</div>'),
      calendar: card('', 'Calendar & tasks', '', '<div class="today"><div class="today-num"><b class="num">' + (schedule.total ? schedule.done : '—') + '</b><small>' + (schedule.total ? '/' + schedule.total : '') + '</small></div><div class="t">Today\'s tasks<b>' + schedule.done + ' of ' + schedule.total + ' done</b>' + bricks(pct(schedule.done, schedule.total), 5, 'sm') + '</div></div><div class="days">' + ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].map(function (d) { return '<span>' + d + '</span>'; }).join('') + week.map(function (d) { return '<b class="' + (d.today ? 'on' : d.busy ? 'l2' : '') + '">' + d.day + '</b>'; }).join('') + '</div><div class="sched"><h4>Today\'s schedule</h4>' + (schedule.items.length ? schedule.items.map(function (s) { return '<div><b>' + esc(s.title) + '</b><div class="m"><span>' + esc(s.time) + '</span><span class="tag">' + esc(s.tag) + '</span></div></div>'; }).join('') : '<div><b>Nothing scheduled today</b><div class="m"><span>' + esc(today.toLocaleDateString('en-ZA', { weekday: 'long' })) + '</span></div></div>') + '</div>', 'calendar'),
      recent: card('', 'Recent giving', 'Last 24 hours · all rails', '<div class="rows">' + (recent.length ? recent.map(function (t) { var k = txKind(t); return row(fundIllo(t.fundName || t.fund), shortName(t.payerName || t.memberName || t.giverName || 'Anonymous') + ' · ' + (t.fundName || t.fund || 'Fund'), money2(t.amount) + ' · ' + methodName(t) + ' · ' + ago(t.createdAt || t.paidAt), k.kind, k.word); }).join('') : row('ob-gift', 'No gifts yet today', 'Gifts from every rail land here', 'off', 'Quiet')) + '</div>'),
      s18: card(s18count ? '' : 'empty', 'Section 18A', 'Tax certificates for givers · ' + taxYear(), s18count ? '<div class="close-num"><b class="num">' + s18count + '</b><span>certificates</span></div><div class="rows">' + row('ob-cert', givers + ' givers on track', 'Certificates go out in February', 'ok', 'Ready') + '</div>' : '<div class="empty-state sunset">' + svg('ob-cert', '0 0 64 60') + '<b>Nothing to issue yet</b><span>Certificates go out in February. ' + givers + ' giver' + (givers === 1 ? ' is' : 's are') + ' on track.</span><a class="btn block" data-go-panel="giving" data-go-section="18A">Preview a certificate</a></div>'),
      life: card('', 'Church Life this week', 'From the kiosk and the app', '<div class="kpis two"><div><span>Checked in</span><b class="num">' + checkedIn + '</b></div><div><span>Kids in rooms</span><b class="num">' + kids.present + '</b></div><div><span>Apologies</span><b class="num">' + care.apologies + '</b></div><div><span>New converts</span><b class="num">' + care.newConverts + '</b></div></div><div class="rows">' + lifeRows.join('') + '</div>'),
      news: newsCard()
    };
    if (noMoney()) MONEY_BLOCKS.forEach(function (k) { delete blocks[k]; });
    return homeAssemble(blocks);
  }
  /* ---------- Home layout: the lock's nine blocks by default, per-admin order and visibility on top ---------- */
  var HOME_BLOCKS = [
    { key: 'sunday', title: 'This Sunday', meta: 'Service, serving teams, kids church' },
    { key: 'care', title: 'People care', meta: 'Prayer, follow-ups, apologies, visitors' },
    { key: 'close', title: 'Month close', meta: 'Where the month is' },
    { key: 'awaiting', title: 'Awaiting you', meta: 'Refunds, cash counts, payouts' },
    { key: 'performance', title: 'Giving performance', meta: 'Totals against target' },
    { key: 'recon', title: 'Reconciliation', meta: 'Register vs bank' },
    { key: 'timeline', title: 'Month-close timeline', meta: 'Record, count, reconcile, payout, 18A' },
    { key: 'calendar', title: 'Calendar & tasks', meta: 'Today and this week' },
    { key: 'recent', title: 'Recent giving', meta: 'Last gifts on every rail' },
    { key: 's18', title: 'Section 18A', meta: 'Certificates this tax year' },
    { key: 'life', title: 'Church Life this week', meta: 'Check-ins, kids, apologies' },
    { key: 'news', title: 'What’s new from Churpay', meta: 'Notes from Churpay each time something ships' }
  ];
  // Home's money blocks: hidden (and left out of Customise Home) for people who don't see giving (founder 2026-11-03)
  var MONEY_BLOCKS = ['close', 'awaiting', 'performance', 'recon', 'timeline', 'recent', 's18'];
  var homeEditing = false, homeDraft = null;
  /* One Home for the pastor and the admin at the same time: Sunday, what needs a person, and the money side by
     side. The order puts "now" first (this Sunday, waiting items, month close), then people and giving, then the
     bookkeeping. Anyone can rearrange it in Customise Home. */
  // new look (portal demo, founder 2026-11-11 "see how minimal"): five cards by default — This Sunday, Awaiting you, the
  // month close, then Giving by week and Church Life this week; the rest stay one tap away in Customise Home
  var HOME_DEFAULT = ['sunday', 'awaiting', 'close', 'performance', 'life'];
  /* "What's new from Churpay" (2026-10-09): the owner's published notes, fetched once per visit; a note newer than the
     last visit is marked New */
  var NEWS = null, NEWS_LOADING = false;
  function loadNews() {
    if (!IS_ADMIN || NEWS || NEWS_LOADING) return; NEWS_LOADING = true;
    api('/api/admin/whats-new').then(function (d) { NEWS = arr(d && d.updates); placeOverviews(); }).catch(function () { NEWS = []; });
  }
  function newsCard() {
    var seen = ''; try { seen = localStorage.getItem('churpay.news.seen') || ''; } catch (e) {}
    var items = arr(NEWS).slice(0, 4);
    var rows = items.length ? items.map(function (u) {
      var fresh = String(u.publishedAt || '') > seen; var body = String(u.body || '').replace(/\s+/g, ' ');
      return row('ob-cert', u.title, (body.length > 140 ? body.slice(0, 140) + '…' : body) + (u.link ? ' · <a href="' + esc(u.link) + '" target="_blank" rel="noopener">Open</a>' : ''), fresh ? 'new' : 'ok', fresh ? 'New' : dayShort(u.publishedAt));
    }).join('') : row('ob-cert', 'Nothing new yet', 'Churpay writes here each time something ships for your church', 'off', '');
    if (items.length) { try { window.setTimeout(function () { localStorage.setItem('churpay.news.seen', String(items[0].publishedAt || '')); }, 8000); } catch (e) {} }
    return card('', 'What’s new from Churpay', NEWS === null ? 'Loading…' : (items.length ? 'Latest ' + dayShort(items[0].publishedAt) : ''), '<div class="rows">' + rows + '</div>');
  }
  /* The people half of the welcome line; the money half follows it. */
  function homeHeroLine() {
    var care = careCounts(); var att = lastSunday();
    return (att && att.total ? att.total + ' with us last Sunday · ' : '') + (care.openFollowups ? care.openFollowups + ' follow-up' + (care.openFollowups === 1 ? '' : 's') + ' open · ' : '') + (care.newPrayer ? care.newPrayer + ' prayer request' + (care.newPrayer === 1 ? '' : 's') + ' waiting · ' : '');
  }
  function homeSundayBlock() {
    var l = live(); var next = nextSunday(); var kids = kidsSummary(); var rooms = arr(ROOMS);
    var sched = arr(l.schedules).filter(function (x) { var d = x.scheduleDate || x.schedule_date; return !next || !d || isoDay(d) === isoDay(serviceDate(next)); }).slice(0, 6);
    var rostered = sched.reduce(function (t, x) { return t + num(x.assignmentCount || x.rostered); }, 0), confirmed = sched.reduce(function (t, x) { return t + num(x.confirmedCount || x.confirmed); }, 0);
    var checkins = (l.liveCheckins && l.liveCheckins.summary) || {}; var checkedIn = first([checkins.total, checkins.checkedIn, checkins.count], 0);
    var rows = [];
    rows.push(next ? row('ob-church', dayWeek(serviceDate(next)) + ' · ' + serviceTime(next) + ' · ' + (next.serviceName || 'Service'), (next.location || next.campusName || churchName()) + (checkedIn ? ' · ' + checkedIn + ' checked in' : ''), 'ok', checkedIn ? 'Live' : 'Planned', go('life', 'Services')) : row('ob-church', 'No service planned yet', 'Add Sunday under Church Life › Calendar', 'wait', 'Add', go('life', 'Calendar')));
    rows.push(row('ob-people', 'Serving teams', sched.length ? confirmed + ' of ' + rostered + ' confirmed' : 'No roster for this service yet', sched.length ? (confirmed >= rostered && rostered ? 'ok' : 'wait') : 'off', sched.length ? (confirmed >= rostered && rostered ? 'Ready' : 'Remind ' + (rostered - confirmed)) : 'Not yet', sched.length && next && next.id && confirmed < rostered ? ' data-serving-remind="' + esc(next.id) + '"' : go('life', 'Serving')));
    rows.push(row('ob-child', 'Kids church', rooms.length ? rooms.length + (rooms.length === 1 ? ' room' : ' rooms') + (kids.present ? ' · ' + kids.present + ' in rooms now' : ' ready') : 'No rooms set up yet', rooms.length ? 'ok' : 'wait', rooms.length ? 'Ready' : 'Set up', go('life', 'Children')));
    var w = periodWindow(); var sundayIso = next ? isoDay(serviceDate(next)) : '';
    var onCal = calendarItems(w.from, w.to).filter(function (it) { return !(String(it.date || '').slice(0, 10) === sundayIso && (it.type === 'service' || it.type === 'schedule')); });
    rows.push(row('ob-cal', 'Also on the calendar', CAL === null ? 'Loading the church calendar' : onCal.length ? onCal.slice(0, 3).map(function (it) { return dayWeek(calDay(it)).split(' ')[0] + (it.time ? ' ' + it.time : '') + ' ' + calItemTitle(it); }).join(' · ') + (onCal.length > 3 ? ' · +' + (onCal.length - 3) + ' more' : '') : 'Nothing else ' + (PERIOD ? 'in this period' : 'this week'), onCal.length ? 'new' : 'off', onCal.length ? onCal.length + (PERIOD ? ' in period' : ' this week') : 'Quiet', go('life', 'Calendar')));
    return card('', 'This Sunday', next ? dayWeek(serviceDate(next)) : 'Nothing planned', '<div class="rows">' + rows.join('') + '</div><a class="band" data-go-panel="life" data-go-section="Services">Service plan and check-in</a>');
  }
  function homeCareBlock() {
    var l = live(); var care = careCounts(); var people = peopleCounts(); var today = new Date().toDateString();
    var dueToday = care.open.filter(function (r) { var d = dt(r.dueAt); return d && d.toDateString() === today; }).length;
    var visitors = arr(l.profiles).filter(isVisitorProfile).length;
    var rows = [
      row('ob-pray', 'Prayer requests', care.newPrayer ? care.newPrayer + ' waiting for a reply' : 'All answered', care.newPrayer ? 'new' : 'ok', care.newPrayer ? care.newPrayer + ' new' : 'Clear', go('life', 'Prayer')),
      row('ob-people', 'Follow-ups', care.openFollowups ? care.openFollowups + ' open · ' + dueToday + ' due today' : 'Nobody waiting', care.openFollowups ? (dueToday ? 'late' : 'wait') : 'ok', care.openFollowups ? (dueToday ? dueToday + ' today' : 'This week') : 'Clear', go('people', 'Follow-ups')),
      row('ob-cal', 'Apologies', care.apologies ? care.apologies + ' for this Sunday' : 'None this Sunday', care.apologies ? 'wait' : 'ok', care.apologies ? 'Acknowledge' : 'Clear', go('life', 'Apologies')),
      row('ob-people', 'First-time visitors', (people.visitorsMonth || visitors) ? (people.visitorsMonth || visitors) + ' this month · call them this week' : 'No new visitors this month', (people.visitorsMonth || visitors) ? 'new' : 'off', (people.visitorsMonth || visitors) ? 'Call' : 'Quiet', go('people', 'Visitors'))
    ];
    return card('', 'People care', 'Who needs someone this week', '<div class="rows">' + rows.join('') + '</div>');
  }
  function homeLayout() {
    var l = live(); var p = l.portalPreferences && l.portalPreferences.homeLayout;
    var defaults = HOME_DEFAULT;
    var order = defaults.concat(HOME_BLOCKS.map(function (b) { return b.key; }).filter(function (k) { return defaults.indexOf(k) < 0; }));
    var on = {}; order.forEach(function (k) { on[k] = defaults.indexOf(k) >= 0; });
    var custom = !!(p && Array.isArray(p.blocks) && p.blocks.length);
    if (custom) {
      var seen = [];
      p.blocks.forEach(function (b) { var k = b && b.key; if (order.indexOf(k) >= 0 && seen.indexOf(k) < 0) { seen.push(k); on[k] = b.on !== false; } });
      order = seen.concat(order.filter(function (k) { return seen.indexOf(k) < 0; }));
    }
    var range = String((p && p.range) || '1M').toUpperCase(); if (['1W', '1M', '6M', '1Y'].indexOf(range) < 0) range = '1M';
    return { order: order, on: on, range: range, custom: custom };
  }
  function homeLayoutPayload(order, on, range) { return { blocks: order.map(function (k) { return { key: k, on: on[k] !== false }; }), range: range }; }
  function homeSave(layout) {
    var l = live(); l.portalPreferences = Object.assign({}, l.portalPreferences || {}, { homeLayout: layout });
    placeOverviews();
    var save = window.betaSavePortalPreferences; if (typeof save === 'function') save({ homeLayout: layout }).catch(function (err) { if (window.console) console.warn('home preferences not saved', err); });
  }
  function homeRangeSeries(range, months) {
    var l = live();
    if (range === '1Y') return months;
    if (range === '6M') return months.slice(-6);
    if (range === '1M') {
      var weeks = arr(l.growth && l.growth.weeklyTrend).slice(-5).map(function (w) { var d = dt(w.weekStart || w.week_start); return { label: d ? 'w/c ' + d.getDate() + ' ' + d.toLocaleDateString('en-ZA', { month: 'short' }) : 'Week', value: num(w.amount) }; });
      return weeks.length ? weeks : months.slice(-1);
    }
    var days = []; var today = new Date(); today.setHours(0, 0, 0, 0);
    for (var i = 6; i >= 0; i--) { var d = new Date(today); d.setDate(today.getDate() - i); days.push({ key: d.toDateString(), label: d.toLocaleDateString('en-ZA', { weekday: 'short' }), value: 0 }); }
    arr(l.recent).forEach(function (t) { var d = dt(t.paidAt || t.createdAt); if (!d) return; var key = d.toDateString(); days.forEach(function (day) { if (day.key === key) day.value += num(t.amount); }); });
    return days;
  }
  // where each Home card's ↗ goes: the arrows had no destination on Home (no records page below), so they did nothing
  var HOME_GO = { sunday: ['life', 'Services'], care: ['life', 'Care'], close: ['giving', 'Overview'], awaiting: ['giving', 'Transactions'], performance: ['giving', 'Reports'], recon: ['giving', 'Expenses'], timeline: ['giving', 'Overview'], calendar: ['life', 'Services'], recent: ['giving', 'Transactions'], s18: ['giving', 'Transactions'], life: ['life', 'Attendance'] };
  function homeArrow(k, html) { var go = HOME_GO[k]; if (!go || !html) return html; return html.replace('<div class="ic"><span class="ic-go">', '<div class="ic"><span class="ic-go" data-go-panel="' + go[0] + '" data-go-section="' + go[1] + '">').replace('<em class="ic-t">See all</em>', '<em class="ic-t">' + esc(go[1] === 'Overview' ? 'Finance' : go[1]) + '</em>'); }
  function homeAssemble(blocks) {
    Object.keys(blocks).forEach(function (k) { blocks[k] = homeArrow(k, blocks[k]); if (blocks[k]) blocks[k] = blocks[k].replace('<section ', '<section data-home="' + k + '" '); });
    var lay = homeLayout(); var visible = lay.order.filter(function (k) { return lay.on[k] && blocks[k]; });
    // Giving performance is the wide card (two of three places, founder 2026-11-11); when it does not fit in a row, the
    // next one-place card moves up to fill that row, so the wide card always shares a row with one smaller card
    var WIDE = { performance: 2 }; var rows = [], cur = [], used = 0, rest = visible.slice();
    while (rest.length) {
      var w0 = WIDE[rest[0]] || 1;
      if (used + w0 <= 3) { cur.push(rest.shift()); used += w0; }
      else {
        var j = -1; for (var x = 1; x < rest.length; x++) { if (used + (WIDE[rest[x]] || 1) <= 3) { j = x; break; } }
        if (j > 0) { used += WIDE[rest[j]] || 1; cur.push(rest.splice(j, 1)[0]); } else { rows.push(cur); cur = []; used = 0; }
      }
      if (used >= 3) { rows.push(cur); cur = []; used = 0; }
    }
    if (cur.length) rows.push(cur);
    var html = rows.map(function (r, i) { return '<div class="nv-grid ' + (i === 0 ? 'hy' : 'hy2') + '">' + r.map(function (k) { return blocks[k]; }).join('') + '</div>'; }).join('');
    if (!visible.length) html = '<div class="nv-grid hy">' + card('', 'Nothing on Home', 'Every block is switched off', '<div class="rows">' + quiet('ob-more', 'Home is empty', 'Switch a block back on below') + '</div>') + '</div>';
    return '<div class="sunset-overview" data-sunset="home">' + html + homeCustomiser(lay) + '</div>';
  }
  function homeCustomiser(lay) {
    if (!homeEditing) return '<div class="home-custom"><a class="btn ghost" data-home-customise><i class="ti ti-adjustments"></i> Customise Home</a></div>';
    var d = homeDraft || (homeDraft = { order: lay.order.slice(), on: Object.assign({}, lay.on) });
    var rows = d.order.map(function (k, i) {
      if (noMoney() && MONEY_BLOCKS.indexOf(k) !== -1) return '';
      var b = HOME_BLOCKS.filter(function (x) { return x.key === k; })[0]; var on = d.on[k] !== false;
      return '<div data-home-key="' + k + '"' + (on ? '' : ' class="dim"') + '>' + svg('ob-more') + '<span><b>' + esc(b.title) + '</b><small>' + esc(b.meta) + '</small></span>' +
        '<span class="home-acts"><button type="button" data-home-move="up" title="Move up"' + (i === 0 ? ' disabled' : '') + '><i class="ti ti-chevron-up"></i></button><button type="button" data-home-move="down" title="Move down"' + (i === d.order.length - 1 ? ' disabled' : '') + '><i class="ti ti-chevron-down"></i></button>' +
        '<button type="button" data-home-toggle title="' + (on ? 'Hide' : 'Show') + '">' + stw(on ? 'ok' : 'off', on ? 'On' : 'Off') + '</button></span></div>';
    }).join('');
    return '<div class="nv-grid hy2 home-edit" style="grid-template-columns:1fr">' + card('', 'Show on Home', 'Your blocks and their order · saved to your admin profile', '<div class="rows">' + rows + '</div><div class="home-edit-actions"><a class="btn" data-home-save>Save</a><a class="btn ghost" data-home-reset>Back to the standard layout</a><a class="btn ghost" data-home-cancel>Cancel</a></div>') + '</div>';
  }
  function homeEditAction(e) {
    var t = e.target;
    var rg = t.closest('.sunset-overview[data-sunset="home"] [data-range]'); if (rg) { var lay = homeLayout(); homeSave(homeLayoutPayload(lay.order, lay.on, rg.getAttribute('data-range'))); return true; }
    if (t.closest('[data-home-customise]')) { homeEditing = true; homeDraft = null; placeOverviews(); return true; }
    if (t.closest('[data-home-cancel]')) { homeEditing = false; homeDraft = null; placeOverviews(); return true; }
    if (t.closest('[data-home-reset]')) { homeEditing = false; homeDraft = null; homeSave(null); return true; }
    if (t.closest('[data-home-save]')) { var d = homeDraft; homeEditing = false; homeDraft = null; if (d) homeSave(homeLayoutPayload(d.order, d.on, homeLayout().range)); else placeOverviews(); return true; }
    var mv = t.closest('[data-home-move]'); var rowEl = t.closest('[data-home-key]');
    if (mv && rowEl && homeDraft) { var k = rowEl.getAttribute('data-home-key'); var i = homeDraft.order.indexOf(k); var j = mv.getAttribute('data-home-move') === 'up' ? i - 1 : i + 1; if (i >= 0 && j >= 0 && j < homeDraft.order.length) { homeDraft.order.splice(i, 1); homeDraft.order.splice(j, 0, k); placeOverviews(); } return true; }
    if (t.closest('[data-home-toggle]') && rowEl && homeDraft) { var key = rowEl.getAttribute('data-home-key'); homeDraft.on[key] = homeDraft.on[key] === false; placeOverviews(); return true; }
    return false;
  }
  function tlRow(title, p, right) { return '<div><div class="h"><b>' + esc(title) + '</b>' + (right !== undefined && right !== null ? right : '<span class="num">' + p + '%</span>') + '</div>' + '' + '</div>'; }
  function taxYear() { var d = new Date(); var y = d.getMonth() >= 2 ? d.getFullYear() : d.getFullYear() - 1; return y + '/' + String(y + 1).slice(2); }
  function weekDays() { var out = []; var s = new Date(); s.setDate(s.getDate() - ((s.getDay() + 6) % 7)); var busy = {}; arr(live().services).concat(arr(live().events)).forEach(function (x) { var d = dt(serviceDate(x) || x.startsAt); if (d) busy[d.toDateString()] = true; }); var e7 = new Date(s); e7.setDate(s.getDate() + 6); calendarItems(isoLocal(s), isoLocal(e7)).forEach(function (it) { var d = dt(calDay(it)); if (d) busy[d.toDateString()] = true; }); for (var i = 0; i < 7; i++) { var d = new Date(s); d.setDate(s.getDate() + i); out.push({ day: d.getDate(), today: d.toDateString() === new Date().toDateString(), busy: !!busy[d.toDateString()] }); } return out; }
  function todaySchedule() {
    var items = []; var today = new Date().toDateString();
    pendingCounts().forEach(function (c) { items.push({ title: 'Witness ' + (c.serviceName || 'Sunday') + ' cash count', time: hhmm(c.submittedAt) || '12:05', tag: 'Finance', done: false }); });
    careCounts().open.filter(function (r) { var d = dt(r.dueAt); return d && d.toDateString() === today; }).slice(0, 2).forEach(function (r) { items.push({ title: (r.title || 'Follow-up') + ' · ' + (r.personName || r.memberName || 'Member'), time: hhmm(r.dueAt) || '15:00', tag: 'Care', done: false }); });
    arr(live().services).filter(function (s) { var d = dt(serviceDate(s)); return d && d.toDateString() === today; }).forEach(function (s) { items.push({ title: (s.serviceName || 'Service'), time: serviceTime(s), tag: 'Church Life', done: dt(s.endsAt || s.endedAt) ? dt(s.endsAt || s.endedAt) < new Date() : false }); });
    /* calendar activities (prayer and fasting, meetings, outreach); services made from the calendar are already above */
    var todayIso = isoLocal(new Date()); var nowHm = hhmm(new Date());
    calendarItems(todayIso, todayIso).filter(function (it) { return it.type === 'activity' && it.kind !== 'SERVICE'; }).forEach(function (it) { items.push({ title: calItemTitle(it), time: it.time || '', tag: 'Calendar', done: !!(it.endTime && it.endTime < nowHm) }); });
    items.sort(function (a, b) { return String(a.time || '99:99').localeCompare(String(b.time || '99:99')); });
    var done = items.filter(function (i) { return i.done; }).length;
    return { items: items.slice(0, 3), done: done, total: items.length };
  }

  /* ---------- overview: Finance ---------- */
  // A row of figures (portal demo, founder 2026-11-11 "see how minimal"): the word, the number, one quiet line
  // a page's figures sit inside its main card, above the graph or the rows, as on Home's "Giving performance" and
  // "Church Life this week" (founder 2026-11-16, pointing at Home: "this design remains best")
  function figKpis(items) { return '<div class="kpis" style="grid-template-columns:repeat(' + items.length + ',minmax(0,1fr))">' + items.map(function (x) { return '<div><span>' + esc(x[0]) + '</span><b class="num">' + esc(x[1]) + '</b>' + (x[2] ? '<small>' + esc(x[2]) + '</small>' : '') + '</div>'; }).join('') + '</div>'; }
  // Home's top blocks ("Awaiting you", "November close"): a title, the corner button, one large figure and rows
  function bigCard(title, big, line, rowsHtml, attr) {
    return card('', title, '', '<div class="close-num"><b class="num">' + esc(big) + '</b>' + (line ? '<span>' + esc(line) + '</span>' : '') + '</div>' + (rowsHtml ? '<div class="rows">' + rowsHtml + '</div>' : ''), attr);
  }
  function figTiles(items) { return '<div class="ov-tiles">' + items.map(function (x) { return '<div class="ov-tile"><span>' + esc(x[0]) + '</span><b class="num">' + esc(x[1]) + '</b>' + (x[2] ? '<small>' + esc(x[2]) + '</small>' : '') + '</div>'; }).join('') + '</div>'; }
  function barsOf(series, label, value) {
    var max = Math.max.apply(null, series.map(value).concat([1]));
    // every column chart is the same: slim bars centred in their slot (the --n layout), never slabs as wide as the card
    var slots = Math.max(1, series.length);
    return '<div class="bars" style="--n:' + slots + '">' + (series.length ? series.map(function (x, i) { return '<i style="height:' + Math.max(4, Math.round((value(x) / max) * 100)) + '%"' + (i === series.length - 1 ? ' class="on"' : '') + ' data-l="' + esc(label(x)) + '"></i>'; }).join('') : '<i style="height:4%"></i>') + '</div><div class="bars-l" style="--n:' + slots + '">' + series.map(function (x) { return '<span>' + esc(label(x)) + '</span>'; }).join('') + '</div>';
  }
  /* Money in and out by month (founder 2026-11-17: "why we dont have income and expense graph in book/finance"):
     two bars a month, in beside out, in the colours the branch table already uses for in and out. */
  var INOUT = null, INOUT_KEY = '', INOUT_AT = 0;
  function inOutBranch() { var h = window.betaBranchHelpers; return (h && h.current && h.current()) || ''; }
  function loadInOut(force) {
    if (!IS_ADMIN) return;
    var b = inOutBranch(), key = 'b:' + b;
    if (!force && INOUT_KEY === key) return;
    INOUT_KEY = key; INOUT_AT = Date.now();
    api('/api/admin/finance/in-out?months=12' + (b ? '&campusId=' + encodeURIComponent(b) : '')).then(function (d) { if (INOUT_KEY !== key) return; INOUT = arr(d && d.months); placeOverviews(); }).catch(function () { INOUT = INOUT || []; });
  }
  // the figures change when money is recorded: ask again after the portal reloads its data (not more than every 5 s)
  document.addEventListener('beta:live-rendered', function (e) { if (INOUT_KEY && e && e.detail && e.detail.panel === 'all' && Date.now() - INOUT_AT > 5000) loadInOut(true); });
  function inOutCard() {
    loadInOut(false);
    var months = arr(INOUT);
    var now = months[months.length - 1] || { moneyIn: 0, moneyOut: 0, net: 0 };
    var top = Math.max.apply(null, months.map(function (m) { return Math.max(num(m.moneyIn), num(m.moneyOut)); }).concat([1]));
    var name = function (m) { var d = dt(String(m.month) + '-01T00:00:00'); return d ? d.toLocaleDateString('en-ZA', { month: 'short' }) : ''; };
    var bar = function (m, cls, word, v) { return '<i class="' + cls + '" style="height:' + Math.max(2, Math.round(num(v) / top * 100)) + '%" data-l="' + esc(name(m) + ' ' + word) + '" data-v="' + esc(money(num(v))) + '"></i>'; };
    var chart = months.length
      ? '<div class="bars duo" style="--n:' + (months.length * 2) + '">' + months.map(function (m) { return bar(m, 'in', 'in', m.moneyIn) + bar(m, 'out', 'out', m.moneyOut); }).join('') + '</div><div class="bars-l" style="--n:' + months.length + '">' + months.map(function (m) { return '<span>' + esc(name(m)) + '</span>'; }).join('') + '</div>'
      : '<div class="bars" style="--n:1"><i style="height:4%"></i></div>';
    return card('', 'Money in and out', 'Last 12 months', figKpis([
      ['Money in', money(num(now.moneyIn)), monthName()],
      ['Money out', money(num(now.moneyOut)), monthName()],
      ['Net', money(num(now.net)), monthName()]
    ]) + '<span class="br-key io-key"><i class="in"></i>in <i class="out"></i>out</span>' + chart, go('giving', 'Reports'));
  }
  function financeOverview() {
    var l = live(); var ts = l.totalsSummary || {}; var ov = (l.growth && l.growth.overview) || {};
    var total = first([ts.currentMonthTotal, ov.thisMonthAmount], 0), gifts = first([ts.currentMonthCount, ov.thisMonthCount], arr(l.recent).length), avg = gifts ? Math.round(total / gifts) : 0;
    var series = monthlySeries(); var prev = series.length > 1 ? series[series.length - 2].value : 0; var d1 = prev ? Math.round(((total - prev) / prev) * 100) : 0;
    var firstTime = first([ov.firstTimeGivers, ov.newGivers, ov.firstTimeGiversThisMonth], 0);
    var rails = arr(ov.providerBreakdown).length ? arr(ov.providerBreakdown).map(function (r) { return { name: methodName({ method: r.provider || r.method || r.channel }), total: first([r.total, r.amount], 0) }; }) : railsFromRecent();
    var railsTotal = rails.reduce(function (s, r) { return s + r.total; }, 0) || 1;
    var funds = arr(l.funds).filter(function (f) { return f.active !== false; }).sort(function (a, b) { return (num(b.monthlyTarget) > 0) - (num(a.monthlyTarget) > 0); }).slice(0, 4).map(function (f) { var t = arr(l.totals).filter(function (x) { return String(x.fundId || x.id || '') === String(f.id); })[0]; var got = first([t && t.currentMonthTotal, f.currentMonthTotal], 0); var target = first([f.monthlyTarget, f.targetAmount, f.target, f.goalAmount], 0); return { name: f.name || f.code, got: got, target: num(target) }; });
    var rg = l.recurringGivings || {}; var plans = arr(rg.recurringGivings); var active = plans.filter(function (p) { return /active/i.test(String(p.status || 'active')); }); var failing = plans.filter(function (p) { return /fail|past_due|retry/i.test(String(p.status || '')); }); var paused = plans.filter(function (p) { return /pause/i.test(String(p.status || '')); });
    var monthly = active.reduce(function (s, p) { return s + num(p.amount); }, 0); var nextRun = active.map(function (p) { return dt(p.nextChargeAt || p.nextRunAt || p.next_charge_at); }).filter(Boolean).sort(function (a, b) { return a - b; })[0];
    var all = arr(l.recent);
    var isOk = function (t) { return txKind(t).kind === 'ok' && !/cash/i.test(methodName(t)); }, isWait = function (t) { return txKind(t).kind === 'wait'; }, isCash = function (t) { return /cash/i.test(methodName(t)); };
    var refunds = refundRequests(), isRefund = function (t) { return refunds.indexOf(t) >= 0; };
    var counts = { all: all.length, ok: all.filter(isOk).length, wait: all.filter(isWait).length, counted: all.filter(isCash).length, refunds: refunds.length };
    var tab = txState.tab, q = String(txState.q || '').trim().toLowerCase();
    var br = branchesOn(), brPick = br ? String(txState.branch || '') : '';
    var recent = all.filter(tab === 'ok' ? isOk : tab === 'wait' ? isWait : tab === 'counted' ? isCash : tab === 'refunds' ? isRefund : function () { return true; }).filter(function (t) {
      if (brPick && String(t.campusId || '') !== brPick) return false;
      if (!q) return true;
      return [t.payerName, t.memberName, t.giverName, t.fundName, t.fund, t.reference, t.providerReference, t.mPaymentId, methodName(t), String(t.amount || ''), money2(t.amount)].join(' ').toLowerCase().indexOf(q) >= 0;
    });
    var txTab = function (key, label) { return '<span role="tab" tabindex="0" data-tx-tab="' + key + '"' + (tab === key ? ' class="on"' : '') + '>' + label + '<b>' + counts[key] + '</b></span>'; };
    var filtered = tab !== 'all' || q || brPick;
    // portal demo: four figures, then Giving by week and By fund; Transactions and Recurring have pages of their own
    void counts; void txTab; void filtered; void recent;
    var monthStart = new Date(); monthStart.setDate(1); monthStart.setHours(0, 0, 0, 0);
    var paidOut = arr(l.payouts && l.payouts.payouts).filter(function (r) { var d = dt(r.paidAt || r.settledAt || r.createdAt); return d && d >= monthStart && !/fail|pending|queued|processing/i.test(String(r.status || '')); });
    var paidOutTotal = paidOut.reduce(function (t, r) { return t + num(r.amount || r.netAmount || r.total); }, 0);
    var cashWait = pendingCash(); var cashWaitTotal = cashWait.reduce(function (t, r) { return t + num(r.amount); }, 0);
    var weeks = arr(l.growth && l.growth.weeklyTrend).slice(-8).map(function (w) { var d = dt(w.weekStart || w.week_start); return { label: d ? d.getDate() + ' ' + d.toLocaleDateString('en-ZA', { month: 'short' }) : 'Week', value: num(w.amount) }; });
    return '<div class="sunset-overview" data-sunset="finance">' +
      '<div class="sunset-page-head"><div><h3>Finance overview</h3><p>Live totals, trends, giving methods and month checks.</p></div><div class="acts"><a class="chip"' + jump('recordGiving', 'giving', 'Transactions') + '>Record giving</a><a class="chip"' + go('giving', 'Reports') + '>Reports</a></div></div>' +
      // Home's layout (founder 2026-11-16: "Home, top to bottom"): three tall blocks, then the wide graph with its
      // figures inside and a side block
      '<div class="nv-grid hy">' +
      bigCard('Given in ' + monthName(), money(total), gifts + ' gift' + (gifts === 1 ? '' : 's') + (d1 ? ' · ' + (d1 > 0 ? '+' : '') + d1 + '% on last month' : ''),
        rails.slice(0, 3).map(function (r) { return row('ob-coins', r.name, money(r.total) + ' · ' + pct(r.total, railsTotal) + '%'); }).join(''), go('giving', 'Transactions')) +
      bigCard('Paid out to the bank', money(paidOutTotal), paidOut.length + ' payout' + (paidOut.length === 1 ? '' : 's'),
        row('ob-bank', 'Waiting to be counted', money(cashWaitTotal) + ' · ' + cashWait.length + ' cash gift' + (cashWait.length === 1 ? '' : 's')), go('giving', 'Payouts')) +
      bigCard('Recurring', money(monthly), 'a month · ' + active.length + ' plan' + (active.length === 1 ? '' : 's'),
        row('ob-cal', 'Next run', nextRun ? dayWeek(nextRun) : 'No run scheduled') +
        (failing.length ? row('ob-statement', 'Failing', failing.length + ' plan' + (failing.length === 1 ? '' : 's'), 'late', 'Failing') : '') +
        (paused.length ? row('ob-clock', 'Paused', paused.length + ' plan' + (paused.length === 1 ? '' : 's')) : ''), go('giving', 'Recurring')) +
      '</div>' +
      '<div class="nv-grid hy2" style="grid-template-columns:1fr">' + inOutCard() + '</div>' +
      '<div class="nv-grid hy2">' +
      card('', 'Giving by week', 'Settled to the church\'s bank, all channels', figKpis([
        ['Gifts', String(gifts), monthName()],
        ['Average gift', money(avg), 'this month'],
        ['First-time givers', String(firstTime), 'this month']
      ]) + barsOf(weeks, function (w) { return w.label; }, function (w) { return w.value; })) +
      card('', 'By fund', monthName() + ' so far', '<div class="rows">' + (funds.length ? funds.map(function (f) { return row(fundIllo(f.name), f.name, (f.target ? Math.min(100, pct(f.got, f.target)) + '% · ' + money(f.got) + ' of ' + money(f.target) : money(f.got) + ' this month')); }).join('') : row('ob-coins', 'No funds yet', 'Add a fund so members can give to it', 'off', 'Add', go('giving', 'Funds'))) + '</div>') +
      '</div>' +
      (br ? byBranchSection() : '') +
      '</div>';
  }
  /* Branches on money (stage 1): money in and out per branch this month; only when a church has two or more. */
  function branchesOn() { var h = window.betaBranchHelpers; return !!(h && h.has()); }
  function branchLabel(id) { var h = window.betaBranchHelpers; return (h && id && h.nameFor(id)) || 'Main'; }
  function branchSelect(current) {
    var h = window.betaBranchHelpers; var list = h ? h.list() : [];
    return '<select class="chip" data-tx-branch aria-label="Show one branch"><option value="">All branches</option>' + list.map(function (b) { return '<option value="' + esc(b.id) + '"' + (b.id === current ? ' selected' : '') + '>' + esc(b.name) + '</option>'; }).join('') + '</select>';
  }
  function byBranchSection() {
    var fb = live().financeBranches || {}; var rows = arr(fb.rows).filter(function (r) { return r.active !== false || r.moneyIn || r.moneyOut; });
    if (!rows.length) return '';
    var top = Math.max.apply(null, rows.map(function (r) { return Math.max(num(r.moneyIn), num(r.moneyOut)); }).concat([1]));
    var body = rows.map(function (r) {
      var inW = Math.round(num(r.moneyIn) / top * 100), outW = Math.round(num(r.moneyOut) / top * 100);
      return '<tr><td><span class="name">' + esc(r.name) + '</span>' + (r.isMain ? ' <em class="stw off">main</em>' : '') + '</td>' +
        '<td class="r num">' + money(num(r.giving)) + '<small class="br-sub">' + num(r.gifts) + ' gift' + (num(r.gifts) === 1 ? '' : 's') + '</small></td>' +
        '<td class="r num">' + money(num(r.otherIncome)) + '</td>' +
        '<td class="r num">' + money(num(r.spending)) + '</td>' +
        '<td class="r num">' + money(num(r.payroll)) + '</td>' +
        '<td class="br-bars"><span class="in" style="width:' + inW + '%"></span><span class="out" style="width:' + outW + '%"></span></td>' +
        '<td class="r num"><b>' + money(num(r.net)) + '</b></td></tr>';
    }).join('');
    return '<section class="card sunset br-card" style="margin-top:14px"><h3>By branch</h3><div class="sub">' + esc(monthName()) + ' so far · money without a branch counts at the main branch</div>' +
      '<div class="br-wrap"><table class="tbl full"><thead><tr><th>Branch</th><th class="r">Giving</th><th class="r">Other income</th><th class="r">Spending</th><th class="r">Payroll</th><th><span class="br-key"><i class="in"></i>in <i class="out"></i>out</span></th><th class="r">Net</th></tr></thead><tbody>' + body + '</tbody></table></div></section>';
  }
  // Fills the top-bar branch switcher from the branches this person can see; "All branches" clears the filter.
  // The name of the branch picked in the menu next to the date ('' = every branch).
  function branchPicked() { var h = window.betaBranchHelpers; var id = h && h.has && h.has() && h.current && h.current(); return id ? (h.nameFor && h.nameFor(id)) || 'This branch' : ''; }
  function syncBranchSwitch() {
    var sel = $('.nv-top [data-branch-switch]'); var h = window.betaBranchHelpers; if (!sel || !h) return;
    var list = h.list(); var cur = h.current ? h.current() : '';
    if (list.length < 2) { sel.hidden = true; return; }
    var limited = h.limited && h.limited();
    var html = '<option value="">' + (limited ? 'All my branches' : 'All branches') + '</option>' + list.map(function (b) { return '<option value="' + esc(b.id) + '"' + (b.id === cur ? ' selected' : '') + '>' + esc(b.name) + '</option>'; }).join('');
    if (sel.getAttribute('data-html') !== html) { sel.innerHTML = html; sel.setAttribute('data-html', html); }
    sel.value = cur || ''; sel.hidden = false;
    // when one branch is chosen, say so plainly under the top bar, with the way back
    var bar = $('.nv-branch-bar'); var top = $('.nv-top');
    if (cur && top) {
      if (!bar) { bar = document.createElement('div'); bar.className = 'nv-branch-bar'; top.parentNode.insertBefore(bar, top.nextSibling); }
      bar.innerHTML = '<i class="ti ti-building-community" aria-hidden="true"></i><span>Showing <b>' + esc(h.nameFor(cur)) + '</b> only: giving, spending, people, services and attendance for this branch.</span><button type="button" class="btn" data-branch-clear>Show every branch</button>';
    } else if (bar) bar.remove();
  }
  /* Messages running low or paused: a bar at the top of Home with the way to buy more (founder 2026-09-27). Only
     admins get the messaging feed, so pastors and staff never see it. Low = under a fifth of this month's plan left,
     counting bought messages too. */
  function msgCount(n) { return Math.round(num(n)).toLocaleString('en-ZA'); }
  function syncMessageBar() {
    var top = $('.nv-top'); var bar = $('.nv-msg-bar'); var panel = $('.panel.active');
    var m = live().messagePacks || null; var allowance = num(m && m.allowance); var left = num(m && m.remaining);
    var onHome = panel && panel.getAttribute('data-panel') === 'home';
    var low = m && allowance > 0 && (m.capped || left <= Math.max(10, Math.ceil(allowance * 0.2)));
    if (!top || !onHome || !low) { if (bar) bar.remove(); return; }
    var text = m.capped
      ? msgWords() + ' <b>paused</b>: this month\'s ' + msgCount(allowance) + ' messages are used. Members get app notifications until ' + esc(m.resetsOn || 'the 1st') + '.'
      : 'Messages running low: <b>' + msgCount(left) + ' of ' + msgCount(allowance) + '</b> left this month' + (smsOn() ? ' (an SMS uses four)' : '') + '. When they run out, reminders go by app notification only.';
    var html = '<i class="ti ti-message-exclamation" aria-hidden="true"></i><span>' + text + '</span><button type="button" class="btn"' + jump('buyMessages', 'home', '') + '>Buy more messages</button>';
    if (!bar) { bar = document.createElement('div'); bar.className = 'nv-branch-bar nv-msg-bar'; var after = $('.nv-branch-bar:not(.nv-msg-bar)') || top; after.parentNode.insertBefore(bar, after.nextSibling); }
    if (bar.getAttribute('data-html') !== html) { bar.innerHTML = html; bar.setAttribute('data-html', html); }
    bar.classList.toggle('is-paused', !!m.capped);
  }
  document.addEventListener('beta:live-rendered', function () { try { syncMessageBar(); } catch (_e) {} });
  document.addEventListener('click', function (e) { if (e.target.closest && e.target.closest('.nv-top .nav, [data-go-panel], .rail')) window.setTimeout(function () { try { syncMessageBar(); } catch (_e) {} }, 80); });
  window.addEventListener('hashchange', function () { try { syncMessageBar(); } catch (_e) {} });
  // Pop-up forms (new look, forms demo): the header carries a drawing that says what the form is about, chosen from
  // its title; a form whose title matches nothing keeps a plain header rather than a picture that means something else.
  var FORM_ART = [[/refund/i, 'ob-statement'], [/giv|gift|tithe|offering|cash|fund|pledge|donat/i, 'ob-coins'], [/expense|invoice|bill|payment|purchase|budget|ledger|journal/i, 'ob-statement'],
    [/child|kid/i, 'ob-child'], [/member|person|people|visitor|household|follow|admin|access|staff/i, 'ob-people'], [/service|attendance|check/i, 'ob-church'],
    [/event|ticket|camp/i, 'ob-tent'], [/project/i, 'ob-roof'], [/prayer/i, 'ob-pray'], [/calendar|activity|date/i, 'ob-cal'], [/message|broadcast|sms|whatsapp|email/i, 'ob-mail'], [/form/i, 'ob-checklist'],
    // CRM, owner and team forms (2026-11-11, 'all forms make sure they are like demo'): used only when nothing above matched
    [/call|voicemail|no answer/i, 'ob-call'], [/reply|chat/i, 'ob-chat'], [/demo/i, 'ob-laptop'], [/visit|lead|church|stage|won\b/i, 'ob-church'], [/lost|delete|remove/i, 'ob-bell'],
    [/idea/i, 'ob-ask'], [/proposal|rating|certificate/i, 'ob-cert'], [/note|comment/i, 'ob-statement'], [/denomination|network/i, 'ob-people'], [/rep\b|assign|give .* to/i, 'ob-globe'],
    [/kit|hardware|device|machine/i, 'ob-tools'], [/claim|leave|hours|payslip|salary|pay\b/i, 'ob-statement'], [/sign.?up|onboard|link/i, 'ob-profile']];
  function dressFormHeads() {
    $$('.beta-form-modal__head:not([data-art]), .beta-form-panel.is-form .page-head:not([data-art])').forEach(function (head) {
      head.setAttribute('data-art', '1');
      var h = $('h3', head) || $('h2', head); var title = h ? h.textContent : '';
      var hit = FORM_ART.filter(function (r) { return r[0].test(title); })[0];
      if (hit) head.insertAdjacentHTML('afterbegin', '<span class="form-art">' + svg(hit[1]) + '</span>');
    });
  }
  if (window.MutationObserver) new MutationObserver(function () { if (document.querySelector('.beta-form-modal__head:not([data-art]), .beta-form-panel.is-form .page-head:not([data-art])')) dressFormHeads(); }).observe(document.body, { childList: true, subtree: true });
  document.addEventListener('click', function () { window.setTimeout(function () { try { dockActions(); } catch (_e) {} }, 250); });
  // the header card names the open page: redraw it when a page pill, a tab or a link to a page is clicked
  document.addEventListener('click', function (e) { if (e.target.closest && e.target.closest('.section-tabs button, .nv-top .nav, [data-go-panel], [data-go-section]')) window.setTimeout(function () { try { placeHeroes(); } catch (_e) {} }, 60); });
  document.addEventListener('click', function (e) { if (e.target.closest && e.target.closest('[data-branch-clear]')) { var h = window.betaBranchHelpers; if (h && h.set) h.set(''); } });
  document.addEventListener('beta:live-rendered', function () { try { syncBranchSwitch(); } catch (_e) {} });
  document.addEventListener('change', function (e) { var sel = e.target.closest && e.target.closest('[data-branch-switch]'); if (!sel) return; var h = window.betaBranchHelpers; if (h && h.set) h.set(sel.value); });
  function railsFromRecent() { var map = {}; arr(live().recent).forEach(function (t) { if (txKind(t).kind !== 'ok') return; var k = methodName(t); map[k] = (map[k] || 0) + num(t.amount); }); return Object.keys(map).map(function (k) { return { name: k, total: map[k] }; }).sort(function (a, b) { return b.total - a.total; }); }

  /* ---------- overview: People ---------- */
  var dirState = { open: '', kind: 'members', q: '', page: 0, minOpen: '', minSaving: '', min: '' };
  var txState = { tab: 'all', q: '' };
  function personKeyOf(m) { return String((m && (m.memberPk || m.member_pk || m.id)) || '').trim(); }
  function dirOpenMember(key) {
    dirState.open = String(key || '').trim(); placeOverviews(); placeSubviews();
    var sheet = $('.person-sheet'); if (sheet && sheet.scrollIntoView) sheet.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
  // The person, in the lock's row language: who they are, how to reach them, household, groups, journey, giving.
  // Edit profile opens the beta's full form; Move to visitors / Mark as member fixes a wrong registration.
  function personSheet(l) {
    if (!dirState.open) return '';
    var p = arr(l.profiles).filter(function (m) { return personKeyOf(m) === dirState.open; })[0];
    if (!p) return '';
    var key = personKeyOf(p), nm = p.fullName || p.name || 'Member', visitor = isVisitorProfile(p);
    var joined = dt(p.joinDate || p.joinedAt || p.memberCreatedAt || p.createdAt);
    var sub = [visitor ? 'Visitor' : 'Member', p.memberId || '', joined ? 'joined ' + joined.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }).replace(/,/g, '') : ''].filter(Boolean).join(' · ');
    var contact = [p.phone, p.whatsappNumber && p.whatsappNumber !== p.phone ? 'WhatsApp ' + p.whatsappNumber : '', p.email].filter(Boolean).join(' · ') || 'No phone or email yet';
    var address = [p.addressLine1, p.suburb, p.city].filter(Boolean).join(', ');
    var household = [p.householdName ? p.householdName + (p.householdRole ? ' · ' + String(p.householdRole).toLowerCase() : '') : '', p.childrenCount ? p.childrenCount + (p.childrenCount === 1 ? ' child' : ' children') : '', address].filter(Boolean).join(' · ') || 'No household or address yet';
    var tags = arr(p.ministryTags || p.groups || p.groupNames).map(function (t) { return typeof t === 'string' ? t : (t && (t.name || t.label)) || ''; }).filter(Boolean);
    var bapt = String(p.baptismStatus || '').toUpperCase();
    var attended = dt(p.lastCheckInAt || p.lastAttendedAt);
    var journey = [joined ? 'Joined ' + dayShort(joined) + ' ' + joined.getFullYear() : 'Join date not recorded', attended ? 'last attended ' + dayShort(attended) : 'no check-in yet', bapt === 'YES' ? 'baptised' : bapt === 'NO' ? 'not baptised' : '', p.notes ? String(p.notes).slice(0, 90) : ''].filter(Boolean).join(' · ');
    var lastGift = dt(p.lastGiftAt || p.lastGivingAt);
    // messages: the person's own yes or STOP, and where it was given (founder 2026-10-19: visitors asked at the desk)
    var said = dt(p.whatsappConsentAt), stopped = dt(p.whatsappOptedOutAt);
    var whereSaid = p.whatsappConsentSource === 'kiosk_visitor_keep_in_touch' || p.whatsappConsentSource === 'kiosk_visitor_checkin' ? (p.whatsappConsentDevice || 'door tablet') : /member_app/.test(String(p.whatsappConsentSource || '')) ? 'in the app' : p.whatsappConsentSource ? 'recorded by the church' : '';
    var messages = stopped ? 'Stopped by WhatsApp reply · ' + dayShort(stopped) + ' ' + stopped.getFullYear() + ' · no messages'
      : p.whatsappOptIn ? 'Agreed to WhatsApp' + (said ? ' · ' + dayShort(said) + ' ' + said.getFullYear() : '') + (whereSaid ? ' · ' + whereSaid : '')
      : 'No messages · not asked, or said no';
    var giving = [lastGift ? 'Last gift ' + dayShort(lastGift) : 'No gift on record', p.givingFrequency ? String(p.givingFrequency).toLowerCase() : ''].filter(Boolean).join(' · ');
    return '<div class="person-sheet" data-person-sheet="' + esc(key) + '"><div class="ps-head"><span class="av">' + esc(initials(nm)) + '</span><div><b>' + esc(nm) + '</b><span class="sub">' + esc(sub) + '</span></div>' + stw(visitor ? 'new' : 'ok', visitor ? 'Visitor' : 'Member') + '<button type="button" class="ps-x" data-dir-close title="Close"><i class="ti ti-x"></i></button></div>' +
      '<div class="rows">' + row('ob-people', 'Contact', contact) + row('ob-house', 'Household', household) + row('ob-more', 'Groups and ministries', tags.length ? tags.join(' · ') : 'None yet') + row('ob-cal', 'Journey', journey) + row('ob-gift', 'Giving', giving) + row('ob-chat', 'Messages', messages) + '</div>' +
      '<div class="row-acts"><button type="button" class="primary" data-person-action="edit" data-person-id="' + esc(key) + '">Edit profile</button>' +
      (visitor ? '<button type="button" data-person-action="mark-member" data-person-id="' + esc(key) + '">Mark as member</button>' : '<button type="button" data-person-action="mark-visitor" data-person-id="' + esc(key) + '">Move to visitors</button>') +
      '<button type="button" data-dir-close>Close</button></div></div>';
  }
  // ---- People: the directory and the side cards are shared by the overview (Members) and the Visitors sub-page ----
  function peopleSideCards(p, care) {
    var joinPct = p.visitorsMonth ? pct(p.joined60, p.visitorsMonth) : 0;
    var followRows = care.open.slice(0, 4).map(function (r) { var d = dt(r.dueAt); var overdue = d && d < new Date(); var kind = overdue ? 'late' : /NEW_CONVERT|WELCOME/i.test(String(r.followupType || '')) ? 'new' : 'wait'; var word = overdue ? 'Overdue' : d ? (d.toDateString() === new Date().toDateString() ? 'Today' : dayWeek(d).split(' ')[0]) : 'New'; return row('ob-people', r.personName || r.memberName || r.visitorName || 'Member', [String(r.title || r.followupType || 'Follow-up').replace(/_/g, ' ').replace(/:\s*.*$/, ''), r.assignedMemberName].filter(Boolean).join(' · '), kind, word); });
    if (!followRows.length) followRows.push(row('ob-people', 'Nobody waiting', 'New visitors and care needs land here', 'ok', 'Clear'));
    return card('', 'Visitors to members', p.visitorsMonth + ' visited this month', '<div class="close-num"><b class="num">' + p.joined60 + '</b><span>joined within 60 days</span></div>' + bricks(joinPct, 10) + '<p class="fine">' + joinPct + '% of visitors join. ' + p.returned + ' came a second time. The kiosk\'s new-convert tag adds ' + care.newConverts + ' to Care automatically.</p>') +
      card('', 'Follow-ups', care.openFollowups + ' open · ' + care.dueWeek + ' due this week', '<div class="rows">' + followRows.join('') + '</div>');
  }
  /* Ministries straight from the directory: the cell lists what the person serves in, and opens a dropdown of
     the church's volunteer teams. Each tick saves on its own (a PUT with only ministryTags leaves the rest of the
     profile as it is). Tags typed before a team existed stay in the list, ticked. */
  // All tags as stored (member, visitors and new_convert decide a person's type), and the ministries alone for show.
  function allTagsOf(m) { return arr(m && (m.ministryTags || m.ministry_tags)).map(function (t) { return String((t && (t.name || t.label)) || t || '').trim(); }).filter(Boolean); }
  var SYSTEM_TAGS = { member: 1, members: 1, visitor: 1, visitors: 1, new_convert: 1, 'new convert': 1, 'new-convert': 1 };
  function ministryTagsOf(m) { return allTagsOf(m).filter(function (t) { return !SYSTEM_TAGS[t.toLowerCase()]; }); }
  function ministryChoices(m) {
    var names = arr(live().ministries).filter(function (r) { return r && r.active !== false && (r.name || r.code); }).map(function (r) { return String(r.name || r.code).trim(); });
    ministryTagsOf(m).forEach(function (t) { if (!names.some(function (n) { return n.toLowerCase() === t.toLowerCase(); })) names.push(t); });
    return names;
  }
  function ministryCell(m) {
    var key = personKeyOf(m); var tags = ministryTagsOf(m); var open = dirState.minOpen === key;
    var has = function (n) { return tags.some(function (t) { return t.toLowerCase() === n.toLowerCase(); }); };
    var choices = open ? ministryChoices(m) : [];
    return '<div class="min-pick"><button type="button" class="min-btn' + (open ? ' on' : '') + '" data-min-toggle="' + esc(key) + '" aria-expanded="' + (open ? 'true' : 'false') + '">' +
      '<span class="tags">' + (tags.length ? tags.slice(0, 2).map(function (t) { return '<span>' + esc(t) + '</span>'; }).join('') + (tags.length > 2 ? '<span>+' + (tags.length - 2) + '</span>' : '') : '<span class="none">Choose</span>') + '</span><i class="ti ti-chevron-down"></i></button>' +
      (open ? '<div class="min-menu" data-min-menu>' + (choices.length ? choices.map(function (n) { var on = has(n); return '<button type="button" data-min-pick="' + esc(n) + '" data-min-key="' + esc(key) + '" aria-pressed="' + (on ? 'true' : 'false') + '"' + (dirState.minSaving ? ' disabled' : '') + '><i class="ti ' + (on ? 'ti-square-check-filled' : 'ti-square') + '"></i>' + esc(n) + '</button>'; }).join('') : '<p class="fine">No volunteer teams yet. Add them in Church Life › Volunteers.</p>') + '</div>' : '') + '</div>';
  }
  function saveMinistryPick(key, name) {
    var m = arr(live().profiles).filter(function (p) { return personKeyOf(p) === key; })[0]; if (!m || dirState.minSaving) return;
    var before = allTagsOf(m); var on = before.some(function (t) { return t.toLowerCase() === name.toLowerCase(); });
    var next = on ? before.filter(function (t) { return t.toLowerCase() !== name.toLowerCase(); }) : before.concat([name]);
    var headers = { 'Content-Type': 'application/json' }; try { var token = localStorage.getItem('churpay.admin.token'); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    m.ministryTags = next; dirState.minSaving = key; placeOverviews(); placeSubviews();
    fetch('/api/admin/church-life/member-profiles/' + encodeURIComponent(key), { method: 'PUT', headers: headers, credentials: 'same-origin', body: JSON.stringify({ ministryTags: next }) })
      .then(function (r) { return r.json().catch(function () { return {}; }).then(function (j) { if (!r.ok) throw new Error(j.error || j.message || 'Could not save'); return j; }); })
      .then(function (j) { var saved = j && (j.profile || j.memberProfile || j.member); if (saved && saved.ministryTags) m.ministryTags = saved.ministryTags; var vs = j && j.volunteerSync; if (vs && arr(vs.joined).length) ministryToast('Added to the ' + vs.joined.join(', ') + ' team'); else if (vs && arr(vs.ended).length) ministryToast('Removed from the ' + vs.ended.join(', ') + ' team'); })
      .catch(function (err) { m.ministryTags = before; ministryToast((err && err.message) || 'Could not save the ministry'); })
      .then(function () { dirState.minSaving = ''; placeOverviews(); placeSubviews(); });
  }
  function ministryToast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function membersTable(members, q) {
    return '<table class="tbl full"><thead><tr><th>Member</th><th>Ministries</th><th>Joined</th><th>Last attended</th><th>Giving</th><th class="r"></th></tr></thead><tbody>' + (members.length ? members.map(function (m) { var nm = m.fullName || m.name || 'Member'; var giving = String(m.givingFrequency || m.giving || '').toLowerCase(); var gk = /month|week|regular/.test(giving) ? ['ok', giving.charAt(0).toUpperCase() + giving.slice(1)] : /first/.test(giving) ? ['new', 'First gift'] : /occasion/.test(giving) ? ['off', 'Occasional'] : m.lastGiftAt ? ['ok', 'Giving'] : ['off', 'No record']; return '<tr><td><span class="av">' + esc(initials(nm)) + '</span><span class="name">' + esc(nm) + '</span></td><td>' + ministryCell(m) + '</td><td class="num">' + esc(dt(m.joinDate || m.joinedAt || m.memberCreatedAt || m.createdAt) ? dt(m.joinDate || m.joinedAt || m.memberCreatedAt || m.createdAt).toLocaleDateString('en-ZA', { month: 'short', year: 'numeric' }) : '—') + '</td><td class="num">' + esc(dayShort(m.lastCheckInAt || m.lastAttendedAt) || 'Not yet') + '</td><td>' + stw(gk[0], gk[1]) + '</td><td class="r"><a class="lnk" data-dir-open="' + esc(personKeyOf(m)) + '">Open</a></td></tr>'; }).join('') : '<tr><td colspan="6" style="color:var(--muted)">' + (q || dirState.min ? 'Nobody matches this search.' : 'No members yet.') + '</td></tr>') + '</tbody></table>';
  }
  function visitorsTable(l, visitors, q) {
    var care = careCounts();
    return '<table class="tbl full"><thead><tr><th>Visitor</th><th>Visited</th><th>Came in through</th><th>Follow-up</th><th class="r"></th></tr></thead><tbody>' + (visitors.length ? visitors.map(function (m) {
      var nm = m.fullName || m.name || 'Visitor'; var key = personKeyOf(m);
      var visited = dt(m.joinDate || m.firstVisitAt || m.memberCreatedAt || m.createdAt);
      var notes = String(m.notes || m.source || '');
      var through = /kiosk/i.test(notes) ? 'Kiosk' : /form/i.test(notes) ? 'Form' : /app/i.test(notes) ? 'App' : /import|church center|planning/i.test(notes) ? 'Migration' : 'Desk';
      var f = care.open.filter(function (r) { return String(r.memberPk || r.member_pk || '') === key || (nm && String(r.personName || r.memberName || r.visitorName || '').toLowerCase() === nm.toLowerCase()); })[0];
      var fk = ['off', 'None yet'];
      if (f) { var d = dt(f.dueAt); var overdue = d && d < new Date(); fk = overdue ? ['late', 'Overdue'] : d ? ['wait', d.toDateString() === new Date().toDateString() ? 'Today' : dayWeek(d).split(' ')[0]] : ['new', 'Open']; }
      return '<tr><td><span class="av">' + esc(initials(nm)) + '</span><span class="name">' + esc(nm) + '</span></td><td class="num">' + esc(visited ? dayShort(visited) + ' ' + visited.getFullYear() : '—') + '</td><td><div class="tags"><span>' + through + '</span>' + (m.phone ? '' : '<span>No phone</span>') + '</div></td><td>' + stw(fk[0], fk[1]) + '</td><td class="r"><a class="lnk" data-dir-open="' + esc(key) + '">Open</a></td></tr>';
    }).join('') : '<tr><td colspan="5" style="color:var(--muted)">' + (q || dirState.min ? 'Nobody matches this search.' : 'No visitors yet. New people from the kiosk land here.') + '</td></tr>') + '</tbody></table>';
  }
  function directoryCard(l, kind, chips) {
    var allMembers = arr(l.profiles).filter(function (m) { return kind === 'visitors' ? isVisitorProfile(m) : !isVisitorProfile(m); });
    var q = String(dirState.q || '').trim().toLowerCase();
    if (q) allMembers = allMembers.filter(function (m) { return [m.fullName, m.name, m.phone, m.email, m.memberId, m.householdName, m.household].filter(Boolean).join(' ').toLowerCase().indexOf(q) >= 0; });
    var minF = String(dirState.min || ''); var minNames = arr(l.ministries).filter(function (r) { return r && r.active !== false && (r.name || r.code); }).map(function (r) { return String(r.name || r.code).trim(); });
    arr(l.profiles).forEach(function (m) { ministryTagsOf(m).forEach(function (t) { if (!minNames.some(function (n) { return n.toLowerCase() === t.toLowerCase(); })) minNames.push(t); }); });
    if (minF && minF !== '__none' && !minNames.some(function (n) { return n.toLowerCase() === minF.toLowerCase(); })) minNames.push(minF);
    if (minF === '__none') allMembers = allMembers.filter(function (m) { return !ministryTagsOf(m).length; });
    else if (minF) allMembers = allMembers.filter(function (m) { return ministryTagsOf(m).some(function (t) { return t.toLowerCase() === minF.toLowerCase(); }); });
    var minSelect = '<select class="dir-min" data-dir-min aria-label="Filter by ministry"><option value="">All ministries</option>' + minNames.map(function (n) { return '<option value="' + esc(n) + '"' + (n.toLowerCase() === minF.toLowerCase() ? ' selected' : '') + '>' + esc(n) + '</option>'; }).join('') + '<option value="__none"' + (minF === '__none' ? ' selected' : '') + '>No ministry</option></select>';
    var dirPages = Math.max(1, Math.ceil(allMembers.length / 6)); if (dirState.page >= dirPages) dirState.page = dirPages - 1; if (dirState.page < 0) dirState.page = 0;
    var members = allMembers.slice(dirState.page * 6, dirState.page * 6 + 6);
    return '<section class="card sunset" style="margin-top:14px"><h3>' + (kind === 'visitors' ? 'Visitors' : 'Directory') + '</h3><div class="sub">' + (kind === 'visitors' ? 'Everyone who came in through the kiosk, a form or the desk' : 'Every member, household and group') + '</div>' +
      '<div class="toolbar"><label class="search"><i class="ti ti-search"></i><input placeholder="Search name, phone, household" data-dir-search value="' + esc(dirState.q || '') + '"></label>' + (chips ? '<span class="dir-kind"><button type="button" data-dir-kind="members"' + (kind !== 'visitors' ? ' class="on"' : '') + '>Members</button><button type="button" data-dir-kind="visitors"' + (kind === 'visitors' ? ' class="on"' : '') + '>Visitors</button></span>' : '') + minSelect + '<button class="btn ghost" type="button" data-go-panel="people" data-go-section="Members"><i class="ti ti-filter"></i> Group · Joined · Giving</button><span class="sp"></span><button class="btn ghost" type="button"' + jump('exportMembers', 'people', 'Members') + '><i class="ti ti-download"></i> Export</button></div>' +
      personSheet(l) +
      (kind === 'visitors' ? visitorsTable(l, members, q) : membersTable(members, q)) +
      '<div class="pager dir-pager"><span>' + (allMembers.length ? 'Showing ' + (dirState.page * 6 + 1) + ' to ' + Math.min(allMembers.length, dirState.page * 6 + 6) + ' of ' + allMembers.length.toLocaleString('en-ZA').replace(/,/g, ' ') : 'Nobody to show') + (q ? ' · matching “' + esc(q) + '”' : '') + (minF ? ' · ' + (minF === '__none' ? 'no ministry' : 'in ' + esc(minF)) : '') + '</span><span class="sp"></span><button type="button" data-dir-page="prev" title="Previous"' + (dirState.page <= 0 ? ' disabled' : '') + '><i class="ti ti-chevron-left"></i></button><button type="button" data-dir-page="next" title="Next"' + (dirState.page >= dirPages - 1 ? ' disabled' : '') + '><i class="ti ti-chevron-right"></i></button></div></section>';
  }
  function subVisitors() {
    var l = live(); var p = peopleCounts(); var care = careCounts();
    return subwrap('people:visitors', '<div class="nv-grid hy2">' + peopleSideCards(p, care) + '</div>');
  }
  /* People, Children (founder 2026-11-21: "children ui/ux on people not matching the tab"): the page had a bare row of
     figures and a table while Visitors, Follow-ups and Households open with their blocks. Same anatomy now: the figure
     block, then a block of lines (who was here most recently), then the list. */
  function subPeopleChildren() {
    var l = live(); var kids = arr(l.childrenHousehold && l.childrenHousehold.children);
    var alone = kids.filter(function (k) { return !!k.comesAlone; });
    var family = kids.filter(function (k) { return !k.comesAlone && String(k.source || 'HOUSEHOLD').toUpperCase() !== 'WALK_IN'; });
    var visiting = kids.length - alone.length - family.length;
    var seen = kids.filter(function (k) { return dt(k.lastSeenAt); }).sort(function (a, b) { return dt(b.lastSeenAt) - dt(a.lastSeenAt); }).slice(0, 4);
    var seenRows = seen.map(function (k) {
      var who = k.comesAlone ? 'Comes alone' : (k.parentMemberName || k.parentName || '');
      return row('ob-child', k.childName || k.childMemberName || 'Child', [who, k.schoolGrade].filter(Boolean).join(' · '), 'off', dayShort(dt(k.lastSeenAt)));
    });
    if (!seenRows.length) seenRows.push(row('ob-child', 'No check-ins yet', '', 'off', ''));
    var mix = [family.length + ' with their family', alone.length + ' come alone'].concat(visiting > 0 ? [visiting + ' visiting'] : []).join(' · ');
    return subwrap('people:children', '<div class="nv-grid hy2">' +
      card('', 'Children', mix, '<div class="close-num"><b class="num">' + kids.length + '</b><span>on the list</span></div>' +
        '<div class="rows">' + row('ob-people', 'With their family', family.length + (family.length === 1 ? ' child' : ' children'), 'off', '') + row('ob-child', 'Come alone', alone.length + (alone.length === 1 ? ' child' : ' children'), 'off', '') + (visiting > 0 ? row('ob-greeter', 'Visiting', visiting + (visiting === 1 ? ' child' : ' children'), 'off', '') : '') + '</div>') +
      card('', 'Last seen', '', '<div class="rows">' + seenRows.join('') + '</div>', go('life', 'Children')) +
      '</div>');
  }
  function subHouseholds() {
    var l = live(); var hw = l.households; var hs = arr(hw && hw.households); var sg = arr(hw && hw.suggestions);
    var confirmed = hs.filter(function (h) { return h.status === 'CONFIRMED'; });
    var placed = hs.reduce(function (n, h) { return n + num(h.confirmedCount); }, 0);
    var src = { AUTO: 0, MEMBER: 0, ADMIN: 0, IMPORT: 0 }; hs.forEach(function (h) { if (src[h.source] != null) src[h.source]++; });
    var needLook = hs.filter(function (h) { return num(h.suggestedCount); }).length;
    var noHome = { count: num(hw && hw.noHome && hw.noHome.count), people: arr(hw && hw.noHome && hw.noHome.people) };
    var why = { address: 'Same address', surname: 'Same address and surname', kids: 'Parent of a child on record', invited: 'Invited from the app', import: 'From the old household field', admin: 'Added by the office', member: 'Created in the app' };
    var p = peopleCounts(); var members = num(p.members);
    return subwrap('people:households', '<div class="nv-grid hy">' +
      card('', 'Households', hw ? confirmed.length + ' home' + (confirmed.length === 1 ? '' : 's') + ' on record' : 'Looking at addresses…',
        '<div class="close-num"><b class="num">' + placed + '</b><span>people placed' + (members ? ' of ' + members + ' members' : '') + '</span></div>' + bricks(members ? pct(placed, members) : 0, 10) +
        // founder 2026-11-21 ("house hold ui/ux old"): rows as on the other cards, not a strip of tiles
        '<div class="rows">' + row('ob-people', 'Suggestions', sg.length ? sg.length + ' waiting for a yes' : 'Nobody waiting', sg.length ? 'wait' : 'ok', sg.length ? 'Waiting' : 'Clear') +
        row('ob-house', 'Need a look', needLook ? needLook + (needLook === 1 ? ' home' : ' homes') + ' with someone to confirm' : 'Every home is confirmed', needLook ? 'wait' : 'ok', needLook ? 'Open' : 'Clear') + '</div>') +
      card('', 'Waiting for a yes', sg.length ? sg.length + ' to confirm' : 'Nobody waiting', '<div class="rows">' + (sg.length ? sg.map(function (r) {
        var sid = r.householdId + ':' + r.memberPk;
        return row('ob-house', r.name || 'Member', [r.householdName, why[r.reason] || r.reason].filter(Boolean).join(' · '), 'wait', 'Waiting').replace('</div>', rowActs([['Confirm', 'household-confirm', sid], ['Not family', 'household-dismiss', sid, 'ghost']]) + '</div>');
      }).join('') : quiet('ob-house', 'Nobody waiting', '')) + '</div>') +
      // the work still to do, in place of the card that said how each home was made (founder 2026-11-21, "improve all")
      card('', 'No home yet', noHome.count ? noHome.count + (noHome.count === 1 ? ' member' : ' members') + ' in no household' : 'Every member has a home', '<div class="rows">' + (noHome.people.length ? noHome.people.slice(0, 12).map(function (r) {
        return row('ob-people', r.name || 'Member', r.phone || '', 'wait', 'No home').replace('</div>', rowActs([['Place', 'household-place', r.memberPk]]) + '</div>');
      }).join('') + (noHome.count > 12 ? '<p class="fine">' + (noHome.count - 12) + ' more</p>' : '') : quiet('ob-house', 'Every member has a home', '')) + '</div>') +
      '</div>');
  }
  function peopleOverview() {
    var l = live(); var p = peopleCounts(); var care = careCounts(); var profiles = arr(l.profiles).slice(0, 6);
    var joinPct = p.visitorsMonth ? pct(p.joined60, p.visitorsMonth) : 0;
    void profiles; void joinPct;
    var followRows = care.open.slice(0, 5).map(function (r) { var d = dt(r.dueAt); var overdue = d && d < new Date(); return row('ob-people', shortName(r.personName || r.memberName || 'Member'), (r.title || String(r.followupType || 'Follow-up').replace(/_/g, ' ').toLowerCase().replace(/^./, function (c) { return c.toUpperCase(); })), overdue ? 'late' : 'wait', overdue ? 'Overdue' : d ? dayShort(d) : 'Open', go('people', 'Follow-ups')); });
    if (!followRows.length) followRows.push(row('ob-people', 'Nobody waiting', 'New visitors and care needs land here', 'ok', 'Clear'));
    // portal demo: the figures, then who needs someone; the member list follows on the page
    return '<div class="sunset-overview" data-sunset="people">' +
      '<div class="nv-grid hy">' +
      bigCard('Members', p.members.toLocaleString('en-ZA').replace(/,/g, ' '), p.volunteers + ' serving',
        row('ob-house', 'Households', String(p.households)) + row('ob-child', 'Children', String(p.children))) +
      bigCard('Visitors this month', String(p.visitorsMonth), p.joined60 + ' joined within 60 days', '', go('people', 'Visitors')) +
      bigCard('Follow-ups', String(care.openFollowups), care.dueWeek + ' due this week',
        row('ob-mail', 'Apologies', String(care.apologies)) + row('ob-heart', 'New converts', String(care.newConverts)), go('people', 'Follow-ups')) +
      '</div>' +
      '<div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Follow-ups', care.openFollowups + ' open · ' + care.dueWeek + ' due this week', '<div class="rows">' + followRows.join('') + '</div>') + '</div>' +
      '</div>';
  }

  /* ---------- overview: Church Life ---------- */
  function lifeOverview() {
    var l = live(); var series = attendanceSeries(); var last = series[series.length - 1]; var prev = series[series.length - 2]; var max = Math.max.apply(null, series.map(function (s) { return s.total; }).concat([1]));
    var delta = last && prev && prev.total ? Math.round(((last.total - prev.total) / prev.total) * 100) : 0;
    var next = servicesUpcoming()[0] || null;
    /* children: the church's rooms (church_resources ROOM) with who is in them now */
    var kids = kidsSummary(); var inRoom = {}; kids.rows.forEach(function (r) { if (r.checkedOutAt || r.checked_out_at) return; var k = r.roomName || r.room_name || r.ageGroup || 'Kids church'; inRoom[k] = (inRoom[k] || 0) + 1; });
    var rooms = arr(ROOMS); var seats = rooms.reduce(function (t, r) { return t + num(r.capacity); }, 0) || null;
    var illos = ['ob-child'];
    var roomRows = rooms.map(function (r, i) { var n = num(inRoom[r.name]); delete inRoom[r.name]; var cap = num(r.capacity); var full = cap && n >= cap; return row(illos[i % illos.length], r.name, n + (n === 1 ? ' child' : ' children') + (cap ? ' · ' + cap + ' seats' : ''), full ? 'late' : 'ok', full ? 'Full' : 'Ready'); });
    Object.keys(inRoom).forEach(function (k, i) { roomRows.push(row(illos[(rooms.length + i) % illos.length], k, inRoom[k] + (inRoom[k] === 1 ? ' child' : ' children'), 'ok', 'Ready')); });
    if (!roomRows.length) roomRows.push(row('ob-child', ROOMS === null ? 'Loading rooms' : 'No rooms set up yet', ROOMS === null ? 'One moment' : 'Add rooms under Children › Child safety', 'off', ROOMS === null ? 'Wait' : 'Set up'));
    /* services and events in the next seven days, with time words like the lock */
    var next7 = new Date(); next7.setDate(next7.getDate() + 7);
    var upcoming = servicesThisWeek().map(function (s) { return { illo: 'ob-church', title: dayWeek(serviceDate(s)).split(' ')[0] + ' ' + serviceTime(s) + ' · ' + (s.serviceName || 'Service'), meta: dayShort(serviceDate(s)) + ' · ' + (s.location || s.campusName || 'check-in on the kiosk'), kind: 'ok', word: timeWord(serviceDate(s)) }; })
      .concat(arr(l.events).filter(function (e) { var d = dt(e.startsAt || e.starts_at); return d && d >= new Date(new Date().toDateString()) && d <= next7; }).map(function (e) { var paid = num(e.paidCount || e.registrationsPaid), cap = num(e.capacity); return { illo: 'ob-tent', title: e.title || 'Event', meta: dayWeek(e.startsAt || e.starts_at) + (e.venue ? ' · ' + e.venue : '') + (cap ? ' · ' + paid + ' of ' + cap + ' paid' : ''), kind: 'wait', word: cap && paid < cap ? 'Deposits' : timeWord(e.startsAt || e.starts_at) }; })).slice(0, 4);
    var win = periodWindow(); var winFrom = PERIOD ? win.from : isoLocal(new Date()), winTo = PERIOD ? win.to : isoLocal(next7);
    upcoming = upcoming.concat(calendarItems(winFrom, winTo).filter(function (it) { return it.type === 'activity' && it.kind !== 'SERVICE'; }).map(function (it) { return { illo: calItemIllo(it), title: calItemTitle(it), meta: dayWeek(calDay(it)) + (it.time ? ' · ' + it.time : '') + (it.isOnline ? ' · Online' : it.venue ? ' · ' + it.venue : ''), kind: 'new', word: timeWord(calDay(it)) }; }));
    if (!upcoming.length) upcoming.push({ illo: 'ob-church', title: PERIOD ? 'Nothing on the calendar for ' + PERIOD.label : 'Nothing in the next seven days', meta: 'Plan a service or an event under Church Life › Calendar', kind: 'off', word: 'Not yet' });
    /* serving: rostered teams for the next service plus the cash count pair */
    var sched = arr(l.schedules).filter(function (s) { var d = s.scheduleDate || s.schedule_date; return !next || !d || isoDay(d) === isoDay(serviceDate(next)); }).slice(0, 5);
    if (!sched.length) sched = arr(l.schedules).slice(0, 5);
    var care = careCounts();
    var cc = allCounts().filter(function (r) { return next && isoDay(r.serviceDate) === isoDay(serviceDate(next)); })[0];
    var counters = arr(l.cashCounters);
    var ccNamed = cc ? [cc.recorderName, cc.witnessName].filter(Boolean).length : Math.min(counters.length, 2);
    var ccLead = cc ? cc.recorderName : (counters[0] && (counters[0].fullName || counters[0].name || counters[0].memberName)) || '';
    var teamRows = sched.map(function (s) { var r = num(s.assignmentCount || s.rostered), c = num(s.confirmedCount || s.confirmed); var kind = c >= r && r ? 'ok' : c ? 'wait' : 'late'; var word = c >= r && r ? 'Ready' : c ? (r - c) + ' unconfirmed' : 'Needs a team'; return '<tr><td><span class="name">' + esc(s.ministryName || s.ministry_name || s.roleName || s.teamName || s.title || 'Team') + '</span></td><td>' + esc((s.leadName || s.leaderName || s.lead_name) ? shortName(s.leadName || s.leaderName || s.lead_name) : '—') + '</td><td class="num">' + r + '</td><td class="num">' + c + '</td><td class="r">' + stw(kind, word) + '</td></tr>'; });
    teamRows.push('<tr><td><span class="name">Cash count · recorder + witness</span></td><td>' + esc(ccLead ? shortName(ccLead) : '—') + '</td><td class="num">2</td><td class="num">' + ccNamed + '</td><td class="r">' + stw(ccNamed >= 2 ? 'ok' : 'late', ccNamed >= 2 ? 'Ready' : ccNamed === 1 ? 'Witness missing' : 'Needs counters') + '</td></tr>');
    var broadcast = arr(l.broadcasts).filter(function (b) { return /scheduled|queued/i.test(String(b.status || '')); })[0];
    // Church Life on Starter (2026-11-10): no children's check-in or serving cards (they are Growth)
    var starterLife = !!((l.portalAccess || {}).churchOperations || {}).starter;
    void teamRows; void broadcast; void delta;
    var avgSunday = series.length ? Math.round(series.reduce(function (t, x) { return t + x.total; }, 0) / series.length) : 0;
    var lastDelta = last && avgSunday ? Math.round(((last.total - avgSunday) / avgSunday) * 100) : 0;
    // portal demo: the figures, then Sunday attendance and what is on in the next seven days
    return '<div class="sunset-overview" data-sunset="life">' +
      '<div class="nv-grid hy">' +
      bigCard('Last Sunday', String(last ? last.total : 0), lastDelta ? (lastDelta > 0 ? '+' : '') + lastDelta + '% on the average' : (last ? dayShort(last.date) : 'No register yet'),
        row('ob-people', 'Average a Sunday', avgSunday + ' · last ' + series.length + ' Sundays') + (prev ? row('ob-church', 'Sunday before', prev.total + ' · ' + dayShort(prev.date)) : '')) +
      (starterLife
        ? bigCard('Services this week', String(servicesThisWeek().length), '', upcoming.slice(0, 3).map(function (u) { return row(u.illo, u.title, u.meta); }).join(''), go('life', 'Services'))
        : bigCard('Kids in rooms', String(kids.present), rooms.length ? rooms.length + ' room' + (rooms.length === 1 ? '' : 's') : 'no rooms yet', roomRows.slice(0, 3).join(''), go('life', 'Children'))) +
      bigCard('Follow-ups', String(care.openFollowups), care.dueWeek + ' due this week',
        row('ob-mail', 'Apologies', String(care.apologies)) + row('ob-heart', 'New converts', String(care.newConverts)) + row('ob-pray', 'Prayer requests', care.newPrayer + ' new'), go('life', 'Care')) +
      '</div>' +
      '<div class="nv-grid hy2">' +
      card('', 'Sunday attendance', 'Last ' + series.length + ' Sundays', figKpis([
        ['Average a Sunday', String(avgSunday), 'last ' + series.length + ' Sundays'],
        ['Highest Sunday', String(series.length ? max : 0), ''],
        ['Lowest Sunday', String(series.length ? Math.min.apply(null, series.map(function (x) { return x.total; })) : 0), '']
      ]) + barsOf(series, function (x) { return dayShort(x.date); }, function (x) { return x.total; }), 'data-life-records') +
      card('', 'Services and events', PERIOD ? PERIOD.label : 'Next seven days', '<div class="rows">' + upcoming.slice(0, 5).map(function (u) { return row(u.illo, u.title, u.meta, u.kind, u.word); }).join('') + '</div>') +
      '</div></div>';
  }

  /* ---------- overview: Forms ---------- */
  function formsOverview() {
    var f = formsSummary(); var forms = f.forms.slice(0, 4); var subs = f.submissions.slice(0, 4);
    var tiles = [['ob-people', 'Visitor card'], ['ob-pray', 'Prayer request'], ['ob-tent', 'Camp or trip'], ['ob-shirt', 'Volunteer sign-up'], ['ob-cert', 'Membership'], ['ob-church', 'Project pledge']];
    var formRows = forms.length ? forms.map(function (x) { var org = /organi[sz]er/i.test(String(x.ownerType || x.owner_type || x.scope || 'church')); var gated = org && !(x.organiserVerified || x.kybVerified); return row(org ? 'ob-cert' : /camp|trip|youth/i.test(String(x.title || '')) ? 'ob-tent' : /prayer/i.test(String(x.title || '')) ? 'ob-pray' : /volunteer|serv/i.test(String(x.title || '')) ? 'ob-shirt' : 'ob-people', x.title || x.name || 'Form', (org ? 'Organiser' : 'Church') + ' · ' + (x.category || x.type || 'Form') + (num(x.submissions || x.submissionCount || x.responsesCount) ? ' · ' + num(x.submissions || x.submissionCount || x.responsesCount) + ' responses' : ''), gated ? 'late' : 'ok', gated ? 'KYB first' : 'Live'); }) : [row('ob-people', 'No forms yet', 'Start from a template on the left', 'off', 'Not yet')];
    var lead = f.lead;
    return '<div class="sunset-overview" data-sunset="forms"><div class="nv-grid hy two">' +
      card('', 'Templates', 'Ready for church life', '<div class="tiles6">' + tiles.map(function (t) { return '<div class="tile" data-form-template="' + esc(({ 'Visitor card': 'visitor-card', 'Camp or trip': 'trip-camp', 'Volunteer sign-up': 'volunteer-signup', 'Project pledge': 'project-pledge' })[t[1]] || 'custom') + '" role="button" tabindex="0">' + svg(t[0]) + '<b>' + t[1] + '</b></div>'; }).join('') + '</div>') +
      card('', 'Active forms', 'Who owns them and where responses go', '<div class="rows">' + formRows.join('') + '</div>') +
      // no explanation cards in Forms (founder 2026-11-20: "remove explanations in forms"): Trip workflow and Needs controls
      // described how forms work; what is left is the church's own templates, forms and responses
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' +
      '<section class="card sunset"><h3>Responses</h3><div class="sub">' + esc(lead ? lead.title + ' · ' + lead.count + ' responses' : 'Latest responses across forms') + '</div><div class="ic"><span class="ic-go"><i class="ti ti-arrow-up-right"></i><em class="ic-t">See all</em></span></div>' + bricks(lead && num(lead.capacity) ? pct(lead.count, lead.capacity) : (subs.length ? 100 : 0), 13, 'wide') + '<table class="tbl full"><thead><tr><th>Name</th><th>Contact</th><th>Paid</th><th>Notes</th><th class="r">Status</th></tr></thead><tbody>' + (subs.length ? subs.map(function (s) { var nm = s.name || s.fullName || s.respondentName || 'Response'; var paid = num(s.paidAmount || s.amountPaid), due = num(s.amountDue || s.total || s.amount); var kind = due && paid >= due ? 'ok' : paid ? 'wait' : due ? 'late' : 'ok'; var word = due && paid >= due ? 'Received' : paid ? 'Balance due' : due ? 'Deposit missing' : 'Received'; return '<tr><td><span class="av">' + esc(initials(nm)) + '</span><span class="name">' + esc(nm) + '</span></td><td>' + esc([s.contactName, s.phone || s.email].filter(Boolean).join(' · ') || '—') + '</td><td class="num">' + (due ? money(paid) + ' of ' + money(due) : (s.popUploaded ? 'POP uploaded' : '—')) + '</td><td>' + esc(s.notes || s.medical || '—') + '</td><td class="r">' + stw(kind, word) + '</td></tr>'; }).join('') : '<tr><td colspan="5" style="color:var(--muted)">No responses yet.</td></tr>') + '</tbody></table></section>' +
      '</div></div>';
  }

  /* ---------- overview: Admin ---------- */
  function adminOverview() {
    var l = live(); var c = l.church || {}; var pay = l.paystackStatus || {}; var s18 = l.section18aSettings || {}; var setup = setupChecklist(); var sub = l.subscription || {};
    var churchPlus = /PLUS/i.test(String(l.portalAccess && l.portalAccess.platformTier && l.portalAccess.platformTier.code || ''));
    var bankMask = (c.bankAccountNumber || c.bank_account_number || '') ? '····' + String(c.bankAccountNumber || c.bank_account_number).slice(-4) : '';
    var admins = arr(l.profiles).filter(function (p) { return /admin|super|finance|pastor|usher|teacher|kids_team|comms/i.test(String(p.role || '')); }).slice(0, 4);
    var devices = arr(l.deviceAccounts && l.deviceAccounts.accounts);
    var logs = arr(l.auditLogs).slice(0, 4);
    var price = first([sub.amount, sub.price, sub.monthlyAmount, l.portalAccess && l.portalAccess.platformTier && l.portalAccess.platformTier.price], 0);
    var fee = l.portalAccess && l.portalAccess.platformFee || {};
    return '<div class="sunset-overview" data-sunset="admin"><div class="nv-grid hy">' +
      card('', 'Church setup', 'Compliance and bank', '<div class="rows">' + row('ob-church', 'Church profile', [c.name || churchName(), c.suburb || c.city, c.npoNumber || c.npo_number ? 'NPO ' + (c.npoNumber || c.npo_number) : null].filter(Boolean).join(' · ') || 'Add your church details', c.name ? 'ok' : 'wait', c.name ? 'Complete' : 'Open', jump('saveChurchProfile', 'admin', 'Church profile')) + row('ob-cert', 'Section 18A', (s18.pboNumber || s18.pbo_number) ? 'PBO ' + (s18.pboNumber || s18.pbo_number) + ' · certificates issue in February' : 'Add your PBO number to issue certificates', (s18.pboNumber || s18.pbo_number) ? 'ok' : 'wait', (s18.pboNumber || s18.pbo_number) ? 'Approved' : 'Not yet', jump('saveSection18aSettings', 'admin', 'Payments')) + row('ob-coins', 'Bank account', bankMask ? (c.bankName || 'Bank') + ' ' + bankMask + (verifiedAt() ? ' · verified' : '') : 'Add the church bank account', bankMask ? 'ok' : 'late', bankMask ? 'Verified' : 'Needs you', jump(pay.connected ? 'verifyPaystackAccount' : 'connectPaystack', 'admin', 'Payments')) + row('ob-qr', 'Paystack', pay.connected ? 'Connected · payouts weekly on ' + payoutDay() : 'Connect to receive card gifts', pay.connected ? 'ok' : 'wait', pay.connected ? 'Connected' : 'Connect', jump(pay.connected ? 'verifyPaystackAccount' : 'connectPaystack', 'admin', 'Payments')) + row('ob-cal', 'Sundays and campuses', [arr(c.serviceSchedule).filter(function (s) { return s.active !== false; }).length + ' weekly service time' + (arr(c.serviceSchedule).filter(function (s) { return s.active !== false; }).length === 1 ? '' : 's'), arr(l.campuses).length + ' campus' + (arr(l.campuses).length === 1 ? '' : 'es'), c.joinCode || c.join_code ? 'join code ' + (c.joinCode || c.join_code) : null, c.active === false ? 'paused' : 'active'].filter(Boolean).join(' · '), c.active === false ? 'late' : 'ok', c.active === false ? 'Paused' : 'Active', jump('editServiceTimes', 'admin', 'Church profile')) + '</div>') +
      card('', 'Branding', 'What members see', '<div class="brand-row"><div class="swatch"><span style="background:#09A895"></span><span style="background:#9ED9CF"></span><span style="background:#E3F4F1"></span><span style="background:#121514"></span></div><div><b>' + esc(paletteName((l.portalSettings && l.portalSettings.illustrationPalette) || c.illustrationPalette)) + '</b><small>Illustration palette</small></div><a class="chip"' + jump('saveBranding', 'admin', 'Branding') + '>Change</a></div><div class="rows">' + row('ob-church', 'Church logo', 'Shows on the app login and the website', (c.logoUrl || c.logo_url) ? 'ok' : 'wait', (c.logoUrl || c.logo_url) ? 'Uploaded' : 'Add', jump('saveChurchProfile', 'admin', 'Branding')) + row('ob-qr', 'Login shortcuts', shortcutsLine(), 'ok', 'Set', jump('saveBranding', 'admin', 'Branding')) + row('ob-gift', 'Fund icons', arr(l.funds).slice(0, 4).map(function (f) { return f.name; }).join(', ') || 'Tithe, Offering, Building, Missions', arr(l.funds).length ? 'ok' : 'wait', arr(l.funds).length ? 'Default' : 'Not yet', go('giving', 'Funds')) + '</div>') +
      card('', 'Access', 'Who can do what', '<div class="rows">' + (admins.length ? admins.map(function (a) { var role = String(a.role || '').replace(/_/g, ' '); var me = l.profile && String(l.profile.id) === String(a.id); return row('ob-people', a.fullName || a.name, role.charAt(0).toUpperCase() + role.slice(1) + (me ? ' · signed in now' : a.lastSeenAt ? ' · last seen ' + ago(a.lastSeenAt) : ''), me ? 'ok' : a.inviteAcceptedAt === false || /invited|pending/i.test(String(a.status || '')) ? 'wait' : 'ok', me ? 'You' : /invited|pending/i.test(String(a.status || '')) ? 'Invite sent' : 'Active', go('people', 'Members')); }).join('') : row('ob-people', adminName() || 'Owner', 'Owner · signed in now', 'ok', 'You', go('people', 'Members'))) + '</div><a class="band" data-go-panel="admin" data-go-section="Access">Kiosk devices · ' + (devices.length ? devices.map(function (d) { return d.fullName || d.username || d.deviceMode; }).slice(0, 2).join(', ') : 'none yet') + '</a>') +
      '</div><div class="nv-grid hy2">' +
      card('', 'Subscription', starterNoSubscription(sub.subscription || sub, (l.portalAccess && l.portalAccess.platformTier)) ? 'Starter' : (planName() || 'Growth plan'), '<div class="close-num"><b class="num">' + (starterNoSubscription(sub.subscription || sub, (l.portalAccess && l.portalAccess.platformTier)) ? 'Free' : price ? money(price) : '—') + '</b><span>' + (starterNoSubscription(sub.subscription || sub, (l.portalAccess && l.portalAccess.platformTier)) ? 'no subscription to pay' : (price ? 'a month' : 'price not on file') + (sub.renewsAt || sub.nextBillingAt ? ' · renews ' + dayShort(sub.renewsAt || sub.nextBillingAt) : '')) + '</span></div><div class="rows">' + row('ob-coins', 'Per gift', (fee.fixed != null || fee.percent != null || fee.pct != null ? money2(fee.fixed || 0) + ' + ' + feePct(fee) + '%' : 'Platform fee') + ' · Paystack fees shown separately', 'ok', planName() || 'Growth', jump('requestSubscription', 'admin', 'Subscription')) + row('ob-cal', sub.trialEndsAt ? (dt(sub.trialEndsAt) < new Date() ? 'Trial ended' : 'Trial ends') : 'Billing', sub.trialEndsAt ? '30-day trial · ' + dayShort(sub.trialEndsAt) : (sub.status ? 'Monthly' : 'Billing details not on file'), sub.status ? 'ok' : 'off', sub.status ? String(sub.status).charAt(0).toUpperCase() + String(sub.status).slice(1).toLowerCase() : 'Unknown', jump('requestSubscription', 'admin', 'Subscription')) + '</div><a class="band" data-go-panel="admin" data-go-section="Subscription">Compare Church+ · R1 499 a month</a>') +
      card('', 'Recent activity', 'Audit log · last 24 hours', '<div class="rows">' + (logs.length ? logs.map(function (g) { var text = String(g.action || g.event || g.title || 'Activity').replace(/[_.]/g, ' '); var late = /refund|reject|fail|delete/i.test(text); return row(late ? 'ob-gift' : /kiosk|device/i.test(text) ? 'ob-qr' : /18a|certificate/i.test(text) ? 'ob-cert' : 'ob-people', text.charAt(0).toUpperCase() + text.slice(1), [g.details || g.summary || g.targetLabel, g.actorName || g.userName ? 'by ' + shortName(g.actorName || g.userName) : null].filter(Boolean).join(' · ') || ago(g.createdAt), late ? 'late' : 'ok', late ? 'Needs you' : 'Done', go('admin', 'Support')); }).join('') : row('ob-people', 'No activity in the last 24 hours', 'Every owner and staff action lands here', 'off', 'Quiet', go('admin', 'Support'))) + '</div>') +
      card('', 'Setup checklist', setup.done + ' of ' + setup.items.length + ' done', bricks(pct(setup.done, setup.items.length), 10) + '<div class="rows">' + row('ob-cert', 'Readiness reviews', 'Evidence and an accountable person for each check · does not activate payments', 'off', 'Activation', go('admin', 'Support')) + setup.items.map(function (i) { return row(/bank|profile/i.test(i.title) ? 'ob-church' : /fund|qr/i.test(i.title) ? 'ob-qr' : /pastor/i.test(i.title) ? 'ob-people' : /paystack/i.test(i.title) ? 'ob-coins' : /18a/i.test(i.title) ? 'ob-cert' : 'ob-more', i.title, i.ok ? '' : (i.meta || 'Still open'), i.ok ? 'ok' : 'wait', i.ok ? 'Done' : 'Open', setupTarget(i.title)); }).join('') + '</div>') +
      '</div></div>';
  }

  /* =====================================================================================================
     Sub-frames copied from the lock (admin/nexa/finance-*-sunset.html, admin-*-sunset.html, forms-builder-sunset.html).
     Each draws the lock's cards from live data on top of the beta's section page; the beta page with its
     actions stays beneath and opens through a card arrow.
     ===================================================================================================== */
  function moneyc(v) { var n = num(v); var whole = Math.floor(Math.abs(n)); var cents = Math.round((Math.abs(n) - whole) * 100); return (n < 0 ? '−' : '') + 'R' + whole.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ' ') + ',' + String(cents).padStart(2, '0'); }
  function thisMonth(v) { var d = dt(v), n = new Date(); return !!d && d.getFullYear() === n.getFullYear() && d.getMonth() === n.getMonth(); }
  function tbl(cols, rowsHtml, empty) { return '<table class="tbl full"><thead><tr>' + cols.map(function (c) { return '<th' + (/^r:/.test(c) ? ' class="r"' : '') + '>' + esc(c.replace(/^r:/, '')) + '</th>'; }).join('') + '</tr></thead><tbody>' + (rowsHtml.length ? rowsHtml.join('') : '<tr><td colspan="' + cols.length + '" style="color:var(--muted);padding:16px 0">' + esc(empty || 'Nothing yet') + '</td></tr>') + '</tbody></table>'; }
  function nameCell(name) { return '<span class="av">' + esc(initials(name)) + '</span><span class="name">' + esc(name || 'Member') + '</span>'; }
  function quiet(illo, title, meta) { return '<div class="quiet">' + svg(illo) + '<span><b>' + esc(title) + '</b>' + (meta ? '<small>' + esc(meta) + '</small>' : '') + '</span>' + stw('off', 'Not yet') + '</div>'; }
  /* Hand a click to beta.html's own delegates: a row action ([data-beta-row-action] + [data-id]) or a page action ([data-action]). */
  function triggerRowAction(action, id) { var pnl = $('.panel.active') || document.body; var tmp = document.createElement('button'); tmp.type = 'button'; tmp.hidden = true; tmp.setAttribute('data-beta-row-action', action); tmp.setAttribute('data-id', id || ''); pnl.appendChild(tmp); tmp.click(); tmp.remove(); }
  function triggerPageAction(action, tab, sub) { var qa = $('.panel[data-panel="home"] .qa') || $('.qa'); if (!qa) return; var tmp = document.createElement('button'); tmp.type = 'button'; tmp.hidden = true; tmp.setAttribute('data-jump-tab', tab || ''); if (sub) tmp.setAttribute('data-jump-sub', sub); tmp.setAttribute('data-jump-action', action); tmp.textContent = 'Opening'; qa.appendChild(tmp); tmp.click(); tmp.remove(); }
  function revealBtn(label) { return '<a class="btn block" data-reveal-page>' + esc(label) + '</a>'; }
  /* Small approve / decline buttons inside a row; each hands its click to the beta's own row action. */
  /* The buttons are the beta's own row actions (data-beta-row-action), so they work even if this layer's
     click handling is ever broken by a script error. */
  function rowActs(items) { return '<span class="row-acts">' + items.filter(function (i) { return i[2]; }).map(function (i) { return '<button type="button" class="' + (i[3] || '') + '" data-beta-row-action="' + esc(i[1]) + '" data-id="' + esc(i[2]) + '">' + esc(i[0]) + '</button>'; }).join('') + '</span>'; }
  function sunsetFault(where, err) {
    if (window.console) console.error('[sunset] ' + where, err);
    var box = document.getElementById('sunsetFault') || document.body.appendChild(el('<div id="sunsetFault" style="position:fixed;left:16px;bottom:16px;z-index:2000;background:#121514;color:#fff;padding:10px 14px;border-radius:12px;font:12.5px/1.4 system-ui,sans-serif;max-width:520px;box-shadow:0 8px 24px rgba(16,24,40,.25)"></div>'));
    box.textContent = 'Portal script problem in ' + where + ': ' + (err && err.message ? err.message : String(err)) + ' · tell Mzwakhe';
  }
  /* Row and button wiring: `jump` opens one of the beta's inline action forms (tab · section · action),
     `go` opens a section. Rows built with either become real controls instead of status words. */
  function jump(action, tab, sub) { return ' data-sun-action="' + esc(action) + '" data-sun-tab="' + esc(tab) + '" data-sun-sub="' + esc(sub || '') + '"'; }
  function go(panel, section) { return ' data-go-panel="' + esc(panel) + '" data-go-section="' + esc(section) + '"'; }
  function actBtn(label, action, tab, sub) { return '<a class="btn block"' + jump(action, tab, sub) + '>' + esc(label) + '</a>'; }
  function goBtn(label, panel, section) { return '<a class="btn block"' + go(panel, section) + '>' + esc(label) + '</a>'; }
  function kioskLanguageName(code) { return ({ en: 'English', zu: 'isiZulu', st: 'Sesotho' })[String(code || 'en').toLowerCase()] || 'English'; }
  function paletteName(key) { return ({ 'churpay-teal': 'Churpay teal', 'soweto-sunset': 'Soweto sunset', highveld: 'Highveld', 'jozi-market': 'Jozi market', 'black-white': 'Black and white' })[String(key || '').toLowerCase()] || 'Churpay teal'; }
  function shortcutsLine() { var names = { give: 'Give', scan: 'Scan', apologies: 'Apologies', checkin: 'Check in', prayer: 'Prayer', events: 'Events' }; var keys = arr(live().portalSettings && live().portalSettings.loginShortcuts); return (keys.length ? keys : ['give', 'scan', 'apologies', 'checkin', 'prayer']).map(function (k) { return names[k] || k; }).join(', '); }
  function setupTarget(title) {
    var t = String(title || '');
    if (/bank|profile/i.test(t)) return jump('saveChurchProfile', 'admin', 'Church profile');
    if (/fund|qr/i.test(t)) return jump('createFund', 'giving', 'Funds');
    if (/pastor/i.test(t)) return go('people', 'Members');
    if (/paystack/i.test(t)) return jump('connectPaystack', 'admin', 'Payments');
    if (/18a/i.test(t)) return jump('saveSection18aSettings', 'admin', 'Payments');
    if (/kiosk|device/i.test(t)) return jump('saveDeviceAccount', 'admin', 'Access');
    return go('admin', 'Church profile');
  }
  function subwrap(key, inner) { return '<div class="sunset-overview sunset-subview" data-sub="' + key + '">' + inner + '</div>'; }

  function subCashGiving() {
    var l = live(); var rows = arr(l.cashGivings && l.cashGivings.cashGivings); var counts = allCounts();
    var waiting = rows.filter(function (r) { return !r.cashVerifiedByAdmin && !r.cashCountId; });
    var expected = waiting.reduce(function (t, r) { return t + num(r.amount); }, 0);
    var pending = counts.filter(function (c) { return /^PENDING$|^$/i.test(String(c.status || '')); });
    var countedMonth = counts.filter(function (c) { return /CONFIRMED|APPROVED/i.test(String(c.status || '')) && thisMonth(c.serviceDate || c.submittedAt); });
    var cashMonth = countedMonth.reduce(function (t, c) { return t + num(c.totalAmountCents) / 100; }, 0);
    var allMonth = arr(l.recent).filter(function (t) { return thisMonth(t.createdAt || t.paidAt); }).reduce(function (t, x) { return t + num(x.amount); }, 0);
    var deposits = arr(l.cashDeposits && (l.cashDeposits.deposits || l.cashDeposits.rows)); var depAmt = function (d) { return first([d.amount, d.depositAmount, d.summary && d.summary.depositAmount], 0); };
    var depositTotal = deposits.reduce(function (t, d) { return t + depAmt(d); }, 0); var unexplained = deposits.reduce(function (t, d) { var diff = d.differenceAmount != null ? num(d.differenceAmount) : (d.summary && d.summary.differenceAmount != null ? num(d.summary.differenceAmount) : 0); return t + Math.abs(diff); }, 0);
    var waitRows = waiting.slice(0, 4).map(function (r) { var id = r.paymentIntentId || r.payment_intent_id || r.id; return row('ob-coins', (r.memberName || r.payerName || r.donorName || 'Envelope') + ' · ' + (r.fundName || r.fundCode || 'Fund'), money(r.amount) + ' · noted ' + hhmm(r.createdAt || r.serviceDate) + (r.recorderName ? ' by ' + shortName(r.recorderName) : ''), r.notInCount ? 'late' : 'wait', r.notInCount ? 'Not found in the count' : 'Not counted') .replace('</div>', rowActs([['Approve', 'cash-confirm', id], ['Reject', 'cash-reject', id, 'danger']]) + '</div>'); });
    var countRows = counts.slice(0, 4).map(function (c) { var ok = /CONFIRMED|APPROVED/i.test(String(c.status || '')); var rejected = /REJECTED/i.test(String(c.status || '')); return row('ob-coins', (c.serviceName || 'Service') + ' · ' + dayShort(c.serviceDate) + (c.submittedAt ? ' · ' + hhmm(c.submittedAt) : ''), moneyc(num(c.totalAmountCents) / 100) + (num(c.envelopeCount) ? ' · ' + c.envelopeCount + ' envelope' + (num(c.envelopeCount) === 1 ? '' : 's') : '') + ' · ' + [c.recorderName, c.witnessName].filter(Boolean).map(shortName).join(' + ') + (c.deviceLabel ? ' · ' + c.deviceLabel : ''), ok ? 'ok' : rejected ? 'off' : 'late', ok ? 'Counted' : rejected ? 'Declined' : 'Needs you').replace('</div>', (ok || rejected ? '' : rowActs([['Approve', 'cash-count-confirm', c.id], ['Reject', 'cash-count-reject', c.id, 'danger']])) + '</div>'); });
    var register = counts.map(function (c) { var ok = /CONFIRMED|APPROVED/i.test(String(c.status || '')); var rejected = /REJECTED/i.test(String(c.status || '')); return '<tr><td>' + esc(dayShort(c.serviceDate) + (c.submittedAt ? ' · ' + hhmm(c.submittedAt) : '')) + '</td><td>' + esc(c.serviceName || c.funds || 'Tithes, Offering') + '</td><td>' + esc(c.recorderName || '—') + '</td><td>' + esc(c.witnessName || '—') + '</td><td>' + esc(c.deviceLabel || '—') + '</td><td class="r num">' + esc(moneyc(num(c.totalAmountCents) / 100)) + '</td><td class="r">' + stw(ok ? 'ok' : rejected ? 'off' : 'late', ok ? 'Counted' : rejected ? 'Declined' : 'Needs you') + '</td></tr>'; });
    return subwrap('giving:cash-giving', '<div class="nv-grid hy">' +
      card('', 'Waiting for the count', 'Envelopes members recorded or noted at the door', '<div class="close-num"><b class="num">' + waiting.length + '</b><span>envelopes · ' + money(expected) + ' expected</span></div><div class="rows">' + (waitRows.length ? waitRows.join('') : quiet('ob-coins', 'No envelopes waiting', 'Door notes land here on Sunday')) + '</div>') +
      card('', 'Counts to approve', 'Two counters, both PINs', '<div class="rows">' + (countRows.length ? countRows.join('') : quiet('ob-coins', 'No counts yet', 'Counts arrive from the kiosk after the service')) + '</div>' + revealBtn(pending.length ? "Approve Sunday's count" : 'Open the cash register')) +
      card('', 'This month', 'Cash as a share of giving', '<div class="kpis two"><div><span>Counted</span><b class="num">' + money(cashMonth) + '</b></div><div><span>Share</span><b class="num">' + pct(cashMonth, allMonth || cashMonth) + '%</b></div><div><span>Counts</span><b class="num">' + countedMonth.length + '</b></div></div>' + bricks(pct(cashMonth, allMonth || cashMonth), 13, 'wide') + '<div class="rows">' + row('ob-statement', deposits.length ? deposits.length + ' deposit' + (deposits.length === 1 ? '' : 's') + ' banked' : 'No deposits yet', deposits.length ? money(depositTotal) + ' taken to the bank' : 'Bank approved counts as one deposit', deposits.length ? 'ok' : 'off', deposits.length ? 'Banked' : 'None', ' data-reveal-page') + row('ob-cert', 'Still to explain', unexplained ? money(unexplained) + ' between counts and deposits' : 'Counts and deposits agree', unexplained ? 'late' : 'ok', unexplained ? 'Needs you' : 'Clear', ' data-reveal-page') + row('ob-coins', 'Envelopes on record', rows.length + ' noted · ' + waiting.length + ' not yet counted', waiting.length ? 'wait' : 'ok', waiting.length ? 'Open' : 'Clear') + '</div><p class="fine">Counts land in the register only after approval. Envelopes are intent, never money.</p>') +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' +
      card('', 'Cash register', 'Every count with its people', tbl(['Service', 'Funds', 'Recorder', 'Witness', 'Device', 'r:Amount', 'r:Status'], register, 'No cash counts yet')) + '</div>');
  }

  function subRecurring() {
    var l = live(); var plans = arr(l.recurringGivings && l.recurringGivings.recurringGivings);
    var st = function (p) { return String(p.status || '').toLowerCase(); };
    var monthly = function (p) { var a = num(p.amount || p.donationAmount); return /week/i.test(String(p.frequency || '')) ? a * 4.33 : a; };
    var active = plans.filter(function (p) { return /active|live/.test(st(p)) || !st(p); });
    var failing = plans.filter(function (p) { return /fail|past|declin|retry|expir/.test(st(p)); });
    var paused = plans.filter(function (p) { return /pause|hold/.test(st(p)); });
    var value = active.reduce(function (t, p) { return t + monthly(p); }, 0);
    var name = function (p) { return p.memberName || p.donorName || p.customerName || p.fullName || 'Member'; };
    var nextOf = function (p) { return p.nextChargeAt || p.nextRunAt || p.nextPaymentDate || p.nextBillingAt || ''; };
    var nextDates = active.map(nextOf).filter(Boolean).sort(); var nextDate = nextDates[0] || '';
    var byRail = {}; active.forEach(function (p) { var k = /payshap/i.test(String(p.provider || p.channel || p.rail || '')) ? 'PayShap monthly' : 'Card, monthly'; byRail[k] = byRail[k] || { n: 0, v: 0 }; byRail[k].n++; byRail[k].v += monthly(p); });
    var byFund = {}; active.forEach(function (p) { var k = p.fundName || p.fundCode || 'General'; byFund[k] = byFund[k] || { n: 0, v: 0 }; byFund[k].n++; byFund[k].v += monthly(p); });
    var attn = failing.slice(0, 3).map(function (p) { return row('ob-people', shortName(name(p)) + ' · ' + money(p.amount || p.donationAmount) + ' ' + (String(p.frequency || 'monthly').toLowerCase()), (p.lastError || p.failureReason || 'Card declined') + (nextOf(p) ? ' · retry ' + dayShort(nextOf(p)) : ''), 'late', 'Failed'); });
    var table = plans.slice(0, 40).map(function (p) { var s = st(p); var kind = /active|live/.test(s) || !s ? 'ok' : /pause/.test(s) ? 'wait' : 'late'; return '<tr><td>' + nameCell(name(p)) + '</td><td>' + esc(p.fundName || p.fundCode || '—') + '</td><td>' + esc(/payshap/i.test(String(p.provider || p.channel || '')) ? 'PayShap' : 'Card') + '</td><td class="num">' + esc(money(p.amount || p.donationAmount)) + ' ' + esc(String(p.frequency || 'monthly').toLowerCase()) + '</td><td>' + esc(dayShort(p.createdAt || p.joinedAt || p.created_at) || '—') + '</td><td>' + esc(dayShort(nextOf(p)) || '—') + '</td><td class="r">' + stw(kind, kind === 'ok' ? 'Active' : kind === 'wait' ? 'Paused' : 'Failed') + '</td></tr>'; });
    return subwrap('giving:recurring', '<div class="nv-grid hy">' +
      card('', 'Needs attention', 'Failed and expiring', '<div class="rows">' + (attn.length ? attn.join('') : quiet('ob-people', 'Nothing failing', 'Declines and expiring cards land here')) + '</div>' + (failing.length ? '<a class="btn block" data-go-panel="life" data-go-section="Broadcasts">Message all ' + failing.length + '</a>' : '')) +
      card('', 'Next run', nextDate ? dayWeek(nextDate) : 'No run scheduled', '<div class="close-num"><b class="num">' + money(value) + '</b><span>expected from ' + active.length + ' plan' + (active.length === 1 ? '' : 's') + '</span></div>' + bricks(active.length ? 100 : 0, 10) + '<div class="rows">' + row('ob-people', active.length + ' active plan' + (active.length === 1 ? '' : 's'), plans.length + ' on record · ' + failing.length + ' failing · ' + paused.length + ' paused', failing.length ? 'late' : 'ok', failing.length ? 'Check' : 'Healthy') + (Object.keys(byRail).length ? Object.keys(byRail).map(function (k) { return row('ob-coins', k, byRail[k].n + ' plans · ' + money(byRail[k].v), 'new', 'Scheduled'); }).join('') : quiet('ob-coins', 'No plans yet', 'Members set these up in the app')) + '</div>') +
      card('', 'By fund', Object.keys(byFund).length ? Object.keys(byFund).length + ' fund' + (Object.keys(byFund).length === 1 ? '' : 's') + ' receiving' : 'Where recurring goes', '<div class="rows">' + (Object.keys(byFund).length ? Object.keys(byFund).slice(0, 4).map(function (k) { return row('ob-gift', k, byFund[k].n + ' plans · ' + money(byFund[k].v), 'ok', 'On track'); }).join('') : quiet('ob-gift', 'No funds receiving yet', 'Recurring gifts show here by fund')) + '</div>') +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Plans', 'Every recurring gift', tbl(['Giver', 'Fund', 'Paid by', 'Amount', 'Started', 'Next', 'r:Status'], table, 'No recurring plans yet')) + '</div>');
  }

  function subFunds() {
    var l = live(); var funds = arr(l.funds); var links = arr(l.givingLinks && (l.givingLinks.givingLinks || l.givingLinks.links));
    var recent = arr(l.recent).filter(function (t) { return thisMonth(t.createdAt || t.paidAt); });
    var monthByFund = {}; recent.forEach(function (t) { var k = t.fundName || t.fundCode || ''; monthByFund[k] = (monthByFund[k] || 0) + num(t.amount); });
    var illo = function (f) { return fundIllo(f); };
    var tiles = funds.filter(function (f) { return f.active !== false; }).slice(0, 5).map(function (f) { return '<div class="tile"' + (f.id ? ' data-fund-edit="' + esc(f.id) + '" title="Edit ' + esc(f.name) + '"' : '') + '>' + svg(illo(f)) + '<b>' + esc(f.name) + '</b><small>' + esc(f.code || '') + '</small></div>'; }).concat(['<div class="tile" data-reveal-page>' + svg('ob-more') + '<b>Add fund</b><small>New tile</small></div>']);
    // this month's total per fund comes from the server's fund totals (the recent list is capped and undercounts);
    // the target is the one set in the fund's settings (funds.monthly_target, 2026-10-01)
    var totals = arr(l.totals);
    var monthOf = function (f) { var t = totals.filter(function (x) { return String(x.fundId || x.id || '') === String(f.id); })[0]; return t ? num(t.currentMonthTotal) : (monthByFund[f.name] || monthByFund[f.code] || 0); };
    var withTarget = funds.filter(function (f) { return f.active !== false; }).sort(function (a, b) { return (num(b.monthlyTarget) > 0) - (num(a.monthlyTarget) > 0); });
    var targets = withTarget.slice(0, 5).map(function (f) { var got = monthOf(f); var target = num(f.monthlyTarget || f.targetAmount || f.target); var pace = targetPace(got, target); return row(illo(f), f.name, target ? money(got) + ' of ' + money(target) + ' · ' + money(Math.max(target - got, 0)) + ' to go' : money(got) + ' this month · no target set', pace.kind, pace.word); });
    var qr = [row('ob-qr', 'Church QR', 'All funds · poster and screens', 'ok', 'Live')].concat(links.slice(0, 3).map(function (k) { return row('ob-qr', (k.title || k.label || k.fundName || 'Giving link'), [k.fundName || k.projectTitle || null, k.url ? 'link and QR' : null].filter(Boolean).join(' · ') || 'Giving link', k.active === false ? 'off' : 'ok', k.active === false ? 'Off' : 'Live'); }));
    var table = funds.map(function (f) { return '<tr><td><span class="name">' + esc(f.name) + '</span></td><td>' + esc(f.code || '—') + '</td><td>' + svg(illo(f)).replace('<svg ', '<svg style="width:26px;height:24px;vertical-align:middle" ') + '</td><td class="num">' + esc(num(f.targetAmount || f.monthlyTarget) ? money(f.targetAmount || f.monthlyTarget) : '—') + '</td><td>' + (f.visible === false || f.hidden ? 'No' : 'Yes') + '</td><td>' + (f.section18a === false || f.taxDeductible === false ? 'No' : 'Yes') + '</td><td class="r">' + stw(f.active === false ? 'off' : 'ok', f.active === false ? 'Archived' : 'Live') + '</td></tr>'; });
    return subwrap('giving:funds', '<div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Give screen tiles', 'What members tap first', '<div class="tiles6">' + tiles.join('') + '</div><p class="fine">Up to eight tiles show on the Give screen. The first is the default.</p>') + '</div><div class="nv-grid hy2">' +
      card('', 'Targets this month', monthName() + ' · set a target in a fund’s settings', '<div class="rows">' + (targets.length ? targets.join('') : quiet('ob-gift', 'No funds yet', 'Add a fund to start')) + '</div>') +
      card('', 'QR codes', 'One per fund, one for the church', '<div class="rows">' + qr.join('') + '</div>' + revealBtn('Download poster pack')) +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Fund settings', funds.length + ' fund' + (funds.length === 1 ? '' : 's') + ' · ' + funds.filter(function (f) { return f.active !== false; }).length + ' live · ' + funds.filter(function (f) { return f.active === false; }).length + ' archived · a QR for each', tbl(['Fund', 'Code', 'Icon', 'Target', 'Visible', '18A', 'r:Status'], table, 'No funds yet')) + '</div>');
  }

  // Below Church+ the server refuses the pledge feed, so painting the ordinary page would tell the church it has
  // no pledges when the truth is the feature is not on their plan. The classic page has an upgrade panel for this;
  // this layer replaces that page, so it has to carry the same check.
  function planTier() {
    var a = live().portalAccess || {};
    return String((a.platformFee && a.platformFee.tierCode) || (a.platformTier && (a.platformTier.code || a.platformTier.tierCode)) || 'STARTER').trim().toUpperCase();
  }
  function belowChurchPlus() { return ['CHURCH_PLUS', 'ENTERPRISE'].indexOf(planTier()) < 0; }
  function upgradePanel(key, title, what) {
    return subwrap(key, '<div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', title, 'Not on this church’s plan', '<div class="rows">' + row('ob-cert', 'Current plan', planTier().replace(/_/g, ' ').toLowerCase().replace(/^\w/, function (c) { return c.toUpperCase(); }), 'off', 'Now') + row('ob-gift', 'Needed', 'Church+ · ' + what, 'wait', 'Church+', jump('requestSubscription', 'admin', 'Subscription')) + '</div>') + '</div>');
  }

  function subPledges() {
    // every plan records pledges since 2026-10-01; members see theirs in the app
    var l = live(); var p = l.pledges || {}; var rows = arr(p.pledges); var sum = p.summary || {};
    var received = first([sum.received], rows.reduce(function (t, r) { return t + num(r.receivedAmount); }, 0));
    var pledged = first([sum.pledged], rows.reduce(function (t, r) { return t + num(r.pledgedAmount); }, 0));
    var dueMonth = rows.filter(function (r) { return thisMonth(r.targetDate || r.nextDueAt) && num(r.remainingAmount) > 0; }).reduce(function (t, r) { return t + num(r.remainingAmount); }, 0);
    var groups = {}; rows.forEach(function (r) { var k = r.campaignName || r.appeal || r.fundName || 'Pledges'; groups[k] = groups[k] || { pledged: 0, received: 0, n: 0, due: null }; groups[k].pledged += num(r.pledgedAmount); groups[k].received += num(r.receivedAmount); groups[k].n++; if (r.targetDate && (!groups[k].due || r.targetDate < groups[k].due)) groups[k].due = r.targetDate; });
    var appealCards = Object.keys(groups).slice(0, 2).map(function (k) { var g = groups[k]; var togo = Math.max(g.pledged - g.received, 0); return card('', k, money(g.pledged) + (g.due ? ' by ' + dayShort(g.due) : ''), '<div class="close-num"><b class="num">' + money(togo) + '</b><span>to go</span></div>' + bricks(pct(g.received, g.pledged), 10) + '<div class="rows">' + row('ob-people', g.n + ' pledger' + (g.n === 1 ? '' : 's'), money(g.pledged) + ' pledged · ' + money(g.received) + ' received', g.received >= g.pledged ? 'ok' : 'wait', g.received >= g.pledged ? 'Complete' : 'In progress') + '</div>'); });
    appealCards = appealCards.slice(0, 1);
    var totals = card('', 'All pledges', rows.length ? first([sum.active], rows.length) + ' pledger' + (first([sum.active], rows.length) === 1 ? '' : 's') : 'Nothing pledged yet', '<div class="close-num"><b class="num">' + money(received) + '</b><span>of ' + money(pledged) + ' pledged · ' + pct(received, pledged) + '%</span></div>' + bricks(pct(received, pledged), 10) + '<div class="rows">' + row('ob-coins', 'Remaining', money(first([sum.remaining], Math.max(pledged - received, 0))) + ' still to come in', pledged > received ? 'wait' : 'ok', pledged > received ? 'Open' : 'Complete') + row('ob-cal', 'Due this month', dueMonth ? money(dueMonth) + ' falls due in ' + monthName() : 'Nothing due this month', dueMonth ? 'wait' : 'ok', dueMonth ? 'Due' : 'Clear') + '</div>');
    if (!appealCards.length) appealCards.push(card('', 'No appeal yet', 'Pledges group by fund or campaign', '<div class="rows">' + quiet('ob-cert', 'Nothing pledged yet', 'Members pledge from the app or a form') + '</div>'));
    var tmpl = arr(l.whatsappTemplates && l.whatsappTemplates.templates).some(function (t) { return /pledge/i.test(String(t.name || t.templateName || t.key || '')); });
    var table = rows.slice(0, 40).map(function (r) { var rem = num(r.remainingAmount); var kind = rem <= 0 ? 'ok' : dt(r.targetDate) && dt(r.targetDate) < new Date() ? 'late' : 'wait'; return '<tr><td>' + nameCell(r.donorName || r.memberName || 'Member') + '</td><td>' + esc(r.campaignName || r.fundName || '—') + '</td><td class="num">' + esc(money(r.pledgedAmount)) + '</td><td class="num">' + esc(money(r.receivedAmount)) + '</td><td>' + esc(dayShort(r.targetDate || r.nextDueAt) || '—') + '</td><td class="r">' + stw(kind, kind === 'ok' ? 'Fulfilled' : kind === 'late' ? 'Overdue' : 'On track') + '</td></tr>'; });
    return subwrap('giving:pledges', '<div class="nv-grid hy">' + totals + appealCards.join('') +
      // what members really get (2026-10-01): their pledge in the app; reminders are a broadcast the church sends — nothing
      // goes out on its own, and 18A statements do not carry pledges (the card said both)
      card('', 'Members and reminders', 'What givers see, and how to nudge them', '<div class="rows">' + row('ob-gift', 'My pledges in the app', 'Each member sees what they pledged, what they have given and what is left, with a Give button', 'ok', 'On') + row('ob-more', 'Reminders', tmpl ? 'Pledge reminder template ready · send it as a broadcast when you choose' : 'Add a pledge reminder under Church Life › Broadcasts and send it when you choose', tmpl ? 'ok' : 'wait', tmpl ? 'Ready' : 'Add') + '</div>') +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Pledges', 'Every promise and what has come in', tbl(['Pledger', 'Appeal', 'Pledged', 'Received', 'Next due', 'r:Status'], table, 'No pledges yet')) + '</div>');
  }

  function subSection18a() {
    // every plan issues 18A certificates since 2026-10-01
    var l = live(); var s = l.section18a || {}; var donors = arr(s.donors); var sum = s.summary || {}; var settings = (l.section18aSettings && l.section18aSettings.settings) || l.section18aSettings || {};
    var noId = donors.filter(function (d) { return !(d.identificationNumber || d.taxReference); }); var noAddr = donors.filter(function (d) { return !(d.addressLine || d.city || d.postalCode); });
    var seen = {}, dupes = []; donors.forEach(function (d) { var k = String(d.donorName || d.name || '').trim().toLowerCase(); if (!k) return; if (seen[k]) dupes.push(d); seen[k] = 1; });
    var ready = donors.filter(function (d) { return (d.identificationNumber || d.taxReference) && (d.addressLine || d.city); }).length;
    var needs = noId.length + noAddr.length;
    var table = donors.slice(0, 40).map(function (d) { var ok = (d.identificationNumber || d.taxReference) && (d.addressLine || d.city); return '<tr><td>' + nameCell(d.donorName || d.name || 'Giver') + '</td><td>' + esc(d.identificationNumber || d.taxReference || '—') + '</td><td>' + esc([d.addressLine, d.city].filter(Boolean).join(', ') || '—') + '</td><td class="num">' + esc(String(num(d.giftCount || d.gifts))) + '</td><td class="r num">' + esc(money(d.totalAmount)) + '</td><td class="r">' + stw(ok ? 'ok' : (d.identificationNumber || d.taxReference) ? 'wait' : 'late', ok ? 'Ready' : (d.identificationNumber || d.taxReference) ? 'Address' : 'ID needed') + '</td></tr>'; });
    return subwrap('giving:18a', '<div class="nv-grid hy">' +
      card('', 'Certificates', 'Tax year ' + (s.taxYear || new Date().getFullYear()) + (s.enabled === false ? ' · 18A off' : ''), '<div class="close-num"><b class="num">' + ready + '</b><span>giver' + (ready === 1 ? '' : 's') + ' on track</span></div>' + bricks(pct(ready, donors.length || 1), 13, 'wide') + '<div class="rows">' + row('ob-people', donors.length + ' giver' + (donors.length === 1 ? '' : 's') + ' on record', money(first([sum.totalAmount, sum.total], 0)) + ' qualifying giving this tax year', 'ok', 'Counted') + row('ob-cert', first([sum.unissuedCount], 0) + ' unissued', first([sum.unissuedCount], 0) ? 'Certificates still to send' : 'Everything issued so far', first([sum.unissuedCount], 0) ? 'wait' : 'ok', first([sum.unissuedCount], 0) ? 'Pending' : 'Clear') + '</div><p class="fine">Cash counts approved, refunds excluded' + (settings.pboNumber ? ', PBO ' + esc(settings.pboNumber) : ', PBO number not set') + '.</p>') +
      card('', 'Needs a detail', 'Certificates that would fail', '<div class="rows">' + (needs || dupes.length ? [noId.length ? row('ob-cert', noId.length + ' giver' + (noId.length === 1 ? '' : 's') + ' · no ID number', 'Ask in the app before February', 'late', 'Ask') : '', noAddr.length ? row('ob-people', noAddr.length + ' giver' + (noAddr.length === 1 ? '' : 's') + ' · no address', 'Ask in the app', 'wait', 'Ask') : '', dupes.length ? row('ob-people', dupes.length + ' duplicate' + (dupes.length === 1 ? '' : 's'), shortName(dupes[0].donorName || dupes[0].name) + ' appears twice', 'late', 'Merge') : ''].join('') : quiet('ob-cert', 'Every giver has their details', 'Nothing would fail')) + '</div>' + (needs ? '<a class="btn block" data-go-panel="life" data-go-section="Broadcasts">Ask all ' + needs + ' in one message</a>' : '')) +
      card('', 'Last tax year', (s.taxYear ? (s.taxYear - 1) + '/' + String(s.taxYear).slice(2) : 'Previous year') + (sum.issuedAt ? ' · issued ' + dayShort(sum.issuedAt) : ''), '<div class="kpis two"><div><span>Certificates</span><b class="num">' + first([sum.issuedCount, sum.issued, sum.certificates, sum.certificateCount], 0) + '</b></div><div><span>Total</span><b class="num">' + money(first([sum.totalAmount, sum.total], 0)) + '</b></div><div><span>Resent</span><b class="num">' + first([sum.resent], 0) + '</b></div></div><div class="rows">' + row('ob-cert', 'Certificate template', [churchName() || 'Church logo', settings.pboNumber ? 'PBO ' + settings.pboNumber : 'PBO not set', settings.signatoryName ? 'signatory ' + shortName(settings.signatoryName) : null].filter(Boolean).join(', '), settings.pboNumber ? 'ok' : 'wait', settings.pboNumber ? 'Ready' : 'Set up') + '</div>') +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' + card('', 'Givers', 'What each certificate will say', tbl(['Giver', 'ID number', 'Address', 'Gifts', 'r:Total', 'r:Status'], table, 'No qualifying givers yet')) + '</div>');
  }

  var STAFF_ROLES = { admin: 'Owner · all tabs', super: 'Owner · all tabs', finance: 'Finance', accountant: 'Finance · accountant', pastor: 'Pastor · pastors app', usher: 'Usher lead · kiosk', teacher: "Kids lead · children's desk", kids_team: 'Kids team', comms: 'Comms', prayer_team_lead: 'Prayer team lead' };
  function subAdminUsers() {
    var l = live(); var me = l.profile || {};
    var staff = arr(l.profiles).filter(function (p) { return STAFF_ROLES[String(p.role || '').toLowerCase()]; }).slice(0, 6);
    var people = staff.map(function (p) { var isMe = String(p.memberPk || p.id) === String(me.id || me.memberPk); return row('ob-people', p.fullName || p.name || 'Member', STAFF_ROLES[String(p.role || '').toLowerCase()] + (isMe ? ' · signed in now' : p.lastSeenAt ? ' · last seen ' + ago(p.lastSeenAt) : p.hasCounterPin ? ' · counter PIN set' : ''), isMe ? 'ok' : p.invitePending ? 'wait' : 'ok', isMe ? 'You' : p.invitePending ? 'Invite sent' : 'Active', go('people', 'Members')); });
    // church logins (2026-10-14): admin@ and finance@ the church, and who uses each
    var logins = arr(l.churchLogins && l.churchLogins.logins).slice(0, 4).map(function (g) { var off = !!g.disabledAt; return row('ob-cert', g.email, String(g.roleLabel || g.role || '').split(' · ')[0] + ' · church login' + (g.usedByName ? ' · used by ' + g.usedByName : ''), off ? 'off' : g.passwordSet ? 'ok' : 'wait', off ? 'Off' : g.passwordSet ? 'In use' : 'Link sent', ' data-reveal-page'); });
    var devices = arr(l.deviceAccounts && l.deviceAccounts.accounts).slice(0, 4).map(function (d) { var kids = /kid|child|teacher/i.test(String(d.mode || d.deviceMode || d.role || d.label || d.username || '')); var card = String(d.deviceMode || d.mode || '').toUpperCase() === 'CARD'; return row(card ? 'ob-coins' : 'ob-qr', d.label || d.name || d.username || 'Tablet', (card ? 'Card giving' : kids ? 'Kids desk' : 'Main entrance') + (d.lastSeenAt ? ' · last seen ' + dayWeek(d.lastSeenAt) + ' ' + hhmm(d.lastSeenAt) : ' · not signed in yet'), d.lastSeenAt ? 'ok' : 'off', d.lastSeenAt ? 'Locked' : 'New', ' data-reveal-page'); });
    var counters = arr(l.cashCounters).slice(0, 5).map(function (c) { var has = c.hasCounterPin !== false && (c.hasCounterPin || c.pinSet); return row('ob-coins', c.fullName || c.name || 'Counter', (has ? 'PIN set' : 'No PIN') + (num(c.countCount || c.counts) ? ' · ' + num(c.countCount || c.counts) + ' counts' : ''), has ? 'ok' : 'off', has ? 'Can count' : 'Set a PIN', ' data-reveal-page'); });
    var seats = l.portalAccess && l.portalAccess.platformTier && l.portalAccess.platformTier.memberLimit;
    var cell = function (v) { return '<td><b class="' + (v === 'Yes' ? 'yes' : v === 'No' ? 'no' : 'part') + '">' + esc(v) + '</b></td>'; };
    var matrix = ROLE_MATRIX.map(function (r) { return '<tr><td><span class="name">' + esc(r[0]) + '</span></td>' + r.slice(1).map(cell).join('') + '</tr>'; });
    return subwrap('admin:users', '<div class="nv-grid hy">' +
      card('', 'People with access', staff.length + (seats && seats.max ? ' of ' + seats.max + ' seats' : ' with a role') + ' on ' + (planName() || 'the plan') + ' · accountants see ' + (arr(l.portalSettings && l.portalSettings.accountantTabs).length ? arr(l.portalSettings.accountantTabs).join(', ') : 'the default tabs'), '<div class="rows">' + logins.join('') + (people.length ? people.join('') : logins.length ? '' : quiet('ob-people', 'Only you so far', 'Invite the finance team and the pastor')) + row('ob-cert', 'Add a church login', 'Admin and Finance use the church\u2019s email, like admin@', 'new', 'Add', jump('addChurchLogin', 'admin', 'Access')) + '</div>' + goBtn('Invite someone', 'people', 'Members')) +
      card('', 'Devices', 'Tablets and card machines', '<div class="rows">' + (devices.length ? devices.join('') : quiet('ob-qr', 'No devices yet', 'Create door, kids, visitor or card access')) + row('ob-globe', 'Kiosk language', kioskLanguageName(l.portalSettings && l.portalSettings.kioskLanguage) + ' · every tablet shows it', 'ok', 'Change', jump('saveKioskLanguage', 'admin', 'Access')) + '</div>' + actBtn('Add a device', 'saveDeviceAccount', 'admin', 'Access')) +
      card('', 'Ushers and counters', 'Who may take card gifts and count cash', '<div class="rows">' + (counters.length ? counters.join('') : quiet('ob-coins', 'No ushers or counters yet', 'Give two trusted members a PIN')) + '</div>' + (counters.length ? '' : revealBtn('Add an usher or counter'))) + '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' +
      card('', 'What each role can do', 'Change with care · owner only', '<table class="tbl full"><thead><tr><th>Area</th><th>Owner</th><th>Finance</th><th>Pastor</th><th>Usher lead</th><th>Support (Churpay)</th></tr></thead><tbody>' + matrix.join('') + '</tbody></table>') + '</div>');
  }

  var ROLE_MATRIX = [['See giving totals', 'Yes', 'Yes', 'Yes', 'No', 'Read only'], ['See individual gifts', 'Yes', 'Yes', 'No', 'No', 'Read only'], ['Approve cash counts', 'Yes', 'Yes', 'No', 'No', 'No'], ['Approve refunds', 'Yes', 'Yes', 'No', 'No', 'Request only'], ['Run payouts', 'Yes', 'No', 'No', 'No', 'No'], ['Check people in', 'Yes', 'No', 'Yes', 'Yes', 'No'], ['Kids pickup release', 'Yes', 'No', 'Yes', 'Yes', 'No'], ['Send broadcasts', 'Yes', 'No', 'Yes', 'No', 'No'], ['Change funds and branding', 'Yes', 'No', 'No', 'No', 'No'], ['Invite users', 'Yes', 'No', 'No', 'No', 'No']];

  /* Payments: the rails, what members see when they give, and Section 18A. */
  function subAdminIntegrations() {
    var l = live(); var pay = l.paystackStatus || {}; var c = l.church || {}; var bank = arr(pay.bankAccountCandidates)[0] || {};
    var last4 = String(bank.accountLast || bank.accountNumberLast4 || c.bankAccountNumber || '').slice(-4);
    var ps = (l.portalSettings && (l.portalSettings.settings || l.portalSettings)) || {};
    var quick = arr(ps.quickAmounts || c.quickAmounts).length ? arr(ps.quickAmounts || c.quickAmounts).map(function (v) { return 'R' + v; }).join(' · ') : 'R50 · R100 · R200 · R500';
    var s18 = l.section18aSettings || {}; var pbo = s18.pboNumber || s18.pbo_number || '';
    var churchPlus = /PLUS|ENTERPRISE/i.test(String(l.portalAccess && l.portalAccess.platformTier && l.portalAccess.platformTier.code || ''));
    var s18jump = jump('saveSection18aSettings', 'admin', 'Payments');
    return subwrap('admin:integrations', '<div class="nv-grid hy">' +
      card('', 'Payments', 'Ways members can give', '<div class="rows">' + row('ob-coins', 'Paystack', pay.connected ? 'Connected' + (last4 ? ' · settles to ····' + last4 : '') + ' · weekly' : 'Not connected yet', pay.connected ? 'ok' : 'late', pay.connected ? 'Connected' : 'Connect', jump(pay.connected ? 'verifyPaystackAccount' : 'connectPaystack', 'admin', 'Payments')) + row('ob-qr', 'PayShap', 'Not available yet · checkout does not offer it', 'off', 'Off', jump('verifyPaystackAccount', 'admin', 'Payments')) + row('ob-cert', 'Cards', 'Visa, Mastercard · 3-D Secure', pay.connected ? 'ok' : 'off', pay.connected ? 'On' : 'Off', jump(pay.connected ? 'verifyPaystackAccount' : 'connectPaystack', 'admin', 'Payments')) + '</div>') +
      card('', 'Giving', 'What members see when they give', '<div class="rows">' + row('ob-coins', 'Quick amounts', quick, 'ok', 'Set', jump('saveGivingSettings', 'admin', 'Payments')) + row('ob-people', 'Guest giving', ps.guestGiving === false ? 'Off' : 'On · receipt by email', ps.guestGiving === false ? 'off' : 'ok', ps.guestGiving === false ? 'Off' : 'On', jump('saveGivingSettings', 'admin', 'Payments')) + row('ob-more', 'Anonymous option', ps.anonymousGiving === false ? 'Off' : 'On', ps.anonymousGiving === false ? 'off' : 'ok', ps.anonymousGiving === false ? 'Off' : 'On', jump('saveGivingSettings', 'admin', 'Payments')) + '</div>') +
      card('', 'Section 18A', 'Tax certificates for donors', '<div class="rows">' + row('ob-cert', 'PBO number', pbo ? 'PBO ' + pbo : 'Add your PBO number to issue certificates', pbo ? 'ok' : 'wait', pbo ? 'On file' : 'Add', s18jump) + row('ob-gift', 'Certificates', s18.section18aEnabled ? 'Issued every February for the past tax year' : 'Switched off', s18.section18aEnabled ? 'ok' : 'off', s18.section18aEnabled ? 'On' : 'Off', s18jump) + row('ob-people', 'Signatory', s18.signatoryName ? s18.signatoryName + (s18.signatoryTitle ? ' · ' + s18.signatoryTitle : '') : 'Who signs the certificates', s18.signatoryName ? 'ok' : 'wait', s18.signatoryName ? 'Set' : 'Add', s18jump) + '</div>') + '</div>');
  }

  /* Messaging: WhatsApp, SMS and how far the church's messages reach. */
  // SMS is a server switch (off since 2026-09-29): words follow it instead of promising an SMS that never goes
  function smsOn() { var w = live().whatsappSettings || {}; return w.smsEnabled === true; }
  function msgWords() { return smsOn() ? 'WhatsApp and SMS' : 'WhatsApp messages'; }
  // WhatsApp/SMS this month against the plan, the extra messages bought, and Buy more (founder 2026-09-24).
  function messagesRows(usage, used, cap) {
    var mp = live().messagePacks || {}; var buy = jump('buyMessages', 'admin', 'Messaging');
    var allowance = num(first([mp.allowance, cap], 0)); var spent = num(first([mp.used, used], 0)); var credits = num(mp.credits); var back = mp.resetsOn || 'the 1st';
    var pending = arr(mp.topups).filter(function (t) { return t.status === 'PENDING' && t.method === 'EFT'; })[0];
    var capped = mp.capped != null ? !!mp.capped : !!usage.capped;
    var near = !capped && allowance && credits <= 0 && spent >= Math.ceil(allowance * 0.8);
    var out = capped
      ? row('ob-more', msgWords() + ' paused', 'All ' + allowance + ' used this month · back on ' + back + ' · the app still notifies members; receipts, tickets, check-in and pickup messages still go', 'late', 'Buy more', buy)
      : row('ob-more', msgWords(), (spent ? spent + ' of ' + allowance + ' used this month' : 'Nothing sent yet · ' + allowance + ' a month on your plan') + (credits ? ' · then ' + credits + ' extra' : '') + (near ? ' · back on ' + back : ''), near ? 'wait' : spent ? 'ok' : 'off', near ? 'Nearly used' : spent ? 'Sending' : 'Quiet', go('life', 'Broadcasts'));
    out += row('ob-coins', 'Extra messages', credits ? credits + ' bought and not used yet · they never expire' : 'R69 for 100, R299 for 500 · paid at once · they never expire', credits ? 'ok' : 'new', 'Buy more', buy);
    if (pending) out += row('ob-cert', 'Invoice ' + pending.reference, pending.label + ' · added when Churpay confirms the EFT', 'wait', 'Waiting');
    return out;
  }
  function subAdminMessaging() {
    var l = live(); var wa = (l.whatsappSettings && l.whatsappSettings.settings) || {}; var provider = String(wa.provider || 'LOG').toUpperCase();
    var usage = (l.messagingUsage && (l.messagingUsage.usage || l.messagingUsage.summary)) || {}; var consent = (l.whatsappConsent && (l.whatsappConsent.consent || l.whatsappConsent)) || {};
    var templates = arr(l.whatsappTemplates && l.whatsappTemplates.templates || l.whatsappTemplates); var approved = templates.filter(function (x) { return x.active !== false && /approved|active/i.test(String(x.status || 'approved')); }).length;
    var used = num(first([usage.used, usage.sent, usage.totalSent], 0)); var cap = num(first([usage.limit, usage.included], 0));
    return subwrap('admin:messaging', '<div class="nv-grid hy">' +
      card('', 'Messages', 'How the church talks', '<div class="rows">' + row('ob-more', 'WhatsApp Business', provider === 'WHATSAPP_CLOUD' ? (churchName() || 'Church') + (wa.phoneNumber || wa.fromNumber ? ' · ' + (wa.phoneNumber || wa.fromNumber) : '') : 'Not connected · messages log only', provider === 'WHATSAPP_CLOUD' ? 'ok' : 'wait', provider === 'WHATSAPP_CLOUD' ? 'On' : 'Set up', jump('saveWhatsAppSettings', 'admin', 'Messaging')) + row('ob-people', 'SMS', provider === 'TWILIO' ? 'Twilio · fallback for members without WhatsApp' : 'Fallback for members without WhatsApp', provider === 'TWILIO' ? 'ok' : 'off', provider === 'TWILIO' ? 'On' : 'Off', jump('saveWhatsAppSettings', 'admin', 'Messaging')) + row('ob-cert', 'Email receipts', 'From giving@churpay.com on behalf of ' + (churchName() || 'the church'), 'ok', 'On', go('admin', 'Messaging')) + '</div>') +
      card('', 'Reach', 'This month', '<div class="rows">' + messagesRows(usage, used, cap) + row('ob-cert', 'Templates', approved ? approved + ' approved' : 'No approved templates yet', approved ? 'ok' : 'wait', approved ? 'Ready' : 'Add', jump('saveWhatsAppTemplate', 'admin', 'Messaging')) + row('ob-people', 'Your consent', consent.whatsappOptIn ? 'You receive WhatsApp from Churpay' : 'You have not opted in to WhatsApp', consent.whatsappOptIn ? 'ok' : 'off', consent.whatsappOptIn ? 'Given' : 'Off', jump('saveWhatsAppConsent', 'admin', 'Messaging')) + '</div>') +
      card('', 'Test it', 'Before Sunday', '<div class="rows">' + (smsOn() ? row('ob-qr', 'Send a test SMS', 'One welcome SMS to your own phone through the gateway', 'ok', 'Try', jump('testSms', 'admin', 'Messaging')) : row('ob-qr', 'SMS is off', 'Members without WhatsApp get app notifications · Churpay switches SMS on once the networks approve it', 'off', 'Off')) + row('ob-church', 'Email receipts', 'From giving@churpay.com on behalf of ' + (churchName() || 'the church'), 'ok', 'On', go('giving', 'Transactions')) + '</div>') + '</div>');
  }

  /* Projects: what members can give to beyond the funds — photos, targets, review state and the shop. */
  function projectIllo(p) {
    var s = String((p && (p.title || p.summary)) || '').toLowerCase();
    if (/roof/.test(s)) return 'ob-roof'; if (/window|glass/.test(s)) return 'ob-window'; if (/build|hall|church|renovat|paint|floor|chair/.test(s)) return 'ob-church';
    if (/camp|trip|retreat|conference/.test(s)) return 'ob-tent'; if (/mission|outreach|village|abroad/.test(s)) return 'ob-globe'; if (/child|kid|youth|school|creche|uniform|book/.test(s)) return 'ob-child';
    if (/clinic|medic|health|hospital/.test(s)) return 'ob-medical'; if (/cloth|blanket|winter|jersey/.test(s)) return 'ob-clothes'; if (/food|feed|soup|meal|kitchen|hamper/.test(s)) return 'ob-bowl';
    if (/house|home|shelter|orphan/.test(s)) return 'ob-house'; if (/sound|screen|projector|equip|instrument|music|bus|vehicle|car/.test(s)) return 'ob-more'; return 'ob-gift';
  }
  function projectPhoto(p) { var urls = [p.coverImageUrl, p.imageUrl, p.thumbnailUrl, p.photoUrl].concat(arr(p.imageUrls)).filter(function (u) { return /^https?:\/\/|^\//.test(String(u || '')); }); return urls[0] || ''; }
  function projectArt(p, cls) { var u = projectPhoto(p); return u ? '<img class="ph' + (cls ? ' ' + cls : '') + '" src="' + esc(u) + '" alt="">' : svg(projectIllo(p)); }
  function projectWord(p) {
    var st = String(p.status || 'PENDING').toUpperCase(); var got = num(p.raisedAmount), target = num(p.targetAmount);
    if (st === 'ARCHIVED') return ['off', 'Closed']; if (st === 'REJECTED' || st === 'CHANGES_REQUESTED') return ['late', 'Changes needed']; if (st !== 'APPROVED') return ['wait', 'In review'];
    if (!target) return ['ok', 'Open-ended']; if (got >= target) return ['ok', 'Reached']; if (got >= target * 0.5) return ['wait', 'Halfway']; return [dt(p.endsAt) && dt(p.endsAt) < new Date() ? 'late' : 'wait', dt(p.endsAt) && dt(p.endsAt) < new Date() ? 'Past its date' : 'Building'];
  }
  function subProjects() {
    var l = live(); var all = arr(l.projects); var live_ = all.filter(function (p) { return String(p.status || '').toUpperCase() === 'APPROVED'; });
    var waiting = all.filter(function (p) { return /PENDING|REJECTED|CHANGES/.test(String(p.status || 'PENDING').toUpperCase()); });
    var open = all.filter(function (p) { return String(p.status || '').toUpperCase() !== 'ARCHIVED'; });
    var raised = open.reduce(function (s, p) { return s + num(p.raisedAmount); }, 0); var target = open.reduce(function (s, p) { return s + num(p.targetAmount); }, 0);
    var meta = function (p) { var got = num(p.raisedAmount), tg = num(p.targetAmount); return [tg ? money(got) + ' of ' + money(tg) : money(got) + ' raised · no target', p.fundName ? 'into ' + p.fundName : null, p.endsAt ? 'ends ' + dayShort(p.endsAt) : null].filter(Boolean).join(' · '); };
    var tiles = (live_.length ? live_ : open).slice(0, 5).map(function (p) { return '<div class="tile" data-beta-row-action="project-edit" data-id="' + esc(p.id) + '">' + projectArt(p) + '<b>' + esc(p.title || 'Project') + '</b><small>' + esc(num(p.targetAmount) ? money(num(p.raisedAmount)) + ' of ' + money(p.targetAmount) : money(num(p.raisedAmount)) + ' raised') + '</small></div>'; })
      .concat(['<div class="tile"' + jump('createProject', 'admin', 'Projects') + '>' + svg('ob-more') + '<b>Start a project</b><small>Photos, target, story</small></div>']);
    var progress = open.slice(0, 6).map(function (p) { var w = projectWord(p); return row(projectIllo(p), p.title || 'Project', meta(p), w[0], w[1], ' data-beta-row-action="project-edit" data-id="' + esc(p.id) + '"'); });
    var review = waiting.slice(0, 5).map(function (p) { var w = projectWord(p); return row('ob-cert', p.title || 'Project', p.reviewComment ? 'Churpay says: ' + p.reviewComment : w[1] === 'In review' ? 'Sent ' + (p.createdAt ? dayShort(p.createdAt) : '') + ' · members cannot see it yet' : 'Fix the note and save to resend', w[0], w[1], ' data-beta-row-action="project-edit" data-id="' + esc(p.id) + '"'); });
    var shop = live_.slice(0, 4).map(function (p) { return '<div>' + svg('ob-shirt') + '<span><b>' + esc(p.title || 'Project') + '</b><small>Sell items whose sales fill this target</small></span>' + rowActs([['Open shop', 'project-shop', p.id], ['Share', 'project-share', p.id]]) + '</div>'; });
    var byVis = { pub: open.filter(function (p) { return String(p.visibility || 'PUBLIC').toUpperCase() === 'PUBLIC'; }).length, church: open.filter(function (p) { return String(p.visibility || 'PUBLIC').toUpperCase() !== 'PUBLIC'; }).length, closed: all.length - open.length };
    return subwrap('admin:projects', '<div class="nv-grid hy2" style="grid-template-columns:1fr">' +
      card('', 'Projects members can give to', live_.length ? live_.length + ' live · shown on the Give screen and the public page' : 'Nothing live yet · the first one goes public after Churpay reviews it', '<div class="tiles6">' + tiles.join('') + '</div><p class="fine">Tap a project to edit it. Up to five show here; the full list with photos, links and the shop sits below.</p>') +
      '</div><div class="nv-grid hy">' +
      card('', 'Targets', 'Where each project stands', '<div class="rows">' + (progress.length ? progress.join('') : quiet('ob-gift', 'No projects yet', 'Start one above')) + '</div>') +
      card('', 'Awaiting review', waiting.length ? waiting.length + ' with Churpay' : 'Nothing waiting', '<div class="rows">' + (review.length ? review.join('') : quiet('ob-cert', 'All clear', 'Churpay reviews each new project before it goes public')) + '</div>') +
      card('', 'Raised so far', open.length ? 'Across ' + open.length + ' open project' + (open.length === 1 ? '' : 's') : 'No open projects', '<div class="close-num"><b class="num">' + money(raised) + '</b><span>' + (target ? 'of ' + money(target) + ' · ' + pct(raised, target) + '%' : 'no targets set') + '</span></div>' + (target ? bricks(pct(raised, target), 10) : '') + '<div class="rows">' + row('ob-globe', 'Public', byVis.pub + ' on the public page', byVis.pub ? 'ok' : 'off', byVis.pub ? 'Live' : 'None') + row('ob-church', 'Church only', byVis.church + ' for members', byVis.church ? 'ok' : 'off', byVis.church ? 'Live' : 'None') + row('ob-more', 'Closed', byVis.closed + ' archived', 'off', byVis.closed ? 'Done' : 'None') + '</div>' + revealBtn('Open the full list')) +
      '</div><div class="nv-grid hy2" style="grid-template-columns:1fr">' +
      card('', 'Fundraising shop', 'Items sold on a project page fill its target', '<div class="rows">' + (shop.length ? shop.join('') : quiet('ob-shirt', 'No live project to sell on yet', 'The shop opens once a project is approved')) + '</div>') + '</div>');
  }

  /* Church Jobs: adverts, who has applied, and how far the advert reaches. */
  function jobType(v) { return ({ FULL_TIME: 'Full time', PART_TIME: 'Part time', CONTRACT: 'Contract', VOLUNTEER: 'Volunteer', INTERNSHIP: 'Internship', TEMPORARY: 'Temporary' })[String(v || '').toUpperCase()] || (v ? String(v).replace(/_/g, ' ').toLowerCase().replace(/^\w/, function (c) { return c.toUpperCase(); }) : 'Role'); }
  function jobWord(j) {
    var st = String(j.status || 'DRAFT').toUpperCase(); var ends = dt(j.expiresAt);
    if (st === 'CLOSED') return ['off', 'Closed']; if (st === 'PUBLISHED') return ends && ends < new Date() ? ['late', 'Past closing date'] : ['ok', 'Live'];
    if (/PENDING|REVIEW/.test(st)) return ['wait', 'In review']; return ['wait', 'Draft'];
  }
  function subJobs() {
    var l = live(); var jobs = arr(l.jobs); var apps = arr(l.jobApplications);
    var liveJobs = jobs.filter(function (j) { return String(j.status || '').toUpperCase() === 'PUBLISHED'; });
    var soon = liveJobs.filter(function (j) { var d = dt(j.expiresAt); return d && d > new Date() && (d - new Date()) < 14 * 864e5; });
    var appsMonth = apps.filter(function (a) { return thisMonth(a.createdAt); });
    var order = { PUBLISHED: 0, PENDING: 1, DRAFT: 2, CLOSED: 3 };
    var rows = jobs.slice().sort(function (a, b) { return (order[String(a.status || 'DRAFT').toUpperCase()] || 2) - (order[String(b.status || 'DRAFT').toUpperCase()] || 2); }).slice(0, 6).map(function (j) {
      var w = jobWord(j); var meta = [jobType(j.employmentType), j.location || null, j.expiresAt ? 'closes ' + dayShort(j.expiresAt) : null, num(j.applicationCount) ? num(j.applicationCount) + ' applied' : null].filter(Boolean).join(' · ');
      return row('ob-profile', j.title || 'Role', meta, w[0], w[1], ' data-beta-row-action="job-edit" data-id="' + esc(j.id) + '"');
    });
    var applicants = apps.slice(0, 5).map(function (a) { return '<div>' + svg('ob-people') + '<span><b>' + esc(a.fullName || 'Applicant') + '</b><small>' + esc([a.jobTitle || 'Role', a.createdAt ? 'received ' + dayShort(a.createdAt) : null, a.phone || a.email || null].filter(Boolean).join(' · ')) + '</small></span>' + (a.cvFilename ? rowActs([['CV', 'job-cv', a.id]]) : stw('wait', 'No CV')) + '</div>'; });
    var share = liveJobs.slice(0, 4).map(function (j) { return '<div>' + svg('ob-qr') + '<span><b>' + esc(j.title || 'Role') + '</b><small>' + esc(j.applicationEmail ? 'Applications go to ' + j.applicationEmail : j.applicationUrl ? 'Applications go to the church’s own link' : 'Applications land here') + '</small></span>' + rowActs([['Share', 'job-share', j.id], ['Close', 'job-close', j.id, 'danger']]) + '</div>'; });
    return subwrap('admin:church-jobs', '<div class="nv-grid hy">' +
      card('', 'Open positions', liveJobs.length ? liveJobs.length + ' live on the website and in the app' : jobs.length ? 'None live · drafts and closed adverts below' : 'No adverts yet', '<div class="rows">' + (rows.length ? rows.join('') : quiet('ob-profile', 'No church jobs yet', 'Publish the first advert')) + '</div>' + actBtn('Publish a job', 'createJob', 'admin', 'Church Jobs')) +
      card('', 'Applicants', apps.length ? apps.length + ' so far · ' + appsMonth.length + ' this month' : 'Nobody has applied yet', '<div class="rows">' + (applicants.length ? applicants.join('') : quiet('ob-people', 'No applications yet', liveJobs.length ? 'Share the advert to reach more people' : 'They arrive once an advert is live')) + '</div>' + (apps.length > 5 ? revealBtn('See all applicants') : '')) +
      card('', 'Reach', 'Where the adverts show', '<div class="close-num"><b class="num">' + apps.length + '</b><span>application' + (apps.length === 1 ? '' : 's') + ' across ' + jobs.length + ' advert' + (jobs.length === 1 ? '' : 's') + (jobs.filter(function (j) { return String(j.status || '').toUpperCase() === 'CLOSED'; }).length ? ' · ' + jobs.filter(function (j) { return String(j.status || '').toUpperCase() === 'CLOSED'; }).length + ' closed' : '') + '</span></div><div class="rows">' + row('ob-globe', 'Live adverts', liveJobs.length ? liveJobs.length + ' on the Churpay website and in the app' : 'Nothing live', liveJobs.length ? 'ok' : 'off', liveJobs.length ? 'Live' : 'None') + row('ob-cal', 'Closing soon', soon.length ? soon.length + ' within two weeks' : 'None closing in the next two weeks', soon.length ? 'wait' : 'off', soon.length ? 'Soon' : 'Clear') + '</div>' + (share.length ? '<div class="rows" style="margin-top:8px">' + share.join('') + '</div>' : '') + revealBtn('Open the full list')) +
      '</div>');
  }

  /* =====================================================================================================
     Finance sub-tabs: every page shares one anatomy — head with actions, figures strip, these cards, records.
     The cards sit inside the beta's generated page (placeSubviews puts them after the figures strip).
     ===================================================================================================== */
  function txWhen(t) { return t && (t.paidAt || t.createdAt || t.paid_at || t.created_at); }
  function txWho(t) { return String((t && (t.onBehalfOfMemberName || t.memberName || t.payerName || t.donorName || t.memberEmail)) || 'Anonymous'); }
  function periodTx() { var rows = arr(live().recent); if (!PERIOD) return rows; return rows.filter(function (t) { var d = isoDay(txWhen(t)); return d >= PERIOD.from && d <= PERIOD.to; }); }
  function subTransactions() {
    var l = live(); var rows = periodTx(); var ok = rows.filter(function (t) { return txKind(t).kind === 'ok'; });
    var total = ok.reduce(function (s, t) { return s + num(t.amount); }, 0);
    var waiting = arr(l.recent).filter(function (t) { return txKind(t).kind === 'wait'; }); var late = arr(l.recent).filter(function (t) { return txKind(t).kind === 'late'; }); var cash = pendingCash();
    var byRail = {}; ok.forEach(function (t) { var k = methodName(t); byRail[k] = (byRail[k] || 0) + num(t.amount); });
    var rails = Object.keys(byRail).sort(function (a, b) { return byRail[b] - byRail[a]; }).slice(0, 4);
    var donors = arr(l.donors && (l.donors.donors || l.donors)).slice(0, 4);
    var label = PERIOD && PERIOD.label ? PERIOD.label : 'this period';
    var allCount = first([l.recentMeta && l.recentMeta.count], arr(l.recent).length); var monthTotal = first([l.growth && l.growth.overview && l.growth.overview.thisMonthAmount, l.totalsSummary && l.totalsSummary.currentMonthTotal], 0); var links = arr(l.givingLinks && (l.givingLinks.givingLinks || l.givingLinks.links));
    return subwrap('giving:transactions', '<div class="nv-grid hy">' +
      card('', 'Received', label + ' · ' + allCount + ' gift' + (allCount === 1 ? '' : 's') + ' on record', '<div class="close-num"><b class="num">' + money(total) + '</b><span>' + ok.length + ' gift' + (ok.length === 1 ? '' : 's') + '</span></div><div class="rows">' + (rails.length ? rails.map(function (k) { return row(/cash/i.test(k) ? 'ob-coins' : /card/i.test(k) ? 'ob-cert' : /payshap|eft/i.test(k) ? 'ob-qr' : 'ob-gift', k, money(byRail[k]) + ' · ' + pct(byRail[k], total || 1) + '%', 'ok', 'Received'); }).join('') : quiet('ob-gift', 'No gifts in this period', 'Change the period at the top')) + row('ob-cal', monthName() + ' so far', money(monthTotal) + ' received this month', 'ok', 'Month') + row('ob-qr', 'Giving links', links.length ? links.length + ' live link' + (links.length === 1 ? '' : 's') + ' and QR codes' : 'No links yet', links.length ? 'ok' : 'off', links.length ? 'Live' : 'Add', go('giving', 'Funds')) + '</div>') +
      card('', 'Needs you', 'Before the books close', '<div class="rows">' + row('ob-coins', 'Cash to approve', cash.length ? cash.length + ' count' + (cash.length === 1 ? '' : 's') + ' from the door' : 'Nothing waiting', cash.length ? 'wait' : 'ok', cash.length ? 'Approve' : 'Clear', go('giving', 'Cash giving')) + row('ob-qr', 'On their way', waiting.length ? waiting.length + ' gift' + (waiting.length === 1 ? '' : 's') + ' still settling' : 'Everything has landed', waiting.length ? 'wait' : 'ok', waiting.length ? 'Settling' : 'Clear') + row('ob-gift', 'Refunds and failures', late.length ? late.length + ' to look at' : 'None', late.length ? 'late' : 'ok', late.length ? 'Needs you' : 'Clear', late.length ? ' data-reveal-page' : '') + '</div>') +
      card('', 'Regular givers', 'Most gifts this year', '<div class="rows">' + (donors.length ? donors.map(function (d) { return '<div>' + svg('ob-people') + '<span><b>' + esc(d.fullName || d.name || d.memberName || 'Giver') + '</b><small>' + esc([num(first([d.giftCount, d.count, d.gifts], 0)) ? num(first([d.giftCount, d.count, d.gifts], 0)) + ' gifts' : null, num(first([d.totalAmount, d.total, d.amount], 0)) ? money(first([d.totalAmount, d.total, d.amount], 0)) : null, d.lastGiftAt || d.lastGivenAt ? 'last ' + dayShort(d.lastGiftAt || d.lastGivenAt) : null].filter(Boolean).join(' · ')) + '</small></span>' + stw('ok', 'Regular') + '</div>'; }).join('') : quiet('ob-people', 'No regular givers yet', 'They appear after a few gifts')) + '</div>') + '</div>');
  }
  function payoutNet(p) { return first([p.netToChurchAmount, p.net_to_church_amount, p.netToChurch, p.netAmount, p.net_amount, p.amountZar, p.amount, p.totalAmount], 0); }
  function payoutWhen(p) { return p.settlementDate || p.settledAt || p.payoutDate || p.initiatedAt || p.createdAt || p.created_at; }
  function payoutWord(p) { var s = String(p.status || '').toLowerCase(); if (/paid|success|received|settled|complete/.test(s)) return ['ok', 'Received']; if (/fail|revers|cancel/.test(s)) return ['late', 'Failed']; return ['wait', 'On its way']; }
  function subPayouts() {
    var l = live(); var rows = arr(l.payouts && l.payouts.payouts); var est = l.payoutEstimate || {}; var sum = (l.payouts && l.payouts.summary) || {}; var month = sum.thisMonth || {};
    var recent = rows.slice().sort(function (a, b) { return dt(payoutWhen(b)) - dt(payoutWhen(a)); }).slice(0, 4);
    var monthTotal = first([month.totalZar, month.total], 0); var monthCount = first([month.count], recent.filter(function (p) { return thisMonth(payoutWhen(p)); }).length);
    var pending = first([est.estimateZar, est.pendingSummary && est.pendingSummary.totalZar], 0); var pendingCount = first([est.pendingCount, est.pendingSummary && est.pendingSummary.count], 0);
    var bank = recent[0] || {}; var last4 = String(bank.bankAccountLast4 || bank.accountLast4 || (l.paystackStatus && l.paystackStatus.accountLast4) || '').slice(-4);
    return subwrap('giving:payouts', '<div class="nv-grid hy">' +
      card('', 'Next payout', payoutDay() ? 'Paystack pays out on ' + payoutDay() : 'Paystack settles weekly', '<div class="close-num"><b class="num">' + money(pending) + '</b><span>' + (pendingCount ? pendingCount + ' gift' + (pendingCount === 1 ? '' : 's') + ' waiting to settle' : 'nothing waiting') + '</span></div><div class="rows">' + row('ob-church', 'Settles to', last4 ? (bank.bankName || bank.bankLabel || (l.paystackStatus && l.paystackStatus.settlementBank) || 'Bank') + ' ····' + last4 : 'Bank account not on file', last4 ? 'ok' : 'late', last4 ? 'Verified' : 'Needs you', last4 ? '' : jump('connectPaystack', 'admin', 'Payments')) + '</div>') +
      card('', 'This month', monthName() + ' · net to the church', '<div class="close-num"><b class="num">' + money(monthTotal) + '</b><span>' + monthCount + ' payout' + (monthCount === 1 ? '' : 's') + '</span></div><p class="fine">Gross gifts minus Paystack and Churpay fees. Open a row for the gifts inside each payout.</p>') +
      card('', 'Recent payouts', 'Newest first · ' + rows.length + ' on record', '<div class="rows">' + (recent.length ? recent.map(function (p) { var w = payoutWord(p); return row('ob-coins', money2(payoutNet(p)) + ' · ' + (dayShort(payoutWhen(p)) || 'date pending'), [branchesOn() ? (p.campusId ? branchLabel(p.campusId) + ' account' : 'Church account') : null, p.paystackTransferCode || p.reference || null, p.feeBreakdownPending ? 'fees pending' : null].filter(Boolean).join(' · ') || 'Paystack settlement', w[0], w[1], ' data-beta-row-action="payout-details" data-id="' + esc(p.id) + '"'); }).join('') : quiet('ob-coins', 'No payouts yet', 'They appear after the first card gift')) + '</div>') + '</div>');
  }
  function subExpenses() {
    var l = live(); var rows = arr(l.expenses && l.expenses.expenses); var month = rows.filter(function (r) { return thisMonth(r.expenseDate || r.createdAt) && !/void|reject/i.test(String(r.status || '')); });
    var total = month.reduce(function (s, r) { return s + num(r.amount); }, 0); var byCat = {}; month.forEach(function (r) { var k = r.category || 'Uncategorised'; byCat[k] = (byCat[k] || 0) + num(r.amount); });
    var cats = Object.keys(byCat).sort(function (a, b) { return byCat[b] - byCat[a]; }).slice(0, 4);
    var pending = (Array.isArray(l.expenses && l.expenses.pending) ? l.expenses.pending : rows.filter(function (r) { return /pending|review|submitted/i.test(String(r.status || '')); })).slice(0, 4);
    var recent = rows.slice().sort(function (a, b) { return dt(b.expenseDate || b.createdAt) - dt(a.expenseDate || a.createdAt); }).slice(0, 4);
    var es = (l.expenses && l.expenses.summary) || {}; var allCount = first([es.totalCount], rows.length); var allTotal = first([es.totalAmount], rows.reduce(function (t, r) { return t + num(r.amount); }, 0)); var pendingTotal = first([es.pendingTotal], pending.reduce(function (t, r) { return t + num(r.amount); }, 0));
    return subwrap('giving:expenses', '<div class="nv-grid hy">' +
      card('', 'Spent this month', monthName(), '<div class="close-num"><b class="num">' + money(total) + '</b><span>' + month.length + ' expense' + (month.length === 1 ? '' : 's') + '</span></div><div class="rows">' + (cats.length ? cats.map(function (k) { return row('ob-statement', k, money(byCat[k]) + ' · ' + pct(byCat[k], total || 1) + '%', 'ok', pct(byCat[k], total || 1) + '%'); }).join('') : quiet('ob-statement', 'Nothing recorded this month', 'Record an expense above')) + '</div>') +
      card('', 'Awaiting approval', pending.length ? pending.length + ' to review · ' + money(pendingTotal) : 'Nothing waiting', '<div class="rows">' + (pending.length ? pending.map(function (r) { return '<div>' + svg('ob-cert') + '<span><b>' + esc(r.payee || r.vendor || r.category || 'Expense') + '</b><small>' + esc([money2(r.amount), r.category, dayShort(r.expenseDate || r.createdAt)].filter(Boolean).join(' · ')) + '</small></span>' + (window.betaExpenseNeedsOther && window.betaExpenseNeedsOther(r) ? rowActs([['Needs another person', 'expense-needs-other', r.id, 'ghost'], ['Reject', 'expense-reject', r.id, 'danger']]) : rowActs([['Approve', 'expense-approve', r.id], ['Reject', 'expense-reject', r.id, 'danger']])) + '</div>'; }).join('') : quiet('ob-cert', 'All clear', 'Expenses waiting for a second pair of eyes land here')) + '</div>') +
      card('', 'Recent', 'Newest first · ' + allCount + ' expense' + (allCount === 1 ? '' : 's') + ' · ' + money(allTotal) + ' all time', '<div class="rows">' + (recent.length ? recent.map(function (r) { var s = String(r.status || '').toUpperCase(); return row('ob-statement', r.payee || r.vendor || r.category || 'Expense', [money2(r.amount), r.category, dayShort(r.expenseDate || r.createdAt), r.source ? String(r.source).toLowerCase() : null].filter(Boolean).join(' · '), /APPROVED|PAID/.test(s) ? 'ok' : /VOID|REJECT/.test(s) ? 'off' : 'wait', /APPROVED|PAID/.test(s) ? 'Approved' : /VOID|REJECT/.test(s) ? 'Closed' : 'Pending', ' data-beta-row-action="expense-edit" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-statement', 'No expenses yet', 'Every rand out, with its receipt')) + '</div>') + '</div>');
  }
  /* The illustration for an asset or a liability follows what the thing is: a speaker gets the speaker, a cable the cable. */
  var ASSET_ILLOS = [
    [/speaker|woofer|subwoofer|monitor wedge|pa system|\bpa\b|amplif|\bamp\b|\bsound\b|\baudio\b/, 'ob-speaker'], [/cable|lead|xlr|snake|extension|adaptor|adapter|charger|hdmi|jack/, 'ob-cable'],
    [/\bmic|microphone|headset|lapel|wireless mic/, 'ob-mic'], [/mixer|mixing desk|sound desk|console|interface|di box|equalis|processor/, 'ob-mixer'],
    [/piano|keyboard|keys|organ|synth/, 'ob-piano'], [/guitar|bass|violin|cello|string/, 'ob-guitar'], [/drum|cajon|percussion|cymbal|djembe/, 'ob-drum'],
    [/chair|seat|bench|pew|table|desk|furniture|pulpit|lectern|podium/, 'ob-chair'], [/projector|screen|\btv\b|television|display|monitor|led wall/, 'ob-projector'],
    [/laptop|computer|\bpc\b|macbook|tablet|ipad|printer|router|wifi|modem|phone/, 'ob-laptop'], [/light|lamp|spot|par can|led bar|stage lighting|floodlight/, 'ob-lights'],
    [/\bcars?\b|sedan|hatchback|\bsuv\b|parking/, 'ob-car'], [/\bbus\b|\btaxi\b|kombi|quantum|vehicle|\bvan\b|bakkie|trailer|truck|minibus/, 'ob-bus'], [/fridge|freezer|stove|urn|kettle|microwave|kitchen|catering|oven/, 'ob-fridge'],
    [/generator|solar|inverter|battery|ups|power/, 'ob-generator'], [/camera|gopro|tripod|streaming|video|gimbal/, 'ob-camera'],
    [/tool|ladder|drill|spanner|mower|garden|maintenance|cleaning|vacuum/, 'ob-tools'], [/tent|gazebo|marquee|canopy/, 'ob-tent'],
    [/building|hall|land|property|plot|erf|church/, 'ob-church'], [/house|manse|parsonage|flat|accommodation/, 'ob-house'], [/clothes|robe|gown|uniform|banner|cloth|linen/, 'ob-clothes'],
    [/bible|book|hymn|library/, 'ob-statement'], [/child|kids|toy|creche|play/, 'ob-child'], [/medical|first aid|defib/, 'ob-medical'], [/plate|crockery|cutlery|cup|glass/, 'ob-plate']
  ];
  function illoFor(text) { var s = String(text || '').toLowerCase(); if (!s.trim()) return ''; for (var i = 0; i < ASSET_ILLOS.length; i++) if (ASSET_ILLOS[i][0].test(s)) return ASSET_ILLOS[i][1]; return ''; }
  /* The item's own name decides first (an XLR cable in the Sound category is a cable); the category only breaks a tie. */
  function assetIllo(a) { return illoFor([a && a.name, a && a.description, a && a.assetTag].filter(Boolean).join(' ')) || illoFor(a && a.category) || 'ob-window'; }
  function liabilityIllo(l) {
    var t = String((l && (l.liabilityType || l.type)) || '').toUpperCase(); var s = String([l && l.name, l && l.category, l && l.creditorName, l && l.description].filter(Boolean).join(' ')).toLowerCase();
    if (/electric|eskom|municipal|water|rates|prepaid/.test(s)) return 'ob-lights'; if (/rent|lease|landlord|premises|hall hire/.test(s)) return 'ob-house';
    if (/\bbus\b|minibus|vehicle|\btaxi\b|\bcar\b|kombi|quantum/.test(s)) return 'ob-bus'; if (/sound|speaker|piano|keyboard|instrument|equipment/.test(s)) return assetIllo({ name: s });
    if (t === 'LOAN' || /loan|bank|bond|overdraft|capitec|fnb|absa|standard bank|nedbank/.test(s)) return 'ob-bank'; if (t === 'HIRE_PURCHASE') return 'ob-coins';
    if (t === 'TAX' || /sars|tax|paye|vat|uif/.test(s)) return 'ob-cert'; if (t === 'PAYROLL' || /salary|stipend|payroll|wage/.test(s)) return 'ob-people';
    if (t === 'SUPPLIER' || t === 'UNPAID_BILL' || /invoice|supplier|bill|account/.test(s)) return 'ob-statement'; if (t === 'DEPOSIT_HELD') return 'ob-coins'; return 'ob-statement';
  }
  function subAssets() {
    var l = live(); var rows = arr(l.assets && l.assets.assets); var s = (l.assets && l.assets.summary) || {};
    var active = rows.filter(function (r) { return !/retired|disposed|sold/i.test(String(r.status || '')); });
    var worth = function (r) { return num(r.currentValue != null ? r.currentValue : r.bookValue); };
    var cost = first([s.activeCost, s.activeValue], active.reduce(function (t, r) { return t + num(r.cost != null ? r.cost : r.bookValue); }, 0));
    var value = first([s.activeCurrentValue], active.reduce(function (t, r) { return t + worth(r); }, 0));
    var written = Math.max(0, cost - value); var perMonth = num(s.monthlyDepreciation);
    var byCat = {}; active.forEach(function (r) { var k = r.category || 'Other'; byCat[k] = (byCat[k] || 0) + worth(r); });
    var cats = Object.keys(byCat).sort(function (a, b) { return byCat[b] - byCat[a]; }).slice(0, 4);
    var maint = rows.filter(function (r) { return /maint|repair|poor|broken|fault/i.test(String((r.condition || '') + ' ' + (r.status || ''))); }).slice(0, 4);
    var recent = rows.slice().sort(function (a, b) { return dt(b.createdAt || b.acquiredAt || b.purchaseDate) - dt(a.createdAt || a.acquiredAt || a.purchaseDate); }).slice(0, 4);
    return subwrap('giving:assets', '<div class="nv-grid hy">' +
      card('', 'The register', active.length + ' active item' + (active.length === 1 ? '' : 's'), '<div class="close-num"><b class="num">' + money(value) + '</b><span>value today</span></div>' + bricks(cost ? pct(value, cost) : 0, 10) + '<div class="kpis two" style="grid-template-columns:1fr 1fr 1fr;margin-top:12px"><div><span>Cost</span><b class="num">' + money(cost) + '</b></div><div><span>Depreciation so far</span><b class="num">' + (written ? '−' + money(written) : money(0)) + '</b></div><div><span>Each month</span><b class="num">' + (perMonth ? '−' + money(perMonth) : money(0)) + '</b></div></div><div class="rows">' + (cats.length ? cats.map(function (k) { return row(assetIllo({ name: k, category: k }), k, money(byCat[k]), 'ok', pct(byCat[k], value || 1) + '%'); }).join('') : quiet('ob-window', 'Nothing registered yet', 'Register the sound desk, the chairs, the bus')) + '</div>') +
      card('', 'Needs attention', maint.length ? maint.length + ' item' + (maint.length === 1 ? '' : 's') : 'Everything in order', '<div class="rows">' + (maint.length ? maint.map(function (r) { return row(assetIllo(r), r.name || 'Asset', [r.condition ? String(r.condition).toLowerCase() : null, r.location].filter(Boolean).join(' · ') || 'Marked for maintenance', 'wait', 'Fix', ' data-beta-row-action="asset-edit" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-window', 'No maintenance flagged', 'Mark an item’s condition to see it here')) + '</div>') +
      card('', 'Recently added', 'Newest first · ' + rows.length + ' on the register' + (rows.length - active.length ? ' · ' + (rows.length - active.length) + ' retired' : ''), '<div class="rows">' + (recent.length ? recent.map(function (r) { return row(assetIllo(r), r.name || 'Asset', [r.category, r.assetTag ? 'tag ' + r.assetTag : null, money(num(r.bookValue))].filter(Boolean).join(' · '), /retired|disposed/i.test(String(r.status || '')) ? 'off' : 'ok', /retired|disposed/i.test(String(r.status || '')) ? 'Retired' : 'Active', ' data-beta-row-action="asset-edit" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-window', 'No assets yet', 'Start with the big items')) + '</div>') + '</div>');
  }
  function subLiabilities() {
    var l = live(); var rows = arr(l.liabilities && l.liabilities.liabilities); var s = (l.liabilities && l.liabilities.summary) || {};
    var open = rows.filter(function (r) { return !/paid|settled|written|closed/i.test(String(r.status || '')); });
    var outstanding = first([s.outstandingTotal], open.reduce(function (t, r) { return t + num(r.outstandingAmount); }, 0));
    var overdue = open.filter(function (r) { return r.isOverdue || (dt(r.dueDate) && dt(r.dueDate) < new Date()); }).slice(0, 4);
    var due = open.filter(function (r) { return dt(r.dueDate) && dt(r.dueDate) >= new Date(); }).sort(function (a, b) { return dt(a.dueDate) - dt(b.dueDate); }).slice(0, 4);
    return subwrap('giving:liabilities', '<div class="nv-grid hy">' +
      card('', 'Still owed', open.length + ' open item' + (open.length === 1 ? '' : 's'), '<div class="close-num"><b class="num">' + money(outstanding) + '</b><span>outstanding</span></div>' + (overdue.length ? '<div class="rows">' + row('ob-cert', overdue.length + ' overdue', money(overdue.reduce(function (t, r) { return t + num(r.outstandingAmount); }, 0)) + ' past its date', 'late', 'Needs you') + '</div>' : '<p class="fine">Nothing is past its date.</p>')) +
      card('', 'Overdue', overdue.length ? 'Past the due date' : 'Nothing overdue', '<div class="rows">' + (overdue.length ? overdue.map(function (r) { return '<div>' + svg(liabilityIllo(r)) + '<span><b>' + esc(r.name || r.creditorName || 'Liability') + '</b><small>' + esc([money2(r.outstandingAmount), r.creditorName, r.dueDate ? 'due ' + dayShort(r.dueDate) : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Settle', 'liability-settle', r.id]]) + '</div>'; }).join('') : quiet('ob-cert', 'All clear', 'Overdue items show here with a Settle button')) + '</div>') +
      card('', 'Due next', 'Soonest first · ' + rows.length + ' on record', '<div class="rows">' + (due.length ? due.map(function (r) { return row(liabilityIllo(r), r.name || r.creditorName || 'Liability', [money2(r.outstandingAmount), r.creditorName, 'due ' + dayShort(r.dueDate)].filter(Boolean).join(' · '), 'wait', dayShort(r.dueDate), ' data-beta-row-action="liability-edit" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-statement', 'No dates coming up', 'Loans, accounts and rentals live here')) + '</div>') + '</div>');
  }
  function subPayroll() {
    var l = live(); var p = l.payroll || {}; var emps = arr(p.employees); var runs = arr(p.runs); var s = p.summary || {};
    var activeEmps = emps.filter(function (e) { return e.active !== false && !/inactive|left/i.test(String(e.status || '')); });
    var gross = first([s.grossThisMonth], activeEmps.reduce(function (t, e) { return t + num(e.baseSalary || e.grossAmount); }, 0)); var net = first([s.netThisMonth], activeEmps.reduce(function (t, e) { return t + num(e.netAmount); }, 0));
    var recentRuns = runs.slice().sort(function (a, b) { return dt(b.payDate || b.periodEnd) - dt(a.payDate || a.periodEnd); }).slice(0, 4);
    var draft = runs.filter(function (r) { return /draft|pending|review/i.test(String(r.status || '')); });
    // one admin can approve their own run (recorded); the nudge is to give pay a second pair of eyes
    var soleApprover = p.approval && Number(p.approval.approvers) === 1;
    var secondApprover = soleApprover ? row('ob-people', 'Add a second approver', 'Give a treasurer or elder the Admin role so someone else approves the pay you prepare', 'wait', 'Add', go('admin', 'Access')) : '';
    return subwrap('giving:payroll', '<div class="nv-grid hy">' +
      card('', 'This month', monthName() + ' · ' + activeEmps.length + ' on payroll' + (live().payroll && live().payroll.billing && live().payroll.billing.included ? ' · your plan includes ' + live().payroll.billing.included + (live().payroll.billing.extra ? ', ' + live().payroll.billing.extra + ' extra at ' + money(live().payroll.billing.unitCents / 100) + ' each' : '') : ''), '<div class="kpis two" style="grid-template-columns:1fr 1fr"><div><span>Gross</span><b class="num">' + money(gross) + '</b></div><div><span>Net pay</span><b class="num">' + money(net) + '</b></div></div><div class="rows">' + row('ob-cert', draft.length ? draft.length + ' run' + (draft.length === 1 ? '' : 's') + ' in draft' : 'No run in draft', draft.length ? 'Approve, then mark paid after the bank batch' : 'Create the run when the month closes', draft.length ? 'wait' : 'ok', draft.length ? 'Approve' : 'Clear', draft.length ? ' data-beta-row-action="payroll-approve" data-id="' + esc(draft[0].id) + '"' : jump('createPayrollRun', 'giving', 'Payroll')) + secondApprover + '</div>') +
      card('', 'Runs', runs.length ? runs.length + ' run' + (runs.length === 1 ? '' : 's') + ' · ' + runs.filter(function (r) { return /PAID/i.test(String(r.status || '')); }).length + ' paid' : 'No runs yet', '<div class="rows">' + (recentRuns.length ? recentRuns.map(function (r) { var st = String(r.status || '').toUpperCase(); return row('ob-coins', r.periodLabel || (r.periodStart ? dayShort(r.periodStart) + ' – ' + dayShort(r.periodEnd) : 'Pay run'), [money(first([r.netTotal, r.netAmount], 0)) + ' net', r.payDate ? 'paid ' + dayShort(r.payDate) : null].filter(Boolean).join(' · '), /PAID/.test(st) ? 'ok' : /APPROVED/.test(st) ? 'wait' : 'off', /PAID/.test(st) ? (r.selfApproved ? 'Paid · self-approved' : 'Paid') : /APPROVED/.test(st) ? (r.selfApproved ? 'Self-approved' : 'Approved') : 'Draft', ' data-beta-row-action="payroll-payslip" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-coins', 'No pay runs yet', 'Add the team, then create the first run')) + '</div>') +
      card('', 'The team', activeEmps.length ? activeEmps.length + ' people' : 'Nobody on payroll yet', '<div class="rows">' + (activeEmps.length ? activeEmps.slice(0, 5).map(function (e) { return row('ob-people', e.fullName || e.name || 'Employee', [e.roleTitle || e.role || e.title, e.employeeNumber ? 'no. ' + e.employeeNumber : null, money(num(e.netAmount || e.baseSalary)) + (e.netAmount ? ' net' : '')].filter(Boolean).join(' · '), 'ok', e.payType ? String(e.payType).toLowerCase() : 'Monthly', ' data-beta-row-action="payroll-employee-edit" data-id="' + esc(e.id) + '"'); }).join('') : quiet('ob-people', 'Add the first person', 'Pastors, admin staff, the caretaker')) + '</div>') + '</div>');
  }
  function subBudget() {
    var l = live(); var b = l.budgets || {}; var rows = arr(b.rows && b.rows.length ? b.rows : b.budgets); var s = b.summary || {};
    var totalBudget = first([s.totalBudget], rows.reduce(function (t, r) { return t + num(r.budgetAmount); }, 0)); var totalActual = first([s.totalActual], rows.reduce(function (t, r) { return t + num(r.actualAmount); }, 0));
    var over = rows.filter(function (r) { return num(r.actualAmount) > num(r.budgetAmount) && num(r.budgetAmount) > 0; }).slice(0, 4);
    var drafts = rows.filter(function (r) { return /draft|pending/i.test(String(r.status || '')); });
    var top = rows.slice().sort(function (a, c) { return num(c.budgetAmount) - num(a.budgetAmount); }).slice(0, 4);
    var monthLabel = b.month ? (dt(b.month + '-01') ? dt(b.month + '-01').toLocaleDateString('en-ZA', { month: 'long', year: 'numeric' }) : b.month) : monthName();
    // the year's budget first (beta-budget-year.js), then this month's lines
    return subwrap('giving:budget', (window.betaBudgetYear ? window.betaBudgetYear.html() : '') + '<div class="nv-grid hy" style="margin-top:14px">' +
      card('', 'Spent against plan', monthLabel, '<div class="close-num"><b class="num">' + money(totalActual) + '</b><span>of ' + money(totalBudget) + (totalBudget ? ' · ' + pct(totalActual, totalBudget) + '%' : '') + '</span></div>' + (totalBudget ? bricks(pct(totalActual, totalBudget), 10) : '') + '<div class="rows">' + row('ob-gift', 'Expected income', money(first([s.expectedIncome], 0)), 'ok', 'In') + row('ob-statement', 'Planned outflows', money(first([s.plannedOutflows], totalBudget)), 'ok', 'Out') + row('ob-coins', 'Remaining', money(first([s.remaining], Math.max(totalBudget - totalActual, 0))) + (num(s.expectedSurplus) ? ' · ' + (num(s.expectedSurplus) > 0 ? 'surplus ' : 'deficit ') + money(Math.abs(num(s.expectedSurplus))) : ''), num(first([s.expectedSurplus], 0)) < 0 ? 'late' : 'ok', num(first([s.expectedSurplus], 0)) < 0 ? 'Short' : 'On plan') + row('ob-cert', drafts.length ? drafts.length + ' line' + (drafts.length === 1 ? '' : 's') + ' in draft' : 'Every line approved', drafts.length ? 'Approve them so actuals count against a plan' : 'The board pack reads from these lines', drafts.length ? 'wait' : 'ok', drafts.length ? 'Approve' : 'Clear', drafts.length ? ' data-reveal-page' : '') + '</div>') +
      card('', 'Over budget', over.length ? over.length + ' line' + (over.length === 1 ? '' : 's') : 'Nothing over', '<div class="rows">' + (over.length ? over.map(function (r) { return row('ob-statement', r.category || 'Line', money(num(r.actualAmount)) + ' of ' + money(num(r.budgetAmount)) + ' · ' + money(num(r.actualAmount) - num(r.budgetAmount)) + ' over', 'late', pct(num(r.actualAmount), num(r.budgetAmount)) + '%'); }).join('') : quiet('ob-statement', 'All lines within plan', 'Overspend shows here as soon as an expense lands')) + '</div>') +
      card('', 'Biggest lines', 'Planned this month', '<div class="rows">' + (top.length ? top.map(function (r) { var p = num(r.budgetAmount) ? pct(num(r.actualAmount), num(r.budgetAmount)) : 0; return row('ob-coins', r.category || 'Line', money(num(r.actualAmount)) + ' of ' + money(num(r.budgetAmount)), p > 100 ? 'late' : p >= 80 ? 'wait' : 'ok', p + '%'); }).join('') : quiet('ob-coins', 'No budget yet', 'Prepare this month’s lines above')) + '</div>') + '</div>');
  }
  /* Bank inbox (founder 2026-09-24, mockup admin/nexa/finance-bank-inbox-sunset.html): statement lines wait until sorted.
     The logic lives in beta-app.js (window.betaBankInbox); these cards only draw it. Buttons are beta row actions. */
  function inboxBtn(label, action, id, value, cls) { return '<button type="button" class="' + (cls || 'chip') + '" data-beta-row-action="' + esc(action) + '" data-id="' + esc(id || 'inbox') + '"' + (value != null ? ' data-value="' + esc(value) + '"' : '') + '>' + label + '</button>'; }
  function inboxAmount(l) { return l.income > 0 ? money2(l.income) + ' in' : money2(l.expense) + ' out'; }
  function inboxChoice(l) { return l.skipOnly ? 'Paystack payout' : l.fundId ? (l.fundId && window.betaBankInbox.view().label('fund:' + l.fundId)) : (l.category || ''); }
  function inboxMore(l, v) {
    var names = l.kind === 'INCOME' ? v.incomeNames : v.expenseNames;
    var cur = l.fundId ? 'fund:' + l.fundId : (l.category ? 'cat:' + l.category : '');
    var opts = '<option value="">More…</option>';
    if (l.kind === 'INCOME' && v.funds.length) opts += '<optgroup label="Giving to a fund">' + v.funds.map(function (f) { return '<option value="fund:' + esc(f.id) + '"' + (cur === 'fund:' + f.id ? ' selected' : '') + '>' + esc(f.name) + '</option>'; }).join('') + '</optgroup>';
    var groups = v.categories[l.kind] && v.categories[l.kind].length ? v.categories[l.kind] : [{ group: l.kind === 'INCOME' ? 'Money in' : 'Categories', names: names }];
    opts += groups.map(function (g) { return '<optgroup label="' + esc(g.group) + '">' + g.names.map(function (n) { return '<option value="cat:' + esc(n) + '"' + (cur === 'cat:' + n ? ' selected' : '') + '>' + esc(n) + '</option>'; }).join('') + '</optgroup>'; }).join('');
    opts += '<option value="__new">New category…</option>';
    return '<select class="chip bi-more" data-inbox-more="' + esc(l.id) + '" aria-label="Choose a category">' + opts + '</select>';
  }
  // which branch the line belongs to (branches stage 1); shown only when the church has two or more
  function inboxBranch(l, v) {
    if (!v.branches || v.branches.length < 2) return '';
    return '<select class="chip bi-more" data-inbox-branch="' + esc(l.id) + '" aria-label="Choose the branch">' + v.branches.map(function (b) { return '<option value="' + esc(b.id) + '"' + (b.id === l.campusId ? ' selected' : '') + '>' + esc(b.name) + '</option>'; }).join('') + '</select>';
  }
  // which ministry a spending line belongs to (year budget, founder 2026-11-18); shown when the church has ministries
  function inboxMinistry(l, v) {
    if (l.kind !== 'EXPENSE' || !v.ministries || !v.ministries.length) return '';
    return '<select class="chip bi-more" data-inbox-ministry="' + esc(l.id) + '" aria-label="Choose the ministry"><option value="">Whole church</option>' + v.ministries.map(function (m) { return '<option value="' + esc(m.id) + '"' + (m.id === l.ministryId ? ' selected' : '') + '>' + esc(m.name) + '</option>'; }).join('') + '</select>';
  }
  function inboxUnsureRow(l, v) {
    var cur = l.fundId ? 'fund:' + l.fundId : (l.category ? 'cat:' + l.category : '');
    var title = l.row.description || l.row.reference || 'Bank line';
    var picks = l.mixed ? '<span class="bi-note">Money in and out on one line · leave it out and record it by hand</span>'
      : l.guesses.map(function (g) { return inboxBtn(esc(v.label(g)), 'inbox-pick', l.id, g, 'chip' + (g === cur ? ' on' : '')); }).join('') + inboxMore(l, v) + inboxMinistry(l, v) + inboxBranch(l, v);
    var remember = l.mixed ? '' : '<label class="bi-rule"><input type="checkbox" data-beta-row-action="inbox-always" data-id="' + esc(l.id) + '"' + (l.always ? ' checked' : '') + '> Always use this for “' + esc(title.slice(0, 34)) + '”</label>';
    var word = l.ready ? stw('ok', l.picked ? 'Chosen' : 'Guess') : stw('wait', 'Not sure');
    return '<div class="bi-line">' + svg(l.kind === 'INCOME' ? 'ob-gift' : 'ob-coins') + '<span><span class="bi-head"><b>' + esc(title) + '</b>' + word + '</span><small>' + esc(inboxAmount(l) + (l.row.date ? ' · ' + dayShort(l.row.date) : '') + ' · ' + l.why) + '</small><span class="fopts bi-picks">' + picks + inboxBtn('Leave out', 'inbox-skip', l.id, null, 'chip bi-skip') + '</span>' + remember + '</span></div>';
  }
  function bankInboxCards() {
    var api = window.betaBankInbox; if (!api) return '';
    var v = api.view();
    if (!v.loaded) return card('', 'Bank inbox', 'Loading the lines waiting to be sorted…', '<div class="rows">' + quiet('ob-statement', 'One moment', 'Checking for statement lines') + '</div>');
    if (v.error) return card('', 'Bank inbox', 'Could not load', '<div class="rows">' + row('ob-statement', 'The Bank inbox did not load', v.error, 'late', 'Try again') + '</div>');
    if (!v.lines.length) return card('', 'Bank inbox', 'Nothing waiting', '<div class="rows">' + quiet('ob-statement', 'Upload the bank statement', 'CSV or PDF · its lines wait here until you sort them') + '</div>' + inboxBtn('Upload a statement', 'inbox-upload', 'inbox', null, 'btn block'));
    var unsure = v.unsure, sure = v.sure;
    var readyUnsure = unsure.filter(function (l) { return l.ready; }).length;
    var eye = card('', 'Need your eye', unsure.length ? 'Churpay is not sure · pick one and it is remembered' : 'Nothing to decide', unsure.length
      ? '<div class="rows bi-rows">' + unsure.slice(0, 12).map(function (l) { return inboxUnsureRow(l, v); }).join('') + '</div>' + (unsure.length > 12 ? '<p class="fine">' + (unsure.length - 12) + ' more in All lines below.</p>' : '') + inboxBtn(v.busy ? 'Sending…' : 'Send ' + readyUnsure + ' answer' + (readyUnsure === 1 ? '' : 's'), 'inbox-send-unsure', 'inbox', null, 'btn block' + (readyUnsure && !v.busy ? '' : ' is-disabled'))
      : '<div class="rows">' + quiet('ob-cert', 'All sorted', 'Every line has an answer') + '</div>');
    var groups = {}; sure.forEach(function (l) { var k = inboxChoice(l) || 'Sorted'; (groups[k] = groups[k] || []).push(l); });
    var out = sure.reduce(function (t, l) { return t + l.expense; }, 0), inn = sure.reduce(function (t, l) { return t + l.income; }, 0);
    var sorted = card('', 'Sorted for you', 'From your earlier answers · change any line below before sending', sure.length
      ? '<div class="close-num"><b class="num">' + sure.length + '</b><span>line' + (sure.length === 1 ? '' : 's') + ' · ' + money2(out) + ' out · ' + money2(inn) + ' in</span></div><div class="rows">' + Object.keys(groups).slice(0, 6).map(function (k) { var g = groups[k]; return row(g[0].kind === 'INCOME' ? 'ob-gift' : 'ob-church', k + ' · ' + g.length + ' line' + (g.length === 1 ? '' : 's'), g[0].why, 'ok', 'Sure'); }).join('') + '</div>' + inboxBtn(v.busy ? 'Sending…' : 'Send all ' + sure.length, 'inbox-send-sure', 'inbox', null, 'btn block' + (v.busy ? ' is-disabled' : ''))
      : '<div class="rows">' + quiet('ob-cert', 'Nothing remembered yet', 'Answer a line once and lines like it sort themselves next time') + '</div>');
    var cats = v.categories.EXPENSE.concat(v.categories.INCOME);
    var catCard = card('', 'Categories', 'Your church’s list · every admin sees the same one', '<div class="bi-cats">' + cats.map(function (g) { return '<b>' + esc(g.group) + '</b><span>' + g.names.map(esc).join(' · ') + '</span>'; }).join('') + '</div><div class="fopts">' + inboxBtn('Add an expense category', 'inbox-add-category', 'inbox', 'EXPENSE') + inboxBtn('Add a money-in category', 'inbox-add-category', 'inbox', 'INCOME') + '</div>', 'data-beta-row-action="inbox-add-category" data-id="inbox" data-value="EXPENSE"');
    var table = '<section class="card" style="margin-top:14px"><h3>All ' + v.lines.length + ' lines</h3><div class="sub">One table · change the category in place · send a line on its own or all at once</div><div class="ic"><span class="ic-go"><i class="ti ti-list-check"></i><em class="ic-t">See all</em></span></div><div style="overflow-x:auto"><table class="tbl full"><thead><tr><th>Date</th><th>Bank description</th><th>Category or fund</th><th class="r">Amount</th><th class="r">Status</th><th class="r"></th></tr></thead><tbody>' +
      v.lines.map(function (l) { return '<tr><td>' + esc(dayShort(l.row.date)) + '</td><td>' + esc(l.row.description || l.row.reference || '') + '</td><td>' + (l.skipOnly ? 'Paystack payout' : l.mixed ? 'Leave out' : inboxMore(l, v).replace('<option value="">More…</option>', '<option value="">Choose…</option>') + ' ' + inboxMinistry(l, v)) + '</td><td class="r">' + (l.income > 0 ? money2(l.income) : '−' + money2(l.expense)) + '</td><td class="r">' + (l.sure ? stw('ok', 'Sure') : l.ready ? stw('ok', 'Chosen') : stw('wait', 'Not sure')) + '</td><td class="r">' + (l.ready ? inboxBtn('Send', 'inbox-send-one', l.id, null, 'chip') : '') + '</td></tr>'; }).join('') +
      '</tbody></table></div></section>';
    // the lines to decide need room for their buttons: two columns (the grid resets span 2 on phones)
    if (unsure.length) eye = eye.replace('<section class="card ', '<section style="grid-column:span 2" class="card ');
    return '<div class="nv-grid hy">' + eye + sorted + catCard + '</div>' + table;
  }
  function subStatements() {
    var l = live(); var ss = l.statementSummary || {}; var s = ss.summary || {}; var imports = arr(ss.statementImports).slice().sort(function (a, b) { return dt(b.importedAt || b.statementDate) - dt(a.importedAt || a.statementDate); });
    var net = first([s.netReceivedTotal, s.netReceived, s.netTotal], 0); var income = first([s.incomeAmount, s.incomeTotal, s.donationTotal], 0); var spent = first([s.expenseAmount, s.expenseTotal, ss.expenses && ss.expenses.summary && ss.expenses.summary.total], 0);
    var pending = imports.reduce(function (t, r) { return t + num(r.matchPendingCount); }, 0);
    return subwrap('giving:bank-imports', bankInboxCards() + '<div class="nv-grid hy" style="margin-top:14px">' +
      card('', 'This month on the statement', monthName(), '<div class="close-num"><b class="num">' + money(net) + '</b><span>net received</span></div><div class="rows">' + row('ob-gift', 'Income', money(income), 'ok', 'In') + row('ob-statement', 'Expenses', money(spent), spent ? 'wait' : 'ok', 'Out') + row('ob-cal', 'Rows this month', first([s.rowCount, s.count], 0) + ' on the statement', 'ok', 'Rows') + '</div>') +
      card('', 'Imports', imports.length ? imports.length + ' statement' + (imports.length === 1 ? '' : 's') + ' loaded' : 'No statement loaded yet', '<div class="rows">' + (imports.length ? imports.slice(0, 4).map(function (r) { var pend = num(r.matchPendingCount); return row('ob-statement', r.fileName || r.label || (r.provider ? r.provider + ' statement' : 'Statement'), [dayShort(r.importedAt || r.statementDate), num(r.importedCount) ? num(r.importedCount) + ' rows' : null, num(r.skippedCount) ? num(r.skippedCount) + ' skipped' : null].filter(Boolean).join(' · '), pend ? 'wait' : 'ok', pend ? pend + ' to match' : 'Matched', ' data-reveal-page'); }).join('') : quiet('ob-statement', 'Import the bank statement', 'CSV or PDF from the bank, once a month')) + '</div>' + '<a class="btn block"' + jump('importStatement', 'giving', 'Bank statements') + '>Import a statement</a>') +
      card('', 'Reconciliation', pending ? pending + ' row' + (pending === 1 ? '' : 's') + ' still unmatched' : 'Everything matched', '<div class="rows">' + row('ob-cert', pending ? 'Match the open rows' : 'Nothing to match', pending ? 'Each row becomes a gift, an expense or a fee' : 'The statement agrees with the books', pending ? 'wait' : 'ok', pending ? 'Match' : 'Clear', pending ? ' data-reveal-page' : '') + row('ob-coins', 'Payouts on the statement', 'Paystack settlements match to payout batches', 'ok', 'Auto', go('giving', 'Payouts')) + '</div>') + '</div>');
  }
  function subReports() {
    var l = live(); var year = new Date().getFullYear();
    // the month-end summary for the treasurer and council: the last three months, newest first (beta-month-summary.js)
    var msMonths = [1, 2, 3].map(function (k) { var d = new Date(); d.setDate(1); d.setMonth(d.getMonth() - k); return d; });
    var msCard = '<div class="nv-grid hy2" style="grid-template-columns:1fr;margin-bottom:14px">' + card('', 'Month-end summary', 'One page for the treasurer and the council · CHUR AI writes it from your figures', '<div class="rows">' + msMonths.map(function (d) {
      var key = d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0');
      return row('ob-statement', monthName(d) + ' ' + d.getFullYear(), 'The month in brief, what is worth a look, and points for the council', 'ok', 'Open', ' data-month-summary="' + key + '"');
    }).join('') + '</div>') + '</div>';
    return subwrap('giving:reports', msCard + '<div class="nv-grid hy">' +
      card('', 'Month pack', monthName() + ' ' + year, '<div class="rows">' + row('ob-statement', 'Bank statement', 'Print or PDF, in the church’s name', 'ok', 'Open', jump('statementPdf', 'giving', 'Bank statements')) + row('ob-coins', 'Trial balance', 'Every account, debits and credits', 'ok', 'Open', ' data-page-subhead="Trial balance"') + row('ob-cert', 'Ledger detail', 'Line by line, for the auditor', 'ok', 'Open', ' data-page-subhead="Ledger detail"') + '</div>') +
      card('', 'Year to date', String(year), '<div class="rows">' + row('ob-gift', 'Annual summary', 'Giving, expenses and the surplus for the year', 'ok', 'Open', jump('annualSummary', 'giving', 'Reports')) + row('ob-cert', 'Section 18A', 'Certificates issue in February', 'ok', 'Open', go('giving', '18A')) + row('ob-people', 'Payroll and EMP201', 'Tax submissions from the pay runs', 'ok', 'Open', go('giving', 'Payroll')) + '</div>') +
      card('', 'Projects, forms and events', 'Money raised outside the funds', '<div class="rows">' + row('ob-roof', 'Projects', 'Raised against each target', 'ok', 'Open', ' data-page-subhead="Projects"') + row('ob-tent', 'Forms and events', 'Registrations, tickets and deposits', 'ok', 'Open', ' data-page-subhead="Forms and events"') + row('ob-more', 'Recent rows', 'The last entries in the books', 'ok', 'Open', ' data-page-subhead="Recent rows"') + '</div>') + '</div>');
  }

  /* =====================================================================================================
     Cards for the remaining People, Church Life and Admin pages — each carries what its figures strip said.
     ===================================================================================================== */
  function openStatus(r) { return !/closed|done|completed|cancel|acknowledged|answered/i.test(String((r && (r.status || r.followupStatus)) || 'OPEN')); }
  function whoOf(r) { return (r && (r.memberName || r.visitorName || r.personName || r.fullName || r.name)) || 'Member'; }
  function subFollowups() {
    var l = live(); var rows = arr(l.followups); var open = rows.filter(openStatus); var now = new Date(); var weekEnd = new Date(); weekEnd.setDate(weekEnd.getDate() + 7);
    var overdue = open.filter(function (r) { var d = dt(r.dueAt); return d && d < now; }); var dueWeek = open.filter(function (r) { var d = dt(r.dueAt); return d && d >= now && d <= weekEnd; }); var unassigned = open.filter(function (r) { return !(r.assignedMemberName || r.assignedToName || r.ownerName); });
    var ap = l.autoPreview || {}; var firstTime = arr(ap.firstTimeVisitors), missed = arr(ap.missedThreeWeeks), risk = arr(ap.atRiskPredicted);
    var recent = rows.slice().sort(function (a, b) { return dt(b.createdAt) - dt(a.createdAt); }).slice(0, 4);
    var vr = l.visitorReport && num(l.visitorReport.visitors) ? l.visitorReport : null; var vrFollowing = vr ? num(vr.followingUp) + num(vr.followedUp) : 0;
    return subwrap('people:follow-ups', '<div class="nv-grid hy">' +
      card('', 'Open follow-ups', rows.length + ' on record', '<div class="close-num"><b class="num">' + open.length + '</b><span>waiting on someone</span></div><div class="rows">' + row('ob-cal', 'Due this week', dueWeek.length ? dueWeek.length + ' to do before Sunday' : 'Nothing due this week', dueWeek.length ? 'wait' : 'ok', dueWeek.length ? 'Soon' : 'Clear') + row('ob-cert', 'Overdue', overdue.length ? overdue.length + ' past the date' : 'Nothing overdue', overdue.length ? 'late' : 'ok', overdue.length ? 'Needs you' : 'Clear') + row('ob-people', 'Unassigned', unassigned.length ? unassigned.length + ' with nobody on it' : 'Everyone has an owner', unassigned.length ? 'wait' : 'ok', unassigned.length ? 'Assign' : 'Clear') + '</div>') +
      // Founder 2026-11-21: "11 visitors · 5 came back · 2 being followed up · 4 need a person these stats are important
      // but hidden". They are the first thing on the page now: the big figure is who came back, then who Churpay is
      // still following up and who needs a person. Until the report has loaded the card shows what it always did.
      (vr ? card('', 'Visitors', 'Followed up by Churpay · last 60 days', '<div class="close-num"><b class="num">' + num(vr.cameBack) + '</b><span>came back of ' + num(vr.visitors) + (num(vr.visitors) === 1 ? ' visitor' : ' visitors') + '</span></div><div class="rows">' +
        row('ob-chat', 'Being followed up', vrFollowing ? vrFollowing + (vrFollowing === 1 ? ' visitor' : ' visitors') + ' getting Churpay’s messages' : 'Nobody waiting on a message', vrFollowing ? 'ok' : 'off', vrFollowing ? 'Churpay' : 'None') +
        row('ob-people', 'Need a person', num(vr.needsPerson) ? num(vr.needsPerson) + ' Churpay cannot message' : 'Nobody is left for a person', num(vr.needsPerson) ? 'wait' : 'ok', num(vr.needsPerson) ? 'Assign' : 'Clear', num(vr.needsPerson) ? ' data-page-subhead="Visitors followed up by Churpay"' : '') +
        row('ob-cal', 'Missed three weeks', missed.length ? missed.length + ' not seen since' : 'Nobody has gone quiet', missed.length ? 'wait' : 'ok', missed.length ? 'Reach out' : 'Clear') + row('ob-pray', 'At risk', risk.length ? risk.length + ' predicted to drift' : 'No one predicted to drift', risk.length ? 'late' : 'ok', risk.length ? 'Care' : 'Clear') + '</div>', 'data-page-subhead="Visitors followed up by Churpay" data-word="See all"')
        : card('', 'Visitor journey', 'Queued automatically from the kiosk', '<div class="rows">' + row('ob-people', 'First-time visitors', firstTime.length ? firstTime.length + ' to welcome' : 'No new visitors queued', firstTime.length ? 'new' : 'off', firstTime.length ? 'Welcome' : 'None') + row('ob-cal', 'Missed three weeks', missed.length ? missed.length + ' not seen since' : 'Nobody has gone quiet', missed.length ? 'wait' : 'ok', missed.length ? 'Reach out' : 'Clear') + row('ob-pray', 'At risk', risk.length ? risk.length + ' predicted to drift' : 'No one predicted to drift', risk.length ? 'late' : 'ok', risk.length ? 'Care' : 'Clear') + '</div>')) +
      card('', 'Recent', 'Newest first', '<div class="rows">' + (recent.length ? recent.map(function (r) { var o = openStatus(r); return '<div>' + svg('ob-people') + '<span><b>' + esc(whoOf(r)) + '</b><small>' + esc([r.reason || r.title || r.rule, r.assignedMemberName || r.assignedToName || r.ownerName ? 'with ' + shortName(r.assignedMemberName || r.assignedToName || r.ownerName) : null, r.dueAt ? 'due ' + dayShort(r.dueAt) : null].filter(Boolean).join(' · ')) + '</small></span>' + (o ? rowActs([['Done', 'followup-close', r.id]]) : stw('ok', 'Closed')) + '</div>'; }).join('') : quiet('ob-people', 'No follow-ups yet', 'Visitors and care needs land here')) + '</div>') + '</div>');
  }
  function subGroups(key) {
    var l = live(); var rows = arr(l.groups); var active = rows.filter(function (g) { return g.active !== false; });
    var members = rows.reduce(function (t, g) { return t + num(g.memberCount); }, 0); var meetings = rows.reduce(function (t, g) { return t + num(g.meetingCount); }, 0);
    var top = rows.slice().sort(function (a, b) { return num(b.memberCount) - num(a.memberCount); }).slice(0, 4);
    var att = rows.filter(function (g) { return num(g.averageAttendance) || num(g.lastAttendanceCount); }).sort(function (a, b) { return num(b.averageAttendance) - num(a.averageAttendance); }).slice(0, 4);
    return subwrap(key, '<div class="nv-grid hy">' +
      card('', 'Groups', active.length + ' active of ' + rows.length, '<div class="close-num"><b class="num">' + members + '</b><span>people in groups · ' + meetings + ' meeting' + (meetings === 1 ? '' : 's') + ' recorded</span></div><div class="rows">' + (top.length ? top.map(function (g) { return row('ob-people', g.name || 'Group', [g.leaderName ? 'led by ' + shortName(g.leaderName) : null, num(g.memberCount) + ' members', g.meetingStartTime ? String(g.meetingStartTime).slice(0, 5) : null, g.defaultLocation].filter(Boolean).join(' · '), g.active === false ? 'off' : 'ok', g.active === false ? 'Paused' : 'Active', ' data-beta-row-action="group-open" data-id="' + esc(g.id) + '"'); }).join('') : quiet('ob-people', 'No groups yet', 'Create a connect group above')) + '</div>') +
      card('', 'Attendance', 'Last meeting and the average', '<div class="rows">' + (att.length ? att.map(function (g) { var last = num(g.lastAttendanceCount), avg = num(g.averageAttendance); var kind = !avg ? 'off' : last >= avg ? 'ok' : 'wait'; return row('ob-church', g.name || 'Group', (last ? last + ' last time' : 'no meeting yet') + (avg ? ' · ' + Math.round(avg) + ' on average' : '') + (num(g.lastExcusedCount) ? ' · ' + num(g.lastExcusedCount) + ' apologies' : ''), kind, kind === 'ok' ? 'On track' : kind === 'wait' ? 'Dipped' : 'No data', ' data-beta-row-action="group-open" data-id="' + esc(g.id) + '"'); }).join('') : quiet('ob-church', 'No meetings recorded', 'Record a meeting to see attendance')) + '</div>') +
      card('', 'Meet this week', 'By meeting day', '<div class="rows">' + (rows.length ? rows.slice(0, 4).map(function (g) { return row('ob-cal', g.name || 'Group', [g.meetingDay || g.groupType || 'Weekly', g.meetingStartTime ? String(g.meetingStartTime).slice(0, 5) : null, g.defaultLocation].filter(Boolean).join(' · '), 'ok', 'Record', ' data-beta-row-action="group-meeting" data-id="' + esc(g.id) + '"'); }).join('') : quiet('ob-cal', 'Nothing scheduled', 'Groups show here with their meeting day')) + '</div>') + '</div>');
  }
  function subPeopleGroups() { return subGroups('people:groups'); }
  function subLifeGroups() { return subGroups('life:groups'); }
  function attTotal(r) { return first([r.totalAttendance, r.attendanceTotal, r.totalCheckInsCount, r.attendance, r.total], 0); }
  function attAdults(r) { return first([r.attendanceAdultsCount, r.adultsCount, r.adults], 0); }
  function attYouth(r) { return first([r.attendanceYouthCount, r.youthCount, r.youth], 0); }
  function attKids(r) { return first([r.attendanceChildrenCount, r.childrenCount, r.childrenCheckInsCount, r.children], 0); }
  function subServices() {
    var l = live(); var rows = arr(l.services); var withAtt = rows.filter(function (r) { return attTotal(r) > 0; });
    var people = withAtt.reduce(function (t, r) { return t + attTotal(r); }, 0); var adults = withAtt.reduce(function (t, r) { return t + attAdults(r); }, 0); var youth = withAtt.reduce(function (t, r) { return t + attYouth(r); }, 0); var kids = withAtt.reduce(function (t, r) { return t + attKids(r); }, 0);
    var unsplit = Math.max(people - adults - youth - kids, 0); var avg = withAtt.length ? Math.round(people / withAtt.length) : 0;
    var week = servicesThisWeek().slice(0, 4); var past = rows.filter(function (r) { var d = dt(serviceDate(r)); return d && d < new Date(); }).sort(function (a, b) { return dt(serviceDate(b)) - dt(serviceDate(a)); }).slice(0, 4);
    return subwrap('life:services', '<div class="nv-grid hy">' +
      card('', 'This week', week.length ? week.length + ' service' + (week.length === 1 ? '' : 's') + ' coming' : 'Nothing in the next seven days', '<div class="rows">' + (week.length ? week.map(function (s) { return row(s.illo || 'ob-church', s.serviceName || s.name || 'Service', [dayWeek(serviceDate(s)), s.startsAt ? hhmm(s.startsAt) : null, s.published === false ? 'draft' : 'open for check-in'].filter(Boolean).join(' · '), s.published === false ? 'wait' : 'ok', s.published === false ? 'Draft' : 'Ready', ' data-beta-row-action="service-use" data-id="' + esc(s.id) + '"'); }).join('') : quiet('ob-church', 'No services scheduled', 'Sundays come from the weekly schedule')) + '</div>') +
      card('', 'Attendance recorded', withAtt.length + ' of ' + rows.length + ' services', '<div class="close-num"><b class="num">' + people + '</b><span>attendances across ' + withAtt.length + ' service' + (withAtt.length === 1 ? '' : 's') + (avg ? ' · about ' + avg + ' a service' : '') + '</span></div><div class="rows">' + row('ob-people', 'Adults', adults + ' counted', 'ok', 'Counted') + (youth ? row('ob-people', 'Youth', youth + ' counted', 'ok', 'Counted') : '') + row('ob-child', 'Children', kids + ' counted', 'ok', 'Counted') + (unsplit ? row('ob-cert', 'Not split by age', unsplit + ' in totals recorded without adults and children', 'wait', 'No split') : '') + '</div>') +
      card('', 'Recent services', 'Newest first', '<div class="rows">' + (past.length ? past.map(function (s) { var t = attTotal(s); return row('ob-cal', s.serviceName || s.name || 'Service', dayShort(serviceDate(s)) + (t ? ' · ' + t + ' attended' : ' · no attendance yet'), t ? 'ok' : 'wait', t ? 'Recorded' : 'Record', ' data-beta-row-action="service-attendance" data-id="' + esc(s.id) + '"'); }).join('') : quiet('ob-cal', 'No past services yet', 'Attendance lands here after Sunday')) + '</div>') + '</div>');
  }
  function subCheckin() {
    var l = live(); var lc = l.liveCheckins || {}; var s = lc.summary || {}; var rows = arr(lc.rows); var services = arr(l.services).filter(function (r) { return r.published !== false; });
    var total = first([s.checkedInPeopleTotal, s.total], rows.length); var online = first([s.streamTotal, s.onlineCount], 0); var visitors = rows.filter(function (r) { return r.isVisitorProfile || /visitor|guest/i.test(String(r.personType || '')); }).length;
    var kids = arr(l.childrenCheckins && l.childrenCheckins.checkIns).filter(function (r) { return !(r.checkedOutAt || r.checked_out_at); }).length;
    var svc = lc.service || {}; var latest = rows.slice().sort(function (a, b) { return dt(b.checkedInAt || b.createdAt) - dt(a.checkedInAt || a.createdAt); }).slice(0, 4);
    return subwrap('life:check-in', '<div class="nv-grid hy">' +
      card('', 'Live now', svc.serviceName || svc.name ? (svc.serviceName || svc.name) + (svc.serviceDate ? ' · ' + dayShort(svc.serviceDate) : '') : 'No service open', '<div class="close-num"><b class="num">' + total + '</b><span>checked in</span></div><div class="rows">' + row('ob-globe', 'Online', online ? online + ' watching the stream' : 'Nobody online', online ? 'ok' : 'off', online ? 'Live' : 'None') + row('ob-child', 'Children in rooms', kids ? kids + ' not yet picked up' : 'All picked up', kids ? 'wait' : 'ok', kids ? 'Open' : 'Clear', go('life', 'Children')) + row('ob-people', 'Visitors today', visitors ? visitors + ' first-time or guest' : 'No visitors yet', visitors ? 'new' : 'off', visitors ? 'Welcome' : 'None') + '</div>') +
      card('', 'Open services', services.length + ' open for check-in', '<div class="rows">' + (services.slice(0, 4).length ? services.slice(0, 4).map(function (r) { return row('ob-church', r.serviceName || r.name || 'Service', [dayWeek(serviceDate(r)), r.startsAt ? hhmm(r.startsAt) : null].filter(Boolean).join(' · '), 'ok', 'Use', ' data-beta-row-action="service-use" data-id="' + esc(r.id) + '"'); }).join('') : quiet('ob-church', 'No open service', 'Publish a service for the kiosk')) + '</div>') +
      card('', 'Latest check-ins', 'Kiosk and app', '<div class="rows">' + (latest.length ? latest.map(function (r) { return row('ob-qr', r.personName || r.memberName || r.fullName || 'Person', [r.method || r.checkInSource || 'kiosk', r.checkedInAt ? hhmm(r.checkedInAt) : null].filter(Boolean).join(' · '), 'ok', 'In'); }).join('') : quiet('ob-qr', 'No check-ins yet', 'They arrive from the door tablet')) + '</div>') + '</div>');
  }
  function subChildren() {
    var l = live(); var rows = arr(l.childrenCheckins && l.childrenCheckins.checkIns); var open = rows.filter(function (r) { return !(r.checkedOutAt || r.checked_out_at); }); var profiles = arr(l.childrenHousehold && l.childrenHousehold.children);
    var services = {}; rows.forEach(function (r) { var k = r.serviceId || r.serviceName || ''; if (k) services[k] = 1; });
    var msgs = arr(l.childrenMessageDelivery && l.childrenMessageDelivery.rows).slice(0, 4);
    return subwrap('life:children', '<div class="nv-grid hy">' +
      card('', 'In rooms now', open.length ? open.length + ' waiting for pickup' : 'All children collected', '<div class="rows">' + (open.slice(0, 4).length ? open.slice(0, 4).map(function (r) { return '<div>' + svg('ob-child') + '<span><b>' + esc(r.childName || r.childMemberName || 'Child') + '</b><small>' + esc([r.guardianName || r.parentName || r.parentMemberName ? 'with ' + shortName(r.guardianName || r.parentName || r.parentMemberName) : null, r.serviceName, r.checkedInAt ? 'in at ' + hhmm(r.checkedInAt) : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Pick up', 'child-pickup-row', r.id]]) + '</div>'; }).join('') : quiet('ob-child', 'No children checked in', 'The kids desk fills this on Sunday')) + '</div>') +
      card('', 'Today', rows.length ? rows.length + ' check-in' + (rows.length === 1 ? '' : 's') + ' across ' + Object.keys(services).length + ' service' + (Object.keys(services).length === 1 ? '' : 's') : 'No check-ins yet', '<div class="close-num"><b class="num">' + profiles.length + '</b><span>child profile' + (profiles.length === 1 ? '' : 's') + ' on record</span></div><div class="rows">' + row('ob-child', 'Picked up', (rows.length - open.length) + ' collected', 'ok', 'Done') + row('ob-house', 'Households with children', profiles.length ? 'Kids lookup works across household adults' : 'Add children to households in the app', profiles.length ? 'ok' : 'off', profiles.length ? 'Set' : 'None', go('people', 'Households')) + '</div>') +
      card('', 'Parent messages', 'Pickup codes and alerts', '<div class="rows">' + (msgs.length ? msgs.map(function (m) { var s = String(m.status || '').toUpperCase(); return row('ob-more', m.templateKey ? String(m.templateKey).replace(/[_-]/g, ' ') : 'Message', [m.channel, m.toPhone, m.sentAt || m.createdAt ? hhmm(m.sentAt || m.createdAt) : null].filter(Boolean).join(' · '), /SENT|DELIVERED|READ/.test(s) ? 'ok' : /FAIL/.test(s) ? 'late' : 'wait', /SENT|DELIVERED|READ/.test(s) ? 'Sent' : /FAIL/.test(s) ? 'Failed' : 'Queued'); }).join('') : quiet('ob-more', 'No messages yet', 'Parents get a code at check-in')) + '</div>') + '</div>');
  }
  function subCare() {
    var l = live(); var f = arr(l.followups); var open = f.filter(openStatus); var apologies = arr(l.apologies); var pendingAp = apologies.filter(function (a) { return String(a.status || '').toUpperCase() !== 'ACKNOWLEDGED'; });
    var help = arr(l.helpRequests && l.helpRequests.requests).filter(function (h) { return !/helped|closed|done/i.test(String(h.status || 'OPEN')); });
    var now = new Date(); var weekEnd = new Date(); weekEnd.setDate(weekEnd.getDate() + 7); var dueWeek = open.filter(function (r) { var d = dt(r.dueAt); return d && d <= weekEnd; }); var overdue = open.filter(function (r) { var d = dt(r.dueAt); return d && d < now; });
    // Church Life on Starter (2026-11-10): apologies only; follow-ups and help requests are Growth
    var starterLife = !!((l.portalAccess || {}).churchOperations || {}).starter;
    return subwrap('life:care', '<div class="nv-grid ' + (starterLife ? 'hy2' : 'hy') + '">' +
      (starterLife ? '' : card('', 'Follow-ups', f.length + ' on record', '<div class="close-num"><b class="num">' + open.length + '</b><span>open</span></div><div class="rows">' + row('ob-cal', 'Due this week', dueWeek.length ? dueWeek.length + ' before Sunday' : 'Nothing due', dueWeek.length ? 'wait' : 'ok', dueWeek.length ? 'Soon' : 'Clear') + row('ob-cert', 'Overdue', overdue.length ? overdue.length + ' past the date' : 'None', overdue.length ? 'late' : 'ok', overdue.length ? 'Needs you' : 'Clear') + '</div>')) +
      card('', 'Apologies', pendingAp.length ? pendingAp.length + ' to acknowledge · ' + apologies.length + ' this season' : apologies.length + ' this season', '<div class="rows">' + (pendingAp.slice(0, 4).length ? pendingAp.slice(0, 4).map(function (a) { return '<div>' + svg('ob-people') + '<span><b>' + esc(whoOf(a)) + '</b><small>' + esc([a.serviceName, a.reason || a.message, a.submittedAt || a.createdAt ? dayShort(a.submittedAt || a.createdAt) : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Acknowledge', 'apology-ack', a.id]]) + '</div>'; }).join('') : quiet('ob-people', 'All acknowledged', 'Apologies from the app land here')) + '</div>') +
      (starterLife ? '' : card('', 'Help requests', help.length ? help.length + ' open' : 'Nothing open', '<div class="rows">' + (help.slice(0, 4).length ? help.slice(0, 4).map(function (h) { return '<div class="act" role="button" tabindex="0" data-beta-row-action="help-open" data-id="' + esc(h.id) + '">' + svg('ob-house') + '<span><b>' + esc(h.title || h.householdName || 'A family') + '</b><small>' + esc([h.householdName, h.suburb || h.area, h.raisedByName ? 'raised by ' + shortName(h.raisedByName) : null, h.urgency === 'URGENT' ? 'urgent' : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Assign', 'help-assign', h.id], ['Helped', 'help-helped', h.id]]) + '</div>'; }).join('') : quiet('ob-house', 'No families waiting', 'Members report need from the app')) + '</div>')) + '</div>');
  }
  function subNewConverts() {
    var l = live(); var rows = arr(l.followups).filter(function (r) { return /NEW_CONVERT/i.test(String(r.followupType || r.type || '')) && !/cancel/i.test(String(r.status || '')); });
    var decided = function (r) { var d = r.decisionDate || r.conversionDate || r.convertedAt; if (d) return d; var m = String(r.details || r.notes || '').match(/decision recorded on\s+(\d{4}-\d{2}-\d{2})/i); return m ? m[1] : r.createdAt; };
    var month = rows.filter(function (r) { return thisMonth(decided(r)); }); var open = rows.filter(openStatus); var profiles = arr(l.profiles).filter(function (p) { return /convert/i.test(String(p.profileType || p.membershipStatus || '')); });
    return subwrap('life:new-converts', '<div class="nv-grid hy">' +
      card('', 'This month', monthName(), '<div class="close-num"><b class="num">' + month.length + '</b><span>decision' + (month.length === 1 ? '' : 's') + ' recorded</span></div><div class="rows">' + (month.slice(0, 4).length ? month.slice(0, 4).map(function (r) { return row('ob-pray', whoOf(r), [dayShort(decided(r)), r.assignedMemberName || r.assignedToName ? 'with ' + shortName(r.assignedMemberName || r.assignedToName) : null].filter(Boolean).join(' · '), 'new', 'New'); }).join('') : quiet('ob-pray', 'No decisions this month', 'Record one from the service or the kiosk')) + '</div>') +
      card('', 'Need follow-up', open.length ? open.length + ' still open' : 'Everyone followed up', '<div class="rows">' + (open.slice(0, 4).length ? open.slice(0, 4).map(function (r) { return '<div>' + svg('ob-people') + '<span><b>' + esc(whoOf(r)) + '</b><small>' + esc([r.assignedMemberName || r.assignedToName ? 'with ' + shortName(r.assignedMemberName || r.assignedToName) : 'nobody assigned', r.dueAt ? 'due ' + dayShort(r.dueAt) : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Done', 'followup-close', r.id]]) + '</div>'; }).join('') : quiet('ob-people', 'Nothing waiting', 'New converts get a follow-up automatically')) + '</div>') +
      card('', 'Convert profiles', profiles.length + ' on record', '<div class="rows">' + row('ob-cert', 'Profiles', profiles.length ? profiles.length + ' people marked as new converts' : 'None yet', profiles.length ? 'ok' : 'off', profiles.length ? 'Set' : 'None', go('people', 'Members')) + row('ob-cal', 'All time', rows.length + ' decision' + (rows.length === 1 ? '' : 's') + ' recorded', 'ok', 'Total') + '</div>') + '</div>');
  }
  function subPrayer() {
    var l = live(); var rows = arr(l.prayerRequests); var open = rows.filter(function (r) { return String(r.status || '').toUpperCase() !== 'CLOSED'; }); var closed = rows.length - open.length;
    var assigned = rows.filter(function (r) { return r.assignedToUserName || r.assignedTeam; }); var teams = arr(l.prayerAssignments);
    var latest = open.slice().sort(function (a, b) { return dt(b.createdAt) - dt(a.createdAt); }).slice(0, 4);
    return subwrap('life:prayer', '<div class="nv-grid hy">' +
      card('', 'Open requests', assigned.length + ' assigned · ' + closed + ' closed', '<div class="close-num"><b class="num">' + open.length + '</b><span>waiting for prayer or a reply</span></div><div class="rows">' + (latest.length ? latest.map(function (r) { var s = String(r.status || 'NEW').toUpperCase(); return '<div>' + svg('ob-pray') + '<span><b>' + esc(whoOf(r)) + '</b><small>' + esc([r.subject || r.category, (r.request || r.message || r.body || r.details || '').slice(0, 60), r.assignedTeam || r.assignedToUserName ? 'with ' + (r.assignedTeam || shortName(r.assignedToUserName)) : null].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Reply', 'prayer-reply', r.id]]) + '</div>'; }).join('') : quiet('ob-pray', 'No open requests', 'Members send these from the app')) + '</div>') +
      card('', 'Teams', teams.length ? teams.length + ' assignment' + (teams.length === 1 ? '' : 's') : 'No teams set', '<div class="rows">' + (teams.slice(0, 4).length ? teams.slice(0, 4).map(function (t) { return row('ob-people', t.team || t.assignedTeam || 'Prayer team', [t.scope || t.assignmentScope, t.assignedToUserName || t.memberName].filter(Boolean).join(' · '), 'ok', 'On'); }).join('') : quiet('ob-people', 'No prayer team yet', 'Assign a team so requests route themselves')) + '</div>') +
      card('', 'Answered and closed', closed + ' this season', '<div class="rows">' + row('ob-cert', 'Replied', rows.filter(function (r) { return r.pastoralRepliedAt || r.pastoralReply; }).length + ' with a pastoral reply', 'ok', 'Done') + row('ob-cal', 'Closed', closed ? closed + ' closed' : 'None closed yet', closed ? 'ok' : 'off', closed ? 'Done' : 'None') + '</div>') + '</div>');
  }
  function subVolunteers() {
    var l = live(); var att = (l.volunteerAttention && l.volunteerAttention.summary) || l.volunteerAttention || {}; var terms = arr(l.volunteerTerms); var reviews = arr(l.volunteerReviewsDue); var schedules = arr(l.schedules); var ministries = arr(l.ministries);
    var activeTerms = first([att.openTerms], terms.filter(function (t) { return t.active !== false && !/ended|closed/i.test(String(t.status || '')); }).length); var reviewsDue = first([att.reviewsDue], reviews.length); var high = first([att.highLoadMembers], 0); var over = first([att.overloadMembers], 0);
    var upcoming = schedules.filter(function (s) { var d = dt(s.scheduleDate || s.serviceDate); return d && d >= new Date(new Date().toDateString()); }).sort(function (a, b) { return dt(a.scheduleDate || a.serviceDate) - dt(b.scheduleDate || b.serviceDate); }).slice(0, 4);
    return subwrap('life:volunteers', '<div class="nv-grid hy">' +
      card('', 'Serving next', upcoming.length ? upcoming.length + ' roster' + (upcoming.length === 1 ? '' : 's') + ' coming' : 'No rosters yet', '<div class="rows">' + (upcoming.length ? upcoming.map(function (s) { var c = num(s.confirmedCount), a = num(s.assignmentCount); return '<div>' + svg('ob-shirt') + '<span><b>' + esc(s.serviceName || s.title || s.ministryName || 'Roster') + '</b><small>' + esc([dayWeek(s.scheduleDate || s.serviceDate), a ? c + ' of ' + a + ' confirmed' : 'nobody assigned'].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Assign', 'schedule-assign', s.id]]) + '</div>'; }).join('') : quiet('ob-shirt', 'Nothing rostered', 'Build the roster from a ministry')) + '</div>') +
      card('', 'Terms', activeTerms + ' active', '<div class="rows">' + row('ob-cert', 'Reviews due', reviewsDue ? reviewsDue + ' term' + (reviewsDue === 1 ? '' : 's') + ' to review' : 'None due', reviewsDue ? 'wait' : 'ok', reviewsDue ? 'Review' : 'Clear') + row('ob-people', 'High load', high ? high + ' serving in several teams' : 'Nobody stretched', high ? 'wait' : 'ok', high ? 'Watch' : 'Clear') + row('ob-medical', 'Overload', over ? over + ' at risk of burnout' : 'Nobody overloaded', over ? 'late' : 'ok', over ? 'Rest' : 'Clear') + '</div>') +
      card('', 'Ministries', ministries.length + ' team' + (ministries.length === 1 ? '' : 's'), '<div class="rows">' + (ministries.slice(0, 4).length ? ministries.slice(0, 4).map(function (m) { var n = terms.filter(function (t) { return String(t.ministryId || t.ministry_id || '') === String(m.id) && t.active !== false; }).length; return row('ob-shirt', m.name || 'Ministry', n ? n + ' serving' : 'no active terms', n ? 'ok' : 'off', n ? 'Active' : 'Empty', ' data-beta-row-action="ministry-edit" data-id="' + esc(m.id) + '"'); }).join('') : quiet('ob-shirt', 'No ministries yet', 'Ushers, kids, sound, hospitality')) + '</div>') + '</div>');
  }
  function subBroadcasts() {
    var l = live(); var b = arr(l.broadcasts); var aud = arr(l.broadcastAudiences); var tmpl = arr(l.broadcastTemplates); var usage = (l.messagingUsage && (l.messagingUsage.usage || l.messagingUsage.summary)) || {};
    var latest = b.slice().sort(function (x, y) { return dt(y.sentAt || y.createdAt) - dt(x.sentAt || x.createdAt); }).slice(0, 4); var used = num(first([usage.used, usage.sent, usage.totalSent], 0));
    return subwrap('life:broadcasts', '<div class="nv-grid hy">' +
      card('', 'Sent', b.length + ' broadcast' + (b.length === 1 ? '' : 's'), '<div class="rows">' + (latest.length ? latest.map(function (x) { var s = String(x.status || 'SENT').toUpperCase(); return row('ob-more', x.title || x.subject || 'Broadcast', [x.audienceName, num(x.sentCount || x.recipientCount || x.totalRecipients) ? num(x.sentCount || x.recipientCount || x.totalRecipients) + ' people' : null, x.sentAt || x.createdAt ? dayShort(x.sentAt || x.createdAt) : null].filter(Boolean).join(' · '), /SENT|DELIVERED/.test(s) ? 'ok' : /FAIL/.test(s) ? 'late' : 'wait', /SENT|DELIVERED/.test(s) ? 'Sent' : /FAIL/.test(s) ? 'Failed' : 'Draft'); }).join('') : quiet('ob-more', 'Nothing sent yet', 'Send the first one above')) + '</div>') +
      card('', 'Audiences', aud.length + ' saved', '<div class="rows">' + (aud.slice(0, 4).length ? aud.slice(0, 4).map(function (a) { return row('ob-people', a.name || a.audienceName || 'Audience', a.description || a.segmentKey || a.defaultSegmentKey || 'Members', a.active === false ? 'off' : 'ok', a.active === false ? 'Off' : 'Ready'); }).join('') : quiet('ob-people', 'No audiences yet', 'Everyone, members, visitors, a group')) + '</div>') +
      card('', 'Templates and usage', tmpl.length + ' template' + (tmpl.length === 1 ? '' : 's'), '<div class="close-num"><b class="num">' + used + '</b><span>message' + (used === 1 ? '' : 's') + ' used this period</span></div><div class="rows">' + row('ob-cert', 'Templates', tmpl.length ? tmpl.length + ' ready to send' : 'No templates yet', tmpl.length ? 'ok' : 'off', tmpl.length ? 'Ready' : 'Add') + row('ob-globe', 'Channels', 'WhatsApp first, SMS fallback, in-app always', 'ok', 'Set', go('admin', 'Messaging')) + '</div>') + '</div>');
  }
  function subEvents() {
    var l = live(); var rows = arr(l.events); var regs = function (e) { return first([e.totalRegistrationsCount, e.totalRegistrationCount, e.registrationsCount, e.registrationCount], 0); };
    var pub = rows.filter(function (e) { return String(e.status || '').toUpperCase() === 'PUBLISHED'; }); var drafts = rows.filter(function (e) { return String(e.status || '').toUpperCase() === 'DRAFT'; });
    var up = pub.filter(function (e) { var d = dt(e.startsAt); return d && d >= new Date(new Date().toDateString()); }).sort(function (a, b) { return dt(a.startsAt) - dt(b.startsAt); }).slice(0, 4); var total = rows.reduce(function (t, e) { return t + regs(e); }, 0);
    return subwrap('life:events', '<div class="nv-grid hy">' +
      card('', 'Coming up', up.length ? up.length + ' published' : pub.length + ' published · nothing ahead', '<div class="rows">' + (up.length ? up.map(function (e) { return '<div>' + svg(e.illo || 'ob-tent') + '<span><b>' + esc(e.title || 'Event') + '</b><small>' + esc([dayWeek(e.startsAt), e.venue, regs(e) ? regs(e) + ' registered' : 'no registrations yet'].filter(Boolean).join(' · ')) + '</small></span>' + rowActs([['Registrations', 'event-registrations', e.id], ['Share', 'event-share', e.id]]) + '</div>'; }).join('') : quiet('ob-tent', 'Nothing coming up', 'Publish an event above')) + '</div>') +
      card('', 'Drafts', drafts.length ? drafts.length + ' not yet published' : 'No drafts', '<div class="rows">' + (drafts.slice(0, 4).length ? drafts.slice(0, 4).map(function (e) { return row(e.illo || 'ob-cal', e.title || 'Event', [e.startsAt ? dayShort(e.startsAt) : 'no date', e.venue].filter(Boolean).join(' · '), 'wait', 'Draft', ' data-beta-row-action="event-edit" data-id="' + esc(e.id) + '"'); }).join('') : quiet('ob-cal', 'All published', 'Drafts stay private until you publish')) + '</div>') +
      card('', 'Registrations', rows.length + ' event' + (rows.length === 1 ? '' : 's') + ' on record', '<div class="close-num"><b class="num">' + total + '</b><span>registration' + (total === 1 ? '' : 's') + ' in all</span></div><div class="rows">' + row('ob-people', 'Published', pub.length + ' live', pub.length ? 'ok' : 'off', pub.length ? 'Live' : 'None') + row('ob-coins', 'Tickets and deposits', 'Paid through Forms and the give page', 'ok', 'Open', go('forms', 'Payments')) + '</div>') + '</div>');
  }
  function subInsights() {
    var l = live(); var ov = (l.insights && l.insights.overview) || {}; var risk = arr(l.insights && l.insights.atRiskMembers); var ap = l.autoPreview || {};
    var growth = num(ov.attendanceGrowthPct), retention = num(ov.retentionRatePct), avg = first([ov.averageAttendance, ov.avgAttendance], 0), firstAvg = first([ov.averageFirstTime, ov.avgFirstTime], 0);
    var series = arr(l.insights && l.insights.weeklyTrend).slice(-8);
    return subwrap('life:insights', '<div class="nv-grid hy">' +
      card('', 'Attendance', 'Twelve-week view', '<div class="close-num"><b class="num">' + avg + (growth ? '<em class="' + (growth > 0 ? 'up' : 'dn') + '">' + (growth > 0 ? '+' : '') + Math.round(growth) + '%</em>' : '') + '</b><span>average a Sunday</span></div>' + (series.length ? '<div class="bars-l">' + series.map(function (w) { var v = first([w.total, w.totalAttendance, w.attendees, w.value], 0); var mx = Math.max.apply(null, series.map(function (x) { return first([x.total, x.totalAttendance, x.attendees, x.value], 0); })) || 1; return '<i style="height:' + Math.max(4, Math.round(v / mx * 40)) + 'px"></i>'; }).join('') + '</div>' : '') + '<div class="rows">' + row('ob-people', 'Retention', retention ? Math.round(retention) + '% came back' : 'Not enough Sundays yet', retention >= 60 ? 'ok' : retention ? 'wait' : 'off', retention ? Math.round(retention) + '%' : '—') + row('ob-child', 'First-time average', firstAvg + ' new faces a Sunday', firstAvg ? 'ok' : 'off', firstAvg ? 'Growing' : 'Quiet') + '</div>') +
      card('', 'At risk', risk.length ? risk.length + ' drifting' : 'Nobody drifting', '<div class="rows">' + (risk.slice(0, 4).length ? risk.slice(0, 4).map(function (r) { return row('ob-pray', whoOf(r), [r.lastSeenAt || r.lastServiceDate || r.lastAttendanceDate ? 'last seen ' + dayShort(r.lastSeenAt || r.lastServiceDate || r.lastAttendanceDate) : null, r.riskLevel || r.risk].filter(Boolean).join(' · '), /high/i.test(String(r.riskLevel || r.risk || '')) ? 'late' : 'wait', /high/i.test(String(r.riskLevel || r.risk || '')) ? 'Reach out' : 'Watch', r.memberPk || r.memberId ? ' data-beta-row-action="person-record" data-id="' + esc(r.memberPk || r.memberId) + '"' : ''); }).join('') : quiet('ob-pray', 'Everyone is coming', 'Members who miss three Sundays show here')) + '</div>') +
      card('', 'Visitor journey', 'From first visit to member', '<div class="rows">' + row('ob-people', 'First-time visitors', arr(ap.firstTimeVisitors).length + ' to welcome', arr(ap.firstTimeVisitors).length ? 'new' : 'off', arr(ap.firstTimeVisitors).length ? 'Welcome' : 'None', go('people', 'Visitors')) + row('ob-cal', 'Missed three weeks', arr(ap.missedThreeWeeks).length + ' gone quiet', arr(ap.missedThreeWeeks).length ? 'wait' : 'ok', arr(ap.missedThreeWeeks).length ? 'Reach out' : 'Clear', go('people', 'Follow-ups')) + row('ob-cert', 'At-risk predicted', arr(ap.atRiskPredicted).length + ' flagged', arr(ap.atRiskPredicted).length ? 'late' : 'ok', arr(ap.atRiskPredicted).length ? 'Care' : 'Clear', go('life', 'Care')) + '</div>') + '</div>');
  }
  function subBranding() {
    var l = live(); var c = l.church || {}; var look = c.look || {}; var ps = l.portalSettings || {}; var shortcuts = arr(ps.loginShortcuts); var names = { give: 'Give', scan: 'Scan', apologies: 'Apologies', checkin: 'Check in', prayer: 'Prayer', events: 'Events' };
    return subwrap('admin:branding', '<div class="nv-grid hy2">' +
      card('', 'The look', 'What members see', '<div class="rows">' + row('ob-church', 'Church logo', c.logoUrl || c.logo_url ? 'Uploaded · shows on the app login, the give page and receipts' : 'Missing · the Churpay mark shows instead', c.logoUrl || c.logo_url ? 'ok' : 'wait', c.logoUrl || c.logo_url ? 'Uploaded' : 'Add', jump('saveChurchProfile', 'admin', 'Branding')) + row('ob-camera', 'Cover photo', look.coverUrl ? 'Across the top of member Home, your logo large on it' : 'Add your building or your people for member Home', look.coverUrl ? 'ok' : 'wait', look.coverUrl ? 'Change' : 'Add', jump('saveChurchLook', 'admin', 'Branding')) + row('ob-greeter', 'Welcome line', look.welcomeLine || 'One line members read on Home', look.welcomeLine ? 'ok' : 'wait', look.welcomeLine ? 'Change' : 'Add', jump('saveChurchLook', 'admin', 'Branding')) + row('ob-globe', 'Your links', arr(look.links).length ? arr(look.links).map(function (x) { return x.label; }).join(', ') : 'Watch live, website and social pages, as buttons on Home', arr(look.links).length ? 'ok' : 'wait', arr(look.links).length ? 'Change' : 'Add', jump('saveChurchLook', 'admin', 'Branding')) + row('ob-more', 'Illustration palette', paletteName(ps.illustrationPalette || c.illustrationPalette), 'ok', 'Set', jump('saveBranding', 'admin', 'Branding')) + row('ob-qr', 'Login shortcuts', (shortcuts.length ? shortcuts : ['give', 'scan', 'apologies', 'checkin', 'prayer']).map(function (k) { return names[k] || k; }).join(', '), 'ok', (shortcuts.length || 5) + ' set', jump('saveBranding', 'admin', 'Branding')) + '</div>') +
      card('', 'Where it shows', 'One look across Churpay', '<div class="rows">' + row('ob-people', 'Member app', 'Login hero, church picker and the Give screen', 'ok', 'Live') + row('ob-gift', 'Give page and QR', 'Poster pack under Funds carries the logo', 'ok', 'Live', go('giving', 'Funds')) + row('ob-cert', 'Receipts and statements', 'Wordmark and church logo on every email and PDF', 'ok', 'Live', go('giving', 'Bank statements')) + '</div>') + '</div>');
  }
  // Branch pricing: extra branches beyond the plan's are R149 a month each (shown only to churches with branches).
  function branchesBillingRow() {
    var b = live().financeBranches && live().financeBranches.billing; if (!b || !b.activeBranches) return '';
    return row('ob-church', 'Branches', b.activeBranches + ' active · plan includes ' + b.included + (b.extra ? ' · ' + b.extra + ' extra × ' + money(b.unitCents / 100) : ''), b.extra ? 'wait' : 'ok', b.extra ? '+' + money(b.addonCents / 100) : 'Included', go('admin', 'Church profile'));
  }
  // Payroll pricing: 5 staff on Growth, 15 on Church+, R25 a month each beyond (shown once payroll has anyone on it).
  function payrollBillingRow() {
    var b = (live().subscription && live().subscription.payrollBilling) || (live().payroll && live().payroll.billing); if (!b || !b.activeStaff) return '';
    return row('ob-profile', 'Payroll staff', b.activeStaff + ' active · plan includes ' + b.included + (b.extra ? ' · ' + b.extra + ' extra × ' + money(b.unitCents / 100) : ''), b.extra ? 'wait' : 'ok', b.extra ? '+' + money(b.addonCents / 100) : 'Included', go('giving', 'Payroll'));
  }
  function starterNoSubscription(s, tier) {
    s = s || {}; tier = tier || {};
    var t = String(tier.code || tier.tier || tier.key || tier.name || tier.label || '');
    return /STARTER/i.test(t) && !/^(ACTIVE|TRIALING|PAST_DUE|GRACE)$/i.test(String(s.status || ''));
  }
  function subSubscription() {
    var l = live(); var d = l.subscription || {}; var s = d.subscription || d || {}; var tier = (l.portalAccess && l.portalAccess.platformTier) || {}; var fee = (l.portalAccess && l.portalAccess.platformFee) || {};
    // Starter is free: no subscription behind it, so no price, no renewal and not "suspended" (2026-10-03)
    var starterFree = starterNoSubscription(s, tier);
    var price = starterFree ? 0 : first([num(s.priceCents) ? num(s.priceCents) / 100 : null, s.amount, s.price, s.monthlyAmount, tier.price], 0); var perWord = /ANNUAL/i.test(String(s.planCode || '')) ? 'a year' : 'a month'; var planWords = { CHURCH_PLUS_MONTHLY: 'Church+ monthly', CHURCH_PLUS_ANNUAL: 'Church+ annual', CHURCH_PLUS: 'Church+', GROWTH_MONTHLY: 'Growth monthly', GROWTH_ANNUAL: 'Growth annual', GROWTH: 'Growth', STARTER: 'Starter', ENTERPRISE: 'Enterprise' }; var rawPlan = String(s.planName || s.plan || s.planCode || tier.name || tier.label || planName() || 'Growth'); var plan = starterFree ? 'Starter' : planWords[rawPlan.toUpperCase()] || rawPlan.replace(/_/g, ' ').toLowerCase().replace(/^\w/, function (c) { return c.toUpperCase(); }); var status = starterFree ? 'Free' : String(s.status || s.operationsSubscriptionStatus || d.nextAction || 'active'); var churchPlus = !belowChurchPlus();
    return subwrap('admin:subscription', '<div class="nv-grid hy">' +
      card('', plan, status.charAt(0).toUpperCase() + status.slice(1).toLowerCase().replace(/_/g, ' '), '<div class="close-num"><b class="num">' + (price ? money(price) : '—') + '</b><span>' + (price ? perWord : 'price not on file') + '</span></div><div class="rows">' + row('ob-cal', s.trialEndsAt ? (dt(s.trialEndsAt) < new Date() ? 'Trial ended' : 'Trial ends') : 'Renews', s.trialEndsAt ? dayShort(s.trialEndsAt) : (s.renewsAt || s.nextBillingAt || s.currentPeriodEnd ? dayShort(s.renewsAt || s.nextBillingAt || s.currentPeriodEnd) : 'Date not on file'), 'ok', 'Billing') + row('ob-people', 'Members allowed', tier.memberLimit && tier.memberLimit.max ? tier.memberLimit.max + ' on this plan' : 'No limit on file', 'ok', 'Plan') + payRows() + '</div>') +
      card('', 'Per gift', 'What each gift costs', '<div class="rows">' + branchesBillingRow() + payrollBillingRow() + row('ob-coins', 'Churpay fee', (fee.fixed != null || fee.percent != null || fee.pct != null) ? (!Number(fee.fixed || 0) && !Number(fee.percent || fee.pct || 0) ? 'Members pay nothing' : money2(fee.fixed || 0) + ' + ' + feePct(fee) + '% a gift, at most R25') : 'Set by your plan', 'ok', plan) + row('ob-qr', 'Paystack fee', 'Charged by Paystack, shown on every payout', 'ok', 'Separate', go('giving', 'Payouts')) + '</div>') +
      card('', 'Church+', churchPlus ? 'You are on it' : 'The full operations workspace', '<div class="rows">' + row('ob-coins', 'No fee for members', churchPlus || planTier() === 'GROWTH' ? 'Members pay nothing on every gift' : 'Members pay nothing on Growth and Church+', churchPlus || planTier() === 'GROWTH' ? 'ok' : 'off', churchPlus || planTier() === 'GROWTH' ? 'On' : 'Upgrade', churchPlus || planTier() === 'GROWTH' ? go('giving', 'Reports') : jump('requestSubscription', 'admin', 'Subscription')) + row('ob-people', 'Expense audit and governance', churchPlus ? 'Included' : 'Church+ only', churchPlus ? 'ok' : 'off', churchPlus ? 'On' : 'Upgrade', churchPlus ? go('giving', 'Expenses') : jump('requestSubscription', 'admin', 'Subscription')) + '</div>' + (churchPlus ? '' : '<a class="btn block"' + jump('requestSubscription', 'admin', 'Subscription') + '>Activate Church+</a>')) + '</div>');
  }
  /* How the church pays its plan: by card, or by invoice and EFT. */
  function openInvoice() { return arr(live().subscriptionInvoices && live().subscriptionInvoices.invoices).filter(function (i) { return i.status === 'ISSUED' && i.kind !== 'MESSAGE_PACK'; })[0] || null; }
  function subscriptionState() {
    var d = live().subscription || {}; var s = d.subscription || d || {}; var status = String(s.status || '').toUpperCase();
    var end = dt(s.trialEndsAt); var days = status === 'TRIALING' && end ? Math.ceil((end - new Date()) / 86400000) : null;
    return { status: status, trialDays: days, invoice: openInvoice(), ready: !!(live().subscriptionInvoices && live().subscriptionInvoices.invoicingReady) };
  }
  function payRows() {
    var st = subscriptionState(); var inv = st.invoice;
    return row('ob-coins', 'Pay by card', 'Paystack checkout · renews by itself', st.status === 'ACTIVE' ? 'ok' : 'new', st.status === 'ACTIVE' ? 'Change' : 'Pay', jump('requestSubscription', 'admin', 'Subscription')) +
      (inv ? row('ob-cert', 'Invoice ' + inv.invoiceNumber, money2(inv.amount) + ' · due ' + dayShort(inv.dueAt) + ' · EFT reference is the invoice number', inv.overdue ? 'late' : 'wait', inv.overdue ? 'Overdue' : 'To pay', ' data-reveal-page')
        : row('ob-cert', 'Pay by invoice and EFT', st.ready ? 'A PDF invoice with our bank details, for your treasurer' : 'Ask Churpay support for an invoice', st.ready ? 'new' : 'off', st.ready ? 'Get invoice' : 'Support', st.ready ? jump('requestSubscriptionInvoice', 'admin', 'Subscription') : go('admin', 'Support'))) + invoiceHistoryRow();
  }
  function invoiceHistoryRow() {
    var paid = arr(live().subscriptionInvoices && live().subscriptionInvoices.invoices).filter(function (i) { return i.status === 'PAID'; });
    if (!paid.length) return '';
    var total = paid.reduce(function (s, i) { return s + num(i.amount); }, 0);
    return row('ob-statement', 'Invoice history', paid.length + ' paid invoice' + (paid.length === 1 ? '' : 's') + ' · ' + money2(total) + ' · last ' + dayShort(paid[0].paidAt), 'ok', 'Open', ' data-reveal-page');
  }
  function subSupport() {
    var l = live(); var sev = String((l.reliability && l.reliability.severity) || (l.paymentAlerts && l.paymentAlerts.severity) || 'OK').toUpperCase(); var wh = arr(l.reliabilityWebhookInbox && l.reliabilityWebhookInbox.rows); var inc = arr(l.reliabilityReconciliationIncidents && l.reliabilityReconciliationIncidents.incidents).concat(arr(l.reliabilityAlerts && l.reliabilityAlerts.incidents)).filter(function (r) { return String(r.status || '').toUpperCase() === 'OPEN'; }); var outbox = arr(l.notificationOutbox && l.notificationOutbox.rows); var push = arr(l.pushTokens && l.pushTokens.tokens); var logs = arr(l.auditLogs).slice(0, 4);
    return subwrap('admin:support', '<div class="nv-grid hy">' +
      card('', 'Talk to Churpay', 'Requests, updates and escalation', '<div class="rows">' + row('ob-cert', 'Support requests', 'Create one below with the task and its reference', 'ok', 'Below', ' data-reveal-page') + row('ob-more', 'Readiness reviews', 'Evidence and an accountable person per check', 'ok', 'Below', ' data-page-subhead="Readiness reviews"') + '</div>') +
      card('', 'Technical details', sev === 'OK' ? 'Quiet, which is good' : 'Something needs a look', '<div class="rows">' + row('ob-coins', 'Payments', sev === 'OK' ? 'Webhooks and settlements are flowing' : 'Reliability ' + sev.toLowerCase(), sev === 'OK' ? 'ok' : 'late', sev === 'OK' ? 'OK' : sev) + row('ob-cert', 'Open incidents', inc.length ? inc.length + ' to resolve' : 'None', inc.length ? 'late' : 'ok', inc.length ? 'Resolve' : 'Clear', inc.length ? ' data-page-subhead="Under the hood"' : '') + row('ob-more', 'Messages queued', outbox.length ? outbox.length + ' in the outbox' : 'Outbox empty', outbox.length ? 'wait' : 'ok', outbox.length ? 'Sending' : 'Clear') + row('ob-qr', 'Webhook rows and push devices', wh.length + ' webhook rows · ' + push.length + ' push device' + (push.length === 1 ? '' : 's'), 'ok', 'Logged') + '</div>') +
      card('', 'Recent activity', 'Audit log · newest first', '<div class="rows">' + (logs.length ? logs.map(function (g) { var text = String(g.action || g.event || 'Activity').replace(/[_.]/g, ' '); var late = /refund|reject|fail|delete/i.test(text); return row(late ? 'ob-gift' : 'ob-people', text.charAt(0).toUpperCase() + text.slice(1).toLowerCase(), [g.actorName || g.userName ? 'by ' + shortName(g.actorName || g.userName) : null, g.createdAt ? ago(g.createdAt) : null].filter(Boolean).join(' · '), late ? 'late' : 'ok', late ? 'Check' : 'Done', ' data-page-subhead="Audit log"'); }).join('') : quiet('ob-people', 'No activity yet', 'Every owner and staff action lands here')) + '</div>') + '</div>');
  }

  var FIELD_TYPES = ['Short answer', 'Paragraph', 'Choice', 'Date', 'Phone', 'Household member', 'Medical note', 'Payment', 'Proof of payment', 'Consent'];
  function subFormsBuilder() {
    var f = live().forms || {}; var forms = arr(f.forms).filter(function (x) { return !/organi[sz]er/i.test(String(x.ownerType || x.owner_type || x.scope || '')); }); var form = forms[0] || null;
    var fields = form ? (arr(form.rawFields).length ? arr(form.rawFields) : arr(form.schema && form.schema.fields)) : [];
    var TYPE_WORDS = { text: 'Short answer', textarea: 'Paragraph', select: 'Dropdown', radio: 'Multiple choice', checkboxes: 'Checkboxes', grid: 'Grid', scale: 'Linear scale', file: 'File upload', checkbox: 'Consent', number: 'Number', date: 'Date', email: 'Email', phone: 'Phone' };
    var canvasRows = fields.length ? fields.slice(0, 8).map(function (x) { var t = TYPE_WORDS[String(x.type || 'text').toLowerCase()] || 'Short answer'; return '<div><span><b>' + esc(x.label || x.name || 'Field') + '</b><small>' + esc([t + (arr(x.options).length ? ' · ' + arr(x.options).slice(0, 4).join(', ') : '') + (x.type === 'scale' ? ' · 1 to ' + (x.max || 5) : ''), x.required ? 'required' : 'optional', x.showIf && x.showIf.field ? 'shown when ' + x.showIf.field + ' is ' + x.showIf.value : ''].filter(Boolean).join(' · ')) + '</small></span>' + stw(x.required ? 'ok' : 'off', x.required ? 'Required' : 'Optional') + '</div>'; }) : [['Camper', 'Household member · required'], ['Parent phone', 'Phone · required · prefilled from member'], ['Medical notes', 'Medical note · optional · visible to kids lead'], ['Camp fee', 'Payment · full, deposit or proof of payment'], ['Consent', 'Consent · required']].map(function (x) { return '<div class="quiet"><span><b>' + esc(x[0]) + '</b><small>' + esc(x[1]) + '</small></span>' + stw('off', 'Example') + '</div>'; });
    return subwrap('forms:builder', '<div class="nv-grid hy" style="grid-template-columns:.7fr 1.6fr 1fr">' +
      card('', 'Fields', 'Field types · add them in Edit this form', '<div class="rows compact">' + FIELD_TYPES.map(function (t) { return '<div>' + svg(/payment|proof/i.test(t) ? 'ob-coins' : /household/i.test(t) ? 'ob-house' : /phone/i.test(t) ? 'ob-people' : /medical|consent/i.test(t) ? 'ob-cert' : /date/i.test(t) ? 'ob-cal' : 'ob-more') + '<span><b>' + esc(t) + '</b></span></div>'; }).join('') + '</div>') +
      '<section class="card sunset canvas"><h3>' + esc(form ? form.title || form.name : 'Youth camp registration') + '</h3><div class="sub">' + esc(form ? ((/organi[sz]er/i.test(String(form.ownerType || '')) ? 'Organiser form' : 'Church form') + (form.paymentRequired || form.hasPayment ? ' · payments' : '')) : 'Church form · example · start from a template') + '</div><div class="rows">' + canvasRows.join('') + '</div>' + (form ? '<a class="btn block" data-form-edit="' + esc(form.id) + '">Edit this form</a><a class="btn block ghost" data-form-new>Add form</a>' : '<a class="btn block" data-form-new>Start a form</a>') + '</section>' +
      card('', 'Form settings', 'Who, where, money', '<div class="rows">' + (function () { var org = !!(form && /organi[sz]er/i.test(String(form.ownerType || form.owner_type || form.scope || ''))); var pay = !!(form && (form.paymentRequired || form.hasPayment || form.paymentsEnabled || num(form.amount || form.fee))); return row('ob-church', 'Owner', org ? (form.ownerName || form.organiserName || 'Organiser') + ' · organiser form' : (churchName() || 'Church') + ' · church form', 'ok', form ? 'Set' : 'Example') + row('ob-people', 'Links to', 'Member and household · check-in list', 'ok', 'On') + row('ob-coins', 'Payments', pay ? 'Paystack · deposits and POP as set on the form' : 'This form takes no money', pay ? 'ok' : 'off', pay ? 'On' : 'Off'); })() + row('ob-cal', 'Closes', form && form.closesAt ? dayWeek(form.closesAt) + (form.capacity ? ' · ' + form.capacity + ' places' : '') : 'No close date', form && form.closesAt ? 'wait' : 'off', form && form.closesAt ? 'Open' : 'Not set') + (function () { var shared = !!(form && (form.shareUrl || form.publicUrl || form.slug || form.publicPath || form.status === 'PUBLISHED' || form.published)); return row('ob-qr', 'Share', shared ? 'One link and QR · WhatsApp ready' : 'Publish the form to get its link and QR', shared ? 'new' : 'off', shared ? 'Ready' : 'Not yet'); })() + '</div>') + '</div>');
  }

  var SUBVIEWS = { 'people:children': subPeopleChildren, 'giving:cash-giving': subCashGiving, 'giving:transactions': subTransactions, 'giving:payouts': subPayouts, 'giving:expenses': subExpenses, 'giving:assets': subAssets, 'giving:liabilities': subLiabilities, 'giving:payroll': subPayroll, 'giving:budget': subBudget, 'giving:bank-imports': subStatements, 'giving:reports': subReports, 'giving:recurring': subRecurring, 'giving:funds': subFunds, 'giving:pledges': subPledges, 'giving:18a': subSection18a, 'admin:users': subAdminUsers, 'admin:integrations': subAdminIntegrations, 'admin:messaging': subAdminMessaging, 'admin:projects': subProjects, 'admin:church-jobs': subJobs, 'people:follow-ups': subFollowups, 'people:groups': subPeopleGroups, 'life:groups': subLifeGroups, 'life:services': subServices, 'life:check-in': subCheckin, 'life:children': subChildren, 'life:care': subCare, 'life:new-converts': subNewConverts, 'life:prayer': subPrayer, 'life:broadcasts': subBroadcasts, 'life:events': subEvents, 'life:insights': subInsights, 'admin:branding': subBranding, 'admin:subscription': subSubscription, 'admin:support': subSupport, 'forms:builder': subFormsBuilder, 'people:visitors': subVisitors, 'people:households': subHouseholds };
  function actionPageOpen(panel) { var pg = $(':scope > .section-page-generated', panel); return !!(pg && !pg.hidden && pg.getAttribute('data-action-page') === 'true'); }
  function placeSubviews() {
    if (!IS_ADMIN) return;
    $$('.panel').forEach(function (panel) {
      var panelName = panel.getAttribute('data-panel'); var active = $('.section-tabs button.active', panel); var key = active ? sectionKey(active) : '';
      var fn = SUBVIEWS[panelName + ':' + key]; var host = $(':scope > .sunset-subview', panel) || $(':scope > .section-page-generated > .card > .sunset-subview', panel);
      if (!fn) { if (host) host.remove(); panel.classList.remove('sunset-subpage'); return; }
      var html; try { html = fn(); } catch (err) { if (window.console) console.warn('sunset subview', panelName, key, err); return; }
      if (!host || host.getAttribute('data-sub') !== panelName + ':' + key) { var fresh = el(html); if (host) host.replaceWith(fresh); else { var tabs = $(':scope > .section-tabs', panel); if (tabs) panel.insertBefore(fresh, tabs.nextSibling); else panel.insertBefore(fresh, panel.firstChild); } host = fresh; }
      else if (host.getAttribute('data-html') !== html) { var next = el(html); host.replaceWith(next); host = next; }
      if (host.getAttribute('data-html') !== html) host.setAttribute('data-html', html);
      // The beta's section switcher hides every panel child that is not tagged for the active section; tag the
      // sub-view for its own section and un-hide it if a refresh already hid it (cards vanished on Cash giving).
      if (host.getAttribute('data-section-page') !== key) host.setAttribute('data-section-page', key);
      if (host.hidden || host.style.display === 'none') { host.hidden = false; host.style.display = ''; }
      // A record page (a member's profile, an edit form) is about one thing: the cards step aside until Back.
      if (actionPageOpen(panel)) { host.hidden = true; host.style.display = 'none'; if (host.parentNode !== panel) { var tabsA = $(':scope > .section-tabs', panel); if (tabsA) panel.insertBefore(host, tabsA.nextSibling); else panel.insertBefore(host, panel.firstChild); } panel.classList.add('sunset-subpage'); return; }
      // Finance: one anatomy per sub tab — the cards sit inside the beta page, after the head and the figures strip,
      // with the records always visible beneath them.
      { var pageCard = $(':scope > .section-page-generated > .card', panel); if (pageCard) { var anchor = $(':scope > .beta-stat-grid', pageCard) || $(':scope > .page-actions', pageCard) || $(':scope > .page-head', pageCard); var want = anchor ? anchor.nextSibling : pageCard.firstChild; if (host.parentNode !== pageCard || host.previousSibling !== anchor) { if (want !== host) pageCard.insertBefore(host, want); } } }
      panel.classList.add('sunset-subpage');
    });
  }

  /* ---------- placing overviews ---------- */
  var OVERVIEWS = { home: homeOverview, giving: financeOverview, people: peopleOverview, life: lifeOverview, forms: formsOverview, admin: adminOverview };
  var FIRST_SECTION = { giving: 'overview', people: 'members', life: 'attendance', forms: 'overview', admin: 'church-profile' };
  // Other portals: the overview stands in for the landing pill's classic blocks (the panel's page head, and the
  // stat rows the cards replace). Blocks that carry live actions are kept; the portal tags what to hide.
  // Owner, support and sales pages were written as "a white card with a title and a table in it". The church admin's
  // record pages are: a page head on the page itself, then white blocks for filters and for each table — and every
  // rule for tables, row buttons, filters, status words and pagers is written against that anatomy
  // (.section-page-generated). Rather than restate those rules, give these pages the same anatomy once, in place.
  function normalisePortalRecords() {
    if (IS_ADMIN) return;
    $$('.panel').forEach(function (panel) { panel.classList.add('has-sunset'); });
    $$('.panel .card').forEach(function (cardEl) {
      if (cardEl.getAttribute('data-sunset-record') || cardEl.closest('.sunset-overview, [data-sunset-replaced]')) return;
      if (!$(':scope > .beta-table-host, :scope > .page-table-wrap', cardEl)) return;
      var holder = cardEl.parentNode; if (!holder || holder.classList.contains('panel')) return;
      // a row that mixes a table card with a list card keeps its white cards; only table rows change
      if ($$(':scope > .card', holder).some(function (c) { return !$(':scope > .beta-table-host, :scope > .page-table-wrap', c); })) return;
      cardEl.setAttribute('data-sunset-record', '1'); holder.classList.add('section-page-generated');
      var h3 = $(':scope > h3', cardEl);
      if (h3 && !$(':scope > .page-head', cardEl)) {
        var head = el('<div class="page-head"><div></div><div class="page-head-actions"></div></div>'); cardEl.insertBefore(head, cardEl.firstChild);
        head.firstChild.appendChild(h3);
        var note = $(':scope > .sub', cardEl); if (note && note === head.nextElementSibling) { var para = document.createElement('p'); while (note.firstChild) para.appendChild(note.firstChild); if (note.id) para.id = note.id; head.firstChild.appendChild(para); note.remove(); }
        var acts = $(':scope > .page-actions', cardEl); if (acts) { while (acts.firstChild) head.lastChild.appendChild(acts.firstChild); acts.remove(); }
        var expand = $(':scope > .exp', cardEl); if (expand) head.lastChild.appendChild(expand); // "open in full view" keeps working, as the round corner button the cards use
      }
      $$(':scope > .beta-tools', cardEl).forEach(function (tools) { tools.classList.add('inline-action-card'); });
    });
  }
  // Owner/support lists were icon chips (tabler glyph in a tinted square). The admin's cards use illustrated rows;
  // give these lists the same row and pick the illustration from what the glyph meant. Lists are re-filled by their
  // pages, so this runs on every render and only touches items it has not seen.
  var LIST_ILLO = [[/church|building/, 'ob-church'], [/cash|coin|wallet|percentage|businessplan/, 'ob-coins'], [/user|users|address-book|id/, 'ob-profile'], [/file|certificate|check|shield|lock/, 'ob-cert'], [/note|notes|message|mail/, 'ob-statement'], [/phone|bell|alert/, 'ob-bell'], [/calendar|clock|history/, 'ob-cal'], [/chart|globe|world|server|plug/, 'ob-globe'], [/heart|gift/, 'ob-gift']];
  function upgradePortalLists() {
    if (IS_ADMIN) return;
    $$('.lst').forEach(function (list) {
      var items = $$(':scope > .it', list); if (!items.length) return;
      list.classList.add('sunset-rows');
      items.forEach(function (it) {
        if (it.getAttribute('data-sunset-illo')) return; it.setAttribute('data-sunset-illo', '1');
        var chip = $(':scope > .ic', it); var glyph = chip && $('i', chip); if (!chip) return;
        var name = glyph ? String(glyph.className).replace(/\bti\b|ti-/g, ' ').trim() : ''; var illo = 'ob-more';
        for (var i = 0; i < LIST_ILLO.length; i++) { if (LIST_ILLO[i][0].test(name)) { illo = LIST_ILLO[i][1]; break; } }
        chip.innerHTML = svg(illo);
      });
    });
  }
  /* ---------- skeleton pages (founder 2026-11-20: "when apps and portals are loading pages please make sure they are
     using skeleton loading"). Until the first load lands, a tab shows the shape of its cards instead of an empty page
     (owner, support) or a page of zeros (church). Only the first load: a refresh keeps the figures already there. A
     failed load or a signed-out page shows what it showed before, never a skeleton that waits for ever. ---------- */
  var SEEN_LOADED = false;
  function firstLoadPending() {
    if (SEEN_LOADED) return false;
    var l = live();
    if (l.loaded) { SEEN_LOADED = true; return false; }
    return !(l.signedOut || document.body.classList.contains('has-live-errors'));
  }
  var SKEL_ROWS = '<span class="skel-rows"><span class="skel-row"><i class="skel-sq"></i><span class="skel-lines"><i class="skel-l1"></i><i class="skel-l2"></i></span></span><span class="skel-row"><i class="skel-sq"></i><span class="skel-lines"><i class="skel-l1"></i><i class="skel-l2"></i></span></span><span class="skel-row"><i class="skel-sq"></i><span class="skel-lines"><i class="skel-l1"></i><i class="skel-l2"></i></span></span></span>';
  var SKEL_CARD = '<section class="card sunset skel-card"><i class="skel-title"></i><i class="skel-big"></i>' + SKEL_ROWS + '</section>';
  function skeletonOverview(name, sub) {
    return '<div class="sunset-overview' + (sub ? ' sunset-subview' : '') + ' is-loading"' + (name ? ' data-sunset="' + name + '"' : '') + ' aria-busy="true" aria-label="Loading"><div class="nv-grid hy">' + SKEL_CARD + SKEL_CARD + SKEL_CARD + '</div></div>';
  }
  function placePortalOverviews() {
    Object.keys(EXT.overviews).forEach(function (panelName) {
      var panel = $('.panel[data-panel="' + panelName + '"]'); if (!panel) return;
      var html; try { html = EXT.overviews[panelName](); } catch (err) { if (window.console) console.warn('sunset overview', panelName, err); return; }
      if (!html && firstLoadPending()) html = skeletonOverview('', false);
      if (!html) { var stale = $(':scope > .sunset-overview.is-loading', panel); if (stale) stale.remove(); return; }
      var host = $(':scope > .sunset-overview', panel);
      if (!host) {
        host = el(html); var tabs = $(':scope > .section-tabs', panel), hero = $(':scope > .greet.sun', panel);
        var after = tabs || hero; if (after) panel.insertBefore(host, after.nextSibling); else panel.insertBefore(host, panel.firstChild);
        panel.classList.add('has-sunset');
      } else if (host.getAttribute('data-html') !== html) { var fresh = el(html); host.replaceWith(fresh); host = fresh; }
      if (host.getAttribute('data-html') !== html) host.setAttribute('data-html', html);
      var buttons = $$(':scope > .section-tabs button', panel); var active = buttons.filter(function (b) { return b.classList.contains('active'); })[0];
      var show = !buttons.length || !active || active === buttons[0];
      host.hidden = !show; host.style.display = show ? '' : 'none';
      panel.classList.toggle('sunset-landing', !!show);
    });
    // inner pills: a strip of figures (and any cards) at the head of that pill's own page, above its live records
    Object.keys(EXT.subviews || {}).forEach(function (key) {
      var parts = key.split(':'); var page = $('.panel[data-panel="' + parts[0] + '"] > .section-page[data-page="' + parts[1] + '"]'); if (!page) return;
      var html; try { html = EXT.subviews[key](); } catch (err) { if (window.console) console.warn('sunset subview', key, err); return; }
      if (!html && firstLoadPending()) html = skeletonOverview('', true);
      var host = $(':scope > .sunset-subview', page) || $(':scope > .section-page-generated > .card > .sunset-subview', page);
      if (!html) { if (host) host.remove(); return; }
      if (!host) { host = el(html); page.insertBefore(host, page.firstChild); page.parentNode.classList.add('has-sunset'); }
      var recordHead = $(':scope > .section-page-generated > .card > .page-head', page);
      if (recordHead && host.previousElementSibling !== recordHead) { host = (function (n) { recordHead.parentNode.insertBefore(n, recordHead.nextSibling); return n; })(host); }
      else if (host.getAttribute('data-html') !== html) { var fresh = el(html); host.replaceWith(fresh); host = fresh; }
      if (host.getAttribute('data-html') !== html) host.setAttribute('data-html', html);
    });
  }
  function placeOverviews() {
    if (!IS_ADMIN) { placePortalOverviews(); return; }
    Object.keys(OVERVIEWS).forEach(function (panelName) {
      var panel = $('.panel[data-panel="' + panelName + '"]'); if (!panel) return;
      var html; try { html = firstLoadPending() ? skeletonOverview(panelName, false) : OVERVIEWS[panelName](); } catch (err) { if (window.console) console.warn('sunset overview', panelName, err); return; }
      // Only the tab overviews carry data-sunset. Service plans, the calendar and record pages also use the
      // .sunset-overview class for their look; matching the bare class took them for a stray overview and wiped them.
      var hosts = $$(':scope > .sunset-overview[data-sunset]:not(.sunset-subview)', panel).concat($$(':scope > .section-page-generated > .card > .sunset-overview[data-sunset]:not(.sunset-subview)', panel)); var host = hosts[0] || null;
      hosts.slice(1).forEach(function (extra) { extra.remove(); });
      if (!host) {
        host = el(html); var tabs = $('.section-tabs', panel);
        if (tabs) tabs.parentNode.insertBefore(host, tabs.nextSibling); else { var hero = $('[data-beta-hero]', panel); if (hero) hero.parentNode.insertBefore(host, hero.nextSibling); else panel.insertBefore(host, panel.firstChild); }
        panel.classList.add('has-sunset');
        if (panelName === 'home') $$(':scope > .grp, :scope > .row', panel).forEach(function (b) { b.setAttribute('data-sunset-hidden', '1'); });
        else $$(':scope > .grp[data-section-page], :scope > .row[data-section-page]', panel).forEach(function (b) { var pages = String(b.getAttribute('data-section-page') || '').split(/\s+/); if (pages.indexOf(FIRST_SECTION[panelName]) >= 0) b.setAttribute('data-sunset-hidden', '1'); });
      } else if (host.getAttribute('data-html') !== html) {
        var fresh = el(html); host.replaceWith(fresh); host = fresh;
      }
      if (host.getAttribute('data-html') !== html) host.setAttribute('data-html', html);
      var firstKey = FIRST_SECTION[panelName] || 'overview';
      if (panelName !== 'home') { var pageKeys = [firstKey]; var firstBtn = $('.section-tabs button', panel); if (firstBtn && pageKeys.indexOf(sectionKey(firstBtn)) < 0) pageKeys.push(sectionKey(firstBtn)); host.setAttribute('data-section-page', pageKeys.join(' ')); }
      var active = $('.section-tabs button.active', panel); var key = active ? sectionKey(active) : firstKey;
      var show = panelName === 'home' || key === firstKey || key === 'overview' || (active && active === $('.section-tabs button', panel));
      if (panelName !== 'home' && actionPageOpen(panel)) show = false;
      host.hidden = !show; host.style.display = show ? '' : 'none';
      // One anatomy on every tab: when the landing section has a page of its own, the cards sit inside it after the
      // head and the figures, with the records beneath; otherwise (Finance Overview) they stay on the panel.
      if (panelName !== 'home') { var pg = $(':scope > .section-page-generated', panel); var pc = pg && !pg.hidden ? $(':scope > .card', pg) : null; if (show && pc) { var anc = $(':scope > .beta-stat-grid', pc) || $(':scope > .page-actions', pc) || $(':scope > .page-head', pc); var wantAt = anc ? anc.nextSibling : pc.firstChild; if (host.parentNode !== pc || host.previousSibling !== anc) { if (wantAt !== host) pc.insertBefore(host, wantAt); } } else if (host.parentNode !== panel) { var tabs2 = $(':scope > .section-tabs', panel); panel.insertBefore(host, tabs2 ? tabs2.nextSibling : panel.firstChild); } }
      if (panelName !== 'home') { panel.classList.toggle('sunset-landing', !!show); var lastKey = panel.getAttribute('data-sunset-key'); if (lastKey !== key) { panel.setAttribute('data-sunset-key', key); panel.classList.remove('sunset-records'); } }
    });
  }

  /* ---------- status words on beta rows (kept) ---------- */
  var WORDS = { 'paid': 'Received', 'confirmed': 'Received', 'cleared': 'Received', 'settled': 'Received', 'completed': 'Received', 'success': 'Received', 'successful': 'Received', 'pending': 'On its way', 'awaiting': 'On its way', 'processing': 'On its way', 'awaiting bank': 'On its way', 'awaiting review': 'On its way', 'recorded': 'Recorded', 'prepared': 'Prepared', 'verified': 'Counted', 'failed': "Didn't go through", 'rejected': "Didn't go through", 'abandoned': "Didn't go through", 'cancelled': "Didn't go through", 'declined': "Didn't go through", 'needs approval': 'Needs you', 'needs review': 'Needs you', 'flagged': 'Needs you' };
  function reword(node) {
    if (!node || node.getAttribute('data-sunset-word')) return;
    var text = ''; node.childNodes.forEach(function (n) { if (n.nodeType === 3) text += n.nodeValue; });
    var key = text.trim().toLowerCase();
    if (WORDS[key]) { node.childNodes.forEach(function (n) { if (n.nodeType === 3) n.nodeValue = ''; }); node.appendChild(document.createTextNode(WORDS[key])); if (WORDS[key] === 'Needs you' || WORDS[key] === "Didn't go through") { node.classList.remove('ok'); node.classList.add('bad'); } if (WORDS[key] === 'On its way' || WORDS[key] === 'Recorded' || WORDS[key] === 'Prepared') { node.classList.remove('ok'); node.classList.remove('bad'); node.classList.add('warn'); } }
    // a reworded table status keeps its meaning in colour too ("Confirmed" became a grey "Received" otherwise)
    if (WORDS[key] && node.classList.contains('beta-row-status')) { var tone = { 'Received': 'is-positive', 'Counted': 'is-positive', 'On its way': 'is-attention', 'Recorded': 'is-attention', 'Prepared': 'is-attention', "Didn't go through": 'is-negative', 'Needs you': 'is-negative' }[WORDS[key]]; if (tone && !/is-(positive|attention|negative)/.test(node.className)) node.classList.add(tone); }
    node.setAttribute('data-sunset-word', '1');
  }
  function rewordAll(root) { $$('.st, .beta-row-status', root).forEach(reword); }
  function markFailures() {
    $$('.empty-state:not(.sunset)').forEach(function (es) { var b = es.querySelector('b'); var failed = b && /couldn't load|could not load/i.test(b.textContent || ''); es.classList.toggle('failed', !!failed); });
    var foot = document.getElementById('betaLiveStatus'); if (foot) foot.classList.toggle('failbar', document.body.classList.contains('has-live-errors'));
  }

  /* ---------- Record giving: the beta's action page on Finance. A tab switch reloads live data and re-renders the
     section, which wipes the form, so the form opens once that render has happened and without a second jump. ---------- */
  function openRecordGiving() {
    var run = function () {
      var qa = $('.panel[data-panel="home"] .qa'); var fallback = $('[data-action="recordGiving"]');
      if (!qa) { if (fallback) fallback.click(); return; }
      var tmp = document.createElement('button'); tmp.type = 'button'; tmp.setAttribute('data-jump-tab', ''); tmp.setAttribute('data-jump-action', 'recordGiving'); tmp.textContent = 'Record giving'; tmp.hidden = true;
      qa.appendChild(tmp); tmp.click(); tmp.remove();
    };
    var done = false;
    var onLive = function () { if (done) return; done = true; document.removeEventListener('beta:live-rendered', onLive); window.setTimeout(run, 80); };
    document.addEventListener('beta:live-rendered', onLive);
    goTab('giving');
    window.setTimeout(function () { if (!done) { done = true; document.removeEventListener('beta:live-rendered', onLive); run(); } }, 3500);
  }

  /* ---------- period chip (7 – 13 Sept 2026 ▾): this week, last week, this month, last month, or a custom range.
     It labels the hero and drives the Finance › Transactions filters. ---------- */
  var PERIOD = null;
  function isoLocal(d) { return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function rangeLabel(from, to) { var a = dt(from), b = dt(to); if (!a || !b) return ''; var sm = a.toLocaleDateString('en-ZA', { month: 'short' }), em = b.toLocaleDateString('en-ZA', { month: 'short' }); return a.getDate() + (sm === em ? '' : ' ' + sm) + ' – ' + b.getDate() + ' ' + em + ' ' + b.getFullYear(); }
  function periodPreset(key) {
    var now = new Date(); var s = new Date(now), e = new Date(now);
    if (key === 'week' || key === 'lastweek') { s.setDate(s.getDate() - ((s.getDay() + 6) % 7)); if (key === 'lastweek') s.setDate(s.getDate() - 7); e = new Date(s); e.setDate(s.getDate() + 6); }
    else if (key === 'month') { s = new Date(now.getFullYear(), now.getMonth(), 1); e = new Date(now.getFullYear(), now.getMonth() + 1, 0); }
    else if (key === 'lastmonth') { s = new Date(now.getFullYear(), now.getMonth() - 1, 1); e = new Date(now.getFullYear(), now.getMonth(), 0); }
    return { from: isoLocal(s), to: isoLocal(e), key: key };
  }
  function setPeriod(p) {
    PERIOD = p && p.from && p.to ? { from: p.from, to: p.to, key: p.key || 'custom', label: rangeLabel(p.from, p.to) } : null;
    var lab = $('.nv-top [data-week-label]'); if (lab) lab.textContent = PERIOD ? PERIOD.label : weekRange(new Date());
    window.BETA_PERIOD = PERIOD;
    applyPeriodToTransactions(); loadCalendar(); placeHeroes(); placeOverviews();
    if (window.BetaCalendar && window.BetaCalendar.setPeriod) window.BetaCalendar.setPeriod(PERIOD);
  }
  /* The filters form is rebuilt on every load, so the guard cannot live on the element: compare the values the
     form already carries (the beta fills them from its own state) and only press Apply when they differ.
     A stamp of the last applied period stops a second press while a load is still in flight. */
  var periodApplied = '';
  function applyPeriodToTransactions() {
    var form = $('.panel[data-panel="giving"] form[aria-label="Transaction filters"]'); if (!form) return;
    var inputs = $$('input[type="date"]', form); if (inputs.length < 2) return;
    var wantFrom = PERIOD ? PERIOD.from : '', wantTo = PERIOD ? PERIOD.to : '';
    var stamp = wantFrom + '|' + wantTo;
    if (inputs[0].value === wantFrom && inputs[1].value === wantTo) { periodApplied = stamp; return; }
    if (periodApplied === stamp) return;
    periodApplied = stamp;
    inputs[0].value = wantFrom; inputs[1].value = wantTo;
    var apply = $$('button', form).filter(function (b) { return /apply/i.test(b.textContent); })[0]; if (apply) apply.click();
  }
  function periodGifts() { var rows = arr(live().recent); if (!PERIOD) return null; return rows.filter(function (t) { var d = isoDay(t.createdAt || t.paidAt); return d >= PERIOD.from && d <= PERIOD.to; }).length; }
  function openWeekMenu() {
    closeWeekMenu();
    var chip = $('.nv-top [data-week]'); if (!chip) return;
    var cur = PERIOD ? PERIOD.key : 'week';
    var opts = [['week', 'This week', weekRange(new Date())], ['lastweek', 'Last week', rangeLabel(periodPreset('lastweek').from, periodPreset('lastweek').to)], ['month', 'This month', monthName() + ' ' + new Date().getFullYear()], ['lastmonth', 'Last month', rangeLabel(periodPreset('lastmonth').from, periodPreset('lastmonth').to)]];
    var menu = el('<div class="week-menu" role="menu"><div class="rows">' + opts.map(function (o) { return '<div class="' + (o[0] === cur ? 'on' : '') + '" data-period="' + o[0] + '">' + svg('ob-cal') + '<span><b>' + esc(o[1]) + '</b><small>' + esc(o[2]) + '</small></span>' + (o[0] === cur ? stw('ok', 'Showing') : '') + '</div>'; }).join('') + '</div>' +
      '<div class="custom"><label class="fld half"><span>From</span><input type="date" name="from" value="' + esc(PERIOD ? PERIOD.from : periodPreset('week').from) + '"></label><label class="fld half"><span>To</span><input type="date" name="to" value="' + esc(PERIOD ? PERIOD.to : periodPreset('week').to) + '"></label><button type="button" class="chip dark" data-period-apply>Show this range</button></div></div>');
    var r = chip.getBoundingClientRect(); menu.style.top = (r.bottom + 8) + 'px'; menu.style.left = Math.max(12, r.right - 340) + 'px';
    document.body.appendChild(menu);
    menu.addEventListener('click', function (e) {
      var o = e.target.closest('[data-period]'); if (o) { setPeriod(periodPreset(o.getAttribute('data-period'))); closeWeekMenu(); return; }
      if (e.target.closest('[data-period-apply]')) { var f = $('input[name="from"]', menu).value, t = $('input[name="to"]', menu).value; if (f && t && f <= t) { setPeriod({ from: f, to: t, key: 'custom' }); closeWeekMenu(); } }
    });
    window.setTimeout(function () { document.addEventListener('click', onDocClickWeek, true); }, 0);
  }
  /* Search results draw the illustration set instead of grey line icons. The beta renders the list; this
     decorates each row as it appears (title words first, then the line icon it chose). */
  function paletteIllo(row) {
    var t = String((row.querySelector('b') || {}).textContent || '').toLowerCase();
    var icon = String((row.querySelector('.ic i') || {}).className || '');
    if (/statement|import/.test(t) || /file-import/.test(icon)) return 'ob-statement';
    if (/cash|deposit|payout|fund|wallet/.test(t) || /cash|wallet|tags/.test(icon)) return 'ob-coins';
    if (/giving|gift|tithe|offering/.test(t) || /heart-handshake/.test(icon)) return 'ob-gift';
    if (/qr/.test(t) || /qrcode/.test(icon)) return 'ob-qr';
    if (/attendance|service|check-in|sunday/.test(t) || /building-church|calendar-check/.test(icon)) return 'ob-church';
    if (/prayer/.test(t)) return 'ob-pray';
    if (/child|kids/.test(t)) return 'ob-child';
    if (/household|family|help/.test(t)) return 'ob-house';
    if (/event|camp|trip/.test(t) || /calendar-event/.test(icon)) return 'ob-tent';
    if (/calendar/.test(t)) return 'ob-cal';
    if (/member|people|visitor|volunteer|group|staff|user/.test(t) || /user|users/.test(icon)) return 'ob-people';
    if (/report|18a|certificate|form/.test(t) || /report|file-certificate/.test(icon)) return 'ob-cert';
    if (/broadcast|message|whatsapp|send/.test(t) || /send/.test(icon)) return 'ob-bell';
    if (/church|profile|branding/.test(t) || /building/.test(icon)) return 'ob-church';
    return 'ob-more';
  }
  function decoratePalette() {
    var list = document.getElementById('commandPaletteList'); if (!list) return;
    $$('.command-result', list).forEach(function (row) {
      if (row.getAttribute('data-sunset-illo')) return;
      var ic = row.querySelector('.ic'); if (!ic) return;
      var id = paletteIllo(row); ic.innerHTML = svg(id); row.setAttribute('data-sunset-illo', id);
    });
  }
  (function watchPalette() {
    var list = document.getElementById('commandPaletteList'); if (!list) { window.setTimeout(watchPalette, 500); return; }
    new MutationObserver(decoratePalette).observe(list, { childList: true }); decoratePalette();
  })();
  function onDocClickWeek(e) { if (e.target.closest('.week-menu') || e.target.closest('[data-week]')) return; closeWeekMenu(); }
  function closeWeekMenu() { var m = $('.week-menu'); if (m) m.remove(); document.removeEventListener('click', onDocClickWeek, true); }

  /* ---------- Church Life sub-nav: the lock's pills; every other beta page becomes a page pill inside its group ---------- */
  var LIFE_GROUPS = [
    ['attendance', 'Attendance', []],
    ['services', 'Services', [['services', 'Services'], ['calendar', 'Calendar'], ['events', 'Events'], ['broadcasts', 'Broadcasts'], ['planning', 'Service plans'], ['testimonies', 'Testimonies'], ['pastor-diary', 'Pastor diaries'], ['facilities', 'Rooms and equipment']]],
    ['check-in', 'Check-in', []],
    ['children', 'Children', [['children', 'Children'], ['safety', 'Child safety']]],
    ['care', 'Care', [['care', 'Care'], ['new-converts', 'New converts'], ['prayer', 'Prayer'], ['insights', 'Follow-ups']]],
    ['groups', 'Groups', []],
    ['pass-it-on', 'Pass it on', []],
    ['volunteers', 'Serving', [['volunteers', 'Serving'], ['availability', 'Volunteer coordination'], ['committees', 'Committees and boards']]]
  ];
  function lifeGroupOf(key) { for (var i = 0; i < LIFE_GROUPS.length; i++) { var g = LIFE_GROUPS[i]; if (g[0] === key) return g; for (var j = 0; j < g[2].length; j++) if (g[2][j][0] === key) return g; } return null; }
  function placeSubnav() {
    $$('.panel').forEach(function (panel) { var hero = $(':scope > .greet.sun', panel), tabs = $(':scope > .section-tabs', panel); if (hero && tabs && hero.nextElementSibling !== tabs) panel.insertBefore(tabs, hero.nextSibling); });
  }
  function syncLifeNav() {
    if (!IS_ADMIN) return;
    var panel = $('.panel[data-panel="life"]'); if (!panel) return;
    var tabs = $('.section-tabs', panel); if (!tabs) return;
    var buttons = $$('button', tabs);
    var active = $('button.active', tabs); var key = active ? sectionKey(active) : 'attendance';
    var group = lifeGroupOf(key) || LIFE_GROUPS[0];
    buttons.forEach(function (b) {
      var k = sectionKey(b); var primary = LIFE_GROUPS.some(function (g) { return g[0] === k; });
      b.classList.toggle('sunset-sub', !primary);
      b.classList.toggle('sunset-on', primary && k === group[0]);
      if (k === 'volunteers') { var lab = $('.qa-label', b); if (lab && lab.textContent.trim() !== 'Serving') lab.textContent = 'Serving'; }
    });
    panel.classList.toggle('sunset-landing', key === 'attendance');
    // Church Life on Starter (2026-11-10): one quiet card under the pills says what Growth adds (the hidden pills)
    var starter = !!((live().portalAccess || {}).churchOperations || {}).starter;
    // wrapped: beta-guide.js treats a direct .beta-guide child of the panel as its own guide card
    var growthCard = $(':scope > .starter-growth', panel);
    if (starter && !growthCard) {
      var gc = el('<div class="starter-growth"><section class="card beta-guide" aria-label="On Churpay Growth">' + svg('il-growth') + '<div class="bg-body"><b>On Churpay Growth</b><p>Children\'s check-in, care follow-ups, groups, serving rosters, events, testimonies and broadcasts come with Churpay Growth. Start a 30-day trial from Subscription.</p></div><div class="bg-actions"><a class="btn primary"' + jump('requestSubscription', 'admin', 'Subscription') + '>Subscription</a></div></section></div>');
      tabs.parentNode.insertBefore(gc, tabs.nextSibling);
    } else if (!starter && growthCard) growthCard.remove();
    // the portal hides panel children it does not know when it switches pages; show the card on the landing only
    var gw = $(':scope > .starter-growth', panel);
    if (gw) { var showGw = starter && key === 'attendance'; gw.hidden = !showGw; gw.style.display = showGw ? '' : 'none'; }
    if (panel.getAttribute('data-sunset-life-key') !== key) { panel.setAttribute('data-sunset-life-key', key); if (key !== 'attendance') panel.classList.remove('sunset-records'); }
    var page = $(':scope > .section-page-generated', panel);
    var old = $('.page-pills', panel);
    // Only pages this viewer may open: a hidden section button means the role or plan cannot have it (a secretary
    // sees Calendar and Pastor diaries, not the rest of Services).
    var allowedKeys = {}; buttons.forEach(function (b) { if (!b.hidden) allowedKeys[sectionKey(b)] = 1; });
    var pagesShown = group[2].filter(function (p) { return allowedKeys[p[0]] || p[0] === key; });
    if (pagesShown.length > 1 && page) {
      var html = '<div class="page-pills" data-life-group="' + group[0] + '">' + pagesShown.map(function (p) { return '<button type="button" class="page-pill' + (p[0] === key ? ' on' : '') + '" data-life-page="' + p[0] + '">' + esc(p[1]) + '</button>'; }).join('') + '</div>';
      // new look: the sub-page pills are the soft bottom row of the page's header card, right under the page pills
      if (!old || old.getAttribute('data-html') !== html || old.previousElementSibling !== tabs) { var node = el(html); node.setAttribute('data-html', html); if (old) old.remove(); tabs.parentNode.insertBefore(node, tabs.nextSibling); }
    } else if (old) old.remove();
  }
  /* Finance areas. The pill that stays visible for a group is its first page the viewer may open, so a role or plan
     that hides Expenses still gets a Books pill. Pill text is never rewritten: beta finds sections by that text, so
     the area name is drawn over it with CSS (data-group-label on the label span). */
  var FIN_GROUPS = [
    ['overview', 'Overview', []],
    ['transactions', 'Transactions', [['transactions', 'Transactions'], ['pledges', 'Pledges'], ['18a', '18A certificates']]],
    ['cash-giving', 'Cash giving', []],
    ['recurring', 'Recurring', []],
    ['funds', 'Funds', []],
    ['payouts', 'Payouts', []],
    ['purchase', 'Purchase', []],
    ['gear', 'Sound and camera', []],
    ['books', 'Books', [['expenses', 'Expenses'], ['assets', 'Assets'], ['liabilities', 'Liabilities'], ['budget', 'Budget'], ['payroll', 'Payroll'], ['bank-imports', 'Bank imports']]],
    ['reports', 'Reports', []]
  ];
  function finPagesOf(g) { return g[2].length ? g[2] : [[g[0], g[1]]]; }
  function finGroupOf(key) { for (var i = 0; i < FIN_GROUPS.length; i++) { var pages = finPagesOf(FIN_GROUPS[i]); for (var j = 0; j < pages.length; j++) if (pages[j][0] === key) return FIN_GROUPS[i]; } return null; }
  function finButton(key) { var panel = $('.panel[data-panel="giving"]'); return panel ? $$('.section-tabs button', panel).filter(function (b) { return sectionKey(b) === key; })[0] : null; }
  function finOpen(b) { return b && !b.hidden && b.getAttribute('aria-hidden') !== 'true'; }
  function syncFinanceNav() {
    if (!IS_ADMIN) return;
    var panel = $('.panel[data-panel="giving"]'); if (!panel) return;
    var tabs = $('.section-tabs', panel); if (!tabs) return;
    var active = $('button.active', tabs); var key = active ? sectionKey(active) : 'overview';
    var current = finGroupOf(key);
    var grouped = {};
    FIN_GROUPS.forEach(function (g) {
      var open = finPagesOf(g).filter(function (p) { return finOpen(finButton(p[0])); });
      var face = open.length ? open[0][0] : null;
      finPagesOf(g).forEach(function (p) {
        var b = finButton(p[0]); if (!b) return; grouped[p[0]] = true;
        var isFace = p[0] === face; var lab = $('.qa-label', b);
        b.classList.toggle('sunset-sub', !isFace);
        b.classList.toggle('sunset-on', isFace && current === g);
        if (lab) { if (isFace && g[1] !== p[1] && g[2].length) lab.setAttribute('data-group-label', g[1]); else lab.removeAttribute('data-group-label'); }
      });
    });
    $$('button', tabs).forEach(function (b) { if (!grouped[sectionKey(b)]) { b.classList.remove('sunset-sub'); } });
    var page = $(':scope > .section-page-generated', panel); var old = $(':scope > .section-page-generated > .page-pills[data-fin-group]', panel) || $('.page-pills[data-fin-group]', panel);
    var pages = current ? current[2].filter(function (p) { return finOpen(finButton(p[0])); }) : [];
    if (current && pages.length > 1 && page && !page.hidden && page.getAttribute('data-action-page') !== 'true') {
      var html = '<div class="page-pills" data-fin-group="' + current[0] + '">' + pages.map(function (p) { return '<button type="button" class="page-pill' + (p[0] === key ? ' on' : '') + '" data-fin-page="' + p[0] + '">' + esc(p[1]) + '</button>'; }).join('') + '</div>';
      if (!old || old.getAttribute('data-html') !== html || old.previousElementSibling !== tabs) { var node = el(html); node.setAttribute('data-html', html); if (old) old.remove(); tabs.parentNode.insertBefore(node, tabs.nextSibling); }
    } else if (old) old.remove();
  }
  function lifeButton(key) { var panel = $('.panel[data-panel="life"]'); return panel ? $$('.section-tabs button', panel).filter(function (b) { return sectionKey(b) === key; })[0] : null; }

  /* ---------- boot ---------- */
  // No explanation lines under card titles, in every portal (founder 2026-11-11: "Needs someone before Sunday or
  // before money moves — these explanations in portals remove them everywhere"). A card's line under its title stays
  // only when it carries a figure (a count, an amount, a date: "2 waiting", "R3 593 · 17 Sept"); a sentence that
  // explains the card is not shown. Cards are drawn and redrawn by many pages, so this runs on every change.
  (function () {
    var SEL = '.card > .sub, .card > h3 + p.sub, .page-subhead > p, .inline-action-card > h4 + p';
    var queued = false;
    function sweep() {
      queued = false;
      var list = document.querySelectorAll(SEL);
      for (var i = 0; i < list.length; i += 1) {
        var el = list[i]; var explain = !/\d/.test(el.textContent || '');
        if (el.classList.contains('sub-explain') !== explain) el.classList.toggle('sub-explain', explain);
      }
      // owner side: a row's button with words is the plain row pill, words only (founder 2026-11-12, Board's
      // 'Set target' with a target mark: "these buttons are not ours"); a button that is only a mark keeps it
      if (!IS_ADMIN) {
        var rb = document.querySelectorAll('.panel :is(td,.row-acts,.row-end,.sales-crm-row-btns,.sales-crm-row-actions,.beta-row-actions,.page-table-actions) :is(button,a.btn):not(.rp-txt), .panel .btn:not(.rp-txt):not(.chip):not(.page-pill):not(.ic-go)'); // a page's own buttons too: words only, as on the header card
        // only words you can see count: a round icon button (call, WhatsApp) carries its word in a hidden label for
        // screen readers and keeps its mark (founder 2026-11-12: "why did you remove icons in those round buttons")
        var seen = function (b) { return Array.prototype.some.call(b.childNodes, function (n) { if (n.nodeType === 3) return !!n.textContent.trim(); if (n.nodeType !== 1 || n.tagName === 'I') return false; return n.getClientRects().length > 0 && !!(n.textContent || '').trim(); }); };
        for (var j = 0; j < rb.length; j += 1) { if (rb[j].querySelector('i') && !rb[j].classList.contains('sales-crm-ic') && seen(rb[j])) rb[j].classList.add('rp-txt'); }
      }
    }
    function later() { if (queued) return; queued = true; (window.requestAnimationFrame || setTimeout)(sweep); }
    try { new MutationObserver(later).observe(document.documentElement, { childList: true, subtree: true, characterData: true }); } catch (_e) {}
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', later); else later();
  })();

  window.BetaSunsetKit = {
    esc: esc, num: num, first: first, arr: arr, live: live, money: money, money2: money2, pct: pct, initials: initials, shortName: shortName,
    dt: dt, dayShort: dayShort, dayWeek: dayWeek, hhmm: hhmm, ago: ago, monthName: monthName, daysUntil: function (v) { return daysUntil(v); },
    svg: svg, stw: stw, bricks: bricks, row: row, card: card, tbl: function (c, r, e) { return tbl(c, r, e); }, go: function (p, sct) { return go(p, sct); },
    register: function (ext) { Object.keys(ext || {}).forEach(function (k) { EXT[k] = ext[k]; }); try { renderAll(); } catch (err) { if (window.console) console.warn('sunset register', err); } }
  };
  /* Table photos: a project without a photo (or one that fails to load) shows its illustration instead of a dashed box. */
  function dressTables() {
    $$('.panel.has-sunset .beta-app-list .project-thumb').forEach(function (th) {
      if (th.getAttribute('data-dressed')) return;
      var tr = th.closest('tr'); var title = tr && tr.cells && tr.cells[1] ? tr.cells[1].textContent : '';
      var swap = function () { if (th.getAttribute('data-dressed') === 'illo') return; th.setAttribute('data-dressed', 'illo'); th.classList.add('is-missing'); th.innerHTML = svg(projectIllo({ title: title })); };
      var img = th.querySelector('img');
      if (th.classList.contains('is-missing') || !img) { swap(); return; }
      th.setAttribute('data-dressed', 'img');
      if (img.complete && img.naturalWidth === 0) swap(); else img.addEventListener('error', swap, { once: true });
    });
  }
  /* The demos put a page's own buttons in its header card. The owner, reps', team and support pages draw them in a
     row at the top of the page; the header shows a button for each that presses the real one (nothing is moved, so
     every handler keeps working — founder 2026-11-11: what works must keep working), and the row is tucked away.
     Rows with more than three buttons stay where they are. */
  function dockActions() {
    $$('.panel[data-panel]').forEach(function (panel) {
      var hero = $(':scope > .greet.sun.page-hd-card', panel); var hd = hero && $('.page-hd', hero); if (!hd) return;
      // church portal (founder 2026-11-11, portal demo: "Start a count" on the header card): the open page's own
      // button row (Record giving, Approve pending cash...) moves onto the header card too
      if (IS_ADMIN) {
        var oldA = $(':scope > .hd-acts', hd);
        var findRowA = function () {
          var r = $$('.section-page-generated > .card > .page-actions:not(.directory-pager):not(.beta-table-foot)', panel).filter(function (r) { var sec = r.closest('.section-page-generated'); return sec && sec.offsetParent !== null && !sec.hidden; })[0];
          // an overview page keeps its buttons in a loose row above its figures; they go on the header card as well, so
          // every page has its buttons in the same place (founder 2026-11-16: the blocks were not consistent)
          if (!r) r = $$(':scope > .sunset-overview > .sunset-page-head > .acts', panel).filter(function (r2) { var ov = r2.closest('.sunset-overview'); return ov && !ov.hidden && ov.offsetParent !== null; })[0];
          return r;
        };
        var rowA = findRowA();
        // An overview is drawn again whenever its figures arrive, which replaces its buttons. The header's button then
        // held the old one, which is no longer on the page, so pressing it did nothing (founder 2026-11-20 check of every
        // flow: Finance, Overview, Record giving). It now presses whichever button with that name is on the page now.
        var pressA = function (b) {
          var target = b;
          if (!target.isConnected) { var r = findRowA(); var name = b.textContent.trim(); target = r ? $$('button, a.btn, a.chip', r).filter(function (x) { return !x.hidden && x.textContent.trim() === name; })[0] : null; }
          if (target) target.click();
        };
        if (!rowA) { if (oldA) oldA.parentNode.removeChild(oldA); return; }
        var btnsA = $$('button, a.btn, a.chip', rowA).filter(function (b) { return !b.hidden && b.textContent.trim(); });
        if (!btnsA.length) { if (oldA) oldA.parentNode.removeChild(oldA); rowA.classList.remove('hd-docked'); return; }
        var sigA = btnsA.map(function (b) { return (b.classList.contains('primary') ? '*' : '') + b.textContent.trim(); }).join('|');
        rowA.classList.add('hd-docked');
        if (oldA && oldA.getAttribute('data-sig') === sigA) return;
        if (oldA) oldA.parentNode.removeChild(oldA);
        var boxA = document.createElement('div'); boxA.className = 'hd-acts'; boxA.setAttribute('data-sig', sigA);
        // more than three: the main one (and the next) on the card, every other one under More, as the demo keeps one
        // or two buttons on a page's header
        var mainA = btnsA.filter(function (b) { return b.classList.contains('primary'); }).concat(btnsA.filter(function (b) { return !b.classList.contains('primary'); }));
        var shownA = btnsA.length > 3 ? mainA.slice(0, 2) : btnsA;
        var restA = btnsA.length > 3 ? mainA.slice(2) : [];
        shownA.forEach(function (b) {
          var x = document.createElement('button'); x.type = 'button'; x.className = 'btn ' + (b.classList.contains('primary') ? 'solid' : 'ghost');
          x.textContent = b.textContent.trim(); x.addEventListener('click', function () { pressA(b); }); boxA.appendChild(x);
        });
        if (restA.length) {
          var more = document.createElement('div'); more.className = 'hd-more';
          var mBtn = document.createElement('button'); mBtn.type = 'button'; mBtn.className = 'btn ghost'; mBtn.textContent = 'More'; mBtn.setAttribute('aria-expanded', 'false'); mBtn.setAttribute('aria-haspopup', 'true');
          var menu = document.createElement('div'); menu.className = 'hd-more-menu'; menu.hidden = true; menu.setAttribute('role', 'menu');
          restA.forEach(function (b) {
            var it = document.createElement('button'); it.type = 'button'; it.setAttribute('role', 'menuitem'); it.textContent = b.textContent.trim();
            it.addEventListener('click', function () { menu.hidden = true; mBtn.setAttribute('aria-expanded', 'false'); pressA(b); }); menu.appendChild(it);
          });
          mBtn.addEventListener('click', function (ev) { ev.stopPropagation(); var open = menu.hidden; menu.hidden = !open; mBtn.setAttribute('aria-expanded', open ? 'true' : 'false'); });
          document.addEventListener('click', function (ev) { if (!more.contains(ev.target)) { menu.hidden = true; mBtn.setAttribute('aria-expanded', 'false'); } });
          more.addEventListener('keydown', function (ev) { if (ev.key === 'Escape') { menu.hidden = true; mBtn.setAttribute('aria-expanded', 'false'); mBtn.focus(); } });
          more.appendChild(mBtn); more.appendChild(menu); boxA.appendChild(more);
        }
        hd.appendChild(boxA);
        return;
      }
      // the open page's own row only (founder 2026-11-11, owner demo: each page its own button; before, the first row
      // anywhere in the tab showed on every page, e.g. Card giving's 'Switch a church on' on Payouts)
      var page = $(':scope > .section-page.active', panel); var scope = page || panel;
      var rowEl = page
        ? ($(':scope > .page-head.lock-head .page-head-actions', page) || $(':scope > * > .page-head.lock-head .page-head-actions', page) || $(':scope > .lock > .page-head.lock-head .page-head-actions', page) || $(':scope > * > .lock > .page-head.lock-head .page-head-actions', page) || $(':scope > .fin-actions:first-child', page) || $(':scope > * > .fin-actions:first-child', page) || $(':scope > .row > .card > .page-head > .page-head-actions', page) || $(':scope > .row > .card > .page-actions:not(.directory-pager)', page) || $(':scope > * > section.card.sunset > .fin-actions:not(.lock-actions)', page))
        : ($(':scope > .page-head.lock-head .page-head-actions', scope) || $(':scope > * > .page-head.lock-head .page-head-actions', scope) || $(':scope > * > .fin-actions:first-child', scope) || $(':scope > * > .lock > .page-head.lock-head .page-head-actions', scope));
      var old = $(':scope > .hd-acts', hd);
      if (!rowEl) { if (old) old.remove(); return; }
      var btns = $$('button, a.btn', rowEl).filter(function (b) { return !b.hidden && !b.classList.contains('page-pill') && b.textContent.trim(); });
      if (!btns.length) { if (old) old.remove(); rowEl.classList.remove('hd-docked'); return; }
      var sig = btns.map(function (b) { return (b.classList.contains('primary') ? '*' : '') + b.textContent.trim(); }).join('|');
      rowEl.classList.add('hd-docked');
      if (old && old.getAttribute('data-sig') === sig) return;
      if (old) old.remove();
      var box = document.createElement('div'); box.className = 'hd-acts'; box.setAttribute('data-sig', sig);
      // more than three (owner Finance: Add a cost, Our subscriptions, Money in, Import bank statement, Bank balance):
      // two on the card and the rest under More, as in the church portal (founder 2026-11-11: owner portal check)
      var mainO = btns.filter(function (b) { return b.classList.contains('primary'); }).concat(btns.filter(function (b) { return !b.classList.contains('primary'); }));
      var shownO = btns.length > 3 ? mainO.slice(0, 2) : btns;
      var restO = btns.length > 3 ? mainO.slice(2) : [];
      shownO.forEach(function (b) {
        var x = document.createElement('button'); x.type = 'button'; x.className = 'btn ' + (b.classList.contains('primary') ? 'solid' : 'ghost');
        x.textContent = b.textContent.trim(); x.addEventListener('click', function () { b.click(); }); box.appendChild(x);
      });
      if (restO.length) {
        var moreO = document.createElement('div'); moreO.className = 'hd-more';
        var mBtnO = document.createElement('button'); mBtnO.type = 'button'; mBtnO.className = 'btn ghost'; mBtnO.textContent = 'More'; mBtnO.setAttribute('aria-expanded', 'false'); mBtnO.setAttribute('aria-haspopup', 'true');
        var menuO = document.createElement('div'); menuO.className = 'hd-more-menu'; menuO.hidden = true; menuO.setAttribute('role', 'menu');
        restO.forEach(function (b) {
          var it = document.createElement('button'); it.type = 'button'; it.setAttribute('role', 'menuitem'); it.textContent = b.textContent.trim();
          it.addEventListener('click', function () { menuO.hidden = true; mBtnO.setAttribute('aria-expanded', 'false'); b.click(); }); menuO.appendChild(it);
        });
        mBtnO.addEventListener('click', function (ev) { ev.stopPropagation(); var open = menuO.hidden; menuO.hidden = !open; mBtnO.setAttribute('aria-expanded', open ? 'true' : 'false'); });
        document.addEventListener('click', function (ev) { if (!moreO.contains(ev.target)) { menuO.hidden = true; mBtnO.setAttribute('aria-expanded', 'false'); } });
        moreO.addEventListener('keydown', function (ev) { if (ev.key === 'Escape') { menuO.hidden = true; mBtnO.setAttribute('aria-expanded', 'false'); mBtnO.focus(); } });
        moreO.appendChild(mBtnO); moreO.appendChild(menuO); box.appendChild(moreO);
      }
      hd.appendChild(box);
    });
  }
  /* A block shows three lines (founder 2026-11-21, on Finance, Transactions: "can these block show only 3 lines instead
     of be long"). A block with more keeps the rest one press away under "Show all", so no line and no button on a line
     is lost; pressing it again folds the block back. Which blocks are open is remembered while the page is open. */
  var ROWS_SHOWN = 3, rowsOpen = {};
  function capRows() {
    if (!IS_ADMIN) return;
    $$('.panel .card > .rows').forEach(function (rows) {
      if (rows.closest('.cal-month')) return;
      var lines = [].filter.call(rows.children, function (el) { return el.tagName === 'DIV'; });
      var card = rows.closest('.card'); var next = rows.nextElementSibling; var old = next && next.classList.contains('rows-more') ? next : null;
      var setClass = function (el, name, on) { if (el.classList.contains(name) !== !!on) el.classList[on ? 'add' : 'remove'](name); };
      if (lines.length <= ROWS_SHOWN) { if (old) old.parentNode.removeChild(old); setClass(rows, 'is-capped', false); lines.forEach(function (el) { setClass(el, 'is-extra', false); }); return; }
      var panel = rows.closest('.panel'); var title = card && $(':scope > h3', card);
      var key = (panel ? panel.getAttribute('data-panel') || panel.id : '') + '|' + (title ? title.textContent.trim() : '') + '|' + [].indexOf.call(card.querySelectorAll(':scope > .rows'), rows);
      var open = !!rowsOpen[key];
      lines.forEach(function (el, i) { setClass(el, 'is-extra', i >= ROWS_SHOWN); });
      setClass(rows, 'is-capped', !open);
      var label = open ? 'Show less' : 'Show all ' + lines.length;
      if (old && old.getAttribute('data-key') === key) { if (old.textContent !== label) old.textContent = label; if (old.getAttribute('aria-expanded') !== (open ? 'true' : 'false')) old.setAttribute('aria-expanded', open ? 'true' : 'false'); return; }
      if (old) old.parentNode.removeChild(old);
      var btn = document.createElement('button'); btn.type = 'button'; btn.className = 'btn ghost rows-more'; btn.setAttribute('data-key', key);
      btn.textContent = label; btn.setAttribute('aria-expanded', open ? 'true' : 'false');
      btn.addEventListener('click', function (ev) { ev.stopPropagation(); rowsOpen[key] = !rowsOpen[key]; capRows(); });
      rows.parentNode.insertBefore(btn, rows.nextSibling);
    });
  }
  function renderAll() { refreshWho(); placeHeroes(); dockActions(); placeSubnav(); subnavCounts(); normalisePortalRecords(); upgradePortalLists(); placeOverviews(); placeSubviews(); syncLifeNav(); syncFinanceNav(); rewordAll(); markFailures(); dressTables(); capRows(); }
  function boot() {
    injectSprite(); buildShell(); renderAll(); loadRooms(); loadCalendar(); watchPwEyes();
    document.documentElement.classList.add('sunset-ready');
    try { if (document.fonts && document.fonts.load) document.fonts.load('1em "tabler-icons"').then(function (f) { if (f && f.length) document.documentElement.classList.add('icons-ready'); }).catch(function () {}); else document.documentElement.classList.add('icons-ready'); } catch (e) { document.documentElement.classList.add('icons-ready'); }
    // Re-render on the next frame, or on a short timer when frames are paused (background tab), so the layer never
    // sits one click behind.
    var pending = false;
    function scheduleRender() {
      if (pending) return; pending = true;
      var done = false; var run = function () { if (done) return; done = true; pending = false; renderAll(); if (mo) mo.takeRecords(); };
      try { requestAnimationFrame(run); } catch (_e) {}
      window.setTimeout(run, 120);
    }
    // a block that fills in later, inside a page the redraw below leaves alone (People, Migration: Past moves), is still
    // folded to three lines; a pass that changes nothing ends it
    var capPending = false;
    function scheduleCap() { if (capPending) return; capPending = true; window.setTimeout(function () { capPending = false; try { capRows(); } catch (_e) {} if (mo) mo.takeRecords(); }, 60); }
    var mo = new MutationObserver(function (muts) {
      scheduleCap();
      if (pending) return;
      if (muts.every(function (m) { return m.target.closest && m.target.closest('.sunset-overview, .sunset-subview, .greet.sun, .nv-top, .rail, .page-pills, .command-palette, .notification-digest, .it[data-sunset-illo] > .ic'); })) return;
      scheduleRender();
    });
    mo.observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true, attributeFilter: ['class', 'hidden'] });
    document.addEventListener('beta:live-rendered', function () { renderAll(); mo.takeRecords(); });
    document.addEventListener('beta:calendar-changed', function () { loadCalendar(true); });
    // a sunset button that stands in for a classic one the layer has hidden (its handler stays with the page)
    document.addEventListener('click', function (e) { var via = e.target.closest('[data-click-id]'); if (!via) return; var target = document.getElementById(via.getAttribute('data-click-id')); if (target) target.click(); });
    document.addEventListener('click', function (e) {
      var go = e.target.closest('[data-go-panel]'); if (!go) return;
      var panelName = go.getAttribute('data-go-panel'), section = go.getAttribute('data-go-section');
      goTab(panelName); if (section) window.setTimeout(function () { goSection(panelName, section); }, 60);
      // and to one card on that page (the hero's Checklist → the Setup checklist card, founder 2026-09-30)
      var cardTitle = go.getAttribute('data-go-card');
      if (cardTitle) window.setTimeout(function () {
        var h = $$('.panel[data-panel="' + panelName + '"] section.card h3').filter(function (x) { return x.offsetParent && x.textContent.trim() === cardTitle; })[0];
        if (h) { var c = h.closest('section.card'); c.scrollIntoView({ behavior: 'smooth', block: 'center' }); c.style.transition = 'box-shadow .3s'; c.style.boxShadow = '0 0 0 3px var(--art)'; window.setTimeout(function () { c.style.boxShadow = ''; }, 1600); }
      }, 700);
    });
    document.addEventListener('click', function (e) {
      var b = e.target.closest('.section-tabs button'); if (!b) return;
      // the classic page marks the new section active a little after the click; place now and again once it has
      [30, 250, 800].forEach(function (ms) { window.setTimeout(function () { placeOverviews(); placeSubviews(); syncLifeNav(); }, ms); });
    });
    document.addEventListener('click', function (e) {
      try { sunsetClick(e); } catch (err) { sunsetFault('click', err); }
    });
  // Hover (or tap) a bar and the lock's tip pill moves over it with the label and number; leaving puts the pill back.
  function barsTipFor(box) {
    var tip = box.querySelector(':scope > .tip');
    if (!tip) { tip = document.createElement('span'); tip.className = 'tip num'; tip.hidden = true; box.appendChild(tip); }
    if (tip.getAttribute('data-rest') === null) tip.setAttribute('data-rest', tip.hidden ? '' : tip.textContent);
    return tip;
  }
  document.addEventListener('pointerover', function (e) {
    var bar = e.target && e.target.closest ? e.target.closest('.bars > i[data-v]') : null; if (!bar) return;
    var box = bar.parentNode, tip = barsTipFor(box);
    var label = bar.getAttribute('data-l');
    tip.textContent = (label ? label + ' · ' : '') + bar.getAttribute('data-v');
    tip.hidden = false; tip.classList.add('hov');
    var centre = bar.offsetLeft + bar.offsetWidth / 2;
    var half = tip.offsetWidth / 2;
    tip.style.left = Math.max(half + 2, Math.min(box.clientWidth - half - 2, centre)) + 'px';
  });
  document.addEventListener('pointerout', function (e) {
    var bar = e.target && e.target.closest ? e.target.closest('.bars > i[data-v]') : null; if (!bar) return;
    var to = e.relatedTarget;
    if (to && to.closest && to.closest('.bars > i[data-v]') && to.parentNode === bar.parentNode) return;
    var tip = bar.parentNode.querySelector(':scope > .tip'); if (!tip) return;
    tip.classList.remove('hov'); tip.style.left = '';
    var rest = tip.getAttribute('data-rest') || '';
    if (rest) { tip.textContent = rest; tip.hidden = false; } else { tip.hidden = true; }
  });

    function sunsetClick(e) {
      if (homeEditAction(e)) return;
      var mt = e.target.closest('[data-min-toggle]'); if (mt) { e.preventDefault(); var mk = mt.getAttribute('data-min-toggle'); dirState.minOpen = dirState.minOpen === mk ? '' : mk; placeOverviews(); placeSubviews(); return; }
      var mp = e.target.closest('[data-min-pick]'); if (mp) { e.preventDefault(); saveMinistryPick(mp.getAttribute('data-min-key'), mp.getAttribute('data-min-pick')); return; }
      if (dirState.minOpen && !e.target.closest('[data-min-menu]')) { dirState.minOpen = ''; placeOverviews(); placeSubviews(); }
      var dc = e.target.closest('[data-dir-close]'); if (dc) { dirState.open = ''; placeOverviews(); placeSubviews(); return; }
      var tt = e.target.closest('[data-tx-tab]'); if (tt) { txState.tab = tt.getAttribute('data-tx-tab'); placeOverviews(); return; }
      if (e.target.closest('[data-tx-clear]')) { e.preventDefault(); txState.tab = 'all'; txState.q = ''; txState.branch = ''; placeOverviews(); return; }
      var dk = e.target.closest('[data-dir-kind]'); if (dk) { dirState.kind = dk.getAttribute('data-dir-kind'); dirState.page = 0; placeOverviews(); placeSubviews(); return; }
      var dp = e.target.closest('[data-dir-page]'); if (dp) { dirState.page += dp.getAttribute('data-dir-page') === 'next' ? 1 : -1; placeOverviews(); placeSubviews(); return; }
      var dopen = e.target.closest('[data-dir-open]'); if (dopen) { e.preventDefault(); dirOpenMember(dopen.getAttribute('data-dir-open')); return; }
      // a hero button that does what a button further down the page does (CRM › Add lead), rather than a tab jump that goes nowhere
      var ha = e.target.closest('[data-hero-act]'); if (ha) { e.preventDefault(); var hat = $(ha.getAttribute('data-hero-act')); if (hat) { hat.click(); if (hat.closest('[role="tablist"], .page-pills, .section-tabs') || hat.hasAttribute('data-view')) hat.scrollIntoView({ behavior: 'smooth', block: 'center' }); } return; }
      var sr = e.target.closest('[data-sun-row]'); if (sr) { e.preventDefault(); e.stopPropagation(); triggerRowAction(sr.getAttribute('data-sun-row'), sr.getAttribute('data-id')); return; }
      var sa = e.target.closest('[data-sun-action]');
      if (sa) {
        e.preventDefault();
        // Switch tab/section first if needed, then open the action with no jump of its own: a jump clicks the
        // section button, and the re-render that follows would wipe the action page it just opened.
        var action = sa.getAttribute('data-sun-action'), tab = sa.getAttribute('data-sun-tab') || 'admin', sub = sa.getAttribute('data-sun-sub') || '';
        var activePanel = $('.panel.active'); var activeName = activePanel ? activePanel.getAttribute('data-panel') : '';
        if (tab && activeName !== tab) { goTab(tab); if (sub) goSection(tab, sub); window.setTimeout(function () { triggerPageAction(action, '', ''); }, 160); }
        else triggerPageAction(action, '', '');
        return;
      }
      var pill = e.target.closest('[data-life-page]'); if (pill) { var btn = lifeButton(pill.getAttribute('data-life-page')); if (btn) btn.click(); return; }
      var fpill = e.target.closest('[data-fin-page]'); if (fpill) { var fbtn = finButton(fpill.getAttribute('data-fin-page')); if (fbtn) fbtn.click(); return; }
      var srm = e.target.closest('[data-serving-remind]');
      if (srm) {
        e.preventDefault(); e.stopPropagation(); if (srm.getAttribute('aria-busy') === 'true') return; srm.setAttribute('aria-busy', 'true');
        var tok = ''; try { tok = localStorage.getItem('churpay.admin.token') || ''; } catch (_e) {}
        fetch('/api/admin/planning/services/' + encodeURIComponent(srm.getAttribute('data-serving-remind')) + '/remind-unanswered', { method: 'POST', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, body: '{}', credentials: 'same-origin' })
          .then(function (r) { return r.json().then(function (j) { if (!r.ok) throw new Error(j.error || 'Could not send the reminders'); return j; }); })
          .then(function (j) { var n = Number(j.reminded) || 0; ministryToast(n ? 'Reminded ' + n + (n === 1 ? ' person' : ' people') + ' who have not answered' : (Number(j.waiting) === 0 ? 'Everyone has been reminded in the last 12 hours, or the team is not published yet' : 'No reminders sent')); })
          .catch(function (err) { ministryToast(err.message || 'Could not send the reminders'); })
          .then(function () { srm.removeAttribute('aria-busy'); });
        return;
      }
      var fde = e.target.closest('[data-fund-edit]'); if (fde) { triggerRowAction('fund-edit', fde.getAttribute('data-fund-edit')); return; }
      var fe = e.target.closest('[data-form-edit]'); if (fe) { triggerRowAction('form-edit', fe.getAttribute('data-form-edit')); return; }
      var fn = e.target.closest('[data-form-new]'); if (fn) { triggerPageAction('createChurchForm'); return; }
      var ft = e.target.closest('[data-form-template]'); if (ft) { var tpl = ft.getAttribute('data-form-template'); goTab('forms'); goSection('forms', 'Church forms'); window.setTimeout(function () { triggerPageAction('createChurchForm', '', ''); window.setTimeout(function () { var sel = $('#betaFormModal select[name="template"]') || $('.panel[data-panel="forms"] select[name="template"]'); if (sel) { sel.value = tpl; sel.dispatchEvent(new Event('change', { bubbles: true })); } }, 250); }, 200); return; }
      var ps = e.target.closest('[data-page-subhead]'); if (ps) { var pnl0 = ps.closest('.panel'); var want0 = ps.getAttribute('data-page-subhead'); var h4 = pnl0 ? $$('.page-subhead h4', pnl0).filter(function (h) { return h.textContent.trim().indexOf(want0) === 0; })[0] : null; if (h4) { h4.scrollIntoView({ behavior: 'smooth', block: 'start' }); return; }
        // Reports no longer has a heading per report: open the matching report line ("Trial balance" → "Trial balance & ledger")
        var word = String(want0 || '').toLowerCase().split(/\s+/)[0].replace(/s$/, ''); var line = pnl0 && word ? $$('.finance-report-line', pnl0).filter(function (b) { return String(b.textContent || '').toLowerCase().indexOf(word) >= 0; })[0] : null;
        if (line) { line.click(); return; }
        var any = pnl0 ? $$('h3, h4', pnl0).filter(function (h) { return h.offsetParent && String(h.textContent || '').toLowerCase().indexOf(String(want0).toLowerCase()) >= 0; })[0] : null; if (any) any.scrollIntoView({ behavior: 'smooth', block: 'start' }); return; }
      var rv = e.target.closest('[data-reveal-page]'); if (rv) { var pnl = rv.closest('.panel'); if (pnl) { pnl.classList.add('sunset-records'); var pg = $(':scope > .section-page-generated', pnl); var rec = pg ? $$('.beta-table-host, table, .page-subhead', pg).filter(function (n) { return !n.closest('.sunset-subview'); })[0] : null; if (rec || pg) (rec || pg).scrollIntoView({ behavior: 'smooth', block: 'start' }); } return; }
      var rec = e.target.closest('.sunset-overview .card .ic span'); if (rec && !rec.hasAttribute('data-go-panel')) { var panel = rec.closest('.panel'); if (panel) { panel.classList.add('sunset-records'); var page = $(':scope > .section-page-generated', panel) || $(':scope > .grp[data-section-page], :scope > .row[data-section-page]', panel); if (page) page.scrollIntoView({ behavior: 'smooth', block: 'start' }); } }
    }
  }
  document.addEventListener('change', function (e) { var sel = e.target.closest && e.target.closest('[data-dir-min]'); if (!sel) return; dirState.min = sel.value; dirState.page = 0; placeOverviews(); placeSubviews(); });
  document.addEventListener('change', function (e) { var sel = e.target.closest && e.target.closest('[data-tx-branch]'); if (!sel) return; txState.branch = sel.value; placeOverviews(); });
  document.addEventListener('input', function (e) { var inp = e.target.closest && e.target.closest('[data-tx-search]'); if (!inp) return; txState.q = inp.value; window.clearTimeout(txState.t); txState.t = window.setTimeout(function () { placeOverviews(); var again = $$('[data-tx-search]').filter(function (i) { return i.offsetParent; })[0]; if (again) { again.focus(); var v = again.value; again.value = ''; again.value = v; } }, 220); });
  document.addEventListener('keydown', function (e) { if (e.key !== 'Enter' && e.key !== ' ') return; var tt = e.target.closest && e.target.closest('[data-tx-tab]'); if (!tt) return; e.preventDefault(); tt.click(); });
  document.addEventListener('input', function (e) { var inp = e.target.closest && e.target.closest('[data-dir-search]'); if (!inp) return; dirState.q = inp.value; dirState.page = 0; window.clearTimeout(dirState.t); dirState.t = window.setTimeout(function () { placeOverviews(); placeSubviews(); var again = $$('[data-dir-search]').filter(function (i) { return i.offsetParent; })[0]; if (again) { again.focus(); var v = again.value; again.value = ''; again.value = v; } }, 220); });
  document.addEventListener('keydown', function (e) { if (e.key !== 'Enter' && e.key !== ' ') return; var t = e.target; if (!t || !t.matches || !t.matches('.rows>div.act, [data-home-customise], [data-reveal-page], [data-dir-page]')) return; e.preventDefault(); t.click(); });
  window.addEventListener('error', function (ev) { if (ev && ev.error && /beta-sunset/.test(String(ev.filename || ''))) sunsetFault('script', ev.error); });
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  // the pinned top bar gets its hairline only once the page has scrolled under it
  (function () { var raf = 0; function mark() { raf = 0; var bar = document.querySelector('.nv-top'); if (bar) bar.classList.toggle('is-stuck', (window.scrollY || document.documentElement.scrollTop || 0) > 4); }
    window.addEventListener('scroll', function () { if (!raf) raf = window.requestAnimationFrame(mark); }, { passive: true }); })();
})();
