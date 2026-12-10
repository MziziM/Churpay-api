/* The owner portal in the sunset language, to the locked pages in super/nexa/*-sunset.html.
   admin/beta-sunset.js owns the shell, the placing and the re-rendering; this file only says what the five owner
   tabs show. Every figure comes from the feeds super/beta.html already loads (window.betaLive) — nothing here is
   typed in, and a figure the API does not give is left out rather than guessed. */
(function () {
  'use strict';
  var K = window.BetaSunsetKit; if (!K) return;
  var esc = K.esc, num = K.num, arr = K.arr, money = K.money, money2 = K.money2, pct = K.pct, svg = K.svg, stw = K.stw, row = K.row, card = K.card, bricks = K.bricks, tbl = K.tbl, go = K.go;

  function L() { return K.live() || {}; }
  function S() { return (L().summary && L().summary.summary) || {}; }
  function count(n) { return Math.round(num(n)).toLocaleString('en-ZA').replace(/,/g, ' ').replace(/ /g, ' '); }
  function plural(n, one, many) { return count(n) + ' ' + (num(n) === 1 ? one : many); }
  function label(v) { var s = String(v || '').replace(/[_-]+/g, ' ').toLowerCase().trim(); return s ? s.charAt(0).toUpperCase() + s.slice(1) : ''; }
  function openFor(v) { var n = daysOld(v); return n ? plural(n, 'day', 'days') + ' open' : 'opened ' + (K.ago(v) || 'today'); }
  function waitingFor(v) { var n = daysOld(v); return n ? plural(n, 'day', 'days') : 'today'; }
  function daysOld(v) { var d = K.dt(v); return d ? Math.max(0, Math.floor((Date.now() - d.getTime()) / 864e5)) : 0; }
  function goRow(illo, title, meta, kind, word, panel, section) { return row(illo, title, meta, kind, word, go(panel, section || '')); }
  function goBtn(text, panel, section) { return '<a class="btn block"' + go(panel, section || '') + '>' + esc(text) + '</a>'; }
  function openIcon(panel, section) { return 'data-go-panel="' + esc(panel) + '" data-go-section="' + esc(section || '') + '"'; }
  function kpis(items) { return '<div class="kpis two">' + items.map(function (k) { return '<div><span>' + esc(k[0]) + '</span><b class="num">' + esc(k[1]) + (k[2] ? '<em>' + esc(k[2]) + '</em>' : '') + '</b></div>'; }).join('') + '</div>'; }
  function kpis2(items) { return kpis(items).replace('class="kpis two"', 'class="kpis two" style="grid-template-columns:1fr 1fr;margin:12px 0 0"'); }
  function barsCard(series, fmt) {
    var max = Math.max.apply(null, series.map(function (s) { return s.value; }).concat([1])); var last = series[series.length - 1];
    return '<div class="bars" style="height:130px">' + (series.length ? series.map(function (s, i) { return '<i style="height:' + Math.max(4, Math.round((s.value / max) * 100)) + '%"' + (i === series.length - 1 ? ' class="on"' : '') + ' data-l="' + esc(s.label) + '" data-v="' + esc(fmt(s.value)) + '"></i>'; }).join('') : '<i style="height:4%"></i>') + (last ? '<span class="tip num">' + esc(fmt(last.value)) + '</span>' : '') + '</div><div class="bars-l">' + series.map(function (s) { return '<span>' + esc(s.label) + '</span>'; }).join('') + '</div>';
  }
  function big(value, note) { return '<div class="close-num"><b class="num">' + esc(value) + '</b><span>' + esc(note || '') + '</span></div>'; }
  function overview(inner) { return '<div class="sunset-overview">' + inner + '</div>'; }

  /* ---------- the facts, read once per render ---------- */
  function churches() { return arr(L().churches && L().churches.churches); }
  function churchTotal() { var m = (L().churches && L().churches.meta) || {}; return num(m.count) || churches().length; }
  function subStatus(c) { return String(c.operationsSubscriptionStatus || (c.churchOperationsSubscription && c.churchOperationsSubscription.status) || '').toUpperCase(); }
  // A church approved but never connected to Paystack cannot take a cent: the gateway throws on every gift.
  // Strict === false so churches from endpoints that do not return the field are left alone.
  function churchWord(c) { if (c.active === false) return ['late', 'Paused']; if (c.isDemo) return ['off', 'Demo \u00b7 no gifts']; if (c.paystackConnected === false) return ['late', "Can't take gifts"]; if (subStatus(c) === 'TRIALING') return ['wait', 'Trial']; return ['ok', 'Live']; }
  function churchPlan(c) { return (c.platformTier && (c.platformTier.label || c.platformTier.name)) || c.platformFeeTierLabel || label(c.platformFeeTier) || 'Starter'; }
  function onboarding() { return arr(L().onboarding && L().onboarding.requests); }
  function onbState(r) { return String(r.verificationStatus || r.verification_status || r.status || 'SUBMITTED').toUpperCase(); }
  function onbPending() { return onboarding().filter(function (r) { return !/APPROV|REJECT|DECLIN/.test(onbState(r)); }); }
  // a sign-up with a document asked for again (Not okay, 2026-11-20) is waiting on the church
  function onbNeedsInfo(r) { return Number(r && r.documentsWaiting) > 0 || /INFO|RESUBMI|CHANGES|INCOMPLETE/.test(onbState(r)); }
  function onbName(r) { return r.churchName || r.church_name || 'Church'; }
  function anomalies() { var f = L().fn || {}; return f.flattenAnomalies ? arr(f.flattenAnomalies(L().anomalies)) : []; }
  function payouts() { return arr(L().payouts && L().payouts.payouts); }
  function payoutNet(p) { return K.first([p.netToChurchAmount, p.amountZar], 0); }
  function payoutWord(p) { var s = String(p.status || '').toUpperCase(); if (/SUCCESS|PAID|SETTLED|COMPLETE/.test(s)) return ['ok', 'Paid']; if (/FAIL|REVERS|HELD|BLOCK/.test(s)) return ['late', /HELD|BLOCK/.test(s) ? 'Held' : 'Failed']; return ['wait', 'On its way']; }
  function transactions() { var t = arr(L().transactions && L().transactions.transactions); return t.length ? t : arr(L().summary && L().summary.recentTransactions); }
  function txWord(t) { var s = String(t.status || '').toUpperCase(); var r = String(t.refundStatus || '').toUpperCase(); if (r && r !== 'NONE') return ['late', 'Refund ' + label(r).toLowerCase()]; if (/PAID|SUCCESS|CONFIRM|SETTLED|COMPLETE/.test(s)) return ['ok', 'Received']; if (/FAIL|CANCEL|ABANDON|REJECT/.test(s)) return ['late', "Didn't go through"]; return ['wait', 'On its way']; }
  // Every owner request is logged by route; most are also logged by name ("support_ticket.create"). Keep the named one
  // and drop its route echo, but keep route-only entries: for some actions that is the only record there is.
  function auditLogs() {
    var all = arr(L().audit && L().audit.logs).slice().sort(function (a, b) { return new Date(b.createdAt) - new Date(a.createdAt); });
    var named = all.filter(function (a) { return a.targetType !== 'super_api_route'; });
    return all.filter(function (a) { if (a.targetType !== 'super_api_route') return true; var at = new Date(a.createdAt).getTime(); return !named.some(function (n) { return n.actor === a.actor && Math.abs(new Date(n.createdAt).getTime() - at) < 5000; }); });
  }
  function auditAction(a) { return label(String(a.action || '').replace(/\./g, ' ')) || '-'; }
  function tickets() { return arr(L().tickets && L().tickets.tickets); }
  function ticketOpen(t) { return !/RESOLVED|CLOSED/.test(String(t.status || '').toUpperCase()); }
  function myEmail() { return String((L().profile && L().profile.email) || '').toLowerCase(); }
  function leads() { return arr(L().salesLeads && L().salesLeads.leads); }
  function leadCounts() { return (L().salesLeads && L().salesLeads.counts) || {}; }
  function jobs() { return arr(L().jobs && L().jobs.jobs); }
  function bounces() { return arr(L().emailBounces && L().emailBounces.bounces); }
  function appErrors() { return arr(L().appErrors && L().appErrors.errors); }
  function bounceWhy(b) { return b.eventType === 'COMPLAINED' ? 'Marked as spam' : (String(b.reason || '').split(' · ')[0] || 'The address did not accept it'); }
  function projects() { return arr(L().projects && L().projects.projects); }
  function projectPending(p) { return /PENDING|NEEDS|REVIEW|SUBMITTED/.test(String(p.status || p.reviewStatus || '').toUpperCase()); }
  function visitors() { var a = (L().analytics && L().analytics.analytics) || {}; var ga = a.ga4 || {}; var int = a.internal || {}; var t = int.totals || {}; return { total: K.first([ga.summary && ga.summary.users, ga.summary && ga.summary.sessions, t.visitors, t.uniqueVisitors, t.sessions, t.pageViews], 0), daily: arr(int.daily).length ? arr(int.daily) : arr(ga.trend), top: arr(ga.topPages)[0] || null }; }

  /* ---------- heroes: the locked copy with today's numbers ---------- */
  function hero(panelName, d) {
    var s = S(); var out = {}; Object.keys(d).forEach(function (k) { out[k] = d[k]; });
    var today = new Date().toLocaleDateString('en-ZA', { weekday: 'long', day: 'numeric', month: 'short' }).replace(/,/g, '');
    if (!L().loaded) return out;
    if (panelName === 'pulse') {
      var an = anomalies().length;
      out.p = today + ' · ' + plural(s.activeChurches, 'live church', 'live churches') + ' · ' + money(s.totalProcessed) + ' processed all-time';
      // owner demo (NuveNQ1rWVWwsxCs28VB1F): four figures under the greeting
      out.tiles = [
        ['Churches live', String(num(s.activeChurches)), plural(num(s.onboardingPending), 'sign-up', 'sign-ups') + ' in review'],
        ['Paying churches', String(num(s.activeSubscriptions)), money(s.projectedMrr) + ' a month'],
        ['Givers', String(num(s.totalDonors)), 'people who gave through Churpay'],
        ['Given this month', money(s.monthTotal), money(s.todayTotal) + ' today']
      ];
      out.b = 'Payouts due · ' + money(s.providerPayoutNetPayable); out.s = plural(s.providerPayoutTransactions, 'gift', 'gifts') + ' to settle · ' + (an ? plural(an, 'anomaly', 'anomalies') + ' to clear first' : 'no anomalies'); out.chip = 'Open payouts'; out.go = ['money', 'Payouts'];
    } else if (panelName === 'money') {
      out.p = K.monthName() + ' · ' + money(s.monthTotal) + ' processed · platform fee ' + money2(s.monthFeeTotal) + ' · ' + plural(s.failedPayments, 'failed payment', 'failed payments');
      var waiting = payouts().filter(function (p) { return payoutWord(p)[0] === 'wait'; });
      out.b = waiting.length ? 'Payouts on their way · ' + money(waiting.reduce(function (t, p) { return t + payoutNet(p); }, 0)) : 'Payouts · nothing waiting'; out.s = waiting.length ? plural(waiting.length, 'church', 'churches') + ' · Paystack' : money(s.providerPayoutNetPayable) + ' payable to churches'; out.chip = 'Review payouts'; out.go = ['money', 'Payouts'];
    } else if (panelName === 'churches') {
      var all = churches(); var trial = all.filter(function (c) { return churchWord(c)[1] === 'Trial'; }).length; var paused = all.filter(function (c) { return c.active === false; }).length; var pend = onbPending();
      out.p = plural(s.activeChurches, 'live church', 'live churches') + ' · ' + trial + ' on trial · ' + pend.length + ' onboarding · ' + paused + ' paused';
      out.b = 'Onboarding · ' + pend.length + ' in review'; out.s = pend.length ? pend.filter(function (r) { return !onbNeedsInfo(r); }).length + ' to review, ' + pend.filter(onbNeedsInfo).length + ' need a document · oldest request ' + plural(Math.max.apply(null, pend.map(function (r) { return daysOld(r.createdAt); })), 'day', 'days') : 'No requests waiting'; out.chip = 'Review queue'; out.go = ['churches', 'Onboarding'];
    } else if (panelName === 'crm') {
      var lc = crmCounts(); var upcoming = booked().sort(function (a, b) { return String(a.nextStepAt).localeCompare(String(b.nextStepAt)); }); var next = upcoming[0]; var openN = openCount();
      out.p = K.monthName() + ' · ' + plural(openN, 'open lead', 'open leads') + ' · ' + plural(upcoming.length, 'demo booked', 'demos booked') + (num(lc.unassigned) ? ' · ' + plural(lc.unassigned, 'lead', 'leads') + ' with no rep' : '');
      if (next) { out.b = 'Demo · ' + next.churchName + ' · ' + K.dayWeek(next.nextStepAt).split(' ')[0] + ' ' + K.hhmm(next.nextStepAt); out.s = [label(next.source).replace('Book demo', 'Demo booking'), next.ownerName ? 'with ' + next.ownerName : 'no rep yet'].filter(Boolean).join(' · '); }
      else { out.b = 'Pipeline · ' + plural(openN, 'open lead', 'open leads'); out.s = num(lc.unassigned) ? plural(lc.unassigned, 'lead has', 'leads have') + ' no rep yet' : 'No demo booked yet'; }
    } else if (panelName === 'growth') {
      var toReview = projects().filter(projectPending).length;
      out.p = K.monthName() + ' · ' + plural(visitors().total, 'site visitor', 'site visitors') + ' · ' + plural(jobs().length, 'role', 'roles') + ' on Church jobs · ' + plural(toReview, 'project to review', 'projects to review');
      out.b = 'Marketplace · ' + plural(toReview, 'project to review', 'projects to review'); out.s = toReview ? 'Approve or send back from Growth, Projects' : 'Church jobs and projects are up to date';
    } else if (panelName === 'admin') {
      var logs = auditLogs(); var todayKey = new Date().toDateString(); var todays = logs.filter(function (a) { return K.dt(a.createdAt) && K.dt(a.createdAt).toDateString() === todayKey; });
      out.p = 'Platform settings, legal, providers, audit · support queue ' + tickets().filter(ticketOpen).length + ' open';
      out.b = 'Audit · ' + plural(todays.length, 'action', 'actions') + ' today'; out.s = todays.length ? plural(todays.filter(function (a) { return String(a.actorRole || '').toUpperCase() === 'OWNER'; }).length, 'owner action', 'owner actions') + ' · latest ' + K.ago(todays[0].createdAt) : 'Nothing recorded yet today'; out.go = ['admin', 'Audit'];
    }
    return out;
  }

  function counts() {
    if (!L().loaded) return {};
    var lc = leadCounts(); var tx = (L().transactions && L().transactions.meta) || {}; var mem = (L().members && L().members.meta) || {};
    return {
      money: { Payouts: payouts().filter(function (p) { return payoutWord(p)[0] !== 'ok'; }).length, Transactions: num(tx.count) || num(S().totalTransactions) },
      churches: { Directory: churchTotal(), Onboarding: onbPending().length, Members: num(mem.count) },
      growth: { Projects: projects().filter(projectPending).length },
      admin: { Support: tickets().filter(ticketOpen).length, Alerts: alertsList().length }
    };
  }

  /* ---------- Pulse ---------- */
  // Everything that needs someone, newest worry first. Pulse shows the top of it; Admin › Alerts shows all of it.
  function alertsList() {
    var out = [];
    anomalies().forEach(function (a) { out.push({ illo: 'ob-church', church: a.churchName || a.title || 'Payout', alert: [a._issue || 'Payout anomaly', a.reason || a.detail || a.failureReason].filter(Boolean).join(' · '), rule: 'Payout check', kind: 'late', word: 'Owner', owner: 'Owner', raised: a.createdAt || a.initiatedAt || a.settlementDate, go: ['money', 'Payouts'] }); });
    // a pastor, admin or staff member with two records in their church: their check-ins and gifts split between them
    arr(L().staffDuplicates && L().staffDuplicates.duplicates).slice(0, 10).forEach(function (d) { out.push({ illo: 'ob-people', church: d.churchName || 'Church', alert: d.fullName + ' has ' + d.records + ' records (' + d.roles + ') · the church should merge them', rule: 'One person, one record', kind: 'wait', word: 'Church', owner: 'Church', raised: null, go: ['churches', 'Directory'] }); });
    appErrors().slice(0, 5).forEach(function (e) { out.push({ illo: 'ob-more', church: e.churchName || 'Platform', alert: (e.tag || e.source) + ' · ' + String(e.message || '').slice(0, 80) + (e.occurrences > 1 ? ' · ' + plural(e.occurrences, 'time', 'times') : ''), rule: 'Error', kind: 'late', word: 'Owner', owner: 'Owner', raised: e.lastSeenAt, go: ['admin', 'Alerts'] }); });
    // card gifts and WAPPoint's sales that do not agree (nightly WAPPoint check, 2026-11-09)
    arr(L().cardChecks && L().cardChecks.issues).forEach(function (i) { out.push({ illo: 'ob-coins', church: i.churchName || 'Church', alert: money2(i.amount) + ' · ' + i.detail, rule: 'WAPPoint check', kind: i.kind === 'approved-not-recorded' ? 'late' : 'wait', word: 'Owner', owner: 'Owner', raised: i.at, go: ['money', 'Card giving'] }); });
    bounces().forEach(function (b) { out.push({ illo: 'ob-bell', church: b.churchName || b.email, alert: 'Email to ' + b.email + (b.eventType === 'COMPLAINED' ? ' marked as spam' : ' bounced') + (b.times > 1 ? ' · ' + plural(b.times, 'time', 'times') : ''), rule: 'Email bounce', kind: 'late', word: 'Owner', owner: 'Owner', raised: b.occurredAt, go: ['admin', 'Alerts'] }); });
    onbPending().forEach(function (r) { out.push({ illo: 'ob-people', church: onbName(r), alert: 'FICA ' + (onbNeedsInfo(r) ? 'resubmission' : 'review') + ' · ' + waitingFor(r.createdAt), rule: 'Onboarding queue', kind: 'wait', word: 'Review', owner: 'Support', raised: r.createdAt, go: ['churches', 'Onboarding'] }); });
    tickets().filter(function (t) { return ticketOpen(t) && /HIGH|URGENT|ESCALAT/.test(String(t.priority || t.status || '').toUpperCase()); }).forEach(function (t) { out.push({ illo: 'ob-gift', church: t.churchName || 'Support', alert: (t.subject || 'Ticket') + ' · ' + openFor(t.createdAt), rule: 'Escalated ticket', kind: 'wait', word: 'Support', owner: t.assigneeEmail ? t.assigneeEmail.split('@')[0] : 'Unassigned', raised: t.createdAt, go: ['admin', 'Support'] }); });
    churches().filter(function (c) { return churchWord(c)[1] === 'Trial'; }).forEach(function (c) { var end = c.operationsSubscriptionCurrentPeriodEnd || (c.churchOperationsSubscription && c.churchOperationsSubscription.trialEndsAt); out.push({ illo: 'ob-cal', church: c.name, alert: end ? 'Trial ends ' + K.dayWeek(end) : 'On trial', rule: 'Trial ending', kind: 'wait', word: 'Nudge', owner: 'Sales', raised: c.operationsSubscriptionStartedAt || c.createdAt, go: ['churches', 'Directory'] }); });
    churches().filter(function (c) { return /PAST_DUE|GRACE|SUSPENDED/.test(subStatus(c)); }).forEach(function (c) { out.push({ illo: 'ob-coins', church: c.name, alert: 'Subscription ' + label(subStatus(c)).toLowerCase(), rule: 'Billing', kind: 'late', word: 'Billing', owner: 'Owner', raised: c.operationsSubscriptionCurrentPeriodEnd, go: ['churches', 'Directory'] }); });
    return out;
  }
  /* Pulse is the hero and Today only (owner clean-up 2026-11-10: 'my portal feels cluttered'): the six cards that sat
     under Today repeated it and each lives on its own tab (Finance › Income, Money › Payouts, Admin › Alerts, Churches). */

  /* ---------- Money ---------- */
  function feeByTier() {
    var tierOf = {}; churches().forEach(function (c) { tierOf[c.id] = churchPlan(c); });
    var by = {}, total = 0; transactions().forEach(function (t) { if (txWord(t)[0] !== 'ok') return; var fee = num(t.platformFeeAmount); if (!fee) return; var k = tierOf[t.churchId] || 'Other'; by[k] = (by[k] || 0) + fee; total += fee; });
    return { rows: Object.keys(by).map(function (k) { return { name: k, fee: by[k], share: pct(by[k], total) }; }).sort(function (a, b) { return b.fee - a.fee; }), total: total };
  }
  /* Finance › Income (owner clean-up 2026-11-10): Churpay's own income in one place. The platform fee breakdown and the
     subscription invoices sat on Money's old Income pill; Money is now the churches' money only. */
  function financeIncomeSubview() {
    if (!L().loaded) return '';
    var s = S(); var fee = feeByTier();
    // all-time fees by plan from the server; an older server without them falls back to the loaded payments
    var byPlan = arr(s.feesByPlan).filter(function (r) { return num(r.fee) > 0; });
    var planTotal = byPlan.reduce(function (t, r) { return t + num(r.fee); }, 0);
    var plans = byPlan.length ? byPlan.map(function (r) { return { name: label(r.tier), fee: num(r.fee), share: pct(num(r.fee), planTotal) }; }).sort(function (a, b) { return b.fee - a.fee; }) : fee.rows;
    return subview('<div class="nv-grid hy" style="grid-template-columns:1fr">' +
      card('', 'Platform fee breakdown', 'Owner only · all time', big(money2(s.totalFeesCollected), 'of ' + money(s.totalProcessed) + ' processed') +
        // figures only, and every figure covers the same period: the split by plan used to come from the last 50
        // payments under an all-time total, so the two never added up
        (plans.length ? '<div class="kpis" style="grid-template-columns:repeat(' + Math.min(4, plans.length) + ',minmax(0,1fr));margin:12px 0 0">' + plans.map(function (r) { return '<div><span>' + esc(r.name) + '</span><b class="num">' + esc(money2(r.fee)) + '</b><small>' + r.share + '% of fees</small></div>'; }).join('') + '</div>' : '<div class="rows">' + row('ob-coins', 'No fees yet', 'Platform fees show here by plan', 'off', 'Quiet') + '</div>') +
        '<div class="rows">' + (Math.abs(num(s.totalSuperadminCut) - num(s.totalFeesCollected)) > 0.005 ? row('ob-cert', 'Super-admin cut', money2(s.totalSuperadminCut) + ' all-time', 'ok', 'Owner') : '') + row('ob-gift', 'Failed payments', num(s.failedPayments) ? plural(s.failedPayments, 'payment', 'payments') + " didn't go through" : 'None', num(s.failedPayments) ? 'wait' : 'ok', num(s.failedPayments) ? count(s.failedPayments) : 'Clear') + '</div><div class="band num">Paystack fees passed through · ' + esc(money2(s.totalProviderFees)) + '</div>', 'lock') +
      '</div>' + invoicesCard());
  }

  /* ---------- Churches: the three cards; the live directory table stays beneath them ---------- */
  function churchesOverview() {
    // owner demo: Directory is the church table alone; onboarding requests and members have their own pills
    return '';
  }

  /* ---------- Growth ---------- */
  function leadRow(l) { var st = l.status || {}; var due = l.nextStepAt ? K.dayWeek(l.nextStepAt).split(' ')[0] + ' ' + K.hhmm(l.nextStepAt) : ''; return goRow(l.stage === 'DEMO' ? 'ob-cal' : 'ob-people', l.churchName, [l.nextStep, due].filter(Boolean).join(' · ') || 'No next step yet', st.tone === 'off' ? 'off' : (st.tone || 'wait'), st.label || 'Follow up', 'crm', ''); }
  function growthOverview() {
    if (!L().loaded) return '';
    var v = visitors(); var lc = leadCounts(); var open = num(lc.booked) + num(lc.followup);
    var daily = v.daily.slice(-63); var weeks = []; for (var i = daily.length; i > 0; i -= 7) { var chunk = daily.slice(Math.max(0, i - 7), i); weeks.unshift({ label: K.dayShort(chunk[0].date || chunk[0].day), value: chunk.reduce(function (t, d) { return t + num(d.visitors != null ? d.visitors : (d.users != null ? d.users : (d.sessions != null ? d.sessions : d.pageViews))); }, 0) }); }
    var market = jobs().slice(0, 2).map(function (j) { var pub = String(j.status || '').toUpperCase() === 'PUBLISHED'; return goRow('ob-shirt', (j.title || 'Role') + (j.churchName ? ' · ' + j.churchName : ''), pub ? 'Posted ' + K.dayShort(j.publishedAt || j.createdAt) : 'Needs moderation', pub ? 'ok' : 'wait', pub ? 'Live' : 'Review', 'growth', 'Marketplace'); })
      .concat(projects().slice(0, 2).map(function (p) { var pending = projectPending(p); return goRow('ob-church', (p.title || p.name || 'Project') + (p.churchName ? ' · ' + p.churchName : ''), 'Project review' + (num(p.targetAmount) ? ' · ' + money(p.targetAmount) + ' target' : ''), pending ? 'new' : 'ok', pending ? 'Approve' : label(p.status || 'Approved'), 'growth', 'Projects'); }));
    void daily; void weeks; void market;
    // owner demo: three figures; the traffic, the CRM and the marketplace each have their own pill
    return overview(figs([
      ['Visitors', count(v.total), 'churpay.com · last 30 days'],
      ['Demo bookings', count(num(lc.booked)), plural(open, 'open lead', 'open leads')],
      ['Sign-ups started', count(num(S().onboardingTotal)), plural(num(S().onboardingPending), 'in review', 'in review')]
    ]));
  }


  /* ---------- Website: churpay.com traffic drawn out (founder 2026-09-29: "google analytics is not visual enough") ---------- */
  // A line chart that answers back (founder 2026-12-10: "the graphs must be responsive not stale"): move over it or
  // tap it and a line, dots and a label show that day's figures; leave or tap elsewhere and the peak shows again.
  // names: [one, many] for the solid line, then [one, many] for the dashed one, then a word before the date.
  function areaChart(days, key, key2, aria, names) {
    var W = 640, H = 170, P = 26, pts = days.map(function (d) { return num(d[key]); }), pts2 = key2 ? days.map(function (d) { return num(d[key2]); }) : [];
    var max = Math.max.apply(null, pts.concat(pts2).concat([1])); var n = Math.max(pts.length - 1, 1);
    var x = function (i) { return P + i * (W - P * 2) / n; }, y = function (v) { return H - P - v / max * (H - P * 2); };
    var line = function (arr) { return arr.map(function (v, i) { return (i ? 'L' : 'M') + x(i).toFixed(1) + ' ' + y(v).toFixed(1); }).join(' '); };
    var label = function (d) { if (d.label) return d.label; var t = K.dt(d.date); return t ? t.getDate() + ' ' + ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][t.getMonth()] : ''; };
    var ticks = pts.length ? [0, Math.floor(n / 2), n] : [];
    var peak = pts.indexOf(Math.max.apply(null, pts.concat([0])));
    var nm = names || (key2 ? ['visitor', 'visitors', 'new visitor', 'new visitors'] : ['', '']);
    var say = function (v, one, many) { return count(v) + (many ? ' ' + (num(v) === 1 ? one : many) : ''); };
    var info = pts.length ? { x: pts.map(function (_v, i) { return +x(i).toFixed(1); }), y: pts.map(function (v) { return +y(v).toFixed(1); }), y2: pts2.map(function (v) { return +y(v).toFixed(1); }),
      t: days.map(function (d, i) { return [(nm[4] || '') + label(d), say(pts[i], nm[0], nm[1])].concat(pts2.length ? [say(pts2[i], nm[2], nm[3])] : []).join(' · '); }), w: W, h: H, p: P } : null;
    return '<svg viewBox="0 0 ' + W + ' ' + H + '" style="width:100%;height:auto;display:block;margin-top:10px;touch-action:pan-y;cursor:crosshair" role="img" aria-label="' + esc(aria || 'Daily visitors') + '"' + (info ? ' data-ac="' + esc(JSON.stringify(info)) + '"' : '') + '>' +
      '<line x1="' + P + '" x2="' + (W - P) + '" y1="' + y(max) + '" y2="' + y(max) + '" stroke="var(--line)" stroke-dasharray="3 4"/>' +
      '<line x1="' + P + '" x2="' + (W - P) + '" y1="' + y(0) + '" y2="' + y(0) + '" stroke="var(--line)"/>' +
      '<text x="' + P + '" y="' + (y(max) - 6) + '" font-size="11" fill="var(--muted)">' + esc(count(max)) + '</text>' +
      (pts.length ? '<path d="' + line(pts) + ' L' + x(n) + ' ' + y(0) + ' L' + x(0) + ' ' + y(0) + ' Z" fill="var(--chart-data-soft)" opacity=".55"/>' +
        '<path d="' + line(pts) + '" fill="none" stroke="var(--chart-data)" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"/>' +
        (pts2.length ? '<path d="' + line(pts2) + '" fill="none" stroke="var(--chart-data-dark)" stroke-width="1.6" stroke-dasharray="4 4"/>' : '') +
        '<g class="ac-peak"><circle cx="' + x(peak) + '" cy="' + y(pts[peak]) + '" r="4" fill="var(--chart-data-dark)"/><text x="' + Math.min(W - P - 40, x(peak) + 6) + '" y="' + (y(pts[peak]) - 8) + '" font-size="11" fill="var(--ink)">' + esc(count(pts[peak]) + ' on ' + label(days[peak])) + '</text></g>' +
        '<g class="ac-cur" style="display:none" pointer-events="none"><line y1="' + (P - 6) + '" y2="' + (H - P) + '" stroke="var(--ink)" stroke-opacity=".25"/><circle class="ac-c1" r="4.5" fill="var(--chart-data-dark)" stroke="var(--card)" stroke-width="2"/>' + (pts2.length ? '<circle class="ac-c2" r="3.5" fill="var(--card)" stroke="var(--chart-data-dark)" stroke-width="1.6"/>' : '') +
        '<rect class="ac-bg" y="0" height="20" rx="10" fill="var(--ink)"/><text class="ac-t" y="14" font-size="11.5" fill="var(--card)" text-anchor="middle"></text></g>' +
        '<rect x="' + P + '" y="0" width="' + (W - P * 2) + '" height="' + (H - P) + '" fill="transparent"/>' : '') +
      ticks.map(function (i) { return '<text x="' + x(i) + '" y="' + (H - 6) + '" font-size="11" fill="var(--muted)" text-anchor="' + (i === 0 ? 'start' : i === n ? 'end' : 'middle') + '">' + esc(label(days[i])) + '</text>'; }).join('') + '</svg>';
  }
  // one listener for every chart, drawn or redrawn: mouse, pen and finger alike (a tap shows the figure too)
  if (!window.__acListen) {
    window.__acListen = true;
    var acShow = function (svg, ev) {
      var d; try { d = JSON.parse(svg.getAttribute('data-ac')); } catch (_e) { return; }
      var r = svg.getBoundingClientRect(); if (!r.width) return;
      var vx = (ev.clientX - r.left) / r.width * d.w, i = 0;
      d.x.forEach(function (xx, k) { if (Math.abs(xx - vx) < Math.abs(d.x[i] - vx)) i = k; });
      var cur = svg.querySelector('.ac-cur'), pk = svg.querySelector('.ac-peak'); if (!cur) return;
      cur.style.display = ''; if (pk) pk.style.display = 'none';
      var ln = cur.querySelector('line'); ln.setAttribute('x1', d.x[i]); ln.setAttribute('x2', d.x[i]);
      var c1 = cur.querySelector('.ac-c1'); c1.setAttribute('cx', d.x[i]); c1.setAttribute('cy', d.y[i]);
      var c2 = cur.querySelector('.ac-c2'); if (c2) { c2.setAttribute('cx', d.x[i]); c2.setAttribute('cy', d.y2[i]); }
      var t = cur.querySelector('.ac-t'), bg = cur.querySelector('.ac-bg'); t.textContent = d.t[i];
      var tw = Math.max(40, d.t[i].length * 6.3 + 20), cx = Math.max(tw / 2 + 2, Math.min(d.w - tw / 2 - 2, d.x[i]));
      t.setAttribute('x', cx); bg.setAttribute('x', cx - tw / 2); bg.setAttribute('width', tw);
    };
    var acHide = function (svg) { var cur = svg.querySelector('.ac-cur'), pk = svg.querySelector('.ac-peak'); if (cur) cur.style.display = 'none'; if (pk) pk.style.display = ''; };
    document.addEventListener('pointermove', function (ev) { var svg = ev.target && ev.target.closest && ev.target.closest('svg[data-ac]'); if (svg) acShow(svg, ev); });
    document.addEventListener('pointerdown', function (ev) {
      var svg = ev.target && ev.target.closest && ev.target.closest('svg[data-ac]');
      Array.prototype.forEach.call(document.querySelectorAll('svg[data-ac]'), function (o) { if (o !== svg) acHide(o); });
      if (svg) acShow(svg, ev);
    });
    document.addEventListener('pointerout', function (ev) {
      var svg = ev.target && ev.target.closest && ev.target.closest('svg[data-ac]');
      if (svg && ev.pointerType === 'mouse' && !(ev.relatedTarget && svg.contains(ev.relatedTarget))) acHide(svg);
    });
  }
  // Ring and column charts for Growth › App (founder 2026-12-10: "the bars can they also be graphs or pie graphs"):
  // the portal's chart greens, figures in the page's type. Touch or move over a slice or a column for its figures.
  var SHADES = ['var(--chart-data-dark)', 'var(--chart-data)', 'var(--chart-data-mid)', 'var(--chart-data-soft)'];
  function ring(parts, word, note) {
    var list = parts.filter(function (x) { return num(x.value) > 0; }), total = list.reduce(function (t, x) { return t + num(x.value); }, 0);
    var R = 56, C = 2 * Math.PI * R, at = 0;
    var slices = total ? list.map(function (x, i) {
      var len = num(x.value) / total * C, pc = Math.round(num(x.value) / total * 100);
      var c = '<circle cx="80" cy="80" r="' + R + '" fill="none" stroke="' + (x.color || SHADES[parts.indexOf(x) % SHADES.length]) + '" stroke-width="22" stroke-dasharray="' + Math.max(0, len - (list.length > 1 ? 1.5 : 0)).toFixed(2) + ' ' + C.toFixed(2) + '" stroke-dashoffset="' + (-at).toFixed(2) + '" transform="rotate(-90 80 80)" data-dn-b="' + esc(count(x.value)) + '" data-dn-s="' + esc(x.label + ' · ' + pc + '%') + '" style="cursor:pointer"/>';
      at += len; return c;
    }).join('') : '<circle cx="80" cy="80" r="' + R + '" fill="none" stroke="var(--line)" stroke-width="22"/>';
    var key = '<div class="dev-l" style="flex-direction:column;gap:6px;margin:0">' + parts.map(function (x, i) { var pc = total ? Math.round(num(x.value) / total * 100) : 0; return '<span><em style="background:' + (x.color || SHADES[i % SHADES.length]) + '"></em>' + esc(x.label + ' ' + count(x.value) + (total ? ' · ' + pc + '%' : '')) + '</span>'; }).join('') + '</div>';
    return '<div style="display:flex;align-items:center;gap:16px;flex-wrap:wrap;margin-top:10px">' +
      '<svg viewBox="0 0 160 160" style="width:132px;height:132px;flex:none;touch-action:pan-y" role="img" aria-label="' + esc(word) + '" data-dn data-dn-b0="' + esc(count(total)) + '" data-dn-s0="' + esc(word) + '">' + slices +
      '<text class="dn-b" x="80" y="80" text-anchor="middle" font-size="24" font-weight="600" fill="var(--ink)">' + esc(count(total)) + '</text><text class="dn-s" x="80" y="100" text-anchor="middle" font-size="11" fill="var(--muted)">' + esc(word) + '</text></svg>' +
      '<div style="min-width:0;flex:1">' + key + (note ? '<div class="fine" style="margin-top:8px">' + esc(note) + '</div>' : '') + '</div></div>';
  }
  function columns(items, fmt, aria) {
    // a few columns get a narrower drawing so their words stay readable in a narrow card
    // f: wide drawings shrink more on screen, so their words are drawn larger to land at the same size
    var n = items.length || 1, W = Math.min(640, Math.max(320, n * 128)), f = Math.max(1, W / 440), H = n <= 3 ? 150 : 210, T = 44 * f, B = 28 * f, gap = 18, cw = Math.min(90, (W - gap * (n + 1)) / n), start = (W - (cw * n + gap * (n - 1))) / 2;
    var max = Math.max.apply(null, items.map(function (x) { return num(x.value); }).concat([1]));
    var short = function (t) { t = String(t || ''); var room = Math.max(6, Math.floor((cw + gap - 4) / (6.2 * f))); return t.length > room ? t.slice(0, room - 1) + '\u2026' : t; };
    return '<svg viewBox="0 0 ' + W + ' ' + H + '" style="width:100%;max-width:' + Math.round(W * 1.5) + 'px;height:auto;display:block;margin:10px auto 0;touch-action:pan-y" role="img" aria-label="' + esc(aria) + '" data-cols data-f="' + f.toFixed(2) + '">' +
      '<line x1="0" x2="' + W + '" y1="' + (H - B) + '" y2="' + (H - B) + '" stroke="var(--line)"/>' +
      items.map(function (x, i) {
        var h = Math.max(3, num(x.value) / max * (H - T - B)), cx = start + i * (cw + gap);
        return '<g data-col-t="' + esc(x.label + ' · ' + fmt(x.value) + (x.note ? ' · ' + x.note : '')) + '" style="cursor:pointer"><rect x="' + cx.toFixed(1) + '" y="' + (H - B - h).toFixed(1) + '" width="' + cw.toFixed(1) + '" height="' + h.toFixed(1) + '" rx="6" fill="' + (x.color || (i === 0 ? 'var(--chart-data)' : 'var(--chart-data-mid)')) + '"/>' +
          '<rect x="' + cx.toFixed(1) + '" y="0" width="' + cw.toFixed(1) + '" height="' + (H - B) + '" fill="transparent"/>' +
          '<text x="' + (cx + cw / 2).toFixed(1) + '" y="' + (H - B - h - 7 * f).toFixed(1) + '" text-anchor="middle" font-size="' + (13 * f).toFixed(1) + '" font-weight="600" fill="var(--ink)">' + esc(fmt(x.value)) + '</text>' +
          '<text x="' + (cx + cw / 2).toFixed(1) + '" y="' + (H - 9 * f).toFixed(1) + '" text-anchor="middle" font-size="' + (11 * f).toFixed(1) + '" fill="var(--muted)">' + esc(short(x.label)) + '</text></g>';
      }).join('') +
      '<g class="col-tip" style="display:none" pointer-events="none"><rect y="2" height="' + (20 * f).toFixed(1) + '" rx="' + (10 * f).toFixed(1) + '" fill="var(--ink)"/><text y="' + (2 + 14 * f).toFixed(1) + '" font-size="' + (11.5 * f).toFixed(1) + '" fill="var(--card)" text-anchor="middle"></text></g></svg>';
  }
  if (!window.__dnListen) {
    window.__dnListen = true;
    var dnReset = function (svg) { svg.querySelector('.dn-b').textContent = svg.getAttribute('data-dn-b0'); svg.querySelector('.dn-s').textContent = svg.getAttribute('data-dn-s0'); Array.prototype.forEach.call(svg.querySelectorAll('circle[data-dn-b]'), function (c) { c.style.opacity = ''; }); };
    var colReset = function (svg) { svg.querySelector('.col-tip').style.display = 'none'; Array.prototype.forEach.call(svg.querySelectorAll('[data-col-t] rect'), function (r) { r.style.opacity = ''; }); };
    var dnPick = function (ev) {
      var t = ev.target; if (!t || !t.closest) return;
      var slice = t.closest('circle[data-dn-b]'), col = t.closest('[data-col-t]');
      if (slice) { var svg = slice.ownerSVGElement; svg.querySelector('.dn-b').textContent = slice.getAttribute('data-dn-b'); svg.querySelector('.dn-s').textContent = slice.getAttribute('data-dn-s'); Array.prototype.forEach.call(svg.querySelectorAll('circle[data-dn-b]'), function (c) { c.style.opacity = c === slice ? '' : '.35'; }); }
      if (col) {
        var sv = col.ownerSVGElement, tip = sv.querySelector('.col-tip'), txt = tip.querySelector('text'), bg = tip.querySelector('rect'), bar = col.querySelector('rect');
        var label = col.getAttribute('data-col-t'), vw = sv.viewBox.baseVal.width, ff = +(sv.getAttribute('data-f') || 1), tw = (label.length * 6.3 + 20) * ff, cx = Math.max(tw / 2 + 2, Math.min(vw - tw / 2 - 2, +bar.getAttribute('x') + +bar.getAttribute('width') / 2));
        txt.textContent = label; txt.setAttribute('x', cx); bg.setAttribute('x', cx - tw / 2); bg.setAttribute('width', tw); tip.style.display = '';
        Array.prototype.forEach.call(sv.querySelectorAll('[data-col-t]'), function (g) { g.querySelector('rect').style.opacity = g === col ? '' : '.45'; });
      }
    };
    document.addEventListener('pointerover', dnPick);
    document.addEventListener('pointerdown', function (ev) {
      var inside = ev.target && ev.target.closest && ev.target.closest('svg[data-dn],svg[data-cols]');
      Array.prototype.forEach.call(document.querySelectorAll('svg[data-dn]'), function (o) { if (o !== inside) dnReset(o); });
      Array.prototype.forEach.call(document.querySelectorAll('svg[data-cols]'), function (o) { if (o !== inside) colReset(o); });
      dnPick(ev);
    });
    document.addEventListener('pointerout', function (ev) {
      if (ev.pointerType !== 'mouse') return;
      var svg = ev.target && ev.target.closest && ev.target.closest('svg[data-dn],svg[data-cols]');
      if (!svg || (ev.relatedTarget && svg.contains(ev.relatedTarget))) return;
      if (svg.hasAttribute('data-dn')) dnReset(svg); else colReset(svg);
    });
  }
  var ANALYTIC_CSS = '<style>.wks{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:10px;margin-bottom:14px}.wk{background:var(--card);border-radius:16px;padding:12px 14px}.wk b{display:block;font-size:24px}.wk span{color:var(--muted);font-size:12px}' +
      '.hb{display:grid;gap:8px;margin-top:8px}.hb-row{display:grid;grid-template-columns:minmax(0,1.3fr) 2fr auto;gap:10px;align-items:center;font-size:13px}.hb-l{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.hb-t{background:var(--line);border-radius:6px;height:10px;overflow:hidden}.hb-t i{display:block;height:100%;border-radius:6px;background:var(--chart-data-mid)}.hb-row b{font-size:12.5px;min-width:44px;text-align:right}' +
      '.dev{display:flex;height:16px;border-radius:8px;overflow:hidden;margin-top:12px;background:var(--line)}.dev i{display:block;height:100%}.dev-l{display:flex;gap:14px;flex-wrap:wrap;margin-top:8px;font-size:12.5px}.dev-l em{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px;vertical-align:-1px}</style>';
  function websiteSubview() {
    var a = (L().analytics && L().analytics.analytics) || null;
    if (!a) return subview('<div class="rows">' + row('ob-globe', 'Loading website traffic', 'From Google Analytics', 'off', 'Loading') + '</div>');
    var ga = a.ga4 || {}, s = ga.summary || {}, eng = ga.engagement || {}, it = (a.internal && a.internal.totals) || {};
    if (!ga.configured || ga.error && !arr(ga.trend).length) return subview('<div class="rows">' + row('ob-globe', 'Google Analytics is not connected', ga.error || 'Set it up under Admin › Settings', 'wait', 'Set up') + '</div>');
    var days = arr(ga.trend);
    // Redrawn 2026-12-10 like Growth › App (founder: "do the same website and crm"): each figure against the days
    // before, the steps from visit to church as columns, where visitors come from and what they use as rings.
    var pv = ga.previous || null;
    var vs = function (cur, prev) { if (!pv) return ''; if (!prev) return cur ? 'new this period' : ''; var d = Math.round((num(cur) - num(prev)) / num(prev) * 100); return (d > 0 ? 'up ' + d + '%' : d < 0 ? 'down ' + (-d) + '%' : 'same as') + ' on the ' + (days.length || 30) + ' days before'; };
    var mins = Math.floor(num(eng.averageSessionSeconds) / 60), secs = Math.round(num(eng.averageSessionSeconds) % 60);
    var kpi = function (v, l, d) { return '<div class="wk"><b class="num">' + esc(v) + '</b><span>' + esc(l) + '</span>' + (d ? '<span style="display:block;margin-top:2px">' + esc(d) + '</span>' : '') + '</div>'; };
    var kpis = '<div class="wks">' + kpi(count(s.activeUsers), 'visitors', vs(s.activeUsers, pv && pv.activeUsers)) + kpi(count(s.newUsers), 'new visitors', vs(s.newUsers, pv && pv.newUsers)) + kpi(count(s.sessions), 'visits', vs(s.sessions, pv && pv.sessions)) + kpi(count(s.pageViews), 'pages viewed', vs(s.pageViews, pv && pv.pageViews)) +
      (ga.engagement ? kpi(mins + 'm ' + String(secs).padStart(2, '0') + 's', 'average visit', num(eng.pagesPerSession) ? (Math.round(num(eng.pagesPerSession) * 10) / 10) + ' pages a visit' : '') + kpi(Math.round(num(eng.engagementRate) * 100) + '%', 'stayed and read') : '') + '</div>';
    var visitors = num(s.activeUsers), demos = num(it.demoBookings), signups = num(it.trialStarts);
    var pct = function (a_, b_) { return b_ ? (Math.round(a_ / b_ * 1000) / 10) + '%' : '-'; };
    var funnel = columns([{ label: 'Visited', value: visitors }, { label: 'Booked a demo', value: demos, note: pct(demos, visitors) + ' of visitors' }, { label: 'Started sign-up', value: signups, note: pct(signups, visitors) + ' of visitors' }], count, 'From visit to church') +
      '<div class="fine" style="margin-top:6px">' + esc(pct(demos, visitors) + ' of visitors booked a demo · ' + pct(signups, visitors) + ' started signing a church up') + '</div>';
    var devWord = { mobile: 'Phone', desktop: 'Computer', tablet: 'Tablet' };
    var devices = ring(arr(ga.devices).map(function (d) { return { label: devWord[String(d.device).toLowerCase()] || label(d.device), value: num(d.activeUsers) }; }), 'visitors');
    var pages = arr(ga.topPages).slice(0, 7).map(function (p_) { return { label: p_.pagePath === '/' ? 'Home page' : p_.pagePath, value: num(p_.pageViews), note: count(p_.activeUsers) + ' visitors' }; });
    var chs = arr(ga.channels).slice(0, 6), chOther = arr(ga.channels).slice(6).reduce(function (t, c) { return t + num(c.sessions); }, 0);
    var channels = ring(chs.slice(0, 3).map(function (c) { return { label: c.channel, value: num(c.sessions) }; }).concat(chs.length > 3 || chOther ? [{ label: 'Other', color: 'var(--muted)', value: chs.slice(3).reduce(function (t, c) { return t + num(c.sessions); }, 0) + chOther }] : []), 'visits', 'Organic search is Google; Direct is typed in or from WhatsApp; Referral is other websites');
    var cities = arr(ga.cities).filter(function (c) { return c.city !== '(not set)'; }).slice(0, 8).map(function (c) { return { label: c.city, value: num(c.activeUsers), note: c.region || '' }; });
    var open = ga.links && ga.links.reportsUrl ? '<a class="chip" href="' + esc(ga.links.reportsUrl) + '" target="_blank" rel="noopener" style="margin-top:10px;display:inline-flex">Open Google Analytics</a>' : '';
    var plain = function (title, sub, inner) { return '<section class="card sunset"><h3>' + esc(title) + '</h3>' + (sub ? '<div class="sub">' + esc(sub) + '</div>' : '') + inner + '</section>'; };
    return subview(ANALYTIC_CSS + kpis +
      '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' +
      plain('Visitors each day', 'Last ' + (days.length || 30) + ' days · solid all visitors, dashed new ones', areaChart(days, 'activeUsers', 'newUsers', 'Visitors each day', ['visitor', 'visitors', 'new visitor', 'new visitors']) + open) +
      plain('From visit to church', 'The last ' + (days.length || 30) + ' days', funnel) +
      plain('Pages people read', 'Most viewed', pages.length ? columns(pages, count, 'Pages people read') : '<div class="fine">No pages yet</div>') +
      plain('Where they come from', 'Share of visits', arr(ga.channels).length ? channels : '<div class="fine">No data yet</div>') +
      plain('Where they are', 'Visitors by city', cities.length ? columns(cities, count, 'Visitors by city') : '<div class="fine">No city data yet</div>') +
      plain('What they use', 'Visitors by device', arr(ga.devices).length ? devices : '<div class="fine">No data yet</div>') +
      '</div>');
  }

  /* ---------- App: downloads from both stores and who is on the app (founder 2026-10-15: 'can i get stats of people
     downloading app' → 'build app card'). Store numbers are read every six hours into the server; a store that is not
     connected yet says what it is waiting for. ---------- */
  // Redrawn 2026-12-10 twice. First (founder: "so confusing … data not clear") plain figures; then ("the page is not
  // analytical it looks like a information page") in the Website page's language: each figure set against the 30 days
  // before, the weeks as a line, the steps from download to using it as rates, Android against iPhone, and the
  // churches ranked by how much of each is on the app. Store reading only shows when it has a problem.
  // cards here open nothing, so they carry no corner button (as on Facilities and Diary)
  function plainCard(title, sub, inner) { return '<section class="card sunset"><h3>' + esc(title) + '</h3>' + (sub ? '<div class="sub">' + esc(sub) + '</div>' : '') + inner + '</section>'; }
  function appSubview() {
    var a = L().appStats || null;
    if (!a || !a.stores) return subview('<div class="rows">' + row('ob-globe', 'Loading app numbers', 'Google Play, the App Store and Churpay accounts', 'off', 'Loading') + '</div>');
    var p = a.stores.play || {}, s = a.stores.appStore || {}, acc = a.accounts || {};
    var reading = function (st) { return !(st.connected === false || (st.lastError && !st.lastOkAt)); };
    var rate = function (x, y) { return y ? Math.round(x / y * 100) + '%' : '-'; };
    var vs = function (cur, prev) { if (!prev) return cur ? 'new this month' : 'none in the 30 days before'; var d = Math.round((cur - prev) / prev * 100); return (d > 0 ? 'up ' + d + '%' : d < 0 ? 'down ' + (-d) + '%' : 'same as') + ' on the 30 days before'; };
    var phone = function (k) { return arr(a.phones).filter(function (ph) { return String(ph.platform).toLowerCase() === k; })[0] || {}; };
    var android = phone('android'), huawei = phone('huawei'), iphone = phone('ios');
    var opened30 = arr(a.phones).reduce(function (t, ph) { return t + num(ph.active30); }, 0), opened7 = arr(a.phones).reduce(function (t, ph) { return t + num(ph.active7); }, 0);
    var dl30 = num(p.last30) + num(s.last30), dlPrev = num(p.prev30) + num(s.prev30);
    // accounts come from every phone, so the rate needs every store's downloads
    var bothStores = reading(p) && reading(s);
    var kpi = function (v, l, d) { return '<div class="wk"><b class="num">' + esc(v) + '</b><span>' + esc(l) + '</span>' + (d ? '<span style="display:block;margin-top:2px">' + esc(d) + '</span>' : '') + '</div>'; };
    var kpis = '<div class="wks">' +
      kpi(count(dl30), 'downloads, 30 days', vs(dl30, dlPrev) + (reading(s) ? '' : ' · Android only')) +
      kpi(count(acc.new30), 'new accounts, 30 days', vs(num(acc.new30), num(acc.prev30))) +
      (bothStores ? kpi(rate(num(acc.new30), dl30), 'of downloads made an account') : kpi('-', 'of downloads made an account', 'shows when the App Store numbers come in')) +
      kpi(count(opened30), 'opened the app, 30 days', rate(opened30, num(acc.total)) + ' of ' + plural(acc.total, 'account', 'accounts')) +
      kpi(rate(opened7, opened30), 'came back this week', count(opened7) + ' opened it in 7 days') +
      (reading(p) ? kpi(rate(num(p.uninstalls30), num(p.last30)), 'removed it (Android)', count(p.uninstalls30) + ' removed · ' + count(p.last30) + ' downloaded') : '') +
      '</div>';
    var weeks = arr(a.weekly).map(function (w) { return { date: w.weekStart, downloads: num(w.play) + num(w.appStore), accounts: num(w.accounts) }; });
    var trend = plainCard('Downloads and new accounts each week', 'Last 12 weeks · solid downloads, dashed new accounts', areaChart(weeks, 'downloads', 'accounts', 'Downloads and new accounts each week', ['download', 'downloads', 'new account', 'new accounts', 'Week of ']));
    var funnel = (bothStores ? '<div class="fine">Last 30 days</div>' + columns([{ label: 'Downloaded', value: dl30 }, { label: 'Made an account', value: num(acc.new30), note: rate(num(acc.new30), dl30) + ' of downloads' }], count, 'Downloads against new accounts') : '<div class="fine">Downloads are Android only until the App Store numbers come in</div>') +
      '<div class="fine" style="margin-top:10px">Using it</div>' + columns([{ label: 'Have an account', value: num(acc.total) }, { label: 'Opened, 30 days', value: opened30, note: rate(opened30, num(acc.total)) + ' of accounts' }, { label: 'Opened, 7 days', value: opened7, note: rate(opened7, opened30) + ' of this month\u2019s' }], count, 'Accounts against people opening the app') +
      '<div class="fine" style="margin-top:6px">' + esc(rate(opened30, num(acc.total)) + ' of accounts used it this month · ' + rate(opened7, opened30) + ' of those came back this week') + '</div>';
    var steps = plainCard('From download to using it', 'Where people drop off', funnel);
    var installed = arr(a.installedTrend);
    var base = plainCard('Android phones with Churpay', installed.length ? 'Installed each day · last ' + installed.length + ' days · Google Play' : 'Google Play',
      installed.length > 1 ? areaChart(installed, 'activeDevices', null, 'Android phones with Churpay installed', ['phone', 'phones']) : '<div class="rows">' + (reading(p) ? row('ob-people', 'No daily count yet', 'Google Play sends it a few days late', 'off', '-') : row('ob-bell', 'Android numbers are not coming in', p.lastError || 'Not connected yet', 'wait', 'Waiting')) + '</div>');
    var problems = [[p, 'Android (Google Play)'], [s, 'iPhone (App Store)']].filter(function (x) { return !reading(x[0]) || x[0].lastError; })
      .map(function (x) { var st = x[0]; return row('ob-bell', x[1] + ' downloads are not coming in', st.lastError || (arr(st.missing).length ? 'The server is missing the App Store Connect ' + arr(st.missing).join(', ') : 'Not connected yet'), 'wait', 'Waiting'); }).join('');
    var updated = [p, s].filter(reading).map(function (st) { return st.lastOkAt; }).filter(Boolean).sort()[0];
    var kinds = plainCard('Android, Huawei and iPhone', 'Last 30 days',
      '<div class="fine">Downloads</div>' + ring([{ label: 'Android', value: reading(p) ? num(p.last30) : 0 }, { label: 'iPhone', value: reading(s) ? num(s.last30) : 0, color: SHADES[2] }], 'downloads', (reading(s) ? '' : 'iPhone numbers are not in yet · ') + 'Huawei AppGallery does not send its numbers to Churpay yet') +
      '<div class="fine" style="margin-top:14px">Opened the app</div>' + ring([{ label: 'Android', value: num(android.active30) }, { label: 'Huawei', value: num(huawei.active30) }, { label: 'iPhone', value: num(iphone.active30) }], 'people') +
      (problems ? '<div class="rows" style="margin-top:12px">' + problems + '</div>' : '') +
      (updated ? '<div class="fine" style="margin-top:12px">' + esc('Store numbers updated ' + (K.ago(updated) || 'today') + ' · read every six hours') + '</div>' : ''));
    var ch = arr(a.churches).map(function (c) { return { name: c.name, counts: count(c.onApp) + ' of ' + count(c.people) + ' people', value: c.people ? Math.round(num(c.onApp) / num(c.people) * 100) : 0 }; }).sort(function (x, y) { return y.value - x.value; });
    var onApp = arr(a.churches).reduce(function (t, c) { return t + num(c.onApp); }, 0), people = arr(a.churches).reduce(function (t, c) { return t + num(c.people); }, 0);
    var churches = plainCard('Churches on the app', 'Share of each church\u2019s people with an account in the app',
      (ch.length ? columns(ch.slice(0, 8).map(function (c) { return { label: c.name, value: c.value, note: c.counts }; }), function (v) { return v + '%'; }, 'Share of each church on the app') + '<div class="fine" style="margin-top:8px">' + esc('Across these churches ' + rate(onApp, people) + ' of people are on the app · ' + plural(ch.filter(function (c) { return c.value >= 50; }).length, 'church is', 'churches are') + ' past half' + (ch.length > 8 ? ' · the top 8 of ' + ch.length + ' shown' : '')) + '</div>' : '<div class="fine">No church has app accounts yet</div>'));
    // versions in use (founder 2026-12-10: "and versions that are active we need to see"): phones report it when they
    // register for notifications, so a phone on an app older than that shows as "Version not sent yet"
    var dayShort = function (v) { var d = K.dt(v); return d ? d.getDate() + ' ' + d.toLocaleDateString('en-ZA', { month: 'short' }) : ''; };
    var vparts = function (v) { return String(v || '0').split('.').map(Number); };
    var newer = function (x, y) { var a_ = vparts(x.version), b_ = vparts(y.version); for (var i = 0; i < Math.max(a_.length, b_.length); i++) { if ((a_[i] || 0) !== (b_[i] || 0)) return (a_[i] || 0) - (b_[i] || 0); } return String(x.updateDay || '').localeCompare(String(y.updateDay || '')); };
    var vlist = arr(a.versions);
    var known = vlist.filter(function (v) { return v.version; });
    var vtotal = vlist.reduce(function (t, v) { return t + num(v.people); }, 0);
    var vname = function (v) { return v.version ? (({ ios: 'iPhone ', android: 'Android ', huawei: 'Huawei ' })[v.platform] || '') + v.version + (v.updateDay ? ' · update of ' + dayShort(v.updateDay) : ' · as installed') : 'Version not sent yet'; };
    var latest = {}; known.forEach(function (v) { if (!latest[v.platform] || newer(v, latest[v.platform]) > 0) latest[v.platform] = v; });
    var onLatest = known.filter(function (v) { var l = latest[v.platform]; return l && v.version === l.version && v.updateDay === l.updateDay; }).reduce(function (t, v) { return t + num(v.people); }, 0);
    var vsorted = vlist.slice().sort(function (x, y) { return num(y.people) - num(x.people); });
    var vparts = vsorted.slice(0, 3).map(function (v) { return { label: vname(v), value: num(v.people) }; });
    if (vsorted.length > 3) vparts.push({ label: 'Other versions', color: 'var(--muted)', value: vsorted.slice(3).reduce(function (t, v) { return t + num(v.people); }, 0) });
    var versions = plainCard('Versions in use', 'Phones that opened the app in the last 30 days',
      vtotal ? ring(vparts, 'phones', known.length ? rate(onLatest, vtotal) + ' are on the newest version · ' + plural(vlist.length, 'version', 'versions') + ' in use' : 'Phones send their version from the next app update, as they open it')
        : '<div class="fine">No phone has opened the app in the last 30 days</div>');
    return subview(ANALYTIC_CSS + kpis +
      '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + trend + steps + base + kinds + '</div>' +
      '<div class="nv-grid hy2" style="grid-template-columns:1fr 1fr;margin-top:14px">' + versions + churches + '</div>');
  }

  /* ---------- CRM (its own tab since 2026-09-27): the month, the funnel, what needs someone, demos, the team, wins ---------- */
  function report() { return L().salesReport || null; }
  // the full list, read after the report (so both count the same leads); this week's list until it arrives
  function allLeads() { return L().salesAll ? arr(L().salesAll.leads) : leads(); }
  function openLeads() { return allLeads().filter(function (l) { return l.stage !== 'WON' && l.stage !== 'LOST'; }); }
  function crmCounts() { return (L().salesAll && L().salesAll.counts) || leadCounts(); }
  function booked() { var now = Date.now(); return openLeads().filter(function (l) { var d = K.dt(l.nextStepAt); return l.stage === 'DEMO' && d && d.getTime() >= now; }); }
  function openCount() { var st = (report() || {}).stages; return st ? STAGES.reduce(function (n, s) { return n + num(st[s[0]]); }, 0) : num(crmCounts().followup) + num(crmCounts().booked); }
  // a card corner that does what the CRM's own buttons do: open a filter, the team, the report
  function act(selector, word) { return 'data-hero-act="' + esc('#suSalesCrm ' + selector) + '" data-word="' + esc(word) + '"'; }
  function leadAttr(l) { return ' data-crm-lead="' + esc(l.id) + '"'; }
  var STAGES = [['NEW', 'New', 'Not contacted yet', 'ob-people', 'new'], ['CONTACTED', 'Contacted', 'Spoken to, no demo yet', 'ob-bell', 'wait'], ['DEMO', 'Demo', 'Demo booked or done', 'ob-cal', 'wait'], ['ONBOARDING', 'Onboarding', 'Signing up', 'ob-cert', 'wait'], ['TRIAL', 'On trial', 'Using Churpay on a free period', 'ob-church', 'ok']];
  function when(v) { var d = K.dt(v); return d ? K.dayWeek(v).split(' ')[0] + ' ' + d.getDate() + ' ' + d.toLocaleDateString('en-ZA', { month: 'short' }) + ' · ' + K.hhmm(v) : ''; }
  function crmOverview() {
    if (!L().loaded) return '';
    var r = report() || {}; var t = r.target || {}; var st = r.stages || {}; var now = Date.now();
    var open = openCount();
    var overdue = openLeads().filter(function (l) { var d = K.dt(l.nextStepAt); return d && d.getTime() < now; });
    var ownerless = openLeads().filter(function (l) { return !l.ownerEmail && overdue.indexOf(l) < 0; });
    var needs = overdue.concat(ownerless);
    var demos = booked().slice().sort(function (a, b) { return String(a.nextStepAt).localeCompare(String(b.nextStepAt)); });
    var reps = arr(r.byRep); var monthly = arr(r.monthly);
    var series = monthly.map(function (m) { var d = new Date(m.month + '-01T12:00:00'); return { label: d.toLocaleDateString('en-ZA', { month: 'short' }), value: num(m.won) }; });
    var monthCard = num(t.target)
      ? big(count(t.won), 'of ' + plural(t.target, 'paid church', 'paid churches') + ' this month') + bricks(pct(t.won, t.target), 10) + kpis2([['Likely by month end', String(t.forecast != null ? t.forecast : t.won)], ['Still to win', count(t.gap)]])
      : big(count(t.won), plural(t.won, 'paid church', 'paid churches').replace(/^\S+ /, '') + ' this month') + '<div class="rows">' + row('ob-cert', 'No monthly target yet', 'Give each rep a target under Sales team', 'off', 'Not set') + '</div>';
    var conv = r.conversion || {};
    void monthCard; void series; void demos;
    // CRM demo (4kgjZmikr5tbb7EZQYmhEX): the month's target with three figures, Today and the funnel side by side,
    // then the team as a table
    var end = new Date(); end = new Date(end.getFullYear(), end.getMonth() + 1, 0); var daysLeft = Math.max(0, Math.ceil((end.getTime() - now) / 864e5));
    var notes30 = reps.reduce(function (n, p) { return n + num(p.activities30d); }, 0);
    var target = num(t.target);
    var targetCard = '<section class="card sunset crm-target"><div class="crm-target-main"><span class="hd-label">' + esc(K.monthName()) + ' · ' + plural(daysLeft, 'day left', 'days left') + '</span>' +
      '<div class="crm-big"><b class="num">' + count(t.won) + '</b><span>' + (target ? 'of ' + plural(target, 'paying church', 'paying churches') : plural(t.won, 'paying church', 'paying churches').replace(/^\S+ /, '') + ' this month') + '</span></div>' +
      (target ? bricks(pct(t.won, target), 10) : '') +
      '<p class="fine">' + esc(target ? 'Likely ' + count(t.forecast != null ? t.forecast : t.won) + ' by month end · ' + count(t.gap) + ' still to win' + (conv.rate != null ? ' · win rate ' + conv.rate + '%' : '') : 'No monthly target yet · give each rep a target under Sales team') + '</p></div>' +
      '<div class="crm-target-figs">' +
      '<div class="ov-tile"><span>Calls and notes</span><b class="num">' + count(notes30) + '</b><small>last 30 days</small></div>' +
      '<div class="ov-tile"><span>Demos booked</span><b class="num">' + count(booked().length) + '</b><small>' + plural(num(st.DEMO), 'church', 'churches') + ' at demo</small></div>' +
      // Founder 2026-11-22: "Signing up 0 / 2 churches on trial not working". The big figure counted only churches still
      // filling in the form, so two churches that HAD signed up read as nought. It now counts every church that has
      // signed up and is not paying yet; the line under it says how many are still finishing and how many are on trial.
      '<div class="ov-tile"><span>Signed up</span><b class="num">' + count(num(st.ONBOARDING) + num(st.TRIAL)) + '</b><small>' + count(num(st.TRIAL)) + ' on trial · ' + count(num(st.ONBOARDING)) + ' finishing sign-up</small></div>' +
      '</div></section>';
    var todayRows = needs.slice(0, 7).map(function (l) { var late = overdue.indexOf(l) >= 0; return row(late ? 'ob-call' : 'ob-people', l.churchName || 'Lead', late ? (l.nextStep || 'Next step') + ' · was due ' + when(l.nextStepAt) + (l.ownerName ? ' · ' + l.ownerName : '') : 'No rep yet · ' + label(l.source), late ? 'late' : 'wait', late ? 'Late' : 'No rep', leadAttr(l)); }).join('') || row('ob-cal', 'Nothing due', 'Every next step is in the future', 'ok', 'Clear');
    var funnel = STAGES.map(function (s) { return [s[1], num(st[s[0]])]; }).concat([['Paying this month', num(t.won)]]);
    var fMax = Math.max.apply(null, funnel.map(function (f) { return f[1]; }).concat([1]));
    // as columns since 2026-12-10 (founder: "do the same website and crm"); touch one for how many went on to the next
    var funnelHtml = columns(funnel.map(function (f, i) { var nx = funnel[i + 1]; return { label: f[0], value: f[1], color: i === funnel.length - 1 ? 'var(--chart-data-dark)' : null, note: i < STAGES.length - 1 && nx && f[1] ? nx[0] + ' next: ' + count(nx[1]) + ' (' + Math.round(nx[1] / f[1] * 100) + '%)' : '' }; }), count, 'Open churches by stage');
    // the six months, where leads come from, why churches say no and the team's work: all from the same report
    var monthsLine = monthly.map(function (m) { var d = new Date(m.month + '-01T12:00:00'); return { date: m.month + '-01', label: d.toLocaleDateString('en-ZA', { month: 'short' }), created: num(m.created), won: num(m.won) }; });
    var newLeads = monthly.reduce(function (t, m) { return t + num(m.created); }, 0), wonAll = monthly.reduce(function (t, m) { return t + num(m.won); }, 0);
    var srcs = arr(r.sources).slice().sort(function (x, y) { return num(y.n) - num(x.n); });
    var srcParts = srcs.slice(0, 3).map(function (x) { return { label: label(x.source || 'Other'), value: num(x.n) }; });
    if (srcs.length > 3) srcParts.push({ label: 'Other sources', color: 'var(--muted)', value: srcs.slice(3).reduce(function (t, x) { return t + num(x.n); }, 0) });
    var bestSrc = srcs.filter(function (x) { return num(x.n) >= 5; }).sort(function (x, y) { return num(y.won) / num(y.n) - num(x.won) / num(x.n); })[0];
    var lost = arr(r.lostReasons), lostParts = lost.slice(0, 3).map(function (x) { return { label: x.reason, value: num(x.n) }; });
    if (lost.length > 3) lostParts.push({ label: 'Other reasons', color: 'var(--muted)', value: lost.slice(3).reduce(function (t, x) { return t + num(x.n); }, 0) });
    var plainC = function (title, sub, inner) { return '<section class="card sunset"><h3>' + esc(title) + '</h3>' + (sub ? '<div class="sub">' + esc(sub) + '</div>' : '') + inner + '</section>'; };
    var charts = '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr;margin-top:14px">' +
      plainC('New leads and wins each month', 'Last ' + plural(monthly.length, 'month', 'months') + ' · solid new leads, dashed paying churches won', monthsLine.length > 1 ? areaChart(monthsLine, 'created', 'won', 'New leads and wins each month', ['new lead', 'new leads', 'win', 'wins']) + '<div class="fine" style="margin-top:6px">' + esc(count(newLeads) + ' new leads and ' + count(wonAll) + ' won in these months' + (conv.avgDaysToWon ? ' · a win takes ' + plural(conv.avgDaysToWon, 'day', 'days') + ' on average' : '')) + '</div>' : '<div class="fine">Not enough months yet</div>') +
      plainC('Where leads come from', 'Every lead', srcParts.length ? ring(srcParts, 'leads', 'Won: ' + srcs.slice(0, 3).map(function (x) { return label(x.source || 'Other') + ' ' + (num(x.n) ? Math.round(num(x.won) / num(x.n) * 100) : 0) + '%'; }).join(' · ') + (bestSrc ? '. ' + label(bestSrc.source) + ' wins most often.' : '')) : '<div class="fine">No leads yet</div>') +
      plainC('The team, last 30 days', 'Calls and notes by each rep', reps.filter(function (p) { return num(p.activities30d) || num(p.open) || num(p.won30d); }).length ? columns(reps.filter(function (p) { return num(p.activities30d) || num(p.open) || num(p.won30d); }).map(function (p) { return { label: String(p.name || p.email || 'Rep'), value: num(p.activities30d), note: count(p.won30d) + ' won · ' + count(p.open) + ' open leads' }; }), count, 'Calls and notes by rep') : '<div class="fine">No reps yet</div>') +
      plainC('Why churches said no', 'Every lost lead', lostParts.length ? ring(lostParts, 'lost') : '<div class="fine">No church has said no yet</div>') +
      '</div>';
    var repTable = reps.length ? '<section class="card sunset crm-reps"><table class="tbl full"><thead><tr><th>Rep</th><th class="r">Open leads</th><th class="r">Calls and notes · 30 days</th><th class="r">Won · 30 days</th><th>Status</th><th></th></tr></thead><tbody>' +
      reps.map(function (p) { var won = num(p.won30d); return '<tr><td><span class="av">' + esc(String(p.name || p.email || '?').split(/\s+/).map(function (w) { return w[0]; }).join('').slice(0, 2).toUpperCase()) + '</span>' + esc(p.name || p.email) + '</td><td class="r num">' + count(p.open) + '</td><td class="r num">' + count(p.activities30d) + '</td><td class="r num">' + count(won) + '</td><td>' + (won ? '<span class="stw-in">On track</span>' : '<span class="stw-in need">No wins</span>') + '</td><td class="r"><a class="rowbtn" ' + act('[data-crm="team"]', 'Team') + '>Sales team</a></td></tr>'; }).join('') +
      '</tbody></table></section>' : '';
    return overview(
      targetCard +
      '<div class="nv-grid hy2">' +
      card('', 'Today', needs.length ? plural(needs.length, 'step due', 'steps due') + ', late ones first' : 'Nothing due', '<div class="rows">' + todayRows + '</div>', act('[data-view="followup"]', 'This week')) +
      card('', 'From lead to paying', 'Every open church, by stage', funnelHtml, act('[data-crm="report"]', 'Report')) +
      '</div>' + charts + repTable);
  }
  /* ---------- plan vs actual: the growth plan's monthly figures against what really happened ---------- */
  // From the 2027 growth plan (brand/documents, 29 Sep 2026, reps at 10 paying + 5 free churches a month): churches and
  // Churpay revenue (rand) per month.
  var PLAN = { '2026-10': [10, 6300], '2026-11': [25, 21000], '2026-12': [39, 35500], '2027-01': [69, 55200], '2027-02': [128, 109400], '2027-03': [186, 162800], '2027-04': [243, 215400], '2027-05': [299, 267300], '2027-06': [355, 318300], '2027-07': [460, 406600], '2027-08': [543, 479200], '2027-09': [625, 550800], '2027-10': [760, 666500], '2027-11': [839, 735200], '2027-12': [916, 802900] };
  function planActual() { return L().salesPlan || null; }
  function monthsSince(v) { var d = K.dt(v); if (!d) return 0; var n = new Date(); return (n.getFullYear() - d.getFullYear()) * 12 + n.getMonth() - d.getMonth(); }
  function planVsActual() {
    var p = planActual(); if (!p) return subview('<div class="rows">' + row('ob-cal', 'Loading plan vs actual', 'Churches giving online each month, against the growth plan', 'off', 'Loading') + '</div>');
    var ms = arr(p.monthly); if (!ms.length) return '';
    var now = ms[ms.length - 1]; var done = ms.slice(0, -1);
    var rev = function (m) { return num(m.fees) + num(m.subscriptions); };
    var rows = ms.slice().reverse().map(function (m) {
      var plan = PLAN[m.month] || null; var d = new Date(m.month + '-01T12:00:00');
      var name = d.toLocaleDateString('en-ZA', { month: 'short', year: 'numeric' }) + (m === now ? ' · so far' : '');
      return '<tr><td>' + esc(name) + '</td>' +
        '<td class="r">' + esc(count(m.live) + (plan ? ' / ' + count(plan[0]) : '')) + '</td>' +
        '<td class="r">' + esc(count(m.newLive)) + '</td>' +
        '<td class="r">' + esc(num(m.live) ? String(Math.round(num(m.givers) / num(m.live))) : '-') + '</td>' +
        '<td class="r">' + esc(money(rev(m)) + (plan ? ' / ' + money(plan[1]) : '')) + '</td>' +
        '<td class="r">' + esc(num(m.live) ? money(rev(m) / num(m.live)) : '-') + '</td>' +
        '<td class="r">' + esc(num(m.livePrev) ? String(Math.round((num(m.stopped) / num(m.livePrev)) * 100)) : '-') + '</td></tr>';
    });
    // the hiring signals, from the last two complete months
    var reps = arr(p.reps).map(function (r) { var mm = arr(r.months); var a = mm[mm.length - 2] || {}, b = mm[mm.length - 3] || {}; return { name: r.name || r.email, since: monthsSince(r.startedAt), last: num(a.newLive), before: num(b.newLive) }; });
    var settled = reps.filter(function (r) { return r.since >= 2; });
    var ready = settled.filter(function (r) { return r.last >= 10 && r.before >= 10; });
    var coach = settled.filter(function (r) { return r.last < 5 && r.before < 5; });
    var last = done[done.length - 1] || {}; var lastPlan = PLAN[last.month];
    var avg = reps.length ? reps.reduce(function (n, r) { return n + r.last; }, 0) / reps.length : 0;
    var onPlan = avg >= 10 && (!lastPlan || rev(last) >= lastPlan[1]);
    var rb = arr(p.byProvince).reduce(function (n, x) { return n + num(x.richardsBay); }, 0);
    var provinces = arr(p.byProvince).map(function (x) { return x.province + ' ' + count(x.live); }).join(' · ');
    var signals =
      row('ob-people', 'Add a rep', settled.length ? count(ready.length) + ' of ' + plural(settled.length, 'rep', 'reps') + ' past month 2 brought 10+ new churches two months running' : 'Once reps are past month 2 and bring 10 new churches a month for 2 months', settled.length && ready.length === settled.length ? 'ok' : 'wait', settled.length && ready.length === settled.length ? 'Hire' : 'Not yet') +
      row('ob-bell', 'Coach', coach.length ? coach.map(function (r) { return r.name; }).join(', ') + ': under 5 new churches for 2 months' : 'Nobody under 5 new churches for 2 months', coach.length ? 'late' : 'ok', coach.length ? 'Ride along' : 'Clear') +
      row('ob-profile', 'Support officer', plural(now.live, 'church', 'churches') + ' giving this month · hire at about 150', num(now.live) >= 150 ? 'ok' : 'wait', num(now.live) >= 150 ? 'Hire' : 'Not yet') +
      row('ob-church', 'Richards Bay rep', plural(rb, 'Zululand church', 'Zululand churches') + ' giving this month · a rep when 3+ join a month', rb >= 3 ? 'ok' : 'wait', rb >= 3 ? 'Look again' : 'Remote') +
      row('ob-coins', 'Next hires (Eastern Cape, then 2028)', 'Reps average ' + (Math.round(avg * 10) / 10) + ' live churches a month; revenue ' + (lastPlan ? (rev(last) >= lastPlan[1] ? 'on or above' : 'below') + ' plan' : 'not in the plan yet'), onPlan ? 'ok' : 'wait', onPlan ? 'On track' : 'Hold') +
      row('ob-cert', 'Engineer', 'When building takes time away from selling, or investors ask', 'off', 'Your call');
    var nowPlan = PLAN[now.month];
    return subview('<div class="nv-grid hy2">' +
      '<section class="card" style="grid-column:span 2"><h3>Plan vs actual</h3><div class="sub">Churches giving online each month against the growth plan · actual / plan</div>' +
        big(count(now.live), (nowPlan ? 'of ' + count(nowPlan[0]) + ' planned' : (num(now.live) === 1 ? 'church' : 'churches')) + ' giving this month') +
        (provinces ? '<div class="fine" style="margin-top:4px">' + esc(provinces) + '</div>' : '') +
        '<div style="overflow-x:auto;margin-top:10px">' + tbl(['Month', 'r:Live churches', 'r:New', 'r:Givers per church', 'r:Churpay revenue', 'r:Per church', 'r:Stopped per 100'], rows, 'No online gifts yet') + '</div>' +
        '<div class="fine" style="margin-top:8px">Live means at least one online gift that month. Revenue is platform fees plus subscriptions and paid invoices. Demo churches are left out. Plan: reps at 10 paying churches a month, 20+ givers per church, R1,280 a paying church in Gauteng, under 2 stopped per 100.</div></section>' +
      card('', 'Time to hire?', 'From the last two complete months', '<div class="rows">' + signals + '</div>') +
      '</div>');
  }

  /* ---------- church ratings: what pastors and admins told us, from the links the reps send ---------- */
  function ratingsOverview() {
    var f = L().salesFeedback; if (!f) return subview('<div class="rows">' + row('ob-cert', 'Loading ratings', 'What pastors and admins told us', 'off', 'Loading') + '</div>');
    var ROLE = { PASTOR: 'Pastor', ADMIN: 'Administrator', TREASURER: 'Treasurer', OTHER: 'Church' };
    var st = function (n) { return n == null ? '-' : String(n); };
    var head = num(f.answers)
      ? big(st(f.churpayRating) + ' / 5', 'Churpay, from ' + plural(f.answers, 'answer', 'answers') + ' at ' + plural(f.churches, 'church', 'churches')) +
        kpis2([['Reps', st(f.repRating) + ' / 5'], ['Would recommend (NPS)', f.nps == null ? '-' : String(f.nps)]])
      : big('0', 'answers yet') + '<div class="rows">' + row('ob-cert', 'No ratings yet', 'Reps send the link from a lead: Ratings \u203a Ask for a rating', 'off', 'Quiet') + '</div>';
    // Each answer opens whole in a sheet (founder 2026-09-29: "i cant read" — the row only opened a sales lead, and an
    // answer from a church with no lead opened nothing).
    var comments = arr(f.latest).map(function (a, i) { return { a: a, i: i }; }).filter(function (x) { return x.a.improve || x.a.wentWell; }).slice(0, 6).map(function (x) {
      var a = x.a;
      var low = (a.repRating != null && a.repRating <= 3) || (a.churpayRating != null && a.churpayRating <= 3) || (a.recommend != null && a.recommend <= 6);
      return row(low ? 'ob-bell' : 'ob-cert', a.churchName || 'Church', (ROLE[a.role] || 'Church') + ': ' + String(a.improve || ('Went well: ' + a.wentWell)).slice(0, 140), low ? 'late' : 'ok', low ? 'Low · read' : 'Read', ' data-fb-read="' + x.i + '" style="cursor:pointer"');
    }).join('');
    var reps = arr(f.byRep).map(function (r) { return row('ob-people', r.name, plural(r.answers, 'answer', 'answers') + ' · Churpay ' + st(r.churpayRating) + ' / 5', num(r.repRating) >= 4 ? 'ok' : 'wait', st(r.repRating) + ' / 5'); }).join('');
    return subview('<div class="nv-grid hy">' +
      card('', 'Church ratings', 'From pastors and admins · excellence is the standard', head + (num(f.low) ? '<div class="rows">' + row('ob-bell', plural(f.low, 'low answer', 'low answers'), '3 stars or less, or 6 or less on recommending us · you get an email for each', 'late', 'Follow up') + '</div>' : ''), act('[data-crm="ratings"]', 'Ask churches')) +
      card('', 'Where we can improve', 'Latest, newest first', '<div class="rows">' + (comments || row('ob-cert', 'Nothing to improve yet', 'What churches write lands here', 'off', 'Quiet')) + '</div>') +
      card('', 'By rep', 'How churches rate the rep who serves them', '<div class="rows">' + (reps || row('ob-people', 'No ratings yet', 'Each rep sends the link from their leads', 'off', 'Quiet')) + '</div>') +
      '</div>');
  }

  // One church's answer, whole: who, their three scores, what they wrote, and the way to their lead if there is one.
  function openFeedback(a) {
    var old = document.getElementById('superFbModal'); if (old) old.remove();
    var ROLE = { PASTOR: 'Pastor', ADMIN: 'Administrator', TREASURER: 'Treasurer', OTHER: 'Church' };
    var score = function (n, of) { return n == null ? 'Not answered' : n + ' / ' + of; };
    var when = a.createdAt ? new Date(a.createdAt).toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }) : '';
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'superFbModal';
    wrap.innerHTML = '<div class="modal" role="dialog" aria-modal="true"><div class="mh"><div><b>' + esc(a.churchName || 'Church') + '</b><span>' + esc([a.name, ROLE[a.role] || 'Church', when].filter(Boolean).join(' · ')) + '</span></div><i class="ti ti-x" data-fb-close></i></div>' +
      '<div class="rows">' +
      '<div>' + svg('ob-cert') + '<span><b>Churpay</b><small>How they rate Churpay</small></span><em class="stw ' + (a.churpayRating != null && a.churpayRating <= 3 ? 'late' : 'ok') + '">' + esc(score(a.churpayRating, 5)) + '</em></div>' +
      '<div>' + svg('ob-people') + '<span><b>Their rep</b><small>How they rate the person who serves them</small></span><em class="stw ' + (a.repRating != null && a.repRating <= 3 ? 'late' : 'ok') + '">' + esc(score(a.repRating, 5)) + '</em></div>' +
      '<div>' + svg('ob-church') + '<span><b>Would recommend us</b><small>0 not at all · 10 certainly</small></span><em class="stw ' + (a.recommend != null && a.recommend <= 6 ? 'late' : 'ok') + '">' + esc(score(a.recommend, 10)) + '</em></div>' +
      '</div>' +
      (a.wentWell ? '<div class="fld"><span>What went well</span><p style="white-space:pre-wrap;margin:6px 0 0;line-height:1.5">' + esc(a.wentWell) + '</p></div>' : '') +
      '<div class="fld"><span>Where we can improve</span><p style="white-space:pre-wrap;margin:6px 0 0;line-height:1.5">' + esc(a.improve || 'They did not say.') + '</p></div>' +
      '<div class="mf">' + (a.leadId ? '<button type="button" class="btn ghost sm" data-fb-lead="' + esc(a.leadId) + '">Open their lead</button>' : '') + '<button type="button" class="chip dark" data-fb-close>Close</button></div></div>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) {
      if (e.target === wrap || e.target.closest('[data-fb-close]')) { wrap.remove(); return; }
      var l = e.target.closest('[data-fb-lead]'); if (l && window.SalesCrm && typeof window.SalesCrm.openLead === 'function') { wrap.remove(); window.SalesCrm.openLead(l.getAttribute('data-fb-lead')); }
    });
  }
  document.addEventListener('keydown', function (e) {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    var el = e.target.closest && e.target.closest('[data-fb-read]'); if (el) { e.preventDefault(); el.click(); }
  });
  document.addEventListener('click', function (e) {
    var el = e.target.closest && e.target.closest('[data-fb-read]'); if (!el) return;
    var f = L().salesFeedback; var a = f && arr(f.latest)[Number(el.getAttribute('data-fb-read'))]; if (a) { e.preventDefault(); openFeedback(a); }
  });

  // a lead in the cards opens in the CRM's own sheet
  document.addEventListener('click', function (e) { var el = e.target.closest && e.target.closest('[data-crm-lead]'); if (!el || !window.SalesCrm || typeof window.SalesCrm.openLead !== 'function') return; e.preventDefault(); window.SalesCrm.openLead(el.getAttribute('data-crm-lead')); });

  /* ---------- Admin ---------- */
  function adminOverview() {
    if (!L().loaded) return '';
    var st = (L().settings && L().settings.settings) || {}; var tiers = arr(st.platformTiers); var hooks = st.webhooks || {}; var rate = st.rateLimits || {}; var ga = st.analytics || {};
    var docs = arr(L().legal && L().legal.documents); var logs = auditLogs(); var tk = tickets(); var open = tk.filter(ticketOpen); var me = myEmail();
    var owner = String((L().profile && L().profile.superRole) || '').toUpperCase() === 'OWNER';
    return overview('<div class="nv-grid hy">' +
      card('', 'Platform settings', 'Owner only', '<div class="rows">' +
        row('ob-coins', 'Plans and fees', tiers.map(function (t) { return (t.label || t.code) + ' ' + (t.feeDisplay || ''); }).join(' · ') || 'No tiers configured', tiers.length ? 'ok' : 'wait', tiers.length ? 'Live' : 'Set up') +
        row('ob-more', 'Environment', label(st.environment || 'unknown') + (st.maintenanceMode ? ' · maintenance mode on' : ''), st.maintenanceMode ? 'late' : 'ok', st.maintenanceMode ? 'Maintenance' : 'Live') +
        row('ob-cert', 'Rate limits', 'Global ' + (rate.globalMax || '-') + ' · sign-in ' + (rate.authMax || '-') + ' per window', 'ok', 'On') +
        row('ob-globe', 'Analytics', ga.configured ? 'Google Analytics ' + (ga.measurementId || '') : 'Google Analytics not connected', ga.configured ? 'ok' : 'wait', ga.configured ? 'Connected' : 'Not yet') + '</div>', 'lock') +
      card('', 'Payment providers', 'Keys and webhooks', '<div class="rows">' +
        row('ob-qr', 'Paystack', hooks.paymentNotifyUrl || hooks.providerNotifyUrl ? 'Payment webhook configured' : 'Payment webhook missing', hooks.paymentNotifyUrl || hooks.providerNotifyUrl ? 'ok' : 'late', hooks.paymentNotifyUrl || hooks.providerNotifyUrl ? 'Healthy' : 'Set up') +
        row('ob-coins', 'Provider callback', hooks.providerNotifyUrl ? 'Configured' : 'Not configured', hooks.providerNotifyUrl ? 'ok' : 'wait', hooks.providerNotifyUrl ? 'On' : 'Off') +
        row('ob-cert', 'Failed payments', plural(S().failedPayments, 'payment', 'payments') + " didn't go through", num(S().failedPayments) ? 'wait' : 'ok', num(S().failedPayments) ? count(S().failedPayments) : 'None') + '</div>') +
      card('', 'Legal and content', 'Privacy, terms, site copy', '<div class="rows">' + (docs.slice(0, 4).map(function (d) { return row('ob-cert', d.title || d.key, 'v' + (d.version || 1) + (d.updatedAt ? ' · ' + K.dayShort(d.updatedAt) + ' ' + new Date(d.updatedAt).getFullYear() : ''), 'ok', owner ? 'Edit' : 'Published', owner ? ' data-super-legal-action="edit" data-doc-key="' + esc(d.key) + '"' : ''); }).join('') || row('ob-cert', 'Legal documents unavailable', 'Owner-only', 'off', 'Locked')) + '</div>') +
      '</div>');
  }

  // CHUR AI use (2026-10-01): answers and tokens by church this month, against each church's monthly allowance, so
  // the real cost per answer is known before AI is priced. Owner only (GET /api/super/ai/usage).
  function aiUsageGrid() {
    var u = L().aiUsage; if (!u) return '';
    var t = u.totals || {}; var list = arr(u.churches);
    var perAnswer = num(t.thisMonth) ? Math.round((num(t.inputTokens) + num(t.outputTokens)) / num(t.thisMonth)) : 0;
    var rows = list.slice(0, 6).map(function (c) {
      var lim = num(c.limit); var p = lim ? Math.round(num(c.thisMonth) / lim * 100) : 0;
      var kind = !lim ? 'ok' : p >= 100 ? 'late' : p >= 80 ? 'wait' : 'ok';
      return row(c.churchId ? 'ob-church' : 'ob-profile', c.churchName + (c.isDemo ? ' · demo' : ''), (lim ? count(c.thisMonth) + ' of ' + count(lim) + ' this month' : count(c.thisMonth) + ' this month · no cap') + ' · ' + count(c.lastMonth) + ' last month', kind, lim ? (p >= 100 ? 'At limit' : p + '%') : 'Team');
    }).join('') || row('ob-more', 'No answers yet', 'Each CHUR AI answer is recorded from today', 'off', 'Quiet');
    return '<div class="nv-grid hy2" style="margin-top:14px;grid-template-columns:1fr">' +
      card('', 'CHUR AI use', '', kpis([['This month', count(t.thisMonth)], ['Last month', count(t.lastMonth)], ['Tokens per answer', perAnswer ? count(perAnswer) : '-']]) + '<div class="rows">' + rows + '</div>') +
      '</div>';
  }

  /* ---------- inner pills: the lock's figure strip above the live records ---------- */
  // a row of figures, as the owner demo's pages open with (word, number, one quiet line)
  function figs(items) { return '<div class="ov-tiles">' + items.map(function (x) { return '<div class="ov-tile"><span>' + esc(x[0]) + '</span><b class="num">' + esc(x[1]) + '</b>' + (x[2] ? '<small>' + esc(x[2]) + '</small>' : '') + '</div>'; }).join('') + '</div>'; }
  function subview(inner) { return '<div class="sunset-overview sunset-subview">' + inner + '</div>'; }
  function cards3(a, b, c) { return '<div class="nv-grid hy">' + a + b + (c || '') + '</div>'; }
  function payoutsSubview() {
    if (!L().loaded) return '';
    var s = S(); var sum = (L().payouts && L().payouts.summary) || {}; var pays = payouts(); var an = anomalies(); var f = L().fn || {};
    var byProv = f.aggregateProviders ? f.aggregateProviders(L().summary && L().summary.providerPayouts) : {};
    var held = pays.filter(function (p) { return payoutWord(p)[0] === 'late'; });
    void byProv;
    var cw = (L().payouts && L().payouts.cardWaiting) || {}; // card gifts WAPPoint has not paid out yet
    // owner demo: three figures over the payouts table
    return subview(figs([
      ['Waiting to pay', money(num(s.providerPayoutNetPayable) + num(cw.total)), plural(num(s.providerPayoutTransactions) + num(cw.count), 'gift', 'gifts') + ' to settle'],
      ['On their way', money(sum.pending && sum.pending.totalZar), plural(num(sum.pending && sum.pending.count), 'payout', 'payouts') + (held.length + an.length ? ' · ' + count(held.length + an.length) + ' held' : '')],
      ['Platform fees', money2(s.monthFeeTotal), 'this month']
    ]));
  }
  function supportSubview() {
    if (!L().loaded) return '';
    var tk = tickets(); var open = tk.filter(ticketOpen); var me = myEmail(); var mine = open.filter(function (t) { return me && String(t.assigneeEmail || '').toLowerCase() === me; });
    var hot = open.filter(function (t) { return /HIGH|URGENT|ESCALAT/.test(String(t.priority || '').toUpperCase()); });
    return subview(cards3(
      card('', 'Open', 'Across all churches', big(count(open.length), (open.length === 1 ? 'ticket' : 'tickets') + ' open') + '<div class="rows">' + row('ob-profile', 'Assigned to me', plural(mine.length, 'ticket', 'tickets'), mine.length ? 'wait' : 'ok', mine.length ? 'Mine' : 'None') + row('ob-people', 'Unassigned', plural(open.filter(function (t) { return !t.assigneeEmail; }).length, 'ticket', 'tickets'), open.some(function (t) { return !t.assigneeEmail; }) ? 'wait' : 'ok', open.some(function (t) { return !t.assigneeEmail; }) ? 'Pick up' : 'Clear') + '</div>'),
      card('', 'Escalated', 'Urgent and high priority', '<div class="rows">' + (hot.slice(0, 3).map(function (t) { return row('ob-gift', (t.churchName || 'Support') + ' · ' + (t.subject || 'ticket'), openFor(t.createdAt), 'late', label(t.priority)); }).join('') || row('ob-gift', 'Nothing escalated', 'Urgent tickets land here', 'ok', 'Clear')) + '</div>'),
      card('', 'Resolved', 'Closed by support or the owner', big(count(tk.length - open.length), 'of ' + plural(tk.length, 'ticket', 'tickets') + ' loaded') + '<div class="rows">' + row('ob-bell', 'Support portal', 'Where the support team works the queue', 'ok', 'Open', ' data-click-id="suOpenSupportPortal"') + '</div>')));
  }

  // Transactions: the lock's status tabs over the loaded payments. The page owns the table; the tab it filters by is
  // kept on betaLive.txFilter and the page re-renders when a tab is picked (data-super-tx-filter).
  var TX_TABS = [['all', 'All'], ['received', 'Received'], ['onway', 'On its way'], ['failed', "Didn't go through"], ['refunds', 'Refunds']];
  function txBucket(t) { var w = txWord(t); if (/^Refund/.test(w[1])) return 'refunds'; return w[0] === 'ok' ? 'received' : w[0] === 'late' ? 'failed' : 'onway'; }
  function transactionsSubview() {
    if (!L().loaded) return '';
    var rows = transactions(); var on = L().txFilter || 'all'; var n = { all: rows.length }; rows.forEach(function (t) { var b = txBucket(t); n[b] = (n[b] || 0) + 1; });
    return subview('<div class="tabs" role="tablist" aria-label="Payment status">' + TX_TABS.map(function (t) { return '<span role="tab" tabindex="0" aria-selected="' + (on === t[0]) + '" data-super-tx-filter="' + t[0] + '"' + (on === t[0] ? ' class="on"' : '') + '>' + esc(t[1]) + '<b>' + count(n[t[0]] || 0) + '</b></span>'; }).join('') + '</div>');
  }
  function fundsSubview() {
    if (!L().loaded) return '';
    var funds = arr(L().funds && L().funds.funds); var meta = (L().funds && L().funds.meta) || {}; var by = {}; funds.forEach(function (f) { var k = f.churchName || 'Church'; by[k] = (by[k] || 0) + 1; });
    var inactive = funds.filter(function (f) { return f.active === false; });
    return subview('<div class="nv-grid hy" style="grid-template-columns:1fr 1fr">' +
      card('', 'Funds', 'Across all churches', big(count(num(meta.count) || funds.length), 'funds · ' + count(S().activeFunds) + ' active') + '<div class="rows">' + row('ob-gift', 'Inactive', inactive.length ? plural(inactive.length, 'fund', 'funds') + ' switched off' : 'None in this list', inactive.length ? 'off' : 'ok', inactive.length ? count(inactive.length) : 'None') + '</div>') +
      card('', 'By church', 'Most funds first', '<div class="rows">' + (Object.keys(by).sort(function (a, b) { return by[b] - by[a]; }).slice(0, 4).map(function (k) { return row('ob-church', k, plural(by[k], 'fund', 'funds'), 'ok', 'Active'); }).join('') || row('ob-church', 'No funds yet', 'Church funds land here', 'off', 'Quiet')) + '</div>') + '</div>');
  }
  function onboardingSubview() {
    if (!L().loaded) return '';
    var pend = onbPending().slice().sort(function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); }); var info = pend.filter(onbNeedsInfo); var review = pend.filter(function (r) { return !onbNeedsInfo(r); }); var s = S();
    return subview(cards3(
      card('', 'Queue', 'Oldest first', big(count(review.length), 'to review' + (pend.length ? ' · oldest ' + waitingFor(pend[0].createdAt) : '')) + '<div class="rows">' + (review.slice(0, 4).map(function (r) { return row('ob-cert', onbName(r), 'Documents in · ' + waitingFor(r.createdAt), 'new', 'Review'); }).join('') || row('ob-cert', 'Nothing to review', 'New churches apply at churpay.com', 'ok', 'Clear')) + '</div>'),
      card('', 'Waiting on the church', 'A document is missing or expired', '<div class="rows">' + (info.slice(0, 4).map(function (r) { return row('ob-cert', onbName(r), 'Asked ' + waitingFor(r.updatedAt || r.createdAt) + ' ago', 'wait', 'Needs info'); }).join('') || row('ob-cert', 'Nobody is being waited on', 'Resubmission requests land here', 'ok', 'Clear')) + '</div>'),
      card('', 'Reviewed', 'All time', big(count(num(s.onboardingApproved) + num(s.onboardingRejected)), 'requests closed') + '<div class="rows">' + row('ob-church', 'Approved', plural(s.onboardingApproved, 'church', 'churches'), 'ok', 'Live') + row('ob-more', 'Rejected', plural(s.onboardingRejected, 'request', 'requests'), 'off', count(s.onboardingRejected)) + '</div>')));
  }
  function membersSubview() {
    if (!L().loaded) return '';
    var mem = (L().members && L().members.meta) || {}; var loaded = arr(L().members && L().members.members); var staff = loaded.filter(function (m) { return !/^member$/i.test(String(m.role || 'member')); });
    return subview('<div class="nv-grid hy" style="grid-template-columns:1fr 1fr">' +
      card('', 'Members', 'Across churches · read only', big(count(num(mem.count) || loaded.length), 'people on the platform') + '<div class="rows">' + row('ob-gift', 'Givers', plural(S().totalDonors, 'person has', 'people have') + ' given', 'ok', 'Giving') + row('ob-church', 'Live churches', plural(S().activeChurches, 'church', 'churches'), 'ok', 'Live') + '</div>') +
      card('', 'Church staff', 'In the list below', '<div class="rows">' + (staff.slice(0, 4).map(function (m) { return row('ob-profile', m.fullName || m.name || 'Staff', [m.churchName, label(m.role)].filter(Boolean).join(' · '), 'ok', label(m.role)); }).join('') || row('ob-profile', 'No staff in this list', 'Admins, pastors and finance people show here', 'off', 'Quiet')) + '</div>') + '</div>');
  }
  function alertsSubview() {
    if (!L().loaded) return '';
    var list = alertsList();
    return subview('<section class="card"><h3>Alerts</h3><div class="sub">Everything Pulse shows under Needs attention, in full</div><div style="overflow-x:auto">' +
      tbl(['Raised', 'Church', 'Alert', 'Rule', 'Owner', 'r:Status'], list.map(function (a) { return '<tr class="act" role="button" tabindex="0"' + go(a.go[0], a.go[1]) + '><td>' + esc(a.raised ? K.dayShort(a.raised) : '-') + '</td><td>' + esc(a.church) + '</td><td>' + esc(a.alert) + '</td><td>' + esc(a.rule) + '</td><td>' + esc(a.owner) + '</td><td class="r">' + stw(a.kind, a.word) + '</td></tr>'; }), 'Nothing needs anyone right now') + '</div></section>' + errorsCard() + bouncesCard());
  }
  /* Churches that pay Growth or Church+ by invoice and EFT. When the money is in Churpay's account the owner marks the
     invoice paid, which extends the church's plan. The buttons hand over to beta.html, which owns the API calls. */
  function subscriptionInvoices() { return L().subscriptionInvoices || { invoicingReady: false, invoices: [] }; }
  function invoicesCard() {
    var data = subscriptionInvoices(); var list = arr(data.invoices); var open = list.filter(function (i) { return i.status === 'ISSUED'; }); var paid = list.filter(function (i) { return i.status === 'PAID'; }).slice(0, 4);
    var owed = open.reduce(function (s, i) { return s + num(i.amount); }, 0);
    var setup = '<span class="row-acts"><button type="button" data-invoice-act="settings">' + (data.invoicingReady ? 'Edit' : 'Set up') + '</button></span>';
    var rows = row('ob-church', 'Billing details', data.invoicingReady ? 'Invoices carry Churpay\u2019s name and bank account' : 'Add Churpay\u2019s name and bank account before churches can ask for an invoice', data.invoicingReady ? 'ok' : 'late', data.invoicingReady ? 'Ready' : 'Missing').replace(/<\/div>$/, setup + '</div>') +
      open.map(function (i) {
        var acts = '<span class="row-acts"><button type="button" data-invoice-act="pdf" data-id="' + esc(i.id) + '" data-number="' + esc(i.invoiceNumber) + '">PDF</button><button type="button" data-invoice-act="send" data-id="' + esc(i.id) + '">' + (i.emailedAt ? 'Email again' : 'Email') + '</button><button type="button" data-invoice-act="paid" data-id="' + esc(i.id) + '">Mark paid</button><button type="button" class="danger" data-invoice-act="void" data-id="' + esc(i.id) + '">Void</button></span>';
        return row('ob-cert', (i.churchName || 'Church') + ' · ' + i.invoiceNumber, [money2(i.amount), String(i.planLabel || '').replace('Churpay ', ''), 'due ' + K.dayShort(i.dueAt)].join(' · '), i.overdue ? 'late' : 'wait', i.overdue ? 'Overdue' : 'Waiting').replace(/<\/div>$/, acts + '</div>');
      }).join('') +
      paid.map(function (i) {
        var acts = '<span class="row-acts"><button type="button" data-invoice-act="pdf" data-id="' + esc(i.id) + '" data-number="' + esc(i.invoiceNumber) + '">PDF</button><button type="button" data-invoice-act="send" data-id="' + esc(i.id) + '">' + (i.emailedAt ? 'Email again' : 'Email') + '</button></span>';
        return row('ob-cert', (i.churchName || 'Church') + ' · ' + i.invoiceNumber, [money2(i.amount), 'paid ' + K.dayShort(i.paidAt) + (i.paidMethod === 'CARD' ? ' by card' : ''), i.emailedAt ? 'emailed ' + K.dayShort(i.emailedAt) : 'not emailed yet'].filter(Boolean).join(' · '), 'ok', 'Paid').replace(/<\/div>$/, acts + '</div>');
      }).join('');
    return '<section class="card" style="margin-top:14px"><h3>Subscription invoices</h3><div class="sub">Churches paying their plan by EFT · ' + (open.length ? plural(open.length, 'invoice', 'invoices') + ' waiting, ' + money2(owed) : 'nothing waiting') + '</div><div class="rows">' + rows + '</div></section>';
  }
  document.addEventListener('click', function (e) {
    var btn = e.target && e.target.closest ? e.target.closest('[data-invoice-act]') : null; if (!btn || btn.disabled) return;
    var f = L().fn || {}; var run = f.subscriptionInvoiceAction; if (!run) return;
    btn.disabled = true; Promise.resolve(run(btn.getAttribute('data-invoice-act'), btn.getAttribute('data-id'), btn.getAttribute('data-number'))).then(function () { btn.disabled = false; }, function () { btn.disabled = false; });
  });

  /* Errors the platform noticed itself (src/error-tracking.js): server errors, crashed jobs and portal crashes, grouped.
     Mark one fixed and you are emailed if it ever returns. */
  function errorsCard() {
    var list = appErrors(); if (!list.length) return '';
    return '<section class="card" style="margin-top:16px"><h3>Errors the platform noticed</h3><div class="rows">' + list.slice(0, 30).map(function (e) {
      var acts = '<span class="row-acts"><button type="button" data-error-act="resolve" data-id="' + esc(e.id) + '">Mark fixed</button></span>';
      return row('ob-more', String(e.tag || e.source || 'Error'), [String(e.message || '').slice(0, 160), e.route, plural(e.occurrences, 'time', 'times'), 'last ' + K.dayShort(e.lastSeenAt), e.churchName].filter(Boolean).join(' · '), 'late', e.status ? String(e.status) : 'Error').replace(/<\/div>$/, acts + '</div>');
    }).join('') + '</div></section>';
  }
  document.addEventListener('click', function (e) {
    var btn = e.target && e.target.closest ? e.target.closest('[data-error-act]') : null; if (!btn || btn.disabled) return;
    var run = (L().fn || {}).resolveAppError; if (!run) return;
    btn.disabled = true; Promise.resolve(run(btn.getAttribute('data-id'))).then(function () { btn.disabled = false; }, function () { btn.disabled = false; });
  });

  /* Emails that never arrived (Resend's webhook). Fix the address with the church first; then send the payout notice
     again, or just mark it fixed. The buttons hand over to beta.html, which owns the API calls. */
  function bouncesCard() {
    var list = bounces(); if (!list.length) return '';
    return '<section class="card" style="margin-top:16px"><h3>Emails that did not arrive</h3><div class="sub">Fix the address with the church, then send again or mark it fixed</div><div class="rows">' + list.map(function (b) {
      var acts = '<span class="row-acts">' + (b.payoutId ? '<button type="button" data-bounce-act="resend" data-id="' + esc(b.payoutId) + '">Send payout notice again</button>' : '') + '<button type="button" data-bounce-act="resolve" data-id="' + esc(b.id) + '">Mark fixed</button></span>';
      return row('ob-bell', b.email + (b.churchName ? ' · ' + b.churchName : ''), [b.subject, bounceWhy(b), K.dayShort(b.occurredAt) + (b.times > 1 ? ' · ' + plural(b.times, 'time', 'times') : '')].filter(Boolean).join(' · '), 'late', 'Bounced').replace(/<\/div>$/, acts + '</div>');
    }).join('') + '</div></section>';
  }
  document.addEventListener('click', function (e) {
    var btn = e.target && e.target.closest ? e.target.closest('[data-bounce-act]') : null; if (!btn || btn.disabled) return;
    var f = L().fn || {}; var run = btn.getAttribute('data-bounce-act') === 'resend' ? f.resendPayoutNotice : f.resolveEmailBounce; if (!run) return;
    btn.disabled = true; Promise.resolve(run(btn.getAttribute('data-id'))).then(function () { btn.disabled = false; }, function () { btn.disabled = false; });
  });

  K.register({ hero: hero, counts: counts, alerts: { go: ['admin', 'Alerts'], count: function () { return L().loaded ? alertsList().length : 0; } }, subviews: { 'crm:plan': planVsActual, 'crm:ratings': ratingsOverview, 'growth:website': websiteSubview, 'growth:app': appSubview, 'money:payouts': payoutsSubview, 'money:transactions': transactionsSubview, 'money:funds': fundsSubview, 'churches:onboarding': onboardingSubview, 'churches:members': membersSubview, 'admin:support': supportSubview, 'admin:alerts': alertsSubview, 'finance:finincome': financeIncomeSubview }, overviews: { churches: churchesOverview, crm: crmOverview, growth: growthOverview, admin: adminOverview } });
})();
