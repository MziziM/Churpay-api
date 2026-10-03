/* One church, in the sunset language (locked page: super/nexa/church-360-sunset.html). Shared by the owner portal's
   church page and the support portal's Church 360 tab, so both read the same facts the same way.
   facts = { detail (GET /api/super/churches/:id, whole response), transactions, payouts, memberCount, onboarding, tickets, owner } */
(function () {
  'use strict';
  var K = window.BetaSunsetKit; if (!K) return;
  var esc = K.esc, num = K.num, arr = K.arr, money = K.money, money2 = K.money2, svg = K.svg, stw = K.stw, row = K.row, card = K.card, tbl = K.tbl;

  function label(v) { var s = String(v || '').replace(/[_-]+/g, ' ').toLowerCase().trim(); return s ? s.charAt(0).toUpperCase() + s.slice(1) : ''; }
  function count(n) { return Math.round(num(n)).toLocaleString('en-ZA').replace(/[,\s]/g, ' '); }
  function big(value, note) { return '<div class="close-num"><b class="num">' + esc(value) + '</b><span>' + esc(note || '') + '</span></div>'; }
  function kpis(items) { return '<div class="kpis two">' + items.map(function (k) { return '<div><span>' + esc(k[0]) + '</span><b class="num">' + esc(k[1]) + '</b></div>'; }).join('') + '</div>'; }
  function txWord(t) { var s = String(t.status || '').toUpperCase(); var r = String(t.refundStatus || '').toUpperCase(); if (r && r !== 'NONE') return ['late', 'Refund ' + label(r).toLowerCase()]; if (/PAID|SUCCESS|CONFIRM|SETTLED|COMPLETE/.test(s)) return ['ok', 'Received']; if (/FAIL|CANCEL|ABANDON|REJECT/.test(s)) return ['late', "Didn't go through"]; return ['wait', 'On its way']; }
  function payoutWord(p) { var s = String(p.status || '').toUpperCase(); if (/SUCCESS|PAID|SETTLED|COMPLETE/.test(s)) return ['ok', 'Settled']; if (/FAIL|REVERS|HELD|BLOCK/.test(s)) return ['late', /HELD|BLOCK/.test(s) ? 'Held' : 'Failed']; return ['wait', 'On its way']; }
  function payoutNet(p) { return K.first([p.netToChurchAmount, p.amountZar], 0); }
  function payoutWhen(p) { return p.settledAt || p.settlementDate || p.initiatedAt || p.createdAt; }
  function sameMonth(v) { var d = K.dt(v), n = new Date(); return !!d && d.getFullYear() === n.getFullYear() && d.getMonth() === n.getMonth(); }
  function maskPhone(v) { var s = String(v || '').replace(/\s+/g, ''); return s.length >= 7 ? s.slice(0, 3) + ' ··· ' + s.slice(-4) : s; }
  function onbState(r) { return String((r && (r.verificationStatus || r.verification_status || r.status)) || '').toUpperCase(); }

  // subscription plan codes arrive as provider codes (CHURPAY_CHURCH_PLUS_MONTHLY_1499); say the plan, not the code
  function subPlanName(code) { var c = String(code || '').toUpperCase(); if (!c) return ''; var name = /CHURCH_PLUS/.test(c) ? 'Church+' : /GROWTH/.test(c) ? 'Growth' : /STARTER/.test(c) ? 'Starter' : label(c); return name + (/ANNUAL|YEAR/.test(c) ? ' · annual' : ''); }
  function church(f) { var d = f.detail || {}; var c = d.church || d || {}; return c; }
  function subscription(f) { var d = f.detail || {}; return d.churchOperationsSubscription || church(f).churchOperationsSubscription || {}; }
  function planName(f) { var c = church(f); return (c.platformTier && (c.platformTier.label || c.platformTier.name)) || c.platformFeeTierLabel || label(c.platformFeeTier) || 'Starter'; }
  function churchWord(f) { var c = church(f); if (c.active === false) return ['late', 'Paused']; if (String(subscription(f).status || c.operationsSubscriptionStatus || '').toUpperCase() === 'TRIALING') return ['wait', 'On trial']; return ['ok', 'Healthy']; }
  function openItems(f) {
    var c = church(f); var out = [];
    arr(f.tickets).filter(function (t) { return String(t.churchId || '') === String(c.id || '') && !/RESOLVED|CLOSED/.test(String(t.status || '').toUpperCase()); }).forEach(function (t) { var hot = /HIGH|URGENT|ESCALAT/.test(String(t.priority || '').toUpperCase()); out.push(row('ob-gift', t.subject || 'Support ticket', (t.assigneeEmail ? t.assigneeEmail.split('@')[0] : 'Unassigned') + ' · ' + K.ago(t.createdAt), hot ? 'late' : 'wait', hot ? 'Escalated' : label(t.status || 'Open'))); });
    arr(f.transactions).filter(function (t) { return /REQUEST|PENDING|APPROV/.test(String(t.refundStatus || '').toUpperCase()); }).forEach(function (t) { out.push(row('ob-gift', 'Refund · ' + K.shortName(t.onBehalfOfMemberName || t.memberName || 'Giver') + ' · ' + money(t.refundAmount || t.amount), label(t.refundStatus), 'wait', 'Refund')); });
    var sub = subscription(f); if (/PAST_DUE|GRACE|SUSPENDED/.test(String(sub.status || '').toUpperCase())) out.push(row('ob-cal', 'Subscription ' + label(sub.status).toLowerCase(), sub.renewalLastRetryError || 'Renewal did not go through', 'late', 'Billing'));
    return out;
  }

  function heroFacts(f) {
    var c = church(f); if (!c.id) return null; var w = churchWord(f); var last = arr(f.payouts).filter(function (p) { return payoutWord(p)[0] === 'ok'; })[0]; var ps = (f.detail && f.detail.paystackStatus) || {};
    return {
      h1: c.name || 'Church',
      p: [c.city, planName(f) + ' plan', c.createdAt ? 'on Churpay since ' + K.dayShort(c.createdAt) + ' ' + new Date(c.createdAt).getFullYear() : '', c.joinCode ? 'join code ' + c.joinCode : '', c.pastorFullName || c.contactName ? 'contact ' + (c.pastorFullName || c.contactName) : ''].filter(Boolean).join(' · '),
      b: w[1] + (last ? ' · last payout ' + K.dayShort(payoutWhen(last)) + ' · ' + money(payoutNet(last)) : ' · no payout yet'),
      s: [ps.connected ? 'Paystack connected' : 'Paystack not connected', arr(f.detail && f.detail.admins).length + ' staff', f.onboarding ? 'FICA ' + label(onbState(f.onboarding)).toLowerCase() : ''].filter(Boolean).join(' · ')
    };
  }

  function html(f, opts) {
    opts = opts || {}; var c = church(f); if (!c.id) return '';
    var d = f.detail || {}; var ps = d.paystackStatus || {}; var sub = subscription(f); var tx = arr(f.transactions); var pays = arr(f.payouts); var admins = arr(d.admins); var items = openItems(f);
    var monthGiving = tx.filter(function (t) { return txWord(t)[0] === 'ok' && sameMonth(t.createdAt); }).reduce(function (s, t) { return s + num(t.amount); }, 0);
    var paidOut = pays.filter(function (p) { return payoutWord(p)[0] === 'ok'; }).reduce(function (s, p) { return s + payoutNet(p); }, 0);
    var subState = String(sub.status || c.operationsSubscriptionStatus || '').toUpperCase();
    // a plan with no subscription behind it (Starter) is free: no price, no renewal (the column default R499 is not a price)
    var paying = /^(ACTIVE|TRIALING|PAST_DUE|GRACE)$/.test(subState) && !!(sub.planCode || sub.plan);
    var noSub = !subState || subState === 'INACTIVE'; // never had a paid plan (Starter); a suspended or cancelled one still says so
    var price = paying ? num(sub.priceCents || c.operationsSubscriptionPriceCents) / 100 : 0; var renews = paying ? (sub.currentPeriodEnd || c.operationsSubscriptionCurrentPeriodEnd) : null;
    var ob = f.onboarding; var obState = onbState(ob);
    var statusRows =
      row('ob-cert', 'FICA', ob ? 'Onboarding request · ' + K.dayShort(ob.createdAt || ob.created_at) : 'No onboarding record linked to this church', !ob ? 'off' : /APPROV|VERIFIED/.test(obState) ? 'ok' : /REJECT|DECLIN/.test(obState) ? 'late' : 'wait', !ob ? 'None' : /APPROV|VERIFIED/.test(obState) ? 'Complete' : label(obState)) +
      row('ob-coins', 'Settlement bank', ps.settlementBank ? ps.settlementBank + (ps.accountLast4 ? ' ····' + ps.accountLast4 : '') + (ps.accountName ? ' · ' + ps.accountName : '') : 'No settlement account yet', ps.settlementBank ? 'ok' : 'wait', ps.settlementBank ? 'On file' : 'Missing') +
      row('ob-qr', 'Paystack', ps.lastAttemptError ? String(ps.lastAttemptError).slice(0, 80) : ps.connected ? 'Subaccount live' + (ps.connectedAt ? ' · since ' + K.dayShort(ps.connectedAt) : '') : 'Subaccount not connected', ps.lastAttemptError ? 'late' : ps.connected ? 'ok' : 'wait', ps.lastAttemptError ? 'Error' : ps.connected ? 'Connected' : 'Not yet') +
      row('ob-cal', 'Plan', [(!noSub && subPlanName(sub.planCode || sub.plan)) || planName(f), price ? money(price) : (noSub ? 'no subscription' : ''), renews ? (subState === 'TRIALING' ? 'trial ends ' : 'renews ') + K.dayShort(renews) : ''].filter(Boolean).join(' · '), !noSub && /PAST_DUE|SUSPENDED|CANCEL/.test(subState) ? 'late' : subState === 'TRIALING' || subState === 'GRACE' ? 'wait' : 'ok', noSub ? 'Free' : label(subState === 'ACTIVE' ? 'Paid' : subState));
    var canRows = '<div class="rows" style="margin-top:8px"><div class="quiet">' + svg('ob-more') + '<span><b>Support can</b><small>resend onboarding email · request a refund · add a note · reply to the church</small></span></div><div class="quiet">' + svg('ob-cert') + '<span><b>Owner can also</b><small>trials and plan · settlement · bank accounts · pause the church</small></span><span class="owner"><i class="ti ti-lock"></i>Owner</span></div></div>';
    return '<div class="sunset-overview sunset-church360">' +
      '<div class="nv-grid hy">' +
      card('', 'Status', 'Plan, compliance, money', '<div class="rows">' + statusRows + '</div>') +
      card('', 'Recent payouts', 'Latest first', big(money(paidOut), 'paid out to this church') + '<div class="rows">' + (pays.slice(0, 5).map(function (p) { var w = payoutWord(p); return row('ob-coins', K.dayShort(payoutWhen(p)) || 'Payout', money(payoutNet(p)) + ' · ' + (p.bankName || 'Paystack') + (p.transactionCount ? ' · ' + p.transactionCount + ' gifts' : ''), w[0], w[1]); }).join('') || row('ob-coins', 'No payouts yet', 'Settlements to this church land here', 'off', 'Quiet')) + '</div>') +
      card('', 'Open items', 'What needs someone', '<div class="big num">' + String(items.length).padStart(2, '0') + '</div><div class="rows">' + (items.slice(0, 4).join('') || row('ob-gift', 'Nothing open', 'Tickets, refunds and billing problems land here', 'ok', 'Clear')) + '</div>' + canRows) +
      '</div><div class="nv-grid hy2" style="margin-top:14px">' +
      '<section class="card" style="grid-column:span 2"><h3>Recent giving</h3><div class="sub">Latest gifts · read only</div>' + big(money(monthGiving), 'received in ' + K.monthName()) + '<div style="overflow-x:auto">' +
        tbl(['Giver', 'Fund', 'Provider', 'Reference', 'Date', 'r:Amount', 'r:Status'], tx.slice(0, opts.giftRows || 6).map(function (t) { var w = txWord(t); var when = K.dt(t.createdAt); return '<tr><td>' + esc(K.shortName(t.onBehalfOfMemberName || t.memberName || 'Anonymous')) + '</td><td>' + esc(t.fundName || '-') + '</td><td>' + esc([label(t.provider), label(t.channel)].filter(Boolean).join(' · ') || '-') + '</td><td>' + esc(t.reference || '-') + '</td><td>' + esc(when ? K.dayShort(when) + ' ' + K.hhmm(when) : '-') + '</td><td class="r">' + esc(money2(t.amount)) + '</td><td class="r">' + stw(w[0], w[1]) + '</td></tr>'; }), 'No gifts yet') + '</div></section>' +
      card('', 'Contacts', 'Who to call', big(count(f.memberCount), num(f.memberCount) === 1 ? 'member' : 'members') + '<div class="rows">' + (admins.slice(0, 4).map(function (a) { return row('ob-people', a.fullName || a.email || 'Staff', [label(a.role), maskPhone(a.phone), a.email].filter(Boolean).join(' · '), 'ok', label(a.role) || 'Staff'); }).join('') || row('ob-people', c.contactName || c.pastorFullName || 'Primary contact', [maskPhone(c.contactPhone || c.pastorPhone), c.contactEmail || c.pastorEmail].filter(Boolean).join(' · ') || 'No contact detail on file', 'off', 'Contact')) + '</div>') +
      '</div></div>';
  }

  function plain(fn) { return function (f, o) { return fn(f, o).replace(/<div class="ic"><span( class="ic-go")?><i class="ti ti-arrow-up-right"><\/i>(<em class="ic-t">See all<\/em>)?<\/span><\/div>/g, ''); }; }
  window.Church360Sunset = { html: plain(html), hero: heroFacts };
})();
