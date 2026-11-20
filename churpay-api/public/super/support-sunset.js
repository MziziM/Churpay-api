/* The support portal in the sunset language. There is no locked page set for support, so this follows the owner
   portal's locked pages for the same things (super/nexa/admin-support, church-360, churches-onboarding) and the hero
   copy already fixed in admin/beta-sunset.js. Figures come from the feeds support-beta.html loads (window.betaLive). */
(function () {
  'use strict';
  var K = window.BetaSunsetKit; if (!K) return;
  var esc = K.esc, num = K.num, arr = K.arr, row = K.row, card = K.card, go = K.go;

  function L() { return K.live() || {}; }
  function count(n) { return Math.round(num(n)).toLocaleString('en-ZA').replace(/[,\s]/g, ' '); }
  function plural(n, one, many) { return count(n) + ' ' + (num(n) === 1 ? one : many); }
  function label(v) { var s = String(v || '').replace(/[_-]+/g, ' ').toLowerCase().trim(); return s ? s.charAt(0).toUpperCase() + s.slice(1) : ''; }
  function daysOld(v) { var d = K.dt(v); return d ? Math.max(0, Math.floor((Date.now() - d.getTime()) / 864e5)) : 0; }
  function waiting(v) { var n = daysOld(v); return n ? plural(n, 'day', 'days') : 'today'; }
  function kpis(items) { return '<div class="kpis two">' + items.map(function (k) { return '<div><span>' + esc(k[0]) + '</span><b class="num">' + esc(k[1]) + '</b></div>'; }).join('') + '</div>'; }
  function big(value, note) { return '<div class="close-num"><b class="num">' + esc(value) + '</b><span>' + esc(note || '') + '</span></div>'; }
  function goRow(illo, title, meta, kind, word, panel, section) { return row(illo, title, meta, kind, word, go(panel, section || '')); }
  function openIcon(panel, section) { return 'data-go-panel="' + esc(panel) + '" data-go-section="' + esc(section || '') + '"'; }

  function churches() { return arr(L().churches && L().churches.churches); }
  function churchTotal() { var m = (L().churches && L().churches.meta) || {}; return num(m.count) || churches().length; }
  function tickets() { return arr(L().tickets); }
  function ticketOpen(t) { return !/RESOLVED|CLOSED/.test(String(t.status || '').toUpperCase()); }
  function ticketHot(t) { return /HIGH|URGENT|ESCALAT/.test(String(t.priority || '').toUpperCase()); }
  function me() { return String((L().profile && L().profile.email) || '').toLowerCase(); }
  function onbState(r) { return String(r.verificationStatus || r.verification_status || r.status || 'SUBMITTED').toLowerCase(); }
  // the same three buckets the page's own pills use
  function onbBucket(r) { var s = onbState(r); if (s.indexOf('approv') >= 0) return 'approved'; if (Number(r && r.documentsWaiting) > 0) return 'needsinfo'; if (s.indexOf('info') >= 0 || s.indexOf('resubmit') >= 0 || s.indexOf('need') >= 0) return 'needsinfo'; if (s.indexOf('reject') >= 0 || s.indexOf('declin') >= 0) return 'closed'; return 'pending'; }
  function onb(bucket) { return arr(L().onboarding).filter(function (r) { return onbBucket(r) === bucket; }); }
  function onbName(r) { return r.churchName || r.church_name || 'Church'; }
  function anomalies() { return arr(L().anomalies); }
  function c360() { return L().church360 || null; }

  function hero(panelName, d) {
    var out = {}; Object.keys(d).forEach(function (k) { out[k] = d[k]; }); if (!L().loaded) return out;
    var open = tickets().filter(ticketOpen);
    if (panelName === 'queue') {
      var oldest = open.slice().sort(function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); })[0];
      out.p = plural(open.length, 'open ticket', 'open tickets') + ' · ' + plural(onb('pending').length, 'FICA review', 'FICA reviews') + ' · ' + plural(anomalies().length, 'payout anomaly', 'payout anomalies') + ' · ' + plural(churchTotal(), 'church', 'churches');
      if (oldest) { out.b = 'Oldest open · ' + (oldest.churchName || 'General') + ' · ' + (oldest.subject || 'ticket'); out.s = (daysOld(oldest.createdAt) ? plural(daysOld(oldest.createdAt), 'day', 'days') + ' open' : 'Opened today') + ' · ' + (oldest.assigneeEmail ? oldest.assigneeEmail.split('@')[0] : 'unassigned') + ' · escalations go to the owner'; }
      else { out.b = 'Queue is clear'; out.s = 'New tickets from churches land here.'; out.chip = ''; }
    } else if (panelName === 'church360') {
      var f = c360(); var h = f && window.Church360Sunset ? window.Church360Sunset.hero(f) : null;
      if (h) { out.h1 = h.h1; out.p = h.p; out.b = h.b; out.s = h.s; }
      else { out.p = 'Choose a church to see its plan, compliance, giving, payouts and contacts'; out.b = plural(churchTotal(), 'church', 'churches') + ' on Churpay'; out.s = 'Read only. Money movement, fees and owner settings stay with the owner.'; }
    } else if (panelName === 'onboarding') {
      var pend = onb('pending'), info = onb('needsinfo');
      out.p = plural(pend.length, 'request', 'requests') + ' to review · ' + info.length + ' waiting on the church · ' + onb('approved').length + ' approved';
      out.b = pend.length ? 'Oldest · ' + onbName(pend.slice().sort(function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); })[0]) : 'Queue is clear';
      out.s = pend.length ? 'Waiting ' + waiting(pend.slice().sort(function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); })[0].createdAt) + ' · approve, or request a resubmission with a reason' : 'New churches apply at churpay.com.';
    } else if (panelName === 'notes') {
      out.p = 'Per-church timeline · saved to the church record, seen by support and the owner';
    }
    return out;
  }

  function counts() {
    if (!L().loaded) return {};
    var open = tickets().filter(ticketOpen);
    return {
      queue: { Open: open.length + onb('pending').length + anomalies().length, Mine: open.filter(function (t) { return me() && String(t.assigneeEmail || '').toLowerCase() === me(); }).length, Resolved: tickets().length - open.length },
      onboarding: { Pending: onb('pending').length, 'Needs info': onb('needsinfo').length, Approved: onb('approved').length }
    };
  }

  function queueOverview() {
    if (!L().loaded) return '';
    var open = tickets().filter(ticketOpen); var mine = open.filter(function (t) { return me() && String(t.assigneeEmail || '').toLowerCase() === me(); });
    var need = open.slice().sort(function (a, b) { return (ticketHot(b) - ticketHot(a)) || (new Date(a.createdAt) - new Date(b.createdAt)); });
    var pend = onb('pending').slice().sort(function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); }); var an = anomalies();
    return '<div class="sunset-overview">' +
      '<div class="nv-grid hy">' +
      card('', 'Needs someone', 'Escalated first, then oldest', big(count(open.length), (open.length === 1 ? 'open ticket' : 'open tickets') + ' · ' + mine.length + ' assigned to me') + '<div class="rows">' + (need.slice(0, 4).map(function (t) { var hot = ticketHot(t); return row(hot ? 'ob-gift' : 'ob-church', (t.churchName || 'General') + ' · ' + (t.subject || 'ticket'), (daysOld(t.createdAt) ? plural(daysOld(t.createdAt), 'day', 'days') + ' open' : 'opened ' + (K.ago(t.createdAt) || 'today')) + ' · ' + (t.assigneeEmail ? t.assigneeEmail.split('@')[0] : 'unassigned'), hot ? 'late' : 'wait', hot ? 'Escalated' : label(t.status || 'Open')); }).join('') || row('ob-gift', 'Queue is clear', 'Tickets from churches land here', 'ok', 'Clear')) + '</div><a class="btn block" data-click-id="spNewTicketBtn">New ticket</a>') +
      card('', 'FICA reviews', 'Oldest first', big(count(pend.length), 'waiting' + (pend.length ? ' · oldest ' + waiting(pend[0].createdAt) : '')) + '<div class="rows">' + (pend.slice(0, 4).map(function (r) { return goRow('ob-cert', onbName(r), 'Waiting ' + waiting(r.createdAt), 'new', 'Review', 'onboarding', 'Pending'); }).join('') || row('ob-cert', 'No reviews waiting', onb('needsinfo').length ? plural(onb('needsinfo').length, 'church is', 'churches are') + ' sending documents' : 'New churches apply at churpay.com', 'ok', 'Clear')) + '</div>', openIcon('onboarding', 'Pending')) +
      card('', 'Payout anomalies', 'Finance support', '<div class="big num">' + String(an.length).padStart(2, '0') + '</div><div class="rows">' + (an.slice(0, 4).map(function (a) { return row('ob-coins', a.churchName || 'Church', [a._issue, a.reason || a.failureReason || a.detail].filter(Boolean).join(' · ') || 'Needs review', 'late', 'Anomaly'); }).join('') || row('ob-coins', 'No anomalies', 'Overdue, failed and drifting payouts land here', 'ok', 'Healthy')) + '</div>') +
      '</div></div>';
  }

  function church360Overview() {
    if (!L().loaded) return '';
    var f = c360();
    if (!f || !window.Church360Sunset) return '<div class="sunset-overview"><div class="rows">' + row('ob-church', 'Choose a church above', 'Its plan, compliance, payouts, giving and contacts show here', 'off', 'Waiting') + '</div></div>';
    f.tickets = tickets();
    return window.Church360Sunset.html(f);
  }

  function onboardingSubview() {
    if (!L().loaded) return '';
    var byAge = function (a, b) { return new Date(a.createdAt) - new Date(b.createdAt); }; var pend = onb('pending').slice().sort(byAge), info = onb('needsinfo').slice().sort(byAge), done = onb('approved');
    return '<div class="sunset-overview sunset-subview"><div class="nv-grid hy">' +
      card('', 'Queue', 'Oldest first', big(count(pend.length), 'to review' + (pend.length ? ' · oldest ' + waiting(pend[0].createdAt) : '')) + '<div class="rows">' + (pend.slice(0, 4).map(function (r) { return row('ob-cert', onbName(r), 'Waiting ' + waiting(r.createdAt), 'new', 'Review'); }).join('') || row('ob-cert', 'Nothing to review', 'New churches apply at churpay.com', 'ok', 'Clear')) + '</div>') +
      card('', 'Waiting on the church', 'A document is missing or expired', '<div class="rows">' + (info.slice(0, 4).map(function (r) { return goRow('ob-cert', onbName(r), 'Asked ' + waiting(r.updatedAt || r.createdAt), 'wait', 'Needs info', 'onboarding', 'Needs info'); }).join('') || row('ob-cert', 'Nobody is being waited on', 'Resubmission requests land here', 'ok', 'Clear')) + '</div>') +
      card('', 'Approved', 'Now churches on Churpay', big(count(done.length), done.length === 1 ? 'church approved' : 'churches approved') + '<div class="rows">' + (done.slice(0, 3).map(function (r) { return goRow('ob-church', onbName(r), 'Approved ' + K.dayShort(r.verifiedAt || r.updatedAt || r.createdAt), 'ok', 'Live', 'onboarding', 'Approved'); }).join('') || row('ob-church', 'None yet', 'Approved churches land here', 'off', 'Quiet')) + '</div>') +
      '</div></div>';
  }

  K.register({ hero: hero, counts: counts, alerts: { go: ['queue', ''], count: function () { var c = counts(); return c.queue ? c.queue.Open : 0; } }, overviews: { queue: queueOverview, church360: church360Overview }, subviews: { 'onboarding:pending': onboardingSubview } });
})();
