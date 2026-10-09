/* beta-support.js — Admin › Support in the lock language (founder 2026-09-30: "support uses [the old] ui/ux"). Same
   calls as support-continuity.js (which Classic keeps): /api/admin/support for requests to Churpay, /api/admin/activation
   for readiness reviews. Requests and reviews are rows with a status word; each opens in the portal's centred sheet. */
(function () {
  var state = { host: null, ctx: null, tickets: [], count: 0, filter: '', offset: 0, activation: null, error: '' };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function when(iso) { var d = new Date(iso); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short' }).replace(/,/g, '') + ' ' + String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function request(path, opts) { return state.ctx.request(path, opts); }
  var STATUS = { OPEN: ['wait', 'Open'], PENDING: ['new', 'Waiting on you'], RESOLVED: ['ok', 'Resolved'], CLOSED: ['off', 'Closed'] };
  var PRIORITY = { LOW: 'Low', NORMAL: 'Normal', HIGH: 'High', URGENT: 'Urgent' };

  function render() {
    var host = state.host; if (!host) return;
    var filters = [['', 'All'], ['OPEN', 'Open'], ['PENDING', 'Waiting on you'], ['RESOLVED', 'Resolved'], ['CLOSED', 'Closed']].map(function (f) {
      return '<button type="button" class="chip' + (state.filter === f[0] ? ' on' : '') + '" data-sp-filter="' + f[0] + '">' + esc(f[1]) + '</button>';
    }).join('');
    var rows = state.tickets.map(function (t) {
      var st = STATUS[t.status] || ['off', String(t.status || '').toLowerCase()];
      return '<div class="act" role="button" tabindex="0" data-sp-open="' + esc(t.id) + '">' + svg(t.priority === 'URGENT' || t.priority === 'HIGH' ? 'ob-bell' : 'ob-statement') +
        '<span><b>' + esc(t.subject) + '</b><small>' + esc((PRIORITY[t.priority] || t.priority) + ' priority · updated ' + when(t.updated_at)) + '</small></span>' + stw(st[0], st[1]) + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-statement') + '<span><b>' + (state.filter ? 'None here' : 'No requests yet') + '</b><small>Ask Churpay anything: a payment, a setting, something not working</small></span>' + stw('ok', 'Clear') + '</div>';
    var more = state.count > state.offset + state.tickets.length || state.offset > 0
      ? '<div class="plan-foot"><button type="button" class="chip" data-sp-page="-1"' + (state.offset ? '' : ' disabled') + '>Previous</button><span class="tiny">' + state.count + ' requests</span><button type="button" class="chip" data-sp-page="1"' + (state.offset + state.tickets.length >= state.count ? ' disabled' : '') + '>Next</button></div>' : '';
    var open = state.tickets.filter(function (t) { return t.status === 'OPEN' || t.status === 'PENDING'; }).length;
    var supportCard = '<section class="card sunset"><h3>Churpay support</h3><div class="sub">' + (open ? open + ' open · we answer within the hours in your activation checklist' : 'Requests you sent to Churpay') + '</div>' +
      '<div class="ic"><span class="ic-go" data-sp-new title="New request"><i class="ti ti-plus"></i><em class="ic-t">New</em></span></div>' +
      '<div class="fopts" style="margin:8px 0 4px">' + filters + '</div><div class="rows">' + rows + '</div>' + more +
      '<div class="plan-foot"><button type="button" class="chip dark" data-sp-new><i class="ti ti-plus"></i> New request</button><span class="sp"></span><span class="tiny">An urgent Sunday issue: also call your agreed incident contact.</span></div></section>';

    var a = state.activation;
    var reviewsCard;
    if (!a) reviewsCard = '<section class="card sunset"><h3>Readiness reviews</h3><div class="sub">Loading…</div><div class="rows skel"><div></div><div></div></div></section>';
    else {
      var done = a.reviews.length, total = a.items.length || 1;
      var bricks = '<div class="bricks" style="display:flex;gap:4px;margin:10px 0">' + Array.from({ length: 10 }).map(function (_, i) { return '<i style="flex:1;height:8px;border-radius:3px;background:' + (i < Math.round(done / total * 10) ? 'var(--art)' : 'var(--art-pale)') + '"></i>'; }).join('') + '</div>';
      reviewsCard = '<section class="card sunset"><h3>Readiness reviews</h3><div class="sub">' + done + ' of ' + a.items.length + ' recorded · evidence and an accountable person for each check</div>' + bricks + '<div class="rows">' +
        a.items.map(function (it) {
          var r = a.reviews.filter(function (x) { return x.item_key === it.key; })[0];
          return '<div class="act" role="button" tabindex="0" data-sp-review="' + esc(it.key) + '">' + svg('ob-cert') + '<span><b>' + esc(it.title) + '</b><small>' + esc(r ? 'By ' + (r.owner_name || 'assigned owner') + ' · ' + when(r.reviewed_at) : 'Evidence not recorded yet') + '</small></span>' + (r ? stw('ok', 'Recorded') : stw('wait', 'Record')) + '</div>';
        }).join('') + '</div><div class="plan-foot"><a class="chip" href="/admin/readiness-training.html" target="_blank" rel="noopener"><i class="ti ti-book"></i> Training and rehearsal guide</a><span class="sp"></span><span class="tiny">These reviews do not switch payments on.</span></div></section>';
    }
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny" style="color:var(--late)">' + esc(state.error) + '</p>' : '') +
      '<div class="nv-grid hy2" style="grid-template-columns:1.4fr 1fr">' + supportCard + reviewsCard + '</div></div>';
  }

  function closeModal() { var m = document.getElementById('betaSpModal'); if (m) m.remove(); }
  function modal(title, sub, body, foot) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaSpModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-sp-close></i></div>' + body + '<div class="cal-error" hidden></div><div class="mf">' + foot + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-sp-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (box) { box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; } }

  function newRequest() {
    var pr = 'NORMAL', kind = 'QUESTION';
    var wrap = modal('New support request', 'Churpay support reads every one', '<label class="fld"><span>Subject</span><input name="subject" required maxlength="160" placeholder="Card gifts not showing since Sunday"></label>' +
      '<label class="fld"><span>What happened? Include the task and any reference</span><textarea name="body" rows="4" required placeholder="What you were doing, what you expected, and what you saw"></textarea></label>' +
      '<div class="fld"><span>What is it?</span><div class="fopts" data-sp-kind>' + [['QUESTION', 'A question'], ['PROBLEM', 'Something is broken'], ['IDEA', 'An idea for Churpay']].map(function (k) { return '<button type="button" class="chip' + (k[0] === kind ? ' on' : '') + '" data-k="' + k[0] + '">' + k[1] + '</button>'; }).join('') + '</div></div>' +
      '<div class="fld"><span>Priority</span><div class="fopts" data-sp-prio>' + Object.keys(PRIORITY).map(function (k) { return '<button type="button" class="chip' + (k === pr ? ' on' : '') + '" data-p="' + k + '">' + PRIORITY[k] + '</button>'; }).join('') + '</div></div>',
      '<button type="button" class="btn ghost sm" data-sp-close>Cancel</button><button type="submit" class="chip dark">Send to Churpay</button>');
    var form = $('form', wrap); form.subject.focus();
    $('[data-sp-kind]', wrap).addEventListener('click', function (e) { var b = e.target.closest('[data-k]'); if (!b) return; kind = b.getAttribute('data-k'); wrap.querySelectorAll('[data-k]').forEach(function (x) { x.classList.toggle('on', x === b); }); });
    $('[data-sp-prio]', wrap).addEventListener('click', function (e) { var b = e.target.closest('[data-p]'); if (!b) return; pr = b.getAttribute('data-p'); wrap.querySelectorAll('[data-p]').forEach(function (x) { x.classList.toggle('on', x === b); }); });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); btn.disabled = true;
      request('/api/admin/support', { method: 'POST', body: { subject: form.subject.value.trim(), body: form.body.value.trim(), priority: pr, kind: kind } })
        .then(function (d) { closeModal(); toast('Sent · reference ' + String(d.ticket && d.ticket.id || '').slice(0, 8)); loadTickets(); })
        .catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }

  function openTicket(id) {
    request('/api/admin/support/' + id).then(function (d) {
      var t = d.ticket || {}, closed = t.status === 'CLOSED' || t.status === 'RESOLVED';
      var st = STATUS[t.status] || ['off', t.status];
      var thread = (d.updates || []).map(function (u) { return '<div>' + svg('ob-people') + '<span><b>' + esc(u.author || 'Churpay') + '</b><small style="white-space:pre-wrap">' + esc(u.body) + '</small></span><span class="tiny">' + esc(when(u.created_at)) + '</span></div>'; }).join('') || '<p class="tiny">No messages yet.</p>';
      var wrap = modal(t.subject || 'Support request', 'Reference ' + String(id).slice(0, 8) + ' · ' + st[1] + ' · ' + (PRIORITY[t.priority] || t.priority) + ' priority',
        '<div class="rows" style="max-height:320px;overflow:auto">' + thread + '</div>' +
        '<label class="fld"><span>' + (closed ? 'Why are you reopening it?' : 'Add an update, or say why it needs escalating') + '</span><textarea name="message" rows="3"></textarea></label>',
        '<button type="button" class="btn ghost sm" data-sp-close>Close</button><span class="sp"></span>' +
        (closed ? '<button type="button" class="chip" data-sp-act="REOPEN">Reopen</button>' : '<button type="button" class="btn ghost sm" data-sp-act="CLOSE">Mark solved</button><button type="button" class="chip" data-sp-act="ESCALATE">Escalate</button><button type="button" class="chip dark" data-sp-act="UPDATE">Add update</button>'));
      wrap.addEventListener('click', function (e) {
        var b = e.target.closest('[data-sp-act]'); if (!b) return;
        var action = b.getAttribute('data-sp-act'), msg = $('textarea[name="message"]', wrap).value.trim();
        if ((action === 'UPDATE' || action === 'ESCALATE') && !msg) { showError(wrap, new Error('Write the update first.')); return; }
        b.disabled = true;
        request('/api/admin/support/' + id, { method: 'PATCH', body: { version: t.version, action: action, message: msg } })
          .then(function () { toast({ UPDATE: 'Update sent', ESCALATE: 'Escalated to Churpay', CLOSE: 'Marked solved', REOPEN: 'Reopened' }[action] || 'Saved'); loadTickets(); openTicket(id); })
          .catch(function (err) { b.disabled = false; showError(wrap, err); });
      });
    }).catch(function (err) { toast(err.message || 'Could not open the request'); });
  }

  function openReview(key) {
    var a = state.activation; if (!a) return;
    var it = a.items.filter(function (x) { return x.key === key; })[0]; if (!it) return;
    var r = a.reviews.filter(function (x) { return x.item_key === key; })[0];
    var profile = (state.ctx && state.ctx.profile) || {};
    var owner = { id: (r && r.owner_member_id) || profile.id, name: (r && r.owner_name) || profile.fullName || 'Me' };
    var wrap = modal(it.title, r ? 'Recorded by ' + (r.owner_name || 'assigned owner') + ' · ' + when(r.reviewed_at) : 'Not recorded yet',
      '<p class="tiny" style="margin:0 0 8px">' + esc(it.detail || '') + '</p>' +
      '<div class="fld"><span>Accountable person</span><div data-sp-owner style="font-weight:500;margin-top:4px">' + esc(owner.name) + '</div></div>' +
      '<label class="fld"><span>Find someone else</span><input name="q" autocomplete="off" placeholder="Type two letters of a name"></label><div class="rows" data-sp-people></div>' +
      '<label class="fld"><span>Evidence, date and reference</span><textarea name="evidence" rows="3" placeholder="Tested on 28 Sept with the finance team · ref SUP-104">' + esc((r && r.evidence) || '') + '</textarea></label>',
      '<button type="button" class="btn ghost sm" data-sp-close>Cancel</button><button type="submit" class="chip dark">Save review</button>');
    var form = $('form', wrap), timer = null;
    form.q.addEventListener('input', function () {
      var q = form.q.value.trim(); window.clearTimeout(timer);
      timer = window.setTimeout(function () {
        if (q.length < 2) { $('[data-sp-people]', wrap).innerHTML = ''; return; }
        request('/api/admin/church-life/member-profiles?limit=8&search=' + encodeURIComponent(q)).then(function (d) {
          $('[data-sp-people]', wrap).innerHTML = (d.profiles || []).map(function (p) { return '<div class="act" role="button" tabindex="0" data-pick="' + esc(p.memberPk) + '" data-name="' + esc(p.fullName) + '">' + svg('ob-profile') + '<span><b>' + esc(p.fullName) + '</b></span></div>'; }).join('') || '<p class="tiny">Nobody by that name</p>';
        }).catch(function () {});
      }, 220);
    });
    wrap.addEventListener('click', function (e) {
      var p = e.target.closest('[data-pick]'); if (!p) return;
      owner = { id: p.getAttribute('data-pick'), name: p.getAttribute('data-name') };
      $('[data-sp-owner]', wrap).textContent = owner.name; $('[data-sp-people]', wrap).innerHTML = ''; form.q.value = '';
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); btn.disabled = true;
      request('/api/admin/activation/' + key, { method: 'PUT', body: { version: (r && r.version) || 0, ownerMemberId: owner.id, evidence: form.evidence.value.trim() } })
        .then(function () { closeModal(); toast(it.title + ' · review saved'); loadActivation(); })
        .catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }

  function loadTickets() {
    return request('/api/admin/support?offset=' + state.offset + '&status=' + state.filter).then(function (d) {
      state.tickets = d.tickets || []; state.count = (d.meta && d.meta.count) || state.tickets.length; state.error = ''; render();
    }).catch(function (err) { state.error = err.message || 'Could not load support requests'; render(); });
  }
  function loadActivation() {
    return request('/api/admin/activation').then(function (d) { state.activation = { items: d.items || [], reviews: d.reviews || [] }; render(); })
      .catch(function () { state.activation = { items: [], reviews: [] }; render(); });
  }
  function bind(host) {
    if (host.__spBound) return; host.__spBound = true;
    host.addEventListener('click', function (e) {
      var b;
      if ((b = e.target.closest('[data-sp-filter]'))) { state.filter = b.getAttribute('data-sp-filter'); state.offset = 0; loadTickets(); return; }
      if ((b = e.target.closest('[data-sp-page]'))) { state.offset = Math.max(0, state.offset + 50 * Number(b.getAttribute('data-sp-page'))); loadTickets(); return; }
      if (e.target.closest('[data-sp-new]')) { newRequest(); return; }
      if ((b = e.target.closest('[data-sp-open]'))) { openTicket(b.getAttribute('data-sp-open')); return; }
      if ((b = e.target.closest('[data-sp-review]'))) { openReview(b.getAttribute('data-sp-review')); }
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-sp-open],[data-sp-review]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpaySunsetSupport = { render: function (host, ctx) { state.host = host; state.ctx = ctx || {}; bind(host); render(); loadTickets(); loadActivation(); } };
})();
