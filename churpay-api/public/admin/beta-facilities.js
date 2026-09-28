/* beta-facilities.js — Church Life › Services › Rooms and equipment, in the lock language (cards, rows with
   illustrations, status words, the calendar's centred modal). Replaces planning.js view 'resources' with the same
   API and every action it had:
     GET   /api/admin/planning/resources           rooms/equipment + bookings (from a week ago)
     POST  /api/admin/planning/resources           add a room or equipment (name, kind, capacity, approval)
     PATCH /api/admin/planning/resources/:id       edit (name, capacity, available, approval) with version
     POST  /api/admin/planning/bookings            request a booking (title, resource, start, end, notes)
     PUT   /api/admin/planning/bookings/:id        reschedule (title, start, end, notes) — starts approval again
     PATCH /api/admin/planning/bookings/:id        approve / decline (REJECTED) / cancel, with version
   Who asked comes from the members list (read only, best effort). */
(function () {
  var state = { host: null, ctx: null, data: null, loading: false, error: '', view: 'upcoming', names: {}, namesAsked: false };
  var ACTIVE = { PENDING: 1, APPROVED: 1 };
  var DAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sept', 'Oct', 'Nov', 'Dec'];

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text, icon) { return '<em class="stw ' + kind + '">' + (icon ? '<i class="ti ti-' + icon + '"></i> ' : '') + esc(text) + '</em>'; }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function request(path, opts) { return state.ctx.request(path, opts); }
  function pad(n) { return String(n).padStart(2, '0'); }
  function dayWord(d) { return DAYS[d.getDay()] + ' ' + d.getDate() + ' ' + MONTHS[d.getMonth()]; }
  function hm(d) { return pad(d.getHours()) + ':' + pad(d.getMinutes()); }
  function ymd(d) { return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()); }
  function sameDay(a, b) { return ymd(a) === ymd(b); }
  function when(b) {
    var s = new Date(b.starts_at), e = new Date(b.ends_at);
    return sameDay(s, e) ? dayWord(s) + ' · ' + hm(s) + '–' + hm(e) : dayWord(s) + ' ' + hm(s) + ' – ' + dayWord(e) + ' ' + hm(e);
  }
  function myId() { var p = state.ctx && state.ctx.profile; return p && (p.id || p.memberPk) ? String(p.id || p.memberPk) : ''; }
  function resources() { return (state.data && state.data.resources) || []; }
  function bookings() { return (state.data && state.data.bookings) || []; }
  function resourceOf(b) { return resources().filter(function (r) { return r.id === b.resource_id; })[0] || null; }
  function kindWord(r) { return r && r.kind === 'EQUIPMENT' ? 'Equipment' : 'Room'; }

  // An illustration from the resource's name, from the portal sprite.
  function illo(r) {
    var t = String((r && r.name) || '').toLowerCase();
    if (/hall|sanctuary|auditorium|church|chapel/.test(t)) return 'ob-church';
    if (/kid|child|creche|nursery|sunday school|toddler/.test(t)) return 'ob-child';
    if (/projector|screen|beamer/.test(t)) return 'ob-projector';
    if (/mixer|desk|console/.test(t)) return 'ob-mixer';
    if (/\bmic|microphone/.test(t)) return 'ob-mic';
    if (/speaker|\bpa\b|sound|monitor/.test(t)) return 'ob-speaker';
    if (/light/.test(t)) return 'ob-lights';
    if (/generator|power/.test(t)) return 'ob-generator';
    if (/tent|marquee|gazebo/.test(t)) return 'ob-tent';
    if (/bus|kombi|van|quantum/.test(t)) return 'ob-bus';
    if (/\bcar\b|vehicle/.test(t)) return 'ob-car';
    if (/laptop|computer|pc\b/.test(t)) return 'ob-laptop';
    if (/camera|video/.test(t)) return 'ob-camera';
    if (/piano|keyboard|keys/.test(t)) return 'ob-piano';
    if (/drum/.test(t)) return 'ob-drum';
    if (/guitar|bass/.test(t)) return 'ob-guitar';
    if (/chair|table|bench/.test(t)) return 'ob-chair';
    if (/kitchen|fridge|urn|stove/.test(t)) return 'ob-fridge';
    if (/office|study|room|boardroom|vestry/.test(t)) return 'ob-house';
    return r && r.kind === 'EQUIPMENT' ? 'ob-tools' : 'ob-house';
  }

  // Two waiting-or-booked bookings of the same room that overlap. The API refuses these, so this only
  // shows up for older rows — but when it does, it must be seen.
  function clashes() {
    var list = bookings().filter(function (b) { return ACTIVE[b.status]; }), out = {};
    for (var i = 0; i < list.length; i++) for (var j = i + 1; j < list.length; j++) {
      var a = list[i], b = list[j];
      if (a.resource_id !== b.resource_id) continue;
      if (new Date(a.starts_at) < new Date(b.ends_at) && new Date(a.ends_at) > new Date(b.starts_at)) {
        (out[a.id] = out[a.id] || []).push(b.title); (out[b.id] = out[b.id] || []).push(a.title);
      }
    }
    return out;
  }

  function whoAsked(b) {
    if (!b.requested_by) return '';
    if (myId() && String(b.requested_by) === myId()) return 'you asked';
    var n = state.names[b.requested_by];
    return n ? 'asked by ' + String(n).trim().split(/\s+/)[0] : 'asked by a staff member';
  }

  function statusWord(b, clash) {
    var past = new Date(b.ends_at) < new Date();
    if (clash) return stw('late', 'Clash', 'alert-triangle');
    if (b.status === 'PENDING') return stw('wait', past ? 'Never approved' : 'Waiting', 'clock');
    if (b.status === 'APPROVED') return stw(past ? 'off' : 'ok', past ? 'Done' : 'Booked', past ? '' : 'circle-check');
    if (b.status === 'REJECTED') return stw('off', 'Declined');
    return stw('off', 'Cancelled');
  }

  function bookingRow(b, clashMap) {
    var r = resourceOf(b), clash = clashMap[b.id];
    var past = new Date(b.ends_at) < new Date();
    var live = ACTIVE[b.status] && !past;
    var mine = myId() && String(b.requested_by) === myId();
    var bits = [(b.resource_name || (r && r.name) || 'Room') + ' · ' + when(b), whoAsked(b)];
    if (clash) bits.push('clashes with ' + clash.join(', '));
    else if (b.status === 'PENDING' && live) bits.push(mine ? 'another staff member approves' : 'waiting for approval');
    var acts = '';
    if (live && b.status === 'PENDING' && !clash) {
      acts = '<span class="row-acts">' + (mine ? '' : '<button type="button" data-fac-status="APPROVED" data-id="' + esc(b.id) + '">Approve</button>') +
        '<button type="button" class="danger" data-fac-status="REJECTED" data-id="' + esc(b.id) + '">Decline</button></span>';
    }
    var open = ACTIVE[b.status] && !past;
    return '<div' + (open ? ' class="act" role="button" tabindex="0" data-fac-booking="' + esc(b.id) + '"' : '') + (!ACTIVE[b.status] || past ? ' style="opacity:.6"' : '') + '>' +
      svg(illo(r || { name: b.resource_name })) + '<span><b>' + esc(b.title) + '</b><small>' + esc(bits.filter(Boolean).join(' · ')) + '</small></span>' +
      (acts || statusWord(b, clash)) + '</div>';
  }

  function render() {
    var host = state.host; if (!host) return;
    var now = new Date(), clashMap = clashes();
    var all = bookings().slice().sort(function (a, b) { return new Date(a.starts_at) - new Date(b.starts_at); });
    var upcoming = all.filter(function (b) { return new Date(b.ends_at) >= now; });
    var past = all.filter(function (b) { return new Date(b.ends_at) < now; }).reverse();
    var waiting = upcoming.filter(function (b) { return b.status === 'PENDING'; });
    var nClash = Object.keys(clashMap).length;
    var shown = state.view === 'waiting' ? waiting : state.view === 'past' ? past : upcoming;
    var res = resources(), open = res.filter(function (r) { return r.active; });

    var head = '<div class="plan-head"><span class="cal-views">' +
      '<button type="button" class="chip' + (state.view === 'upcoming' ? ' on' : '') + '" data-fac-view="upcoming">Upcoming</button>' +
      '<button type="button" class="chip' + (state.view === 'waiting' ? ' on' : '') + '" data-fac-view="waiting">Waiting for approval' + (waiting.length ? ' · ' + waiting.length : '') + '</button>' +
      '<button type="button" class="chip' + (state.view === 'past' ? ' on' : '') + '" data-fac-view="past">Last 7 days</button></span>' +
      (nClash ? stw('late', nClash + ' bookings clash', 'alert-triangle') : '') +
      '<span class="sp"></span>' +
      '<button type="button" class="chip dark" data-fac-book' + (open.length ? '' : ' disabled title="Add a room or equipment first"') + '><i class="ti ti-plus"></i> Book a room</button></div>';

    var rows;
    if (state.loading) rows = '<div></div><div></div><div></div>';
    else if (state.error) rows = '<div class="quiet">' + svg('ob-house') + '<span><b>Could not load bookings</b><small>' + esc(state.error) + '</small></span></div>';
    else if (!res.length) rows = '<div class="quiet">' + svg('ob-cal') + '<span><b>No bookings yet</b><small>Add your hall and equipment first, then teams can book them here.</small></span></div>';
    else if (!shown.length) rows = '<div class="quiet">' + svg('ob-cal') + '<span><b>' + (state.view === 'waiting' ? 'Nothing waiting' : state.view === 'past' ? 'Nothing in the last 7 days' : 'Nothing booked yet') + '</b><small>' +
      (state.view === 'waiting' ? 'Requests for rooms that need approval wait here for another staff member.' : 'Use Book a room to reserve the hall or equipment for a meeting, rehearsal or event.') + '</small></span></div>';
    else rows = shown.map(function (b) { return bookingRow(b, clashMap); }).join('');

    var bookCard = '<section class="card sunset"><h3>Bookings</h3><div class="sub">' +
      esc(state.loading ? 'Loading' : upcoming.filter(function (b) { return ACTIVE[b.status]; }).length + ' coming up · ' + waiting.length + ' waiting for approval') + '</div>' +
      (open.length ? '<div class="ic"><span class="ic-go" data-fac-book><i class="ti ti-plus"></i><em class="ic-t">Book</em></span></div>' : '') +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + rows + '</div></section>';

    var resRows;
    if (state.loading) resRows = '<div></div><div></div>';
    else if (!res.length) resRows = '<div class="quiet">' + svg('ob-church') + '<span><b>No rooms or equipment yet</b><small>Add your hall and equipment so teams can book them.</small></span></div>';
    else resRows = res.map(function (r) {
      var meta = [kindWord(r), r.capacity ? r.capacity + (r.kind === 'EQUIPMENT' ? ' available' : ' people') : null, r.approval_required ? 'needs approval' : 'books straight away'].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-fac-resource="' + esc(r.id) + '">' + svg(illo(r)) + '<span><b>' + esc(r.name) + '</b><small>' + esc(meta) + '</small></span>' +
        (r.active ? stw('ok', 'Available') : stw('off', 'Not available')) + '</div>';
    }).join('');
    var resCard = '<section class="card sunset"><h3>Rooms and equipment</h3><div class="sub">' +
      esc(state.loading ? 'Loading' : res.length + ' in all · ' + open.length + ' available · tap one to edit') + '</div>' +
      '<div class="ic"><span class="ic-go" data-fac-add><i class="ti ti-plus"></i><em class="ic-t">Add</em></span></div>' +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + resRows + '</div></section>';

    host.innerHTML = '<div class="sunset-overview plans facilities">' + head + '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + bookCard + resCard + '</div></div>';
  }

  function lookupNames() {
    if (state.namesAsked) return;
    var me = myId();
    var need = bookings().some(function (b) { return b.requested_by && String(b.requested_by) !== me; });
    if (!need) return;
    state.namesAsked = true;
    request('/api/admin/members?limit=200').then(function (res) {
      ((res && (res.members || res.rows)) || []).forEach(function (m) { if (m && m.id) state.names[m.id] = m.fullName || m.full_name || ''; });
      render();
    }).catch(function () { /* names are a nicety; the row falls back to "a staff member" */ });
  }

  function load() {
    state.loading = !state.data; state.error = ''; render();
    return request('/api/admin/planning/resources').then(function (res) {
      state.data = res || { resources: [], bookings: [] }; state.loading = false; render(); lookupNames();
    }).catch(function (err) { state.loading = false; state.error = (err && err.message) || 'Please retry'; render(); });
  }

  function setStatus(b, status, btn) {
    var word = { APPROVED: 'Approved', REJECTED: 'Declined', CANCELLED: 'Booking cancelled' }[status];
    if (btn) btn.disabled = true;
    return request('/api/admin/planning/bookings/' + encodeURIComponent(b.id), { method: 'PATCH', body: { status: status, version: b.version } })
      .then(function () { closeModal(); toast(word); load(); })
      .catch(function (err) { if (btn) btn.disabled = false; toast((err && err.message) || 'Could not save'); });
  }

  /* ---------- the modal ---------- */
  function closeModal() { var m = document.getElementById('betaFacilitiesModal'); if (m) m.remove(); document.removeEventListener('keydown', onKey); }
  function onKey(e) { if (e.key === 'Escape') closeModal(); }
  function modal(title, sub, body, foot) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaFacilitiesModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub) + '</span></div><i class="ti ti-x" data-fac-close title="Close"></i></div>' +
      body + '<div class="mf">' + (foot || '') + '<button type="button" class="btn ghost sm" data-fac-close>Close</button><button type="submit" class="btn sm">Save</button></div></form>';
    document.body.appendChild(wrap);
    // outside clicks keep the form (founder 2026-09-27): only ×, Close, Save or Esc close it
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-fac-close]')) closeModal(); });
    document.addEventListener('keydown', onKey);
    var first = wrap.querySelector('input:not([type=hidden]),select'); if (first) first.focus();
    return wrap;
  }
  function saving(form, promise, word) {
    var btn = form.querySelector('button[type="submit"]'); btn.disabled = true;
    return promise.then(function () { closeModal(); toast(word); load(); })
      .catch(function (err) { btn.disabled = false; toast((err && err.message) || 'Could not save'); });
  }
  // A field whose answer is one of a few chips (the diary's Public/Private pattern), inside the field's box.
  function choice(label, name, value, opts) {
    return '<div class="fld"><span>' + esc(label) + '</span><div class="fopts" style="margin:4px 0 0" data-fac-choice="' + name + '">' + opts.map(function (o) {
      return '<button type="button" class="chip' + (o[0] === value ? ' on' : '') + '" data-val="' + o[0] + '">' + (o[2] ? '<i class="ti ti-' + o[2] + '"></i> ' : '') + esc(o[1]) + '</button>';
    }).join('') + '</div><input type="hidden" name="' + name + '" value="' + esc(value) + '"></div>';
  }
  function wireChoices(wrap) {
    wrap.addEventListener('click', function (e) {
      var b = e.target.closest('[data-fac-choice] [data-val]'); if (!b) return;
      var box = b.closest('[data-fac-choice]');
      box.querySelectorAll('[data-val]').forEach(function (x) { x.classList.toggle('on', x === b); });
      wrap.querySelector('input[name="' + box.getAttribute('data-fac-choice') + '"]').value = b.getAttribute('data-val');
    });
  }

  function openResource(r) {
    var isEdit = !!r;
    var body = '<label class="fld"><span>Name</span><input name="name" required maxlength="180" placeholder="Main hall, projector, church bus" value="' + esc(isEdit ? r.name : '') + '"></label>' +
      (isEdit ? '<label class="fld"><span>Type</span><input value="' + esc(kindWord(r)) + '" disabled></label>'
        : choice('Type', 'kind', 'ROOM', [['ROOM', 'Room', 'door'], ['EQUIPMENT', 'Equipment', 'tools']])) +
      '<label class="fld"><span>Capacity (optional)</span><input name="capacity" type="number" min="1" step="1" placeholder="How many people or items" value="' + esc(isEdit && r.capacity ? r.capacity : '') + '"></label>' +
      (isEdit ? choice('Can it be booked?', 'active', r.active ? 'true' : 'false', [['true', 'Available', 'circle-check'], ['false', 'Not available (closed)', 'circle-x']]) : '') +
      choice('Approval', 'approval', !isEdit || r.approval_required ? 'true' : 'false', [['true', 'Another staff member must approve', 'user-check'], ['false', 'Books straight away', 'bolt']]);
    var wrap = modal(isEdit ? 'Edit ' + r.name : 'Add a room or equipment', isEdit ? kindWord(r) + (r.active ? ' · available' : ' · not available') : 'Teams can book it once it is here.', body);
    wireChoices(wrap);
    var form = wrap.querySelector('form');
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = form.elements, cap = f.capacity.value;
      if (isEdit) {
        saving(form, request('/api/admin/planning/resources/' + encodeURIComponent(r.id), { method: 'PATCH', body: { version: r.version, name: f.name.value, capacity: cap, active: f.active.value === 'true', approvalRequired: f.approval.value === 'true' } }), 'Saved');
      } else {
        saving(form, request('/api/admin/planning/resources', { method: 'POST', body: { name: f.name.value, kind: f.kind.value, capacity: cap || null, approvalRequired: f.approval.value === 'true' } }), 'Added · teams can book it now');
      }
    });
  }

  function dateTimeFields(start, end) {
    // each pair in its own line, so the half-width fields sit side by side (the calendar's .fld.half)
    return '<div><label class="fld half"><span>Starts on</span><input name="sd" type="date" required value="' + esc(start ? ymd(start) : '') + '"></label><label class="fld half"><span>at</span><input name="st" type="time" required value="' + esc(start ? hm(start) : '') + '"></label></div>' +
      '<div><label class="fld half"><span>Ends on</span><input name="ed" type="date" required value="' + esc(end ? ymd(end) : '') + '"></label><label class="fld half"><span>at</span><input name="et" type="time" required value="' + esc(end ? hm(end) : '') + '"></label></div>';
  }
  function wireDates(form) {
    var sd = form.elements.sd, ed = form.elements.ed;
    sd.addEventListener('change', function () { if (!ed.value || ed.value < sd.value) ed.value = sd.value; });
  }
  function isoOf(d, t) { return d && t ? new Date(d + 'T' + t).toISOString() : null; }

  function openBooking() {
    var open = resources().filter(function (r) { return r.active; });
    if (!open.length) { toast('Add a room or equipment first'); return; }
    var body = '<label class="fld"><span>What is it for</span><input name="title" required maxlength="180" placeholder="Youth meeting, choir practice, wedding"></label>' +
      '<label class="fld"><span>Room or equipment</span><select name="resourceId" required>' + open.map(function (r) {
        return '<option value="' + esc(r.id) + '">' + esc(r.name + ' · ' + kindWord(r) + (r.approval_required ? ' · needs approval' : '')) + '</option>';
      }).join('') + '</select></label>' + dateTimeFields(null, null) +
      '<label class="fld"><span>Notes (optional)</span><textarea name="notes" rows="2" maxlength="1000" placeholder="Set-up, how many chairs, who has the key"></textarea></label>';
    var wrap = modal('Book a room', 'Rooms that need approval wait for another staff member.', body);
    var form = wrap.querySelector('form'); wireDates(form);
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = form.elements, r = open.filter(function (x) { return x.id === f.resourceId.value; })[0];
      saving(form, request('/api/admin/planning/bookings', { method: 'POST', body: { title: f.title.value, resourceId: f.resourceId.value, startsAt: isoOf(f.sd.value, f.st.value), endsAt: isoOf(f.ed.value, f.et.value), notes: f.notes.value } }),
        r && r.approval_required ? 'Requested · waiting for approval' : 'Booked');
    });
  }

  function openBookingEdit(b) {
    var mine = myId() && String(b.requested_by) === myId();
    var body = '<label class="fld"><span>What is it for</span><input name="title" required maxlength="180" value="' + esc(b.title) + '"></label>' +
      '<label class="fld"><span>Room or equipment</span><input value="' + esc(b.resource_name || '') + '" disabled></label>' +
      dateTimeFields(new Date(b.starts_at), new Date(b.ends_at)) +
      '<label class="fld"><span>Notes (optional)</span><textarea name="notes" rows="2" maxlength="1000">' + esc(b.notes || '') + '</textarea></label>' +
      '<div class="sub">Changing the time or details starts approval again.</div>';
    var foot = (b.status === 'PENDING' && !mine ? '<button type="button" class="btn ghost sm" data-fac-m-status="APPROVED">Approve</button>' : '') +
      (b.status === 'PENDING' ? '<button type="button" class="btn ghost sm" data-fac-m-status="REJECTED">Decline</button>' : '') +
      '<button type="button" class="btn ghost sm" data-fac-m-status="CANCELLED">Cancel booking</button><span class="sp"></span>';
    var wrap = modal('Change booking', (b.resource_name || '') + ' · ' + when(b) + ' · ' + (b.status === 'PENDING' ? 'waiting for approval' : 'booked'), body, foot);
    var form = wrap.querySelector('form'); wireDates(form);
    wrap.addEventListener('click', function (e) {
      var s = e.target.closest('[data-fac-m-status]'); if (!s) return;
      var st = s.getAttribute('data-fac-m-status');
      if (st === 'CANCELLED' && !window.confirm('Cancel "' + b.title + '"? The room becomes free for others.')) return;
      setStatus(b, st, s);
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = form.elements;
      saving(form, request('/api/admin/planning/bookings/' + encodeURIComponent(b.id), { method: 'PUT', body: { version: b.version, title: f.title.value, startsAt: isoOf(f.sd.value, f.st.value), endsAt: isoOf(f.ed.value, f.et.value), notes: f.notes.value } }), 'Saved');
    });
  }

  function byId(list, id) { return list.filter(function (x) { return x.id === id; })[0]; }
  function bind(host) {
    if (host.__facBound) return; host.__facBound = true;
    host.addEventListener('click', function (e) {
      var t = e.target, b;
      if ((b = t.closest('[data-fac-status]'))) { var bk = byId(bookings(), b.getAttribute('data-id')); if (bk) setStatus(bk, b.getAttribute('data-fac-status'), b); return; }
      if ((b = t.closest('[data-fac-view]'))) { state.view = b.getAttribute('data-fac-view'); render(); return; }
      if (t.closest('[data-fac-book]')) { if (!t.closest('[disabled]')) openBooking(); return; }
      if (t.closest('[data-fac-add]')) { openResource(null); return; }
      if ((b = t.closest('[data-fac-resource]'))) { var r = byId(resources(), b.getAttribute('data-fac-resource')); if (r) openResource(r); return; }
      if ((b = t.closest('[data-fac-booking]'))) { var x = byId(bookings(), b.getAttribute('data-fac-booking')); if (x) openBookingEdit(x); }
    });
    host.addEventListener('keydown', function (e) {
      if (e.key !== 'Enter' && e.key !== ' ') return;
      var b = e.target.closest && e.target.closest('[data-fac-resource],[data-fac-booking]');
      if (b && e.target === b) { e.preventDefault(); b.click(); }
    });
  }

  function render_(host, ctx) {
    state.host = host; state.ctx = ctx || {}; state.data = null; state.names = {}; state.namesAsked = false;
    host.innerHTML = '<div class="sunset-overview plans facilities"><div class="rows skel"><div></div><div></div><div></div></div></div>';
    bind(host);
    load();
  }
  window.ChurpaySunsetFacilities = { render: render_ };
})();
