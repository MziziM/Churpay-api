/* beta-child-safety.js — Church Life › Children › Child safety, in the lock language (cards, rows with illustrations,
   status words, the calendar's centred modal). Rebuilt from the legacy child-safety.js with every action kept and the
   same request bodies: the safety directory (search, pages of 50), a child's safety information and room, authorised
   collectors (supervisor review), school grade (one child or the selected ones together), the checked-in emergency
   roster (move room, print, ask for a supervised pickup) and pickup exceptions (a different supervisor approves).
   API: /api/admin/children/* (src/routes.child-safety.js). */
(function () {
  var PAGE = 50;
  var state = {
    host: null, ctx: null, supervisor: false, me: '',
    search: '', offset: 0, gen: 0,
    dir: null, dirLoading: true, dirError: '',
    rooms: [], roster: null, rosterLoading: true, rosterError: '',
    reviews: null, reviewsLoading: true, reviewsError: '',
    selection: new Map(), timer: 0
  };

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text, icon) { return '<em class="stw ' + kind + '">' + (icon ? '<i class="ti ti-' + icon + '"></i> ' : '') + esc(text) + '</em>'; }
  function when(s) {
    if (!s) return '';
    var d = new Date(s); if (isNaN(d)) return '';
    return d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, '') + ' · ' + d.toLocaleTimeString('en-ZA', { hour: '2-digit', minute: '2-digit' });
  }
  function clock(s) { var d = new Date(s); return isNaN(d) ? '' : d.toLocaleTimeString('en-ZA', { hour: '2-digit', minute: '2-digit' }); }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3600); }
  function request(path, opts) { return state.ctx.request(path, opts); }
  function msg(err, fallback) { return (err && err.message) || fallback || 'Please retry'; }
  function plural(n, one, many) { return n + ' ' + (n === 1 ? one : many); }

  // Allergy and medical words, the same three allergy states the legacy page named.
  var ALLERGY = [['UNKNOWN', 'Not yet confirmed'], ['NONE', 'No known allergies'], ['RECORDED', 'Allergies recorded']];
  function hasMedical(c) { return !!String(c.medical_notes || '').trim(); }
  function hasAlert(c) { return c.allergy_status === 'RECORDED' || hasMedical(c); }
  function alertWord(c) {
    if (c.allergy_status === 'RECORDED') return stw('late', 'Allergy', 'alert-triangle');
    if (hasMedical(c)) return stw('late', 'Medical note', 'first-aid-kit');
    if (c.allergy_status === 'NONE') return stw('ok', 'No known allergies');
    return stw('wait', 'Not confirmed');
  }
  function alertLine(c) {
    var parts = [];
    if (c.allergy_status === 'RECORDED') parts.push('Allergy: ' + (c.allergy_notes || 'details not written'));
    else if (c.allergy_status === 'NONE') parts.push('No known allergies');
    else parts.push('Allergies not confirmed');
    if (hasMedical(c)) parts.push(c.medical_notes);
    return parts.join(' · ');
  }
  function gradeWord(g) { g = String(g || '').trim(); return !g ? '' : /grade|gr\b|class|year/i.test(g) ? g : 'Grade ' + g; }
  function children() { return (state.dir && state.dir.children) || []; }
  function findChild(id) { return children().filter(function (c) { return c.id === id; })[0] || null; }
  function selectedCount() { return state.selection.size; }

  /* ---------- page ---------- */
  function shell() {
    var host = state.host;
    host.innerHTML = '<div class="sunset-overview plans child-safety"><div class="plan-head">' +
      '<label class="fld"><span>Find a child or parent</span><input type="search" data-cs-search placeholder="Type a name" autocomplete="off" value="' + esc(state.search) + '"></label>' +
      '<span class="sp"></span>' +
      '<button type="button" class="chip" data-cs-print><i class="ti ti-printer"></i> Print emergency roster</button>' +
      (state.supervisor ? '<button type="button" class="chip dark" data-cs-promote></button>' : '') +
      '</div><div data-cs-body></div></div>';
    paintChip();
    paint();
  }
  function paintChip() {
    var b = state.host && state.host.querySelector('[data-cs-promote]'); if (!b) return;
    var n = selectedCount();
    b.disabled = !n;
    b.innerHTML = '<i class="ti ti-school"></i> Promote selected to next grade · ' + esc(n ? n + ' selected' : 'none selected');
  }

  function quiet(icon, title, text) { return '<div class="quiet">' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(text) + '</small></span></div>'; }
  var SKEL = '<div class="rows skel"><div></div><div></div><div></div></div>';

  function alertsCard() {
    var body;
    if (state.dirLoading && !state.dir) body = SKEL;
    else if (state.dirError) body = '<div class="rows">' + quiet('ob-medical', 'Could not load the children', state.dirError) + '</div>';
    else {
      var list = children();
      var alerts = list.filter(hasAlert), unknown = list.filter(function (c) { return !hasAlert(c) && c.allergy_status !== 'NONE'; });
      var rows = alerts.concat(unknown).map(function (c) {
        return '<div class="act" tabindex="0" data-cs-child="' + esc(c.id) + '">' + svg('ob-medical') + '<span><b>' + esc(c.child_name) + '</b><small>' + esc(alertLine(c)) + '</small></span>' + alertWord(c) + '</div>';
      }).join('');
      body = '<div class="rows">' + (rows || quiet('ob-medical', list.length ? 'No alerts' : 'No children', list.length ? 'Every child shown has no known allergies and no medical note' : 'Children appear here once a parent adds them')) + '</div>';
      body = '<div class="sub">' + esc(plural(alerts.length, 'child', 'children') + ' with an allergy or medical note · ' + unknown.length + ' not confirmed') + '</div>' + body;
      return '<section class="card sunset"><h3>Medical and allergy alerts</h3>' + body + '</section>';
    }
    return '<section class="card sunset"><h3>Medical and allergy alerts</h3><div class="sub">Allergies and medical notes first</div>' + body + '</section>';
  }

  function collectCard() {
    var body, sub = 'A supervisor reviews who may collect each child';
    if (state.dirLoading && !state.dir) body = SKEL;
    else if (state.dirError) body = '<div class="rows">' + quiet('ob-people', 'Could not load the children', state.dirError) + '</div>';
    else {
      var list = children().slice().sort(function (a, b) { return (a.collectors_reviewed_at ? 1 : 0) - (b.collectors_reviewed_at ? 1 : 0); });
      var missing = list.filter(function (c) { return !c.collectors_reviewed_at; }).length;
      sub = missing ? plural(missing, 'child has', 'children have') + ' no reviewed collectors · they cannot be released' : 'Every child shown has reviewed collectors';
      body = '<div class="rows">' + (list.map(function (c) {
        var word = c.collectors_reviewed_at ? stw('ok', 'Reviewed', 'check') : stw('late', 'No collectors reviewed', 'alert-triangle');
        var meta = c.collectors_reviewed_at ? 'Reviewed ' + when(c.collectors_reviewed_at) : 'Parent: ' + (c.parent_name || 'not recorded');
        return '<div class="act" tabindex="0" data-cs-child="' + esc(c.id) + '">' + svg('ob-people') + '<span><b>' + esc(c.child_name) + '</b><small>' + esc(meta) + '</small></span>' + word + '</div>';
      }).join('') || quiet('ob-people', 'No children', 'Children appear here once a parent adds them')) + '</div>';
    }
    return '<section class="card sunset"><h3>Who may collect</h3><div class="sub">' + esc(sub) + '</div>' + body + '</section>';
  }

  function reviewsCard() {
    var body, list = (state.reviews || []);
    if (state.reviewsLoading && !state.reviews) body = SKEL;
    else if (state.reviewsError) body = '<div class="rows">' + quiet('ob-child', 'Could not load pickup exceptions', state.reviewsError) + '</div>';
    else body = '<div class="rows">' + (list.map(function (r) {
      var own = state.me && r.requested_by === state.me;
      var meta = 'Collector ' + r.collector_name + ' · asked by ' + (r.requested_by_name || 'a team member') + (r.created_at ? ' · ' + when(r.created_at) : '');
      return '<div class="act" tabindex="0" data-cs-review="' + esc(r.id) + '">' + svg('ob-child') + '<span><b>' + esc(r.child_name) + '</b><small>' + esc(meta) + '</small></span>' +
        (state.supervisor && !own ? '<em class="rowbtn late">Review<i class="ti ti-chevron-right"></i></em>' : stw('wait', own ? 'Another supervisor decides' : 'Waiting')) + '</div>';
    }).join('') || quiet('ob-child', 'No pickup exceptions', 'Nothing is waiting for a supervisor')) + '</div>';
    return '<section class="card sunset"><h3>Pickup exceptions</h3><div class="sub">' + esc(list.length ? plural(list.length, 'pickup waits', 'pickups wait') + ' for a supervisor · keep the child with the team' : 'When a normal pickup cannot be completed') + '</div>' + body + '</section>';
  }

  function childrenCard() {
    var body, foot = '', sub = 'Tap a child for safety information, room, collectors and grade';
    if (state.dirLoading && !state.dir) body = SKEL;
    else if (state.dirError) body = '<div class="rows">' + quiet('ob-child', 'Could not load the children', state.dirError) + '</div>';
    else {
      var list = children(), meta = (state.dir && state.dir.meta) || { count: list.length };
      body = '<div class="rows">' + (list.map(function (c) {
        var info = ['Parent: ' + (c.parent_name || 'not recorded'), c.room_name || 'Room not set', c.school_grade ? gradeWord(c.school_grade) : null].filter(Boolean).join(' · ');
        var pick = state.supervisor ? '<label class="rowbtn" data-cs-pick style="cursor:pointer;gap:6px;padding:0 12px"><input type="checkbox" data-cs-check="' + esc(c.id) + '"' + (state.selection.has(c.id) ? ' checked' : '') + ' style="accent-color:var(--teal-deep);margin:0"> Select to promote</label>' : '';
        return '<div class="act" tabindex="0" data-cs-child="' + esc(c.id) + '">' + svg('ob-child') + '<span><b>' + esc(c.child_name) + '</b><small>' + esc(info) + '</small></span>' + (pick ? '<span style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;justify-content:flex-end">' + alertWord(c) + pick + '</span>' : alertWord(c)) + '</div>';
      }).join('') || quiet('ob-child', state.search ? 'No matching children' : 'No children yet', state.search ? 'Try another child or parent name' : 'Children appear here once a parent adds them')) + '</div>';
      var from = list.length ? state.offset + 1 : 0, to = state.offset + list.length;
      sub = (state.search ? 'Matching "' + state.search + '" · ' : '') + plural(Number(meta.count) || 0, 'child', 'children') + ' · tap a child to review';
      foot = '<div class="plan-foot"><button type="button" class="chip" data-cs-page="-1"' + (state.offset === 0 ? ' disabled' : '') + '><i class="ti ti-chevron-left"></i> Previous</button>' +
        stw('off', from + '–' + to + ' of ' + (Number(meta.count) || 0)) +
        '<button type="button" class="chip" data-cs-page="1"' + (list.length < PAGE ? ' disabled' : '') + '>Next <i class="ti ti-chevron-right"></i></button>' +
        (state.dirLoading ? '<span class="sp"></span>' + stw('off', 'Loading…') : '') + '</div>';
    }
    return '<section class="card sunset"><h3>Children</h3><div class="sub">' + esc(sub) + '</div>' + body + foot + '</section>';
  }

  function rosterCard() {
    var body, sub = 'Children checked in right now';
    if (state.rosterLoading && !state.roster) body = SKEL;
    else if (state.rosterError) body = '<div class="rows">' + quiet('ob-child', 'Could not load the roster', state.rosterError) + '</div>';
    else {
      var list = (state.roster && state.roster.children) || [];
      sub = plural(list.length, 'child', 'children') + ' checked in · updated ' + clock(state.roster.generatedAt);
      body = '<div class="rows">' + (list.map(function (c) {
        var meta = [c.room_name || 'Room not set', 'Emergency: ' + (c.emergency_contact_name || c.parent_name || 'not recorded') + ' ' + (c.emergency_contact_phone || c.parent_phone || '')].join(' · ');
        return '<div class="act" tabindex="0" data-cs-checkin="' + esc(c.id) + '">' + svg('ob-child') + '<span><b>' + esc(c.child_name) + '</b><small>' + esc(meta) + '</small></span>' + alertWord(c) + '</div>';
      }).join('') || quiet('ob-child', 'No children checked in', 'The roster fills as children are checked in')) + '</div>';
    }
    return '<section class="card sunset"><h3>Checked in now</h3><div class="sub">' + esc(sub) + '</div>' +
      '<div class="ic"><span class="ic-go" data-cs-refresh><i class="ti ti-refresh"></i><em class="ic-t">Refresh</em></span><span class="ic-go" data-cs-print><i class="ti ti-printer"></i><em class="ic-t">Print</em></span></div>' + body + '</section>';
  }

  function paint() {
    var slot = state.host && state.host.querySelector('[data-cs-body]'); if (!slot) return;
    slot.innerHTML = '<div class="nv-grid hy2" style="grid-template-columns:repeat(auto-fit,minmax(260px,1fr));margin-bottom:14px">' + alertsCard() + collectCard() + reviewsCard() + '</div>' +
      '<div class="nv-grid hy2" style="grid-template-columns:repeat(auto-fit,minmax(320px,1fr))">' + childrenCard() + rosterCard() + '</div>';
  }

  /* ---------- loading ---------- */
  function loadDirectory() {
    var gen = ++state.gen;
    state.dirLoading = true; state.dirError = ''; paint();
    return request('/api/admin/children/safety-directory?search=' + encodeURIComponent(state.search) + '&offset=' + state.offset).then(function (res) {
      if (gen !== state.gen) return;
      state.dir = res || { children: [], meta: { count: 0 } }; state.dirLoading = false; paint();
    }).catch(function (err) { if (gen !== state.gen) return; state.dirLoading = false; state.dirError = msg(err); paint(); });
  }
  function loadRooms() {
    return request('/api/admin/children/rooms').then(function (res) { state.rooms = (res && res.resources) || []; }).catch(function (err) { toast(msg(err, 'Could not load the rooms')); });
  }
  function loadRoster() {
    state.rosterLoading = true; state.rosterError = ''; paint();
    return request('/api/admin/children/emergency-roster').then(function (res) { state.roster = res || { children: [] }; state.rosterLoading = false; paint(); })
      .catch(function (err) { state.rosterLoading = false; state.rosterError = msg(err); paint(); });
  }
  function loadReviews() {
    state.reviewsLoading = true; state.reviewsError = ''; paint();
    return request('/api/admin/children/pickup-reviews').then(function (res) { state.reviews = (res && res.requests) || []; state.reviewsLoading = false; paint(); })
      .catch(function (err) { state.reviewsLoading = false; state.reviewsError = msg(err); paint(); });
  }

  /* ---------- modal plumbing (outside clicks keep the form; ×, Close and Esc close it) ---------- */
  function closeModal() {
    var m = document.getElementById('betaChildSafetyModal'); if (m) m.remove();
    document.body.classList.remove('print-order');
    document.removeEventListener('keydown', onKey);
  }
  function onKey(e) { if (e.key === 'Escape') closeModal(); }
  function openShell(title, subtitle, inner, foot) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaChildSafetyModal';
    wrap.innerHTML = '<form class="modal cal-modal" novalidate><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(subtitle) + '</span></div><i class="ti ti-x" data-cs-close title="Close"></i></div>' + inner +
      '<div class="cal-error" data-cs-err hidden></div><div class="mf">' + (foot || '<button type="button" class="btn ghost sm" data-cs-close>Close</button>') + '</div></form>';
    document.body.appendChild(wrap);
    document.addEventListener('keydown', onKey);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-cs-close]')) closeModal(); });
    return wrap;
  }
  function showErr(wrap, text) { var box = wrap.querySelector('[data-cs-err]'); if (!box) return; box.hidden = !text; box.textContent = text || ''; }
  function busy(btn, on) { if (btn) btn.disabled = !!on; }
  function section(title, text) { return '<div style="margin:16px 0 8px"><b style="display:block;font-weight:600;font-size:14px;color:var(--ink)">' + esc(title) + '</b>' + (text ? '<span style="font-size:12px;color:var(--muted)" data-cs-sec-text>' + esc(text) + '</span>' : '') + '</div>'; }

  /* ---------- one child: safety information, room, collectors, grade ---------- */
  function openChild(id) {
    return request('/api/admin/children/' + encodeURIComponent(id) + '/safety').then(function (data) { childModal(id, data); }).catch(function (err) { toast(msg(err, 'Could not open this child')); });
  }
  function childModal(id, data) {
    var child = data.child;
    var collectors = (data.collectors || []).map(function (x) { return { memberPk: x.member_pk, name: x.full_name, status: x.status }; });
    var allergy = child.allergy_status || 'UNKNOWN';
    var roomOpts = '<option value="">Room not set</option>' + state.rooms.map(function (r) { return '<option value="' + esc(r.id) + '"' + (r.id === child.room_id ? ' selected' : '') + '>' + esc(r.name + ' · capacity ' + (r.capacity || 'not set')) + '</option>'; }).join('');
    var reviewed = child.collectors_reviewed_at ? 'Last reviewed ' + when(child.collectors_reviewed_at) : 'A supervisor must review collectors before this child can be released.';
    var inner =
      section('Safety information', null) +
      '<div class="fopts" data-cs-allergy>' + ALLERGY.map(function (a) { return '<button type="button" class="chip' + (a[0] === allergy ? ' on' : '') + '" data-allergy="' + a[0] + '">' + esc(a[1]) + '</button>'; }).join('') + '</div>' +
      '<label class="fld"><span>Allergy details</span><textarea name="allergyNotes" rows="2">' + esc(child.allergy_notes || '') + '</textarea></label>' +
      '<label class="fld"><span>Medical instructions</span><textarea name="medicalNotes" rows="2">' + esc(child.medical_notes || '') + '</textarea></label>' +
      '<label class="fld half"><span>Emergency contact</span><input name="emergencyContactName" value="' + esc(child.emergency_contact_name || '') + '"></label><label class="fld half"><span>Emergency phone</span><input name="emergencyContactPhone" value="' + esc(child.emergency_contact_phone || '') + '"></label>' +
      '<label class="fld"><span>Assigned room' + (state.rooms.length ? '' : ' · add rooms in Church Life › Rooms and equipment') + '</span><select name="roomId">' + roomOpts + '</select></label>' +
      '<div class="mf" style="margin-top:4px"><button type="button" class="btn sm" data-cs-save-safety>Save safety information</button></div>' +
      section('Who may collect', reviewed) +
      '<div class="rows" data-cs-collectors style="margin-top:6px"></div>' +
      (state.supervisor ?
        '<label class="fld" style="margin-top:10px"><span>Add a collector · type a name, phone or member number</span><input type="search" data-cs-people autocomplete="off" placeholder="Start typing"></label>' +
        '<div class="rows" data-cs-people-results style="margin-top:0"></div>' +
        '<label class="fld" style="margin-top:8px"><span>Review evidence · guardian agreement or authorised record</span><textarea name="reviewReason" rows="2"></textarea></label>' +
        '<div class="mf" style="margin-top:4px"><button type="button" class="btn sm" data-cs-save-collectors>Save collector permissions</button></div>' +
        section('School grade', child.school_grade ? 'Now in ' + gradeWord(child.school_grade) : 'No grade recorded yet') +
        '<label class="fld"><span>Next school grade</span><input name="grade" maxlength="60" value="' + esc(child.school_grade || '') + '"></label>' +
        '<div class="mf" style="margin-top:4px"><button type="button" class="btn sm" data-cs-promote-one>Promote grade</button></div>'
        : '<p style="font-size:12px;color:var(--muted);margin:8px 0 0">Only an administrator can change who may collect or promote a grade.</p>');
    var listed = findChild(id);
    var wrap = openShell(child.child_name + ' · safety', listed && listed.parent_name ? 'Parent: ' + listed.parent_name + (child.school_grade ? ' · ' + gradeWord(child.school_grade) : '') : 'Safety information and collectors', inner);
    var form = wrap.querySelector('form');
    form.addEventListener('submit', function (e) { e.preventDefault(); });

    function drawCollectors() {
      var box = wrap.querySelector('[data-cs-collectors]');
      box.innerHTML = collectors.map(function (c, i) {
        var chips = '<span class="fopts" style="margin:0">' + [['APPROVED', 'Approved'], ['PROHIBITED', 'Not permitted']].map(function (s) {
          return '<button type="button" class="chip' + (c.status === s[0] ? ' on' : '') + '" data-cs-status="' + i + ':' + s[0] + '"' + (state.supervisor ? '' : ' disabled') + '>' + s[1] + '</button>';
        }).join('') + (state.supervisor ? '<button type="button" class="chip" data-cs-remove="' + i + '"><i class="ti ti-x"></i> Remove</button>' : '') + '</span>';
        return '<div style="grid-template-columns:40px 1fr auto">' + svg('ob-people') + '<span><b>' + esc(c.name) + '</b><small>' + (c.status === 'PROHIBITED' ? 'Must not collect' : 'May collect') + '</small></span>' + chips + '</div>';
      }).join('') || quiet('ob-people', 'No collectors yet', state.supervisor ? 'Add the people who may collect this child' : 'An administrator adds the people who may collect');
    }
    drawCollectors();

    var peopleTimer = 0, peopleGen = 0, found = [];
    var peopleInput = wrap.querySelector('[data-cs-people]');
    if (peopleInput) peopleInput.addEventListener('input', function () {
      window.clearTimeout(peopleTimer);
      var q = peopleInput.value.trim(), box = wrap.querySelector('[data-cs-people-results]');
      if (!q) { box.innerHTML = ''; found = []; return; }
      peopleTimer = window.setTimeout(function () {
        var g = ++peopleGen;
        request('/api/admin/church-life/member-profiles?search=' + encodeURIComponent(q) + '&limit=50').then(function (res) {
          if (g !== peopleGen) return;
          found = (res && res.profiles) || [];
          box.innerHTML = found.slice(0, 8).map(function (p, i) {
            var added = collectors.some(function (x) { return x.memberPk === p.memberPk; });
            return '<div>' + svg('ob-people') + '<span><b>' + esc(p.fullName) + '</b><small>' + esc(p.phone || p.email || 'No phone recorded') + '</small></span>' +
              (added ? stw('ok', 'Added', 'check') : '<button type="button" class="rowbtn" data-cs-add="' + i + '" style="border:0;cursor:pointer"><i class="ti ti-plus"></i> Add</button>') + '</div>';
          }).join('') || quiet('ob-people', 'No matching people', 'Collectors need a profile in this church');
        }).catch(function (err) { if (g === peopleGen) box.innerHTML = quiet('ob-people', 'Could not search', msg(err)); });
      }, 300);
    });

    wrap.addEventListener('click', function (e) {
      var t = e.target, b;
      if ((b = t.closest('[data-allergy]'))) { allergy = b.getAttribute('data-allergy'); wrap.querySelectorAll('[data-allergy]').forEach(function (x) { x.classList.toggle('on', x === b); }); return; }
      if ((b = t.closest('[data-cs-status]'))) { var p = b.getAttribute('data-cs-status').split(':'); collectors[Number(p[0])].status = p[1]; drawCollectors(); return; }
      if ((b = t.closest('[data-cs-remove]'))) { collectors.splice(Number(b.getAttribute('data-cs-remove')), 1); drawCollectors(); return; }
      if ((b = t.closest('[data-cs-add]'))) {
        var person = found[Number(b.getAttribute('data-cs-add'))];
        if (person && person.memberPk && !collectors.some(function (x) { return x.memberPk === person.memberPk; })) {
          collectors.push({ memberPk: person.memberPk, name: person.fullName, status: 'APPROVED' });
          drawCollectors();
          b.outerHTML = stw('ok', 'Added', 'check');
        }
        return;
      }
      if ((b = t.closest('[data-cs-save-safety]'))) {
        var f = form.elements; busy(b, true); showErr(wrap, '');
        request('/api/admin/children/' + encodeURIComponent(id) + '/safety', {
          method: 'PUT',
          body: {
            version: child.safety_version,
            allergyStatus: allergy,
            allergyNotes: f.allergyNotes.value,
            medicalNotes: f.medicalNotes.value,
            emergencyContactName: f.emergencyContactName.value,
            emergencyContactPhone: f.emergencyContactPhone.value,
            roomId: f.roomId.value || null
          }
        }).then(function (result) { child = result.child; busy(b, false); toast('Safety information saved'); loadDirectory(); })
          .catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Could not save')); });
        return;
      }
      if ((b = t.closest('[data-cs-save-collectors]'))) {
        busy(b, true); showErr(wrap, '');
        request('/api/admin/children/' + encodeURIComponent(id) + '/collectors', {
          method: 'PUT',
          body: { version: child.safety_version, collectors: collectors, reviewReason: form.elements.reviewReason.value }
        }).then(function (result) {
          child.safety_version = result.safety_version; child.collectors_reviewed_at = new Date().toISOString();
          var s = wrap.querySelectorAll('[data-cs-sec-text]')[0]; if (s) s.textContent = 'Last reviewed ' + when(child.collectors_reviewed_at);
          busy(b, false); toast('Collector permissions reviewed and saved'); loadDirectory();
        }).catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Could not save the collectors')); });
        return;
      }
      if ((b = t.closest('[data-cs-promote-one]'))) {
        busy(b, true); showErr(wrap, '');
        request('/api/admin/children/promote-grades', { method: 'POST', body: { children: [{ id: child.id, version: child.safety_version, grade: form.elements.grade.value }] } })
          .then(function () { toast('School grade updated'); loadDirectory(); return openChild(id); })
          .catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Could not update the grade')); });
      }
    });
  }

  /* ---------- the selected children's next grades, saved together ---------- */
  function promoteModal() {
    if (!state.selection.size) return;
    function rowsHtml() {
      return Array.from(state.selection.values()).map(function (s) {
        return '<div style="grid-template-columns:40px 1fr auto">' + svg('ob-child') + '<label class="fld" style="margin:0;background:var(--card)"><span>' + esc(s.name) + ' · next grade</span><input data-cs-grade="' + esc(s.id) + '" maxlength="60" value="' + esc(s.grade) + '"></label>' +
          '<button type="button" class="chip" data-cs-unpick="' + esc(s.id) + '"><i class="ti ti-x"></i> Remove</button></div>';
      }).join('');
    }
    var wrap = openShell('Promote to the next grade', plural(state.selection.size, 'child', 'children') + ' selected across pages. Review the next grade for each child before applying.',
      '<div class="rows" data-cs-grade-rows style="margin-top:0">' + rowsHtml() + '</div>',
      '<button type="button" class="btn ghost sm" data-cs-clear>Clear selection</button><span class="sp"></span><button type="button" class="btn ghost sm" data-cs-close>Close</button><button type="button" class="btn sm" data-cs-apply>Apply reviewed grades</button>');
    wrap.querySelector('form').addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('input', function (e) { var i = e.target.closest('[data-cs-grade]'); if (i) { var s = state.selection.get(i.getAttribute('data-cs-grade')); if (s) s.grade = i.value; } });
    wrap.addEventListener('click', function (e) {
      var t = e.target, b;
      if ((b = t.closest('[data-cs-unpick]'))) {
        state.selection.delete(b.getAttribute('data-cs-unpick')); paintChip(); paint();
        if (!state.selection.size) { closeModal(); return; }
        wrap.querySelector('[data-cs-grade-rows]').innerHTML = rowsHtml();
        return;
      }
      if (t.closest('[data-cs-clear]')) { state.selection.clear(); paintChip(); paint(); closeModal(); return; }
      if ((b = t.closest('[data-cs-apply]'))) {
        busy(b, true); showErr(wrap, '');
        request('/api/admin/children/promote-grades', { method: 'POST', body: { children: Array.from(state.selection.values()).map(function (s) { return { id: s.id, version: s.version, grade: s.grade }; }) } })
          .then(function (result) {
            state.selection.clear(); paintChip(); closeModal();
            toast(plural(result.count, 'grade', 'grades') + ' updated · all selected records were saved together');
            loadDirectory();
          }).catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Nothing was promoted')); });
      }
    });
  }

  /* ---------- a checked-in child: emergency details, move room, supervised pickup ---------- */
  function checkinModal(id) {
    var c = ((state.roster && state.roster.children) || []).filter(function (x) { return x.id === id; })[0]; if (!c) return;
    var allergy = c.allergy_status === 'RECORDED' ? 'Allergy: ' + (c.allergy_notes || '') : c.allergy_status === 'NONE' ? 'No known allergies reported' : 'Allergy information not confirmed';
    var inner = '<div class="rows" style="margin-top:0">' +
      '<div>' + svg('ob-bell') + '<span><b>' + esc(c.emergency_contact_name || c.parent_name || 'Unknown') + '</b><small>Emergency · ' + esc(c.emergency_contact_phone || c.parent_phone || 'No phone recorded') + '</small></span></div>' +
      '<div>' + svg('ob-medical') + '<span><b>' + esc(allergy) + '</b><small>' + esc(c.medical_notes || 'No medical instructions') + '</small></span>' + alertWord(c) + '</div></div>' +
      section('Move to another room', 'Now in ' + (c.room_name || 'no room')) +
      '<label class="fld"><span>Move to room' + (state.rooms.length ? '' : ' · add rooms in Church Life › Rooms and equipment') + '</span><select name="roomId"><option value="">Choose room</option>' + state.rooms.map(function (r) { return '<option value="' + esc(r.id) + '"' + (r.id === c.room_id ? ' selected' : '') + '>' + esc(r.name) + '</option>'; }).join('') + '</select></label>' +
      '<div class="mf" style="margin-top:4px"><button type="button" class="btn sm" data-cs-move>Move child</button></div>' +
      section('Request supervisor pickup review', 'When a normal pickup cannot be completed. A different supervisor approves.') +
      '<label class="fld"><span>Why a normal pickup cannot be completed</span><textarea name="reason" rows="2"></textarea></label>' +
      '<label class="fld"><span>Collector’s full name</span><input name="collectorName"></label>' +
      '<label class="fld"><span>Identity checks and guardian contact performed</span><textarea name="identityEvidence" rows="2"></textarea></label>' +
      '<div class="mf" style="margin-top:4px"><button type="button" class="btn sm" data-cs-ask>Request review</button></div>';
    var wrap = openShell(c.child_name, (c.room_name || 'Room not set') + (c.checked_in_at ? ' · checked in ' + when(c.checked_in_at) : ''), inner);
    var form = wrap.querySelector('form');
    form.addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var b;
      if ((b = e.target.closest('[data-cs-move]'))) {
        busy(b, true); showErr(wrap, '');
        request('/api/admin/children/checkins/' + encodeURIComponent(c.id) + '/room', { method: 'PATCH', body: { roomId: form.elements.roomId.value } })
          .then(function () { closeModal(); toast('Room changed'); loadRoster(); })
          .catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Could not move the child')); });
        return;
      }
      if ((b = e.target.closest('[data-cs-ask]'))) {
        var f = form.elements; busy(b, true); showErr(wrap, '');
        request('/api/admin/children/checkins/' + encodeURIComponent(c.id) + '/pickup-review', { method: 'POST', body: { reason: f.reason.value, collectorName: f.collectorName.value, identityEvidence: f.identityEvidence.value } })
          .then(function () { closeModal(); toast('Review requested · keep the child with the team until a different supervisor approves'); loadReviews(); })
          .catch(function (err) { busy(b, false); showErr(wrap, msg(err, 'Could not request the review')); });
      }
    });
  }

  /* ---------- a pickup exception: approve (release) or reject ---------- */
  function reviewModal(id) {
    var r = (state.reviews || []).filter(function (x) { return x.id === id; })[0]; if (!r) return;
    var own = state.me && r.requested_by === state.me;
    var can = state.supervisor && !own;
    var inner = '<div class="rows" style="margin-top:0">' +
      '<div>' + svg('ob-people') + '<span><b>' + esc(r.collector_name) + '</b><small>Collector</small></span></div>' +
      '<div>' + svg('ob-more') + '<span><b>Reason</b><small style="white-space:pre-wrap">' + esc(r.reason) + '</small></span></div>' +
      '<div>' + svg('ob-cert') + '<span><b>Identity evidence</b><small style="white-space:pre-wrap">' + esc(r.identity_evidence) + '</small></span></div>' +
      '<div>' + svg('ob-profile') + '<span><b>Requested by ' + esc(r.requested_by_name || 'a team member') + '</b><small>' + esc(when(r.created_at)) + '</small></span>' + stw('wait', 'Waiting') + '</div></div>' +
      (can ? '' : '<p style="font-size:12px;color:var(--muted);margin:10px 0 0">' + (own ? 'You asked for this review, so a different supervisor must approve it.' : 'An administrator approves or rejects this pickup.') + '</p>');
    var foot = (can ? '<button type="button" class="btn ghost sm" data-cs-resolve="0">Reject pickup</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-cs-close>Close</button>' +
      (can ? '<button type="button" class="btn sm" data-cs-resolve="1">Approve and record release</button>' : '');
    var wrap = openShell(r.child_name + ' · pickup exception', 'Keep the child with the team until this is decided', inner, foot);
    wrap.querySelector('form').addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var b = e.target.closest('[data-cs-resolve]'); if (!b) return;
      var approve = b.getAttribute('data-cs-resolve') === '1';
      wrap.querySelectorAll('[data-cs-resolve]').forEach(function (x) { x.disabled = true; }); showErr(wrap, '');
      request('/api/admin/children/pickup-reviews/' + encodeURIComponent(r.id) + '/resolve', { method: 'POST', body: { approve: approve } })
        .then(function () { closeModal(); toast(approve ? 'Release recorded' : 'Pickup rejected'); loadReviews(); loadRoster(); })
        .catch(function (err) { wrap.querySelectorAll('[data-cs-resolve]').forEach(function (x) { x.disabled = false; }); showErr(wrap, msg(err, 'Could not save the decision')); });
    });
  }

  /* ---------- print the active roster (refreshed first, like the legacy page) ---------- */
  // the emergency roster on paper in the new look (founder 2026-11-11): one A4 page from /assets/print-doc.css via
  // ChurpayPrintDoc (beta-app.js); allergy and medical notes are the words that need someone, so they print in ink
  function printRosterSheet(list) {
    var D = window.ChurpayPrintDoc;
    if (!D) { document.body.classList.add('print-order'); window.print(); window.setTimeout(function () { document.body.classList.remove('print-order'); }, 500); return; }
    var w = window.open('', '_blank'); if (!w) { toast('Allow pop-ups to print the roster.'); return; }
    var word = function (c) {
      if (c.allergy_status === 'RECORDED') return { html: '<span class="w need">Allergy</span>' };
      if (hasMedical(c)) return { html: '<span class="w need">Medical note</span>' };
      if (c.allergy_status === 'NONE') return { html: '<span class="w">No known allergies</span>' };
      return { html: '<span class="w need">Not confirmed</span>' };
    };
    var rows = list.map(function (c) {
      var allergy = c.allergy_status === 'RECORDED' ? 'Allergy: ' + (c.allergy_notes || '') : c.allergy_status === 'NONE' ? 'No known allergies reported' : 'Allergy information not confirmed';
      return [
        { html: '<b style="font-weight:500">' + esc(c.child_name) + '</b><small>' + esc(c.room_name || 'Room not set') + '</small>' },
        { html: esc(c.emergency_contact_name || c.parent_name || 'Unknown') + '<small>' + esc(c.emergency_contact_phone || c.parent_phone || 'No phone recorded') + '</small>' },
        { html: esc(allergy) + (c.medical_notes ? '<small>' + esc(c.medical_notes) + '</small>' : '') },
        word(c)
      ];
    });
    var church = D.church();
    D.write(w, {
      org: church, orgSub: "Children's church",
      kind: 'Emergency roster', title: 'Active children', meta: 'Updated ' + when(state.roster.generatedAt),
      docTitle: 'Active children · emergency roster',
      bar: 'The emergency roster is ready.',
      facts: [['Children checked in', String(list.length)], ['With an allergy or medical note', String(list.filter(function (c) { return c.allergy_status === 'RECORDED' || hasMedical(c); }).length)]],
      body: D.table('Children', ['Child and room', 'Emergency contact', 'Allergy and medical', 'Alert'], rows, { empty: 'No children checked in. Nobody is on the roster right now.' }),
      foot: "Emergency roster · " + when(state.roster.generatedAt)
    });
  }
  function printRoster() {
    loadRoster().then(function () {
      if (state.rosterError) { toast(state.rosterError); return; }
      var list = (state.roster && state.roster.children) || [];
      var inner = '<div class="rows" style="margin-top:0">' + (list.map(function (c) {
        var allergy = c.allergy_status === 'RECORDED' ? 'Allergy: ' + (c.allergy_notes || '') : c.allergy_status === 'NONE' ? 'No known allergies reported' : 'Allergy information not confirmed';
        var lines = ['Emergency: ' + (c.emergency_contact_name || c.parent_name || 'Unknown') + ' · ' + (c.emergency_contact_phone || c.parent_phone || 'No phone recorded'), allergy, c.medical_notes || ''].filter(Boolean);
        return '<div>' + svg('ob-child') + '<span><b>' + esc(c.child_name + ' · ' + (c.room_name || 'Room not set')) + '</b>' + lines.map(function (l) { return '<small>' + esc(l) + '</small>'; }).join('') + '</span>' + alertWord(c) + '</div>';
      }).join('') || quiet('ob-child', 'No children checked in', 'Nobody is on the roster right now')) + '</div>';
      var wrap = openShell('Active children · emergency roster', 'Updated ' + when(state.roster.generatedAt), inner,
        '<button type="button" class="btn ghost sm" data-cs-close>Close</button><button type="button" class="btn sm" data-cs-do-print><i class="ti ti-printer"></i> Print</button>');
      wrap.querySelector('form').addEventListener('submit', function (e) { e.preventDefault(); });
      wrap.addEventListener('click', function (e) {
        if (e.target.closest('[data-cs-do-print]')) { printRosterSheet(list); }
      });
    });
  }

  /* ---------- events ---------- */
  function bind(host) {
    if (host.__childSafetyBound) return; host.__childSafetyBound = true;
    host.addEventListener('input', function (e) {
      var s = e.target.closest('[data-cs-search]'); if (!s) return;
      window.clearTimeout(state.timer);
      state.timer = window.setTimeout(function () { state.search = s.value.trim(); state.offset = 0; loadDirectory(); }, 300);
    });
    host.addEventListener('change', function (e) {
      var c = e.target.closest('[data-cs-check]'); if (!c) return;
      var id = c.getAttribute('data-cs-check'), child = findChild(id);
      if (c.checked && child) state.selection.set(id, { id: child.id, name: child.child_name, version: child.safety_version, grade: child.school_grade || '' });
      else state.selection.delete(id);
      paintChip();
    });
    host.addEventListener('click', function (e) {
      var t = e.target, b;
      if (t.closest('[data-cs-pick]')) return; // the tick box selects; it does not open the child
      if (t.closest('[data-cs-promote]')) { promoteModal(); return; }
      if (t.closest('[data-cs-print]')) { printRoster(); return; }
      if (t.closest('[data-cs-refresh]')) { loadRoster(); return; }
      if ((b = t.closest('[data-cs-page]'))) { if (b.disabled) return; state.offset = Math.max(0, state.offset + PAGE * Number(b.getAttribute('data-cs-page'))); loadDirectory(); return; }
      if ((b = t.closest('[data-cs-child]'))) { openChild(b.getAttribute('data-cs-child')); return; }
      if ((b = t.closest('[data-cs-checkin]'))) { checkinModal(b.getAttribute('data-cs-checkin')); return; }
      if ((b = t.closest('[data-cs-review]'))) { reviewModal(b.getAttribute('data-cs-review')); }
    });
    host.addEventListener('keydown', function (e) {
      if (e.key !== 'Enter' && e.key !== ' ') return;
      var row = e.target.closest && e.target.closest('.rows>div.act'); if (!row || e.target !== row) return;
      e.preventDefault(); row.click();
    });
  }

  function render(host, ctx) {
    state.host = host; state.ctx = ctx || {};
    var profile = state.ctx.profile || {};
    state.supervisor = ['admin', 'super'].indexOf(profile.role) >= 0;
    state.me = profile.id || '';
    host.innerHTML = '';
    bind(host);
    shell();
    loadRooms().then(function () { paint(); });
    loadDirectory();
    loadRoster();
    loadReviews();
  }
  window.ChurpaySunsetChildSafety = { render: render };
})();
