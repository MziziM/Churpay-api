/* beta-coordination.js — Church Life › Serving › Volunteer coordination, in the lock language (cards, rows with
   illustrations, status words, the calendar's modal). The Sunday rota lives on Services › Service plans and team
   membership on Serving (founder 2026-09-28), so this page is what needs a person's attention: who asked for a
   replacement (Assign picks the stand-in), who is rostered twice or while away, and who is away. The legacy
   schedule editor (rename, move the date, draft/publish/close, link a service, notes) exists nowhere else, so it
   stays in the compact "All rotas" card.
   API (unchanged, src/routes.readiness.js): GET /api/admin/planning/volunteers, GET /api/admin/planning/schedules,
   PUT /api/admin/planning/schedules/:id, GET /api/admin/planning/catalog, POST /api/admin/planning/replacements/:id/resolve,
   GET /api/admin/church-life/member-profiles (the person picker). */
(function () {
  var PAGE = 50;
  var state = { host: null, ctx: null, data: null, loading: false, error: '', rotas: null, rotaLoading: false, rotaError: '', search: '', offset: 0, services: null };
  var searchTimer = null;

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text, icon) { return '<em class="stw ' + kind + '">' + (icon ? '<i class="ti ti-' + icon + '"></i> ' : '') + esc(text) + '</em>'; }
  function rowbtn(kind, word) { return '<em class="rowbtn ' + kind + '">' + esc(word) + '<i class="ti ti-chevron-right"></i></em>'; }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function request(path, opts) { return state.ctx.request(path, opts); }
  function parseDay(s) { return new Date(String(s).slice(0, 10) + 'T00:00:00'); }
  function dayWord(d) { return d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, '').replace(/\b0(\d)\b/, '$1'); }
  function timeWord(d) { return String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); }
  function todayIso() { var t = new Date(); return t.getFullYear() + '-' + String(t.getMonth() + 1).padStart(2, '0') + '-' + String(t.getDate()).padStart(2, '0'); }
  function teamIllo(name) { try { if (window.ChurpayIllos) return window.ChurpayIllos.auto('team', name); } catch (e) {} return 'ob-people'; }
  function canEdit() { var r = state.ctx && state.ctx.profile && state.ctx.profile.role; return ['admin', 'pastor', 'super'].indexOf(r) >= 0; }
  function statusWord(s) { s = String(s || '').toUpperCase(); return s === 'PUBLISHED' ? stw('ok', 'Published') : s === 'CLOSED' ? stw('off', 'Closed') : stw('wait', 'Draft'); }

  // An away period: the app saves whole days as first day 00:00 → the day after the last day 00:00.
  function awayWhen(b) {
    var s = new Date(b.starts_at), e = new Date(b.ends_at);
    var whole = s.getHours() === 0 && s.getMinutes() === 0 && e.getHours() === 0 && e.getMinutes() === 0;
    if (whole) {
      var last = new Date(e.getTime()); last.setDate(last.getDate() - 1);
      return last <= s ? dayWord(s) : dayWord(s) + ' – ' + dayWord(last);
    }
    var same = s.toDateString() === e.toDateString();
    return dayWord(s) + ' · ' + timeWord(s) + ' – ' + (same ? '' : dayWord(e) + ' · ') + timeWord(e);
  }
  function awayNow(b) { var n = Date.now(); return new Date(b.starts_at).getTime() <= n && new Date(b.ends_at).getTime() > n; }

  // The date of a team for a clash, when the loaded rotas name it once among the coming ones.
  function upcomingDateOf(title) {
    var t = todayIso();
    var hits = ((state.rotas && state.rotas.all) || []).filter(function (r) { return r.title === title && String(r.schedule_date).slice(0, 10) >= t && r.status !== 'CLOSED'; });
    var days = hits.map(function (r) { return String(r.schedule_date).slice(0, 10); }).filter(function (d, i, a) { return a.indexOf(d) === i; });
    return days.length === 1 ? dayWord(parseDay(days[0])) : '';
  }

  // Each double booking comes back once from each side; show it once.
  function clashes() {
    var seen = {}, out = [];
    ((state.data && state.data.conflicts) || []).forEach(function (c) {
      var key = c.kind === 'ASSIGNMENT' ? c.full_name + '|' + [c.title, c.detail].sort().join('|') : c.full_name + '|' + c.title + '|away|' + c.detail;
      if (seen[key]) return; seen[key] = true; out.push(c);
    });
    return out;
  }

  function quiet(illo, title, small) { return '<div class="quiet">' + svg(illo) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span></div>'; }

  function render() {
    var host = state.host; if (!host) return;
    var d = state.data || { requests: [], conflicts: [], blockouts: [] };
    var skel = '<div></div><div></div>';

    var head = '<div class="plan-head"><span class="plan-title"><b>Volunteer coordination</b><small>Who needs cover, who is on twice, who is away</small></span><span class="sp"></span>' +
      '<button type="button" class="chip" data-go-panel="life" data-go-section="Service plans"><i class="ti ti-calendar-event"></i> Rotas are on Service plans</button></div>';

    // Needs a replacement
    var reqRows;
    if (state.loading) reqRows = skel;
    else if (state.error) reqRows = quiet('ob-people', 'Could not load', state.error);
    else if (!(d.requests || []).length) reqRows = quiet('ob-people', 'Nobody needs cover', 'When a volunteer can\'t make it, their request shows here');
    else reqRows = d.requests.map(function (r) {
      var meta = [r.title, r.schedule_date ? dayWord(parseDay(r.schedule_date)) : null, r.reason ? '“' + r.reason + '”' : null].filter(Boolean).join(' · ');
      return '<div class="act" role="button" tabindex="0" data-co-assign="' + esc(r.id) + '">' + svg(teamIllo(r.title)) + '<span><b>' + esc(r.full_name) + '</b><small>' + esc(meta) + '</small></span>' + rowbtn('wait', 'Assign') + '</div>';
    }).join('');
    var nReq = (d.requests || []).length;
    var reqCard = '<section class="card sunset"><h3>Needs a replacement</h3><div class="sub">' + (state.loading ? 'Loading' : nReq ? nReq + (nReq === 1 ? ' volunteer asked' : ' volunteers asked') + ' for someone to stand in' : 'Volunteers who can\'t make it') + '</div>' +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + reqRows + '</div></section>';

    // Clashes
    var list = clashes(), clashRows;
    if (state.loading) clashRows = skel;
    else if (state.error) clashRows = quiet('ob-cal', 'Could not load', state.error);
    else if (!list.length) clashRows = quiet('ob-cal', 'No clashes', 'Nobody coming up is on two teams at once or rostered while away');
    else clashRows = list.map(function (c) {
      var twice = c.kind === 'ASSIGNMENT';
      var when = upcomingDateOf(c.title);
      var meta = twice ? [c.title + ' and ' + c.detail, when].filter(Boolean).join(' · ') : [c.title, when, 'away: ' + (c.detail || 'Unavailable')].filter(Boolean).join(' · ');
      return '<div>' + svg('ob-people') + '<span><b>' + esc(c.full_name) + '</b><small>' + esc(meta) + '</small></span>' + (twice ? stw('late', 'On twice', 'alert-circle') : stw('wait', 'Away', 'plane')) + '</div>';
    }).join('');
    var clashCard = '<section class="card sunset"><h3>Clashes</h3><div class="sub">' + (list.length ? 'Fix them on Service plans · take the person off one team' : 'Rostered twice, or rostered while away') + '</div>' +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + clashRows + '</div></section>';

    // Away
    var awayRows;
    if (state.loading) awayRows = skel;
    else if (state.error) awayRows = quiet('ob-cal', 'Could not load', state.error);
    else if (!(d.blockouts || []).length) awayRows = quiet('ob-cal', 'Nobody is away', 'Volunteers add the days they can\'t serve in the app, under Serving');
    else awayRows = d.blockouts.map(function (b) {
      var meta = [awayWhen(b), b.reason || null].filter(Boolean).join(' · ');
      return '<div>' + svg('ob-cal') + '<span><b>' + esc(b.full_name) + '</b><small>' + esc(meta) + '</small></span>' + (awayNow(b) ? stw('wait', 'Away now') : stw('off', 'Coming up')) + '</div>';
    }).join('');
    var awayCard = '<section class="card sunset"><h3>Away</h3><div class="sub">Days volunteers can\'t serve · they set these in the app</div>' +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + awayRows + '</div></section>';

    var input = host.querySelector('[data-co-search]'), focused = input && document.activeElement === input, pos = input ? input.selectionStart : 0;
    host.innerHTML = '<div class="sunset-overview plans coordination">' + head +
      '<div class="nv-grid hy2" style="grid-template-columns:repeat(auto-fit,minmax(300px,1fr))">' + reqCard + clashCard + awayCard + '</div>' +
      '<div data-co-rotas style="margin-top:14px">' + rotasCard() + '</div></div>';
    if (focused) { var i = host.querySelector('[data-co-search]'); if (i) { i.focus(); try { i.setSelectionRange(pos, pos); } catch (e) {} } }
  }

  // All rotas: every serving schedule, searchable, with the schedule editor the old page had.
  function rotasCard() {
    var r = state.rotas || { schedules: [], meta: { count: 0 } };
    var rows;
    if (state.rotaLoading && !state.rotas) rows = '<div></div><div></div>';
    else if (state.rotaError) rows = quiet('ob-cal', 'Could not load the rotas', state.rotaError);
    else if (!r.schedules.length) rows = quiet('ob-cal', state.search ? 'Nothing matches' : 'No rotas yet', state.search ? 'Try a team name or a rota title' : 'Rotas are made on Service plans when you put a team on a service');
    else rows = r.schedules.map(function (s) {
      var meta = [s.ministry_name, s.schedule_date ? dayWord(parseDay(s.schedule_date)) : null, s.service_id ? 'on a service' : 'no service linked'].filter(Boolean).join(' · ');
      var edit = canEdit();
      return '<div' + (edit ? ' class="act" role="button" tabindex="0" data-co-edit="' + esc(s.id) + '"' : '') + '>' + svg(teamIllo(s.ministry_name || s.title)) + '<span><b>' + esc(s.title) + '</b><small>' + esc(meta) + '</small></span>' +
        '<span style="display:flex;gap:8px;align-items:center">' + statusWord(s.status) + (edit ? rowbtn('', 'Edit') : '') + '</span></div>';
    }).join('');
    var count = (r.meta && r.meta.count) || 0;
    var from = count ? state.offset + 1 : 0, to = state.offset + r.schedules.length;
    var pager = count > PAGE ? '<div class="pager"><span>' + from + '–' + to + ' of ' + count + '</span><span class="sp"></span>' +
      '<button type="button" class="pager-all" data-co-page="-1"' + (state.offset === 0 ? ' disabled' : '') + '><i class="ti ti-chevron-left"></i> Earlier</button>' +
      '<button type="button" class="pager-all" data-co-page="1"' + (to >= count ? ' disabled' : '') + '>Later <i class="ti ti-chevron-right"></i></button></div>' : '';
    return '<section class="card sunset"><h3>All rotas</h3><div class="sub">' + (count ? count + (count === 1 ? ' rota' : ' rotas') + ' · newest first · rename, move, close or link one to a service' : 'Every team rota, newest first') + '</div>' +
      '<label class="fld" style="margin:10px 0 0;max-width:420px"><span>Find a rota or team</span><input type="search" data-co-search autocomplete="off" placeholder="Ushers, worship, Sunday" value="' + esc(state.search) + '"></label>' +
      '<div class="rows' + (state.rotaLoading && !state.rotas ? ' skel' : '') + '">' + rows + '</div>' + pager + '</section>';
  }
  function renderRotas() {
    var box = state.host && state.host.querySelector('[data-co-rotas]'); if (!box) return render();
    var input = box.querySelector('[data-co-search]'), focused = input && document.activeElement === input, pos = input ? input.selectionStart : 0;
    box.innerHTML = rotasCard();
    if (focused) { var i = box.querySelector('[data-co-search]'); if (i) { i.focus(); try { i.setSelectionRange(pos, pos); } catch (e) {} } }
  }

  function loadVolunteers() {
    state.loading = true; state.error = ''; render();
    return request('/api/admin/planning/volunteers').then(function (res) { state.data = res || {}; state.loading = false; render(); })
      .catch(function (err) { state.loading = false; state.error = (err && err.message) || 'Please retry'; render(); });
  }
  function loadRotas() {
    state.rotaLoading = true; state.rotaError = '';
    var q = '/api/admin/planning/schedules?offset=' + state.offset + '&search=' + encodeURIComponent(state.search);
    var asked = q;
    return request(q).then(function (res) {
      if (asked !== '/api/admin/planning/schedules?offset=' + state.offset + '&search=' + encodeURIComponent(state.search)) return; // a newer search is on its way
      var all = state.rotas && state.rotas.all;
      state.rotas = { schedules: (res && res.schedules) || [], meta: (res && res.meta) || { count: 0 } };
      // the unfiltered first page also dates the clashes
      state.rotas.all = !state.search && state.offset === 0 ? state.rotas.schedules : (all || []);
      state.rotaLoading = false;
      if (!state.search && state.offset === 0) render(); else renderRotas();
    }).catch(function (err) { state.rotaLoading = false; state.rotaError = (err && err.message) || 'Please retry'; renderRotas(); });
  }
  function loadAll() { loadVolunteers(); return loadRotas(); }

  /* ---------- modals: the calendar's form; outside clicks keep it open ---------- */
  function closeModal() { var m = document.getElementById('betaCoordModal'); if (m) m.remove(); }
  function modal(title, sub, body, foot) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaCoordModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub) + '</span></div><i class="ti ti-x" data-co-close role="button" aria-label="Close"></i></div>' + body + '<div class="mf">' + foot + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-co-close]')) closeModal(); }); // outside clicks keep the form (founder 2026-09-27)
    return wrap;
  }
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape' && document.getElementById('betaCoordModal')) closeModal(); });

  // Assign a replacement: search the church's people as you type, pick one, Assign.
  function openAssign(req) {
    var chosen = '';
    var wrap = modal('Find a replacement', req.full_name + ' can\'t serve on ' + req.title + (req.schedule_date ? ' · ' + dayWord(parseDay(req.schedule_date)) : ''),
      (req.reason ? '<div class="rows" style="margin-top:0"><div>' + svg('ob-people') + '<span><b>' + esc(req.full_name) + '</b><small>' + esc('“' + req.reason + '”') + '</small></span>' + stw('wait', 'Asked') + '</div></div>' : '') +
      '<label class="fld" style="margin-top:12px"><span>Who stands in · search by name, phone or email</span><input name="q" autocomplete="off" placeholder="Type two letters"></label>' +
      '<div class="rows" data-co-people></div><p class="tiny" data-co-msg></p>',
      '<button type="button" class="btn ghost sm" data-co-close>Cancel</button><button type="submit" class="btn sm" disabled>Assign</button>');
    var form = wrap.querySelector('form'), list = wrap.querySelector('[data-co-people]'), msg = wrap.querySelector('[data-co-msg]'), btn = form.querySelector('button[type="submit"]');
    var timer = null, people = [];
    function paint() {
      list.innerHTML = people.map(function (p) {
        var on = p.memberPk === chosen;
        var meta = [p.phone, p.email].filter(Boolean).join(' · ');
        return '<div class="act" role="button" tabindex="0" data-co-pick="' + esc(p.memberPk) + '"' + (on ? ' style="box-shadow:inset 0 0 0 2px var(--teal)"' : '') + '>' + svg('ob-people') + '<span><b>' + esc(p.fullName) + '</b>' + (meta ? '<small>' + esc(meta) + '</small>' : '') + '</span>' + (on ? stw('ok', 'Chosen', 'check') : rowbtn('', 'Choose')) + '</div>';
      }).join('');
      btn.disabled = !chosen;
      var who = people.filter(function (p) { return p.memberPk === chosen; })[0];
      btn.textContent = who ? 'Assign ' + who.fullName : 'Assign';
    }
    form.querySelector('input[name="q"]').addEventListener('input', function (e) {
      var q = e.target.value.trim(); window.clearTimeout(timer);
      timer = window.setTimeout(function () {
        msg.textContent = '';
        if (q.length < 2) { people = chosen ? people.filter(function (p) { return p.memberPk === chosen; }) : []; paint(); return; }
        request('/api/admin/church-life/member-profiles?limit=50&search=' + encodeURIComponent(q)).then(function (res) {
          var found = ((res && res.profiles) || []).filter(function (p) { return p.memberPk !== req.member_pk; });
          var keep = people.filter(function (p) { return p.memberPk === chosen; });
          people = keep.concat(found.filter(function (p) { return p.memberPk !== chosen; }));
          paint();
          if (!found.length) msg.textContent = 'Nobody matches. Try a different name, phone or email.';
        }).catch(function (err) { msg.textContent = (err && err.message) || 'Could not search'; });
      }, 250);
    });
    wrap.addEventListener('click', function (e) { var b = e.target.closest('[data-co-pick]'); if (b) { chosen = b.getAttribute('data-co-pick'); paint(); } });
    wrap.addEventListener('keydown', function (e) { var b = e.target.closest && e.target.closest('[data-co-pick]'); if (b && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); chosen = b.getAttribute('data-co-pick'); paint(); } });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); if (!chosen) return;
      var who = people.filter(function (p) { return p.memberPk === chosen; })[0];
      btn.disabled = true; msg.textContent = '';
      request('/api/admin/planning/replacements/' + req.id + '/resolve', { method: 'POST', body: { memberPk: chosen } })
        .then(function () { closeModal(); toast((who ? who.fullName : 'The replacement') + ' is on ' + req.title); loadAll(); })
        .catch(function (err) { btn.disabled = false; msg.textContent = (err && err.message) || 'Could not assign'; });
    });
    form.querySelector('input[name="q"]').focus();
  }

  // Edit a rota: title, date, Draft / Published / Closed, the service it belongs to, notes.
  function openEdit(row) {
    var status = String(row.status || 'DRAFT').toUpperCase();
    var wrap = modal('Edit rota', row.ministry_name ? row.ministry_name + ' · ' + row.title : row.title,
      '<label class="fld"><span>Title</span><input name="title" required maxlength="200" value="' + esc(row.title) + '"></label>' +
      '<label class="fld"><span>Date</span><input name="scheduleDate" type="date" required value="' + esc(String(row.schedule_date || '').slice(0, 10)) + '"></label>' +
      '<div class="fopts" data-co-status>' + [['DRAFT', 'Draft', 'pencil'], ['PUBLISHED', 'Published', 'world'], ['CLOSED', 'Closed', 'lock']].map(function (s) { return '<button type="button" class="chip' + (status === s[0] ? ' on' : '') + '" data-status="' + s[0] + '"><i class="ti ti-' + s[2] + '"></i> ' + s[1] + '</button>'; }).join('') + '</div>' +
      '<label class="fld"><span>Service</span><select name="serviceId"><option value="">Loading services…</option></select></label>' +
      '<label class="fld"><span>Notes</span><textarea name="notes" rows="2">' + esc(row.notes || '') + '</textarea></label>' +
      '<p class="tiny">Closing takes this rota off the active serving lists. The people on it get a notice in the app when the date, the service or the status changes.</p><p class="tiny" data-co-msg></p>',
      '<button type="button" class="btn ghost sm" data-co-close>Cancel</button><button type="submit" class="btn sm">Save</button>');
    var form = wrap.querySelector('form'), msg = wrap.querySelector('[data-co-msg]'), sel = form.elements.serviceId;
    wrap.addEventListener('click', function (e) { var b = e.target.closest('[data-status]'); if (b) { status = b.getAttribute('data-status'); wrap.querySelectorAll('[data-status]').forEach(function (x) { x.classList.toggle('on', x === b); }); } });
    (state.services ? Promise.resolve(state.services) : request('/api/admin/planning/catalog').then(function (c) { state.services = (c && c.services) || []; return state.services; }))
      .then(function (services) {
        var opts = [{ value: '', label: 'No service linked' }].concat(services.map(function (s) {
          var day = String(s.service_date || s.starts_at || '').slice(0, 10);
          return { value: s.id, label: s.service_name + (day ? ' · ' + dayWord(parseDay(day)) : '') + (s.starts_at ? ' · ' + timeWord(new Date(s.starts_at)) : '') };
        }));
        if (row.service_id && !opts.some(function (o) { return o.value === row.service_id; })) opts.push({ value: row.service_id, label: 'The service it is on now (older)' });
        sel.innerHTML = opts.map(function (o) { return '<option value="' + esc(o.value) + '"' + (o.value === (row.service_id || '') ? ' selected' : '') + '>' + esc(o.label) + '</option>'; }).join('');
      }).catch(function (err) { sel.innerHTML = '<option value="' + esc(row.service_id || '') + '">' + (row.service_id ? 'Keep the service it is on' : 'No service linked') + '</option>'; msg.textContent = (err && err.message) || 'Could not load the services'; });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = form.elements, btn = form.querySelector('button[type="submit"]'); btn.disabled = true; msg.textContent = '';
      request('/api/admin/planning/schedules/' + row.id, { method: 'PUT', body: { version: row.version, title: f.title.value, scheduleDate: f.scheduleDate.value, status: status, serviceId: f.serviceId.value || null, notes: f.notes.value } })
        .then(function () { closeModal(); toast('Rota saved'); loadAll(); })
        .catch(function (err) { btn.disabled = false; msg.textContent = (err && err.message) || 'Could not save'; });
    });
    form.elements.title.focus();
  }

  function bind(host) {
    if (host.__coordBound) return; host.__coordBound = true;
    function act(t) {
      var b;
      if ((b = t.closest('[data-co-assign]'))) { var id = b.getAttribute('data-co-assign'); var r = ((state.data && state.data.requests) || []).filter(function (x) { return x.id === id; })[0]; if (r) openAssign(r); return true; }
      if ((b = t.closest('[data-co-edit]'))) { var sid = b.getAttribute('data-co-edit'); var s = ((state.rotas && state.rotas.schedules) || []).filter(function (x) { return x.id === sid; })[0]; if (s) openEdit(s); return true; }
      if ((b = t.closest('[data-co-page]')) && !b.disabled) { state.offset = Math.max(0, state.offset + PAGE * Number(b.getAttribute('data-co-page'))); loadRotas(); return true; }
      return false;
    }
    host.addEventListener('click', function (e) { act(e.target); });
    host.addEventListener('keydown', function (e) { if ((e.key === 'Enter' || e.key === ' ') && e.target.matches && e.target.matches('[data-co-assign],[data-co-edit]')) { e.preventDefault(); act(e.target); } });
    host.addEventListener('input', function (e) {
      if (!e.target.matches || !e.target.matches('[data-co-search]')) return;
      state.search = e.target.value.trim(); window.clearTimeout(searchTimer);
      searchTimer = window.setTimeout(function () { state.offset = 0; loadRotas(); }, 300);
    });
  }

  function render_(host, ctx) {
    state.host = host; state.ctx = ctx || {}; state.offset = 0; state.search = ''; state.services = null;
    host.innerHTML = '<div class="sunset-overview plans coordination"><div class="rows skel"><div></div><div></div><div></div></div></div>';
    bind(host);
    loadAll();
  }
  window.ChurpaySunsetCoordination = { render: render_ };
})();
