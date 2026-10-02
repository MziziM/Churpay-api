/* beta-serving.js — Church Life › Serving on the admin portal, in the lock language.
   Founder 2026-09-27: two ideas only. Who is on a team lives here (open a team, Add people, done: role, dates
   and training default and are changed on the person afterwards). Who serves on a Sunday lives on Service plans
   (the Team card); this page only shows how Sunday is going and what needs someone. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  // mode: SERVING (Church Life › Serving) or LEADERSHIP (Church Life › Committees and boards, founder 2026-09-29)
  var state = { host: null, data: null, teamId: '', error: '', busy: false, mode: 'SERVING' };

  function $(s, r) { return (r || document).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || json.message || ('HTTP ' + res.status)); err.status = res.status; throw err; } return json; }); });
  }
  function plural(n, one, many) { return n + ' ' + (n === 1 ? one : many); }
  var REVIEW_WORDS = ['', 'Needs support', 'Growing', 'Steady', 'Strong', 'Excellent'];
  function reviewScale(m) { var n = Number(m && m.review_score); return Number.isFinite(n) && n > 0 ? Math.max(1, Math.min(5, Math.round(n / 20))) : 0; }
  // Ratings from team leaders, pastors and admins (founder 2026-09-29). Private: the volunteer never sees them.
  var RATER_WORDS = { LEADER: 'team leader', PASTOR: 'pastor', ADMIN: 'church office' };
  function ratingWord(m) { var n = Number(m && m.rating_count) || 0; return n ? '★ ' + Number(m.rating_avg || 0).toFixed(1) + ' · ' + plural(n, 'rating', 'ratings') : (reviewScale(m) ? 'rated ' + reviewScale(m) + '/5' : null); }
  function sinceWord(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T00:00:00'); return isNaN(d) ? '' : d.getDate() + ' ' + ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][d.getMonth()] + ' ' + d.getFullYear(); }
  function todayIso() { var d = new Date(); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  // The team's roles as options, plus "New role…" (typed below it). selected = a role id, or the first role.
  function roleOptions(t, selected) { return t.roles.map(function (r, i) { return '<option value="' + esc(r.id) + '"' + ((selected ? r.id === selected : i === 0) ? ' selected' : '') + '>' + esc(r.name) + '</option>'; }).join('') + '<option value="__new">New role…</option>'; }
  function roleStepFor(t, form) {
    if (form.roleId.value !== '__new') return Promise.resolve(form.roleId.value || null);
    var name = form.newRole.value.trim(); if (!name) return Promise.reject(new Error('Give the new role a name, like Drums or Keys.'));
    return api('/api/admin/serving/teams/' + t.id + '/roles', { method: 'POST', body: { name: name } }).then(function (d) { return d.role.id; });
  }
  function dayWord(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T00:00:00'); var o = { weekday: 'short', day: 'numeric', month: 'short' }; if (d.getFullYear() !== new Date().getFullYear()) { o = { day: 'numeric', month: 'short', year: 'numeric' }; } return d.toLocaleDateString('en-ZA', o).replace(/,/g, ''); }
  function isLeader(m) { return m.role_type === 'LEADER' || m.role_type === 'DEPUTY'; }
  /* A team is drawn by what it does, like the asset and plan pictures. */
  var TEAM_ILLOS = [[/choir|chorister/, 'ob-hymnal'], [/brass/, 'ob-trumpet'], [/marimba/, 'ob-marimba'], [/orchestra|strings/, 'ob-violin'], [/worship|praise|music|band|vocal/, 'ob-piano'], [/media|camera|stream|photo|video/, 'ob-camera'], [/sound|audio|tech|production/, 'ob-mixer'], [/kid|child|sunday school|creche|youth/, 'ob-child'], [/park|\bcars?\b|traffic|marshal/, 'ob-car'], [/usher|welcome|greet|door|security/, 'ob-chair'], [/hospitality|tea|coffee|kitchen|catering|food/, 'ob-fridge'], [/prayer|intercess/, 'ob-pray'], [/slide|projector|screen/, 'ob-projector'], [/transport|bus|driver/, 'ob-bus'], [/outreach|mission|evangel/, 'ob-globe'], [/clean|maintenance|facilit/, 'ob-tools'], [/finance|count|offering|money/, 'ob-coins']];
  function teamPic(t) { return (t && t.illo) || (window.ChurpayIllos ? window.ChurpayIllos.auto('team', t && (t.name || t.team_name)) : teamIllo(t && (t.name || t.team_name))); }
  function roleIllo(name) { return (window.ChurpayIllos && window.ChurpayIllos.auto('role', name)) || ''; }
  function teamIllo(name) { var s = String(name || '').toLowerCase(); for (var i = 0; i < TEAM_ILLOS.length; i++) if (TEAM_ILLOS[i][0].test(s)) return TEAM_ILLOS[i][1]; return 'ob-people'; }
  function currentTeam() { return state.data && state.data.teams.filter(function (t) { return t.id === state.teamId; })[0]; }
  /* Open a service on the Service plans page (its Team card is where Sunday's people are put). */
  function goPlan(serviceId) { window.ChurpayPlanOpen = serviceId || ''; var go = document.createElement('span'); go.setAttribute('data-go-panel', 'life'); go.setAttribute('data-go-section', 'Service plans'); go.style.display = 'none'; state.host.appendChild(go); go.click(); go.remove(); }

  /* ---------- render ---------- */
  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans serving"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    host.innerHTML = '<div class="sunset-overview plans serving">' + (currentTeam() ? renderTeam(currentTeam()) : renderHome()) + '</div>';
  }

  function renderHome() {
    var d = state.data;
    var isBoard = function (t) { return t.kind === 'LEADERSHIP'; };
    function teamRow(t) {
      var leaders = t.members.filter(isLeader).length;
      var meta = t.members.length ? plural(t.members.length, 'person', 'people') + (leaders ? ' · ' + plural(leaders, 'leader', 'leaders') : '') : 'Nobody on it yet';
      return '<div class="act" role="button" tabindex="0" data-serve-team="' + esc(t.id) + '">' + svg(teamPic(t)) + '<span><b>' + esc(t.name) + '</b><small>' + esc(meta) + '</small></span>' + stw(t.members.length ? 'ok' : 'off', t.members.length ? String(t.members.length) : 'Empty').replace(/<\/em>$/, '<i class="ti ti-chevron-right nav"></i></em>') + '</div>';
    }
    var serving = d.teams.filter(function (t) { return !isBoard(t); }), boards = d.teams.filter(isBoard);
    var teamRows = serving.map(teamRow).join('') || '<div class="quiet">' + svg('ob-people') + '<span><b>No teams yet</b><small>Worship, ushers, kids, media, hospitality</small></span>' + stw('off', 'Not yet') + '</div>';
    var people = {}; serving.forEach(function (t) { t.members.forEach(function (m) { people[m.member_pk] = 1; }); });
    var teamsCard = '<section class="card sunset"><h3>Teams</h3><div class="sub">' + plural(serving.length, 'team', 'teams') + ' · ' + plural(Object.keys(people).length, 'person serving', 'people serving') + '</div>' +
      '<div class="rows">' + teamRows + '</div><div class="plan-foot"><button type="button" class="chip dark" data-serve-new="SERVING"><i class="ti ti-plus"></i> Add team</button><span class="sp"></span><span class="tiny">Open a team to add people. Ticking a team on someone\'s People profile does the same.</span></div></section>';
    // Boards and committees: the same people, offices and terms, never on a service plan.
    var boardPeople = {}; boards.forEach(function (t) { t.members.forEach(function (m) { boardPeople[m.member_pk] = 1; }); });
    var boardsCard = '<section class="card sunset" style="margin-top:14px"><h3>Committees and boards</h3><div class="sub">' + (boards.length ? plural(boards.length, 'committee', 'committees') + ' · ' + plural(Object.keys(boardPeople).length, 'member', 'members') : 'Church board, youth committee, elders, finance committee') + '</div>' +
      '<div class="rows">' + (boards.map(teamRow).join('') || '<div class="quiet">' + svg('ob-cert') + '<span><b>No committees yet</b><small>Offices (chairperson, secretary, treasurer) and two-year terms are set up for you</small></span>' + stw('off', 'Not yet') + '</div>') + '</div>' +
      '<div class="plan-foot"><button type="button" class="chip dark" data-serve-new="LEADERSHIP"><i class="ti ti-plus"></i> Add committee or board</button><span class="sp"></span><span class="tiny">Not put on service plans or Sunday rosters.</span></div></section>';

    var s = d.sunday;
    // people asked on published teams who have neither accepted nor declined (2026-10-02 reminders)
    var waiting = s ? s.teams.reduce(function (n, t) { return n + (t.status === 'PUBLISHED' ? Math.max(0, (Number(t.asked) || 0) - (Number(t.accepted) || 0)) : 0); }, 0) : 0;
    var sundayRows = s ? (s.teams.length ? s.teams.map(function (t) {
      var kind = !t.asked ? 'off' : t.accepted >= t.asked ? 'ok' : 'wait';
      var word = !t.asked ? 'Nobody yet' : t.accepted + ' of ' + t.asked + ' accepted';
      return '<div>' + svg(teamPic(t)) + '<span><b>' + esc(t.team_name) + '</b><small>' + esc(t.status === 'PUBLISHED' ? (t.declined ? plural(t.declined, 'decline', 'declines') : 'Asked in the app') : 'Not asked yet · publish the plan') + '</small></span>' + stw(kind, word) + '</div>';
    }).join('') : '<div class="quiet">' + svg('ob-people') + '<span><b>No teams on this service</b><small>Add them on the service plan</small></span>' + stw('off', 'Not yet') + '</div>') : '<div class="quiet">' + svg('ob-cal') + '<span><b>No service coming up</b><small>Services come from the weekly schedule and the calendar</small></span>' + stw('off', 'Not yet') + '</div>';
    var sundayCard = '<section class="card sunset"><h3>' + (s ? esc(s.service_name) + ' · ' + esc(dayWord(s.service_date)) : 'Next service') + '</h3><div class="sub">' + (s ? (s.plan_published_at ? 'Plan published · the team is asked in the app' : 'Plan not published yet') : 'Who is serving') + '</div>' +
      '<div class="rows">' + sundayRows + '</div>' + (s ? '<div class="plan-foot"><button type="button" class="chip" data-serve-plan="' + esc(s.id) + '"><i class="ti ti-users"></i> Put people on this service</button>' + (waiting ? '<span class="sp"></span><button type="button" class="chip dark" data-serve-remind="' + esc(s.id) + '"><i class="ti ti-bell"></i> Remind the ' + waiting + ' who have not answered</button>' : '') + '</div>' : '') + '</section>';

    // Committees page: whose term ends soon, from the same reviews list, only the boards' people.
    var boardIds = {}; boards.forEach(function (t) { boardIds[t.id] = 1; });
    var boardReviews = (d.needs.reviews || []).filter(function (x) { return boardIds[x.ministry_id]; });
    var boardReviewsCard = '<section class="card sunset"><h3>Terms ending</h3><div class="sub">' + (boardReviews.length ? plural(boardReviews.length, 'term', 'terms') + ' to renew or end' : 'Nothing due') + '</div><div class="rows">' +
      (boardReviews.map(function (x) { return '<div>' + svg('ob-cert') + '<span><b>' + esc(x.name) + ' · ' + esc(x.team_name) + '</b><small>' + esc(x.end_date ? 'Term ends ' + dayWord(x.end_date) : 'Review due') + '</small></span><span class="rw-pair"><button type="button" class="chip" data-serve-renew="' + esc(x.term_id) + '">Renew</button><button type="button" class="chip" data-serve-end="' + esc(x.term_id) + '" data-name="' + esc(x.name) + '">End</button></span></div>'; }).join('') ||
       '<div class="quiet">' + svg('ob-cert') + '<span><b>All terms current</b><small>Offices run two years; renew or end them here when they come up</small></span>' + stw('ok', 'Clear') + '</div>') + '</div></section>';
    var n = d.needs, needRows = [];
    n.declines.forEach(function (x) { needRows.push('<div>' + svg('ob-people') + '<span><b>' + esc(x.name) + ' can\'t serve</b><small>' + esc([x.team_name, dayWord(x.date), x.reason ? '“' + x.reason + '”' : null].filter(Boolean).join(' · ')) + '</small></span><button type="button" class="chip" data-serve-plan="' + esc(x.service_id || '') + '">Find someone</button></div>'); });
    n.swaps.forEach(function (x) { needRows.push('<div>' + svg('ob-people') + '<span><b>' + esc(x.name) + ' asked for a swap</b><small>' + esc([x.team_name, dayWord(x.date), x.reason].filter(Boolean).join(' · ')) + '</small></span><button type="button" class="chip" data-serve-plan="' + esc(x.service_id || '') + '">Find someone</button></div>'); });
    n.reviews.forEach(function (x) { needRows.push('<div>' + svg('ob-cert') + '<span><b>' + esc(x.name) + ' · ' + esc(x.team_name) + '</b><small>' + esc(x.end_date ? 'Term ends ' + dayWord(x.end_date) : 'Review due') + '</small></span><span class="rw-pair"><button type="button" class="chip" data-serve-renew="' + esc(x.term_id) + '">Renew</button><button type="button" class="chip" data-serve-end="' + esc(x.term_id) + '" data-name="' + esc(x.name) + '">End</button></span></div>'); });
    n.stretched.forEach(function (x) { needRows.push('<div>' + svg('ob-medical') + '<span><b>' + esc(x.name) + ' serves on ' + x.teams.length + ' teams</b><small>' + esc(x.teams.join(', ')) + '</small></span>' + stw('wait', 'Watch') + '</div>'); });
    var needsCard = '<section class="card sunset"><h3>Needs you</h3><div class="sub">' + (needRows.length ? plural(needRows.length, 'thing', 'things') + ' to look at' : 'Nothing waiting') + '</div><div class="rows">' + (needRows.join('') || '<div class="quiet">' + svg('ob-cert') + '<span><b>All clear</b><small>Declines, swaps, term reviews and busy people show here</small></span>' + stw('ok', 'Clear') + '</div>') + '</div></section>';

    return (state.error ? '<p class="tiny" style="color:var(--late)">' + esc(state.error) + '</p>' : '') + (state.mode === 'LEADERSHIP'
        ? '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + boardsCard.replace(' style="margin-top:14px"', '') + '<div style="display:grid;gap:14px;align-content:start">' + boardReviewsCard + '</div></div>'
        : '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr"><div>' + teamsCard + '</div><div style="display:grid;gap:14px;align-content:start">' + sundayCard + needsCard + '</div></div>');
  }

  /* The team's roles (Drums, Keys, Usher…) with their job descriptions; CHUR AI drafts the missing ones. */
  function rolesCard(t) {
    var real = t.roles.filter(function (r) { return !/^(member|volunteer)$/i.test(r.name); });
    var missing = real.filter(function (r) { return !String(r.description || '').trim(); }).length;
    var rows = real.map(function (r) {
      var first = String(r.description || '').split('\n').map(function (x) { return x.trim(); }).filter(Boolean)[0] || '';
      return '<div>' + svg(roleIllo(r.name) || teamPic(t)) + '<span><b>' + esc(r.name) + '</b><small>' + esc(first || 'No job description yet') + '</small></span>' + (first ? stw('ok', 'Described') : stw('off', 'Not yet')) +
        '<span class="row-acts"><button type="button" data-serve-role="' + esc(r.id) + '">Edit</button></span></div>';
    }).join('') || '<div class="quiet">' + svg(teamPic(t)) + '<span><b>No roles yet</b><small>Add roles like Drums, Keys, Vocals or Sound desk, then give each one a job description</small></span></div>';
    return '<section class="card sunset" style="margin-top:14px"><h3>Roles and job descriptions</h3><div class="sub">' + (real.length ? plural(real.length, 'role', 'roles') + (missing ? ' · ' + missing + ' without a description' : ' · all described') : 'What each person on ' + esc(t.name) + ' does') + '</div>' +
      '<div class="ic"><span class="ic-go" data-serve-role-new><i class="ti ti-plus"></i><em class="ic-t">Add role</em></span></div>' +
      '<div class="rows">' + rows + '</div>' +
      (missing ? '<div class="plan-foot"><span class="tiny">CHUR AI drafts from the team and role name. Read and adjust before you rely on them.</span><span class="sp"></span><button type="button" class="chip dark" data-serve-describe-all><i class="ti ti-sparkles"></i> Write the ' + (missing === 1 ? 'missing one' : missing + ' missing ones') + '</button></div>' : '') + '</section>';
  }
  function openRole(t, r) {
    var wrap = modal(r ? r.name : 'New role on ' + t.name, r ? t.name : 'Drums, Keys, Vocals, Sound desk…',
      '<label class="fld"><span>Role</span><input name="name" maxlength="120" required value="' + esc(r ? r.name : '') + '" placeholder="Drums"></label>' +
      '<label class="fld"><span>Job description</span><textarea name="description" rows="9" maxlength="2000" placeholder="What this person does before, during and after a service">' + esc(r ? r.description || '' : '') + '</textarea></label>' +
      '<button type="button" class="chip" data-serve-draft><i class="ti ti-sparkles"></i> Write it for me</button> <span class="tiny" data-draft-note>CHUR AI drafts it from the team and role; nothing is saved until you press Save.</span>',
      '<button type="button" class="btn ghost sm" data-serve-close>Cancel</button><button type="submit" class="chip dark">Save</button>');
    var form = $('form', wrap), roleId = r ? r.id : null;
    function ensureRole() {
      if (roleId) return Promise.resolve(roleId);
      var name = form.name.value.trim(); if (!name) return Promise.reject(new Error('Give the role a name first, like Drums.'));
      return api('/api/admin/serving/teams/' + t.id + '/roles', { method: 'POST', body: { name: name } }).then(function (d) { roleId = d.role.id; return roleId; });
    }
    $('[data-serve-draft]', wrap).addEventListener('click', function (e) {
      var b = e.currentTarget; b.disabled = true; $('[data-draft-note]', wrap).textContent = 'CHUR AI is writing…';
      ensureRole().then(function (rid) { return api('/api/admin/serving/teams/' + t.id + '/describe', { method: 'POST', body: { roleId: rid } }); }).then(function (d) {
        var got = d.roles && d.roles[0]; if (got) form.description.value = got.description;
        $('[data-draft-note]', wrap).textContent = 'Drafted · read it, change anything, then Save.'; b.disabled = false;
      }).catch(function (err) { b.disabled = false; $('[data-draft-note]', wrap).textContent = ''; showError(wrap, err); });
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); btn.disabled = true;
      act(ensureRole().then(function (rid) { return api('/api/admin/serving/roles/' + rid, { method: 'PATCH', body: { name: form.name.value.trim(), description: form.description.value.trim() } }); })).then(closeModal).catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }
  function renderTeam(t) {
    var head = '<div class="plan-head"><button type="button" class="chip" data-serve-back><i class="ti ti-arrow-left"></i> ' + (state.mode === 'LEADERSHIP' ? 'All committees' : 'All teams') + '</button><div class="plan-title"><b>' + esc(t.name) + '</b><small>' + esc(t.members.length ? plural(t.members.length, 'person', 'people') : 'Nobody on it yet') + '</small></div>' + (state.error ? stw('late', state.error) : '') + '<span class="sp"></span>' +
      '<button type="button" class="chip" data-serve-rename><i class="ti ti-pencil"></i> Edit team</button><button type="button" class="chip dark" data-serve-add><i class="ti ti-user-plus"></i> Add people</button></div>';
    var rows = t.members.map(function (m) {
      var meta = [m.role_name && !/^(member|volunteer)$/i.test(m.role_name) ? m.role_name : null, m.start_date ? 'since ' + sinceWord(m.start_date) : null, m.training_completed ? 'trained' : null, ratingWord(m), m.end_date ? 'review due ' + sinceWord(m.end_date) : null].filter(Boolean).join(' · ');
      return '<div>' + svg(roleIllo(m.role_name) || 'ob-profile') + '<span><b>' + esc(m.name) + '</b><small>' + esc(meta) + '</small></span>' +
        '<button type="button" class="chip' + (isLeader(m) ? ' on' : '') + '" data-serve-leader="' + esc(m.term_id) + '" aria-pressed="' + (isLeader(m) ? 'true' : 'false') + '"><i class="ti ti-star' + (isLeader(m) ? '-filled' : '') + '"></i> Leader</button>' +
        // worded buttons: nothing here needs a hover to explain itself (founder 2026-09-27)
        '<span class="row-acts"><button type="button" data-serve-edit="' + esc(m.term_id) + '">Edit</button><button type="button" class="danger" data-serve-end="' + esc(m.term_id) + '" data-name="' + esc(m.name) + '">Remove</button></span></div>';
    }).join('') || '<div class="quiet">' + svg(teamPic(t)) + '<span><b>Nobody on ' + esc(t.name) + ' yet</b><small>Add people · they show first when you put this team on a service</small></span>' + stw('off', 'Empty') + '</div>';
    return head + '<section class="card sunset"><h3>People</h3><div class="sub">Leaders first · each person with their role (drums, keys…) and when they started</div><div class="rows serve-people">' + rows + '</div>' +
      '<div class="plan-foot"><span class="sp"></span><button type="button" class="chip" data-serve-archive><i class="ti ti-archive"></i> Archive team</button></div></section>' + rolesCard(t);
  }

  function remindToast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3600); }
  /* ---------- data ---------- */
  function load() {
    return api('/api/admin/serving').then(function (d) { state.data = d; state.error = ''; if (state.teamId && !currentTeam()) state.teamId = ''; render(); })
      .catch(function (err) { state.error = err.status === 403 ? 'Serving teams are not part of your role. An admin can add them for you under Admin › Access.' : (err.message || 'Could not load teams'); if (!state.data) state.data = { teams: [], sunday: null, needs: { declines: [], swaps: [], reviews: [], stretched: [] } }; render(); });
  }
  function act(promise) { state.error = ''; return promise.then(load).catch(function (err) { state.error = err.message || 'Could not save'; render(); throw err; }); }

  /* ---------- modals (the portal's centred sheet) ---------- */
  function closeModal() { var m = document.getElementById('betaServeModal'); if (m) m.remove(); }
  function modal(title, sub, bodyHtml, footHtml) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaServeModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub) + '</span></div><i class="ti ti-x" data-serve-close></i></div>' + bodyHtml + '<div class="cal-error" hidden></div><div class="mf">' + footHtml + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-serve-close]')) closeModal(); /* outside clicks keep the form (founder 2026-09-27) */ });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (box) { box.hidden = false; box.textContent = err.message || 'Could not save.'; } }
  // kind: SERVING (rostered on services) or LEADERSHIP (board, committees, elders: never put on a service plan)
  function nameModal(title, sub, value, cta, save, pic, kind) {
    kind = kind === 'LEADERSHIP' ? 'LEADERSHIP' : 'SERVING';
    var wrap = modal(title, sub, '<div class="fopts" data-team-kind><button type="button" class="chip' + (kind === 'SERVING' ? ' on' : '') + '" data-kind="SERVING"><i class="ti ti-users"></i> Serving team · on Sundays</button><button type="button" class="chip' + (kind === 'LEADERSHIP' ? ' on' : '') + '" data-kind="LEADERSHIP"><i class="ti ti-briefcase"></i> Committee or board</button></div>' +
      '<label class="fld"><span>Name</span><input name="name" required maxlength="120" placeholder="' + (kind === 'LEADERSHIP' ? 'Church board, Youth committee, Elders, Finance committee' : 'Worship, Ushers, Kids, Media') + '" value="' + esc(value || '') + '"></label>' +
      (window.ChurpayIllos ? window.ChurpayIllos.picker({ name: 'illo', value: pic, kind: 'team', text: value, autoFrom: 'name' }) : ''),
      '<button type="button" class="btn ghost sm" data-serve-close>Cancel</button><button type="submit" class="chip dark">' + esc(cta) + '</button>');
    var form = $('form', wrap); form.name.focus();
    $('[data-team-kind]', wrap).addEventListener('click', function (e) {
      var b = e.target.closest('[data-kind]'); if (!b) return; kind = b.getAttribute('data-kind');
      wrap.querySelectorAll('[data-kind]').forEach(function (x) { x.classList.toggle('on', x === b); });
      form.name.placeholder = kind === 'LEADERSHIP' ? 'Church board, Youth committee, Elders, Finance committee' : 'Worship, Ushers, Kids, Media';
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); btn.disabled = true;
      save(form.name.value.trim(), form.illo ? form.illo.value : undefined, kind).then(closeModal).catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }
  /* Add people: search by name, tick as many as you like, one tap adds them all. */
  function openAdd(t) {
    var on = {}; t.members.forEach(function (m) { on[m.member_pk] = 1; });
    var picked = {};
    var wrap = modal('Add people to ' + t.name, 'Search by name · tick everyone who serves on this team',
      '<label class="fld"><span>Name</span><input name="q" autocomplete="off" placeholder="Type two letters"></label><div class="rows serve-pick" data-serve-results><p class="tiny">Start typing a name</p></div><div class="serve-picked" data-serve-picked></div>' +
      '<label class="fld half"><span>Role on the team</span><select name="roleId">' + roleOptions(t) + '</select></label>' +
      '<label class="fld half"><span>Started serving</span><input type="date" name="startDate" value="' + todayIso() + '" max="' + todayIso() + '"></label>' +
      '<label class="fld" data-new-role style="display:none"><span>New role name</span><input name="newRole" maxlength="120" placeholder="Drums, Keys, Bass, Vocals, Sound desk"></label>',
      '<button type="button" class="btn ghost sm" data-serve-close>Cancel</button><button type="submit" class="chip dark" disabled>Add</button>');
    var form = $('form', wrap), btn = $('button[type="submit"]', wrap), timer = null, last = [];
    function paintPicked() {
      var ids = Object.keys(picked);
      $('[data-serve-picked]', wrap).innerHTML = ids.map(function (k) { return '<button type="button" class="chip on" data-unpick="' + esc(k) + '">' + esc(picked[k]) + ' <i class="ti ti-x"></i></button>'; }).join('');
      btn.disabled = !ids.length; btn.textContent = ids.length ? 'Add ' + plural(ids.length, 'person', 'people') : 'Add';
    }
    function paintResults() {
      $('[data-serve-results]', wrap).innerHTML = last.length ? last.map(function (p) {
        var already = on[p.memberPk], tick = !!picked[p.memberPk];
        return '<div class="act' + (already ? ' done' : '') + '" role="button" tabindex="0" data-pick="' + esc(p.memberPk) + '" data-name="' + esc(p.name) + '">' + svg('ob-profile') + '<span><b>' + esc(p.name) + '</b>' + (already ? '<small>Already on ' + esc(t.name) + '</small>' : '') + '</span><i class="ti ' + (already ? 'ti-check' : tick ? 'ti-square-check-filled' : 'ti-square') + '"></i></div>';
      }).join('') : '<p class="tiny">Nobody by that name</p>';
    }
    form.q.focus();
    form.roleId.addEventListener('change', function () { $('[data-new-role]', wrap).style.display = form.roleId.value === '__new' ? '' : 'none'; });
    form.q.addEventListener('input', function () {
      var q = form.q.value.trim(); window.clearTimeout(timer);
      timer = window.setTimeout(function () {
        if (q.length < 2) { last = []; $('[data-serve-results]', wrap).innerHTML = '<p class="tiny">Start typing a name</p>'; return; }
        api('/api/admin/planning/people?search=' + encodeURIComponent(q)).then(function (d) { last = d.people || []; paintResults(); }).catch(function (err) { showError(wrap, err); });
      }, 220);
    });
    wrap.addEventListener('click', function (e) {
      var r = e.target.closest('[data-pick]'); if (r && !r.classList.contains('done')) { var k = r.getAttribute('data-pick'); if (picked[k]) delete picked[k]; else picked[k] = r.getAttribute('data-name'); paintResults(); paintPicked(); return; }
      var u = e.target.closest('[data-unpick]'); if (u) { delete picked[u.getAttribute('data-unpick')]; paintResults(); paintPicked(); }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var ids = Object.keys(picked); if (!ids.length) return; btn.disabled = true;
      act(roleStepFor(t, form).then(function (roleId) { return api('/api/admin/serving/teams/' + t.id + '/members', { method: 'POST', body: { memberPks: ids, roleId: roleId, startDate: form.startDate.value || null } }); })).then(closeModal).catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }
  function openEdit(t, m) {
    var wrap = modal(m.name, t.name, '<label class="fld half"><span>Role on the team</span><select name="roleId">' + roleOptions(t, m.role_id) + '</select></label>' +
      '<label class="fld half"><span>Started serving</span><input type="date" name="startDate" value="' + esc(String(m.start_date || '').slice(0, 10)) + '" max="' + todayIso() + '"></label>' +
      '<label class="fld" data-new-role style="display:none"><span>New role name</span><input name="newRole" maxlength="120" placeholder="Drums, Keys, Bass, Vocals, Sound desk"></label>' +
      '<label class="fld check"><input type="checkbox" name="trained"' + (m.training_completed ? ' checked' : '') + '> <span>Training done</span></label>' +
      '<p class="tiny">' + (m.end_date ? 'Review due ' + esc(sinceWord(m.end_date)) + ' · changing the start date moves it too' : 'Changing the start date moves the review date too') + '</p>' +
      '<div class="fld"><span>Rate how they are serving' + (Number(m.rating_count) ? ' · now ★ ' + esc(Number(m.rating_avg || 0).toFixed(1)) + ' from ' + esc(plural(Number(m.rating_count), 'rating', 'ratings')) : '') + '</span><div class="fopts" data-review>' + [1, 2, 3, 4, 5].map(function (n) { return '<button type="button" class="chip" data-scale="' + n + '">' + n + ' · ' + REVIEW_WORDS[n] + '</button>'; }).join('') + '</div></div>' +
      '<label class="fld"><span>Comment with the rating</span><textarea name="reviewNotes" rows="2" maxlength="1000" placeholder="Always early, leads the team in prayer"></textarea></label>' +
      '<p class="tiny"><i class="ti ti-lock"></i> Only team leaders, pastors and admins see ratings. ' + esc(m.name) + ' never does.</p>' +
      '<div class="fld"><span>Ratings so far</span><div class="rows" data-serve-ratings><p class="tiny">Loading…</p></div></div>' +
      '<p class="tiny">' + esc([Number.isFinite(Number(m.attendance_rate)) && m.attendance_rate !== null ? Math.round(m.attendance_rate) + '% attendance' : null, Number.isFinite(Number(m.reliability_rate)) && m.reliability_rate !== null ? Math.round(m.reliability_rate) + '% reliability' : null, m.reviewed_at ? 'last reviewed ' + sinceWord(m.reviewed_at) + (m.reviewed_by_name ? ' by ' + m.reviewed_by_name : '') : 'not reviewed yet'].filter(Boolean).join(' · ')) + '</p>',
      '<button type="button" class="btn ghost sm" data-serve-close>Cancel</button><button type="submit" class="chip dark">Save</button>');
    var form = $('form', wrap);
    form.roleId.addEventListener('change', function () { $('[data-new-role]', wrap).style.display = form.roleId.value === '__new' ? '' : 'none'; });
    var scale = 0;
    api('/api/admin/serving/terms/' + m.term_id + '/ratings').then(function (d) {
      var list = d.ratings || [], box = $('[data-serve-ratings]', wrap); if (!box) return;
      box.innerHTML = list.length ? list.map(function (r) {
        return '<div>' + svg('ob-cert') + '<span><b>★ ' + esc(r.score) + ' · ' + esc(REVIEW_WORDS[r.score] || '') + '</b><small>' + esc([r.comment, [r.ratedBy, RATER_WORDS[r.raterRole] || 'church office'].filter(Boolean).join(', '), sinceWord(r.createdAt)].filter(Boolean).join(' · ')) + '</small></span></div>';
      }).join('') : '<p class="tiny">Not rated yet</p>';
    }).catch(function (err) { var box = $('[data-serve-ratings]', wrap); if (box) box.innerHTML = '<p class="tiny">' + esc(err.message || 'Could not load the ratings') + '</p>'; });
    $('[data-review]', wrap).addEventListener('click', function (e) { var c = e.target.closest('[data-scale]'); if (!c) return; var n = Number(c.getAttribute('data-scale')); scale = scale === n ? 0 : n; wrap.querySelectorAll('[data-scale]').forEach(function (x) { x.classList.toggle('on', Number(x.getAttribute('data-scale')) === scale); }); });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); btn.disabled = true;
      var startChanged = form.startDate.value && form.startDate.value !== String(m.start_date || '').slice(0, 10);
      act(roleStepFor(t, form).then(function (roleId) { var body = { roleId: roleId, trainingCompleted: form.trained.checked }; if (startChanged) body.startDate = form.startDate.value; var comment = form.reviewNotes.value.trim(); if (!scale && comment) throw new Error('Choose a rating from 1 to 5 to go with the comment.'); return api('/api/admin/serving/terms/' + m.term_id, { method: 'PATCH', body: body }).then(function () { return scale ? api('/api/admin/serving/terms/' + m.term_id + '/ratings', { method: 'POST', body: { score: scale, comment: comment || undefined } }) : null; }); })).then(closeModal).catch(function (err) { btn.disabled = false; showError(wrap, err); });
    });
  }

  /* ---------- events ---------- */
  function bind(host) {
    if (host.getAttribute('data-serve-bound')) return;
    host.setAttribute('data-serve-bound', '1');
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-serve-team]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); state.teamId = r.getAttribute('data-serve-team'); render(); } });
    host.addEventListener('click', function (e) {
      var t = e.target, b, team = currentTeam();
      if ((b = t.closest('[data-serve-team]'))) { state.teamId = b.getAttribute('data-serve-team'); state.error = ''; render(); return; }
      if (t.closest('[data-serve-back]')) { state.teamId = ''; state.error = ''; render(); return; }
      if ((b = t.closest('[data-serve-new]'))) { nameModal(b.getAttribute('data-serve-new') === 'LEADERSHIP' ? 'New committee or board' : 'New team', 'People are added once it exists', '', 'Create', function (name, pic, kind) { return act(api('/api/admin/serving/teams', { method: 'POST', body: { name: name, illo: pic || null, kind: kind } }).then(function (d) { state.teamId = d.team.id; })); }, null, b.getAttribute('data-serve-new') === 'LEADERSHIP' ? 'LEADERSHIP' : 'SERVING'); return; }
      if ((b = t.closest('[data-serve-plan]'))) { goPlan(b.getAttribute('data-serve-plan')); return; }
      if ((b = t.closest('[data-serve-remind]'))) {
        b.disabled = true;
        api('/api/admin/planning/services/' + b.getAttribute('data-serve-remind') + '/remind-unanswered', { method: 'POST', body: {} })
          .then(function (r) { var n = Number(r && r.reminded) || 0; remindToast(n ? 'Reminded ' + n + (n === 1 ? ' person' : ' people') + ' in the app and on WhatsApp' : 'Everyone has been reminded in the last 12 hours'); load(); })
          .catch(function (err) { b.disabled = false; remindToast((err && err.message) || 'Could not send the reminders'); });
        return;
      }
      if ((b = t.closest('[data-serve-renew]'))) { b.disabled = true; act(api('/api/admin/serving/terms/' + b.getAttribute('data-serve-renew'), { method: 'PATCH', body: { renew: true } })).catch(function () {}); return; }
      if ((b = t.closest('[data-serve-end]'))) { if (window.confirm('Take ' + b.getAttribute('data-name') + ' off ' + (team ? team.name : 'the team') + '? Services they are already on keep them.')) act(api('/api/admin/serving/terms/' + b.getAttribute('data-serve-end'), { method: 'DELETE' })).catch(function () {}); return; }
      if (!team) return;
      if (t.closest('[data-serve-add]')) { openAdd(team); return; }
      if (t.closest('[data-serve-rename]')) { nameModal('Edit team', team.name, team.name, 'Save', function (name, pic, kind) { return act(api('/api/admin/serving/teams/' + team.id, { method: 'PATCH', body: { name: name, illo: pic || null, kind: kind } })); }, team.illo, team.kind); return; }
      if (t.closest('[data-serve-archive]')) { if (window.confirm('Archive ' + team.name + '? Its ' + plural(team.members.length, 'person comes', 'people come') + ' off the team; past services keep their records.')) act(api('/api/admin/serving/teams/' + team.id, { method: 'PATCH', body: { active: false } }).then(function () { state.teamId = ''; })).catch(function () {}); return; }
      if ((b = t.closest('[data-serve-leader]'))) { var m = team.members.filter(function (x) { return x.term_id === b.getAttribute('data-serve-leader'); })[0]; if (m) { b.disabled = true; act(api('/api/admin/serving/terms/' + m.term_id, { method: 'PATCH', body: { leader: !isLeader(m) } })).catch(function () {}); } return; }
      if (t.closest('[data-serve-role-new]')) { openRole(team, null); return; }
      if ((b = t.closest('[data-serve-role]'))) { var r = team.roles.filter(function (x) { return x.id === b.getAttribute('data-serve-role'); })[0]; if (r) openRole(team, r); return; }
      if ((b = t.closest('[data-serve-describe-all]'))) { b.disabled = true; b.innerHTML = '<i class="ti ti-sparkles"></i> CHUR AI is writing…'; act(api('/api/admin/serving/teams/' + team.id + '/describe', { method: 'POST', body: {} })).catch(function () {}); return; }
      if ((b = t.closest('[data-serve-edit]'))) { var m2 = team.members.filter(function (x) { return x.term_id === b.getAttribute('data-serve-edit'); })[0]; if (m2) openEdit(team, m2); return; }
    });
  }

  function render_(host, opts) {
    var mode = opts && opts.mode === 'LEADERSHIP' ? 'LEADERSHIP' : 'SERVING';
    if (mode !== state.mode) { state.mode = mode; state.teamId = ''; }
    state.host = host; bind(host); render(); load();
  }
  window.ChurpaySunsetServing = { render: render_ };
})();
