/* beta-plans.js — Church Life › Services › Service plans on the admin portal, in the lock language
   (cards, rows with illustrations, status words, one modal for editing). The running order lives in
   church_service_plans and is read by the pastors app through /church-life/services/:id/plan. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var HORIZON_DAYS = 120;
  var KINDS = [['SONG', 'Song', 'ob-more', 'new'], ['READING', 'Reading', 'ob-cert', 'ok'], ['PRAYER', 'Prayer', 'il-give', 'ok'], ['MESSAGE', 'Message', 'ob-church', 'ok'], ['OTHER', 'Other', 'ob-cal', 'off']];
  var state = { host: null, ctx: null, catalog: null, serviceId: '', service: null, plan: null, items: [], loading: false, word: null, error: '' };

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
  function kindMeta(kind) { return KINDS.filter(function (k) { return k[0] === kind; })[0] || KINDS[KINDS.length - 1]; }
  function isoToday() { var d = new Date(); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function addDays(iso, n) { var d = new Date(iso + 'T00:00:00'); d.setDate(d.getDate() + n); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function dayWord(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T00:00:00'); return d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function hhmm(v) { if (!v) return ''; var d = new Date(v); return isNaN(d.getTime()) ? '' : String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); }
  function clock(seconds) { var m = Math.floor(seconds / 60), s = seconds % 60; return m + ':' + String(s).padStart(2, '0'); }
  function localInput(v) { if (!v) return ''; var d = new Date(v); if (isNaN(d.getTime())) return ''; return new Date(d - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16); }
  function serviceLabel(s) { return dayWord(s.service_date) + ' · ' + (hhmm(s.starts_at) || '09:00') + ' · ' + s.service_name; }
  function visibleServices() {
    var today = isoToday(), cap = addDays(today, HORIZON_DAYS);
    return (state.catalog ? state.catalog.services : []).filter(function (s) { var d = String(s.service_date).slice(0, 10); return d <= cap; });
  }
  function nearestService() {
    var today = isoToday(); var list = visibleServices();
    return list.filter(function (s) { return String(s.service_date).slice(0, 10) >= today; })[0] || list[list.length - 1] || null;
  }
  function plannedSeconds() { return state.items.reduce(function (t, i) { return t + Number(i.durationSeconds || 0); }, 0); }

  /* ---------- render ---------- */
  function render() {
    var host = state.host; if (!host) return;
    var services = visibleServices();
    var options = services.map(function (s) { return '<option value="' + esc(s.id) + '"' + (s.id === state.serviceId ? ' selected' : '') + '>' + esc(serviceLabel(s)) + '</option>'; }).join('');
    var word = state.error ? stw('late', state.error) : state.word === 'saving' ? stw('wait', 'Saving') : state.word === 'saved' ? stw('ok', 'Saved') : '';
    var head = '<div class="plan-head"><label class="fld"><span>Service</span><select data-plan-service>' + (options || '<option value="">No services in the next ' + HORIZON_DAYS + ' days</option>') + '</select></label>' + word + '<span class="sp"></span>' +
      '<button type="button" class="chip" data-plan-print' + (state.items.length ? '' : ' disabled') + '><i class="ti ti-printer"></i> Print order</button>' +
      '<button type="button" class="chip dark" data-plan-add' + (state.serviceId ? '' : ' disabled') + '><i class="ti ti-plus"></i> Add item</button></div>';

    var s = state.service; var total = plannedSeconds(); var elapsed = 0;
    var itemRows = state.items.map(function (item, i) {
      var k = kindMeta(item.kind); var start = clock(elapsed); elapsed += Number(item.durationSeconds || 0);
      var meta = [Math.round(Number(item.durationSeconds || 0) / 60) + ' min', item.leader || null, item.key ? 'key ' + item.key : null, item.arrangement || null].filter(Boolean).join(' · ');
      return '<div data-plan-item="' + i + '">' + svg(k[2]) + '<span><b><em>' + start + '</em>' + esc(item.title || 'Untitled') + '</b><small>' + esc(meta) + '</small></span>' + stw(k[3], k[1]) +
        '<span class="rw-act"><button type="button" title="Move up" data-plan-up="' + i + '"><i class="ti ti-chevron-up"></i></button><button type="button" title="Move down" data-plan-down="' + i + '"><i class="ti ti-chevron-down"></i></button><button type="button" title="Edit" data-plan-edit="' + i + '"><i class="ti ti-pencil"></i></button><button type="button" title="Remove" data-plan-remove="' + i + '"><i class="ti ti-x"></i></button></span></div>';
    });
    if (!itemRows.length) itemRows.push('<div class="quiet">' + svg('ob-cal') + '<span><b>No running order yet</b><small>' + (state.serviceId ? 'Add the first item, or start from a template' : 'Choose a service first') + '</small></span>' + stw('off', 'Not yet') + '</div>');
    var orderCard = '<section class="card sunset"><h3>Running order</h3><div class="sub">' + esc(s ? s.service_name + ' · ' + dayWord(s.service_date) + ' · ' + (total ? Math.round(total / 60) + ' min planned' : 'nothing planned yet') : 'Choose a service') + '</div><div class="ic"><span class="ic-go" data-go-panel="life" data-go-section="Services"><i class="ti ti-arrow-up-right"></i><em class="ic-t">Services</em></span></div>' +
      '<div class="rows">' + (state.loading ? '<div></div><div></div>' : itemRows.join('')) + '</div>' +
      '<div class="plan-meta"><label class="fld"><span>Rehearsal</span><input type="datetime-local" data-plan-rehearsal value="' + esc(localInput(state.plan && state.plan.rehearsal_at)) + '"' + (state.serviceId ? '' : ' disabled') + '></label><label class="fld"><span>Notes for the team</span><input type="text" maxlength="1000" data-plan-notes placeholder="Sound check 08:00, communion after the message" value="' + esc(state.plan && state.plan.notes || '') + '"' + (state.serviceId ? '' : ' disabled') + '></label></div>' +
      '<div class="plan-foot"><span class="tiny">Changes save as you go. The pastors app shows this order under Services.</span><span class="sp"></span><button type="button" class="chip" data-plan-template-save' + (state.items.length ? '' : ' disabled') + '><i class="ti ti-bookmark"></i> Save as template</button></div></section>';

    var templates = state.catalog ? state.catalog.templates : [];
    var tRows = templates.length ? templates.map(function (t) { return '<div>' + svg('ob-cert') + '<span><b>' + esc(t.name) + '</b><small>' + (t.items || []).length + (((t.items || []).length === 1) ? ' item' : ' items') + '</small></span><button type="button" class="chip" data-plan-use="' + esc(t.id) + '"' + (state.serviceId ? '' : ' disabled') + '>Use</button></div>'; }) : ['<div class="quiet">' + svg('ob-cert') + '<span><b>No templates yet</b><small>Save a running order as a template to reuse it</small></span>' + stw('off', 'Not yet') + '</div>'];
    var templatesCard = '<section class="card sunset"><h3>Templates</h3><div class="sub">Start a service from a saved order</div><div class="rows">' + tRows.join('') + '</div></section>';

    var songs = state.catalog ? state.catalog.songs : [];
    var sRows = songs.length ? songs.slice(0, 12).map(function (g) { var arr = (g.arrangements || []).map(function (a) { return [a.title, a.key].filter(Boolean).join(' · '); }).filter(Boolean).join(', '); return '<div>' + svg('ob-more') + '<span><b>' + esc(g.title) + '</b><small>' + esc([g.author || null, arr || null].filter(Boolean).join(' · ') || 'No arrangement yet') + '</small></span><button type="button" class="chip" data-plan-song-edit="' + esc(g.id) + '">Edit</button></div>'; }) : ['<div class="quiet">' + svg('ob-more') + '<span><b>No songs yet</b><small>Add the songs your worship team sings</small></span>' + stw('off', 'Not yet') + '</div>'];
    var songsCard = '<section class="card sunset"><h3>Song library</h3><div class="sub">' + (songs.length ? songs.length + (songs.length === 1 ? ' song' : ' songs') + (songs.length > 12 ? ' · first 12 shown' : '') : 'Songs, keys and rehearsal links') + '</div><div class="rows">' + sRows.join('') + '</div><a class="band link" data-plan-song-add>Add a song</a></section>';

    host.innerHTML = '<div class="sunset-overview plans">' + head + '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + orderCard + '<div style="display:grid;gap:14px;align-content:start">' + templatesCard + songsCard + '</div></div></div>';
  }

  /* ---------- data ---------- */
  function loadCatalog() {
    return api('/api/admin/planning/catalog').then(function (c) { state.catalog = { songs: c.songs || [], templates: c.templates || [], services: c.services || [] }; });
  }
  function loadPlan(serviceId) {
    state.serviceId = serviceId || ''; state.plan = null; state.items = []; state.service = null; state.error = ''; state.word = null;
    if (!serviceId) { render(); return Promise.resolve(); }
    state.loading = true; render();
    return api('/api/admin/planning/services/' + serviceId).then(function (d) {
      state.service = d.service; state.plan = d.plan || { items: [], version: 0, notes: '', rehearsal_at: null }; state.items = JSON.parse(JSON.stringify(state.plan.items || []));
      state.loading = false; render();
    }).catch(function (err) { state.loading = false; state.error = err.message || 'Could not load the plan'; render(); });
  }
  function savePlan() {
    if (!state.serviceId || !state.plan) return Promise.resolve();
    var rehearsal = $('[data-plan-rehearsal]', state.host), notes = $('[data-plan-notes]', state.host);
    var body = { version: state.plan.version, items: state.items, rehearsalAt: rehearsal && rehearsal.value ? new Date(rehearsal.value).toISOString() : null, notes: notes ? notes.value : (state.plan.notes || '') };
    state.word = 'saving'; state.error = ''; render();
    return api('/api/admin/planning/services/' + state.serviceId, { method: 'PUT', body: body }).then(function (d) {
      state.plan = d.plan; state.items = JSON.parse(JSON.stringify(d.plan.items || [])); state.word = 'saved'; render();
    }).catch(function (err) { state.error = err.message || 'Could not save'; state.word = null; render(); if (err.status === 409) loadPlan(state.serviceId); });
  }

  /* ---------- modals ---------- */
  function closeModal() { var m = document.getElementById('betaPlanModal'); if (m) m.remove(); document.body.classList.remove('print-order'); }
  function modal(title, sub, bodyHtml, footHtml) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaPlanModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub) + '</span></div><i class="ti ti-x" data-plan-close></i></div>' + bodyHtml + '<div class="cal-error" hidden></div><div class="mf">' + footHtml + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target === wrap || e.target.closest('[data-plan-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (box) { box.hidden = false; box.textContent = err.message || 'Could not save.'; } }
  function openItemModal(index) {
    var isEdit = index != null; var item = isEdit ? state.items[index] : { title: '', durationSeconds: 300, kind: 'OTHER', resources: [] };
    var songs = state.catalog ? state.catalog.songs : [];
    var wrap = modal(isEdit ? 'Edit item' : 'Add to the running order', isEdit ? item.title : 'Songs, readings, prayers and the message',
      '<label class="fld"><span>Name</span><input name="title" required maxlength="180" placeholder="Opening song, Announcements, Message" value="' + esc(item.title || '') + '"></label>' +
      '<div class="fopts" data-plan-kinds>' + KINDS.map(function (k) { return '<button type="button" class="chip' + (k[0] === (item.kind || 'OTHER') ? ' on' : '') + '" data-kind="' + k[0] + '">' + k[1] + '</button>'; }).join('') + '</div>' +
      '<label class="fld half"><span>Minutes</span><input name="minutes" type="number" min="0" max="240" step="1" required value="' + esc(Math.round(Number(item.durationSeconds || 300) / 60)) + '"></label><label class="fld half"><span>Leader</span><input name="leader" maxlength="120" placeholder="Lerato K." value="' + esc(item.leader || '') + '"></label>' +
      (songs.length ? '<label class="fld"><span>From the song library</span><select name="songId"><option value="">Not a library song</option>' + songs.map(function (g) { return '<option value="' + esc(g.id) + '"' + (g.id === item.songId ? ' selected' : '') + '>' + esc(g.title) + (g.author ? ' · ' + esc(g.author) : '') + '</option>'; }).join('') + '</select></label>' : '') +
      '<label class="fld half"><span>Key</span><input name="key" maxlength="30" placeholder="G" value="' + esc(item.key || '') + '"></label><label class="fld half"><span>Arrangement</span><input name="arrangement" maxlength="120" placeholder="Standard" value="' + esc(item.arrangement || '') + '"></label>' +
      '<label class="fld"><span>Rehearsal links · one HTTPS link per line</span><textarea name="links" rows="2">' + esc((item.resources || []).map(function (r) { return r.url; }).join('\n')) + '</textarea></label>' +
      '<label class="fld"><span>Notes</span><textarea name="notes" rows="2" maxlength="1000">' + esc(item.notes || '') + '</textarea></label>',
      (isEdit ? '<button type="button" class="btn ghost sm" data-plan-modal-remove>Remove</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">' + (isEdit ? 'Save item' : 'Add item') + '</button>');
    var form = $('form', wrap);
    wrap.addEventListener('click', function (e) {
      var kb = e.target.closest('[data-kind]'); if (kb) { $$('[data-kind]', wrap).forEach(function (b) { b.classList.toggle('on', b === kb); }); return; }
      if (e.target.closest('[data-plan-modal-remove]')) { state.items.splice(index, 1); closeModal(); savePlan(); }
    });
    var songSel = $('select[name="songId"]', wrap);
    if (songSel) songSel.addEventListener('change', function () {
      var g = songs.filter(function (x) { return x.id === songSel.value; })[0]; if (!g) return;
      var first = (g.arrangements || [])[0] || {};
      form.title.value = g.title; if (first.key) form.key.value = first.key; if (first.title) form.arrangement.value = first.title;
      form.links.value = (first.resources || []).map(function (r) { return r.url; }).join('\n');
      $$('[data-kind]', wrap).forEach(function (b) { b.classList.toggle('on', b.getAttribute('data-kind') === 'SONG'); });
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var kb = $('[data-kind].on', wrap);
      var next = {
        title: form.title.value.trim(), durationSeconds: Math.round(Number(form.minutes.value || 0) * 60), kind: kb ? kb.getAttribute('data-kind') : 'OTHER',
        leader: form.leader.value.trim(), key: form.key.value.trim(), arrangement: form.arrangement.value.trim(), notes: form.notes.value.trim(),
        songId: songSel && songSel.value ? songSel.value : null,
        resources: form.links.value.split('\n').map(function (x) { return x.trim(); }).filter(Boolean).map(function (url) { return { label: 'Rehearsal resource', url: url }; })
      };
      if (!next.title) { showError(wrap, new Error('Give the item a name.')); return; }
      if (next.resources.some(function (r) { return !/^https:\/\//i.test(r.url); })) { showError(wrap, new Error('Rehearsal links must start with https://')); return; }
      if (isEdit) state.items[index] = next; else state.items.push(next);
      closeModal(); savePlan();
    });
  }
  function openSongModal(song) {
    var isEdit = !!song; var first = (song && song.arrangements && song.arrangements[0]) || {};
    var wrap = modal(isEdit ? 'Edit song' : 'Add a song', isEdit ? song.title : 'The worship team sees the key and the rehearsal links',
      '<label class="fld"><span>Song title</span><input name="title" required maxlength="180" value="' + esc(song ? song.title : '') + '"></label>' +
      '<label class="fld half"><span>Author</span><input name="author" maxlength="180" value="' + esc(song ? song.author || '' : '') + '"></label><label class="fld half"><span>Licence or permission reference</span><input name="license" maxlength="180" value="' + esc(song ? song.license_reference || song.licenseReference || '' : '') + '"></label>' +
      '<label class="fld half"><span>Arrangement</span><input name="arrangement" maxlength="120" value="' + esc(first.title || 'Standard') + '"></label><label class="fld half"><span>Key</span><input name="key" maxlength="30" value="' + esc(first.key || '') + '"></label>' +
      '<label class="fld"><span>Rehearsal links · one HTTPS link per line</span><textarea name="links" rows="2">' + esc((first.resources || []).map(function (r) { return r.url; }).join('\n')) + '</textarea></label>',
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">' + (isEdit ? 'Save song' : 'Add song') + '</button>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var links = form.links.value.split('\n').map(function (x) { return x.trim(); }).filter(Boolean);
      if (links.some(function (u) { return !/^https:\/\//i.test(u); })) { showError(wrap, new Error('Rehearsal links must start with https://')); return; }
      var body = { title: form.title.value.trim(), author: form.author.value.trim(), licenseReference: form.license.value.trim(), arrangements: [{ title: form.arrangement.value.trim() || 'Standard', key: form.key.value.trim(), resources: links.map(function (url) { return { url: url, label: 'Rehearsal' }; }) }] };
      if (isEdit) body.version = song.version;
      var btn = $('button[type="submit"]', wrap); if (btn) btn.disabled = true;
      api(isEdit ? '/api/admin/planning/songs/' + song.id : '/api/admin/planning/songs', { method: isEdit ? 'PUT' : 'POST', body: body })
        .then(function () { closeModal(); return loadCatalog().then(render); })
        .catch(function (err) { if (btn) btn.disabled = false; showError(wrap, err); });
    });
  }
  function openTemplateSave() {
    var wrap = modal('Save as template', 'Reuse this running order for other services', '<label class="fld"><span>Template name</span><input name="name" required maxlength="180" placeholder="Sunday celebration, Youth night"></label>',
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">Save template</button>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); if (btn) btn.disabled = true;
      api('/api/admin/planning/templates', { method: 'POST', body: { name: form.name.value.trim(), items: state.items, notes: state.plan && state.plan.notes || '' } })
        .then(function () { closeModal(); return loadCatalog().then(render); })
        .catch(function (err) { if (btn) btn.disabled = false; showError(wrap, err); });
    });
  }
  function openPrint() {
    var s = state.service; var elapsed = 0;
    var rows = state.items.map(function (item) { var start = clock(elapsed); elapsed += Number(item.durationSeconds || 0); var k = kindMeta(item.kind); return '<div>' + svg(k[2]) + '<span><b><em>' + start + '</em>' + esc(item.title) + '</b><small>' + esc([Math.round(Number(item.durationSeconds || 0) / 60) + ' min', item.leader, item.key ? 'key ' + item.key : null, item.arrangement, item.notes].filter(Boolean).join(' · ')) + '</small></span>' + stw(k[3], k[1]) + '</div>'; }).join('');
    var wrap = modal(s ? s.service_name : 'Running order', s ? dayWord(s.service_date) + ' · ' + (hhmm(s.starts_at) || '') + ' · ' + Math.round(plannedSeconds() / 60) + ' min' : '', '<div class="sunset-overview plans"><div class="rows">' + rows + '</div>' + (state.plan && state.plan.notes ? '<p class="tiny">' + esc(state.plan.notes) + '</p>' : '') + '</div>',
      '<button type="button" class="btn ghost sm" data-plan-close>Close</button><button type="button" class="chip dark" data-plan-do-print><i class="ti ti-printer"></i> Print</button>');
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-plan-do-print]')) { document.body.classList.add('print-order'); window.print(); window.setTimeout(function () { document.body.classList.remove('print-order'); }, 500); } });
  }

  /* ---------- events ---------- */
  function bind(host) {
    if (host.getAttribute('data-plans-bound')) return;
    host.setAttribute('data-plans-bound', '1');
    host.addEventListener('change', function (e) {
      if (e.target.matches('[data-plan-service]')) { loadPlan(e.target.value); return; }
      if (e.target.matches('[data-plan-rehearsal], [data-plan-notes]')) savePlan();
    });
    host.addEventListener('click', function (e) {
      var t = e.target;
      var b;
      if (t.closest('[data-plan-add]')) { openItemModal(null); return; }
      if (t.closest('[data-plan-print]')) { openPrint(); return; }
      if (t.closest('[data-plan-template-save]')) { openTemplateSave(); return; }
      if (t.closest('[data-plan-song-add]')) { openSongModal(null); return; }
      if ((b = t.closest('[data-plan-song-edit]'))) { var g = (state.catalog.songs || []).filter(function (x) { return x.id === b.getAttribute('data-plan-song-edit'); })[0]; if (g) openSongModal(g); return; }
      if ((b = t.closest('[data-plan-use]'))) { var tpl = (state.catalog.templates || []).filter(function (x) { return x.id === b.getAttribute('data-plan-use'); })[0]; if (tpl) { state.items = state.items.concat(JSON.parse(JSON.stringify(tpl.items || []))); savePlan(); } return; }
      if ((b = t.closest('[data-plan-edit]'))) { openItemModal(Number(b.getAttribute('data-plan-edit'))); return; }
      if ((b = t.closest('[data-plan-remove]'))) { state.items.splice(Number(b.getAttribute('data-plan-remove')), 1); savePlan(); return; }
      if ((b = t.closest('[data-plan-up]'))) { var i = Number(b.getAttribute('data-plan-up')); if (i > 0) { var tmp = state.items[i - 1]; state.items[i - 1] = state.items[i]; state.items[i] = tmp; savePlan(); } return; }
      if ((b = t.closest('[data-plan-down]'))) { var j = Number(b.getAttribute('data-plan-down')); if (j < state.items.length - 1) { var tmp2 = state.items[j + 1]; state.items[j + 1] = state.items[j]; state.items[j] = tmp2; savePlan(); } return; }
    });
  }

  function render_(host, ctx) {
    state.host = host; state.ctx = ctx || {};
    host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div></div>';
    bind(host);
    loadCatalog().then(function () {
      var keep = state.serviceId && visibleServices().some(function (s) { return s.id === state.serviceId; });
      var next = keep ? state.serviceId : (nearestService() || {}).id || '';
      return loadPlan(next);
    }).catch(function (err) { state.error = err.message || 'Could not load service plans'; state.catalog = { songs: [], templates: [], services: [] }; render(); });
  }
  window.ChurpaySunsetPlans = { render: render_ };
})();
