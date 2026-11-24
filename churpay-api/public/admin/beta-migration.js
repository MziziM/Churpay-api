/* beta-migration.js — People › Migration in the lock language: one guided card (upload the export, check what will
   come across, import), the open move's records, past moves and the imported history search. Same API and the same
   functions as the legacy module (migrations.js): the Church Center pack converter, drafts for other systems with a
   hand-matched file upload, check (preview), correct files (reopen), run/resume, retry, undo and recheck, linking a
   source person to someone already here, the result report and the history search.
   API: /api/admin/migrations (src/routes.migrations.js). Imported giving is HISTORY, never ledger. */
(function () {
  var state = null;

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text, icon) { return '<em class="stw ' + kind + '">' + (icon ? '<i class="ti ti-' + icon + '"></i> ' : '') + esc(text) + '</em>'; }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function request(path, opts) { return state.ctx.request(path, opts); }
  function n(v) { return Number(v || 0).toLocaleString('en-ZA'); }
  function plural(c, one, many) { return n(c) + ' ' + (Number(c) === 1 ? one : (many || one + 's')); }
  function money(v) { return 'R ' + Number(v || 0).toLocaleString('en-ZA', { minimumFractionDigits: 2, maximumFractionDigits: 2 }); }
  function hhmm(d) { return String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); }
  function dateWord(s, withDay) {
    if (!s) return '';
    var d = new Date(s); if (!Number.isFinite(d.getTime())) return '';
    var o = { day: 'numeric', month: 'short' }; if (withDay) o.weekday = 'short';
    if (d.getFullYear() !== new Date().getFullYear()) o.year = 'numeric';
    return d.toLocaleDateString('en-ZA', o).replace(/,/g, '');
  }
  function when(s) { var d = new Date(s); return Number.isFinite(d.getTime()) ? dateWord(s) + ' · ' + hhmm(d) : ''; }
  function todayWord() { return new Date().toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }).replace(/,/g, ''); }

  /* ---------- plain words for the framework's values ---------- */
  var KIND = {
    campus: ['Campuses', 'campus', 'ob-church'], person: ['People', 'person', 'ob-people'], profile: ['Member details and households', 'member detail', 'ob-house'],
    child: ['Children with a pickup adult', 'child', 'ob-child'], group: ['Groups', 'group', 'ob-people'], group_member: ['Group memberships', 'group membership', 'ob-people'],
    service: ['Services', 'service', 'ob-church'], service_plan: ['Service plans', 'service plan', 'ob-cal'], ministry: ['Serving teams', 'team', 'ob-people'],
    ministry_role: ['Team positions', 'position', 'ob-drumkit'], volunteer_term: ['Team members', 'team member', 'ob-shirt'],
    schedule: ['Rosters', 'roster', 'ob-cal'], assignment: ['Roster slots', 'roster slot', 'ob-cal'], care_task: ['Care follow-ups', 'care follow-up', 'ob-pray'],
    gift_history: ['Giving history', 'gift', 'ob-coins'], event_booking_history: ['Event booking history', 'event booking', 'ob-cal'],
    document: ['Documents', 'document', 'ob-statement'], attendance_history: ['Attendance history', 'attendance record', 'ob-people']
  };
  function kindName(e) { return (KIND[e] || [String(e || '').replace(/_/g, ' ')])[0]; }
  function kindOne(e) { return (KIND[e] || [0, String(e || '').replace(/_/g, ' ')])[1]; }
  function kindIllo(e) { return (KIND[e] || [0, 0, 'ob-more'])[2]; }
  var PACK_KIND = { people: ['People', 'ob-people'], groups: ['Groups', 'ob-people'], donations: ['Giving', 'ob-coins'], households: ['Households', 'ob-house'], serving: ['Serving teams', 'ob-shirt'], plans: ['Service plans', 'ob-cal'] };
  // Blank files for a church whose old app has no ready export (founder 2026-09-29: people bring their positions and plans).
  var TEMPLATES = {
    people: ['churpay-people.csv', 'Person ID,First Name,Last Name,Email,Mobile Phone,Birthdate,Household Name,Campus\n1001,Lindiwe,Nkosi,lindiwe@example.com,0721234567,1990-03-14,Nkosi,Main campus\n'],
    serving: ['churpay-serving-teams.csv', 'Person ID,Name,Email,Team,Position,Start Date,Team Leader\n1001,Lindiwe Nkosi,lindiwe@example.com,Worship,Keys,2023-08-13,yes\n1002,Thabo Mokoena,thabo@example.com,Worship,Drums,2024-02-04,\n'],
    plans: ['churpay-service-plans.csv', 'Service Date,Service Time,Service,Order,Item,Item Type,Length,Key,Team,Position,Person Name,Status\n2026-10-11,09:00,Sunday service,1,Welcome,,3,,,,,\n2026-10-11,09:00,Sunday service,2,Way Maker,Song,6,E,,,,\n2026-10-11,09:00,Sunday service,3,Sermon,Message,35,,,,,\n2026-10-11,09:00,Sunday service,,,,,,Worship,Drums,Thabo Mokoena,Accepted\n']
  };
  function downloadTemplate(kind) {
    var t = TEMPLATES[kind]; if (!t) return;
    var url = URL.createObjectURL(new Blob([t[1]], { type: 'text/csv;charset=utf-8' })); var a = document.createElement('a');
    a.href = url; a.download = t[0]; document.body.appendChild(a); a.click(); a.remove(); window.setTimeout(function () { URL.revokeObjectURL(url); }, 2000);
  }
  var BATCH = {
    DRAFT: ['wait', 'Not checked yet', 'clock'], READY: ['new', 'Checked · ready to import', 'check'], RUNNING: ['wait', 'Part-way · resume it', 'player-pause'],
    PARTIAL: ['late', 'Imported · some need a look', 'alert-circle'], COMPLETED: ['ok', 'Imported', 'check'], UNDONE: ['off', 'Undone', 'arrow-back-up']
  };
  function batchWord(s) { return (BATCH[s] || ['off', String(s || '').toLowerCase()])[1]; }
  function batchStw(s) { var b = BATCH[s] || ['off', String(s || '').toLowerCase()]; return stw(b[0], b[1], b[2]); }
  function rowWord(r) {
    if (r.status === 'APPLIED' && r.error) return ['wait', 'Kept · changed after import'];
    return ({ PENDING: ['new', 'Ready'], APPLIED: ['ok', 'Brought across'], EXISTING: ['ok', 'Linked to someone already here'], ERROR: ['late', 'Needs a look'], UNDONE: ['off', 'Undone'] })[r.status] || ['off', String(r.status || '').toLowerCase()];
  }
  function sourceWord(s) { if (s === 'planning_center') return 'Church Center'; var o = SOURCES.filter(function (x) { return x[0] === s; })[0]; return o ? o[1] : String(s || '').replace(/_/g, ' ').replace(/^\w/, function (c) { return c.toUpperCase(); }); }
  var SOURCES = [['planning_center', 'Church Center (Planning Center)'], ['disciplesoft', 'Disciple Soft'], ['breeze', 'Breeze'], ['elvanto', 'Elvanto'], ['churchsuite', 'ChurchSuite'], ['spreadsheet', 'A spreadsheet'], ['other', 'Another system']];
  var REF = { personId: 'a person', parentId: 'a parent', leaderId: 'a group leader', ownerId: 'a person responsible', campusId: 'a campus', groupId: 'a group', serviceId: 'a service', ministryId: 'a team', scheduleId: 'a roster', roleId: 'a team position' };
  function plainError(msg) {
    var m = /^Missing (\w+):/.exec(String(msg || ''));
    if (m) return 'Points at ' + (REF[m[1]] || 'a record') + ' who is not in the files';
    return String(msg || '').replace('Map the source ID or correct the duplicate.', 'Link it to the person already here, or correct the duplicate.').replace(/source ID/gi, 'record number');
  }
  var FIELD = { externalId: 'Record number (needed to resume and reconcile)', fullName: 'Full name', firstName: 'First name', lastName: 'Surname', email: 'Email', phone: 'Phone', dateOfBirth: 'Date of birth', personId: 'Person\'s number', householdName: 'Household name', householdRole: 'Household role', campusId: 'Campus number', notes: 'Notes', parentId: 'Parent\'s number', name: 'Name', schoolGrade: 'School grade', allergyStatus: 'Allergy status', allergyNotes: 'Allergy notes', medicalNotes: 'Medical notes', leaderId: 'Leader\'s number', description: 'Description', groupId: 'Group number', role: 'Role', date: 'Date', startsAt: 'Starts at', endsAt: 'Ends at', location: 'Where', code: 'Code', ministryId: 'Ministry number', serviceId: 'Service number', title: 'Title', scheduleId: 'Roster number', ownerId: 'Owner\'s number', details: 'Details', dueAt: 'Due', amount: 'Amount', currency: 'Currency', occurredAt: 'Date', url: 'Link' };
  function fieldWord(k) { return FIELD[k] || k.replace(/([A-Z])/g, ' $1').replace(/^\w/, function (c) { return c.toUpperCase(); }); }
  function lookName(entity, id) {
    if (!id) return '';
    var rows = (state && state.detail && state.detail.rows) || [], pk = (state && state.packResult && state.packResult.rows) || [], i;
    for (i = 0; i < rows.length; i++) if (rows[i].entity === entity && rows[i].external_id === String(id)) { var d = rows[i].payload || {}; return d.fullName || d.name || d.title || ''; }
    for (i = 0; i < pk.length; i++) if (pk[i].entity === entity && pk[i].externalId === String(id)) return pk[i].data.fullName || pk[i].data.name || pk[i].data.title || '';
    return '';
  }
  function recordLabel(r) {
    var d = r.payload || {};
    if (r.entity === 'profile') { var who = lookName('person', d.personId); return who ? 'Details for ' + who : (d.householdName ? 'Details in ' + d.householdName : 'One member detail'); }
    if (r.entity === 'group_member') { var pn = lookName('person', d.personId), gn = lookName('group', d.groupId); if (pn || gn) return (pn || 'A member') + (gn ? ' in ' + gn : ''); }
    if (r.entity === 'volunteer_term') { var vp = lookName('person', d.personId), vt = lookName('ministry', d.ministryId), vr = lookName('ministry_role', d.roleId); if (vp || vt) return (vp || 'A member') + (vr ? ' · ' + vr : '') + (vt ? ' on ' + vt : ''); }
    if (r.entity === 'ministry_role') { var rt = lookName('ministry', d.ministryId); return (d.name || 'A position') + (rt ? ' on ' + rt : ''); }
    if (r.entity === 'assignment') { var ap = lookName('person', d.personId), ar = lookName('ministry_role', d.roleId), asch = lookName('schedule', d.scheduleId); if (ap) return ap + (ar ? ' · ' + ar : '') + (asch ? ' · ' + asch : '') + (d.status ? ' · ' + d.status : ''); }
    if (r.entity === 'gift_history' && d.amount != null) return money(d.amount) + (d.fund ? ' · ' + d.fund : '') + (d.donorName ? ' · ' + d.donorName : '');
    return d.fullName || d.name || [d.firstName, d.lastName].filter(Boolean).join(' ') || d.title || d.description || ('One ' + kindOne(r.entity));
  }

  /* ---------- notice + busy ---------- */
  function say(text, alert) { state.notice = { text: text, alert: !!alert }; paintNotice(); }
  function paintNotice() {
    var box = state.host && state.host.querySelector('[data-mig-notice]'); if (!box) return;
    var nt = state.notice;
    box.hidden = !nt || !nt.text;
    box.setAttribute('role', nt && nt.alert ? 'alert' : 'status');
    box.innerHTML = nt ? svg('ob-bell') + '<div><b>' + (nt.alert ? 'Needs a look' : 'Update') + '</b><span>' + esc(nt.text) + '</span></div>' : '';
  }
  function run(key, fn) {
    if (state.busy) return Promise.resolve();
    state.busy = key; paint();
    return Promise.resolve().then(fn).catch(function (e) { say((e && e.message) || 'That did not work. Please try again.', true); })
      .then(function () { state.busy = ''; paint(); });
  }
  function dis(key) { return state.busy ? ' disabled' + (state.busy === key ? ' aria-busy="true"' : '') : ''; }
  function working(key, idle, busyWord) { return state.busy === key ? (busyWord || 'Working…') : idle; }

  /* ---------- data ---------- */
  function loadBatches() {
    return request('/api/admin/migrations').then(function (res) { state.batches = (res && res.batches) || []; state.loadErr = ''; paintPast(); })
      .catch(function (e) { state.loadErr = (e && e.message) || 'Please retry'; paintPast(); });
  }
  function open(id, offset) {
    offset = offset || 0;
    return request('/api/admin/migrations/' + encodeURIComponent(id) + '?offset=' + offset).then(function (data) {
      if (state.sel !== id) { state.lastConflicts = []; }
      state.sel = id; state.detail = data; state.offset = offset; paint();
    });
  }
  function preview(id) {
    return request('/api/admin/migrations/' + encodeURIComponent(id) + '/preview', { method: 'POST' }).then(function (res) {
      state.problems[id] = res.ok ? [] : (res.errors || []);
      return res;
    });
  }
  function uploadRows(id, rows) {
    var chain = Promise.resolve();
    for (var off = 0; off < rows.length; off += 4000) (function (o) {
      chain = chain.then(function () {
        return request('/api/admin/migrations/' + encodeURIComponent(id) + '/rows', { method: 'POST', body: { rows: rows.slice(o, o + 4000) } })
          .then(function () { say(n(Math.min(o + 4000, rows.length)) + ' of ' + n(rows.length) + ' records uploaded.'); });
      });
    })(off);
    return chain;
  }
  function execute(id) {
    function step() {
      return request('/api/admin/migrations/' + encodeURIComponent(id) + '/execute', { method: 'POST', body: {} }).then(function (r) {
        say(n(r.applied) + ' brought across · ' + n(r.pending) + ' still to go · ' + n(r.errors) + ' need a look.');
        if (r.pending > 0 && state.host.isConnected) return step();
        return r;
      });
    }
    return step().then(function (r) { loadHistory(state.hist.offset); return Promise.all([open(id), loadBatches()]).then(function () {
      toast(r.errors ? 'Imported · ' + plural(r.errors, 'record') + ' need a look' : 'Import finished');
    }); });
  }
  function undo(id, retryConflicts) {
    function step(body) {
      return request('/api/admin/migrations/' + encodeURIComponent(id) + '/undo', { method: 'POST', body: body }).then(function (r) {
        say(n(r.undone) + ' removed in this part · ' + n(r.remaining) + ' still in place.');
        if (r.remaining > 0 && r.undone > 0 && state.host.isConnected) return step({});
        return r;
      });
    }
    return step(retryConflicts ? { retryConflicts: true } : {}).then(function (r) {
      state.lastConflicts = r.conflicts || [];
      loadHistory(state.hist.offset);
      return Promise.all([open(id), loadBatches()]).then(function () {
        if (retryConflicts) say(r.conflicts.length ? 'Records with later changes or links are still kept. Checking again never overrides those protections.' : 'Checked again · the rest is undone.', !!r.conflicts.length);
        else say(r.conflicts.length ? (r.conflicts.length === 1 ? '1 record was changed or used after the import, so it was kept.' : n(r.conflicts.length) + ' records were changed or used after the import, so they were kept.') + ' They are marked in the records below.' : 'Undo finished. Everything this move brought in is gone.', !!r.conflicts.length);
      });
    });
  }

  /* ---------- the Church Center pack ---------- */
  // where the church is moving from: it names the move, and sets how dates are read (founder 2026-11-24, Disciple Soft)
  var PACK_SOURCES = [['planning_center', 'Church Center', 'MDY'], ['disciplesoft', 'Disciple Soft', 'DMY'], ['other', 'Another app', 'DMY']];
  function packSourceWord() { var o = PACK_SOURCES.filter(function (x) { return x[0] === state.packSource; })[0]; return o && o[0] !== 'other' ? o[1] : 'Another app'; }
  function fileBase64(file) {
    return new Promise(function (resolve, reject) {
      var reader = new FileReader();
      reader.onerror = function () { reject(new Error(file.name + ' could not be read.')); };
      reader.onload = function () { resolve(String(reader.result || '').replace(/^data:[^,]*,/, '')); };
      reader.readAsDataURL(file);
    });
  }
  function readPack() {
    var files = state.packFiles || [];
    if (!files.length) { state.packResult = null; paint(); return Promise.resolve(); }
    var big = files.filter(function (f) { return f.size > 40 * 1024 * 1024; })[0];
    if (big) return Promise.reject(new Error(big.name + ' is over 40 MB. Export it in parts.'));
    return Promise.all(files.map(function (f) {
      if (!/\.xlsx$/i.test(f.name)) return f.text().then(function (t) { return [{ name: f.name, text: t }]; });
      // an Excel file: the server reads its sheets, each one is then treated as its own file
      return fileBase64(f).then(function (b64) { return request('/api/admin/migrations/read-sheet', { method: 'POST', body: { fileName: f.name, fileBase64: b64 } }); }).then(function (res) {
        var sheets = (res && res.sheets) || [];
        if (!sheets.length) throw new Error(f.name + ' has no rows to read.');
        return sheets.map(function (sh) { return { name: sheets.length > 1 ? f.name + ' · ' + sh.name : f.name, rows: sh.rows }; });
      });
    })).then(function (lists) {
      var list = [].concat.apply([], lists);
      state.packResult = state.mods.pack.convertPack(list, { dateFormat: state.dateFormat, sourceName: packSourceWord() });
      state.packPrepared = false;
      say(n(state.packResult.rows.length) + ' records ready to prepare. Look over step 2, then press Prepare the move.');
    });
  }
  function prepare() {
    var p = state.packResult;
    if (!p || !p.rows.length) return Promise.reject(new Error('Choose the files first.'));
    if (!String(state.name || '').trim()) return Promise.reject(new Error('Name this move first.'));
    var id;
    return request('/api/admin/migrations', { method: 'POST', body: { name: state.name.trim(), source: state.packSource || 'planning_center' } }).then(function (created) {
      id = created.batch.id;
      return uploadRows(id, p.rows);
    }).then(function () { return preview(id); }).then(function (res) {
      state.packPrepared = true;
      return Promise.all([loadBatches(), open(id)]).then(function () {
        say(res.ok ? n(res.rowCount) + ' records checked and ready. Look over the counts, then import. If anything looks wrong, undo is one click.'
          : plural(res.errors.length, 'record points', 'records point') + ' at something that is not in the files. They are listed in step 2.', !res.ok);
        var c = state.host.querySelector('[data-mig-guide]'); if (c && c.scrollIntoView) c.scrollIntoView({ behavior: 'smooth', block: 'start' });
      });
    });
  }

  /* ---------- painting ---------- */
  function paint() { paintMain(); paintPast(); paintNotice(); }

  function stepBox(num, title, done, body) {
    return '<div data-mig-step="' + num + '" style="border-radius:16px;padding:14px;box-shadow:inset 0 0 0 1px var(--line);min-width:0">' +
      '<div class="bi-head"><div class="phase" style="margin-top:0"><b>Step ' + num + '</b><span>' + esc(title) + '</span></div>' + (done ? stw('ok', done, 'check') : '') + '</div>' + body + '</div>';
  }
  function quiet(ill, t, s) { return '<div class="rows"><div class="quiet">' + svg(ill) + '<span><b>' + esc(t) + '</b><small>' + esc(s) + '</small></span></div></div>'; }

  function stepOne() {
    var p = state.packResult, d = state.detail, sel = d && d.batch;
    var body = '<div class="sub" style="margin-top:8px">From Church Center, Disciple Soft or any other app, export CSV or Excel files and choose them all at once: <b>People</b> (with Person ID, household and campus), <b>Groups</b> members, <b>Giving</b> donations, <b>Serving teams</b> (team, position such as Drums or Keys, start date, leader) and <b>Service plans</b> (date, time, the running order, and who served in which position with their answer). People, teams and positions already on Churpay are linked, not added twice.</div>' +
      '<div class="sub" style="margin-top:8px">No ready export? Fill in a blank file:</div><div class="mig-acts"><button type="button" class="btn ghost sm" data-mig-template="people">People</button><button type="button" class="btn ghost sm" data-mig-template="serving">Serving teams</button><button type="button" class="btn ghost sm" data-mig-template="plans">Service plans</button></div>' +
      '<div style="margin-top:12px"><label class="fld"><span>Name this move</span><input data-mig-name maxlength="180" value="' + esc(state.name) + '"></label>' +
      '<label class="fld"><span>Moving from</span><select data-mig-source>' + PACK_SOURCES.map(function (o) { return '<option value="' + o[0] + '"' + (state.packSource === o[0] ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join('') + '</select></label>' +
      '<label class="fld"><span>Dates in the files are written as</span><select data-mig-dates>' +
      [['MDY', 'Month / day / year (Church Center\'s usual)'], ['DMY', 'Day / month / year (most South African apps)'], ['ISO', 'Year-month-day, like 2026-09-27']].map(function (o) { return '<option value="' + o[0] + '"' + (state.dateFormat === o[0] ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join('') + '</select></label>' +
      '<label class="fld"><span>' + (state.packFiles && state.packFiles.length ? 'Choose again to replace the ' + plural(state.packFiles.length, 'file') : 'Your files (CSV or Excel, choose them all)') + '</span><span class="mig-pick"><span class="btn ghost sm">Choose files</span><em>' + esc(state.packFiles && state.packFiles.length ? plural(state.packFiles.length, 'file') : 'No file chosen') + '</em></span><input type="file" multiple accept=".csv,.xlsx,.txt" data-mig-files hidden></label></div>';
    if (p) body += '<div class="rows">' + p.kinds.map(function (k) {
      var pk = PACK_KIND[k.kind];
      return '<div>' + svg(pk ? pk[1] : 'ob-more') + '<span><b>' + esc(k.name) + '</b><small>' + esc((pk ? pk[0] + ' file' : k.pledges ? 'Pledges · not moved yet' : 'Not a file this move reads') + ' · ' + plural(k.rows, 'row')) + '</small></span>' + (pk ? stw('ok', 'Recognised', 'check') : stw('wait', 'Not recognised')) + '</div>';
    }).join('') + '</div>';
    body += '<button type="button" class="btn block ' + (state.packPrepared ? 'ghost' : 'primary') + '" data-mig-prepare' + (p && p.rows.length && !state.packPrepared ? dis('prepare') : ' disabled') + '>' + working('prepare', state.packPrepared ? 'Prepared · see step 2' : 'Prepare the move', 'Preparing…') + '</button>';
    if (sel && sel.status === 'DRAFT') body += '<button type="button" class="btn block ghost" data-mig-manual' + dis('manual') + '><i class="ti ti-file-upload"></i>&nbsp;Add a file and match its columns</button><div class="sub" style="margin-top:6px">For ' + esc(sel.name) + ': any other CSV, or a prepared file of records.</div>';
    else body += '<button type="button" class="btn block ghost" data-mig-new' + dis('new') + '><i class="ti ti-plus"></i>&nbsp;Moving from another system</button>';
    return stepBox(1, 'Upload your export', state.packPrepared || (sel && sel.status !== 'DRAFT') ? 'Done' : '', body);
  }

  function countsByKind(counts) {
    var by = {}, orderKeys = [];
    (counts || []).forEach(function (c) { if (!by[c.entity]) { by[c.entity] = {}; orderKeys.push(c.entity); } by[c.entity][c.status] = (by[c.entity][c.status] || 0) + c.count; });
    var rank = Object.keys(KIND);
    orderKeys.sort(function (a, b) { return rank.indexOf(a) - rank.indexOf(b); });
    return orderKeys.map(function (e) { var s = by[e]; var t = 0; Object.keys(s).forEach(function (k) { t += s[k]; }); return { entity: e, s: s, total: t }; });
  }
  function stepTwo() {
    var p = state.packResult, d = state.detail;
    var body;
    if (p && !state.packPrepared) {
      var s = p.summary;
      var items = [['People', s.person, 'ob-people', 'person', 'people'], ['Households', s.households, 'ob-house', 'household'], ['Children with a pickup adult', s.child, 'ob-child', 'child', 'children'], ['Campuses', s.campus, 'ob-church', 'campus', 'campuses'], ['Groups', s.group, 'ob-people', 'group'], ['Group memberships', s.group_member, 'ob-people', 'membership'], ['Serving teams', s.ministry, 'ob-people', 'team'], ['Team positions', s.ministry_role, 'ob-drumkit', 'position'], ['Team members', s.volunteer_term, 'ob-shirt', 'team member'], ['Services', s.service, 'ob-church', 'service'], ['Service plans', s.service_plan, 'ob-cal', 'plan'], ['Rosters', s.schedule, 'ob-cal', 'roster'], ['Roster slots', s.assignment, 'ob-cal', 'roster slot'], ['Giving history', s.gift_history, 'ob-coins', 'gift']];
      body = '<div class="sub" style="margin-top:8px">From your files. Nothing has come across yet.</div><div class="rows">' + items.filter(function (i) { return i[1]; }).map(function (i) {
        var extra = i[0] === 'Giving history' ? (s.giftTotal ? money(s.giftTotal) + ' in total · ' : '') + 'kept as history, not in the books' : i[0] === 'Service plans' ? plural(s.planItems || 0, 'running-order item') + ' · arrive as drafts to review' : i[0] === 'Services' ? 'Arrive as drafts to review before publishing' : i[0] === 'Team members' ? 'With their position and the date they started' : 'Ready to prepare';
        return '<div>' + svg(i[2]) + '<span><b>' + esc(i[0]) + '</b><small>' + esc(extra) + '</small></span><b style="font-weight:500">' + n(i[1]) + '</b></div>';
      }).join('') + '</div>';
      if (!p.rows.length) body += quiet('ob-more', 'Nothing could be read', 'None of the files looked like a People, Groups, Giving, Serving teams or Service plans file.');
      body += warnings(p.warnings);
    } else if (d) {
      var groups = countsByKind(d.counts);
      var problems = state.problems[state.sel] || [];
      body = '<div class="rows">' + (groups.length ? groups.map(function (g) {
        var s = g.s, done = (s.APPLIED || 0) + (s.EXISTING || 0), bits = [];
        if (s.PENDING) bits.push(n(s.PENDING) + ' ready');
        if (s.APPLIED) bits.push(n(s.APPLIED) + ' brought across');
        if (s.EXISTING) bits.push(n(s.EXISTING) + ' linked to people already here');
        if (s.ERROR) bits.push(n(s.ERROR) + ' need a look');
        if (s.UNDONE) bits.push(n(s.UNDONE) + ' undone');
        var word = s.ERROR ? stw('late', n(s.ERROR) + ' need a look') : done && done === g.total ? stw('ok', 'All across', 'check') : s.UNDONE === g.total ? stw('off', 'Undone') : s.PENDING ? stw('new', 'Ready') : stw('off', s.UNDONE ? 'Partly undone' : 'Part-way');
        return '<div>' + svg(kindIllo(g.entity)) + '<span><b>' + esc(kindName(g.entity)) + ' · ' + n(g.total) + '</b><small>' + esc(bits.join(' · ')) + '</small></span>' + word + '</div>';
      }).join('') : '<div class="quiet">' + svg('ob-more') + '<span><b>No records yet</b><small>Add a file in step 1</small></span></div>') + '</div>';
      if (problems.length) {
        body += '<div class="sub" style="margin-top:12px;color:var(--ink)"><b>' + plural(problems.length, 'record needs', 'records need') + ' a look before importing</b></div><div class="rows">' + problems.slice(0, 20).map(function (x) {
          return '<div>' + svg(kindIllo(x.entity)) + '<span><b>' + esc(nameFor(x.entity, x.externalId)) + '</b><small>' + esc(plainError(x.error)) + '</small></span>' + stw('late', 'Needs a look') + '</div>';
        }).join('') + (problems.length > 20 ? '<div class="quiet">' + svg('ob-more') + '<span><b>…and ' + n(problems.length - 20) + ' more</b><small>Download the full list from the records below</small></span></div>' : '') + '</div>';
      }
      var st = d.batch.status;
      body += '<button type="button" class="btn block' + (st === 'DRAFT' ? ' primary' : ' ghost') + '" data-mig-check' + dis('check') + '>' + working('check', st === 'DRAFT' ? 'Check it' : 'Check again', 'Checking…') + '</button>';
      if (['READY', 'PARTIAL', 'COMPLETED'].indexOf(st) >= 0) body += '<button type="button" class="btn block ghost" data-mig-reopen' + dis('reopen') + '>' + working('reopen', 'Correct the files') + '</button>';
      body += '<div class="sub" style="margin-top:8px">The check makes sure every record\'s links are in the files. The import also checks each field, duplicates and permissions, so a few may still need a look afterwards. New services and rosters come in as drafts to review before they are published.</div>';
    } else {
      body = quiet('ob-statement', 'Nothing to check yet', 'Upload your export in step 1, or open a past move below.');
    }
    var d2 = d && d.batch && ['READY', 'RUNNING', 'PARTIAL', 'COMPLETED'].indexOf(d.batch.status) >= 0 && !(p && !state.packPrepared);
    return stepBox(2, 'Check what will come across', d2 ? 'Checked' : '', body);
  }
  function warnings(list) {
    if (!list || !list.length) return '';
    return '<details style="margin-top:10px"><summary class="sub" style="cursor:pointer;color:var(--ink)">' + plural(list.length, 'note') + ' to read before you import</summary><div class="rows">' +
      list.slice(0, 60).map(function (w) { return '<div>' + svg('ob-bell') + '<span><small style="color:var(--ink)">' + esc(w.replace(/Use the mapped upload below for it\./, 'Add it with Add a file and match its columns.').replace(/source ID/gi, 'record number')) + '</small></span><span></span></div>'; }).join('') +
      (list.length > 60 ? '<div class="quiet">' + svg('ob-more') + '<span><b>…and ' + n(list.length - 60) + ' more</b><small></small></span></div>' : '') + '</div></details>';
  }
  function nameFor(entity, externalId) {
    var p = state.packResult, rows = (p && p.rows) || [];
    for (var i = 0; i < rows.length; i++) if (rows[i].entity === entity && rows[i].externalId === externalId) return recordLabel({ entity: entity, payload: rows[i].data });
    var dr = (state.detail && state.detail.rows) || [];
    for (var j = 0; j < dr.length; j++) if (dr[j].entity === entity && dr[j].external_id === externalId) return recordLabel(dr[j]);
    return 'One ' + kindOne(entity);
  }
  function stepThree() {
    var d = state.detail, b = d && d.batch, body;
    if (!b || (state.packResult && !state.packPrepared)) body = quiet('ob-house', 'Check first', 'Import opens once step 2 finds nothing missing.');
    else if (b.status === 'DRAFT') body = quiet('ob-house', 'Check first', 'Import opens once step 2 finds nothing missing.');
    else if (b.status === 'UNDONE') body = quiet('ob-house', 'This move was undone', 'Start a new move to try again.');
    else {
      var groups = countsByKind(d.counts), tot = 0, done = 0, pend = 0, errs = 0;
      groups.forEach(function (g) { tot += g.total; done += (g.s.APPLIED || 0) + (g.s.EXISTING || 0); pend += g.s.PENDING || 0; errs += g.s.ERROR || 0; });
      body = '<div class="rows"><div>' + svg('ob-house') + '<span><b>' + n(done) + ' of ' + n(tot) + ' brought across</b><small>' + esc([pend ? n(pend) + ' still to go' : '', errs ? n(errs) + ' need a look' : '', !pend && !errs ? 'Nothing left to do' : ''].filter(Boolean).join(' · ')) + '</small></span>' + batchStw(b.status) + '</div></div>';
      body += '<button type="button" class="btn primary block" data-mig-run' + dis('run') + '>' + working('run', b.status === 'READY' ? 'Import now' : 'Carry on importing', 'Importing…') + '</button>';
      if (errs) body += '<button type="button" class="btn block ghost" data-mig-retry' + dis('retry') + '>' + working('retry', 'Try the ones that need a look again') + '</button><div class="sub" style="margin-top:6px">Fix them first: link a person below, or correct the files.</div>';
      body += '<div class="sub" style="margin-top:12px"><b style="color:var(--ink);font-weight:500">Reconcile before you switch over.</b> Compare the counts in step 2 with Church Center. Giving, event, document and attendance history is kept as searchable history: it does not charge a donor, create an active booking or post to the books. Settle opening balances and future bookings before you switch over.</div>';
      body += '<button type="button" class="btn block ghost" data-mig-undo' + dis('undo') + '><i class="ti ti-arrow-back-up"></i>&nbsp;' + working('undo', 'Undo this move', 'Undoing…') + '</button>' +
        '<div class="sub" style="margin-top:6px">Only records nobody has changed since the import are removed. People who were already on Churpay, and anything edited later, stay.</div>';
      var kept = (d.rows || []).some(function (r) { return r.status === 'APPLIED' && r.error; }) || (state.lastConflicts || []).length;
      if (kept) body += '<button type="button" class="btn block ghost" data-mig-recheck' + dis('recheck') + '>' + working('recheck', 'Check the kept records again') + '</button>';
    }
    return stepBox(3, 'Import', b && b.status === 'COMPLETED' ? 'Imported' : '', body);
  }

  function paintMain() {
    var box = state.host && state.host.querySelector('[data-mig-main]'); if (!box) return;
    var d = state.detail, b = d && d.batch;
    var guide = '<section class="card sunset" data-mig-guide><h3>Move your church to Churpay</h3><div class="sub">' +
      (b ? 'Working on ' + esc(b.name) + ' · ' + esc(batchWord(b.status)) : 'Three steps. Check everything before it comes in, and undo it in one click if it looks wrong.') + '</div>' +
      (b ? '<div class="ic"><span class="ic-go" data-mig-close title="Start a new move"><i class="ti ti-plus"></i><em class="ic-t">Start a move</em></span></div>' : '') +
      '<div class="note-row" data-mig-notice hidden style="margin-top:12px"></div>' +
      '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,280px),1fr));gap:12px;margin-top:14px;align-items:start">' + stepOne() + stepTwo() + stepThree() + '</div>' +
      '<div class="sub" style="margin-top:12px">Try it with a copy of the export first. Each record keeps its number from the old system, so a move can be resumed and reconciled. New services and rosters start as drafts. Giving, attendance, booking and document history is kept apart, for statements and reconciliation, before you switch over.</div></section>';
    box.innerHTML = guide + (d ? recordsCard() : '');
  }

  function recordsCard() {
    var d = state.detail, rows = d.rows || [], off = state.offset || 0;
    var list = rows.length ? rows.map(function (r) {
      var w = rowWord(r);
      var meta = [kindName(r.entity), w[1], r.error ? plainError(r.error) : ''].filter(Boolean).join(' · ');
      var act = r.entity === 'person' && r.status === 'ERROR' ? '<span class="row-acts"><button type="button" data-mig-link="' + esc(r.external_id) + '">Link to someone here</button></span>' : stw(w[0], w[1]);
      return '<div>' + svg(kindIllo(r.entity)) + '<span><b>' + esc(recordLabel(r)) + '</b><small>' + esc(meta) + '</small></span>' + act + '</div>';
    }).join('') : '<div class="quiet">' + svg('ob-more') + '<span><b>' + (off ? 'No more records' : 'No records yet') + '</b><small>' + (off ? 'Go back a page' : 'Add a file in step 1') + '</small></span></div>';
    return '<section class="card sunset" style="margin-top:14px"><h3>Records in ' + esc(d.batch.name) + '</h3><div class="sub">' +
      esc(rows.length ? 'Showing ' + n(off + 1) + '–' + n(off + rows.length) + ' · in the order they were uploaded' : 'Nothing on this page') + '</div>' +
      '<div class="ic"><span class="ic-go" data-mig-map title="Link someone from the old system to a person already here"><i class="ti ti-link"></i><em class="ic-t">Link a person</em></span>' +
      '<span class="ic-go" data-mig-report title="Download every record with its result"><i class="ti ti-download"></i><em class="ic-t">' + (state.busy === 'report' ? 'Preparing…' : 'Download list') + '</em></span></div>' +
      '<div class="rows">' + list + '</div>' +
      '<div class="plan-foot"><button type="button" class="chip" data-mig-page="-1"' + (off === 0 || state.busy ? ' disabled' : '') + '><i class="ti ti-chevron-left"></i> Previous 100</button>' +
      '<button type="button" class="chip" data-mig-page="1"' + (rows.length < 100 || state.busy ? ' disabled' : '') + '>Next 100 <i class="ti ti-chevron-right"></i></button></div></section>';
  }

  function paintPast() {
    var box = state.host && state.host.querySelector('[data-mig-past]'); if (!box) return;
    var list = state.batches;
    var rows;
    if (list === null) rows = '<div class="rows skel"><div></div><div></div></div>';
    else if (state.loadErr) rows = quiet('ob-house', 'Could not load past moves', state.loadErr);
    else if (!list.length) rows = quiet('ob-house', 'No moves yet', 'Your first move shows here once you prepare it.');
    else rows = '<div class="rows">' + list.map(function (b) {
      var bits = [batchWord(b.status), when(b.created_at), sourceWord(b.source), plural(b.row_count, 'record'), n(b.applied_count) + ' brought across'];
      if (b.error_count) bits.push(n(b.error_count) + ' need a look');
      var acts = [['Open', 'open', 'primary']];
      if (['READY', 'RUNNING', 'PARTIAL'].indexOf(b.status) >= 0) acts.push([b.status === 'READY' ? 'Import' : 'Resume', 'resume', 'primary']);
      if (b.applied_count > 0 && b.status !== 'UNDONE' && b.status !== 'DRAFT') acts.push(['Undo', 'undo', 'danger']);
      var on = state.sel === b.id;
      return '<div' + (on ? ' style="box-shadow:inset 0 0 0 1.5px var(--teal-deep)"' : '') + '>' + svg(b.source === 'planning_center' || b.source === 'disciplesoft' ? 'ob-house' : 'ob-statement') + '<span><b>' + esc(b.name) + (on ? ' · open above' : '') + '</b><small>' + esc(bits.join(' · ')) + '</small></span>' +
        '<span class="row-acts">' + acts.map(function (a) { return '<button type="button" class="' + a[2] + '" data-mig-past="' + a[1] + '" data-id="' + esc(b.id) + '"' + (state.busy ? ' disabled' : '') + '>' + a[0] + '</button>'; }).join('') + '</span></div>';
    }).join('') + '</div>';
    box.innerHTML = '<h3>Past moves</h3><div class="sub">Every move this church has started, newest first</div>' + rows;
  }

  /* ---------- imported history (search as you type) ---------- */
  function loadHistory(offset) {
    var h = state.hist; h.offset = offset || 0; h.loading = true; paintHist();
    var q = h.q;
    return request('/api/admin/migrations/history/search?search=' + encodeURIComponent(q) + '&offset=' + h.offset).then(function (res) {
      if (q !== state.hist.q) return; h.data = res; h.loading = false; h.err = ''; paintHist();
    }).catch(function (e) { h.loading = false; h.err = (e && e.message) || 'Please retry'; paintHist(); });
  }
  function paintHist() {
    var box = state.host && state.host.querySelector('[data-mig-hist]'); if (!box) return;
    var h = state.hist, d = h.data;
    if (h.err) { box.innerHTML = quiet('ob-coins', 'Could not search the history', h.err); return; }
    if (!d) { box.innerHTML = '<div class="rows skel"><div></div><div></div></div>'; return; }
    var list = d.history || [], count = (d.meta && d.meta.count) || 0;
    var rows = list.length ? '<div class="rows"' + (h.loading ? ' style="opacity:.6"' : '') + '>' + list.map(function (x) {
      var meta = [x.full_name || 'Not linked to a person', x.occurred_at ? dateWord(x.occurred_at, true) : 'No date given', kindName(x.entity)].join(' · ');
      return '<div>' + svg(kindIllo(x.entity)) + '<span><b>' + esc(x.description || ('One ' + kindOne(x.entity))) + '</b><small>' + esc(meta) + '</small></span>' +
        (x.amount == null ? '<span></span>' : '<b style="font-weight:500;font-size:13px;white-space:nowrap">' + esc((x.currency && x.currency !== 'ZAR' ? x.currency + ' ' + Number(x.amount).toFixed(2) : money(x.amount))) + '</b>') + '</div>';
    }).join('') + '</div>' : quiet('ob-coins', h.q ? 'Nothing matches' : 'No imported history yet', h.q ? 'Try a name, a fund or a reference' : 'Giving and attendance history appears here after an import.');
    box.innerHTML = '<div class="sub" style="margin-top:10px">' + esc(plural(count, 'matching record')) + '</div>' + rows +
      (count > 100 ? '<div class="plan-foot"><button type="button" class="chip" data-mig-hpage="-1"' + (h.offset === 0 ? ' disabled' : '') + '><i class="ti ti-chevron-left"></i> Previous 100</button><button type="button" class="chip" data-mig-hpage="1"' + (h.offset + list.length >= count ? ' disabled' : '') + '>Next 100 <i class="ti ti-chevron-right"></i></button></div>' : '');
  }

  /* ---------- modals (outside clicks keep the form; ×, Close and Esc close it) ---------- */
  function closeModal() { var m = document.getElementById('betaMigrationModal'); if (m) m.remove(); document.removeEventListener('keydown', escClose); }
  function escClose(e) { if (e.key === 'Escape') closeModal(); }
  function modal(title, lead, inner, foot) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaMigrationModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(lead) + '</span></div><i class="ti ti-x" data-mig-x title="Close"></i></div>' + inner +
      '<div class="mf"><button type="button" class="btn ghost sm" data-mig-x>Close</button>' + foot + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-mig-x]')) closeModal(); });
    document.addEventListener('keydown', escClose);
    return wrap;
  }

  function openNewDraft() {
    var wrap = modal('Move from another system', 'Starts an empty move. You add its files next and match their columns.',
      '<label class="fld"><span>Name this move</span><input name="name" required maxlength="180" value="' + esc('Move · ' + todayWord()) + '"></label>' +
      '<label class="fld"><span>Moving from</span><select name="source">' + SOURCES.map(function (s) { return '<option value="' + s[0] + '">' + esc(s[1]) + '</option>'; }).join('') + '</select></label>' +
      '<label class="fld" data-mig-other hidden><span>Name of the system</span><input name="other" maxlength="60" placeholder="ChurchTrac, Excel, …"></label>',
      '<button type="submit" class="btn sm">Start the move</button>');
    var form = wrap.querySelector('form');
    form.elements.source.addEventListener('change', function () { wrap.querySelector('[data-mig-other]').hidden = form.elements.source.value !== 'other'; });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = form.elements, src = f.source.value;
      if (src === 'other') src = String(f.other.value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '') || 'other';
      var btn = form.querySelector('button[type="submit"]'); btn.disabled = true;
      request('/api/admin/migrations', { method: 'POST', body: { name: f.name.value, source: src } }).then(function (res) {
        closeModal(); state.packResult = null; state.packFiles = []; state.packPrepared = false;
        return Promise.all([loadBatches(), open(res.batch.id)]).then(function () { say('Move started. Add its files with Add a file and match its columns.'); openManual(); });
      }).catch(function (err) { btn.disabled = false; toast((err && err.message) || 'Could not start the move'); });
    });
    form.elements.name.focus();
  }

  function openManual() {
    var b = state.detail && state.detail.batch; if (!b || b.status !== 'DRAFT') return;
    var fmt = state.mods.format, entities = Object.keys(fmt.importFields);
    var parsed = null, rows = null;
    var wrap = modal('Add a file to ' + b.name, 'A CSV from any system, or a prepared JSON file of records.',
      '<label class="fld"><span>File (CSV or prepared JSON)</span><span class="mig-pick"><span class="btn ghost sm">Choose file</span><em data-mig-picked>No file chosen</em></span><input type="file" name="file" accept=".csv,.json" hidden></label>' +
      '<label class="fld half"><span>What the CSV holds</span><select name="entity">' + entities.map(function (x) { return '<option value="' + x + '">' + esc(kindName(x)) + '</option>'; }).join('') + '</select></label>' +
      '<label class="fld half"><span>Dates are written as</span><select name="dates"><option value="ISO">Year-month-day</option><option value="MDY">Month / day / year</option><option value="DMY">Day / month / year</option></select></label>' +
      '<div class="sub" data-mig-mapnote style="margin:4px 0 8px">Choose a file to match its columns.</div><div data-mig-mapping></div>',
      '<button type="submit" class="btn sm">Upload the records</button>');
    var form = wrap.querySelector('form'), mapBox = wrap.querySelector('[data-mig-mapping]'), note = wrap.querySelector('[data-mig-mapnote]');
    function map() {
      if (!parsed) return;
      var ent = form.elements.entity.value, sug = fmt.suggestMapping(parsed.headers, ent);
      mapBox.innerHTML = ['externalId'].concat(fmt.importFields[ent]).map(function (key) {
        return '<label class="fld half"><span>' + esc(fieldWord(key)) + '</span><select data-map="' + key + '"><option value="">Not in this file</option>' +
          parsed.headers.map(function (h) { return '<option value="' + esc(h) + '"' + (sug[key] === h ? ' selected' : '') + '>' + esc(h) + '</option>'; }).join('') + '</select></label>';
      }).join('');
    }
    form.elements.entity.addEventListener('change', map);
    form.elements.file.addEventListener('change', function () {
      var file = form.elements.file.files[0]; var picked = form.querySelector('[data-mig-picked]'); if (picked) picked.textContent = file ? file.name : 'No file chosen'; if (!file) return;
      if (file.size > 20 * 1024 * 1024) { note.textContent = 'Split files larger than 20 MB into smaller exports.'; return; }
      file.text().then(function (text) {
        if (/\.json$/i.test(file.name)) {
          var data = JSON.parse(text); rows = Array.isArray(data) ? data : data.rows;
          if (!Array.isArray(rows)) throw new Error('A prepared file needs a list of records.');
          parsed = null; mapBox.innerHTML = ''; note.textContent = plural(rows.length, 'prepared record') + ' ready to upload.';
        } else {
          parsed = fmt.parseCsv(text); rows = null; map();
          note.textContent = plural(parsed.rows.length, 'row') + ' in the file. Check which column holds what, then upload.';
        }
      }).catch(function (e) { parsed = null; rows = null; mapBox.innerHTML = ''; note.textContent = (e && e.message) || 'Could not read that file.'; });
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var btn = form.querySelector('button[type="submit"]');
      var list;
      try {
        var mapping = {}; mapBox.querySelectorAll('[data-map]').forEach(function (s) { mapping[s.getAttribute('data-map')] = s.value; });
        list = parsed ? fmt.convertCsv(parsed, { entity: form.elements.entity.value, mapping: mapping, dateFormat: form.elements.dates.value }) : rows;
        if (!list || !list.length) throw new Error('Choose a CSV or JSON file first.');
      } catch (err) { note.textContent = plainError(err.message); return; }
      btn.disabled = true; btn.textContent = 'Uploading…';
      uploadRows(b.id, list).then(function () {
        closeModal(); toast(plural(list.length, 'record') + ' added');
        return Promise.all([open(b.id), loadBatches()]).then(function () { say(plural(list.length, 'record') + ' added to ' + b.name + '. Add more files, or check it in step 2.'); });
      }).catch(function (err) { btn.disabled = false; btn.textContent = 'Upload the records'; note.textContent = (err && err.message) || 'Could not upload'; });
    });
  }

  function openMap(externalId) {
    var b = state.detail && state.detail.batch; if (!b) return;
    var chosen = '', timer = 0;
    var who = externalId ? nameFor('person', externalId) : '';
    var wrap = modal('Link to someone already here', who && who.indexOf('One ') !== 0 ? who + ' is already on Churpay? Link them so they are not added twice.' : 'When a person from the old system is already on Churpay, link them so they are not added twice.',
      '<label class="fld"><span>Their number in the old system (Person ID)</span><input name="external" required maxlength="180" value="' + esc(externalId || '') + '"></label>' +
      '<label class="fld"><span>Find the person on Churpay</span><input name="search" placeholder="Type a name, email or phone" autocomplete="off"></label>' +
      '<div class="rows" data-mig-people style="margin-top:4px"></div>',
      '<button type="submit" class="btn sm" disabled>Link them</button>');
    var form = wrap.querySelector('form'), list = wrap.querySelector('[data-mig-people]'), btn = form.querySelector('button[type="submit"]');
    function find() {
      var q = form.elements.search.value.trim();
      if (!q) { list.innerHTML = ''; return; }
      request('/api/admin/church-life/member-profiles?limit=50&search=' + encodeURIComponent(q)).then(function (res) {
        if (q !== form.elements.search.value.trim()) return;
        var people = (res && res.profiles) || [];
        list.innerHTML = people.length ? people.map(function (p) {
          var on = chosen === p.memberPk;
          return '<div data-pick="' + esc(p.memberPk) + '" style="cursor:pointer' + (on ? ';box-shadow:inset 0 0 0 1.5px var(--teal-deep)' : '') + '">' + svg('ob-profile') + '<span><b>' + esc(p.fullName) + '</b><small>' + esc([p.email, p.phone].filter(Boolean).join(' · ') || 'No contact details') + '</small></span>' + (on ? stw('ok', 'Chosen', 'check') : stw('off', 'Choose')) + '</div>';
        }).join('') : '<div class="quiet">' + svg('ob-people') + '<span><b>Nobody matches</b><small>Try another spelling</small></span></div>';
      }).catch(function (e) { list.innerHTML = '<div class="quiet">' + svg('ob-people') + '<span><b>Could not search</b><small>' + esc(e.message) + '</small></span></div>'; });
    }
    form.elements.search.addEventListener('input', function () { window.clearTimeout(timer); timer = window.setTimeout(find, 300); });
    list.addEventListener('click', function (e) { var r = e.target.closest('[data-pick]'); if (!r) return; chosen = r.getAttribute('data-pick'); btn.disabled = false; find(); });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); if (!chosen) return;
      btn.disabled = true;
      request('/api/admin/migrations/' + encodeURIComponent(b.id) + '/map-person', { method: 'POST', body: { externalId: form.elements.external.value, memberPk: chosen } }).then(function () {
        closeModal(); toast('Linked'); say('Linked. Now press Try the ones that need a look again in step 3.');
      }).catch(function (err) { btn.disabled = false; toast((err && err.message) || 'Could not link'); });
    });
    (externalId ? form.elements.search : form.elements.external).focus();
  }

  function downloadReport() {
    var id = state.sel, all = [];
    function page(off) {
      return request('/api/admin/migrations/' + encodeURIComponent(id) + '?offset=' + off).then(function (part) {
        all.push.apply(all, part.rows || []);
        if ((part.rows || []).length === 100) return page(off + 100);
      });
    }
    return page(0).then(function () {
      var blob = new Blob([state.mods.format.reportCsv(all)], { type: 'text/csv' }), url = URL.createObjectURL(blob), a = document.createElement('a');
      a.href = url; a.download = 'churpay-migration-results.csv'; document.body.appendChild(a); a.click(); a.remove();
      window.setTimeout(function () { URL.revokeObjectURL(url); }, 1000);
      say('The full list of records and their results is downloaded.');
    });
  }

  function confirmUndo(name) { return window.confirm('Undo "' + name + '"?\n\nEverything this move brought in is removed, except records someone changed or used since the import, and people who were already on Churpay. You can import again afterwards.'); }

  /* ---------- events ---------- */
  function bind(host) {
    if (host.__migBound) return; host.__migBound = true;
    host.addEventListener('click', function (e) {
      var t = e.target, b;
      if ((b = t.closest('[data-mig-template]'))) { e.preventDefault(); downloadTemplate(b.getAttribute('data-mig-template')); return; }
      if (t.closest('[data-mig-prepare]')) { run('prepare', prepare); return; }
      if (t.closest('[data-mig-new]')) { openNewDraft(); return; }
      if (t.closest('[data-mig-manual]')) { openManual(); return; }
      if (t.closest('[data-mig-close]')) { state.sel = null; state.detail = null; state.packResult = null; state.packFiles = []; state.packPrepared = false; state.name = 'Move · ' + todayWord(); state.notice = null; paint(); return; }
      if (t.closest('[data-mig-check]')) {
        run('check', function () { return preview(state.sel).then(function (res) { return Promise.all([open(state.sel, state.offset), loadBatches()]).then(function () {
          say(res.ok ? n(res.rowCount) + ' records checked and ready. Look over the counts, then import.' : plural(res.errors.length, 'record points', 'records point') + ' at something that is not in the files. They are listed in step 2.', !res.ok);
        }); }); });
        return;
      }
      if (t.closest('[data-mig-reopen]')) { run('reopen', function () { return request('/api/admin/migrations/' + encodeURIComponent(state.sel) + '/reopen', { method: 'POST' }).then(function () { return Promise.all([open(state.sel), loadBatches()]); }).then(function () { say('Add the corrected files in step 1. Records already brought across are kept.'); }); }); return; }
      if (t.closest('[data-mig-run]')) { var id = state.sel; run('run', function () { return execute(id); }); return; }
      if (t.closest('[data-mig-retry]')) { run('retry', function () { return request('/api/admin/migrations/' + encodeURIComponent(state.sel) + '/execute', { method: 'POST', body: { retryErrors: true } }).then(function (r) { say(n(r.applied) + ' brought across · ' + n(r.pending) + ' still to go · ' + n(r.errors) + ' need a look.', !!r.errors); loadHistory(state.hist.offset); return Promise.all([open(state.sel), loadBatches()]); }); }); return; }
      if (t.closest('[data-mig-undo]')) { if (!confirmUndo(state.detail.batch.name)) return; var uid = state.sel; run('undo', function () { return undo(uid, false); }); return; }
      if (t.closest('[data-mig-recheck]')) { var rid = state.sel; run('recheck', function () { return undo(rid, true); }); return; }
      if (t.closest('[data-mig-map]')) { openMap(''); return; }
      if ((b = t.closest('[data-mig-link]'))) { openMap(b.getAttribute('data-mig-link')); return; }
      if (t.closest('[data-mig-report]')) { run('report', downloadReport); return; }
      if ((b = t.closest('[data-mig-page]'))) { var off = Math.max(0, (state.offset || 0) + 100 * Number(b.getAttribute('data-mig-page'))); run('page', function () { return open(state.sel, off); }); return; }
      if ((b = t.closest('[data-mig-hpage]'))) { loadHistory(Math.max(0, state.hist.offset + 100 * Number(b.getAttribute('data-mig-hpage')))); return; }
      if ((b = t.closest('[data-mig-past]'))) {
        var act = b.getAttribute('data-mig-past'), bid = b.getAttribute('data-id');
        var batch = (state.batches || []).filter(function (x) { return x.id === bid; })[0] || {};
        if (act === 'undo' && !confirmUndo(batch.name || 'this move')) return;
        state.packResult = null; state.packFiles = []; state.packPrepared = false; state.notice = null;
        run(act === 'open' ? 'open' : act, function () {
          return open(bid).then(function () {
            if (act === 'resume') return execute(bid);
            if (act === 'undo') return undo(bid, false);
          }).then(function () { var c = state.host.querySelector('[data-mig-guide]'); if (c && c.scrollIntoView) c.scrollIntoView({ behavior: 'smooth', block: 'start' }); });
        });
      }
    });
    host.addEventListener('change', function (e) {
      var t = e.target;
      if (t.matches('[data-mig-files]')) { state.packFiles = Array.from(t.files || []); run('read', readPack); return; }
      if (t.matches('[data-mig-source]')) {
        state.packSource = t.value;
        var chosen = PACK_SOURCES.filter(function (x) { return x[0] === t.value; })[0];
        if (chosen) state.dateFormat = chosen[2];
        if (state.packFiles && state.packFiles.length) run('read', readPack); else paint();
        return;
      }
      if (t.matches('[data-mig-dates]')) { state.dateFormat = t.value; if (state.packFiles && state.packFiles.length) run('read', readPack); }
    });
    host.addEventListener('input', function (e) {
      var t = e.target;
      if (t.matches('[data-mig-name]')) { state.name = t.value; return; }
      if (t.matches('[data-mig-hsearch]')) { window.clearTimeout(state.hist.timer); state.hist.timer = window.setTimeout(function () { state.hist.q = t.value.trim(); loadHistory(0); }, 300); }
    });
  }

  function render(host, ctx) {
    state = {
      host: host, ctx: ctx || {}, mods: null, batches: null, loadErr: '', sel: null, detail: null, offset: 0,
      packFiles: [], packResult: null, packPrepared: false, name: 'Move · ' + todayWord(), dateFormat: 'MDY', packSource: 'planning_center',
      problems: {}, notice: null, busy: '', lastConflicts: [], hist: { q: '', offset: 0, data: null, loading: false, err: '', timer: 0 }
    };
    host.innerHTML = '<div class="sunset-overview plans migration"><div data-mig-main><div class="rows skel"><div></div><div></div><div></div></div></div>' +
      '<div class="nv-grid hy2" style="grid-template-columns:repeat(auto-fit,minmax(min(100%,420px),1fr));align-items:start">' +
      '<section class="card sunset" data-mig-past></section>' +
      '<section class="card sunset"><h3>Imported history</h3><div class="sub">Giving, attendance, booking and document history from the old system. Kept for statements and reconciliation: it does not create ledger entries, charge anyone or make active bookings.</div>' +
      '<label class="fld" style="margin:12px 0 0"><span>Search by person, description or old reference</span><input data-mig-hsearch type="search" autocomplete="off" placeholder="Type to search"></label><div data-mig-hist></div></section></div></div>';
    bind(host);
    paintPast(); paintHist();
    Promise.all([import('/admin/import-format.mjs?v=20260929srv'), import('/admin/church-center-pack.mjs?v=20261124ds2')]).then(function (m) {
      state.mods = { format: m[0], pack: m[1] };
      paint();
    }).catch(function (e) { host.querySelector('[data-mig-main]').innerHTML = quiet('ob-house', 'Could not load the move tools', (e && e.message) || 'Please reload the page'); });
    loadBatches(); loadHistory(0);
  }
  window.ChurpaySunsetMigration = { render: render };
})();
