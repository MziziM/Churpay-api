/* beta-diary.js — Church Life › Services › Pastor diaries, in the lock language (cards, rows with illustrations,
   status words, the calendar's modal). Each pastor's engagements, Public (members see them in the app) or Private
   (the pastor, the secretary and admins). A pastor sees their own diary; the secretary and admins see every one.
   API: /api/admin/church-life/pastor-diary (src/pastor-diary.js). */
(function () {
  var state = { host: null, ctx: null, weekStart: null, pastor: '', data: null, loading: false, error: '' };
  var DAY = 86400000;

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text, icon) { return '<em class="stw ' + kind + '">' + (icon ? '<i class="ti ti-' + icon + '"></i> ' : '') + esc(text) + '</em>'; }
  function iso(d) { return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function parse(s) { return new Date(String(s).slice(0, 10) + 'T00:00:00'); }
  function monday(d) { var x = new Date(d.getFullYear(), d.getMonth(), d.getDate()); var wd = (x.getDay() + 6) % 7; x.setDate(x.getDate() - wd); return x; }
  function addDays(d, n) { var x = new Date(d.getTime()); x.setDate(x.getDate() + n); return x; }
  function dayWord(s) { return parse(s).toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function shortDay(d) { return d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function firstName(n) { return String(n || '').trim().split(/\s+/)[0] || ''; }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function request(path, opts) { return state.ctx.request(path, opts); }

  // An engagement's illustration from its words, from the portal sprite the calendar uses.
  function illo(e) {
    var t = String(e.title || '').toLowerCase();
    if (/hospital|sick|clinic|visit/.test(t)) return 'ob-medical';
    if (/wedding|marriage|anniversary/.test(t)) return 'ob-gift';
    if (/funeral|memorial|burial/.test(t)) return 'ob-pray';
    if (/radio|tv|interview|podcast|online|zoom/.test(t) || e.isOnline) return 'ob-globe';
    if (/counsel|meeting|couple|family/.test(t)) return 'ob-people';
    if (/preach|conference|service|crusade|revival/.test(t)) return 'ob-church';
    return 'ob-cal';
  }

  function pastors() { return (state.data && state.data.pastors) || []; }
  function currentPastor() { var list = pastors(); return list.filter(function (p) { return p.memberPk === state.pastor; })[0] || list[0] || null; }
  function pastorLabel(p) { if (!p) return ''; return (/pastor/i.test(p.fullName) ? '' : 'Pastor ') + p.fullName; }
  // Two diaries under one name (one person on two records): say which sign-in each is, e.g. "Pastor sign-in ···444".
  function pastorWho(p) {
    if (!p) return '';
    var same = pastors().filter(function (x) { return String(x.fullName || '').trim().toLowerCase() === String(p.fullName || '').trim().toLowerCase(); }).length > 1;
    return pastorLabel(p) + (same ? ' · ' + (p.role === 'admin' ? 'Admin' : 'Pastor') + ' sign-in' + (p.phoneTail ? ' ···' + p.phoneTail : '') : '');
  }
  function titleOf(p) { return p && p.staffTitle ? p.staffTitle : (p && p.role === 'admin' ? 'Senior pastor' : 'Pastor'); }

  function render() {
    var host = state.host; if (!host) return;
    var d = state.data || { engagements: [], pastors: [], canSeeAll: false };
    var p = currentPastor();
    var weekEnd = addDays(state.weekStart, 6);
    // The week on show, then everything after it in the next eight weeks, so an engagement saved for a later week
    // is still on the page (founder 2026-09-29: "added them but they disappeared").
    var weekEndIso = iso(weekEnd);
    var all = (d.engagements || []).filter(function (e) { return p && e.pastorMemberPk === p.memberPk; });
    var mine = all.filter(function (e) { return e.date <= weekEndIso; });
    var later = all.filter(function (e) { return e.date > weekEndIso; });
    var pub = mine.filter(function (e) { return e.visibility === 'PUBLIC' && e.status === 'ACTIVE'; }).length;
    var thisWeek = iso(monday(new Date())) === iso(state.weekStart);

    var head = '<div class="plan-head">' +
      (d.canSeeAll && pastors().length > 1 ? '<label class="fld"><span>Diary</span><select data-diary-pastor>' + pastors().map(function (x) { return '<option value="' + esc(x.memberPk) + '"' + (p && x.memberPk === p.memberPk ? ' selected' : '') + '>' + esc(pastorWho(x)) + '</option>'; }).join('') + '</select></label>' : '') +
      '<span class="cal-views"><button type="button" class="chip" data-diary-step="-1" title="Previous week"><i class="ti ti-chevron-left"></i></button><button type="button" class="chip' + (thisWeek ? ' on' : '') + '" data-diary-today>This week</button><button type="button" class="chip" data-diary-step="1" title="Next week"><i class="ti ti-chevron-right"></i></button></span>' +
      '<span class="sp"></span>' +
      '<button type="button" class="chip dark" data-diary-add' + (p ? '' : ' disabled') + '><i class="ti ti-plus"></i> Add engagement</button></div>';

    // Signed in as someone who is not one of the pastors: say whose diary this is, so entries are not added to it by mistake.
    var notMine = d.canSeeAll && d.meIsPastor === false && p
      ? '<div class="band" style="margin:0 0 14px;padding:10px 14px;border-radius:14px"><b>You are viewing ' + esc(pastorWho(p)) + '\u2019s diary.</b> Your own sign-in is not set up as a pastor, so it has no diary and the pastors app shows it empty. To give it one, open Admin › Access and give your account the Pastor role, or put your phone or email on the church profile as the pastor\u2019s. If ' + esc(pastorLabel(p)) + ' is you on a second record, merge the two in People › Possible duplicates.</div>'
      : '';
    var rows;
    if (state.loading) rows = '<div></div><div></div><div></div>';
    else if (state.error) rows = '<div class="quiet">' + svg('ob-cal') + '<span><b>Could not load the diary</b><small>' + esc(state.error) + '</small></span></div>';
    else if (!p) rows = '<div class="quiet">' + svg('ob-people') + '<span><b>No pastors yet</b><small>Give someone the Pastor or Associate pastor role in Admin › Access</small></span></div>';
    else if (!mine.length) rows = '<div class="quiet">' + svg('ob-cal') + '<span><b>Nothing this week</b><small>Add the first engagement. It stays private unless you make it public.</small></span></div>';
    else rows = mine.map(engRow).join('');
    function engRow(e) {
      var cancelled = e.status === 'CANCELLED';
      var meta = [dayWord(e.date), e.startTime ? e.startTime + (e.endTime ? '–' + e.endTime : '') : null, e.isOnline ? 'Online' : (e.venue || null), e.createdBy && p && e.createdBy !== p.memberPk && e.createdByName ? 'added by ' + firstName(e.createdByName) : null].filter(Boolean).join(' · ');
      var word = cancelled ? stw('off', 'Cancelled') : e.visibility === 'PUBLIC' ? stw('ok', 'Public', 'world') : stw('off', 'Private', 'lock');
      return '<div class="cal-activity" data-diary-edit="' + esc(e.id) + '"' + (cancelled ? ' style="opacity:.6"' : '') + '>' + svg(illo(e)) + '<span><b>' + esc(e.title) + '</b><small>' + esc(meta) + '</small></span>' + word + '</div>';
    }
    var laterRows = !state.loading && !state.error && p && later.length
      ? '<div class="sub" style="margin-top:14px">Later · ' + later.length + (later.length === 1 ? ' engagement' : ' engagements') + ' in the next weeks</div><div class="rows">' + later.map(engRow).join('') + '</div>'
      : '';

    var diaryCard = '<section class="card sunset cal-month"><h3>' + esc(p ? pastorWho(p) : 'Pastor diaries') + '</h3><div class="sub">' +
      esc(shortDay(state.weekStart) + ' – ' + shortDay(weekEnd) + (p ? ' · ' + mine.length + (mine.length === 1 ? ' engagement' : ' engagements') + ' · ' + pub + ' public' : '')) + '</div>' +
      (p ? '<div class="ic"><span class="ic-go" data-diary-add title="Add engagement"><i class="ti ti-plus"></i><em class="ic-t">Add</em></span></div>' : '') +
      '<div class="rows' + (state.loading ? ' skel' : '') + '">' + rows + '</div>' + laterRows + '</section>';

    var list = pastors().map(function (x) {
      var n = (d.engagements || []).filter(function (e) { return e.pastorMemberPk === x.memberPk && e.status === 'ACTIVE' && e.date <= weekEndIso; }).length;
      var on = p && x.memberPk === p.memberPk;
      return '<div' + (d.canSeeAll ? ' data-diary-open="' + esc(x.memberPk) + '" style="cursor:pointer"' : '') + '>' + svg('ob-people') + '<span><b>' + esc(pastorWho(x)) + '</b><small>' + esc(titleOf(x) + ' · ' + n + ' this week') + '</small></span>' + stw(on ? 'ok' : 'off', on ? 'Open' : 'View') + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-people') + '<span><b>No pastors yet</b><small>Pastor and Associate pastor roles get a diary</small></span></div>';
    var listCard = '<section class="card sunset"><h3>Diaries</h3><div class="sub">' + (d.canSeeAll ? 'Pastors and associate pastors' : 'Your diary') + '</div><div class="rows">' + list + '</div></section>';

    var whoCard = '<section class="card sunset"><h3>Who can see it</h3><div class="sub">Set by the role, not per engagement</div><div class="rows">' +
      '<div>' + svg('ob-church') + '<span><b>The pastor</b><small>Their own diary, every engagement</small></span>' + stw('ok', 'Edit') + '</div>' +
      '<div>' + svg('ob-cert') + '<span><b>Secretary and admins</b><small>Every pastor\'s diary, private included</small></span>' + stw('ok', 'Edit') + '</div>' +
      '<div>' + svg('ob-people') + '<span><b>Members</b><small>Public engagements only, in the app. Never the office notes.</small></span>' + stw('new', 'Public') + '</div></div></section>';

    host.innerHTML = '<div class="sunset-overview plans diary">' + head + notMine + '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + diaryCard + '<div style="display:grid;gap:14px;align-content:start">' + listCard + whoCard + '</div></div></div>';
  }

  function load() {
    state.loading = true; state.error = ''; render();
    var from = iso(state.weekStart), to = iso(addDays(state.weekStart, 55));
    var q = '?from=' + from + '&to=' + to + (state.pastor ? '&pastor=' + encodeURIComponent(state.pastor) : '');
    // Every diary's week comes back for the secretary (the side card counts them), so ask without a pastor filter.
    if (state.data && state.data.canSeeAll) q = '?from=' + from + '&to=' + to;
    return request('/api/admin/church-life/pastor-diary' + q).then(function (res) {
      state.data = res || {}; state.loading = false;
      if (!state.pastor || !pastors().some(function (x) { return x.memberPk === state.pastor; })) {
        var me = pastors().filter(function (x) { return x.memberPk === res.me; })[0];
        state.pastor = (me || pastors()[0] || {}).memberPk || '';
      }
      render();
    }).catch(function (err) { state.loading = false; state.error = (err && err.message) || 'Please retry'; render(); });
  }

  /* ---------- the modal: the calendar's form, with Public / Private ---------- */
  function closeModal() { var m = document.getElementById('betaDiaryModal'); if (m) m.remove(); }
  function openModal(eng) {
    closeModal();
    var p = currentPastor(); if (!p) return;
    var isEdit = !!eng;
    var vis = isEdit ? eng.visibility : 'PRIVATE';
    var date = isEdit ? eng.date : (function () { var t = new Date(); return iso(t) >= iso(state.weekStart) && iso(t) <= iso(addDays(state.weekStart, 6)) ? iso(t) : iso(state.weekStart); })();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaDiaryModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>' + (isEdit ? 'Edit engagement' : 'Add to ' + esc(pastorWho(p)) + '\'s diary') + '</b><span>' + (isEdit ? esc(eng.title) : 'Private unless you make it public.') + '</span></div><i class="ti ti-x" data-diary-close></i></div>' +
      '<label class="fld"><span>What</span><input name="title" required maxlength="160" placeholder="Wedding, hospital visit, guest preaching" value="' + esc(isEdit ? eng.title : '') + '"></label>' +
      '<div class="fopts" data-diary-vis><button type="button" class="chip' + (vis === 'PRIVATE' ? ' on' : '') + '" data-vis="PRIVATE"><i class="ti ti-lock"></i> Private</button><button type="button" class="chip' + (vis === 'PUBLIC' ? ' on' : '') + '" data-vis="PUBLIC"><i class="ti ti-world"></i> Public · members see it</button></div>' +
      (isEdit && state.data && state.data.canSeeAll && pastors().length > 1 ? '<label class="fld"><span>Diary · move it if it went into the wrong one</span><select name="pastorMemberPk">' + pastors().map(function (x) { return '<option value="' + esc(x.memberPk) + '"' + (x.memberPk === eng.pastorMemberPk ? ' selected' : '') + '>' + esc(pastorWho(x)) + '</option>'; }).join('') + '</select></label>' : '') +
      '<label class="fld"><span>Date</span><input name="date" type="date" required value="' + esc(date) + '"></label>' +
      '<label class="fld half"><span>Starts at</span><input name="startTime" type="time" value="' + esc(isEdit && eng.startTime ? eng.startTime : '') + '"></label><label class="fld half"><span>Ends at (optional)</span><input name="endTime" type="time" value="' + esc(isEdit && eng.endTime ? eng.endTime : '') + '"></label>' +
      '<label class="fld"><span>Where</span><input name="venue" maxlength="180" placeholder="Main hall, Soweto, hospital" value="' + esc(isEdit && eng.venue ? eng.venue : '') + '"></label>' +
      '<label class="fld cal-online"><input type="checkbox" name="isOnline"' + (isEdit && eng.isOnline ? ' checked' : '') + ' data-diary-online><span>This one is online</span></label>' +
      '<label class="fld" data-diary-online-url' + (isEdit && eng.isOnline ? '' : ' hidden') + '><span>Join link (optional)</span><input name="onlineUrl" maxlength="500" value="' + esc(isEdit && eng.onlineUrl ? eng.onlineUrl : '') + '"></label>' +
      '<label class="fld"><span>Notes for the office (never shown to members)</span><textarea name="officeNotes" rows="2" maxlength="1000">' + esc(isEdit && eng.officeNotes ? eng.officeNotes : '') + '</textarea></label>' +
      '<div class="mf">' + (isEdit ? '<button type="button" class="btn ghost sm" data-diary-cancel>' + (eng.status === 'CANCELLED' ? 'Restore' : 'Cancel engagement') + '</button><button type="button" class="btn ghost sm" data-diary-delete>Delete</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-diary-close>Close</button><button type="submit" class="btn sm">Save</button></div></form>';
    document.body.appendChild(wrap);
    var form = wrap.querySelector('form');
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-diary-close]')) { closeModal(); return; } // outside clicks keep the form (founder 2026-09-27)
      var v = e.target.closest('[data-vis]'); if (v) { vis = v.getAttribute('data-vis'); wrap.querySelectorAll('[data-vis]').forEach(function (b) { b.classList.toggle('on', b === v); }); return; }
      if (e.target.closest('[data-diary-cancel]')) { save({ status: eng.status === 'CANCELLED' ? 'ACTIVE' : 'CANCELLED' }, eng.status === 'CANCELLED' ? 'Restored' : 'Cancelled'); return; }
      if (e.target.closest('[data-diary-delete]')) {
        if (!window.confirm('Delete "' + eng.title + '" from the diary? This cannot be undone.')) return;
        request('/api/admin/church-life/pastor-diary/' + encodeURIComponent(eng.id), { method: 'DELETE' }).then(function () { closeModal(); toast('Deleted from the diary'); load(); }).catch(function (err) { toast((err && err.message) || 'Could not delete'); });
      }
    });
    wrap.querySelector('[data-diary-online]').addEventListener('change', function (e) { wrap.querySelector('[data-diary-online-url]').hidden = !e.target.checked; });
    function save(extra, word) {
      var f = form.elements;
      var body = Object.assign({ title: f.title.value, date: f.date.value, startTime: f.startTime.value, endTime: f.endTime.value, venue: f.venue.value, isOnline: f.isOnline.checked, onlineUrl: f.onlineUrl.value, officeNotes: f.officeNotes.value, visibility: vis }, extra || {});
      if (!isEdit) body.pastorMemberPk = p.memberPk;
      else if (f.pastorMemberPk && f.pastorMemberPk.value !== eng.pastorMemberPk) body.pastorMemberPk = f.pastorMemberPk.value;
      var btn = form.querySelector('button[type="submit"]'); btn.disabled = true;
      var req = isEdit ? request('/api/admin/church-life/pastor-diary/' + encodeURIComponent(eng.id), { method: 'PATCH', body: body }) : request('/api/admin/church-life/pastor-diary', { method: 'POST', body: body });
      req.then(function (res) {
        closeModal();
        var e = (res && res.engagement) || body;
        var d = parse(e.date || body.date), outside = d < state.weekStart || d > addDays(state.weekStart, 6);
        toast(word ? word : ((e.visibility === 'PUBLIC' ? 'Saved · members can see it' : 'Saved · private') + (outside ? ' · ' + dayWord(e.date || body.date) + (d > state.weekStart ? ', under Later' : '') : '')));
        if (d < state.weekStart) state.weekStart = monday(d); // an earlier date: show that week, as Later only looks ahead
        load();
      }).catch(function (err) { btn.disabled = false; toast((err && err.message) || 'Could not save'); });
    }
    form.addEventListener('submit', function (e) { e.preventDefault(); save(); });
    var first = form.querySelector('input[name="title"]'); if (first) first.focus();
  }

  function bind(host) {
    if (host.__diaryBound) return; host.__diaryBound = true;
    host.addEventListener('click', function (e) {
      var t = e.target, b;
      if ((b = t.closest('[data-diary-step]'))) { state.weekStart = addDays(state.weekStart, 7 * Number(b.getAttribute('data-diary-step'))); load(); return; }
      if (t.closest('[data-diary-today]')) { state.weekStart = monday(new Date()); load(); return; }
      if (t.closest('[data-diary-add]')) { openModal(null); return; }
      if ((b = t.closest('[data-diary-open]'))) { state.pastor = b.getAttribute('data-diary-open'); render(); return; }
      if ((b = t.closest('[data-diary-edit]'))) { var id = b.getAttribute('data-diary-edit'); var eng = ((state.data && state.data.engagements) || []).filter(function (x) { return x.id === id; })[0]; if (eng) openModal(eng); }
    });
    host.addEventListener('change', function (e) { var s = e.target.closest('[data-diary-pastor]'); if (s) { state.pastor = s.value; render(); } });
  }

  function render_(host, ctx) {
    state.host = host; state.ctx = ctx || {};
    state.weekStart = monday(new Date()); // coming back to the page opens this week, not the last one looked at
    host.innerHTML = '<div class="sunset-overview plans diary"><div class="rows skel"><div></div><div></div><div></div></div></div>';
    bind(host);
    load();
  }
  window.ChurpayPastorDiary = { render: render_ };
})();
