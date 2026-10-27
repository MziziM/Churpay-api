/* beta-pass-it-on.js — Church Life › Pass it on (founder 2026-10-27; plan DMvtZLz7oVpGomStBqK1tn). Under test: shown
   only when the owner switched it on for the church (beta-labs.js). A church lists equipment it no longer uses (from
   the asset register, with photos), the pastor or treasurer says yes (the council's minute from R5 000 or for a
   vehicle), churches that have it on ask with a reason, the giving church chooses, the receiving church confirms it
   collected it and both asset registers update; both keep a letter. API: /api/admin/pass-it-on (src/routes.pass-it-on.js). */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var state = { host: null, data: null, tab: 'near', error: '' };
  var KIND_ILLO = { SOUND: 'ob-mixer', MUSIC: 'ob-keyboard', CAMERA: 'ob-camera', SEATING: 'ob-chair', KIDS: 'ob-child', KITCHEN: 'ob-fridge', TRANSPORT: 'ob-bus', OTHER: 'ob-gift' };
  var photoUrls = {};
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function rand(n) { return 'R' + Math.round(Number(n) || 0).toLocaleString('en-ZA').replace(/[  ,]/g, ' '); }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function headers(json) { var h = json ? { 'Content-Type': 'application/json' } : {}; try { var token = localStorage.getItem(TOKEN_KEY); if (token) h.Authorization = 'Bearer ' + token; } catch (e) {} return h; }
  function api(path, options) {
    options = options || {};
    return fetch(path, { method: options.method || 'GET', headers: headers(true), body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || ('Could not complete that (' + res.status + ')')); err.code = json.code; throw err; } return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function d() { return state.data || {}; }
  function me() { return d().me || {}; }
  function card(title, sub, body) { return '<section class="card sunset"><h3>' + esc(title) + '</h3><div class="sub">' + esc(sub) + '</div>' + body + '</section>'; }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }
  // the first photo stands in for the illustration once it has loaded (photos need the sign-in, so they come as blobs)
  function thumb(g) { var id = (g.photoIds || [])[0]; return id ? '<span class="pio-thumb" data-pio-photo="' + esc(id) + '">' + svg(KIND_ILLO[g.kind] || 'ob-gift') + '</span>' : svg(KIND_ILLO[g.kind] || 'ob-gift'); }
  function loadPhotos(root) {
    (root || document).querySelectorAll('[data-pio-photo]').forEach(function (el) {
      var id = el.getAttribute('data-pio-photo');
      var put = function (url) { el.innerHTML = '<img alt="" src="' + url + '">'; el.removeAttribute('data-pio-photo'); };
      if (photoUrls[id]) { put(photoUrls[id]); return; }
      fetch('/api/admin/pass-it-on/photos/' + encodeURIComponent(id), { headers: headers(false), credentials: 'same-origin' })
        .then(function (res) { if (!res.ok) throw new Error('photo'); return res.blob(); })
        .then(function (blob) { photoUrls[id] = URL.createObjectURL(blob); put(photoUrls[id]); })
        .catch(function () {});
    });
  }
  var STATUS = { AWAITING_YES: ['wait', 'Waiting for a yes'], LISTED: ['new', 'On Pass it on'], CHOSEN: ['wait', 'Chosen'], GIVEN: ['ok', 'Given'], DECLINED: ['late', 'Not given'], WITHDRAWN: ['off', 'Taken off'] };
  var ASK = { OPEN: ['wait', 'Asked'], CHOSEN: ['ok', 'Yours'], NOT_CHOSEN: ['off', 'Went elsewhere'], WITHDRAWN: ['off', 'Withdrawn'], RECEIVED: ['ok', 'Collected'] };
  function place(g) { return [g.area, g.city && g.city !== g.area ? g.city : '', g.province].filter(Boolean).join(', '); }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var x = d();
    var waitingYes = (x.mine || []).filter(function (g) { return g.status === 'AWAITING_YES'; }).length;
    var newAsks = (x.mine || []).filter(function (g) { return g.status === 'LISTED' && (g.asks || []).some(function (a) { return a.status === 'OPEN'; }); }).length;
    var tabs = [['near', 'Near you · ' + (x.board || []).length], ['ours', 'Ours to give · ' + (x.mine || []).length], ['asked', 'We asked · ' + (x.myAsks || []).length]]
      .map(function (t) { return '<button type="button" class="chip' + (state.tab === t[0] ? ' on' : '') + '" data-pio-tab="' + t[0] + '">' + esc(t[1]) + '</button>'; }).join('');
    var body;
    if (state.tab === 'ours') {
      body = (x.mine || []).map(function (g) {
        var open = (g.asks || []).filter(function (a) { return a.status === 'OPEN'; }).length;
        var st = STATUS[g.status] || ['off', g.status];
        var word = g.status === 'LISTED' && open ? stw('new', open + (open === 1 ? ' ask' : ' asks')) : stw(st[0], st[1]);
        return '<div class="act" role="button" tabindex="0" data-pio-mine="' + esc(g.id) + '">' + thumb(g) + '<span><b>' + esc(g.title) + '</b><small>' + esc([g.conditionLabel, g.valueLeft ? rand(g.valueLeft) + ' on the register' : '', g.collectBy ? 'collect by ' + day(g.collectBy) : ''].filter(Boolean).join(' · ')) + '</small></span>' + word + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-gift') + '<span><b>Nothing listed yet</b><small>Press Give something away to list the mixer in the store room</small></span>' + stw('off', 'Quiet') + '</div>';
    } else if (state.tab === 'asked') {
      body = (x.myAsks || []).map(function (a) {
        var g = a.item || {}; var st = ASK[a.status] || ['off', a.status];
        return '<div class="act" role="button" tabindex="0" data-pio-myask="' + esc(a.id) + '">' + thumb(g) + '<span><b>' + esc(g.title || 'Item') + '</b><small>' + esc([g.churchName, place(g), 'asked ' + day(a.createdAt)].filter(Boolean).join(' · ')) + '</small></span>' + stw(st[0], st[1]) + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-ask') + '<span><b>Your church has not asked for anything</b><small>See what churches near you are giving under Near you</small></span>' + stw('off', 'Quiet') + '</div>';
    } else {
      body = (x.board || []).map(function (g) {
        var word = g.myAsk ? stw((ASK[g.myAsk.status] || ['off'])[0], (ASK[g.myAsk.status] || ['', 'Asked'])[1]) : stw('new', 'Free');
        return '<div class="act" role="button" tabindex="0" data-pio-board="' + esc(g.id) + '">' + thumb(g) + '<span><b>' + esc(g.title) + '</b><small>' + esc([g.churchName, place(g), g.conditionLabel, g.collectBy ? 'collect by ' + day(g.collectBy) : ''].filter(Boolean).join(' · ')) + '</small></span>' + word + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-globe') + '<span><b>Nothing near you yet</b><small>Churches that have Pass it on list what they no longer use here</small></span>' + stw('off', 'Quiet') + '</div>';
    }
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' +
      '<section class="card sunset"><h3>Pass it on</h3><div class="sub">' + [waitingYes ? waitingYes + ' waiting for a yes' : '', newAsks ? newAsks + ' with asks to choose from' : '', 'Free, between churches · your province first'].filter(Boolean).join(' · ') + '</div>' +
      '<div class="fopts" style="margin:10px 0 4px">' + tabs + '</div><div class="rows">' + body + '</div>' +
      '<div class="fopts" style="margin-top:12px"><button type="button" class="chip dark" data-pio-give><i class="ti ti-plus"></i> Give something away</button></div></section>' +
      sideCard() + '</div></div>';
    loadPhotos(host);
  }
  function sideCard() {
    var x = d();
    return card('How it works', 'Under test · only churches Churpay switched on see it', '<div class="rows">' +
      row('ob-tools', 'List it', 'From the asset register, with photos and the condition; the board shows the suburb only', 'ok', 'Office') +
      row('ob-cert', 'Agree to give', 'The pastor or the treasurer; the council’s minute from R5 000 on the register or for a vehicle', 'wait', 'Yes') +
      row('ob-people', 'Choose', 'Churches ask with a reason; you choose who gets it, not first come', 'wait', 'You') +
      row('ob-camera', 'Hand over', 'They collect and confirm; both registers update and both keep a letter', 'ok', 'Done') +
      '</div><p class="tiny" style="margin:10px 4px 0">Your church has ' + (x.openAsks || 0) + ' of ' + (x.maxOpenAsks || 5) + ' open asks.</p>');
  }

  function closeModal() { var m = $('#betaPioModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaPioModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-pio-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-pio-close]')) closeModal(); });
    loadPhotos(wrap);
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) { toast((err && err.message) || 'Could not save.'); return; } box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }
  function busy(btn, on) { if (btn) btn.disabled = !!on; }
  function opts(list, value, blank) { return (blank ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(value || '') ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function readFiles(input, max) {
    var files = Array.prototype.slice.call((input && input.files) || [], 0, max || 3);
    return Promise.all(files.map(function (file) {
      if (file.size > 4 * 1024 * 1024) return Promise.reject(new Error('Add photos under 4 MB each.'));
      return new Promise(function (resolve, reject) { var r = new FileReader(); r.onload = function () { resolve({ type: file.type, data: String(r.result || '') }); }; r.onerror = function () { reject(new Error('Could not read that photo.')); }; r.readAsDataURL(file); });
    }));
  }
  function photosHtml(ids) { return (ids || []).length ? '<div class="pio-photos">' + ids.map(function (id) { return '<span class="pio-photo" data-pio-photo="' + esc(id) + '"></span>'; }).join('') + '</div>' : ''; }
  function facts(g) {
    return '<div class="fld"><span>' + esc([g.kindLabel, g.conditionLabel, g.valueLeft ? rand(g.valueLeft) + ' left on the register' : 'No value on the register'].join(' · ')) + '</span>' +
      (g.conditionNote ? '<p style="margin:4px 0 0">' + esc(g.conditionNote) + '</p>' : '') +
      (g.includes ? '<p style="margin:4px 0 0">Comes with: ' + esc(g.includes) + '</p>' : '') +
      '<p style="margin:4px 0 0">Collect in ' + esc(place(g)) + (g.collectBy ? ' by ' + esc(day(g.collectBy)) : '') + '</p>' +
      (g.receivedFrom ? '<p style="margin:4px 0 0">' + stw('wait', 'Passed on before') + ' ' + esc(g.churchName) + ' received this from ' + esc(g.receivedFrom) + ' less than six months ago</p>' : '') + '</div>';
  }

  function giveForm() {
    var x = d();
    var assets = (x.assets || []).map(function (a) { return [a.id, a.name + (a.valueLeft ? ' · ' + rand(a.valueLeft) : '') + (a.status === 'RETIRED' ? ' · retired' : '')]; });
    var kinds = Object.keys(x.kinds || {}).map(function (k) { return [k, x.kinds[k]]; });
    var conds = Object.keys(x.conditions || {}).map(function (k) { return [k, x.conditions[k]]; });
    var wrap = modal('Give something away', 'It goes to the pastor or the treasurer for a yes first',
      '<label class="fld"><span>From the asset register</span><select name="assetId">' + opts(assets, '', 'It is not on the register: type it below') + '</select></label>' +
      '<label class="fld"><span>What is it?</span><input name="title" maxlength="160" placeholder="Mixer, 12 channels"></label>' +
      '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><label class="fld"><span>Kind</span><select name="kind">' + opts(kinds, 'SOUND') + '</select></label>' +
      '<label class="fld"><span>Condition</span><select name="condition">' + opts(conds, 'WORKING') + '</select></label></div>' +
      '<label class="fld"><span>About the condition (say what needs fixing)</span><input name="conditionNote" maxlength="300" placeholder="Tested 20 Oct"></label>' +
      '<label class="fld"><span>What comes with it (optional)</span><input name="includes" maxlength="300" placeholder="Power cable, 2 mic cables"></label>' +
      '<label class="fld"><span>Suburb or town (the board shows this)</span><input name="area" maxlength="120" required placeholder="Pretoria East"></label>' +
      '<label class="fld"><span>Address to collect from (only the chosen church sees it)</span><input name="pickupAddress" maxlength="300" required></label>' +
      '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><label class="fld"><span>Who to call</span><input name="contactName" maxlength="120"></label>' +
      '<label class="fld"><span>Their number</span><input name="contactPhone" maxlength="40" inputmode="tel"></label></div>' +
      '<div style="display:grid;gap:8px;grid-template-columns:minmax(0,1fr) minmax(0,1fr)"><label class="fld"><span>Collect by</span><input name="collectBy" type="date"></label>' +
      '<label class="fld"><span>Value left on the register (R)</span><input name="valueLeft" inputmode="decimal" placeholder="From the register"></label></div>' +
      '<label class="fld"><span>Photos (one to three)</span><input name="photos" type="file" accept="image/*" multiple required></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pio-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Send for a yes</button></div>');
    var form = $('form', wrap);
    form.assetId.addEventListener('change', function () {
      var a = (x.assets || []).filter(function (y) { return y.id === form.assetId.value; })[0];
      if (a) { form.title.value = a.name; form.valueLeft.value = a.valueLeft ? String(a.valueLeft) : ''; }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      readFiles(form.photos, 3).then(function (photos) {
        return api('/api/admin/pass-it-on', { method: 'POST', body: {
          assetId: form.assetId.value || null, title: form.title.value, kind: form.kind.value, condition: form.condition.value, conditionNote: form.conditionNote.value,
          includes: form.includes.value, area: form.area.value, pickupAddress: form.pickupAddress.value, contactName: form.contactName.value, contactPhone: form.contactPhone.value,
          collectBy: form.collectBy.value || null, valueLeft: form.valueLeft.value, photos: photos } });
      }).then(function () { closeModal(); toast('Listed · it waits for the pastor or the treasurer'); state.tab = 'ours'; load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }

  function openMine(g) {
    var x = d();
    var parts = [photosHtml(g.photoIds), facts(g)];
    parts.push('<div class="fld"><span>The yes</span><div class="rows">' + (g.status === 'AWAITING_YES'
      ? row('ob-cert', g.needsCouncil ? 'The pastor or treasurer, with the council’s minute' : 'The pastor or the treasurer', g.needsCouncil ? 'Worth ' + rand(g.valueLeft) + ' on the register' + (g.kind === 'TRANSPORT' ? ', and a vehicle' : '') : 'Listed by ' + (g.listedByName || 'the office'), 'wait', 'Waiting')
      : g.status === 'DECLINED' ? row('ob-cert', (g.approvedByName || 'Someone') + ' said no', g.declineReason || '', 'late', 'Not given')
      : row('ob-cert', (g.approvedByName || 'Someone') + ' said yes', [day(g.approvedAt), g.councilMinute ? 'minute: ' + g.councilMinute : ''].filter(Boolean).join(' · '), 'ok', 'Yes')) + '</div></div>');
    if (g.status === 'AWAITING_YES') {
      var self = g.listedBy === me().id && (x.approvers || 0) > 1;
      parts.push(self ? '<p class="tiny" style="margin:4px">Someone other than the person who listed it says yes.</p>'
        : '<div class="fld"><span>' + (g.needsCouncil ? 'The council’s or committee’s minute, or why not' : 'A note, or why not') + '</span><input name="minute" maxlength="500" placeholder="' + (g.needsCouncil ? 'Council meeting 12 Oct 2026, item 4' : '') + '"></div>' +
          '<div class="fopts"><button type="button" class="chip dark" data-pio-yes="APPROVED">Yes, give it</button><button type="button" class="btn ghost sm" data-pio-yes="DECLINED">Do not give it</button></div>');
    }
    if (g.status === 'LISTED' || g.status === 'CHOSEN' || g.status === 'GIVEN') {
      var asks = (g.asks || []).map(function (a) {
        var st = ASK[a.status] || ['off', a.status];
        var word = g.status === 'LISTED' && a.status === 'OPEN' ? '<button type="button" class="chip dark" data-pio-choose="' + esc(a.id) + '">Choose</button>' : stw(st[0], st[1]);
        return '<div>' + svg('ob-church') + '<span><b>' + esc(a.churchName) + ' · ' + esc([a.city, a.province].filter(Boolean).join(', ')) + '</b><small>“' + esc(a.reason) + '” · ' + (a.receivedThisYear ? 'received ' + a.receivedThisYear + ' this year' : 'nothing received this year') + '</small></span>' + word + '</div>';
      }).join('') || '<div class="quiet">' + svg('ob-ask') + '<span><b>No asks yet</b><small>Churches with Pass it on see it now</small></span>' + stw('off', 'Waiting') + '</div>';
      parts.push('<div class="fld"><span>Asks · you choose who gets it</span><div class="rows">' + asks + '</div></div>');
    }
    if (g.status === 'GIVEN') parts.push(photosHtml(g.handoverPhotoIds) + '<div class="fopts"><button type="button" class="chip" data-pio-letter="' + esc(g.id) + '"><i class="ti ti-printer"></i> The letter for your records</button></div>');
    var foot = (g.status === 'AWAITING_YES' || g.status === 'LISTED') ? '<button type="button" class="btn ghost sm danger" data-pio-withdraw>Take it off</button>' : '';
    var wrap = modal(g.title, (STATUS[g.status] || ['', g.status])[1], parts.join('') + '<div class="cal-error" hidden></div><div class="mf">' + foot + '<span class="sp"></span><button type="button" class="btn ghost sm" data-pio-close>Close</button></div>');
    wrap.addEventListener('click', function (e) {
      var y = e.target.closest('[data-pio-yes]');
      if (y) {
        var decision = y.getAttribute('data-pio-yes'); var body = { decision: decision };
        var m = $('[name="minute"]', wrap);
        if (decision === 'DECLINED') { if (!m || !m.value.trim()) { showError(wrap, new Error('To say no, type why in the box: the person who listed it sees it.')); return; } body.reason = m.value; } else body.councilMinute = m ? m.value : '';
        busy(y, true);
        api('/api/admin/pass-it-on/' + g.id + '/yes', { method: 'POST', body: body }).then(function () { reopenMine(g.id, decision === 'DECLINED' ? 'Not given' : 'Yes given · it is on Pass it on now'); }).catch(function (err) { busy(y, false); showError(wrap, err); });
        return;
      }
      var c = e.target.closest('[data-pio-choose]');
      if (c) {
        if (c.getAttribute('data-confirm') !== '1') { c.setAttribute('data-confirm', '1'); c.textContent = 'Press again to choose them'; return; }
        busy(c, true);
        api('/api/admin/pass-it-on/' + g.id + '/choose', { method: 'POST', body: { askId: c.getAttribute('data-pio-choose') } }).then(function () { reopenMine(g.id, 'Chosen · they get the address and your contact by email'); }).catch(function (err) { busy(c, false); showError(wrap, err); });
        return;
      }
      var w = e.target.closest('[data-pio-withdraw]');
      if (w) {
        if (w.getAttribute('data-confirm') !== '1') { w.setAttribute('data-confirm', '1'); w.textContent = 'Press again to take it off'; return; }
        busy(w, true);
        api('/api/admin/pass-it-on/' + g.id + '/withdraw', { method: 'POST', body: {} }).then(function () { closeModal(); toast('Taken off Pass it on'); load(); }).catch(function (err) { busy(w, false); showError(wrap, err); });
        return;
      }
      var l = e.target.closest('[data-pio-letter]'); if (l) printLetter(l.getAttribute('data-pio-letter'));
    });
  }
  function reopenMine(id, msg) { if (msg) toast(msg); return load().then(function () { var g = (d().mine || []).filter(function (y) { return y.id === id; })[0]; if (g) openMine(g); }); }

  function openBoard(g) {
    var x = d();
    var parts = [photosHtml(g.photoIds), '<div class="fld"><span>From</span><p style="margin:4px 0 0">' + esc(g.churchName) + ' · ' + esc(place(g)) + '</p></div>', facts(g)];
    var foot = '';
    if (g.myAsk && g.myAsk.status === 'OPEN') {
      parts.push('<div class="rows">' + row('ob-ask', 'Your church asked', 'The giving church chooses; you will get an email either way', 'wait', 'Asked') + '</div>');
      foot = '<button type="button" class="btn ghost sm danger" data-pio-unask="' + esc(g.myAsk.id) + '">Withdraw our ask</button>';
    } else if (g.myAsk && g.myAsk.status !== 'WITHDRAWN') {
      parts.push('<div class="rows">' + row('ob-ask', 'Your church asked', '', (ASK[g.myAsk.status] || ['off'])[0], (ASK[g.myAsk.status] || ['', ''])[1]) + '</div>');
    } else if ((x.openAsks || 0) >= (x.maxOpenAsks || 5)) {
      parts.push('<p class="tiny" style="margin:4px">Your church has ' + x.maxOpenAsks + ' open asks. Withdraw one, or wait for an answer, to ask for more.</p>');
    } else {
      parts.push('<label class="fld"><span>What does your church need it for?</span><textarea name="reason" rows="3" maxlength="1000" required placeholder="Our youth band started in July and borrows a mixer every week"></textarea></label>' +
        '<label style="display:flex;align-items:center;gap:8px;font-size:13px;margin:2px 4px"><input type="checkbox" name="forChurchUse" style="width:auto;margin:0" required> <span>It is for our church’s use, not to sell, and we arrange the transport</span></label>');
      foot = '<button type="submit" class="chip dark">Ask for it</button>';
    }
    var wrap = modal(g.title, 'Free · ' + g.churchName, parts.join('') + '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pio-close>Close</button><span class="sp"></span>' + foot + '</div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/pass-it-on/' + g.id + '/ask', { method: 'POST', body: { reason: form.reason.value, forChurchUse: form.forChurchUse.checked } })
        .then(function () { closeModal(); toast('Asked · ' + g.churchName + ' chooses'); load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
    wrap.addEventListener('click', function (e) { var u = e.target.closest('[data-pio-unask]'); if (u) withdrawAsk(u, wrap); });
  }
  function withdrawAsk(u, wrap) {
    if (u.getAttribute('data-confirm') !== '1') { u.setAttribute('data-confirm', '1'); u.textContent = 'Press again to withdraw'; return; }
    busy(u, true);
    api('/api/admin/pass-it-on/asks/' + u.getAttribute('data-pio-unask') + '/withdraw', { method: 'POST', body: {} }).then(function () { closeModal(); toast('Ask withdrawn'); load(); }).catch(function (err) { busy(u, false); showError(wrap, err); });
  }

  function openMyAsk(a) {
    var g = a.item || {};
    var parts = [photosHtml(g.photoIds), '<div class="fld"><span>From</span><p style="margin:4px 0 0">' + esc(g.churchName) + ' · ' + esc(place(g)) + '</p></div>', facts(g), '<div class="fld"><span>Your reason</span><p style="margin:4px 0 0">' + esc(a.reason) + '</p></div>'];
    var foot = '';
    if (a.status === 'CHOSEN') {
      parts.push('<div class="fld"><span>It is yours · arrange a day to collect it</span><div class="rows">' +
        row('ob-house', g.pickupAddress || place(g), g.collectBy ? 'Collect by ' + day(g.collectBy) : 'Collect when you agree', 'new', 'Address') +
        row('ob-call', [g.contactName, g.contactPhone].filter(Boolean).join(' · ') || 'The church office', 'Your church arranges the transport', 'new', 'Call') + '</div></div>' +
        '<label class="fld"><span>When you have it: a photo of it at your church (optional)</span><input name="photo" type="file" accept="image/*"></label>');
      foot = '<button type="submit" class="chip dark">We collected it</button>';
    } else if (a.status === 'RECEIVED') {
      parts.push('<div class="rows">' + row('ob-tools', 'On your asset register', 'Collected ' + day(a.receivedAt) + ' · received from ' + (g.churchName || 'another church'), 'ok', 'Collected') + '</div>' +
        '<div class="fopts"><button type="button" class="chip" data-pio-letter="' + esc(g.id) + '"><i class="ti ti-printer"></i> The letter for your records</button></div>');
    } else if (a.status === 'OPEN') foot = '<button type="button" class="btn ghost sm danger" data-pio-unask="' + esc(a.id) + '">Withdraw our ask</button>';
    var wrap = modal(g.title || 'Item', (ASK[a.status] || ['', a.status])[1], parts.join('') + '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-pio-close>Close</button><span class="sp"></span>' + foot + '</div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      readFiles(form.photo, 1).then(function (p) { return api('/api/admin/pass-it-on/asks/' + a.id + '/received', { method: 'POST', body: { photo: p[0] || null } }); })
        .then(function () { closeModal(); toast('Collected · it is on your asset register now'); load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
    wrap.addEventListener('click', function (e) {
      var u = e.target.closest('[data-pio-unask]'); if (u) { withdrawAsk(u, wrap); return; }
      var l = e.target.closest('[data-pio-letter]'); if (l) printLetter(l.getAttribute('data-pio-letter'));
    });
  }

  function printLetter(id) {
    var w = window.open('', '_blank'); if (!w) { toast('Allow pop-ups to print the letter.'); return; }
    api('/api/admin/pass-it-on/' + id + '/letter').then(function (r) {
      var l = r.letter;
      var line = function (k, v) { return v ? '<tr><th>' + esc(k) + '</th><td>' + esc(v) + '</td></tr>' : ''; };
      var html = '<!doctype html><html><head><meta charset="utf-8"><title>Pass it on · ' + esc(l.title) + '</title><style>' +
        'body{font-family:Arial,sans-serif;color:#111827;margin:40px;font-size:13px;line-height:1.5}h1{font-size:22px;margin:0 0 4px}h2{font-size:13px;color:#4b5563;font-weight:normal;margin:0 0 22px}' +
        'table{border-collapse:collapse;width:100%;margin:14px 0}th,td{border-bottom:1px solid #e5e7eb;padding:7px 8px;text-align:left;vertical-align:top}th{color:#6b7280;font-weight:normal;width:34%}' +
        '.sign{display:grid;grid-template-columns:1fr 1fr;gap:40px;margin-top:48px}.sign div{border-top:1px solid #9ca3af;padding-top:6px;color:#4b5563}@media print{body{margin:14mm}}</style></head><body>' +
        '<h1>Equipment passed on</h1><h2>A gift between churches, recorded in Churpay · ' + esc(day(l.givenAt)) + '</h2>' +
        '<p>' + esc(l.giver.name) + ' gave the item below, free of charge, to ' + esc(l.receiver.name) + ' for the use of that church.</p><table>' +
        line('Item', l.title) + line('Kind', l.kind) + line('Condition', l.condition + (l.conditionNote ? ' · ' + l.conditionNote : '')) + line('Came with', l.includes) +
        line('Value left on the giver’s register', 'R' + Math.round(l.valueLeft || 0).toLocaleString('en-ZA').replace(/[  ,]/g, ' ')) +
        line('Given by', [l.giver.name, l.giver.city, l.giver.province].filter(Boolean).join(', ')) + line('Agreed by', [l.approvedByName, day(l.approvedAt)].filter(Boolean).join(' · ')) +
        line('Council or committee minute', l.councilMinute) + line('Received by', [l.receiver.name, l.receiver.city, l.receiver.province].filter(Boolean).join(', ')) +
        line('Collected', [l.receivedByName, day(l.givenAt)].filter(Boolean).join(' · ')) + '</table>' +
        '<p>The giving church’s asset register shows the item as given to ' + esc(l.receiver.name) + '; the receiving church’s register shows it as received from ' + esc(l.giver.name) + '.</p>' +
        '<div class="sign"><div>For ' + esc(l.giver.name) + '</div><div>For ' + esc(l.receiver.name) + '</div></div></body></html>';
      w.document.open(); w.document.write(html); w.document.close(); w.focus();
      window.setTimeout(function () { try { w.print(); } catch (e) {} }, 300);
    }).catch(function (err) { w.close(); toast(err.message); });
  }

  function load() {
    return api('/api/admin/pass-it-on').then(function (json) { state.data = json; state.error = ''; render(); })
      .catch(function (err) { state.error = err.message; if (!state.data) state.data = null; render(); });
  }
  function bind(host) {
    if (host.__pioBound) return; host.__pioBound = true;
    host.addEventListener('click', function (e) {
      var t = e.target.closest('[data-pio-tab]'); if (t) { state.tab = t.getAttribute('data-pio-tab'); render(); return; }
      if (e.target.closest('[data-pio-give]')) { giveForm(); return; }
      var m = e.target.closest('[data-pio-mine]'); if (m) { var g = (d().mine || []).filter(function (y) { return y.id === m.getAttribute('data-pio-mine'); })[0]; if (g) openMine(g); return; }
      var b = e.target.closest('[data-pio-board]'); if (b) { var g2 = (d().board || []).filter(function (y) { return y.id === b.getAttribute('data-pio-board'); })[0]; if (g2) openBoard(g2); return; }
      var a = e.target.closest('[data-pio-myask]'); if (a) { var x = (d().myAsks || []).filter(function (y) { return y.id === a.getAttribute('data-pio-myask'); })[0]; if (x) openMyAsk(x); }
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-pio-mine],[data-pio-board],[data-pio-myask]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  // photo thumbnails sit where the row's illustration goes
  var css = document.createElement('style');
  css.textContent = '.pio-thumb{display:inline-flex;flex:0 0 auto}.pio-thumb img{width:44px;height:41px;object-fit:cover;border-radius:10px;display:block}' +
    '.pio-photos{display:flex;gap:8px;overflow-x:auto;margin:0 0 10px}.pio-photo{flex:0 0 auto;width:150px;height:112px;border-radius:14px;background:var(--art-pale2,#f3eee6);overflow:hidden}.pio-photo img{width:100%;height:100%;object-fit:cover;display:block}';
  document.head.appendChild(css);
  window.ChurpayPassItOn = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
