/* beta-reports.js — Reports (founder 2026-10-21: "yes build it": a new top-bar button; the main admin and the pastor
   see everything, finance the money, a group leader their own groups; the Pastor's view on every plan, the rest on
   Growth and up; the Pastor's month by email on the 1st). Data: GET /api/admin/reports/pastor (src/pastor-reports.js).
   Charts are drawn here as SVG at the card's real width, so text stays 11px and every axis, bar and label lines up
   ("make sure graphs are aligned correctly"); they redraw when the window changes size. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var PAGES = [
    { key: 'overview', label: "Pastor's view", icon: 'layout-dashboard' },
    { key: 'giving', label: 'Giving', icon: 'coin' },
    { key: 'finance', label: 'Finance', icon: 'wallet' },
    { key: 'people', label: 'People', icon: 'users' },
    { key: 'services', label: 'Services', icon: 'building-church' },
    { key: 'ministry', label: 'Groups and serving', icon: 'heart-handshake' },
    { key: 'sent', label: 'Reports sent out', icon: 'send' }
  ];
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  var METHOD = { app: 'App', web: 'Card on the web', cash: 'Cash', eft: 'EFT', qr: 'QR at the door', office: 'Recorded by the office' };
  var CHECKIN = { TAP: 'App', QR: 'QR code', USHER: 'Usher', KIOSK: 'Door tablet', DOOR: 'Door tablet', ONLINE: 'Online', MANUAL: 'Office' };
  var state = { panel: null, data: null, page: 'overview', period: 'MONTH', from: '', to: '', loading: false, error: '', loadedKey: '' };

  function $(s, r) { return (r || document).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle', up: 'trending-up', down: 'trending-down' }[kind] || 'circle'; var cls = kind === 'up' ? 'ok' : kind === 'down' ? 'late' : kind; return '<em class="stw ' + cls + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function n(v) { var x = Number(v); return isFinite(x) ? x : 0; }
  function count(v) { return Math.round(n(v)).toLocaleString('en-ZA').replace(/[,\s ]/g, ' '); }
  function money(v) { var x = Math.round(n(v)); return (x < 0 ? '-R' : 'R') + Math.abs(x).toLocaleString('en-ZA').replace(/[,\s ]/g, ' '); }
  // big figures and chart axes: R950, R2,5k, R11k, R149k, R1,32m (one style on every axis)
  function short(v) { var x = n(v), a = Math.abs(x), s = x < 0 ? '-R' : 'R'; if (a >= 1e6) return s + (Math.round(a / 1e4) / 100).toString().replace('.', ',') + 'm'; if (a >= 1e4) return s + Math.round(a / 1e3) + 'k'; if (a >= 1e3) return s + (Math.round(a / 100) / 10).toString().replace('.', ',') + 'k'; return s + Math.round(a); }
  function pctText(v) { return (v > 0 ? '+' : '') + String(v).replace('.', ',') + '%'; }
  function delta(v, suffix) { if (v == null || !isFinite(v)) return ''; return '<em class="' + (v < 0 ? 'dn' : 'up') + '">' + pctText(v) + '</em>' + (suffix ? ' ' + esc(suffix) : ''); }
  function monthLabel(ym) { var m = Number(String(ym).slice(5, 7)); return MONTHS[m - 1] || ym; }
  function monthTitle(ym) { var m = Number(String(ym).slice(5, 7)); return ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][m - 1] + ' ' + String(ym).slice(0, 4); }
  function monthName(ym) { return monthTitle(ym).split(' ')[0]; }
  // the big digital figure is the latest month's, and its movement is said in words (founder 2026-11-15: yes to
  // "100% digital in November" and to dropping "pts")
  function digitalMove(diff) { if (!diff) return 'no change'; var by = Math.abs(diff) + (Math.abs(diff) === 1 ? ' point' : ' points'); return '<em class="' + (diff < 0 ? 'dn' : 'up') + '">' + (diff < 0 ? 'down ' : 'up ') + by + '</em>'; }
  function dayLabel(d) { var x = new Date(String(d).slice(0, 10) + 'T12:00:00'); return isNaN(x) ? '' : x.getDate() + ' ' + MONTHS[x.getMonth()]; }
  function longDay(d) { var x = new Date(String(d).slice(0, 10) + 'T12:00:00'); return isNaN(x) ? '' : x.toLocaleDateString('en-ZA', { weekday: 'long', day: 'numeric', month: 'long' }); }
  function card(title, sub, body, extra) { return '<section class="card rp-card' + (extra ? ' ' + extra : '') + '"><div class="rp-head"><h3>' + esc(title) + '</h3><div class="sub">' + esc(sub) + '</div></div>' + body + '</section>'; }
  // a line that does something ends in a button (the portal's row pill); a line that only reports keeps its status word
  function row(illo, title, small, kind, word, attrs) { var acts = !!attrs; return '<div' + (acts ? ' class="act"' : '') + (attrs || '') + '>' + svg(illo) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + (word ? (acts ? '<em class="rowbtn">' + esc(word) + '<i class="ti ti-chevron-right"></i></em>' : stw(kind, word)) : '') + '</div>'; }
  function empty(text) { return '<p class="rp-empty">' + esc(text) + '</p>'; }
  function css(name, fallback) { var v = state.panel ? getComputedStyle(state.panel).getPropertyValue(name).trim() : ''; return v || fallback; }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || 'Could not load the reports.'); err.status = res.status; throw err; } return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }

  /* ---------- charts ---------- */
  var NS = 'http://www.w3.org/2000/svg';
  function node(name, attrs, parent, text) { var e = document.createElementNS(NS, name); Object.keys(attrs || {}).forEach(function (k) { if (attrs[k] !== null && attrs[k] !== undefined) e.setAttribute(k, attrs[k]); }); if (text != null) e.textContent = text; if (parent) parent.appendChild(e); return e; }
  function textWidth(s) { return String(s).length * 6.1 + 2; } // 11px Figtree/Codec, close enough to keep labels apart
  // a round scale: 0, 50k, 100k, 150k rather than 0, 63k, 125k
  function scale(lo, hi, ticks) {
    if (hi <= lo) hi = lo + 1;
    var raw = (hi - lo) / ticks, p = Math.pow(10, Math.floor(Math.log10(raw))), f = raw / p;
    var step = (f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10) * p;
    var min = Math.floor(lo / step) * step, max = Math.ceil(hi / step) * step;
    if ((max - min) / step < ticks) max = min + step * ticks;
    return { min: min, max: max, step: step };
  }
  /* spec: { labels, series:[{name, color, values, dash, area, end}], bars, stack, overlay:{name,color,values}, fmt, height, zoom } */
  // a colour pale enough for a column or an area cannot be seen as a line (founder 2026-12-10: the graphs became lines):
  // such a line is drawn dark and dashed, and its key shows the same
  var PALE = { '--chart-data-soft': 1, '--faint': 1 };
  function lineLook(sv) { return PALE[sv.color] ? Object.assign({}, sv, { color: '--chart-data-dark', dash: true }) : sv; }
  /* a pie (founder 2026-12-10: "replace all bars pie graphs and make sure pie graphs fills the tiles"): a ring as big as
     the tile allows beside its key; touch or point at a slice and the middle shows that slice. spec: { items:[{label,
     value, color?}], fmt:'money'|'count', word } */
  var PIE_SHADES = ['--chart-data-dark', '--chart-data', '--chart-data-mid', '--chart-data-soft', '--muted'];
  function drawPie(host) {
    var sp = host.__pie; host.innerHTML = '';
    var fmt = sp.fmt === 'money' ? money : count;
    var items = (sp.items || []).filter(function (x) { return n(x.value) > 0; });
    var total = items.reduce(function (a, x) { return a + n(x.value); }, 0);
    var W = Math.max(200, Math.floor(host.clientWidth || 320)), H = Math.max(sp.min || 170, Math.floor(host.clientHeight || 0));
    host.__w = Math.floor(host.clientWidth); host.__h = H;
    var stack = W < 420; // a narrow tile puts the key under the ring
    var keyH = items.length * 24 + 24;
    var size = Math.floor(stack ? Math.min(W - 24, H - keyH) : Math.min(H - 8, W * 0.5)); size = Math.max(120, size);
    var wrap = document.createElement('div'); wrap.className = 'rp-pie' + (stack ? ' stack' : ''); if (!stack) wrap.style.height = H + 'px'; host.appendChild(wrap);
    var r = 38, c = 2 * Math.PI * r, at = 0, arcs = '';
    items.forEach(function (x, i) {
      var col = x.color || PIE_SHADES[i % PIE_SHADES.length], len = n(x.value) / (total || 1) * c;
      arcs += '<circle cx="50" cy="50" r="' + r + '" fill="none" stroke="var(' + col + ')" stroke-width="18" stroke-dasharray="' + Math.max(0, len - (items.length > 1 ? 0.6 : 0)).toFixed(2) + ' ' + c.toFixed(2) + '" stroke-dashoffset="' + (-at).toFixed(2) + '" transform="rotate(-90 50 50)" data-i="' + i + '" style="cursor:pointer"><title>' + esc(x.label + ': ' + fmt(x.value)) + '</title></circle>';
      at += len;
    });
    if (!items.length) arcs = '<circle cx="50" cy="50" r="' + r + '" fill="none" stroke="var(--line)" stroke-width="18"/>';
    var mid = function (big, small) { return '<text x="50" y="49" text-anchor="middle" class="rp-pie-b">' + esc(big) + '</text><text x="50" y="60" text-anchor="middle" class="rp-pie-s">' + esc(small) + '</text>'; };
    wrap.innerHTML = '<svg viewBox="0 0 100 100" width="' + size + '" height="' + size + '" role="img" aria-label="' + esc(sp.word || '') + '">' + arcs + '<g class="rp-pie-m">' + mid(fmt(total), sp.word || 'in all') + '</g></svg>' +
      '<div class="rp-pie-k">' + items.map(function (x, i) { return '<span data-i="' + i + '"><i style="background:var(' + (x.color || PIE_SHADES[i % PIE_SHADES.length]) + ')"></i><b>' + esc(x.label) + '</b><em>' + esc(fmt(x.value)) + ' · ' + Math.round(n(x.value) / (total || 1) * 100) + '%</em></span>'; }).join('') + '</div>';
    var m = wrap.querySelector('.rp-pie-m'), on = -1;
    var show = function (i) { on = i; if (i < 0) { m.innerHTML = mid(fmt(total), sp.word || 'in all'); } else { var x = items[i]; m.innerHTML = mid(Math.round(n(x.value) / (total || 1) * 100) + '%', x.label.length > 16 ? x.label.slice(0, 15) + '…' : x.label); } Array.prototype.forEach.call(wrap.querySelectorAll('[data-i]'), function (el) { el.style.opacity = i < 0 || +el.getAttribute('data-i') === i ? '' : '.35'; }); };
    wrap.addEventListener('pointerover', function (ev) { if (ev.pointerType !== 'mouse') return; var t = ev.target.closest && ev.target.closest('[data-i]'); show(t ? +t.getAttribute('data-i') : -1); });
    wrap.addEventListener('pointerleave', function (ev) { if (ev.pointerType === 'mouse') show(-1); });
    wrap.addEventListener('pointerdown', function (ev) { var t = ev.target.closest && ev.target.closest('[data-i]'); var i = t ? +t.getAttribute('data-i') : -1; show(i === on ? -1 : i); });
  }
  function pie(items, fmt, word, min) { return '<div class="rp-chart rp-pie-host" data-rp-pie="' + esc(JSON.stringify({ items: items, fmt: fmt === money || fmt === 'money' ? 'money' : 'count', word: word || '', min: min || 170 })) + '" style="min-height:' + (min || 170) + 'px"></div>'; }
  function draw(host) {
    if (host.__pie) return drawPie(host);
    var spec = host.__spec; if (!spec) return;
    // no columns: over time and across groups alike a chart is lines (founder 2026-12-10, after the owner portal:
    // "do the church portal graphs"); a stacked chart draws each part as its own line
    if (spec.bars) { spec = Object.assign({}, spec, { bars: false, stack: false, series: spec.series.map(function (sv, i) { return Object.assign({}, sv, { area: spec.series.length === 1 }); }) }); }
    if (!spec.bars) spec = Object.assign({}, spec, { series: spec.series.map(lineLook) });
    host.innerHTML = '';
    // on screen the charts are as tall as Home's (founder 2026-11-15: "increase the graphs to be bigger like in home");
    // the printed report keeps the compact height so a section still fits its page
    var printing = !!host.closest('.rp-print');
    var W = Math.max(220, Math.floor(host.clientWidth || host.getBoundingClientRect().width || 320)), base = Math.round((spec.height || 150) * (printing ? 1 : 1.6));
    // a big tile is filled by its chart (founder 2026-12-10: "if the tile is big make sure the graphs fills it"): the
    // chart takes the room the card has left below its figures, never less than its own height
    host.style.height = ''; host.style.minHeight = base + 'px';
    var H = printing ? base : Math.max(base, Math.floor(host.clientHeight || 0));
    if (printing) host.style.height = H + 'px';
    host.__w = Math.floor(host.clientWidth); host.__h = H; // redrawn only when the card's width really changes (an open tooltip stays)
    var fmt = spec.fmt || count, labels = spec.labels || [], N = labels.length; if (!N) return;
    var all = []; spec.series.forEach(function (s) { all = all.concat(s.values.filter(function (v) { return v != null; }).map(n)); });
    if (spec.stack) { all = labels.map(function (_, i) { return spec.series.reduce(function (a, s) { return a + n(s.values[i]); }, 0); }); }
    var hi = Math.max.apply(null, all.concat([0])), lo = spec.zoom ? Math.min.apply(null, all) : 0;
    if (spec.zoom && hi > lo) lo = Math.max(0, lo - (hi - lo) * 0.25);
    var sc = spec.max ? { min: 0, max: spec.max, step: spec.max / 4 } : scale(lo, hi || 1, 3);
    var ticks = []; for (var v = sc.min; v <= sc.max + sc.step / 2; v += sc.step) ticks.push(v);
    var left = Math.ceil(Math.max.apply(null, ticks.map(function (t) { return textWidth(fmt(t)); }))) + 8;
    var endSeries = spec.bars ? null : spec.series.filter(function (s) { return s.end !== false && !s.dash; })[0];
    // a week with nothing recorded is a gap, never a drop to 0; the label sits on the last real number
    var lastIdx = function (vals) { for (var q = vals.length - 1; q >= 0; q--) if (vals[q] != null) return q; return -1; };
    var right = endSeries && lastIdx(endSeries.values) >= 0 ? Math.ceil(textWidth(fmt(n(endSeries.values[lastIdx(endSeries.values)])))) + 12 : 6;
    var top = 8, bottom = 22, iw = W - left - right, ih = H - top - bottom;
    var y = function (val) { return top + ih - ((val - sc.min) / (sc.max - sc.min)) * ih; };
    var band = iw / (spec.bars ? N : Math.max(1, N - 1));
    var x = function (i) { return spec.bars ? left + band * i + band / 2 : left + band * i; };
    var root = node('svg', { width: W, height: H, viewBox: '0 0 ' + W + ' ' + H, class: 'rp-svg', role: 'img', 'aria-label': spec.title || '' }, host);
    ticks.forEach(function (t) { var yy = Math.round(y(t)) + 0.5; if (printing) node('line', { x1: left, x2: W - right + (endSeries ? 4 : 0), y1: yy, y2: yy, class: 'rp-gl' }, root); node('text', { x: left - 8, y: yy + 4, 'text-anchor': 'end', class: 'rp-tick' }, root, fmt(t)); });
    // x labels: spaced so they never touch, always ending on the latest, kept inside the chart
    var widest = Math.max.apply(null, labels.map(textWidth)), every = Math.max(1, Math.ceil((widest + 10) / (spec.bars ? band : band || 1)));
    labels.forEach(function (l, i) {
      if ((N - 1 - i) % every) return;
      var half = textWidth(l) / 2, cx = Math.min(Math.max(x(i), half + 1), W - half - 1);
      node('text', { x: cx, y: H - 6, 'text-anchor': 'middle', class: 'rp-tick' }, root, l);
    });
    var tipRows = labels.map(function (_, i) {
      var rows = spec.series.filter(function (sv) { return sv.values[i] != null; }).map(function (sv) { return { name: sv.name, color: sv.color, text: (spec.tipFmt || fmt)(n(sv.values[i])) }; });
      if (spec.stack && rows.length > 1) rows.push({ name: 'Total', color: '--ink', text: (spec.tipFmt || fmt)(spec.series.reduce(function (a, sv) { return a + n(sv.values[i]); }, 0)) });
      if (spec.overlay && spec.overlay.values[i] != null) rows.push({ name: spec.overlay.name, color: spec.overlay.color, text: count(spec.overlay.values[i]) });
      return rows;
    });
    var tipInfo = { top: top, ih: ih, left: left, band: band, N: N, bars: !!spec.bars, x: x, rows: tipRows, titles: spec.titles || labels };
    if (spec.bars) {
      var k = spec.stack ? 1 : spec.series.length, gap = Math.max(2, Math.min(6, band * 0.08));
      var groupW = Math.min(band * 0.72, k * 26), bw = (groupW - gap * (k - 1)) / k;
      labels.forEach(function (lab, i) {
        var base = 0;
        spec.series.forEach(function (s, si) {
          var val = n(s.values[i]); var bx = spec.stack ? x(i) - groupW / 2 : x(i) - groupW / 2 + si * (bw + gap);
          var y0 = spec.stack ? y(base + val) : y(Math.max(val, sc.min)), y1 = spec.stack ? y(base) : y(sc.min);
          // over time, the lead series is pale teal with only the latest period in teal, as on Home and Finance
          // (founder 2026-11-16: "Yes, match Home"); a chart of groups, like ages, has no latest and stays teal
          var tone = !spec.stack && spec.titles && s.color === '--chart-data' && i < labels.length - 1 ? '--chart-data-mid' : s.color;
          var r = node('rect', { x: bx.toFixed(1), y: y0.toFixed(1), width: Math.max(1, (spec.stack ? groupW : bw)).toFixed(1), height: Math.max(val ? 1.5 : 0, y1 - y0).toFixed(1), rx: Math.min(4, bw / 3), fill: css(tone, s.fallback || '#E07A5F') }, root);
          node('title', {}, r, lab + ' · ' + s.name + ': ' + fmt(val));
          // a bar stands on the baseline: rounded at the top only, like the bars on Home and Finance
          if (!spec.stack && y1 - y0 > 3) node('rect', { x: bx.toFixed(1), y: ((y0 + y1) / 2).toFixed(1), width: Math.max(1, bw).toFixed(1), height: ((y1 - y0) / 2).toFixed(1), fill: css(tone, s.fallback || '#E07A5F'), 'pointer-events': 'none' }, root);
          if (spec.stack) base += val;
        });
      });
    } else {
      if (spec.overlay) {
        var ov = spec.overlay, omax = Math.max.apply(null, ov.values.map(n).concat([1])) * 3.2, ow = Math.min(12, band * 0.4);
        // the small count under the main line is a dashed line on its own low scale, not columns (founder 2026-12-10)
        void ow; var ol = lineLook({ color: ov.color }), opts = ov.values.map(function (val, i) { return x(i).toFixed(1) + ',' + (top + ih - (n(val) / omax) * ih).toFixed(1); }).join(' ');
        node('polyline', { points: opts, fill: 'none', stroke: css(ol.color, '#B8735E'), 'stroke-width': 1.6, 'stroke-dasharray': '4 4', 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, root);
      }
      spec.series.forEach(function (s, si) {
        var runs = [], run = [];
        s.values.forEach(function (val, i) { if (val == null) { if (run.length) runs.push(run); run = []; } else run.push([x(i), y(Math.max(n(val), sc.min))]); });
        if (run.length) runs.push(run);
        var last = lastIdx(s.values);
        runs.forEach(function (r) {
          var pts = r.map(function (p) { return p[0].toFixed(1) + ',' + p[1].toFixed(1); }).join(' ');
          if (s.area && r.length > 1) node('polygon', { points: r[0][0].toFixed(1) + ',' + y(sc.min).toFixed(1) + ' ' + pts + ' ' + r[r.length - 1][0].toFixed(1) + ',' + y(sc.min).toFixed(1), fill: css('--chart-data-soft', '#F6DCC8'), opacity: 0.55 }, root);
          if (r.length > 1) node('polyline', { points: pts, fill: 'none', stroke: css(s.color, '#E07A5F'), 'stroke-width': s.dash ? 1.6 : 2.4, 'stroke-dasharray': s.dash ? '4 4' : null, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, root);
        });
        s.values.forEach(function (val, i) { if (val == null) return; var end = i === last && !s.dash; var c = node('circle', { cx: x(i), cy: y(Math.max(n(val), sc.min)), r: end ? 3.8 : 6, fill: end ? css(s.color, '#E07A5F') : 'transparent' }, root); node('title', {}, c, labels[i] + ' · ' + s.name + ': ' + fmt(val)); });
      });
      if (endSeries && lastIdx(endSeries.values) >= 0) { var li = lastIdx(endSeries.values), lv = n(endSeries.values[li]); node('text', { x: x(li) + 8, y: y(Math.max(lv, sc.min)) + 4, class: 'rp-end' }, root, fmt(lv)); }
    }
    if (!host.closest('#rpPrint')) hitLayer(host, root, tipInfo);
  }
  // the values behind any month or week: point at it, tap it, or step with the arrow keys (founder 2026-10-21: "i cant
  // hover over the report graphs to see past numbers"; never hover-only)
  function hitLayer(host, root, g) {
    var guide = node('line', { x1: 0, x2: 0, y1: g.top, y2: g.top + g.ih, class: 'rp-guide', visibility: 'hidden' }, root);
    root.setAttribute('tabindex', '0'); root.setAttribute('focusable', 'true');
    var tip = document.createElement('div'); tip.className = 'rp-tip'; tip.hidden = true; host.appendChild(tip);
    var current = -1;
    var show = function (i) {
      if (i < 0 || i >= g.N) return; current = i;
      var rows = g.rows[i], gx = g.x(i);
      tip.innerHTML = '<b>' + esc(g.titles[i]) + '</b>' + (rows.length ? rows.map(function (r) { return '<span><i style="background:var(' + r.color + ')"></i>' + esc(r.name) + '<em>' + esc(r.text) + '</em></span>'; }).join('') : '<span>Nothing recorded</span>');
      tip.hidden = false;
      var half = tip.offsetWidth / 2, w = host.clientWidth;
      tip.style.left = Math.max(half, Math.min(w - half, gx)) + 'px';
      guide.setAttribute('x1', gx); guide.setAttribute('x2', gx); guide.setAttribute('visibility', 'visible');
    };
    var hide = function () { tip.hidden = true; guide.setAttribute('visibility', 'hidden'); current = -1; };
    var at = function (ev) { var r = root.getBoundingClientRect(), px = ev.clientX - r.left; var i = g.bars ? Math.floor((px - g.left) / g.band) : Math.round((px - g.left) / g.band); return Math.max(0, Math.min(g.N - 1, i)); };
    root.addEventListener('pointermove', function (ev) { if (ev.pointerType === 'mouse') show(at(ev)); });
    root.addEventListener('pointerdown', function (ev) { var i = at(ev); if (ev.pointerType !== 'mouse' && i === current) hide(); else show(i); });
    root.addEventListener('pointerleave', function (ev) { if (ev.pointerType === 'mouse') hide(); });
    root.addEventListener('focus', function () { show(current >= 0 ? current : g.N - 1); });
    root.addEventListener('blur', hide);
    root.addEventListener('keydown', function (ev) { if (ev.key === 'ArrowLeft' || ev.key === 'ArrowRight') { ev.preventDefault(); show(Math.max(0, Math.min(g.N - 1, (current < 0 ? g.N - 1 : current) + (ev.key === 'ArrowLeft' ? -1 : 1)))); } if (ev.key === 'Escape') hide(); });
  }
  function chart(spec) { var id = 'rpc' + Math.random().toString(36).slice(2, 9); chart.queue[id] = spec; return '<div class="rp-chart" data-rp-chart="' + id + '" style="min-height:' + Math.round((spec.height || 150) * 1.6) + 'px"></div>'; }
  chart.queue = {};
  function spark(values) {
    var v = values.map(n), mx = Math.max.apply(null, v.concat([0])), mn = Math.min.apply(null, v.concat([mx]));
    if (!v.length) return '';
    var pts = v.map(function (val, i) { return (2 + i * (86 / Math.max(1, v.length - 1))).toFixed(1) + ',' + (23 - ((val - mn) / ((mx - mn) || 1)) * 20).toFixed(1); }).join(' ');
    return '<svg class="rp-spark" viewBox="0 0 90 26" aria-hidden="true"><polyline points="' + pts + '" fill="none" stroke="var(' + (v[v.length - 1] >= v[0] ? '--chart-data' : '--chart-data-dark') + ')" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg>';
  }
  function legend(items) { return '<div class="rp-legend">' + items.map(lineLook).map(function (it) { return '<span><i class="' + (it.dash ? 'dash' : '') + '" style="' + (it.dash ? 'border-top-color:var(' + it.color + ')' : 'background:var(' + it.color + ')') + '"></i>' + esc(it.name) + '</span>'; }).join('') + '</div>'; }
  function shares(items, fmt, word) { return pie(items, fmt, word); }
  function paintCharts(root) { $$('[data-rp-chart]', root).forEach(function (h) { var id = h.getAttribute('data-rp-chart'); if (chart.queue[id]) { h.__spec = chart.queue[id]; delete chart.queue[id]; } draw(h); }); }

  /* ---------- period ---------- */
  function fyStart() { try { var p = JSON.parse(localStorage.getItem('churpay.financeReports.period') || '{}'); return Math.min(12, Math.max(1, Number(p.financialYearStartMonth || 1) || 1)); } catch (e) { return 1; } }
  function iso(y, m, d) { return y + '-' + String(m + 1).padStart(2, '0') + '-' + String(d).padStart(2, '0'); }
  function range(kind) {
    var now = new Date(), y = now.getFullYear(), m = now.getMonth(), fs = fyStart() - 1;
    if (kind === 'LAST_MONTH') { var pm = m === 0 ? 11 : m - 1, py = m === 0 ? y - 1 : y; return { from: iso(py, pm, 1), to: iso(py, pm, new Date(py, pm + 1, 0).getDate()) }; }
    if (kind === 'QUARTER') { var since = (m - fs + 12) % 12, qs = (fs + Math.floor(since / 3) * 3) % 12, qy = qs <= m ? y : y - 1; return { from: iso(qy, qs, 1), to: iso(y, m, now.getDate()) }; }
    if (kind === 'YEAR') { var sy = m >= fs ? y : y - 1; return { from: iso(sy, fs, 1), to: iso(y, m, now.getDate()) }; }
    return { from: iso(y, m, 1), to: iso(y, m, now.getDate()) };
  }
  function periodWords() { var d = state.data && state.data.period; if (!d) return ''; var f = new Date(d.from + 'T12:00:00'), t = new Date(d.to + 'T12:00:00'); var same = f.getMonth() === t.getMonth() && f.getFullYear() === t.getFullYear(); return same ? f.toLocaleDateString('en-ZA', { month: 'long', year: 'numeric' }) + (t.getDate() < new Date(t.getFullYear(), t.getMonth() + 1, 0).getDate() ? ' to date' : '') : dayLabel(d.from) + ' ' + f.getFullYear() + ' to ' + dayLabel(d.to) + ' ' + t.getFullYear(); }

  /* ---------- pages ---------- */
  function allowed(key) { var a = (state.data && state.data.access) || {}; if (key === 'sent') return (a.sections || []).indexOf('overview') >= 0; return (a.sections || []).indexOf(key) >= 0; }
  function locked(key) { var a = (state.data && state.data.access) || {}; return (a.locked || []).indexOf(key) >= 0; }
  function role() { return String(((state.data || {}).access || {}).role || ''); }

  function overviewPage() {
    var d = state.data, g = d.giving, s = d.services, p = d.people, cards = [];
    if (g) {
      var months = g.months || [];
      cards.push(card('Giving', 'By month, this year against last', '<div class="close-num"><b class="num">' + short(g.total) + '</b><span>' + esc(periodWords()) + ' ' + delta(g.change, 'on last year') + (state.period === 'YEAR' ? '' : '<br>' + short(g.financialYear) + ' this financial year') + '</span></div>' +
        (months.length ? chart({ title: 'Giving by month', height: 190, labels: months.map(function (x) { return monthLabel(x.month); }), titles: months.map(function (x) { return monthTitle(x.month); }), fmt: short, tipFmt: money, series: [{ name: 'This year', color: '--chart-data', values: months.map(function (x) { return x.total; }), area: true }, { name: 'Last year', color: '--faint', dash: true, values: months.map(function (x) { return x.lastYear; }) }] }) + legend([{ name: 'This year', color: '--chart-data' }, { name: 'Last year', dash: true }]) : empty('No gifts yet.')), 'rp-trend'));
    }
    if (s) {
      var weeks = s.weeks || [];
      cards.push(card('Sunday attendance', 'In person each week, last 12 weeks', '<div class="close-num"><b class="num">' + count(s.average) + '</b><span>a Sunday ' + delta(s.change, 'on the 12 weeks before') + (s.onlineAverage ? '<br>' + count(s.onlineAverage) + ' online' : '') + '</span></div>' +
        (s.inPerson && s.inPerson.some(Boolean) ? chart({ title: 'Attendance', labels: weeks.map(dayLabel), titles: weeks.map(function (w) { return 'Week of ' + dayLabel(w); }), series: [{ name: 'In person', color: '--chart-data', values: s.inPerson.map(function (v) { return v > 0 ? v : null; }), area: true }], overlay: { name: 'First-timers', color: '--chart-data-mid', values: s.firstTimers || [] } }) + legend([{ name: 'In person', color: '--chart-data' }, { name: 'First-timers', color: '--chart-data-mid' }]) : empty('No check-ins or headcounts in the last 12 weeks.')), 'rp-trend'));
    }
    if (p) {
      var pm = p.months || [];
      cards.push(card('People', "Everyone on the church's list, 12 months", '<div class="close-num"><b class="num">' + count(p.everyone) + '</b><span>people' + (p.new ? ' <em class="up">+' + count(p.new) + '</em> ' + esc(periodWords()) : '') + '<br>' + count(p.households) + ' households</span></div>' +
        (pm.length ? chart({ title: 'People', zoom: true, labels: pm.map(function (x) { return monthLabel(x.month); }), titles: pm.map(function (x) { return monthTitle(x.month); }), series: [{ name: 'Everyone', color: '--chart-data', values: pm.map(function (x) { return x.everyone; }), area: true }], overlay: { name: 'Joined that month', color: '--chart-data-mid', values: pm.map(function (x) { return x.joined; }) } }) + legend([{ name: 'Everyone', color: '--chart-data' }, { name: 'Joined that month', color: '--chart-data-mid' }]) : empty('No one on the list yet.')), 'rp-trend'));
    }
    var eye = (d.attention || []).map(function (a) {
      if (a.key === 'quiet') return row('ob-coins', a.count ? a.count + ' regular giver' + (a.count === 1 ? ' has' : 's have') + ' gone quiet' : 'No regular giver has gone quiet', a.count ? 'Gave in three or more months last year, nothing in 60 days · about ' + money(a.monthly) + ' a month between them' : 'Everyone who gives regularly gave in the last 60 days', a.count ? 'late' : 'ok', a.count ? 'See who' : 'All well', a.count ? ' data-rp-list="quiet"' : '');
      if (a.key === 'missed') return row('ob-people', a.count ? a.count + (a.count === 1 ? ' person' : ' people') + ' missed the last four Sundays' : 'No regular missed the last four Sundays', a.count ? 'Came most weeks before' + (a.inGroup ? ' · ' + a.inGroup + ' are in a group, so a leader can call' : '') : 'Everyone who comes most weeks was here recently', a.count ? 'late' : 'ok', a.count ? 'See who' : 'All well', a.count ? ' data-rp-list="missed"' : '');
      if (a.key === 'returned') return a.came ? row('ob-greeter', a.back + ' of ' + a.came + ' first-timers came back', Math.round((a.back / a.came) * 100) + '% · first visits from ' + dayLabel(d.people.funnel.from) + ' to ' + dayLabel(d.people.funnel.to) + ', followed to today', a.back / a.came >= 0.4 ? 'ok' : 'wait', Math.round((a.back / a.came) * 100) + '%') : row('ob-greeter', 'No first-timers to follow yet', 'First visits from ' + dayLabel(d.people.funnel.from) + ' to ' + dayLabel(d.people.funnel.to), 'off', 'Quiet');
      if (a.key === 'budget') return row('ob-checklist', 'Budget: ' + a.used + '% of the budget to date spent', a.worst ? a.worst.category + ' is at ' + a.worst.used + '% of its budget to date' : 'Every category is within its budget to date', a.worst ? 'late' : a.used > 100 ? 'wait' : 'ok', a.worst ? 'Over' : a.used > 100 ? 'Watch' : 'On track');
      if (a.key === 'volunteers') return row('ob-shirt', a.count + ' volunteer' + (a.count === 1 ? '' : 's') + ' served every Sunday', 'Worth a rest before they burn out', 'wait', 'Watch');
      return '';
    }).join('');
    var head = '<div class="sunset-page-head"><div><h3>Pastor\'s view</h3><p>' + esc(periodWords()) + ' · the trends and the people behind them</p></div></div>';
    // Giving runs the full width with a tall chart, as Home's giving chart does; attendance and people share the row
    // under it (founder 2026-11-15: "in pastors view can we increase the graphs to be bigger like in home")
    var lead = g ? cards.shift() : '';
    return head + (lead ? '<div class="rp-grid rp-grid-1">' + lead + '</div>' : '') + (cards.length ? '<div class="rp-grid rp-grid-' + cards.length + '">' + cards.join('') + '</div>' : '') + '<div data-rp-ai-host>' + aiCard() + '</div>' + (eye ? card("Needs the pastor's eye", 'Worked out from these numbers · tap a line to see the people', '<div class="rows">' + eye + '</div>', 'rp-wide') : '');
  }

  function givingPage() {
    var g = state.data.giving || {}, months = g.months || [];
    var byFund = (g.byFund || []).map(function (f) { return { label: f.name, value: f.total }; });
    var byMethod = (g.byMethod || []).map(function (f) { return { label: METHOD[f.method] || f.method, value: f.total }; });
    var digital = months.filter(function (x) { return x.digitalShare != null; });
    var last = digital.length ? digital[digital.length - 1].digitalShare : null, first = digital.length ? digital[0].digitalShare : null;
    var top = [
      card('Giving by fund', periodWords() + ' · ' + money(g.total), byFund.length ? shares(byFund, money, 'given') : empty('No gifts in this period.'), 'rp-flat'),
      card('How people give', 'Share given digitally, 12 months', (last != null ? '<div class="close-num"><b class="num">' + last + '%</b><span>digital in ' + esc(monthName(digital[digital.length - 1].month)) + (first != null && digital.length > 1 ? ' · ' + digitalMove(last - first) + ' since ' + esc(monthName(digital[0].month)) : '') + '</span></div>' : '') +
        (digital.length > 1 ? chart({ title: 'Digital share', height: 120, labels: digital.map(function (x) { return monthLabel(x.month); }), titles: digital.map(function (x) { return monthTitle(x.month); }), max: 100, fmt: function (v) { return Math.round(v) + '%'; }, series: [{ name: 'Digital', color: '--chart-data', values: digital.map(function (x) { return x.digitalShare; }), area: true }] }) : '') +
        (byMethod.length ? shares(byMethod, money, 'given') : empty('No gifts in this period.')), 'rp-flat'),
      card('Givers', 'People, not rands · ' + periodWords(), '<div class="kpis two"><div><span>Gave</span><b class="num">' + count(g.givers) + '</b></div><div><span>Give every month</span><b class="num">' + count(g.recurringGivers) + '</b></div></div>' +
        '<div class="kpis two"><div><span>Average gift</span><b class="num">' + money(g.averageGift) + '</b></div><div><span>Gifts</span><b class="num">' + count(g.gifts) + '</b></div></div>' +
        '<div class="rows">' + row('ob-gift', count(g.firstTimeGivers) + ' first-time giver' + (g.firstTimeGivers === 1 ? '' : 's'), 'Their first gift ever was in this period', g.firstTimeGivers ? 'new' : 'off', g.firstTimeGivers ? 'New' : 'None') +
        row('ob-coins', count((state.data.quietGivers || []).length) + ' gone quiet', 'Regular givers, nothing in 60 days', (state.data.quietGivers || []).length ? 'late' : 'ok', (state.data.quietGivers || []).length ? 'See who' : 'All well', (state.data.quietGivers || []).length ? ' data-rp-list="quiet"' : '') + '</div>', 'rp-flat')
    ];
    var rails = [];
    (g.projects || []).forEach(function (x) { rails.push({ name: x.name + ' · ' + money(x.target) + (x.ends ? ' by ' + dayLabel(x.ends) : ''), have: x.raised, target: x.target }); });
    (g.funds || []).forEach(function (x) { rails.push({ name: x.name + ' · ' + money(x.target) + ' a month', have: x.raised, target: x.target }); });
    if (g.pledges && g.pledges.count) rails.push({ name: 'Pledges · ' + count(g.pledges.people) + ' people pledged ' + money(g.pledges.pledged), have: g.pledges.paid, target: g.pledges.pledged, paid: true });
    var railHtml = rails.map(function (r) { var p = r.target ? Math.min(100, Math.round((n(r.have) / r.target) * 100)) : 0, on = Math.round(p / 100 * 12), b = ''; for (var i = 0; i < 12; i++) b += '<i' + (i < on ? ' class="on"' : '') + '></i>'; return '<div><div class="h"><b>' + esc(r.name) + '</b><span class="num">' + money(r.have) + (r.paid ? ' paid' : '') + ' · ' + p + '%</span></div></div>'; }).join('');
    return '<div class="sunset-page-head"><div><h3>Giving</h3><p>Where the money comes from, how people give, and whether giving is healthy.</p></div></div>' +
      '<div class="rp-grid rp-grid-3">' + top.join('') + '</div>' +
      card('Giving by month', 'This year against last, 12 months', months.length ? chart({ title: 'Giving by month', height: 190, labels: months.map(function (x) { return monthLabel(x.month); }), titles: months.map(function (x) { return monthTitle(x.month); }), fmt: short, tipFmt: money, bars: true, series: [{ name: 'Last year', color: '--chart-data-soft', values: months.map(function (x) { return x.lastYear; }) }, { name: 'This year', color: '--chart-data', values: months.map(function (x) { return x.total; }) }] }) + legend([{ name: 'This year', color: '--chart-data' }, { name: 'Last year', color: '--chart-data-soft' }]) : empty('No gifts yet.'), 'rp-wide') +
      (rails.length ? card('Targets and pledges', 'Progress against what the church set', '<div class="rails">' + railHtml + '</div>', 'rp-wide') : '');
  }

  function financePage() {
    var f = state.data.finance || {}, months = f.months || [], b = f.budget || { lines: [] }, r = f.reserves;
    var bal = (f.balances || []).filter(function (x) { return x.balance != null; });
    // like for like: what was spent in the budgeted months so far against those months' budget
    var budgetRows = (b.lines || []).map(function (l) {
      var u = l.used, kind = u == null ? 'off' : u > 110 ? 'late' : u > 100 ? 'wait' : u < 60 ? 'wait' : 'ok';
      var word = u == null ? 'Starts later' : u > 110 ? 'Over' : u > 100 ? 'Watch' : u < 60 ? 'Underspent' : 'On track';
      return '<tr><td>' + esc(l.category) + '</td><td class="r num">' + money(l.budget) + '</td><td class="r num">' + money(l.toDate) + '</td><td class="r num">' + money(l.spent) + '</td><td class="r num">' + (u == null ? '—' : u + '%') + '</td><td class="rp-trendcell">' + spark(l.months || []) + '</td><td>' + stw(kind, word) + '</td></tr>';
    }).join('');
    var fy = new Date(b.from + 'T12:00:00'), fyEnd = new Date(b.to + 'T12:00:00');
    return '<div class="sunset-page-head"><div><h3>Finance</h3><p>Money in against money out, how long the reserves last, and the budget.</p></div><div class="acts"><button type="button" class="chip" data-rp-print="board"><i class="ti ti-file-type-pdf"></i> Board pack</button></div></div>' +
      '<div class="rp-grid rp-grid-2-1">' +
      card('Money in and money out', 'Last six months · giving, other income and expenses', months.length ? chart({ title: 'Money in and out', height: 190, labels: months.map(function (x) { return monthLabel(x.month); }), titles: months.map(function (x) { return monthTitle(x.month); }), fmt: short, tipFmt: money, bars: true, series: [{ name: 'Income', color: '--chart-data', values: months.map(function (x) { return x.income; }) }, { name: 'Expenses', color: '--chart-data-soft', values: months.map(function (x) { return x.expenses; }) }, { name: 'Surplus', color: '--ink', values: months.map(function (x) { return Math.max(0, x.surplus); }) }] }) + legend([{ name: 'Income', color: '--chart-data' }, { name: 'Expenses', color: '--chart-data-soft' }, { name: 'Surplus', color: '--ink' }]) : empty('Nothing recorded yet.'), 'rp-flat') +
      card('Reserves', 'Cash in the bank and how long it lasts', r ? '<div class="close-num"><b class="num">' + (r.months != null ? String(r.months).replace('.', ',') : '—') + '</b><span>months of costs · ' + money(r.balance) + '<br>bank statement of ' + dayLabel(r.asOf) + '</span></div>' + (bal.length > 1 ? chart({ title: 'Bank balance', height: 120, labels: bal.map(function (x) { return monthLabel(x.month); }), titles: bal.map(function (x) { return monthTitle(x.month); }), fmt: short, tipFmt: money, series: [{ name: 'Balance', color: '--chart-data', values: bal.map(function (x) { return x.balance; }), area: true }] }) : '') +
        '<div class="rows">' + row('ob-bank', f.bankInbox ? f.bankInbox + ' bank line' + (f.bankInbox === 1 ? '' : 's') + ' waiting' : 'Every bank line matched', 'Finance › Bank inbox', f.bankInbox ? 'wait' : 'ok', f.bankInbox ? 'Match' : 'Clean') + '</div>'
        : empty('Import a bank statement in Finance and the balance and reserves show here.'), 'rp-flat') + '</div>' +
      card('Budget against actual', 'Financial year ' + MONTHS[fy.getMonth()] + ' ' + fy.getFullYear() + ' to ' + MONTHS[fyEnd.getMonth()] + ' ' + fyEnd.getFullYear() + ' · spending in the budgeted months so far, against their budget', budgetRows ? '<div class="page-table-wrap beta-app-list"><table aria-label="Budget against actual"><thead><tr><th>Category</th><th class="r">Year budget</th><th class="r">Budget to date</th><th class="r">Spent</th><th class="r">Used</th><th>By month</th><th></th></tr></thead><tbody>' + budgetRows + '</tbody></table></div>' : empty('Set a budget in Finance › Budget and it is measured here.'), 'rp-wide') +
      '<p class="rp-fine">Finance › Reports keeps the finance pack, cashbook, trial balance, fund balances, ledger and 18A summary; these pages put the picture on top of them. The financial year starts in ' + MONTHS[fyStart() - 1] + ', as set in Finance › Reports.</p>';
  }

  function peoplePage() {
    var p = state.data.people || {}, fu = p.funnel || {}, m = p.moments || {}, months = p.months || [];
    var steps = [['Came once', fu.came], ['Came back', fu.back], ['Joined a group', fu.grouped], ['Became members', fu.joined]];
    var top = Math.max(1, n(fu.came));
    // where each first-timer is now, one slice each, so the slices add up to everyone who came (founder 2026-12-10: pies)
    void steps; void top;
    var funnel = fu.came ? pie([
      { label: 'Became members', value: n(fu.joined) },
      { label: 'In a group', value: Math.max(0, n(fu.grouped) - n(fu.joined)) },
      { label: 'Came back', value: Math.max(0, n(fu.back) - n(fu.grouped)) },
      { label: 'Came once', value: Math.max(0, n(fu.came) - n(fu.back)), color: '--chart-data-soft' }
    ], count, 'first-timers') : empty('No first-time visitors in those weeks.');
    return '<div class="sunset-page-head"><div><h3>People</h3><p>Is the church growing, who is new, who is drifting, and who is in it.</p></div></div>' +
      '<div class="rp-grid rp-grid-3">' +
      card('From visitor to member', 'First visits from ' + dayLabel(fu.from) + ' to ' + dayLabel(fu.to) + ', followed to today', funnel, 'rp-flat') +
      card('Who is in the church', 'Ages, from date of birth · ' + count(p.withBirthday) + ' with one on record', (p.ages && p.withBirthday ? pie(p.ages.map(function (a) { return { label: a.label, value: a.count }; }), count, 'with a birthday') : empty('Add dates of birth in People and the ages show here.')) +
        '<div class="kpis two"><div><span>Women · men</span><b class="num">' + (n(p.women) + n(p.men) ? Math.round(n(p.women) / (n(p.women) + n(p.men)) * 100) + ' · ' + Math.round(n(p.men) / (n(p.women) + n(p.men)) * 100) : '—') + '</b></div><div><span>Families with children</span><b class="num">' + count(p.families) + '</b></div></div>', 'rp-flat') +
      card('Joined and left', 'People by month, 12 months', months.length ? chart({ title: 'Joined and left', height: 150, bars: true, labels: months.map(function (x) { return monthLabel(x.month); }), titles: months.map(function (x) { return monthTitle(x.month); }), series: [{ name: 'Joined', color: '--chart-data', values: months.map(function (x) { return x.joined; }) }, { name: 'Left or removed', color: '--chart-data-soft', values: months.map(function (x) { return x.left; }) }] }) + legend([{ name: 'Joined', color: '--chart-data' }, { name: 'Left or removed', color: '--chart-data-soft' }]) : empty('No one yet.'), 'rp-flat') + '</div>' +
      card('Moments that matter', periodWords() + ' · from Church Life', '<div class="rows">' +
        row('ob-candle', count(m.decisions) + ' decision' + (m.decisions === 1 ? '' : 's') + ' for Christ', m.decisions ? (m.decisions - m.decisionsOpen) + ' followed up · ' + m.decisionsOpen + ' waiting' : 'Recorded after the altar call', m.decisionsOpen ? 'wait' : m.decisions ? 'ok' : 'off', m.decisionsOpen ? m.decisionsOpen + ' waiting' : m.decisions ? 'Followed up' : 'None') +
        row('ob-mic', count(m.testimonies) + ' testimon' + (m.testimonies === 1 ? 'y' : 'ies'), m.testimoniesShared + ' in a service', m.testimonies ? 'ok' : 'off', m.testimonies ? 'Shared' : 'None') +
        row('ob-pray', count(m.prayers) + ' prayer request' + (m.prayers === 1 ? '' : 's'), count(m.prayed) + ' prayed for or closed', m.prayers && m.prayed < m.prayers ? 'wait' : m.prayers ? 'ok' : 'off', m.prayers ? (m.prayed >= m.prayers ? 'Covered' : (m.prayers - m.prayed) + ' open') : 'None') + '</div>', 'rp-wide');
  }

  function servicesPage() {
    var s = state.data.services || {}, weeks = s.weeks || [], ls = s.lastSunday, colors = ['--chart-data', '--chart-data-mid', '--chart-data-soft'];
    // one colour each: up to three services, then other services, online and children
    var byService = (s.byService || []).map(function (x, i) { var c = x.name === 'Online' ? '--amber' : x.name === 'Children' ? '--chart-data-dark' : x.name === 'Other services' ? '--faint' : colors[i % 3]; return { name: x.name, color: c, values: x.values }; });
    var methods = ls ? (ls.methods || []).map(function (m) { return { label: CHECKIN[m.method] || m.method, value: m.count }; }) : [];
    return '<div class="sunset-page-head"><div><h3>Services</h3><p>Every service, in person and online, and the children\'s church.</p></div></div>' +
      '<div class="rp-grid rp-grid-2-1">' +
      card('Attendance by service', 'Each week, last 12 weeks', byService.length ? chart({ title: 'Attendance by service', height: 200, bars: true, stack: true, labels: weeks.map(dayLabel), titles: weeks.map(function (w) { return 'Week of ' + dayLabel(w); }), series: byService }) + legend(byService) : empty('No services with attendance in the last 12 weeks.'), 'rp-flat') +
      card('The last service day', ls ? longDay(ls.date) : 'Nothing yet', ls ? '<div class="kpis two"><div><span>In person</span><b class="num">' + count(ls.inPerson) + '</b></div><div><span>Online</span><b class="num">' + count(ls.online) + '</b></div></div><div class="kpis two"><div><span>Children</span><b class="num">' + count(ls.children) + '</b></div><div><span>First-timers</span><b class="num">' + count(ls.firstTimers) + '</b></div></div>' +
        (methods.length ? '<div class="rp-subhead">How people checked in</div>' + shares(methods, null, 'checked in') : '') : empty('Check-ins and headcounts show here.'), 'rp-flat') + '</div>' +
      card("Couldn't come", periodWords() + ' · what people told the church', (s.apologies || []).length ? shares(s.apologies.map(function (a) { return { label: a.reason, value: a.count }; }), count, 'apologies') : empty('No one sent an apology in this period.'), 'rp-wide');
  }

  function ministryPage() {
    var mi = state.data.ministry || {}, groups = mi.groups || [], v = mi.volunteers, con = (mi.connected || []).filter(function (x) { return x.share != null; });
    var lastCon = con.length ? con[con.length - 1] : null;
    var table = groups.length ? '<div class="page-table-wrap beta-app-list"><table aria-label="Groups"><thead><tr><th>Group</th><th class="r">Members</th><th class="r">Came</th><th>8 weeks</th><th></th></tr></thead><tbody>' + groups.map(function (g) {
      var word = { up: 'Growing', down: 'Dropping', steady: 'Steady', quiet: 'No meetings' }[g.trend], kind = { up: 'up', down: 'down', steady: 'ok', quiet: 'off' }[g.trend];
      return '<tr><td>' + esc(g.name) + '</td><td class="r num">' + count(g.members) + '</td><td class="r num">' + (g.rate == null ? '—' : g.rate + '%') + '</td><td class="rp-trendcell">' + spark(g.weekly || []) + '</td><td>' + stw(kind, word) + '</td></tr>';
    }).join('') + '</tbody></table></div>' : empty(['admin', 'super', 'pastor'].indexOf(role()) < 0 ? 'You do not lead a group yet.' : 'No groups yet.');
    var leaderOnly = !mi.connected;
    return '<div class="sunset-page-head"><div><h3>' + (leaderOnly ? 'Your groups' : 'Groups and serving') + '</h3><p>' + (leaderOnly ? 'The groups you lead: who came, and the trend.' : 'How many people are connected beyond Sunday, and whether the volunteers are holding up.') + '</p></div></div>' +
      (leaderOnly ? card('Groups', 'Attendance at meetings, last 8 weeks', table, 'rp-wide') + '<div data-rp-ai-host>' + aiCard() + '</div>' :
      '<div class="rp-grid rp-grid-1-2">' +
      card('Connected', 'Sunday regulars who are also in a group or serving', lastCon ? '<div class="close-num"><b class="num">' + lastCon.share + '%</b><span>of ' + count(lastCon.regulars) + ' regulars' + (con.length > 1 ? ' <em class="' + (lastCon.share - con[0].share < 0 ? 'dn' : 'up') + '">' + (lastCon.share - con[0].share > 0 ? '+' : '') + (lastCon.share - con[0].share) + ' pts</em> in ' + con.length + ' months' : '') + '</span></div>' + (con.length > 1 ? chart({ title: 'Connected', height: 120, labels: con.map(function (x) { return monthLabel(x.month); }), titles: con.map(function (x) { return monthTitle(x.month); }), max: 100, fmt: function (val) { return Math.round(val) + '%'; }, series: [{ name: 'Connected', color: '--chart-data', values: con.map(function (x) { return x.share; }), area: true }] }) : '') : empty('Regulars are people who came three or more times in eight weeks.'), 'rp-flat') +
      card('Groups', groups.length + ' group' + (groups.length === 1 ? '' : 's') + ' · attendance at meetings, last 8 weeks', table, 'rp-flat') + '</div>' +
      (v ? card('Volunteers', count(v.serving) + ' people serving · ' + periodWords(), '<div class="kpis two"><div><span>Said yes when asked</span><b class="num">' + (v.yesRate == null ? '—' : v.yesRate + '%') + '</b></div><div><span>Asked to serve</span><b class="num">' + count(v.asked) + '</b></div></div><div class="rows">' +
        row('ob-shirt', count(v.everyWeek) + ' served every service day', v.days ? v.days + ' service day' + (v.days === 1 ? '' : 's') + ' with a roster in this period' : 'No rosters in this period', v.everyWeek ? 'wait' : 'ok', v.everyWeek ? 'Rest' : 'Shared out') +
        row('ob-checklist', count(v.no) + ' said they could not', 'Declined on the roster', v.no ? 'wait' : 'ok', v.no ? 'Re-roster' : 'None') + '</div>', 'rp-wide') : ''));
  }

  function sentPage() {
    var d = state.data, admin = ['admin', 'super'].indexOf(role()) >= 0, on = d.monthly && d.monthly.on;
    return '<div class="sunset-page-head"><div><h3>Reports sent out</h3><p>The numbers go to the people who need them, without anyone building a spreadsheet.</p></div></div>' +
      card('Ready-made reports', 'In the portal look, by email', '<div class="rows">' +
        row('ob-statement', "Pastor's month", 'On the 1st, by email to the pastors and main admins: giving, attendance, people and what needs their eye. A short WhatsApp once Meta approves it.', on ? 'ok' : 'off', on ? 'On' : 'Off') +
        row('ob-cert', 'Board pack', 'This quarter on paper or PDF: giving, finance with the budget, people, services and groups', 'new', 'Download', ' data-rp-print="board" role="button" tabindex="0"') +
        row('ob-church', 'Annual report for the AGM', 'The financial year in numbers, every section, ready to print', 'new', 'Download', ' data-rp-print="year" role="button" tabindex="0"') +
        row('ob-people', 'Group leaders', 'Each leader opens Reports and sees only the groups they lead', 'ok', 'Live') + '</div>' +
        '<div class="rp-actions">' + (admin ? '<button type="button" class="btn ' + (on ? 'ghost' : 'primary') + '" data-rp-monthly="' + (on ? 'off' : 'on') + '">' + (on ? "Stop the Pastor's month" : "Send the Pastor's month on the 1st") + '</button>' : '') +
        '<button type="button" class="btn ghost" data-rp-send-me>Email me last month\'s report now</button></div>', 'rp-wide');
  }

  /* ---------- CHUR AI reads the numbers ---------- */
  function aiText(text) {
    return String(text || '').split(/^##\s+/m).map(function (x) { return x.trim(); }).filter(Boolean).map(function (block) {
      var lines = block.split('\n'), head = lines.shift(), body = lines.map(function (l) { return l.trim(); }).filter(Boolean);
      var bullets = body.filter(function (l) { return /^[-•]\s+/.test(l); }).map(function (l) { return '<li>' + esc(l.replace(/^[-•]\s+/, '')) + '</li>'; }).join('');
      var paras = body.filter(function (l) { return !/^[-•]\s+/.test(l); }).map(function (l) { return '<p>' + esc(l) + '</p>'; }).join('');
      return '<div class="rp-ai-part"><h4>' + esc(head) + '</h4>' + paras + (bullets ? '<ul>' + bullets + '</ul>' : '') + '</div>';
    }).join('');
  }
  function aiCard() {
    var ai = state.ai || {}, r = ai.reading, when = r && r.createdAt ? new Date(r.createdAt).toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }) : '';
    var allowance = ai.allowance ? ai.allowance.used + ' of ' + ai.allowance.limit + ' CHUR AI answers used this month' : '';
    var body = r ? '<div class="rp-ai-text">' + aiText(r.reading) + '</div>' :
      '<div class="rp-ai-empty">' + svg('ob-ask') + '<p>CHUR AI reads this period\'s numbers and tells you what changed, what is worth a look and what to do next. It sees only the figures on these pages, never anyone\'s name.</p></div>';
    var acts = '<div class="rp-actions">' + (ai.busy ? '<button type="button" class="btn primary" disabled>Reading the numbers…</button>' : '<button type="button" class="btn ' + (r ? 'ghost' : 'primary') + '" data-rp-ai-read>' + (r ? 'Read again' : 'Read these numbers') + '</button>') + '</div>';
    var ask = '<form class="rp-ai-ask" data-rp-ai-ask><input type="text" name="q" maxlength="400" placeholder="Ask about these numbers, e.g. why was giving lower in July?" value="' + esc(ai.question || '') + '" aria-label="Ask CHUR AI about these numbers"' + (ai.asking ? ' disabled' : '') + '><button type="submit" class="btn primary"' + (ai.asking ? ' disabled' : '') + '>' + (ai.asking ? 'Thinking…' : 'Ask') + '</button></form>' +
      (ai.answer ? '<div class="rp-ai-answer">' + svg('ob-ask') + '<p>' + esc(ai.answer) + '</p></div>' : '') + (ai.error ? '<p class="rp-ai-error">' + esc(ai.error) + '</p>' : '');
    return card('CHUR AI reads the numbers', (r ? 'Read ' + when + (r.createdBy ? ' · ' + r.createdBy : '') : 'From the figures on these pages only') + (allowance ? ' · ' + allowance : ''), body + acts + ask, 'rp-wide rp-ai' + (r ? '' : ' rp-ai-none'));
  }
  function loadAi() {
    var d = state.data && state.data.period; if (!d) return;
    var key = d.from + '|' + d.to; if (state.ai && state.ai.key === key) return;
    state.ai = { key: key };
    api('/api/admin/reports/pastor/ai?from=' + d.from + '&to=' + d.to + '&fyStart=' + fyStart()).then(function (r) { if (!state.ai || state.ai.key !== key) return; state.ai.reading = r.reading; state.ai.allowance = r.allowance; paintAi(); }).catch(function () {});
  }
  function paintAi() { var host = $('[data-rp-ai-host]', state.panel); if (host) host.innerHTML = aiCard(); }
  function aiPeriod() { var d = state.data.period; return { from: d.from, to: d.to, fyStart: fyStart() }; }
  function aiRead() {
    var ai = state.ai || (state.ai = {}); if (ai.busy) return;
    ai.busy = true; ai.error = ''; paintAi();
    api('/api/admin/reports/pastor/ai/read', { method: 'POST', body: aiPeriod() })
      .then(function (r) { ai.busy = false; ai.reading = r.reading; if (ai.allowance) ai.allowance.used += 1; paintAi(); })
      .catch(function (err) { ai.busy = false; ai.error = err.message; paintAi(); });
  }
  function aiAsk(question) {
    var ai = state.ai || (state.ai = {}); if (ai.asking) return;
    ai.question = question; ai.asking = true; ai.answer = ''; ai.error = ''; paintAi();
    var body = aiPeriod(); body.question = question;
    api('/api/admin/reports/pastor/ai/ask', { method: 'POST', body: body })
      .then(function (r) { ai.asking = false; ai.answer = r.answer; if (ai.allowance) ai.allowance.used += 1; paintAi(); })
      .catch(function (err) { ai.asking = false; ai.error = err.message; paintAi(); });
  }

  function lockedPage(key) {
    var label = (PAGES.filter(function (p) { return p.key === key; })[0] || {}).label || 'This report';
    return '<section class="card beta-guide">' + svg('ob-statement') + '<div class="bg-body"><b>' + esc(label) + ' is on Growth and Church+</b><p>Your plan includes the Pastor\'s view and the Pastor\'s month. The full reports, the board pack and the annual report come with Growth and up.</p><div class="bg-actions"><button type="button" class="btn primary" data-rp-upgrade>See plans</button></div></div></section>';
  }

  /* ---------- the panel ---------- */
  function shell() {
    var a = (state.data && state.data.access) || { sections: [], locked: [] };
    var pages = PAGES.filter(function (p) { return allowed(p.key) || locked(p.key); });
    if (pages.length && !pages.some(function (p) { return p.key === state.page; })) state.page = pages[0].key;
    var d = state.data, g = d && d.giving, s = d && d.services;
    var line = d ? [g ? 'Giving ' + short(g.total) + (g.change != null ? ' (' + pctText(g.change) + ' on last year)' : '') : '', s ? count(s.average) + ' a Sunday' : '', d.people ? count(d.people.everyone) + ' people' : ''].filter(Boolean).join(' · ') : '';
    var eye = d ? (d.attention || []).reduce(function (acc, x) { return acc + ((x.key === 'quiet' || x.key === 'missed') && x.count ? 1 : 0); }, 0) : 0;
    // new look (portal demo): one header card — the report's drawing and the open report's name — with the report
    // pills inside it (beta-sunset.css joins .page-hd-card to the .section-tabs after it)
    var openPage = pages.filter(function (p) { return p.key === state.page; })[0];
    void line; void eye;
    return '<div class="greet sun page-hd-card" data-rp-hero><div class="page-hd">' + svg('ob-statement') + '<h1>' + esc(openPage ? openPage.label : 'Reports') + '</h1></div></div>' +
      '<div class="section-tabs rp-tabs" role="tablist" aria-label="Report sections">' + pages.map(function (p) {
        return '<button type="button" data-section="' + p.key + '" data-rp-page="' + p.key + '" class="' + (p.key === state.page ? 'active sunset-on' : '') + '"><span class="ci"><i class="ti ti-' + (locked(p.key) ? 'lock' : p.icon) + '"></i></span><span class="qa-label">' + esc(p.label) + '</span></button>';
      }).join('') + '</div>' +
      '<div class="rp-period">' + [['MONTH', 'This month'], ['LAST_MONTH', 'Last month'], ['QUARTER', 'Quarter'], ['YEAR', 'Financial year'], ['CUSTOM', 'Custom']].map(function (x) { return '<button type="button" class="chip' + (state.period === x[0] ? ' on' : '') + '" data-rp-period="' + x[0] + '">' + x[1] + '</button>'; }).join('') +
      (state.period === 'CUSTOM' ? '<label class="rp-date">From <input type="date" data-rp-from value="' + esc(state.from) + '"></label><label class="rp-date">To <input type="date" data-rp-to value="' + esc(state.to) + '"></label>' : '') +
      '<span class="rp-sp"></span>' + (allowed('giving') || allowed('people') ? '<button type="button" class="chip" data-rp-print="page"><i class="ti ti-file-type-pdf"></i> Download PDF</button>' : '') + '</div>' +
      '<div class="rp-body" data-rp-body></div>';
  }
  function pageHtml(key) {
    if (locked(key)) return lockedPage(key);
    if (key === 'overview') return overviewPage();
    if (key === 'giving') return givingPage();
    if (key === 'finance') return financePage();
    if (key === 'people') return peoplePage();
    if (key === 'services') return servicesPage();
    if (key === 'ministry') return ministryPage();
    if (key === 'sent') return sentPage();
    return '';
  }
  function render() {
    var panel = state.panel; if (!panel) return;
    if (state.error && !state.data) { panel.innerHTML = '<div class="greet sun"><div><h1>Reports</h1><p>' + esc(state.error) + '</p></div></div>'; return; }
    if (!state.data) { panel.innerHTML = '<div class="greet sun"><div><h1>Reports</h1></div></div>'; if (window.ChurpaySkeleton) panel.appendChild(ChurpaySkeleton.cards(3)); else panel.insertAdjacentHTML('beforeend', '<p class="rp-empty">Loading…</p>'); return; }
    panel.innerHTML = shell();
    renderPage();
  }
  function renderPage() {
    var body = $('[data-rp-body]', state.panel); if (!body) return;
    body.innerHTML = state.loading ? '<p class="rp-empty">Updating…</p>' : pageHtml(state.page);
    paintCharts(body);
    // the header card names the report that is open (founder 2026-11-15: it stayed on "Pastor's view" on every tab)
    var title = $('[data-rp-hero] h1', state.panel), open = PAGES.filter(function (p) { return p.key === state.page; })[0];
    if (title && open) title.textContent = open.label;
    $$('[data-rp-page]', state.panel).forEach(function (b) { var on = b.getAttribute('data-rp-page') === state.page; b.classList.toggle('active', on); b.classList.toggle('sunset-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
  }
  function load() {
    var r = state.period === 'CUSTOM' ? { from: state.from, to: state.to } : range(state.period);
    var key = r.from + '|' + r.to;
    if (state.fetching) return state.fetching; // one request at a time, however often the panel opens
    state.loading = !!state.data; state.error = '';
    if (state.data) renderPage(); else render();
    state.fetching = api('/api/admin/reports/pastor?from=' + encodeURIComponent(r.from) + '&to=' + encodeURIComponent(r.to) + '&fyStart=' + fyStart())
      .then(function (data) { state.data = data; state.loadedKey = key; state.loading = false; state.fetching = null; render(); loadAi(); })
      .catch(function (err) { state.loading = false; state.fetching = null; state.error = err.message || 'Could not load the reports.'; if (state.data) { renderPage(); toast(state.error); } else render(); });
    return state.fetching;
  }
  function peopleList(kind) {
    var d = state.data, list = kind === 'quiet' ? (d.quietGivers || []) : ((d.services || {}).missed || []);
    var title = kind === 'quiet' ? 'Regular givers who have gone quiet' : 'Missed the last four Sundays';
    var sub = kind === 'quiet' ? 'Gave in three or more months last year, nothing in the last 60 days. A call, not a reminder to give.' : 'Came most weeks before. Tap a name to open their record.';
    var html = '<div class="rp-modal" role="dialog" aria-modal="true" aria-label="' + esc(title) + '"><div class="rp-modal-card card"><div class="rp-head"><h3>' + esc(title) + '</h3><div class="sub">' + esc(sub) + '</div></div><div class="rows rp-list">' +
      list.map(function (p) { return '<div' + (p.id ? ' data-person-action="details" data-person-id="' + esc(p.id) + '" role="button" tabindex="0"' : '') + '>' + svg('ob-avatar') + '<span><b>' + esc(p.name) + '</b><small>' + esc(kind === 'quiet' ? 'About ' + money(p.monthly) + ' a month before' : p.inGroup ? 'In a group' : 'Not in a group') + '</small></span>' + (p.id ? stw('new', 'Open') : '') + '</div>'; }).join('') +
      '</div><div class="rp-actions"><button type="button" class="btn primary" data-rp-close>Close</button></div></div></div>';
    var wrap = document.createElement('div'); wrap.innerHTML = html; var modal = wrap.firstChild; document.body.appendChild(modal);
    modal.addEventListener('click', function (ev) { if (ev.target.closest('[data-rp-close]') || ev.target.closest('[data-person-action]')) window.setTimeout(function () { modal.remove(); }, 0); });
  }
  // Download PDF / Board pack / Annual report: the sections on a printable sheet in this same page (no pop-up to be
  // blocked), charts drawn at paper width first, everything else hidden while the browser prints
  function printReport(kind) {
    var go = function () {
      var keys = PAGES.map(function (p) { return p.key; }).filter(function (k) { return k !== 'sent' && allowed(k); });
      if (kind === 'page') keys = [state.page === 'sent' ? 'overview' : state.page];
      // printed in the new look (founder 2026-11-11): the church and what this is at the top, an ink line, the sections,
      // "Made with Churpay" at the foot; /assets/print-doc.css is loaded for print only (ChurpayPrintDoc in beta-app.js)
      var D = window.ChurpayPrintDoc;
      var pageLabel = (PAGES.filter(function (p) { return p.key === keys[0]; })[0] || {}).label;
      var kindWord = kind === 'board' ? 'Board pack' : kind === 'year' ? 'Annual report' : kind === 'page' && keys[0] === 'overview' ? "Pastor's report" : kind === 'page' && pageLabel ? pageLabel + ' report' : 'Reports';
      var churchName = (state.data || {}).churchName || '';
      var title = kindWord + ' · ' + periodWords();
      var host = document.getElementById('rpPrint');
      if (!host) { host = document.createElement('div'); host.id = 'rpPrint'; document.body.appendChild(host); }
      host.className = 'rp-print sunset' + (D ? ' doc' : '');
      var printed = new Date().toLocaleDateString('en-ZA', { day: 'numeric', month: 'long', year: 'numeric' });
      var top = D ? D.head({ org: churchName || 'Church', orgSub: kind === 'board' ? 'For the board' : kind === 'year' ? 'For the year' : 'For the pastor', kind: kindWord, title: periodWords(), meta: 'Printed ' + printed })
        : '<div class="greet sun"><div><h1>' + esc(title) + '</h1><p>' + esc([churchName, 'printed ' + printed].filter(Boolean).join(' · ')) + '</p></div></div>';
      host.innerHTML = top + keys.map(function (k) { return '<div class="rp-print-page">' + pageHtml(k) + '</div>'; }).join('') + (D ? D.foot([churchName, title].filter(Boolean).join(' · ')) : '');
      host.setAttribute('data-drawing', '1');
      paintCharts(host);
      host.removeAttribute('data-drawing');
      var root = document.documentElement, done = function () { root.classList.remove('rp-printing'); window.removeEventListener('afterprint', done); };
      root.classList.add('rp-printing');
      window.addEventListener('afterprint', done);
      var printNow = function () { window.setTimeout(function () { window.print(); window.setTimeout(done, 800); }, 60); };
      if (D && D.ensureSheet) D.ensureSheet(printNow); else printNow();
    };
    if (kind === 'board' || kind === 'year') {
      var keep = { period: state.period, from: state.from, to: state.to };
      state.period = kind === 'board' ? 'QUARTER' : 'YEAR';
      var p = load();
      var back = function () { state.period = keep.period; state.from = keep.from; state.to = keep.to; load(); };
      if (p && p.then) p.then(function () { go(); window.setTimeout(back, 1200); }); else go();
      return;
    }
    go();
  }

  function onClick(ev) {
    var t = ev.target;
    var page = t.closest('[data-rp-page]'); if (page) { ev.preventDefault(); ev.stopPropagation(); state.page = page.getAttribute('data-rp-page'); try { history.replaceState(null, '', '#reports/' + state.page); } catch (e) {} renderPage(); return; }
    var per = t.closest('[data-rp-period]'); if (per) { state.period = per.getAttribute('data-rp-period'); if (state.period === 'CUSTOM' && !state.from) { var r = range('MONTH'); state.from = r.from; state.to = r.to; } render(); if (state.period !== 'CUSTOM') load(); return; }
    var list = t.closest('[data-rp-list]'); if (list) { peopleList(list.getAttribute('data-rp-list')); return; }
    var pr = t.closest('[data-rp-print]'); if (pr) { printReport(pr.getAttribute('data-rp-print')); return; }
    var mo = t.closest('[data-rp-monthly]'); if (mo) { var on = mo.getAttribute('data-rp-monthly') === 'on'; mo.disabled = true; api('/api/admin/reports/pastor/monthly', { method: 'POST', body: { on: on } }).then(function () { state.data.monthly = { on: on }; toast(on ? "The Pastor's month goes out on the 1st." : "The Pastor's month is off."); renderPage(); }).catch(function (err) { mo.disabled = false; toast(err.message); }); return; }
    var me = t.closest('[data-rp-send-me]'); if (me) { me.disabled = true; me.textContent = 'Sending…'; api('/api/admin/reports/pastor/send-me', { method: 'POST' }).then(function (r) { toast('Sent to ' + r.to.join(', ') + '.'); me.textContent = 'Sent'; }).catch(function (err) { me.disabled = false; me.textContent = "Email me last month's report now"; toast(err.message); }); return; }
    if (t.closest('[data-rp-ai-read]')) { aiRead(); return; }
    var up = t.closest('[data-rp-upgrade]'); if (up) { var nav = document.querySelector('#nav button[data-tab="admin"]'); if (nav) nav.click(); window.setTimeout(function () { var b = $$('.panel[data-panel="admin"] .section-tabs button').filter(function (x) { return /subscription/i.test(x.textContent); })[0]; if (b) b.click(); }, 300); }
  }
  function onChange(ev) {
    var f = ev.target.closest('[data-rp-from]'), to = ev.target.closest('[data-rp-to]');
    if (!f && !to) return;
    if (f) state.from = f.value; if (to) state.to = to.value;
    if (/^\d{4}-\d{2}-\d{2}$/.test(state.from) && /^\d{4}-\d{2}-\d{2}$/.test(state.to) && state.from <= state.to) load();
  }
  function onKey(ev) { if ((ev.key === 'Enter' || ev.key === ' ') && ev.target.closest('[data-rp-print],[data-rp-list]')) { ev.preventDefault(); onClick(ev); } }

  var resizeTimer = 0;
  window.addEventListener('resize', function () { window.clearTimeout(resizeTimer); resizeTimer = window.setTimeout(function () { if (state.panel && state.panel.classList.contains('active')) $$('[data-rp-chart]', state.panel).forEach(function (h) { if (Math.floor(h.clientWidth) !== h.__w) draw(h); }); }, 150); });

  function start() {
    var panel = document.querySelector('.panel[data-panel="reports"]'); if (!panel) return;
    state.panel = panel;
    panel.addEventListener('click', onClick);
    panel.addEventListener('change', onChange);
    panel.addEventListener('keydown', onKey);
    panel.addEventListener('submit', function (ev) { var f = ev.target.closest('[data-rp-ai-ask]'); if (!f) return; ev.preventDefault(); var q = String((f.elements.q || {}).value || '').trim(); if (q.length >= 3) aiAsk(q); });
    var m = /^#reports\/([a-z]+)/.exec(location.hash || ''); if (m) state.page = m[1];
    // only when the panel opens (other portal code touches its classes as the mouse moves, which wiped an open tooltip)
    var wasOpen = false;
    var open = function () {
      var isOpen = panel.classList.contains('active'); if (isOpen === wasOpen) return; wasOpen = isOpen; if (!isOpen) return;
      if (!state.data && !state.fetching) load(); else if (state.data) { window.requestAnimationFrame(function () { $$('[data-rp-chart]', panel).forEach(function (h) { if (Math.floor(h.clientWidth) !== h.__w) draw(h); }); }); }
    };
    new MutationObserver(open).observe(panel, { attributes: true, attributeFilter: ['class'] });
    open();
  }
  // every page's charts (Home, Giving, Church Life, Finance use this chart too): drawn when they arrive, and again
  // when their tile changes size, so a chart always fills its tile
  var sizer = window.ResizeObserver ? new ResizeObserver(function (list) { list.forEach(function (e) { var h = e.target; if (!(h.__spec || h.__pie) || h.closest('#rpPrint')) return; if (Math.abs(Math.floor(h.clientWidth) - (h.__w || 0)) > 1 || Math.abs(Math.floor(h.clientHeight) - (h.__h || 0)) > 1) draw(h); }); }) : null;
  function paintNew(root) {
    $$('[data-rp-chart]', root || document).forEach(function (h) { var id = h.getAttribute('data-rp-chart'); if (!chart.queue[id] || !h.isConnected) return; h.__spec = chart.queue[id]; delete chart.queue[id]; draw(h); if (sizer) sizer.observe(h); });
    $$('[data-rp-pie]', root || document).forEach(function (h) { if (h.__pie || !h.isConnected) return; try { h.__pie = JSON.parse(h.getAttribute('data-rp-pie')); } catch (e) { return; } drawPie(h); if (sizer) sizer.observe(h); });
    $$('[data-rp-spec]', root || document).forEach(function (h) { if (h.__spec || !h.isConnected) return; try { var sp = JSON.parse(h.getAttribute('data-rp-spec')); sp.fmt = sp.fmt === 'money' ? money : count; h.__spec = sp; } catch (e) { return; } draw(h); if (sizer) sizer.observe(h); });
  }
  paintNew(document);
  var paintQueued = false;
  new MutationObserver(function () { if (paintQueued) return; paintQueued = true; window.requestAnimationFrame(function () { paintQueued = false; paintNew(document); }); }).observe(document.documentElement, { childList: true, subtree: true });
  window.ChurpayReports = { reload: load, scale: scale, chart: chart, pie: pie, count: count, money: money };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
