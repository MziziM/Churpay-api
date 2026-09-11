/* admin/nexa/nova.js — attribute-driven charts for the Nova pages. Sample data lives in the markup.
   [data-dots='[[full,mid,light],...]']  dot-matrix columns
   [data-gauge='44']                      segmented 270° arc, percent
   [data-rbars='[..]' data-labels='[..]'] rounded bars + trend line (+ optional data-tip selector)
   [data-qr]                              QR stand-in */
function novaDraw() {
  var css = getComputedStyle(document.documentElement);
  var C = function (n, f) { return (css.getPropertyValue(n) || f).trim() || f; };
  var data = C('--data', '#09A895'), soft = C('--data-soft', '#9FDED4'), line = C('--line', '#E7ECEA'), faint = C('--faint', '#9AA3AD'), action = C('--action', '#1B2430');
  function ctx(el) { var dpr = devicePixelRatio || 1, w = el.clientWidth, h = el.clientHeight; if (!w || !h) return null; el.width = w * dpr; el.height = h * dpr; var x = el.getContext('2d'); x.scale(dpr, dpr); x.font = '10px "Codec Pro", system-ui, sans-serif'; return { x: x, w: w, h: h }; }
  function J(s, f) { try { return JSON.parse(s); } catch (e) { return f; } }

  document.querySelectorAll('[data-dots]').forEach(function (dm) {
    if (dm.children.length) return;
    J(dm.getAttribute('data-dots'), []).forEach(function (col) {
      var d = document.createElement('div');
      [['', col[0]], ['d2', col[1] || 0], ['d3', col[2] || 0]].forEach(function (t) { for (var i = 0; i < t[1]; i++) { var s = document.createElement('i'); s.className = t[0]; d.appendChild(s); } });
      dm.appendChild(d);
    });
  });

  document.querySelectorAll('canvas[data-gauge]').forEach(function (g) {
    var r = ctx(g); if (!r) return;
    var pct = parseFloat(g.getAttribute('data-gauge')) / 100, n = 28, cx = r.w / 2, cy = r.h / 2 + 10, rad = Math.min(r.w, r.h) / 2 - 8, start = Math.PI * 0.75, span = Math.PI * 1.5;
    r.x.lineWidth = parseFloat(g.getAttribute('data-width') || 13); r.x.lineCap = 'butt';
    for (var i = 0; i < n; i++) { var a0 = start + (i / n) * span + 0.02, a1 = start + ((i + 1) / n) * span - 0.02; r.x.beginPath(); r.x.strokeStyle = (i / n) < pct ? data : line; r.x.arc(cx, cy, rad, a0, a1); r.x.stroke(); }
  });

  document.querySelectorAll('canvas[data-rbars]').forEach(function (b) {
    var a = ctx(b); if (!a) return;
    var v = J(b.getAttribute('data-rbars'), []), m = J(b.getAttribute('data-labels'), []), max = Math.max.apply(null, v) * 1.15, padB = 18, top = 14, plotH = a.h - padB - top, slot = a.w / v.length, bw = Math.min(26, slot * 0.6), noLine = b.hasAttribute('data-noline');
    v.forEach(function (val, i) {
      var X = i * slot + (slot - bw) / 2, h = (val / max) * plotH, base = top + plotH;
      a.x.fillStyle = i === v.length - 1 ? data : (i % 2 ? soft : data); a.x.globalAlpha = i === v.length - 1 ? 1 : 0.85;
      a.x.beginPath(); a.x.roundRect(X, base - h, bw, h, [bw / 2, bw / 2, 4, 4]); a.x.fill(); a.x.globalAlpha = 1;
      if (m[i]) { a.x.fillStyle = faint; a.x.textAlign = 'center'; a.x.fillText(m[i], X + bw / 2, a.h - 4); }
    });
    if (!noLine) {
      a.x.beginPath(); a.x.strokeStyle = action; a.x.lineWidth = 1.5;
      v.forEach(function (val, i) { var X = i * slot + slot / 2, y = top + plotH - ((val * 0.94) / max) * plotH; i ? a.x.lineTo(X, y) : a.x.moveTo(X, y); });
      a.x.stroke();
      var lx = (v.length - 1) * slot + slot / 2, ly = top + plotH - ((v[v.length - 1] * 0.94) / max) * plotH;
      a.x.beginPath(); a.x.fillStyle = action; a.x.arc(lx, ly, 3.5, 0, Math.PI * 2); a.x.fill();
      var tipSel = b.getAttribute('data-tip'), tip = tipSel && document.querySelector(tipSel); if (tip) { tip.style.left = (lx - 22) + 'px'; tip.style.top = (ly - 26) + 'px'; }
    }
  });

  document.querySelectorAll('canvas[data-qr]').forEach(function (q) {
    var qq = ctx(q); if (!qq) return;
    var cells = 21, s = qq.w / cells, seed = 7;
    for (var y = 0; y < cells; y++) for (var x = 0; x < cells; x++) {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff; var on = (seed >> 8) % 3 === 0;
      var finder = (x < 7 && y < 7) || (x > 13 && y < 7) || (x < 7 && y > 13);
      if (finder) on = (x % 6 === 0 || y % 6 === 0 || x % 6 > 1 && x % 6 < 5 && y % 6 > 1 && y % 6 < 5) && !(x > 13 && x % 6 === 2 && y % 6 === 0);
      if (on) { qq.x.fillStyle = '#111'; qq.x.fillRect(x * s, y * s, s - 0.5, s - 0.5); }
    }
  });
}
if (document.readyState === 'complete') { novaDraw(); } else { window.addEventListener('load', novaDraw); }
window.addEventListener('resize', novaDraw);
document.querySelectorAll('[data-theme-toggle]').forEach(function (b) { b.addEventListener('click', function () { setTimeout(novaDraw, 0); }); });
