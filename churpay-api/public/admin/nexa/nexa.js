/* admin/nexa/nexa.js — rings, stacked bars and tick bars for the Nexa admin home. Sample data. */
function nexaDraw() {
  var css = getComputedStyle(document.documentElement);
  var C = function (n, f) { return (css.getPropertyValue(n) || f).trim() || f; };
  var action = C('--data', '') || C('--action', '#09A895'), tint3 = C('--data-soft', '') || C('--tint-3', '#A9E2D9'), line = C('--line', '#E7ECEA'), faint = C('--faint', '#9AA3AD');

  function ctx(el) {
    var dpr = window.devicePixelRatio || 1, w = el.clientWidth, h = el.clientHeight;
    if (!w || !h) return null;
    el.width = w * dpr; el.height = h * dpr;
    var x = el.getContext('2d'); x.scale(dpr, dpr); x.font = '10px "Codec Pro", system-ui, sans-serif';
    return { x: x, w: w, h: h };
  }

  // rings: data-pct, data-width
  document.querySelectorAll('canvas[data-ring]').forEach(function (el) {
    var r = ctx(el); if (!r) return;
    var pct = parseFloat(el.getAttribute('data-ring')) / 100, lw = parseFloat(el.getAttribute('data-width') || 9);
    var cx = r.w / 2, cy = r.h / 2, rad = Math.min(r.w, r.h) / 2 - lw / 2 - 1;
    r.x.lineWidth = lw; r.x.lineCap = 'round';
    r.x.beginPath(); r.x.strokeStyle = line; r.x.arc(cx, cy, rad, 0, Math.PI * 2); r.x.stroke();
    r.x.beginPath(); r.x.strokeStyle = action; r.x.arc(cx, cy, rad, -Math.PI / 2, -Math.PI / 2 + pct * Math.PI * 2); r.x.stroke();
  });

  // stacked monthly bars
  var el = document.getElementById('givingBars');
  if (el) {
    var a = ctx(el);
    if (a) {
      var months = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep'];
      var settled = [118,126,131,142,138,151,160,166,172], pending = [10,8,12,9,14,11,9,12,14];
      var padL = 28, padB = 18, top = 6, max = 200, plotW = a.w - padL - 4, plotH = a.h - padB - top;
      a.x.fillStyle = faint; a.x.textAlign = 'right';
      [0,50,100,150,200].forEach(function (v) { var y = top + plotH - (v / max) * plotH; a.x.fillText(v ? v + 'k' : '0', padL - 8, y + 3); a.x.strokeStyle = line; a.x.beginPath(); a.x.moveTo(padL, y + .5); a.x.lineTo(a.w - 4, y + .5); a.x.stroke(); });
      var slot = plotW / months.length, bw = Math.min(22, slot * 0.5);
      months.forEach(function (m, i) {
        var X = padL + i * slot + (slot - bw) / 2, hs = (settled[i] / max) * plotH, hp = (pending[i] / max) * plotH, base = top + plotH;
        a.x.fillStyle = tint3; a.x.beginPath(); a.x.roundRect(X, base - hs - hp, bw, hs + hp, 6); a.x.fill();
        a.x.fillStyle = action; a.x.beginPath(); a.x.roundRect(X, base - hs, bw, hs, 6); a.x.fill();
        a.x.fillStyle = faint; a.x.textAlign = 'center'; a.x.fillText(m, X + bw / 2, a.h - 4);
      });
    }
  }

  // tick bar: fill from data-a / data-b percentages
  document.querySelectorAll('.ticks[data-a]').forEach(function (t) {
    if (t.children.length) return;
    var n = 60, pa = Math.round(n * parseFloat(t.getAttribute('data-a')) / 100), pb = Math.round(n * parseFloat(t.getAttribute('data-b') || 0) / 100);
    for (var i = 0; i < n; i++) { var s = document.createElement('i'); if (i < pa) s.className = 'a'; else if (i < pa + pb) s.className = 'b'; t.appendChild(s); }
  });
}
if (document.readyState === 'complete') { nexaDraw(); } else { window.addEventListener('load', nexaDraw); }
window.addEventListener('resize', nexaDraw);
// theme toggle: flips data-theme on <html> and redraws charts with the new tokens
document.querySelectorAll('[data-theme-toggle]').forEach(function (b) {
  b.addEventListener('click', function () {
    var root = document.documentElement, dark = root.getAttribute('data-theme') === 'dark' || (root.getAttribute('data-theme') !== 'light' && matchMedia('(prefers-color-scheme: dark)').matches);
    root.setAttribute('data-theme', dark ? 'light' : 'dark');
    b.querySelector('i').className = dark ? 'ti ti-sun' : 'ti ti-moon';
    nexaDraw();
  });
});
