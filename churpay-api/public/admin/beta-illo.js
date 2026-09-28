/* beta-illo.js — the Picture field every portal form shares (founder 2026-09-27: churches choose their own
   illustrations for funds, serving teams, events, calendar activities and services).
   Auto (blank) keeps the picture following the name, with the same rules the member app uses, so the preview here
   is what members see. A chosen picture is saved as the record's `illo`. */
(function () {
  var ALL = ['ob-church', 'ob-pray', 'ob-candle', 'ob-bell', 'ob-mic', 'ob-piano', 'ob-guitar', 'ob-drum', 'ob-drumkit', 'ob-bass', 'ob-eguitar', 'ob-keyboard', 'ob-organ', 'ob-violin', 'ob-trumpet', 'ob-trombone', 'ob-sax',
    'ob-djembe', 'ob-tambourine', 'ob-marimba', 'ob-hymnal', 'ob-stand', 'ob-speaker', 'ob-mixer', 'ob-cable', 'ob-lights',
    'ob-projector', 'ob-camera', 'ob-laptop', 'ob-statement', 'ob-cert', 'ob-cal', 'ob-coins', 'ob-gift', 'ob-plate', 'ob-bowl', 'ob-people', 'ob-profile', 'ob-child',
    'ob-house', 'ob-roof', 'ob-window', 'ob-tent', 'ob-globe', 'ob-chair', 'ob-car', 'ob-bus', 'ob-fridge', 'ob-shirt', 'ob-clothes', 'ob-medical', 'ob-tools',
    'ob-generator', 'ob-bank', 'ob-qr', 'ob-more'];
  var WORDS = { 'ob-church': 'Church', 'ob-pray': 'Prayer', 'ob-candle': 'Candle', 'ob-bell': 'Bell', 'ob-mic': 'Mic', 'ob-piano': 'Keys', 'ob-guitar': 'Guitar', 'ob-drum': 'Drum', 'ob-drumkit': 'Drum kit', 'ob-bass': 'Bass guitar', 'ob-eguitar': 'Electric guitar', 'ob-keyboard': 'Keyboard', 'ob-organ': 'Organ', 'ob-violin': 'Violin', 'ob-trumpet': 'Trumpet', 'ob-trombone': 'Trombone', 'ob-sax': 'Saxophone', 'ob-djembe': 'Djembe', 'ob-tambourine': 'Tambourine', 'ob-marimba': 'Marimba', 'ob-hymnal': 'Choir', 'ob-stand': 'Music stand', 'ob-speaker': 'Speaker', 'ob-mixer': 'Sound desk', 'ob-cable': 'Cable', 'ob-lights': 'Lights', 'ob-projector': 'Projector', 'ob-camera': 'Camera', 'ob-laptop': 'Laptop', 'ob-statement': 'Bible', 'ob-cert': 'Certificate', 'ob-cal': 'Calendar', 'ob-coins': 'Coins', 'ob-gift': 'Gift', 'ob-plate': 'Plate', 'ob-bowl': 'Bowl', 'ob-people': 'People', 'ob-profile': 'Person', 'ob-child': 'Child', 'ob-house': 'House', 'ob-roof': 'Roof', 'ob-window': 'Window', 'ob-tent': 'Tent', 'ob-globe': 'Globe', 'ob-chair': 'Chair', 'ob-car': 'Car', 'ob-bus': 'Bus', 'ob-fridge': 'Kitchen', 'ob-shirt': 'Shirt', 'ob-clothes': 'Clothes', 'ob-medical': 'First aid', 'ob-tools': 'Tools', 'ob-generator': 'Power', 'ob-bank': 'Bank', 'ob-qr': 'QR', 'ob-more': 'Other' };
  /* A serving role's picture from its name: the instrument they play, or what they run (founder 2026-09-28). Order matters: bass and
     electric before guitar, organ and piano before keys. No match = '' (the caller keeps its own picture). */
  var ROLE = [[/bass/, 'ob-bass'], [/electric|lead guitar|rhythm guitar|e-?guitar/, 'ob-eguitar'], [/guitar|acoustic|ukulele/, 'ob-guitar'], [/organ/, 'ob-organ'], [/piano|pianist/, 'ob-piano'],
    [/keys|keyboard|synth/, 'ob-keyboard'], [/snare/, 'ob-drum'], [/drum|kit\b/, 'ob-drumkit'], [/djembe|conga|bongo|cajon|percussion/, 'ob-djembe'], [/tambourine|shaker/, 'ob-tambourine'],
    [/marimba|xylophone|vibraphone/, 'ob-marimba'], [/violin|viola|cello|fiddle|strings/, 'ob-violin'], [/trumpet|cornet|bugle|brass/, 'ob-trumpet'], [/trombone|tuba|euphonium|horn/, 'ob-trombone'],
    [/sax/, 'ob-sax'], [/choir|chorister|hymn|soprano|alto|tenor/, 'ob-hymnal'], [/vocal|sing|voice|worship lead|praise lead|\bbvs?\b/, 'ob-mic'],
    [/director|conductor|band ?lead|\bmd\b|music/, 'ob-stand'], [/sound|audio|mix|\bfoh\b/, 'ob-mixer'], [/monitor|speaker|\bpa\b/, 'ob-speaker'], [/light/, 'ob-lights'],
    [/camera|video|stream|photo/, 'ob-camera'], [/slide|projection|propresenter|screen|lyrics/, 'ob-projector']];
  var CAL_KIND = { SERVICE: 'ob-church', EVENT: 'ob-tent', MEETING: 'ob-house', OUTREACH: 'ob-more', CAMP: 'ob-tent', CONFERENCE: 'ob-people', HOLIDAY: 'ob-cal', OTHER: 'ob-cal' };
  var TEAM = [[/choir|chorister/, 'ob-hymnal'], [/brass/, 'ob-trumpet'], [/marimba/, 'ob-marimba'], [/orchestra|strings/, 'ob-violin'], [/worship|praise|music|band|vocal/, 'ob-piano'], [/media|camera|stream|photo|video/, 'ob-camera'], [/sound|audio|tech|production/, 'ob-mixer'], [/kid|child|sunday school|creche|youth/, 'ob-child'], [/park|\bcars?\b|traffic|marshal/, 'ob-car'], [/usher|welcome|greet|door|security/, 'ob-chair'], [/hospitality|tea|coffee|kitchen|catering|food/, 'ob-fridge'], [/prayer|intercess/, 'ob-pray'], [/slide|projector|screen/, 'ob-projector'], [/transport|bus|driver/, 'ob-bus'], [/outreach|mission|evangel/, 'ob-globe'], [/clean|maintenance|facilit/, 'ob-tools'], [/finance|count|offering|money/, 'ob-coins']];

  /* The picture a record gets when nobody chose one — kept the same as the app (sunset.js fundIconId,
     PastorScreens pastorServiceIllo, CalendarScreen KIND_ICON). */
  function auto(kind, text, extra) {
    var s = String(text || '').toLowerCase();
    if (kind === 'fund') {
      var code = String(extra || '').toUpperCase();
      if (code === 'TITHE') return 'ob-coins'; if (code === 'OFFERING') return 'ob-gift'; if (code === 'BUILDING') return 'ob-church'; if (code === 'MISSIONS') return 'ob-globe';
      var F = [[/camp|youth/, 'ob-tent'], [/feed|food|meal/, 'ob-bowl'], [/mission|outreach/, 'ob-globe'], [/build|roof|sanctuary/, 'ob-church'], [/kid|child/, 'ob-child'], [/shirt|merch/, 'ob-shirt'], [/thanks|gift|offering/, 'ob-gift'], [/18a|certificate/, 'ob-cert'], [/event|conference/, 'ob-cal'], [/tithe/, 'ob-coins']];
      for (var i = 0; i < F.length; i++) if (F[i][0].test(s)) return F[i][1];
      return 'ob-more';
    }
    if (kind === 'team') { for (var j = 0; j < TEAM.length; j++) if (TEAM[j][0].test(s)) return TEAM[j][1]; return 'ob-people'; }
    if (kind === 'service') { if (/youth|camp|teen/.test(s)) return 'ob-tent'; if (/kids|children|sunday school/.test(s)) return 'ob-child'; if (/baptism|prayer|family|people/.test(s)) return 'ob-people'; if (/mission|outreach/.test(s)) return 'ob-globe'; return 'ob-church'; }
    if (kind === 'role') { for (var k = 0; k < ROLE.length; k++) if (ROLE[k][0].test(s)) return ROLE[k][1]; return ''; }
    if (kind === 'event') return 'ob-tent';
    if (kind === 'activity') return CAL_KIND[String(extra || 'OTHER').toUpperCase()] || 'ob-cal';
    return 'ob-more';
  }
  function valid(id) { return ALL.indexOf(String(id || '')) >= 0 || /^(ob|il)-[a-z-]{2,30}$/.test(String(id || '')) ? String(id) : ''; }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }

  /* opts: { name:'illo', value, kind, text, extra, autoFrom:'name', extraFrom:'kind', label } */
  function picker(opts) {
    opts = opts || {};
    var value = valid(opts.value), a = auto(opts.kind, opts.text, opts.extra);
    return '<div class="fld illo-field field-wide" data-illo-kind="' + esc(opts.kind || '') + '"' + (opts.autoFrom ? ' data-auto-from="' + esc(opts.autoFrom) + '"' : '') + (opts.extraFrom ? ' data-extra-from="' + esc(opts.extraFrom) + '"' : '') + ' data-extra="' + esc(opts.extra || '') + '">' +
      '<span>' + esc(opts.label || 'Picture · follows the name unless you pick one') + '</span><input type="hidden" name="' + esc(opts.name || 'illo') + '" value="' + esc(value) + '">' +
      '<div class="illo-pick"><button type="button" class="' + (value ? '' : 'on') + '" data-illo-set="" title="Auto: follows the name">' + svg(a) + '<em>Auto</em></button>' +
      ALL.map(function (id) { return '<button type="button" class="' + (value === id ? 'on' : '') + '" data-illo-set="' + id + '" title="' + esc(WORDS[id] || id) + '">' + svg(id) + '</button>'; }).join('') + '</div></div>';
  }
  function refresh(field) {
    var form = field.closest('form') || document;
    var from = field.getAttribute('data-auto-from'), exFrom = field.getAttribute('data-extra-from');
    var textEl = from ? form.querySelector('[name="' + from + '"]') : null, exEl = exFrom ? form.querySelector('[name="' + exFrom + '"]') : null;
    var btn = field.querySelector('[data-illo-set=""]');
    if (btn) btn.innerHTML = svg(auto(field.getAttribute('data-illo-kind'), textEl ? textEl.value : '', exEl ? exEl.value : field.getAttribute('data-extra'))) + '<em>Auto</em>';
  }
  document.addEventListener('click', function (e) {
    var b = e.target.closest && e.target.closest('.illo-field [data-illo-set]'); if (!b) return;
    e.preventDefault();
    var field = b.closest('.illo-field'), input = field.querySelector('input[type="hidden"]');
    if (input) { input.value = b.getAttribute('data-illo-set'); input.dispatchEvent(new Event('change', { bubbles: true })); }
    Array.prototype.forEach.call(field.querySelectorAll('[data-illo-set]'), function (x) { x.classList.toggle('on', x === b); });
  });
  function onType(e) {
    var form = e.target && e.target.form; if (!form || !e.target.name) return;
    Array.prototype.forEach.call(form.querySelectorAll('.illo-field'), function (f) { if (f.getAttribute('data-auto-from') === e.target.name || f.getAttribute('data-extra-from') === e.target.name) refresh(f); });
  }
  document.addEventListener('input', onType);
  document.addEventListener('change', onType);

  window.ChurpayIllos = { ALL: ALL, auto: auto, picker: picker, valid: valid, refresh: refresh };
})();
