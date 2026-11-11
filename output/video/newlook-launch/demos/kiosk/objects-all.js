// Sunday objects, the full set: every Churpay illustration redrawn as one black line + one off-register colour plate.
// Each entry: [label, plate, paper, ink, viewBox?]. Paper hides what is behind; plate is the one flat colour; ink is the line.
(function(){
  var I=function(d){return '<path class="ink" d="'+d+'"/>';};
  var note=function(x,y,r){return '<g transform="rotate('+r+' '+(x+34)+' '+(y+20)+')"><rect class="paper ink" x="'+x+'" y="'+y+'" width="68" height="40" rx="3"/><rect class="ink" x="'+(x+5)+'" y="'+(y+5)+'" width="58" height="30" rx="2"/></g>';};
  var O={
  // ===== giving and money =====
  'ob-coins':['Tithe','','',
    '<rect class="paper ink" x="24" y="24" width="60" height="36" rx="4"/><rect class="paper ink" x="12" y="36" width="60" height="36" rx="4"/><circle class="plate" cx="42" cy="54" r="9"/><circle class="ink" cx="42" cy="54" r="9"/><path class="ink" d="M20 44h6M58 64h6"/>'],
  'ob-gift':['Gift','<rect class="plate" x="22" y="46" width="52" height="32" rx="2"/>','',
    '<rect class="ink" x="22" y="46" width="52" height="32" rx="2"/><rect class="paper ink" x="18" y="34" width="60" height="12" rx="2"/>'+I('M48 34v44M48 34c-6-10-18-10-14-2 2 3 8 2 14 2zM48 34c6-10 18-10 14-2-2 3-8 2-14 2z')],
  'ob-cert':['18A certificate','<circle class="plate" cx="62" cy="64" r="9"/>','',
    '<rect class="ink" x="24" y="14" width="48" height="66" rx="3"/>'+I('M34 28h28M34 37h28M34 46h18M57 71l-3 13 6-4 4 5 2-14')+'<circle class="paper ink" cx="62" cy="64" r="9"/>'+I('M59 64l2 2 4-4')],
  'ob-statement':['Statement','<rect class="plate" x="48" y="62" width="20" height="10" rx="1"/>','',
    I('M24 12h36l12 12v62H24zM60 12v12h12M32 34h32M32 42h32M32 50h24M32 67h10')+'<rect class="ink" x="48" y="62" width="20" height="10" rx="1"/>'],
  'ob-bank':['Bank','<path class="plate" d="M16 36 48 18l32 18z"/>','',
    I('M16 36 48 18l32 18zM16 36h64M26 42v26M40 42v26M56 42v26M70 42v26M20 72h56M14 78h68')],
  'ob-globe':['Missions','<circle class="plate" cx="48" cy="48" r="26"/>','',
    '<circle class="ink" cx="48" cy="48" r="26"/><ellipse class="ink" cx="48" cy="48" rx="11" ry="26"/>'+I('M22 48h52M26 35c14 5 30 5 44 0M26 61c14-5 30-5 44 0')],
  'ob-qr':['QR code','<rect class="plate" x="24" y="24" width="16" height="16" rx="2"/>','',
    '<rect class="ink" x="18" y="18" width="60" height="60" rx="4"/><rect class="ink" x="24" y="24" width="16" height="16" rx="2"/><rect class="ink" x="56" y="24" width="16" height="16" rx="2"/><rect class="ink" x="24" y="56" width="16" height="16" rx="2"/><rect class="solid" x="29" y="29" width="6" height="6"/><rect class="solid" x="61" y="29" width="6" height="6"/><rect class="solid" x="29" y="61" width="6" height="6"/>'+I('M48 24v8M48 40h6M56 48v6M64 56h8M56 64v8M48 48v20M66 66h6')],
  'il-counter':['Counting the cash','<rect class="plate" x="88" y="40" width="26" height="30" rx="3"/>','',
    I('M8 72h134M18 72v24M132 72v24')+note(18,40,-6)+'<rect class="paper ink" x="24" y="46" width="56" height="24" rx="3"/><circle class="ink" cx="52" cy="58" r="6"/>'+
    '<rect class="ink" x="88" y="40" width="26" height="30" rx="3"/><rect class="ink" x="92" y="44" width="18" height="7" rx="1"/>'+I('M93 57h3M99 57h3M105 57h3M93 63h3M99 63h3M105 63h3')+
    '<ellipse class="paper ink" cx="128" cy="66" rx="10" ry="3"/><ellipse class="paper ink" cx="128" cy="61" rx="10" ry="3"/><ellipse class="paper ink" cx="128" cy="56" rx="10" ry="3"/>','0 0 150 104'],
  'il-give':['Thank you','<path class="plate" d="M75 84C45 66 41 44 55 35c8-6 16-2 20 6 4-8 12-12 20-6 14 9 10 31-20 49z"/>','',
    I('M75 84C45 66 41 44 55 35c8-6 16-2 20 6 4-8 12-12 20-6 14 9 10 31-20 49zM75 20v-7M55 24l-5-6M95 24l5-6M42 40h-7M108 40h7'),'0 0 150 104'],

  // ===== church life =====
  'ob-church':['Church','<path class="plate" d="M26 78V46l22-20 22 20v32z"/>','',
    I('M26 78V46l22-20 22 20v32M42 78V65a6 6 0 0 1 12 0v13M48 12v14M42 18h12M12 78h72')+'<circle class="ink" cx="48" cy="46" r="5"/>'],
  'ob-house':['Home','<rect class="plate" x="26" y="48" width="44" height="30"/>','',
    I('M18 50 48 24l30 26M26 44v34h44V44M62 36V26h8v16M10 78h76')+'<rect class="ink" x="42" y="58" width="12" height="20" rx="1"/><rect class="ink" x="30" y="54" width="8" height="8" rx="1"/>'],
  'ob-cal':['Calendar','<rect class="plate" x="54" y="54" width="12" height="10" rx="1"/>','',
    '<rect class="ink" x="18" y="24" width="60" height="52" rx="4"/>'+I('M18 38h60M34 18v12M62 18v12M30 48h4M46 48h4M62 48h4M30 58h4M46 58h4M30 68h4M46 68h4')+'<rect class="ink" x="54" y="54" width="12" height="10" rx="1"/>'],
  'ob-clock':['Time','<circle class="plate" cx="48" cy="52" r="22"/>','<circle class="paper" cx="48" cy="52" r="24"/>',
    '<circle class="paper ink" cx="28" cy="28" r="8"/><circle class="paper ink" cx="68" cy="28" r="8"/><circle class="ink" cx="48" cy="52" r="24"/>'+I('M48 52V38M48 52l10 6M34 72l-6 8M62 72l6 8M48 28v-6M43 22h10')],
  'ob-checklist':['Checklist','<rect class="plate" x="36" y="12" width="24" height="12" rx="3"/>','',
    '<rect class="ink" x="22" y="18" width="52" height="66" rx="4"/><rect class="paper ink" x="36" y="12" width="24" height="12" rx="3"/><rect class="ink" x="32" y="34" width="8" height="8" rx="1"/><rect class="ink" x="32" y="50" width="8" height="8" rx="1"/><rect class="ink" x="32" y="66" width="8" height="8" rx="1"/>'+I('M33 38l3 3 5-6M33 54l3 3 5-6M46 38h20M46 54h20M46 70h14')],
  'ob-people':['Groups','<circle class="plate" cx="48" cy="48" r="15"/>','',
    '<circle class="ink" cx="48" cy="48" r="15"/>'+[0,72,144,216,288].map(function(d){return '<rect class="ink" x="43" y="16" width="10" height="8" rx="2.5" transform="rotate('+d+' 48 48)"/>';}).join('')+I('M42 46h12M42 51h8')],
  'ob-child':['Children','<rect class="plate" x="37" y="30" width="22" height="22" rx="2"/>','<rect class="paper" x="26" y="52" width="22" height="22" rx="2"/><rect class="paper" x="48" y="52" width="22" height="22" rx="2"/>',
    '<rect class="ink" x="26" y="52" width="22" height="22" rx="2"/><rect class="ink" x="48" y="52" width="22" height="22" rx="2"/><rect class="ink" x="37" y="30" width="22" height="22" rx="2"/>'+I('M33 58l8 10M41 58l-8 10M59 57v12M53 63h12M44 41h8M16 74h64')],
  'ob-pray':['Prayer','<path class="plate" d="M48 20c7 9 7 15 0 20-7-5-7-11 0-20z"/>','<rect class="paper" x="39" y="44" width="18" height="34" rx="2"/>',
    I('M48 20c7 9 7 15 0 20-7-5-7-11 0-20zM48 40v4')+'<rect class="ink" x="39" y="44" width="18" height="34" rx="2"/>'+I('M39 52c3 0 3 6 6 6s2-6 6-6M26 78h44M28 82c6 3 34 3 40 0')],
  'ob-candle':['Candles','<path class="plate" d="M32 30c5 6 5 10 0 13-5-3-5-7 0-13zM48 20c5 6 5 10 0 13-5-3-5-7 0-13zM64 34c5 6 5 10 0 13-5-3-5-7 0-13z"/>','',
    I('M32 30c5 6 5 10 0 13-5-3-5-7 0-13zM48 20c5 6 5 10 0 13-5-3-5-7 0-13zM64 34c5 6 5 10 0 13-5-3-5-7 0-13z')+'<rect class="paper ink" x="26" y="46" width="12" height="32" rx="2"/><rect class="paper ink" x="42" y="36" width="12" height="42" rx="2"/><rect class="paper ink" x="58" y="50" width="12" height="28" rx="2"/>'+I('M16 78h64')],
  'ob-bell':['Notifications','<circle class="plate" cx="66" cy="24" r="7"/>','',
    I('M30 64V48a18 18 0 0 1 36 0v16l6 6H24zM42 74a6 6 0 0 0 12 0M48 30v-6')+'<circle class="ink" cx="66" cy="24" r="7"/>'],
  'ob-greeter':['Volunteer','<rect class="plate" x="34" y="40" width="28" height="10" rx="2"/>','<rect class="paper" x="34" y="40" width="28" height="40" rx="3"/>',
    I('M36 12l12 28 12-28')+'<rect class="ink" x="34" y="40" width="28" height="40" rx="3"/>'+I('M44 45h8M40 60h16M40 68h10')],
  'ob-profile':['Member card','<circle class="plate" cx="34" cy="44" r="9"/>','',
    '<rect class="ink" x="14" y="26" width="68" height="46" rx="5"/><circle class="ink" cx="34" cy="44" r="9"/>'+I('M22 64c2-8 22-8 24 0M54 40h20M54 48h20M54 56h12')],
  'ob-avatar':['Profile picture','<circle class="plate" cx="48" cy="48" r="28"/>','',
    '<circle class="ink" cx="48" cy="48" r="30"/><circle class="paper ink" cx="48" cy="40" r="10"/>'+I('M30 70c4-14 32-14 36 0')],
  'ob-ask':['Ask','<path class="plate" d="M18 24h60a6 6 0 0 1 6 6v30a6 6 0 0 1-6 6H40l-14 12V66h-8a6 6 0 0 1-6-6V30a6 6 0 0 1 6-6z"/>','',
    I('M18 24h60a6 6 0 0 1 6 6v30a6 6 0 0 1-6 6H40l-14 12V66h-8a6 6 0 0 1-6-6V30a6 6 0 0 1 6-6zM42 38a6 6 0 1 1 8 6c-2 1-2 3-2 5')+'<circle class="solid" cx="48" cy="56" r="1.8"/>'],
  'ob-more':['More','<rect class="plate" x="52" y="22" width="22" height="22" rx="6"/>','',
    '<rect class="ink" x="22" y="22" width="22" height="22" rx="6"/><rect class="ink" x="52" y="22" width="22" height="22" rx="6"/><rect class="ink" x="22" y="52" width="22" height="22" rx="6"/><rect class="ink" x="52" y="52" width="22" height="22" rx="6"/>'],
  'ob-hymnal':['Hymn book','<rect class="plate" x="24" y="14" width="10" height="70"/>','',
    '<rect class="ink" x="24" y="14" width="48" height="70" rx="3"/>'+I('M32 14v70M52 32v22M45 39h14M60 84v8l3-3 3 3v-8')],
  'il-greeter':['Welcome','<rect class="plate" x="44" y="22" width="34" height="60"/>','',
    I('M40 84V18h42v66M30 84h96')+'<path class="paper ink" d="M82 18l-22 8v62l22-4z"/><circle class="solid" cx="66" cy="56" r="1.8"/><rect class="ink" x="88" y="84" width="28" height="6" rx="1"/>'+
    '<path class="paper ink" d="M104 70h14l-3 14h-8z"/>'+I('M111 70c-6-8-2-16 0-20 2 4 6 12 0 20M111 70c4-6 10-8 12-8'),'0 0 150 104'],
  'il-notes':['Notes','<rect class="plate" x="38" y="22" width="52" height="64" rx="3"/>','',
    '<rect class="paper ink" x="38" y="22" width="52" height="64" rx="3"/>'+I('M38 30h-4M38 42h-4M38 54h-4M38 66h-4M38 78h-4M48 38h32M48 48h32M48 58h24')+
    '<g transform="rotate(35 104 54)"><rect class="paper ink" x="100" y="22" width="8" height="56" rx="2"/>'+I('M100 78l4 8 4-8M100 30h8')+'</g>'+
    '<path class="paper ink" d="M112 70h20v14a6 6 0 0 1-6 6h-8a6 6 0 0 1-6-6z"/>'+I('M132 74c6 0 6 8 0 8M10 92h130'),'0 0 150 104'],
  'il-support':['Help desk','<path class="plate" d="M84 24h44a6 6 0 0 1 6 6v18a6 6 0 0 1-6 6h-24l-10 8v-8h-10a6 6 0 0 1-6-6V30a6 6 0 0 1 6-6z"/>','',
    I('M28 62V52a26 26 0 0 1 52 0v10')+'<rect class="paper ink" x="20" y="56" width="14" height="22" rx="5"/><rect class="paper ink" x="74" y="56" width="14" height="22" rx="5"/>'+I('M81 78c0 10-10 14-22 14')+'<rect class="ink" x="50" y="88" width="10" height="7" rx="3"/>'+
    I('M84 24h44a6 6 0 0 1 6 6v18a6 6 0 0 1-6 6h-24l-10 8v-8h-10a6 6 0 0 1-6-6V30a6 6 0 0 1 6-6zM90 34h36M90 42h24'),'0 0 150 104'],
  'il-growth':['Growth','<rect class="plate" x="94" y="30" width="12" height="40"/>','',
    '<rect class="ink" x="30" y="14" width="90" height="62" rx="3"/>'+I('M75 76l-22 22M75 76l22 22M75 76v20M75 14V8')+
    '<rect class="ink" x="42" y="54" width="12" height="16"/><rect class="ink" x="60" y="46" width="12" height="24"/><rect class="ink" x="78" y="38" width="12" height="32"/><rect class="ink" x="94" y="30" width="12" height="40"/>'+I('M40 70h72'),'0 0 150 104'],
  'il-clerk':['Office','<rect class="plate" x="40" y="44" width="34" height="8"/>','',
    I('M8 64h134M18 64v32M132 64v32')+'<rect class="paper ink" x="36" y="50" width="38" height="14" rx="1"/><rect class="paper ink" x="40" y="44" width="34" height="8" rx="1"/><rect class="paper ink" x="34" y="56" width="40" height="8" rx="1"/>'+
    I('M110 64V44l-12-16M98 28l-12 6 8 10 10-6zM104 64h14')+'<path class="paper ink" d="M84 50h14v10a4 4 0 0 1-4 4h-6a4 4 0 0 1-4-4z"/>','0 0 150 104'],
  'il-keys':['Keys','<circle class="plate" cx="50" cy="40" r="14"/>','',
    '<circle class="ink" cx="50" cy="40" r="16"/>'+
    '<g transform="rotate(20 50 40)"><circle class="paper ink" cx="74" cy="46" r="11"/><circle class="ink" cx="74" cy="46" r="4"/>'+I('M85 46h40v8M113 46v6M119 46v4')+'</g>'+
    '<g transform="rotate(70 50 40)"><rect class="paper ink" x="62" y="34" width="20" height="16" rx="5"/>'+I('M82 42h30v7M104 42v5')+'</g>','0 0 150 104'],
  'il-camper':['Camp','<path class="plate" d="M58 22 96 84H58z"/>','',
    I('M20 84 58 22l38 62zM58 22v-10l12 4-12 4M48 84l10-22 10 22M8 84h134')+
    '<path class="plate" d="M118 60c7 8 7 14 0 18-7-4-7-10 0-18z"/>'+I('M118 60c7 8 7 14 0 18-7-4-7-10 0-18zM104 86l28-8M104 78l28 8'),'0 0 150 104'],
  'il-builder':['Building work','<path class="plate" d="M30 60 75 24l45 36z"/>','',
    I('M30 60 75 24l45 36zM75 24v36M52 42l23 18 23-18M20 60h110M34 60v28M116 60v28')+
    '<g transform="rotate(-30 120 82)"><rect class="paper ink" x="116" y="66" width="6" height="28" rx="2"/><rect class="paper ink" x="108" y="60" width="22" height="9" rx="2"/></g>'+
    '<rect class="paper ink" x="26" y="86" width="44" height="6" rx="1"/><rect class="paper ink" x="30" y="80" width="40" height="6" rx="1"/>','0 0 150 104'],
  'ob-tent':['Camp','<path class="plate" d="M48 24 80 76H48z"/>','',
    I('M16 76 48 24l32 52zM40 76l8-22 8 22M8 76h80M48 24v-8l10 4-10 4')],
  'ob-roof':['Projects','<path class="plate" d="M14 62 48 30l34 32z"/>','',
    I('M14 62 48 30l34 32zM48 30v32M31 46l17 16 17-16M10 62h76M20 62v14M76 62v14')],
  'ob-window':['Repairs','<rect class="plate" x="28" y="24" width="19" height="23"/>','',
    '<rect class="ink" x="22" y="18" width="52" height="60" rx="2"/>'+I('M48 18v60M22 48h52M16 78h64M60 26l-4 7 6 4-4 7')],

  // ===== giving to people in need =====
  'ob-bowl':['Feeding scheme','<path class="plate" d="M18 50h60c0 15-12 26-30 26S18 65 18 50z"/>','',
    I('M18 50h60c0 15-12 26-30 26S18 65 18 50zM40 76v4h16v-4M38 40c-4-5 4-8 0-14M50 40c-4-5 4-8 0-14M62 40c-4-5 4-8 0-14M74 50 86 30')],
  'ob-plate':['Meals','<circle class="plate" cx="48" cy="50" r="15"/>','',
    '<circle class="ink" cx="48" cy="50" r="24"/><circle class="ink" cx="48" cy="50" r="15"/>'+I('M14 28v12M10 28v8a4 4 0 0 0 8 0v-8M14 44v34M82 28c-6 6-6 20 0 22v28')],
  'ob-clothes':['Clothes','<rect class="plate" x="24" y="30" width="48" height="16" rx="3"/>','',
    '<rect class="paper ink" x="20" y="62" width="56" height="14" rx="3"/><rect class="paper ink" x="22" y="46" width="52" height="16" rx="3"/><rect class="ink" x="24" y="30" width="48" height="16" rx="3"/>'+I('M42 30l6 6 6-6M12 76h72')],
  'ob-shirt':['T-shirts','<path class="plate" d="M34 18 22 24 12 38l12 8 4-6v40h40V40l4 6 12-8-10-14-12-6c-2 8-26 8-28 0z"/>','',
    I('M34 18 22 24 12 38l12 8 4-6v40h40V40l4 6 12-8-10-14-12-6c-2 8-26 8-28 0zM28 40v-8M68 40v-8')],
  'ob-medical':['Medical','<path class="plate" d="M42 44h12v10h10v12H54v10H42V66H32V54h10z"/>','',
    '<rect class="ink" x="16" y="32" width="64" height="48" rx="5"/>'+I('M38 32v-8h20v8M42 44h12v10h10v12H54v10H42V66H32V54h10z')],

  // ===== equipment =====
  'ob-laptop':['Laptop','<rect class="plate" x="24" y="24" width="48" height="30"/>','',
    '<rect class="ink" x="20" y="20" width="56" height="38" rx="3"/><rect class="ink" x="24" y="24" width="48" height="30"/>'+I('M10 64h76l-6 8H16zM42 68h12')],
  'ob-projector':['Projector','<circle class="plate" cx="30" cy="54" r="10"/>','',
    '<rect class="ink" x="14" y="40" width="60" height="28" rx="6"/><circle class="paper ink" cx="30" cy="54" r="10"/><circle class="ink" cx="30" cy="54" r="4"/>'+I('M50 48h16M50 54h16M50 60h16M20 68v4M68 68v4M74 48l14-10M74 60l14 10')],
  'ob-camera':['Camera','<circle class="plate" cx="48" cy="54" r="12"/>','',
    I('M14 38a6 6 0 0 1 6-6h14l4-8h20l4 8h14a6 6 0 0 1 6 6v32a6 6 0 0 1-6 6H20a6 6 0 0 1-6-6z')+'<circle class="ink" cx="48" cy="54" r="16"/><circle class="ink" cx="48" cy="54" r="7"/><rect class="ink" x="66" y="38" width="8" height="5" rx="1"/>'],
  'ob-lights':['Stage lights','<path class="plate" d="M66 36 90 22v28z"/>','',
    I('M24 24h28l12 12-12 12H24zM34 48v10M34 58v24M22 86l12-4 12 4M70 30l14-7M70 42l14 7')+'<circle class="ink" cx="36" cy="36" r="6"/>'],
  'ob-speaker':['Speaker','<circle class="plate" cx="48" cy="60" r="14"/>','',
    '<rect class="ink" x="26" y="12" width="44" height="72" rx="5"/><circle class="ink" cx="48" cy="30" r="8"/><circle class="ink" cx="48" cy="60" r="16"/><circle class="ink" cx="48" cy="60" r="5"/>'+I('M78 46c6 6 6 14 0 20M84 40c10 10 10 22 0 32')],
  'ob-mic':['Worship team','<rect class="plate" x="40" y="14" width="16" height="30" rx="8"/>','',
    '<rect class="ink" x="40" y="14" width="16" height="30" rx="8"/>'+I('M40 26h6M40 32h6M32 36a16 16 0 0 0 32 0M48 52v20M36 78h24')],
  'ob-cable':['Cables','<rect class="plate" x="62" y="18" width="18" height="12" rx="2"/>','',
    '<ellipse class="ink" cx="40" cy="58" rx="24" ry="16"/><ellipse class="ink" cx="40" cy="58" rx="17" ry="11"/><ellipse class="ink" cx="40" cy="58" rx="10" ry="6"/>'+I('M64 58c12 0 10-20 7-28M66 18v-6M76 18v-6')+'<rect class="ink" x="62" y="18" width="18" height="12" rx="2"/>'],
  'ob-mixer':['Sound desk','<rect class="plate" x="12" y="26" width="72" height="14" rx="5"/>','',
    '<rect class="ink" x="12" y="26" width="72" height="50" rx="5"/>'+I('M12 40h72M26 48v22M40 48v22M54 48v22M68 48v22')+'<circle class="ink" cx="26" cy="33" r="3"/><circle class="ink" cx="40" cy="33" r="3"/><circle class="ink" cx="54" cy="33" r="3"/><circle class="ink" cx="68" cy="33" r="3"/>'+
    '<rect class="paper ink" x="22" y="56" width="8" height="5" rx="1"/><rect class="paper ink" x="36" y="50" width="8" height="5" rx="1"/><rect class="paper ink" x="50" y="62" width="8" height="5" rx="1"/><rect class="paper ink" x="64" y="52" width="8" height="5" rx="1"/>'],
  'ob-switch':['Power','<circle class="plate" cx="48" cy="48" r="13"/>','',
    '<rect class="ink" x="22" y="22" width="52" height="52" rx="8"/><circle class="ink" cx="48" cy="48" r="15"/><rect class="solid" x="41" y="42" width="3" height="9" rx="1"/><rect class="solid" x="52" y="42" width="3" height="9" rx="1"/>'+I('M46 56h4')],
  'ob-generator':['Generator','<rect class="plate" x="20" y="40" width="30" height="24" rx="2"/>','',
    I('M14 34V26h68v8')+'<rect class="ink" x="14" y="34" width="68" height="38" rx="4"/><rect class="ink" x="56" y="42" width="18" height="16" rx="2"/><circle class="ink" cx="65" cy="50" r="4"/><circle class="paper ink" cx="22" cy="76" r="6"/>'+I('M20 44h28M20 52h28M20 60h28M72 72v8')],
  'ob-fridge':['Fridge','<rect class="plate" x="26" y="10" width="44" height="28" rx="5"/>','',
    '<rect class="ink" x="26" y="10" width="44" height="76" rx="5"/>'+I('M26 38h44M33 20v10M33 46v14M32 86v3M64 86v3')],
  'ob-tools':['Tools','<path class="plate" d="m18 28 14-14 12 12-14 14z"/>','',
    '<path class="paper ink" d="m18 28 14-14 12 12-14 14z"/>'+I('M38 32 78 78M70 18 30 70')+'<path class="paper ink" d="m66 14 10-4 6 6-4 10-6 2-8-8z"/><path class="paper ink" d="M30 70l-6 12-4-4 12-6z"/>'],
  'ob-bus':['Bus','<rect class="plate" x="14" y="30" width="68" height="14"/>','',
    '<rect class="ink" x="10" y="24" width="76" height="46" rx="8"/><rect class="ink" x="14" y="30" width="68" height="14"/>'+I('M30 30v14M46 30v14M62 30v14M72 48v18M84 58h-4')+'<circle class="paper ink" cx="28" cy="72" r="7"/><circle class="paper ink" cx="68" cy="72" r="7"/>'],
  'ob-car':['Car','<path class="plate" d="M34 36h24l8 12H28z"/>','',
    I('M10 62V52l10-4 10-14h32l12 14 10 4v10zM34 36h24l8 12H28zM46 36v12M6 72h84')+'<circle class="paper ink" cx="28" cy="64" r="8"/><circle class="paper ink" cx="70" cy="64" r="8"/>'],

  // ===== music =====
  'ob-piano':['Piano','<rect class="plate" x="18" y="46" width="60" height="12"/>','',
    '<rect class="ink" x="14" y="20" width="68" height="56" rx="3"/><rect class="ink" x="18" y="46" width="60" height="12"/>'+I('M10 20h76M30 30h36M20 76v8M76 76v8')+[24,32,44,52,60,72].map(function(x){return '<rect class="solid" x="'+x+'" y="46" width="4" height="7"/>';}).join('')],
  'ob-keyboard':['Keyboard','<rect class="plate" x="12" y="34" width="72" height="10"/>','',
    '<rect class="ink" x="8" y="26" width="80" height="20" rx="3"/>'+I('M12 34h72M24 46l48 38M72 46 24 84')+[16,22,34,40,46,58,64,76].map(function(x){return '<rect class="solid" x="'+x+'" y="34" width="3" height="6"/>';}).join('')],
  'ob-organ':['Organ','<rect class="plate" x="16" y="62" width="64" height="8"/>','',
    [22,32,42,52,62,72].map(function(x,i){var h=[30,40,48,48,40,30][i];return '<path class="ink" d="M'+(x-3)+' '+(60-h)+'h6v'+h+'h-6zM'+(x-3)+' '+(52-h/3)+'l3 4 3-4"/>';}).join('')+'<rect class="paper ink" x="16" y="60" width="64" height="24" rx="3"/>'+I('M16 70h64M20 84v6M76 84v6')],
  'ob-guitar':['Guitar','','',
    '<g transform="rotate(35 48 50)"><path class="paper ink" d="M48 30c10 0 12 8 10 16-1 4-3 6-2 9 10 3 10 27-8 27s-18-24-8-27c1-3-1-5-2-9-2-8 0-16 10-16z"/><circle class="plate" cx="48" cy="69" r="10"/><circle class="paper ink" cx="48" cy="60" r="5"/><rect class="paper ink" x="45" y="6" width="6" height="26"/><rect class="paper ink" x="43" y="0" width="10" height="8" rx="2"/>'+I('M43 72h10')+'</g>'],
  'ob-bass':['Bass guitar','','',
    '<g transform="rotate(30 48 50)"><path class="paper ink" d="M40 50c-6-6-10 0-6 8-4 8-4 24 12 26s20-12 16-22c4-6 8-16 0-20-4-2-6 4-8 6z"/><circle class="plate" cx="48" cy="70" r="9"/><rect class="paper ink" x="45" y="-4" width="6" height="52"/><rect class="paper ink" x="43" y="-10" width="10" height="8" rx="2"/><rect class="ink" x="43" y="64" width="12" height="4" rx="1"/>'+I('M41 -8h-3M41 -4h-3M55 -8h3M55 -4h3')+'</g>'],
  'ob-eguitar':['Electric guitar','','',
    '<g transform="rotate(30 48 50)"><path class="paper ink" d="M40 50c-6-6-10 0-6 8-4 8-4 24 12 26s20-12 16-22c4-6 8-16 0-20-4-2-6 4-8 6z"/><circle class="plate" cx="48" cy="70" r="9"/><rect class="paper ink" x="45" y="8" width="6" height="40"/><rect class="paper ink" x="43" y="2" width="10" height="8" rx="2"/><rect class="ink" x="43" y="60" width="12" height="3" rx="1"/><rect class="ink" x="43" y="67" width="12" height="3" rx="1"/><circle class="ink" cx="58" cy="74" r="2"/></g>'],
  'ob-violin':['Violin','','',
    '<g transform="rotate(-25 48 50)"><path class="paper ink" d="M48 30c10 0 12 8 8 16-2 2-2 4 0 6 6 6 6 28-8 30-14-2-14-24-8-30 2-2 2-4 0-6-4-8-2-16 8-16z"/><ellipse class="plate" cx="48" cy="68" rx="8" ry="10"/><rect class="paper ink" x="46" y="12" width="4" height="20"/><circle class="paper ink" cx="48" cy="9" r="3.5"/>'+I('M42 56c2 4-2 8 0 12M54 56c-2 4 2 8 0 12M44 76h8')+'</g>'+I('M14 86 84 20')],
  'ob-trumpet':['Trumpet','<path class="plate" d="m64 40 22-18v36z"/>','',
    I('M12 38v12M14 42h50M14 46h50M64 40l22-18v36L64 46M24 46v10a6 6 0 0 0 6 6h28a6 6 0 0 0 6-6V46')+'<rect class="paper ink" x="34" y="28" width="6" height="14" rx="1"/><rect class="paper ink" x="43" y="28" width="6" height="14" rx="1"/><rect class="paper ink" x="52" y="28" width="6" height="14" rx="1"/>'],
  'ob-trombone':['Trombone','<path class="plate" d="m66 26 20-12v28z"/>','',
    I('M8 34h58M8 40h58M66 26l20-12v28L66 34M8 34a6 6 0 0 0 0 6M20 40v26h56v-8M20 66h56M24 72h4')],
  'ob-sax':['Saxophone','<ellipse class="plate" cx="70" cy="44" rx="10" ry="5"/>','',
    '<path class="paper ink" d="M38 12h8v52c0 10 14 12 18 2l4-20h8l-4 22c-6 22-40 22-34-4z"/><ellipse class="ink" cx="72" cy="45" rx="10" ry="5"/>'+I('M38 12l-8-6')+'<circle class="ink" cx="42" cy="28" r="2.5"/><circle class="ink" cx="42" cy="38" r="2.5"/><circle class="ink" cx="42" cy="48" r="2.5"/><circle class="ink" cx="44" cy="70" r="2.5"/>'],
  'ob-drum':['Drum','<ellipse class="plate" cx="48" cy="34" rx="28" ry="9"/>','<path class="paper" d="M20 34v32c0 5 13 9 28 9s28-4 28-9V34z"/>',
    I('M20 34v32c0 5 13 9 28 9s28-4 28-9V34M20 46l8 12 8-12 8 12 8-12 8 12 8-12 8 12M60 20 82 8M66 24l20-8')+'<ellipse class="ink" cx="48" cy="34" rx="28" ry="9"/>'],
  'ob-drumkit':['Drum kit','<circle class="plate" cx="48" cy="62" r="18"/>','<circle class="paper" cx="48" cy="62" r="20"/>',
    I('M18 22V84M80 18v66M8 22l20-4M70 16l22 4M12 84h12M74 84h12')+'<circle class="ink" cx="48" cy="62" r="20"/><circle class="ink" cx="48" cy="62" r="12"/>'+
    '<path class="paper ink" d="M24 34v8c0 2 5 4 10 4s10-2 10-4v-8z"/><ellipse class="paper ink" cx="34" cy="34" rx="10" ry="4"/><path class="paper ink" d="M52 34v8c0 2 5 4 10 4s10-2 10-4v-8z"/><ellipse class="paper ink" cx="62" cy="34" rx="10" ry="4"/>'],
  'ob-djembe':['Djembe','<ellipse class="plate" cx="48" cy="22" rx="22" ry="6"/>','',
    I('M26 22c0 18 14 24 14 32 0 12-8 18-8 28h32c0-10-8-16-8-28 0-8 14-14 14-32M28 30l8 10 8-10 8 10 8-10 8 10')+'<ellipse class="ink" cx="48" cy="22" rx="22" ry="6"/>'],
  'ob-tambourine':['Tambourine','<circle class="plate" cx="48" cy="48" r="20"/>','',
    '<circle class="ink" cx="48" cy="48" r="28"/><circle class="ink" cx="48" cy="48" r="22"/>'+[0,60,120,180,240,300].map(function(d){return '<ellipse class="paper ink" cx="48" cy="21" rx="6" ry="3.5" transform="rotate('+d+' 48 48)"/>';}).join('')],
  'ob-marimba':['Marimba','<rect class="plate" x="38" y="24" width="8" height="42" rx="2"/>','',
    [18,28,38,48,58,68,78].map(function(x,i){var h=50-i*4;return '<rect class="paper ink" x="'+(x-4)+'" y="'+(66-h)+'" width="8" height="'+h+'" rx="2"/>';}).join('')+I('M10 70h76M16 70v16M80 70v16M30 12l12 10M54 10l-10 12')+'<circle class="ink" cx="28" cy="10" r="3"/><circle class="ink" cx="56" cy="8" r="3"/>'],
  'ob-stand':['Music stand','<rect class="plate" x="30" y="24" width="36" height="22"/>','',
    I('M22 20h52l-4 30H26zM24 50h48M48 50v30M48 80l-14 8M48 80l14 8M48 80v8M36 30h24M36 36h24M36 42h16')],
  'ob-chair':['Chairs','<rect class="plate" x="26" y="50" width="44" height="8" rx="2"/>','',
    '<rect class="ink" x="28" y="14" width="40" height="30" rx="3"/><rect class="ink" x="26" y="50" width="44" height="8" rx="2"/>'+I('M30 58v26M66 58v26M32 44v6M64 44v6')],

  // ===== the street scene =====
  'il-hero':['The street','<path class="plate" d="M160 170V96l36-30 36 30v74z"/><rect class="plate" x="270" y="132" width="70" height="14"/>','',
    I('M0 170h392M14 182h40M80 182h40M146 182h40M212 182h40M278 182h40M344 182h40')+
    I('M160 170V96l36-30 36 30v74M196 66V44M188 52h16M184 170v-22a12 12 0 0 1 24 0v22')+'<circle class="ink" cx="196" cy="98" r="8"/>'+
    '<rect class="ink" x="20" y="110" width="110" height="60"/>'+I('M14 110h122M20 110l6-14h98l6 14M30 124h22v20H30zM62 124h22v20H62zM96 170v-42h22v42')+
    '<rect class="ink" x="250" y="96" width="110" height="74"/>'+I('M244 96h122M262 108h18v18h-18zM292 108h18v18h-18zM322 108h18v18h-18z')+
    '<rect class="paper ink" x="262" y="128" width="86" height="38" rx="8"/><rect class="ink" x="270" y="132" width="70" height="14"/>'+I('M290 132v14M310 132v14M330 132v14')+'<circle class="paper ink" cx="280" cy="168" r="6"/><circle class="paper ink" cx="330" cy="168" r="6"/>'+
    '<circle class="ink" cx="148" cy="126" r="14"/>'+I('M148 140v30M60 40c0-8 14-8 16-2 8-4 18 2 14 10H58c-6 0-6-8 2-8zM300 30c0-8 14-8 16-2 8-4 18 2 14 10h-32c-6 0-6-8 2-8zM350 60l6-4 6 4M366 52l6-4 6 4'),'0 0 392 190']
  };
  window.OBJ_ALL=O;
  window.objAllSvg=function(k){var a=O[k];if(!a)return '';return '<svg class="o" viewBox="'+(a[4]||'0 0 96 96')+'" role="img" aria-label="'+a[0]+'">'+a[2]+a[1]+a[3]+'</svg>';};
})();
