// Sunday objects: Churpay's new drawings. Paper hides what is behind, then one off-register colour plate, then one black line.
(function(){
  var A={
    coins:['Tithe','','','<rect class="paper ink" x="24" y="24" width="60" height="36" rx="4"/><rect class="paper ink" x="12" y="36" width="60" height="36" rx="4"/><circle class="plate" cx="42" cy="54" r="9"/><circle class="ink" cx="42" cy="54" r="9"/><path class="ink" d="M20 44h6M58 64h6"/>'],
    envelope:['Offering','<rect class="plate" x="18" y="30" width="60" height="40" rx="3"/>','',
      '<rect class="ink" x="18" y="30" width="60" height="40" rx="3"/><path class="ink" d="M18 33l30 22 30-22"/><path class="ink" d="M18 68l22-17M78 68 56 51"/>'],
    church:['Building fund','<path class="plate" d="M26 78V46l22-20 22 20v32z"/>','',
      '<path class="ink" d="M26 78V46l22-20 22 20v32"/><path class="ink" d="M42 78V65a6 6 0 0 1 12 0v13"/><path class="ink" d="M48 12v14M42 18h12"/><path class="ink" d="M12 78h72"/><circle class="ink" cx="48" cy="46" r="5"/>'],
    globe:['Missions','<circle class="plate" cx="48" cy="48" r="26"/>','',
      '<circle class="ink" cx="48" cy="48" r="26"/><ellipse class="ink" cx="48" cy="48" rx="11" ry="26"/><path class="ink" d="M22 48h52M26 35c14 5 30 5 44 0M26 61c14-5 30-5 44 0"/>'],
    bowl:['Feeding scheme','<path class="plate" d="M18 50h60c0 15-12 26-30 26S18 65 18 50z"/>','',
      '<path class="ink" d="M18 50h60c0 15-12 26-30 26S18 65 18 50z"/><path class="ink" d="M40 76v4h16v-4"/><path class="ink" d="M38 40c-4-5 4-8 0-14M50 40c-4-5 4-8 0-14M62 40c-4-5 4-8 0-14"/><path class="ink" d="M74 50 86 30"/>'],
    blocks:['Children','<rect class="plate" x="37" y="30" width="22" height="22" rx="2"/>','<rect class="paper" x="26" y="52" width="22" height="22" rx="2"/><rect class="paper" x="48" y="52" width="22" height="22" rx="2"/>',
      '<rect class="ink" x="26" y="52" width="22" height="22" rx="2"/><rect class="ink" x="48" y="52" width="22" height="22" rx="2"/><rect class="ink" x="37" y="30" width="22" height="22" rx="2"/><path class="ink" d="M33 58l8 10M41 58l-8 10M59 57v12M53 63h12M44 41h8"/><path class="ink" d="M16 74h64"/>'],
    phone:['Check in','<circle class="plate" cx="48" cy="48" r="11"/>','',
      '<rect class="ink" x="31" y="12" width="34" height="72" rx="7"/><path class="ink" d="M44 18h8"/><circle class="ink" cx="48" cy="48" r="11"/><path class="ink" d="M43 48l4 4 7-8"/><path class="ink" d="M42 76h12"/>'],
    calendar:['Calendar','<rect class="plate" x="54" y="54" width="12" height="10" rx="1"/>','',
      '<rect class="ink" x="18" y="24" width="60" height="52" rx="4"/><path class="ink" d="M18 38h60M34 18v12M62 18v12"/><path class="ink" d="M30 48h4M46 48h4M62 48h4M30 58h4M46 58h4M30 68h4M46 68h4"/><rect class="ink" x="54" y="54" width="12" height="10" rx="1"/>'],
    candle:['Prayer','<path class="plate" d="M48 20c7 9 7 15 0 20-7-5-7-11 0-20z"/>','<rect class="paper" x="39" y="44" width="18" height="34" rx="2"/>',
      '<path class="ink" d="M48 20c7 9 7 15 0 20-7-5-7-11 0-20z"/><path class="ink" d="M48 40v4"/><rect class="ink" x="39" y="44" width="18" height="34" rx="2"/><path class="ink" d="M39 52c3 0 3 6 6 6s2-6 6-6"/><path class="ink" d="M26 78h44"/><path class="ink" d="M28 82c6 3 34 3 40 0"/>'],
    cert:['18A certificate','<circle class="plate" cx="62" cy="64" r="9"/>','',
      '<rect class="ink" x="24" y="14" width="48" height="66" rx="3"/><path class="ink" d="M34 28h28M34 37h28M34 46h18"/><path class="ink" d="M57 71l-3 13 6-4 4 5 2-14"/><circle class="paper ink" cx="62" cy="64" r="9"/><path class="ink" d="M59 64l2 2 4-4"/>'],
    bank:['Bank','<path class="plate" d="M16 36 48 18l32 18z"/>','',
      '<path class="ink" d="M16 36 48 18l32 18zM16 36h64"/><path class="ink" d="M26 42v26M40 42v26M56 42v26M70 42v26"/><path class="ink" d="M20 72h56M14 78h68"/>'],
    machine:['Card machine','<rect class="plate" x="36" y="22" width="24" height="26" rx="2"/>','<rect class="paper" x="30" y="14" width="36" height="70" rx="8"/>',
      '<path class="ink" d="M38 14V6h20v8"/><rect class="ink" x="30" y="14" width="36" height="70" rx="8"/><rect class="ink" x="36" y="22" width="24" height="26" rx="2"/><path class="ink" d="M38 58h4M46 58h4M54 58h4M38 66h4M46 66h4M54 66h4M38 74h4M46 74h4M54 74h4"/>'],
    qr:['QR code','<rect class="plate" x="24" y="24" width="16" height="16" rx="2"/>','',
      '<rect class="ink" x="18" y="18" width="60" height="60" rx="4"/><rect class="ink" x="24" y="24" width="16" height="16" rx="2"/><rect class="ink" x="56" y="24" width="16" height="16" rx="2"/><rect class="ink" x="24" y="56" width="16" height="16" rx="2"/><rect class="solid" x="29" y="29" width="6" height="6"/><rect class="solid" x="61" y="29" width="6" height="6"/><rect class="solid" x="29" y="61" width="6" height="6"/><path class="ink" d="M48 24v8M48 40h6M56 48v6M64 56h8M56 64v8M48 48v20M66 66h6"/>'],
    chairs:['Groups','<circle class="plate" cx="48" cy="48" r="15"/>','',
      '<circle class="ink" cx="48" cy="48" r="15"/>'+[0,72,144,216,288].map(function(d){return '<rect class="ink" x="43" y="16" width="10" height="8" rx="2.5" transform="rotate('+d+' 48 48)"/>';}).join('')+'<path class="ink" d="M42 46h12M42 51h8"/>'],
    badge:['Volunteer','<rect class="plate" x="34" y="40" width="28" height="10" rx="2"/>','<rect class="paper" x="34" y="40" width="28" height="40" rx="3"/>',
      '<path class="ink" d="M36 12l12 28 12-28"/><rect class="ink" x="34" y="40" width="28" height="40" rx="3"/><path class="ink" d="M44 45h8M40 60h16M40 68h10"/>'],
    heart:['Thank you','<path class="plate" d="M48 76C22 60 18 40 30 32c7-5 14-2 18 5 4-7 11-10 18-5 12 8 8 28-18 44z"/>','',
      '<path class="ink" d="M48 76C22 60 18 40 30 32c7-5 14-2 18 5 4-7 11-10 18-5 12 8 8 28-18 44z"/><path class="ink" d="M48 18v-6M30 22l-4-5M66 22l4-5M20 36h-6M76 36h6"/>'],
    truss:['Projects','<path class="plate" d="M14 62 48 30l34 32z"/>','',
      '<path class="ink" d="M14 62 48 30l34 32z"/><path class="ink" d="M48 30v32M31 46l17 16 17-16"/><path class="ink" d="M10 62h76M20 62v14M76 62v14"/>'],
    cash:['Cash','<circle class="plate" cx="70" cy="64" r="12"/>','<rect class="paper" x="16" y="34" width="52" height="30" rx="3"/>',
      '<rect class="ink" x="22" y="26" width="52" height="30" rx="3"/><rect class="paper ink" x="16" y="34" width="52" height="30" rx="3"/><circle class="ink" cx="42" cy="49" r="7"/><path class="ink" d="M22 40h4M58 58h4"/><circle class="paper ink" cx="70" cy="64" r="12"/><path class="ink" d="M66 64h8"/>'],
    bell:['Notifications','<circle class="plate" cx="66" cy="24" r="7"/>','',
      '<path class="ink" d="M30 64V48a18 18 0 0 1 36 0v16l6 6H24z"/><path class="ink" d="M42 74a6 6 0 0 0 12 0"/><path class="ink" d="M48 30v-6"/><circle class="ink" cx="66" cy="24" r="7"/>'],
    mic:['Worship team','<rect class="plate" x="40" y="14" width="16" height="30" rx="8"/>','',
      '<rect class="ink" x="40" y="14" width="16" height="30" rx="8"/><path class="ink" d="M40 26h6M40 32h6"/><path class="ink" d="M32 36a16 16 0 0 0 32 0M48 52v20M36 78h24"/>']
  };
  window.OBJ=A;
  window.objSvg=function(k){var a=A[k];if(!a)return '';return '<svg class="o" viewBox="0 0 96 96" role="img" aria-label="'+a[0]+'">'+a[2]+a[1]+a[3]+'</svg>';};
  window.paintObjects=function(root){(root||document).querySelectorAll('[data-o]').forEach(function(el){el.innerHTML=window.objSvg(el.getAttribute('data-o'));});};
  var P=[['Churpay teal','#9ED9CF'],['Soweto sunset','#F2B8A3'],['Highveld','#F2CE8F'],['Jozi market','#C9CCFF'],['Grey only','#D9DDDB']];
  window.platePicker=function(sel){
    var cur=P[0][1];try{cur=localStorage.getItem('cp-plate')||cur;}catch(e){}
    sel.innerHTML=P.map(function(p){return '<option value="'+p[1]+'"'+(p[1]===cur?' selected':'')+'>'+p[0]+'</option>';}).join('');
    var set=function(v){document.documentElement.style.setProperty('--plate',v);try{localStorage.setItem('cp-plate',v);}catch(e){}};
    sel.addEventListener('change',function(){set(sel.value);});set(cur);
  };
})();
