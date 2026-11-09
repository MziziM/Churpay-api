/* Growth › Card giving (founder 2026-11-06: "we going to do this today"). Switch card giving on for a church with its
   WAPPoint merchant number, so ushers can link WAPPoint devices and phones; see devices and recorded card gifts; switch
   it off again. Every WAPPoint payment notice must come from the stored merchant number. LockUI only; forms and toasts
   are the CRM's (sales-crm.js), as on Kids bands. Owner only. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token';
  function C(){ return window.SalesCrm; }
  function L(){ return window.LockUI; }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function num(n){ return Number(n||0).toLocaleString('en-ZA').replace(/[  ,]/g,' '); }
  function rand(n){ return 'R'+Number(n||0).toLocaleString('en-ZA',{maximumFractionDigits:0}).replace(/[  ,]/g,' '); }
  function fail(err){ if(C()) C().toast((err&&err.message)||'Could not complete that'); }
  function btn(label, iconName, cls, onClick){ var b=L().make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(L().icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); b.addEventListener('click',onClick); return b; }

  var state=null, host=null, issues=[];
  // the nightly WAPPoint check's open items load with the page; a failure there never blocks the page
  function load(){ return Promise.all([request('/card-giving'), request('/card-giving/check-issues').catch(function(){ return {issues:[]}; })])
    .then(function(r){ state=r[0]; issues=(r[1]&&r[1].issues)||[]; render(); }).catch(function(err){ host.textContent=''; host.appendChild(L().fine(err.message||'Could not load card giving')); }); }

  function save(churchId, enabled, merchantNo, done, haloMerchantId, wappointCkey){
    var body={enabled:enabled,merchantNo:merchantNo}; if(typeof haloMerchantId!=='undefined') body.haloMerchantId=haloMerchantId; if(typeof wappointCkey!=='undefined') body.wappointCkey=wappointCkey;
    return request('/card-giving/churches/'+encodeURIComponent(churchId),{method:'POST',body:body})
      .then(function(d){ C().toast(done(d)); return load(); });
  }
  function switchOn(ch){
    var options=(state.allChurches||[]).map(function(c){ return {value:c.id,label:c.name}; });
    var fields=[];
    if(!ch) fields.push({key:'churchId',label:'Church',type:'select',value:(options[0]&&options[0].value)||'',options:options});
    fields.push({key:'merchantNo',label:'WAPPoint merchant number',value:(ch&&ch.merchantNo)||'',placeholder:'From WAPPoint, e.g. 317700643123',inputmode:'numeric',required:true});
    fields.push({key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:(ch&&ch.haloMerchantId)||'',placeholder:'From the Halo merchant portal'});
    fields.push({key:'wappointCkey',label:'WAPPoint company key (CKEY, for the nightly check)',value:(ch&&ch.wappointCkey)||'',placeholder:'e.g. WH2642'});
    C().formPanel({title:ch?'Switch card giving on for '+ch.name:'Switch card giving on',detail:'Do this once WAPPoint has opened the church’s merchant account. The church can then make a card device login in its portal, and card gifts are recorded only from this WAPPoint merchant number.',mode:'Card giving',submitText:'Switch on',fields:fields})
      .then(function(v){ if(!v) return; return save(ch?ch.id:v.churchId,true,v.merchantNo,function(d){ return 'Card giving is on for '+d.church; },v.haloMerchantId||'',v.wappointCkey||''); }).catch(fail);
  }
  function changeNumber(ch){
    C().formPanel({title:'Merchant numbers',detail:ch.name+'. Card gifts are recorded only from this WAPPoint number. The Halo merchant ID lets the church’s phones take cards with Tap on Phone.',mode:'Card giving',submitText:'Save',fields:[
      {key:'merchantNo',label:'WAPPoint merchant number',value:ch.merchantNo||'',inputmode:'numeric',required:true},
      {key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:ch.haloMerchantId||''},
      {key:'wappointCkey',label:'WAPPoint company key (CKEY, for the nightly check)',value:ch.wappointCkey||'',placeholder:'e.g. WH2642'}
    ]}).then(function(v){ if(!v) return; return save(ch.id,ch.enabled,v.merchantNo,function(){ return 'Merchant numbers saved for '+ch.name; },v.haloMerchantId||'',v.wappointCkey||''); }).catch(fail);
  }
  function switchOff(ch){
    C().formPanel({title:'Switch card giving off for '+ch.name+'?',detail:'Its devices stop taking gifts straight away. Gifts already recorded stay, and the merchant number is kept for switching on again.',mode:'Card giving',submitText:'Switch off',danger:true,fields:[]})
      .then(function(v){ if(!v) return; return save(ch.id,false,ch.merchantNo,function(){ return 'Card giving is off for '+ch.name; }); }).catch(fail);
  }

  function render(){
    var U=L(); host.textContent='';
    host.appendChild(U.head('Card giving','Churches that take card gifts on WAPPoint card machines and phones. Each church needs its own WAPPoint merchant number.',[btn('Switch a church on','plus','primary',function(){ switchOn(null); })]));
    var g=U.grid(); host.appendChild(g);
    var cc=U.card('Churches','Card gifts are recorded only from each church’s WAPPoint merchant number'); g.appendChild(cc);
    U.list(cc,state.churches,function(ch){ return {illo:'ob-coins',title:ch.name,
      meta:'Merchant '+(ch.merchantNo||'not set')+(ch.haloMerchantId?' · Tap on Phone '+ch.haloMerchantId:'')+(ch.wappointCkey?' · CKEY '+ch.wappointCkey:'')+' · '+num(ch.devices)+(ch.devices===1?' device':' devices')+' · '+num(ch.gifts)+(ch.gifts===1?' gift':' gifts')+' · '+rand(ch.total),
      kind:ch.enabled?'ok':'off',word:ch.enabled?'On':'Off',
      actions:[ch.enabled?{label:'Switch off',onClick:function(){ switchOff(ch); }}:{label:'Switch on',onClick:function(){ switchOn(ch); }},{label:'Merchant numbers',onClick:function(){ changeNumber(ch); }}]}; },'No church takes card gifts yet. Switch a church on once WAPPoint has opened its merchant account.');

    // Card giving by month: the churches' money, paid to them by WAPPoint. A growth measure, never Churpay income.
    var tc=U.card('Card giving by month','All churches, Demo Church left out · churches’ money, not Churpay income'); g.appendChild(tc);
    U.list(tc,state.totals||[],function(t,i){ return {illo:'ob-cal',title:monthName(t.month)+(i===0?' (so far)':''),
      meta:rand(t.total)+' · '+num(t.gifts)+(t.gifts===1?' gift':' gifts')+' · '+num(t.churches)+(t.churches===1?' church':' churches'),
      kind:t.total>0?'ok':'off',word:t.total>0?rand(t.total):'None'}; },'No card gifts yet.');

    var vc=U.card('Each church this month','WAPPoint’s rate band and free rentals, judged on last month (this month until a church has a full month)'); host.appendChild(vc);
    U.list(vc,(state.churches||[]).filter(function(ch){ return ch.volume&&(ch.volume.thisMonth.gifts||ch.volume.lastMonth.gifts); }),function(ch){
      var v=ch.volume, free=(v.free||[]).filter(function(f){ return f.free; }).map(function(f){ return f.label; });
      return {illo:'ob-coins',title:ch.name+(ch.isDemo?' (demo)':''),
        meta:'This month '+rand(v.thisMonth.total)+' ('+num(v.thisMonth.gifts)+') · Last month '+rand(v.lastMonth.total)+' ('+num(v.lastMonth.gifts)+') · '
          +(v.band.credit===v.band.debit?v.band.credit+'%':v.band.credit+'% credit / '+v.band.debit+'% debit')
          +' · '+(free.length?'Free: '+free.join(', '):'No rental free yet'),
        kind:free.length?'ok':'wait',word:free.length?'Free rental':'Paying rental'}; },'Card gifts show here per church once they start.');

    renderCheck(U);
  }

  // Checked with WAPPoint: each night our server reads every church's WAPPoint sales and payouts and ticks off the card
  // gifts. What is left here needs the owner: nothing is recorded or removed on its own.
  function renderCheck(U){
    var ck=state.check||{}, on=ck.enabled&&ck.hasToken;
    var sub=on?'Each night at 02:15, every church with a CKEY: WAPPoint’s sales and payouts against Churpay’s card gifts'
      :'Off until the WAPPoint token is on the servers. Add each church’s CKEY now and it starts on its own.';
    var cc=U.card('Checked with WAPPoint',sub,on?{icon:'refresh',label:'Check now',onClick:checkNow}:null);
    host.appendChild(cc);
    var withKey=(state.churches||[]).filter(function(ch){ return ch.wappointCkey; });
    U.list(cc,withKey,function(ch){ var c=ch.check||{};
      return {illo:'ob-cert',title:ch.name,
        meta:'CKEY '+ch.wappointCkey+' · '+num(c.confirmed)+' confirmed · '+num(c.paidOut)+' paid out'+(c.lastRunAt?' · checked '+when(c.lastRunAt):' · not checked yet')+(c.lastError?' · '+c.lastError:''),
        kind:c.lastError?'late':(c.lastRunAt?'ok':'off'),word:c.lastError?'Check failed':(c.lastRunAt?'Checked':'Waiting')}; },'Add a church’s WAPPoint company key (Merchant numbers) to check it each night.');
    var ic=U.card('To look at','Sales and gifts that do not agree. Nothing changes until you press a button.'); host.appendChild(ic);
    U.list(ic,issues,function(it){
      var acts=[];
      if(it.kind==='approved-not-recorded') acts.push({label:'Record it',onClick:function(){ recordIt(it); }});
      acts.push({label:'Set aside',onClick:function(){ setAside(it); }});
      return {illo:it.kind==='not-at-wappoint'?'ob-coins':'ob-cert',title:it.churchName+' · '+rand2(it.amount),
        meta:it.detail+' · '+when(it.at)+(it.cardLast4?' · card '+it.cardLast4:'')+(it.reference?' · '+it.reference:''),
        kind:it.kind==='approved-not-recorded'?'late':'wait',word:it.kind==='approved-not-recorded'?'Not recorded':(it.kind==='not-at-wappoint'?'Not at WAPPoint':'Not in Churpay'),actions:acts}; },'Everything agrees with WAPPoint.');
  }
  function checkNow(){ C().toast('Checking with WAPPoint…'); request('/card-giving/check/run',{method:'POST',body:{}}).then(function(d){
      var n=(d.companies||[]).reduce(function(t,c){ return t+(c.matched||0); },0), bad=(d.companies||[]).filter(function(c){ return c.error; }).length;
      C().toast(bad?('Checked, '+bad+(bad===1?' church':' churches')+' could not be read'):('Checked · '+num(n)+(n===1?' gift':' gifts')+' ticked off')); return load(); }).catch(fail); }
  function recordIt(it){
    C().formPanel({title:'Record this card gift?',detail:it.churchName+' · '+rand2(it.amount)+'. WAPPoint approved this sale, but Churpay never got the payment notice, so the gift is still waiting. Recording it gives the church the gift and the giver their 18A.',mode:'WAPPoint check',submitText:'Record it',fields:[]})
      .then(function(v){ if(!v) return; return request('/card-giving/check-issues/'+encodeURIComponent(it.id)+'/record',{method:'POST',body:{}}).then(function(){ C().toast('Gift recorded for '+it.churchName); return load(); }); }).catch(fail);
  }
  function setAside(it){
    C().formPanel({title:'Set this aside?',detail:it.churchName+' · '+rand2(it.amount)+'. '+it.detail+'. It leaves this list and Alerts; nothing else changes.',mode:'WAPPoint check',submitText:'Set aside',fields:[{key:'note',label:'Why (optional)',value:''}]})
      .then(function(v){ if(!v) return; var kind=it.kind==='not-at-wappoint'?'gift':'sale';
        return request('/card-giving/check-issues/'+kind+'/'+encodeURIComponent(it.id)+'/dismiss',{method:'POST',body:{note:v.note||''}}).then(function(){ C().toast('Set aside'); return load(); }); }).catch(fail);
  }
  function rand2(n){ return 'R'+Number(n||0).toLocaleString('en-ZA',{minimumFractionDigits:2,maximumFractionDigits:2}).replace(/[\u00a0\u202f ]/g,' '); }
  function when(v){ var d=new Date(v); return isNaN(d)?'':d.toLocaleString('en-ZA',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit',timeZone:'Africa/Johannesburg'}).replace(/,/g,''); }
  function monthName(ym){ var p=String(ym||'').split('-'); var d=new Date(Date.UTC(Number(p[0]),Number(p[1])-1,15)); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric',timeZone:'UTC'}); }

  function mount(){ host=document.getElementById('suGrowthCardGiving'); if(!host||!window.LockUI||!window.SalesCrm||host.getAttribute('data-done')) return; host.setAttribute('data-done','1'); host.appendChild(L().fine('Loading card giving…')); load(); }
  document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('.panel[data-panel="growth"] .section-tabs button'); if(b&&/Card giving/.test(b.textContent)) setTimeout(mount,0); });
  window.ChurpayCardGiving={mount:mount,reload:function(){ if(host) load(); }};
})();
