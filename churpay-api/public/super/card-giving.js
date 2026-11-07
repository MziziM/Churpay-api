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

  var state=null, host=null;
  function load(){ return request('/card-giving').then(function(d){ state=d; render(); }).catch(function(err){ host.textContent=''; host.appendChild(L().fine(err.message||'Could not load card giving')); }); }

  function save(churchId, enabled, merchantNo, done, haloMerchantId){
    var body={enabled:enabled,merchantNo:merchantNo}; if(typeof haloMerchantId!=='undefined') body.haloMerchantId=haloMerchantId;
    return request('/card-giving/churches/'+encodeURIComponent(churchId),{method:'POST',body:body})
      .then(function(d){ C().toast(done(d)); return load(); });
  }
  function switchOn(ch){
    var options=(state.allChurches||[]).map(function(c){ return {value:c.id,label:c.name}; });
    var fields=[];
    if(!ch) fields.push({key:'churchId',label:'Church',type:'select',value:(options[0]&&options[0].value)||'',options:options});
    fields.push({key:'merchantNo',label:'WAPPoint merchant number',value:(ch&&ch.merchantNo)||'',placeholder:'From WAPPoint, e.g. 317700643123',inputmode:'numeric',required:true});
    fields.push({key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:(ch&&ch.haloMerchantId)||'',placeholder:'From the Halo merchant portal'});
    C().formPanel({title:ch?'Switch card giving on for '+ch.name:'Switch card giving on',detail:'Do this once WAPPoint has opened the church’s merchant account. The church can then make a card device login in its portal, and card gifts are recorded only from this WAPPoint merchant number.',mode:'Card giving',submitText:'Switch on',fields:fields})
      .then(function(v){ if(!v) return; return save(ch?ch.id:v.churchId,true,v.merchantNo,function(d){ return 'Card giving is on for '+d.church; },v.haloMerchantId||''); }).catch(fail);
  }
  function changeNumber(ch){
    C().formPanel({title:'Merchant numbers',detail:ch.name+'. Card gifts are recorded only from this WAPPoint number. The Halo merchant ID lets the church’s phones take cards with Tap on Phone.',mode:'Card giving',submitText:'Save',fields:[
      {key:'merchantNo',label:'WAPPoint merchant number',value:ch.merchantNo||'',inputmode:'numeric',required:true},
      {key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:ch.haloMerchantId||''}
    ]}).then(function(v){ if(!v) return; return save(ch.id,ch.enabled,v.merchantNo,function(){ return 'Merchant numbers saved for '+ch.name; },v.haloMerchantId||''); }).catch(fail);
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
      meta:'Merchant '+(ch.merchantNo||'not set')+(ch.haloMerchantId?' · Tap on Phone '+ch.haloMerchantId:'')+' · '+num(ch.devices)+(ch.devices===1?' device':' devices')+' · '+num(ch.gifts)+(ch.gifts===1?' gift':' gifts')+' · '+rand(ch.total),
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
  }
  function monthName(ym){ var p=String(ym||'').split('-'); var d=new Date(Date.UTC(Number(p[0]),Number(p[1])-1,15)); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric',timeZone:'UTC'}); }

  function mount(){ host=document.getElementById('suGrowthCardGiving'); if(!host||!window.LockUI||!window.SalesCrm||host.getAttribute('data-done')) return; host.setAttribute('data-done','1'); host.appendChild(L().fine('Loading card giving…')); load(); }
  document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('.panel[data-panel="growth"] .section-tabs button'); if(b&&/Card giving/.test(b.textContent)) setTimeout(mount,0); });
  window.ChurpayCardGiving={mount:mount,reload:function(){ if(host) load(); }};
})();
