/* Growth › Kids bands (founder 2026-10-28: "churches want strong wristband for kids ministry because brother printing
   stickers kids remove them"; "build it but if the churches dont want bands they continue as before"). Make a batch
   of codes, download the printer's file, give a pack of 500 to a church (bands switch on there) and switch a church
   back to stickers. LockUI only; forms and toasts are the CRM's (sales-crm.js). Owner only. */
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
  function day(d){ return d?new Date(d).toLocaleDateString('en-ZA',{day:'numeric',month:'short',year:'numeric'}):''; }
  function fail(err){ if(C()) C().toast((err&&err.message)||'Could not complete that'); }
  function btn(label, iconName, cls, onClick){ var b=L().make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(L().icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); b.addEventListener('click',onClick); return b; }

  var state=null, host=null;
  function load(){ return request('/kid-bands').then(function(d){ state=d; render(); }).catch(function(err){ host.textContent=''; host.appendChild(L().fine(err.message||'Could not load the bands')); }); }

  function makeBatch(){
    C().formPanel({title:'Make band codes',detail:'Churpay makes new random codes, none used before. Download the printer file after, and the printer prints a different QR and number on every band and its stub.',mode:'Kids bands',submitText:'Make the codes',fields:[
      {key:'count',label:'How many bands',type:'select',value:'10000',options:[{value:'1000',label:'1 000 (2 packs)'},{value:'5000',label:'5 000 (10 packs)'},{value:'10000',label:'10 000 (20 packs)'},{value:'20000',label:'20 000 (40 packs)'}]}
    ]}).then(function(v){ if(!v) return; return request('/kid-bands/batches',{method:'POST',body:{count:Number(v.count)}}).then(function(d){ C().toast('Batch '+d.batch.id+': '+num(d.batch.codes)+' codes in '+d.batch.packs+' packs'); return load(); }); }).catch(fail);
  }
  function printerFile(batch){
    fetch(API+'/kid-bands/batches/'+encodeURIComponent(batch.id)+'/printer.csv',{headers:{Authorization:'Bearer '+token()},credentials:'same-origin'})
      .then(function(res){ if(!res.ok) throw new Error('Could not download the printer file'); return res.blob(); })
      .then(function(blob){ var a=document.createElement('a'); a.href=URL.createObjectURL(blob); a.download='Churpay kids bands '+batch.id+'.csv'; document.body.appendChild(a); a.click(); setTimeout(function(){ URL.revokeObjectURL(a.href); a.remove(); },1000); })
      .catch(fail);
  }
  function givePack(pack){
    var options=(state.allChurches||[]).map(function(c){ return {value:c.id,label:c.name+(c.joinCode?' · '+c.joinCode:'')+(c.active===false?' · paused':'')}; });
    C().formPanel({title:'Give pack '+pack.id,detail:num(pack.codes)+' bands. They work only at this church’s kids desk, and wristbands switch on there: the desk scans a band onto each child instead of printing a sticker.',mode:'Kids bands',submitText:'Give the pack',fields:[
      {key:'churchId',label:'Church',type:'select',value:pack.churchId||(options[0]&&options[0].value)||'',options:options}
    ]}).then(function(v){ if(!v) return; return request('/kid-bands/packs/'+encodeURIComponent(pack.id)+'/give',{method:'POST',body:{churchId:v.churchId}}).then(function(d){ C().toast('Pack '+d.packId+' given to '+d.church); return load(); }); }).catch(fail);
  }
  function takeBack(pack){
    C().formPanel({title:'Take pack '+pack.id+' back?',detail:'From '+pack.churchName+'. Only a pack with no bands used can come back.',mode:'Kids bands',submitText:'Take it back',danger:true,fields:[]})
      .then(function(v){ if(!v) return; return request('/kid-bands/packs/'+encodeURIComponent(pack.id)+'/take-back',{method:'POST',body:{}}).then(function(){ C().toast('Pack '+pack.id+' taken back'); return load(); }); }).catch(fail);
  }
  function setChurch(ch, enabled){
    request('/kid-bands/churches/'+encodeURIComponent(ch.id),{method:'POST',body:{enabled:enabled}})
      .then(function(){ C().toast(enabled?ch.name+' uses wristbands':ch.name+' is back on sticker labels'); return load(); }).catch(fail);
  }

  function render(){
    var U=L(); host.textContent='';
    host.appendChild(U.head('Kids wristbands','Codes Churpay makes, packs of '+num(state.packSize)+' given to churches. Churches without bands keep the sticker labels.',[btn('Make codes','plus','primary',makeBatch)]));
    var g=U.grid(); host.appendChild(g);

    var cc=U.card('Churches using bands','Switched on when you give a church its first pack'); g.appendChild(cc);
    U.list(cc,state.churches,function(ch){ return {illo:'ob-child',title:ch.name,meta:num(ch.left)+' bands left · '+num(ch.used)+' used',kind:ch.enabled?'ok':'off',word:ch.enabled?'Bands':'Stickers',
      actions:[ch.enabled?{label:'Back to stickers',onClick:function(){ setChurch(ch,false); }}:{label:'Use bands',onClick:function(){ setChurch(ch,true); }}]}; },'No church has bands yet.');

    var bc=U.card('Batches','Each batch goes to the printer as one file'); g.appendChild(bc);
    U.list(bc,state.batches,function(b){ return {illo:'ob-qr',title:'Batch '+b.id,meta:num(b.codes)+' codes · '+b.packs+' packs · '+b.given+' given · made '+day(b.madeAt),
      actions:[{label:'Printer file',icon:'download',onClick:function(){ printerFile(b); }}]}; },'No codes made yet. Make codes to start.');

    var pc=U.card('Packs','500 bands each, in the order the printer packs them'); host.appendChild(pc);
    U.list(pc,state.packs,function(p){ var given=!!p.churchId; return {illo:given?'ob-child':'ob-gift',title:'Pack '+p.id,
      meta:given?p.churchName+' · given '+day(p.givenAt)+' · '+num(p.used)+' of '+num(p.codes)+' used':num(p.codes)+' bands · not given yet',
      kind:given?'ok':'new',word:given?'Given':'Ready',
      actions:[given?(p.used?null:{label:'Take back',onClick:function(){ takeBack(p); }}):{label:'Give to a church',onClick:function(){ givePack(p); }}]}; },'Packs show here once you make codes.');
  }

  function mount(){ host=document.getElementById('suGrowthKidBands'); if(!host||!window.LockUI||!window.SalesCrm||host.getAttribute('data-done')) return; host.setAttribute('data-done','1'); host.appendChild(L().fine('Loading the bands…')); load(); }
  document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('.panel[data-panel="growth"] .section-tabs button'); if(b&&/Kids bands/.test(b.textContent)) setTimeout(mount,0); });
  window.ChurpayKidBands={mount:mount,reload:function(){ if(host) load(); }};
})();
