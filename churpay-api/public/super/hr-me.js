/* The sales app's "Claims and leave" tab (founder 2026-10-07: "build all"): a rep sends an expense claim with a photo of
   the slip, asks for leave, and sees what they have left and what the owner decided. GET /api/super/hr/me. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function rands(c){ var n=Math.round(Number(c||0))/100; var whole=Math.floor(Math.abs(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var cc=Math.round((Math.abs(n)%1)*100); return 'R '+whole+(cc?','+String(cc).padStart(2,'0'):''); }
  function day(v){ if(!v) return ''; var d=new Date(String(v).length===10?v+'T12:00:00':v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'}); }
  function today(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function readMoney(value){
    var raw=String(value==null?'':value).replace(/[R\s ']/gi,''); if(!raw) return NaN; if(!/^[\d.,]+$/.test(raw)) return NaN;
    var lastComma=raw.lastIndexOf(','), lastDot=raw.lastIndexOf('.'), dec=-1;
    if(lastComma>=0&&lastDot>=0) dec=Math.max(lastComma,lastDot);
    else if(lastComma>=0||lastDot>=0){ var at=Math.max(lastComma,lastDot), sep=raw.charAt(at); var count=raw.split(sep).length-1, after=raw.length-at-1; dec=(count===1&&after!==3)?at:-1; }
    var whole=dec>=0?raw.slice(0,dec):raw, cents=dec>=0?raw.slice(dec+1):''; var n=Number(whole.replace(/[.,]/g,'')+(cents?'.'+cents.replace(/[.,]/g,''):'')); return isFinite(n)?n:NaN;
  }
  function request(path, opts){
    opts=opts||{}; var t=''; try{ t=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    var headers={Authorization:'Bearer '+t}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(x){ var j=null; try{ j=x?JSON.parse(x):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
  // phone photos are big: shrink a slip photo before sending (a PDF goes as it is)
  function readReceipt(file){
    return new Promise(function(resolve, reject){
      var r=new FileReader(); r.onerror=function(){ reject(new Error('Could not read the photo')); };
      r.onload=function(){ var data=String(r.result);
        if(!/^image\//.test(file.type)) return resolve({name:file.name,data:data});
        var img=new Image(); img.onload=function(){ var max=1600, w=img.width, h=img.height, k=Math.min(1,max/Math.max(w,h)); var c=document.createElement('canvas'); c.width=Math.round(w*k); c.height=Math.round(h*k); c.getContext('2d').drawImage(img,0,0,c.width,c.height); resolve({name:file.name.replace(/\.\w+$/,'')+'.jpg',data:c.toDataURL('image/jpeg',0.82)}); };
        img.onerror=function(){ resolve({name:file.name,data:data}); }; img.src=data; };
      r.readAsDataURL(file);
    });
  }
  var CATS=[['TRAVEL','Fuel and travel'],['OFFICE','Phone, data and office'],['MARKETING','Marketing, printing, events'],['OTHER','Other']];
  var CLAIM={SUBMITTED:['wait','Waiting'],APPROVED:['new','Approved · next pay day'],REJECTED:['off','Declined'],PAID:['ok','Paid back']};
  var LEAVE={REQUESTED:['wait','Waiting'],APPROVED:['ok','Approved'],DECLINED:['off','Declined']};
  var host=null;
  function render(d){
    clear(host);
    if(!d.employee){ host.appendChild(make('p','sub','You are not on Churpay’s team list yet. Ask the owner to add you in HR, then claims and leave open here.')); return; }
    var bar=make('div','fin-actions'); var nc=btn('New claim','receipt','primary'); nc.addEventListener('click',function(){ claimForm(d.kmRateCents); }); var nl=btn('Ask for leave','beach'); nl.addEventListener('click',function(){ leaveForm(d); }); bar.appendChild(nc); bar.appendChild(nl); host.appendChild(bar);
    var left=make('div','fin-tiles small'); function tile(label,value){ var t=make('div','fin-tile'); t.appendChild(make('span','',label)); t.appendChild(make('b','num',value)); left.appendChild(t); }
    tile('Annual leave left', String(Math.max(0,Number(d.employee.annualLeaveDays)-Number(d.used.annual))).replace('.',',')+' days');
    tile('Sick leave left', String(Math.max(0,30-Number(d.used.sick))).replace('.',',')+' of 30');
    tile('Family responsibility', String(Math.max(0,3-Number(d.used.family))).replace('.',',')+' of 3');
    host.appendChild(left);
    var cc=make('section','card sunset sales-crm-records fin-card'); cc.appendChild(make('h3','','My claims')); cc.appendChild(make('p','sub','Paid back with your next pay once approved'));
    var rows=make('div','fin-rows'); (d.claims||[]).forEach(function(x){ var r=make('div','fin-row'); var l=make('div'); l.appendChild(make('span','',x.description)); l.appendChild(make('small','',day(x.spentOn)+' · '+rands(x.amountCents)+(x.km?' · '+String(x.km).replace('.',',')+' km':'')+(x.rejectReason?' · '+x.rejectReason:''))); r.appendChild(l); var s=CLAIM[x.status]||['off',x.status]; r.appendChild(make('em','stw '+s[0],s[1])); rows.appendChild(r); });
    if(!(d.claims||[]).length) rows.appendChild(make('p','sub','No claims yet.')); cc.appendChild(rows); host.appendChild(cc);
    var lc=make('section','card sunset sales-crm-records fin-card'); lc.appendChild(make('h3','','My leave'));
    var lr=make('div','fin-rows'); (d.leave||[]).forEach(function(x){ var r=make('div','fin-row'); var l=make('div'); l.appendChild(make('span','',(d.kinds.leave[x.kind]||x.kind))); l.appendChild(make('small','',day(x.fromDate)+(x.toDate!==x.fromDate?' – '+day(x.toDate):'')+' · '+String(Number(x.days)).replace('.',',')+' day'+(Number(x.days)===1?'':'s'))); r.appendChild(l); var s=LEAVE[x.status]||['off',x.status]; r.appendChild(make('em','stw '+s[0],s[1])); lr.appendChild(r); });
    if(!(d.leave||[]).length) lr.appendChild(make('p','sub','No leave yet.')); lc.appendChild(lr); host.appendChild(lc);
    // reviews shared with them (2026-10-08)
    if((d.reviews||[]).length){ var rc=make('section','card sunset sales-crm-records fin-card'); rc.appendChild(make('h3','','My reviews')); rc.appendChild(make('p','sub','Your check-ins: what went well, what to improve, and your goals'));
      d.reviews.forEach(function(x){ var b=make('div','hr-review'); b.appendChild(make('b','',x.period+' · '+day(x.heldOn)+(x.rating?' · '+x.rating+' of 5':'')));
        [['What went well',x.wentWell],['What to improve',x.toImprove],['Goals',x.goals]].forEach(function(f){ if(!f[1]) return; b.appendChild(make('small','',f[0])); b.appendChild(make('p','',f[1])); });
        if(x.nextReviewOn) b.appendChild(make('small','','Next review '+day(x.nextReviewOn))); rc.appendChild(b); });
      host.appendChild(rc); }
  }
  (function(){ var st=document.createElement('style'); st.textContent='.hr-review{border-top:1px solid var(--line);padding:12px 0;display:grid;gap:4px}.hr-review:first-of-type{border-top:0}.hr-review b{color:var(--ink)}.hr-review small{color:var(--muted);font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.04em;margin-top:6px}.hr-review p{margin:0;white-space:pre-wrap;line-height:1.5}'; document.head.appendChild(st); })();
  function load(){ if(!host) return; request('/hr/me').then(render).catch(fail); }
  function claimForm(kmRateCents){
    var file=null; var rate=Number(kmRateCents)||476;
    C().formPanel({title:'New claim',detail:'Money you spent for Churpay, with a photo of the slip. Driving your own car? Write the kilometres instead: paid at '+rands(rate)+' a km.',mode:'Claim',submitText:'Send',fields:[
      {key:'description',label:'What for',required:true,placeholder:'Fuel: Soweto churches, or Visits: Tembisa to Soweto and back'},
      {key:'category',label:'Kind',type:'select',value:'TRAVEL',options:CATS.map(function(c){ return {value:c[0],label:c[1]}; })},
      {key:'amount',label:'Amount on the slip (R)',inputmode:'decimal',placeholder:'450,00'},
      {key:'km',label:'Or kilometres driven',inputmode:'decimal',placeholder:'86'},
      {key:'spentOn',label:'Date paid',type:'date',required:true,value:today()},
      {key:'receipt',label:'Slip',type:'custom',build:function(){ var w=make('div'); var i=make('input'); i.type='file'; i.accept='image/*,application/pdf'; i.setAttribute('capture','environment'); i.addEventListener('change',function(){ file=i.files&&i.files[0]||null; }); w.appendChild(i); w.read=function(){ return file; }; return w; }}
    ]}).then(function(v){ if(!v) return; var km=Number(String(v.km||'').replace(',','.')); var byKm=isFinite(km)&&km>0; var a=byKm?0:readMoney(v.amount);
      if(!byKm&&(!isFinite(a)||a<=0)){ fail(new Error('Write the amount, like 450,00, or the kilometres driven')); return; }
      return (v.receipt?readReceipt(v.receipt):Promise.resolve(null)).then(function(r){ return request('/hr/claims',{method:'POST',body:{description:v.description,category:byKm?'TRAVEL':v.category,amountCents:byKm?undefined:Math.round(a*100),km:byKm?km:undefined,spentOn:v.spentOn,receipt:r}}); })
        .then(function(res){ C().toast(byKm?'Claim sent: '+rands(res.amountCents):'Claim sent'); load(); });
    }).catch(fail);
  }
  function leaveForm(d){
    C().formPanel({title:'Ask for leave',detail:'The owner approves it. Weekends are not counted.',mode:'Leave',submitText:'Send',fields:[
      {key:'kind',label:'Kind',type:'select',value:'ANNUAL',options:Object.keys(d.kinds.leave).map(function(k){ return {value:k,label:d.kinds.leave[k]}; })},
      {key:'fromDate',label:'First day',type:'date',required:true,value:today()},
      {key:'toDate',label:'Last day',type:'date',required:true,value:today()},
      {key:'half',label:'Half a day',type:'select',value:'no',options:[{value:'no',label:'No'},{value:'yes',label:'Yes (one day only)'}]},
      {key:'note',label:'Note',type:'textarea'}
    ]}).then(function(v){ if(!v) return; return request('/hr/leave',{method:'POST',body:{kind:v.kind,fromDate:v.fromDate,toDate:v.toDate,halfDay:v.half==='yes',note:v.note}}).then(function(){ C().toast('Leave request sent'); load(); }); }).catch(fail);
  }
  function mount(el){ host=el; host.classList.add('sales-crm','finance','hr'); if(!host.firstChild) host.appendChild(make('p','sub','Loading…')); load(); }
  window.ChurpayHrMe={mount:mount,reload:load};
})();
