/* HR for running offices (founder 2026-10-07: "build all"): the HR tab's Claims, Leave, Equipment, Offices and
   Deadlines pills, and each person's documents (opened from HR › Team). Reads GET /api/super/hr; forms, toasts and
   panels are the CRM's (sales-crm.js), so it looks and behaves like the rest of the portal. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function rands(c){ var n=Math.round(Number(c||0))/100; var neg=n<0; n=Math.abs(n); var whole=Math.floor(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var cc=Math.round((n%1)*100); return (neg?'−':'')+'R '+whole+(cc?','+String(cc).padStart(2,'0'):''); }
  function day(v){ if(!v) return ''; var d=new Date(String(v).length===10?v+'T12:00:00':v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}); }
  function today(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function readMoney(value){
    var raw=String(value==null?'':value).replace(/[R\s ']/gi,''); if(!raw) return NaN; if(!/^[\d.,]+$/.test(raw)) return NaN;
    var lastComma=raw.lastIndexOf(','), lastDot=raw.lastIndexOf('.'), dec=-1;
    if(lastComma>=0&&lastDot>=0) dec=Math.max(lastComma,lastDot);
    else if(lastComma>=0||lastDot>=0){ var at=Math.max(lastComma,lastDot), sep=raw.charAt(at); var count=raw.split(sep).length-1, after=raw.length-at-1; dec=(count===1&&after!==3)?at:-1; }
    var whole=dec>=0?raw.slice(0,dec):raw, cents=dec>=0?raw.slice(dec+1):''; var n=Number(whole.replace(/[.,]/g,'')+(cents?'.'+cents.replace(/[.,]/g,''):'')); return isFinite(n)?n:NaN;
  }
  function moneyText(c){ return c?(Math.round(c)/100).toFixed(2).replace('.',','):''; }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function fileToData(file){ return new Promise(function(resolve, reject){ var r=new FileReader(); r.onload=function(){ resolve({name:file.name,data:String(r.result)}); }; r.onerror=function(){ reject(new Error('Could not read the file')); }; r.readAsDataURL(file); }); }
  // a signed-in file (receipt, contract) shown in the portal's viewer
  function openFile(path, title){
    fetch(API+path,{headers:{Authorization:'Bearer '+token()}}).then(function(r){ if(!r.ok) throw new Error('Could not open it'); return r.blob(); }).then(function(blob){
      var url=URL.createObjectURL(blob); var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex='1300';
      var panel=make('div','beta-modal beta-form-modal sales-crm-modal team-pay-viewer'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true'); panel.setAttribute('aria-label',title);
      var head=make('div','beta-form-modal__head'); var tw=make('div'); tw.appendChild(make('h3','',title)); head.appendChild(tw);
      var hb=make('div','sales-crm-modal-actions'); var dl=make('a','btn ghost'); dl.href=url; dl.download=title.replace(/[^\w.\- ]/g,'_'); dl.appendChild(icon('download')); dl.appendChild(document.createTextNode(' Download'));
      var x=make('button','beta-form-modal__close'); x.type='button'; x.setAttribute('aria-label','Close'); x.appendChild(icon('x')); hb.appendChild(dl); hb.appendChild(x); head.appendChild(hb);
      var body=/^image\//.test(blob.type)?make('img','hr-file-img'):make('iframe','team-pay-frame'); body.src=url; if(body.tagName==='IFRAME') body.setAttribute('title',title); else body.alt=title;
      panel.appendChild(head); panel.appendChild(body); backdrop.appendChild(panel); document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
      function close(){ backdrop.remove(); URL.revokeObjectURL(url); document.removeEventListener('keydown',onKey,true); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); }
      function onKey(ev){ if(ev.key==='Escape'){ ev.preventDefault(); close(); } }
      document.addEventListener('keydown',onKey,true); x.addEventListener('click',close);
    }).catch(fail);
  }
  function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
  function card(title, sub){ return LockUI.card(title, sub); }
  function head(title, subText, buttons){ return LockUI.head(title, subText, buttons); }
  function table(host, cols, rows, empty, label){ var t=make('div','beta-table-host'); host.appendChild(t); if(window.BetaTables) BetaTables.renderInto(t, cols, rows, empty||'Nothing yet.', {ariaLabel:label||'HR', noPaging:true}); return t; }
  function chip(tone, label){ return make('em','stw '+tone,label); }

  var data=null, hosts={}, mounted=false;
  var CATS=[['TRAVEL','Travel and fuel'],['OFFICE','Office, phones and data'],['MARKETING','Marketing and events'],['TECH','Servers and software'],['MESSAGING','WhatsApp, SMS and email'],['HARDWARE','Church kit stock'],['PROFESSIONAL','Accountant, legal and registrations'],['OTHER','Other']];
  function catLabel(k){ var c=CATS.filter(function(x){ return x[0]===k; })[0]; return c?c[1]:k; }
  function people(){ return (data&&data.employees||[]).filter(function(e){ return e.status==='ACTIVE'; }); }
  function officeName(id){ var o=(data&&data.offices||[]).filter(function(x){ return x.id===id; })[0]; return o?o.name:((data&&data.offices||[])[0]||{}).name||'Head office'; }
  function officeOptions(includeNone){ var list=(data&&data.offices||[]).filter(function(o){ return !o.closedOn; }).map(function(o){ return {value:o.id,label:o.name}; }); return includeNone?[{value:'',label:'Not in an office'}].concat(list):list; }
  function load(){ return request('/hr').then(function(d){ data=d; renderAll(); if(window.TeamPayView) window.TeamPayView.rerender(); }).catch(fail); }
  // what HR is waiting for, for the Team page's Needs you block (team-pay.js)
  function summary(){ if(!data) return null; var d=data; return {
    claims:(d.claims||[]).filter(function(x){ return x.status==='SUBMITTED'; }).length,
    leave:(d.leave||[]).filter(function(x){ return x.status==='REQUESTED'; }).length,
    late:(d.deadlines||[]).filter(function(x){ return x.state==='late'; }),
    soon:(d.deadlines||[]).filter(function(x){ return x.state==='soon'; }),
    repair:(d.assets||[]).filter(function(a){ return a.status==='REPAIR'||a.status==='LOST'; }).length,
    vat:d.vat||null }; }
  function renderAll(){ if(hosts.claims) renderClaims(hosts.claims); if(hosts.leave) renderLeave(hosts.leave); if(hosts.equipment) renderEquipment(hosts.equipment); if(hosts.offices) renderOffices(hosts.offices); if(hosts.deadlines) renderDeadlines(hosts.deadlines); }

  /* ---- Claims ---- */
  var CLAIM={SUBMITTED:['wait','To approve'],APPROVED:['new','Approved · next pay run'],REJECTED:['off','Declined'],PAID:['ok','Paid back']};
  var CLAIM_ILLO={TRAVEL:'ob-car',OFFICE:'ob-call',MARKETING:'ob-speaker',TECH:'ob-laptop',MESSAGING:'ob-chat',HARDWARE:'ob-projector',PROFESSIONAL:'ob-cert',OTHER:'ob-plate'};
  function renderClaims(host){
    clear(host); var add=btn('Add a claim','receipt','primary'); add.addEventListener('click',function(){ claimForm(); });
    var rateBtn=btn('Rate per km · '+rands(data.kmRateCents||476),'car'); rateBtn.addEventListener('click',kmRateForm);
    host.appendChild(head('Claims','Money the team spent for Churpay: fuel, data, printing. Driving their own car, they claim the kilometres at your rate. Approved claims are paid back with the next pay run and counted in Finance.',[rateBtn,add]));
    var open=(data.claims||[]).filter(function(x){ return x.status==='SUBMITTED'; }).length;
    var sumOf=function(st){ return (data.claims||[]).filter(function(x){ return x.status===st; }); }; var cents=function(l){ return l.reduce(function(t,x){ return t+Number(x.amountCents||0); },0); };
    host.appendChild(LockUI.blocks([
      {title:'To approve',big:sumOf('SUBMITTED').length,note:rands(cents(sumOf('SUBMITTED')))},
      {title:'Approved · next pay run',big:sumOf('APPROVED').length,note:rands(cents(sumOf('APPROVED')))},
      {title:'Paid back',big:sumOf('PAID').length,note:rands(cents(sumOf('PAID'))),rows:[{illo:'ob-car',title:'Rate per km',meta:rands(data.kmRateCents||476)}]}]));
    var c=card('Claims',open?open+' to approve':'Nothing waiting for you');
    LockUI.list(c, data.claims, function(x){ var s=CLAIM[x.status]||['off',x.status]; var acts=[];
      if(x.status==='SUBMITTED'||x.status==='REJECTED') acts.push({label:'Approve',icon:'check',onClick:function(){ request('/hr/claims/'+x.id+'/approve',{method:'POST',body:{}}).then(function(){ C().toast('Approved'); return load(); }).catch(fail); }});
      if(x.hasReceipt) acts.push({label:'Receipt',icon:'file-text',onClick:function(){ openFile('/hr/claims/'+x.id+'/receipt','Receipt · '+x.description); }});
      if(x.status==='SUBMITTED'||x.status==='APPROVED') acts.push({label:'Decline',cls:'danger',onClick:function(){ C().formPanel({title:'Decline this claim?',detail:x.employeeName+' · '+x.description+' · '+rands(x.amountCents),mode:'HR',submitText:'Decline',danger:true,fields:[{key:'reason',label:'Why',required:true,type:'textarea'}]}).then(function(v){ if(!v) return; return request('/hr/claims/'+x.id+'/reject',{method:'POST',body:{reason:v.reason}}).then(function(){ C().toast('Declined'); return load(); }); }).catch(fail); }});
      return {illo:CLAIM_ILLO[x.category]||'ob-plate',title:(x.employeeName||'Someone')+' · '+x.description,meta:[day(x.spentOn),catLabel(x.category),x.km?String(x.km).replace('.',',')+' km × '+rands(x.kmRateCents):'',x.rejectReason].filter(Boolean).join(' · '),amount:rands(x.amountCents),kind:s[0],word:s[1],actions:acts}; }, 'No claims yet');
    host.appendChild(c);
  }
  function kmRateForm(){
    C().formPanel({title:'Rate per kilometre',detail:'What Churpay pays a person for each km driven in their own car. SARS’s prescribed rate from 1 March 2025 is R4,76; change it when SARS does.',mode:'HR',submitText:'Save',fields:[
      {key:'rate',label:'Rand per km',inputmode:'decimal',required:true,value:moneyText(data.kmRateCents||476)}
    ]}).then(function(v){ if(!v) return; var a=readMoney(v.rate); if(!isFinite(a)||a<=0){ fail(new Error('Write the rate, like 4,76')); return; }
      return request('/hr/km-rate',{method:'PATCH',body:{kmRateCents:Math.round(a*100)}}).then(function(){ C().toast('Saved'); return load(); }); }).catch(fail);
  }
  function claimForm(){
    var receipt=null;
    C().formPanel({title:'Add a claim',detail:'For someone on the team. Claims you add are approved as you add them. For driving, write the kilometres: '+rands(data.kmRateCents||476)+' a km.',mode:'HR',submitText:'Add',fields:[
      {key:'employeeId',label:'Who spent it',type:'select',options:people().map(function(e){ return {value:e.id,label:e.fullName}; })},
      {key:'description',label:'What for',required:true,placeholder:'Fuel to Soweto churches'},
      {key:'category',label:'Kind',type:'select',value:'TRAVEL',options:CATS.map(function(c){ return {value:c[0],label:c[1]}; })},
      {key:'amount',label:'Amount on the slip (R)',inputmode:'decimal',placeholder:'450,00'},
      {key:'km',label:'Or kilometres driven',inputmode:'decimal',placeholder:'86'},
      {key:'spentOn',label:'Date paid',type:'date',required:true,value:today()},
      {key:'receipt',label:'Receipt (photo or PDF)',type:'custom',build:function(){ var w=make('div'); var i=make('input'); i.type='file'; i.accept='image/*,application/pdf'; i.addEventListener('change',function(){ receipt=i.files&&i.files[0]||null; }); w.appendChild(i); w.read=function(){ return receipt; }; return w; }}
    ]}).then(function(v){ if(!v) return; var km=Number(String(v.km||'').replace(',','.')); var byKm=isFinite(km)&&km>0; var a=byKm?0:readMoney(v.amount);
      if(!byKm&&(!isFinite(a)||a<=0)){ fail(new Error('Write the amount, like 450,00, or the kilometres driven')); return; }
      return (v.receipt?fileToData(v.receipt):Promise.resolve(null)).then(function(file){ return request('/hr/claims',{method:'POST',body:{employeeId:v.employeeId,description:v.description,category:byKm?'TRAVEL':v.category,amountCents:byKm?undefined:Math.round(a*100),km:byKm?km:undefined,spentOn:v.spentOn,receipt:file}}); })
        .then(function(){ C().toast('Claim added'); return load(); });
    }).catch(fail);
  }

  /* ---- Leave ---- */
  var LEAVE={REQUESTED:['wait','To answer'],APPROVED:['ok','Approved'],DECLINED:['off','Declined']};
  function renderLeave(host){
    clear(host); var add=btn('Record leave','beach','primary'); add.addEventListener('click',function(){ leaveForm(); });
    host.appendChild(head('Leave','Who is off and when, and what each person has left. Weekends are not counted; public holidays you take off by hand.',[add]));
    var lv=function(st){ return (data.leave||[]).filter(function(l){ return l.status===st; }); }; var daysOf=function(l){ return l.reduce(function(t,x){ return t+Number(x.days||0); },0); };
    var leftAll=people().reduce(function(t,e){ return t+Math.max(0,Number(e.annualLeaveDays)-Number(e.used.annual)); },0), allDays=people().reduce(function(t,e){ return t+Number(e.annualLeaveDays||0); },0);
    host.appendChild(LockUI.blocks([
      {title:'Waiting for your answer',big:lv('REQUESTED').length,note:String(daysOf(lv('REQUESTED'))).replace('.',',')+' days'},
      {title:'Approved',big:lv('APPROVED').length,note:String(daysOf(lv('APPROVED'))).replace('.',',')+' days'},
      {title:'Annual leave left',big:leftAll,note:'of '+allDays+' days · '+people().length+(people().length===1?' person':' people')}]));
    var grid=LockUI.grid('two');
    var bal=card('What each person has left','');
    LockUI.list(bal, people(), function(e){ var left=Math.max(0,Number(e.annualLeaveDays)-Number(e.used.annual)); return {illo:'ob-tent',title:e.fullName,meta:[officeName(e.officeId),'sick '+Math.max(0,30-Number(e.used.sick))+' of 30','family '+Math.max(0,3-Number(e.used.family))+' of 3'].join(' · '),amount:left+' of '+e.annualLeaveDays+' days',kind:left>0?'ok':'late',word:left>0?'Annual leave':'None left'}; }, 'Add your team in HR › Team first.');
    grid.appendChild(bal);
    var waiting=(data.leave||[]).filter(function(l){ return l.status==='REQUESTED'; }).length;
    var list=card('Leave',waiting?waiting+' request'+(waiting===1?'':'s')+' waiting for your answer':'Requests from the sales app wait here for your answer');
    LockUI.list(list, data.leave, function(l){ var st=LEAVE[l.status]||['off',l.status]; var acts=[];
      if(l.status!=='APPROVED') acts.push({label:'Approve',icon:'check',onClick:function(){ request('/hr/leave/'+l.id+'/approve',{method:'POST',body:{}}).then(function(){ C().toast('Approved'); return load(); }).catch(fail); }});
      if(l.status!=='DECLINED') acts.push({label:'Decline',cls:'danger',onClick:function(){ request('/hr/leave/'+l.id+'/decline',{method:'POST',body:{}}).then(function(){ C().toast('Declined'); return load(); }).catch(fail); }});
      return {illo:'ob-cal',title:l.employeeName+' · '+(data.kinds.leave[l.kind]||l.kind),meta:[day(l.fromDate)+(l.toDate!==l.fromDate?' to '+day(l.toDate):''),String(Number(l.days)).replace('.',',')+' day'+(Number(l.days)===1?'':'s'),l.note].filter(Boolean).join(' · '),kind:st[0],word:st[1],actions:acts}; }, 'No leave yet.');
    grid.appendChild(list); host.appendChild(grid);
  }
  function leaveForm(){
    C().formPanel({title:'Record leave',detail:'Leave you record is approved as you record it.',mode:'HR',submitText:'Save',fields:[
      {key:'employeeId',label:'Who',type:'select',options:people().map(function(e){ return {value:e.id,label:e.fullName}; })},
      {key:'kind',label:'Kind',type:'select',value:'ANNUAL',options:Object.keys(data.kinds.leave).map(function(k){ return {value:k,label:data.kinds.leave[k]}; })},
      {key:'fromDate',label:'First day',type:'date',required:true,value:today()},
      {key:'toDate',label:'Last day',type:'date',required:true,value:today()},
      {key:'half',label:'Half a day',type:'select',value:'no',options:[{value:'no',label:'No, full days'},{value:'yes',label:'Yes, half a day (one day only)'}]},
      {key:'note',label:'Note',type:'textarea'}
    ]}).then(function(v){ if(!v) return; return request('/hr/leave',{method:'POST',body:{employeeId:v.employeeId,kind:v.kind,fromDate:v.fromDate,toDate:v.toDate,halfDay:v.half==='yes',note:v.note}}).then(function(r){ C().toast('Saved · '+String(r.days).replace('.',',')+' day'+(r.days===1?'':'s')); return load(); }); }).catch(fail);
  }

  /* ---- Equipment ---- */
  var ASSET={IN_USE:['ok','In use'],IN_STOCK:['new','In stock'],REPAIR:['wait','Being repaired'],LOST:['late','Lost'],SOLD:['off','Sold'],RETIRED:['off','Retired']};
  var ASSET_ILLO={LAPTOP:'ob-laptop',PHONE:'ob-call',TABLET:'ob-qr',KIOSK:'ob-projector',PRINTER:'ob-tools',VEHICLE:'ob-car',FURNITURE:'ob-chair',OTHER:'ob-tools'};
  function renderEquipment(host){
    clear(host); var add=btn('Add equipment','device-laptop','primary'); add.addEventListener('click',function(){ assetForm(null); });
    var all=data.assets||[]; var value=all.filter(function(a){ return ['IN_USE','IN_STOCK','REPAIR'].indexOf(a.status)>=0; }).reduce(function(t,a){ return t+Number(a.costCents||0); },0);
    host.appendChild(head('Equipment','Laptops, phones, kiosks and stock: who has what, where, and what it cost',[add]));
    var st=function(k){ return all.filter(function(a){ return a.status===k; }); };
    host.appendChild(LockUI.blocks([
      {title:'In use',big:st('IN_USE').length,note:rands(st('IN_USE').reduce(function(t,a){ return t+Number(a.costCents||0); },0))},
      {title:'In stock',big:st('IN_STOCK').length,note:rands(st('IN_STOCK').reduce(function(t,a){ return t+Number(a.costCents||0); },0))},
      {title:'Repair or lost',big:st('REPAIR').length+st('LOST').length,note:st('REPAIR').length+' in repair · '+st('LOST').length+' lost'}]));
    var c=card('Equipment',rands(value)+' in use or in stock');
    LockUI.list(c, all, function(a){ var st=ASSET[a.status]||['off',a.status]; return {illo:ASSET_ILLO[a.kind]||'ob-tools',title:a.name,meta:[data.kinds.assets[a.kind]||a.kind,a.serial?'Serial '+a.serial:'',a.employeeName||'Nobody',officeName(a.officeId),a.loanLender?'Loan from '+a.loanLender:''].filter(Boolean).join(' · '),amount:a.costCents?rands(a.costCents):'',kind:st[0],word:st[1],actions:[{label:'Edit',icon:'pencil',onClick:function(){ assetForm(a); }}]}; }, 'Nothing yet');
    host.appendChild(c);
  }
  function assetForm(a){
    a=a||{}; var isNew=!a.id;
    C().formPanel({title:isNew?'Add equipment':'Edit '+a.name,detail:'Something Churpay owns',mode:'HR',submitText:isNew?'Add':'Save',fields:[
      {key:'name',label:'Name',required:true,value:a.name||'',placeholder:'MacBook Air, Sine'},
      {key:'kind',label:'Kind',type:'select',value:a.kind||'LAPTOP',options:Object.keys(data.kinds.assets).map(function(k){ return {value:k,label:data.kinds.assets[k]}; })},
      {key:'serial',label:'Serial number',value:a.serial||''},
      {key:'employeeId',label:'Who has it',type:'select',value:a.employeeId||'',options:[{value:'',label:'Nobody (in the office or stock)'}].concat(people().map(function(e){ return {value:e.id,label:e.fullName}; }))},
      {key:'officeId',label:'Office',type:'select',value:a.officeId||'',options:officeOptions(false)},
      {key:'cost',label:'Cost (R)',inputmode:'decimal',value:moneyText(a.costCents),placeholder:'14 999,00'},
      {key:'boughtOn',label:'Bought on',type:'date',value:a.boughtOn||''},
      // bought with a loan (Finance › Loans, 2026-10-15): the loan carries the repayments and what is still owed
      {key:'loanId',label:'Paid with',type:'select',value:a.loanId||'',options:[{value:'',label:'Churpay\u2019s own money'}].concat((data.loans||[]).filter(function(l){ return l.status==='ACTIVE'||l.id===a.loanId; }).map(function(l){ return {value:l.id,label:'Loan from '+l.lender+(l.purpose?' · '+l.purpose:'')}; })),help:(data.loans||[]).length?'':'Add the loan in Finance › Loans first'},
      {key:'status',label:'Status',type:'select',value:a.status||'IN_USE',options:Object.keys(ASSET).map(function(k){ return {value:k,label:ASSET[k][1]}; })},
      {key:'note',label:'Note',type:'textarea',value:a.note||''}
    ].concat(isNew?[{key:'record',label:'Also record the cost in Finance',type:'select',value:'yes',options:[{value:'yes',label:'Yes, it was bought on that date'},{value:'no',label:'No, it is already in Finance'}],help:'A loan the lender paid straight to the seller already counts the purchase'}]:[])}).then(function(v){ if(!v) return;
      var cost=v.cost?readMoney(v.cost):null; if(v.cost&&!isFinite(cost)){ fail(new Error('Write the cost, like 14 999,00')); return; }
      var body={name:v.name,kind:v.kind,serial:v.serial,employeeId:v.employeeId||null,officeId:v.officeId||null,costCents:cost==null?null:Math.round(cost*100),boughtOn:v.boughtOn,status:v.status,note:v.note,loanId:v.loanId||null,recordCost:v.record==='yes'};
      return request(isNew?'/hr/assets':'/hr/assets/'+a.id,{method:isNew?'POST':'PATCH',body:body}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); });
    }).catch(fail);
  }

  /* ---- Offices ---- */
  var KIND={HQ:'Head office',OFFICE:'Office',COWORK:'Co-working'};
  function renderOffices(host){
    clear(host); var add=btn('Add an office','building-plus','primary'); add.addEventListener('click',function(){ officeForm(null); });
    host.appendChild(head('Offices','Where the team works. People, costs and equipment belong to an office; churches count towards the office in their province.',[add]));
    var c=card('Offices',(data.offices||[]).length+' office'+((data.offices||[]).length===1?'':'s'));
    var countBy={}; people().forEach(function(e){ var k=e.officeId||((data.offices[0]||{}).id); countBy[k]=(countBy[k]||0)+1; });
    var openOff=(data.offices||[]).filter(function(o){ return !o.closedOn; }), provs={}; openOff.forEach(function(o){ if(o.province) provs[o.province]=1; });
    host.appendChild(LockUI.blocks([
      {title:'Offices',big:openOff.length,note:((data.offices||[]).length-openOff.length)+' closed'},
      {title:'People',big:people().length,note:'on the team'},
      {title:'Provinces',big:Object.keys(provs).length,note:Object.keys(provs).join(' · ')}]));
    LockUI.list(c, data.offices, function(o){ var n=countBy[o.id]||0; return {illo:'ob-house',title:o.name,meta:[KIND[o.kind]||o.kind,o.city,o.province,n+' '+(n===1?'person':'people')].filter(Boolean).join(' · '),kind:o.closedOn?'off':'ok',word:o.closedOn?'Closed '+day(o.closedOn):(o.openedOn?'Open since '+day(o.openedOn):'Open'),actions:[{label:'Edit',icon:'pencil',onClick:function(){ officeForm(o); }}]}; }, 'No offices yet.');
    host.appendChild(c);
  }
  function officeForm(o){
    o=o||{}; var isNew=!o.id;
    C().formPanel({title:isNew?'Add an office':'Edit '+o.name,detail:'',mode:'HR',submitText:isNew?'Add':'Save',fields:[
      {key:'name',label:'Name',required:true,value:o.name||'',placeholder:'Durban office'},
      {key:'kind',label:'Kind',type:'select',value:o.kind||'OFFICE',options:[{value:'OFFICE',label:'Office'},{value:'COWORK',label:'Co-working'},{value:'HQ',label:'Head office'}]},
      {key:'city',label:'City',value:o.city||''},
      {key:'province',label:'Province',type:'select',value:o.province||'',options:['','Gauteng','KwaZulu-Natal','Eastern Cape','Western Cape','Free State','Limpopo','Mpumalanga','North West','Northern Cape'].map(function(p){ return {value:p,label:p||'Choose'}; }),help:'Churches in this province count towards this office'},
      {key:'openedOn',label:'Opened',type:'date',value:o.openedOn||''},
      {key:'closedOn',label:'Closed (if it closed)',type:'date',value:o.closedOn||''}
    ]}).then(function(v){ if(!v) return; return request(isNew?'/hr/offices':'/hr/offices/'+o.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); }); }).catch(fail);
  }

  /* ---- Deadlines ---- */
  var DSTATE={late:['late','Late'],soon:['wait','Due soon'],later:['ok','Coming up'],done:['off','Done']};
  var SUGGEST=[['EMP201 (PAYE, UIF, SDL) to SARS','SARS','MONTHLY',7,'Once Churpay is registered as an employer'],['CIPC annual return','CIPC','YEARLY',0,'Within 30 business days after the company’s registration date'],['Apple Developer renewal','RENEWAL','YEARLY',0,''],['churpay.com domain renewal','RENEWAL','YEARLY',0,''],['Office lease renewal','LEASE','YEARLY',0,''],['Business insurance renewal','INSURANCE','YEARLY',0,'']];
  function renderDeadlines(host){
    clear(host); var add=btn('Add a deadline','calendar-plus','primary'); add.addEventListener('click',function(){ deadlineForm(null); });
    host.appendChild(head('Deadlines','What Churpay must do by a date: SARS, CIPC, leases, insurance, renewals. Each shows on Today before it is due.',[add]));
    var dl=function(k){ return (data.deadlines||[]).filter(function(d){ return d.state===k; }); }; var nextUp=(data.deadlines||[]).filter(function(d){ return d.state!=='done'; }).sort(function(a,b){ return String(a.dueOn).localeCompare(String(b.dueOn)); })[0];
    host.appendChild(LockUI.blocks([
      {title:'Late',big:dl('late').length,note:dl('late').length?dl('late')[0].title:'Everything is on time'},
      {title:'Coming up',big:dl('soon').length,note:nextUp?nextUp.title+' · '+day(nextUp.dueOn):''},
      {title:'VAT line',big:String(data.vat.pct).replace('.',',')+'%',note:'of R1 000 000 · '+rands(data.vat.turnoverCents)+' in the last 12 months'+(data.vat.pct>=80?' · talk to your accountant about registering':'')}]));
    var late=(data.deadlines||[]).filter(function(d){ return d.state==='late'; }).length;
    var c=card('Deadlines',late?late+' late':'Everything is on time');
    LockUI.list(c, data.deadlines, function(d){ var st=DSTATE[d.state]||['off',d.state]; var acts=[];
      if(d.state!=='done') acts.push({label:d.repeat==='NONE'?'Done':'Done · next one',icon:'check',onClick:function(){ request('/hr/deadlines/'+d.id+'/done',{method:'POST',body:{}}).then(function(){ C().toast(d.repeat==='NONE'?'Done':'Done. Next one is set'); return load(); }).catch(fail); }});
      acts.push({label:'Edit',icon:'pencil',onClick:function(){ deadlineForm(d); }});
      return {illo:d.kind==='SARS'?'ob-statement':d.kind==='CIPC'?'ob-cert':d.kind==='LEASE'?'ob-window':d.kind==='INSURANCE'?'ob-house':'ob-cal',title:d.title,meta:[day(d.dueOn),d.repeat==='MONTHLY'?'Every month':d.repeat==='YEARLY'?'Every year':'Once',d.note].filter(Boolean).join(' · '),kind:st[0],word:st[1],actions:acts}; }, 'No deadlines yet');
    host.appendChild(c);
    var have={}; (data.deadlines||[]).forEach(function(d){ have[d.title.toLowerCase()]=1; });
    var left=SUGGEST.filter(function(s){ return !have[s[0].toLowerCase()]; });
    if(left.length){ var sg=card('Common ones','Add a date to each that applies'); var bs=left.map(function(s){ var b=btn(s[0],'plus'); b.addEventListener('click',function(){ deadlineForm({title:s[0],kind:s[1],repeat:s[2],note:s[4],dueOn:s[3]?nextDay(s[3]):''}); }); return b; }); sg.appendChild(LockUI.actions(bs)); host.appendChild(sg); }
  }
  function nextDay(dom){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); if(d.getDate()>dom) d.setMonth(d.getMonth()+1); d.setDate(dom); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function deadlineForm(d){
    d=d||{}; var isNew=!d.id;
    C().formPanel({title:isNew?'Add a deadline':'Edit deadline',detail:'',mode:'HR',submitText:isNew?'Add':'Save',fields:[
      {key:'title',label:'What is due',required:true,value:d.title||''},
      {key:'kind',label:'Kind',type:'select',value:d.kind||'OTHER',options:[{value:'SARS',label:'SARS'},{value:'CIPC',label:'CIPC'},{value:'LEASE',label:'Lease'},{value:'INSURANCE',label:'Insurance'},{value:'RENEWAL',label:'Renewal'},{value:'OTHER',label:'Other'}]},
      {key:'dueOn',label:'Next due',type:'date',required:true,value:d.dueOn||''},
      {key:'repeat',label:'Repeats',type:'select',value:d.repeat||'NONE',options:[{value:'NONE',label:'Once'},{value:'MONTHLY',label:'Every month'},{value:'YEARLY',label:'Every year'}]},
      {key:'remindDays',label:'Show on Today this many days before',type:'number',value:d.remindDays==null?7:d.remindDays},
      {key:'note',label:'Note',type:'textarea',value:d.note||''}
    ]}).then(function(v){ if(!v) return; v.remindDays=Number(v.remindDays); return request(isNew?'/hr/deadlines':'/hr/deadlines/'+d.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); }); }).catch(fail);
  }

  /* ---- a person's documents (from HR › Team) ---- */
  function openDocuments(person){
    request('/hr/employees/'+person.id+'/documents').then(function(r){
      var kinds=(data&&data.kinds&&data.kinds.documents)||{CONTRACT:'Employment contract',ID:'ID copy',TAX:'Tax number proof',BANK:'Bank confirmation',QUALIFICATION:'Qualification',WARNING:'Warning or performance',OTHER:'Other'};
      var list=make('div','hr-docs');
      if(!r.documents.length) list.appendChild(make('p','sub','No documents yet. Start with the signed employment contract.'));
      r.documents.forEach(function(doc){ var row=make('div','fin-row'); var l=make('div'); l.appendChild(make('span','',doc.title)); l.appendChild(make('small','',(kinds[doc.kind]||doc.kind)+(doc.signedOn?' · signed '+day(doc.signedOn):'')+(doc.expiresOn?' · ends '+day(doc.expiresOn):'')+' · '+Math.max(1,Math.round(doc.sizeBytes/1024))+' KB')); row.appendChild(l);
        var acts=make('div','sales-crm-row-btns'); var o=btn('Open','eye'); o.addEventListener('click',function(){ openFile('/hr/documents/'+doc.id, doc.title); }); acts.appendChild(o);
        var del=btn('Delete','trash'); del.addEventListener('click',function(){ C().formPanel({title:'Delete '+doc.title+'?',detail:'It cannot be brought back.',mode:'HR',submitText:'Delete',danger:true,fields:[]}).then(function(v){ if(!v) return; return request('/hr/documents/'+doc.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); openDocuments(person); }); }).catch(fail); }); acts.appendChild(del);
        row.appendChild(acts); list.appendChild(row); });
      var file=null;
      C().formPanel({title:person.fullName+' · documents',detail:'Contract, ID, tax and bank proof, qualifications. Only you can see them.',mode:'HR',submitText:'Upload',fields:[
        {key:'list',label:'On file',type:'custom',wide:true,build:function(){ list.read=function(){ return null; }; return list; }},
        {type:'section',label:'Upload a document'},
        {key:'kind',label:'Kind',type:'select',value:'CONTRACT',options:Object.keys(kinds).map(function(k){ return {value:k,label:kinds[k]}; })},
        {key:'title',label:'Name',placeholder:'Employment contract 2026'},
        {key:'file',label:'File (PDF or photo, 5 MB at most)',type:'custom',build:function(){ var w=make('div'); var i=make('input'); i.type='file'; i.accept='application/pdf,image/*'; i.addEventListener('change',function(){ file=i.files&&i.files[0]||null; }); w.appendChild(i); w.read=function(){ return file; }; return w; }},
        {key:'signedOn',label:'Signed on',type:'date'},
        {key:'expiresOn',label:'Ends on (fixed-term contracts)',type:'date'}
      ]}).then(function(v){ if(!v) return; if(!v.file){ C().toast('Choose the file to upload'); return; }
        return fileToData(v.file).then(function(f){ return request('/hr/employees/'+person.id+'/documents',{method:'POST',body:{kind:v.kind,title:v.title,file:f,signedOn:v.signedOn,expiresOn:v.expiresOn}}); }).then(function(){ C().toast('Uploaded'); openDocuments(person); });
      }).catch(fail);
    }).catch(fail);
  }

  /* ---- someone leaves (round 2): last day, why, who takes their churches; sign-in off, equipment to collect ---- */
  function offboard(person, done){
    var reps=[]; var p0=Promise.resolve(); if(window.SalesCrm&&C().request) p0=C().request('/reps').then(function(r){ reps=(r.reps||[]).filter(function(x){ return x.active!==false&&String(x.email||'').toLowerCase()!==String(person.repEmail||'').toLowerCase()&&x.role!=='OWNER'; }); }).catch(function(){});
    p0.then(function(){
      var reasons=(data&&data.leavingReasons)||{RESIGNED:'Resigned',CONTRACT_ENDED:'Contract ended',DISMISSED:'Dismissed after a hearing',RETRENCHED:'Retrenched',OTHER:'Other'};
      var fields=[
        {key:'lastDay',label:'Last working day',type:'date',required:true,value:today()},
        {key:'reason',label:'Why',type:'select',value:'RESIGNED',options:Object.keys(reasons).map(function(k){ return {value:k,label:reasons[k]}; })}
      ];
      if(person.repEmail) fields.push({key:'leadsTo',label:'Who takes their open churches',type:'select',value:'',options:[{value:'',label:'Back to the unassigned list'}].concat(reps.map(function(r){ return {value:String(r.email).toLowerCase(),label:r.fullName||r.email}; }))});
      fields.push({key:'note',label:'Note',type:'textarea',rows:2,wide:true,placeholder:'Optional: what was agreed'});
      return C().formPanel({title:person.fullName+' is leaving',detail:'Their sign-in is switched off at once'+(person.repEmail?', their open churches move,':'')+' equipment they hold becomes a deadline on their last day, and their final pay stays in that month’s run.',mode:'HR',submitText:'Confirm',danger:true,fields:fields})
        .then(function(v){ if(!v) return; return request('/hr/employees/'+person.id+'/offboard',{method:'POST',body:v}).then(function(r){
          var lines=[r.signIns?'Sign-in switched off':'No sign-in to switch off', person.repEmail?(r.leads+' open church'+(r.leads===1?'':'es')+' moved'):'', r.assets.length?'Collect: '+r.assets.join(', '):'No equipment on record', r.finalPay].filter(Boolean);
          C().formPanel({title:person.fullName+' has left',detail:'Done. What is left for you:',mode:'HR',submitText:'Close',fields:lines.map(function(l){ return {type:'help',label:l}; })});
          load(); if(done) done(); }); });
    }).catch(fail);
  }
  /* ---- reviews (round 2): a regular check-in; shared ones the person reads in the app ---- */
  function openReviews(person){
    request('/hr/employees/'+person.id+'/reviews').then(function(r){
      var list=make('div','hr-docs');
      if(!r.reviews.length) list.appendChild(make('p','sub','No reviews yet. A first check-in three months after they start, then every quarter, keeps everyone clear.'));
      r.reviews.forEach(function(x){ var row=make('div','fin-row'); var l=make('div'); l.appendChild(make('span','',x.period+(x.rating?' · '+x.rating+' of 5':''))); l.appendChild(make('small','',day(x.heldOn)+(x.nextReviewOn?' · next '+day(x.nextReviewOn):'')+(x.shared?' · shared with them':' · private'))); row.appendChild(l);
        var acts=make('div','sales-crm-row-btns'); var o=btn('Open','pencil'); o.addEventListener('click',function(){ reviewForm(person,x); }); acts.appendChild(o); row.appendChild(acts); list.appendChild(row); });
      C().formPanel({title:person.fullName+' · reviews',detail:'What went well, what to improve, and the goals until the next one.',mode:'HR',submitText:'Write a review',fields:[
        {key:'list',label:'',type:'custom',wide:true,build:function(){ list.read=function(){ return null; }; return list; }}
      ]}).then(function(v){ if(v) reviewForm(person,null); }).catch(fail);
    }).catch(fail);
  }
  function quarter(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+' Q'+(Math.floor(d.getMonth()/3)+1); }
  function inMonths(n){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); d.setMonth(d.getMonth()+n); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function reviewForm(person, x){
    x=x||{}; var isNew=!x.id;
    C().formPanel({title:(isNew?'Review: ':'')+person.fullName,detail:isNew?'Write it with them, or straight after you met.':x.period+' · '+day(x.heldOn),mode:'HR',submitText:isNew?'Save the review':'Save',fields:[
      {key:'period',label:'Which review',required:true,value:x.period||quarter(),placeholder:'2026 Q4, Probation'},
      {key:'heldOn',label:'Met on',type:'date',required:true,value:x.heldOn||today()},
      {key:'wentWell',label:'What went well',type:'textarea',rows:4,wide:true,value:x.wentWell||''},
      {key:'toImprove',label:'What to improve',type:'textarea',rows:4,wide:true,value:x.toImprove||''},
      {key:'goals',label:'Goals until the next review',type:'textarea',rows:4,wide:true,value:x.goals||'',placeholder:'- 10 paying churches\n- Demo done within a week of booking'},
      {key:'rating',label:'Overall (optional)',type:'select',value:x.rating==null?'':String(x.rating),options:[{value:'',label:'No rating'},{value:'5',label:'5 · Excellent'},{value:'4',label:'4 · Good'},{value:'3',label:'3 · Meets expectations'},{value:'2',label:'2 · Needs to improve'},{value:'1',label:'1 · Not acceptable'}]},
      {key:'nextReviewOn',label:'Next review on',type:'date',value:x.nextReviewOn||inMonths(3)},
      {key:'shared',label:'Who reads it',type:'select',value:x.shared===false?'false':'true',options:[{value:'true',label:'Shared: they read it in the app'},{value:'false',label:'Private: only you and HR'}]}
    ]}).then(function(v){ if(!v) return; v.shared=v.shared==='true'; return request(isNew?'/hr/employees/'+person.id+'/reviews':'/hr/reviews/'+x.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast('Review saved'); openReviews(person); }); }).catch(fail);
  }

  function mount(map){ if(mounted) return; mounted=true; hosts=map||{}; Object.keys(hosts).forEach(function(k){ if(hosts[k]){ hosts[k].classList.add('sales-crm','section-page-generated','finance','hr','lock'); hosts[k].appendChild(make('p','sub','Loading…')); } }); load(); }
  window.ChurpayHr={mount:mount,reload:function(){ if(mounted) return load(); },summary:summary,openDocuments:openDocuments,openReviews:openReviews,offboard:offboard,offices:function(){ return data?data.offices:[]; }};
})();
