/* The Company tab (founder 2026-10-08: "business values, mission and vision … everything that is needed for a company"
   → "build all but i should be able to edit"): Who we are, Company record, Policies, Goals, Owners and board. Reads
   GET /api/super/company; every line is the owner's to edit. Forms, toasts and panels are the CRM's (sales-crm.js),
   tables are BetaTables, so it looks and behaves like the HR and Finance tabs. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function day(v){ if(!v) return ''; var d=new Date(String(v).length===10?v+'T12:00:00':v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}); }
  function num(n){ return Math.round(Number(n||0)).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function fileToData(file){ return new Promise(function(resolve, reject){ var r=new FileReader(); r.onload=function(){ resolve({name:file.name,data:String(r.result)}); }; r.onerror=function(){ reject(new Error('Could not read the file')); }; r.readAsDataURL(file); }); }
  function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
  function card(title, sub){ var c=make('section','card sunset sales-crm-records fin-card'); c.setAttribute('data-sunset-record','1'); if(title) c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('p','sub',sub)); return c; }
  function head(title, subText, buttons){ var hd=make('div','page-head'); var t=make('div'); t.appendChild(make('h3','',title)); t.appendChild(make('p','',subText)); hd.appendChild(t); var a=make('div','page-head-actions'); (buttons||[]).forEach(function(b){ a.appendChild(b); }); hd.appendChild(a); return hd; }
  function table(host, cols, rows, empty, label){ var t=make('div','beta-table-host'); host.appendChild(t); if(window.BetaTables) BetaTables.renderInto(t, cols, rows, empty||'Nothing yet.', {ariaLabel:label||'Company', noPaging:true}); return t; }
  function chip(tone, label){ return make('em','stw '+tone,label); }
  function cell(strong, muted){ var w=make('div','sales-crm-cell'); w.appendChild(make('strong','',strong)); if(muted) w.appendChild(make('span','sales-crm-line muted',muted)); return w; }
  function confirmDelete(what){ return C().formPanel({title:'Delete '+what+'?',detail:'It cannot be brought back.',mode:'Company',submitText:'Delete',danger:true,fields:[]}); }
  // a value's first letter stands out, so values like CARE read as the word they spell
  function initialTitle(title){ var b=make('b','co-value-title'); var t=String(title||''); b.appendChild(make('span','co-initial',t.charAt(0))); b.appendChild(document.createTextNode(t.slice(1))); return b; }
  // a policy or minutes text: blank lines make paragraphs, "- " lines make a list
  function renderText(body){
    var w=make('div','co-text'); String(body||'').split(/\n{2,}/).forEach(function(block){
      var lines=block.split('\n'); if(lines.every(function(l){ return /^\s*[-•]\s+/.test(l); })){ var ul=make('ul'); lines.forEach(function(l){ ul.appendChild(make('li','',l.replace(/^\s*[-•]\s+/,''))); }); w.appendChild(ul); }
      else w.appendChild(make('p','',block)); });
    return w;
  }
  // a signed-in file shown in the portal's viewer (as HR's documents)
  function openFile(id, title){
    fetch(API+'/company/files/'+id,{headers:{Authorization:'Bearer '+token()}}).then(function(r){ if(!r.ok) throw new Error('Could not open it'); return r.blob(); }).then(function(blob){
      var url=URL.createObjectURL(blob); var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex='1300';
      var panel=make('div','beta-modal beta-form-modal sales-crm-modal team-pay-viewer'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true'); panel.setAttribute('aria-label',title);
      var hd=make('div','beta-form-modal__head'); var tw=make('div'); tw.appendChild(make('h3','',title)); hd.appendChild(tw);
      var hb=make('div','sales-crm-modal-actions'); var dl=make('a','btn ghost'); dl.href=url; dl.download=title.replace(/[^\w.\- ]/g,'_'); dl.appendChild(icon('download')); dl.appendChild(document.createTextNode(' Download'));
      var x=make('button','beta-form-modal__close'); x.type='button'; x.setAttribute('aria-label','Close'); x.appendChild(icon('x')); hb.appendChild(dl); hb.appendChild(x); hd.appendChild(hb);
      var body=/^image\//.test(blob.type)?make('img','hr-file-img'):make('iframe','team-pay-frame'); body.src=url; if(body.tagName==='IFRAME') body.setAttribute('title',title); else body.alt=title;
      panel.appendChild(hd); panel.appendChild(body); backdrop.appendChild(panel); document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
      function close(){ backdrop.remove(); URL.revokeObjectURL(url); document.removeEventListener('keydown',onKey,true); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); }
      function onKey(ev){ if(ev.key==='Escape'){ ev.preventDefault(); close(); } }
      document.addEventListener('keydown',onKey,true); x.addEventListener('click',close);
    }).catch(fail);
  }
  // the files on a record line, a policy or a minute: open, delete, upload
  function openFiles(kind, id, title){
    request('/company/files?kind='+kind+'&id='+id).then(function(r){
      var list=make('div','hr-docs');
      if(!r.files.length) list.appendChild(make('p','sub','No file yet.'));
      r.files.forEach(function(f){ var row=make('div','fin-row'); var l=make('div'); l.appendChild(make('span','',f.filename)); l.appendChild(make('small','',day(f.createdAt)+' · '+Math.max(1,Math.round(f.sizeBytes/1024))+' KB')); row.appendChild(l);
        var acts=make('div','sales-crm-row-btns'); var o=btn('Open','eye'); o.addEventListener('click',function(){ openFile(f.id,f.filename); }); acts.appendChild(o);
        var del=btn('Delete','trash'); del.addEventListener('click',function(){ confirmDelete(f.filename).then(function(v){ if(!v) return; return request('/company/files/'+f.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); openFiles(kind,id,title); load(); }); }).catch(fail); }); acts.appendChild(del);
        row.appendChild(acts); list.appendChild(row); });
      C().formPanel({title:title+' · files',detail:'The certificate, letter, agreement or signed copy. PDF or photo, 5 MB at most.',mode:'Company',submitText:'Upload',fields:[
        {key:'list',label:'On file',type:'custom',wide:true,build:function(){ list.read=function(){ return null; }; return list; }},
        {key:'file',label:'Add a file',type:'custom',build:function(){ var w=make('div'); var i=make('input'); i.type='file'; i.accept='application/pdf,image/*'; var picked=null; i.addEventListener('change',function(){ picked=i.files&&i.files[0]||null; }); w.appendChild(i); w.read=function(){ return picked; }; return w; }}
      ]}).then(function(v){ if(!v) return; if(!v.file){ C().toast('Choose the file to upload'); return; }
        return fileToData(v.file).then(function(f){ return request('/company/files',{method:'POST',body:{kind:kind,id:id,file:f}}); }).then(function(){ C().toast('Uploaded'); load(); openFiles(kind,id,title); });
      }).catch(fail);
    }).catch(fail);
  }

  var data=null, hosts={}, mounted=false, year=null;
  function load(){ return request('/company'+(year?'?year='+year:'')).then(function(d){ data=d; year=d.year; renderAll(); }).catch(fail); }
  function renderAll(){ renderIdentity(hosts.identity); renderRecord(hosts.record); renderPolicies(hosts.policies); renderGoals(hosts.goals); renderBoard(hosts.board); renderDocuments(hosts.documents); }

  /* ---- Who we are ---- */
  function renderIdentity(host){
    if(!host) return; clear(host); var id=data.identity||{mission:'',vision:'',values:[]};
    var edit=btn('Edit','pencil','primary'); edit.addEventListener('click',editIdentity);
    host.appendChild(head('Who we are','Churpay’s mission, vision and values. Your team reads them on their own page: the sales app and the staff page, under Account.',[edit]));
    var draft=!id.approvedAt;
    var grid=make('div','co-grid');
    [['Mission','What we do, every day',id.mission],['Vision','Where we are going',id.vision]].forEach(function(x){
      var c=card('',''); var h=make('h3','',x[0]); if(draft) h.appendChild(make('em','co-draft','Draft · yours to change')); c.appendChild(h); c.appendChild(make('p','sub',x[1]));
      c.appendChild(make('p','co-statement',x[2]||'Not written yet')); grid.appendChild(c); });
    host.appendChild(grid);
    var vc=card('',''); var vh=make('h3','','Values'); if(!id.valuesApprovedAt&&draft) vh.appendChild(make('em','co-draft','Draft · yours to change')); vc.appendChild(vh); vc.appendChild(make('p','sub','How we work'));
    if(id.valuesLine) vc.appendChild(make('p','co-values-line',id.valuesLine));
    var vg=make('div','co-values'); (id.values||[]).forEach(function(v){ var b=make('div','co-value'); b.appendChild(icon(v.icon||'star')); b.appendChild(initialTitle(v.title)); b.appendChild(make('p','',v.text)); vg.appendChild(b); });
    vc.appendChild(vg); host.appendChild(vc);
    host.appendChild(make('p','table-count-note',draft?'The mission and vision are drafts from your sales manual and Vision Series. Press Edit and Save to make them Churpay’s own; the Draft label goes.':'Last changed '+day(id.updatedAt)+'.'));
  }
  function editIdentity(){
    var id=data.identity||{}; var rows=[];
    var editor=make('div','co-values-edit');
    function addRow(v){ v=v||{title:'',text:'',icon:'star'}; var r=make('div','co-value-row');
      var t=make('input'); t.placeholder='Value, e.g. Trust'; t.value=v.title||''; t.maxLength=60; t.setAttribute('aria-label','Value');
      var x=make('textarea'); x.rows=3; x.placeholder='What it means at Churpay'; x.value=v.text||''; x.maxLength=280; x.setAttribute('aria-label','What it means');
      var ic=make('select'); (data.icons||['star']).forEach(function(n){ var o=make('option','',n.replace(/-/g,' ')); o.value=n; if(n===(v.icon||'star')) o.selected=true; ic.appendChild(o); }); ic.setAttribute('aria-label','Icon');
      var rm=btn('Remove','trash'); var item={t:t,x:x,ic:ic,r:r}; rm.addEventListener('click',function(){ r.remove(); rows=rows.filter(function(z){ return z!==item; }); });
      var top=make('div','co-value-top'); top.appendChild(t); top.appendChild(ic); top.appendChild(rm); r.appendChild(top); r.appendChild(x); editor.insertBefore(r, more); rows.push(item); }
    var more=btn('Add a value','plus'); more.addEventListener('click',function(){ if(rows.length>=8){ C().toast('Eight values at most'); return; } addRow(); });
    editor.appendChild(more); (id.values||[]).forEach(addRow);
    editor.read=function(){ return rows.map(function(z){ return {title:z.t.value,text:z.x.value,icon:z.ic.value}; }); };
    C().formPanel({title:'Who we are',detail:'Saving makes these Churpay’s own words; the team sees them straight away.',mode:'Company',submitText:'Save',fields:[
      {key:'mission',label:'Mission: what we do, every day',type:'textarea',rows:3,wide:true,required:true,value:id.mission||''},
      {key:'vision',label:'Vision: where we are going',type:'textarea',rows:3,wide:true,required:true,value:id.vision||''},
      {key:'valuesLine',label:'One line above the values',value:id.valuesLine||'',wide:true,placeholder:'Churpay exists because we care.'},
      {key:'values',label:'Values: how we work',type:'custom',wide:true,build:function(){ return editor; }}
    ]}).then(function(v){ if(!v) return; return request('/company/identity',{method:'PATCH',body:{mission:v.mission,vision:v.vision,values:v.values,valuesLine:v.valuesLine}}).then(function(){ C().toast('Saved'); return load(); }); }).catch(fail);
  }

  /* ---- Company record (and the owners' documents, on Owners and board) ---- */
  var STATUS_TONE={TODO:'wait',DONE:'ok',NOT_YET:'off',NOT_NEEDED:'off'};
  var KIND_LABEL=[['CIPC','CIPC'],['SARS','SARS'],['INSURANCE','Insurance'],['LEASE','Lease'],['RENEWAL','Renewal'],['OTHER','Other']];
  function itemTable(host, items, empty){
    table(host,[
      {label:'What',render:function(i){ return cell(i.title,i.detail||''); }},
      {label:'Number',render:function(i){ return i.reference||i.heldWith?cell(i.reference||'—',i.heldWith||''):make('span','muted','—'); }},
      {label:'Renews',render:function(i){ return i.renewsOn?make('span','',day(i.renewsOn)):make('span','muted','—'); }},
      {label:'Status',status:false,render:function(i){ return chip(STATUS_TONE[i.status]||'wait',data.statuses[i.status]||i.status); }},
      {label:'Actions',render:function(i){ var w=make('div','sales-crm-row-btns');
        var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ itemForm(i, i.section); }); w.appendChild(ed);
        var fl=btn(i.files?'Files ('+i.files+')':'Files','paperclip'); fl.addEventListener('click',function(){ openFiles('ITEM',i.id,i.title); }); w.appendChild(fl);
        return w; }}
    ], items, empty, 'Company record');
  }
  function renderRecord(host){
    if(!host) return; clear(host); var items=data.record||[];
    var add=btn('Add a line','plus','primary'); add.addEventListener('click',function(){ itemForm(null,'RECORD'); });
    var done=items.filter(function(i){ return i.status==='DONE'||i.status==='NOT_NEEDED'; }).length;
    host.appendChild(head('Company record','What a registered company must have: its numbers, its documents and when each renews. A renewal date goes to HR › Deadlines and shows on Today before it is due.',[add]));
    // the financial year end: the provisional tax, statements and tax return dates follow from it
    var ye=(data.identity||{}).yearEnd, fy=card('Financial year',ye?'Ends on '+yearEndLabel(ye)+' every year':'Set the day the financial year ends; the tax and statements dates below then fill in by themselves');
    if(ye&&data.taxDates){ var tl=make('div','co-taxdates'); [['IRP6_1','Provisional tax, first payment'],['IRP6_2','Provisional tax, second payment'],['AFS','Annual financial statements'],['ITR14','Company tax return']].forEach(function(x){ var r=make('div'); r.appendChild(make('small','',x[1])); r.appendChild(make('b','',day(data.taxDates[x[0]]))); tl.appendChild(r); }); fy.appendChild(tl); }
    var yb=btn(ye?'Change the year end':'Set the year end','calendar',ye?'ghost':'primary'); yb.addEventListener('click',yearEndForm); var yr=make('div','fin-actions'); yr.appendChild(yb); fy.appendChild(yr);
    host.appendChild(fy);
    var c=card('',done+' of '+items.length+' in place');
    itemTable(c, items, 'Nothing here yet.'); host.appendChild(c);
    // suppliers and their contracts: the last day to give notice becomes a deadline
    var sc=card('Suppliers and contracts','What Churpay pays for, when each contract ends or renews, and the last day to give notice');
    table(sc,[
      {label:'Supplier',render:function(i){ return cell(i.title,[i.detail,i.heldWith].filter(Boolean).join(' · ')); }},
      {label:'Cost',render:function(i){ return i.costCents!=null?make('span','num',rands(i.costCents)+({MONTH:' a month',YEAR:' a year',ONCE:' once'}[i.costPeriod]||'')):make('span','muted','—'); }},
      {label:'Ends or renews',render:function(i){ return i.renewsOn?cell(day(i.renewsOn),i.noticeBy?'Notice by '+day(i.noticeBy):''):make('span','muted','Month to month'); }},
      {label:'Actions',render:function(i){ var w=make('div','sales-crm-row-btns'); var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ supplierForm(i); }); w.appendChild(ed);
        var fl=btn(i.files?'Contract ('+i.files+')':'Contract','paperclip'); fl.addEventListener('click',function(){ openFiles('ITEM',i.id,i.title); }); w.appendChild(fl); return w; }}
    ], data.suppliers||[], 'No suppliers yet.', 'Suppliers');
    var sr=make('div','fin-actions'); var sa=btn('Add a supplier','plus'); sa.addEventListener('click',function(){ supplierForm(null); }); sr.appendChild(sa);
    (data.supplierSuggestions||[]).forEach(function(x){ var b=btn(x.description,'plus'); b.title='From Finance › Costs'; b.addEventListener('click',function(){ supplierForm({title:x.description,detail:x.supplier||'',costCents:x.amountCents,costPeriod:x.yearly?'YEAR':'MONTH'}); }); sr.appendChild(b); });
    sc.appendChild(sr); host.appendChild(sc);
    // data incidents (POPIA): anyone on the team reports one from their own page; the owner records the rest
    var open=(data.incidents||[]).filter(function(x){ return x.status==='OPEN'; }).length;
    var ic=card('Data incidents (POPIA)',open?open+' open · tell the Information Regulator and the people affected as soon as reasonably possible':'Lost phones, a list sent to the wrong person, a hacked account: every time personal data may have reached the wrong hands');
    table(ic,[
      {label:'What',render:function(x){ return cell(x.title,'Found '+day(x.foundOn)+(x.reportedBy?' · by '+x.reportedBy:'')); }},
      {label:'Data',render:function(x){ return make('span','',[x.dataAffected,x.peopleAffected!=null?x.peopleAffected+' people':''].filter(Boolean).join(' · ')||'—'); }},
      {label:'Told',render:function(x){ return cell(x.regulatorToldOn?'Regulator '+day(x.regulatorToldOn):'Regulator not yet',x.peopleToldOn?'People '+day(x.peopleToldOn):'People not yet'); }},
      {label:'Status',status:false,render:function(x){ return chip(x.status==='OPEN'?'late':'ok',x.status==='OPEN'?'Open':'Closed'); }},
      {label:'Actions',render:function(x){ var w=make('div','sales-crm-row-btns'); var ed=btn('Open','pencil'); ed.addEventListener('click',function(){ incidentForm(x); }); w.appendChild(ed); return w; }}
    ], data.incidents||[], 'No incidents recorded.', 'Data incidents');
    var ib=btn('Log an incident','alert-triangle'); ib.addEventListener('click',function(){ incidentForm(null); }); var ir=make('div','fin-actions'); ir.appendChild(ib); ic.appendChild(ir);
    host.appendChild(ic);
  }
  function rands(c){ var n=Math.round(Number(c||0))/100; var whole=Math.floor(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var cc=Math.round((n%1)*100); return 'R '+whole+(cc?','+String(cc).padStart(2,'0'):''); }
  function readMoney(value){ var raw=String(value==null?'':value).replace(/[R\s ']/gi,''); if(!raw) return NaN; if(!/^[\d.,]+$/.test(raw)) return NaN; var lc=raw.lastIndexOf(','), ld=raw.lastIndexOf('.'), dec=-1; if(lc>=0&&ld>=0) dec=Math.max(lc,ld); else if(lc>=0||ld>=0){ var at=Math.max(lc,ld), sep=raw.charAt(at); var count=raw.split(sep).length-1, after=raw.length-at-1; dec=(count===1&&after!==3)?at:-1; } var whole=dec>=0?raw.slice(0,dec):raw, cents=dec>=0?raw.slice(dec+1):''; var n=Number(whole.replace(/[.,]/g,'')+(cents?'.'+cents.replace(/[.,]/g,''):'')); return isFinite(n)?n:NaN; }
  function supplierForm(i){
    i=i||{}; var isNew=!i.id;
    C().formPanel({title:isNew?'Add a supplier':i.title,detail:'When the contract ends or renews and how much notice it needs: the last day to give notice goes to HR › Deadlines.',mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'title',label:'Supplier or service',required:true,value:i.title||'',placeholder:'Google Cloud'},
      {key:'detail',label:'What for',value:i.detail||'',placeholder:'Servers and the database'},
      {key:'cost',label:'Cost (R)',inputmode:'decimal',value:i.costCents!=null?(Math.round(i.costCents)/100).toFixed(2).replace('.',','):''},
      {key:'costPeriod',label:'How often',type:'select',value:i.costPeriod||'MONTH',options:[{value:'MONTH',label:'A month'},{value:'YEAR',label:'A year'},{value:'ONCE',label:'Once'}]},
      {key:'renewsOn',label:'Contract ends or renews on',type:'date',value:i.renewsOn||'',help:'Leave empty for month to month'},
      {key:'noticeDays',label:'Notice needed (days)',type:'number',value:i.noticeDays==null?'30':String(i.noticeDays)},
      {key:'reference',label:'Account or contract number',value:i.reference||''},
      {key:'heldWith',label:'Contact',value:i.heldWith||'',placeholder:'Name, email or phone'},
      {key:'note',label:'Note',type:'textarea',rows:2,wide:true,value:i.note||''}
    ].concat(isNew?[]:[{key:'remove',label:'Delete this supplier',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Delete it and its contract file'}]}])}).then(function(v){ if(!v) return;
      if(v.remove==='yes') return request('/company/items/'+i.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); });
      var c=String(v.cost||'').trim()?readMoney(v.cost):null; if(c!==null&&(!isFinite(c)||c<0)){ fail(new Error('Write the cost, like 1 250,00')); return; }
      var body={section:'SUPPLIER',status:'DONE',title:v.title,detail:v.detail,reference:v.reference,heldWith:v.heldWith,renewsOn:v.renewsOn,noticeDays:v.noticeDays,costCents:c===null?'':Math.round(c*100),costPeriod:v.costPeriod,note:v.note};
      return request(isNew?'/company/items':'/company/items/'+i.id,{method:isNew?'POST':'PATCH',body:body}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); });
    }).catch(fail);
  }
  var MONTHS=['January','February','March','April','May','June','July','August','September','October','November','December'];
  function yearEndLabel(ye){ var p=String(ye).split('-'); return Number(p[1])+' '+MONTHS[Number(p[0])-1]; }
  function yearEndForm(){
    var ye=(data.identity||{}).yearEnd||'02-28'; var p=ye.split('-');
    C().formPanel({title:'Financial year end',detail:'Most South African companies end on 28 February. Your accountant and CIPC record say which day yours is. The provisional tax, statements and tax return dates follow, each a yearly line in HR › Deadlines.',mode:'Company',submitText:'Save',fields:[
      {key:'month',label:'Month',type:'select',value:p[0],options:MONTHS.map(function(m,i){ return {value:String(i+1).padStart(2,'0'),label:m}; })},
      {key:'day',label:'Day',type:'number',value:String(Number(p[1])),help:'The last day of the month for most companies'}
    ]}).then(function(v){ if(!v) return; var d=Math.max(1,Math.min(31,Math.trunc(Number(v.day)||0))); return request('/company/year-end',{method:'PATCH',body:{yearEnd:v.month+'-'+String(d).padStart(2,'0')}}).then(function(){ C().toast('Saved: the dates are on the record and in HR › Deadlines'); return load(); }); }).catch(fail);
  }
  function incidentForm(x){
    x=x||{}; var isNew=!x.id;
    C().formPanel({title:isNew?'Log a data incident':x.title,detail:'POPIA: tell the Information Regulator and the people affected as soon as reasonably possible. Write what happened while it is fresh.',mode:'Company',submitText:isNew?'Log it':'Save',fields:[
      {key:'title',label:'In a few words',required:true,value:x.title||'',placeholder:'Rep’s phone with the sales app was stolen'},
      {key:'happenedOn',label:'When it happened',type:'date',value:x.happenedOn||''},
      {key:'foundOn',label:'When we found out',type:'date',value:x.foundOn||''},
      {key:'whatHappened',label:'What happened',type:'textarea',rows:4,wide:true,value:x.whatHappened||''},
      {key:'dataAffected',label:'What data',value:x.dataAffected||'',placeholder:'Names and phone numbers of church admins'},
      {key:'peopleAffected',label:'How many people',type:'number',value:x.peopleAffected==null?'':String(x.peopleAffected)},
      {key:'regulatorToldOn',label:'Information Regulator told on',type:'date',value:x.regulatorToldOn||''},
      {key:'peopleToldOn',label:'People affected told on',type:'date',value:x.peopleToldOn||''},
      {key:'actions',label:'What we did',type:'textarea',rows:4,wide:true,value:x.actions||'',placeholder:'Signed the phone out, changed the password, told the churches…'},
      {key:'status',label:'Status',type:'select',value:x.status||'OPEN',options:[{value:'OPEN',label:'Open'},{value:'CLOSED',label:'Closed: dealt with'}]}
    ]}).then(function(v){ if(!v) return; return request(isNew?'/company/incidents':'/company/incidents/'+x.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Logged':'Saved'); return load(); }); }).catch(fail);
  }
  function itemForm(i, section){
    i=i||{}; var isNew=!i.id;
    C().formPanel({title:isNew?'Add a line':i.title,detail:i.why||'',mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'title',label:'What',required:true,value:i.title||''},
      {key:'status',label:'Status',type:'select',value:i.status||'TODO',options:Object.keys(data.statuses).map(function(k){ return {value:k,label:data.statuses[k]}; })},
      {key:'reference',label:'Number or reference',value:i.reference||'',placeholder:'Registration, tax or policy number'},
      {key:'heldWith',label:'Issued by or held with',value:i.heldWith||'',placeholder:'CIPC, SARS, the insurer…'},
      {key:'renewsOn',label:'Next renewal or due date',type:'date',value:i.renewsOn||'',help:'Goes to HR › Deadlines, repeating every year'},
      {key:'deadlineKind',label:'Kind of deadline',type:'select',value:i.deadlineKind||'RENEWAL',options:KIND_LABEL.map(function(k){ return {value:k[0],label:k[1]}; })},
      {key:'detail',label:'What it is',type:'textarea',rows:2,wide:true,value:i.detail||''},
      {key:'why',label:'Why Churpay needs it',type:'textarea',rows:2,wide:true,value:i.why||''},
      {key:'note',label:'Note',type:'textarea',rows:2,wide:true,value:i.note||''}
    ].concat(isNew?[]:[{key:'remove',label:'Delete this line',type:'select',value:'no',options:[{value:'no',label:'Keep it'},{value:'yes',label:'Delete it and its files'}]}])}).then(function(v){ if(!v) return;
      if(v.remove==='yes') return request('/company/items/'+i.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); });
      v.section=section||i.section||'RECORD'; delete v.remove;
      return request(isNew?'/company/items':'/company/items/'+i.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); });
    }).catch(fail);
  }

  /* ---- Policies ---- */
  function renderPolicies(host){
    if(!host) return; clear(host);
    var add=btn('Write a policy','plus','primary'); add.addEventListener('click',function(){ policyForm(null); });
    host.appendChild(head('Policies','The rules everyone at Churpay works by. A published policy is shown on each person’s page to read and accept; you see who has.',[add]));
    var c=card('',data.team?data.team+' people on the team accept published policies':'Add your team in HR and Admin › Staff access; they accept policies from their own page');
    table(c,[
      {label:'Policy',render:function(p){ return cell(p.title,p.summary||''); }},
      {label:'Status',status:false,render:function(p){ return p.status==='PUBLISHED'?chip('ok','Published · v'+p.version):p.status==='RETIRED'?chip('off','Retired'):chip('wait','Draft'); }},
      {label:'Accepted',render:function(p){ if(p.status!=='PUBLISHED') return make('span','muted','—'); return cell(p.accepted+' of '+(p.accepted+p.waiting.length),p.waiting.length?'Waiting: '+p.waiting.join(', '):'Everyone has'); }},
      {label:'Actions',render:function(p){ var w=make('div','sales-crm-row-btns');
        var ed=btn('Read and edit','pencil'); ed.addEventListener('click',function(){ policyForm(p); }); w.appendChild(ed);
        if(p.status!=='RETIRED'){ var pb=btn(p.status==='PUBLISHED'?'Publish changes':'Publish','send'); pb.addEventListener('click',function(){ publish(p); }); w.appendChild(pb); }
        if(p.status==='PUBLISHED'&&p.waiting.length){ var rm=btn('Remind','bell'); rm.addEventListener('click',function(){ request('/company/policies/'+p.id+'/remind',{method:'POST',body:{}}).then(function(r){ C().toast('Reminded by email: '+r.names.join(', ')); }).catch(fail); }); w.appendChild(rm); }
        var rt=btn(p.status==='RETIRED'?'Bring back':'Retire',p.status==='RETIRED'?'restore':'archive'); rt.addEventListener('click',function(){ request('/company/policies/'+p.id+'/retire',{method:'POST',body:{}}).then(function(r){ C().toast(r.status==='RETIRED'?'Retired':'Back as a draft'); load(); }).catch(fail); }); w.appendChild(rt);
        var fl=btn(p.files?'Files':'Files','paperclip'); fl.addEventListener('click',function(){ openFiles('POLICY',p.id,p.title); }); w.appendChild(fl);
        return w; }}
    ], data.policies, 'No policies yet.', 'Policies');
    host.appendChild(c);
  }
  function policyForm(p){
    p=p||{}; var isNew=!p.id;
    C().formPanel({title:isNew?'Write a policy':p.title,detail:p.status==='PUBLISHED'?'Published as version '+p.version+'. Saving keeps the team’s acceptance; press Publish changes to ask everyone to accept the new words.':'A draft: nobody sees it until you publish it.',mode:'Company',submitText:'Save',fields:[
      {key:'title',label:'Name',required:true,value:p.title||''},
      {key:'summary',label:'In one line',value:p.summary||'',wide:true},
      {key:'body',label:'The policy',type:'textarea',rows:18,wide:true,value:p.body||'',help:'Leave an empty line between paragraphs. Start lines with "- " for a list.'}
    ]}).then(function(v){ if(!v) return; return request(isNew?'/company/policies':'/company/policies/'+p.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast('Saved'); return load(); }); }).catch(fail);
  }
  function publish(p){
    var again=p.status==='PUBLISHED';
    C().formPanel({title:(again?'Publish the changes to ':'Publish ')+p.title+'?',detail:again?'Everyone is asked by email to read and accept the new version.':'Everyone on the team gets an email and is asked to read and accept it on their own page.',mode:'Company',submitText:'Publish',fields:[{type:'custom',key:'preview',label:'',wide:true,build:function(){ var w=renderText(p.body); w.read=function(){ return null; }; return w; }}]})
      .then(function(v){ if(!v) return; return request('/company/policies/'+p.id+'/publish',{method:'POST',body:{newVersion:again}}).then(function(r){ C().toast(r.telling?'Published · '+r.telling+' '+(r.telling===1?'person':'people')+' told by email':'Published'); return load(); }); }).catch(fail);
  }

  /* ---- Goals ---- */
  function fmtGoal(g, v){ return g.measure==='INCOME'?'R '+num(v):num(v)+(g.unit?' '+g.unit:''); }
  function renderGoals(host){
    if(!host) return; clear(host);
    var add=btn('Add a goal','plus','primary'); add.addEventListener('click',function(){ goalForm(null); });
    var pick=make('select'); var y0=new Date().getFullYear(); [y0-1,y0,y0+1,y0+2].forEach(function(y){ var o=make('option','',String(y)); o.value=y; if(y===data.year) o.selected=true; pick.appendChild(o); }); pick.setAttribute('aria-label','Year');
    pick.addEventListener('change',function(){ year=Number(pick.value); load(); });
    host.appendChild(head('Goals','What Churpay aims for this year. Paying churches, live churches and income count by themselves from the live numbers; anything else you update.',[pick,add]));
    var c=card('',data.goals.length?'':'');
    if(!data.goals.length) c.appendChild(make('p','sub','No goals for '+data.year+' yet.'));
    var list=make('div','co-goals');
    data.goals.forEach(function(g){ var r=make('div','co-goal'); var top=make('div','co-goal-top'); top.appendChild(make('b','',g.title)); top.appendChild(make('span','num',fmtGoal(g,g.current||0)+' of '+fmtGoal(g,g.target)));
      r.appendChild(top); var bar=make('div','co-bar'); var fill=make('span'); fill.style.width=g.progress+'%'; if(g.progress>=100) fill.className='done'; bar.appendChild(fill); r.appendChild(bar);
      r.appendChild(make('small','',[g.progress+'%',g.liveMeasure?'counts by itself':'you update it',g.ownerName?'owner: '+g.ownerName:'',g.dueOn?'by '+day(g.dueOn):''].filter(Boolean).join(' · ')));
      var acts=make('div','sales-crm-row-btns'); var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ goalForm(g); }); acts.appendChild(ed);
      var del=btn('Delete','trash'); del.addEventListener('click',function(){ confirmDelete('this goal').then(function(v){ if(!v) return; return request('/company/goals/'+g.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); }); }).catch(fail); }); acts.appendChild(del);
      r.appendChild(acts); list.appendChild(r); });
    c.appendChild(list); host.appendChild(c);
    var have={}; data.goals.forEach(function(g){ have[g.measure]=1; });
    var left=(data.suggestions||[]).filter(function(s){ return !have[s.measure]; });
    if(left.length){ var sg=card('From your plan','Where the plan you chose in Finance › Plan vs actual says Churpay will be in December '+data.year); var row=make('div','fin-actions');
      left.forEach(function(s){ var b=btn(s.title,'plus'); b.addEventListener('click',function(){ goalForm({title:s.title,measure:s.measure,target:s.target,year:data.year}); }); row.appendChild(b); }); sg.appendChild(row); host.appendChild(sg); }
  }
  function goalForm(g){
    g=g||{}; var isNew=!g.id;
    C().formPanel({title:isNew?'Add a goal':'Edit goal',detail:'For '+(g.year||data.year),mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'title',label:'The goal',required:true,value:g.title||'',placeholder:'50 paying churches by December'},
      {key:'measure',label:'How it is counted',type:'select',value:g.measure||'CUSTOM',options:Object.keys(data.measures).map(function(k){ return {value:k,label:data.measures[k]}; })},
      {key:'target',label:'Target',inputmode:'decimal',required:true,value:g.target==null?'':String(g.target)},
      {key:'currentValue',label:'Where it is now (only for “something else”)',inputmode:'decimal',value:g.currentValue==null?'':String(g.currentValue)},
      {key:'unit',label:'Unit (for “something else”)',value:g.unit||'',placeholder:'demos, visits, kiosks…'},
      {key:'ownerName',label:'Who owns it',value:g.ownerName||''},
      {key:'dueOn',label:'By',type:'date',value:g.dueOn||''},
      {key:'note',label:'Note',type:'textarea',rows:2,wide:true,value:g.note||''}
    ]}).then(function(v){ if(!v) return; v.year=g.year||data.year; return request(isNew?'/company/goals':'/company/goals/'+g.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); }); }).catch(fail);
  }

  /* ---- Documents: the library the team works from ---- */
  var DOC_CATS=[['SALES','Sales'],['BRAND','Brand and logos'],['TRAINING','Training'],['TEMPLATE','Templates'],['LEGAL','Legal'],['OTHER','Other']];
  function catName(k){ var c=DOC_CATS.filter(function(x){ return x[0]===k; })[0]; return c?c[1]:k; }
  function renderDocuments(host){
    if(!host) return; clear(host);
    var add=btn('Add a document','plus','primary'); add.addEventListener('click',function(){ documentForm(null); });
    host.appendChild(head('Documents','The sales manual, brand files, flyers and templates in one place. Shared ones are on each person’s page, so everyone uses the latest version.',[add]));
    var c=card('','');
    table(c,[
      {label:'Document',render:function(d){ return cell(d.title,d.description||''); }},
      {label:'Kind',render:function(d){ return make('span','',catName(d.category)); }},
      {label:'Who sees it',status:false,render:function(d){ return chip(d.shared?'ok':'off',d.shared?'The team':'Only you'); }},
      {label:'Actions',render:function(d){ var w=make('div','sales-crm-row-btns');
        if(d.link){ var a=make('a','btn ghost'); a.href=d.link; a.target='_blank'; a.rel='noopener'; a.appendChild(icon('external-link')); a.appendChild(document.createTextNode(' Open link')); w.appendChild(a); }
        var fl=btn(d.files?'Files ('+d.files+')':'Files','paperclip'); fl.addEventListener('click',function(){ openFiles('DOC',d.id,d.title); }); w.appendChild(fl);
        var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ documentForm(d); }); w.appendChild(ed); return w; }}
    ], data.documents||[], 'No documents yet. Start with the sales manual and the logo files.', 'Documents');
    host.appendChild(c);
  }
  function documentForm(d){
    d=d||{}; var isNew=!d.id;
    C().formPanel({title:isNew?'Add a document':d.title,detail:isNew?'Add it, then attach the file with Files, or give a link (Canva, Google Drive).':'',mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'title',label:'Name',required:true,value:d.title||'',placeholder:'Sales training manual'},
      {key:'category',label:'Kind',type:'select',value:d.category||'SALES',options:DOC_CATS.map(function(x){ return {value:x[0],label:x[1]}; })},
      {key:'description',label:'What it is for',value:d.description||'',wide:true},
      {key:'link',label:'Link (optional)',value:d.link||'',placeholder:'https://www.canva.com/…',wide:true},
      {key:'shared',label:'Who sees it',type:'select',value:d.shared===false?'false':'true',options:[{value:'true',label:'The team, on their own page'},{value:'false',label:'Only you'}]}
    ].concat(isNew?[]:[{key:'remove',label:'Delete this document',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Delete it and its files'}]}])}).then(function(v){ if(!v) return;
      if(v.remove==='yes') return request('/company/documents/'+d.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); });
      delete v.remove; v.shared=v.shared==='true';
      return request(isNew?'/company/documents':'/company/documents/'+d.id,{method:isNew?'POST':'PATCH',body:v}).then(function(r){ C().toast(isNew?'Added: now attach the file':'Saved'); return load().then(function(){ if(isNew&&r&&r.id&&!v.link) openFiles('DOC',r.id,v.title); }); });
    }).catch(fail);
  }

  /* ---- Owners and board ---- */
  function renderBoard(host){
    if(!host) return; clear(host);
    var addP=btn('Add a person','user-plus','primary'); addP.addEventListener('click',function(){ personForm(null); });
    host.appendChild(head('Owners and board','Directors and shareholders, the share register, the company’s founding documents, and the minutes and resolutions of every decision.',[addP]));
    var pc=card('Directors and shareholders','Shares and each owner’s part of the company');
    table(pc,[
      {label:'Name',render:function(p){ return cell(p.fullName,p.email||''); }},
      {label:'Role',render:function(p){ return make('span','',data.roles[p.role]||p.role); }},
      {label:'Shares',render:function(p){ return p.shares?cell(num(p.shares)+' '+p.shareClass,p.percent+'%'):make('span','muted','—'); }},
      {label:'Since',render:function(p){ return p.leftOn?cell(day(p.appointedOn)||'—','left '+day(p.leftOn)):make('span','',day(p.appointedOn)||'—'); }},
      {label:'Actions',render:function(p){ var w=make('div','sales-crm-row-btns'); var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ personForm(p); }); w.appendChild(ed); return w; }}
    ], data.people, 'Nobody recorded yet. Add the directors and shareholders as they are at CIPC.', 'Directors and shareholders');
    host.appendChild(pc);
    var dc=card('Founding documents','Each with its signed copy attached'); itemTable(dc, data.owners||[], 'Nothing here yet.');
    var addD=btn('Add a document','plus'); addD.addEventListener('click',function(){ itemForm(null,'OWNERS'); }); var dr=make('div','fin-actions'); dr.appendChild(addD); dc.appendChild(dr);
    host.appendChild(dc);
    var mc=card('Minutes and resolutions','Every board or shareholders’ decision, written down and signed');
    table(mc,[
      {label:'Date',render:function(m){ return make('span','',day(m.heldOn)); }},
      {label:'What',render:function(m){ return cell(m.title,data.minuteKinds[m.kind]||m.kind); }},
      {label:'Decided',render:function(m){ var t=String(m.decisions||'').replace(/\s+/g,' '); return make('span','',t?t.slice(0,140)+(t.length>140?'…':''):'—'); }},
      {label:'Actions',render:function(m){ var w=make('div','sales-crm-row-btns'); var ed=btn('Open','pencil'); ed.addEventListener('click',function(){ minuteForm(m); }); w.appendChild(ed);
        var fl=btn(m.files?'Signed copy ('+m.files+')':'Signed copy','paperclip'); fl.addEventListener('click',function(){ openFiles('MINUTE',m.id,m.title); }); w.appendChild(fl); return w; }}
    ], data.minutes, 'No minutes yet.', 'Minutes');
    var addM=btn('Add minutes or a resolution','plus'); addM.addEventListener('click',function(){ minuteForm(null); }); var mr=make('div','fin-actions'); mr.appendChild(addM); mc.appendChild(mr);
    host.appendChild(mc);
  }
  function personForm(p){
    p=p||{}; var isNew=!p.id;
    C().formPanel({title:isNew?'Add a person':p.fullName,detail:'As recorded at CIPC and in the securities register',mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'fullName',label:'Full name',required:true,value:p.fullName||''},
      {key:'role',label:'Role',type:'select',value:p.role||'DIRECTOR_SHAREHOLDER',options:Object.keys(data.roles).map(function(k){ return {value:k,label:data.roles[k]}; })},
      {key:'email',label:'Email',type:'email',value:p.email||''},
      {key:'shares',label:'Shares held',type:'number',value:p.shares==null?'0':String(p.shares)},
      {key:'shareClass',label:'Share class',value:p.shareClass||'Ordinary'},
      {key:'appointedOn',label:'Appointed or shares issued on',type:'date',value:p.appointedOn||''},
      {key:'leftOn',label:'Resigned or sold on',type:'date',value:p.leftOn||''},
      {key:'note',label:'Note',type:'textarea',rows:2,wide:true,value:p.note||''}
    ].concat(isNew?[]:[{key:'remove',label:'Delete this person',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Delete (a mistake; use “Resigned or sold on” for someone who left)'}]}])}).then(function(v){ if(!v) return;
      if(v.remove==='yes') return request('/company/people/'+p.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); });
      delete v.remove; return request(isNew?'/company/people':'/company/people/'+p.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); });
    }).catch(fail);
  }
  function minuteForm(m){
    m=m||{}; var isNew=!m.id;
    C().formPanel({title:isNew?'Minutes or a resolution':m.title,detail:isNew?'Write what was decided; attach the signed copy afterwards':day(m.heldOn),mode:'Company',submitText:isNew?'Add':'Save',fields:[
      {key:'kind',label:'Kind',type:'select',value:m.kind||'BOARD',options:Object.keys(data.minuteKinds).map(function(k){ return {value:k,label:data.minuteKinds[k]}; })},
      {key:'heldOn',label:'Date',type:'date',required:true,value:m.heldOn||''},
      {key:'title',label:'Title',required:true,value:m.title||'',placeholder:'Appointment of an accounting officer'},
      {key:'attendees',label:'Present',value:m.attendees||''},
      {key:'body',label:'What was discussed',type:'textarea',rows:8,wide:true,value:m.body||''},
      {key:'decisions',label:'Resolved',type:'textarea',rows:5,wide:true,value:m.decisions||'',placeholder:'- That …'}
    ].concat(isNew?[]:[{key:'remove',label:'Delete this record',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Delete it and its signed copy'}]}])}).then(function(v){ if(!v) return;
      if(v.remove==='yes') return request('/company/minutes/'+m.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); });
      delete v.remove; return request(isNew?'/company/minutes':'/company/minutes/'+m.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ C().toast(isNew?'Added':'Saved'); return load(); });
    }).catch(fail);
  }

  (function style(){ var st=document.createElement('style'); st.textContent=
    '.co-host{display:grid;gap:16px;align-content:start}.co-host>*{margin:0!important}.co-host>.page-head{align-items:center}'+
    '.co-grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}.co-grid .card{margin:0}'+
    '.co-statement{font-size:19px;line-height:1.45;color:var(--ink);font-weight:600;margin:6px 0 4px;max-width:60ch}'+
    '.co-draft{font-style:normal;font-size:11px;font-weight:700;padding:2px 8px;border-radius:999px;background:#FBF0E1;color:#8A5A12;margin-left:8px;vertical-align:2px}'+
    '.co-values{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;margin-top:10px}'+
    '.co-value{border:1px solid var(--line);border-radius:14px;padding:14px;background:var(--card)}.co-value i{font-size:22px;color:var(--cp-primary,#0EA5B7)}'+
    '.co-value b{display:block;font-size:15px;margin:6px 0 4px;color:var(--ink)}.co-initial{color:var(--cp-primary,#0EA5B7);font-size:22px;font-weight:800;margin-right:1px}'+
    '.co-values-line{margin:8px 0 0;font-size:17px;font-weight:700;color:var(--ink)}.co-value p{margin:0;font-size:13px;color:var(--muted);line-height:1.45}'+
    '.co-values-edit{display:grid!important;grid-template-columns:minmax(0,1fr)!important;gap:10px;width:100%;min-width:0}.co-values-edit>.co-value-row{width:100%;box-sizing:border-box}.co-values-edit>.btn{justify-self:start}label.field:has(.co-values-edit){grid-column:1/-1;display:grid;width:100%}.co-value-row{display:grid;gap:6px;padding:10px;border:1px solid var(--line);border-radius:12px}'+
    '.co-value-top{display:grid;grid-template-columns:1fr 160px auto;gap:8px}.co-values-edit input,.co-values-edit select,.co-values-edit textarea{width:100%;box-sizing:border-box;font:inherit;font-size:14px;padding:8px 10px;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--ink)}'+
    '.co-text p{margin:0 0 10px;line-height:1.55}.co-text ul{margin:0 0 10px 18px;padding:0}.co-text li{margin:0 0 6px;line-height:1.5}'+
    '.co-taxdates{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px;margin:10px 0}.co-taxdates>div{border:1px solid var(--line);border-radius:12px;padding:10px 12px}.co-taxdates small{display:block;color:var(--muted);font-size:12px}.co-taxdates b{color:var(--ink);font-size:15px}'+
    '.co-goals{display:grid;gap:14px}.co-goal{display:grid;gap:6px;padding:12px 0;border-bottom:1px solid var(--line)}.co-goal:last-child{border-bottom:0}'+
    '.co-goal-top{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}.co-goal-top b{font-size:15px;color:var(--ink)}.co-goal small{color:var(--muted);font-size:12px}'+
    '.co-bar{height:10px;border-radius:999px;background:var(--line);overflow:hidden}.co-bar span{display:block;height:100%;border-radius:999px;background:var(--cp-primary,#0EA5B7)}.co-bar span.done{background:#1F9D63}'+
    '@media (max-width:760px){.co-grid{grid-template-columns:1fr}.co-value-top{grid-template-columns:1fr}}';
    document.head.appendChild(st); })();

  function mount(map){ if(mounted) return; mounted=true; hosts=map||{}; Object.keys(hosts).forEach(function(k){ if(hosts[k]){ hosts[k].classList.add('sales-crm','section-page-generated','finance','hr','co-host'); hosts[k].appendChild(make('p','sub','Loading…')); } }); load(); }
  window.ChurpayCompany={mount:mount,reload:function(){ if(mounted) return load(); },renderText:renderText};
})();
