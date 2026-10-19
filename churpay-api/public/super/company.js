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
  function card(title, sub){ return LockUI.card(title, sub); }
  function head(title, subText, buttons){ return LockUI.head(title, subText, buttons); }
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
  /* ---- Launch (founder 2026-10-15: 'please move launch to company not crm'): the launch plan, owner only ---- */
  function openLaunchPlan(){ return request('/company/launch-plan').then(function(d){ if(window.LockUI) LockUI.viewer('Launch 2027',d.html||'','A pastors\u2019 breakfast in Johannesburg · draft 1 · print, or save it as a PDF'); }).catch(function(err){ C().toast(err.message||'Could not open the launch plan'); }); }
  function renderLaunch(host){
    if(!host) return; clear(host); var L=window.LockUI; if(!L) return;
    var open=make('button','btn primary'); open.type='button'; open.appendChild(icon('confetti')); open.appendChild(document.createTextNode(' Open the launch plan')); open.addEventListener('click',openLaunchPlan);
    var c=L.card('Launch 2027','A pastors\u2019 breakfast in Johannesburg · draft 1, 15 October 2026');
    c.appendChild(L.big('40','demos booked on the morning · the target'));
    var r=L.rows();
    [['ob-cal','Thursday 11 March 2027, 08:00\u201311:30','Proposed · two weeks before Easter','wait','Proposed'],
     ['ob-people','250 invited, 100\u2013120 in the room','A pastor and the church\u2019s treasurer together · RSVPs on a Churpay event page','off','Guests'],
     ['ob-mic','Six speakers','Host pastor, a senior leader, you, a pastor of a live church, a treasurer and an MC · names by 4 December','wait','Choose'],
     ['ob-coins','R56 800 in full, R28 000 lean','Estimates until quoted','wait','Budget'],
     ['ob-cert','15 churches signed by 31 March, 10 paying by 30 April','Every guest called within 48 hours','off','Targets'],
     ['ob-checklist','Six decisions by 31 October','Date, speakers, host church, budget, launch offer, livestream','late','Decide']
    ].forEach(function(x){ r.appendChild(L.row({illo:x[0],title:x[1],meta:x[2],kind:x[3],word:x[4],onClick:openLaunchPlan})); });
    c.appendChild(r); c.appendChild(L.actions([open])); host.appendChild(c);
  }
  /* ---- Share raise (founder 2026-10-17: 'share raise is not in my company'): the share raise plan, owner only ---- */
  function openSharePlan(){ return request('/company/share-raise-plan').then(function(d){ if(window.LockUI) LockUI.viewer('Share raise',d.html||'','Selling Churpay shares from R1 000 each · draft 1 · general information, not legal or investment advice'); }).catch(function(err){ C().toast(err.message||'Could not open the share raise plan'); }); }
  function renderShares(host){
    if(!host) return; clear(host); var L=window.LockUI; if(!L) return;
    var open=make('button','btn primary'); open.type='button'; open.appendChild(icon('chart-pie')); open.appendChild(document.createTextNode(' Open the share raise plan')); open.addEventListener('click',openSharePlan);
    var c=L.card('Share raise','Selling Churpay shares to people who believe in it, from R1 000 each · draft 1, 16 October 2026 · general information, not legal or investment advice');
    c.appendChild(L.big('80%','yours after the example raise · R5.5m at R1 000 a share'));
    var r=L.rows();
    [['ob-people','1 · A small private round now','Up to 50 people you invite in writing, at most R1 million together · Companies Act s96(1)(g)','off','First'],
     ['ob-globe','2 · A crowdfunding platform after the launch','GoGetta: anyone from R1 000; raises of R1.5m–R10m; fees to ask for in writing','off','Many people'],
     ['ob-bank','3 · A public offer, later','The NL Mutual Bank way, with a prospectus; it fits the CP Bank stage','off','Later'],
     ['ob-coins','Split your 100 shares into 22 000','At an example R22 million value, one share is then R1 000; the split changes nothing about what you own','wait','Example'],
     ['ob-cal','Lawyer and accountant in November','Private round December–February · apply to GoGetta April–May 2027 · no share pitch at the launch','wait','Proposed'],
     ['ob-checklist','Six decisions before the lawyer meeting','Routes, how much and when, how much you keep, the starting value, the 50 people, the lawyer and accountant','late','Decide']
    ].forEach(function(x){ r.appendChild(L.row({illo:x[0],title:x[1],meta:x[2],kind:x[3],word:x[4],onClick:openSharePlan})); });
    c.appendChild(r); c.appendChild(L.actions([open])); host.appendChild(c);
  }
  function renderAll(){ renderIdentity(hosts.identity); renderRecord(hosts.record); renderPolicies(hosts.policies); renderGoals(hosts.goals); renderBoard(hosts.board); renderDocuments(hosts.documents); renderLaunch(hosts.launch); renderShares(hosts.shares); }

  /* ---- the lock's three blocks at the top of the tab: the record, the policies, the goals ---- */
  function overviewBlocks(){
    var grid=LockUI.grid(); var today=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE}));
    var items=data.record||[]; var done=items.filter(function(i){ return i.status==='DONE'||i.status==='NOT_NEEDED'; }).length;
    var rc=LockUI.card('Company record','What a registered company must have',{label:'Record',onClick:function(){ LockUI.go('company','Record'); }});
    rc.appendChild(LockUI.big(done+' of '+items.length,'in place')); rc.appendChild(LockUI.bricks(items.length?Math.round(done/items.length*100):0,12));
    var next=items.filter(function(i){ return i.renewsOn; }).sort(function(a,b){ return String(a.renewsOn).localeCompare(String(b.renewsOn)); }).slice(0,3);
    var rr=LockUI.rows();
    next.forEach(function(i){ var days=Math.round((new Date(i.renewsOn+'T12:00:00')-today)/86400000); rr.appendChild(LockUI.row({illo:ITEM_ILLO[i.deadlineKind]||'ob-cert',title:i.title,meta:'renews '+day(i.renewsOn),kind:days<0?'late':days<=30?'wait':'ok',word:days<0?'Late':days<=30?'Due soon':'On time'})); });
    var todo=items.filter(function(i){ return i.status==='TODO'; }).length; if(todo) rr.appendChild(LockUI.row({illo:'ob-cert',title:todo+' still to fill in',meta:'Numbers, documents and renewal dates',kind:'wait',word:'Fill in',onClick:function(){ LockUI.go('company','Record'); }}));
    if(!rr.childNodes.length) rr.appendChild(LockUI.row({illo:'ob-cert',title:'Everything is in place',meta:'No renewals coming up',kind:'ok',word:'Complete'}));
    rc.appendChild(rr); grid.appendChild(rc);
    var pols=data.policies||[]; var pub=pols.filter(function(p){ return p.status==='PUBLISHED'; }); var drafts=pols.filter(function(p){ return p.status==='DRAFT'; });
    var pc=LockUI.card('Policies','Published for the team to read and accept',{label:'Policies',onClick:function(){ LockUI.go('company','Policies'); }});
    pc.appendChild(LockUI.big(String(pub.length),pub.length===1?'policy published':'policies published'));
    var pr=LockUI.rows(); var waiting=pub.filter(function(p){ return p.waiting.length; });
    waiting.slice(0,3).forEach(function(p){ pr.appendChild(LockUI.row({illo:'ob-cert',title:p.title,meta:'waiting: '+p.waiting.join(', '),kind:'wait',word:p.accepted+' of '+(p.accepted+p.waiting.length)})); });
    if(pub.length&&!waiting.length) pr.appendChild(LockUI.row({illo:'ob-cert',title:'Everyone has accepted',meta:'All '+pub.length+' published polic'+(pub.length===1?'y':'ies'),kind:'ok',word:'Accepted'}));
    if(drafts.length) pr.appendChild(LockUI.row({illo:'ob-statement',title:drafts.length+' draft'+(drafts.length===1?'':'s'),meta:'Nobody sees a draft until you publish it',kind:'wait',word:'Publish',onClick:function(){ LockUI.go('company','Policies'); }}));
    if(!pr.childNodes.length) pr.appendChild(LockUI.row({illo:'ob-cert',title:'No policies yet',meta:'Start with the code of conduct and handling church money',kind:'off',word:'Write',onClick:function(){ LockUI.go('company','Policies'); }}));
    pc.appendChild(pr); grid.appendChild(pc);
    var goals=data.goals||[]; var reached=goals.filter(function(g){ return g.progress>=100; }).length;
    var gc=LockUI.card('Goals '+data.year,'What Churpay aims for this year',{label:'Goals',onClick:function(){ LockUI.go('company','Goals'); }});
    gc.appendChild(LockUI.big(reached+' of '+goals.length,'reached'));
    var gr=LockUI.rows();
    goals.slice(0,4).forEach(function(g){ gr.appendChild(LockUI.row({illo:g.measure==='INCOME'?'ob-coins':/PAYING|LIVE|CHURCH/.test(String(g.measure))?'ob-church':'ob-globe',title:g.title,meta:fmtGoal(g,g.current||0)+' of '+fmtGoal(g,g.target)+(g.dueOn?' · by '+day(g.dueOn):''),kind:g.progress>=100?'ok':g.progress>=50?'wait':'late',word:g.progress+'%'})); });
    if(!goals.length) gr.appendChild(LockUI.row({illo:'ob-globe',title:'No goals for '+data.year+' yet',meta:'Take them from your plan under Goals',kind:'off',word:'Add',onClick:function(){ LockUI.go('company','Goals'); }}));
    gc.appendChild(gr); grid.appendChild(gc);
    return grid;
  }

  /* ---- Who we are ---- */
  var VALUE_ILLO=[/church|first/i,'ob-church',/account|money|rand/i,'ob-statement',/respect|people|member/i,'ob-people',/ethic|honest|data/i,'ob-cert'];
  function valueIllo(v, i){ for(var k=0;k<VALUE_ILLO.length;k+=2){ if(VALUE_ILLO[k].test(String(v.title||''))) return VALUE_ILLO[k+1]; } return ['ob-church','ob-statement','ob-people','ob-cert'][i%4]; }
  function renderIdentity(host){
    if(!host) return; clear(host); var id=data.identity||{mission:'',vision:'',values:[]};
    var edit=btn('Edit','pencil','primary'); edit.addEventListener('click',editIdentity);
    host.appendChild(head('Who we are','Churpay’s mission, vision and values. Your team reads them on their own page: the sales app and the staff page, under Account.',[edit]));
    host.appendChild(overviewBlocks());
    var draft=!id.approvedAt;
    // mission and vision: a card each, the statement in the lock's note block
    var grid=LockUI.grid('two');
    [['Mission','What we do, every day',id.mission],['Vision','Where we are going',id.vision]].forEach(function(x){
      var c=card(x[0],x[1]); var note=make('div','notes'); var n=make('div'); n.appendChild(make('b','',x[2]||'Not written yet'));
      if(draft) n.appendChild(make('span','','Draft from the sales manual and Vision Series · press Edit and Save to make it Churpay’s own')); note.appendChild(n); c.appendChild(note); grid.appendChild(c); });
    host.appendChild(grid);
    // values: rows, one illustration each, the first letters spelling the word
    var vc=card('Values',id.valuesLine||'How we work');
    var vr=LockUI.rows(); (id.values||[]).forEach(function(v,i){ var r=LockUI.row({illo:valueIllo(v,i),title:v.title,meta:v.text}); var b=r.querySelector('.row-txt b'); if(b){ b.textContent=''; b.appendChild(initialTitle(v.title)); } vr.appendChild(r); });
    if(!(id.values||[]).length) vr.appendChild(LockUI.row({illo:'ob-cert',title:'No values written yet',meta:'Press Edit to add them',kind:'off',word:'Add',onClick:editIdentity}));
    vc.appendChild(vr); host.appendChild(vc);
    host.appendChild(LockUI.fine(draft?'The mission and vision are drafts from your sales manual and Vision Series. Press Edit and Save to make them Churpay’s own; the Draft label goes.':'Last changed '+day(id.updatedAt)+'.'));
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
  var ITEM_ILLO={CIPC:'ob-cert',SARS:'ob-statement',INSURANCE:'ob-house',LEASE:'ob-window',RENEWAL:'ob-cal',OTHER:'ob-cert'};
  function itemTable(host, items, empty){
    LockUI.list(host, items, function(i){ return {illo:ITEM_ILLO[i.deadlineKind]||'ob-cert',title:i.title,meta:[i.detail,i.reference?'No. '+i.reference:'',i.heldWith,i.renewsOn?'renews '+day(i.renewsOn):''].filter(Boolean).join(' · '),kind:STATUS_TONE[i.status]||'wait',word:data.statuses[i.status]||i.status,actions:[{label:'Edit',icon:'pencil',onClick:function(){ itemForm(i, i.section); }},{label:i.files?'Files ('+i.files+')':'Files',icon:'paperclip',onClick:function(){ openFiles('ITEM',i.id,i.title); }}]}; }, empty);
  }
  function renderRecord(host){
    if(!host) return; clear(host); var items=data.record||[];
    var add=btn('Add a line','plus','primary'); add.addEventListener('click',function(){ itemForm(null,'RECORD'); });
    var done=items.filter(function(i){ return i.status==='DONE'||i.status==='NOT_NEEDED'; }).length;
    host.appendChild(head('Company record','What a registered company must have: its numbers, its documents and when each renews. A renewal date goes to HR › Deadlines and shows on Today before it is due.',[add]));
    // the financial year end: the provisional tax, statements and tax return dates follow from it
    var ye=(data.identity||{}).yearEnd, fy=card('Financial year',ye?'Ends on '+yearEndLabel(ye)+' every year':'Set the day the financial year ends; the tax and statements dates below then fill in by themselves');
    if(ye&&data.taxDates){ var tl=make('div','co-taxdates'); [['IRP6_1','Provisional tax, first payment'],['IRP6_2','Provisional tax, second payment'],['AFS','Annual financial statements'],['ITR14','Company tax return']].forEach(function(x){ var r=make('div'); r.appendChild(make('small','',x[1])); r.appendChild(make('b','',day(data.taxDates[x[0]]))); tl.appendChild(r); }); fy.appendChild(tl); }
    var yb=btn(ye?'Change the year end':'Set the year end','calendar',ye?'ghost':'primary'); yb.addEventListener('click',yearEndForm); var yr=make('div','fin-actions lock-actions'); yr.appendChild(yb); fy.appendChild(yr);
    host.appendChild(fy);
    var c=card('What the company must have',done+' of '+items.length+' in place');
    itemTable(c, items, 'Nothing here yet.'); host.appendChild(c);
    // suppliers and their contracts: the last day to give notice becomes a deadline
    var sc=card('Suppliers and contracts','What Churpay pays for, when each contract ends or renews, and the last day to give notice');
    LockUI.list(sc, data.suppliers||[], function(i){ return {illo:'ob-laptop',title:i.title,meta:[i.detail,i.heldWith,i.renewsOn?'ends or renews '+day(i.renewsOn):'month to month',i.noticeBy?'notice by '+day(i.noticeBy):''].filter(Boolean).join(' · '),amount:i.costCents!=null?rands(i.costCents)+({MONTH:' a month',YEAR:' a year',ONCE:' once'}[i.costPeriod]||''):'',actions:[{label:'Edit',icon:'pencil',onClick:function(){ supplierForm(i); }},{label:i.files?'Contract ('+i.files+')':'Contract',icon:'paperclip',onClick:function(){ openFiles('ITEM',i.id,i.title); }}]}; }, 'No suppliers yet.');
    var sr=make('div','fin-actions lock-actions'); var sa=btn('Add a supplier','plus'); sa.addEventListener('click',function(){ supplierForm(null); }); sr.appendChild(sa);
    (data.supplierSuggestions||[]).forEach(function(x){ var b=btn(x.description,'plus'); b.title='From Finance › Costs'; b.addEventListener('click',function(){ supplierForm({title:x.description,detail:x.supplier||'',costCents:x.amountCents,costPeriod:x.yearly?'YEAR':'MONTH'}); }); sr.appendChild(b); });
    sc.appendChild(sr); host.appendChild(sc);
    // data incidents (POPIA): anyone on the team reports one from their own page; the owner records the rest
    var open=(data.incidents||[]).filter(function(x){ return x.status==='OPEN'; }).length;
    var ic=card('Data incidents (POPIA)',open?open+' open · tell the Information Regulator and the people affected as soon as reasonably possible':'Lost phones, a list sent to the wrong person, a hacked account: every time personal data may have reached the wrong hands');
    LockUI.list(ic, data.incidents||[], function(x){ return {illo:'ob-switch',title:x.title,meta:['Found '+day(x.foundOn)+(x.reportedBy?' by '+x.reportedBy:''),[x.dataAffected,x.peopleAffected!=null?x.peopleAffected+' people':''].filter(Boolean).join(', '),x.regulatorToldOn?'regulator told '+day(x.regulatorToldOn):'regulator not yet told',x.peopleToldOn?'people told '+day(x.peopleToldOn):'people not yet told'].filter(Boolean).join(' · '),kind:x.status==='OPEN'?'late':'ok',word:x.status==='OPEN'?'Open':'Closed',actions:[{label:'Open',icon:'pencil',onClick:function(){ incidentForm(x); }}]}; }, 'No incidents recorded.');
    var ib=btn('Log an incident','alert-triangle'); ib.addEventListener('click',function(){ incidentForm(null); }); var ir=make('div','fin-actions lock-actions'); ir.appendChild(ib); ic.appendChild(ir);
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
    var c=card('Policies',data.team?data.team+' people on the team accept published policies':'Add your team in HR and Admin › Staff access; they accept policies from their own page');
    LockUI.list(c, data.policies, function(p){ var acts=[{label:'Read and edit',icon:'pencil',onClick:function(){ policyForm(p); }}];
      if(p.status!=='RETIRED') acts.push({label:p.status==='PUBLISHED'?'Publish changes':'Publish',icon:'send',onClick:function(){ publish(p); }});
      if(p.status==='PUBLISHED'&&p.waiting.length) acts.push({label:'Remind',icon:'bell',onClick:function(){ request('/company/policies/'+p.id+'/remind',{method:'POST',body:{}}).then(function(r){ C().toast('Reminded by email: '+r.names.join(', ')); }).catch(fail); }});
      acts.push({label:p.status==='RETIRED'?'Bring back':'Retire',icon:p.status==='RETIRED'?'restore':'archive',cls:p.status==='RETIRED'?'':'danger',onClick:function(){ request('/company/policies/'+p.id+'/retire',{method:'POST',body:{}}).then(function(r){ C().toast(r.status==='RETIRED'?'Retired':'Back as a draft'); load(); }).catch(fail); }});
      acts.push({label:p.files?'Files ('+p.files+')':'Files',icon:'paperclip',onClick:function(){ openFiles('POLICY',p.id,p.title); }});
      var acc=p.status!=='PUBLISHED'?'':(p.accepted+' of '+(p.accepted+p.waiting.length)+' accepted'+(p.waiting.length?' · waiting: '+p.waiting.join(', '):''));
      return {illo:'ob-cert',title:p.title,meta:[p.summary,acc].filter(Boolean).join(' · '),kind:p.status==='PUBLISHED'?'ok':p.status==='RETIRED'?'off':'wait',word:p.status==='PUBLISHED'?'Published · v'+p.version:p.status==='RETIRED'?'Retired':'Draft',actions:acts}; }, 'No policies yet.');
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
    var done=data.goals.filter(function(g){ return g.progress>=100; }).length;
    var c=card('Goals for '+data.year,data.goals.length?done+' of '+data.goals.length+' reached':'No goals for '+data.year+' yet');
    var list=make('div','co-goals');
    data.goals.forEach(function(g){ var r=make('div','co-goal'); r.appendChild(LockUI.illo(g.measure==='INCOME'?'ob-coins':/PAYING|LIVE|CHURCH/.test(String(g.measure))?'ob-church':'ob-globe'));
      var body=make('div','co-goal-body'); var top=make('div','co-goal-top'); top.appendChild(make('b','',g.title)); top.appendChild(make('span','num',fmtGoal(g,g.current||0)+' of '+fmtGoal(g,g.target))); body.appendChild(top);
      body.appendChild(LockUI.bricks(g.progress,20,'sm'));
      body.appendChild(make('small','',[g.progress+'%',g.liveMeasure?'counts by itself':'you update it',g.ownerName?'owner: '+g.ownerName:'',g.dueOn?'by '+day(g.dueOn):''].filter(Boolean).join(' · ')));
      r.appendChild(body);
      var acts=make('span','row-acts'); acts.appendChild(LockUI.actBtn({label:'Edit',icon:'pencil',onClick:function(){ goalForm(g); }}));
      acts.appendChild(LockUI.actBtn({label:'Delete',cls:'danger',onClick:function(){ confirmDelete('this goal').then(function(v){ if(!v) return; return request('/company/goals/'+g.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); }); }).catch(fail); }}));
      r.appendChild(acts); list.appendChild(r); });
    c.appendChild(list); host.appendChild(c);
    var have={}; data.goals.forEach(function(g){ have[g.measure]=1; });
    var left=(data.suggestions||[]).filter(function(s){ return !have[s.measure]; });
    if(left.length){ var sg=card('From your plan','Where the plan you chose in Finance › Plan vs actual says Churpay will be in December '+data.year);
      sg.appendChild(LockUI.actions(left.map(function(s){ var b=btn(s.title,'plus'); b.addEventListener('click',function(){ goalForm({title:s.title,measure:s.measure,target:s.target,year:data.year}); }); return b; }))); host.appendChild(sg); }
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
  var DOC_ILLO={SALES:'ob-speaker',BRAND:'ob-window',TRAINING:'ob-hymnal',TEMPLATE:'ob-statement',LEGAL:'ob-cert',OTHER:'ob-more'};
  function renderDocuments(host){
    if(!host) return; clear(host);
    var add=btn('Add a document','plus','primary'); add.addEventListener('click',function(){ documentForm(null); });
    host.appendChild(head('Documents','The sales manual, brand files, flyers and templates in one place. Shared ones are on each person’s page, so everyone uses the latest version.',[add]));
    var docs=data.documents||[]; var shared=docs.filter(function(d){ return d.shared; }).length;
    var c=card('Documents',docs.length?docs.length+' document'+(docs.length===1?'':'s')+' · '+shared+' shared with the team':'');
    LockUI.list(c, docs, function(d){ var acts=[];
      if(d.link) acts.push({label:'Open link',icon:'external-link',onClick:function(){ window.open(d.link,'_blank','noopener'); }});
      acts.push({label:d.files?'Files ('+d.files+')':'Files',icon:'paperclip',onClick:function(){ openFiles('DOC',d.id,d.title); }});
      acts.push({label:'Edit',icon:'pencil',onClick:function(){ documentForm(d); }});
      return {illo:DOC_ILLO[d.category]||'ob-more',title:d.title,meta:[catName(d.category),d.description].filter(Boolean).join(' · '),kind:d.shared?'ok':'off',word:d.shared?'The team':'Only you',actions:acts}; }, 'No documents yet. Start with the sales manual and the logo files.');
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
    LockUI.list(pc, data.people, function(p){ return {illo:'ob-profile',title:p.fullName,meta:[data.roles[p.role]||p.role,p.email,p.appointedOn?'since '+day(p.appointedOn):'',p.leftOn?'left '+day(p.leftOn):''].filter(Boolean).join(' · '),amount:p.shares?num(p.shares)+' '+p.shareClass+' · '+p.percent+'%':'',kind:p.leftOn?'off':'ok',word:p.leftOn?'Left':'Current',actions:[{label:'Edit',icon:'pencil',onClick:function(){ personForm(p); }}]}; }, 'Nobody recorded yet. Add the directors and shareholders as they are at CIPC.');
    host.appendChild(pc);
    var dc=card('Founding documents','Each with its signed copy attached'); itemTable(dc, data.owners||[], 'Nothing here yet.');
    var addD=btn('Add a document','plus'); addD.addEventListener('click',function(){ itemForm(null,'OWNERS'); }); dc.appendChild(LockUI.actions([addD]));
    host.appendChild(dc);
    var mc=card('Minutes and resolutions','Every board or shareholders’ decision, written down and signed');
    LockUI.list(mc, data.minutes, function(m){ var t=String(m.decisions||'').replace(/\s+/g,' '); return {illo:'ob-statement',title:day(m.heldOn)+' · '+m.title,meta:[data.minuteKinds[m.kind]||m.kind,t?t.slice(0,140)+(t.length>140?'…':''):''].filter(Boolean).join(' · '),actions:[{label:'Open',icon:'pencil',onClick:function(){ minuteForm(m); }},{label:m.files?'Signed copy ('+m.files+')':'Signed copy',icon:'paperclip',onClick:function(){ openFiles('MINUTE',m.id,m.title); }}]}; }, 'No minutes yet.');
    var addM=btn('Add minutes or a resolution','plus'); addM.addEventListener('click',function(){ minuteForm(null); }); mc.appendChild(LockUI.actions([addM]));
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

  function mount(map){ if(mounted) return; mounted=true; hosts=map||{}; Object.keys(hosts).forEach(function(k){ if(hosts[k]){ hosts[k].classList.add('sales-crm','section-page-generated','finance','hr','co-host','lock'); hosts[k].appendChild(make('p','sub','Loading…')); } }); load(); }
  window.ChurpayCompany={mount:mount,reload:function(){ if(mounted) return load(); },renderText:renderText};
})();
