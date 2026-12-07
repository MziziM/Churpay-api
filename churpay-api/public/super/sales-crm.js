/* Growth › CRM. One module, two homes: the owner's Growth tab (super/beta.html) and the rep's own workspace
   (super/sales-beta.html). Tables come from BetaTables; forms and the lead page use the portal's full-panel shell. */
(function(){
  'use strict';
  var TOKEN_KEY='churpay.super.token';
  var API='/api/super/sales';
  var VIEWS=[['week','This week'],['booked','Booked'],['followup','Follow up'],['promising','Promising'],['won','Won · 30d'],['lost','Lost']];
  var PROVINCES=['Gauteng','KwaZulu-Natal','Western Cape','Eastern Cape','Limpopo','Mpumalanga','North West','Free State','Northern Cape'];
  // a rep's regions in a few words: "Gauteng · Ekurhuleni, Pretoria" or "All of KwaZulu-Natal"
  function regionWords(regions){
    var list=Array.isArray(regions)?regions:[]; if(!list.length) return '-';
    var by={}; list.forEach(function(r){ (by[r.province]=by[r.province]||[]).push(r.city); });
    return Object.keys(by).map(function(p){ return by[p].some(function(c){ return !c; })?'All of '+p:p+' · '+by[p].join(', '); }).join('; ');
  }
  var LOST_CHOICES=[['HAS_SYSTEM','Already has a system'],['TOO_SMALL','Too small for now'],['NOT_INTERESTED','Not interested'],['NO_ANSWER','Could not reach them'],['LATER','Not now, try later'],['OTHER','Other']];
  // reactions on a call, WhatsApp, visit or demo (founder 2026-10-19: 'lets add reactions in crm'): the ones given, with
  // how many, and a smiley that opens the five on a tap; tapping one again takes it off
  var REACTION_EMOJI=['👍','🔥','🙏','👏','💪'], REACTABLE=['CALL','WHATSAPP','VISIT','DEMO','NOTE'];
  // path: where the toggle goes; a reply under an entry passes its own (founder 2026-10-19: 'add them in comments too')
  function reactionBar(a, meEmail, path){
    if(!a||!a.id) return null;
    if(!path&&(REACTABLE.indexOf(a.kind)<0||a.actorEmail==='system')) return null;
    var bar=make('div','sales-crm-reactions'); var trayOpen=false; var me=String(meEmail||'').toLowerCase();
    function paint(){
      clear(bar); var list=a.reactions||[];
      REACTION_EMOJI.forEach(function(e){ var who=list.filter(function(r){ return r.emoji===e; }); if(!who.length) return;
        var mine=who.some(function(r){ return r.email===me; });
        var b=make('button','sales-crm-reaction'); b.type='button'; b.setAttribute('aria-pressed',mine?'true':'false');
        b.title=who.map(function(r){ return String(r.name||r.email).split(' ')[0]; }).join(', '); b.setAttribute('aria-label',e+' from '+b.title);
        b.appendChild(document.createTextNode(e)); b.appendChild(make('b','',String(who.length)));
        b.addEventListener('click',function(ev){ ev.stopPropagation(); toggle(e); }); bar.appendChild(b); });
      var add=make('button','sales-crm-reaction add'); add.type='button'; add.setAttribute('aria-label','React'); add.setAttribute('aria-expanded',trayOpen?'true':'false'); add.appendChild(icon('mood-plus'));
      add.addEventListener('click',function(ev){ ev.stopPropagation(); trayOpen=!trayOpen; paint(); }); bar.appendChild(add);
      if(trayOpen){ var tray=make('span','sales-crm-reaction-tray');
        REACTION_EMOJI.forEach(function(e){ var mine=list.some(function(r){ return r.emoji===e&&r.email===me; }); var t=make('button','',e); t.type='button'; t.setAttribute('aria-label',e); t.setAttribute('aria-pressed',mine?'true':'false');
          t.addEventListener('click',function(ev){ ev.stopPropagation(); trayOpen=false; toggle(e); }); tray.appendChild(t); });
        bar.appendChild(tray); }
    }
    function toggle(e){ request(path||('/activities/'+a.id+'/reactions'),{method:'POST',body:{emoji:e}}).then(function(r){ a.reactions=r.reactions||[]; paint(); }).catch(function(err){ toast(err.message||'Could not react'); }); }
    paint(); return bar;
  }
  var STAGES=[['NEW','New'],['CONTACTED','Contacted'],['DEMO','Demo'],['ONBOARDING','Onboarding'],['TRIAL','Trial'],['WON','Won'],['LOST','Lost']];
  var SOURCES=[['REP_LINK','Signup link'],['REFERRAL','Referral'],['NETWORK','Pastors’ network'],['CONFERENCE','Conference'],['WALK_IN','Visit'],['WEBSITE','Website'],['BOOK_DEMO','Demo booking'],['APP_STORE','App store'],['RESEARCH','Lead research'],['OTHER','Other']];
  var INTERESTS=[['UNSURE','Not sure yet'],['STARTER','Starter'],['GROWTH','Growth'],['CHURCH_PLUS','Church+']];
  var SIZES=[['','Not known'],['SMALL','Under 100 members'],['MEDIUM','100 – 499 members'],['LARGE','500+ members']];
  // pastors' ideas for Churpay (founder 2026-11-04): where in Churpay, as the server's src/sales-ideas.js IDEA_AREAS
  var IDEA_AREAS=[['GIVING','Giving: online, QR and recurring'],['APP',"Members' app"],['PEOPLE','People and families'],['CHURCH_LIFE','Services, check-in and events'],['KIDS',"Children's church"],['GROUPS','Groups, care and prayer'],['MESSAGES','WhatsApp and messages'],['FINANCE','Finance, cash counts and reports'],['KIOSK','Door tablet'],['PORTAL','Admin portal in general'],['SIGNUP','Signing up and getting started'],['PRICING','Pricing and fees'],['SUPPORT','Support and training'],['OTHER','Something else']];
  var IDEA_WEIGHTS=[['NICE','Nice to have'],['HELPS','Would help them a lot'],['MUST','Must have before they join']];
  var IDEA_STATUSES=[['NEW','New'],['PLANNED','Planned'],['DONE','Done'],['NOT_NOW','Not for now']];
  var IDEA_TONE={NEW:'wait',PLANNED:'new',DONE:'ok',NOT_NOW:'off'};
  /* What a rep can say happened, in the words they use: [kind, outcome, label, icon, a planned step it finishes]. */
  var DONE_ACTIONS=[['CALL','REACHED','Called','phone',/\b(call|phone|ring|follow ?up)/i],['CALL','NO_ANSWER','No answer','phone-off',null],['WHATSAPP','REACHED','WhatsApp sent','brand-whatsapp',/whatsapp|message|\bsms\b|\bsend\b|\blink\b/i],['VISIT','','Church visited','map-pin',/visit|\bmeet|go to|pop in/i],['CALL','BOOKED','Demo booked','calendar-plus',/\bbook/i],['DEMO','','Demo done','presentation',/demo|present/i],['NOTE','','Note','note',null],['EMAIL','','Email sent','mail',/e-?mail|\bmail\b/i],['CALL','VOICEMAIL','Left voicemail','phone-pause',null],['WHATSAPP','REACHED','WhatsApp reply received','message-reply',null],['EMAIL','REPLIED','Email reply received','mail-opened',null]];
  // the order a rep reads them in: voicemail sits beside No answer (founder 2026-10-12)
  function doneList(){ return [0,1,8,2,9,3,4,5,7,10,6].map(function(i){ return DONE_ACTIONS[i]; }); }
  // the action that finishes a planned step; booking is checked before the demo itself ("Call to book a demo" = booked)
  function doneActionFor(step){ var t=String(step||''); if(!t.trim()) return null; var order=[4,3,5,7,2,0]; /* email before WhatsApp: "Send the pricing by email" is an email */ for(var i=0;i<order.length;i++){ var a=DONE_ACTIONS[order[i]]; if(a[4]&&a[4].test(t)) return a; } return null; }
  var KINDS={CALL:['phone','Call'],WHATSAPP:['brand-whatsapp','WhatsApp'],VISIT:['map-pin','Visit'],DEMO:['presentation','Demo'],EMAIL:['mail','Email'],NOTE:['note','Note'],STAGE:['arrows-right','Update']};
  var TONE_ICON={new:'sparkles',wait:'clock',late:'alert-circle',ok:'circle-check',off:'circle-x'};
  var ZONE='Africa/Johannesburg';
  var SIGN_IN_URL=window.location.host+'/super/login/?for=sales';
  var SIGNUP_BASE='https://churpay.com/onboarding?rep=';
  var KIND_LABEL={GROWTH_MONTHLY:'Growth · monthly',CHURCH_PLUS_MONTHLY:'Church+ · monthly',ANNUAL:'Annual plan'};

  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function labelOf(list, value){ for(var i=0;i<list.length;i++){ if(list[i][0]===value) return list[i][1]; } return value||'-'; }
  function options(list){ return list.map(function(p){ return {value:p[0],label:p[1]}; }); }
  function token(){ try{ return window.localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }

  // CRM › Activity (founder 2026-11-12: "where can we place team activity" → its own pill after Pipeline): the pill draws the
  // same activity the window drew; a notification about a rep's update opens the pill with that rep and this week
  var pendingActivity=null;
  function goActivityPage(o){
    var pill=Array.prototype.filter.call(document.querySelectorAll('.panel[data-panel="crm"] .section-tabs button'),function(b){ return (b.querySelector('.qa-label')||b).textContent.trim()==='Activity'; })[0];
    if(!pill) return false; pendingActivity=o||null;
    var nav=document.querySelector('#nav button[data-tab="crm"]'); if(nav&&!nav.classList.contains('active')) nav.click();
    window.setTimeout(function(){ pill.click(); try{ window.scrollTo({top:0,behavior:'smooth'}); }catch(_e){} },nav&&!nav.classList.contains('active')?120:0);
    return true;
  }
  function renderActivityPage(host){
    if(!host) return; var o=pendingActivity; pendingActivity=null;
    if(exposed.renderActivity) return exposed.renderActivity(host,o);
    clear(host); host.appendChild(make('p','table-count-note','Loading…')); window.setTimeout(function(){ if(exposed.renderActivity) exposed.renderActivity(host,o); },600);
  }
  var exposed={}; var IS_OWNER_PORTAL=/^\/super\/(?:portal|beta\.html)$/.test(location.pathname);
  var signInRedirect=null;
  function request(path, opts){
    opts=opts||{};
    var headers={Authorization:'Bearer '+token()};
    if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var json=null; try{ json=t?JSON.parse(t):null; }catch(_e){}
        // a sign-in lasts 12 hours: say so and go to the sign-in page, never a bare "Unauthorized" (founder 2026-10-16)
        if(res.status===401){ var out=new Error('Your sign-in has ended (sign-ins last 12 hours). Taking you to sign in again.'); out.status=401; out.body=json||{};
          if(!signInRedirect){ signInRedirect=window.setTimeout(function(){ window.location.href='/super/login/'; },2500); } throw out; }
        // the calendar refused the time (founder 2026-10-22): offer the free times or "Book anyway", then send it again
        if(res.status===409&&json&&json.code==='CLASH'&&opts.body&&typeof opts.body==='object'&&!opts.noClash){
          return clashChoice(json).then(function(choice){
            if(!choice){ var no=new Error('Not booked. Choose another time when you are ready.'); no.status=409; no.body=json; no.cancelled=true; throw no; }
            var again={}; Object.keys(opts.body).forEach(function(k){ again[k]=opts.body[k]; });
            if(choice.at) again.nextStepAt=choice.at; else again.bookAnyway=true;
            return request(path,{method:opts.method,body:again});
          });
        }
        if(!res.ok){ var err=new Error((json&&json.error)||('HTTP '+res.status)); err.status=res.status; err.body=json||{}; throw err; }
        // a call or message that sat on a demo or a visit was moved to the next free time: say where
        if(json&&json.moved&&json.moved.message) window.setTimeout(function(){ toast(json.moved.message,6000); },400);
        return json; }); });
  }
  /* "That time is taken" (founder 2026-10-22, plan CdZ1wmRyQpMNKfy2Fyzi6P): what it runs into, the nearest free times to
     pick, and Book anyway. Resolves {at} for a free time, {anyway:true}, or null when the rep cancels. */
  function clashChoice(json){
    return new Promise(function(resolve){
      var b=json.booking||{}; var p=openPanel('That time is taken',json.error||'','Calendar'); p.onClose=function(v){ resolve(v||null); };
      var body=make('div','inline-action-card beta-form-modal__body sales-crm-clash');
      var rows=make('div','rows'); (json.clashes||[]).slice(0,4).forEach(function(c){
        var what=c.kind==='DEMO'?(c.online?'Online demo':'Demo'):c.kind==='VISIT'?'Visit':c.kind==='CALL'?'Call':'Step';
        rows.appendChild(illoRow(c.kind==='VISIT'?'ob-car':c.kind==='DEMO'?'ob-cal':'ob-call',what+' · '+c.churchName,dayTime(c.start)+'–'+hourMin(c.end)+(c.step?' · '+c.step:''),make('em','stw late',c.reason==='DRIVE'?'No time to drive':'Same time'))); });
      body.appendChild(rows);
      var chosen=(json.suggestions||[])[0]||null;
      var bookBtn=make('button','btn primary'); bookBtn.type='button';
      function paintBook(){ clear(bookBtn); bookBtn.appendChild(icon('calendar-check')); bookBtn.appendChild(document.createTextNode(chosen?' Book '+dayTime(chosen):' No free time found')); bookBtn.disabled=!chosen; }
      if((json.suggestions||[]).length){
        body.appendChild(make('p','beta-form-help','Free '+(b.minutes?b.minutes+' minutes ':'')+'from then:'));
        var slots=make('div','sales-crm-slots'); slots.setAttribute('role','group'); slots.setAttribute('aria-label','Free times');
        json.suggestions.forEach(function(at){ var s=make('button','sales-crm-slot'+(at===chosen?' on':'')); s.type='button'; s.setAttribute('aria-pressed',at===chosen?'true':'false'); s.appendChild(document.createTextNode(dayTime(at)));
          s.addEventListener('click',function(){ chosen=at; Array.prototype.forEach.call(slots.children,function(x){ var on=x===s; x.classList.toggle('on',on); x.setAttribute('aria-pressed',on?'true':'false'); }); paintBook(); });
          slots.appendChild(s); });
        body.appendChild(slots);
      } else body.appendChild(make('p','beta-form-help','No free time in the next three weeks around it. Choose a time yourself, or book it anyway.'));
      paintBook();
      var acts=make('div','inline-page-actions');
      var anyway=make('button','btn ghost'); anyway.type='button'; anyway.appendChild(document.createTextNode(b.start?'Book '+hourMin(b.start)+' anyway':'Book anyway'));
      var cancel=make('button','btn ghost','Cancel'); cancel.type='button';
      bookBtn.addEventListener('click',function(){ if(chosen) p.close({at:chosen}); });
      anyway.addEventListener('click',function(){ p.close({anyway:true}); });
      cancel.addEventListener('click',function(){ p.close(null); });
      acts.appendChild(cancel); acts.appendChild(anyway); acts.appendChild(bookBtn); body.appendChild(acts);
      body.appendChild(make('p','sales-crm-fine','Book anyway keeps both, and the calendar marks them with a red edge.'));
      p.shell.appendChild(body); p.focus();
    });
  }
  function dayTime(iso){ return new Date(iso).toLocaleString('en-ZA',{timeZone:ZONE,weekday:'short',day:'numeric',month:'short',hour:'2-digit',minute:'2-digit',hour12:false}); }
  function hourMin(iso){ return new Date(iso).toLocaleTimeString('en-ZA',{timeZone:ZONE,hour:'2-digit',minute:'2-digit',hour12:false}); }
  /* a file the API serves only with the token: fetch it, hand back an object URL */
  var blobUrls={};
  function blobUrl(path){
    if(blobUrls[path]) return blobUrls[path];
    blobUrls[path]=fetch(API+path,{headers:{Authorization:'Bearer '+token()},credentials:'same-origin'}).then(function(res){ if(!res.ok) throw new Error('HTTP '+res.status); return res.blob(); }).then(function(b){ return URL.createObjectURL(b); });
    return blobUrls[path];
  }
  function download(path, fallbackName){
    return fetch(API+path,{headers:{Authorization:'Bearer '+token()},credentials:'same-origin'}).then(function(res){
      if(!res.ok) return res.text().then(function(t){ var j=null; try{ j=JSON.parse(t); }catch(_e){} throw new Error((j&&j.error)||('HTTP '+res.status)); });
      var cd=res.headers.get('Content-Disposition')||''; var m=/filename="([^"]+)"/.exec(cd);
      return res.blob().then(function(b){ var a=document.createElement('a'); a.href=URL.createObjectURL(b); a.download=(m&&m[1])||fallbackName||'export.csv'; document.body.appendChild(a); a.click(); document.body.removeChild(a); window.setTimeout(function(){ URL.revokeObjectURL(a.href); },4000); });
    }).catch(function(err){ toast(err.message||'Could not export'); });
  }
  /* RFC 4180-ish: quotes, doubled quotes, commas or semicolons, CRLF */
  function parseCsv(input){
    var rows=[], row=[], cell='', q=false, i=0, sep=',';
    var head=input.split(/\r?\n/)[0]||''; if((head.match(/;/g)||[]).length>(head.match(/,/g)||[]).length) sep=';';
    for(;i<input.length;i++){ var ch=input[i];
      if(q){ if(ch==='"'){ if(input[i+1]==='"'){ cell+='"'; i++; } else q=false; } else cell+=ch; continue; }
      if(ch==='"'){ q=true; continue; }
      if(ch===sep){ row.push(cell); cell=''; continue; }
      if(ch==='\n'||ch==='\r'){ if(ch==='\r'&&input[i+1]==='\n') i++; row.push(cell); rows.push(row); row=[]; cell=''; continue; }
      cell+=ch; }
    if(cell!==''||row.length){ row.push(cell); rows.push(row); }
    return rows.filter(function(r){ return r.some(function(c){ return String(c).trim()!==''; }); });
  }
  var CSV_KEYS=[[/^(church|church ?name|name|organisation|organization)$/,'churchName'],[/^(contact|contact ?name|pastor|person)$/,'contactName'],[/^(role|title|position)$/,'contactRole'],[/^(phone|cell|cellphone|mobile|whatsapp|tel|telephone|number)$/,'phone'],[/^(e-?mail)$/,'email'],[/^(area|town|city|suburb|location)$/,'area'],[/^(province|region)$/,'province'],[/^(size|size ?band|members)$/,'sizeBand'],[/^(source|from|where)$/,'source'],[/^(detail|source ?detail|referred by)$/,'sourceDetail'],[/^(interest|plan|plan ?interest)$/,'interest'],[/^(next ?step)$/,'nextStep'],[/^(note|notes|comment|comments)$/,'note']];
  function csvKey(header){ var h=String(header||'').trim().toLowerCase().replace(/[_-]+/g,' '); for(var i=0;i<CSV_KEYS.length;i++){ if(CSV_KEYS[i][0].test(h)) return CSV_KEYS[i][1]; } return null; }
  function csvToLeads(textIn){
    var rows=parseCsv(textIn); if(!rows.length) return {leads:[],columns:[],unknown:[]};
    var keys=rows[0].map(csvKey); var unknown=rows[0].filter(function(h,i){ return !keys[i]&&String(h).trim(); });
    if(keys.indexOf('churchName')<0){ if(keys.every(function(k){ return !k; })){ keys=rows[0].map(function(_h,i){ return ['churchName','contactName','phone','email','area'][i]||null; }); rows=[rows[0]].concat(rows); rows.shift(); return csvRows(rows,keys,unknown); } return {leads:[],columns:keys.filter(Boolean),unknown:unknown,noChurch:true}; }
    return csvRows(rows.slice(1),keys,unknown);
  }
  function csvRows(rows,keys,unknown){ var leads=rows.map(function(r){ var o={}; keys.forEach(function(k,i){ if(k&&typeof r[i]!=='undefined'&&String(r[i]).trim()) o[k]=String(r[i]).trim(); }); return o; }); return {leads:leads,columns:keys.filter(Boolean),unknown:unknown}; }
  function readFileText(file){ return new Promise(function(res,rej){ var r=new FileReader(); r.onload=function(){ res(String(r.result||'')); }; r.onerror=function(){ rej(new Error('Could not read the file')); }; r.readAsText(file); }); }
  function readFileDataUrl(file){ return new Promise(function(res,rej){ var r=new FileReader(); r.onload=function(){ res(String(r.result||'')); }; r.onerror=function(){ rej(new Error('Could not read the file')); }; r.readAsDataURL(file); }); }
  /* Phone photos: 3–8 MB camera JPEGs, iPhone HEIC, and on some Android galleries a file with no type at all. Anything
     that is not already a small JPEG/PNG/WebP is drawn onto a canvas and sent as a 1600px JPEG, so the API always gets a
     type it knows and every browser can show it later. */
  function shrinkImage(file){
    return new Promise(function(res,rej){
      var type=String(file.type||'').toLowerCase();
      if(/^image\/(jpeg|png|webp)$/.test(type)&&file.size<900*1024){ readFileDataUrl(file).then(res,rej); return; }
      function draw(src,w,h){ var max=1600, k=Math.min(1,max/Math.max(w,h)); var c=document.createElement('canvas'); c.width=Math.max(1,Math.round(w*k)); c.height=Math.max(1,Math.round(h*k)); var g=c.getContext('2d'); g.fillStyle='#fff'; g.fillRect(0,0,c.width,c.height); g.drawImage(src,0,0,c.width,c.height); return c.toDataURL('image/jpeg',.82); }
      function fallback(){ if(/^image\/(jpeg|png|webp)$/.test(type)) readFileDataUrl(file).then(res,rej); else rej(new Error("This phone saved the photo in a format we can't read. Take the photo again with the camera, or on an iPhone set Settings › Camera › Formats to Most Compatible.")); }
      var url=URL.createObjectURL(file), img=new Image();
      img.onload=function(){ try{ res(draw(img,img.naturalWidth,img.naturalHeight)); }catch(_e){ fallback(); } URL.revokeObjectURL(url); };
      img.onerror=function(){ URL.revokeObjectURL(url);
        // some phones decode through createImageBitmap when an <img> will not
        if(window.createImageBitmap){ createImageBitmap(file).then(function(b){ try{ res(draw(b,b.width,b.height)); }catch(_e){ fallback(); } }).catch(fallback); } else fallback(); };
      img.src=url;
    });
  }
  function fileTooBig(dataUrl){ return dataUrl.length*0.75>6*1024*1024; }

  /* ---- the outbox: what was logged with no signal waits on the phone and goes when the signal is back ---- */
  var OUTBOX_DB='churpay-sales', OUTBOX_STORE='outbox', outboxListeners=[];
  function outboxOpen(){ return new Promise(function(res,rej){ if(!window.indexedDB){ rej(new Error('no storage')); return; } var r=indexedDB.open(OUTBOX_DB,1); r.onupgradeneeded=function(){ r.result.createObjectStore(OUTBOX_STORE,{keyPath:'id',autoIncrement:true}); }; r.onsuccess=function(){ res(r.result); }; r.onerror=function(){ rej(r.error); }; }); }
  function outboxTx(mode, fn){ return outboxOpen().then(function(db){ return new Promise(function(res,rej){ var tx=db.transaction(OUTBOX_STORE,mode), out=fn(tx.objectStore(OUTBOX_STORE)); tx.oncomplete=function(){ res(out&&out.result); db.close(); }; tx.onerror=function(){ rej(tx.error); db.close(); }; }); }); }
  function outboxAll(){ return outboxTx('readonly',function(st){ return st.getAll(); }).catch(function(){ return []; }); }
  function outboxAdd(item){ return outboxTx('readwrite',function(st){ return st.add(item); }).then(function(v){ outboxChanged(); return v; }); }
  function outboxPut(item){ return outboxTx('readwrite',function(st){ return st.put(item); }).then(outboxChanged); }
  function outboxRemove(id){ return outboxTx('readwrite',function(st){ return st.delete(id); }).then(outboxChanged); }
  var outboxWho='';
  function mine(item){ return !item.who||!outboxWho||item.who===outboxWho; }
  function newRef(){ try{ if(window.crypto&&crypto.randomUUID) return crypto.randomUUID(); }catch(_e){} return 'r'+Date.now().toString(36)+Math.random().toString(36).slice(2,10); }
  function outboxChanged(){ outboxAll().then(function(all){ var items=all.filter(mine); outboxListeners.forEach(function(fn){ try{ fn(items); }catch(_e){} }); }); }
  function isOfflineError(err){ return !err.status && (err instanceof TypeError || /Failed to fetch|NetworkError|Load failed|network/i.test(String(err&&err.message))); }
  /* send, or keep for later when there is no signal. Resolves {queued:true} when it was kept. */
  function sendOrQueue(item){
    item.who=outboxWho; if(item.body&&!item.body.clientRef) item.body.clientRef=newRef();
    if(navigator.onLine===false) return outboxAdd(item).then(function(){ return {queued:true}; });
    return request(item.path,{method:'POST',body:item.body}).catch(function(err){ if(!isOfflineError(err)) throw err; return outboxAdd(item).then(function(){ return {queued:true}; }); });
  }
  var flushing=false;
  function flushOutbox(){
    if(flushing||navigator.onLine===false) return Promise.resolve(0); flushing=true; var sent=0;
    return outboxAll().then(function(all){ var items=all.filter(function(i){ return mine(i)&&!i.failed; });
      return items.reduce(function(chain,item){ return chain.then(function(stop){ if(stop) return true;
        return request(item.path,{method:'POST',body:item.body,noClash:true}).then(function(){ sent++; return outboxRemove(item.id).then(function(){ return false; }); })
          .catch(function(err){ if(isOfflineError(err)||err.status===401||err.status>=500) return true; /* refused for good (a duplicate, a deleted lead): tell them and let it go */ item.failed=err.message||'Refused'; toast((item.label||'An entry')+' was not saved: '+item.failed+'. It is kept under "need attention".'); return outboxPut(item).then(function(){ return false; }); }); }); }, Promise.resolve(false));
    }).then(function(){ flushing=false; if(sent) toast(sent+' saved entr'+(sent===1?'y':'ies')+' sent'); return sent; },function(){ flushing=false; return sent; });
  }
  window.addEventListener('online',function(){ flushOutbox(); });

  function toast(msg, ms){
    var t=make('div','',msg); t.setAttribute('role','status');
    t.style.cssText='position:fixed;left:50%;bottom:24px;transform:translateX(-50%);background:var(--ink);color:var(--on-dark);padding:10px 16px;border-radius:12px;font-size:13px;z-index:9999';
    document.body.appendChild(t); window.setTimeout(function(){ if(t.parentNode) t.parentNode.removeChild(t); },ms||2800);
  }

  /* ---- dates: everything a rep reads is church time (SAST) ---- */
  function dayKey(d){ return d.toLocaleDateString('en-CA',{timeZone:ZONE}); }
  function whenLabel(value){
    if(!value) return '';
    var d=new Date(value); if(isNaN(d)) return '';
    var today=new Date(), tomorrow=new Date(Date.now()+864e5), yesterday=new Date(Date.now()-864e5);
    var time=d.toLocaleTimeString('en-ZA',{timeZone:ZONE,hour:'2-digit',minute:'2-digit',hour12:false});
    var day;
    if(dayKey(d)===dayKey(today)) day='Today'; else if(dayKey(d)===dayKey(tomorrow)) day='Tomorrow'; else if(dayKey(d)===dayKey(yesterday)) day='Yesterday';
    else if(Math.abs(d-today)<6*864e5) day=d.toLocaleDateString('en-ZA',{timeZone:ZONE,weekday:'short'});
    else day=d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'});
    return day+' '+time;
  }
  function nextStepText(lead){ var w=whenLabel(lead.nextStepAt); return [lead.nextStep||'',w].filter(Boolean).join(' · ')||'-'; }
  // <input type="datetime-local"> speaks local wall-clock; the portal is used in South Africa, so treat it as SAST.
  function toLocalInput(value){ if(!value) return ''; var d=new Date(value); if(isNaN(d)) return ''; var p=d.toLocaleString('sv-SE',{timeZone:ZONE}).slice(0,16); return p.replace(' ','T'); }
  function fromLocalInput(value){ return value ? value+':00+02:00' : null; }

  // a row in the portal's card language: illustration, title, quiet second line, optional word on the right
  var SVGNS='http://www.w3.org/2000/svg';
  var KIND_ILLO={CALL:'ob-call',WHATSAPP:'ob-chat',VISIT:'ob-house',DEMO:'ob-laptop',EMAIL:'ob-mail',NOTE:'ob-cert',STAGE:'ob-cal'};
  // figures only (founder 2026-11-18: "these bars are not consistent and do we need them", "figures only everywhere in portals where there are bars"): nothing is drawn
  function bricksEl(){ return document.createDocumentFragment(); }
  function ordinal(n){ var s=['th','st','nd','rd'], v=n%100; return n+(s[(v-20)%10]||s[v]||s[0]); }
  function daysLeftInMonth(){ var t=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); var end=new Date(t.getFullYear(),t.getMonth()+1,0); return end.getDate()-t.getDate()+1; }
  // A Google Calendar event, prefilled: same title, length and notes as the CRM's calendar feed (leadEvent on the server).
  function googleCalendarUrl(lead){
    var start=new Date(lead.nextStepAt); var mins=String(lead.stage).toUpperCase()==='DEMO'?45:30; var end=new Date(start.getTime()+mins*60000);
    var stamp=function(d){ return d.toISOString().replace(/[-:]/g,'').replace(/\.\d{3}Z$/,'Z'); };
    var who=[lead.contactName,lead.contactRole].filter(Boolean).join(', ');
    var notes=[lead.nextStep?'Next step: '+lead.nextStep:'',who?'Contact: '+who:'',lead.phone?'Phone: '+lead.phone:'',lead.email?'Email: '+lead.email:'','Churpay sales'].filter(Boolean).join('\n');
    return 'https://calendar.google.com/calendar/render?action=TEMPLATE&text='+encodeURIComponent((lead.nextStep||'Follow up')+' · '+lead.churchName)+'&dates='+stamp(start)+'/'+stamp(end)+'&details='+encodeURIComponent(notes)+(lead.area?'&location='+encodeURIComponent(lead.area):'');
  }
  // who marked a church promising, by first name: the rep who owns it, or the email's name (founder 2026-10-19)
  function markerName(l){ var e=String(l.promisingBy||'').toLowerCase(); if(!e) return ''; if(e===String(l.ownerEmail||'').toLowerCase()&&l.ownerName) return String(l.ownerName).split(' ')[0]; var n=e.split('@')[0].split(/[._-]/)[0]; return n.charAt(0).toUpperCase()+n.slice(1); }
  // A finished demo is saved as one line: "Demo done · With … · Questions: … · Leaning to … · Decision by … · <the
  // rep's own words>". Founder 2026-11-23: "how can we visualise it without making like text in and in coorparate
  // action buttons?" It is read back into its parts here so the church's page can show them as pieces.
  function parseDemoNote(note, loggedAt){
    var text=String(note||''); if(!/^Demo done( · |$)/.test(text)) return null;
    var parts=text.split(' · ').slice(1); var out={attendees:'',questions:'',leaning:'',decisionText:'',decisionAt:null,words:''};
    var m;
    if(parts.length&&(m=/^With (.+)$/.exec(parts[0]))){ out.attendees=m[1]; parts.shift(); }
    if(parts.length&&/^Questions: /.test(parts[0])){
      // the questions may hold " · " themselves: they run until the next known part
      var q=[parts.shift().replace(/^Questions: /,'')];
      while(parts.length&&!/^(Leaning to |Decision by )/.test(parts[0])&&parts.slice(1).some(function(x){ return /^(Leaning to |Decision by )/.test(x); })) q.push(parts.shift());
      out.questions=q.join(' · ');
    }
    if(parts.length&&(m=/^Leaning to (.+)$/.exec(parts[0]))){ out.leaning=m[1].charAt(0).toUpperCase()+m[1].slice(1); parts.shift(); }
    if(parts.length&&(m=/^Decision by (.+)$/.exec(parts[0]))){
      out.decisionText=m[1]; parts.shift();
      // "Thursday, 26 November" carries no year: it is the first such day on or after the day the demo was logged
      var dm=/(\d{1,2}) ([A-Za-z]+)/.exec(m[1]); var base=loggedAt?new Date(loggedAt):new Date();
      if(dm){ var d=new Date(dm[1]+' '+dm[2]+' '+base.getFullYear()+' 12:00:00'); if(!isNaN(d)){ if(d.getTime()<base.getTime()-864e5*2) d.setFullYear(d.getFullYear()+1); out.decisionAt=d; } }
    }
    out.words=parts.join(' · ');
    return out;
  }
  // the days-left figure and the form's answers of a finished demo, as the pieces a list can show (2026-11-23)
  function demoPieces(demo){
    var out=[];
    if(demo.decisionAt){
      var left=daysUntil(demo.decisionAt); var dayWord=demo.decisionAt.toLocaleDateString('en-ZA',{weekday:'long',day:'numeric',month:'long'});
      out.push(bigEl(left>0?String(left):left===0?'Today':String(-left), left>0?(left===1?'day':'days')+' to their decision · '+dayWord:left===0?'they decide today · '+dayWord:(left===-1?'day':'days')+' past their decision date · '+dayWord));
    }
    var pairs=[['Leaning',demo.leaning],['In the meeting',demo.attendees],['Their questions',demo.questions]].filter(function(x){ return x[1]; });
    if(pairs.length){ var sum=make('div','sum'); pairs.forEach(function(x){ var line=make('div'); line.appendChild(make('span','',x[0])); line.appendChild(make('b','',x[1])); sum.appendChild(line); }); out.push(sum); }
    return out;
  }
  function daysUntil(date){ var a=new Date(); a.setHours(12,0,0,0); var b=new Date(date); b.setHours(12,0,0,0); return Math.round((b.getTime()-a.getTime())/864e5); }
  // Founder 2026-11-23: "how can we clean these up also we see action buttons more than messages". The buttons that
  // are seldom needed (Edit, Delete, react) sit behind one More; pressing it shows them in place. `keep` stay out.
  function foldRow(row, keep){
    var extra=[].slice.call(row.children).filter(function(el){ return keep.indexOf(el)<0; });
    if(extra.length<2) return row;
    extra.forEach(function(el){ el.hidden=true; });
    var more=make('button','btn ghost','More'); more.type='button'; more.setAttribute('aria-expanded','false');
    more.addEventListener('click',function(){ var open=more.getAttribute('aria-expanded')!=='true'; extra.forEach(function(el){ el.hidden=!open; }); more.setAttribute('aria-expanded',open?'true':'false'); more.textContent=open?'Less':'More'; });
    row.appendChild(more); return row;
  }
  function illoRow(illo,title,meta,right){
    var d=make('div'); var svg=document.createElementNS(SVGNS,'svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true');
    var use=document.createElementNS(SVGNS,'use'); use.setAttribute('href','#'+illo); svg.appendChild(use); d.appendChild(svg);
    var sp=make('span'); sp.appendChild(make('b','',title)); if(meta) sp.appendChild(make('small','',meta)); d.appendChild(sp);
    if(right) d.appendChild(right); return d;
  }
  function rands(cents){ var n=Math.round(Number(cents||0))/100; var whole=Math.floor(Math.abs(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var c=Math.round((Math.abs(n)%1)*100); return (n<0?'−':'')+'R'+whole+(c?','+String(c).padStart(2,'0'):''); }
  function monthLabel(ym){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric'}); }
  function thisMonth(){ return new Date().toLocaleDateString('en-CA',{timeZone:ZONE}).slice(0,7); }
  function copyText(value, done){ if(navigator.clipboard&&navigator.clipboard.writeText){ navigator.clipboard.writeText(value).then(function(){ toast(done||'Copied'); },function(){ window.prompt('Copy this',value); }); } else window.prompt('Copy this',value); }
  function cardEl(title, sub){ var c=make('section','card'); c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('div','sub',sub)); return c; }
  function bigEl(value, note){ var d=make('div','close-num'); d.appendChild(make('b','num',value)); d.appendChild(make('span','',note||'')); return d; }

  /* ---- commission: one month for one person. The owner can mark an ended month paid; the rep only reads. ---- */
  /* The statement on paper (founder 2026-11-21: "statemnt is not updated still shows old ui/ux and only churches"):
     Churpay's own document page (LockUI.doc: white card, title left, real logo right, ruled tables, outlined tiles),
     with card machines and church kit beside the churches. Card giving commission is kept as a church-kit line with
     its own item code, so it is split out here by that code. */
  var CARD_ITEMS={CARD_MACHINE:'Card machine',TAP_ON_PHONE:'Tap on Phone'};
  function splitKit(data){
    var all=data.hardware||[]; var card=all.filter(function(h){ return !!CARD_ITEMS[h.itemCode]; }); var kit=all.filter(function(h){ return !CARD_ITEMS[h.itemCode]; });
    var cardCents=card.reduce(function(a,h){ return a+Number(h.amountCents||0); },0);
    return {card:card,kit:kit,cardCents:cardCents,kitCents:Math.max(0,Number(data.hardwareCents||0)-cardCents)};
  }
  function statementHtml(data){
    function e(v){ return String(v==null?'':v).replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
    function day(v){ return v?new Date(v).toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}):''; }
    function st(x){ return x==='PAID'?'Paid':'Earned'; }
    function none(text){ return '<tr><td colspan="5" class="mu">'+e(text)+'</td></tr>'; }
    var name=data.rep.fullName||'Sales rep'; var month=monthLabel(data.month); var sp=splitKit(data);
    var rows=data.rows.map(function(r){ return '<tr><td>'+e(r.churchName)+'</td><td>'+e(KIND_LABEL[r.kind]||r.kind)+'</td><td>'+e(day(r.earnedAt))+'</td><td class="n">'+e(rands(r.amountCents))+'</td><td class="n">'+st(r.status)+'</td></tr>'; }).join('');
    var cardRows=sp.card.map(function(h){ return '<tr><td>'+e(h.churchName)+'</td><td>'+e(CARD_ITEMS[h.itemCode])+'</td><td>'+e(day(h.paidAt))+'</td><td class="n">'+e(rands(h.amountCents))+'</td><td class="n">'+st(h.status)+'</td></tr>'; }).join('');
    var kitRows=sp.kit.map(function(h){ return '<tr><td>'+e(h.churchName)+'</td><td>'+e(h.quantity+' × '+h.itemLabel)+'</td><td>'+e(day(h.paidAt))+'</td><td class="n">'+e(rands(h.amountCents))+'</td><td class="n">'+st(h.status)+'</td></tr>'; }).join('');
    var paidLine=data.paid?'Paid '+day(data.paid.paidAt)+(data.paid.note?' · '+data.paid.note:''):'Not yet paid';
    var ct=data.cardTerms||null;
    var body=
      '<div class="k"><div><span>Total for '+e(month)+'</span><b>'+e(rands(data.totalCents))+'</b><span>'+e(paidLine)+'</span></div>'+
      '<div><span>Churches · '+e(String(data.churches))+'</span><b>'+e(rands(data.commissionCents))+'</b></div>'+
      '<div><span>Card machines · '+sp.card.length+'</span><b>'+e(rands(sp.cardCents))+'</b></div>'+
      '<div><span>Church kit · '+sp.kit.length+'</span><b>'+e(rands(sp.kitCents))+'</b></div></div>'+
      '<h3>Churches</h3><table><thead><tr><th>Church</th><th>Plan</th><th>First invoice cleared</th><th class="n">Commission</th><th class="n">Status</th></tr></thead><tbody>'+(rows||none('Nothing earned in '+month))+'</tbody></table>'+
      '<h3>Card machines</h3><table><thead><tr><th>Church</th><th>Item</th><th>Card giving passed '+e(rands((ct?ct.afterRand:1000)*100))+'</th><th class="n">Commission</th><th class="n">Status</th></tr></thead><tbody>'+(cardRows||none('Nothing earned in '+month))+'</tbody></table>'+
      '<h3>Church kit</h3><table><thead><tr><th>Church</th><th>Items</th><th>Church paid</th><th class="n">Commission</th><th class="n">Status</th></tr></thead><tbody>'+(kitRows||none('Nothing earned in '+month))+'</tbody></table>'+
      '<h3>Total</h3><table><tbody>'+
      '<tr><td>Churches · '+e(String(data.churches))+'</td><td class="n">'+e(rands(data.commissionCents))+'</td></tr>'+
      '<tr><td>Card machines · '+sp.card.length+'</td><td class="n">'+e(rands(sp.cardCents))+'</td></tr>'+
      '<tr><td>Church kit · '+sp.kit.length+'</td><td class="n">'+e(rands(sp.kitCents))+'</td></tr>'+
      '<tr><td>Target bonus · '+e(String(data.bonus.target))+' churches</td><td class="n">'+e(rands(data.bonus.cents))+'</td></tr>'+
      '<tr class="t"><td>Total</td><td class="n">'+e(rands(data.totalCents))+'</td></tr></tbody></table>'+
      '<p class="fine" style="margin-top:18px">Churpay (Pty) Ltd · Commission is earned per church when its first paid subscription payment clears, and on church kit when the church has paid for it, on the terms agreed with the rep.</p>';
    return LockUI.doc('Commission statement', name+' · '+month, body, 'td.mu{color:#5B6360}.k span+b+span{margin-top:2px}');
  }
  function printStatement(data){
    var title='Commission statement · '+(data.rep.fullName||'Sales rep');
    if(window.LockUI&&LockUI.viewer){ LockUI.viewer(title,statementHtml(data),monthLabel(data.month)); return; }
    var w=window.open('','_blank'); if(!w){ toast('Allow pop-ups to print the statement'); return; }
    w.document.write(statementHtml(data)); w.document.close(); w.focus(); window.setTimeout(function(){ w.print(); },400);
  }
  function renderCommission(container, state){
    // state: { repEmail (owner only), month, canPay }
    clear(container); container.classList.add('sunset-overview'); container.appendChild(make('p','table-count-note','Loading commission'));
    var qs='?month='+encodeURIComponent(state.month||thisMonth())+(state.repEmail?'&rep='+encodeURIComponent(state.repEmail):'');
    return request('/commission'+qs).then(function(data){
      clear(container); state.month=data.month;
      var ended=data.month<thisMonth();
      // reps' demo: the month so far beside month by month, then what a church earns you as figures, then the churches
      var grid=make('div','nv-grid hy2'); grid.style.gridTemplateColumns='repeat(2,minmax(0,1fr))';
      var total=cardEl(monthLabel(data.month)+' so far', data.rep.fullName+' · earned when a church’s first paid invoice clears');
      total.appendChild(bigEl(rands(data.totalCents), data.churches+' paid church'+(data.churches===1?'':'es')+(data.bonus.cents?' · bonus included':'')));
      var rows=make('div','rows');
      rows.appendChild(illoRow('ob-coins','Commission',rands(data.commissionCents)+' · '+data.churches+' church'+(data.churches===1?'':'es'),make('em','stw '+(data.churches?'ok':'off'),data.churches?'Earned':'Nothing yet')));
      var sp=splitKit(data);
      rows.appendChild(illoRow('ob-machine','Card machines',rands(sp.cardCents)+' · '+sp.card.length+' church'+(sp.card.length===1?'':'es'),make('em','stw '+(sp.card.length?'ok':'off'),sp.card.length?'Earned':'Nothing yet')));
      if(sp.kit.length||sp.kitCents) rows.appendChild(illoRow('ob-qr','Church kit',rands(sp.kitCents)+' · '+sp.kit.length+' paid sale'+(sp.kit.length===1?'':'s'),make('em','stw ok','Earned')));
      rows.appendChild(illoRow('ob-gift','Target bonus · '+data.bonus.target+' churches in the month', data.bonus.reached?rands(data.bonus.cents)+' reached':(ended?'Not reached':data.bonus.toGo+' to go · worth '+rands(data.rep.bonusCents)), make('em','stw '+(data.bonus.reached?'ok':(ended?'off':'wait')), data.bonus.reached?'Reached':(ended?'Missed':'Open'))));
      rows.appendChild(illoRow('ob-cal', data.paid?'Paid '+whenLabel(data.paid.paidAt):(ended?'Ready to pay':'Pays after the month ends'), data.paid?(data.paid.note||'Marked paid by '+data.paid.paidBy):(ended?'The month is closed; nothing more can land in it':'So a payment that clears on the last day is not missed'), make('em','stw '+(data.paid?'ok':(ended?'new':'wait')), data.paid?'Paid':(ended?'Due':'Open'))));
      total.appendChild(rows);
      var actions=make('div','sales-crm-quick');
      if(state.canPay&&ended&&!data.paid&&(data.rows.length||(data.hardware||[]).length)){ var pay=make('button','btn primary'); pay.type='button'; pay.appendChild(icon('check')); pay.appendChild(document.createTextNode(' Mark '+monthLabel(data.month).split(' ')[0]+' paid')); pay.addEventListener('click',function(){
        formPanel({title:'Mark '+monthLabel(data.month)+' paid',detail:data.rep.fullName+' · '+rands(data.totalCents)+'. This freezes the month at these figures.',mode:'Commission',submitText:'Mark paid',fields:[{key:'note',label:'Payment reference',placeholder:'EFT 1 Oct',wide:true}]}).then(function(v){ if(!v) return; return request('/commission/pay',{method:'POST',body:{repEmail:data.rep.email,month:data.month,note:v.note}}).then(function(){ toast('Marked paid'); return renderCommission(container,state); }); }).catch(function(err){ toast(err.message||'Could not mark it paid'); }); }); actions.appendChild(pay); }
      var csvBtn=make('button','btn ghost'); csvBtn.type='button'; csvBtn.appendChild(icon('download')); csvBtn.appendChild(document.createTextNode(' Export '+data.month.slice(0,4)+' CSV')); csvBtn.addEventListener('click',function(){ download('/commission/export.csv?year='+data.month.slice(0,4)+(state.repEmail?'&rep='+encodeURIComponent(state.repEmail):''),'churpay-commission-'+data.month.slice(0,4)+'.csv'); }); actions.appendChild(csvBtn);
      var print=make('button','btn ghost'); print.type='button'; print.appendChild(icon('printer')); print.appendChild(document.createTextNode(' Print statement')); print.addEventListener('click',function(){ printStatement(data); }); actions.appendChild(print);
      total.appendChild(actions); grid.appendChild(total);

      var past=cardEl('Month by month','Newest first'); var pr=make('div','rows');
      var months=data.history.slice(); if(!months.some(function(h){ return h.month===thisMonth(); })) months.unshift({month:thisMonth(),churches:0,commissionCents:0,paid:false});
      months.forEach(function(h){ var r=illoRow('ob-statement',monthLabel(h.month),h.churches+' church'+(h.churches===1?'':'es')+' · '+rands(h.commissionCents),make('em','stw '+(h.churches&&h.paid?'ok':(h.month===data.month?'new':'off')),h.churches&&h.paid?'Paid':(h.month===data.month?'Showing':'Open'))); r.className='act'; r.setAttribute('role','button'); r.setAttribute('tabindex','0'); r.addEventListener('click',function(){ state.month=h.month; renderCommission(container,state); }); r.addEventListener('keydown',function(ev){ if(ev.key==='Enter'){ r.click(); } }); pr.appendChild(r); });
      past.appendChild(pr); grid.appendChild(past); container.appendChild(grid);
      var terms=cardEl(state.canPay?'What a church earns the rep':'What a church earns you','Paid once, when its first invoice clears');
      terms.style.marginTop='14px';
      var tf=make('div','ov-tiles'); tf.style.marginTop='12px'; tf.style.marginBottom='0';
      var ct=data.cardTerms||null; [['Growth · monthly',rands(data.rep.growthCents)],['Church+ · monthly',rands(data.rep.churchPlusCents)],['Paid a year upfront',rands(data.rep.annualCents)]].concat(ct?[['Card machine',rands(ct.cardMachineCents)],['Tap on Phone',rands(ct.tapOnPhoneCents)]]:[]).forEach(function(x){ var t=make('div','ov-tile'); t.appendChild(make('span','',x[0])); t.appendChild(make('b','num',x[1])); tf.appendChild(t); });
      terms.appendChild(tf);
      terms.appendChild(make('p','sales-crm-fine','Starter: no commission until the church moves to a paid plan · Church kit: '+(data.hardwareRate!=null?data.hardwareRate:10)+'% of what Churpay keeps, when the church has paid'+(ct?' · Card machine and Tap on Phone: once a church, when its card giving passes '+rands(ct.afterRand*100):'')));
      container.appendChild(terms);

      var list=make('section','card'); list.style.marginTop='14px'; list.appendChild(make('h3','','Churches')); list.appendChild(make('div','sub','Each church earns once, when its first paid invoice clears'));
      var wrap=make('div'); wrap.style.overflowX='auto'; var table=make('table','tbl full'); var thead=make('thead'); var hr=make('tr'); [['Church',''],['Plan',''],['First invoice cleared',''],['Commission','r'],['Status','r']].forEach(function(h){ var th=make('th',h[1],h[0]); hr.appendChild(th); }); thead.appendChild(hr); table.appendChild(thead);
      var tb=make('tbody'); if(!data.rows.length){ var er=make('tr'); var ed=make('td','', 'Nothing earned in '+monthLabel(data.month)+' yet'); ed.colSpan=5; ed.style.color='var(--muted)'; ed.style.padding='16px 0'; er.appendChild(ed); tb.appendChild(er); }
      data.rows.forEach(function(r){ var row=make('tr'); row.appendChild(make('td','',r.churchName)); row.appendChild(make('td','',KIND_LABEL[r.kind]||r.kind)); row.appendChild(make('td','',whenLabel(r.earnedAt))); row.appendChild(make('td','r',rands(r.amountCents))); var st=make('td','r'); var em=make('em','stw '+(r.status==='PAID'?'ok':'wait')); em.appendChild(icon(r.status==='PAID'?'circle-check-filled':'clock')); em.appendChild(document.createTextNode(r.status==='PAID'?'Paid':'Earned')); st.appendChild(em); row.appendChild(st); tb.appendChild(row); });
      table.appendChild(tb); wrap.appendChild(table); list.appendChild(wrap); container.appendChild(list);
      (function(){
        var cs=make('section','card'); cs.style.marginTop='14px'; cs.appendChild(make('h3','','Card machines'));
        var cw=make('div'); cw.style.overflowX='auto'; var ctb=make('table','tbl full'); var ch=make('thead'); var chr=make('tr'); [['Church',''],['Item',''],['Card giving passed '+rands((data.cardTerms?data.cardTerms.afterRand:1000)*100),''],['Commission','r'],['Status','r']].forEach(function(h){ chr.appendChild(make('th',h[1],h[0])); }); ch.appendChild(chr); ctb.appendChild(ch);
        var cb=make('tbody'); if(!sp.card.length){ var er=make('tr'); var ed=make('td','','Nothing earned in '+monthLabel(data.month)+' yet'); ed.colSpan=5; ed.style.color='var(--muted)'; ed.style.padding='16px 0'; er.appendChild(ed); cb.appendChild(er); }
        sp.card.forEach(function(h){ var row=make('tr'); row.appendChild(make('td','',h.churchName)); row.appendChild(make('td','',CARD_ITEMS[h.itemCode])); row.appendChild(make('td','',whenLabel(h.paidAt))); row.appendChild(make('td','r',rands(h.amountCents))); var st=make('td','r'); var em=make('em','stw '+(h.status==='PAID'?'ok':'wait')); em.appendChild(document.createTextNode(h.status==='PAID'?'Paid':'Earned')); st.appendChild(em); row.appendChild(st); cb.appendChild(row); });
        ctb.appendChild(cb); cw.appendChild(ctb); cs.appendChild(cw); container.appendChild(cs);
      })();
      if(sp.kit.length){
        var kit=make('section','card'); kit.style.marginTop='14px'; kit.appendChild(make('h3','','Church kit')); kit.appendChild(make('div','sub','Earned in the month the church paid Churpay for it'));
        var kw=make('div'); kw.style.overflowX='auto'; var kt=make('table','tbl full'); var kh=make('thead'); var khr=make('tr'); [['Church',''],['Items',''],['Church paid',''],['Commission','r'],['Status','r']].forEach(function(h){ khr.appendChild(make('th',h[1],h[0])); }); kh.appendChild(khr); kt.appendChild(kh);
        var kb=make('tbody'); sp.kit.forEach(function(h){ var row=make('tr'); row.appendChild(make('td','',h.churchName)); row.appendChild(make('td','',h.quantity+' × '+h.itemLabel)); row.appendChild(make('td','',whenLabel(h.paidAt))); row.appendChild(make('td','r',rands(h.amountCents))); var st=make('td','r'); var em=make('em','stw '+(h.status==='PAID'?'ok':'wait')); em.appendChild(document.createTextNode(h.status==='PAID'?'Paid':'Earned')); st.appendChild(em); row.appendChild(st); kb.appendChild(row); });
        kt.appendChild(kb); kw.appendChild(kt); kit.appendChild(kw); container.appendChild(kit);
      }
      return data;
    }).catch(function(err){ clear(container); container.appendChild(make('p','table-count-note',"Couldn't load commission. "+(err.message||''))); });
  }

  function statusNode(status){
    status=status||{}; var em=make('em','stw '+(status.tone||'wait')); em.appendChild(icon(TONE_ICON[status.tone]||'clock')); em.appendChild(document.createTextNode(status.label||'-')); return em;
  }
  function waLink(phone){ var digits=String(phone||'').replace(/\D/g,''); if(digits.length<9) return ''; if(digits.charAt(0)==='0') digits='27'+digits.slice(1); else if(digits.length===9) digits='27'+digits; return 'https://wa.me/'+digits; }

  /* ---- full-panel form, same shell and classes as the portal's own formModal ---- */
  var panelStack=[], formSeq=0;
  function trapDialog(panel, onEscape){
    var previous=document.activeElement; panel.setAttribute('tabindex','-1'); panelStack.push(panel);
    function focusables(){ return Array.prototype.slice.call(panel.querySelectorAll('a[href],button:not([disabled]),input:not([disabled]),select:not([disabled]),textarea:not([disabled])')); }
    function key(ev){
      if(panelStack[panelStack.length-1]!==panel) return; // a form opened over the lead page owns the keyboard
      if(ev.key==='Escape'){ ev.preventDefault(); ev.stopImmediatePropagation(); onEscape(); return; }
      if(ev.key!=='Tab') return; var n=focusables(); if(!n.length){ ev.preventDefault(); return; }
      if(ev.shiftKey&&document.activeElement===n[0]){ ev.preventDefault(); n[n.length-1].focus(); }
      else if(!ev.shiftKey&&document.activeElement===n[n.length-1]){ ev.preventDefault(); n[0].focus(); }
    }
    document.addEventListener('keydown',key,true); (focusables()[1]||focusables()[0]||panel).focus();
    return function(){ document.removeEventListener('keydown',key,true); var at=panelStack.indexOf(panel); if(at>=0) panelStack.splice(at,1); if(previous&&previous.focus) try{ previous.focus(); }catch(_e){} };
  }
  /* The portal's centred modal (admin/beta-app.js openActionModal): backdrop, sheet, head with a close cross, cards
     inside, actions bottom-right. Modals can stack (a form over the lead page); the top one owns the keyboard. */
  var WIDE_PANELS=/^(Sales team|Pipeline report|Lead health|Coaching|Team activity|My history|Plan visits|Find churches|Notifications|Templates|Sales presentation)$|^(Commission|Regions) · /;
  function openPanel(titleText, detailText, pillText){
    var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex=String(1000+panelStack.length);
    var panel=make('div','beta-modal beta-form-modal sales-crm-modal'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true');
    // the tool windows that hold tables and lists open wide; forms stay the 560px form card (founder 2026-11-12: "more tools
    // in crm modals are too [narrow] to fit data")
    if(WIDE_PANELS.test(String(titleText||''))) panel.classList.add('sales-crm-wide');
    var head=make('div','beta-form-modal__head'), titleWrap=make('div');
    var title=make('h3','',titleText); title.id='salesCrmPanelTitle'+Date.now(); panel.setAttribute('aria-labelledby',title.id);
    var detail=make('p','',detailText||''); titleWrap.appendChild(title); titleWrap.appendChild(detail); head.appendChild(titleWrap);
    var actions=make('div','sales-crm-modal-actions'); if(pillText) actions.appendChild(make('span','page-pill',pillText));
    var closeBtn=make('button','beta-form-modal__close'); closeBtn.type='button'; closeBtn.setAttribute('aria-label','Close'); closeBtn.appendChild(icon('x')); actions.appendChild(closeBtn); head.appendChild(actions);
    var shell=make('div','sales-crm-modal-body'); panel.appendChild(head); panel.appendChild(shell); backdrop.appendChild(panel);
    document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
    var api={panel:panel,shell:shell,title:title,detail:detail,actions:actions,closeBtn:closeBtn,onClose:null,closed:false};
    var release=null;
    api.close=function(value){ if(api.closed) return; api.closed=true; if(backdrop.parentNode) backdrop.parentNode.removeChild(backdrop); if(release) release(); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); if(api.onClose) api.onClose(value); };
    api.focus=function(){ release=trapDialog(panel,function(){ api.close(null); }); };
    closeBtn.addEventListener('click',function(){ api.close(null); });
    // founder 2026-09-27: a click outside a form no longer closes it (what was typed was lost); ×, Cancel, save or Esc do
    return api;
  }
  // no explanation line under a pop-up's title (founder 2026-11-16, Our subscriptions: "remove explanations ... even
  // here"): a line that carries a figure or a short name stays; a sentence that explains the form is not shown
  function explains(t){ t=String(t||'').trim(); return !!t&&!/\d/.test(t)&&(/[.!?]$/.test(t)||t.split(/\s+/).length>6); }
  function formPanel(opts){
    return new Promise(function(resolve){
      var p=openPanel(opts.title,explains(opts.detail)?'':opts.detail,opts.mode||''); p.onClose=resolve;
      var card=make('div','inline-action-card beta-form-modal__body'), form=make('form','drawer-form inline-action-form beta-action-form'), controls=[];
      (opts.fields||[]).forEach(function(f){
        if(f.type==='section'){ form.appendChild(make('h3','beta-form-section-title',f.label)); if(f.help) form.appendChild(make('p','beta-form-help',f.help)); return; }
        if(f.type==='help'){ form.appendChild(make('p','beta-form-help',f.label)); return; }
        var label=make('label','field'+(f.wide?' field-wide':'')); label.appendChild(make('span','',f.label));
        var input;
        if(f.type==='custom'){ input=f.build(); input.name=f.key; label.className+=' field-custom'; }
        else if(f.type==='textarea'){ input=document.createElement('textarea'); input.rows=f.rows||3; }
        else if(f.type==='select'){ input=document.createElement('select'); (f.options||[]).forEach(function(o){ var op=document.createElement('option'); op.value=String(o.value); op.textContent=o.label; input.appendChild(op); }); }
        else { input=document.createElement('input'); input.type=f.type||'text'; if(f.inputmode) input.setAttribute('inputmode',f.inputmode); if(f.autocomplete) input.setAttribute('autocomplete',f.autocomplete); }
        input.name=f.key; if(f.placeholder) input.placeholder=f.placeholder; if(f.required) input.required=true;
        if(f.type!=='custom'&&typeof f.value!=='undefined'&&f.value!==null) input.value=String(f.value);
        label.appendChild(input); if(f.help) label.appendChild(make('small','',f.help));
        controls.push({f:f,input:input}); form.appendChild(label);
      });
      var actions=make('div','inline-page-actions'); var cancel=make('button','btn ghost','Cancel'); cancel.type='button';
      var submit=make('button','btn '+(opts.danger?'danger':'primary'),opts.submitText||'Save'); submit.type='submit'; form.id='salesCrmForm'+(++formSeq);
      actions.appendChild(cancel); actions.appendChild(submit); form.appendChild(actions); card.appendChild(form); p.shell.appendChild(card); p.focus();
      cancel.addEventListener('click',function(){ p.close(null); });
      form.addEventListener('submit',function(ev){
        ev.preventDefault(); var payload={};
        for(var i=0;i<controls.length;i++){ var c=controls[i];
          // a custom field may refuse what was typed (a money field, say): tell the person and keep the form open, never crash
          if(c.f.type==='custom'){ try{ payload[c.f.key]=c.input.read(); }catch(err){ toast((err&&err.message)||'Check what you typed'); return; } continue; }
          var v=String(c.input.value||'').trim();
          if(c.f.required&&!v){ c.input.focus(); c.input.style.borderColor='var(--bad)'; return; }
          payload[c.f.key]=v; }
        p.close(payload);
      });
    });
  }

  /* ---- field notes: a photo, a voice note, where you were ---- */
  function illoEl(illo){ var svg=document.createElementNS(SVGNS,'svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true'); var use=document.createElementNS(SVGNS,'use'); use.setAttribute('href','#'+illo); svg.appendChild(use); return svg; }
  /* A WhatsApp chat pasted as text instead of a screenshot (founder 2026-10-13: 'lets add whatsapp received instead adding
     screen shots coz whatsapp can be copied from whatsapp'). In WhatsApp: press and hold a message, select the others, Copy.
     iPhone copies "[13/10/2026, 09:12:05] Sine: Good morning"; an exported chat "13/10/2026, 09:12 - Sine: Good morning";
     a single message copies as the bare text. Lines without a header belong to the message above. */
  var WA_HEAD=[/^\[([^\]]{4,40})\]\s*([^:]{1,80}):\s?([\s\S]*)$/,/^(\d{1,4}[\/.\-]\d{1,2}[\/.\-]\d{1,4},?\s+\d{1,2}:\d{2}(?::\d{2})?(?:\s?[ap]\.?\s?m\.?)?)\s+[-–]\s+([^:]{1,80}):\s?([\s\S]*)$/i];
  function parseWaChat(raw, defaultFrom, lead, meName){
    var lines=String(raw||'').replace(/[\u200e\u200f\u202a-\u202e]/g,'').replace(/\r\n?/g,'\n').split('\n'); var msgs=[];
    lines.forEach(function(line){ var m=null; for(var i=0;i<WA_HEAD.length&&!m;i++) m=WA_HEAD[i].exec(line);
      if(m) msgs.push({at:m[1].trim(),name:m[2].trim(),text:m[3]});
      else if(msgs.length) msgs[msgs.length-1].text+='\n'+line;
      else if(line.trim()) msgs.push({at:'',name:'',text:line}); else if(msgs.length) msgs[msgs.length-1].text+='\n'; });
    msgs=msgs.map(function(m){ m.text=m.text.replace(/\n{3,}/g,'\n\n').trim(); return m; }).filter(function(m){ return m.text; });
    if(!msgs.length) return [];
    // who is who: the rep's own name (or "You") is the rep; else the church contact's name is the church; else the first
    // person in the chat is whoever the form is for. The preview has a Swap button for the rare wrong guess.
    var me=String(meName||'').toLowerCase().split(/\s+/).filter(Boolean);
    var contact=String((lead&&lead.contactName)||'').toLowerCase().split(/\s+/).filter(function(w){ return w.length>2&&!/^(pastor|bishop|apostle|prophet|rev|reverend|elder|deacon|mr|mrs|ms|dr)\.?$/.test(w); });
    var low=function(n){ return String(n||'').toLowerCase(); };
    // a short form counts: WhatsApp says "Sine" for Sinemincili
    var isMe=function(n){ var l=low(n); return l==='you'||me.some(function(w){ return w.length>2&&l.split(/\s+/).some(function(x){ return x.length>2&&(w.indexOf(x)===0||x.indexOf(w)===0); }); }); };
    var isThem=function(n){ var l=low(n); return contact.some(function(w){ return l.indexOf(w)>=0; }); };
    var named=msgs.filter(function(m){ return m.name; }); var anyMe=named.some(function(m){ return isMe(m.name); }), anyThem=named.some(function(m){ return isThem(m.name); });
    var first=named.length?low(named[0].name):'';
    return msgs.map(function(m){ var from;
      if(!m.name) from=defaultFrom;
      else if(anyMe) from=isMe(m.name)?'REP':'CHURCH';
      else if(anyThem) from=isThem(m.name)?'CHURCH':'REP';
      else from=low(m.name)===first?'REP':'CHURCH'; // the rep usually wrote first
      return {from:from,name:m.name,at:m.at,text:m.text}; });
  }
  function chatText(chat){ return (chat||[]).map(function(m){ return (m.at||m.name?'['+(m.at||'')+'] '+(m.name||(m.from==='REP'?'Me':'Them'))+': ':'')+m.text; }).join('\n'); }
  // `newestFirst` (founder 2026-11-23: "allow new texts be the one that come first to avoid scrolling down"): where a
  // chat is read back (a church's page, Activity) the latest message is at the top. The preview while pasting keeps
  // WhatsApp's own order, so the rep sees what they pasted.
  function chatView(chat, loggedAt, box, newestFirst){
    box=box||make('div','sales-crm-chat');
    (newestFirst?(chat||[]).slice().reverse():(chat||[])).forEach(function(m){ var b=make('div','sales-crm-bubble '+(m.from==='REP'?'rep':'church'));
      // every message carries a time: WhatsApp's own when it was copied with one, else when it was logged (2026-10-14)
      var who=[m.name||(m.from==='REP'?'Sent':'Their reply'),m.at||(loggedAt?whenLabel(loggedAt):'')].filter(Boolean).join(' · '); b.appendChild(make('small','',who));
      b.appendChild(make('p','',m.text)); box.appendChild(b); });
    return box;
  }
  function chatField(lead, defaultFrom, initial, meName){
    var wrap=make('div','sales-crm-chat-field'); var ta=document.createElement('textarea'); ta.rows=5; ta.maxLength=40000;
    ta.placeholder=defaultFrom==='CHURCH'?'Paste their reply here':'Paste the messages here'; ta.setAttribute('aria-label','WhatsApp chat');
    var how=make('small','sales-crm-chat-how','In WhatsApp, press and hold a message, tap the others you want, then Copy. Paste here: what you sent and what they replied.');
    var prev=make('div','sales-crm-chat-preview'); var tools=make('div','sales-crm-quick'); var swap=make('button','btn ghost'); swap.type='button'; swap.appendChild(icon('arrows-exchange')); swap.appendChild(document.createTextNode(' Swap sides')); tools.appendChild(swap); tools.hidden=true;
    var chat=initial&&initial.length?initial.map(function(m){ return {from:m.from,name:m.name,at:m.at,text:m.text}; }):[]; if(chat.length) ta.value=chatText(chat);
    var pasted=ta.value;
    function paint(){ clear(prev); tools.hidden=!chat.length; if(chat.length){ prev.appendChild(make('small','sales-crm-chat-how',chat.length+' message'+(chat.length===1?'':'s')+'. Your messages on the right, theirs on the left.')); prev.appendChild(chatView(chat)); } }
    ta.addEventListener('input',function(){ if(ta.value===pasted) return; pasted=ta.value; chat=parseWaChat(ta.value,defaultFrom,lead,meName); paint(); });
    swap.addEventListener('click',function(){ chat.forEach(function(m){ m.from=m.from==='REP'?'CHURCH':'REP'; }); paint(); });
    wrap.appendChild(ta); wrap.appendChild(how); wrap.appendChild(prev); wrap.appendChild(tools); paint();
    wrap.read=function(){ return chat.length?chat:null; }; return wrap;
  }
  /* Their reply, in the same window as the message sent (founder 2026-11-25, on "WhatsApp sent": "why cant we add reply
     here than going to their reply"). Pasted or typed; whatever is written here is from the church. */
  function replyField(lead, meName){
    // A chat goes back and forth (founder 2026-11-25: "allow multiple conversions"): after their reply the rep adds what
    // they sent next, then the next reply, as many as the chat had, in order.
    var wrap=make('div','sales-crm-chat-field'); var turns=[]; var list=make('div','sales-crm-chat-field'); var prev=make('div','sales-crm-chat-preview');
    function all(){ var out=[]; turns.forEach(function(t){ parseWaChat(t.ta.value,t.from,lead,meName).forEach(function(m){ m.from=t.from; out.push(m); }); }); return out; }
    function paint(){ clear(prev); var chat=all(); if(chat.length) prev.appendChild(chatView(chat)); }
    function add(from){ var ta=document.createElement('textarea'); ta.rows=3; ta.maxLength=40000;
      ta.placeholder=from==='CHURCH'?'Paste or type their reply':'Paste or type what you sent next'; ta.setAttribute('aria-label',from==='CHURCH'?'Their reply':'What you sent next');
      if(turns.length) list.appendChild(make('span','sales-crm-turn-label',from==='CHURCH'?'Their reply':'What you sent next'));
      ta.addEventListener('input',paint); list.appendChild(ta); turns.push({from:from,ta:ta}); return ta; }
    add('CHURCH');
    var tools=make('div','sales-crm-quick');
    [['REP','send',' What you sent next'],['CHURCH','message-reply',' Their next reply']].forEach(function(x){ var b=make('button','btn ghost'); b.type='button'; b.appendChild(icon(x[1])); b.appendChild(document.createTextNode(x[2]));
      b.addEventListener('click',function(){ add(x[0]).focus(); }); tools.appendChild(b); });
    wrap.appendChild(list); wrap.appendChild(tools); wrap.appendChild(prev);
    wrap.read=function(){ var chat=all(); return chat.length?chat:null; }; return wrap;
  }
  function photoField(){
    var wrap=make('div','sales-crm-attach-pick'); wrap.appendChild(illoEl('ob-camera')); var input=make('input'); input.type='file'; input.accept='image/*,.heic,.heif'; input.id='salesCrmPhoto'+(++formSeq);
    var btn=make('button','btn ghost'); btn.type='button'; btn.appendChild(icon('camera')); btn.appendChild(document.createTextNode(' Take or choose a photo')); btn.addEventListener('click',function(){ input.click(); });
    var name=make('small','','Optional'); wrap.appendChild(input); wrap.appendChild(btn); wrap.appendChild(name);
    input.addEventListener('change',function(){ var f=input.files&&input.files[0]; name.textContent=f?f.name+' · '+Math.round(f.size/1024)+' KB':'Optional'; });
    wrap.read=function(){ return input.files&&input.files[0]?input.files[0]:null; }; return wrap;
  }
  /* The note box after a conversation, with Speak it (founder 2026-10-25): the rep talks, the words are written into the
     box for them to check (the CRM's AI, voice to text); the box can still be typed in. */
  function noteWithMic(lead, opts){
    opts=opts||{}; var wrap=make('div','sales-crm-note-mic');
    var ta=document.createElement('textarea'); ta.rows=3; ta.value=opts.value||''; ta.placeholder=opts.placeholder||''; wrap.appendChild(ta);
    var row=make('div','sales-crm-quick'); var btn=make('button','btn ghost'); btn.type='button'; btn.appendChild(icon('microphone')); var lbl=document.createTextNode(' Speak it'); btn.appendChild(lbl);
    var status=make('small','beta-form-help',''); row.appendChild(btn); row.appendChild(status); wrap.appendChild(row);
    var rec=null, chunks=[], started=0, timer=null;
    if(!window.MediaRecorder||!navigator.mediaDevices){ btn.disabled=true; status.textContent='Speaking is not available in this browser: type it.'; }
    function mimeChoice(){ var list=['audio/webm;codecs=opus','audio/webm','audio/mp4','audio/ogg;codecs=opus']; for(var i=0;i<list.length;i++){ if(MediaRecorder.isTypeSupported&&MediaRecorder.isTypeSupported(list[i])) return list[i]; } return ''; }
    btn.addEventListener('click',function(){
      if(rec&&rec.state==='recording'){ rec.stop(); return; }
      navigator.mediaDevices.getUserMedia({audio:true}).then(function(st){ chunks=[]; var mime=mimeChoice(); rec=mime?new MediaRecorder(st,{mimeType:mime}):new MediaRecorder(st);
        rec.ondataavailable=function(ev){ if(ev.data&&ev.data.size) chunks.push(ev.data); };
        rec.onstop=function(){ st.getTracks().forEach(function(t){ t.stop(); }); window.clearInterval(timer); lbl.textContent=' Speak it'; btn.classList.remove('danger');
          var blob=new Blob(chunks,{type:rec.mimeType||mime||'audio/webm'}); status.textContent='Writing it down…'; btn.disabled=true;
          readFileDataUrl(blob).then(function(u){ if(fileTooBig(u)) throw new Error('That was too long: keep it under about five minutes'); return request('/leads/'+lead.id+'/ai/transcribe',{method:'POST',body:{audio:u}}); })
            .then(function(r){ var t=String(r.text||'').trim(); if(t){ ta.value=(ta.value.trim()?ta.value.trim()+' ':'')+t; } status.textContent='Check it, then save.'; ta.focus(); })
            .catch(function(err){ status.textContent=(err&&err.message)||'Could not write it down: type it instead.'; })
            .then(function(){ btn.disabled=false; }); };
        rec.start(); started=Date.now(); lbl.textContent=' Stop'; btn.classList.add('danger'); status.textContent='Listening… 0 s';
        timer=window.setInterval(function(){ var sec=Math.round((Date.now()-started)/1000); status.textContent='Listening… '+sec+' s'; if(sec>=290) rec.stop(); },1000);
      }).catch(function(){ status.textContent='Allow the microphone to speak it, or type it.'; });
    });
    wrap.read=function(){ return ta.value.trim(); };
    return wrap;
  }
  function voiceField(){
    var wrap=make('div','sales-crm-attach-pick sales-crm-recorder'); wrap.appendChild(illoEl('ob-mic')); var rec=null, chunks=[], blob=null, timer=null, started=0, stream=null;
    var btn=make('button','btn ghost'); btn.type='button'; btn.appendChild(icon('microphone')); var lbl=document.createTextNode(' Record a voice note'); btn.appendChild(lbl);
    var status=make('small','',window.MediaRecorder?'Optional':'Recording is not available in this browser'); var player=make('audio'); player.controls=true; player.hidden=true;
    if(!window.MediaRecorder) btn.disabled=true;
    wrap.appendChild(btn); wrap.appendChild(status); wrap.appendChild(player);
    function mimeChoice(){ var list=['audio/webm;codecs=opus','audio/webm','audio/mp4','audio/ogg;codecs=opus','audio/ogg']; for(var i=0;i<list.length;i++){ if(MediaRecorder.isTypeSupported&&MediaRecorder.isTypeSupported(list[i])) return list[i]; } return ''; }
    function stop(){ if(rec&&rec.state!=='inactive') rec.stop(); window.clearInterval(timer); }
    btn.addEventListener('click',function(){
      if(rec&&rec.state==='recording'){ stop(); return; }
      navigator.mediaDevices.getUserMedia({audio:true}).then(function(st){ stream=st; chunks=[]; blob=null; var mime=mimeChoice(); rec=mime?new MediaRecorder(st,{mimeType:mime}):new MediaRecorder(st);
        rec.ondataavailable=function(ev){ if(ev.data&&ev.data.size) chunks.push(ev.data); };
        rec.onstop=function(){ st.getTracks().forEach(function(t){ t.stop(); }); blob=new Blob(chunks,{type:rec.mimeType||mime||'audio/webm'}); player.src=URL.createObjectURL(blob); player.hidden=false; lbl.textContent=' Record again'; btn.classList.remove('danger'); status.textContent=Math.round((Date.now()-started)/1000)+' s · '+Math.round(blob.size/1024)+' KB'; };
        rec.start(); started=Date.now(); lbl.textContent=' Stop'; btn.classList.add('danger'); status.textContent='Recording… 0 s';
        timer=window.setInterval(function(){ var sec=Math.round((Date.now()-started)/1000); status.textContent='Recording… '+sec+' s'; if(sec>=180) stop(); },500);
      }).catch(function(){ status.textContent='Microphone not allowed'; });
    });
    wrap.read=function(){ stop(); return blob; }; return wrap;
  }
  function locationField(required){
    var wrap=make('div','sales-crm-attach-pick'); wrap.appendChild(illoEl('ob-globe')); var value=null;
    var btn=make('button','btn ghost'); btn.type='button'; btn.appendChild(icon('map-pin')); btn.appendChild(document.createTextNode(' Use my location'));
    var place=make('input'); place.type='text'; place.placeholder='Where were you? (optional)'; place.setAttribute('aria-label','Place');
    var status=make('small','',navigator.geolocation?'Optional · pins the visit on a map':'Location is not available in this browser'); if(!navigator.geolocation) btn.disabled=true;
    wrap.appendChild(btn); wrap.appendChild(place); wrap.appendChild(status);
    btn.addEventListener('click',function(){ status.textContent='Finding you…'; navigator.geolocation.getCurrentPosition(function(pos){ value={lat:pos.coords.latitude,lng:pos.coords.longitude}; status.textContent='Pinned · '+value.lat.toFixed(4)+', '+value.lng.toFixed(4)+(pos.coords.accuracy?' · within '+Math.round(pos.coords.accuracy)+' m':''); },function(){ status.textContent='Could not get a location'; },{enableHighAccuracy:true,timeout:12000,maximumAge:60000}); });
    wrap.read=function(){ if(!value&&!place.value.trim()){ if(required) throw new Error('Pin the visit: tap Use my location, or type where you were'); return null; } return {lat:value?value.lat:null,lng:value?value.lng:null,place:place.value.trim()}; };
    // a visit is pinned (founder 2026-10-12: one visit in four had a place): ask for the location as the form opens
    if(required){ place.placeholder='Where were you? Needed when the location will not pin'; if(navigator.geolocation){ status.textContent='Needed for a visit · finding you…'; window.setTimeout(function(){ btn.click(); },60); } }
    return wrap;
  }
  /* the attachments already on an entry, each with a Keep tick; read() gives the ids to take off */
  function keepFilesField(a){
    var wrap=make('div','sales-crm-keep'); var boxes=[];
    (a.files||[]).forEach(function(f){ var row=make('label','sales-crm-keep-row'); var cb=make('input'); cb.type='checkbox'; cb.checked=true; cb.value=f.id; row.appendChild(cb);
      if(f.kind==='PHOTO'){ var img=make('img'); img.alt=f.filename||'Photo'; row.appendChild(img); blobUrl('/activities/'+a.id+'/files/'+f.id).then(function(u){ img.src=u; }).catch(function(){}); }
      else row.appendChild(illoEl('ob-mic'));
      row.appendChild(make('span','',f.kind==='PHOTO'?'Photo':'Voice note')); boxes.push(cb); wrap.appendChild(row); });
    wrap.read=function(){ return boxes.filter(function(b){ return !b.checked; }).map(function(b){ return b.value; }); }; return wrap;
  }
  function mapLink(lat,lng){ return 'https://www.google.com/maps?q='+encodeURIComponent(lat+','+lng); }
  /* A photo opens over the CRM, not as its own page: on a phone or the installed app that page had no way back
     (founder 2026-10-04). Close, Escape or the phone's back button return to the same place. */
  function openPhoto(src,alt){
    if(document.querySelector('.sales-crm-photo-view')) return;
    // a <dialog> shown modally sits in the top layer, above the lead panel (itself a modal dialog)
    var box=make('dialog','sales-crm-photo-view'); box.setAttribute('aria-label',alt||'Photo');
    var close=make('button','btn sales-crm-photo-close'); close.type='button'; close.appendChild(icon('x')); close.appendChild(document.createTextNode(' Close'));
    var img=make('img'); img.src=src; img.alt=alt||'Photo';
    box.appendChild(close); box.appendChild(img); document.body.appendChild(box);
    var done=false;
    function remove(){ if(done) return; done=true; window.removeEventListener('popstate',remove); try{ box.close(); }catch(_e){} if(box.parentNode) box.parentNode.removeChild(box); }
    function shut(){ if(done) return; if(history.state&&history.state.salesCrmPhoto) history.back(); else remove(); }
    box.addEventListener('cancel',function(ev){ ev.preventDefault(); shut(); }); // Escape
    close.addEventListener('click',shut);
    try{ history.pushState({salesCrmPhoto:true},''); }catch(_e){}
    window.addEventListener('popstate',remove);
    if(box.showModal) box.showModal(); else box.setAttribute('open','');
    close.focus();
  }

  /* the attachments on a timeline row: thumbnails, a player, a map link */
  function attachmentStrip(a){
    var files=a.files||[]; var has=files.length||(a.lat!==null&&typeof a.lat!=='undefined'&&a.lat!==''); if(!has&&!a.place) return null;
    var strip=make('div','sales-crm-attach');
    files.forEach(function(f){ var path='/activities/'+a.id+'/files/'+f.id;
      if(f.kind==='PHOTO'){ var link=make('a','sales-crm-thumb'); link.href='#'; link.setAttribute('aria-label','Open photo'); var img=make('img'); img.alt=f.filename||'Photo'; link.appendChild(img); strip.appendChild(link);
        link.addEventListener('click',function(ev){ ev.preventDefault(); if(img.src) openPhoto(img.src,img.alt); });
        blobUrl(path).then(function(u){ img.src=u; }).catch(function(){ link.textContent='Photo unavailable'; }); }
      else { var voice=make('span','sales-crm-voice'); voice.appendChild(illoEl('ob-mic')); var audio=make('audio'); audio.controls=true; audio.preload='none'; audio.setAttribute('aria-label','Voice note'); voice.appendChild(audio); strip.appendChild(voice); blobUrl(path).then(function(u){ audio.src=u; }).catch(function(){}); }
    });
    if(a.lat!==null&&typeof a.lat!=='undefined'&&a.lat!==''&&a.lng!==null){ var m=make('a','btn ghost sales-crm-map'); m.href=mapLink(a.lat,a.lng); m.target='_blank'; m.rel='noopener'; m.appendChild(icon('map-pin')); m.appendChild(document.createTextNode(' '+(a.place||'On the map'))); strip.appendChild(m); }
    else if(a.place) strip.appendChild(make('small','',a.place));
    return strip;
  }

  /* ---- message templates ---- */
  function fillTemplate(textIn, lead, state){
    var me=state.me||{}; var map={contact:lead.contactName||'Pastor',church:lead.churchName||'your church',rep:me.fullName||'Churpay',link:me.referralCode?SIGNUP_BASE+me.referralCode:'https://churpay.com/onboarding',when:lead.nextStepAt?whenLabel(lead.nextStepAt):'the time we agreed'};
    return String(textIn||'').replace(/\{\{\s*([a-zA-Z]+)\s*\}\}/g,function(m,k){ return Object.prototype.hasOwnProperty.call(map,k)?map[k]:m; });
  }
  function waText(phone, message){ var base=waLink(phone); return base?base+(message?'?text='+encodeURIComponent(message):''):''; }
  function mailText(to, subject, message){ return 'mailto:'+encodeURIComponent(to).replace(/%40/g,'@')+'?subject='+encodeURIComponent(subject||'')+'&body='+encodeURIComponent(message||''); }
  var TEMPLATE_HELP='Placeholders fill themselves in: {{contact}} {{church}} {{rep}} {{link}} (your signup link) {{when}} (the next step’s date).';
  function templateForm(state, tpl){
    tpl=tpl||{}; var fields=[
      {key:'channel',label:'Sent by',type:'select',value:tpl.channel||'WHATSAPP',options:[{value:'WHATSAPP',label:'WhatsApp'},{value:'EMAIL',label:'Email'}]},
      {key:'name',label:'Name',required:true,value:tpl.name,placeholder:'After the demo'},
      {key:'subject',label:'Subject',value:tpl.subject||'',wide:true,help:'Email only'},
      {key:'body',label:'Message',type:'textarea',rows:8,wide:true,required:true,value:tpl.body,help:TEMPLATE_HELP}];
    if(!tpl.id&&state.role==='OWNER') fields.push({key:'shared',label:'Who can use it',type:'select',value:'true',options:[{value:'true',label:'The whole team'},{value:'false',label:'Only me'}]});
    if(tpl.id) fields.push({key:'active',label:'Status',type:'select',value:tpl.active===false?'false':'true',options:[{value:'true',label:'In use'},{value:'false',label:'Archived'}]});
    return formPanel({title:tpl.id?'Edit template':'New template',detail:tpl.id?tpl.name:'A message you send again and again',mode:'Templates',submitText:tpl.id?'Save':'Add template',fields:fields}).then(function(v){
      if(!v) return null; if(v.shared) v.shared=v.shared==='true'; if(v.active) v.active=v.active==='true';
      return request(tpl.id?'/templates/'+tpl.id:'/templates',{method:tpl.id?'PATCH':'POST',body:v}).then(function(){ toast(tpl.id?'Template saved':'Template added'); return true; });
    }).catch(function(err){ toast(err.message||'Could not save the template'); return null; });
  }
  function openTemplateManager(state, onClose){
    var p=openPanel('Templates','Messages the team sends again and again. Shared ones are the owner’s to edit; your own are yours.','Templates'); p.focus(); p.onClose=function(){ if(onClose) onClose(); };
    var card=make('div','card sunset-overview'); var top=make('div','sales-crm-head'); top.appendChild(make('h3','','Your templates')); var add=make('button','btn primary'); add.type='button'; add.appendChild(icon('plus')); add.appendChild(document.createTextNode(' New template')); top.appendChild(add); card.appendChild(top);
    var rows=make('div','rows'); card.appendChild(rows); p.shell.appendChild(card);
    function load(){ return request('/templates?all=1').then(function(d){ clear(rows); (d.templates||[]).forEach(function(t){
        var right=make('span','sales-crm-row-actions'); right.appendChild(make('em','stw '+(t.active?(t.shared?'ok':'new'):'off'),t.active?(t.shared?'Shared':'Mine'):'Archived'));
        if(t.editable){ var e=make('button','sales-crm-text-action','Edit'); e.type='button'; e.addEventListener('click',function(){ templateForm(state,t).then(function(ok){ if(ok) load(); }); }); right.appendChild(e); }
        rows.appendChild(illoRow(t.channel==='EMAIL'?'ob-statement':'ob-people',t.name,(t.channel==='EMAIL'?'Email · ':'WhatsApp · ')+String(t.body).replace(/\s+/g,' ').slice(0,90)+(t.body.length>90?'…':''),right)); });
      if(!(d.templates||[]).length) rows.appendChild(illoRow('ob-statement','No templates yet','Add the first message you find yourself retyping')); }).catch(function(err){ toast(err.message||'Could not load templates'); }); }
    add.addEventListener('click',function(){ templateForm(state,null).then(function(ok){ if(ok) load(); }); }); load();
  }
  /* pick a template for this lead, adjust the words, open WhatsApp or the mail app with them, then log it */
  function openMessagePicker(state, lead, channel, afterSend, onSentByChurpay, preset){
    var isMail=channel==='EMAIL'; var p=openPanel((isMail?'Email · ':'WhatsApp · ')+lead.churchName,[lead.contactName,isMail?lead.email:lead.phone].filter(Boolean).join(' · '),'Templates'); p.focus();
    var body=make('div','sunset-overview'); p.shell.appendChild(body);
    function list(){
      clear(body); var card=make('div','card'); card.appendChild(make('h3','','Choose a message')); card.appendChild(make('div','sub','It opens in '+(isMail?'your mail app':'WhatsApp')+' with the words filled in. You can still change them there.'));
      var rows=make('div','rows sales-crm-choices'); card.appendChild(rows);
      function choice(illo,title,meta,tag,fn){ var r=illoRow(illo,title,meta,make('em','stw '+(tag==='Mine'?'new':(tag?'ok':'off')),tag||'Blank')); r.setAttribute('role','button'); r.tabIndex=0; r.addEventListener('click',fn); r.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); fn(); } }); rows.appendChild(r); }
      choice('ob-more','Blank message','Start from nothing','',function(){ compose({name:'',subject:'',body:''}); });
      // written for this church by the AI (founder 2026-10-19: 'build all'); the rep reads it and sends it themselves
      if(state.ai) choice('ob-chat','Write it with AI','For this church, from what was said so far. English, isiZulu, Sesotho or Afrikaans','AI',aiCompose);
      request('/templates').then(function(d){ (d.templates||[]).filter(function(t){ return t.channel===channel; }).forEach(function(t){ choice(isMail?'ob-statement':'ob-people',t.name,fillTemplate(t.body,lead,state).replace(/\s+/g,' ').slice(0,110)+'…',t.shared?'Shared':'Mine',function(){ compose(t); }); }); }).catch(function(err){ toast(err.message||'Could not load templates'); });
      var foot=make('div','sales-crm-quick'); var manage=make('button','btn ghost'); manage.type='button'; manage.appendChild(icon('settings')); manage.appendChild(document.createTextNode(' Manage templates')); manage.addEventListener('click',function(){ openTemplateManager(state,list); }); foot.appendChild(manage); card.appendChild(foot); body.appendChild(card);
    }
    function aiCompose(){
      clear(body); var card=make('div','inline-action-card beta-form-modal__body'); var form=make('div','drawer-form inline-action-form beta-action-form');
      function sel(label,opts,value){ var l=make('label','field'); l.appendChild(make('span','',label)); var s=make('select'); opts.forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; if(o[0]===value) op.selected=true; s.appendChild(op); }); l.appendChild(s); form.appendChild(l); return s; }
      var stage=lead.stage, demoSet=stage==='DEMO'&&lead.nextStepAt&&new Date(lead.nextStepAt)>new Date();
      var purpose=sel('What it is for',[['hello','First hello'],['follow','Follow up on the last talk'],['demo_reminder','Remind them of the demo'],['thanks','Thank them after the demo'],['signup','Send the sign-up link'],['answer','Answer their question'],['checkin','Check in, they have gone quiet']],
        stage==='NEW'?'hello':demoSet?'demo_reminder':stage==='DEMO'?'thanks':stage==='ONBOARDING'||stage==='TRIAL'?'signup':'follow');
      var lang=sel('Language',[['en','English'],['zu','isiZulu'],['st','Sesotho'],['af','Afrikaans']],'en');
      var xl=make('label','field field-wide'); xl.appendChild(make('span','','Anything to add (optional)')); var extra=make('input'); extra.type='text'; extra.placeholder='Mention the cash count on the tablet'; xl.appendChild(extra); form.appendChild(xl);
      var actions=make('div','inline-page-actions'); var back=make('button','btn ghost','Back'); back.type='button'; back.addEventListener('click',list);
      var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('sparkles')); go.appendChild(document.createTextNode(' Write it'));
      go.addEventListener('click',function(){ go.disabled=true; toast('Writing…');
        var code=state.me&&state.me.referralCode;
        request('/leads/'+lead.id+'/ai/message',{method:'POST',body:{channel:channel,purpose:purpose.value,language:lang.value,extra:extra.value,signupLink:code?SIGNUP_BASE+code:''}})
          .then(function(d){ compose({name:'',subject:d.subject||'',body:d.body||''}); }).catch(function(err){ go.disabled=false; toast(err.message||'Could not write it'); }); });
      actions.appendChild(back); actions.appendChild(go); form.appendChild(actions); card.appendChild(form); body.appendChild(card);
    }
    function compose(t){
      clear(body); var card=make('div','inline-action-card beta-form-modal__body'); var form=make('div','drawer-form inline-action-form beta-action-form');
      var subject=null; if(isMail){ var sl=make('label','field field-wide'); sl.appendChild(make('span','','Subject')); subject=make('input'); subject.type='text'; subject.value=fillTemplate(t.subject,lead,state); sl.appendChild(subject); form.appendChild(sl); }
      var ml=make('label','field field-wide'); ml.appendChild(make('span','','Message')); var msg=document.createElement('textarea'); msg.rows=9; msg.value=fillTemplate(t.body,lead,state); ml.appendChild(msg); form.appendChild(ml);
      var actions=make('div','inline-page-actions'); var back=make('button','btn ghost','Back'); back.type='button'; back.addEventListener('click',list);
      var go=make('a','btn '+(isMail?'ghost':'primary')); go.target='_blank'; go.rel='noopener'; go.appendChild(icon(isMail?'mail':'brand-whatsapp')); go.appendChild(document.createTextNode(isMail?' Open in my mail app':' Open WhatsApp'));
      // email through Churpay (founder 2026-10-08): sent with the rep's name, replies come to the rep, bounces show on the lead
      var viaChurpay=null;
      if(isMail){ viaChurpay=make('button','btn primary'); viaChurpay.type='button'; viaChurpay.appendChild(icon('send')); viaChurpay.appendChild(document.createTextNode(' Send from Churpay'));
        viaChurpay.addEventListener('click',function(){ viaChurpay.disabled=true; request('/leads/'+lead.id+'/email',{method:'POST',body:{subject:subject.value,body:msg.value}}).then(function(){ toast('Email sent'); p.close(null); if(onSentByChurpay) onSentByChurpay(); }).catch(function(err){ viaChurpay.disabled=false; toast(err.message||'Could not send it'); }); }); }
      function href(){ go.href=isMail?mailText(lead.email,subject.value,msg.value):waText(lead.phone,msg.value); } href(); msg.addEventListener('input',href); if(subject) subject.addEventListener('input',href);
      go.addEventListener('click',function(){ window.setTimeout(function(){ p.close(null); if(afterSend) afterSend(t.name?'Sent “'+t.name+'”':''); },300); });
      actions.appendChild(back); actions.appendChild(go); if(viaChurpay) actions.appendChild(viaChurpay); form.appendChild(actions); card.appendChild(form); body.appendChild(card); msg.focus();
    }
    if(preset) compose(preset); else list();
  }
  /* ---- which sources sell (owner, founder 2026-10-08): from lead to paying church, last 12 months ---- */
  var SOURCE_LABEL={BOOK_DEMO:'Booked a demo online',WEBSITE:'Signed up on churpay.com',REP_LINK:'A rep’s sign-up link',REFERRAL:'Referral',APP_STORE:'App store',CONFERENCE:'Conference',NETWORK:'Denomination or network',WALK_IN:'Walk-in or visit',RESEARCH:'Lead research',OTHER:'Lists and other'};
  // CRM › Demo done (founder 2026-11-09: 'on crm for reps and me add demo done tab'): churches whose demo is done and that
  // have not signed up yet, newest demo first, with the card giving prices to hand for the follow-up talk. A rep sees only
  // their own churches (the server scopes it); the owner sees every rep's.
  function renderDemoDone(host, opts){
    opts=opts||{}; if(!host) return;
    clear(host); host.classList.add('sales-crm','section-page-generated'); host.appendChild(make('p','table-count-note','Loading…'));
    return request('/demo-done').then(function(d){
      clear(host); var leads=d.leads||[];
      // the demo's table panel (founder 2026-11-12: 'this page use old ui/ux'): title and count, Card giving prices beside
      // them, then one row per church in the portal's demo table with an Open button; no explanation line
      var card=make('section','card sunset sales-crm-records crm-demo-done'); card.setAttribute('data-sunset-record','1');
      var top=make('div','crm-dd-head');
      var words=make('div'); words.appendChild(make('h3','',leads.length+(leads.length===1?' church':' churches'))); // the page's header card already says Demo done
      var prices=make('button','btn ghost'); prices.type='button'; prices.appendChild(icon('credit-card')); prices.appendChild(document.createTextNode(' Card giving prices')); prices.addEventListener('click',openCardGivingTab);
      top.appendChild(words); top.appendChild(prices); card.appendChild(top);
      var t=make('div','beta-table-host'); card.appendChild(t); host.appendChild(card);
      var open=function(l){ if(exposed.openLead) exposed.openLead(l.id); else toast('Open the Pipeline once, then try again'); };
      var daysOf=function(l){ return Math.max(0,Math.floor((Date.now()-new Date(l.demoDoneAt).getTime())/864e5)); };
      var cols=[
        {label:'Church',render:function(l){ return make('strong','',l.churchName||'Church'); }},
        {label:'Demo',render:function(l){ return make('span','nw',whenLabel(l.demoDoneAt)); }},
        opts.role!=='SALES'?{label:'Rep',render:function(l){ return make('span','nw',l.ownerName?String(l.ownerName).split(' ')[0]:'–'); }}:null,
        {label:'Next step',render:function(l){ return l.nextStep?(l.nextStep+(l.nextStepAt?' · '+whenLabel(l.nextStepAt):'')):'No next step yet'; }},
        {label:'Since demo',align:'right',status:false,render:function(l){ var d=daysOf(l); return make('em','stw '+(d<=3?'ok':d<=7?'wait':'late'),d===0?'Today':d+(d===1?' day':' days')); }},
        {label:'',render:function(l){ var b=make('a','rowbtn'+(daysOf(l)>7?' solid':''),'Open'); b.href='#'; b.setAttribute('role','button'); b.addEventListener('click',function(ev){ ev.preventDefault(); open(l); }); return b; }} // the portal's row pill (as Sales team on the CRM overview), black when the demo is over a week old
      ].filter(Boolean);
      if(window.BetaTables) BetaTables.renderInto(t,cols,leads,'No demos waiting',{ariaLabel:'Demo done'});
    }).catch(function(err){ clear(host); host.appendChild(make('p','table-count-note',(err&&err.message)||'Could not load the demos')); });
  }
  // CRM › Card giving prices (founder 2026-11-09: 'why they are not part of crm have to go other page?'): the reps' WAPPoint
  // price sheet drawn inside the CRM with the portal's own plan page (LockUI.planPage), for reps and the owner.
  function renderCardGiving(host){
    if(!host||!window.LockUI) return;
    LockUI.planPage(host,{path:'/sales/card-giving-prices',title:'Card giving prices'});
  }
  // the buttons that used to open a separate page now switch to that tab: CRM tabs in the owner portal, the nav in the sales app
  function openCardGivingTab(){
    var owner=Array.prototype.filter.call(document.querySelectorAll('.panel[data-panel="crm"] .section-tabs button'),function(b){ return (b.querySelector('.qa-label')||b).textContent.trim()==='Card giving prices'; })[0];
    var tab=owner||document.querySelector('nav button[data-tab="cardgiving"]');
    if(!tab){ toast('Card giving prices is a tab in the CRM'); return; }
    tab.click(); try{ window.scrollTo({top:0,behavior:'smooth'}); }catch(_e){}
  }
  function renderSources(host){
    clear(host); host.classList.add('sales-crm','section-page-generated'); host.appendChild(make('p','table-count-note','Loading…'));
    request('/sources').then(function(d){ clear(host);
      var card=make('section','card sunset sales-crm-records'); card.setAttribute('data-sunset-record','1'); card.appendChild(make('h3','','Which sources sell')); card.appendChild(make('p','table-count-note','Leads from the last 12 months, from first contact to a paying church. Put money and time where churches actually pay.'));
      var t=make('div','beta-table-host'); card.appendChild(t); host.appendChild(card);
      var pct=function(a,b){ return b?Math.round(a/b*100)+'%':'–'; };
      if(window.BetaTables) BetaTables.renderInto(t,[
        {label:'Source',render:function(r){ return make('strong','',SOURCE_LABEL[r.source]||r.source); }},
        {label:'Leads',align:'right',render:function(r){ return String(r.leads); }},
        {label:'Reached',align:'right',render:function(r){ return r.reached+' · '+pct(r.reached,r.leads); }},
        {label:'Demos',align:'right',render:function(r){ return r.demos+' · '+pct(r.demos,r.leads); }},
        {label:'Signed up',align:'right',render:function(r){ return String(r.signedUp); }},
        {label:'Paying',align:'right',render:function(r){ return r.won+' · '+pct(r.won,r.leads); }},
        {label:'Paid Churpay',align:'right',status:false,render:function(r){ return make('strong','num',rands(r.invoicedCents)); }}
      ], d.sources, 'No leads in the last 12 months.', {ariaLabel:'Sources', noPaging:true});
    }).catch(function(err){ clear(host); host.appendChild(make('p','table-count-note',err.message||'Could not load the sources')); });
  }
  /* ---- church kit stock (owner, founder 2026-10-08): what Churpay holds, and paid orders waiting for delivery ---- */
  /* ---- Found (founder 2026-10-17): churches waiting to be checked before they join the pipeline. Screenshots of
     Facebook pages are read here; Find churches and Facebook links land here too. ---- */
  var SOURCE_WORD={SCREENSHOT:'Picture',GOOGLE:'Google Maps',FACEBOOK:'Facebook',FACEBOOK_LINK:'Facebook link'};
  /** The Found screen in any host: the CRM pipeline's Found pill, the owner's CRM › Found tab, the rep's Found tab. */
  // the owner's two lists in Found: churches waiting, and churches given to reps with what became of each
  // (founder 2026-10-17: 'continue to have the list of churches i gave then show the ones actioned and not actioned')
  var FOUND_START_VIEW=null;
  function foundPills(ctx, counts, onPick){
    var pills=make('div','page-pills sales-crm-views'); pills.setAttribute('role','tablist'); pills.setAttribute('aria-label','Found'); pills.style.marginBottom='12px';
    [['waiting','Waiting',counts.waiting],['given','Given to reps',counts.givenWaiting]].forEach(function(v){
      var on=(ctx.view||'waiting')===v[0]; var b=make('button','page-pill'+(on?' on':'')); b.type='button'; b.setAttribute('role','tab'); b.setAttribute('aria-selected',on?'true':'false');
      b.appendChild(document.createTextNode(v[1])); b.appendChild(make('b','',v[2]||0)); if(v[0]==='given') b.title='Not acted on yet';
      b.addEventListener('click',function(){ if(!on){ ctx.view=v[0]; onPick(); } }); pills.appendChild(b); });
    return pills;
  }
  // Search on both Found lists (founder 2026-10-19: 'we dont have search on found waiting and given to sales rep'): the
  // pipeline's Search field, filtering the loaded rows as you type; it stays when the list reloads
  function foundSearch(ctx, placeholder, key){
    // each list keeps its own search, so a word typed on Waiting does not hide rows on Given to reps
    var k=key||'q'; ctx.qs=ctx.qs||{};
    var sf=make('label','field field-wide'); sf.appendChild(make('span','','Search')); var si=make('input'); si.type='search'; si.placeholder=placeholder; si.value=ctx.qs[k]||''; sf.appendChild(si);
    return {field:sf,input:si,bind:function(list,none){
      function run(){ var typed=String(ctx.qs[k]||'').trim(), q=typed.toLowerCase(), digits=q.replace(/\D/g,''), shown=0;
        Array.prototype.forEach.call(list.children,function(r){ var t=r.getAttribute('data-q')||''; var hit=!q||t.indexOf(q)>=0||(digits.length>=3&&t.replace(/\D/g,'').indexOf(digits)>=0); r.style.display=hit?'':'none'; if(hit) shown++; });
        none.style.display=q&&!shown?'':'none'; none.textContent=q&&!shown?'No church matches “'+typed+'”':''; }
      si.addEventListener('input',function(){ ctx.qs[k]=si.value; run(); }); run(); }};
  }
  function foundQ(f){ return [f.churchName,f.contactName,f.phone,f.email,f.area,f.link,f.ownerName].filter(Boolean).join(' ').toLowerCase(); }
  // the screenshot a church was read from, as the row's picture; it opens over the CRM (founder 2026-10-21: 'on given
  // to rep i need to be able to preview as there are pictures that wrong')
  function foundThumb(row, f){
    if(!f.hasScreenshot) return;
    var old=row.querySelector('svg'); var img=make('img','found-shot'); img.alt='Screenshot of '+(f.churchName||'the church'); img.title='Open the screenshot';
    // the row's first column is the illustration's 40px; a screenshot gets 48px so it never runs into the text
    img.style.cssText='width:48px;height:48px;object-fit:cover;object-position:top;border-radius:10px;border:1px solid var(--line);background:var(--card);cursor:zoom-in';
    img.tabIndex=0; img.setAttribute('role','button');
    row.style.gridTemplateColumns='48px minmax(0,1fr) auto';
    fileBlob('/found/'+f.id+'/screenshot').then(function(b){ img.src=URL.createObjectURL(b); }).catch(function(){});
    var show=function(ev){ ev.stopPropagation(); ev.preventDefault(); if(img.src) openPhoto(img.src,img.alt); };
    img.addEventListener('click',show); img.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' ') show(ev); });
    if(old) old.replaceWith(img);
  }
  // a picture that could not be read, or read no name: read once more from the stored screenshot
  function readAgainBtn(f, after){
    if(!f.hasScreenshot||f.status==='READING'||(f.status!=='FAILED'&&f.churchName)) return null;
    var b=make('button','sales-crm-text-action','Read again'); b.type='button';
    b.addEventListener('click',function(ev){ ev.stopPropagation(); b.disabled=true; b.textContent='Reading…';
      request('/found/'+f.id+'/read',{method:'POST'}).then(function(r){ var it=r.item||{}; toast(it.churchName?'Read: '+it.churchName+(r.merged?' (added to the same church already waiting)':''):'Read, but no church name in it'); return after(); })
        .catch(function(err){ b.disabled=false; b.textContent='Read again'; toast(err.message||'Could not read it'); }); });
    return b;
  }
  function foundTitle(f){ return f.churchName||(f.status==='READING'?'Reading the screenshot…':f.status==='FAILED'?'Could not be read':'Name not read'); }
  function renderGivenInto(host, ctx){
    function again(){ return renderFoundInto(host, ctx); }
    return request('/found?status=GIVEN'+(ctx.rep?'&rep='+encodeURIComponent(ctx.rep):'')).then(function(d){
      if(ctx.onCount) ctx.onCount(d.counts.waiting);
      clear(host); var tableHost=host;
      var pills=foundPills(ctx,d.counts,again);
      var tools=make('div','beta-tools inline-action-card'); tools.setAttribute('aria-label','Given to reps'); tools.style.marginBottom='12px';
      var gs=foundSearch(ctx,'Church, contact, area or rep','given'); tools.appendChild(gs.field);
      var wf=make('label','field'); wf.appendChild(make('span','','Rep')); var sel=make('select');
      [{value:'',label:'Every rep'}].concat((d.reps||[]).map(function(r){ return {value:r.ownerEmail,label:r.ownerName}; })).forEach(function(o){ var op=document.createElement('option'); op.value=o.value; op.textContent=o.label; if(o.value===(ctx.rep||'')) op.selected=true; sel.appendChild(op); });
      sel.addEventListener('change',function(){ ctx.rep=sel.value; again(); }); wf.appendChild(sel); tools.appendChild(wf);
      // the churches not acted on yet first; the moved and cleared ones under Done (founder 2026-10-19: 'when she moved
      // churches … it should remove it from waiting')
      var isWaiting=function(f){ return ['READING','WAITING','FAILED'].indexOf(f.status)>=0; };
      var all=d.items||[], nWait=all.filter(isWaiting).length, nDone=all.length-nWait;
      var sf=make('label','field'); sf.appendChild(make('span','','Show')); var showSel=make('select');
      [['waiting','Not acted on yet ('+nWait+')'],['done','Done: moved or cleared ('+nDone+')']].forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; if(o[0]===(ctx.givenShow||'waiting')) op.selected=true; showSel.appendChild(op); });
      showSel.addEventListener('change',function(){ ctx.givenShow=showSel.value; again(); }); sf.appendChild(showSel); tools.appendChild(sf);
      host.appendChild(pills); host.appendChild(tools);
      if(ctx.card){ tableHost=make('section','card sunset sales-crm-records'); tableHost.setAttribute('data-sunset-record','1'); host.appendChild(tableHost); }
      // one line a rep: given, acted on (moved or cleared), still waiting
      var reps=(d.reps||[]).filter(function(r){ return !ctx.rep||r.ownerEmail===ctx.rep; });
      if(reps.length){ var sum=make('div','rows found-given-summary'); sum.style.marginBottom='12px';
        reps.forEach(function(r){ var acted=r.moved+r.cleared;
          sum.appendChild(illoRow('ob-people',r.ownerName,r.given+' given · '+acted+' acted on ('+r.moved+' to the pipeline, '+r.cleared+' cleared) · '+r.waiting+' waiting',make('em','stw '+(r.waiting?'wait':'ok'),r.waiting?r.waiting+' waiting':'All done'))); });
        tableHost.appendChild(sum); }
      var showDone=ctx.givenShow==='done';
      var items=(d.items||[]).filter(function(f){ return showDone?!isWaiting(f):isWaiting(f); });
      if(!items.length){ var em=make('div','empty-state sunset'); em.appendChild(illoEl('ob-church'));
        em.appendChild(make('b','',!all.length?'Nothing given yet':showDone?'Nothing done yet':'Nothing waiting'));
        em.appendChild(make('span','',!all.length?'Choose churches on Waiting and press Give to a rep. They show here with what the rep did.':showDone?'Churches a rep moved to the pipeline or cleared show here.':'Every church you gave has been moved to a pipeline or cleared. See them under Done.')); tableHost.appendChild(em); return; }
      var list=make('div','rows found-list');
      items.forEach(function(f){
        var who=String(f.ownerName||'').split(' ')[0]; var waiting=['READING','WAITING','FAILED'].indexOf(f.status)>=0;
        var days=Math.floor((Date.now()-new Date(f.givenAt).getTime())/864e5);
        var stage=(STAGES.filter(function(x){ return x[0]===f.leadStage; })[0]||[])[1];
        var what=waiting?'Not acted on yet'+(days>=1?' · waiting '+days+' day'+(days===1?'':'s'):'')
          :f.status==='MOVED'?'Moved to the pipeline '+whenLabel(f.doneAt).replace(/ \d\d:\d\d$/,'')+(f.leadId?(stage?' · stage '+stage:'')+(f.leadNextStepAt&&f.leadStage!=='WON'&&f.leadStage!=='LOST'?' · next step '+whenLabel(f.leadNextStepAt):''):' · removed from the CRM since')
          :'Cleared '+whenLabel(f.doneAt).replace(/ \d\d:\d\d$/,'')+(f.dismissedReason?' · '+f.dismissedReason:'');
        var bits=['Given to '+who+' '+whenLabel(f.givenAt).replace(/ \d\d:\d\d$/,''),f.area,what,!f.churchName&&f.readNote?f.readNote:''].filter(Boolean).join(' · ');
        var tag=make('em','stw '+(waiting?(days>=7?'late':'wait'):f.status==='MOVED'?'ok':'off'),waiting?'Waiting':f.status==='MOVED'?'In pipeline':'Cleared');
        var right=tag;
        if(waiting&&f.status!=='READING'){ right=make('span','sales-crm-row-actions');
          var ra=readAgainBtn(f, again); if(ra) right.appendChild(ra);
          var ed=make('button','sales-crm-text-action','Edit'); ed.type='button'; ed.addEventListener('click',function(ev){ ev.stopPropagation(); editFound(f, again); }); right.appendChild(ed);
          var rm=make('button','sales-crm-text-action danger','Remove'); rm.type='button';
          rm.addEventListener('click',function(ev){ ev.stopPropagation();
            formPanel({title:'Remove '+(f.churchName||'this picture')+'?',detail:'It is taken from '+(who||'the rep')+' and deleted from Found with its picture, for good. Use this for a picture added by mistake.',mode:'Found',danger:true,submitText:'Remove',fields:[]})
              .then(function(v){ if(!v) return; return request('/found/'+f.id,{method:'DELETE'}).then(function(){ toast('Removed'); return again(); }); })
              .catch(function(err){ toast(err.message||'Could not remove it'); }); });
          right.appendChild(rm); right.appendChild(tag); }
        var row=illoRow('ob-church',foundTitle(f),bits,right);
        row.setAttribute('data-q',foundQ(f));
        foundThumb(row, f);
        if(f.status==='MOVED'&&f.leadId&&window.SalesCrm&&window.SalesCrm.openLead){ row.setAttribute('role','button'); row.tabIndex=0; row.style.cursor='pointer'; row.title='Open the church';
          var go=function(){ window.SalesCrm.openLead(f.leadId); };
          row.addEventListener('click',go); row.addEventListener('keydown',function(ev){ if(ev.key==='Enter'){ ev.preventDefault(); go(); } }); }
        list.appendChild(row);
      });
      tableHost.appendChild(list); var gNone=make('p','table-count-note'); tableHost.appendChild(gNone); gs.bind(list,gNone);
    });
  }
  function renderFoundInto(host, ctx){
    ctx=ctx||{}; var state={role:ctx.role,reps:ctx.reps||[]}; var foundPicked={};
    function again(){ return renderFoundInto(host, ctx); }
    host.classList.add('sales-crm','section-page-generated');
    if(ctx.role==='OWNER'&&FOUND_START_VIEW){ ctx.view=FOUND_START_VIEW; FOUND_START_VIEW=null; }
    if(ctx.role==='OWNER'&&ctx.view==='given') return renderGivenInto(host, ctx);
    return request('/found').then(function(d){
      var items=d.items||[]; if(ctx.onCount) ctx.onCount(d.counts.waiting);
      clear(host); var tableHost=host;
      if(ctx.role==='OWNER') host.appendChild(foundPills(ctx,d.counts,again));
      // the CRM's filter bar (as Team activity): who gets them as a labelled field, the actions on the right
      // (founder 2026-10-17: 'fix ui/ux' — the bare select and loose buttons did not look like the portal)
      var tools=make('div','beta-tools inline-action-card'); tools.setAttribute('aria-label','Found');
      var ws=foundSearch(ctx,'Church, contact, area or phone','waiting'); if(items.length) tools.appendChild(ws.field);
      var who=null; if(state.role==='OWNER'){ var wf=make('label','field'); wf.appendChild(make('span','','Who gets them')); who=make('select');
        [{value:'',label:'Me'}].concat(state.reps.filter(function(r){ return r.active!==false&&r.canSignIn; }).map(function(r){ return {value:r.email,label:r.fullName}; })).forEach(function(o){ var op=document.createElement('option'); op.value=o.value; op.textContent=o.label; who.appendChild(op); });
        wf.appendChild(who); tools.appendChild(wf); }
      var up=make('button','btn primary'); up.type='button'; up.appendChild(icon('photo-plus')); up.appendChild(document.createTextNode(' Add pictures'));
      var file=make('input'); file.type='file'; file.accept='image/png,image/jpeg,image/webp,image/heic,image/heif,.heic,.heif'; file.multiple=true; file.hidden=true;
      up.addEventListener('click',function(){ if(!d.reader){ toast('The screenshot reader is not set up on the server'); return; } file.click(); });
      var move=make('button','btn ghost'); move.type='button'; move.appendChild(icon('arrow-right')); var moveLabel=document.createTextNode(' Move to pipeline'); move.appendChild(moveLabel); move.disabled=true;
      var drop=make('button','btn ghost'); drop.type='button'; drop.appendChild(icon('x')); var dropLabel=document.createTextNode(' Not a church'); drop.appendChild(dropLabel); drop.disabled=true;
      // the owner gives churches to a rep's Found; the rep chooses when to start (founder 2026-10-17)
      var give=null, giveLabel=null; if(state.role==='OWNER'){ give=make('button','btn ghost'); give.type='button'; give.appendChild(icon('user-share')); giveLabel=document.createTextNode(' Give to a rep'); give.appendChild(giveLabel); give.disabled=true; }
      var bar=make('div','inline-page-actions'); [move,give,drop,up,file].filter(Boolean).forEach(function(n){ bar.appendChild(n); }); tools.appendChild(bar);
      // on its own tab: the bar, then the list in the pipeline's white card; inside the pipeline the bar sits on top of the list
      if(ctx.card){ tools.style.marginBottom='12px'; host.appendChild(tools); tableHost=make('section','card sunset sales-crm-records'); tableHost.setAttribute('data-sunset-record','1'); host.appendChild(tableHost); }
      else { tools.style.marginBottom='12px'; tableHost.appendChild(tools); }
      var note=make('p','table-count-note',items.length+' waiting · tap a church to choose it, check what was read, then move it to the pipeline');
      if(items.length) tableHost.appendChild(note);
      else { var em=make('div','empty-state sunset'); em.appendChild(illoEl('ob-church')); em.appendChild(make('b','','Nothing waiting'));
        em.appendChild(make('span','','Add screenshots of church Facebook pages or church posters here, or use Find churches on the Pipeline tab.')); tableHost.appendChild(em); }
      function picked(){ var ids=Object.keys(foundPicked); move.disabled=drop.disabled=!ids.length; if(give){ give.disabled=!ids.length; giveLabel.textContent=ids.length?' Give '+ids.length+' to a rep':' Give to a rep'; } moveLabel.textContent=ids.length?' Move '+ids.length+' to pipeline':' Move to pipeline'; dropLabel.textContent=ids.length>1?' Not churches ('+ids.length+')':' Not a church'; }
      var list=make('div','rows found-list');
      items.forEach(function(f){
        var reading=f.status==='READING', failed=f.status==='FAILED';
        var title=foundTitle(f);
        // how long it has waited since it was found or given, so none sit for weeks
        var days=Math.floor((Date.now()-new Date(f.waitingSince||f.createdAt).getTime())/864e5);
        var bits=[f.contactName,f.phone||'No phone',f.email,f.area,SOURCE_WORD[f.source]||f.source,f.ownerName&&state.role==='OWNER'?'for '+String(f.ownerName).split(' ')[0]:'',days>=2?'waiting '+days+' days':''].filter(Boolean).join(' · ');
        var warn=f.inCrm?'Already in the pipeline'+(f.inCrm.ownerName?' with '+f.inCrm.ownerName:''):(f.readNote||'');
        var tag=make('em','stw '+(f.inCrm?'late':failed?'late':reading?'wait':'new'),f.inCrm?'In the CRM':failed?'Check it':reading?'Reading':'Choose');
        // the right-hand slot holds the row's actions and its tag, as small text actions (the CRM's template list does the same)
        var right=make('span','sales-crm-row-actions');
        var ra=readAgainBtn(f, again); if(ra) right.appendChild(ra);
        var ed=make('button','sales-crm-text-action','Edit'); ed.type='button'; ed.addEventListener('click',function(ev){ ev.stopPropagation(); editFound(f, again); }); right.appendChild(ed);
        if(f.link){ var op=make('a','sales-crm-text-action',/facebook\.com/.test(f.link)?'Facebook page':'Website'); op.href=f.link; op.target='_blank'; op.rel='noopener'; op.addEventListener('click',function(ev){ ev.stopPropagation(); }); right.appendChild(op); }
        // added by mistake: deleted with its picture (founder 2026-10-18)
        if(f.canRemove){ var rm=make('button','sales-crm-text-action danger','Remove'); rm.type='button';
          rm.addEventListener('click',function(ev){ ev.stopPropagation();
            formPanel({title:'Remove '+(f.churchName||'this picture')+'?',detail:'It is deleted from Found with its picture, for good. Use this for a picture added by mistake; for a real church you will not contact, use Not a church.',mode:'Found',danger:true,submitText:'Remove',fields:[]})
              .then(function(v){ if(!v) return; return request('/found/'+f.id,{method:'DELETE'}).then(function(){ delete foundPicked[f.id]; toast('Removed'); return again(); }); })
              .catch(function(err){ toast(err.message||'Could not remove it'); }); });
          right.appendChild(rm); }
        if(f.inCrm){ var cl=make('button','sales-crm-text-action','Clear'); cl.type='button'; cl.addEventListener('click',function(ev){ ev.stopPropagation(); request('/found/dismiss',{method:'POST',body:{ids:[f.id],reason:'Already in the pipeline'}}).then(function(){ again(); }); }); right.appendChild(cl); }
        right.appendChild(tag);
        var row=illoRow('ob-church',title,bits+(warn?' · '+warn:''),right);
        row.setAttribute('data-q',foundQ(f));
        foundThumb(row, f);
        if(!reading&&!f.inCrm){ row.setAttribute('role','button'); row.tabIndex=0; row.style.cursor='pointer';
          var toggle=function(){ if(foundPicked[f.id]){ delete foundPicked[f.id]; tag.className='stw new'; tag.textContent='Choose'; row.classList.remove('on'); } else { foundPicked[f.id]=f; tag.className='stw ok'; tag.textContent='Chosen'; row.classList.add('on'); } picked(); };
          row.addEventListener('click',toggle); row.addEventListener('keydown',function(ev){ if(ev.target===row&&(ev.key==='Enter'||ev.key===' ')){ ev.preventDefault(); toggle(); } }); }
        list.appendChild(row);
      });
      tableHost.appendChild(list); var wNone=make('p','table-count-note'); tableHost.appendChild(wNone); ws.bind(list,wNone);
      file.addEventListener('change',function(){
        var files=Array.prototype.slice.call(file.files||[]).slice(0,30); file.value=''; if(!files.length) return;
        var done=0, bad=0, merged=0, readIds=[]; up.disabled=true;
        function nextOne(i){
          if(i>=files.length){ up.disabled=false;
            // pictures added for a rep: the rep hears once, with the churches' names, after the whole batch is read
            if(who&&who.value&&readIds.length) request('/found/notify',{method:'POST',body:{ids:readIds}}).catch(function(){}); toast(done+' picture'+(done===1?'':'s')+' read'+(merged?' · '+merged+' added to a church already in Found':'')+(bad?' · '+bad+' could not be read':'')+'. Check them, then move them to the pipeline.'); return again(); }
          if(!note.parentNode) tableHost.insertBefore(note,tableHost.firstChild); note.textContent='Reading picture '+(i+1)+' of '+files.length+'…';
          return shrinkImage(files[i]).then(function(dataUrl){ return request('/found/screenshot',{method:'POST',body:{data:dataUrl,ownerEmail:who&&who.value?who.value:undefined}}); })
            .then(function(r){ if(r&&r.item&&r.item.id) readIds.push(r.item.id); if(r&&r.error) bad++; else { done++; if(r&&r.merged) merged++; } }).catch(function(){ bad++; }).then(function(){ return nextOne(i+1); });
        }
        nextOne(0);
      });
      // the rep chooses when the first step is (founder 2026-10-17: 'why cant me or sales rep add the date i want')
      move.addEventListener('click',function(){ var ids=Object.keys(foundPicked); if(!ids.length) return;
        var tomorrow=new Date(Date.now()+864e5); var at=toLocalInput(tomorrow.toISOString()).slice(0,10)+'T09:00';
        // whose pipeline: the rep chosen above, else the rep they were given to (when they share one), else yours
        var givenTo=ids.map(function(id){ return foundPicked[id].ownerEmail||''; }).filter(function(e,i,a){ return a.indexOf(e)===i; });
        var toEmail=who&&who.value?who.value:(givenTo.length===1?givenTo[0]:'');
        var toRep=state.reps.filter(function(r){ return r.canSignIn&&String(r.email).toLowerCase()===String(toEmail).toLowerCase(); })[0];
        var whose=toRep?String(toRep.fullName||toRep.email).split(' ')[0]+'\u2019s':'your';
        formPanel({title:'Move '+ids.length+' to the pipeline',detail:(ids.length===1?'It goes':'They go')+' to '+whose+' pipeline, under This week on the day you choose. You can change the date later on each church.',mode:'Found',submitText:'Move',fields:[
          {key:'nextStepAt',label:'When is the first step?',type:'datetime-local',required:true,value:at,help:'Usually a call or WhatsApp to introduce Churpay.'}
        ]}).then(function(v){ if(!v) return; move.disabled=true;
          return request('/found/move',{method:'POST',body:{ids:ids,ownerEmail:who&&who.value?who.value:undefined,nextStepAt:fromLocalInput(v.nextStepAt)}}).then(function(r){
            var n=(r.moved||[]).length, sk=r.skipped||[]; toast(n+' church'+(n===1?'':'es')+' moved to the pipeline. Find '+(n===1?'it':'them')+' under Pipeline › This week'+(sk.length?' · '+sk.map(function(x){ return x.churchName+': '+x.why; }).join(' · '):''));
            return again(); }); })
          .catch(function(err){ move.disabled=false; toast(err.message||'Could not move them'); }); });
      drop.addEventListener('click',function(){ var ids=Object.keys(foundPicked); if(!ids.length) return;
        formPanel({title:ids.length===1?'Not a church?':'Clear '+ids.length+' churches?',detail:'They leave Found and do not go to the pipeline.',mode:'Found',submitText:'Clear',fields:[{key:'reason',label:'Why (optional)',value:'',placeholder:'Not a church, closed, outside our area'}]})
          .then(function(v){ if(!v) return; return request('/found/dismiss',{method:'POST',body:{ids:ids,reason:v.reason}}).then(function(){ toast('Cleared'); return again(); }); }).catch(function(err){ toast(err.message||'Could not clear them'); }); });
      if(give) give.addEventListener('click',function(){ var ids=Object.keys(foundPicked); if(!ids.length) return;
        var reps=state.reps.filter(function(r){ return r.active!==false&&r.canSignIn; });
        if(!reps.length){ toast('Add a rep who can sign in first (CRM › Sales team)'); return; }
        formPanel({title:'Give '+ids.length+' to a rep',detail:(ids.length===1?'It waits':'They wait')+' in the rep\u2019s Found. They check '+(ids.length===1?'it':'each one')+' and move '+(ids.length===1?'it':'them')+' to their pipeline on the day they choose. They get a notification.',mode:'Found',submitText:'Give',fields:[
          {key:'ownerEmail',label:'Which rep?',type:'select',required:true,value:who&&who.value?who.value:reps[0].email,options:reps.map(function(r){ return {value:r.email,label:r.fullName}; }).concat([{value:'',label:'Back to me'}])}
        ]}).then(function(v){ if(!v) return; give.disabled=true;
          return request('/found/give',{method:'POST',body:{ids:ids,ownerEmail:v.ownerEmail||''}}).then(function(r){
            var name=v.ownerEmail?String((reps.filter(function(x){ return x.email===v.ownerEmail; })[0]||{}).fullName||v.ownerEmail).split(' ')[0]:'';
            toast(r.given+' church'+(r.given===1?'':'es')+(name?' given to '+name+'. They wait in '+name+'\u2019s Found':' back with you'));
            return again(); }); })
          .catch(function(err){ give.disabled=false; toast(err.message||'Could not give them'); }); });
    });
  }
  function editFound(f, after){
    formPanel({title:'Check the church',detail:(SOURCE_WORD[f.source]||'Found')+(f.readNote?' · '+f.readNote:''),mode:'Found',submitText:'Save',fields:[
      {key:'churchName',label:'Church name',required:true,value:f.churchName||'',wide:true},
      {key:'contactName',label:'Pastor or contact person',value:f.contactName||'',placeholder:'Pastor T. Mokoena'},
      {key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',value:f.phone||''},
      {key:'email',label:'Email',type:'email',value:f.email||''},
      {key:'area',label:'Address or area',value:f.area||'',wide:true},
      {key:'link',label:'Facebook page or website',type:'url',value:f.link||'',wide:true}
    ]}).then(function(v){ if(!v) return; return request('/found/'+f.id,{method:'PATCH',body:v}).then(function(){ toast('Saved'); return after(); }); }).catch(function(err){ toast(err.message||'Could not save'); });
  }
  // the owner's CRM › Found tab and the rep's Found tab (founder 2026-10-17: 'i dont see found tab'): who is looking comes
  // from the reps list (only the owner can read it) and the rep page says so itself
  function renderFoundPage(host, opts){
    if(!host) return; opts=opts||{};
    if(opts.role==='SALES') return renderFoundInto(host,{role:'SALES',reps:[],card:true});
    return request('/reps').then(function(d){ return renderFoundInto(host,{role:'OWNER',reps:d.reps||[],card:true}); }).catch(function(){ return renderFoundInto(host,{role:'SALES',reps:[],card:true}); });
  }
  function renderKitStock(host){
    clear(host); host.classList.add('sales-crm','section-page-generated'); host.appendChild(make('p','table-count-note','Loading…'));
    request('/kit/stock').then(function(d){ clear(host);
      var card=make('section','card sunset sales-crm-records'); card.setAttribute('data-sunset-record','1'); card.appendChild(make('h3','','Church kit stock')); card.appendChild(make('p','table-count-note','What Churpay holds, against what churches have paid for and are waiting on'));
      var t=make('div','beta-table-host'); card.appendChild(t); host.appendChild(card);
      if(window.BetaTables) BetaTables.renderInto(t,[
        {label:'Item',render:function(i){ return make('strong','',i.label); }},
        {label:'In stock',align:'right',render:function(i){ return String(i.onHand); }},
        {label:'Paid, waiting',align:'right',render:function(i){ return i.waiting?String(i.waiting):'–'; }},
        {label:'Status',status:false,render:function(i){ var low=i.onHand<=i.lowAt; return make('em','stw '+(i.waiting>i.onHand?'late':low?'wait':'ok'),i.waiting>i.onHand?'Order more':low?'Low':'Enough'); }},
        {label:'Actions',render:function(i){ var w=make('div','sales-crm-row-btns'); var r=make('button','btn ghost'); r.type='button'; r.appendChild(icon('package-import')); r.appendChild(document.createTextNode(' Received'));
          r.addEventListener('click',function(){ formPanel({title:'Received · '+i.label,detail:'Stock that arrived from the supplier',mode:'Kit',submitText:'Add to stock',fields:[{key:'quantity',label:'How many',type:'number',required:true,value:'1'},{key:'lowAt',label:'Warn when stock is at or below',type:'number',value:String(i.lowAt)},{key:'note',label:'Note',placeholder:'Supplier invoice 1043'}]})
            .then(function(v){ if(!v) return; return request('/kit/stock/'+i.code,{method:'POST',body:{kind:'RECEIVED',quantity:Number(v.quantity),lowAt:v.lowAt,note:v.note}}).then(function(){ toast('Stock updated'); renderKitStock(host); }); }).catch(function(err){ toast(err.message||'Could not save'); }); });
          var a=make('button','btn ghost'); a.type='button'; a.appendChild(icon('adjustments')); a.appendChild(document.createTextNode(' Count'));
          a.addEventListener('click',function(){ formPanel({title:'Correct the count · '+i.label,detail:'A stock count: add or take away the difference (for example −1 for a broken stand)',mode:'Kit',submitText:'Save',fields:[{key:'quantity',label:'Add (+) or take away (−)',type:'number',required:true},{key:'note',label:'Why',required:true}]})
            .then(function(v){ if(!v) return; return request('/kit/stock/'+i.code,{method:'POST',body:{kind:'ADJUSTED',quantity:Number(v.quantity),note:v.note}}).then(function(){ toast('Stock updated'); renderKitStock(host); }); }).catch(function(err){ toast(err.message||'Could not save'); }); });
          w.appendChild(r); w.appendChild(a); return w; }}
      ], d.items, '', {ariaLabel:'Kit stock', noPaging:true});
      var wc=make('section','card sunset sales-crm-records'); wc.setAttribute('data-sunset-record','1'); wc.appendChild(make('h3','','Paid orders to deliver')); wc.appendChild(make('p','table-count-note','Order from the supplier, then mark delivered (from stock takes it off the count)'));
      var wt=make('div','beta-table-host'); wc.appendChild(wt); host.appendChild(wc);
      if(window.BetaTables) BetaTables.renderInto(wt,[
        {label:'Church',render:function(o){ var x=make('div','sales-crm-cell'); x.appendChild(make('strong','',o.churchName)); x.appendChild(make('span','sales-crm-line muted',o.quantity+' × '+o.label)); return x; }},
        {label:'Paid',render:function(o){ return whenLabel(o.paidAt); }},
        {label:'Status',status:false,render:function(o){ return make('em','stw '+(o.deliveryStatus==='ORDERED'?'new':'wait'),o.deliveryStatus==='ORDERED'?'Ordered':'Not ordered yet'); }},
        {label:'Actions',render:function(o){ var w=make('div','sales-crm-row-btns');
          if(o.deliveryStatus!=='ORDERED'){ var ord=make('button','btn ghost','Ordered'); ord.type='button'; ord.addEventListener('click',function(){ request('/hardware/'+o.id+'/delivery',{method:'POST',body:{status:'ORDERED'}}).then(function(){ toast('Marked ordered'); renderKitStock(host); }).catch(function(err){ toast(err.message||'Could not save'); }); }); w.appendChild(ord); }
          var del=make('button','btn ghost','Delivered'); del.type='button'; del.addEventListener('click',function(){ formPanel({title:'Delivered · '+o.churchName,detail:o.quantity+' × '+o.label,mode:'Kit',submitText:'Mark delivered',fields:[{key:'fromStock',label:'Where it came from',type:'select',value:'supplier',options:[{value:'supplier',label:'Straight from the supplier'},{value:'stock',label:'From Churpay’s stock (takes it off the count)'}]}]})
            .then(function(v){ if(!v) return; return request('/hardware/'+o.id+'/delivery',{method:'POST',body:{status:'DELIVERED',fromStock:v.fromStock==='stock'}}).then(function(){ toast('Delivered'); renderKitStock(host); }); }).catch(function(err){ toast(err.message||'Could not save'); }); }); w.appendChild(del); return w; }}
      ], d.waiting, 'Nothing waiting: every paid order is delivered.', {ariaLabel:'Orders to deliver', noPaging:true});
    }).catch(function(err){ clear(host); host.appendChild(make('p','table-count-note',err.message||'Could not load the stock')); });
  }

  /* the private calendar address: subscribe once and every next step with a date shows in the phone's calendar */
  function calendarCard(host, me, onChange){
    clear(host); var url=me&&me.calendarUrl; if(!url) return;
    var card=cardEl('Calendar','Every next step that has a date shows in your own calendar, with a reminder 30 minutes before'); var rows=make('div','rows');
    var sub=make('a','sales-crm-text-action','Subscribe'); sub.href=url.replace(/^https?:/,'webcal:');
    rows.appendChild(illoRow('ob-cal','On this phone or Mac','Opens your calendar app and adds “Churpay sales”',sub));
    var copy=make('button','sales-crm-text-action','Copy address'); copy.type='button'; copy.addEventListener('click',function(){ copyText(url,'Calendar address copied'); });
    rows.appendChild(illoRow('ob-laptop','Google Calendar or Outlook','Other calendars › From URL, then paste the address',copy));
    var fresh=make('button','sales-crm-text-action','New address'); fresh.type='button'; fresh.addEventListener('click',function(){ formPanel({title:'New calendar address',detail:'The old address stops working at once. Calendars that use it must be subscribed again.',mode:'Calendar',danger:true,submitText:'Make a new address',fields:[]}).then(function(v){ if(!v) return; return request('/me/calendar/reset',{method:'POST',body:{}}).then(function(d){ me.calendarUrl=d.calendarUrl; toast('New calendar address made'); calendarCard(host,me,onChange); if(onChange) onChange(me); }); }).catch(function(err){ toast(err.message||'Could not make a new address'); }); });
    rows.appendChild(illoRow('ob-cert','Keep it private','Anyone with the address can read your next steps. Shared it by mistake? Make a new one.',fresh));
    card.appendChild(rows); host.appendChild(card);
  }

  function leadFields(lead, state){
    lead=lead||{};
    var fields=[
      {type:'section',label:'The church'},
      {key:'churchName',label:'Church name',required:true,value:lead.churchName,placeholder:'Rhema Tembisa',wide:true},
      {key:'link',label:'Facebook page or website',type:'url',value:lead.link||'',placeholder:'facebook.com/GraceFamilyChurch',wide:true,autocomplete:'off'},
      {key:'area',label:'Area',value:lead.area,placeholder:'Tembisa'},
      {key:'town',label:'Town or suburb',value:lead.town||'',placeholder:'Tembisa',help:'Visits and reports group churches by this. Read from the area when left empty.'},
      // the region a rep services (founder 2026-10-17): read from the town and area, corrected here
      {key:'city',label:'City',value:lead.city||'',placeholder:'Ekurhuleni',help:'The metro or main town. Read from the town and area when left empty.'},
      {key:'province',label:'Province',type:'select',value:lead.province||'',options:[{value:'',label:'Read from the address'}].concat(PROVINCES.map(function(p){ return {value:p,label:p}; }))},
      {key:'sizeBand',label:'Size',type:'select',options:options(SIZES),value:lead.sizeBand||''},
      {type:'section',label:'Who you speak to'},
      {key:'contactName',label:'Name',value:lead.contactName,placeholder:'Pastor N. Mahlangu',autocomplete:'off'},
      {key:'contactRole',label:'Role',value:lead.contactRole,placeholder:'Senior pastor'},
      {key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',value:lead.phone,placeholder:'082 123 4567',autocomplete:'off'},
      {key:'email',label:'Email',type:'email',value:lead.email,autocomplete:'off',help:'The same email or phone they sign up with is how this lead follows them into onboarding.'},
      {type:'section',label:'The opportunity'},
      {key:'source',label:'Where it came from',type:'select',options:options(SOURCES),value:lead.source||'REFERRAL'},
      {key:'sourceDetail',label:'Detail',value:lead.sourceDetail,placeholder:'Referred by Grace Family'},
      {key:'interest',label:'Plan interest',type:'select',options:options(INTERESTS),value:lead.interest||'UNSURE'},
      // asked on the first call (founder 2026-10-25)
      {key:'currentSystem',label:'What they use now',value:lead.currentSystem||'',placeholder:'Nothing yet, paper or Excel, or the app they use'},
      {key:'decisionMaker',label:'Who decides',value:lead.decisionMaker||'',placeholder:'Senior pastor, the board, the treasurer'},
      {key:'nextStep',label:'Next step',value:lead.nextStep,placeholder:'Call to book a demo'},
      {key:'nextStepAt',label:'When',type:'datetime-local',value:toLocalInput(lead.nextStepAt)},
      // the calendar keeps driving time between visits (founder 2026-10-22): the usual 30 minutes, or what the rep knows
      {key:'driveMinutes',label:'Driving time to this church',type:'number',inputmode:'numeric',value:lead.driveMinutes==null?'':lead.driveMinutes,placeholder:'30',help:'Minutes. Empty means the usual: 30 minutes, an hour across the city.'}
    ];
    if(state.role==='OWNER'){
      fields.push({key:'ownerEmail',label:'Rep',type:'select',value:lead.id?(lead.ownerEmail||''):state.me.email,
        options:[{value:'',label:'Nobody yet'}].concat(state.reps.filter(function(r){ return r.active||r.email===lead.ownerEmail; }).map(function(r){ return {value:r.email,label:r.fullName}; }))});
    }
    if(!lead.id) fields.push({key:'note',label:'First note',type:'textarea',wide:true,placeholder:'How you met, what they use today, who decides'});
    return fields;
  }
  /* A church's Facebook Intro, copied and pasted (founder 2026-10-16): the phone, email and address in it. Facebook
     does not let Churpay read the page itself, so the rep copies the Intro (or the whole About page) and pastes. */
  function readFacebookIntro(textIn){
    var t=String(textIn||'').replace(/\r/g,''); var out={};
    var ph=t.match(/(?:\+?27|\b0)[ \t-]?\(?[1-8]\d\)?(?:[ \t-]?\d){7}\b/); // on one line only: a postcode above a number is not part of it
    if(ph){ var d=ph[0].replace(/\D/g,''); if(/^27/.test(d)) d='0'+d.slice(2); if(d.length===10) out.phone=d.slice(0,3)+' '+d.slice(3,6)+' '+d.slice(6); }
    var em=t.match(/[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/i); if(em) out.email=em[0].toLowerCase();
    var lines=t.split('\n').map(function(l){ return l.replace(/\s+/g,' ').trim(); }).filter(Boolean);
    var PHONE=/(?:\+?27|\b0)[ \t-]?\(?[1-8]\d\)?(?:[ \t-]?\d){7}\b/;
    // an address line: never the phone, email or a web address; it names South Africa, a street word, or ends in a postcode after a comma
    var addr=lines.filter(function(l){ return !PHONE.test(l)&&!/@|https?:|www\./i.test(l)&&(/south africa/i.test(l)||/\b(street|st|road|rd|avenue|ave|drive|dr|crescent|lane|close|extension|ext|section|zone|village|township)\b/i.test(l)||(/,/.test(l)&&/\b\d{4}\s*$/.test(l))); })[0];
    if(addr) out.area=addr.replace(/,?\s*south africa\b/i,'').replace(/,?\s*\b\d{4}\s*$/,'').replace(/^address:?\s*/i,'').replace(/,\s*$/,'').slice(0,120);
    var site=lines.map(function(l){ return (l.match(/(?:https?:\/\/)?(?:www\.)?[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:co\.za|org\.za|org|com|church|africa|net)(?:\/\S*)?/i)||[])[0]; }).filter(function(x){ return x&&!/facebook|instagram|youtube|tiktok|whatsapp|wa\.me|gmail|yahoo|outlook/i.test(x)&&x.indexOf('@')<0; })[0];
    if(site) out.website=site;
    return out;
  }
  function leadPayload(values){ var out={}; Object.keys(values).forEach(function(k){ out[k]=values[k]; }); if('nextStepAt' in out) out.nextStepAt=fromLocalInput(out.nextStepAt); return out; }

  function mount(host, opts){
    opts=opts||{};
    var state={role:'',me:{},reps:[],view:'week',search:'',owner:'',province:'',city:'',counts:{},leads:[],loading:false};
    clear(host); host.classList.add('sales-crm','section-page-generated');
    var tabs=make('div','page-pills sales-crm-views'); tabs.setAttribute('role','tablist'); tabs.setAttribute('aria-label','Pipeline');
    var card=make('section','card sales-crm-card'); card.setAttribute('data-sunset-record','1');
    // the portal's record-page anatomy: a page head on the page, then white blocks for the filters and the table
    var head=make('div','page-head'); var headText=make('div');
    headText.appendChild(make('h3','','Demo bookings and leads')); var sub=make('p','','From the website, the app store and referrals'); headText.appendChild(sub);
    var headActions=make('div','page-head-actions');
    var teamBtn=make('button','btn ghost'); teamBtn.type='button'; teamBtn.setAttribute('data-crm','team'); teamBtn.appendChild(icon('users')); teamBtn.appendChild(document.createTextNode(' Sales team')); teamBtn.hidden=true;
    // churches with nothing planned get first steps, and a day of visits is booked by area (founder 2026-10-08)
    var planBtn=make('button','btn primary'); planBtn.type='button'; planBtn.setAttribute('data-crm','plan'); planBtn.hidden=true;
    // today's calls one after another (founder 2026-10-12: 86 churches had never been called)
    var callBtn=make('button','btn ghost'); callBtn.type='button'; callBtn.setAttribute('data-crm','calls'); callBtn.appendChild(icon('phone-call')); callBtn.appendChild(document.createTextNode(' Call list'));
    var visitsBtn=make('button','btn ghost'); visitsBtn.type='button'; visitsBtn.setAttribute('data-crm','visits'); visitsBtn.appendChild(icon('route')); visitsBtn.appendChild(document.createTextNode(' Plan visits'));
    var assignBtn=make('button','btn ghost'); assignBtn.type='button'; assignBtn.setAttribute('data-crm','assign'); assignBtn.appendChild(icon('user-check')); assignBtn.appendChild(document.createTextNode(' Assign leads')); assignBtn.hidden=true;
    var waitingBtn=make('button','btn ghost sales-crm-waiting'); waitingBtn.type='button'; waitingBtn.hidden=true;
    var outboxItems=[];
    outboxListeners.push(function(items){ outboxItems=items; var bad=items.filter(function(i){ return i.failed; }).length, wait=items.length-bad; waitingBtn.hidden=!items.length; clear(waitingBtn); waitingBtn.appendChild(icon(bad?'alert-triangle':'cloud-upload')); waitingBtn.appendChild(document.createTextNode(' '+(bad?bad+' need'+(bad===1?'s':'')+' attention'+(wait?' · '+wait+' waiting':''):wait+' waiting to send'))); });
    waitingBtn.addEventListener('click',function(){
      var bad=outboxItems.filter(function(i){ return i.failed; });
      if(!bad.length){ if(navigator.onLine===false){ toast('Still no signal. They are safe on this phone.'); return; } flushOutbox().then(function(n){ if(n) load(); }); return; }
      var p=openPanel('Not saved','Churpay refused '+(bad.length===1?'this entry':'these entries')+'. Read why, then try again or let it go.','Outbox'); var rows=make('div','rows');
      bad.forEach(function(item){ var row=make('div','sales-crm-outbox-row'); row.appendChild(make('strong','',item.label||'An entry')); row.appendChild(make('div','sales-crm-fine',item.failed+(item.body&&item.body.note?' · “'+String(item.body.note).slice(0,140)+'”':'')));
        var acts=make('div','sales-crm-quick'); var again=make('button','btn','Try again'); again.type='button'; var drop=make('button','btn','Let it go'); drop.type='button';
        again.addEventListener('click',function(){ delete item.failed; if(item.path==='/leads'&&item.body) item.body.force=true; outboxPut(item).then(function(){ p.close(); return flushOutbox(); }).then(function(n){ if(n) load(); }); });
        drop.addEventListener('click',function(){ outboxRemove(item.id).then(function(){ row.remove(); if(!rows.children.length) p.close(); }); });
        acts.appendChild(again); acts.appendChild(drop); row.appendChild(acts); rows.appendChild(row); });
      p.shell.appendChild(rows); if(p.focus) p.focus();
    });
    var ratingsBtn=make('button','btn ghost'); ratingsBtn.type='button'; ratingsBtn.setAttribute('data-crm','ratings'); ratingsBtn.appendChild(icon('star')); ratingsBtn.appendChild(document.createTextNode(' Ask churches for ratings')); ratingsBtn.hidden=true;
    var notifBtn=make('button','btn ghost sales-crm-notif-btn'); notifBtn.type='button'; notifBtn.setAttribute('data-crm','notifications'); notifBtn.appendChild(icon('bell')); notifBtn.appendChild(document.createTextNode(' Notifications')); var notifCount=make('span','sales-crm-notif-count'); notifCount.hidden=true; notifBtn.appendChild(notifCount);
    var activityBtn=make('button','btn ghost'); activityBtn.type='button'; activityBtn.setAttribute('data-crm','activity'); activityBtn.appendChild(icon('list-check')); activityBtn.appendChild(document.createTextNode(' Team activity')); activityBtn.hidden=true;
    // the standard sales presentation (founder 2026-10-11 'can you add it in my portal'): present it full screen or take the PDF
    var deckBtn=make('button','btn ghost'); deckBtn.type='button'; deckBtn.setAttribute('data-crm','presentation'); deckBtn.appendChild(icon('presentation')); deckBtn.appendChild(document.createTextNode(' Presentation'));
    deckBtn.addEventListener('click',function(){
      var p=openPanel('Sales presentation','The slides a rep shows a church. 21 slides, the same as the PDF.','Presentation');
      var acts=make('div','sales-crm-quick');
      var show=make('a','btn primary'); show.href='/super/docs/sales-presentation.html'; show.target='_blank'; show.rel='noopener'; show.appendChild(icon('presentation')); show.appendChild(document.createTextNode(' Present the slides'));
      var pdf=make('a','btn ghost'); pdf.href='/super/docs/Churpay-sales-presentation.pdf'; pdf.setAttribute('download','Churpay-sales-presentation.pdf'); pdf.appendChild(icon('file-type-pdf')); pdf.appendChild(document.createTextNode(' Download the PDF'));
      acts.appendChild(show); acts.appendChild(pdf); p.shell.appendChild(acts);
      p.shell.appendChild(make('p','sales-crm-fine','The slides open in a new tab. Use the arrow keys or Next to move, and the browser’s full-screen mode in the meeting.'));
      p.focus();
    });
    // card giving with WAPPoint: prices, packages per plan and what to say, in its own button beside Presentation
    // (founder 2026-11-09: 'i couldnt see sales button my crm to see these prices'); opens in a new tab like the slides
    var pricesBtn=make('button','btn ghost'); pricesBtn.type='button'; pricesBtn.setAttribute('data-crm','card-giving-prices'); pricesBtn.appendChild(icon('credit-card')); pricesBtn.appendChild(document.createTextNode(' Card giving prices'));
    pricesBtn.addEventListener('click',openCardGivingTab); // the CRM's own Card giving prices tab, not another page
    var reportBtn=make('button','btn ghost'); reportBtn.type='button'; reportBtn.setAttribute('data-crm','report'); reportBtn.appendChild(icon('chart-bar')); reportBtn.appendChild(document.createTextNode(' Report'));
    // AI in the CRM (founder 2026-10-19: 'build all'): ask the pipeline in plain words, and the month's coaching report
    var askBtn=make('button','btn ghost'); askBtn.type='button'; askBtn.setAttribute('data-crm','ask'); askBtn.appendChild(icon('sparkles')); askBtn.appendChild(document.createTextNode(' Ask')); askBtn.hidden=true;
    askBtn.addEventListener('click',function(){ openAsk(); });
    var coachBtn=make('button','btn ghost'); coachBtn.type='button'; coachBtn.setAttribute('data-crm','coaching'); coachBtn.appendChild(icon('school')); coachBtn.appendChild(document.createTextNode(' Coaching')); coachBtn.hidden=true;
    coachBtn.addEventListener('click',function(){ openCoaching(); });
    var healthBtn=make('button','btn ghost'); healthBtn.type='button'; healthBtn.setAttribute('data-crm','health'); healthBtn.appendChild(icon('heartbeat')); healthBtn.appendChild(document.createTextNode(' Lead health'));
    healthBtn.addEventListener('click',function(){ openHealth(); });
    var moreBtn=make('button','btn ghost'); moreBtn.type='button'; moreBtn.appendChild(icon('file-spreadsheet')); moreBtn.appendChild(document.createTextNode(' Import / export'));
    // churches found on Facebook (founder 2026-10-16): paste many page links, each becomes a lead named from its page
    // churches by area from Google Maps, and from Facebook once Meta approves (founder 2026-10-16)
    var findBtn=make('button','btn ghost'); findBtn.type='button'; findBtn.setAttribute('data-crm','find'); findBtn.appendChild(icon('map-search')); findBtn.appendChild(document.createTextNode(' Find churches'));
    var addBtn=make('button','btn primary'); addBtn.type='button'; addBtn.setAttribute('data-crm','add'); addBtn.appendChild(icon('plus')); addBtn.appendChild(document.createTextNode(' Add lead'));
    headActions.appendChild(planBtn); headActions.appendChild(callBtn); headActions.appendChild(visitsBtn); headActions.appendChild(notifBtn); headActions.appendChild(waitingBtn); headActions.appendChild(activityBtn); headActions.appendChild(teamBtn); headActions.appendChild(assignBtn); headActions.appendChild(ratingsBtn); headActions.appendChild(deckBtn); headActions.appendChild(pricesBtn); headActions.appendChild(reportBtn); headActions.appendChild(healthBtn); headActions.appendChild(askBtn); headActions.appendChild(coachBtn); headActions.appendChild(moreBtn); headActions.appendChild(findBtn); headActions.appendChild(addBtn); head.appendChild(headText); head.appendChild(headActions);
    var tools=make('div','beta-tools inline-action-card'); tools.setAttribute('aria-label','Lead filters');
    var searchField=make('label','field field-wide'); searchField.appendChild(make('span','','Search')); var searchInput=make('input'); searchInput.type='search'; searchInput.placeholder='Church, contact, area or phone'; searchField.appendChild(searchInput);
    var ownerField=make('label','field'); ownerField.appendChild(make('span','','Rep')); var ownerSelect=make('select'); ownerField.appendChild(ownerSelect); ownerField.hidden=true;
    // province and city (founder 2026-10-17: 'filter churches in crm with city and provinces'): the choices are the ones
    // among the leads, with how many each has
    var provinceField=make('label','field'); provinceField.appendChild(make('span','','Province')); var provinceSelect=make('select'); provinceField.appendChild(provinceSelect);
    var cityField=make('label','field'); cityField.appendChild(make('span','','City')); var citySelect=make('select'); cityField.appendChild(citySelect);
    tools.appendChild(searchField); tools.appendChild(ownerField); tools.appendChild(provinceField); tools.appendChild(cityField);
    var meta=make('p','table-count-note','Loading leads'); var tableHost=make('div','beta-table-host'); tableHost.id=(host.id||'salesCrm')+'Table';
    // the white block the table lives in; flagged so the page's normaliser leaves it alone
    var records=make('section','card sunset sales-crm-records'); records.setAttribute('data-sunset-record','1');
    records.appendChild(tabs); records.appendChild(tableHost); records.appendChild(meta);
    var scoreHost=make('div','sales-crm-score sunset-overview'); scoreHost.hidden=true;
    card.appendChild(head); card.appendChild(scoreHost); card.appendChild(tools); card.appendChild(records);
    host.appendChild(card);

    // New look (reps' and CRM demos, founder 2026-11-11 "copy the demos"): the view pills sit in the page's header
    // card, under its page pills; Add a church goes on the header's right; the other tools wait behind More tools; on
    // a page with no page pills (the reps' portal) the header names the open view.
    clear(addBtn); addBtn.appendChild(document.createTextNode('Add a church'));
    var toolsBtn=make('button','btn ghost crm-more'); toolsBtn.type='button'; toolsBtn.textContent='More tools';
    toolsBtn.addEventListener('click',function(){ var open=card.classList.toggle('tools-open'); toolsBtn.textContent=open?'Fewer tools':'More tools'; });
    headActions.insertBefore(toolsBtn, addBtn);
    tabs.classList.add('crm-views-bar');
    var heroSeen=null;
    function dock(){
      var panel=host.closest('.panel'); if(!panel||!host.isConnected) return;
      var hero=panel.querySelector(':scope > .greet.sun'); var anchor=panel.querySelector(':scope > .section-tabs')||hero; if(!anchor) return;
      var nx=anchor.nextElementSibling; if(nx&&nx!==tabs&&nx.classList.contains('page-pills')&&!nx.classList.contains('crm-views-bar')) anchor=nx;
      // the owner portal hides a sub-page by its class (.section-page without .active), not by hidden: the views row
      // belongs to Pipeline only (founder 2026-11-11: 'why on crm subtabs appear on every tab')
      var page=host.closest('.section-page');
      var visible=!(host.hidden||host.style.display==='none'||(host.parentElement&&host.parentElement.hidden))&&(!page||page.classList.contains('active'));
      if(anchor.nextElementSibling!==tabs) anchor.parentNode.insertBefore(tabs, anchor.nextSibling);
      tabs.hidden=!visible;
      var hd=hero&&hero.querySelector('.page-hd');
      // Notifications stays in sight next to Add a church (founder 2026-11-11: 'i dont see notifications on crm')
      // CRM Overview carries them too, as the owner demo (founder 2026-11-11: 'yes fix all')
      var crmOverview=panel.querySelector(':scope > .section-page.active[data-page="overview"]');
      if(hd&&(visible||crmOverview)){ if(notifBtn.parentNode!==hd||notifBtn.nextSibling!==addBtn) hd.appendChild(notifBtn); if(addBtn.parentNode!==hd||hd.lastChild!==addBtn) hd.appendChild(addBtn); }
      else { if(notifBtn.parentNode!==headActions) headActions.insertBefore(notifBtn, headActions.firstChild); if(addBtn.parentNode!==headActions) headActions.appendChild(addBtn); }
      if(hd&&visible&&!panel.querySelector(':scope > .section-tabs')){ var on=tabs.querySelector('.page-pill.on'); var h1=hd.querySelector('h1'); var word=on?on.textContent.replace(/\s*\d+\s*$/,'').trim():''; if(h1&&word&&h1.textContent!==word) h1.textContent=word; }
      if(hero&&hero!==heroSeen&&window.MutationObserver){ heroSeen=hero; new MutationObserver(function(){ window.setTimeout(dock,0); }).observe(hero,{childList:true}); }
    }
    if(window.MutationObserver){ var dockMo=new MutationObserver(function(){ window.setTimeout(dock,0); }); dockMo.observe(host,{attributes:true,attributeFilter:['hidden','style']}); var dockPanel=host.closest('.panel'); if(dockPanel) dockMo.observe(dockPanel,{childList:true,attributes:true,attributeFilter:['class','hidden','style']}); var dockPage=host.closest('.section-page'); if(dockPage) dockMo.observe(dockPage,{attributes:true,attributeFilter:['class']}); }
    document.addEventListener('click',function(){ window.setTimeout(dock,120); });
    window.setTimeout(dock,0);

    // The pipeline as a diary (founder 2026-10-05, option A + C): leads grouped Overdue / Today / Tomorrow / later,
    // the time on the left, and Call, WhatsApp and Done on every row so a rep works the list without opening each lead.
    var agendaPage={key:'',index:0}, AGENDA_SIZES=[10,20,50,100];
    function agendaSize(){ try{ var v=Number(localStorage.getItem('churpay.crm.pageSize')); if(AGENDA_SIZES.indexOf(v)>=0) return v; }catch(_e){} return 10; }
    function line(text, cls){ var e=make('span','sales-crm-line'+(cls?' '+cls:''),text||''); e.title=text||''; return e; }
    function closed(l){ return l.stage==='WON'||l.stage==='LOST'; }
    function groupOf(l){
      if(closed(l)) return l.stage==='WON'?['won','Won']:['lost','Lost'];
      if(!l.nextStepAt) return ['none','No date set'];
      var d=new Date(l.nextStepAt), now=new Date(), k=dayKey(d);
      if(d<now) return ['late','Overdue'];
      if(k===dayKey(now)) return ['today','Today'];
      if(k===dayKey(new Date(Date.now()+864e5))) return ['tomorrow','Tomorrow · '+d.toLocaleDateString('en-ZA',{timeZone:ZONE,weekday:'short',day:'numeric',month:'short'})];
      if(d-now<7*864e5) return ['week','Later this week'];
      return ['later','Later'];
    }
    var GROUP_ORDER=['late','today','tomorrow','week','later','none','won','lost'];
    // the time big, the day small under it (left out under Today and Tomorrow, where the heading says it)
    function timeNode(l, g){
      var e=make('span','sales-crm-time'), at=closed(l)?l.lastActivityAt:l.nextStepAt;
      if(!at){ e.appendChild(make('b','','–')); return e; }
      var w=whenLabel(at), m=/^(.*) (\d\d:\d\d)$/.exec(w)||[w,w,''];
      if(closed(l)){ e.appendChild(make('b','',m[1])); return e; }
      if(g==='late'||g==='today'){ e.classList.add('is-now'); e.appendChild(make('b','',g==='late'?'Overdue':'Today')); e.appendChild(make('small','',(g==='late'?m[1]+' ':'')+(m[2]||''))); return e; }
      e.appendChild(make('b','',m[2]||m[1])); if(g!=='tomorrow'&&m[2]) e.appendChild(make('small','',m[1])); else if(g==='tomorrow') e.appendChild(make('small','','Tomorrow'));
      return e;
    }
    function rowButtons(l){
      var b=make('div','sales-crm-row-btns');
      if(l.phone){ var c=make('a','btn ghost sales-crm-ic'); c.href='tel:'+String(l.phone).replace(/[^\d+]/g,''); c.setAttribute('aria-label','Call '+(l.contactName||l.churchName)); c.title='Call '+l.phone; c.appendChild(icon('phone')); c.appendChild(make('span','sales-crm-ic-label','Call')); b.appendChild(c); }
      if(waLink(l.phone)){ var w=make('button','btn ghost sales-crm-ic'); w.type='button'; w.setAttribute('aria-label','WhatsApp '+(l.contactName||l.churchName)); w.title='WhatsApp'; w.appendChild(icon('brand-whatsapp')); w.appendChild(make('span','sales-crm-ic-label','WhatsApp'));
        w.addEventListener('click',function(){ openMessagePicker(state,l,'WHATSAPP',function(note){ openLead(l.id,{log:['WHATSAPP','REACHED','WhatsApp sent',note]}); }); }); b.appendChild(w); }
      if(!closed(l)){ var d=make('button','btn ghost sales-crm-done-row'); d.type='button'; d.appendChild(icon('check')); d.appendChild(document.createTextNode(' Done')); d.addEventListener('click',function(){ markDone(l); }); b.appendChild(d); }
      return b;
    }
    // Done on a row: pick what happened (the planned step first), then the usual log form over the lead
    function markDone(l){
      var planned=doneActionFor(l.nextStep);
      var list=(planned?[planned]:[]).concat(doneList().filter(function(a){ return a!==planned; }));
      // each thing that can have happened is its own button (founder 2026-11-16: a call that rang out was logged as
      // "called · answered" with the note "No answer", because the list opened on Called and No answer was hidden in
      // it). A call's three endings stand first, side by side: Answered, No answer, Left voicemail.
      var p=openPanel('What was done?',l.churchName+(l.nextStep?' · planned: '+l.nextStep:''),''); p.focus();
      var card=make('section','card'); var acts=make('div','fin-actions lock-actions sales-crm-done-choices'); card.appendChild(acts); p.shell.appendChild(card);
      var CALL_ENDS=[DONE_ACTIONS[0],DONE_ACTIONS[1],DONE_ACTIONS[8]];
      var order=CALL_ENDS.concat(list.filter(function(a){ return CALL_ENDS.indexOf(a)<0; }));
      order.forEach(function(a){
        var b=make('button','btn '+(a===planned?'primary':'ghost'),a===DONE_ACTIONS[0]?'Answered':a[2]); b.type='button';
        b.addEventListener('click',function(){ p.close(null); openLead(l.id,{log:[a[0],a[1],a[2]]}); }); acts.appendChild(b); });
    }
    // reps' and CRM demos: the pipeline as a table — Church, Stage, Next step, When — with Call, WhatsApp and Done kept
    // on every row (founder 2026-11-11: "Yes, the table"; what works must keep working)
    var STAGE_WORD={NEW:'New',CONTACTED:'Contacted',DEMO:'Demo',ONBOARDING:'Signing up',TRIAL:'On trial',WON:'Paying',LOST:'Lost'};
    function agendaRow(l, g){
      var r=make('div','sales-crm-agenda-row'+(g==='late'?' is-late':''));
      var who=make('div','sales-crm-cell crm-c-church'); var b=make('button','sales-crm-open'); b.type='button'; b.setAttribute('data-lead-id',l.id);
      // the name shortens and its tags (New, Hot · 74, Promising, Cooling) always show (founder 2026-10-19)
      var nm=make('span','sales-crm-line strong sales-crm-name'); nm.title=l.churchName||''; nm.appendChild(make('span','sales-crm-name-text',l.churchName||''));
      // how promising it is (founder 2026-10-08): Hot from 70, Warm from 40; the number shows on the tag (phones have no hover)
      if(l.score!=null&&l.score>=40){ var sc=make('em','sales-crm-score '+(l.score>=70?'hot':'warm'),(l.score>=70?'Hot':'Warm')+' · '+l.score); sc.title='Score '+l.score+' of 100: stage, church size, how they came in, whether they answered lately'+(l.promisingAt?', marked promising':''); nm.appendChild(sc); }
      if(l.promisingAt&&!closed(l)){ var pm=make('em','sales-crm-score promising','Promising'); pm.title='Marked promising'+(l.promisingBy?' by '+markerName(l):'')+' '+whenLabel(l.promisingAt); nm.appendChild(pm); }
      if(l.cooling){ var co=make('em','sales-crm-score cooling','Cooling'); co.title='Moved the demo '+l.postponedCount+' times'; nm.appendChild(co); }
      b.appendChild(nm); who.appendChild(b);
      var place=l.town||l.area; if(l.city&&String(place||'').toLowerCase()!==String(l.city).toLowerCase()) place=(place?place+', ':'')+l.city;
      var sub=[l.contactName,place].filter(Boolean).join(' · '); if(sub) who.appendChild(line(sub,'muted'));
      r.appendChild(who);
      var stage=make('div','sales-crm-cell crm-c-stage'); stage.appendChild(line(STAGE_WORD[l.stage]||l.stage||'')); r.appendChild(stage);
      var step=make('div','sales-crm-cell crm-c-step'); step.appendChild(line(closed(l)?(l.stage==='LOST'?(l.lostReason||'Lost'):'On Churpay'):(l.nextStep||'Nothing planned')));
      if(state.role==='OWNER'&&repCount>1) step.appendChild(line(l.ownerName||'No rep','muted'));
      r.appendChild(step);
      r.appendChild(timeNode(l,g));
      r.appendChild(rowButtons(l));
      return r;
    }
    var repCount=0;
    function renderAgenda(){
      clear(tableHost);
      var reps={}; state.leads.forEach(function(l){ reps[l.ownerEmail||'-']=1; }); repCount=Object.keys(reps).length;
      if(!state.leads.length){ tableHost.appendChild(emptyNode()); return; }
      var groups={};
      // Promising (founder 2026-10-19): grouped by how promising, most promising first, as the server sent them
      var byScore=state.view==='promising'&&!state.search;
      var groupFor=byScore?function(l){ return l.score>=70?['hot','Hot · 70 and up']:l.score>=40?['warm','Warm · 40 to 69']:['marked','Marked by a rep']; }:groupOf;
      state.leads.forEach(function(l){ var g=groupFor(l); (groups[g[0]]=groups[g[0]]||{label:g[1],rows:[]}).rows.push(l); });
      // ten a page across the whole list, the day headings repeated where a page starts mid-day (founder: "show only 10")
      var flat=[];
      (byScore?['hot','warm','marked']:GROUP_ORDER).forEach(function(key){ var grp=groups[key]; if(!grp) return;
        if(!byScore) grp.rows.sort(function(a,b){ var x=a.nextStepAt?Date.parse(a.nextStepAt):Infinity, y=b.nextStepAt?Date.parse(b.nextStepAt):Infinity; if(key==='won'||key==='lost'){ x=-Date.parse(a.lastActivityAt||0); y=-Date.parse(b.lastActivityAt||0); } return x-y; });
        grp.rows.forEach(function(l){ flat.push([key,l]); }); });
      var pageKey=state.view+'|'+state.search+'|'+state.owner+'|'+(state.province||'')+'|'+(state.city||''); if(agendaPage.key!==pageKey) agendaPage={key:pageKey,index:0};
      var size=agendaSize(), pages=Math.max(1,Math.ceil(flat.length/size)); agendaPage.index=Math.min(agendaPage.index,pages-1);
      var from=agendaPage.index*size, slice=flat.slice(from,from+size);
      var wrap=make('div','sales-crm-agenda'); wrap.setAttribute('aria-label','Leads'); var last='';
      var colHead=make('div','sales-crm-agenda-head'); ['Church','Stage','Next step','When',''].forEach(function(t){ colHead.appendChild(make('span','',t)); }); wrap.appendChild(colHead);
      slice.forEach(function(item){ var key=item[0];
        if(byScore&&key!==last){ var head=make('div','sales-crm-group'); head.appendChild(make('span','',groups[key].label)); head.appendChild(make('b','',String(groups[key].rows.length))); wrap.appendChild(head); }
        last=key;
        wrap.appendChild(agendaRow(item[1],key)); });
      if(flat.length>10){
        var foot=make('div','beta-table-foot sales-crm-pager');
        foot.appendChild(make('span','','Showing '+(from+1)+'–'+Math.min(flat.length,from+size)+' of '+flat.length));
        // rows a page, remembered on this device (founder: "option to show more and stick to selected number")
        var sizeLabel=make('label','beta-table-size'); sizeLabel.appendChild(make('span','','Rows')); var sel=document.createElement('select');
        AGENDA_SIZES.forEach(function(n){ var o=document.createElement('option'); o.value=String(n); o.textContent=String(n); if(n===size) o.selected=true; sel.appendChild(o); });
        sel.addEventListener('change',function(){ try{ localStorage.setItem('churpay.crm.pageSize',sel.value); }catch(_e){} agendaPage.index=0; renderAgenda(); });
        sizeLabel.appendChild(sel); foot.appendChild(sizeLabel);
        var prev=make('button','btn ghost','Previous'); prev.type='button'; prev.disabled=agendaPage.index<=0;
        var next=make('button','btn ghost','Next'); next.type='button'; next.disabled=agendaPage.index>=pages-1;
        prev.addEventListener('click',function(){ agendaPage.index--; renderAgenda(); tableHost.scrollIntoView({block:'start',behavior:'smooth'}); });
        next.addEventListener('click',function(){ agendaPage.index++; renderAgenda(); tableHost.scrollIntoView({block:'start',behavior:'smooth'}); });
        foot.appendChild(prev); foot.appendChild(next); wrap.appendChild(foot);
      }
      tableHost.appendChild(wrap);
    }
    function emptyNode(){
      var w=make('div','beta-table-empty'); w.appendChild(icon('inbox')); var t=make('div');
      t.appendChild(make('b','',state.search?'No lead matches that search':'Nothing in this list'));
      t.appendChild(make('span','',state.search?'Try the church name, the area or a phone number.':(state.view==='week'?'Add the churches you are speaking to and they will show here when a step is due.':state.view==='promising'?'Churches show here when they score 40 or more (stage, size, how they came in, answering lately), or when a rep marks one promising.':'Leads move here as they progress.')));
      w.appendChild(t); return w;
    }
    var EXTRA=function(){ return [['found','Found'],['churches',state.role==='OWNER'?'Churches':'My churches'],['accounts','Denominations'],['ideas','Ideas']]; };
    function special(){ return (state.view==='found'||state.view==='churches'||state.view==='accounts'||state.view==='calendar'||state.view==='ideas')&&!state.search; }
    function renderTabs(){
      clear(tabs);
      VIEWS.forEach(function(v){ var s=make('button','page-pill'+(state.view===v[0]&&!state.search?' on':'')); s.type='button'; s.setAttribute('role','tab'); s.setAttribute('aria-selected',state.view===v[0]?'true':'false'); s.setAttribute('data-view',v[0]); s.appendChild(document.createTextNode(v[1])); s.appendChild(make('b','',state.counts[v[0]]||0)); tabs.appendChild(s);
        // the calendar sits next to This week and Booked (founder 2026-10-22)
        if(v[0]==='booked'){ var c=make('button','page-pill'+(state.view==='calendar'&&!state.search?' on':'')); c.type='button'; c.setAttribute('role','tab'); c.setAttribute('aria-selected',state.view==='calendar'?'true':'false'); c.setAttribute('data-view','calendar'); c.appendChild(icon('calendar-week')); c.appendChild(document.createTextNode(' Calendar')); tabs.appendChild(c); } });
      EXTRA().forEach(function(v){ var s=make('button','page-pill'+(state.view===v[0]&&!state.search?' on':'')); s.type='button'; s.setAttribute('role','tab'); s.setAttribute('aria-selected',state.view===v[0]?'true':'false'); s.setAttribute('data-view',v[0]); s.appendChild(document.createTextNode(v[1])); if(state.extraCounts&&state.extraCounts[v[0]]!=null) s.appendChild(make('b','',String(state.extraCounts[v[0]]))); tabs.appendChild(s); });
    }
    function renderTable(){
      renderTabs(); if(typeof dock==='function') window.setTimeout(dock,0);
      var n=state.leads.length;
      meta.textContent=state.search ? n+' lead'+(n===1?'':'s')+' match “'+state.search+'”' : (state.role==='OWNER'&&state.counts.unassigned ? state.counts.unassigned+' open lead'+(state.counts.unassigned===1?' has':'s have')+' no rep yet' : n+' lead'+(n===1?'':'s'));
      renderAgenda();
      assignBtn.hidden=!(state.role==='OWNER'&&state.counts.unassigned>0);
      var unplanned=Number(state.counts.unplanned||0); planBtn.hidden=!unplanned; clear(planBtn); planBtn.appendChild(icon('calendar-plus')); planBtn.appendChild(document.createTextNode(' Plan '+unplanned+' church'+(unplanned===1?'':'es')+' with no step'));
      if(opts.onCounts) opts.onCounts(state.counts);
    }
    function loadScore(){
      return request('/scorecard').then(function(d){ renderScore(d); }).catch(function(){ scoreHost.hidden=true; });
    }
    function renderScore(d){
      clear(scoreHost); scoreHost.hidden=false;
      var grid=make('div','sales-crm-score-grid');
      var mine=make('section','card'); var monthName=monthLabel(d.month);
      if(d.me){
        // reps' demo: "YOUR NOVEMBER · 20 DAYS LEFT", the paying churches big, one block each, one line; the work beside it
        var left=daysLeftInMonth(); var toGo=Math.max(0,d.me.payingTarget-d.me.paying);
        mine.className='card crm-target';
        var lm=make('div','crm-target-main');
        lm.appendChild(make('span','hd-label','Your '+monthName+' · '+left+' day'+(left===1?'':'s')+' left'));
        var big=make('div','crm-big'); big.appendChild(make('b','num',String(d.me.paying))); big.appendChild(make('span','','of '+d.me.payingTarget+' paying churches')); lm.appendChild(big);
        lm.appendChild(bricksEl(d.me.paying/Math.max(1,d.me.payingTarget)*100, d.me.payingTarget>0&&d.me.payingTarget<=20?d.me.payingTarget:10));
        lm.appendChild(make('p','fine',toGo?toGo+' to go for the bonus.':'Bonus reached this month.'));
        mine.appendChild(lm);
        var figsEl=make('div','crm-target-figs');
        [['Signups',d.me.signups,d.targets.signups],['Demos booked',d.me.demos,d.targets.demos],['Church visits',d.me.visits,d.targets.visits]].forEach(function(w){ var t=make('div','ov-tile'); t.appendChild(make('span','',w[0])); t.appendChild(make('b','num',String(w[1]))); t.appendChild(make('small','','target '+w[2])); figsEl.appendChild(t); });
        // promises kept on their day this week (founder 2026-11-16)
        if(d.me.promises&&d.me.promises.total){ var pk=make('div','ov-tile'); pk.appendChild(make('span','','Promises kept')); pk.appendChild(make('b','num',String(d.me.promises.kept))); pk.appendChild(make('small','','of '+d.me.promises.total+' this week')); figsEl.appendChild(pk); }
        mine.appendChild(figsEl);
      } else {
        mine.appendChild(make('h3','','Team · '+monthName)); 
        var tw=make('div'); tw.style.overflowX='auto'; var tb=make('table','tbl full'); var th=make('thead'); var hr=make('tr'); [['Rep',''],['Paying','r'],['Signups','r'],['Demos booked','r'],['Visits','r'],['Promises kept','r']].forEach(function(h){ hr.appendChild(make('th',h[1],h[0])); }); th.appendChild(hr); tb.appendChild(th); var bd=make('tbody');
        d.leaderboard.forEach(function(r){ var tr=make('tr'); tr.appendChild(make('td','',r.name)); tr.appendChild(make('td','r',r.paying+' / '+r.payingTarget)); tr.appendChild(make('td','r',r.signups+' / '+d.targets.signups)); tr.appendChild(make('td','r',(r.demos||0)+' / '+d.targets.demos+(r.demosHeld?' · '+r.demosHeld+' held':''))); tr.appendChild(make('td','r',(r.visits||0)+' / '+d.targets.visits)); tr.appendChild(make('td','r',r.promises&&r.promises.total?r.promises.kept+' / '+r.promises.total+(r.promises.missed?' · '+r.promises.missed+' missed':''):'-')); bd.appendChild(tr); });
        if(!d.leaderboard.length){ var er=make('tr'); var ec=make('td','','No reps yet'); ec.colSpan=6; er.appendChild(ec); bd.appendChild(er); }
        tb.appendChild(bd); tw.appendChild(tb); mine.appendChild(tw);
      }
      grid.appendChild(mine);
      if(d.me){
        var lb=make('section','card'); lb.appendChild(make('h3','','Leaderboard')); lb.appendChild(make('div','sub','Paying churches this month'));
        var meRow=d.leaderboard.filter(function(r){ return r.you; })[0];
        if(meRow){ var place=make('div','close-num'); place.appendChild(make('b','num',ordinal(meRow.rank))); place.appendChild(make('span','','of '+d.leaderboard.length+' on the team')); lb.appendChild(place); }
        var rows=make('div','rows'); d.leaderboard.forEach(function(r){ rows.appendChild(illoRow('ob-profile',(r.rank)+'. '+r.name+(r.you?' (you)':''),r.signups+' signup'+(r.signups===1?'':'s'),make('em','stw '+(r.paying>=r.payingTarget?'ok':(r.you?'new':'off')),r.paying+' paying'))); });
        lb.appendChild(rows); grid.appendChild(lb);
      }
      scoreHost.appendChild(grid);
    }
    function churchColumns(){
      var cols=[
        {label:'Church',render:function(h){ var w=make('div'); var b=make('button','sales-crm-open'); b.type='button'; b.setAttribute('data-lead-id',h.leadId); b.appendChild(make('strong','',h.churchName)); w.appendChild(b); w.appendChild(make('p','beta-muted-line',h.members+' member'+(h.members===1?'':'s'))); return w; }},
        {label:'Going live',render:function(h){ return h.done+' of '+h.checklist.length+' done'; }},
        {label:'Online givers · 30 days',align:'right',render:function(h){ return String(h.givers30); }},
        {label:'Last online gift',render:function(h){ return h.lastGiftAt?whenLabel(h.lastGiftAt):'-'; }}
      ];
      if(state.role==='OWNER') cols.push({label:'Rep',render:function(h){ return h.ownerName?String(h.ownerName).split(' ')[0]:'-'; }});
      cols.push({label:'Status',align:'right',status:false,render:function(h){ return statusNode(h.status); }});
      return cols;
    }
    function accountColumns(){
      return [
        {label:'Denomination or network',render:function(a){ var w=make('div'); var b=make('button','sales-crm-open'); b.type='button'; b.setAttribute('data-account-id',a.id); b.appendChild(make('strong','',a.name)); w.appendChild(b); w.appendChild(make('p','beta-muted-line',[a.kind==='NETWORK'?'Network':'Denomination',a.area].filter(Boolean).join(' · '))); return w; }},
        {label:'Contact',render:function(a){ return [a.contactName,a.contactRole].filter(Boolean).join(' · ')||'-'; }},
        {label:'Churches',align:'right',render:function(a){ return a.churches+(a.expectedChurches?' of '+a.expectedChurches:''); }},
        {label:'Won',align:'right',render:function(a){ return String(a.won); }},
        {label:'Signing up',align:'right',render:function(a){ return String(a.signing); }},
        {label:'Open',align:'right',render:function(a){ return String(a.open); }}
      ];
    }
    // how many churches wait in Found, on the tab, whichever view is open
    function foundCount(){ return request('/found?count=1').then(function(d){ state.extraCounts=state.extraCounts||{}; state.extraCounts.found=d.counts.waiting; renderTabs(); }).catch(function(){}); }
    /* ---- the calendar (founder 2026-10-22: "yes build all four", plan CdZ1wmRyQpMNKfy2Fyzi6P): a rep's demos and visits
       as blocks, the driving between stops in person striped, and the calls and messages listed under each day. Day or
       week; a phone opens on the day. A block that sits on another has a red edge. */
    var cal={mode:window.innerWidth<720?'day':'week',day:todayIso(),owner:''};
    function todayIso(){ return new Date().toLocaleDateString('en-CA',{timeZone:ZONE}); }
    function isoAdd(iso,n){ var d=new Date(iso+'T12:00:00Z'); d.setUTCDate(d.getUTCDate()+n); return d.toISOString().slice(0,10); }
    function mondayOf(iso){ var d=new Date(iso+'T12:00:00Z'); var dow=(d.getUTCDay()+6)%7; return isoAdd(iso,-dow); }
    function localIso(iso){ return new Date(iso).toLocaleDateString('en-CA',{timeZone:ZONE}); }
    function localMin(iso){ var t=hourMin(iso).split(':'); return Number(t[0])*60+Number(t[1]); }
    function renderCalendar(){
      renderTabs(); clear(meta); clear(tableHost); tableHost.appendChild(make('p','table-count-note','Loading the calendar'));
      var start=cal.mode==='week'?mondayOf(cal.day):cal.day;
      var qs='?from='+start+'&days='+(cal.mode==='week'?7:1)+(cal.owner?'&owner='+encodeURIComponent(cal.owner):'');
      return request('/calendar'+qs).then(function(d){ cal.owner=d.owner; paintCalendar(d,start); });
    }
    function paintCalendar(d,start){
      clear(tableHost); var wrap=make('div','sales-crm-calview');
      // the bar: back, today, forward, the day or week, Day and Week, and the rep (owner only)
      var bar=make('div','sales-crm-cal-bar');
      var nav=make('div','sales-crm-cal-nav'); var step=cal.mode==='week'?7:1;
      var prev=make('button','sales-crm-cal-arrow'); prev.type='button'; prev.setAttribute('aria-label',cal.mode==='week'?'The week before':'The day before'); prev.appendChild(icon('chevron-left'));
      var next=make('button','sales-crm-cal-arrow'); next.type='button'; next.setAttribute('aria-label',cal.mode==='week'?'The next week':'The next day'); next.appendChild(icon('chevron-right'));
      var today=make('button','sales-crm-text-action','Today'); today.type='button';
      prev.addEventListener('click',function(){ cal.day=isoAdd(cal.mode==='week'?start:cal.day,-step); renderCalendar(); });
      next.addEventListener('click',function(){ cal.day=isoAdd(cal.mode==='week'?start:cal.day,step); renderCalendar(); });
      today.addEventListener('click',function(){ cal.day=todayIso(); renderCalendar(); });
      var label=new Date(start+'T12:00:00Z').toLocaleDateString('en-ZA',cal.mode==='week'?{day:'numeric',month:'long'}:{weekday:'long',day:'numeric',month:'long'});
      nav.appendChild(prev); nav.appendChild(today); nav.appendChild(next); nav.appendChild(make('b','sales-crm-cal-title',cal.mode==='week'?'Week of '+label:label));
      bar.appendChild(nav);
      var right=make('div','sales-crm-cal-right');
      var modes=make('div','sales-crm-cal-modes'); modes.setAttribute('role','group'); modes.setAttribute('aria-label','Day or week');
      [['day','Day'],['week','Week']].forEach(function(m){ var b=make('button','sales-crm-slot'+(cal.mode===m[0]?' on':''),m[1]); b.type='button'; b.setAttribute('aria-pressed',cal.mode===m[0]?'true':'false');
        b.addEventListener('click',function(){ if(cal.mode===m[0]) return; if(m[0]==='day'&&cal.mode==='week'){ var t=todayIso(); cal.day=(t>=start&&t<isoAdd(start,7))?t:start; } cal.mode=m[0]; renderCalendar(); }); modes.appendChild(b); });
      right.appendChild(modes);
      if((d.reps||[]).length){ var who=make('select','sales-crm-cal-rep'); who.setAttribute('aria-label','Whose calendar');
        d.reps.forEach(function(r){ var o=document.createElement('option'); o.value=r.email; o.textContent=r.name+(r.upcoming?' · '+r.upcoming:''); who.appendChild(o); }); who.value=d.owner;
        who.addEventListener('change',function(){ cal.owner=who.value; renderCalendar(); }); right.appendChild(who); }
      bar.appendChild(right); wrap.appendChild(bar);
      // the days: Monday to Friday, and a weekend day only when something is booked on it
      var days=[]; for(var i=0;i<(cal.mode==='week'?7:1);i++) days.push(isoAdd(start,i));
      var events=d.events||[];
      if(cal.mode==='week') days=days.filter(function(day,i){ return i<5||events.some(function(e){ return localIso(e.start)===day; }); });
      var appts=events.filter(function(e){ return e.appointment; }), todos=events.filter(function(e){ return !e.appointment; });
      var clashes=events.filter(function(e){ return e.clash; }).length;
      meta.textContent=appts.length+' demo'+(appts.length===1?'':'s')+' and visit'+(appts.length===1?'':'s')+' · '+todos.length+' call'+(todos.length===1?'':'s')+' and message'+(todos.length===1?'':'s')+(clashes?' · '+clashes+' on top of another booking':'');
      // hours: 08:00 to 18:00, wider when a demo or visit is earlier or later
      var h0=8, h1=18; appts.concat(d.driving||[]).forEach(function(e){ var s=localMin(e.start), en=localMin(e.end); h0=Math.min(h0,Math.floor(s/60)); h1=Math.max(h1,Math.ceil(Math.max(en,s+15)/60)); });
      var PX=56/60, height=(h1-h0)*56;
      var grid=make('div','sales-crm-cal-grid'); grid.style.gridTemplateColumns='52px repeat('+days.length+',minmax('+(cal.mode==='week'?'96px':'0')+',1fr))';
      grid.appendChild(make('div','sales-crm-cal-corner'));
      var t0=todayIso();
      days.forEach(function(day){ var h=make('button','sales-crm-cal-head'+(day===t0?' today':'')); h.type='button'; h.setAttribute('aria-label','Open '+new Date(day+'T12:00:00Z').toLocaleDateString('en-ZA',{weekday:'long',day:'numeric',month:'long'}));
        h.appendChild(document.createTextNode(new Date(day+'T12:00:00Z').toLocaleDateString('en-ZA',{weekday:'short'}))); h.appendChild(make('b','',String(Number(day.slice(8)))));
        if(cal.mode==='week') h.addEventListener('click',function(){ cal.mode='day'; cal.day=day; renderCalendar(); }); else h.disabled=true;
        grid.appendChild(h); });
      var times=make('div','sales-crm-cal-times'); times.style.height=height+'px';
      for(var hr=h0;hr<h1;hr++){ var tl=make('span','',String(hr).padStart(2,'0')+':00'); tl.style.top=((hr-h0)*56)+'px'; times.appendChild(tl); }
      grid.appendChild(times);
      days.forEach(function(day){
        var col=make('div','sales-crm-cal-day'); col.style.height=height+'px';
        (d.driving||[]).filter(function(x){ return localIso(x.start)===day; }).forEach(function(x){
          var b=make('div','sales-crm-cal-drive'+(x.short?' short':'')); b.style.top=((localMin(x.start)-h0*60)*PX)+'px'; b.style.height=Math.max(18,x.minutes*PX)+'px';
          b.appendChild(make('b','',(x.short?'Too little time to drive · ':'Driving · ')+x.minutes+' min')); if(x.minutes*PX>=40) b.appendChild(make('span','',x.from+' → '+x.to)); b.title=x.from+' → '+x.to; col.appendChild(b); });
        // side by side when two sit on one another
        var list=appts.filter(function(e){ return localIso(e.start)===day; }).sort(function(a,b){ return a.start<b.start?-1:1; });
        var lanes=[]; list.forEach(function(e){ var lane=0; while(lanes[lane]&&lanes[lane]>e.start) lane++; lanes[lane]=e.end; e._lane=lane; });
        list.forEach(function(e){
          var n=1+Math.max.apply(null,list.filter(function(o){ return o.start<e.end&&e.start<o.end; }).map(function(o){ return o._lane; })); var b=make('button','sales-crm-cal-ev '+(e.kind==='VISIT'?'visit':'demo')+(e.clash?' clash':'')); b.type='button';
          b.style.top=((localMin(e.start)-h0*60)*PX)+'px'; b.style.height=Math.max(24,e.minutes*PX)+'px';
          if(n>1){ b.style.left='calc('+(e._lane*100/n)+'% + 3px)'; b.style.width='calc('+(100/n)+'% - 6px)'; b.style.right='auto'; }
          b.appendChild(make('b','',(e.kind==='VISIT'?'Visit':'Demo')+' · '+e.churchName));
          b.appendChild(make('span','',[hourMin(e.start)+'–'+hourMin(e.end),e.kind==='DEMO'&&e.online?'Online':(e.town||e.area||'')].filter(Boolean).join(' · ')));
          b.setAttribute('aria-label',(e.kind==='VISIT'?'Visit ':'Demo ')+e.churchName+', '+dayTime(e.start)+(e.clash?', on top of '+e.clashWith.join(' and '):''));
          b.addEventListener('click',function(){ openLead(e.leadId); }); col.appendChild(b); });
        grid.appendChild(col); });
      var gridWrap=make('div','sales-crm-cal-scroll'); gridWrap.appendChild(grid); wrap.appendChild(gridWrap);
      wrap.appendChild(make('p','sales-crm-fine','Demos dark, visits warm, driving striped. A red edge sits on another booking. Tap a block to open the church.'));
      // the to-dos of each day, in time order
      var todoWrap=make('div','sales-crm-cal-todos');
      days.forEach(function(day){
        var list=todos.filter(function(e){ return localIso(e.start)===day; }); if(!list.length) return;
        var c=make('section','sales-crm-cal-todo'); var onTop=list.filter(function(e){ return e.clash; }).length;
        c.appendChild(make('h3','',new Date(day+'T12:00:00Z').toLocaleDateString('en-ZA',{weekday:'long',day:'numeric',month:'short'})+' · '+list.length+' to-do'+(list.length===1?'':'s')));
        if(onTop) c.appendChild(make('p','sales-crm-fine',onTop+' sit'+(onTop===1?'s':'')+' on a demo or a visit. Open one to give it another time.'));
        var rows=make('div','rows'); var limit=cal.mode==='week'?6:999;
        list.forEach(function(e,i){
          // the clash goes on its own line under the step, so a long church name never squeezes the row (founder 2026-10-26)
          var r=illoRow(e.kind==='CALL'?'ob-call':e.kind==='MESSAGE'?'ob-chat':'ob-checklist',hourMin(e.start)+' · '+e.churchName,e.step,null);
          if(e.clash){ var sp=r.querySelector('span'); if(sp) sp.appendChild(make('em','stw late sales-crm-cal-on','On '+(e.clashWith[0]||'a booking'))); }
          r.className='act'; r.setAttribute('role','button'); r.tabIndex=0; if(i>=limit) r.hidden=true;
          r.addEventListener('click',function(){ openLead(e.leadId); }); r.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); openLead(e.leadId); } });
          rows.appendChild(r); });
        c.appendChild(rows);
        if(list.length>limit){ var all=make('button','sales-crm-text-action','Show all '+list.length); all.type='button'; all.addEventListener('click',function(){ Array.prototype.forEach.call(rows.children,function(x){ x.hidden=false; }); all.remove(); }); c.appendChild(all); }
        todoWrap.appendChild(c); });
      if(todoWrap.children.length) wrap.appendChild(todoWrap);
      if(!events.length) wrap.appendChild(make('p','table-count-note',cal.mode==='week'?'Nothing booked this week.':'Nothing booked on this day.'));
      tableHost.appendChild(wrap);
    }
    function renderFound(){
      clear(meta); clear(tableHost);
      return renderFoundInto(tableHost,{role:state.role,reps:state.reps,onCount:function(n){ state.extraCounts=state.extraCounts||{}; state.extraCounts.found=n; renderTabs(); }});
    }
    function loadSpecial(){
      if(state.view==='calendar') return renderCalendar();
      if(state.view==='found') return renderFound();
      if(state.view==='ideas') return renderIdeas();
      if(state.view==='churches') return request('/churches').then(function(d){ state.extraCounts=state.extraCounts||{}; state.extraCounts.churches=d.totals.all; renderTabs();
        var t=d.totals; meta.textContent=t.all?t.all+' church'+(t.all===1?'':'es')+' · '+t.healthy+' healthy · '+t.growing+' growing · '+t.stopped+' stopped giving · '+t.notLive+' not live yet':'Churches you bring in land here once they sign up';
        if(window.BetaTables) BetaTables.renderInto(tableHost, churchColumns(), d.churches, (function(){ var w=make('div','beta-table-empty'); w.appendChild(icon('building-church')); var x=make('div'); x.appendChild(make('b','','No churches yet')); x.appendChild(make('span','','A lead lands here when its church signs up, with its go-live checklist and givers.')); w.appendChild(x); return w; })(), {ariaLabel:'Churches'}); });
      return request('/accounts').then(function(d){ state.accounts=d.accounts||[]; state.extraCounts=state.extraCounts||{}; state.extraCounts.accounts=state.accounts.length; renderTabs();
        clear(meta); var add=make('button','btn ghost'); add.type='button'; add.appendChild(icon('plus')); add.appendChild(document.createTextNode(' Add a denomination or network')); add.addEventListener('click',function(){ editAccount(null); }); meta.appendChild(add);
        if(window.BetaTables) BetaTables.renderInto(tableHost, accountColumns(), state.accounts, (function(){ var w=make('div','beta-table-empty'); w.appendChild(icon('sitemap')); var x=make('div'); x.appendChild(make('b','','No denominations yet')); x.appendChild(make('span','','Add a denomination or network, then put its congregations under it.')); w.appendChild(x); return w; })(), {ariaLabel:'Denominations'}); });
    }
    function accountFields(a){ a=a||{}; return [
      {key:'name',label:'Name',value:a.name||'',required:true,wide:true,placeholder:'Apostolic Faith Mission · Gauteng region'},
      {key:'kind',label:'Kind',type:'select',value:a.kind||'DENOMINATION',options:[{value:'DENOMINATION',label:'Denomination'},{value:'NETWORK',label:'Network or fellowship'}]},
      {key:'expectedChurches',label:'Congregations it could bring',type:'number',value:a.expectedChurches==null?'':a.expectedChurches,inputmode:'numeric'},
      {key:'contactName',label:'Contact (bishop, secretary, office)',value:a.contactName||''},
      {key:'contactRole',label:'Their role',value:a.contactRole||''},
      {key:'phone',label:'Phone',value:a.phone||'',type:'tel'},
      {key:'email',label:'Email',value:a.email||'',type:'email'},
      {key:'area',label:'Area',value:a.area||''},
      {key:'notes',label:'Notes',type:'textarea',value:a.notes||'',wide:true}]; }
    /* ---- pastors' ideas for Churpay (founder 2026-11-04: "sometimes pastors have suggestions … i want them to be able
       to select where they want the improvement on the form"): logged from a church, a demo, or here; the owner marks
       each one Planned, Done or Not for now ---- */
    function ideaFields(lead, inDemo){
      var f=[];
      if(!lead) f.push({key:'churchName',label:'Church',required:true,wide:true,placeholder:'Which church suggested it'});
      f.push({key:inDemo?'ideaArea':'area',label:'Where in Churpay',type:'select',required:!inDemo,wide:true,value:'',options:[{value:'',label:inDemo?'No idea this time':'Choose where'}].concat(options(IDEA_AREAS))});
      f.push({key:inDemo?'ideaText':'idea',label:'Their idea',type:'textarea',required:!inDemo,wide:true,placeholder:'In their words: what they would like Churpay to do, and why'});
      f.push({key:inDemo?'ideaSaidBy':'saidBy',label:'Who said it',value:lead&&lead.contactName||'',placeholder:'Pastor, treasurer, admin'});
      f.push({key:inDemo?'ideaWeight':'weight',label:'How much it matters to them',type:'select',value:'NICE',options:options(IDEA_WEIGHTS)});
      return f;
    }
    function ideaForm(lead, after){
      formPanel({title:'Log an idea for Churpay',detail:lead?lead.churchName+' · what they would like Churpay to do better':'A pastor\u2019s suggestion: it goes to the Ideas list for the team',mode:'Ideas',submitText:'Log it',fields:ideaFields(lead,false)})
        .then(function(v){ if(!v) return; var b={area:v.area,idea:v.idea,saidBy:v.saidBy,weight:v.weight}; if(lead) b.leadId=lead.id; else b.churchName=v.churchName;
          return request('/ideas',{method:'POST',body:b}).then(function(){ toast('Idea logged'); if(after) return after(); }); })
        .catch(function(err){ toast(err.message||'Could not log the idea'); });
    }
    function ideaStatusForm(idea, after){
      formPanel({title:'Where this idea stands',detail:labelOf(IDEA_AREAS,idea.area)+' · '+idea.churchName,mode:'Ideas',submitText:'Save',fields:[{key:'status',label:'Status',type:'select',wide:true,value:idea.status,options:options(IDEA_STATUSES)}]})
        .then(function(v){ if(!v) return; return request('/ideas/'+idea.id,{method:'PATCH',body:{status:v.status}}).then(function(){ toast('Saved'); return after(); }); })
        .catch(function(err){ toast(err.message||'Could not save'); });
    }
    function ideaChip(idea){ return statusNode({tone:IDEA_TONE[idea.status]||'wait',label:labelOf(IDEA_STATUSES,idea.status)}); }
    function renderIdeas(){
      return request('/ideas').then(function(d){
        var all=d.ideas||[]; state.extraCounts=state.extraCounts||{}; state.extraCounts.ideas=all.filter(function(i){ return i.status==='NEW'; }).length||all.length; renderTabs();
        clear(meta); clear(tableHost);
        var add=make('button','btn primary'); add.type='button'; add.appendChild(icon('bulb')); add.appendChild(document.createTextNode(' Log an idea')); add.addEventListener('click',function(){ ideaForm(null,renderIdeas); }); meta.appendChild(add);
        // one pill per part of Churpay that has ideas, busiest first, so the team sees where pastors ask most
        var counts={}; all.forEach(function(i){ counts[i.area]=(counts[i.area]||0)+1; });
        var area=state.ideaArea&&counts[state.ideaArea]?state.ideaArea:'';
        var pills=make('div','page-pills sales-crm-views'); pills.setAttribute('role','tablist'); pills.setAttribute('aria-label','Where in Churpay'); pills.style.marginBottom='12px';
        [['','All']].concat(IDEA_AREAS.filter(function(a){ return counts[a[0]]; }).sort(function(x,y){ return counts[y[0]]-counts[x[0]]; })).forEach(function(a){
          var on=area===a[0]; var b=make('button','page-pill'+(on?' on':'')); b.type='button'; b.setAttribute('role','tab'); b.setAttribute('aria-selected',on?'true':'false');
          b.appendChild(document.createTextNode(a[1])); b.appendChild(make('b','',String(a[0]?counts[a[0]]:all.length)));
          b.addEventListener('click',function(){ if(on) return; state.ideaArea=a[0]; renderIdeas(); }); pills.appendChild(b); });
        if(all.length) tableHost.appendChild(pills);
        var rows=all.filter(function(i){ return !area||i.area===area; });
        var me=String(state.me&&state.me.email||'').toLowerCase();
        var cols=[
          {label:'Idea',render:function(i){ var w=make('div'); w.appendChild(make('strong','',i.idea)); w.appendChild(make('p','beta-muted-line',[labelOf(IDEA_AREAS,i.area),i.weight!=='NICE'?labelOf(IDEA_WEIGHTS,i.weight):''].filter(Boolean).join(' · '))); return w; }},
          {label:'Church',render:function(i){ var w=make('div'); var canOpen=i.leadId&&(state.role==='OWNER'||i.leadOwnerEmail===me);
            if(canOpen){ var b=make('button','sales-crm-open'); b.type='button'; b.setAttribute('data-lead-id',i.leadId); b.appendChild(make('strong','',i.churchName)); w.appendChild(b); } else w.appendChild(make('strong','',i.churchName||'-'));
            if(i.saidBy) w.appendChild(make('p','beta-muted-line',i.saidBy)); return w; }},
          {label:'Logged',render:function(i){ return [String(i.repName||'').split(' ')[0],whenLabel(i.createdAt).replace(/ \d\d:\d\d$/,'')].filter(Boolean).join(' · '); }},
          {label:'Status',render:function(i){ var w=make('span','sales-crm-row-actions'); w.appendChild(ideaChip(i));
            if(state.role==='OWNER'){ var e=make('button','sales-crm-text-action','Change'); e.type='button'; e.addEventListener('click',function(ev){ ev.stopPropagation(); ideaStatusForm(i,renderIdeas); }); w.appendChild(e); }
            return w; }}
        ];
        meta.appendChild(document.createTextNode(' '+(all.length?all.length+' idea'+(all.length===1?'':'s')+' from pastors':'')));
        if(window.BetaTables) BetaTables.renderInto(tableHost.appendChild(make('div')), cols, rows, (function(){ var w=make('div','beta-table-empty'); w.appendChild(icon('bulb')); var x=make('div'); x.appendChild(make('b','','No ideas yet')); x.appendChild(make('span','','When a pastor suggests how Churpay could be better, log it here or on their church, with where in Churpay it is for.')); w.appendChild(x); return w; })(), {ariaLabel:'Ideas'});
      });
    }
    function editAccount(a, after){
      formPanel({title:a?'Edit '+a.name:'Add a denomination or network',detail:'One head office or network, with its congregations as leads underneath.',mode:'Denominations',submitText:a?'Save':'Add',fields:accountFields(a)})
        .then(function(v){ if(!v) return; return request(a?'/accounts/'+a.id:'/accounts',{method:a?'PATCH':'POST',body:v}).then(function(){ toast(a?'Saved':'Added'); if(after) after(); else load(); }); })
        .catch(function(err){ toast(err.message||'Could not save'); });
    }
    function openAccount(id){
      var p=openPanel('Loading…','','Denomination'); p.focus(); var body=make('div','sales-crm-lead-body sunset-overview'); p.shell.appendChild(body);
      function paint(d){
        var a=d.account; clear(body); p.title.textContent=a.name; p.detail.textContent=[a.kind==='NETWORK'?'Network':'Denomination',a.contactName,a.contactRole,a.area].filter(Boolean).join(' · ');
        var k=make('div','kpis two'); [['Churches',a.churches+(a.expectedChurches?' of '+a.expectedChurches:'')],['Won',a.won],['Signing up',a.signing],['Open',a.open]].forEach(function(x){ var c=make('div'); c.appendChild(make('span','',x[0])); c.appendChild(make('b','num',String(x[1]))); k.appendChild(c); }); body.appendChild(k);
        var live=d.health||[]; if(live.length){ var hc=make('div','card'); hc.style.marginTop='12px'; hc.appendChild(make('h3','','Going live')); var giv=live.reduce(function(n,h){ return n+Number(h.givers30||0); },0); hc.appendChild(make('div','sub',live.length+' church'+(live.length===1?'':'es')+' on Churpay · '+giv+' online givers in 30 days'));
          var hr=make('div','rows'); live.forEach(function(h){ hr.appendChild(illoRow('ob-church',h.churchName,h.done+' of '+h.checklist.length+' done · '+h.givers30+' givers',statusNode(h.status))); }); hc.appendChild(hr); body.appendChild(hc); }
        var lc=make('div','card'); lc.style.marginTop='12px'; lc.appendChild(make('h3','','Congregations')); var lr=make('div','rows');
        d.leads.forEach(function(l){ var r=illoRow('ob-church',l.churchName,[labelOf(STAGES,l.stage),l.ownerName?'with '+String(l.ownerName).split(' ')[0]:'no rep yet',l.area].filter(Boolean).join(' · '),statusNode(l.status)); if(l.canOpen){ r.className='act'; r.setAttribute('role','button'); r.tabIndex=0; r.addEventListener('click',function(){ p.close(null); openLead(l.id); }); } lr.appendChild(r); });
        if(!d.leads.length) lr.appendChild(illoRow('ob-church','No congregations yet','Add each church under this account, or put an existing lead here from its sheet'));
        lc.appendChild(lr); body.appendChild(lc);
        var acts=make('div','sales-crm-quick'); acts.style.marginTop='12px';
        var addC=make('button','btn primary'); addC.type='button'; addC.appendChild(icon('plus')); addC.appendChild(document.createTextNode(' Add a congregation')); addC.addEventListener('click',function(){
          formPanel({title:'Add a congregation',detail:'Under '+a.name+'. It is an ordinary lead, owned by whoever works it.',mode:'CRM',submitText:'Add',fields:leadFields(null,state)}).then(function(values){ if(!values) return; var b=leadPayload(values); b.accountId=a.id; b.force=true; return request('/leads',{method:'POST',body:b}).then(function(){ toast('Congregation added'); return refreshA(); }); }).catch(function(err){ toast(err.message||'Could not add'); }); });
        var ed=make('button','btn ghost'); ed.type='button'; ed.appendChild(icon('pencil')); ed.appendChild(document.createTextNode(' Edit')); ed.addEventListener('click',function(){ editAccount(a,refreshA); });
        acts.appendChild(addC); acts.appendChild(ed); body.appendChild(acts);
        if(a.notes){ body.appendChild(make('p','beta-form-help',a.notes)); }
      }
      function refreshA(){ return request('/accounts/'+id).then(paint).catch(function(err){ toast(err.message||'Could not open it'); p.close(null); }); }
      p.onClose=function(){ if(state.view==='accounts') load(); };
      refreshA();
    }
    function load(){
      loadScore();
      if(special()) return loadSpecial().catch(function(err){ meta.textContent="Couldn't load. "+(err.message||''); });
      var qs='?view='+(state.search?'all':state.view); if(state.search) qs+='&search='+encodeURIComponent(state.search); if(state.owner) qs+='&owner='+encodeURIComponent(state.owner);
      if(state.province) qs+='&province='+encodeURIComponent(state.province); if(state.city) qs+='&city='+encodeURIComponent(state.city);
      return request('/leads'+qs).then(function(data){ state.counts=data.counts||{}; state.leads=data.leads||[]; paintRegions(data.regions||[]); renderTable(); foundCount(); })
        .catch(function(err){ meta.textContent="Couldn't load leads. "+(err.message||''); if(err.status===401&&opts.onSignedOut) opts.onSignedOut(); });
    }
    function paintRegions(regions){
      function fill(sel, rows, all, value){ clear(sel); var o=document.createElement('option'); o.value=''; o.textContent=all; sel.appendChild(o);
        rows.forEach(function(r){ var op=document.createElement('option'); op.value=r[0]; op.textContent=r[1]+' ('+r[2]+')'; sel.appendChild(op); }); sel.value=value; if(sel.value!==value) sel.value=''; }
      var byProv={}, byCity={}, noProv=0, noCity=0;
      regions.forEach(function(r){ if(r.province) byProv[r.province]=(byProv[r.province]||0)+r.n; else noProv+=r.n;
        if(!state.province||state.province===(r.province||'none')){ if(r.city) byCity[r.city]=(byCity[r.city]||0)+r.n; else noCity+=r.n; } });
      var provs=PROVINCES.filter(function(p){ return byProv[p]; }).map(function(p){ return [p,p,byProv[p]]; });
      Object.keys(byProv).filter(function(p){ return PROVINCES.indexOf(p)<0; }).forEach(function(p){ provs.push([p,p,byProv[p]]); });
      if(noProv) provs.push(['none','Not set',noProv]);
      var cities=Object.keys(byCity).sort().map(function(c){ return [c,c,byCity[c]]; }); if(noCity) cities.push(['none','Not set',noCity]);
      fill(provinceSelect,provs,'Every province',state.province||''); fill(citySelect,cities,state.province?'Every city in '+(state.province==='none'?'no province':state.province):'Every city',state.city||'');
    }
    function loadReps(){
      if(state.role!=='OWNER') return Promise.resolve();
      return request('/reps').then(function(data){ state.reps=data.reps||[]; clear(ownerSelect);
        [['','Everyone'],['unassigned','Nobody yet']].concat(state.reps.map(function(r){ return [r.email,r.fullName]; })).forEach(function(p){ var o=document.createElement('option'); o.value=p[0]; o.textContent=p[1]; ownerSelect.appendChild(o); });
        ownerSelect.value=state.owner; });
    }

    function findChurches(){
      var p=openPanel('Find churches','Search an area or a church name. Tick the churches to add to Found; ones already in the CRM are marked.','CRM'); p.focus();
      var tools=make('form','beta-tools inline-action-card'); tools.setAttribute('aria-label','Find churches');
      var qf=make('label','field field-wide'); qf.appendChild(make('span','','Area or church')); var qi=make('input'); qi.type='search'; qi.placeholder='Tembisa, Soshanguve, Rhema Pretoria'; qi.required=true; qf.appendChild(qi); tools.appendChild(qf);
      var sf=make('label','field'); sf.appendChild(make('span','','Search on')); var ss=make('select'); [['GOOGLE','Google Maps'],['FACEBOOK','Facebook']].forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; ss.appendChild(op); }); sf.appendChild(ss); tools.appendChild(sf);
      var who=null; if(state.role==='OWNER'){ var wf=make('label','field'); wf.appendChild(make('span','','Who gets them')); who=make('select'); [{value:'',label:'Me'}].concat(state.reps.filter(function(r){ return r.active!==false&&r.canSignIn; }).map(function(r){ return {value:r.email,label:r.fullName}; })).forEach(function(o){ var op=document.createElement('option'); op.value=o.value; op.textContent=o.label; who.appendChild(op); }); wf.appendChild(who); tools.appendChild(wf); }
      var go=make('button','btn primary'); go.type='submit'; go.appendChild(icon('search')); go.appendChild(document.createTextNode(' Search')); var ga=make('div','inline-page-actions'); ga.appendChild(go); tools.appendChild(ga);
      p.shell.appendChild(tools);
      var card=make('div','card sunset-overview'); var info=make('p','table-count-note','Type an area and press Search.'); var rows=make('div','rows'); card.appendChild(info); card.appendChild(rows);
      var acts=make('div','sales-crm-quick'); var more=make('button','btn ghost','More results'); more.type='button'; more.style.display='none'; /* .btn sets display, so hidden alone does not hide it */ var add=make('button','btn primary'); add.type='button'; add.disabled=true; add.appendChild(icon('plus')); var addLabel=document.createTextNode(' Add to Found'); add.appendChild(addLabel); acts.appendChild(more); acts.appendChild(add); card.appendChild(acts);
      p.shell.appendChild(card);
      var chosen={}, next=null, lastQ='', lastSource='';
      function count(){ var n=Object.keys(chosen).length; add.disabled=!n; addLabel.textContent=n?' Add '+n+' to Found':' Add to Found'; }
      function paint(results, append){
        if(!append) clear(rows);
        results.forEach(function(r){
          var meta=[r.address||'No address',r.phone||'No phone',r.rating?('\u2605 '+r.rating+' ('+r.ratings+')'):''].filter(Boolean).join(' · ');
          var tag=make('em','stw '+(r.inCrm?'off':'new'),r.inCrm?'In the CRM':'Add');
          var row=illoRow('ob-church',r.name,r.inCrm?meta+' · with '+(r.inCrm.ownerName||'nobody'):meta,tag);
          if(!r.inCrm){ row.setAttribute('role','button'); row.tabIndex=0;
            var toggle=function(){ if(chosen[r.sourceId]){ delete chosen[r.sourceId]; tag.className='stw new'; tag.textContent='Add'; } else { chosen[r.sourceId]=r; tag.className='stw ok'; tag.textContent='Chosen'; } count(); };
            row.addEventListener('click',toggle); row.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); toggle(); } }); }
          rows.appendChild(row);
        });
      }
      function run(page){
        var q=String(qi.value||'').trim(); if(!q) return; if(!page){ chosen={}; count(); } lastQ=q; lastSource=ss.value;
        info.textContent='Searching…'; go.disabled=true; more.style.display='none';
        request('/find-churches?'+new URLSearchParams({q:q,source:ss.value,page:page||''}).toString()).then(function(d){
          go.disabled=false; next=d.nextPageToken||null; more.style.display=next?'':'none';
          var res=d.results||[]; var fresh=res.filter(function(r){ return !r.inCrm; }).length;
          info.textContent=res.length?(res.length+' found · '+fresh+' not in the CRM yet'+(state.role==='OWNER'&&ss.value==='GOOGLE'?' · '+d.googleThisMonth+' of 1 000 free Google searches used this month':'')):'Nothing found. Try a nearby area or another spelling.';
          paint(res, !!page);
        }).catch(function(err){ go.disabled=false; info.textContent=err.message||'The search did not work'; });
      }
      tools.addEventListener('submit',function(ev){ ev.preventDefault(); run(null); });
      more.addEventListener('click',function(){ if(next&&lastQ) { qi.value=lastQ; ss.value=lastSource; run(next); } });
      add.addEventListener('click',function(){
        var items=Object.keys(chosen).map(function(k){ return chosen[k]; }); if(!items.length) return; add.disabled=true;
        request('/find-churches/add',{method:'POST',body:{items:items,ownerEmail:who&&who.value?who.value:undefined}}).then(function(r){
          var n=(r.added||[]).length, sk=(r.skipped||[]).length; toast(n+' church'+(n===1?'':'es')+' added to Found'+(sk?' · '+sk+' already there or in the CRM':'')+'. Check them, then move them to the pipeline.');
          chosen={}; count(); p.close(); state.view='found'; state.search=''; searchInput.value=''; return load();
        }).catch(function(err){ add.disabled=false; toast(err.message||'Could not add them'); });
      });
      window.setTimeout(function(){ qi.focus(); },50);
    }
    function addLead(){
      formPanel({title:'Add a lead',detail:'A church you are speaking to. It stays yours until it is won or lost.',mode:'CRM',submitText:'Add lead',fields:leadFields(null,state)})
        .then(function(values){ if(!values) return; var body=leadPayload(values);
          return sendOrQueue({path:'/leads',body:body,label:'New lead · '+(body.churchName||''),at:Date.now()}).then(function(r){ if(r&&r.queued){ toast('No signal. The lead is saved on this phone and will be added when you are back online.'); return; } toast('Lead added'); return load(); }).catch(function(err){
            if(err.status!==409||!err.body.duplicateOf) throw err;
            return duplicatePrompt(body, err.body.duplicateOf, err.message); }); })
        .catch(function(err){ toast(err.message||'Could not add the lead'); });
    }
    /* the API refused a twin: show who it is, open it, or add anyway */
    function duplicatePrompt(body, twin, message){
      return new Promise(function(resolve){
          var p=openPanel('Looks like a duplicate',message||(twin.churchName+' is already in the pipeline.'),'CRM'); p.focus(); p.onClose=function(){ resolve(); };
          var card=make('div','card sunset-overview'); var rows=make('div','rows');
          rows.appendChild(illoRow('ob-church',twin.churchName,[labelOf(STAGES,twin.stage),twin.ownerName?'with '+twin.ownerName:'no rep yet'].join(' · '),make('em','stw wait','In the pipeline')));
          card.appendChild(rows); var act=make('div','sales-crm-quick');
          var open=make('button','btn primary'); open.type='button'; open.appendChild(icon('external-link')); open.appendChild(document.createTextNode(' Open that lead')); open.addEventListener('click',function(){ p.close(null); openLead(twin.id); });
          var anyway=make('button','btn ghost'); anyway.type='button'; anyway.appendChild(icon('plus')); anyway.appendChild(document.createTextNode(' Add anyway')); anyway.addEventListener('click',function(){ var b={}; Object.keys(body).forEach(function(k){ b[k]=body[k]; }); b.force=true; request('/leads',{method:'POST',body:b}).then(function(){ toast('Lead added'); p.close(null); return load(); }).catch(function(err){ toast(err.message||'Could not add the lead'); }); });
          act.appendChild(open); act.appendChild(anyway); card.appendChild(act); p.shell.appendChild(card);
      });
    }

    /* ---- import a spreadsheet, export the list ---- */
    function openImportExport(){
      var p=openPanel('Import / export','Bring a spreadsheet of churches in, or take the list out as CSV.','CRM'); p.focus(); p.onClose=function(){ load(); };
      var grid=make('div','nv-grid hy sales-crm-two');
      var out=cardEl('Export','The leads you can see, as a CSV for Excel or Sheets'); var outRows=make('div','rows');
      outRows.appendChild(illoRow('ob-statement','Leads · CSV','Church, contact, stage, next step, owner, dates',make('em','stw ok','Ready')));
      out.appendChild(outRows); var oa=make('div','sales-crm-quick'); var ob=make('button','btn primary'); ob.type='button'; ob.appendChild(icon('download')); ob.appendChild(document.createTextNode(' Download leads'));
      ob.addEventListener('click',function(){ download('/leads/export.csv'+(state.owner?'?owner='+encodeURIComponent(state.owner):''),'churpay-leads.csv'); }); oa.appendChild(ob); out.appendChild(oa); grid.appendChild(out);

      var inn=cardEl('Import','A CSV with a Church column. Contact, Role, Phone, Email, Area, Size, Source, Interest, Next step and Note are read when present.');
      var inRows=make('div','rows'); inRows.appendChild(illoRow('ob-cert','Duplicates are skipped','Same phone, email or church name as a lead already in the pipeline'));
      inRows.appendChild(illoRow('ob-profile',state.role==='OWNER'?'Rep':'They become yours',state.role==='OWNER'?'Choose who the imported leads go to':'Every imported church lands in your list')); inn.appendChild(inRows);
      var pick=make('div','sales-crm-attach-pick'); var file=make('input'); file.type='file'; file.accept='.csv,text/csv'; file.id='salesCrmCsv'+(++formSeq); var fl=make('button','btn primary'); fl.type='button'; fl.appendChild(icon('upload')); fl.appendChild(document.createTextNode(' Choose a CSV')); fl.addEventListener('click',function(){ file.click(); });
      var tpl=make('a','btn ghost'); tpl.href='data:text/csv;charset=utf-8,'+encodeURIComponent('Church,Contact,Role,Phone,Email,Area,Size,Source,Interest,Next step,Note\nRhema Tembisa,Pastor N. Mahlangu,Senior pastor,082 123 4567,pastor@example.org,Tembisa,MEDIUM,REFERRAL,GROWTH,Call to book a demo,Met at the pastors breakfast\n'); tpl.download='churpay-leads-template.csv'; tpl.appendChild(icon('file-download')); tpl.appendChild(document.createTextNode(' Template'));
      pick.appendChild(file); pick.appendChild(fl); pick.appendChild(tpl); inn.appendChild(pick);
      var ownerSel=null; if(state.role==='OWNER'){ var of=make('label','field'); of.appendChild(make('span','','Give them to')); ownerSel=make('select'); [[state.me.email,'Me']].concat(state.reps.filter(function(r){ return r.active&&r.canSignIn; }).map(function(r){ return [r.email,r.fullName]; })).forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; ownerSel.appendChild(op); }); of.appendChild(ownerSel); var tools=make('div','beta-tools inline-action-card'); tools.appendChild(of); inn.appendChild(tools); }
      // a researched list is "Lead research", not "Other" (founder 2026-10-12); a Source column in the file still wins
      var sf=make('label','field'); sf.appendChild(make('span','','Where the list came from')); var srcSel=make('select'); [['RESEARCH','Lead research'],['OTHER','Other']].forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; srcSel.appendChild(op); }); sf.appendChild(srcSel); inn.appendChild(sf);
      grid.appendChild(inn); p.shell.appendChild(grid);
      var preview=make('div'); p.shell.appendChild(preview);
      file.addEventListener('change',function(){ var f=file.files&&file.files[0]; if(!f) return; readFileText(f).then(function(textIn){ clear(preview); var parsed=csvToLeads(textIn);
        if(parsed.noChurch||!parsed.leads.length){ var bad=cardEl('Nothing to import',parsed.noChurch?'No Church column was found. Columns seen: '+parsed.unknown.join(', '):'The file has no rows'); preview.appendChild(bad); return; }
        var card=cardEl(parsed.leads.length+' church'+(parsed.leads.length===1?'':'es')+' in '+f.name, 'Columns read: '+parsed.columns.join(', ')+(parsed.unknown.length?' · ignored: '+parsed.unknown.join(', '):''));
        var wrap=make('div'); wrap.style.overflowX='auto'; var table=make('table','tbl full'); var thead=make('thead'); var hr=make('tr'); ['Church','Contact','Phone','Email','Area','Source'].forEach(function(h){ hr.appendChild(make('th','',h)); }); thead.appendChild(hr); table.appendChild(thead);
        var tb=make('tbody'); parsed.leads.slice(0,12).forEach(function(l){ var tr=make('tr'); [l.churchName,l.contactName,l.phone,l.email,l.area,l.source].forEach(function(v){ tr.appendChild(make('td','',v||'-')); }); tb.appendChild(tr); });
        if(parsed.leads.length>12){ var mr=make('tr'); var md=make('td','','… and '+(parsed.leads.length-12)+' more'); md.colSpan=6; md.style.color='var(--muted)'; mr.appendChild(md); tb.appendChild(mr); }
        table.appendChild(tb); wrap.appendChild(table); card.appendChild(wrap);
        var act=make('div','sales-crm-quick'); var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('file-import')); var take=Math.min(parsed.leads.length,500); go.appendChild(document.createTextNode(' Import '+take+' lead'+(take===1?'':'s'))); act.appendChild(go); if(parsed.leads.length>500) act.appendChild(make('span','sales-crm-fine','Up to 500 at a time: rows 501 to '+parsed.leads.length+' stay out. Import the rest as a second file.')); card.appendChild(act); preview.appendChild(card);
        go.addEventListener('click',function(){ go.disabled=true; go.textContent='Importing…';
          request('/leads/import',{method:'POST',body:{rows:parsed.leads.slice(0,500),ownerEmail:ownerSel?ownerSel.value:undefined,source:srcSel.value}}).then(function(res){ clear(preview);
            var done=cardEl(res.imported+' lead'+(res.imported===1?'':'s')+' imported', res.skipped.length?res.skipped.length+' row'+(res.skipped.length===1?'':'s')+' skipped':'Every row came in'); var rows=make('div','rows');
            rows.appendChild(illoRow('ob-church',res.imported+' added to the pipeline','They start as New',make('em','stw ok','Imported')));
            res.skipped.forEach(function(sk){ rows.appendChild(illoRow('ob-more',sk.churchName||('Row '+sk.row),'Row '+sk.row+' · '+sk.reason,make('em','stw off','Skipped'))); });
            done.appendChild(rows); preview.appendChild(done); toast(res.imported+' imported'); load();
          }).catch(function(err){ go.disabled=false; go.textContent='Try again'; toast(err.message||'Could not import'); }); });
      }).catch(function(err){ toast(err.message||'Could not read the file'); }); });
    }

    /* ---- the report: how the pipeline is doing ---- */
    /* ---- notifications: comments and assigned churches, unread count on the button (founder 2026-10-07) ---- */
    function paintNotifCount(n){ notifCount.hidden=!n; notifCount.textContent=n>99?'99+':String(n||''); notifBtn.setAttribute('aria-label','Notifications'+(n?', '+n+' unread':'')); updateRailBell(n); }
    exposed.openNotifications=function(){ openNotifications(); }; exposed.loadNotifCount=loadNotifCount;
    exposed.openLead=function(id){ openLead(id); }; // Demo done opens a church in the same lead window
    exposed.renderActivity=function(host,o){ openActivity(o||{},host); }; // CRM › Activity (owner portal)
    function loadNotifCount(){ return request('/notifications').then(function(d){ paintNotifCount(d.unread||0); return d; }).catch(function(){ return null; }); }
    /* live (founder 2026-10-08: "real time"): a change to a church, a log entry, a proposal or a notification refreshes
       the list and the bell, and the church page that is open, unless a form is open on top (it waits until it closes) */
    var liveLeads={}, liveAll=false, liveNotif=false, openLeadLive=null;
    var liveFlush=window.ChurpayLive?window.ChurpayLive.debounce(function(){
      var leads=liveLeads, all=liveAll, notif=liveNotif; liveLeads={}; liveAll=false; liveNotif=false;
      if(notif||all) loadNotifCount();
      if(!panelStack.length&&host.offsetParent!==null) load();
      if(openLeadLive&&(all||leads[openLeadLive.id])&&panelStack[panelStack.length-1]===openLeadLive.panel) openLeadLive.refresh();
    },1200,3000):null;
    if(window.ChurpayLive) window.ChurpayLive.on(function(ev){
      if(ev.t==='resync'){ liveAll=true; liveFlush(); return; }
      if(!/^sales_/.test(ev.t)) return;
      if(ev.t==='sales_notifications') liveNotif=true;
      if(ev.lead) liveLeads[ev.lead]=true; else liveAll=true;
      liveFlush();
    });
    // A demo or visit whose time has passed (founder 2026-11-16): the rep says what happened (done, moved or a no-show)
    // before doing anything else. The panel comes back until each one is answered; closing it asks again.
    // Never over an open window (rep 2026-12-07: it kept popping up over the Demo done form while she was typing): the
    // 5-minute check and the re-ask wait until every form and church window is closed; closing the church asks again.
    var askingWhatHappened=false;
    function askWhatHappened(){
      if(state.role!=='SALES'||askingWhatHappened||panelStack.length) return;
      askingWhatHappened=true;
      request('/me').then(function(d){
        var list=(d&&d.unresolved)||[]; state.promises=(d&&d.promises)||state.promises||null;
        if(!list.length||panelStack.length){ askingWhatHappened=false; return; }
        var p=openPanel('What happened?',list.length===1?'One meeting has passed with nothing logged. Answer it to carry on.':list.length+' meetings have passed with nothing logged. Answer each to carry on.','CRM'); p.focus();
        var answered=false; p.onClose=function(){ askingWhatHappened=false; if(!answered) window.setTimeout(askWhatHappened,400); };
        var card=make('section','card'); var rows=make('div','rows'); card.appendChild(rows); p.shell.appendChild(card);
        list.forEach(function(u){
          var demo=u.kind==='DEMO', word=demo?'Demo':'Visit';
          var acts=make('span','sales-crm-quick');
          var go=function(how){ return function(){ answered=true; p.close(null); openLead(u.leadId,how); }; };
          var done=make('button','btn primary',word+' done'); done.type='button'; done.addEventListener('click',go({log:[demo?'DEMO':'VISIT','',word+' done']})); acts.appendChild(done);
          if(demo&&u.stage==='DEMO'){
            var mv=make('button','btn ghost','Postponed'); mv.type='button'; mv.addEventListener('click',go({postpone:'CHURCH'})); acts.appendChild(mv);
            var ns=make('button','btn ghost','No-show'); ns.type='button'; ns.addEventListener('click',go({postpone:'NO_SHOW'})); acts.appendChild(ns);
          } else { var ot=make('button','btn ghost','It did not happen'); ot.type='button'; ot.addEventListener('click',go({log:['NOTE','',word+' did not happen']})); acts.appendChild(ot); }
          rows.appendChild(illoRow(demo?'ob-projector':'ob-car',u.churchName,word+' · '+whenLabel(u.at),acts));
        });
      }).catch(function(){ askingWhatHappened=false; });
    }
    function openNotifications(){
      var p=openPanel('Notifications',IS_OWNER_PORTAL?'Every update from the team, comments and churches given to you. Open one to see the church, or that rep’s activity.':'Comments on your churches and churches given to you. Open one to see it on the timeline.','CRM'); p.focus();
      var tools=make('div','sales-crm-head'); var all=make('button','btn ghost','Mark all read'); all.type='button'; tools.appendChild(make('span','')); tools.appendChild(all); p.shell.appendChild(tools);
      var card=make('section','card'); var rows=make('div','rows'); card.appendChild(rows); p.shell.appendChild(card);
      function paint(d){
        clear(rows); paintNotifCount(d.unread||0);
        if(!d.items.length){ rows.appendChild(illoRow('ob-bell','Nothing yet',IS_OWNER_PORTAL?'Updates from the team and comments show here':'Comments on your churches and churches given to you show here')); return; }
        // every update about one church is one notification (founder 2026-11-13: 'for one church let it be group and become
        // notification'): newest first, the latest update on top, how many there were, opening it marks them all read
        var groups=[], byLead={};
        d.items.forEach(function(n){ if(!n.leadId){ groups.push([n]); return; } var g=byLead[n.leadId]; if(g) g.push(n); else { g=byLead[n.leadId]=[n]; groups.push(g); } });
        groups.forEach(function(g){
          var n=g[0], unread=g.filter(function(x){ return !x.readAt; }), many=g.length>1;
          var title=many?(n.churchName||n.title):n.title;
          var meta=many?g.length+' updates · latest: '+n.title+(n.body?' · '+n.body:''):(n.body||'');
          var row=illoRow(/^PROMISE_/.test(n.kind)?'ob-clock':n.kind==='CALENDAR'?'ob-cal':n.kind==='HOURS'?'ob-clock':n.kind==='FOUND'||n.kind==='FOUND_DONE'?'ob-church':n.kind==='COMMENT'?'ob-chat':n.kind==='TEAM'?(/ called /.test(n.title)?'ob-call':/ visited /.test(n.title)?'ob-car':/ WhatsApped | emailed | texted /.test(n.title)?'ob-chat':'ob-people'):'ob-church',title,meta,make('em','stw '+(unread.length?'new':'off'),unread.length?(many&&unread.length>1?unread.length+' new':'New')+' · '+whenLabel(n.createdAt):whenLabel(n.createdAt)));
          if(unread.length) row.classList.add('is-unread');
          row.style.cursor='pointer'; row.setAttribute('role','button'); row.tabIndex=0;
          var go=function(){ var ids=unread.map(function(x){ return x.id; }).slice(0,100); (ids.length?request('/notifications/read',{method:'POST',body:{ids:ids}}):Promise.resolve()).catch(function(){}).then(function(){ loadNotifCount(); });
            // any notification about a church opens that church (founder 2026-11-11: 'when i open church it should go the church
            // in question not to all churches'); a rep's update with no church opens that rep's Team activity for the week
            if(n.leadId){ p.close(null); openLead(n.leadId, /^PROMISE_(DUE|LATE)$/.test(n.kind)?{doStep:true}:undefined); return; }
            if(n.kind==='TEAM'&&n.actorEmail&&IS_OWNER_PORTAL){ p.close(null); if(!goActivityPage({rep:n.actorEmail,when:'week'})) openActivity({rep:n.actorEmail,when:'week'}); return; }
            // churches given to the rep: open their Found tab (the rep's page has a Found tab, the owner's CRM a Found pill)
            // a rep asks for extra hours or a Sunday swap: HR › Hours (founder 2026-10-19)
            if(n.kind==='HOURS'){ p.close(null); if(window.LockUI) LockUI.go('hr','Hours'); return; }
            // the calendar was tidied: open it (founder 2026-10-22)
            if(n.kind==='CALENDAR'){ p.close(null); state.view='calendar'; state.search=''; load(); return; }
            if(n.kind==='FOUND_DONE') FOUND_START_VIEW='given';
            if(n.kind==='FOUND'||n.kind==='FOUND_DONE'){ p.close(null); var ft=document.querySelector('nav button[data-tab="found"]')||Array.prototype.filter.call(document.querySelectorAll('.panel[data-panel="crm"] .section-tabs button'),function(b){ return b.textContent.trim()==='Found'; })[0]; if(ft) ft.click(); } };
          row.addEventListener('click',go); row.addEventListener('keydown',function(ev){ if(ev.key==='Enter'){ ev.preventDefault(); go(); } });
          rows.appendChild(row);
        });
      }
      all.addEventListener('click',function(){ request('/notifications/read',{method:'POST',body:{all:true}}).then(function(){ return request('/notifications'); }).then(paint).catch(function(err){ toast(err.message||'Could not mark them read'); }); });
      request('/notifications').then(paint).catch(function(err){ clear(rows); rows.appendChild(make('p','table-count-note',err.message||'Could not load notifications')); });
    }

    /* ---- team activity (owner): what each rep did in a day or a week, without opening every church ---- */
    // host: draw on a page instead of a window (founder 2026-11-12: the owner's Team activity is the CRM › Activity pill)
    function openActivity(opts, host){
      opts=(opts&&!opts.target)?opts:{};
      // a rep's own history (founder 2026-10-26: 'add history so that sales rep can go back and see what they were working on')
      var mine=state.role!=='OWNER';
      if(host){ clear(host); host.classList.add('sales-crm','section-page-generated'); }
      var p=host?{shell:host,focus:function(){}}:openPanel(mine?'My history':'Team activity',mine?'Everything you logged, day by day: calls, WhatsApps, visits, demos and notes. Go back to any day, or find a church. Open a church from any line.':'What each rep logged: calls, WhatsApps, visits, demos and notes. Open a church from any line.',mine?'You':'Owner only'); p.focus();
      var tools=make('div','beta-tools inline-action-card');
      var rf=make('label','field'); rf.appendChild(make('span','','Who')); var repSel=make('select'); [['','Everyone']].concat(state.reps.map(function(r){ return [r.email,r.fullName]; })).forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; repSel.appendChild(op); }); rf.appendChild(repSel); tools.appendChild(rf);
      var wf=make('label','field'); wf.appendChild(make('span','','When')); var whenSel=make('select'); [['today','Today'],['yesterday','Yesterday'],['week','This week'],['lastweek','Last week'],['30','Last 30 days'],['90','Last 90 days'],['day','A day…']].forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; whenSel.appendChild(op); }); wf.appendChild(whenSel); tools.appendChild(wf);
      // a chosen day, with the day before and after one tap away
      var df=make('label','field'); df.appendChild(make('span','','Day')); var dayIn=make('input'); dayIn.type='date'; dayIn.value=new Date(Date.now()+2*3600*1000-86400000).toISOString().slice(0,10); dayIn.max=new Date(Date.now()+2*3600*1000).toISOString().slice(0,10); df.appendChild(dayIn); tools.appendChild(df);
      var dnav=make('div','inline-page-actions');
      var dPrev=make('button','btn ghost'); dPrev.type='button'; dPrev.appendChild(icon('chevron-left')); dPrev.appendChild(document.createTextNode(' Day before'));
      var dNext=make('button','btn ghost'); dNext.type='button'; dNext.appendChild(document.createTextNode('Day after ')); dNext.appendChild(icon('chevron-right'));
      function shiftDay(n){ var d=new Date(dayIn.value+'T12:00:00Z'); d.setUTCDate(d.getUTCDate()+n); var v=d.toISOString().slice(0,10); if(v>dayIn.max) return; dayIn.value=v; load(); }
      dPrev.addEventListener('click',function(){ shiftDay(-1); }); dNext.addEventListener('click',function(){ shiftDay(1); });
      dnav.appendChild(dPrev); dnav.appendChild(dNext); tools.appendChild(dnav);
      var sf=make('label','field'); sf.appendChild(make('span','','Church')); var qIn=make('input'); qIn.type='search'; qIn.placeholder='Find a church by name'; sf.appendChild(qIn); tools.appendChild(sf);
      var qTimer=null; qIn.addEventListener('input',function(){ window.clearTimeout(qTimer); qTimer=window.setTimeout(load,350); });
      // the portal's field style is display:grid !important, so a field is hidden with an !important of its own
      function showEl(el,on){ if(on) el.style.removeProperty('display'); else el.style.setProperty('display','none','important'); }
      function paintDay(){ var day=whenSel.value==='day'; showEl(df,day); showEl(dnav,day); }
      whenSel.addEventListener('change',paintDay); paintDay();
      if(mine) showEl(rf,false);
      if(opts.rep){ repSel.value=opts.rep; if(repSel.value!==opts.rep){ var extra=document.createElement('option'); extra.value=opts.rep; extra.textContent=opts.rep; repSel.appendChild(extra); repSel.value=opts.rep; } }
      if(opts.when) whenSel.value=opts.when;
      p.shell.appendChild(tools);
      var body=make('div','sunset-overview'); p.shell.appendChild(body);
      function ymd(d){ return new Date(d.getTime()+2*3600*1000).toISOString().slice(0,10); }
      function range(){
        var now=new Date(), sa=new Date(now.getTime()+2*3600*1000), dow=(sa.getUTCDay()+6)%7, dayMs=86400000;
        if(whenSel.value==='yesterday'){ var y=new Date(now.getTime()-dayMs); return [ymd(y),ymd(y)]; }
        if(whenSel.value==='week') return [ymd(new Date(now.getTime()-dow*dayMs)),ymd(now)];
        if(whenSel.value==='lastweek') return [ymd(new Date(now.getTime()-(dow+7)*dayMs)),ymd(new Date(now.getTime()-(dow+1)*dayMs))];
        if(whenSel.value==='30') return [ymd(new Date(now.getTime()-29*dayMs)),ymd(now)];
        if(whenSel.value==='90') return [ymd(new Date(now.getTime()-89*dayMs)),ymd(now)];
        if(whenSel.value==='day'&&/^\d{4}-\d{2}-\d{2}$/.test(dayIn.value)) return [dayIn.value,dayIn.value];
        return [ymd(now),ymd(now)];
      }
      var OUT={REACHED:'answered',NO_ANSWER:'no answer',VOICEMAIL:'voicemail left'};
      function paint(d){
        clear(body);
        function dayName(v){ return new Date(v+'T12:00:00+02:00').toLocaleDateString('en-ZA',{weekday:'short',day:'numeric',month:'short',timeZone:'Africa/Johannesburg'}); }
        var team=cardEl(mine?'Your totals':'Per rep',d.from===d.to?dayName(d.from):dayName(d.from)+' to '+dayName(d.to));
        var rows=make('div','rows');
        d.summary.forEach(function(r){
          var done=r.calls+r.whatsapp+r.emails+(r.emailReplies||0)+r.visits+r.demos+r.notes;
          var bits=[r.calls?r.calls+' call'+(r.calls===1?'':'s')+' ('+r.reached+' answered)':'',r.whatsapp?r.whatsapp+' WhatsApp':'',r.visits?r.visits+' visit'+(r.visits===1?'':'s'):'',r.demos?r.demos+' demo'+(r.demos===1?'':'s'):'',r.emails?r.emails+' email'+(r.emails===1?'':'s'):'',r.replies?r.replies+' repl'+(r.replies===1?'y':'ies'):'',r.leadsAdded?r.leadsAdded+' new lead'+(r.leadsAdded===1?'':'s'):'',r.won?r.won+' won':''].filter(Boolean).join(' · ');
          var meta=done?bits+' · '+r.churches+' church'+(r.churches===1?'':'es'):(r.leadsAdded?bits:'Nothing logged'+(r.lastActivityAt?' · last activity '+whenLabel(r.lastActivityAt):''));
          var row=illoRow('ob-people',r.fullName,meta,make('em','stw '+(done?'ok':'late'),done?String(done):'0'));
          row.style.cursor='pointer'; row.addEventListener('click',function(){ repSel.value=r.email; load(); });
          rows.appendChild(row);
        });
        if(!d.summary.length) rows.appendChild(illoRow('ob-people','No reps yet','Add reps under Sales team'));
        team.appendChild(rows); body.appendChild(team);
        var log=cardEl('What happened',d.items.length?d.items.length+(d.truncated?'+':'')+' logged, newest first':'Nothing logged in this period');
        var list=make('div','sales-crm-agenda'); var lastDay='';
        // one line per church per day (founder 2026-11-13: 'in activity group them into one'): the newest entry's time and
        // rep on the left, then every call, message, visit and note for that church that day, newest first
        var groups=[], byKey={}, demoShown={};
        d.items.forEach(function(a){ var key=ymd(new Date(a.at))+'|'+(a.leadId||a.id); var g=byKey[key]; if(g) g.push(a); else { g=byKey[key]=[a]; groups.push(g); } });
        function hm(at){ return new Date(at).toLocaleTimeString('en-ZA',{hour:'2-digit',minute:'2-digit',timeZone:'Africa/Johannesburg'}); }
        groups.forEach(function(g){
          var a=g[0], many=g.length>1;
          var dayKey=ymd(new Date(a.at)); if(dayKey!==lastDay){ lastDay=dayKey; list.appendChild(make('div','sales-crm-group',new Date(a.at).toLocaleDateString('en-ZA',{weekday:'long',day:'numeric',month:'long',timeZone:'Africa/Johannesburg'}))); }
          var row=make('div','sales-crm-agenda-row sales-crm-hist-row');
          var t=make('div','sales-crm-time',hm(a.at)); t.appendChild(make('small','',(a.repName||'').split(' ')[0])); row.appendChild(t);
          var who=make('div','sales-crm-cell crm-h-who'); who.appendChild(make('b','',a.churchName)); who.appendChild(make('small','',[a.area,a.place].filter(Boolean).join(' · ')+(many?(a.area||a.place?' · ':'')+g.length+' updates':''))); row.appendChild(who);
          var what=make('div','sales-crm-cell crm-h-what');
          g.forEach(function(e,i){
            var step=make('div','crm-h-step');
            var k=KINDS[e.kind]||['note',e.kind]; var head=make('b'); head.appendChild(icon(k[0]));
            var when=many&&i>0?hm(e.at)+((e.repName||'')!==(a.repName||'')?' '+(e.repName||'').split(' ')[0]:'')+' · ':'';
            head.appendChild(document.createTextNode(' '+when+k[1]+(e.reply?' · they replied':OUT[e.outcome]?' · '+(e.kind==='CALL'?OUT[e.outcome]:e.outcome==='REACHED'?'sent':OUT[e.outcome]):'')+(e.photos?' · '+e.photos+' photo'+(e.photos===1?'':'s'):'')+(e.voice?' · voice note':'')));
            step.appendChild(head); if((e.chat||[]).length) step.appendChild(chatView(e.chat,e.at,null,true));
            // a finished demo shows as its parts here too (founder 2026-11-23: "yes do the same")
            var dn=e.kind==='DEMO'?parseDemoNote(e.note,e.at):null;
            if(dn){ step.classList.add('sales-crm-demo'); head.lastChild.textContent=' '+when+'Demo done'; demoPieces(dn).forEach(function(n){ step.appendChild(n); }); if(dn.words) step.appendChild(make('small','',dn.words));
              // the next move, as on the church's page ("yes"): on the newest demo of each church in this list; each
              // opens the church with that logging form ready
              // not on a church already won or lost, as on its own page (founder 2026-11-23: "yes add")
              if(e.leadId&&!demoShown[e.leadId]&&e.stage!=='WON'&&e.stage!=='LOST'){ demoShown[e.leadId]=true;
                var go=make('div','sales-crm-quick');
                [['CALL','REACHED','Called','phone',' Call them'],['WHATSAPP','REACHED','WhatsApp sent','brand-whatsapp',' WhatsApp'],['NOTE',null,'Note','note',' Add a note']].forEach(function(x){
                  var gb=make('button','btn ghost'); gb.type='button'; gb.appendChild(icon(x[3])); gb.appendChild(document.createTextNode(x[4]));
                  gb.addEventListener('click',function(ev){ ev.stopPropagation(); openLead(e.leadId,{log:[x[0],x[1],x[2]]}); }); go.appendChild(gb);
                });
                step.appendChild(go); } }
            else if(e.note) step.appendChild(make('small','',e.note));
            // reactions under what happened (2026-10-19); the entry's own rep is e.repEmail
            var rbar=reactionBar({id:e.id,kind:e.kind,actorEmail:e.repEmail,reactions:e.reactions}, state.me&&state.me.email); if(rbar) step.appendChild(rbar);
            what.appendChild(step);
          });
          row.appendChild(what);
          var btns=make('div','sales-crm-row-btns'); var open=make('button','btn ghost','Open'); open.type='button'; open.addEventListener('click',function(){ openLead(a.leadId); }); btns.appendChild(open); row.appendChild(btns);
          list.appendChild(row);
        });
        log.appendChild(list); body.appendChild(log);
      }
      function load(){
        var r=range(); clear(body); body.appendChild(make('p','table-count-note','Loading'));
        request('/activity?from='+r[0]+'&to='+r[1]+(repSel.value?'&rep='+encodeURIComponent(repSel.value):'')+(qIn.value.trim()?'&q='+encodeURIComponent(qIn.value.trim()):'')).then(paint).catch(function(err){ clear(body); body.appendChild(make('p','table-count-note',err.message||'Could not load the activity')); });
      }
      repSel.addEventListener('change',load); whenSel.addEventListener('change',load); dayIn.addEventListener('change',load); load();
    }

    // Lead health (founder 2026-10-17: 'for us not to loose leads … can we get reports of where we need to improve'):
    // the churches leaking out by name, where they stall, how fast and how often reps get through, who has too much
    // 5 ask the CRM in plain words (founder 2026-10-19: 'build all'): answered from the churches this person can see
    function openAsk(){
      var p=openPanel('Ask the CRM',state.role==='OWNER'?'Questions about the team\u2019s churches, in plain words. The answer comes from what is in the CRM.':'Questions about your churches, in plain words. The answer comes from what is in the CRM.','AI'); p.focus();
      var body=make('div','sunset-overview'); p.shell.appendChild(body);
      // the welcome with our picture, as CHUR AI's (founder 2026-10-19: 'ask ai modal too plain add our illustrator')
      var hello=make('div','chur-ai-welcome'); var hi=illoEl('ob-ask'); hi.setAttribute('class','chur-ai-welcome__illo'); hello.appendChild(hi); var hc=make('div','chur-ai-welcome__copy'); hello.appendChild(hc); hc.appendChild(make('h3','','What would you like to know?'));
      hc.appendChild(make('p','',state.role==='OWNER'?'Ask about the team\u2019s churches in plain words: who is close to signing, who went quiet, why churches say no.':'Ask about your churches in plain words: who is close to signing, who went quiet, what to do next.')); body.appendChild(hello);
      var card=make('div','inline-action-card'); var form=make('div','drawer-form inline-action-form beta-action-form');
      var ql=make('label','field field-wide'); ql.appendChild(make('span','','Your question')); var q=document.createElement('textarea'); q.rows=2; q.placeholder='Which Soweto churches had a demo in September but did not sign up?'; ql.appendChild(q); form.appendChild(ql);
      var acts=make('div','inline-page-actions'); var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('sparkles')); go.appendChild(document.createTextNode(' Ask')); acts.appendChild(go); form.appendChild(acts); card.appendChild(form); body.appendChild(card);
      var tries=make('div','chur-ai-prompts'); tries.style.marginBottom='4px'; ['Which churches are closest to signing?','Who has not been contacted in two weeks?','Why are we losing churches this month?',state.role==='OWNER'?'Which rep has the most demos waiting for an outcome?':'Which of my demos still need a follow-up?'].forEach(function(t){ var b=make('button','',t); b.type='button'; b.addEventListener('click',function(){ q.value=t; ask(); }); tries.appendChild(b); });
      body.insertBefore(tries,card); // the suggestions under the welcome, as in CHUR AI
      var answers=make('div','sales-crm-ai-answers'); body.appendChild(answers);
      function ask(){ var text=q.value.trim(); if(text.length<4){ toast('Ask a question first'); q.focus(); return; }
        // each answer is a card like the CRM's others: the question as its title, the answer under it
        go.disabled=true; hello.hidden=true; var n=make('div','card'); n.style.marginTop='10px'; var qh=make('div','rows'); qh.appendChild(illoRow('ob-ask',text,'')); n.appendChild(qh); var a=make('div','','Looking through '+(state.role==='OWNER'?'the team\u2019s':'your')+' churches…'); a.style.whiteSpace='pre-line'; a.style.lineHeight='1.55'; n.appendChild(a); answers.insertBefore(n,answers.firstChild);
        request('/ai/ask',{method:'POST',body:{question:text}}).then(function(r){ a.textContent=r.answer; q.value=''; }).catch(function(err){ a.textContent=err.message||'Could not answer that just now.'; }).then(function(){ go.disabled=false; }); }
      go.addEventListener('click',ask); q.addEventListener('keydown',function(ev){ if(ev.key==='Enter'&&!ev.shiftKey){ ev.preventDefault(); ask(); } });
    }
    // 6 the month's coaching report: objections, what worked, one thing for each rep
    function openCoaching(){
      var p=openPanel('Coaching',state.role==='OWNER'?'Each rep\u2019s numbers with CHUR AI reading them, and what churches objected to. You see every rep and the team; a rep sees only their own.':'Your numbers with CHUR AI reading them, and what churches objected to.','AI'); p.focus();
      // Review (founder 2026-10-25: 'yes build it'): the numbers and the reading; Notes: the month's objections, as before
      var tabsRow=make('div','page-pills sales-crm-views'); tabsRow.setAttribute('role','tablist'); tabsRow.style.marginBottom='12px';
      var reviewHost=make('div','sunset-overview'); var body=make('div','sunset-overview'); body.hidden=true;
      [['review','Review'],['notes','Notes']].forEach(function(t,i){ var b=make('button','page-pill'+(i===0?' on':''),t[1]); b.type='button'; b.setAttribute('role','tab'); b.setAttribute('aria-selected',i===0?'true':'false');
        b.addEventListener('click',function(){ Array.prototype.forEach.call(tabsRow.children,function(x){ var on=x===b; x.classList.toggle('on',on); x.setAttribute('aria-selected',on?'true':'false'); }); reviewHost.hidden=t[0]!=='review'; body.hidden=t[0]!=='notes'; });
        tabsRow.appendChild(b); });
      p.shell.appendChild(tabsRow); p.shell.appendChild(reviewHost); p.shell.appendChild(body);
      renderReview(reviewHost);
      var tools=make('div','beta-tools inline-action-card'); tools.style.marginBottom='12px';
      var ml=make('label','field'); ml.appendChild(make('span','','Month')); var month=make('select'); var now=new Date();
      for(var i=0;i<6;i++){ var d=new Date(now.getFullYear(),now.getMonth()-i,1); var op=document.createElement('option'); op.value=d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0'); op.textContent=d.toLocaleDateString('en-ZA',{month:'long',year:'numeric'}); month.appendChild(op); }
      ml.appendChild(month); tools.appendChild(ml);
      var rep=null; if(state.role==='OWNER'){ var rl=make('label','field'); rl.appendChild(make('span','','Rep')); rep=make('select'); [{value:'',label:'The whole team'}].concat((state.reps||[]).filter(function(r){ return r.active!==false; }).map(function(r){ return {value:String(r.email||'').toLowerCase(),label:r.fullName}; })).forEach(function(o){ var op=document.createElement('option'); op.value=o.value; op.textContent=o.label; rep.appendChild(op); }); rl.appendChild(rep); tools.appendChild(rl); }
      var bar=make('div','inline-page-actions'); var write=make('button','btn primary'); write.type='button'; write.appendChild(icon('sparkles')); var writeLabel=document.createTextNode(' Write it'); write.appendChild(writeLabel); bar.appendChild(write); tools.appendChild(bar);
      body.appendChild(tools); var out=make('div'); body.appendChild(out);
      function qs(){ return '?month='+month.value+(rep&&rep.value?'&rep='+encodeURIComponent(rep.value):''); }
      function show(d){ clear(out);
        if(!d||d.empty){ writeLabel.textContent=' Write it'; var em=make('div','empty-state sunset'); em.appendChild(illoEl('il-growth')); em.appendChild(make('b','','Not written yet')); em.appendChild(make('span','','Press Write it to read the month\u2019s notes and lost reasons.')); out.appendChild(em); return; }
        writeLabel.textContent=' Write again';
        var card=make('section','card'); card.appendChild(make('h3','',month.options[month.selectedIndex].textContent)); card.appendChild(make('div','sub','Read from '+d.notes+' note'+(d.notes===1?'':'s')+' and '+d.lost+' lost church'+(d.lost===1?'':'es')+(d.at?' · written '+whenLabel(d.at):'')));
        var n=make('div','notes'); n.style.margin='10px 0'; var nd=make('div'); nd.appendChild(make('span','',d.summary||'')); n.appendChild(nd); card.appendChild(n);
        if((d.objections||[]).length){ card.appendChild(make('h3','','What churches objected to')); var or=make('div','rows'); d.objections.forEach(function(o){ or.appendChild(illoRow('ob-chat',o.text,o.answer?'What works: '+o.answer:'No answer found in the notes yet',make('em','stw wait',o.churches+' church'+(o.churches===1?'':'es')))); }); card.appendChild(or); }
        if((d.worked||[]).length){ card.appendChild(make('h3','','What moved churches forward')); var wr=make('div','rows'); d.worked.forEach(function(w){ wr.appendChild(illoRow('il-growth',w,'')); }); card.appendChild(wr); }
        if((d.reps||[]).length){ card.appendChild(make('h3','',state.role==='OWNER'?'Each rep':'You')); var rr=make('div','rows'); d.reps.forEach(function(r){ rr.appendChild(illoRow('ob-profile',r.name,'Does well: '+r.strength+' · Work on: '+r.focus)); }); card.appendChild(rr); }
        out.appendChild(card); }
      function load(){ clear(out); out.appendChild(make('p','table-count-note','Loading…')); request('/ai/coaching'+qs()).then(show).catch(function(err){ clear(out); out.appendChild(make('p','table-count-note',err.message||'Could not load it')); }); }
      write.addEventListener('click',function(){ write.disabled=true; clear(out); out.appendChild(make('p','table-count-note','Reading the month\u2019s notes…'));
        request('/ai/coaching',{method:'POST',body:{month:month.value,rep:rep?rep.value:''}}).then(show).catch(function(err){ clear(out); out.appendChild(make('p','table-count-note',err.message||'Could not write it')); }).then(function(){ write.disabled=false; }); });
      month.addEventListener('change',load); if(rep) rep.addEventListener('change',load); load();
    }
    /* The rep review (founder 2026-10-25, preview Urm8em3ZLapsUwVfsooPZD): effort, speed and result; where churches stop;
       which way gets an answer; when churches answer; then CHUR AI's reading with this week's moves. */
    function renderReview(host){
      var tools=make('div','beta-tools inline-action-card'); tools.style.marginBottom='12px';
      var pl=make('label','field'); pl.appendChild(make('span','','Period')); var per=make('select');
      function wk(offset){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); var dow=(d.getDay()+6)%7; d.setDate(d.getDate()-dow-7*offset); return 'week:'+d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
      var opts=[[thisMonth(),'This month'],[wk(0),'This week'],[wk(1),'Last week']];
      for(var i=1;i<6;i++){ var d=new Date(); d.setDate(1); d.setMonth(d.getMonth()-i); var ym=d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0'); opts.push([ym,monthLabel(ym)]); }
      opts.forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; per.appendChild(op); }); pl.appendChild(per); tools.appendChild(pl);
      var rep=null; if(state.role==='OWNER'){ var rl=make('label','field'); rl.appendChild(make('span','','Rep')); rep=make('select'); [{value:'',label:'The whole team'}].concat((state.reps||[]).filter(function(r){ return r.active!==false&&r.canSignIn; }).map(function(r){ return {value:String(r.email||'').toLowerCase(),label:r.fullName}; })).forEach(function(o){ var op=document.createElement('option'); op.value=o.value; op.textContent=o.label; rep.appendChild(op); }); rl.appendChild(rep); tools.appendChild(rl); }
      host.appendChild(tools); var out=make('div'); host.appendChild(out);
      function bars(rows){ var w=make('div','sales-crm-rbars'); rows.forEach(function(r){ var row=make('div','sales-crm-rbar'); row.appendChild(make('span','',r[0])); var tr=make('div','track'); var f=make('div','fill'+(r[3]?' low':'')); f.style.width=Math.max(0,Math.min(100,r[1]||0))+'%'; tr.appendChild(f); row.appendChild(tr); row.appendChild(make('em','',r[2])); w.appendChild(row); }); return w; }
      function pc(x){ return x==null?'—':x+'%'; }
      function kpiCard(title,sub,big,bigWords,pairs){ var c=make('section','card'); c.appendChild(make('h3','',title)); c.appendChild(make('div','sub',sub)); var cn=make('div','close-num'); cn.appendChild(make('b','num',String(big))); cn.appendChild(make('span','',bigWords)); c.appendChild(cn);
        var k=make('div','kpis two'); pairs.forEach(function(x){ var d=make('div'); d.appendChild(make('span','',x[0])); d.appendChild(make('b','num',String(x[1]))); k.appendChild(d); }); c.appendChild(k); return c; }
      function show(d){ clear(out); var n=d.numbers;
        var head=make('p','table-count-note',d.who+' · '+n.period.label); out.appendChild(head);
        var g=make('div','sales-crm-rgrid three');
        g.appendChild(kpiCard('Effort','What was logged',n.effort.entries,'entries on '+n.effort.days+' working days · about '+n.effort.perDay+' a day',[['Visits',n.effort.visits],['Open churches',n.result.open]]));
        g.appendChild(kpiCard('Speed','Churches added in the period',n.speed.medianDays==null?'—':String(n.speed.medianDays).replace('.',','),'days to the first contact (the middle of those reached)',[['Added',n.speed.added],['Not reached yet',n.speed.notReached]]));
        g.appendChild(kpiCard('Result',n.result.target?'Against '+n.result.target+' paying churches':'In the period',n.result.signingUp+n.result.won,'signing up or won · '+n.result.inDemo+' churches in Demo now',[['Lost',n.result.lost],['Had a system',n.result.lostHadSystem]]));
        out.appendChild(g);
        var g2=make('div','sales-crm-rgrid two');
        var f=make('section','card'); f.appendChild(make('h3','','Where churches stop')); f.appendChild(make('div','sub','Step by step, in the period'));
        var top=Math.max(1,n.speed.added,n.demos.booked);
        f.appendChild(bars([['Added',n.speed.added/top*100,String(n.speed.added)],['Reached',n.speed.reached/top*100,String(n.speed.reached)],['Demo booked',n.demos.booked/top*100,String(n.demos.booked)],['Demo done',n.demos.done/top*100,String(n.demos.done),true],['Signing up',n.result.signingUp/top*100,String(n.result.signingUp),true]]));
        if(n.demos.moved) f.appendChild(make('p','beta-form-help',n.demos.moved+' demo'+(n.demos.moved===1?' was':'s were')+' moved.'));
        g2.appendChild(f);
        var c=make('section','card'); c.appendChild(make('h3','','Which way gets an answer')); c.appendChild(make('div','sub','Share of contacts with a reply'));
        var ch=n.channels;
        c.appendChild(bars([['Calls',ch.callRate,pc(ch.callRate)+' · '+ch.callsReached+'/'+ch.calls],['WhatsApp',ch.whatsappRate,pc(ch.whatsappRate)+' · '+ch.whatsappReplies+'/'+ch.whatsapp],['Email',ch.emailRate,pc(ch.emailRate)+' · '+ch.emailReplies+'/'+ch.emails,true],['Notes',ch.noteRate,pc(ch.noteRate)+' written',true]]));
        g2.appendChild(c); out.appendChild(g2);
        if((n.hours||[]).length||(n.days||[]).length){ var g3=make('div','sales-crm-rgrid two');
          var h=make('section','card'); h.appendChild(make('h3','','When churches answer · by hour')); 
          var best=(n.hours||[]).slice().sort(function(a,b){ return b.rate-a.rate; })[0];
          h.appendChild(bars((n.hours||[]).map(function(x){ return [String(x.h).padStart(2,'0')+':00',x.rate,x.rate+'% · '+x.calls,best&&x.rate<best.rate-15]; })));
          if(!(n.hours||[]).length) h.appendChild(make('p','beta-form-help','Not enough calls in this period yet to compare hours.'));
          var dy=make('section','card'); dy.appendChild(make('h3','','By day')); dy.appendChild(make('div','sub','Answered calls'));
          dy.appendChild(bars((n.days||[]).map(function(x){ return [x.day,x.rate,x.rate+'% · '+x.calls]; })));
          g3.appendChild(h); g3.appendChild(dy); out.appendChild(g3); }
        if(d.perRep&&d.perRep.length){ var t=make('section','card'); t.appendChild(make('h3','','Each rep')); t.appendChild(make('div','sub','Only you see this'));
          var rr=make('div','rows'); d.perRep.forEach(function(r){ rr.appendChild(illoRow('ob-profile',r.name,r.entries+' entries · calls '+pc(r.callRate)+' answered · '+r.demosBooked+' demos booked, '+r.demosDone+' done · '+r.signingUp+' signing up · '+r.won+' won · notes '+pc(r.noteRate))); }); t.appendChild(rr); out.appendChild(t); }
        // CHUR AI's reading
        var rd=make('section','card sales-crm-reading'); var hd=make('div','sales-crm-head'); hd.appendChild(make('h3','','CHUR AI reads it')); var wbtn=make('button','btn ghost'); wbtn.type='button'; wbtn.appendChild(icon('sparkles')); wbtn.appendChild(document.createTextNode(d.reading?' Write again':' Write the reading')); if(!d.aiOn) wbtn.hidden=true; hd.appendChild(wbtn); rd.appendChild(hd);
        if(d.reading){ var r=d.reading; rd.appendChild(make('div','sub','Written '+whenLabel(d.readingAt)+' from the figures above; every point carries its figure.'));
          rd.appendChild(make('h4','','What the numbers say')); rd.appendChild(make('p','',r.said||''));
          [['What works',r.works],['Work on',r.workOn],['This week',r.week]].forEach(function(sec){ if(!(sec[1]||[]).length) return; rd.appendChild(make('h4','',sec[0])); var ul=make('ul'); sec[1].forEach(function(x){ ul.appendChild(make('li','',x)); }); rd.appendChild(ul); });
        } else rd.appendChild(make('p','beta-form-help',d.aiOn?'Press Write the reading: CHUR AI reads the figures above and says what works, what to work on and three moves for this week.':'The CRM\u2019s AI is not switched on.'));
        wbtn.addEventListener('click',function(){ wbtn.disabled=true; wbtn.lastChild.textContent=' Reading the figures…';
          request('/ai/review',{method:'POST',body:{period:per.value,rep:rep?rep.value:''}}).then(show).catch(function(err){ toast(err.message||'Could not write it'); wbtn.disabled=false; wbtn.lastChild.textContent=' Write the reading'; }); });
        out.appendChild(rd);
      }
      function load(){ clear(out); out.appendChild(make('p','table-count-note','Loading the numbers…')); request('/ai/review?period='+encodeURIComponent(per.value)+(rep&&rep.value?'&rep='+encodeURIComponent(rep.value):'')).then(show).catch(function(err){ clear(out); out.appendChild(make('p','table-count-note',err.message||'Could not load it')); }); }
      per.addEventListener('change',load); if(rep) rep.addEventListener('change',load); load();
    }
    function openHealth(){
      var p=openPanel('Lead health','Every open church should have a rep, a next step and a recent try. These are the ones that do not, and where the pipeline needs work.','CRM'); p.focus();
      var tools=null, repSel=null;
      if(state.role==='OWNER'){ tools=make('div','beta-tools inline-action-card'); var rf=make('label','field'); rf.appendChild(make('span','','Whose churches')); repSel=make('select');
        [['','Everyone']].concat(state.reps.filter(function(r){ return r.canSignIn||r.openLeads; }).map(function(r){ return [r.email,r.fullName]; })).forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; repSel.appendChild(op); });
        rf.appendChild(repSel); tools.appendChild(rf); p.shell.appendChild(tools); repSel.addEventListener('change',paint); }
      var body=make('div'); p.shell.appendChild(body);
      var KINDS=[['noRep','No rep','Nobody owns it, so nobody calls'],['overdue','Step overdue','The planned step is more than a day late'],['notContacted','Not contacted in 2 days','Added more than 2 days ago and nothing tried yet'],
        ['unreachable','3+ tries, no answer','Try another way: a visit, an email or Facebook'],['demoStalled','Demo with no outcome','In Demo and nothing logged for 7 days'],['quiet','Quiet for 14 days','Nothing logged for two weeks']];
      function card(title, help, host){ var c=make('section','card'); c.style.marginBottom='12px'; var h=make('div','sales-crm-head'); h.appendChild(make('h3','',title)); c.appendChild(h); if(help) c.appendChild(make('p','beta-form-help',help)); var r=make('div','rows'); c.appendChild(r); (host||body).appendChild(c); return r; }
      function pct(a,b){ return b?Math.round(a/b*100)+'%':'—'; }
      function hours(h){ return h===null||h===undefined?'—':h<1?'under an hour':h<48?Math.round(h)+' h':Math.round(h/24)+' days'; }
      // one part at a time (founder 2026-10-17: 'how can we make lead health not to be long list'): the leaks first, as
      // one row each; a row opens its churches, five at a time
      var VIEWS=[['leaks','Leaks'],['stall','Where they stall'],['speed','Speed and calls'],['team','Capacity'],['data','Lost and missing'],['regions','Provinces']];
      var view='leaks', last=null;
      var pills=make('div','page-pills sales-crm-views'); pills.setAttribute('role','tablist'); pills.setAttribute('aria-label','Lead health'); pills.style.margin='0 0 12px';
      p.shell.insertBefore(pills,body);
      function paintPills(){ clear(pills); VIEWS.forEach(function(v){ var on=view===v[0]; var b=make('button','page-pill'+(on?' on':'')); b.type='button'; b.setAttribute('role','tab'); b.setAttribute('aria-selected',on?'true':'false'); b.appendChild(document.createTextNode(v[1]));
        if(v[0]==='leaks'&&last){ var n=Object.keys(last.leakCount).reduce(function(t,k){ return t+last.leakCount[k]; },0); b.appendChild(make('b','',n)); }
        b.addEventListener('click',function(){ if(on) return; view=v[0]; paintPills(); show(); }); pills.appendChild(b); }); }
      // the churches go into the list itself, after the leak's row and indented, five at a time; `added` keeps them to remove
      function churchRows(list, after, from, added){
        var at=after;
        list.slice(from,from+5).forEach(function(l){ var row=illoRow('ob-church',l.churchName,[l.detail,l.ownerName,l.city].filter(Boolean).join(' · '),make('em','stw late','Open'));
          row.style.cssText+=';cursor:pointer;margin-left:24px'; row.setAttribute('role','button'); row.tabIndex=0; var go=function(){ openLead(l.id); };
          row.addEventListener('click',go); row.addEventListener('keydown',function(ev){ if(ev.key==='Enter'){ ev.preventDefault(); go(); } });
          at.parentNode.insertBefore(row,at.nextSibling); at=row; added.push(row); });
        if(list.length>from+5){ var wrap=make('p','table-count-note'); wrap.style.marginLeft='24px'; var rest=list.length-from-5; var more=make('button','btn ghost',rest<=5?'Show the other '+rest:'Show 5 more of '+rest); more.type='button'; wrap.appendChild(more);
          more.addEventListener('click',function(){ wrap.remove(); added.splice(added.indexOf(wrap),1); churchRows(list,at,from+5,added); }); at.parentNode.insertBefore(wrap,at.nextSibling); added.push(wrap); }
      }
      function show(){
        var d=last; if(!d) return; clear(body);
        if(view==='leaks'){
          var sum=card('Leaks', d.totals.open+' open churches · '+d.totals.neverTried+' not tried yet · '+d.totals.won+' won · '+d.totals.lost+' lost. Tap a leak to see its churches.');
          var total=0;
          KINDS.forEach(function(k){ if(k[0]==='noRep'&&repSel===null) return; var list=d.leaks[k[0]]||[]; var n=list.length; total+=n;
            var tag=make('em','stw '+(n?(k[0]==='quiet'||k[0]==='notContacted'?'wait':'late'):'ok'),n?String(n):'None');
            var row=illoRow(n?'ob-bell':'ob-cert',k[1],k[2],tag); sum.appendChild(row);
            if(!n) return;
            var open=null; row.style.cursor='pointer'; row.setAttribute('role','button'); row.tabIndex=0; row.setAttribute('aria-expanded','false');
            var toggle=function(){ if(open){ open.forEach(function(n){ n.remove(); }); open=null; row.setAttribute('aria-expanded','false'); return; }
              open=[]; churchRows(list,row,0,open); row.setAttribute('aria-expanded','true'); };
            row.addEventListener('click',toggle); row.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); toggle(); } }); });
          if(!total) sum.appendChild(make('p','table-count-note','Nothing is leaking. Every open church has a rep, a step on time and a recent try.'));
        }
        if(view==='stall'){
          var c=d.cohort; var fr=card('Where churches stall','Churches added in the last 90 days, how far they got, and how long the open ones have sat in their stage.');
          fr.appendChild(illoRow('ob-people',c.added+' added → '+c.tried+' tried ('+pct(c.tried,c.added)+') → '+c.reached+' reached ('+pct(c.reached,c.added)+') → '+c.demo+' demo ('+pct(c.demo,c.added)+') → '+c.won+' won ('+pct(c.won,c.added)+')','The last 90 days',make('em','stw '+(c.added&&c.tried/c.added<0.8?'late':'ok'),pct(c.tried,c.added)+' tried')));
          d.stages.filter(function(s){ return s.n&&s.stage!=='WON'&&s.stage!=='LOST'; }).forEach(function(s){
            fr.appendChild(illoRow('ob-cal',labelOf(STAGES,s.stage)+' · '+s.n,'Half have been here '+(s.medianDays===null?'—':s.medianDays+' days')+' or longer',make('em','stw '+(s.medianDays>14?'late':s.medianDays>7?'wait':'ok'),(s.medianDays===null?'—':s.medianDays+' d')))); });
        }
        if(view==='speed'){
          var sp=card('Speed to first contact','How long a new church waits for its first call, WhatsApp, email or visit. Aim: within 48 hours.');
          d.speed.bySource.concat(d.speed.byRep.map(function(x){ return Object.assign({},x,{source:x.rep,isRep:true}); })).forEach(function(x){
            sp.appendChild(illoRow(x.isRep?'ob-profile':'ob-globe',x.source,x.leads+' added · '+(x.tried?x.tried+' tried · half within '+hours(x.medianHours):'none tried yet'),make('em','stw '+(x.leads&&x.within48h/x.leads>=0.8?'ok':'late'),pct(x.within48h,x.leads)+' in 48 h'))); });
          if(d.pickup.length){ var pk=card('Calls answered','Calls in the last 30 days. A low rate means calling at better times, or WhatsApp first.');
            d.pickup.forEach(function(x){ pk.appendChild(illoRow('ob-call',x.rep,x.reached+' of '+x.calls+' calls answered',make('em','stw '+(x.rate>=50?'ok':'wait'),x.rate+'%'))); }); }
        }
        if(view==='team'){
          var cp=card('Capacity','Steps due this week against what each person got through last week. Too many means churches will wait: share them out or hire.');
          if(!d.capacity.length) cp.appendChild(make('p','table-count-note','No one owns churches yet'));
          d.capacity.forEach(function(x){ cp.appendChild(illoRow('ob-profile',x.rep,x.open+' open · '+x.dueWeek+' steps due this week ('+x.perDay+' a day) · '+x.doneWeek+' done last week ('+x.donePerDay+' a day)',make('em','stw '+(x.overloaded?'late':'ok'),x.overloaded?'Too many':'OK'))); });
        }
        if(view==='data'){
          var lo=card('Why churches are lost','Chosen when a church is marked lost.');
          if(!d.lost.length) lo.appendChild(illoRow('ob-cert','Nothing lost yet','',make('em','stw ok','0')));
          d.lost.forEach(function(x){ lo.appendChild(illoRow('ob-more',x.label,x.n+' church'+(x.n===1?'':'es'),make('em','stw off',String(x.n)))); });
          var g=d.gaps; var gp=card('Missing information','On open churches. Size lets reps call the big churches first; interest shows which plan to show.');
          [['ob-church','Size not known',g.noSize],['ob-coins','Plan interest unsure',g.unsureInterest],['ob-call','No phone or email',g.noContact],['ob-globe','No province',g.noRegion]].forEach(function(x){
            gp.appendChild(illoRow(x[0],x[1],x[2]+' of '+g.open+' open churches',make('em','stw '+(x[2]?(x[2]/Math.max(1,g.open)>0.3?'late':'wait'):'ok'),pct(x[2],g.open)))); });
        }
        if(view==='regions'){
          var rg=card('By province','Where the leaks are, to plan the next reps.');
          if(!d.regions.length) rg.appendChild(make('p','table-count-note','No churches yet'));
          d.regions.forEach(function(x){ var bad=x.neverTried+x.overdue+x.noRep; rg.appendChild(illoRow('ob-globe',x.province,x.open+' open · '+x.won+' won · '+x.neverTried+' not tried · '+x.overdue+' overdue'+(x.noRep?' · '+x.noRep+' no rep':''),make('em','stw '+(bad?'wait':'ok'),bad?bad+' to fix':'OK'))); });
        }
      }
      function paint(){
        clear(body); body.appendChild(make('p','table-count-note','Loading…'));
        request('/health'+(repSel&&repSel.value?'?rep='+encodeURIComponent(repSel.value):'')).then(function(d){ last=d; paintPills(); show(); })
          .catch(function(err){ clear(body); body.appendChild(make('p','table-count-note',err.message||'Could not load lead health')); });
      }
      paintPills();
      paint();
    }
    function openReport(){
      var p=openPanel('Pipeline report','Where leads are, how they convert, and why they are lost. Leads older than 45 days count towards conversion.','CRM'); p.focus();
      var body=make('div','sunset-overview'); p.shell.appendChild(body);
      var repSel=null, monthsSel=null;
      var tools=make('div','beta-tools inline-action-card');
      if(state.role==='OWNER'){ var rf=make('label','field'); rf.appendChild(make('span','','Whose leads')); repSel=make('select'); [['','Everyone']].concat(state.reps.map(function(r){ return [r.email,r.fullName]; })).forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; repSel.appendChild(op); }); repSel.value=state.owner&&state.owner!=='unassigned'?state.owner:''; rf.appendChild(repSel); tools.appendChild(rf); }
      var mf=make('label','field'); mf.appendChild(make('span','','Months')); monthsSel=make('select'); [['3','Last 3 months'],['6','Last 6 months'],['12','Last 12 months']].forEach(function(o){ var op=document.createElement('option'); op.value=o[0]; op.textContent=o[1]; monthsSel.appendChild(op); }); monthsSel.value='6'; mf.appendChild(monthsSel); tools.appendChild(mf);
      var csvBtn=make('button','btn ghost'); csvBtn.type='button'; csvBtn.appendChild(icon('download')); csvBtn.appendChild(document.createTextNode(' Leads CSV')); csvBtn.addEventListener('click',function(){ download('/leads/export.csv'+(repSel&&repSel.value?'?owner='+encodeURIComponent(repSel.value):''),'churpay-leads.csv'); }); tools.appendChild(csvBtn);
      p.shell.insertBefore(tools,body);
      function paint(d){
        clear(body);
        var open=['NEW','CONTACTED','DEMO','ONBOARDING','TRIAL'].reduce(function(n,k){ return n+(d.stages[k]||0); },0); var total=open+(d.stages.WON||0)+(d.stages.LOST||0);
        if(d.target){ var t=d.target; var goal=make('section','card sales-crm-target'); goal.appendChild(make('h3','',monthLabel(t.month)+' target')); goal.appendChild(make('div','sub',t.target?'Paid churches this month against the target, and what the open pipeline is likely to add':'No target set yet. The owner sets it under Sales team › Edit.'));
          goal.appendChild(bigEl(String(t.won),(t.target?'of '+t.target+' paid church'+(t.target===1?'':'es'):'paid church'+(t.won===1?'':'es'))+' · forecast '+t.forecast));
          var gr=make('div','rows sales-crm-target-rows');
          gr.appendChild(illoRow('ob-coins','Won this month',t.won+' paid church'+(t.won===1?'':'es'),make('em','stw '+(t.won?'ok':'off'),String(t.won))));
          gr.appendChild(illoRow('ob-cal','Likely from the open pipeline','Weighted by stage: demo 30%, onboarding 60%, trial 80%',make('em','stw wait','+'+t.likely)));
          gr.appendChild(illoRow('il-growth',t.target?(t.gap?t.gap+' to go':'Target reached'):'Forecast',t.target?'Forecast for the month: '+t.forecast+' of '+t.target:'Forecast for the month: '+t.forecast,make('em','stw '+(t.target&&t.forecast>=t.target?'ok':'late'),t.target&&t.forecast>=t.target?'On track':(t.target?'Behind':'–'))));
          goal.appendChild(gr); body.appendChild(goal); }
        var grid=make('div','nv-grid hy'); if(d.target) grid.classList.add('hy2');
        var pipe=cardEl('Pipeline',d.rep?(state.role==='OWNER'?'Leads owned by '+((state.reps.filter(function(r){ return r.email===d.rep; })[0]||{}).fullName||d.rep):'Your leads'):'Every lead'); pipe.appendChild(bigEl(String(open),'open lead'+(open===1?'':'s')+' · '+total+' in all'));
        var pr=make('div','rows'); STAGES.forEach(function(st){ var n=d.stages[st[0]]||0; var row=illoRow(st[0]==='WON'?'ob-coins':(st[0]==='LOST'?'ob-more':(st[0]==='DEMO'?'ob-laptop':'ob-church')),st[1],total?Math.round(n/total*100)+'% of all leads':'',make('em','stw '+(st[0]==='WON'?'ok':(st[0]==='LOST'?'off':'wait')),String(n))); pr.appendChild(row); });
        pipe.appendChild(pr); grid.appendChild(pipe);
        var conv=cardEl('Conversion','Leads older than 45 days: won, lost, or still open'); conv.appendChild(bigEl(d.conversion.rate===null?'–':d.conversion.rate+'%','won of '+d.conversion.total+' lead'+(d.conversion.total===1?'':'s')));
        var cr=make('div','rows'); cr.appendChild(illoRow('ob-coins','Won',d.conversion.won+' church'+(d.conversion.won===1?'':'es')+(d.conversion.avgDaysToWon?' · '+d.conversion.avgDaysToWon+' days from first contact on average':''),make('em','stw ok',String(d.conversion.won))));
        cr.appendChild(illoRow('ob-more','Lost',(d.conversion.total?Math.round(d.conversion.lost/d.conversion.total*100):0)+'% of those leads',make('em','stw off',String(d.conversion.lost))));
        cr.appendChild(illoRow('ob-bell','Still open','Older than 45 days and not yet decided',make('em','stw wait',String(Math.max(0,d.conversion.total-d.conversion.won-d.conversion.lost)))));
        conv.appendChild(cr); grid.appendChild(conv);
        var lost=cardEl('Why we lose','Reasons given when a lead is marked lost'); var lr=make('div','rows');
        if(!d.lostReasons.length) lr.appendChild(illoRow('ob-cert','Nothing lost yet','Reasons show here as leads are marked lost'));
        d.lostReasons.forEach(function(r){ lr.appendChild(illoRow('ob-more',r.reason.charAt(0).toUpperCase()+r.reason.slice(1),r.n+' lead'+(r.n===1?'':'s'),make('em','stw off',String(r.n)))); });
        lost.appendChild(lr); grid.appendChild(lost); body.appendChild(grid);

        var grid2=make('div','nv-grid hy2');
        var mo=cardEl('Month by month','New leads, won and lost, in church time'); var mr=make('div','rows');
        d.monthly.slice().reverse().forEach(function(m){ mr.appendChild(illoRow('ob-cal',monthLabel(m.month),m.created+' new · '+m.won+' won · '+m.lost+' lost',make('em','stw '+(m.won?'ok':'off'),m.won+' won'))); });
        mo.appendChild(mr); grid2.appendChild(mo);
        var src=cardEl('Where leads come from','And how many of each were won'); var sr=make('div','rows');
        if(!d.sources.length) sr.appendChild(illoRow('ob-globe','No leads yet',''));
        d.sources.forEach(function(x){ sr.appendChild(illoRow('ob-globe',labelOf(SOURCES,x.source)||x.source,x.n+' lead'+(x.n===1?'':'s')+' · '+x.won+' won',make('em','stw '+(x.won?'ok':'wait'),x.n?Math.round(x.won/x.n*100)+'%':'0%'))); });
        src.appendChild(sr); grid2.appendChild(src);
        var act=cardEl('Activity · 30 days','Calls, WhatsApps, visits, demos, emails and notes logged'); var ar=make('div','rows'); var totalActs=d.activity.reduce(function(n,a){ return n+a.n; },0);
        if(!d.activity.length) ar.appendChild(illoRow('ob-bell','Nothing logged in the last 30 days','Log calls and visits from a lead'));
        d.activity.forEach(function(a){ var k=KINDS[a.kind]||KINDS.NOTE; ar.appendChild(illoRow(KIND_ILLO[a.kind]||'ob-cert',k[1],totalActs?Math.round(a.n/totalActs*100)+'% of activity':'',make('em','stw wait',String(a.n)))); });
        act.appendChild(ar); grid2.appendChild(act); body.appendChild(grid2);

        if(d.byRep&&d.byRep.length){
          var team=make('section','card'); team.style.marginTop='14px'; team.appendChild(make('h3','','By rep')); team.appendChild(make('div','sub','Open leads, wins and how active each person has been'));
          var wrap=make('div'); wrap.style.overflowX='auto'; var table=make('table','tbl full'); var thead=make('thead'); var hr=make('tr'); [['Rep',''],['Open','r'],['Won',''+'r'],['Won · 30d','r'],['Lost','r'],['Activity · 30d','r']].forEach(function(h){ var th=make('th',h[1],h[0]); hr.appendChild(th); }); thead.appendChild(hr); table.appendChild(thead);
          var tb=make('tbody'); d.byRep.forEach(function(r){ var tr=make('tr'); tr.appendChild(make('td','',r.name||r.email)); [r.open,r.won,r.won30d,r.lost,r.activities30d].forEach(function(v){ tr.appendChild(make('td','r',String(v||0))); }); tb.appendChild(tr); }); table.appendChild(tb); wrap.appendChild(table); team.appendChild(wrap); body.appendChild(team);
        }
      }
      function run(){ clear(body); body.appendChild(make('p','table-count-note','Working it out')); var qs='?months='+monthsSel.value+(repSel&&repSel.value?'&rep='+encodeURIComponent(repSel.value):''); request('/report'+qs).then(paint).catch(function(err){ clear(body); body.appendChild(make('p','table-count-note',"Couldn't build the report. "+(err.message||''))); }); }
      if(repSel) repSel.addEventListener('change',run); monthsSel.addEventListener('change',run); run();
    }

    /* ---- hand leads nobody owns to one person, in one go (owner only) ---- */
    // first steps for churches with nothing planned, ten a day from the next working day
    /* Call list (founder 2026-10-12): every church with a phone whose step is due today or overdue, one after another,
       the biggest churches first. No answer and voicemail log in one tap with the next step filled in; an answered call
       or a booked demo opens the usual form, and the list moves on. */
    function callList(){
      var qs='?view=week'+(state.role==='OWNER'&&state.owner?'&owner='+encodeURIComponent(state.owner):'');
      request('/leads'+qs).then(function(d){
        var endToday=new Date(); endToday.setHours(23,59,59,999);
        var SIZE_ORDER={LARGE:0,MEDIUM:1,SMALL:3};
        var due=(d.leads||[]).filter(function(l){ return !closed(l)&&String(l.phone||'').replace(/\D/g,'').length>=9&&l.nextStepAt&&new Date(l.nextStepAt)<=endToday; })
          .sort(function(a,b){ var la=new Date(a.nextStepAt)<Date.now()-864e5?0:1, lb=new Date(b.nextStepAt)<Date.now()-864e5?0:1; if(la!==lb) return la-lb;
            var sa=SIZE_ORDER[a.sizeBand]!=null?SIZE_ORDER[a.sizeBand]:2, sb=SIZE_ORDER[b.sizeBand]!=null?SIZE_ORDER[b.sizeBand]:2; if(sa!==sb) return sa-sb;
            return new Date(a.nextStepAt)-new Date(b.nextStepAt); });
        var p=openPanel('Call list','Today’s calls, one after another: the biggest churches first.','Calls'); p.focus(); p.onClose=function(){ load(); };
        var body=make('div','card sunset-overview sales-crm-calllist'); p.shell.appendChild(body); var i=0, done=0;
        function inTomorrow(){ var t=new Date(Date.now()+864e5); t.setHours(10,0,0,0); return t.toISOString(); }
        function quick(l, outcome, label, nextStep, nextAt){
          sendOrQueue({path:'/leads/'+l.id+'/activities',body:{kind:'CALL',outcome:outcome,note:'',nextStep:nextStep,nextStepAt:nextAt},label:label+' · '+l.churchName,at:Date.now()})
            .then(function(r){ toast(r&&r.queued?'No signal: saved on this phone':label+' · logged'); }).catch(function(err){ toast(err.message||'Could not log that'); });
          done+=1; i+=1; paint();
        }
        function paint(){
          clear(body);
          if(i>=due.length){ body.appendChild(illoRow('ob-cert',due.length?'That is everyone for today':'No calls due today',due.length?(done+' logged. Close this to see the pipeline.'):'Steps due today with a phone number show here.')); return; }
          var l=due[i];
          body.appendChild(make('p','sales-crm-fine','Call '+(i+1)+' of '+due.length+(new Date(l.nextStepAt)<Date.now()-864e5?' · overdue':'')));
          var h=make('h3','',l.churchName); body.appendChild(h);
          body.appendChild(make('p','sub',[l.contactName&&(l.contactName+(l.contactRole?' · '+l.contactRole:'')),l.town||l.area,l.sizeBand==='LARGE'?'500+ members':l.sizeBand==='MEDIUM'?'100 – 499 members':l.sizeBand==='SMALL'?'Under 100 members':''].filter(Boolean).join(' · ')));
          body.appendChild(make('p','beta-form-help',l.nextStep||'Call them'));
          var reach=make('div','sales-crm-quick');
          var tel=make('a','btn primary'); tel.href='tel:'+String(l.phone).replace(/[^\d+]/g,''); tel.appendChild(icon('phone')); tel.appendChild(document.createTextNode(' Call '+l.phone)); reach.appendChild(tel);
          var wa=make('a','btn ghost'); wa.href='https://wa.me/'+String(l.phone).replace(/\D/g,'').replace(/^0/,'27'); wa.target='_blank'; wa.rel='noopener'; wa.appendChild(icon('brand-whatsapp')); wa.appendChild(document.createTextNode(' WhatsApp')); reach.appendChild(wa);
          body.appendChild(reach);
          body.appendChild(make('p','sales-crm-fine','What happened?'));
          var acts=make('div','sales-crm-quick');
          function b(lbl,ic,cls,fn){ var x=make('button','btn '+cls); x.type='button'; x.appendChild(icon(ic)); x.appendChild(document.createTextNode(' '+lbl)); x.addEventListener('click',fn); acts.appendChild(x); }
          b('Answered','phone','primary',function(){ var lead=l; done+=1; i+=1; paint(); openLead(lead.id,{log:['CALL','REACHED','Called']}); });
          b('Demo booked','calendar-plus','ghost',function(){ var lead=l; done+=1; i+=1; paint(); openLead(lead.id,{log:['CALL','BOOKED','Demo booked']}); });
          b('No answer','phone-off','ghost',function(){ quick(l,'NO_ANSWER','No answer','Call again',inTomorrow()); });
          b('Left voicemail','phone-pause','ghost',function(){ quick(l,'VOICEMAIL','Left voicemail','WhatsApp: follow up on the voicemail',new Date(Date.now()+3600e3).toISOString()); });
          b('Skip','player-skip-forward','ghost',function(){ i+=1; paint(); });
          body.appendChild(acts);
        }
        paint();
      }).catch(function(err){ toast(err.message||'Could not load the calls'); });
    }
    function planFirst(){
      var reps=(state.reps||[]).filter(function(r){ return r.active; });
      var fields=state.role==='OWNER'?[{key:'ownerEmail',label:'Whose churches',type:'select',value:state.owner&&state.owner!=='unassigned'?state.owner:(reps[0]&&reps[0].email)||'',options:reps.map(function(r){ return {value:r.email,label:r.fullName}; })}]:[];
      formPanel({title:'Plan the churches with no step',detail:'Each gets a first step in the coming working days, ten a day from 09:00: a call when there is a phone, an email when there is only an email, a visit when there is neither. They then show in This week.',mode:'CRM',submitText:'Plan them',fields:fields})
        .then(function(v){ if(!v) return; return request('/leads/plan-first-steps',{method:'POST',body:{ownerEmail:v.ownerEmail}}).then(function(r){ toast(r.planned?r.planned+' church'+(r.planned===1?'':'es')+' planned':'Nothing to plan'); load(); }); })
        .catch(function(err){ toast(err.message||'Could not plan them'); });
    }
    // a day of visits: pick an area, tick the churches in visiting order, choose the day and the first time
    function planVisits(){
      var q=state.role==='OWNER'&&state.owner&&state.owner!=='unassigned'?'?owner='+encodeURIComponent(state.owner):'';
      request('/visits/areas'+q).then(function(d){
        var p=openPanel('Plan visits','Visits sell: one visit is often a demo. Pick an area, tick up to 12 churches in the order you will drive, then choose the day.','Visits'); p.focus(); p.onClose=function(){ load(); };
        var body=make('div','card sunset-overview'); p.shell.appendChild(body);
        if(!d.areas.length){ body.appendChild(make('p','sub','No open churches to visit.')); return; }
        var areaSel=make('select'); d.areas.forEach(function(a,i){ var o=make('option','',a.area+' · '+a.count); o.value=String(i); areaSel.appendChild(o); });
        var af=make('label','field'); af.appendChild(make('span','','Area')); af.appendChild(areaSel); body.appendChild(af);
        var list=make('div','rows sales-crm-visit-list'); body.appendChild(list); var picked=[];
        function paint(){ clear(list); picked=[]; var a=d.areas[Number(areaSel.value)];
          a.leads.forEach(function(l){ var row=make('label','sales-crm-visit-row'); var cb=make('input'); cb.type='checkbox'; cb.addEventListener('change',function(){ if(cb.checked){ if(picked.length>=12){ cb.checked=false; toast('Twelve visits is a full day'); return; } picked.push(l.id); } else picked=picked.filter(function(x){ return x!==l.id; }); num.textContent=cb.checked?String(picked.indexOf(l.id)+1):''; renumber(); });
            var num=make('b','sales-crm-visit-num',''); var txt=make('span'); txt.appendChild(make('strong','',l.churchName)); txt.appendChild(make('small','',[l.area,l.nextStep?(l.nextStep+(l.nextStepAt?' · '+whenLabel(l.nextStepAt):'')):'No step'].filter(Boolean).join(' · ')));
            row.appendChild(cb); row.appendChild(num); row.appendChild(txt); row.setAttribute('data-id',l.id); list.appendChild(row); }); }
        function renumber(){ list.querySelectorAll('.sales-crm-visit-row').forEach(function(r){ var i=picked.indexOf(r.getAttribute('data-id')); r.querySelector('.sales-crm-visit-num').textContent=i>=0?String(i+1):''; }); }
        areaSel.addEventListener('change',paint); paint();
        var foot=make('div','beta-tools inline-action-card'); var dayF=make('label','field'); dayF.appendChild(make('span','','Day')); var dayI=make('input'); dayI.type='date'; var tm=new Date(Date.now()+864e5); dayI.value=tm.toLocaleDateString('en-CA',{timeZone:ZONE}); dayF.appendChild(dayI);
        var tf=make('label','field'); tf.appendChild(make('span','','First visit')); var ti=make('input'); ti.type='time'; ti.value='09:00'; tf.appendChild(ti);
        var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('route')); go.appendChild(document.createTextNode(' Book the visits')); foot.appendChild(dayF); foot.appendChild(tf); foot.appendChild(go); body.appendChild(foot);
        var out=make('div'); body.appendChild(out);
        go.addEventListener('click',function(){ if(!picked.length){ toast('Tick the churches to visit'); return; }
          request('/visits/plan',{method:'POST',body:{leadIds:picked,date:dayI.value,start:ti.value}}).then(function(r){ clear(out);
            // an hour each with the driving between, around the demos already booked (founder 2026-10-22)
            out.appendChild(make('p','sub',r.planned+' visit'+(r.planned===1?'':'s')+' booked around what you already have, with driving time between them. They show in your list and the calendar on the day.'));
            if(r.visits&&r.visits.length){ var vr=make('div','rows'); r.visits.forEach(function(v){ vr.appendChild(illoRow('ob-car',dayTime(v.at),v.churchName)); }); out.appendChild(vr); }
            var a=make('a','btn primary'); a.href=r.route; a.target='_blank'; a.rel='noopener'; a.appendChild(icon('map-route')); a.appendChild(document.createTextNode(' Open the route in Google Maps')); out.appendChild(a);
            toast('Visits booked'); picked=[]; renumber(); list.querySelectorAll('input').forEach(function(c){ c.checked=false; }); }).catch(function(err){ toast(err.message||'Could not book the visits'); }); });
      }).catch(function(err){ toast(err.message||'Could not load the areas'); });
    }
    function openAssign(){
      var p=openPanel('Assign leads','Open leads with no rep yet — demo bookings and website enquiries land here. Tick the ones to hand over.','Owner only'); p.focus(); p.onClose=function(){ load(); };
      var card=make('div','card sunset-overview'); card.appendChild(make('h3','','Leads with no rep')); var list=make('div','rows'); card.appendChild(list);
      var foot=make('div','beta-tools inline-action-card'); foot.style.marginTop='14px';
      var field=make('label','field'); field.appendChild(make('span','','Give them to')); var sel=make('select'); state.reps.filter(function(r){ return r.active; }).sort(function(a,b){ return (b.canSignIn?1:0)-(a.canSignIn?1:0); }).forEach(function(r){ var o=make('option','',r.fullName); o.value=r.email; sel.appendChild(o); }); field.appendChild(sel); // reps first: handing over is the usual reason to be here
      var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('user-check')); go.appendChild(document.createTextNode(' Assign')); foot.appendChild(field); foot.appendChild(go); card.appendChild(foot); p.shell.appendChild(card);
      request('/leads?view=all&owner=unassigned').then(function(data){
        var open=(data.leads||[]).filter(function(l){ return l.stage!=='WON'&&l.stage!=='LOST'; });
        if(!open.length){ list.appendChild(illoRow('ob-people','Every open lead has a rep','New demo bookings land here')); go.disabled=true; return; }
        open.forEach(function(l){ var box=make('input'); box.type='checkbox'; box.checked=true; box.value=l.id; box.setAttribute('aria-label','Assign '+l.churchName); var r=illoRow(l.stage==='DEMO'?'ob-cal':'ob-church',l.churchName,[l.contactName,labelOf(SOURCES,l.source),nextStepText(l)].filter(function(x){ return x&&x!=='-'; }).join(' · '),box); var lab=make('label'); lab.className='sales-crm-pick'; while(r.firstChild) lab.appendChild(r.firstChild); list.appendChild(lab); });
      }).catch(function(err){ toast(err.message||'Could not load the leads'); });
      go.addEventListener('click',function(){ var ids=Array.prototype.slice.call(list.querySelectorAll('input:checked')).map(function(b){ return b.value; }); if(!ids.length){ toast('Tick at least one lead'); return; }
        request('/leads/assign',{method:'POST',body:{ownerEmail:sel.value,leadIds:ids}}).then(function(res){ toast(res.assigned+' lead'+(res.assigned===1?'':'s')+' assigned'); p.close(null); }).catch(function(err){ toast(err.message||'Could not assign'); }); });
    }

    /* ---- the lead page ---- */
    function openLead(leadId, how){
      var pendingLog=how&&how.log, pendingDo=how&&how.doStep, pendingPostpone=how&&how.postpone;
      var p=openPanel('Loading…','', ''); p.panel.classList.add('sales-crm-lead'); p.focus(); p.onClose=function(){ if(openLeadLive&&openLeadLive.panel===p.panel) openLeadLive=null; load(); askWhatHappened(); };
      var body=make('div','sales-crm-lead-body sunset-overview'); p.shell.appendChild(body);
      // the promised step, ready to do: a message opens the message picker with the templates, anything else its Done form
      function doPlanned(lead){
        var st=String(lead.nextStep||''), wa=waLink(lead.phone);
        if(/whats\s*app|\bmessage|\btext\b|\bsend\b/i.test(st)&&!/e-?mail/i.test(st)&&wa) return openMessagePicker(state,lead,'WHATSAPP',function(note){ logActivity(lead,'WHATSAPP','REACHED','WhatsApp',note); });
        if(/e-?mail|\bquote|\bproposal|\bpricing/i.test(st)&&lead.email) return openMessagePicker(state,lead,'EMAIL',function(note){ logActivity(lead,'EMAIL','','Email',note); },function(){ refresh(); });
        var planned=doneActionFor(lead.nextStep); if(planned) logActivity(lead,planned[0],planned[1],planned[2]);
      }
      function paint(data){
        var lead=data.lead, acts=data.activities||[]; clear(body);
        p.title.textContent=lead.churchName; p.detail.textContent=[lead.contactName,lead.contactRole,lead.area].filter(Boolean).join(' · ')||'No contact yet';
        var pill=p.actions.querySelector('.page-pill'); if(!pill){ pill=make('span','page-pill'); p.actions.insertBefore(pill,p.actions.firstChild); } pill.textContent=labelOf(STAGES,lead.stage);

        var reach=make('div','sales-crm-reach');
        var wa=waLink(lead.phone);
        if(wa){ var a=make('button','btn primary'); a.type='button'; a.appendChild(icon('brand-whatsapp')); a.appendChild(document.createTextNode(' WhatsApp')); a.addEventListener('click',function(){ openMessagePicker(state,lead,'WHATSAPP',function(note){ logActivity(lead,'WHATSAPP','REACHED','WhatsApp',note); }); }); reach.appendChild(a); }
        if(lead.phone){ var rr=make('button','btn ghost'); rr.type='button'; rr.appendChild(icon('message-reply')); rr.appendChild(document.createTextNode(' Their reply')); rr.addEventListener('click',function(){ logActivity(lead,'WHATSAPP','REACHED','WhatsApp reply received'); }); reach.appendChild(rr); }
        if(lead.phone){ var c=make('a','btn ghost'); c.href='tel:'+String(lead.phone).replace(/[^\d+]/g,''); c.appendChild(icon('phone')); c.appendChild(document.createTextNode(' '+lead.phone)); reach.appendChild(c); }
        if(lead.email){ var m=make('button','btn ghost'); m.type='button'; m.appendChild(icon('mail')); m.appendChild(document.createTextNode(' Email')); m.addEventListener('click',function(){ openMessagePicker(state,lead,'EMAIL',function(note){ logActivity(lead,'EMAIL','','Email',note); },function(){ refresh(); }); }); reach.appendChild(m);
          // a reply that came to the rep's own mailbox (founder 2026-10-15: 'no reply even on emails')
          var er=make('button','btn ghost'); er.type='button'; er.appendChild(icon('mail-opened')); er.appendChild(document.createTextNode(' Their email reply')); er.addEventListener('click',function(){ logActivity(lead,'EMAIL','REPLIED','Email reply received'); }); reach.appendChild(er); }
        // the church's Facebook page (founder 2026-10-16): open it, then paste its Intro to fill the lead
        if(lead.link){ var fbo=make('a','btn ghost'); fbo.href=lead.link; fbo.target='_blank'; fbo.rel='noopener'; fbo.appendChild(icon(/facebook\.com/.test(lead.link)?'brand-facebook':'world')); fbo.appendChild(document.createTextNode(/facebook\.com/.test(lead.link)?' Facebook page':' Website')); reach.appendChild(fbo);
          var fill=make('button','btn ghost'); fill.type='button'; fill.appendChild(icon('clipboard-text')); fill.appendChild(document.createTextNode(' Fill from the page')); reach.appendChild(fill);
          fill.addEventListener('click',function(){
            formPanel({title:'Fill from the page',detail:lead.churchName,mode:'CRM',submitText:'Read it',fields:[
              {key:'text',label:'The page\u2019s Intro or About text',type:'textarea',required:true,wide:true,placeholder:'Religious organisation\n12 Main Road, Tembisa, South Africa, 1632\n082 123 4567\ninfo@gracechurch.co.za',help:'On the Facebook page, press and hold (or select) the Intro or About section, copy it all and paste it here. The phone, email and address are picked out; you check them next.'}
            ]}).then(function(v){ if(!v) return; var found=readFacebookIntro(v.text);
              if(!found.phone&&!found.email&&!found.area){ toast('No phone, email or address found in that text'); return; }
              var merged={}; Object.keys(lead).forEach(function(k){ merged[k]=lead[k]; });
              if(found.phone) merged.phone=found.phone; if(found.email) merged.email=found.email; if(found.area){ merged.area=found.area; merged.town=''; }
              // a church added from a share link has no real name yet: the box starts empty so its name is typed in
              if(/^Church on Facebook\b/.test(lead.churchName||'')) merged.churchName='';
              // the details are in: the Facebook step is done, and the next one is to reach them
              if(/facebook page/i.test(lead.nextStep||'')&&(found.phone||found.email)) merged.nextStep=found.phone?'Call or WhatsApp: introduce Churpay':'Email: introduce Churpay';
              var fields=leadFields(merged,state);
              return formPanel({title:'Check and save',detail:lead.churchName+' · '+['phone','email','area'].filter(function(k){ return found[k]; }).map(function(k){ return {phone:'phone',email:'email',area:'address'}[k]; }).join(', ')+' found'+(found.website?' · website '+found.website:''),mode:'CRM',submitText:'Save',fields:fields})
                .then(function(values){ if(!values) return; return patch(lead.id,leadPayload(values),'Details saved'); }); })
              .catch(function(err){ toast(err.message||'Could not read that'); });
          }); }
        var edit=make('button','btn ghost'); edit.type='button'; edit.appendChild(icon('pencil')); edit.appendChild(document.createTextNode(' Edit')); reach.appendChild(edit);
        if(lead.stage!=='WON'&&lead.stage!=='LOST'){ var prop=make('button','btn ghost'); prop.type='button'; prop.appendChild(icon('file-certificate')); prop.appendChild(document.createTextNode(' Proposal')); prop.addEventListener('click',function(){ makeProposal(lead); }); reach.appendChild(prop); }
        body.appendChild(reach);
        if(data.emailBounce){ var bn=make('p','sales-crm-bounce'); bn.appendChild(icon('mail-off')); bn.appendChild(document.createTextNode(' Emails to '+lead.email+' bounce'+(data.emailBounce.reason?' ('+String(data.emailBounce.reason).slice(0,80)+')':'')+'. Ask the church for a correct address and edit the lead.')); body.appendChild(bn); }
        if((data.proposals||[]).length){ var pc=make('div','sales-crm-proposals'); data.proposals.forEach(function(pr){ var r=make('div','sales-crm-proposal'); r.appendChild(make('span','','Proposal · '+String(pr.planCode).replace(/_/g,' ').toLowerCase()+(pr.freeMonths?' · '+pr.freeMonths+' free':'')+' · '+whenLabel(pr.createdAt)));
          r.appendChild(make('em','stw '+(pr.acceptedAt?'ok':pr.viewedAt?'new':'wait'),pr.acceptedAt?'Accepted by '+pr.acceptedName:pr.viewedAt?'Opened '+whenLabel(pr.viewedAt):'Not opened yet'));
          var cp=make('button','sales-crm-text-action','Copy link'); cp.type='button'; cp.addEventListener('click',function(){ copyText(data.proposalBase+pr.token,'Proposal link copied'); }); r.appendChild(cp); pc.appendChild(r); }); body.appendChild(pc); }

        var grid=make('div','row c-2 sales-crm-lead-grid');
        var next=make('div','card'); next.appendChild(make('h3','','Next step'));
        if(state.ai&&!closed(lead)){ var briefList=make('div','rows sales-crm-notes'); briefList.style.margin='0 0 12px'; briefList.appendChild(briefRow(lead)); next.appendChild(briefList); }
        var lead1=make('div','lead'); lead1.appendChild(make('b','',lead.nextStep||'Nothing planned')); next.appendChild(lead1);
        var when=make('div','sub'); when.appendChild(statusNode(lead.status)); if(lead.nextStepAt) when.appendChild(document.createTextNode('  '+whenLabel(lead.nextStepAt))); next.appendChild(when);
        if(lead.sequence==='AFTER_DEMO'){ var sq=make('p','beta-form-help sales-crm-seq'); sq.appendChild(icon('route-2')); sq.appendChild(document.createTextNode(' Follow-up after the demo · step '+(Number(lead.sequenceStep||0)+1)+' of 3. The next step comes by itself when this one is done.')); next.appendChild(sq); }
        if(lead.nextStepAt&&lead.stage!=='WON'&&lead.stage!=='LOST'){
          // straight into Google Calendar (the team's calendar), filled in the way the calendar feed writes it
          var g=make('a','sales-crm-text-action sales-crm-cal'); g.href=googleCalendarUrl(lead); g.target='_blank'; g.rel='noopener'; g.appendChild(icon('brand-google')); g.appendChild(document.createTextNode(' Add to Google Calendar')); when.appendChild(g);
          if(state.me&&state.me.calendarUrl){ var cal=make('a','sales-crm-text-action sales-crm-cal'); cal.href=state.me.calendarUrl.replace(/\.ics$/,'')+'/lead/'+lead.id+'.ics'; cal.appendChild(icon('calendar-plus')); cal.appendChild(document.createTextNode(' Apple or Outlook')); when.appendChild(cal); }
        }
        // the planned step, done in one tap: "Visit the church" offers Church visited (founder 2026-10-05: "when the
        // action is done like church visit [it] should be able to update to church visited, called, booked and so forth")
        var planned=lead.stage!=='WON'&&lead.stage!=='LOST'?doneActionFor(lead.nextStep):null;
        if(planned){ var done=make('button','btn primary sales-crm-done'); done.type='button'; done.appendChild(icon('check')); done.appendChild(document.createTextNode(' '+planned[2])); done.addEventListener('click',function(){ logActivity(lead,planned[0],planned[1],planned[2]); }); next.appendChild(done); }
        next.appendChild(make('p','beta-form-help',planned?'Done? Mark it and say what comes next. Or log something else:':'Log what happened. It sets the next step in the same move.'));
        var quick=make('div','sales-crm-quick');
        doneList().forEach(function(q){
          if(planned&&q===planned) return;
          var b=make('button','btn ghost'); b.type='button'; b.appendChild(icon(q[3])); b.appendChild(document.createTextNode(' '+q[2])); b.addEventListener('click',function(){ logActivity(lead,q[0],q[1],q[2]); }); quick.appendChild(b); });
        next.appendChild(quick);
        if(state.ai&&!closed(lead)) next.appendChild(aiNoteBox(lead));
        // a booked demo (founder 2026-10-08: "what happens if booking is postponed?"): move it with a reason, and when its
        // time has passed ask what happened instead of just saying Overdue
        if(lead.stage==='DEMO'&&lead.sequence!=='AFTER_DEMO'&&/\bdemo\b/i.test(lead.nextStep||'')&&lead.nextStepAt){
          var passed=new Date(lead.nextStepAt).getTime()<Date.now();
          var dm=make('div','sales-crm-demo-check'+(passed?' passed':''));
          dm.appendChild(make('b','',passed?'The demo was due '+whenLabel(lead.nextStepAt)+'. What happened?':'The church can’t make it?'));
          var dmb=make('div','sales-crm-quick');
          if(passed){ var dd=make('button','btn primary'); dd.type='button'; dd.appendChild(icon('presentation')); dd.appendChild(document.createTextNode(' Demo done')); dd.addEventListener('click',function(){ logActivity(lead,'DEMO','','Demo done'); }); dmb.appendChild(dd); }
          var pp=make('button','btn ghost'); pp.type='button'; pp.appendChild(icon('calendar-time')); pp.appendChild(document.createTextNode(' Postponed')); pp.addEventListener('click',function(){ postponeDemo(lead,'CHURCH'); }); dmb.appendChild(pp);
          if(passed){ var ns=make('button','btn ghost'); ns.type='button'; ns.appendChild(icon('user-off')); ns.appendChild(document.createTextNode(' No-show')); ns.addEventListener('click',function(){ postponeDemo(lead,'NO_SHOW'); }); dmb.appendChild(ns); }
          dm.appendChild(dmb);
          // the WhatsApp reminder the day before (founder 2026-10-25) and what the church answered
          if(lead.demoReminderFor&&new Date(lead.demoReminderFor).getTime()===new Date(lead.nextStepAt).getTime()){
            var rm=make('p','beta-form-help sales-crm-reminder');
            rm.appendChild(make('em','stw '+(lead.demoConfirmedAt?'ok':lead.demoMoveAskedAt?'late':'wait'),lead.demoConfirmedAt?'Confirmed on WhatsApp':lead.demoMoveAskedAt?'Asked to move it':'Reminder sent · no answer yet'));
            dm.appendChild(rm);
          } else if(!passed) dm.appendChild(make('p','beta-form-help','A WhatsApp reminder goes to '+(lead.contactName||'the church')+' the day before, with Yes and Move buttons.'));
          if(Number(lead.postponedCount||0)>0) dm.appendChild(make('p','beta-form-help',lead.cooling?'Moved '+lead.postponedCount+' times: this church is cooling. Ask what is holding them back before booking again.':'Moved once already.'));
          next.insertBefore(dm, next.children[3]||null);
          if(passed&&typeof done!=='undefined'&&done&&done.parentNode) done.parentNode.removeChild(done); // the question above already offers Demo done
        }
        // Sign up together (founder 2026-10-25: 14 demos in October, none signing up): the sign-up filled in from this
        // lead, opened on the rep's phone in the meeting or sent by WhatsApp; the lead shows how far the church got
        if(['NEW','CONTACTED','DEMO'].indexOf(lead.stage)>=0) next.appendChild(signupBox(lead));
        grid.appendChild(next);

        var facts=make('div','card'); facts.appendChild(make('h3','','The church')); var lst=make('dl','ls-dl');
        // the church's details as the CRM demo: a plain list, the word on the left and the value on the right (2026-11-11)
        function fact(illo,title,value,right){ if(!value) return; lst.appendChild(make('dt','',title)); var dd=make('dd'); dd.appendChild(document.createTextNode(value)); if(right) dd.appendChild(right); lst.appendChild(dd); }
        fact('ob-profile','Speak to',[lead.contactName,lead.contactRole].filter(Boolean).join(' · '));
        fact('ob-call','Phone',lead.phone||'');
        fact('ob-mail','Email',lead.email||'');
        if(lead.stage==='LOST'&&lead.lostReason) fact('ob-cert','Why lost',lead.lostReason); // the stage itself is the pills above
        fact('ob-coins','Plan interest',labelOf(INTERESTS,lead.interest));
        fact('ob-people','Size',lead.sizeBand?labelOf(SIZES,lead.sizeBand):'');
        // asked on the first call (founder 2026-10-25)
        fact('ob-laptop','Uses now',lead.currentSystem||'');
        fact('ob-profile','Who decides',lead.decisionMaker||'');
        fact('ob-globe','Source',[labelOf(SOURCES,lead.source),lead.sourceDetail].filter(Boolean).join(' · '));
        fact('ob-profile','Rep',lead.ownerName||'Nobody yet');
        fact('ob-church','On Churpay',lead.churchId?'Church is on Churpay':(lead.onboardingRequestId?'Onboarding started':''));
        // how promising, and the rep's own mark after a good call (founder 2026-10-19: 'yes build both')
        if(!closed(lead)){ var prRight=make('span','sales-crm-row-actions');
          var prBtn=make('button','sales-crm-text-action',lead.promisingAt?'Unmark':'Mark promising'); prBtn.type='button';
          prBtn.addEventListener('click',function(){ prBtn.disabled=true; request('/leads/'+lead.id+'/promising',{method:'POST',body:{promising:!lead.promisingAt}}).then(function(r){ toast(r.lead.promisingAt?'Marked promising':'No longer marked promising'); return refresh(); }).catch(function(err){ prBtn.disabled=false; toast(err.message||'Could not change it'); }); });
          prRight.appendChild(prBtn);
          var band=lead.score>=70?'Hot':lead.score>=40?'Warm':'Not yet';
          fact('il-growth','How promising',band+' · '+(lead.score!=null?lead.score:0)+' of 100'+(lead.aiWarmth!=null&&lead.aiWarmth!==0?' · notes '+(lead.aiWarmth>0?'+':'')+lead.aiWarmth+(lead.aiWarmthReason?': \u201c'+lead.aiWarmthReason+'\u201d':''):'')+(lead.promisingAt?' · marked promising'+(lead.promisingBy?' by '+markerName(lead):'')+' '+whenLabel(lead.promisingAt).replace(/ \d\d:\d\d$/,''):''),prRight); }
        fact('ob-people','Denomination or network',data.account?data.account.name:'');
        facts.appendChild(lst);
        // several people at the church (founder 2026-10-09): pastor, admin, treasurer, each with WhatsApp and call
        var pc=make('div','sales-crm-people'); pc.appendChild(make('h3','','People at the church'));
        var plist=make('div','rows');
        (data.contacts||[]).forEach(function(c){
          var right=make('span','sales-crm-row-actions');
          var w=waLink(c.phone); if(w){ var wb=make('a','sales-crm-text-action'); wb.href=w; wb.target='_blank'; wb.rel='noopener'; wb.textContent='WhatsApp'; right.appendChild(wb); }
          if(c.phone){ var cb=make('a','sales-crm-text-action'); cb.href='tel:'+String(c.phone).replace(/\s+/g,''); cb.textContent='Call'; right.appendChild(cb); }
          var eb=make('button','sales-crm-text-action','Edit'); eb.type='button'; eb.addEventListener('click',function(){ contactForm(lead,c); }); right.appendChild(eb);
          plist.appendChild(illoRow('ob-profile',c.fullName,[c.role,c.phone,c.email,c.note].filter(Boolean).join(' · '),right)); });
        if(!(data.contacts||[]).length) plist.appendChild(illoRow('ob-profile','Only '+(lead.contactName||'one contact')+' so far','Add the pastor, the admin and the treasurer so anyone can reach the right person'));
        pc.appendChild(plist); var pAdd=make('button','btn ghost'); pAdd.type='button'; pAdd.appendChild(icon('user-plus')); pAdd.appendChild(document.createTextNode(' Add a person')); pAdd.addEventListener('click',function(){ contactForm(lead,null); }); var pq=make('div','sales-crm-quick'); pq.appendChild(pAdd); pc.appendChild(pq);
        facts.appendChild(pc);
        // the church's ideas for Churpay (founder 2026-11-04)
        var ic=make('div','sales-crm-people'); ic.appendChild(make('h3','','Their ideas for Churpay'));
        var ilist=make('div','rows');
        (data.ideas||[]).forEach(function(i){ ilist.appendChild(illoRow('ob-ask',i.idea,[labelOf(IDEA_AREAS,i.area),i.saidBy,labelOf(IDEA_WEIGHTS,i.weight),whenLabel(i.createdAt).replace(/ \d\d:\d\d$/,'')].filter(Boolean).join(' · '),ideaChip(i))); });
        if(!(data.ideas||[]).length) ilist.appendChild(illoRow('ob-ask','No ideas logged yet','When the pastor suggests how Churpay could be better, log it with where in Churpay it is for'));
        ic.appendChild(ilist); var iAdd=make('button','btn ghost'); iAdd.type='button'; iAdd.appendChild(icon('bulb')); iAdd.appendChild(document.createTextNode(' Log an idea')); iAdd.addEventListener('click',function(){ ideaForm(lead,refresh); }); var iq=make('div','sales-crm-quick'); iq.appendChild(iAdd); ic.appendChild(iq);
        facts.appendChild(ic);
        var stageRow=make('div','sales-crm-quick');
        if(lead.stage!=='WON'&&lead.stage!=='LOST'){
          var stageBtn=make('button','btn ghost'); stageBtn.type='button'; stageBtn.appendChild(icon('arrows-right')); stageBtn.appendChild(document.createTextNode(' Move stage')); stageBtn.addEventListener('click',function(){ moveStage(lead); }); stageRow.appendChild(stageBtn);
          var lostBtn=make('button','btn ghost'); lostBtn.type='button'; lostBtn.appendChild(icon('circle-x')); lostBtn.appendChild(document.createTextNode(' Mark lost')); lostBtn.addEventListener('click',function(){ markLost(lead); }); stageRow.appendChild(lostBtn);
        } else {
          var reopen=make('button','btn ghost'); reopen.type='button'; reopen.appendChild(icon('rotate')); reopen.appendChild(document.createTextNode(' Reopen')); reopen.addEventListener('click',function(){ patch(lead.id,{stage:'CONTACTED',lostReason:''},'Lead reopened'); }); stageRow.appendChild(reopen);
        }
        // the owner removes a church added by mistake or twice (founder 2026-10-17: 'on crm i cant delete churches'); a rep marks it lost
        if(state.role==='OWNER'){ var delBtn=make('button','btn ghost danger'); delBtn.type='button'; delBtn.appendChild(icon('trash')); delBtn.appendChild(document.createTextNode(' Delete')); stageRow.appendChild(delBtn);
          delBtn.addEventListener('click',function(){
            formPanel({title:'Delete '+lead.churchName+'?',detail:'The church, its steps, calls, messages and notes are removed for good. To keep the history, mark it lost instead.',mode:'CRM',danger:true,submitText:'Delete',fields:[]})
              .then(function(v){ if(!v) return; return request('/leads/'+lead.id,{method:'DELETE'}).then(function(){ toast(lead.churchName+' deleted'); p.close(); return load(); }); })
              .catch(function(err){ toast(err.message||'Could not delete it'); });
          }); }
        var denBtn=make('button','btn ghost'); denBtn.type='button'; denBtn.appendChild(icon('sitemap')); denBtn.appendChild(document.createTextNode(data.account?' Denomination':' Add to a denomination')); denBtn.addEventListener('click',function(){
          request('/accounts').then(function(d){ var opts2=[{value:'',label:'None'}].concat((d.accounts||[]).map(function(a){ return {value:a.id,label:a.name}; }));
            if(opts2.length===1){ toast('Add the denomination first under Denominations'); return; }
            return formPanel({title:'Denomination or network',detail:lead.churchName,mode:'CRM',submitText:'Save',fields:[{key:'accountId',label:'Part of',type:'select',wide:true,value:data.account?data.account.id:'',options:opts2}]}).then(function(v){ if(!v) return; return request('/leads/'+lead.id+'/account',{method:'POST',body:{accountId:v.accountId||null}}).then(function(){ toast('Saved'); return refresh(); }); }); })
          .catch(function(err){ toast(err.message||'Could not save'); }); });
        stageRow.appendChild(denBtn);
        facts.appendChild(stageRow); grid.appendChild(facts); body.appendChild(grid);
        // the handover once the church has signed up (founder 2026-10-08): the sale does not end at the sign-up
        if(['ONBOARDING','TRIAL','WON'].indexOf(lead.stage)>=0){
          var ho=lead.handover||{}; var hc=make('div','card sales-crm-handover'); hc.appendChild(make('h3','','Handover')); hc.appendChild(make('div','sub','From sign-up to a church that gives every Sunday'));
          var hrows=make('div','rows');
          var dueCheck=lead.wonAt?new Date(new Date(lead.wonAt).getTime()+30*864e5):null;
          [['setupCall','Set-up call','Help them finish sign-up, add funds and their team'],['training','Training','Show the admin and the pastor the portal and the app'],['firstGiving','First online giving','From the records: their first gift online'],['check30','30-day check','Call: is giving growing, is anything stuck?'+(dueCheck?' Due '+dueCheck.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'}):'')]].forEach(function(it){
            var doneAt=it[0]==='firstGiving'?data.firstGivingAt:ho[it[0]];
            var right=make('span','sales-crm-row-actions');
            if(doneAt) right.appendChild(make('em','stw ok','Done '+new Date(doneAt).toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'})));
            else if(it[0]==='firstGiving') right.appendChild(make('em','stw wait','Not yet'));
            else { var tick=make('button','sales-crm-text-action','Mark done'); tick.type='button'; tick.addEventListener('click',function(){ request('/leads/'+lead.id+'/handover',{method:'POST',body:{item:it[0],done:true}}).then(function(){ toast('Done'); return refresh(); }).catch(function(err){ toast(err.message||'Could not save'); }); }); right.appendChild(tick); }
            hrows.appendChild(illoRow(doneAt?'ob-cert':'ob-cal',it[1],it[2],right)); });
          hc.appendChild(hrows); body.appendChild(hc);
        }
        if(data.health) body.appendChild(goingLiveCard(data.health));
        body.appendChild(ratingsCard(lead, data.feedback||{answers:[]}));
        body.appendChild(kitCard(lead, data.hardware||[]));

        var timeline=make('div','card'); timeline.appendChild(make('h3','','Timeline')); timeline.appendChild(make('div','sub',acts.length?acts.length+' entr'+(acts.length===1?'y':'ies')+', newest first':'Nothing logged yet'));
        var tl=make('div','rows sales-crm-notes'); // what was said is the point of the row: read at body size (2026-11-23)
        // a comment on the church itself, even when nothing is logged yet (founder 2026-10-08); it is not contact, so the
        // status and next step stay as they are; the rep or the owner is told
        var cbox=make('div','sales-crm-comment-box'); var cta=document.createElement('textarea'); cta.rows=2; cta.maxLength=2000; cta.placeholder=lead.ownerEmail&&state.role==='OWNER'?'Write a comment for '+(lead.ownerName||'the rep')+'…':'Write a comment about this church…'; cta.setAttribute('aria-label','Comment on this church');
        var csend=make('button','btn primary'); csend.type='button'; csend.appendChild(icon('message-circle')); csend.appendChild(document.createTextNode(' Add comment'));
        csend.addEventListener('click',function(){ var v=String(cta.value||'').trim(); if(!v){ cta.focus(); return; } csend.disabled=true;
          request('/leads/'+lead.id+'/comments',{method:'POST',body:{body:v}}).then(function(){ toast('Comment added'); return refresh(); }).catch(function(err){ csend.disabled=false; toast(err.message||'Could not add the comment'); }); });
        cbox.appendChild(cta); cbox.appendChild(csend); timeline.appendChild(cbox);
        // the parts of one WhatsApp conversation, pasted one after the other, read as one chat (founder 2026-10-14:
        // 'why this not becoming one convo with the time added'): back-to-back WhatsApp entries join into one card, each
        // part keeping its own Edit, Delete and Comment. The newest message is at the top (founder 2026-11-23), so a
        // long chat is read without scrolling down to its end.
        function entryExtras(a, span, isPart){
          var strip=attachmentStrip(a); if(strip) span.appendChild(strip);
          if(a.editedAt) span.appendChild(make('small','sales-crm-edited','Edited '+whenLabel(a.editedAt)));
          // comments under the entry: the owner coaches, the rep answers (founder 2026-10-07)
          var me=String((state.me&&state.me.email)||'').toLowerCase();
          if((a.comments||[]).length){
            var cl=make('div','sales-crm-comments');
            a.comments.forEach(function(c){
              var item=make('div','sales-crm-comment'); var top=make('div','sales-crm-comment-top'); top.appendChild(make('b','',(c.authorName||c.authorEmail||'').split(' ')[0])); top.appendChild(make('small','',' · '+whenLabel(c.createdAt)+(c.editedAt?' · edited':''))); item.appendChild(top); item.appendChild(make('p','',c.body));
              var tools=make('span','sales-crm-quick sales-crm-comment-tools');
              if(state.role==='OWNER'||c.authorEmail===me){ var ed=make('button','sales-crm-text-action','Edit'); ed.type='button'; ed.addEventListener('click',function(){ editComment(a,c); }); tools.appendChild(ed); }
              if(state.role==='OWNER'){ var x=make('button','sales-crm-text-action danger','Delete'); x.type='button'; x.addEventListener('click',function(){ request('/activity-comments/'+c.id,{method:'DELETE'}).then(function(){ toast('Comment deleted'); return refresh(); }).catch(function(err){ toast(err.message||'Could not delete it'); }); }); tools.appendChild(x); }
              var crb=reactionBar({id:c.id,reactions:c.reactions||[]}, me, '/activity-comments/'+c.id+'/reactions'); if(crb) tools.appendChild(crb);
              foldRow(tools, crb?[crb]:[]); if(tools.children.length) top.appendChild(tools);
              cl.appendChild(item);
            });
            span.appendChild(cl);
          }
          var rb=reactionBar(a, me);
          // a church's reply, read for the rep (founder 2026-10-19: 'build all'): what they mean and the step it asks for
          var isReply=(a.chat||[]).some(function(m){ return m.from==='CHURCH'; })||a.outcome==='REPLIED'||(a.kind==='EMAIL'&&a.actorEmail==='system');
          if(a.aiRead) span.appendChild(replyReadNode(lead,a.aiRead));
          // the person who logged it (or the owner) can fix a wrong photo or a typo; only the owner can take an entry off
          var fix=make('div','sales-crm-quick');
          if(state.ai&&isReply&&!a.aiRead){ var rd=make('button','btn ghost'); rd.type='button'; rd.appendChild(icon('sparkles')); rd.appendChild(document.createTextNode(' What do they mean?'));
            rd.addEventListener('click',function(){ rd.disabled=true; toast('Reading their reply…'); request('/leads/'+lead.id+'/activities/'+a.id+'/ai/read',{method:'POST'}).then(function(){ return refresh(); }).catch(function(err){ rd.disabled=false; toast(err.message||'Could not read it'); }); });
            fix.appendChild(rd); }
          if(a.actorEmail!=='system'&&a.kind!=='STAGE'&&(state.role==='OWNER'||a.actorEmail===me)){
            var eb=make('button','btn ghost'); eb.type='button'; eb.appendChild(icon('pencil')); eb.appendChild(document.createTextNode(' Edit')); eb.addEventListener('click',function(){ editActivity(lead,a); }); fix.appendChild(eb);
            if(state.role==='OWNER'){ var del=make('button','btn ghost'); del.type='button'; del.appendChild(icon('trash')); del.appendChild(document.createTextNode(' Delete')); del.addEventListener('click',function(){ deleteActivity(a); }); fix.appendChild(del); }
          }
          var cb=make('button','btn ghost'); cb.type='button'; cb.appendChild(icon('message-circle')); cb.appendChild(document.createTextNode(' Comment')); cb.addEventListener('click',function(){ commentOn(a); }); fix.appendChild(cb);
          // one quiet row under the words
          if(rb) fix.insertBefore(rb, fix.firstChild);
          // founder 2026-11-23 (later): "dont hide it and reaction but they should not be bigger than message": Comment
          // and the reaction stay in view on every entry and every part; only Edit and Delete go behind More
          var stay=[cb]; if(typeof rd!=='undefined'&&rd) stay.push(rd); if(rb) stay.push(rb);
          foldRow(fix, stay);
          span.appendChild(fix);
        }
        var items=[];
        acts.forEach(function(a){ var isChat=a.kind==='WHATSAPP'&&(a.chat||[]).length>0; var last=items[items.length-1];
          if(isChat&&last&&last.chat) last.acts.push(a); else items.push({chat:isChat,acts:[a]}); });
        items.forEach(function(item){
          if(item.acts.length>1){
            var parts=item.acts.slice(); var newest=item.acts[0]; // the list is newest first already
            var anyReply=parts.some(function(a){ return (a.chat||[]).some(function(m){ return m.from==='CHURCH'; }); });
            var people=parts.map(function(a){ return a.actorName==='system'?'Churpay':a.actorName; }).filter(function(n,i,arr){ return n&&arr.indexOf(n)===i; });
            var crow=illoRow(KIND_ILLO.WHATSAPP||'ob-cert', (KINDS.WHATSAPP||KINDS.NOTE)[1]+' · conversation'+(anyReply?' · reply received':''), [parts.length+' parts',people.join(', ')].filter(Boolean).join(' — '), make('em','stw off',whenLabel(newest.createdAt)));
            var cspan=crow.querySelector('span'); var chatBox=make('div','sales-crm-chat');
            parts.forEach(function(a){ chatView(a.chat,a.createdAt,chatBox,true); });
            cspan.appendChild(chatBox);
            parts.forEach(function(a){
              // which part the buttons below belong to
              var mine=(a.chat||[]).some(function(m){ return m.from==='REP'; }), theirs=(a.chat||[]).some(function(m){ return m.from==='CHURCH'; });
              var what=mine&&theirs?'Messages':theirs?'Their reply':'What was sent';
              // one line a part: what it was, when and who, and its buttons at the end of that line
              var pline=make('div','sales-crm-partline');
              pline.appendChild(make('small','sales-crm-edited',[what+' · logged '+whenLabel(a.createdAt)+(a.actorName&&a.actorName!=='system'?' by '+a.actorName:''),a.note].filter(Boolean).join(' — ')));
              entryExtras(a, pline, true); cspan.appendChild(pline);
            });
            tl.appendChild(crow); return;
          }
          var a=item.acts[0];
          var k=KINDS[a.kind]||KINDS.NOTE; var noAnswer=a.outcome==='NO_ANSWER'||a.outcome==='VOICEMAIL';
          var replied=(a.chat||[]).some(function(m){ return m.from==='CHURCH'; })||a.outcome==='REPLIED'||(a.kind==='EMAIL'&&a.actorName==='system');
          // a finished demo shows as its parts, not as one line of text (founder 2026-11-23)
          var demo=a.kind==='DEMO'?parseDemoNote(a.note,a.createdAt):null;
          if(demo){
            var who=a.actorName==='system'?'Churpay':a.actorName;
            var drow=illoRow(KIND_ILLO.DEMO,'Demo done',[demo.words,who].filter(Boolean).join(' — '),make('em','stw off',whenLabel(a.createdAt)));
            var dspan=drow.querySelector('span'); dspan.classList.add('sales-crm-demo'); var words=dspan.querySelector('small');
            if(!words){ words=make('small','',''); words.hidden=true; dspan.appendChild(words); } // a demo with no words of the rep's own
            if(demo.decisionAt){
              var left=daysUntil(demo.decisionAt); var dayWord=demo.decisionAt.toLocaleDateString('en-ZA',{weekday:'long',day:'numeric',month:'long'});
              var big=bigEl(left>0?String(left):left===0?'Today':String(-left), left>0?(left===1?'day':'days')+' to their decision · '+dayWord:left===0?'they decide today · '+dayWord:(left===-1?'day':'days')+' past their decision date · '+dayWord);
              if(left<0) big.classList.add('is-late');
              dspan.insertBefore(big,words);
            }
            var pairs=[['Leaning',demo.leaning],['In the meeting',demo.attendees],['Their questions',demo.questions]].filter(function(x){ return x[1]; });
            if(pairs.length){ var sum=make('div','sum'); pairs.forEach(function(x){ var line=make('div'); line.appendChild(make('span','',x[0])); line.appendChild(make('b','',x[1])); sum.appendChild(line); }); dspan.insertBefore(sum,words); }
            // the next move, on the entry itself: only on the newest demo of a church still being worked
            var newestDemo=acts.filter(function(x){ return x.kind==='DEMO'; })[0];
            if(newestDemo===a&&!closed(lead)){
              var go=make('div','sales-crm-quick');
              [['CALL','REACHED','Called','phone',' Call them'],['WHATSAPP','REACHED','WhatsApp sent','brand-whatsapp',' WhatsApp'],['NOTE',null,'Note','note',' Add a note']].forEach(function(x){
                var gb=make('button','btn ghost'); gb.type='button'; gb.appendChild(icon(x[3])); gb.appendChild(document.createTextNode(x[4]));
                gb.addEventListener('click',function(){ logActivity(lead,x[0],x[1],x[2]); }); go.appendChild(gb);
              });
              dspan.appendChild(go);
            }
            entryExtras(a,dspan); tl.appendChild(drow); return;
          }
          var row=illoRow(KIND_ILLO[a.kind]||'ob-cert', k[1]+(noAnswer?(a.outcome==='VOICEMAIL'?' · voicemail left':' · no answer'):'')+(replied?' · reply received':''), [a.note,a.actorName==='system'?'Churpay':a.actorName].filter(Boolean).join(' — '), make('em','stw '+(noAnswer?'late':'off'),whenLabel(a.createdAt)));
          if((a.chat||[]).length) row.querySelector('span').appendChild(chatView(a.chat,a.createdAt,null,true));
          entryExtras(a, row.querySelector('span'));
          tl.appendChild(row); });
        if(!acts.length) tl.appendChild(illoRow('ob-bell','Nothing logged yet','Calls, visits, WhatsApps, notes and comments land here'));
        timeline.appendChild(tl); body.appendChild(timeline);
        sheetLayout(lead,{reach:reach,grid:grid,next:next,facts:facts,stageRow:stageRow,timeline:timeline});

        edit.addEventListener('click',function(){
          formPanel({title:'Edit lead',detail:lead.churchName,mode:'CRM',fields:leadFields(lead,state)}).then(function(values){ if(!values) return; return patch(lead.id,leadPayload(values),'Lead saved'); }).catch(function(err){ toast(err.message||'Could not save'); });
        });
      }
      /* the church card laid out as the CRM demo (founder 2026-11-11: "the modal in crm when opening church we have it
         in demo"): drawing and name on top, the stages as pills (teal = where it is, a tap moves it), then two columns:
         the next step and what you did on the left; the buttons, the church, its people and what happened on the
         right; Close at the bottom. Every button and card of the old layout is kept, only moved. */
      function soSvg(id){ var s=document.createElementNS(SVGNS,'svg'); s.setAttribute('viewBox','0 0 96 96'); s.setAttribute('aria-hidden','true'); var u=document.createElementNS(SVGNS,'use'); u.setAttribute('href','#'+id); s.appendChild(u); return s; }
      function sheetLayout(lead, parts){
        var head=p.panel.querySelector('.beta-form-modal__head');
        if(head&&!head.querySelector('.form-art')){ head.setAttribute('data-art','1'); var fa=make('span','form-art'); fa.appendChild(soSvg('ob-church')); head.insertBefore(fa,head.firstChild); }
        p.detail.textContent=[lead.area,lead.province,lead.ownerName||'Nobody yet'].filter(Boolean).join(' \u00b7 ');
        var oldPill=p.actions.querySelector('.page-pill'); if(oldPill) oldPill.parentNode.removeChild(oldPill);
        var si=-1; STAGES.forEach(function(s,i){ if(s[0]===lead.stage) si=i; });
        var st=make('div','ls-stages'); st.setAttribute('role','group'); st.setAttribute('aria-label','Stage');
        STAGES.forEach(function(s,i){
          if(s[0]==='LOST') st.appendChild(make('span','gap'));
          var b=make('button',(i<si&&lead.stage!=='LOST'&&s[0]!=='LOST')?'past':'',s[1]); b.type='button'; b.setAttribute('aria-pressed',String(s[0]===lead.stage));
          b.addEventListener('click',function(){ if(s[0]===lead.stage) return; if(s[0]==='LOST'){ markLost(lead); return; } patch(lead.id,{stage:s[0],lostReason:''},'Moved to '+s[1]); });
          st.appendChild(b); });
        // the next step as the demo's box: its drawing, the step in bold, when and who
        var next=parts.next; var h=next.querySelector(':scope > h3'); if(h) next.removeChild(h);
        var lead1=next.querySelector(':scope > .lead'), when=next.querySelector(':scope > .sub');
        if(lead1&&when){ var box=make('div','ls-next'); box.appendChild(soSvg(lead.nextStep?'ob-cal':'ob-bell')); var txt=make('div'); next.insertBefore(box,lead1); txt.appendChild(lead1); txt.appendChild(when); box.appendChild(txt); }
        // "What did you do?": the planned step first, then every other thing that can be logged, as pills
        var quick=next.querySelector(':scope > .sales-crm-quick'), done=next.querySelector(':scope > .sales-crm-done'), help=next.querySelector(':scope > .beta-form-help');
        if(quick){ quick.classList.add('choice'); if(done){ quick.insertBefore(done,quick.firstChild); } if(help){ help.className='ls-h'; help.textContent='What did you do?'; } }
        var cols=make('div','ls-body'), left=make('div'), right=make('div');
        left.appendChild(next);
        parts.reach.classList.add('ls-acts');
        Array.prototype.slice.call(body.children).forEach(function(n){
          if(n===parts.reach||n===parts.grid||n===parts.timeline) return;
          if(n.classList.contains('sales-crm-bounce')||n.classList.contains('sales-crm-proposals')) right.appendChild(n); else left.appendChild(n); });
        right.insertBefore(parts.reach,right.firstChild);
        right.appendChild(parts.facts);
        // the pills above move the stage and mark it lost; Delete and Denomination stay as small buttons
        Array.prototype.slice.call(parts.stageRow.children).forEach(function(b){ if(/Move stage|Mark lost|Reopen/.test(b.textContent)) b.parentNode.removeChild(b); });
        parts.stageRow.className='ls-acts';
        var th=parts.timeline.querySelector(':scope > h3'); if(th) th.textContent='What happened';
        // 'What happened' runs the full width under both columns (founder 2026-11-11: 'CRM MODALS ARE TOO CRAMPED'); in
        // the right column each entry wrapped its buttons over three lines beside an empty left column
        var hist=make('div','ls-hist'); hist.appendChild(parts.timeline);
        cols.appendChild(left); cols.appendChild(right);
        var foot=make('div','ls-foot'); var close=make('button','btn ghost','Close'); close.type='button'; close.addEventListener('click',function(){ p.close(null); }); foot.appendChild(close);
        clear(body); body.appendChild(st); body.appendChild(cols); body.appendChild(hist); body.appendChild(foot);
      }
      /* after the sale: the church's go-live checklist and its online givers */
      function goingLiveCard(h){
        var card=make('div','card'); card.appendChild(make('h3','','Going live'));
        card.appendChild(make('div','sub',h.done+' of '+h.checklist.length+' done · '+h.givers30+' online giver'+(h.givers30===1?'':'s')+' in 30 days'+(h.lastGiftAt?' · last gift '+whenLabel(h.lastGiftAt):'')));
        var rows=make('div','rows');
        h.checklist.forEach(function(c){ rows.appendChild(illoRow(c.done?'ob-cert':'ob-bell',c.label,'',make('em','stw '+(c.done?'ok':'wait'),c.done?'Done':'To do'))); });
        card.appendChild(rows);
        var tip={NO_PAYSTACK:'Help the treasurer connect Paystack in the portal (Admin › Payments). No gift can arrive until then.',NOT_LIVE:'Get the first gift: the pastor announces it on Sunday, the QR is on the screen and on the tables.',STOPPED:'Giving has stopped. Call the pastor this week and find out why.',GROWING:'Grow givers: set up regular giving for the cash givers, and a reminder in the app each week.',HEALTHY:'Healthy. Ask for a rating and for two pastors to introduce you to.'}[h.status.key];
        if(tip){ var n=make('div','notes'); n.style.marginTop='10px'; var d=make('div'); d.appendChild(make('b','',h.status.label)); d.appendChild(make('span','',tip)); n.appendChild(d); card.appendChild(n); }
        return card;
      }

      /* ratings from the church: one link for the pastor and admins; their answers land here */
      function stars(n){ return n==null?'':'★★★★★'.slice(0,n)+'☆☆☆☆☆'.slice(0,5-n); }
      var ROLE_WORD={PASTOR:'Pastor',ADMIN:'Church administrator',TREASURER:'Treasurer',OTHER:'Someone at the church'};
      function ratingsCard(lead, fb){
        var card=make('div','card'); card.appendChild(make('h3','','Ratings'));
        var answers=fb.answers||[];
        card.appendChild(make('div','sub',answers.length?answers.length+' answer'+(answers.length===1?'':'s')+' from the church':'Ask the pastor and admins how we did and where we can improve'));
        var rows=make('div','rows');
        answers.forEach(function(a){
          var low=(a.repRating!=null&&a.repRating<=3)||(a.churpayRating!=null&&a.churpayRating<=3)||(a.recommend!=null&&a.recommend<=6);
          var title=(ROLE_WORD[a.role]||'Church')+(a.name?' · '+a.name:'');
          var meta=[a.repRating!=null?'Rep '+stars(a.repRating):'',a.churpayRating!=null?'Churpay '+stars(a.churpayRating):'',a.recommend!=null?'Recommend '+a.recommend+'/10':''].filter(Boolean).join(' · ');
          var r=illoRow(low?'ob-bell':'ob-cert',title,meta,make('em','stw '+(low?'late':'ok'),low?'Needs you':whenLabel(a.createdAt)));
          if(a.improve){ r.querySelector('span').appendChild(make('small','','Improve: '+a.improve)); }
          if(a.wentWell){ r.querySelector('span').appendChild(make('small','','Went well: '+a.wentWell)); }
          rows.appendChild(r);
        });
        if(!answers.length) rows.appendChild(illoRow('ob-cert','No answers yet','Send the link once the church is using Churpay, and again after a few months'));
        card.appendChild(rows);
        var ask=make('button','btn ghost'); ask.type='button'; ask.style.marginTop='10px'; ask.appendChild(icon('star')); ask.appendChild(document.createTextNode(fb.url?' Send the rating link again':' Ask for a rating'));
        ask.addEventListener('click',function(){
          request('/leads/'+lead.id+'/feedback-link',{method:'POST',body:{}}).then(function(d){
            var who=d.contactName?String(d.contactName).trim():'Pastor';
            var msg='Hello '+who+', thank you for trusting Churpay with '+d.churchName+'. Excellence matters to us, so we would value your honest view: please rate us and tell us where we can improve. Your church admin can answer too. It takes a minute: '+d.url;
            var sp=openPanel('Ask for a rating','One link for the pastor and admins. Their answers appear on this lead.','Ratings'); sp.focus();
            var box=make('div','sunset-overview'); box.style.padding='4px 0';
            var t=make('textarea'); t.value=msg; t.rows=5; t.style.width='100%'; t.style.font='inherit'; t.style.padding='12px'; t.style.borderRadius='14px'; t.style.border='1px solid var(--line)'; box.appendChild(t);
            var acts=make('div','sales-crm-quick'); acts.style.marginTop='10px';
            var wa=waLink(lead.phone);
            if(wa){ var w=make('a','btn primary'); w.target='_blank'; w.rel='noopener'; w.appendChild(icon('brand-whatsapp')); w.appendChild(document.createTextNode(' Send on WhatsApp')); w.addEventListener('click',function(){ w.href=waText(lead.phone,t.value); }); w.href=waText(lead.phone,msg); acts.appendChild(w); }
            if(lead.email){ var m=make('a','btn ghost'); m.appendChild(icon('mail')); m.appendChild(document.createTextNode(' Email')); m.addEventListener('click',function(){ m.href=mailText(lead.email,'How did we do? · '+d.churchName,t.value); }); m.href=mailText(lead.email,'How did we do? · '+d.churchName,msg); acts.appendChild(m); }
            var c=make('button','btn ghost'); c.type='button'; c.appendChild(icon('copy')); c.appendChild(document.createTextNode(' Copy message')); c.addEventListener('click',function(){ copyText(t.value,function(){ toast('Message copied'); }); }); acts.appendChild(c);
            box.appendChild(acts); sp.shell.appendChild(box);
            refresh();
          }).catch(function(err){ toast(err.message||'Could not make the link'); });
        });
        card.appendChild(ask);
        return card;
      }

      /* church kit on this lead: the rep quotes it, the owner marks it paid once the church's EFT has arrived */
      function kitCard(lead, sales){
        var owner=state.role==='OWNER';
        var card=make('div','card'); card.appendChild(make('h3','','Church kit'));
        var live=sales.filter(function(h){ return h.status!=='CANCELLED'; });
        card.appendChild(make('div','sub',live.length?live.length+' item'+(live.length===1?'':'s')+' · the church pays Churpay by EFT before anything is ordered':'QR stands, check-in kiosks and the foyer tablet, sold on site'));
        var rows=make('div','rows');
        sales.forEach(function(h){
          var word=h.status==='PAID'?['ok','Paid']:h.status==='CANCELLED'?['off','Cancelled']:['wait','Quoted'];
          var meta=[rands(h.totalCents)+' to the church', (h.status==='CANCELLED'?'':'rep earns '+rands(h.commissionCents)), h.note||''].filter(Boolean).join(' · ');
          var r=illoRow(/QR/.test(h.itemCode)?'ob-qr':/LABEL|PRINTER/.test(h.itemCode)?'ob-cert':/SETUP/.test(h.itemCode)?'ob-profile':'ob-church', h.quantity+' × '+h.itemLabel, meta, make('em','stw '+word[0],word[1]));
          if(h.status==='QUOTED'){
            var acts=make('div','sales-crm-quick');
            if(owner){ var paid=make('button','btn ghost'); paid.type='button'; paid.appendChild(icon('check')); paid.appendChild(document.createTextNode(' Mark paid')); paid.addEventListener('click',function(){
              formPanel({title:'Church paid for the kit',detail:h.quantity+' × '+h.itemLabel+' · '+rands(h.totalCents)+'. Order it from the supplier after this.',mode:'Church kit',submitText:'Mark paid',fields:[{key:'cost',label:'What Churpay pays the supplier, per item (R)',type:'number',value:(h.costCents/100).toFixed(0),inputmode:'decimal',help:'The rep earns '+(h.commissionBp/100)+'% of the price minus this.'}]}).then(function(v){ if(!v) return; return request('/hardware/'+h.id+'/paid',{method:'POST',body:{costCents:Math.round(Number(v.cost||0)*100)}}).then(function(){ toast('Kit marked paid'); return refresh(); }); }).catch(function(err){ toast(err.message||'Could not mark it paid'); }); }); acts.appendChild(paid); }
            var cancel=make('button','btn ghost'); cancel.type='button'; cancel.appendChild(icon('x')); cancel.appendChild(document.createTextNode(' Cancel quote')); cancel.addEventListener('click',function(){ request('/hardware/'+h.id+'/cancel',{method:'POST',body:{}}).then(function(){ toast('Quote cancelled'); return refresh(); }).catch(function(err){ toast(err.message||'Could not cancel'); }); }); acts.appendChild(cancel);
            r.querySelector('span').appendChild(acts);
          }
          rows.appendChild(r);
        });
        if(!sales.length) rows.appendChild(illoRow('ob-qr','No kit yet','Show the demo kit in the meeting, then add what the church wants'));
        card.appendChild(rows);
        var add=make('button','btn ghost'); add.type='button'; add.appendChild(icon('plus')); add.appendChild(document.createTextNode(' Add kit')); add.style.marginTop='10px';
        add.addEventListener('click',function(){
          (state.kit||(state.kit=request('/hardware/catalogue'))).then(function(cat){
            var fields=[{key:'itemCode',label:'Item',type:'select',wide:true,value:cat.items[0].code,options:cat.items.map(function(i){ return {value:i.code,label:i.label+' · '+rands(i.priceCents)+(owner?'':' · you earn '+rands(i.repCommissionCents))}; })},
              {key:'quantity',label:'How many',type:'number',value:'1',inputmode:'numeric'}];
            if(owner) fields.push({key:'price',label:'Price per item (R), only to change it',type:'number',placeholder:'Catalogue price',inputmode:'decimal',help:'For example R0 for the free first QR pack with a paid plan.'});
            fields.push({key:'note',label:'Note',placeholder:'Delivery before Sunday 12 Oct',wide:true});
            return formPanel({title:'Add church kit',detail:lead.churchName+' · Samsung kiosks only once Android printing has passed its test',mode:'Church kit',submitText:'Add to quote',fields:fields});
          }).then(function(v){ if(!v) return; var b={itemCode:v.itemCode,quantity:Number(v.quantity||1),note:v.note}; if(owner&&v.price!=='') b.priceCents=Math.round(Number(v.price)*100);
            return request('/leads/'+lead.id+'/hardware',{method:'POST',body:b}).then(function(){ toast('Kit added to the quote'); return refresh(); }); })
          .catch(function(err){ state.kit=null; toast(err.message||'Could not add the kit'); });
        });
        card.appendChild(add);
        return card;
      }
      function refresh(){ return request('/leads/'+leadId).then(paint).catch(function(err){ toast(err.message||'Could not open the lead'); p.close(null); }); }
      openLeadLive={id:leadId,panel:p.panel,refresh:refresh};
      // What was just logged is shown, not left below the fold (founder 2026-11-25: "conversion not showing on mmuso":
      // the chat had saved, but "What happened" sits under the whole page and nothing took the rep there).
      function showWhatHappened(){ var hs=p.panel.querySelectorAll('h3'); for(var i=0;i<hs.length;i++){ if(hs[i].textContent==='What happened'){ try{ hs[i].scrollIntoView({behavior:'smooth',block:'start'}); }catch(_e){ hs[i].scrollIntoView(); } return; } } }
      function patch(id, body, done){ return request('/leads/'+id,{method:'PATCH',body:body}).then(function(){ toast(done); return refresh(); }).catch(function(err){ toast(err.message||'Could not save'); }); }
      // a priced offer the church opens and accepts (founder 2026-10-08)
      function makeProposal(lead){
        var owner=state.role==='OWNER';
        formPanel({title:'Proposal for '+lead.churchName,detail:'A link the church opens: the plan and price, any free months, the church kit you quoted, and an Accept button. You are told when they open it and when they accept.',mode:'Proposal',submitText:'Make the link',fields:[
          {key:'planCode',label:'Plan',type:'select',value:lead.interest==='CHURCH_PLUS'?'CHURCH_PLUS_MONTHLY':lead.interest==='STARTER'?'STARTER':'GROWTH_MONTHLY',options:[{value:'GROWTH_MONTHLY',label:'Growth · R749 a month'},{value:'GROWTH_ANNUAL',label:'Growth · R7 499 a year'},{value:'CHURCH_PLUS_MONTHLY',label:'Church+ · R2 249 a month'},{value:'CHURCH_PLUS_ANNUAL',label:'Church+ · R22 499 a year'},{value:'STARTER',label:'Starter · free'}]},
          {key:'freeMonths',label:'Free months to start',type:'select',value:'0',options:[0,1,2,3].concat(owner?[6,12]:[]).map(function(n){ return {value:String(n),label:n?n+' month'+(n===1?'':'s'):'None'}; })},
          {key:'includeKit',label:'Church kit',type:'select',value:'yes',options:[{value:'yes',label:'Show the kit I quoted'},{value:'no',label:'Leave the kit out'}]},
          {key:'note',label:'A short note to them',type:'textarea',placeholder:'Thank you for your time on Sunday, Pastor.'}
        ]}).then(function(v){ if(!v) return; return request('/leads/'+lead.id+'/proposals',{method:'POST',body:{planCode:v.planCode,freeMonths:Number(v.freeMonths),includeKit:v.includeKit==='yes',note:v.note}}).then(function(r){
          copyText(r.url,'Proposal link copied: paste it in WhatsApp or an email');
          var wa=waLink(lead.phone); if(wa) window.open(wa+'?text='+encodeURIComponent('Here is your Churpay proposal: '+r.url),'_blank','noopener');
          return refresh(); }); }).catch(function(err){ toast(err.message||'Could not make the proposal'); });
      }
      function contactForm(lead, c){
        c=c||{}; var isNew=!c.id;
        formPanel({title:isNew?'Add a person at '+lead.churchName:c.fullName,detail:'Who they are and how to reach them',mode:'CRM',submitText:isNew?'Add':'Save',fields:[
          {key:'fullName',label:'Name',required:true,value:c.fullName||''},
          {key:'role',label:'Role',value:c.role||'',placeholder:'Senior pastor, Administrator, Treasurer'},
          {key:'phone',label:'Phone',inputmode:'tel',value:c.phone||''},
          {key:'email',label:'Email',type:'email',value:c.email||''},
          {key:'note',label:'Note',value:c.note||'',wide:true,placeholder:'Best time to call, what they care about'}
        ].concat(isNew||state.role!=='OWNER'?[]:[{key:'remove',label:'Remove this person',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Remove'}]}])}).then(function(v){ if(!v) return;
          if(v.remove==='yes') return request('/leads/'+lead.id+'/contacts/'+c.id,{method:'DELETE'}).then(function(){ toast('Removed'); return refresh(); });
          delete v.remove; return request(isNew?'/leads/'+lead.id+'/contacts':'/leads/'+lead.id+'/contacts/'+c.id,{method:isNew?'POST':'PATCH',body:v}).then(function(){ toast(isNew?'Added':'Saved'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not save'); });
      }
      function postponeDemo(lead, reason){
        var noShow=reason==='NO_SHOW';
        formPanel({title:noShow?'Nobody came: book a new time':'Move the demo',detail:lead.churchName+(lead.nextStepAt?' · was '+whenLabel(lead.nextStepAt):''),mode:'Demo',submitText:'Move the demo',fields:[
          {key:'nextStepAt',label:'New day and time',type:'datetime-local',required:true},
          {key:'reason',label:'Why',type:'select',value:reason,options:[{value:'CHURCH',label:'The church asked'},{value:'REP',label:'I could not make it'},{value:'NO_SHOW',label:'Nobody was there at the time'}]},
          {key:'tell',label:'Tell the church',type:'select',value:lead.phone?'WHATSAPP':(lead.email?'EMAIL':'NONE'),options:[].concat(lead.phone?[{value:'WHATSAPP',label:'WhatsApp the new time'}]:[],lead.email?[{value:'EMAIL',label:'Email the new time'}]:[],[{value:'NONE',label:'They already know'}])},
          {key:'note',label:'Note',type:'textarea',rows:2,wide:true,placeholder:'Optional: what they said'}
        ]}).then(function(values){ if(!values) return;
          var at=fromLocalInput(values.nextStepAt);
          return request('/leads/'+lead.id+'/postpone',{method:'POST',body:{nextStepAt:at,reason:values.reason,note:values.note}}).then(function(r){
            toast(r.cooling?'Demo moved · moved '+r.lead.postponedCount+' times now, the church is cooling':'Demo moved');
            return refresh().then(function(){
              if(values.tell==='NONE') return;
              var day=new Date(at).toLocaleString('en-ZA',{timeZone:ZONE,weekday:'long',day:'numeric',month:'long',hour:'2-digit',minute:'2-digit'});
              var hi='Hello'+(lead.contactName?' '+String(lead.contactName).split(/\s+/)[0]:'')+',';
              var me=(state.me&&state.me.fullName)||'';
              var text=values.reason==='NO_SHOW'?hi+'\n\nWe missed each other for the Churpay demo. I have moved it to '+day+'. If another time suits '+lead.churchName+' better, just reply.\n\n'+me
                :hi+'\n\nAs agreed, the Churpay demo for '+lead.churchName+' is now on '+day+'. See you then.\n\n'+me;
              openMessagePicker(state, r.lead, values.tell, function(){ toast('Message ready in WhatsApp'); }, function(){ refresh(); }, {name:'',subject:'Churpay demo: new time',body:text.trim()});
            });
          });
        }).catch(function(err){ toast(err.message||'Could not move the demo'); });
      }
      function logActivity(lead, kind, outcome, label, presetNote, skipEmailChoice, aiFill){
        // an email written in the CRM carries a reply address, so the church's answer files itself on this lead (founder
        // 2026-10-12: 38 emails were logged and no reply came back; they went out from the rep's own mailbox)
        if(kind==='EMAIL'&&outcome!=='REPLIED'&&lead.email&&!skipEmailChoice){
          return formPanel({title:'Email · '+lead.churchName,detail:lead.email,mode:'Log',submitText:'Next',fields:[{key:'how',label:'How',type:'select',value:'here',options:[{value:'here',label:'Write it here: their reply comes back to this church'},{value:'logged',label:'I already sent it from my own email'}]}]})
            .then(function(v){ if(!v) return; if(v.how==='logged') return logActivity(lead,kind,outcome,label,presetNote,true);
              openMessagePicker(state,lead,'EMAIL',function(note){ logActivity(lead,'EMAIL','','Email sent',note,true); },function(){ refresh(); }); })
            .catch(function(err){ toast(err.message||'Could not open the email'); });
        }
        var voicemail=outcome==='VOICEMAIL', noAnswer=outcome==='NO_ANSWER'||voicemail, booked=outcome==='BOOKED';
        // the planned step is what was just done: it stops being the next step, so the form asks what comes next
        var planDone=!noAnswer&&doneActionFor(lead.nextStep)&&doneActionFor(lead.nextStep)[2]===label;
        // a step that was due today or earlier is not carried forward: the rep says what really happens next
        var endToday=new Date(); endToday.setHours(23,59,59,999); var stale=!lead.nextStepAt||new Date(lead.nextStepAt)<=endToday;
        // a voicemail is followed by a WhatsApp an hour later, while they still remember the call (founder 2026-10-12)
        var nextValue=voicemail?'WhatsApp: follow up on the voicemail':noAnswer?'Call again':booked?'Demo':(planDone||stale)?'':(lead.nextStep||'');
        var nextAt=voicemail?toLocalInput(new Date(Date.now()+3600e3).toISOString()):(noAnswer||planDone||stale?'':toLocalInput(lead.nextStepAt));
        // what the AI read in the rep's own words fills the form; the rep checks it and saves (founder 2026-10-19)
        if(aiFill){ if(aiFill.nextStep) nextValue=booked&&/^demo\b/i.test(aiFill.nextStep)?'Demo':aiFill.nextStep; if(aiFill.nextStepAt) nextAt=toLocalInput(aiFill.nextStepAt); }
        // what happened in the demo (founder 2026-10-12): who was there, their questions, the plan, when they decide
        var demoFields=kind==='DEMO'?[{type:'section',label:'How the demo went'},
          {key:'attendees',label:'Who was there',placeholder:'Pastor, treasurer, two elders'},
          {key:'interest',label:'Plan they lean to',type:'select',options:options(INTERESTS),value:(aiFill&&aiFill.interest)||lead.interest||'UNSURE'},
          {key:'objections',label:'Their questions and objections',type:'textarea',wide:true,placeholder:'Fees, older members, the board must approve'},
          {key:'decisionAt',label:'When they decide',type:'date'},
          // a pastor's idea for Churpay heard in the demo (founder 2026-11-04): optional, saved to CRM › Ideas
          {type:'section',label:'Their ideas for Churpay',help:'Did the pastor suggest how Churpay could be better? Choose where in Churpay and write it in their words. Leave it empty if not.'}].concat(ideaFields(lead,true)):[];
        // the church's size, asked the first time they are reached: the biggest churches are called first
        var reachedNow=(kind==='CALL'&&outcome==='REACHED')||booked||['WHATSAPP','VISIT','DEMO'].indexOf(kind)>=0;
        var sizeFields=!lead.sizeBand&&reachedNow?[{key:'sizeBand',label:'How big is the church?',type:'select',options:options(SIZES),value:aiFill&&aiFill.sizeBand?aiFill.sizeBand:'',help:'Ask while you have them: the biggest churches are called first.'}]:[];
        // two more questions the first time they are reached (founder 2026-10-25: 4 of the 7 lost already had a system)
        if(reachedNow&&!lead.currentSystem) sizeFields=sizeFields.concat([
          {key:'currentSystem',label:'What do they use now?',type:'select',value:'',options:[{value:'',label:'Not asked yet'},{value:'Nothing yet',label:'Nothing yet'},{value:'Paper or Excel',label:'Paper or Excel'},{value:'Bank app or EFT only',label:'Bank app or EFT only'},{value:'Another church app',label:'Another church app'}]},
          {key:'systemName',label:'Which app?',placeholder:'Only for another church app'}]);
        if(reachedNow&&!lead.decisionMaker) sizeFields=sizeFields.concat([{key:'decisionMaker',label:'Who decides?',placeholder:'Senior pastor, the board, the treasurer'}]);
        // a real conversation gets the "What did they say?" box with Speak it
        var spoken=(kind==='CALL'&&outcome==='REACHED')||booked||kind==='VISIT'||kind==='DEMO'||(kind==='WHATSAPP'&&label!=='WhatsApp reply received');
        // a WhatsApp is logged as the chat itself: the message sent (from the template) and, for a reply, what they wrote
        var replyLog=label==='WhatsApp reply received';
        var chatFields=kind==='WHATSAPP'?[{key:'chat',label:replyLog?'Their reply, copied from WhatsApp':'The chat, copied from WhatsApp',type:'custom',wide:true,build:function(){ return chatField(lead,replyLog?'CHURCH':'REP',presetNote&&!replyLog?[{from:'REP',name:(state.me&&state.me.fullName)||'',at:'',text:presetNote}]:null,(state.me&&state.me.fullName)||''); }}]:[];
        // their reply can be added in the same window as what was sent (founder 2026-11-25)
        if(kind==='WHATSAPP'&&!replyLog) chatFields.push({key:'reply',label:'Their reply',type:'custom',wide:true,build:function(){ return replyField(lead,(state.me&&state.me.fullName)||''); }});
        if(kind==='WHATSAPP'&&!replyLog) presetNote='';
        // email last (founder 2026-10-25: 105 emails in October got 1 reply): a church with a phone is better called
        var emailHint=kind==='EMAIL'&&outcome!=='REPLIED'&&lead.phone?[{type:'help',label:'Churches answer calls and WhatsApp far more often than email. Email when there is no phone number.'}]:[];
        // a promise is a dated step (founder 2026-11-16): after reaching a church, the entry is saved with what happens
        // next and when. A demo plans its own follow-ups, an unanswered call its own retry, and a note is only a note.
        var mustPlan=!closed(lead)&&kind!=='NOTE'&&kind!=='DEMO'&&!noAnswer&&!booked;
        return formPanel({title:label,detail:aiFill?lead.churchName+' · read by AI from your words: check it, then save'+(aiFill.unsure?' · '+aiFill.unsure:''):lead.churchName,mode:'Log',submitText:'Log it',fields:emailHint.concat(chatFields).concat([
          // after a real conversation: "What did they say?", typed or spoken (founder 2026-10-25: notes on 38% of contacts)
          spoken?{key:'note',label:booked?'What was agreed':kind==='WHATSAPP'?'Your note (optional)':'What did they say?',type:'custom',wide:true,build:function(){ return noteWithMic(lead,{value:presetNote||'',placeholder:booked?'Who will be there, where it happens':'Their questions, what they use today, who decides. Or tap Speak it.'}); }}
          :{key:'note',label:kind==='NOTE'?'Note':kind==='WHATSAPP'?'Your note (optional)':outcome==='REPLIED'?'Their reply, copied from the email':booked?'What was agreed':'What was said',type:'textarea',wide:true,required:kind==='NOTE'||outcome==='REPLIED',value:presetNote||'',placeholder:noAnswer?'Optional':outcome==='REPLIED'?'Paste what they wrote':booked?'Who will be there, where it happens':'What they use today, objections, who decides'},
        ].concat(demoFields,sizeFields,[
          {type:'section',label:booked?'The demo':'Next step',help:mustPlan?'What you promised them, and when. You are reminded when it is due.':''},
          {key:'nextStep',label:booked?'What it is':'What happens next',value:nextValue,placeholder:'Send onboarding link',required:mustPlan},
          {key:'nextStepAt',label:booked?'Demo date and time':'When',type:'datetime-local',required:booked||mustPlan,value:booked&&!(aiFill&&aiFill.nextStepAt)?'':nextAt},
          {type:'section',label:'Field notes',help:'A photo of the church or the meeting, a voice note when typing is slow'+(kind==='VISIT'||kind==='DEMO'?', and where you were':'')+'.'},
          {key:'photo',label:'Photo',type:'custom',build:photoField},
          {key:'voice',label:'Voice note',type:'custom',build:voiceField}
        ])).concat(kind==='VISIT'||kind==='DEMO'?[{key:'location',label:'Location',type:'custom',build:function(){ return locationField(kind==='VISIT'); },wide:true}]:[])}).then(function(values){ if(!values) return;
          var body={kind:kind,note:booked?['Demo booked',values.note].filter(Boolean).join(' · '):values.note}; if(outcome) body.outcome=booked?'REACHED':outcome; if(booked) body.stage='DEMO'; if(mustPlan) body.needsNext=true; if(kind!=='NOTE'||values.nextStep||values.nextStepAt){ body.nextStep=values.nextStep; if(values.nextStepAt||!noAnswer) body.nextStepAt=fromLocalInput(values.nextStepAt); }
          if(values.location) body.location=values.location;
          if(kind==='DEMO') body.demo={attendees:values.attendees||'',objections:values.objections||'',interest:values.interest||'',decisionAt:values.decisionAt?new Date(values.decisionAt+'T12:00:00').toISOString():null};
          if(values.sizeBand) body.sizeBand=values.sizeBand;
          // the idea goes with the demo log; written without choosing where, it is filed under Something else (never lost)
          if(String(values.ideaText||'').trim()) body.idea={area:values.ideaArea||'OTHER',idea:values.ideaText,saidBy:values.ideaSaidBy||'',weight:values.ideaWeight||'NICE'};
          if(values.currentSystem) body.currentSystem=values.currentSystem==='Another church app'&&String(values.systemName||'').trim()?'Another app: '+String(values.systemName).trim():values.currentSystem;
          if(values.decisionMaker) body.decisionMaker=values.decisionMaker;
          if(values.chat||values.reply) body.chat=(values.chat||[]).concat(values.reply||[]);
          var jobs=[];
          if(values.photo) jobs.push(shrinkImage(values.photo).then(function(u){ if(fileTooBig(u)) throw new Error('That photo is too big even after shrinking'); return {kind:'PHOTO',name:values.photo.name,mime:u.slice(5,u.indexOf(';')),data:u}; }));
          if(values.voice) jobs.push(readFileDataUrl(values.voice).then(function(u){ if(fileTooBig(u)) throw new Error('That voice note is too long'); var mime=String(values.voice.type||'audio/webm').split(';')[0]; return {kind:'VOICE',name:'voice-note.'+(mime.split('/')[1]||'webm').replace('x-m4a','m4a'),mime:mime,data:u}; }));
          toast(jobs.length?'Saving…':'Logging…');
          return Promise.all(jobs).then(function(files){ if(files.length) body.files=files; return sendOrQueue({path:'/leads/'+lead.id+'/activities',body:body,label:label+' · '+lead.churchName,at:Date.now()}); })
            .then(function(r){ if(r&&r.queued){ toast('No signal. Saved on this phone; it will send when you are back online.'); return; } toast('Logged');
              if(aiFill&&aiFill.promising&&!lead.promisingAt) return request('/leads/'+lead.id+'/promising',{method:'POST',body:{promising:true}}).catch(function(){}).then(refresh).then(showWhatHappened);
              return refresh().then(showWhatHappened); });
        }).catch(function(err){ toast(err.message||'Could not log that'); });
      }
      function signupBox(lead){
        var box=make('div','sales-crm-demo-check sales-crm-signup');
        box.appendChild(make('b','',lead.stage==='DEMO'?'Ready to sign up?':'Sign them up'));
        box.appendChild(make('p','beta-form-help','Opens churpay.com’s sign-up filled in with '+lead.churchName+'’s details, credited to '+(lead.ownerName?String(lead.ownerName).split(' ')[0]:'you')+'. Fill it in together, or send it.'));
        var st=make('p','beta-form-help'); box.appendChild(st);
        function paint(s){ clear(st); if(!s) return; var words={SENT:'Sign-up link made · not opened yet',OPENED:'Opened · not sent yet',APPLIED:'Applied on churpay.com'}; st.appendChild(make('em','stw '+(s.state==='APPLIED'?'ok':s.state==='OPENED'?'wait':'off'),words[s.state]+' · '+whenLabel(s.state==='APPLIED'?s.appliedAt:s.state==='OPENED'?s.openedAt:s.createdAt))); }
        request('/leads/'+lead.id+'/signup').then(function(d){ paint(d.status); }).catch(function(){});
        var acts=make('div','sales-crm-quick');
        var open=make('button','btn primary'); open.type='button'; open.appendChild(icon('clipboard-check')); open.appendChild(document.createTextNode(' Sign up together'));
        var send=make('button','btn ghost'); send.type='button'; send.appendChild(icon('brand-whatsapp')); send.appendChild(document.createTextNode(' WhatsApp the link'));
        function make1(){ return request('/leads/'+lead.id+'/signup-handoff',{method:'POST',body:{}}).then(function(r){ paint(r.status); return r.url; }); }
        open.addEventListener('click',function(){
          // the tab opens on the tap (a pop-up opened after a wait is blocked), then goes to the link
          var w=window.open('about:blank','_blank'); open.disabled=true;
          make1().then(function(url){ if(w) w.location.href=url; else window.location.href=url; }).catch(function(err){ if(w) w.close(); toast(err.message||'Could not make the link'); }).then(function(){ open.disabled=false; });
        });
        send.addEventListener('click',function(){ send.disabled=true;
          make1().then(function(url){
            var hi='Hello'+(lead.contactName?' '+String(lead.contactName).split(/\s+/)[0]:'')+',';
            var me=(state.me&&state.me.fullName)||'';
            var text=hi+'\n\nHere is '+lead.churchName+'’s Churpay sign-up, already filled in with what we have. It takes about 15 minutes; have the church’s bank letter and the pastor’s ID ready.\n\n'+url+'\n\n'+me;
            openMessagePicker(state, lead, 'WHATSAPP', function(){ toast('Message ready in WhatsApp'); }, function(){ refresh(); }, {name:'',subject:'Your Churpay sign-up',body:text.trim()});
          }).catch(function(err){ toast(err.message||'Could not make the link'); }).then(function(){ send.disabled=false; });
        });
        acts.appendChild(open); acts.appendChild(send); box.appendChild(acts);
        return box;
      }
      // 2 brief before the call: written when the church has news since the last one, kept on the lead
      function briefRow(lead){
        var right=make('span','sales-crm-row-actions'); var again=make('button','sales-crm-text-action','Refresh'); again.type='button'; right.appendChild(again);
        var row=illoRow('il-notes','Brief','Writing the brief…',right); var small=row.querySelector('small');
        function show(d){ if(!d||d.empty||!d.brief){ small.textContent='A brief shows here once something is logged.'; again.hidden=true; return; } small.textContent=d.brief; again.hidden=false; again.title='Written '+whenLabel(d.at); }
        again.addEventListener('click',function(){ again.disabled=true; small.textContent='Writing the brief…'; request('/leads/'+lead.id+'/ai/brief',{method:'POST'}).then(show).catch(function(err){ toast(err.message||'Could not write it'); }).then(function(){ again.disabled=false; }); });
        request('/leads/'+lead.id+'/ai/brief').then(show).catch(function(){ small.textContent='The brief could not be written just now.'; });
        return row;
      }
      // 1 call notes: the rep says it in their own words; the AI fills the entry form, the rep checks and saves
      function aiNoteBox(lead){
        var wrap=make('div','inline-action-card'); var form=make('div','drawer-form inline-action-form beta-action-form');
        var fl=make('label','field field-wide'); fl.appendChild(make('span','','Or tell it in your own words')); var ta=document.createElement('textarea'); ta.rows=2; ta.placeholder='Spoke to the pastor, liked it, wants a demo after the board meets on the 4th'; fl.appendChild(ta); form.appendChild(fl);
        var acts=make('div','inline-page-actions'); var go=make('button','btn ghost'); go.type='button'; go.appendChild(icon('sparkles')); go.appendChild(document.createTextNode(' Fill it in for me')); acts.appendChild(go); form.appendChild(acts); wrap.appendChild(form);
        go.addEventListener('click',function(){ var words=ta.value.trim(); if(words.length<3){ toast('Write what happened first'); ta.focus(); return; }
          go.disabled=true; toast('Reading it…');
          request('/leads/'+lead.id+'/ai/note',{method:'POST',body:{words:words}}).then(function(d){ var sg=d.suggestion; var a=DONE_ACTIONS.filter(function(x){ return x[2]===sg.action; })[0]||DONE_ACTIONS[6];
            ta.value=''; return logActivity(lead,a[0],a[1],a[2],sg.note,true,sg); })
            .catch(function(err){ toast(err.message||'Could not read it'); }).then(function(){ go.disabled=false; }); });
        return wrap;
      }
      // 4 a reply, read: what they mean, and the step it asks for in one tap
      function replyReadNode(lead, rd){
        var box=make('small','sales-crm-edited','\u2726 '+(rd.meaning||''));
        var a=rd.action?DONE_ACTIONS.filter(function(x){ return x[2]===rd.action; })[0]:null;
        if(a&&!closed(lead)){ var b=make('button','sales-crm-text-action',a[2]+(rd.nextStepAt?' · '+whenLabel(rd.nextStepAt):'')); b.type='button'; b.style.marginLeft='8px';
          b.addEventListener('click',function(){ logActivity(lead,a[0],a[1],a[2],'',true,{nextStep:rd.nextStep,nextStepAt:rd.nextStepAt}); }); box.appendChild(b); }
        return box;
      }
      function editActivity(lead, a){
        var k=KINDS[a.kind]||KINDS.NOTE; var files=a.files||[];
        var fields=[{key:'note',label:a.kind==='NOTE'?'Note':'What was said',type:'textarea',wide:true,required:a.kind==='NOTE',value:a.note||''}];
        if(a.kind==='WHATSAPP') fields.unshift({key:'chat',label:'The chat, copied from WhatsApp',type:'custom',wide:true,build:function(){ return chatField(lead,'CHURCH',a.chat,(state.me&&state.me.fullName)||''); }});
        if(files.length) fields.push({type:'section',label:'Attached',help:'Untick a photo or voice note to take it off.'},{key:'keep',label:'Keep',type:'custom',wide:true,build:function(){ return keepFilesField(a); }});
        if(files.length<3) fields.push({type:'section',label:'Add',help:'The right photo, or a voice note.'},{key:'photo',label:'Photo',type:'custom',build:photoField},{key:'voice',label:'Voice note',type:'custom',build:voiceField});
        formPanel({title:'Edit '+k[1].toLowerCase(),detail:lead.churchName+' · '+whenLabel(a.createdAt)+'. What happened, when and where stay as logged.',mode:'Log',submitText:'Save changes',fields:fields}).then(function(values){ if(!values) return;
          var body={note:values.note}; if(values.keep&&values.keep.length) body.removeFileIds=values.keep; if(a.kind==='WHATSAPP') body.chat=values.chat||[];
          var jobs=[];
          if(values.photo) jobs.push(shrinkImage(values.photo).then(function(u){ if(fileTooBig(u)) throw new Error('That photo is too big even after shrinking'); return {kind:'PHOTO',name:values.photo.name,mime:u.slice(5,u.indexOf(';')),data:u}; }));
          if(values.voice) jobs.push(readFileDataUrl(values.voice).then(function(u){ if(fileTooBig(u)) throw new Error('That voice note is too long'); var mime=String(values.voice.type||'audio/webm').split(';')[0]; return {kind:'VOICE',name:'voice-note.'+(mime.split('/')[1]||'webm').replace('x-m4a','m4a'),mime:mime,data:u}; }));
          toast('Saving…');
          return Promise.all(jobs).then(function(fl){ if(fl.length) body.files=fl; return request('/activities/'+a.id,{method:'PATCH',body:body}); }).then(function(){ toast('Entry updated'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not save the change'); });
      }
      function editComment(a, c){
        formPanel({title:'Edit comment',detail:whenLabel(c.createdAt)+' · '+(c.authorName||c.authorEmail||''),mode:'Log',submitText:'Save changes',fields:[
          {key:'body',label:'Comment',type:'textarea',wide:true,required:true,value:c.body||''}
        ]}).then(function(values){ if(!values) return;
          return request('/activity-comments/'+c.id,{method:'PATCH',body:{body:values.body}}).then(function(){ toast('Comment updated'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not save the comment'); });
      }
      function commentOn(a){
        var k=KINDS[a.kind]||KINDS.NOTE;
        formPanel({title:'Comment on this '+k[1].toLowerCase(),detail:whenLabel(a.createdAt)+' · '+(a.actorName||'')+(a.note?' · “'+String(a.note).slice(0,80)+'”':''),mode:'Log',submitText:'Add comment',fields:[
          {key:'body',label:'Comment',type:'textarea',wide:true,required:true,placeholder:'Good call. Send the pricing tomorrow.'}
        ]}).then(function(values){ if(!values) return;
          return request('/activities/'+a.id+'/comments',{method:'POST',body:{body:values.body}}).then(function(){ toast('Comment added'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not add the comment'); });
      }
      function deleteActivity(a){
        var k=KINDS[a.kind]||KINDS.NOTE;
        formPanel({title:'Delete this '+k[1].toLowerCase()+'?',detail:whenLabel(a.createdAt)+(a.note?' · “'+String(a.note).slice(0,80)+'”':'')+'. Its photos and voice notes go too. This cannot be undone.',mode:'Log',danger:true,submitText:'Delete',fields:[]}).then(function(values){ if(!values) return;
          return request('/activities/'+a.id,{method:'DELETE'}).then(function(){ toast('Entry deleted'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not delete it'); });
      }
      function moveStage(lead){
        formPanel({title:'Move stage',detail:lead.churchName+' · Onboarding, Trial and Won also move by themselves when the church signs up.',mode:'CRM',fields:[
          {key:'stage',label:'Stage',type:'select',value:lead.stage,options:options(STAGES.filter(function(s){ return s[0]!=='LOST'; }))}
        ]}).then(function(values){ if(!values||values.stage===lead.stage) return; return patch(lead.id,{stage:values.stage},'Stage moved'); });
      }
      function markLost(lead){
        // a reason that can be counted, then the rep's own words (founder 2026-10-17: lost reasons as choices)
        formPanel({title:'Mark lost',detail:lead.churchName,mode:'CRM',danger:true,submitText:'Mark lost',fields:[
          {key:'lostCategory',label:'Why was it lost?',type:'select',required:true,value:'',options:[{value:'',label:'Choose a reason'}].concat(LOST_CHOICES.map(function(c){ return {value:c[0],label:c[1]}; }))},
          {key:'lostReason',label:'In your words',type:'textarea',wide:true,placeholder:'Staying with their bank’s speedpoint; revisit in January'}
        ]}).then(function(values){ if(!values) return; var label=(LOST_CHOICES.filter(function(c){ return c[0]===values.lostCategory; })[0]||[])[1]||'Other';
          return patch(lead.id,{stage:'LOST',lostCategory:values.lostCategory,lostReason:String(values.lostReason||'').trim()||label},'Marked lost'); });
      }
      // Done or WhatsApp from a list row: the log form opens over the lead as soon as it has loaded
      request('/leads/'+leadId).then(function(data){ paint(data); if(pendingLog){ var q=pendingLog; pendingLog=null; logActivity(data.lead,q[0],q[1],q[2],q[3]); }
        else if(pendingPostpone){ var why=pendingPostpone; pendingPostpone=null; postponeDemo(data.lead,why); }
        else if(pendingDo){ pendingDo=false; if(!closed(data.lead)) doPlanned(data.lead); } })
        .catch(function(err){ toast(err.message||'Could not open the lead'); p.close(null); });
    }

    /* ---- sales team (owner only) ---- */
    function openTeam(){
      var p=openPanel('Sales team','Who can own leads. A rep signs in at '+SIGN_IN_URL+' and sees only their own leads.','Owner only'); p.focus(); p.onClose=function(){ loadReps().then(load); };
      var card=make('div','card'); var top=make('div','sales-crm-head'); top.appendChild(make('h3','','People')); var add=make('button','btn primary'); add.type='button'; add.appendChild(icon('plus')); add.appendChild(document.createTextNode(' Add sales rep')); top.appendChild(add); card.appendChild(top);
      var teamHost=make('div','beta-table-host sales-team-table'); teamHost.id='salesCrmTeamTable'; card.appendChild(teamHost); p.shell.appendChild(card);
      var calHost=make('div'); p.shell.appendChild(calHost); calendarCard(calHost,state.me);
      var sigHost=make('div'); p.shell.appendChild(sigHost); signatureCard(sigHost,state.me,'Founder and CEO');
      function showPassword(rep, password){
        var note=make('div','card sales-crm-secret'); note.appendChild(make('h3','','Temporary password for '+rep.fullName));
        note.appendChild(make('p','beta-form-help','Shown once. Send it to them privately; they sign in at '+SIGN_IN_URL+' with '+rep.email+' and should change it under Account.'));
        var code=make('code','',password); note.appendChild(code);
        var copy=make('button','btn ghost'); copy.type='button'; copy.appendChild(icon('copy')); copy.appendChild(document.createTextNode(' Copy')); copy.addEventListener('click',function(){ if(navigator.clipboard) navigator.clipboard.writeText(password).then(function(){ toast('Copied'); }); });
        note.appendChild(copy); p.shell.insertBefore(note,card);
      }
      function paint(){
        BetaTables.renderInto(teamHost,[
          {label:'Name',render:function(r){ var w=make('div'); w.appendChild(make('strong','',r.fullName)); w.appendChild(make('p','beta-muted-line',r.email)); return w; }},
          {label:'Phone',render:function(r){ return r.phone||'-'; }},
          {label:'Regions',render:function(r){ return r.canSignIn?regionWords(r.regions):'-'; }},
          {label:'Open leads',align:'right',render:function(r){ return String(r.openLeads||0); }},
          {label:'Target',align:'right',render:function(r){ return r.canSignIn?String(r.monthlyTarget||0)+' a month':'-'; }},
          {label:'Won · 30d',align:'right',render:function(r){ return String(r.won30d||0); }},
          {label:'First 30 days',render:function(r){ if(!r.plan) return make('span','muted','—'); var e=make('em','stw '+(r.plan.day>30?'late':'wait'),'Day '+r.plan.day+' · '+r.plan.done+' of '+r.plan.total); e.title='The new rep’s plan: manual, policies, a demo shadowed, first step, first demo, first paying church'; return e; }},
          {label:'Last activity',render:function(r){ return r.lastActivityAt?whenLabel(r.lastActivityAt):'-'; }},
          {label:'Status',render:function(r){ return !r.active?'Inactive':(r.canSignIn?'Active':'Owner'); }},
          {label:'Actions',render:function(r){ if(!r.canSignIn) return BetaTables.actionButtons([{label:'Edit',action:'edit',cls:'ghost',extra:{'rep-id':r.id}},{label:'Copy signup link',action:'link',cls:'ghost',more:true,extra:{'rep-id':r.id}}]);
            return BetaTables.actionButtons([{label:'Regions',action:'regions',cls:'ghost',extra:{'rep-id':r.id}},{label:'Commission',action:'commission',cls:'ghost',extra:{'rep-id':r.id}},{label:'Edit',action:'edit',cls:'ghost',extra:{'rep-id':r.id}},{label:'Copy signup link',action:'link',cls:'ghost',more:true,extra:{'rep-id':r.id}},{label:'New password',action:'reset',cls:'ghost',more:true,extra:{'rep-id':r.id}},{label:r.active?'Deactivate':'Enable',action:'toggle',cls:r.active?'danger':'ghost',more:true,extra:{'rep-id':r.id}}]); }}
        ],state.reps,make('div','beta-table-empty','No one yet'),{ariaLabel:'Sales team',noPaging:true});
      }
      function reload(){ return loadReps().then(paint).then(paintRegions); }
      // Regions (founder 2026-10-17: 'yes build regions'): where the churches are, and who services each place
      var regionsHost=make('div'); p.shell.insertBefore(regionsHost,calHost);
      var regionsOpen={}; // which provinces are unfolded (founder 2026-11-16: 'can we fold these'); all folded to start
      function paintRegions(){
        return request('/regions').then(function(d){ clear(regionsHost);
          var c=make('div','card'); var h=make('div','sales-crm-head'); h.appendChild(make('h3','','Regions')); c.appendChild(h);
          c.appendChild(make('p','beta-form-help','Where the churches in the CRM are and who services each place. New website sign-ups, demo bookings and app enquiries go to the rep for their city, then to the rep for the whole province, then to whoever gets website sign-ups. Set a rep\u2019s places with Regions on their row.'));
          var shown=(d.provinces||[]).filter(function(pv){ return pv.open+pv.won>0||pv.reps.length||pv.cities.some(function(ct){ return ct.reps.length; }); });
          if(!shown.length){ c.appendChild(make('p','table-count-note','No churches have a province yet')); regionsHost.appendChild(c); return; }
          shown.forEach(function(pv){
            var rows=make('div','rows'); rows.style.marginBottom='4px';
            var who=pv.reps.length?pv.reps.join(', ')+' (all of it)':'';
            var byCity=pv.cities.some(function(ct){ return ct.reps.length; });
            var cities=pv.cities.filter(function(ct){ return ct.open+ct.won>0||ct.reps.length; });
            // the province is one row; its cities fold under it and open on a tap (the row is the button)
            var right=make('span','sales-crm-quick'); right.appendChild(make('em','stw '+(who?'ok':byCity?'wait':(pv.open?'late':'off')),who||(byCity?'By city':'Nobody')));
            var chev=cities.length?icon(regionsOpen[pv.province]?'chevron-up':'chevron-down'):null; if(chev) right.appendChild(chev);
            var head=illoRow('ob-globe',pv.province,pv.open+' open · '+pv.won+' won'+(cities.length?' · '+cities.length+(cities.length===1?' city':' cities'):'')+(pv.unowned?' · '+pv.unowned+' with no rep':'')+(pv.noCity?' · '+pv.noCity+' with no city':''),right);
            rows.appendChild(head);
            var kids=[];
            cities.forEach(function(ct){
              var names=ct.reps.length?ct.reps.join(', '):'';
              var r=illoRow('ob-church',ct.city,ct.open+' open · '+ct.won+' won'+(ct.unowned?' · '+ct.unowned+' with no rep':''),make('em','stw '+(names?'ok':(ct.open?'wait':'off')),names||'Nobody'));
              r.style.marginLeft='24px'; r.hidden=!regionsOpen[pv.province]; kids.push(r); rows.appendChild(r); });
            if(cities.length){
              head.style.cursor='pointer'; head.setAttribute('role','button'); head.tabIndex=0; head.setAttribute('aria-expanded',regionsOpen[pv.province]?'true':'false');
              var flip=function(){ var on=!regionsOpen[pv.province]; regionsOpen[pv.province]=on; kids.forEach(function(k){ k.hidden=!on; }); head.setAttribute('aria-expanded',on?'true':'false');
                var fresh=icon(on?'chevron-up':'chevron-down'); right.replaceChild(fresh,chev); chev=fresh; };
              head.addEventListener('click',flip); head.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); flip(); } });
            }
            c.appendChild(rows);
          });
          regionsHost.appendChild(c);
        }).catch(function(){});
      }
      function editRegions(rep){
        var rp=openPanel('Regions · '+rep.fullName,'The provinces and cities '+String(rep.fullName).split(' ')[0]+' services. New churches there go to them first.','Owner only'); rp.focus();
        var body=make('div'); rp.shell.appendChild(body); body.appendChild(make('p','table-count-note','Loading…'));
        request('/regions').then(function(d){ clear(body);
          var mine=(rep.regions||[]); var boxes=[];
          function has(pv,city){ return mine.some(function(r){ return r.province===pv&&String(r.city||'')===String(city||''); }); }
          var provs=(d.provinces||[]).slice().sort(function(a,b){ return (b.open+b.won)-(a.open+a.won); });
          provs.forEach(function(pv){
            var c=make('div','card'); c.style.marginBottom='12px'; var h=make('div','sales-crm-head'); h.appendChild(make('h3','',pv.province)); h.appendChild(make('span','muted',pv.open+pv.won?(pv.open+' open · '+pv.won+' won'):'No churches yet')); c.appendChild(h);
            var grid=make('div'); grid.style.cssText='display:grid;grid-template-columns:repeat(auto-fill,minmax(220px,1fr));gap:8px';
            function box(label, sub, city){ var l=make('label','field field-checkbox beta-form-check'); var i=make('input'); i.type='checkbox'; i.checked=has(pv.province,city); l.appendChild(i); var t=make('span',''); t.appendChild(document.createTextNode(label)); if(sub) t.appendChild(make('small','',' '+sub)); l.appendChild(t); grid.appendChild(l); boxes.push({province:pv.province,city:city,input:i}); return i; }
            var all=box('All of '+pv.province,pv.reps.filter(function(n){ return n!==rep.fullName; }).length?'· also '+pv.reps.filter(function(n){ return n!==rep.fullName; }).join(', '):'',null);
            var cityBoxes=pv.cities.map(function(ct){ var others=ct.reps.filter(function(n){ return n!==rep.fullName; }); return box(ct.city,[ct.open+ct.won?(ct.open+ct.won)+' churches':'',others.length?'· '+others.join(', '):''].filter(Boolean).join(' '),ct.city); });
            function sync(){ cityBoxes.forEach(function(cb){ cb.disabled=all.checked; if(all.checked) cb.checked=false; }); }
            all.addEventListener('change',sync); sync();
            c.appendChild(grid); body.appendChild(c);
          });
          var save=make('button','btn primary'); save.type='button'; save.appendChild(icon('check')); save.appendChild(document.createTextNode(' Save regions'));
          var acts=make('div','beta-form-actions'); acts.appendChild(save); body.appendChild(acts);
          save.addEventListener('click',function(){ save.disabled=true;
            var regions=boxes.filter(function(b){ return b.input.checked; }).map(function(b){ return {province:b.province,city:b.city}; });
            request('/reps/'+rep.id,{method:'PATCH',body:{regions:regions}}).then(function(){ toast('Regions saved for '+String(rep.fullName).split(' ')[0]); rp.close(); return reload(); })
              .catch(function(err){ save.disabled=false; toast(err.message||'Could not save the regions'); }); });
        }).catch(function(err){ clear(body); body.appendChild(make('p','table-count-note',err.message||'Could not load the regions')); });
      }
      add.addEventListener('click',function(){
        formPanel({title:'Add sales rep',detail:'Creates their sign-in. You get a temporary password to pass on.',mode:'Owner only',submitText:'Add rep',fields:[
          {key:'fullName',label:'Full name',required:true,autocomplete:'off'},{key:'email',label:'Work email',type:'email',required:true,autocomplete:'off',help:'Their sign-in, and where the security code is sent.'},{key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',autocomplete:'off',placeholder:'082 123 4567',help:'Their own number. Reminders of demos and promised follow-ups go here on WhatsApp.'}
        ]}).then(function(values){ if(!values) return; return request('/reps',{method:'POST',body:values}).then(function(data){ return reload().then(function(){ showPassword(data.rep,data.temporaryPassword); }); }); })
          .catch(function(err){ toast(err.message||'Could not add the rep'); });
      });
      teamHost.addEventListener('click',function(ev){
        var btn=ev.target.closest('[data-beta-row-action]'); if(!btn) return; var rep=state.reps.filter(function(r){ return r.id===btn.getAttribute('data-rep-id'); })[0]; if(!rep) return;
        var action=btn.getAttribute('data-beta-row-action');
        if(action==='edit'){ formPanel({title:'Edit '+rep.fullName,detail:rep.email,mode:'Owner only',fields:[{key:'fullName',label:'Full name',required:true,value:rep.fullName},(rep.email===String(state.me.email||'').toLowerCase()?{key:'email',label:'Email on your signature',type:'email',value:rep.contactEmail||rep.email,autocomplete:'off',help:'You still sign in with '+rep.email+'. Churches see this address on your email signature.'}:{key:'email',label:'Work email',type:'email',required:true,value:rep.email,autocomplete:'off',help:'Their sign-in and where the security code goes. Changing it keeps their leads and commission; they sign in again with the new one.'}),{key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',value:rep.phone||'',placeholder:'082 123 4567',help:'Their own number. Reminders of demos and promised follow-ups go here on WhatsApp.'}].concat(rep.canSignIn?[{key:'monthlyTarget',label:'Monthly target (paid churches)',type:'number',inputmode:'numeric',value:rep.monthlyTarget},{key:'takesInbound',label:'Gets website sign-ups',type:'select',value:rep.takesInbound?'true':'false',options:[{value:'true',label:'Yes: sign-ups and demo bookings go to them as they arrive'},{value:'false',label:'No: I assign them'}]},{key:'digestSmsEnabled',label:'Morning SMS when steps are due',type:'select',value:rep.digestSmsEnabled===false?'false':'true',options:[{value:'true',label:'On'},{value:'false',label:'Off'}]}]:[]).concat(rep.earnsCommission?[
            {type:'section',label:'Commission terms',help:'Rands per church, earned once when its first paid invoice clears. Changes apply to commissions earned from now on.'},
            {key:'commissionGrowth',label:'Growth · monthly',type:'number',inputmode:'numeric',value:rep.commissionGrowthCents/100},{key:'commissionChurchPlus',label:'Church+ · monthly',type:'number',inputmode:'numeric',value:rep.commissionChurchPlusCents/100},{key:'clawbackDays',label:'Taken back if the church stops paying within (days)',type:'number',inputmode:'numeric',value:rep.clawbackDays==null?90:rep.clawbackDays,help:'0 = never. A church that stops paying inside this period gives the commission back (a minus line if already paid out).'},
            {key:'commissionAnnual',label:'Any annual plan',type:'number',inputmode:'numeric',value:rep.commissionAnnualCents/100},{key:'bonusTarget',label:'Bonus target (paid churches in a month)',type:'number',inputmode:'numeric',value:rep.bonusTarget},{key:'bonus',label:'Bonus',type:'number',inputmode:'numeric',value:rep.bonusCents/100}]:[])}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:v}).then(function(){ toast('Saved'); if(rep.email!==String(state.me.email||'').toLowerCase()) return reload(); return request('/me').then(function(d){ state.me=d.me||state.me; signatureCard(sigHost,state.me,'Founder and CEO'); return reload(); }); }); }).catch(function(err){ toast(err.message); }); }
        if(action==='link'){ copyText(SIGNUP_BASE+rep.referralCode,'Signup link copied'); }
        if(action==='regions') editRegions(rep);
        if(action==='commission'){ var cp=openPanel('Commission · '+rep.fullName,'What they have earned, month by month. A month can be marked paid once it has ended.','Owner only'); cp.focus(); var host=make('div'); cp.shell.appendChild(host); renderCommission(host,{repEmail:rep.email,month:thisMonth(),canPay:true}); }
        if(action==='reset'){ formPanel({title:'New password for '+rep.fullName,detail:'Their current password stops working at once.',mode:'Owner only',danger:true,submitText:'Make new password',fields:[]}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:{resetPassword:true}}).then(function(data){ showPassword(data.rep,data.temporaryPassword); }); }).catch(function(err){ toast(err.message); }); }
        if(action==='toggle'){ formPanel({title:(rep.active?'Deactivate ':'Enable ')+rep.fullName,detail:rep.active?'They are signed out at once and can no longer sign in. Their leads stay in their name until you reassign them.':'They can sign in again.',mode:'Owner only',danger:rep.active,submitText:rep.active?'Deactivate':'Enable',fields:[]}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:{active:!rep.active}}).then(reload); }).catch(function(err){ toast(err.message); }); }
      });
      reload();
    }

    tabs.addEventListener('click',function(ev){ var s=ev.target.closest('[data-view]'); if(!s) return; state.view=s.getAttribute('data-view'); state.search=''; searchInput.value=''; load(); });
    tabs.addEventListener('keydown',function(ev){ if(ev.key!=='Enter'&&ev.key!==' ') return; var s=ev.target.closest('[data-view]'); if(!s) return; ev.preventDefault(); s.click(); });
    var searchTimer=null; searchInput.addEventListener('input',function(){ window.clearTimeout(searchTimer); searchTimer=window.setTimeout(function(){ state.search=searchInput.value.trim(); load(); },280); });
    ownerSelect.addEventListener('change',function(){ state.owner=ownerSelect.value; load(); });
    provinceSelect.addEventListener('change',function(){ state.province=provinceSelect.value; state.city=''; load(); });
    citySelect.addEventListener('change',function(){ state.city=citySelect.value; load(); });
    planBtn.addEventListener('click',planFirst); visitsBtn.addEventListener('click',planVisits); callBtn.addEventListener('click',callList);
    addBtn.addEventListener('click',addLead); findBtn.addEventListener('click',findChurches); teamBtn.addEventListener('click',openTeam); activityBtn.addEventListener('click',openActivity); notifBtn.addEventListener('click',openNotifications); assignBtn.addEventListener('click',openAssign); reportBtn.addEventListener('click',openReport);
    // churches already on Churpay: each gets its own link, emailed to its pastor and admins, after the owner sees the list
    ratingsBtn.addEventListener('click',function(){
      request('/feedback/ask-churches').then(function(d){
        var p=openPanel('Ask churches for ratings','Emails each live church\u2019s pastor and admins a link to rate Churpay and say where we can improve. Churches asked in the last 90 days are skipped.','Ratings'); p.focus();
        var box=make('div','sunset-overview');
        box.appendChild(bigEl(String(d.people),'people at '+d.churches+' church'+(d.churches===1?'':'es')+' will get the email'));
        var rows=make('div','rows'); rows.style.marginTop='12px';
        d.list.forEach(function(c){ rows.appendChild(illoRow(c.skip?'ob-more':'ob-church',c.name,c.skip||(c.people+' '+(c.people===1?'person':'people')),make('em','stw '+(c.skip?'off':'ok'),c.skip?'Skipped':'Will ask'))); });
        box.appendChild(rows);
        var acts=make('div','sales-crm-quick'); acts.style.marginTop='12px';
        var send=make('button','btn primary'); send.type='button'; send.appendChild(icon('send')); send.appendChild(document.createTextNode(' Send '+d.people+' email'+(d.people===1?'':'s'))); send.disabled=!d.people;
        send.addEventListener('click',function(){ send.disabled=true; request('/feedback/ask-churches',{method:'POST',body:{}}).then(function(r){ toast('Sent '+r.sent+' email'+(r.sent===1?'':'s')+(r.failed?' · '+r.failed+' failed':'')); p.close(null); }).catch(function(err){ send.disabled=false; toast(err.message||'Could not send'); }); });
        var cancel=make('button','btn ghost','Cancel'); cancel.type='button'; cancel.addEventListener('click',function(){ p.close(null); });
        acts.appendChild(send); acts.appendChild(cancel); box.appendChild(acts); p.shell.appendChild(box);
      }).catch(function(err){ toast(err.message||'Could not load the churches'); });
    }); moreBtn.addEventListener('click',openImportExport);
    tableHost.addEventListener('click',function(ev){ var ac=ev.target.closest('[data-account-id]'); if(ac){ openAccount(ac.getAttribute('data-account-id')); return; } var b=ev.target.closest('[data-lead-id]'); if(b){ openLead(b.getAttribute('data-lead-id')); return; } var tr=ev.target.closest('tbody tr,.sales-crm-agenda-row'); if(tr&&!ev.target.closest('button,a')){ var o=tr.querySelector('[data-lead-id]'); if(o) openLead(o.getAttribute('data-lead-id')); } });

    // the CRM tab's cards open a lead straight into its sheet (super-sunset.js)
    if(window.SalesCrm){ window.SalesCrm.openLead=openLead; window.SalesCrm.reload=load; }
    renderTabs();
    var ready=request('/me').then(function(data){
      state.role=data.role; state.me=data.me||{}; state.plan=data.plan||null; state.promises=data.promises||null; outboxWho=String(state.me.email||'').toLowerCase();
      request('/ai/status').then(function(a){ state.ai=!!(a&&a.on); askBtn.hidden=coachBtn.hidden=!state.ai; }).catch(function(){ state.ai=false; });
      if(state.role==='OWNER'){ teamBtn.hidden=false; activityBtn.hidden=IS_OWNER_PORTAL; ownerField.hidden=false; ratingsBtn.hidden=false; }
      // a rep gets the same list for themselves: My history (founder 2026-10-26)
      else { headText.querySelector('h3').textContent='Your leads'; sub.textContent='Every church you are speaking to. Demo bookings the owner hands you land here too.';
        activityBtn.hidden=false; clear(activityBtn); activityBtn.appendChild(icon('history')); activityBtn.appendChild(document.createTextNode(' My history')); }
      if(opts.onReady && opts.onReady(state)===false) return;
      outboxChanged(); flushOutbox().then(function(n){ if(n) load(); });
      return loadReps().then(load).then(function(){
        // a comment email's button lands here: open that church
        var m=/^#lead-([0-9a-f-]{36})$/i.exec(window.location.hash||''); if(m){ try{ history.replaceState(null,'',window.location.pathname); }catch(_e){} openLead(m[1]); }
        loadNotifCount(); window.setInterval(function(){ if(!document.hidden) loadNotifCount(); }, 120000);
        askWhatHappened(); window.setInterval(function(){ if(!document.hidden) askWhatHappened(); }, 300000);
      });
    }).catch(function(err){ meta.textContent=err.status===401||err.status===403?'Sign in again to see the pipeline.':"Couldn't load the pipeline."; if((err.status===401||err.status===403)&&opts.onSignedOut) opts.onSignedOut(); });
    return {reload:load,ready:ready,state:state};
  }


  /* ---- email signature: built from the person's own CRM details, copied as rich text for Outlook or Gmail ---- */
  // Email clients keep only inline styles and plain tables, so the signature is built that way.
  function signatureHtml(me, title){
    function esc(v){ return String(v||'').replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
    var link=me.referralCode?SIGNUP_BASE+me.referralCode:'https://churpay.com/onboarding', phone=String(me.phone||'').trim(), tel=phone.replace(/[^\d+]/g,''), email=String(me.contactEmail||me.email||'').trim();
    var line='padding:0;border:0;font-family:Arial,Helvetica,sans-serif;font-size:13px;line-height:19px;color:#525C66;';
    return '<table cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;">'+
      '<tr><td style="padding:0 0 10px 0;border:0;"><img src="https://api.churpay.com/assets/brand/churpay-wordmark.png" alt="Churpay" width="118" height="26" style="display:block;width:118px;height:26px;border:0;" /></td></tr>'+
      '<tr><td style="padding:0;border:0;font-family:Arial,Helvetica,sans-serif;font-size:15px;line-height:20px;font-weight:bold;color:#121514;">'+esc(me.fullName||'')+'</td></tr>'+
      '<tr><td style="'+line+'">'+esc(title)+' · Churpay</td></tr>'+
      '<tr><td style="'+line+'padding-top:6px;">'+(phone?'<a href="tel:'+esc(tel)+'" style="color:#121514;text-decoration:none;">'+esc(phone)+'</a> · ':'')+
        (email?'<a href="mailto:'+esc(email)+'" style="color:#121514;text-decoration:none;">'+esc(email)+'</a>':'')+'</td></tr>'+
      '<tr><td style="'+line+'padding-top:10px;">Giving and church admin in one place. <a href="'+esc(link)+'" style="color:#087F73;font-weight:bold;text-decoration:none;">Start your church free</a></td></tr>'+
      '</table>';
  }
  /* a new rep's first 30 days (founder 2026-10-09): what to do, and what the records already show done */
  function planCard(host, plan, opts){
    if(!host||!plan) return; clear(host); opts=opts||{};
    var c=make('section','card'); c.appendChild(make('h3','','Your first 30 days'+(opts.name?' · '+opts.name:'')));
    c.appendChild(make('div','sub',plan.done+' of '+plan.total+' done · day '+plan.day+(plan.done===plan.total?' · all done, well done':'')));
    var rows=make('div','rows');
    plan.items.forEach(function(it){
      var right=make('span','sales-crm-row-actions'); right.appendChild(make('em','stw '+(it.doneAt?'ok':'wait'),it.doneAt?'Done'+(it.manual?'':' · from the records'):(it.manual?'To do':'Not yet')));
      if(it.manual){ var b=make('button','sales-crm-text-action',it.doneAt?'Untick':'Tick'); b.type='button'; b.addEventListener('click',function(){ request('/me/plan',{method:'PATCH',body:{key:it.key,done:!it.doneAt,repEmail:opts.repEmail}}).then(function(r){ planCard(host,r.plan,opts); }).catch(function(err){ toast(err.message||'Could not save'); }); }); right.appendChild(b); }
      rows.appendChild(illoRow(it.doneAt?'ob-cert':'ob-more',it.title,it.doneAt?whenLabel(it.doneAt):'',right)); });
    c.appendChild(rows); host.appendChild(c);
  }
  function signatureCard(host, me, title){
    if(!host||!me) return;
    while(host.firstChild) host.removeChild(host.firstChild);
    var html=signatureHtml(me, title);
    var card=make('section','card sl-sig-card'); card.appendChild(make('h3','','Email signature'));
    card.appendChild(make('div','sub','Your Churpay signature for Outlook or Gmail. It carries your signup link, so churches that sign up from your emails are yours.'));
    var box=make('div','sl-sig'); box.innerHTML=html; card.appendChild(box);
    var copy=make('button','btn block','Copy signature'); copy.type='button';
    copy.addEventListener('click',function(){
      var done=function(){ toast('Signature copied. Paste it into Outlook or Gmail.'); };
      var fallback=function(){ var r=document.createRange(); r.selectNodeContents(box); var sel=getSelection(); sel.removeAllRanges(); sel.addRange(r); try{ document.execCommand('copy'); done(); }catch(_e){} sel.removeAllRanges(); };
      if(window.ClipboardItem&&navigator.clipboard&&navigator.clipboard.write){
        navigator.clipboard.write([new ClipboardItem({'text/html':new Blob([html],{type:'text/html'}),'text/plain':new Blob([box.innerText],{type:'text/plain'})})]).then(done,fallback);
      } else fallback();
    });
    card.appendChild(copy);
    var steps=make('details','sl-sig-steps'); steps.appendChild(make('summary','','How to add it to Outlook or Gmail'));
    [['Outlook on a Mac: ','Outlook › Settings › Signatures › +, name it "Churpay" and paste (Cmd + V). Under Choose default signature, pick your churpay.com account and choose "Churpay" for new messages and for replies.'],
     ['New Outlook: ','Outlook › Settings › Accounts › Signatures. Outlook on Windows: File › Options › Mail › Signatures.'],
     ['Gmail: ','the gear › See all settings › General › Signature › Create new, paste, choose it for new emails and replies, then Save changes at the bottom.']].forEach(function(x){ var para=make('p'); para.appendChild(make('b','',x[0])); para.appendChild(document.createTextNode(x[1])); steps.appendChild(para); });
    card.appendChild(steps);
    host.appendChild(card);
  }
  // the owner portal's rail bell: unread CRM notifications, opened from any tab (founder 2026-10-09)
  function updateRailBell(n){ var bell=document.querySelector('.rail [data-rail="bell"]'); if(!bell||!IS_OWNER_PORTAL) return; var dot=bell.querySelector('b'); if(dot) dot.hidden=!n; bell.setAttribute('aria-label',n?'Notifications, '+n+' unread':'Notifications'); bell.setAttribute('title',n?n+' unread':'Notifications'); }
  function railCount(){ var t=''; try{ t=localStorage.getItem('churpay.super.token')||''; }catch(_e){} if(!t||!IS_OWNER_PORTAL) return; request('/notifications').then(function(d){ updateRailBell(d.unread||0); }).catch(function(){}); }
  if(IS_OWNER_PORTAL){ window.setTimeout(railCount,800); window.setInterval(railCount,120000); if(window.ChurpayLive) window.ChurpayLive.on(function(ev){ if(ev.t==='sales_notifications'||ev.t==='resync') railCount(); }); }
  // a file the API serves only with the token, fetched fresh each time (a payslip PDF changes when the run does)
  function fileBlob(path){ return fetch(API+path,{headers:{Authorization:'Bearer '+token()},credentials:'same-origin'}).then(function(res){ if(!res.ok) return res.text().then(function(t){ var j=null; try{ j=JSON.parse(t); }catch(_e){} throw new Error((j&&j.error)||('HTTP '+res.status)); }); return res.blob(); }); }
  window.SalesCrm={renderActivityPage:renderActivityPage,fileBlob:fileBlob,openNotifications:function(){ if(exposed.openNotifications) exposed.openNotifications(); else toast('Open the CRM first'); },renderSources:renderSources,renderFoundPage:renderFoundPage,renderDemoDone:renderDemoDone,renderCardGiving:renderCardGiving,openCardGivingTab:openCardGivingTab,renderKitStock:renderKitStock,calendarCard:calendarCard,planCard:planCard,signatureCard:signatureCard,openTemplateManager:openTemplateManager,flushOutbox:flushOutbox,mount:mount,request:request,formPanel:formPanel,toast:toast,renderCommission:renderCommission,statementHtml:statementHtml,copyText:copyText,signupLink:function(code){ return code?SIGNUP_BASE+code:''; }};
})();
