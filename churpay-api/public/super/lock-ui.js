/* The lock's building blocks for the owner portal's business tabs (founder 2026-10-10: "business tabs we add on
   owner please don't move away from ui/ux that is us"). The same pieces the church portal is built from
   (admin/beta-sunset.js: card, rows, row, stw, bricks, kpis), as DOM builders so Finance, HR and Company render
   records the way every other page does: a 22px card, rows with a sunset illustration, a 13px title and an 11.5px
   line, the status word with its icon, and 28px pill buttons in the row. Tables stay for month-by-month numbers. */
(function(){
  'use strict';
  var SVG_NS='http://www.w3.org/2000/svg';
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null&&text!=='') n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function illo(id){ var svg=document.createElementNS(SVG_NS,'svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true'); svg.setAttribute('class','il'); var use=document.createElementNS(SVG_NS,'use'); use.setAttribute('href','#'+(id||'ob-more')); svg.appendChild(use); return svg; }
  var ROW_ACTION_WORD=/^(Activate|Add|Approve|Ask|Assign|Buy|Call|Change|Choose|Confirm|Connect|Contact|Count|Download|Export|Fix|Get|Invite|Match|Open|Pay|Plan|Publish|Reconcile|Record|Reply|Review|Run|See|Send|Set a|Set up|Share|Show|Start|Support|Try|Upgrade|Upload|Use)\b/;
  var STW_ICON={ok:'circle-check-filled',new:'sparkles',wait:'clock',late:'alert-circle',off:'circle'};
  function stw(kind, text){ var em=make('em','stw '+(kind||'off')); em.appendChild(icon(STW_ICON[kind]||'circle')); em.appendChild(document.createTextNode(String(text==null?'':text))); return em; }
  // a person's picture: one of our illustrated people, picked from the name so the same person always looks the same
  // (the church portal's people lists do the same; an object's illustration is never used for a person)
  var AVATAR_SKIN=['#6B4630','#8A5A3B','#A9754F','#C68B59'], AVATAR_SHIRT=['#E07A5F','#3D405B','#F2CC8F','#09A895'], AVATAR_BG=['#FBF0E6','#F6DCC8','#CFE5F2','#E3F5F2'];
  function avatarSvg(name){
    var h=0, key=String(name||'').toLowerCase(); for(var i=0;i<key.length;i++){ h=(h*31+key.charCodeAt(i))>>>0; }
    var skin=AVATAR_SKIN[h%4], shirt=AVATAR_SHIRT[(h>>>2)%4], bg=AVATAR_BG[(h>>>4)%4], hair=(h>>>6)%4;
    var hairSvg=hair===0?'<path d="M12 16c0-9 16-10 16-1-3-3-11-4-16 1z" fill="#3D405B"/>':hair===1?'':hair===2?'<path d="M11.5 15c0-8.5 17-9.5 17-.5-4-3-13-3-17 .5z" fill="#E07A5F"/><circle cx="27" cy="9" r="3" fill="#E07A5F"/>':'<path d="M12.5 15.5c-.5-6 4-9 7.5-9s8 3 7.5 9c-2-3.5-5-4.5-7.5-4.5s-5.5 1-7.5 4.5z" fill="#3D405B"/>';
    var puff=hair===1?'<circle cx="20" cy="12" r="9.5" fill="#3D405B"/>':'';
    return '<svg viewBox="0 0 40 40" aria-hidden="true"><circle cx="20" cy="20" r="20" fill="'+bg+'"/>'+puff+'<path d="M6 41c0-9 6-14 14-14s14 5 14 14z" fill="'+shirt+'"/><circle cx="20" cy="17" r="8" fill="'+skin+'"/>'+hairSvg+'</svg>';
  }
  // the demo's people avatar (founder 2026-11-11): initials in a soft grey circle, no drawn faces
  function avatar(name){ var av=make('span','av ini'); av.textContent=String(name||'').replace(/^(the|a)\s+/i,'').split(/\s+/).filter(function(w){ return /[a-z0-9]/i.test(w); }).slice(0,2).map(function(w){ return w.charAt(0); }).join('').toUpperCase() || '?'; return av; }
  // the lock's big number with its note under a card's title
  function big(value, note){ var d=make('div','close-num'); d.appendChild(make('b','num',value)); d.appendChild(make('span','',note||'')); return d; }
  // open a tab's pill by its label (the corner chip of an overview card)
  function go(panel, label){ var nav=document.querySelector('#nav button[data-tab="'+panel+'"]'); if(nav&&!nav.classList.contains('active')) nav.click();
    window.setTimeout(function(){ var bar=document.querySelector('.panel[data-panel="'+panel+'"] .section-tabs'); if(!bar) return; var b=Array.prototype.filter.call(bar.querySelectorAll('button'),function(x){ var t=(x.querySelector('.qa-label')||x).textContent.trim(); return t===label||t.indexOf(label)===0; })[0]; if(b) b.click(); window.scrollTo({top:0,behavior:'smooth'}); },nav&&!nav.classList.contains('active')?120:0); }
  // figures only (founder 2026-11-18: "these bars are not consistent and do we need them", "figures only everywhere in portals where there are bars"): nothing is drawn; an empty fragment so appendChild(bricks(...)) still works
  function bricks(){ return document.createDocumentFragment(); }
  // the page's heading line: what this pill is for, and its 32px pill buttons on the right (the first one dark)
  function head(title, sub, buttons){ var hd=make('div','page-head lock-head'); var t=make('div'); t.appendChild(make('h3','',title)); if(sub) t.appendChild(make('p','',sub)); hd.appendChild(t); var a=make('div','page-head-actions lock-head-actions'); (buttons||[]).forEach(function(b){ if(b) a.appendChild(b); }); hd.appendChild(a); return hd; }
  // a 22px card; corner = {label, icon, onClick} draws the lock's "See all"-style chip at the top right
  function card(title, sub, corner){ var c=make('section','card sunset lock-card'); c.setAttribute('data-sunset-record','1'); if(title) c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('div','sub',sub));
    if(corner){ var ic=make('div','ic'); var go=make('button','ic-go'); go.type='button'; go.appendChild(icon(corner.icon||'arrow-up-right')); go.appendChild(make('em','ic-t',corner.label||'See all')); if(corner.onClick) go.addEventListener('click',corner.onClick); ic.appendChild(go); c.appendChild(ic); }
    return c; }
  function rows(cls){ return make('div','rows'+(cls?' '+cls:'')); }
  function actBtn(a){ var b=make('button',a.cls||''); b.type='button'; if(a.icon) b.appendChild(icon(a.icon)); b.appendChild(document.createTextNode((a.icon?' ':'')+a.label)); if(a.title) b.title=a.title; b.addEventListener('click',function(ev){ ev.stopPropagation(); a.onClick&&a.onClick(ev); }); if(a.hidden) b.hidden=true; return b; }
  // one row: illustration · title and line · (amount) (status word) (28px buttons). onClick makes the whole row press
  function row(o){ o=o||{}; var d=make('div',o.cls||''); d.appendChild(o.avatar?avatar(o.avatar):illo(o.illo));
    // new look (owner demo): a status word sits at the start of the small line — grey when fine, ink and bold when
    // someone must act — and the row ends in a button; an action word is that button
    var actionWord=o.kind&&o.word&&ROW_ACTION_WORD.test(String(o.word).trim());
    var statusInLine=o.kind&&o.word&&!actionWord;
    var need=o.kind==='wait'||o.kind==='late';
    var s=make('span','row-txt'); s.appendChild(make('b','',o.title||''));
    if(o.meta||statusInLine){ var sm=make('small'); if(statusInLine){ sm.appendChild(make('em','stw-in'+(need?' need':''),o.word)); if(o.meta) sm.appendChild(document.createTextNode(' · ')); } if(o.meta) sm.appendChild(document.createTextNode(o.meta)); s.appendChild(sm); }
    d.appendChild(s);
    var end=make('span','row-end'); var any=false;
    if(o.amount!=null&&o.amount!==''){ end.appendChild(make('b','row-amt num'+(o.amountCls?' '+o.amountCls:''),o.amount)); any=true; }
    var hasActs=!!(o.actions&&o.actions.filter(Boolean).length);
    if(o.onClick&&!hasActs){ var w=make('em','rowbtn'+(need?' solid':''),actionWord?o.word:'Open'); end.appendChild(w); any=true; }
    var acts=(o.actions||[]).filter(Boolean); if(acts.length){ var ra=make('span','row-acts'); acts.forEach(function(a){ ra.appendChild(a instanceof Element?a:actBtn(a)); }); end.appendChild(ra); any=true; }
    if(any) d.appendChild(end);
    if(o.onClick){ d.classList.add('act'); d.setAttribute('role','button'); d.tabIndex=0; d.addEventListener('click',o.onClick); d.addEventListener('keydown',function(ev){ if(ev.key==='Enter'||ev.key===' '){ ev.preventDefault(); o.onClick(ev); } }); }
    return d; }
  // a list of records as rows: each(item) returns the row() options; empty is the line shown when there is nothing
  function list(host, items, each, empty){ var r=rows(); (items||[]).forEach(function(it, i){ r.appendChild(row(each(it, i))); }); if(!(items||[]).length) r.appendChild(emptyLine(empty||'Nothing yet.')); host.appendChild(r); return r; }
  function emptyLine(text){ var d=make('div','quiet'); d.appendChild(illo('ob-more')); var s=make('span'); s.appendChild(make('b','',text)); d.appendChild(s); return d; }
  // the lock's small number tiles: label, number, a note under it
  function kpis(items, cls){ var k=make('div','kpis two'+(cls?' '+cls:'')); (items||[]).forEach(function(t){ var d=make('div'); d.appendChild(make('span','',t.label)); var b=make('b','num'+(t.tone?' '+t.tone:''),t.value); d.appendChild(b); if(t.note) d.appendChild(make('small','',t.note)); k.appendChild(d); }); return k; }
  function grid(cls){ return make('div','nv-grid hy lock-grid'+(cls?' '+cls:'')); }
  function fine(text){ return make('p','fine',text); }
  // Home's top row (founder 2026-11-16: owner HR "Yes, like Home"): three tall blocks, each a title, one large figure
  // with a short line, and rows under it. items: [{title, big, note, rows:[{illo,title,meta,kind,word}], corner}]
  function blocks(items){ var g=make('div','nv-grid hy lock-grid lock-blocks'); (items||[]).slice(0,3).forEach(function(it){
    var c=card(it.title,'',it.corner||null); c.appendChild(big(String(it.big),it.note||''));
    if((it.rows||[]).length){ var r=rows(); it.rows.forEach(function(x){ r.appendChild(row(x)); }); c.appendChild(r); }
    g.appendChild(c); }); return g; }
  function actions(buttons){ var bar=make('div','fin-actions lock-actions'); (buttons||[]).forEach(function(b){ if(b) bar.appendChild(b); }); return bar; }
  // a page shown inside the portal, with Print (the same viewer as payslips and the investor pack); never a public link
  // Churpay's own printed documents (founder 2026-11-18: "fix our documents to use this ui/ux and fix our logo to be
  // the real one"): one page for all of them — paper behind, a white card, the title and its line on the left, the
  // real logo on the right, ruled tables, figures in tiles. body is the document's own HTML; css adds to the sheet.
  var DOC_LOGO='/assets/brand/churpay-wordmark.png?v=20260912sunset1';
  var DOC_CSS='@font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2");font-weight:300 800}html,body{margin:0;background:#F4F5F3;color:#121514;font-family:"Figtree",system-ui,sans-serif;font-size:13px;line-height:1.45}'+
    '.p{max-width:760px;margin:18px auto;background:#fff;border-radius:20px;padding:26px 28px}.hd{display:flex;justify-content:space-between;align-items:flex-start;gap:16px;margin-bottom:18px}.hd h1{margin:0;font-size:22px;font-weight:600;letter-spacing:-.01em}.hd p{margin:4px 0 0;color:#5B6360}.hd img{height:24px;width:auto;flex:none;margin-top:3px}'+
    'h3{margin:22px 0 4px;font-size:14px;font-weight:600}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}th{font-size:11px;color:#5B6360;font-weight:500;text-align:left;padding:6px 0;border-bottom:1px solid #E1E4E1;text-transform:uppercase;letter-spacing:.04em}th.n,td.n{text-align:right}td{padding:7px 0;border-top:1px solid #E1E4E1}tr.t td{font-weight:600;border-top:1.5px solid #121514}td.c{width:70px;color:#5B6360}'+
    '.k{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin:14px 0}.k div{border:1px solid #E1E4E1;border-radius:14px;padding:12px 14px}.k span{display:block;font-size:11px;color:#5B6360}.k b{display:block;font-size:19px;font-weight:600;font-variant-numeric:tabular-nums;letter-spacing:-.01em}'+
    '.two{display:grid;grid-template-columns:1.2fr 1fr;gap:18px}.fine{font-size:11px;color:#5B6360}'+
    '@media print{html,body{background:#fff}.p{margin:0;max-width:none;border-radius:0;padding:6px}}@media (max-width:640px){.k{grid-template-columns:repeat(2,1fr)}.two{grid-template-columns:1fr}}';
  function docEsc(v){ return String(v==null?'':v).replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
  function doc(title, sub, body, css){
    return '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Churpay · '+docEsc(title)+'</title><style>'+DOC_CSS+(css||'')+'</style></head><body><main class="p"><div class="hd"><div><h1>'+docEsc(title)+'</h1>'+(sub?'<p>'+docEsc(sub)+'</p>':'')+'</div><img src="'+DOC_LOGO+'" alt="Churpay"></div>'+body+'</main></body></html>';
  }
  function viewer(title, html, sub){
    var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex='1200';
    var panel=make('div','beta-modal beta-form-modal sales-crm-modal team-pay-viewer'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true'); panel.setAttribute('aria-label',title);
    var head=make('div','beta-form-modal__head'); var tw=make('div'); tw.appendChild(make('h3','',title)); tw.appendChild(make('p','',sub||'Print, or choose Save as PDF in the print window')); head.appendChild(tw);
    var hb=make('div','sales-crm-modal-actions'); var pr=make('button','btn primary'); pr.type='button'; pr.appendChild(icon('printer')); pr.appendChild(document.createTextNode(' Print'));
    var x=make('button','beta-form-modal__close'); x.type='button'; x.setAttribute('aria-label','Close'); x.appendChild(icon('x')); hb.appendChild(pr); hb.appendChild(x); head.appendChild(hb);
    var frame=make('iframe','team-pay-frame'); frame.setAttribute('title',title); frame.srcdoc=html;
    panel.appendChild(head); panel.appendChild(frame); backdrop.appendChild(panel); document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
    function close(){ backdrop.remove(); document.removeEventListener('keydown',onKey,true); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); }
    function onKey(ev){ if(ev.key==='Escape'){ ev.preventDefault(); close(); } }
    document.addEventListener('keydown',onKey,true); x.addEventListener('click',close);
    pr.addEventListener('click',function(){ try{ frame.contentWindow.focus(); frame.contentWindow.print(); }catch(_e){} }); pr.focus();
    return {close:close};
  }
  // A plan as a portal page (founder 2026-10-19: 'i dont like the way share raise, launch and social open is not our
  // ui/ux'): the plan's own cards, rows and tables right on the pill's page, a row of chips to jump between its
  // sections, and Print (the whole document, printed from a hidden frame, nothing opens).
  function planPage(host, opts){
    if(!host) return; while(host.firstChild) host.removeChild(host.firstChild);
    var API='/api/super', tk=''; try{ tk=localStorage.getItem('churpay.super.token')||''; }catch(_e){}
    function get(q){ return fetch(API+opts.path+(q||''),{headers:{Authorization:'Bearer '+tk},credentials:'same-origin'}).then(function(r){ return r.json().then(function(j){ if(!r.ok) throw new Error((j&&j.error)||'Could not open the plan'); return j; }); }); }
    var pr=make('button','btn ghost'); pr.type='button'; pr.appendChild(icon('printer')); pr.appendChild(document.createTextNode(' Print'));
    pr.addEventListener('click',function(){ pr.disabled=true; get('?print=1').then(function(d){ var f=make('iframe'); f.setAttribute('aria-hidden','true'); f.style.cssText='position:fixed;width:0;height:0;border:0;right:0;bottom:0'; f.srcdoc=d.html||''; f.onload=function(){ try{ f.contentWindow.focus(); f.contentWindow.print(); }catch(_e){} setTimeout(function(){ f.remove(); },60000); }; document.body.appendChild(f); }).catch(function(err){ if(window.SalesCrm&&SalesCrm.toast) SalesCrm.toast(err.message); }).then(function(){ pr.disabled=false; }); });
    var hd=head(opts.title||'Plan',opts.sub||'',[pr]); host.appendChild(hd);
    // the portal's record-page tidier would turn the plan's cards into bare table pages; it leaves [data-sunset-replaced] alone
    var body=make('div','plan-native'); body.setAttribute('data-sunset-replaced','1'); body.appendChild(make('p','table-count-note','Loading the plan…')); host.appendChild(body);
    get('').then(function(d){
      if(d.title) hd.querySelector('h3').textContent=d.title; if(d.sub&&!opts.sub){ var p=hd.querySelector('p')||hd.firstChild.appendChild(make('p')); p.textContent=d.sub; }
      body.innerHTML=d.content||'';
      // the portal's cards carry 'sunset' for their white face; the plan documents get it from their own frame
      [].forEach.call(body.querySelectorAll('section.card:not(.beta-guide)'),function(c){ c.classList.add('sunset'); });
      // the sections, as chips to jump to (the plan's own tabs would be a second pill bar)
      var secs=[].slice.call(body.querySelectorAll('#overview, .plan-sec[id]')); if(secs.length>1){ var jump=make('div','plan-jump'); secs.forEach(function(sec){ var h=sec.querySelector('.sunset-page-head h3'); var c=make('button','chip',h?h.textContent:sec.id); c.type='button'; c.addEventListener('click',function(){ sec.scrollIntoView({behavior:'smooth',block:'start'}); }); jump.appendChild(c); }); body.insertBefore(jump,body.firstChild); }
      body.addEventListener('click',function(e){ var b=e.target.closest('[data-go]'); if(!b) return; var t=body.querySelector('#'+b.getAttribute('data-go')); if(t) t.scrollIntoView({behavior:'smooth',block:'start'}); });
      // narrow screens turn tables into cards; each cell carries its column name
      [].forEach.call(body.querySelectorAll('.beta-app-list table'),function(t){ var hs=[].map.call(t.querySelectorAll('thead th'),function(x){ return x.textContent; }); [].forEach.call(t.querySelectorAll('tbody tr'),function(r){ [].forEach.call(r.children,function(c,i){ if(hs[i]) c.setAttribute('data-label',hs[i]); }); }); });
    }).catch(function(err){ body.innerHTML=''; body.appendChild(make('p','table-count-note',err.message||'Could not open the plan')); });
  }
  window.LockUI={blocks:blocks,doc:doc,viewer:viewer,planPage:planPage,make:make,icon:icon,illo:illo,avatar:avatar,big:big,go:go,stw:stw,bricks:bricks,head:head,card:card,rows:rows,row:row,list:list,kpis:kpis,grid:grid,fine:fine,actions:actions,actBtn:actBtn};
})();
