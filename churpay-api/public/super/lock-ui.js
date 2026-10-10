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
  function bricks(pct, count, cls){ count=count||12; var on=Math.round(Math.max(0,Math.min(100,Number(pct)||0))/100*count); var d=make('div','bricks'+(cls?' '+cls:'')); for(var i=0;i<count;i++){ var b=make('i'); if(i<on) b.className='on'; d.appendChild(b); } return d; }
  // the page's heading line: what this pill is for, and its 32px pill buttons on the right (the first one dark)
  function head(title, sub, buttons){ var hd=make('div','page-head lock-head'); var t=make('div'); t.appendChild(make('h3','',title)); if(sub) t.appendChild(make('p','',sub)); hd.appendChild(t); var a=make('div','page-head-actions lock-head-actions'); (buttons||[]).forEach(function(b){ if(b) a.appendChild(b); }); hd.appendChild(a); return hd; }
  // a 22px card; corner = {label, icon, onClick} draws the lock's "See all"-style chip at the top right
  function card(title, sub, corner){ var c=make('section','card sunset lock-card'); c.setAttribute('data-sunset-record','1'); if(title) c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('div','sub',sub));
    if(corner){ var ic=make('div','ic'); var go=make('button','ic-go'); go.type='button'; go.appendChild(icon(corner.icon||'arrow-up-right')); go.appendChild(make('em','ic-t',corner.label||'See all')); if(corner.onClick) go.addEventListener('click',corner.onClick); ic.appendChild(go); c.appendChild(ic); }
    return c; }
  function rows(cls){ return make('div','rows'+(cls?' '+cls:'')); }
  function actBtn(a){ var b=make('button',a.cls||''); b.type='button'; if(a.icon) b.appendChild(icon(a.icon)); b.appendChild(document.createTextNode((a.icon?' ':'')+a.label)); if(a.title) b.title=a.title; b.addEventListener('click',function(ev){ ev.stopPropagation(); a.onClick&&a.onClick(ev); }); if(a.hidden) b.hidden=true; return b; }
  // one row: illustration · title and line · (amount) (status word) (28px buttons). onClick makes the whole row press
  function row(o){ o=o||{}; var d=make('div',o.cls||''); d.appendChild(illo(o.illo));
    var s=make('span','row-txt'); s.appendChild(make('b','',o.title||'')); if(o.meta) s.appendChild(make('small','',o.meta)); d.appendChild(s);
    var end=make('span','row-end'); var any=false;
    if(o.amount!=null&&o.amount!==''){ end.appendChild(make('b','row-amt num'+(o.amountCls?' '+o.amountCls:''),o.amount)); any=true; }
    if(o.kind&&o.word){ var pressable=!!o.onClick&&!(o.actions&&o.actions.length); var w;
      // an action word on a row you can press is drawn as a button, a status as plain words (the lock's rule)
      if(pressable&&ROW_ACTION_WORD.test(String(o.word).trim())){ w=make('em','rowbtn '+o.kind,o.word); w.appendChild(icon('chevron-right')); }
      else { w=stw(o.kind,o.word); if(pressable){ var nav=icon('chevron-right'); nav.className='ti ti-chevron-right nav'; w.appendChild(nav); } }
      end.appendChild(w); any=true; }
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
  function actions(buttons){ var bar=make('div','fin-actions lock-actions'); (buttons||[]).forEach(function(b){ if(b) bar.appendChild(b); }); return bar; }
  window.LockUI={make:make,icon:icon,illo:illo,stw:stw,bricks:bricks,head:head,card:card,rows:rows,row:row,list:list,kpis:kpis,grid:grid,fine:fine,actions:actions,actBtn:actBtn};
})();
