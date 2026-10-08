/* Who we are, and the policies to read and accept (founder 2026-10-08), on each team member's own page: the sales app
   and the staff page, under Account. Reads GET /api/super/company/me; accepting is POST /company/policies/:id/accept. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function day(v){ var d=new Date(v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}); }
  function renderText(body){
    var w=make('div','co-text'); String(body||'').split(/\n{2,}/).forEach(function(block){
      var lines=block.split('\n'); if(lines.every(function(l){ return /^\s*[-•]\s+/.test(l); })){ var ul=make('ul'); lines.forEach(function(l){ ul.appendChild(make('li','',l.replace(/^\s*[-•]\s+/,''))); }); w.appendChild(ul); }
      else w.appendChild(make('p','',block)); });
    return w;
  }
  var host=null;
  function load(){ if(!host) return; request('/company/me').then(render).catch(function(){ clear(host); }); }
  function render(d){
    clear(host); var id=d.identity||{};
    if(id.mission||id.vision){
      var c=make('section','card'); c.style.gridColumn='1/-1'; c.appendChild(make('h3','','Who we are')); c.appendChild(make('div','sub','Churpay’s mission, vision and values'));
      var mv=make('div','com-mv');
      [['Mission',id.mission],['Vision',id.vision]].forEach(function(x){ if(!x[1]) return; var b=make('div'); b.appendChild(make('small','',x[0])); b.appendChild(make('p','',x[1])); mv.appendChild(b); });
      c.appendChild(mv);
      if(id.valuesLine) c.appendChild(make('p','com-values-line',id.valuesLine));
      var vg=make('div','com-values'); (id.values||[]).forEach(function(v){ var b=make('div','com-value'); b.appendChild(icon(v.icon||'star')); var t=make('b'); var tt=String(v.title||''); t.appendChild(make('span','com-initial',tt.charAt(0))); t.appendChild(document.createTextNode(tt.slice(1))); b.appendChild(t); b.appendChild(make('p','',v.text)); vg.appendChild(b); });
      c.appendChild(vg); host.appendChild(c);
    }
    // anyone on the team reports a data problem: a lost phone, a list sent to the wrong person (POPIA)
    var rc=make('section','card'); rc.style.gridColumn='1/-1'; rc.appendChild(make('h3','','Report a data problem')); rc.appendChild(make('div','sub','Lost your phone, sent a list to the wrong person, or think an account was broken into? Tell Churpay straight away; the owner is told at once.'));
    var rb=make('button','btn ghost'); rb.type='button'; rb.appendChild(icon('alert-triangle')); rb.appendChild(document.createTextNode(' Report it')); rb.addEventListener('click',reportIncident); rc.appendChild(rb);
    // the document library: the latest sales manual, brand files and templates
    if((d.documents||[]).length){ var dc=make('section','card'); dc.style.gridColumn='1/-1'; dc.appendChild(make('h3','','Documents')); dc.appendChild(make('div','sub','The latest versions: use these, not old copies on your phone'));
      var dl=make('div','com-policies'); d.documents.forEach(function(doc){ var r=make('div','com-policy'); var l=make('div'); l.appendChild(make('b','',doc.title)); l.appendChild(make('small','',doc.description||'')); r.appendChild(l);
        var right=make('div','com-policy-right');
        if(doc.link){ var a=make('a','btn ghost'); a.href=doc.link; a.target='_blank'; a.rel='noopener'; a.appendChild(icon('external-link')); a.appendChild(document.createTextNode(' Open')); right.appendChild(a); }
        (doc.files||[]).slice(0,2).forEach(function(f){ var b=make('button','btn ghost'); b.type='button'; b.appendChild(icon('file-download')); b.appendChild(document.createTextNode(' '+String(f.filename).slice(0,28))); b.addEventListener('click',function(){ openDoc(f); }); right.appendChild(b); });
        r.appendChild(right); dl.appendChild(r); }); dc.appendChild(dl); host.appendChild(dc); }
    var pol=d.policies||[]; if(!pol.length){ host.appendChild(rc); return; }
    var open=pol.filter(function(p){ return !p.accepted; }).length;
    var pc=make('section','card'); pc.style.gridColumn='1/-1'; pc.appendChild(make('h3','','Policies')); pc.appendChild(make('div','sub',open?open+' to read and accept':'You have accepted them all'));
    var rows=make('div','com-policies');
    pol.forEach(function(p){ var r=make('div','com-policy'); var l=make('div'); l.appendChild(make('b','',p.title)); l.appendChild(make('small','',p.summary||'')); r.appendChild(l);
      var right=make('div','com-policy-right'); right.appendChild(make('em','stw '+(p.accepted?'ok':'wait'),p.accepted?'Accepted '+day(p.acceptedAt):'To read'));
      var b=make('button','btn '+(p.accepted?'ghost':'primary')); b.type='button'; b.appendChild(icon(p.accepted?'eye':'book')); b.appendChild(document.createTextNode(p.accepted?' Read':' Read and accept'));
      b.addEventListener('click',function(){ readPolicy(p); }); right.appendChild(b); r.appendChild(right); rows.appendChild(r); });
    pc.appendChild(rows); host.appendChild(pc); host.appendChild(rc);
  }
  function reportIncident(){
    C().formPanel({title:'Report a data problem',detail:'Write what you know now. You do not have to be sure it is serious.',mode:'POPIA',submitText:'Send to the owner',fields:[
      {key:'title',label:'In a few words',required:true,placeholder:'My phone with the sales app was stolen'},
      {key:'happenedOn',label:'When it happened',type:'date'},
      {key:'whatHappened',label:'What happened',type:'textarea',rows:4,wide:true},
      {key:'dataAffected',label:'What data could be affected',placeholder:'Church contacts in my pipeline'}
    ]}).then(function(v){ if(!v) return; return request('/company/incidents',{method:'POST',body:v}).then(function(){ C().toast('Sent. The owner has been told.'); }); })
      .catch(function(err){ C().toast((err&&err.message)||'Could not send'); });
  }
  function openDoc(f){
    fetch(API+'/company/files/'+f.id,{headers:{Authorization:'Bearer '+token()}}).then(function(r){ if(!r.ok) throw new Error('Could not open it'); return r.blob(); })
      .then(function(blob){ var url=URL.createObjectURL(blob); var a=document.createElement('a'); a.href=url; a.download=f.filename||'document'; document.body.appendChild(a); a.click(); a.remove(); window.setTimeout(function(){ URL.revokeObjectURL(url); },4000); })
      .catch(function(err){ C().toast(err.message||'Could not open it'); });
  }
  function readPolicy(p){
    C().formPanel({title:p.title,detail:(p.summary||'')+(p.version>1?' · version '+p.version:''),mode:'Policies',submitText:p.accepted?'Close':'I have read it and accept it',fields:[
      {key:'text',label:'',type:'custom',wide:true,build:function(){ var w=renderText(p.body); w.read=function(){ return null; }; return w; }}
    ]}).then(function(v){ if(!v||p.accepted) return; return request('/company/policies/'+p.id+'/accept',{method:'POST',body:{}}).then(function(){ C().toast('Accepted'); load(); }); })
      .catch(function(err){ C().toast((err&&err.message)||'Could not save'); });
  }
  (function style(){ var st=document.createElement('style'); st.textContent=
    '.com-mv{display:grid;grid-template-columns:1fr 1fr;gap:14px;margin:8px 0 12px}.com-mv small{font-size:11px;font-weight:700;letter-spacing:.04em;text-transform:uppercase;color:var(--muted)}.com-mv p{margin:4px 0 0;font-size:16px;font-weight:600;line-height:1.45;color:var(--ink)}'+
    '.com-values{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px}.com-value{border:1px solid var(--line);border-radius:12px;padding:12px}.com-value i{font-size:20px;color:var(--cp-primary,#0EA5B7)}.com-value b{display:block;margin:4px 0 2px;color:var(--ink)}.com-value p{margin:0;font-size:13px;color:var(--muted);line-height:1.45}'+
    '.com-initial{color:var(--cp-primary,#0EA5B7);font-size:20px;font-weight:800;margin-right:1px}.com-values-line{margin:0 0 10px;font-size:16px;font-weight:700;color:var(--ink)}'+
    '.com-policies{display:grid;gap:0;margin-top:6px}.com-policy{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:10px 0;border-bottom:1px solid var(--line)}.com-policy:last-child{border-bottom:0}.com-policy b{display:block;color:var(--ink)}.com-policy small{color:var(--muted);font-size:12px}'+
    '.com-policy-right{display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:flex-end}'+
    '.co-text p{margin:0 0 10px;line-height:1.55}.co-text ul{margin:0 0 10px 18px;padding:0}.co-text li{margin:0 0 6px;line-height:1.5}'+
    '@media (max-width:640px){.com-mv{grid-template-columns:1fr}.com-policy{flex-direction:column;align-items:flex-start}}';
    document.head.appendChild(st); })();
  window.ChurpayCompanyMe={mount:function(el){ host=el; load(); },reload:load};
})();
