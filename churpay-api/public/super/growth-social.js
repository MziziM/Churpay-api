/* Growth › Social (founder 2026-10-19: 'add on growth'): the 90-day social plan, as Company › Launch shows the launch
   plan. A LockUI card with the plan's numbers and decisions; the whole plan opens in the viewer. Owner only. */
(function(){
  var API='/api/super', TOKEN_KEY='churpay.super.token';
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function toast(m){ if(window.SalesCrm&&window.SalesCrm.toast) window.SalesCrm.toast(m); }
  function openPlan(){
    return fetch(API+'/growth/social-plan',{headers:{Authorization:'Bearer '+token()},credentials:'same-origin'})
      .then(function(r){ return r.json().then(function(j){ if(!r.ok) throw new Error((j&&j.error)||'Could not open the plan'); return j; }); })
      .then(function(d){ if(window.LockUI) LockUI.viewer('Social · 90 days',d.html||'','26 October 2026 to 24 January 2027 · draft 1 · print, or save it as a PDF'); })
      .catch(function(err){ toast(err.message||'Could not open the social plan'); });
  }
  function render(){
    var host=document.getElementById('suGrowthSocial'); var L=window.LockUI; if(!host||!L||host.getAttribute('data-done')) return; host.setAttribute('data-done','1');
    var open=L.make('button','btn primary'); open.type='button'; open.appendChild(L.icon('brand-instagram')); open.appendChild(document.createTextNode(' Open the social plan')); open.addEventListener('click',openPlan);
    var c=L.card('Social · 90 days','You on camera, real churches on screen, R5 000 a month on adverts · draft 1, 19 October 2026');
    c.appendChild(L.big('25','demos booked from social by 24 January · the target'));
    var r=L.rows();
    [['ob-people','58 on Instagram, 19 on Facebook, 12 on TikTok','About 14 people see an Instagram post today: screenshots get scrolled past','late','Start'],
     ['ob-camera','Five posts a week, four of them video','Claude sends the scripts on Friday, you film on Monday with the church’s camera, Claude schedules after your yes','off','Rhythm'],
     ['il-notes','Twelve founder videos for November','“Who takes your offering home on Sunday?” and eleven more','off','Scripts'],
     ['ob-coins','R5 000 a month on adverts','Pastors and treasurers in Gauteng and KZN · kept while a demo costs under R300','ok','Decided'],
     ['ob-people','A team from R5 900 to R106 500 a month','You filming now; a part-time creator and designer R16 400; more from February 2027','wait','Choose'],
     ['ob-checklist','Six decisions','Team, filming day, who answers comments, paid creators, the R500 referral, the group’s name','late','Decide']
    ].forEach(function(x){ r.appendChild(L.row({illo:x[0],title:x[1],meta:x[2],kind:x[3],word:x[4],onClick:openPlan})); });
    c.appendChild(r); c.appendChild(L.actions([open])); host.appendChild(c);
  }
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded',render); else render();
  window.addEventListener('load',render);
})();
