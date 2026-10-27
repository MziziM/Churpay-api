/* Growth › Social: the #NeverMiss campaign plan (founder 2026-10-25: 'remove old social and add nevermiss campaign';
   it replaced the 90-day social plan of 2026-10-19), as a portal page on the pill. Owner only.
   Growth › Brand: the brand identity brief for a professional designer (founder 2026-10-27), the same way. */
(function(){
  function page(id,opts){ var host=document.getElementById(id); if(!host||!window.LockUI||host.getAttribute('data-done')) return; host.setAttribute('data-done','1');
    LockUI.planPage(host,opts); }
  function render(){ page('suGrowthSocial',{path:'/growth/social-plan',title:'#NeverMiss'}); page('suGrowthBrand',{path:'/growth/brand-brief',title:'Brand identity brief'}); }
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded',render); else render();
  window.addEventListener('load',render);
})();
