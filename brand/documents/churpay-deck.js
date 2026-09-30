/* Churpay deck template controller: scales 1280x720 slides to the stage, Back/Next, dots, arrow keys, remembers the slide per deck. */
(function(){
  var key='cp-deck:'+document.title,slides=[].slice.call(document.querySelectorAll('.slide')),stage=document.getElementById('stage'),i=0;
  try{var s=parseInt(localStorage.getItem(key),10);if(s>=0&&s<slides.length)i=s}catch(e){}
  var dots=document.getElementById('dots');
  slides.forEach(function(_,n){var b=document.createElement('button');b.type='button';b.textContent=n+1;b.setAttribute('aria-label','Slide '+(n+1));b.onclick=function(){go(n)};dots.appendChild(b)});
  function fit(){var k=stage.clientWidth/1280;slides.forEach(function(s){s.style.transform='scale('+k+')'})}
  function go(n){i=Math.max(0,Math.min(slides.length-1,n));slides.forEach(function(s,x){s.classList.toggle('on',x===i)});
    [].forEach.call(dots.children,function(d,x){d.classList.toggle('on',x===i)});
    document.getElementById('count').textContent=(i+1)+' / '+slides.length;
    try{localStorage.setItem(key,i)}catch(e){}}
  document.getElementById('prev').onclick=function(){go(i-1)};document.getElementById('next').onclick=function(){go(i+1)};
  document.addEventListener('keydown',function(e){if(e.key==='ArrowRight'||e.key===' '||e.key==='PageDown'){e.preventDefault();go(i+1)}if(e.key==='ArrowLeft'||e.key==='PageUp'){e.preventDefault();go(i-1)}});
  window.addEventListener('resize',fit);window.addEventListener('load',fit);try{new ResizeObserver(fit).observe(stage)}catch(e){}fit();go(i);
})();
