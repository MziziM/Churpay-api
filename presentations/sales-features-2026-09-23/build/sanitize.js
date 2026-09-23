(()=>{const vis=e=>e.getBoundingClientRect().height>0;
 const all=[...document.querySelectorAll('body *')];
 // smallest elements whose text mentions fees avoided / PayShap rows
 const kill=[];
 for(const e of all){const t=(e.innerText||'').trim();if(!t)continue;
  if(/avoided/i.test(t)&&t.length<80&&![...e.children].some(c=>/avoided/i.test(c.innerText||'')))kill.push(e);
  if(/^PayShap\b/.test(t)&&t.length<60&&!/monthly/.test(t)&&e.parentElement&&!e.parentElement.dataset.rn){const box=e.parentElement;box.dataset.rn=1;const w2=document.createTreeWalker(box,NodeFilter.SHOW_TEXT);let m;while(m=w2.nextNode()){if(m.nodeValue.trim()==='Card')m.nodeValue=m.nodeValue.replace('Card','Debit order')}}
  if(/^PayShap monthly/.test(t)&&t.length<60)kill.push(e);
 }
 kill.forEach(e=>{const row=e.closest('.rails>div,.rows>div,.tl>div,li')||e;row.remove()});
 const w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT);let n;
 while(n=w.nextNode()){if(/PayShap/.test(n.nodeValue))n.nodeValue=n.nodeValue.replace(/monthly PayShap/g,'card').replace(/Waiting for PayShap/g,'Waiting for your bank').replace(/PayShap/g,'Card')}
 return kill.length})()
