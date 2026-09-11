import {readFile,writeFile} from 'node:fs/promises';
const source=new URL('../brand/experience.css',import.meta.url);
const css=await readFile(source,'utf8');
for(const name of ['churpay-api','churpay-web']){
 const target=new URL(`../${name}/public/brand/experience.css`,import.meta.url);
 if(process.argv.includes('--check')){
  if(await readFile(target,'utf8')!==css)throw new Error(`${name} experience tokens differ from brand/experience.css`);
 }else await writeFile(target,css);
}
console.log(process.argv.includes('--check')?'Experience tokens match.':'Experience tokens synced.');
