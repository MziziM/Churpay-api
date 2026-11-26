import fs from 'node:fs/promises';
import {PresentationFile,FileBlob} from '@oai/artifact-tool';
const p=await PresentationFile.importPptx(await FileBlob.load('/Users/mzizimzwakhe/.codex/plugins/cache/openai-curated-remote/openai-templates/0.1.1/skills/artifact-template-simple-dark-mode/assets/reference.pptx'));
await fs.writeFile(new URL('template-inspect.jsonl',import.meta.url),(await p.inspect({kind:'slide,textbox,image,layout',maxChars:2000000})).ndjson);
console.log(p.help('*',{search:'slides delete remove duplicate',include:['index','notes'],maxChars:5000}));
console.log('slide collection',Object.getOwnPropertyNames(Object.getPrototypeOf(p.slides)));
console.log('slide',Object.getOwnPropertyNames(Object.getPrototypeOf(p.slides.items[0])));
await fs.writeFile(new URL('template-proto.json',import.meta.url),JSON.stringify(p.toProto()));
