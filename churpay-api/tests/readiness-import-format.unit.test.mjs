import test from 'node:test';import assert from 'node:assert/strict';
import {parseCsv,suggestMapping,convertCsv,reportCsv}from '../public/admin/import-format.mjs';
test('Planning Center-style CSV maps source identity and retains custom fields, quoted commas and newlines',()=>{
 const csv='ID,First Name,Last Name,Primary Email,Birthdate,Membership class\r\n42,Amy,"Smith, Jr",amy@example.test,12/31/1990,"Attended\nCompleted"';const parsed=parseCsv(csv),mapping=suggestMapping(parsed.headers,'person');const rows=convertCsv(parsed,{entity:'person',mapping,dateFormat:'MDY'});assert.equal(rows[0].externalId,'42');assert.equal(rows[0].data.lastName,'Smith, Jr');assert.equal(rows[0].data.dateOfBirth,'1990-12-31');assert.equal(rows[1].data.customFields['Membership class'],'Attended\nCompleted');
});
test('migration conversion refuses ambiguous dates and missing IDs rather than guessing',()=>{const parsed=parseCsv('ID,Full Name,Birthdate\n1,Amy,01/02/2000');assert.throws(()=>convertCsv(parsed,{entity:'person',mapping:suggestMapping(parsed.headers,'person')}),/date format/);assert.throws(()=>parseCsv('ID,ID\n1,2'),/unique/);});
test('downloaded migration reports neutralise spreadsheet formulas',()=>{assert.match(reportCsv([{entity:'person',external_id:'=HYPERLINK("bad")',status:'ERROR'}]),/'=HYPERLINK/);});
