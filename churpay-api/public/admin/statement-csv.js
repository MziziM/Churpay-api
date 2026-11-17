/* The church portal's bank-statement CSV reader, shared with the owner portal's Finance import (founder 2026-10-16:
   'do the small change'). The block between the markers is a byte-for-byte copy of the reader in admin/beta-app.js;
   tests/statement-csv-shared.unit.test.mjs fails if the two ever differ, so a fix to one is made to both. */
(function(){
  'use strict';
  function arrayOf(value){ return Array.isArray(value) ? value : []; }
  // ---- copied from admin/beta-app.js: begin ----
    function parseCsvLine(line, delimiter){
      delimiter = delimiter || ',';
      var cells = [];
      var current = '';
      var inQuotes = false;
      for(var i=0;i<String(line || '').length;i+=1){
        var ch = line[i];
        var next = line[i + 1];
        if(ch === '"'){
          if(inQuotes && next === '"'){
            current += '"';
            i += 1;
            continue;
          }
          inQuotes = !inQuotes;
          continue;
        }
        if(ch === delimiter && !inQuotes){
          cells.push(current);
          current = '';
          continue;
        }
        current += ch;
      }
      cells.push(current);
      return cells.map(function(cell){ return String(cell || '').trim(); });
    }
    function normalizeStatementHeader(value){
      return String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
    }
    var STATEMENT_HEADER_ALIASES = {
      date:['date','transaction date','trans date','txn date','posted date','posting date','post date','value date','effective date','entry date','processed date','booking date'],
      description:['description','details','detail','narration','narrative','transaction details','transaction description','statement description','memo','remarks','particulars','beneficiary','merchant','type'],
      reference:['reference','ref','transaction reference','transaction ref','reference number','ref number','transaction id','payment id','id','cheque number','our reference','your reference'],
      debit:['debit','debits','withdrawal','withdrawals','money out','paid out','payment','payments','outflow','debit amount','withdrawal amount','charges','fee','fees'],
      credit:['credit','credits','deposit','deposits','money in','paid in','receipt','receipts','inflow','credit amount','deposit amount'],
      amount:['amount','transaction amount','value','net amount','movement','signed amount','amt'],
      direction:['type','transaction type','entry type','dr cr','debit credit','debit or credit','sign','indicator','direction']
    };
    var STATEMENT_BALANCE_HEADERS = ['balance','running balance','available balance','closing balance','ledger balance'];
    // a money column is never a balance or a date: 'Value Date' once read as the amount (2026-10-16)
    var STATEMENT_NOT_MONEY_HEADERS = STATEMENT_BALANCE_HEADERS.concat(['date']);
    function statementHeaderMatches(header, aliases){
      return aliases.map(normalizeStatementHeader).filter(Boolean).some(function(alias){
        return header === alias || header.indexOf(alias) >= 0;
      });
    }
    function findStatementColumnIndex(headers, aliases, options){
      options = options || {};
      var excludes = arrayOf(options.exclude).map(normalizeStatementHeader).filter(Boolean);
      return headers.findIndex(function(header){
        if(!header) return false;
        if(excludes.some(function(label){ return header === label || header.indexOf(label) >= 0; })) return false;
        return statementHeaderMatches(header, aliases);
      });
    }
    function detectCsvDelimiter(line){
      return [',',';','\t','|'].map(function(delimiter){
        return { delimiter:delimiter, count:parseCsvLine(line, delimiter).length };
      }).sort(function(a,b){ return b.count - a.count; })[0].delimiter || ',';
    }
    function findStatementHeaderRow(lines){
      var maxRows = Math.min(lines.length, 30);
      var best = null;
      for(var i=0;i<maxRows;i+=1){
        var delimiter = detectCsvDelimiter(lines[i]);
        var headers = parseCsvLine(lines[i], delimiter).map(normalizeStatementHeader);
        var dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
        var debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude:STATEMENT_NOT_MONEY_HEADERS });
        var creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude:STATEMENT_NOT_MONEY_HEADERS });
        var amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude:STATEMENT_NOT_MONEY_HEADERS });
        var descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
        var referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
        var score = 0;
        if(dateIdx >= 0) score += 4;
        if(debitIdx >= 0 || creditIdx >= 0 || amountIdx >= 0) score += 4;
        if(debitIdx >= 0 && creditIdx >= 0) score += 2;
        if(descriptionIdx >= 0) score += 1;
        if(referenceIdx >= 0) score += 1;
        if(headers.length > 2) score += 1;
        if(!best || score > best.score) best = { index:i, delimiter:delimiter, headers:headers, score:score };
      }
      return best && best.score >= 8 ? best : null;
    }
    function parseStatementDate(value){
      var raw = String(value || '').trim();
      var match;
      if(!raw) return '';
      if(/^\d{4}-\d{2}-\d{2}$/.test(raw)) return raw;
      match = raw.match(/^(\d{1,2})[\/-](\d{1,2})[\/-](\d{4})$/);
      if(match) return match[3] + '-' + String(match[2]).padStart(2,'0') + '-' + String(match[1]).padStart(2,'0');
      match = raw.match(/^(\d{4})[\/-](\d{1,2})[\/-](\d{1,2})$/);
      if(match) return match[1] + '-' + String(match[2]).padStart(2,'0') + '-' + String(match[3]).padStart(2,'0');
      var parsed = new Date(raw);
      return Number.isNaN(parsed.getTime()) ? '' : parsed.toISOString().slice(0,10);
    }
    function parseStatementAmount(value){
      var raw = String(value || '').trim();
      if(!raw) return 0;
      var negative = /^\(.*\)$/.test(raw) || raw.indexOf('-') >= 0 || /\bdr\b/i.test(raw);
      var sanitized = raw.replace(/[()]/g,'').replace(/[^\d.,-]/g,'');
      if(sanitized.indexOf(',') >= 0 && sanitized.indexOf('.') < 0){
        var parts = sanitized.split(',');
        var last = parts[parts.length - 1] || '';
        sanitized = last.length === 2 ? parts.slice(0, -1).join('') + '.' + last : parts.join('');
      }else{
        sanitized = sanitized.replace(/,/g,'');
      }
      var n = Number(sanitized);
      if(!isFinite(n)) return 0;
      return negative ? -Math.abs(n) : n;
    }
    function resolveStatementDirection(){
      var raw = Array.prototype.slice.call(arguments).map(function(value){ return String(value || '').trim().toLowerCase(); }).filter(Boolean).join(' ');
      if(!raw) return '';
      if(/\b(cr|credit|deposit|receipt|receipts|paid in|money in|inflow)\b/.test(raw) || raw.indexOf('+') >= 0) return 'credit';
      if(/\b(dr|debit|withdrawal|withdrawals|payment|payments|paid out|money out|outflow|charge|charges|fee|fees)\b/.test(raw) || raw.indexOf('-') >= 0 || /^\(.*\)$/.test(raw)) return 'debit';
      return '';
    }
    function parseStatementCsv(text){
      var lines = String(text || '').replace(/\r\n/g,'\n').replace(/\r/g,'\n').split('\n').filter(function(line){ return line.trim(); });
      if(lines.length < 2) throw new Error('The CSV needs a header row and at least one statement row.');
      var headerRow = findStatementHeaderRow(lines);
      if(!headerRow) throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
      var headers = headerRow.headers;
      var delimiter = headerRow.delimiter;
      var dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
      var descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
      var referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
      var debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude:STATEMENT_NOT_MONEY_HEADERS });
      var creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude:STATEMENT_NOT_MONEY_HEADERS });
      var amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude:STATEMENT_NOT_MONEY_HEADERS });
      var balanceIdx = findStatementColumnIndex(headers, STATEMENT_BALANCE_HEADERS);
      var directionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.direction);
      var rows = [];
      var closingBalance = null;
      if(dateIdx < 0 || (debitIdx < 0 && creditIdx < 0 && amountIdx < 0)) {
        throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
      }
      for(var i=headerRow.index + 1;i<lines.length;i+=1){
        var cols = parseCsvLine(lines[i], delimiter);
        var date = parseStatementDate(cols[dateIdx]);
        if(!date) continue;
        var description = descriptionIdx >= 0 ? String(cols[descriptionIdx] || '').trim() : '';
        var reference = referenceIdx >= 0 ? String(cols[referenceIdx] || '').trim() : '';
        var debit = debitIdx >= 0 ? Math.abs(parseStatementAmount(cols[debitIdx])) : 0;
        var credit = creditIdx >= 0 ? Math.abs(parseStatementAmount(cols[creditIdx])) : 0;
        var incomeAmount = 0;
        var expenseAmount = 0;
        if(balanceIdx >= 0 && String(cols[balanceIdx] || '').trim()) closingBalance = parseStatementAmount(cols[balanceIdx]);
        if(credit > 0 || debit > 0){
          incomeAmount = credit;
          expenseAmount = debit;
        }else if(amountIdx >= 0){
          var amount = parseStatementAmount(cols[amountIdx]);
          var direction = resolveStatementDirection(cols[directionIdx], cols[amountIdx]);
          if(direction === 'credit') incomeAmount = Math.abs(amount);
          else if(direction === 'debit') expenseAmount = Math.abs(amount);
          else if(amount > 0) incomeAmount = amount;
          else if(amount < 0) expenseAmount = Math.abs(amount);
        }
        if(!incomeAmount && !expenseAmount) continue;
        rows.push({
          date:date,
          description:description || reference,
          reference:reference,
          incomeAmount:incomeAmount,
          expenseAmount:expenseAmount,
          // the running balance after this line, when the statement has one (owner Finance reads the month-end balance from it)
          balance:(balanceIdx >= 0 && String(cols[balanceIdx] || '').trim()) ? parseStatementAmount(cols[balanceIdx]) : null,
          sourceLine:lines[i]
        });
      }
      return { rows:rows, closingBalance:closingBalance };
    }
  // ---- copied from admin/beta-app.js: end ----
  window.ChurpayStatementCsv={parse:parseStatementCsv};
})();
