/* Shared beta data-table language for the admin, super-admin and support portals.
   One source for appendGeneratedTable / actionButtons / stat cards so every portal lists rows the same way.
   admin/beta.html delegates to this; super/beta.html and super/support-beta.html render into .beta-table-host nodes. */
(function(){
  var BETA_PAGE_SIZES = [10, 20, 50, 100];
  var pages = {};

  function make(tag, cls, text){
    var node=document.createElement(tag);
    if(cls) node.className=cls;
    if(typeof text !== 'undefined') node.textContent=String(text);
    return node;
  }
  function cell(content, cls){
    var td=document.createElement('td');
    if(cls) td.className=cls;
    if(typeof content === 'string' || typeof content === 'number') td.textContent=String(content);
    else if(content) td.appendChild(content);
    return td;
  }
  function arrayOf(value){ return Array.isArray(value) ? value : []; }
  function activePanelName(){
    var panel = document.querySelector('.panel.active');
    return panel ? panel.getAttribute('data-panel') || 'home' : 'home';
  }

  function betaTablePageSize(){
    // ten rows as standard (founder 2026-11-11: "tables show only ten lines as standard"); a size someone picks after
    // that is kept (new key, so earlier picks of 20 do not override the standard)
    try{ var v = Number(window.localStorage.getItem('churpay.beta.pageSize.v2')); return BETA_PAGE_SIZES.indexOf(v) >= 0 ? v : 10; }catch(_err){ return 10; }
  }
  function betaTableKey(card, columns, options){
    if(options && options.key) return String(options.key);
    var head = card && card.querySelector ? (card.querySelectorAll('h4, h3')) : null;
    var title = head && head.length ? head[head.length - 1].textContent.trim() : '';
    return (activePanelName() || '') + '|' + title + '|' + columns.map(function(c){ return c.label || c.key || ''; }).join(',');
  }

  function statusClass(text){
    if(/reject|fail|cancel|overdue|inactive|declin|abandon|paused|flag|anomal|urgent|disabled/i.test(text)) return ' is-negative';
    if(/pending|review|attention|draft|waiting|approval|explain|due|await|submitted|high|needs/i.test(text)) return ' is-attention';
    if(/active|ready|paid|complete|clear|reconcil|approved|success|open|verified|published|live|on track|helped|resolved|received|settled/i.test(text)) return ' is-positive';
    return '';
  }

  function appendGeneratedTable(card, columns, rows, emptyMessage, options){
    var wrap = make('div','page-table-wrap beta-app-list');
    rows = arrayOf(rows);
    var allRows = rows;
    var noPaging = !!(options && options.noPaging);
    var pageSize = noPaging ? Math.max(1, rows.length) : betaTablePageSize();
    var tableKey = betaTableKey(card, columns, options);
    var pageCount = Math.max(1, Math.ceil(allRows.length / pageSize));
    var pageIndex = Math.min(Math.max(0, Number(pages[tableKey] || 0)), pageCount - 1);
    pages[tableKey] = pageIndex;
    rows = allRows.slice(pageIndex * pageSize, pageIndex * pageSize + pageSize);
    var table = document.createElement('table');
    table.setAttribute('aria-label', (options && options.ariaLabel) || 'Data list');
    var thead = document.createElement('thead');
    var headRow = document.createElement('tr');
    columns.forEach(function(column){
      var th = document.createElement('th');
      th.textContent = column.label || column.key || '';
      if(column.align === 'right') th.className = 'r';
      headRow.appendChild(th);
    });
    thead.appendChild(headRow);
    table.appendChild(thead);
    var tbody = document.createElement('tbody');
    if(!rows.length){
      var tr = document.createElement('tr');
      tr.className = 'is-empty';
      var td = cell(emptyMessage || 'No live rows returned.');
      td.colSpan = columns.length;
      tr.appendChild(td);
      tbody.appendChild(tr);
    }else{
      rows.forEach(function(row, rowIndex){
        var tr = document.createElement('tr');
        tr.style.setProperty('--row-index', String(rowIndex));
        columns.forEach(function(column, columnIndex){
          var value = typeof column.render === 'function' ? column.render(row) : row[column.key];
          var label = String(column.label || column.key || '');
          var isActions = /actions?/i.test(label);
          var isStatus = column.status === true || (column.status !== false && /status/i.test(label));
          var cls = column.align === 'right' ? 'r beta-list-number' : '';
          if(isActions) cls += ' beta-list-actions';
          if(isStatus) cls += ' beta-list-status';
          if(isStatus && (typeof value === 'string' || typeof value === 'number')){
            var statusText = String(value == null || value === '' ? '-' : value);
            value = make('span','beta-row-status' + statusClass(statusText),statusText);
          }
          var td = cell(value == null || value === '' ? '-' : value, cls.trim());
          td.setAttribute('data-label', label);
          if(columnIndex === 0) td.classList.add('beta-list-primary');
          tr.appendChild(td);
        });
        tbody.appendChild(tr);
      });
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    card.appendChild(wrap);
    if(!noPaging && (allRows.length > pageSize || allRows.length > 10)){
      var foot = make('div','beta-table-foot');
      var showing = make('span','', allRows.length ? 'Showing ' + (pageIndex * pageSize + 1) + '–' + Math.min(allRows.length, pageIndex * pageSize + pageSize) + ' of ' + allRows.length : 'Nothing to show');
      foot.appendChild(showing);
      var sizeLabel = make('label','beta-table-size');
      sizeLabel.appendChild(make('span','','Rows'));
      var sizeSel = document.createElement('select');
      BETA_PAGE_SIZES.forEach(function(n){ var o = document.createElement('option'); o.value = String(n); o.textContent = String(n); if(n === pageSize) o.selected = true; sizeSel.appendChild(o); });
      sizeSel.setAttribute('data-table-size','true');
      sizeLabel.appendChild(sizeSel);
      foot.appendChild(sizeLabel);
      var prev = make('button','btn ghost','Previous'); prev.type = 'button'; prev.disabled = pageIndex <= 0; prev.setAttribute('data-table-page','prev'); prev.setAttribute('data-table-key', tableKey);
      var next = make('button','btn ghost','Next'); next.type = 'button'; next.disabled = pageIndex >= pageCount - 1; next.setAttribute('data-table-page','next'); next.setAttribute('data-table-key', tableKey);
      foot.appendChild(prev); foot.appendChild(next);
      card.appendChild(foot);
    }
  }

  function actionButtons(items){
    var wrap = make('div','page-table-actions beta-row-actions');
    var primaryAssigned = false;
    function actionIcon(action, label){
      var value = String(action || label || '').toLowerCase();
      if(/reject|remove|delete|cancel/.test(value)) return 'ti-x';
      if(/approve|confirm|reconcile|complete|accept|resolve|verify/.test(value)) return 'ti-check';
      if(/edit|explain|update/.test(value)) return 'ti-pencil';
      if(/download|export/.test(value)) return 'ti-download';
      if(/refund/.test(value)) return 'ti-receipt-refund';
      if(/deposit|pay|payout|cash/.test(value)) return 'ti-cash-banknote';
      if(/send|invite|notify|resend|reply/.test(value)) return 'ti-send';
      if(/assign/.test(value)) return 'ti-user-check';
      if(/pending|reopen/.test(value)) return 'ti-clock';
      if(/copy/.test(value)) return 'ti-copy';
      if(/pause|enable|toggle/.test(value)) return 'ti-power';
      if(/view|open|details|review|preview/.test(value)) return 'ti-arrow-up-right';
      if(/add|create|new/.test(value)) return 'ti-plus';
      return 'ti-arrow-right';
    }
    arrayOf(items).forEach(function(item){
      if(!item || item.hidden) return;
      var isDanger = item.cls === 'danger';
      var isPrimary = !primaryAssigned && !isDanger && item.cls !== 'ghost';
      if(isPrimary) primaryAssigned = true;
      var visualClass = isDanger ? 'danger beta-row-secondary' : (isPrimary ? 'beta-row-primary' : 'ghost beta-row-secondary');
      var btn = make('button','btn ' + visualClass);
      var icon = make('i','ti ' + actionIcon(item.action, item.label));
      icon.setAttribute('aria-hidden','true');
      btn.appendChild(icon);
      btn.appendChild(make('span','',item.label || 'Action'));
      btn.type = 'button';
      btn.setAttribute('data-beta-row-action', item.action || '');
      if(item.id) btn.setAttribute('data-id', String(item.id));
      if(item.extra){
        Object.keys(item.extra).forEach(function(key){
          btn.setAttribute('data-' + key, String(item.extra[key]));
        });
      }
      if(item.disabled) btn.disabled = true;
      if(item.title) btn.title = String(item.title);
      if(item.more) btn.classList.add('beta-row-more');
      wrap.appendChild(btn);
    });
    if(wrap.querySelector('.beta-row-more')){
      var more = make('button','btn ghost beta-row-secondary beta-row-more-toggle');
      more.type = 'button';
      more.setAttribute('data-row-more','true');
      more.setAttribute('aria-expanded','false');
      more.appendChild(make('i','ti ti-dots'));
      more.appendChild(make('span','','More'));
      wrap.insertBefore(more, wrap.querySelector('.beta-row-more'));
    }
    return wrap;
  }

  function betaStatValueText(value){
    if(value && value.nodeType) return String(value.textContent || '').trim();
    return String(value == null || value === '' ? '-' : value).trim();
  }
  function appendBetaStatValue(node, value){
    if(value && value.nodeType){
      node.appendChild(value);
      return;
    }
    node.textContent = String(value == null || value === '' ? '-' : value);
  }
  function buildBetaStatCard(row){
    var isArray = Array.isArray(row);
    var label = isArray ? row[0] : row && row.label;
    var value = isArray ? row[1] : row && row.value;
    var note = isArray ? row[2] : row && (row.note || row.sub);
    var valueText = betaStatValueText(value);
    var item = make('div','beta-stat-card');
    if(!valueText || valueText === '-' || valueText.toLowerCase() === 'loading') item.classList.add('is-empty');
    if(valueText.length > 16) item.classList.add('is-compact');
    if(valueText.length > 30) item.classList.add('is-long');
    item.appendChild(make('h3','', label || 'Stat'));
    if(note) item.appendChild(make('div','sub', note));
    var lead = make('div','lead');
    var valueNode = make('span','beta-stat-value');
    appendBetaStatValue(valueNode, value);
    lead.appendChild(valueNode);
    item.appendChild(lead);
    return item;
  }
  function buildBetaStatGrid(rows, options){
    var grid = make('div','beta-stat-grid');
    if(options && options.compact) grid.classList.add('beta-stat-grid-compact');
    arrayOf(rows).forEach(function(row){
      grid.appendChild(buildBetaStatCard(row));
    });
    return grid;
  }
  function renderMiniCard(card, rows){
    card.appendChild(buildBetaStatGrid(rows));
  }
  function appendPageSubhead(card, title, detail){
    var head = make('div','page-subhead');
    head.appendChild(make('h4','', title));
    if(detail) head.appendChild(make('p','', detail));
    card.appendChild(head);
  }
  function statusNode(info){
    var node=make('span','st '+info.cls);
    node.appendChild(make('i'));
    node.appendChild(document.createTextNode(info.label));
    return node;
  }

  function enhanceResponsiveTables(root){
    root = root || document;
    Array.prototype.slice.call(root.querySelectorAll('.beta-app-list table, .page-table-wrap.is-compact table, .section-page-generated table')).forEach(function(table){
      var headers = Array.prototype.slice.call(table.querySelectorAll('thead th')).map(function(th){ return th.textContent.trim(); });
      if(!headers.length) return;
      Array.prototype.slice.call(table.querySelectorAll('tbody tr')).forEach(function(tr, rowIndex){
        tr.style.setProperty('--row-index', String(rowIndex));
        Array.prototype.slice.call(tr.children).forEach(function(td, index){
          if(td.tagName !== 'TD') return;
          if(td.hasAttribute('colspan')) return;
          var label = headers[index] || '';
          td.setAttribute('data-label', label);
          if(index === 0) td.classList.add('beta-list-primary');
          if(/actions?/i.test(label)) td.classList.add('beta-list-actions');
          if(td.classList.contains('r') && !/status/i.test(label)) td.classList.add('beta-list-number');
          if(/status/i.test(label)) td.classList.add('beta-list-status');
        });
      });
    });
  }

  /* Host rendering: a .beta-table-host owns one table; re-render on paging without the page knowing. */
  function renderInto(host, columns, rows, emptyMessage, options){
    if(typeof host === 'string') host = document.getElementById(host);
    if(!host) return null;
    while(host.firstChild) host.removeChild(host.firstChild);
    host.classList.add('beta-table-host');
    var opts = {};
    if(host.id) opts.key = host.id;
    Object.keys(options || {}).forEach(function(k){ opts[k] = options[k]; });
    host.__betaTable = { columns: columns, rows: arrayOf(rows), emptyMessage: emptyMessage, options: opts };
    appendGeneratedTable(host, columns, host.__betaTable.rows, emptyMessage, opts);
    return host;
  }
  function rerender(host){
    var state = host && host.__betaTable;
    if(state) renderInto(host, state.columns, state.rows, state.emptyMessage, state.options);
  }
  function bindPager(root){
    root = root || document;
    if(root.__betaTablesBound) return;
    root.__betaTablesBound = true;
    root.addEventListener('click', function(ev){
      var target = ev.target;
      if(!target || !target.closest) return;
      var moreToggle = target.closest('[data-row-more]');
      if(moreToggle){
        ev.preventDefault();
        var group = moreToggle.closest('.beta-row-actions');
        var open = group ? group.classList.toggle('show-more') : false;
        moreToggle.setAttribute('aria-expanded', open ? 'true' : 'false');
        var span = moreToggle.querySelector('span'); if(span) span.textContent = open ? 'Less' : 'More';
        return;
      }
      var tablePage = target.closest('[data-table-page]');
      if(tablePage){
        ev.preventDefault();
        var key = tablePage.getAttribute('data-table-key');
        pages[key] = Math.max(0, Number(pages[key] || 0) + (tablePage.getAttribute('data-table-page') === 'next' ? 1 : -1));
        var host = tablePage.closest('.beta-table-host');
        if(host) rerender(host);
      }
    });
    root.addEventListener('change', function(ev){
      var sizeSel = ev.target && ev.target.closest ? ev.target.closest('[data-table-size]') : null;
      if(!sizeSel) return;
      try{ window.localStorage.setItem('churpay.beta.pageSize.v2', String(sizeSel.value)); }catch(_err){}
      Object.keys(pages).forEach(function(k){ pages[k] = 0; });
      Array.prototype.slice.call(root.querySelectorAll('.beta-table-host')).forEach(rerender);
    });
  }

  window.BetaTables = {
    PAGE_SIZES: BETA_PAGE_SIZES,
    pages: pages,
    make: make,
    cell: cell,
    arrayOf: arrayOf,
    activePanelName: activePanelName,
    appendGeneratedTable: appendGeneratedTable,
    actionButtons: actionButtons,
    renderMiniCard: renderMiniCard,
    buildBetaStatGrid: buildBetaStatGrid,
    buildBetaStatCard: buildBetaStatCard,
    betaStatValueText: betaStatValueText,
    appendBetaStatValue: appendBetaStatValue,
    appendPageSubhead: appendPageSubhead,
    statusNode: statusNode,
    betaTablePageSize: betaTablePageSize,
    betaTableKey: betaTableKey,
    enhanceResponsiveTables: enhanceResponsiveTables,
    renderInto: renderInto,
    rerender: rerender,
    bindPager: bindPager
  };
})();
