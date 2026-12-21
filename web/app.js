'use strict';
const $ = selector => document.querySelector(selector);
const dash = '—';
const tones = new Map([['predict','blue'],['opinion','purple'],['limitless','mint'],['world','gold']]);
const descriptions = new Map([
  ['indicative',['◇ Indicative','World prices are indicative quotes, not firm offers.']],
  ['neg_risk',['Neg risk','The outcome belongs to a negative-risk event whose outcome set can change.']],
  ['taker_delay',['Taker delay','A venue holds taker orders before matching. The book can change during that delay.']],
  ['window',['Window','The feed and opening and closing times match. The rules text may differ.']],
  ['shared_decision',['Shared decision','Both markets settle from the same decision.']],
  ['equivalent_rules',['Equivalent rules','The rules were found equivalent, but separate settlement decisions carry resolution risk.']]
]);
let data, failed = false, received = 0, selected, sortKey = 'profit', direction = -1;
const venues = new Map();
const dialog = $('dialog');
function el(tag, cls = '', ...children) {
  const node = document.createElement(tag);
  node.className = cls;
  node.append(...children);
  return node;
}
const span = (value, cls) => el('span', cls, String(value));
function cut(value, cls = '') {
  const node = span(value, 'cut ' + cls);
  node.title = value;
  return node;
}
function update(node, value, flash = true) {
  const next = String(value);
  if (node.textContent === next) return;
  if (flash && node.textContent && !matchMedia('(prefers-reduced-motion: reduce)').matches)
    node.animate([{backgroundColor:'rgba(76,205,167,.26)'},{backgroundColor:'transparent'}],650);
  node.textContent = next;
}
function link(url, label) {
  if (typeof url !== 'string' || !url.startsWith('https://')) return span(label + ' ' + dash, 'muted');
  try { new URL(url); } catch { return span(dash); }
  const a = el('a','',label + ' ↗');
  a.href = url;
  a.target = '_blank';
  a.rel = 'noopener noreferrer';
  return a;
}
const formats = new Map();
function num(value, digits = 0, minimum = digits) {
  if (value == null) return dash;
  const key = digits + '/' + minimum;
  if (!formats.has(key)) formats.set(key,new Intl.NumberFormat('en-US',{
    maximumFractionDigits:digits,minimumFractionDigits:minimum
  }));
  return formats.get(key).format(Number(value));
}
const money = n => n == null ? dash : '$' + num(n,2);
const exact = n => n == null ? dash : '$' + num(n,10,2);
const pct = n => n == null ? dash : num(n,Math.abs(+n) < .01 && +n !== 0 ? 4 : 2) + '%';
const price = n => num(+n*100,5,0) + '¢';
function duration(ms) {
  if (ms == null) return dash;
  const seconds = Math.floor(ms/1000);
  if (seconds < 60) return seconds + 's';
  const minutes = Math.floor(seconds/60);
  if (minutes < 60) return minutes + 'm ' + seconds%60 + 's';
  return Math.floor(minutes/60) + 'h ' + minutes%60 + 'm';
}
const time = date => new Date(date).toISOString().slice(11,19);
const nameOf = id => id === 'polymarket' ? 'Polymarket' : venues.get(id)?.name ?? id;
function flags(g) {
  const result = new Set(g.flags);
  if (g.venue === 'world' || venues.get(g.venue)?.firm_quotes === false) result.add('indicative');
  return [...result];
}
function badges(g) {
  const list = el('div','badges');
  for (const key of flags(g)) {
    const [name,desc] = descriptions.get(key) ?? [key,key];
    const badge = span(name,key === 'indicative' ? 'warning' : '');
    badge.title = desc;
    list.append(badge);
  }
  return list;
}
function explain(key) {
  const [name,desc] = descriptions.get(key) ?? [key,''];
  return el('p','',el('strong',key === 'indicative' ? 'warning' : '',name),' · ',desc);
}
for (const key of descriptions.keys()) $('#flags').append(explain(key));
function venueLabel(id, quotes = false) {
  const v = venues.get(id);
  const label = el('div','venue',span(v?.short ?? id, 'token ' + (tones.get(id) ?? '')),cut(nameOf(id)));
  if (!quotes && (id==='world' || v?.firm_quotes===false)) {
    const indicator = span('◇','warning');
    indicator.title = 'Indicative quote';
    indicator.setAttribute('aria-label',indicator.title);
    label.append(indicator);
  }
  if (quotes) label.append(span(v.firm_quotes ? 'Firm' : 'Indicative',v.firm_quotes ? 'muted' : 'warning'));
  return label;
}
function stream(value) {
  return typeof value === 'string' ? value : 'Down · ' + value.down;
}
function sweepTime(s) {
  if (!s) return dash;
  const ms = s.sweep_took.secs*1000 + s.sweep_took.nanos/1e6;
  return ms < 1000 ? num(ms,1)+' ms' : num(ms/1000,2)+' s';
}

// Keep controls, links and unchanged text nodes in place across snapshots.
function patch(target, source) {
  let i = 0;
  for (const item of [...source.childNodes]) {
    const old = target.childNodes[i++];
    if (!old) target.append(item);
    else if (old.nodeName !== item.nodeName) old.replaceWith(item);
    else if (item.nodeType === Node.TEXT_NODE) {
      if (old.data !== item.data) {
        if (target.childNodes.length === 1) update(target,item.data,!target.matches('.timer'));
        else old.data = item.data;
      }
    } else {
      for (const a of [...old.attributes]) if (!item.hasAttribute(a.name)) old.removeAttribute(a.name);
      for (const a of item.attributes) if (old.getAttribute(a.name) !== a.value) old.setAttribute(a.name,a.value);
      patch(old,item);
    }
  }
  while (target.childNodes.length > i) target.lastChild.remove();
}
function stats(selector, items) {
  const box = el('div');
  for (const [label,value,cls] of items)
    box.append(el('div','stat',span(label),el('b',cls, String(value))));
  patch($(selector),box);
}
function summary() {
  const {gaps,closed,health:h,open,open_confirmed,pairs,venues:vs} = data;
  const s = h.last_sweep;
  const sum = (list,key) => list.reduce((total,item)=>total + Number(item[key]),0);
  const best = key => gaps.length ? Math.max(...gaps.map(g=>+g[key])) : null;
  const lives = closed.map(g=>g.open_ms).sort((a,b)=>a-b);
  const m = lives.length/2;
  const median = lives.length ? (lives[Math.floor(m)] + lives[Math.ceil(m)-1])/2 : null;
  stats('#status',[
    ['Uptime',duration(data.uptime_ms)],['Pairs watched',num(pairs)],
    ['Live books',num(s?.live_books)],['Streamed',num(s?.streamed_books)],['Sweep',sweepTime(s)],
    ...['polymarket','predict'].map(id=>{
      const value = stream(h[id+'_stream']);
      return [nameOf(id),value,value==='live'?'good':'warning'];
    })
  ]);
  stats('#metrics',[
    ['Open gaps',num(open)],['Confirmed',num(open_confirmed),'good'],
    ['Best profit',money(best('profit')),'good'],['Best ROI',pct(best('roi_pct')),'good'],
    ['Opened this run',num(sum(vs,'opened'))],['Median lifetime',duration(median)]
  ]);
  $('#metrics').lastChild.title = 'Based on the most recent '+lives.length+' closures';
}
function diagnostics() {
  const {health:h,settings:c} = data;
  const f = h.funnel, s = h.last_sweep;
  const reasons = (label,map) => [[label,num(Object.values(map).reduce((a,b)=>a+b,0))],
    ...Object.entries(map).map(([key,value])=>[key.replaceAll('_',' '),num(value)])];
  stats('#coverage',[
    ['Predict.fun read',num(f.predict_open)],['Predict.fun no mirror',num(f.no_mirror)],
    ['Limitless read',num(f.limitless_open)],['Limitless no mirror',num(f.limitless_no_mirror)],
    ['World read',num(f.world_open)],['World no window',num(f.world_no_window)],
    ['Opinion registry',num(f.registry_entries)],['Paired',num(f.paired),'good'],
    ...reasons('Rejected',f.rejected),...reasons('Unpriced',f.unpriced)
  ]);
  update($('#capture'),h.capture_complete?'Capture complete':'Capture incomplete');
  stats('#health',[
    ['Polymarket stream',stream(h.polymarket_stream)],['Polymarket drops',num(h.polymarket_drops)],
    ['Predict.fun stream',stream(h.predict_stream)],['Predict.fun drops',num(h.predict_drops)],
    ...(h.sockets ? [
      ['Limitless stream',stream(h.limitless_stream)],['Limitless drops',num(h.limitless_drops)],
      ['Targeted pairs',num(h.targeted_pairs)],['Over socket cap',num(h.overflow_pairs)],
      ...h.sockets.map(([up,total],i)=>[['PM','PF','LM'][i]+' sockets up',up+' / '+total])
    ] : []),
    ['Books lost',num(h.books_lost)],['Inputs applied',num(h.inputs)],
    ['Last sweep',s?'#'+s.sweep:'Pending'],['Duration',sweepTime(s)],
    ['Sweep pairs',num(s?.pairs)],['Revalidated',num(s?.revalidated)],
    ['Open at sweep',num(s?.open)],['Minimum profit',exact(c.min_profit)],
    ['Capital cap',c.max_capital == null?'None':exact(c.max_capital)],['Max book age',num(c.max_age_ms)+' ms'],
    ['Max skew',num(c.max_skew_ms)+' ms'],['Started UTC',time(data.started_at)]
  ]);
}

function row(...items) {
  return el('tr','',...items.map(item=>el('td','',item)));
}
let venueVersion = '';
function table(id, records, keyOf, build, empty) {
  const grid = $('#'+id);
  const body = grid.tBodies[0];
  const prior = new Map([...body.rows].map(r=>[r.key,r]));
  const seen = new Map();
  const scroller = grid.parentElement;
  const top = scroller.scrollTop;
  const focus = document.activeElement;
  const restore = body.contains(focus);
  const rows = records.map(item=>{
    const base = keyOf(item);
    const index = seen.get(base) ?? 0;
    seen.set(base,index+1);
    const key = JSON.stringify([base,index]);
    const existing = prior.get(key);
    prior.delete(key);
    // Timers tick separately. Ignore ladder and detail changes in the table.
    const signature = venueVersion + JSON.stringify(id === 'gaps' ? [
      item.title,item.venue,item.confirmed,item.sets,item.capital,item.profit,item.roi_pct,item.flags,
      item.legs.map(l=>[l.outcome,l.limit_price,l.book,l.book_age_ms])
    ] : item);
    const tr = existing ?? build(item);
    if (existing && tr.signature !== signature) patch(tr,build(item));
    tr.signature = signature;
    tr.key = key;
    if (id === 'gaps') {
      tr.tabIndex = 0;
      tr.gap = item;
      tr.setAttribute('aria-haspopup','dialog');
    }
    return tr;
  });
  if (!rows.length) {
    const tr = prior.get('empty') ?? row(empty);
    prior.delete('empty');
    tr.key = 'empty';
    tr.cells[0].colSpan = grid.tHead.rows[0].cells.length;
    tr.className = 'empty';
    update(tr.cells[0],empty,false);
    rows.push(tr);
  }
  for (const tr of prior.values()) tr.remove();
  rows.forEach((tr,i)=>{
    if (body.rows[i] !== tr) body.insertBefore(tr,body.rows[i] ?? null);
  });
  if (restore && focus.isConnected && document.activeElement !== focus) focus.focus({preventScroll:true});
  if (scroller.scrollTop !== top) scroller.scrollTop = top;
}
function configureVenues() {
  venues.clear();
  for (const v of data.venues) venues.set(v.venue,v);
  const version = JSON.stringify(data.venues.map(v=>[v.venue,v.name,v.short,v.firm_quotes]));
  if (venueVersion === version) return;
  venueVersion = version;
  for (const selector of ['#venue','#closedVenue']) {
    const select = $(selector);
    const previous = select.value;
    select.replaceChildren(new Option('All venues',''));
    for (const v of data.venues) select.add(new Option(v.name,v.venue));
    if (venues.has(previous)) select.value = previous;
  }
  $('#legend').replaceChildren(...data.venues.map(v=>span(v.name,tones.get(v.venue))));
}
function book(l) {
  return l.book === 'polled' && l.book_age_ms != null ? duration(l.book_age_ms) : l.book;
}
function buy(l) {
  const label = l.outcome.toLowerCase();
  const outcome = cut(l.outcome,['yes','up'].includes(label)?'yes':['no','down'].includes(label)?'no':'');
  const node = el('div','buy',outcome,span(price(l.limit_price)));
  node.title = l.outcome+' @ '+l.limit_price;
  return node;
}
function gapRow(g) {
  const [a,b] = g.legs;
  const mark = span(g.confirmed?'✓':'…','mark '+(g.confirmed?'good':''));
  mark.title = g.confirmed?'Confirmed':'Pending confirmation';
  mark.setAttribute('aria-label',mark.title);
  const title = el('div','question',mark,cut(g.title));
  if (flags(g).includes('indicative')) {
    const indicator = span('◇','warning');
    indicator.title = 'Indicative quote';
    title.insertBefore(indicator,title.lastChild);
  }
  const books = el('div','books',...[a,b].map(l=>{
    const value = span(book(l),l.book==='live'?'live':l.book==='polled'?'':'warning');
    value.title = nameOf(l.venue)+' · '+l.book+(l.book_age_ms==null?'':' · '+l.book_age_ms+' ms');
    return value;
  }));
  return row(title,venueLabel(g.venue),buy(a),buy(b),cut(num(g.sets,4,0)),cut(money(g.capital)),
    span(money(g.profit),'good'),span(pct(g.roi_pct),'good'),span(duration(g.open_ms),'timer'),
    books,badges(g),span('›','chevron'));
}
const columns = [
  ['Question','title'],['Venue','venue'],['Polymarket','a'],['Other leg','b'],['Sets','sets'],
  ['Capital','capital'],['Profit','profit'],['ROI','roi_pct'],['Open for','open_ms'],
  ['Books','books'],['Flags'],['']
];
function sortValue(g,key) {
  if (key==='a' || key==='b') return +g.legs[key==='a'?0:1].limit_price;
  if (key==='books') return Math.max(...g.legs.map(l=>l.book_age_ms ?? (l.book==='live'?0:Infinity)));
  if (key==='venue' || key==='title') return g[key].toLowerCase();
  return Number(g[key]);
}
for (const [label,key] of columns) {
  const th = el('th');
  if (key) {
    const button = el('button','',label);
    button.title = key==='books'?'Sort by oldest book · Polymarket first, then other venue':'Sort by '+label;
    button.onclick = ()=>{
      direction = sortKey===key ? -direction : ['title','venue'].includes(key)?1:-1;
      sortKey = key;
      showGaps();
    };
    th.append(button);
  } else th.textContent = label;
  $('#gaps thead tr').append(th);
}
function showGaps() {
  if (!data) return;
  const term = $('input[type=search]').value.trim().toLowerCase();
  const venue = $('#venue').value;
  const confirmed = $('#confirmed').checked, firm = $('#firm').checked;
  const list = data.gaps.filter(g=>
    (!venue || venue===g.venue) && (!confirmed || g.confirmed) &&
    (!firm || !flags(g).includes('indicative')) &&
    (!term || [g.title,nameOf(g.venue),...g.legs.map(l=>l.outcome)].some(v=>v.toLowerCase().includes(term))));
  list.sort((a,b)=>{
    const x=sortValue(a,sortKey), y=sortValue(b,sortKey);
    return direction*(x<y?-1:x>y?1:0);
  });
  columns.forEach(([,key],i)=>{
    const th = $('#gaps thead tr').cells[i];
    if (key===sortKey) th.setAttribute('aria-sort',direction>0?'ascending':'descending');
    else th.removeAttribute('aria-sort');
  });
  update($('#count'),list.length===data.gaps.length?list.length:list.length+' / '+data.gaps.length);
  table('gaps',list,g=>g.id,gapRow,data.gaps.length?'No gaps match these filters.':'No gaps open.');
  tick();
}
function closedTime(date) {
  const node = cut(time(date));
  node.title = new Date(date).toUTCString();
  return node;
}
function showClosed() {
  if (!data) return;
  const venue = $('#closedVenue').value;
  table('closed',data.closed.filter(g=>!venue || g.venue===venue),g=>[g.closed_at,g.title,g.venue],
    g=>row(closedTime(g.closed_at),cut(g.title),venueLabel(g.venue),duration(g.open_ms),money(g.capital),
      money(g.profit),pct(g.roi_pct),g.confirmed?'✓ Yes':'No',
      el('div','reason',cut(g.reason),flags(g).includes('indicative')?span('Indicative','warning'):'')),
    'No closures for this selection.');
}
function render() {
  configureVenues();
  summary();
  diagnostics();
  table('venues',data.venues,v=>v.venue,v=>row(venueLabel(v.venue,true),num(v.pairs),num(v.open),
    span(num(v.open_confirmed),'good'),num(v.opened),num(v.confirmed),num(v.closed),
    duration(v.median_open_ms),duration(v.p90_open_ms),pct(v.median_roi_pct)),'No venues reporting.');
  showGaps();
  showClosed();
  table('nearest',[...data.nearest].sort((a,b)=>Math.abs(+a.edge_pct)-Math.abs(+b.edge_pct)),
    g=>[g.venue,g.title,g.urls],g=>row(cut(g.title),venueLabel(g.venue),badges(g),
      el('div','links',link(g.urls[0],'Polymarket'),link(g.urls[1],nameOf(g.venue))),pct(g.edge_pct)),
    'No nearby pairs.');
  if (dialog.open) showDetail();
  draw();
}
$('.filters').oninput = showGaps;
$('#closedVenue').onchange = showClosed;

function legView(l) {
  const ladder = el('div','ladder');
  ladder.append(el('div','',span('Ask price'),span('Size')));
  l.asks.forEach(([p,size],i)=>ladder.append(el('div',i<l.levels?'touched':'',
    span((i<l.levels?'✓ ':'')+price(p)),span(num(size,10,0)))));
  if (!l.asks.length) ladder.append(span('No asks available'));
  const facts = el('dl');
  const items = [
    ['Shares',num(l.shares,10,0)],['Spend',exact(l.spend)],['Fee'+(l.fee_floor_applied?' (floor applied)':''),exact(l.fee)],
    ['Collateral',l.collateral],['Book',l.book+(l.book_age_ms==null?'':' · '+num(l.book_age_ms)+' ms')],
    ['24h volume',money(l.volume_24h)],['Levels touched',num(l.levels)]
  ];
  for (const [key,value] of items) facts.append(el('dt','',key),el('dd','',value));
  return el('article','',link(l.url,nameOf(l.venue)),buy(l),facts,ladder,cut(l.market,'muted'));
}
function showDetail() {
  const current = data.gaps.find(g=>g.id===selected.id);
  if (current) selected = current;
  const g = selected;
  $('#detailState').className = current && !failed && age()<=10000 && g.confirmed ? 'good' : 'warning';
  update($('#detailState'),!current?'Closed · last seen values':failed?'Disconnected':age()>10000?'Stale':g.confirmed?'✓ Confirmed':'Pending');
  const limit = g.depth_limited_by;
  const reason = limit ? nameOf(g.legs[limit==='a'?0:1].venue)+' book depth' : 'Order minimums or capital cap';
  const content = el('div','',el('h3','',g.title),
    el('p','',num(g.sets,10,0)+' sets · '+exact(g.capital)+' capital · '+exact(g.profit)+' profit · '+num(g.roi_pct,6,2)+'% ROI'),
    el('p','muted','Opened '+time(g.opened_at)+' UTC · Flat costs '+exact(g.fixed)+' · Size limit — '+reason),
    el('div','legs',...g.legs.map(legView)),el('p','muted','✓ Levels touched at the shown size'),
    explain(g.coupling),...flags(g).map(explain));
  content.firstChild.id = 'detailTitle';
  patch($('#detail'),content);
}
function selectRow(event) {
  const tr = event.target.closest('tr');
  if (!tr?.gap) return;
  selected = tr.gap;
  showDetail();
  dialog.showModal();
  dialog.scrollTop = 0;
}
$('#gaps tbody').onclick = selectRow;
$('#gaps tbody').onkeydown = event=>{ if (event.key==='Enter') selectRow(event); };
dialog.onclick = event=>{
  const rect = dialog.getBoundingClientRect();
  if (event.clientX<rect.left || event.clientX>rect.right || event.clientY<rect.top || event.clientY>rect.bottom) dialog.close();
};

// Stacked open counts above a separately scaled strip of minute changes.
const canvas = $('canvas');
const tooltip = $('output');
let cursor = null, chartStart = 0, chartWidth = 1;
function draw() {
  if (!data) return;
  const points = data.history, n = points.length;
  const w = canvas.clientWidth, h = canvas.clientHeight, scale = window.devicePixelRatio || 1;
  canvas.width = w*scale;
  canvas.height = h*scale;
  const ctx = canvas.getContext('2d');
  ctx.scale(scale,scale);
  const css = getComputedStyle(document.documentElement);
  const color = key=>css.getPropertyValue('--'+key).trim();
  ctx.font = '11px monospace';
  ctx.fillStyle = color('muted');
  tooltip.hidden = true;
  update($('#period'),n ? n+(n===1?' sample':' samples')+' · UTC' : 'Waiting for samples',false);
  update($('#first'),n ? time(points[0].at).slice(0,5) : '',false);
  update($('#last'),n>1 ? time(points[n-1].at).slice(0,5) : '',false);
  if (!n) {
    ctx.textAlign = 'center';
    ctx.fillText('No history yet',w/2,h/2);
    return;
  }
  const peak = Math.max(2,...points.map(p=>p.open));
  const max = Math.ceil(peak/2)*2;
  const change = Math.max(1,...points.map(p=>Math.max(p.opened,p.closed)));
  const left = ctx.measureText(String(max)).width+10;
  const bar = Math.min(12,(w-left)/n*.8);
  chartStart = left+bar/2;
  chartWidth = Math.max(1,w-left-bar-2);
  const x = i=>n===1?w/2:chartStart+i*chartWidth/(n-1);
  const zero = h-45;
  const y = v=>zero-v/max*(zero-9);
  for (const value of [0,max/2,max]) {
    ctx.fillStyle = color('muted');
    ctx.fillText(value,0,y(value)+4);
    ctx.fillStyle = color('line');
    ctx.fillRect(left,y(value),w-left,1);
  }
  let base = points.map(()=>0);
  for (const v of data.venues) {
    const top = points.map((p,i)=>base[i]+(p.by_venue[v.venue] ?? 0));
    if (top.every((value,i)=>value===base[i])) continue;
    ctx.fillStyle = ctx.strokeStyle = color(tones.get(v.venue) ?? 'muted');
    ctx.beginPath();
    top.forEach((value,i)=>ctx.lineTo(x(i),y(value)));
    ctx.lineWidth = 1.7;
    ctx.stroke();
    for (let i=n-1;i>=0;i--) ctx.lineTo(x(i),y(base[i]));
    ctx.globalAlpha = .32;
    ctx.fill();
    ctx.globalAlpha = 1;
    if (n===1) ctx.fillRect(x(0)-6,y(top[0]),12,y(base[0])-y(top[0]));
    ctx.beginPath();
    ctx.arc(x(n-1),y(top[n-1]),2.5,0,Math.PI*2);
    ctx.fill();
    base = top;
  }
  ctx.fillStyle = color('line');
  ctx.fillRect(left,h-20,w-left,1);
  points.forEach((p,i)=>{
    ctx.fillStyle = color('mint');
    ctx.fillRect(x(i)-bar/2,h-20,bar,-18*p.opened/change);
    ctx.fillStyle = color('muted');
    ctx.fillRect(x(i)-bar/2,h-19,bar,18*p.closed/change);
  });
  if (cursor==null) return;
  cursor = Math.max(0,Math.min(cursor,n-1));
  const p = points[cursor];
  ctx.fillStyle = color('muted');
  ctx.fillRect(x(cursor),0,1,h);
  tooltip.textContent = [time(p.at)+' UTC · '+p.open+' open · '+p.confirmed+' confirmed',
    ...data.venues.map(v=>v.name+' '+(p.by_venue[v.venue]??0)),
    '+'+p.opened+' opened / −'+p.closed+' closed'].join('\n');
  tooltip.hidden = false;
  tooltip.classList.toggle('right',x(cursor)<w/2);
}
canvas.onpointermove = e=>{
  const n = data?.history.length;
  if (!n) return;
  cursor = Math.round((e.offsetX-chartStart)*(n-1)/chartWidth);
  draw();
};
canvas.onkeydown = e=>{
  if (!['ArrowLeft','ArrowRight'].includes(e.key) || !data) return;
  e.preventDefault();
  cursor = (cursor ?? data.history.length-1)+(e.key==='ArrowLeft'?-1:1);
  draw();
};
canvas.onfocus = ()=>{cursor = data?.history.length-1 || 0; draw();};
canvas.onblur = canvas.onpointerleave = ()=>{cursor=null; draw();};
new ResizeObserver(draw).observe(canvas);
function theme(value) {
  document.documentElement.dataset.theme = value;
  const label = 'Switch to '+(value==='dark'?'light':'dark')+' theme';
  $('#theme').title = label;
  $('#theme').setAttribute('aria-label',label);
  draw();
}
try { theme(localStorage.getItem('theme')==='light'?'light':'dark'); } catch { theme('dark'); }
$('#theme').onclick = ()=>{
  theme(document.documentElement.dataset.theme==='light'?'dark':'light');
  try { localStorage.setItem('theme',document.documentElement.dataset.theme); } catch {}
};

function age() {
  return Math.max(0,Date.now()-Date.parse(data.generated_at));
}
function tick() {
  const stale = data && age()>10000;
  const state = failed?'Disconnected':!data?'Connecting':stale?'Stale':'Live';
  const status = $('#connection');
  if (status.textContent !== state && dialog.open) showDetail();
  update(status,state,false);
  status.className = state==='Live'?'good':'warning';
  if (!data) return;
  update($('#age'),duration(age())+' ago',false);
  const elapsed = failed || stale ? 0 : Math.max(0,Date.now()-received);
  for (const tr of $('#gaps tbody').rows) {
    if (tr.gap) update(tr.querySelector('.timer'),duration(tr.gap.open_ms+elapsed),false);
  }
}
let pending = false;
async function poll() {
  if (pending) return;
  pending = true;
  const controller = new AbortController();
  const timeout = setTimeout(()=>controller.abort(),6000);
  try {
    const response = await fetch('state.json',{cache:'no-store',signal:controller.signal});
    if (!response.ok) throw Error('Snapshot unavailable');
    const next = await response.json();
    if (!Number.isFinite(Date.parse(next.generated_at)) || !next.health?.funnel ||
        !['venues','gaps','nearest','history','closed'].every(key=>Array.isArray(next[key]))) throw Error('Incomplete snapshot');
    if (next.generated_at !== data?.generated_at || failed) received = Date.now();
    failed = false;
    data = next;
    render();
  } catch (error) {
    failed = true;
    console.warn('Scanner update failed',error);
    if (!data) update($('#count'),'Waiting for data',false);
    tick();
  } finally {
    clearTimeout(timeout);
    pending = false;
  }
}
poll();
setInterval(poll,2000);
setInterval(tick,1000);
