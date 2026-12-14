(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const q = $('q'), reason = $('reason'), wrap = $('tableWrap'), download = $('download');
  const esc = s => String(s ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#039;');
  let fields = [], rows = [], labels = [], dates = [], reasonIdx = -1, sortIdx = -1, sortDir = 1;
  const themeBtn = $('theme');
  function setTheme(theme) {
    document.documentElement.dataset.theme = theme;
    themeBtn.textContent = theme === 'dark' ? '切換亮色' : '切換深色';
    try { localStorage.setItem('margin-tracker-theme', theme); } catch (_) {}
  }
  let initialTheme;
  try { initialTheme = localStorage.getItem('margin-tracker-theme'); } catch (_) {}
  setTheme(initialTheme === 'dark' || initialTheme === 'light' ? initialTheme : (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'));
  themeBtn.addEventListener('click', () => setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark'));

  const balance = f => /^(融券_今日餘額|借券_當日餘額)_(D0|D-\d+)$/.exec(f);
  function fieldInfo(f, i) {
    const m = balance(f);
    if (m) {
      const k = labels.indexOf(m[2]);
      return {title:m[1].startsWith('融券') ? '融券餘額' : '借券賣出餘額', sub:m[2] + (dates[k] ? ' · ' + dates[k].slice(5) : ''), full:dates[k] || '', cls:(m[1].startsWith('融券')?' group-start':'')+(m[2]==='D0'?' latest':''), numeric:true};
    }
    const names = {'停券起日(最後回補日)':'停券起日（最後回補日）'};
    return {title:names[f] || f,sub:'',full:'',cls:i===0?' fixed-code':i===1?' fixed-name':'',numeric:false};
  }
  const missing = v => v == null || v === '' || v === '—' || v === '--';
  function compare(a,b,i) {
    const av=a[i],bv=b[i], am=missing(av),bm=missing(bv);
    if(am || bm) return am===bm ? 0 : am ? 1 : -1;
    if(balance(fields[i])){
      const x=Number(String(av).replaceAll(',','')), y=Number(String(bv).replaceAll(',',''));
      if(Number.isFinite(x)&&Number.isFinite(y)) return (x-y)*sortDir;
    }
    return String(av).localeCompare(String(bv),'zh-Hant',{numeric:true})*sortDir;
  }
  function visibleRows() {
    const term=q.value.trim().toLowerCase();
    const filtered=rows.filter(r=>(!term || r.some(v=>String(v??'').toLowerCase().includes(term))) && (!reason.value || String(r[reasonIdx]??'')===reason.value));
    if(sortIdx>=0) filtered.sort((a,b)=>compare(a,b,sortIdx));
    return filtered;
  }
  function render() {
    const list=visibleRows();
    const info=fields.map(fieldInfo);
    const left=wrap.scrollLeft,top=wrap.scrollTop;
    const head=info.map((f,i)=>'<th scope="col" class="'+f.cls+'" aria-sort="'+(sortIdx===i?(sortDir===1?'ascending':'descending'):'none')+'"><button type="button" data-sort="'+i+'" title="'+esc(fields[i]+(f.full?' · '+f.full:''))+'"><span>'+esc(f.title)+' <span class="sort-mark">'+(sortIdx===i?(sortDir===1?'▲':'▼'):'↕')+'</span></span>'+(f.sub?'<span class="head-date">'+esc(f.sub)+'</span>':'')+'</button></th>').join('');
    const body=list.map(r=>'<tr>'+info.map((f,i)=>{const v=r[i]??'—';return '<td class="'+f.cls+(f.numeric?' num':'')+(missing(v)?' missing':'')+'"'+(i===1?' title="'+esc(v)+'"':'')+'>'+esc(v)+'</td>';}).join('')+'</tr>').join('');
    wrap.innerHTML='<table><thead><tr>'+head+'</tr></thead><tbody>'+body+(!list.length?'<tr><td colspan="'+fields.length+'" class="status">沒有符合條件的標的</td></tr>':'')+'</tbody></table>';
    wrap.scrollLeft=left;wrap.scrollTop=top;
    $('count').textContent='顯示 '+list.length+' / '+rows.length+' 檔';
  }
  wrap.addEventListener('click',e=>{
    const btn=e.target.closest('button[data-sort]');
    if(!btn)return;
    const idx=Number(btn.dataset.sort);
    sortDir=sortIdx===idx?-sortDir:(balance(fields[idx])?-1:1);
    sortIdx=idx;render();
    wrap.querySelector('button[data-sort="'+idx+'"]')?.focus({preventScroll:true});
  });
  q.addEventListener('input',render);
  reason.addEventListener('change',render);
  $('reset').addEventListener('click',()=>{q.value='';reason.value='';sortIdx=-1;sortDir=1;render();});
  function formatTaipei(value) {
    if(!value)return '—';
    const d=new Date(value);
    if(Number.isNaN(d.getTime()))return '—';
    return new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Taipei',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'}).format(d);
  }
  async function main() {
    try {
      const res=await fetch('data/latest.json?cb='+Date.now(),{cache:'no-store'});
      if(!res.ok)throw Error('HTTP '+res.status);
      const data=await res.json();
      if(!Array.isArray(data.fields)||!data.fields.length||!Array.isArray(data.rows)||data.rows.some(r=>!Array.isArray(r)))throw Error('資料格式異常');
      fields=data.fields;rows=data.rows;labels=Array.isArray(data.labels)?data.labels:[];dates=Array.isArray(data.trading_dates)?data.trading_dates:[];
      reasonIdx=fields.indexOf('原因');
      if(reasonIdx>=0){
        const values=[...new Set(rows.map(r=>String(r[reasonIdx]??'')).filter(Boolean))].sort((a,b)=>a.localeCompare(b,'zh-Hant'));
        reason.innerHTML='<option value="">全部原因</option>'+values.map(v=>'<option value="'+esc(v)+'">'+esc(v)+'</option>').join('');
      }else reason.disabled=true;
      $('total').textContent=rows.length+' 檔';
      $('tradeDate').textContent=dates[0]||'—';
      $('range').textContent=dates.length?dates[dates.length-1]+' ～ '+dates[0]:'近五個交易日';
      $('generated').textContent=formatTaipei(data.generated_at);
      $('baseDate').textContent='程式基準日：'+(data.base_date||'—');
      const csv=data.csv?.file;
      if(typeof csv==='string'&&/^latest-\d{4}-\d{2}-\d{2}\.csv$/.test(csv)){
        download.href='data/'+csv;download.download=csv;download.removeAttribute('aria-disabled');
      }
      render();
    }catch(e){
      $('count').textContent='載入失敗';
      wrap.innerHTML='<div class="status error" role="alert">讀取資料失敗：'+esc(e.message||e)+'。請重新整理頁面。</div>';
    }
  }
  return main();
})();
