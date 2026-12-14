const $=id=>document.getElementById(id),v=id=>$(id).value;
const fmt=x=>x==null?'—':x.toLocaleString('zh-TW',{maximumFractionDigits:3}),lots=q=>fmt(q/1000),pct=x=>x==null?'—':fmt(x)+'%';
const labels={twse:'上市',tpex:'上櫃'};
function theme(t){document.documentElement.dataset.theme=t;$('theme').textContent=t==='dark'?'切換亮色':'切換深色'}
theme(localStorage.getItem('margin-tracker-theme')||(matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light'));
$('theme').onclick=()=>{theme(document.documentElement.dataset.theme==='dark'?'light':'dark');localStorage.setItem('margin-tracker-theme',document.documentElement.dataset.theme)};
let data,markets,dates,period='5',days,list,limit,openKey='';
function updateDates(){
 markets=v('market')==='both'?['twse','tpex']:[v('market')];
 dates=Object.keys(data.markets[markets[0]]).filter(d=>markets.every(m=>data.markets[m][d])).sort();
 $('end').replaceChildren();
 for(let d of dates.slice(22).reverse())$('end').add(new Option(d,d));
 if(!v('end'))throw Error('無共同資料');
 draw()
}
function prevMonth(d){
 let [y,m,n]=d.split('-').map(Number),last=new Date(Date.UTC(y,m-1,0));
 last.setUTCDate(Math.min(n,last.getUTCDate()));return last.toISOString().slice(0,10)
}
function leader(title,k,unit){
 let el=document.createElement('article'),a=document.createElement('small'),b=document.createElement('strong'),c=document.createElement('div');a.textContent=title;c.className='sub';
 let top=list.filter(x=>x[k]!=null).sort((x,y)=>y[k]-x[k]||y.qty-x.qty)[0];
 if(!top||!top[k])b.textContent='—';
 else{
 b.textContent=top.code+' '+top.name;let r=document.createElement('b');r.textContent=(k==='qty'?lots(top.qty):top[k])+unit;b.append(r);
 c.textContent=labels[top.m]+' · '+(k==='qty'?'出現 '+top.days+' 天':'累計 '+lots(top.qty)+' 張')+' · 加權費率 '+pct(top.avg)
 }
 el.append(a,b,c);$('cards').append(el)
}
function draw(){
 limit=100;openKey='';let end=v('end'),range=dates.filter(d=>d<=end);
 days=period==='month'?range.filter(d=>d>prevMonth(end)):range.slice(-Number(period));
 document.querySelectorAll('[data-n]').forEach(b=>{b.classList.toggle('on',b.dataset.n===period);b.setAttribute('aria-pressed',b.dataset.n===period)});
 let rows=new Map(),q=v('q').trim().toLowerCase();
 for(let m of markets)for(let d of days)for(let [code,name,qty,rate,peak,n] of data.markets[m][d]){
  if(v('type')==='stock'&&!/^[1-9]\d{3}$/.test(code))continue;
  let key=m+code;
  if(!rows.has(key))rows.set(key,{m,key,code,qty:0,total:0,peak:null,daily:{},unknown:false});
  let x=rows.get(key);x.name=name;x.qty+=qty;x.total+=qty*rate;x.unknown||=rate==null;
  if(peak!=null)x.peak=Math.max(x.peak||0,peak);
  x.daily[d]={qty,rate,peak,n};x.recent=d
 }
 let k=v('sort');
 list=[...rows.values()].filter(x=>{
  x.days=Object.keys(x.daily).length;x.last=x.daily[end]?.qty||0;x.avg=x.unknown?null:x.total/x.qty;x.streak=0;
  for(let i=days.length-1;i>=0&&x.daily[days[i]];i--)x.streak++;
  return x.days>=Math.max(1,Number(v('min')))&&(x.code+x.name).toLowerCase().includes(q)
 }).sort((a,b)=>(b[k]??-1)-(a[k]??-1)||b.qty-a.qty||a.code.localeCompare(b.code));
 $('cards').replaceChildren();leader('累計張數最多','qty',' 張');leader('出現天數最多','days',' 天');leader('截至當日連續最久','streak',' 天');
 $('range').textContent=days.length===1?end:days[0]+' 至 '+end+' · '+days.length+' 日';
 $('count').textContent=list.length+' 檔 · 合計 '+lots(list.reduce((s,r)=>s+r.qty,0))+' 張 · 同值按總量及代號排序';
 document.querySelectorAll('[data-sort]').forEach(b=>{b.textContent=b.textContent.replace(' ↓','')+(b.dataset.sort===k?' ↓':'')});
 let warnings=[];
 if(data.errors.length)warnings.push('部分報表更新失敗，沿用前次可用資料。');
 if(latest('twse')!==latest('tpex')&&markets.length===2)warnings.push('兩市最新日期不同，採共同報表日期。');
 if(period==='month'&&dates[0]>prevMonth(end))warnings.push('區間較早，未覆蓋完整月份。');
 $('notice').textContent=warnings.join(' ');$('sc').scrollTop=0;render()
}
function render(){
 $('rows').replaceChildren();let max=list.reduce((s,x)=>Math.max(s,x.qty),1);
 list.slice(0,limit).forEach((x,i)=>{
  let tr=$('rows').insertRow(),td=tr.insertCell(),b=document.createElement('button');td.className='stock';
  b.textContent=(i+1)+'　'+x.code+' '+x.name+(openKey===x.key?' −':' ＋');b.setAttribute('aria-expanded',openKey===x.key);td.append(b);
  let market=document.createElement('small');market.textContent=' '+labels[x.m];td.append(market);
  b.onclick=()=>{openKey=openKey===x.key?'':x.key;render()};
  let amt=tr.insertCell();amt.className='amount';amt.style.setProperty('--w',x.qty/max*100+'%');amt.textContent=lots(x.qty);
  for(let a of [x.days,x.streak,lots(x.last)])tr.insertCell().textContent=a;
  let bars=document.createElement('div');bars.className='bars';
  let high=Math.max(...Object.values(x.daily).map(r=>r.qty));
  for(let d of days){
   let e=document.createElement('i'),qty=x.daily[d]?.qty||0;e.title=d+' · '+lots(qty)+' 張';e.className=qty?'':'off';e.style.height=(qty?Math.max(3,qty/high*30):2)+'px';bars.append(e)
  }
  tr.insertCell().append(bars);
  for(let a of [pct(x.avg),pct(x.peak),x.recent])tr.insertCell().textContent=a;
  if(openKey===x.key)for(let d of days.slice().reverse()){
   let a=x.daily[d],sub=$('rows').insertRow();sub.className='detail';
   for(let val of [d,lots(a?.qty||0),a?a.n+' 筆':'—','','','',pct(a?.rate),pct(a?.peak),''])sub.insertCell().textContent=val
  }
 });
 if(!list.length){let z=$('rows').insertRow().insertCell();z.colSpan=9;z.textContent='沒有符合條件的股票，請調整篩選。'}
 $('more').hidden=limit>=list.length;$('csv').disabled=!list.length
}
$('more').onclick=()=>{limit+=100;render()};
$('csv').onclick=()=>{
 let a=document.createElement('a'),data=[['市場','代號','名稱','累計股數','出現天數','連續天數','加權費率(%)','最高費率(%)',...days],...list.map(x=>[labels[x.m],x.code,x.name,x.qty,x.days,x.streak,x.avg?.toFixed(6),x.peak,...days.map(d=>x.daily[d]?.qty||0)])];
 let csv=data.map(row=>row.map(z=>'"'+String(z??'').replace(/^[=+@-]/,"'$&").replaceAll('"','""')+'"').join(',')).join('\r\n');
 a.download='當沖券差_'+days[0]+'_'+v('end')+'.csv';a.href=URL.createObjectURL(new Blob(['\ufeff'+csv],{type:'text/csv;charset=utf-8'}));a.click();setTimeout(()=>URL.revokeObjectURL(a.href),3000)
};
function latest(m){return Object.keys(data.markets[m]).sort().at(-1)}
async function load(){
 let res=await fetch('fees-data.json',{cache:'no-store'});if(!res.ok)throw Error(res.status);data=await res.json();
 $('status').textContent='上市 '+latest('twse')+'　上櫃 '+latest('tpex')+'　｜　查詢時間 '+data.checked.slice(0,16).replace('T',' ')+'（台北）';
 $('market').onchange=updateDates;
 for(let id of ['type','sort','end'])$(id).onchange=draw;
 for(let id of ['min','q'])$(id).oninput=draw;
 document.querySelectorAll('[data-n]').forEach(b=>b.onclick=()=>{period=b.dataset.n;draw()});
 document.querySelectorAll('[data-sort]').forEach(b=>b.onclick=()=>{$('sort').value=b.dataset.sort;draw()});
 updateDates();$('body').hidden=false
}
load().catch(e=>{$('status').textContent='券差資料暫時無法載入，請稍後重試。';console.error(e)})