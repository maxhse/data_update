const $=id=>document.getElementById(id),val=id=>$(id).value;
const fmt=n=>n==null?'—':n.toFixed(2)+'%',color=x=>x>0?'up':x<0?'down':'';
let fee=false,table=[];
function theme(t){document.documentElement.dataset.theme=t;$('theme').textContent=t==='dark'?'切換亮色':'切換深色'}
theme(localStorage.getItem('margin-tracker-theme')||(matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light'));
$('theme').onclick=()=>{let t=document.documentElement.dataset.theme==='dark'?'light':'dark';theme(t);localStorage.setItem('margin-tracker-theme',t)};
function pick(p,h,group=fee?val('f'):val('r')){
 let key=fee?['fee','-',val('m'),'-','-',group,p,h]:['cover',val('k'),val('m'),group,val('s'),val('t'),p,h];
 return REPORT[key.join('|')]||[0,null,null,null,null,null,null,null];
}
function init(isFee){
 fee=isFee;
 for(let name of ['cover','fee']){
  let visible=(name==='fee')===fee;
  $(name).setAttribute('aria-pressed',String(visible));
  document.querySelectorAll('.'+name).forEach(e=>e.hidden=!visible);
 }
 $('h').replaceChildren();
 for(let i=1;i<=(fee?5:20);i++)$('h').add(new Option(i+' 日',i));
 $('h').value=fee?1:3;draw()
}
function draw(){
 const h=+val('h'),periods=['原始期間','樣本外'],dates=['2020/01/01 – 2025/04/23','2025/04/24 – 2026/12/14'];
 const xs=[pick(0,h),pick(1,h)];
 $('cards').innerHTML=xs.map(([n,g,med,w,net,ex,gap,nw],i)=>'<section><div class="row"><h2>'+periods[i]+'</h2><small>'+dates[i]+'</small></div><div class="metric"><strong class="'+color(net)+'">'+fmt(net)+'</strong>平均淨報酬 <small>'+n.toLocaleString()+' 筆</small></div><div class="metrics">'+[['平均毛報酬',g],['毛勝率',w],fee?['隔夜跳空',gap]:['平均淨超額',ex]].map(([l,v])=>'<div><small>'+l+'</small><b>'+fmt(v)+'</b></div>').join('')+'</div></section>').join('');
 $('note').textContent=(fee?'券差日後的跳空僅供觀察。未確認開盤前已公布費率，結果限事後研究。':val('s')==='seen'?'快照僅涵蓋部分上市事件，無法確認所有歷史公告。':'含公告日未知事件，結果限事後研究。')+(xs.some(r=>!r[0])?' 「—」表示無有效樣本。':'')+(xs.some(r=>r[0]>0&&r[0]<30)?' 部分組別少於 30 筆，勝率易受單筆影響。':'');
 let series=Array.from($('h').options,o=>[pick(0,o.value),pick(1,o.value)]);
 const scale=Math.max(.01,...series.flat().map(r=>Math.abs(r[4])));
 $('scale').textContent='±'+fmt(scale);$('plot').replaceChildren();
 series.forEach((pair,i)=>{
  let b=document.createElement('button');b.setAttribute('aria-pressed',String(h===i+1));
  b.title=(i+1)+' 日　'+pair.map((r,p)=>periods[p]+' '+fmt(r[4])+'（'+r[0]+' 筆）').join('　');
  b.innerHTML=pair.map((r,j)=>'<i class="'+(j?'b':'a')+'" style="'+(r[4]>=0?'bottom':'top')+':50%;height:'+Math.abs(r[4])/scale*48+'%"></i>').join('')+'<span>'+(i+1)+'</span>';
  b.onclick=()=>{$('h').value=i+1;draw()};b.onmouseenter=b.onfocus=()=>{$('hint').textContent=b.title};
  b.onmouseleave=()=>{$('hint').textContent=$('plot').children[h-1].title};
  $('plot').append(b)
 });
 $('hint').textContent=$('plot').children[h-1].title;
 $('title').textContent=(fee?'借券費率':'回補原因')+'比較 · 持有 '+h+' 日';
 $('desc').textContent=fee?'各門檻為累計條件，樣本彼此重疊。':'固定其他條件，並列全部事件及兩個互斥子組。';
 $('table').replaceChildren();
 table=[Array.from(document.querySelectorAll('th:not([hidden])'),e=>e.textContent)];
 for(let o of $(fee?'f':'r').options)for(let p=0;p<2;p++){
  let [n,g,med,w,net,ex,gap,nw]=pick(p,h,o.value),tr=$('table').insertRow();
  if(o.selected)tr.className='active';
  let row=[o.text,periods[p],n,...fee?[gap]:[],g,med,w,net,nw,ex];
  let formatted=row.map((v,i)=>i<3?v:fmt(v));table.push(formatted);
  formatted.forEach((v,i)=>{let td=tr.insertCell();td.textContent=v;if(i>=3&&!table[0][i].includes('勝率'))td.className=color(row[i])})
 }
}
$('csv').onclick=()=>{
 const meta=Array.from(document.querySelectorAll('label:not([hidden])'),e=>e.firstChild.textContent+' '+e.querySelector('select').selectedOptions[0].text);
 let text=table.map((r,i)=>[...r,...(i?meta:meta.map((_,j)=>'篩選條件'+(j+1)))].join(',')).join('\r\n');
 let a=document.createElement('a');a.href=URL.createObjectURL(new Blob(['\ufeff'+text],{type:'text/csv;charset=utf-8'}));a.download=(fee?'券差':'回補')+'-'+val('h')+'日.csv';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),5000)
};
$('cover').onclick=()=>init(false);$('fee').onclick=()=>init(true);
for(let e of document.querySelectorAll('select'))e.onchange=draw;
init(location.hash==='#fee');