"""Update daily BFIF8U / TPEx fee statistics independently of the suspension tracker."""
import datetime as dt
import json
import re
import time
import urllib.request
from collections import defaultdict
from pathlib import Path

TZ = dt.timezone(dt.timedelta(hours=8))
OUT = Path(__file__).resolve().parents[1] / "docs" / "fees-data.json"
SOURCES = {
    "twse": "https://www.twse.com.tw/exchangeReport/BFIF8U",
    "tpex": "https://www.tpex.org.tw/www/zh-tw/intraday/fee",
}

def fetch(m, day):
    stamp = day.strftime("%Y%m%d" if m=="twse" else "%Y/%m/%d")
    url = SOURCES[m]+"?date="+stamp+"&response=json"
    request = urllib.request.Request(url,headers={"User-Agent":"Mozilla/5.0","Accept":"application/json"})
    with urllib.request.urlopen(request,timeout=25) as f:
        x=json.load(f)
    if x.get("date")!=day.strftime("%Y%m%d") or x.get("stat","").lower()!="ok":
        raise ValueError((m,day,x.get("date"),str(x.get("stat"))[:70]))
    t=x.get("tables",[x])[0]
    fields=t["fields"]
    if fields[:3]!=["券差日期","證券代號","證券名稱"] or "股數" not in fields[3] or "費率" not in fields[4]:
        raise ValueError(fields)
    rows=defaultdict(list)
    for row in t["data"]:
        y,mo,d=map(int,re.split("[./-]",row[0].strip()))
        when=dt.date(y+1911 if y<1911 else y,mo,d)
        if when>day or when.strftime("%Y%m")!=day.strftime("%Y%m"):
            raise ValueError(when)
        code,name,qty,rate=[str(s).strip() for s in row[1:5]]
        if code in ("","-","--") and rate in ("","-","--"):continue
        if not re.fullmatch(r"[0-9A-Z]{4,10}",code):
            raise ValueError(code)
        qty=int(qty.replace(",",""))
        rate=None if rate in ("","-","--") else float(rate.rstrip("%"))
        if qty<=0 or (rate is not None and not 0<=rate<=100):
            raise ValueError(row)
        rows[when.isoformat(),code].append((name,qty,rate))
    result={}
    for (stamp,code),g in sorted(rows.items()):
        total=sum(q for _,q,_ in g)
        known=[(q,r) for _,q,r in g if r is not None]
        avg=round(sum(q*r for q,r in known)/total,8) if len(known)==len(g) else None
        high=max((r for q,r in known),default=None)
        result.setdefault(stamp,[]).append([code,g[-1][0],total,avg,high,len(g)])
    return result

def main():
    today=dt.datetime.now(TZ).date()
    old=json.loads(OUT.read_bytes())["markets"] if OUT.exists() else {}
    markets={}
    errors=[]
    for m in SOURCES:
        data=old.get(m,{}).copy()
        end=today
        for offset in range(3):
            month=end.strftime("%Y-%m")
            previous={d for d in data if d.startswith(month)}
            # Refresh the previous month across the boundary, including long holidays.
            if not previous or offset==0 or (offset==1 and today.day<=10):
                for delay in (1,6,20):
                    time.sleep(delay)
                    try:
                        batch=fetch(m,end)
                        if not batch and offset==0 and not previous and today.day<=10:break
                        if not batch or not previous.issubset(batch):
                            raise ValueError("Empty or truncated month")
                        data.update(batch)
                        print(m,month,len(batch),max(batch))
                        break
                    except (ValueError,KeyError,OSError,IndexError) as exc:
                        print(m,month,exc,flush=True)
                else:
                    errors.append(m+" "+month)
            end=end.replace(day=1)-dt.timedelta(days=1)
        if not data:raise RuntimeError("Missing "+m)
        markets[m]={k:data[k] for k in sorted(data) if k>end.isoformat()}
    shared=set(markets["twse"])&set(markets["tpex"])
    if len(shared)<25:raise RuntimeError("Insufficient shared history")
    result=dict(checked=dt.datetime.now(TZ).isoformat(timespec="seconds"),errors=errors,
        columns=["code","name","shares","weighted_pct","peak_pct","records"],sources=SOURCES,markets=markets)
    tmp=OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(result,ensure_ascii=False,separators=(",",":"),allow_nan=False),encoding="utf8")
    tmp.replace(OUT)
    print("latest shared date",max(shared))
    if errors:raise RuntimeError(errors)

if __name__=="__main__":main()
