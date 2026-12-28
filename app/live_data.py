"""StreamShield v2: real-world live data -> pipeline -> anomaly -> incident.
Sources (free, no key): Open-Meteo weather (5 cities), USGS earthquakes.
Pipeline stages, each honestly labelled in /api/live:
 ingest (poll) -> queue (in-process; Redpanda/Kafka in CI compose,
 QStash publish when QSTASH_TOKEN set) -> cache (Upstash Redis REST when
 env set, else in-memory) -> anomaly (z-score) -> incident + Supabase.
"""
import json, math, os, threading, time, urllib.request
from collections import deque
CITIES=[("Bengaluru",12.97,77.59),("Mumbai",19.08,72.88),("Delhi",28.61,77.21),("Chennai",13.08,80.27),("Pune",18.52,73.86)]
LOCK=threading.Lock()
PIPE={"ingested":0,"queued":0,"consumed":0,"dlq":0,"anomalies":0,"last_poll":None,"last_error":None,
 "sources":{},"latest":[],"queue_depth":0,"cache":"memory","queue":"in-process"}
HIST={}  # series -> deque values
LATEST=deque(maxlen=100); ANOMALIES=deque(maxlen=50)
def _get(url,timeout=10):
 req=urllib.request.Request(url,headers={"User-Agent":"streamshield/2.0"})
 return json.load(urllib.request.urlopen(req,timeout=timeout))
def fetch_weather():
 out=[]
 for name,lat,lon in CITIES:
  d=_get(f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=temperature_2m,wind_speed_10m,relative_humidity_2m")
  c=d["current"]; out.append({"source":"open-meteo","city":name,"ts":c["time"],
   "temperature_c":c["temperature_2m"],"wind_kmh":c["wind_speed_10m"],"humidity":c["relative_humidity_2m"]})
 return out
def fetch_quakes():
 d=_get("https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_hour.geojson")
 return [{"source":"usgs","place":f["properties"]["place"],"magnitude":f["properties"]["mag"],
  "ts":f["properties"]["time"]} for f in d.get("features",[])[:20]]
def zscore(series,x):
 if len(series)<5: return 0.0
 m=sum(series)/len(series); sd=math.sqrt(sum((v-m)**2 for v in series)/len(series)) or 1e-9
 return round((x-m)/sd,2)
def _redis_set(key,val):
 url, tok=os.environ.get("UPSTASH_REDIS_REST_URL"),os.environ.get("UPSTASH_REDIS_REST_TOKEN")
 if not url or not tok: return False
 try:
  req=urllib.request.Request(url.rstrip("/")+f"/set/{key}",data=json.dumps(val).encode(),
   headers={"Authorization":"Bearer "+tok},method="POST")
  urllib.request.urlopen(req,timeout=5); return True
 except Exception: return False
def _qstash_publish(payload):
 tok=os.environ.get("QSTASH_TOKEN"); url=os.environ.get("QSTASH_URL","https://qstash.upstash.io")
 if not tok: return False
 try:
  req=urllib.request.Request(url.rstrip("/")+"/v2/publish/https://streamshield-ai-sre.onrender.com/api/live/ack",
   data=json.dumps(payload).encode(),headers={"Authorization":"Bearer "+tok,"Content-Type":"application/json"},method="POST")
  urllib.request.urlopen(req,timeout=5); return True
 except Exception: return False
def process(records):
 """Queue->consume->cache->anomaly. Returns anomalies found."""
 found=[]
 with LOCK: PIPE["ingested"]+=len(records); PIPE["queued"]+=len(records); PIPE["queue_depth"]=len(records)
 for r in records:
  try:
   key=f"{r['source']}:{r.get('city') or r.get('place','quake')}"
   val=r.get("temperature_c",r.get("magnitude"))
   if val is None: raise ValueError("no value")
   series=HIST.setdefault(key,deque(maxlen=200)); z=zscore(list(series),val); series.append(val)
   r=dict(r,zscore=z)
   if _redis_set("streamshield:latest:"+key.replace(" ","_"),r): PIPE["cache"]="upstash-redis"
   if abs(z)>=3 or (r["source"]=="usgs" and (r.get("magnitude") or 0)>=5):
    a={"record":r,"reason":f"z={z}" if abs(z)>=3 else "magnitude>=5","ts":time.time()}
    ANOMALIES.append(a); found.append(a)
   LATEST.append(r)
   with LOCK: PIPE["consumed"]+=1; PIPE["queue_depth"]=max(0,PIPE["queue_depth"]-1)
  except Exception as e:
   with LOCK: PIPE["dlq"]+=1
   ANOMALIES.append({"record":r,"reason":f"dlq:{e}","ts":time.time()})
 with LOCK:
  PIPE["anomalies"]+=len(found); PIPE["latest"]=list(LATEST)[-10:]
  if os.environ.get("QSTASH_TOKEN"): PIPE["queue"]="qstash+in-process"
 return found
def poll_once():
 try:
  recs=fetch_weather()+fetch_quakes(); found=process(recs)
  _qstash_publish({"ingested":len(recs),"anomalies":len(found)})
  with LOCK:
   PIPE["last_poll"]=time.time(); PIPE["last_error"]=None
   PIPE["sources"]={"open-meteo":"live","usgs":"live"}
  return {"ingested":len(recs),"anomalies":found}
 except Exception as e:
  with LOCK: PIPE["last_error"]=str(e)
  return {"error":str(e)}
def _loop():
 while True:
  poll_once(); time.sleep(int(os.environ.get("LIVE_POLL_S","300")))
def start():
 if os.environ.get("STREAMSHIELD_LIVE","1")=="1":
  threading.Thread(target=_loop,daemon=True).start()
def state():
 with LOCK: return dict(PIPE,anomalies_list=list(ANOMALIES)[-10:],latest=list(LATEST)[-10:])
