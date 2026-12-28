"""One real microservice process. SERVICE env selects behaviour.
playback-api: creates sessions, publishes playback events to Redis list.
recommendation: cache-aside via Redis (real hit/miss), latency fault = cache flush.
streaming-gateway: proxies to playback+recommendation over HTTP.
worker: consumes Redis list, retries poison to DLQ list, exposes lag metrics.
Stdlib only; Redis via RESP socket; RabbitMQ via management HTTP publish.
"""
import hashlib,json,os,socket,threading,time,urllib.request
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
SVC=os.environ.get("SERVICE","playback-api"); PORT=int(os.environ.get("PORT","8081"))
REDIS=(os.environ.get("REDIS_HOST","redis"),int(os.environ.get("REDIS_PORT","6379")))
RABBIT=os.environ.get("RABBITMQ_URL","http://guest:guest@rabbitmq:15672")
FAULT={"kind":None}; M={"ok":0,"error":0,"cache_hit":0,"cache_miss":0,"consumed":0,"dlq":0}
def redis_cmd(*args):
    try:
        s=socket.create_connection(REDIS,timeout=2); s.settimeout(2)
        cmd=f"*{len(args)}\r\n".join([""]+[f"${len(str(a))}\r\n{a}\r\n" for a in args])
        # build properly
        out=f"*{len(args)}\r\n"+"".join(f"${len(str(a).encode())}\r\n{a}\r\n" for a in args)
        s.sendall(out.encode()); data=s.recv(65536); s.close(); return data
    except Exception as e: return None
def redis_int(data):
    try: return int(data.decode().strip().splitlines()[0][1:])
    except Exception: return None
def publish_rabbit(payload):
    try:
        body=json.dumps({"properties":{},"routing_key":"playback.events","payload":json.dumps(payload),"payload_encoding":"string"}).encode()
        req=urllib.request.Request(RABBIT+"/api/exchanges/%2F/amq.default/publish",data=body,method="POST",headers={"Content-Type":"application/json"})
        return json.load(urllib.request.urlopen(req,timeout=3)).get("routed")
    except Exception: return False
def work(payload="demo"):
    d=hashlib.sha256((SVC+payload).encode()).hexdigest()
    for _ in range(1500): d=hashlib.sha256(d.encode()).hexdigest()
    if SVC=="playback-api":
        if FAULT["kind"]=="bad_deploy" and int(d[:2],16)%10<7: raise RuntimeError("upstream 500 v2.5.0-bad")
        ev={"type":"playback.started","session":d[:16],"ts":time.time(),"poison":payload=="poison"}
        redis_cmd("RPUSH","playback:events",json.dumps(ev)); threading.Thread(target=publish_rabbit,args=(ev,),daemon=True).start()
        return {"session":d[:16],"bitrate_kbps":4500,"event_published":True}
    if SVC=="recommendation":
        if FAULT["kind"]=="latency": time.sleep(0.35)
        hit=redis_cmd("GET","reco:"+d[:8])
        if hit and b"$-1" not in hit: M["cache_hit"]+=1
        else:
            M["cache_miss"]+=1; redis_cmd("SETEX","reco:"+d[:8],"60",d[:40])
        return {"recommendations":[d[i:i+8] for i in range(0,40,8)],"cache_hits":M["cache_hit"],"cache_misses":M["cache_miss"]}
    if SVC=="streaming-gateway":
        out={}
        for name,url in [("playback",os.environ.get("PLAYBACK_URL","http://playback-api:8081")),
                         ("recommendation",os.environ.get("RECO_URL","http://recommendation:8082"))]:
            try: out[name]=json.load(urllib.request.urlopen(url+"/work",timeout=5))
            except Exception as e: out[name]={"error":str(e)}
        return out
    return {"worker":True,**M}
def worker_loop():
    while True:
        data=redis_cmd("LPOP","playback:events")
        if not data or b"$-1" in data[:4]: time.sleep(0.2); continue
        try:
            line=data.decode(errors="ignore").split("\r\n")[1]; ev=json.loads(line)
            if ev.get("poison"): raise ValueError("poison event")
            M["consumed"]+=1
        except Exception:
            redis_cmd("RPUSH","playback:dlq",data.decode(errors="ignore")); M["dlq"]+=1
if SVC=="worker": threading.Thread(target=worker_loop,daemon=True).start()
class H(BaseHTTPRequestHandler):
    def sendj(self,code,obj):
        b=json.dumps(obj).encode(); self.send_response(code); self.send_header("Content-Type","application/json"); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if self.path=="/healthz": self.sendj(200,{"status":"ok","service":SVC,**M})
        elif self.path=="/metrics":
            lag=redis_int(redis_cmd("LLEN","playback:events")) or 0
            dlq=redis_int(redis_cmd("LLEN","playback:dlq")) or 0
            lines=[f'streamshield_micro_requests_total{{service="{SVC}",result="ok"}} {M["ok"]}',
                   f'streamshield_micro_requests_total{{service="{SVC}",result="error"}} {M["error"]}',
                   f'streamshield_event_lag {lag}',f'streamshield_dlq_depth {dlq}',
                   f'streamshield_worker_consumed_total {M["consumed"]}',
                   f'streamshield_cache_hits_total {M["cache_hit"]}',f'streamshield_cache_misses_total {M["cache_miss"]}']
            b=("\n".join(lines)+"\n").encode(); self.send_response(200); self.send_header("Content-Type","text/plain"); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
        elif self.path.startswith("/work"):
            try: r=work("poison" if "poison" in self.path else "demo"); M["ok"]+=1; self.sendj(200,{"service":SVC,**r})
            except Exception as e: M["error"]+=1; self.sendj(500,{"service":SVC,"error":str(e)})
        else: self.sendj(404,{"error":"not found"})
    def do_POST(self):
        body=json.loads(self.rfile.read(int(self.headers.get("Content-Length",0))) or b"{}")
        if self.path=="/fault": FAULT["kind"]=body.get("kind"); self.sendj(200,{"service":SVC,"fault":FAULT["kind"]})
        else: self.sendj(404,{"error":"not found"})
    def log_message(self,*a): pass
if __name__=="__main__": ThreadingHTTPServer(("0.0.0.0",PORT),H).serve_forever()
