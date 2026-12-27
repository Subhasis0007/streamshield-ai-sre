"""StreamShield - Multi-Cloud AI SRE for a Netflix-like streaming service.
Stdlib-only so it runs free anywhere (Render free, Docker, k3s).
AI: rule-based agent by default; NVIDIA NIM (OpenAI-compatible) automatically
when NVIDIA_API_KEY is set. DB: Supabase REST when SUPABASE_URL/KEY set,
else in-memory (schema in supabase/schema.sql). No secrets in code.
"""
import json, os, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

START = time.time()
STATE = {
    "services": {
        "playback-api": {"p95_ms": 120, "error_rate": 0.002, "replicas": 3, "version": "v2.4.1", "signed": True},
        "recommendation": {"p95_ms": 180, "error_rate": 0.004, "replicas": 2, "version": "v1.9.0", "signed": True},
        "streaming-gateway": {"p95_ms": 90, "error_rate": 0.001, "replicas": 4, "version": "v3.1.2", "signed": True},
    },
    "incident": None,
    "incidents": [],
    "requests": 0,
}
BASELINE = json.loads(json.dumps(STATE["services"]))

def supabase_insert(row):
    url, key = os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_SERVICE_KEY") or os.environ.get("SUPABASE_ANON_KEY")
    if not url or not key:
        return "in-memory (Supabase env not set)"
    try:
        req = urllib.request.Request(url.rstrip("/") + "/rest/v1/incidents", data=json.dumps(row).encode(),
            headers={"apikey": key, "Authorization": "Bearer " + key, "Content-Type": "application/json", "Prefer": "return=minimal"}, method="POST")
        urllib.request.urlopen(req, timeout=5)
        return "supabase"
    except Exception as e:
        return f"supabase-error: {e}"

def trigger(kind="latency"):
    now = time.time()
    if kind == "bad_deploy":
        svc = STATE["services"]["playback-api"]
        svc.update(p95_ms=2400, error_rate=0.18, version="v2.5.0-bad")
        title = "Bad deploy: playback-api v2.5.0 error spike"
    elif kind == "unsigned":
        title = "Unsigned image deploy attempt blocked by Kyverno"
        inc = {"id": len(STATE["incidents"]) + 1, "kind": kind, "title": title, "status": "blocked",
               "started_at": now, "detected_at": now + 0.4, "resolved_at": now + 0.4,
               "mttd_s": 0.4, "mttr_s": 0.4, "diagnosis": "Kyverno verifyImages: no Cosign signature from trusted workflow",
               "remediation": "DENIED at admission - pod never started"}
        STATE["incidents"].append(inc); STATE["incident"] = inc
        inc["storage"] = supabase_insert({"kind": kind, "title": title, "status": "blocked"})
        return inc
    else:
        svc = STATE["services"]["recommendation"]
        svc.update(p95_ms=3100, error_rate=0.12)
        title = "Latency spike: recommendation p95 3100ms"
    inc = {"id": len(STATE["incidents"]) + 1, "kind": kind, "title": title, "status": "firing",
           "started_at": now, "detected_at": None, "resolved_at": None}
    STATE["incident"] = inc
    return inc

def diagnose():
    inc = STATE["incident"]
    if not inc:
        return {"status": "healthy", "diagnosis": "No active incident. All SLOs within budget."}
    if inc.get("detected_at") is None:
        inc["detected_at"] = time.time()
        inc["mttd_s"] = round(inc["detected_at"] - inc["started_at"], 1)
    tools = {
        "metrics": STATE["services"],
        "logs": ["playback-api: upstream timeout", "recommendation: cache miss storm", "gateway: 5xx rising"],
        "deploy_history": ["playback-api v2.5.0 deployed 4m ago", "recommendation v1.9.0 stable 6d"],
        "image_signature": {k: v["signed"] for k, v in STATE["services"].items()},
    }
    if inc["kind"] == "bad_deploy":
        diag, action = "Bad deploy v2.5.0 correlates with error spike; signed image, faulty code", "Rollback playback-api to v2.4.1 via Argo CD"
    elif inc["kind"] == "unsigned":
        diag, action = inc["diagnosis"], inc["remediation"]
    else:
        diag, action = "Recommendation cache miss storm saturating replicas", "Scale recommendation 2->5 replicas + warm cache"
    result = {"incident": inc["title"], "diagnosis": diag, "recommended_remediation": action,
              "confidence": 0.92, "tools_used": list(tools.keys()), "evidence": tools,
              "mttd_s": inc.get("mttd_s"), "agent": "rule-based (NVIDIA NIM ready)"}
    key = os.environ.get("NVIDIA_API_KEY")
    if key:
        try:
            payload = {"model": os.environ.get("NVIDIA_MODEL", "meta/llama-3.1-8b-instruct"),
                       "messages": [{"role": "user", "content": "You are an SRE agent. Diagnose in 2 sentences: " + json.dumps(tools)}], "max_tokens": 200}
            req = urllib.request.Request("https://integrate.api.nvidia.com/v1/chat/completions", data=json.dumps(payload).encode(),
                headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"}, method="POST")
            resp = json.load(urllib.request.urlopen(req, timeout=20))
            result["llm_diagnosis"] = resp["choices"][0]["message"]["content"]
            result["agent"] = "NVIDIA NIM + rule-based tools"
        except Exception as e:
            result["llm_error"] = str(e)
    inc["diagnosis"] = diag; inc["remediation"] = action
    return result

def remediate():
    inc = STATE["incident"]
    if not inc or inc["status"] in ("resolved", "blocked"):
        return {"status": "nothing-to-do"}
    if inc.get("detected_at") is None:
        diagnose()
    STATE["services"] = json.loads(json.dumps(BASELINE))
    if inc["kind"] == "latency":
        STATE["services"]["recommendation"]["replicas"] = 5
    inc["status"] = "resolved"; inc["resolved_at"] = time.time()
    inc["mttr_s"] = round(inc["resolved_at"] - inc["started_at"], 1)
    STATE["incidents"].append(inc)
    inc["storage"] = supabase_insert({"kind": inc["kind"], "title": inc["title"], "status": "resolved",
                                       "mttd_s": inc.get("mttd_s"), "mttr_s": inc["mttr_s"]})
    return {"status": "resolved", "action": inc.get("remediation"), "mttd_s": inc.get("mttd_s"),
            "mttr_s": inc["mttr_s"], "services": STATE["services"], "storage": inc["storage"]}

DASHBOARD = """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>
<title>StreamShield AI SRE</title><style>body{font-family:system-ui;background:#0b1220;color:#e6edf3;margin:0}main{max-width:820px;margin:auto;padding:22px}.card{background:#111a2e;border:1px solid #233;border-radius:14px;padding:16px;margin:12px 0}button{padding:11px 14px;border:0;border-radius:10px;margin:5px;font-weight:700;cursor:pointer}.red{background:#ef4444;color:#fff}.blue{background:#38bdf8}.green{background:#22c55e}pre{white-space:pre-wrap;background:#0f172a;padding:12px;border-radius:10px}a{color:#7dd3fc}</style></head>
<body><main><h1>🎬 StreamShield — AI SRE for Streaming</h1>
<p>Netflix-like playback + recommendation services. Trigger an incident, watch the AI agent diagnose with metrics/logs/deploy/signature tools, remediate, and see MTTD/MTTR.</p>
<div class=card><h2>Demo controls</h2>
<button class=red onclick="post('/incident/trigger',{kind:'latency'})">🔥 Latency spike</button>
<button class=red onclick="post('/incident/trigger',{kind:'bad_deploy'})">🚀 Bad deploy</button>
<button class=red onclick="post('/incident/trigger',{kind:'unsigned'})">⛔ Unsigned image</button>
<button class=blue onclick="post('/agent/diagnose',{})">🤖 AI diagnose</button>
<button class=green onclick="post('/agent/remediate',{})">✅ Remediate</button>
<pre id=out>Loading state…</pre></div>
<div class=card><h2>Evidence</h2><p>Signed-image gate, Floci Azure+AWS k3s, load test and CI proof in the <a href='https://github.com/Subhasis0007/streamshield-ai-sre'>GitHub repo</a>. Free-tier hosting may sleep when idle.</p></div></main>
<script>async function show(r){document.getElementById('out').textContent=JSON.stringify(await r.json(),null,2)}
async function post(u,b){show(await fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}))}
fetch('/api/state').then(show)</script></body></html>"""

class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        STATE["requests"] += 1
        path = urlparse(self.path).path
        if path == "/": self._send(200, DASHBOARD, "text/html")
        elif path in ("/healthz", "/readyz"): self._send(200, {"status": "ok", "service": "streamshield", "uptime_s": round(time.time()-START,1)})
        elif path == "/api/state": self._send(200, {"services": STATE["services"], "incident": STATE["incident"], "incidents": STATE["incidents"]})
        elif path == "/api/incidents": self._send(200, STATE["incidents"])
        elif path == "/metrics":
            lines = [f"streamshield_requests_total {STATE['requests']}"]
            for name, s in STATE["services"].items():
                lines.append(f'streamshield_p95_ms{{service="{name}"}} {s["p95_ms"]}')
                lines.append(f'streamshield_error_rate{{service="{name}"}} {s["error_rate"]}')
            self._send(200, "\n".join(lines) + "\n", "text/plain")
        else: self._send(404, {"error": "not found"})
    def do_POST(self):
        STATE["requests"] += 1
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")
        path = urlparse(self.path).path
        if path == "/incident/trigger": self._send(200, trigger(body.get("kind", "latency")))
        elif path == "/agent/diagnose": self._send(200, diagnose())
        elif path == "/agent/remediate": self._send(200, remediate())
        else: self._send(404, {"error": "not found"})
    def log_message(self, *args): pass

if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler).serve_forever()
