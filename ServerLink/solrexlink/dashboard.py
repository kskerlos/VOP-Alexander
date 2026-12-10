"""The Link's dashboard: a small web page served by the Link itself (no web server to install).

  Overview        broker connections, server health, watched services, SSH access, clients on board
  MQTT settings   remote broker and on-board broker; "Test" tries a connection, "Save" only writes
                  settings that passed the test, then restarts the Link with them
  Trace           the time line (see trace.py): filter, search, add a note, download as CSV

Protected by a password ([dashboard] password). Without a password it is only reachable on the
server itself (127.0.0.1). Stored broker passwords are never sent to the browser.
"""
import base64
import hmac
import json
import logging
import os
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import urllib.error
import urllib.request

from . import __version__, clock
from .mqtt import MQTTClient

log = logging.getLogger("link.dashboard")
FIELDS = ("host", "port", "tls", "tls_insecure", "username", "password")
SECTIONS = {"remote": "link", "local": "local-broker"}
ASSETS = {"/logo.png": "solrex-logo.png", "/mark.png": "solrex-mark.png"}     # the SOLREX logo, as used in the VOP


def try_broker(values, seconds=8):
    """Connects once with the given settings. (ok, text)"""
    try:
        tls = str(values.get("tls", "no")).lower() in ("yes", "true", "1", "on")
        client = MQTTClient(str(values["host"]).strip(), int(values.get("port") or (8883 if tls else 1883)),
                            client_id="solrex-link-test-" + secrets.token_hex(4),
                            username=values.get("username") or None, password=values.get("password") or None, tls=tls,
                            tls_insecure=str(values.get("tls_insecure", "no")).lower() in ("yes", "true", "1", "on"), name="link.test")
    except (KeyError, ValueError) as error:
        return False, "settings not complete: %s" % error
    started = time.time()
    client.start()
    ok = client.wait_connected(seconds)
    error = client.last_error
    client.stop()
    if ok:
        return True, "connected in %.1f s" % (time.time() - started)
    return False, error or "no answer in %d s" % seconds


class Dashboard:
    def __init__(self, agent, section):
        self.agent = agent
        self.password = section.get("password", "").strip()
        if self.password == "SET-BY-INSTALL":      # the placeholder of the example configuration is not a password
            self.password = ""
        bind = section.get("bind", "0.0.0.0").strip()
        if not self.password and bind not in ("127.0.0.1", "localhost"):
            log.warning("[dashboard] has no password: the dashboard is only reachable on the server itself (127.0.0.1)")
            bind = "127.0.0.1"
        # the collector's Data streams page, shown under /streams/ (same address, same password)
        self.streams_url = section.get("streams_url", "http://127.0.0.1:8788").strip().rstrip("/")
        self.token = secrets.token_hex(16)        # must come back with every change (stops requests from other web pages)
        self.failed = {}
        dashboard = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "SOLREXLink/" + __version__

            def log_message(self, *_args):
                pass

            def _send(self, code, body, kind="application/json", extra=None):
                data = body if isinstance(body, bytes) else (json.dumps(body) if kind == "application/json" else body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", kind + ("; charset=utf-8" if "text" in kind or "json" in kind else ""))
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Frame-Options", "DENY")
                for name, value in (extra or {}).items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(data)

            def _allowed(self):
                if not dashboard.password:
                    return True
                address = self.client_address[0]
                header = self.headers.get("Authorization", "")
                if header.startswith("Basic "):
                    try:
                        given = base64.b64decode(header[6:]).decode("utf-8").partition(":")[2]
                    except (ValueError, UnicodeDecodeError):
                        given = ""
                    if hmac.compare_digest(given.encode(), dashboard.password.encode()):
                        return True
                    now = clock.stopwatch()
                    if now - dashboard.failed.get(address, -999) > 60:      # at most one trace line per minute and address
                        dashboard.failed[address] = now
                        dashboard.agent.trace.add("dashboard", "wrong password", who=address)
                    time.sleep(1)
                self._send(401, "password needed", "text/plain", {"WWW-Authenticate": 'Basic realm="SOLREX Link"'})
                return False

            def _streams(self, body=None):
                """Passes a request for /streams/... on to the collector's own page."""
                if self.path == "/streams":
                    return self._send(302, "", "text/plain", {"Location": "/streams/"})
                request = urllib.request.Request(dashboard.streams_url + self.path[len("/streams"):], data=body,
                                                 method="POST" if body is not None else "GET")
                for name in ("Content-Type", "X-Solrex-Token"):
                    if self.headers.get(name):
                        request.add_header(name, self.headers[name])
                try:
                    with urllib.request.urlopen(request, timeout=20) as answer:
                        return self._send(answer.status, answer.read(), answer.headers.get("Content-Type", "text/plain").split(";")[0])
                except urllib.error.HTTPError as error:
                    return self._send(error.code, error.read(), (error.headers.get("Content-Type") or "text/plain").split(";")[0])
                except (OSError, ValueError):
                    if self.path == "/streams/":
                        return self._send(200, NO_COLLECTOR, "text/html")
                    return self._send(502, {"ok": False, "text": "the collector does not answer"})

            def do_GET(self):
                if not self._allowed():
                    return
                if dashboard.streams_url and (self.path == "/streams" or self.path.startswith("/streams/")):
                    return self._streams()
                url = urlparse(self.path)
                if url.path == "/":
                    self._send(200, PAGE, "text/html")
                elif url.path in ASSETS:
                    try:
                        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", ASSETS[url.path]), "rb") as handle:
                            data = handle.read()
                        self.send_response(200)
                        self.send_header("Content-Type", "image/png")
                        self.send_header("Content-Length", str(len(data)))
                        self.send_header("Cache-Control", "max-age=86400")
                        self.end_headers()
                        self.wfile.write(data)
                    except OSError:
                        self._send(404, "not found", "text/plain")
                elif url.path == "/api/state":
                    self._send(200, dashboard.state())
                elif url.path == "/api/trace":
                    try:
                        since = int(parse_qs(url.query).get("since", ["0"])[0])
                    except ValueError:
                        since = 0
                    self._send(200, dashboard.agent.trace.since(since))
                elif url.path == "/api/trace.csv":
                    name = "solrex-link-trace-%s-%s.csv" % (dashboard.agent.vessel, time.strftime("%Y%m%d-%H%M"))
                    self._send(200, dashboard.agent.trace.csv(), "text/csv", {"Content-Disposition": 'attachment; filename="%s"' % name})
                else:
                    self._send(404, "not found", "text/plain")

            def do_POST(self):
                if not self._allowed():
                    return
                if dashboard.streams_url and self.path.startswith("/streams/"):
                    length = min(int(self.headers.get("Content-Length", "0") or 0), 200000)
                    return self._streams(self.rfile.read(length))     # the collector checks its own page token
                if not hmac.compare_digest(self.headers.get("X-Solrex-Token", ""), dashboard.token):
                    return self._send(403, {"ok": False, "text": "reload the page and try again"})
                try:
                    length = min(int(self.headers.get("Content-Length", "0")), 20000)
                    body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
                    if not isinstance(body, dict):
                        raise ValueError
                except (ValueError, UnicodeDecodeError):
                    return self._send(400, {"ok": False, "text": "request not readable"})
                address = self.client_address[0]
                if self.path == "/api/note":
                    text = str(body.get("text", "")).strip()[:500]
                    if not text:
                        return self._send(400, {"ok": False, "text": "the note is empty"})
                    dashboard.agent.trace.add("note", "note", who=str(body.get("by", "")).strip()[:40] or address, detail=text)
                    return self._send(200, {"ok": True})
                if self.path in ("/api/mqtt/test", "/api/mqtt/save"):
                    which = body.get("which")
                    if which not in SECTIONS:
                        return self._send(400, {"ok": False, "text": "unknown broker"})
                    values = dashboard.merged(which, body)
                    ok, text = try_broker(values)
                    where = "%s:%s" % (values.get("host"), values.get("port"))
                    name = "remote broker" if which == "remote" else "on-board broker"
                    if self.path.endswith("/test") or not ok:
                        dashboard.agent.trace.add("settings", "%s test %s" % (name, "passed" if ok else "failed"), who=address,
                                                  detail="%s as %s: %s" % (where, values.get("username") or "(no user)", text))
                        if not ok and self.path.endswith("/save"):
                            text = "NOT saved, the test failed: " + text
                        return self._send(200, {"ok": ok, "text": text})
                    try:
                        dashboard.agent.save_broker(SECTIONS[which], {k: values[k] for k in FIELDS if k in values})
                    except OSError as error:
                        return self._send(200, {"ok": False, "text": "cannot write the settings: %s" % error})
                    dashboard.agent.trace.add("settings", "%s changed" % name, who=address,
                                              detail="%s as %s (test: %s)" % (where, values.get("username") or "(no user)", text))
                    self._send(200, {"ok": True, "text": "saved. The Link restarts now with the new settings."})
                    dashboard.agent.restart_soon()
                    return None
                return self._send(404, {"ok": False, "text": "not found"})

        self.server = ThreadingHTTPServer((bind, section.getint("port", fallback=8787)), Handler)
        self.server.daemon_threads = True
        self.address = "%s:%d" % (bind, self.server.server_address[1])
        self.port = self.server.server_address[1]

    def start(self):
        threading.Thread(target=self.server.serve_forever, name="dashboard", daemon=True).start()
        log.info("dashboard on http://%s  (%s)", self.address, "password protected" if self.password else "no password, local only")

    def stop(self):
        self.server.shutdown()

    def current(self, which):
        section = self.agent.cfg[SECTIONS[which]] if self.agent.cfg.has_section(SECTIONS[which]) else {}
        tls = str(section.get("tls", "no")).lower() in ("yes", "true", "1", "on")
        return dict(host=section.get("host", ""), port=section.get("port", "8883" if tls else "1883"), tls=tls,
                    tls_insecure=str(section.get("tls_insecure", "no")).lower() in ("yes", "true", "1", "on"),
                    username=section.get("username", ""), password=section.get("password", ""))

    def merged(self, which, body):
        """The form's values; an empty password field means: keep the stored password."""
        values = self.current(which)
        for key in ("host", "port", "username"):
            if key in body:
                values[key] = str(body[key]).strip()[:200]
        for key in ("tls", "tls_insecure"):
            if key in body:
                values[key] = "yes" if body[key] in (True, "yes", "true", "on", 1) else "no"
            else:
                values[key] = "yes" if values[key] else "no"
        if body.get("password"):
            values["password"] = str(body["password"])[:200]
        elif body.get("clear_password"):
            values["password"] = ""
        return values

    def state(self):
        agent = self.agent
        brokers = {}
        for which, client in (("remote", agent.mqtt), ("local", agent.local)):
            now = self.current(which)
            now["has_password"] = bool(now.pop("password"))
            now["connected"] = bool(client and client.connected.is_set())
            now["used"] = client is not None
            since = agent.link_since.get(which)
            now["for_s"] = int(clock.stopwatch() - since) if since is not None else None
            now["error"] = (client.last_error if client and not now["connected"] else "") or ""
            brokers[which] = now
        return dict(token=self.token, vessel=agent.vessel, version=__version__, now=int(time.time()),
                    status=agent.snapshot(), brokers=brokers, clients=agent.clients_list(),
                    clients_count=agent.clients_count, trace_seq=agent.trace.seq, streams=bool(self.streams_url))


NO_COLLECTOR = """<!doctype html><html><head><meta charset="utf-8"><title>SOLREX data streams</title>
<style>body{margin:0;background:#0b1420;color:#e6edf5;font:15px/1.5 -apple-system,"Segoe UI",Roboto,Arial,sans-serif;display:grid;place-items:center;height:100vh}
div{max-width:520px;padding:28px;border:1px solid #22344b;border-radius:14px;background:#121e2e}a{color:#4db3ff}p{color:#8fa3ba}</style></head><body><div>
<h2 style="margin-top:0">The collector does not answer</h2><p>The Data streams page belongs to the collector (service <code>solrex-collector</code>).
It is not installed or not running on this server.</p><a href="/">Back to the overview</a></div></body></html>"""


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SOLREX Link</title><link rel="icon" type="image/png" href="/mark.png">
<style>
:root{--bg:#0b1420;--panel:#121e2e;--line:#22344b;--text:#e6edf5;--dim:#8fa3ba;--accent:#4db3ff;--ok:#3ecf8e;--warn:#f5b942;--bad:#ff6b6b;--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
header{display:flex;align-items:center;gap:16px;padding:14px 22px;border-bottom:1px solid var(--line);position:sticky;top:0;background:var(--bg);z-index:5;flex-wrap:wrap}
h1{font-size:16px;margin:0;font-weight:650;letter-spacing:.02em}.logo{height:24px;display:block}.addr{font-family:var(--mono);color:var(--text);font-size:12.5px;padding:3px 10px}h1 span{color:var(--dim);font-weight:400}
nav{display:flex;gap:4px;margin-left:auto}nav button{background:none;border:1px solid transparent;color:var(--dim);padding:7px 14px;border-radius:8px;font:inherit;cursor:pointer}
nav button.on{color:var(--text);background:var(--panel);border-color:var(--line)}nav a{color:var(--dim);padding:7px 14px;border-radius:8px;text-decoration:none;border:1px solid transparent}
main{padding:20px 22px;max-width:1280px;margin:0 auto}section{display:none}section.on{display:block}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:14px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px 18px}
.card h2{font-size:11.5px;text-transform:uppercase;letter-spacing:.09em;color:var(--dim);margin:0 0 10px;font-weight:600}
.big{font-size:20px;font-weight:650;display:flex;align-items:center;gap:9px}.sub{color:var(--dim);font-size:13px;margin-top:4px;word-break:break-word}
.dot{width:10px;height:10px;border-radius:50%;background:var(--dim);flex:none}.dot.ok{background:var(--ok)}.dot.bad{background:var(--bad)}.dot.warn{background:var(--warn)}
table{width:100%;border-collapse:collapse}th{font-size:11.5px;text-transform:uppercase;letter-spacing:.07em;color:var(--dim);text-align:left;font-weight:600;padding:7px 10px;border-bottom:1px solid var(--line)}
td{padding:7px 10px;border-bottom:1px solid #1a2a3d;vertical-align:top}td.t{font-family:var(--mono);font-size:12.5px;white-space:nowrap;color:var(--dim)}
.tag{display:inline-block;font-size:11.5px;padding:1px 8px;border-radius:20px;border:1px solid var(--line);color:var(--dim);white-space:nowrap}
.k-ssh{color:#c9a6ff;border-color:#4b3b73}.k-client{color:#7fd6c2;border-color:#2c5a51}.k-broker{color:var(--accent);border-color:#24507a}.k-watchdog{color:var(--warn);border-color:#6b5520}
.k-action{color:#ffa36b;border-color:#70452a}.k-note{color:#fff;border-color:#55677f}.k-settings{color:#f08fc0;border-color:#6d3553}.k-grant{color:var(--ok);border-color:#22624a}
.bad{color:var(--bad)}.ok{color:var(--ok)}.warn{color:var(--warn)}
.bar{height:6px;background:#1c2c41;border-radius:4px;overflow:hidden;margin-top:6px}.bar i{display:block;height:100%;background:var(--accent)}
label{display:block;font-size:12px;color:var(--dim);margin:12px 0 4px}input[type=text],input[type=password],input[type=number],input[type=search]{width:100%;background:#0d1826;border:1px solid var(--line);color:var(--text);border-radius:8px;padding:9px 11px;font:inherit}
input:focus{outline:2px solid var(--accent);outline-offset:-1px}.row{display:flex;gap:12px}.row>div{flex:1}.check{display:flex;align-items:center;gap:8px;margin-top:12px;color:var(--text);font-size:13.5px}
button.b{background:#1b2c42;border:1px solid var(--line);color:var(--text);padding:9px 16px;border-radius:8px;font:inherit;cursor:pointer}button.b.p{background:var(--accent);border-color:var(--accent);color:#04121f;font-weight:600}button.b:disabled{opacity:.5;cursor:wait}
.msg{margin-top:12px;font-size:13.5px;min-height:20px}.tools{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:12px}.chips{display:flex;gap:6px;flex-wrap:wrap}
.chip{cursor:pointer;user-select:none}.chip.off{opacity:.35}.wrap{overflow-x:auto}.note{color:var(--dim);font-size:12.5px;margin-top:10px}
</style></head><body>
<header><img src="/logo.png" alt="SOLREX" class="logo"><h1>Link <span id="vessel"></span></h1><span class="tag" id="ver"></span><span class="sub" id="clock" style="margin:0"></span>
<nav><button data-tab="overview" class="on">Overview</button><button data-tab="mqtt">MQTT settings</button><button data-tab="trace">Trace</button><span id="streamstab"><a href="/streams/#streams">Data streams</a><a href="/streams/#ids">Data IDs</a><a href="/streams/#broker">Broker</a><a href="/streams/#users">Users</a></span></nav><span class="tag addr" id="addr" title="Address of this server and port of the platform"></span></header>
<main>
<section id="overview" class="on">
 <div class="grid" id="cards"></div>
 <div class="card" style="margin-top:14px"><h2>Watched services</h2><div class="wrap"><table id="services"></table></div></div>
 <div class="card" style="margin-top:14px"><h2>Clients of the on-board broker <span id="ccount"></span></h2><div class="wrap"><table id="clients"></table></div>
  <div class="note">Seen since the Link started. Read from the broker's own log.</div></div>
</section>
<section id="mqtt"><div class="grid" id="forms"></div>
 <div class="note">Save tests the connection first and only writes settings that work. The Link then restarts with them; a running SSH session drops once. A password field left empty keeps the stored password.</div></section>
<section id="trace">
 <div class="tools"><input type="search" id="q" placeholder="Search the trace" style="max-width:260px"><div class="chips" id="chips"></div>
  <span style="flex:1"></span><a class="b" id="csv" href="/api/trace.csv" style="text-decoration:none"><button class="b">Download CSV</button></a></div>
 <div class="card" style="margin-bottom:12px"><div class="row" style="align-items:flex-end"><div style="flex:0 0 180px"><label style="margin-top:0">Name</label><input type="text" id="nby" placeholder="Who is writing"></div>
  <div><label style="margin-top:0">Commissioning note</label><input type="text" id="ntext" placeholder="e.g. GPS 1 connected to port 10111, checked against the bridge display"></div><button class="b p" id="nadd">Add note</button></div></div>
 <div class="card"><div class="wrap"><table><thead><tr><th>#</th><th>Time (UTC, vessel clock)</th><th>Kind</th><th>Event</th><th>Who</th><th>Detail</th></tr></thead><tbody id="rows"></tbody></table></div><div class="note" id="tcount"></div></div>
</section>
</main>
<script>
const $=s=>document.querySelector(s),esc=s=>String(s??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
let token="",trace=[],seq=0,off=new Set(),formsDone=false;
const KINDS=["link","broker","client","ssh","action","watchdog","grant","settings","dashboard","note"];
document.querySelectorAll("nav button").forEach(b=>b.onclick=()=>{document.querySelectorAll("nav button,section").forEach(e=>e.classList.remove("on"));b.classList.add("on");$("#"+b.dataset.tab).classList.add("on");history.replaceState(null,"","#"+b.dataset.tab)});
{const h=document.querySelector(`nav button[data-tab="${location.hash.slice(1)}"]`);if(h)h.click()}
const span=s=>{s=Math.max(0,Math.floor(s));const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);return d?`${d}d ${h}h`:h?`${h}h ${m}m`:m?`${m}m`:`${s}s`};
const size=n=>{const u=["B","KB","MB","GB","TB"];let i=0;while(n>=1024&&i<4){n/=1024;i++}return n.toFixed(i>1?1:0)+" "+u[i]};
const when=ts=>{const d=new Date(ts*1000),p=n=>String(n).padStart(2,"0");return `${d.getUTCFullYear()}-${p(d.getUTCMonth()+1)}-${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`};
const diff=g=>Math.abs(g)<5?"the same":(g>0?"+":"-")+span(Math.abs(g));
async function post(path,body){const r=await fetch(path,{method:"POST",headers:{"Content-Type":"application/json","X-Solrex-Token":token},body:JSON.stringify(body)});return r.json()}
function card(title,dot,big,sub,extra=""){return `<div class="card"><h2>${title}</h2><div class="big"><span class="dot ${dot}"></span>${big}</div><div class="sub">${sub}</div>${extra}</div>`}
function overview(s){const st=s.status,h=st.health||{},b=s.brokers,c=[];
 for(const [k,name] of [["remote","Remote broker"],["local","On-board broker"]]){const x=b[k];
  if(!x.used){c.push(card(name,"","Not used","No watchdog checks a topic"));continue}
  c.push(card(name,x.connected?"ok":"bad",x.connected?"Connected":"Not connected",`${esc(x.host)}:${esc(x.port)}${x.tls?" · TLS":""}${x.username?" · user "+esc(x.username):""}`+(x.connected&&x.for_s!=null?`<br>for ${span(x.for_s)}`:"")+(x.error?`<br><span class="bad">${esc(x.error)}</span>`:"")))}
 const ssh=st.ssh||{},n=(ssh.sessions||[]).length;
 c.push(card("Remote SSH",ssh.open?(n?"warn":"ok"):"",ssh.open?(n?`${n} session${n>1?"s":""} open`:"Access open"):"Closed on board",
  (ssh.open?(ssh.left_s!=null?`for another ${span(ssh.left_s)}, granted by ${esc(ssh.granted_by||"?")}`:"no grant required"):"open it with: sudo solrex-link-grant open")+(ssh.sessions||[]).map(x=>`<br>${esc(x.user)} for ${span(x.for_s)}`).join("")));
 c.push(card("Server","ok",esc(h.host||"?"),`up ${span(h.uptime_s||0)} · load ${(h.load||[]).map(x=>x.toFixed(2)).join(" ")} · ${h.cpus||"?"} cpu`+(h.temperature_c!=null?` · ${h.temperature_c} °C`:"")+`<br>Link ${esc(s.version)}, running ${span(st.running_s)}`));
 const gap=Math.round(s.now-Date.now()/1000),ref=st.clock_reference,far=Math.abs(gap)>120;
 c.push(card("Vessel clock",far?"warn":"ok",esc((st.utc||"").replace("T"," ").replace("Z",""))+" UTC",
  (far?`${span(Math.abs(gap))} ${gap>0?"ahead of":"behind"} this browser's clock`:"same as this browser's clock")+
  (ref?`<br>${esc(diff(ref.difference_s))} against ${esc(ref.by)}'s computer (${span(ref.ago_s)} ago)`:"")+
  "<br>Nothing depends on it: time limits run on a stopwatch."));
 if(h.cpu_percent!=null)c.push(card("CPU",h.cpu_percent>90?"warn":"ok",h.cpu_percent.toFixed(0)+" %","",`<div class="bar"><i style="width:${h.cpu_percent}%"></i></div>`));
 if(h.memory_used_percent!=null)c.push(card("Memory",h.memory_used_percent>90?"warn":"ok",h.memory_used_percent.toFixed(0)+" %","of "+size(h.memory_total||0),`<div class="bar"><i style="width:${h.memory_used_percent}%"></i></div>`));
 for(const [p,d] of Object.entries(h.disks||{}))c.push(card("Disk "+esc(p),d.used_percent>90?"bad":d.used_percent>80?"warn":"ok",d.used_percent.toFixed(0)+" %","of "+size(d.total),`<div class="bar"><i style="width:${d.used_percent}%"></i></div>`));
 $("#cards").innerHTML=c.join("");
 const sv=Object.entries(st.services||{});
 $("#services").innerHTML=sv.length?"<tr><th>Service</th><th>State</th><th>Unit</th><th>Group</th><th>Restarts</th><th>Problem</th></tr>"+sv.map(([n,x])=>`<tr><td>${esc(n)}</td><td class="${x.state=="ok"?"ok":x.state=="starting"||x.state=="restarting"?"warn":"bad"}">${esc(x.state)}</td><td>${esc(x.unit||"")}</td><td>${esc(x.group||"")}</td><td>${x.restarts||0}</td><td>${esc((x.problems||[]).join("; "))}</td></tr>`).join(""):"<tr><td class='sub'>No [watch:...] sections in the configuration.</td></tr>";
 $("#ccount").textContent=s.clients_count!=null?`· ${s.clients_count} connected now (broker count)`:"";
 $("#clients").innerHTML=s.clients.length?"<tr><th>Client</th><th>State</th><th>Address</th><th>User</th><th>Since</th><th>Connects</th></tr>"+s.clients.map(x=>`<tr><td>${esc(x.id)}</td><td class="${x.connected?"ok":"sub"}">${x.connected?"connected":"gone"+(x.reason?" ("+esc(x.reason)+")":"")}</td><td>${esc(x.address||"")}</td><td>${esc(x.user||"")}</td><td class="t">${span(x.ago_s)} ago</td><td>${x.count}</td></tr>`).join(""):"<tr><td class='sub'>Nothing seen yet. The broker must publish its log (Server/tools/setup-broker.sh sets this).</td></tr>"}
function forms(s){if(formsDone)return;formsDone=true;
 $("#forms").innerHTML=[["remote","Remote broker (shore)","The Link connects out to it. Remote SSH, status and remote restart go through it."],["local","On-board broker","This server. Read only, for the watchdog topic checks and the client list."]].map(([k,t,d])=>{const x=s.brokers[k];return `<div class="card" data-k="${k}"><h2>${t}</h2><div class="sub">${d}</div>
  <div class="row"><div style="flex:3"><label>Host</label><input type="text" name="host" value="${esc(x.host)}"></div><div><label>Port</label><input type="number" name="port" value="${esc(x.port)}"></div></div>
  <div class="row"><div><label>User</label><input type="text" name="username" value="${esc(x.username)}" autocomplete="off"></div><div><label>Password</label><input type="password" name="password" placeholder="${x.has_password?"stored – leave empty to keep":"none"}" autocomplete="new-password"></div></div>
  <label class="check"><input type="checkbox" name="tls" ${x.tls?"checked":""}> TLS (encrypted)</label>
  <label class="check"><input type="checkbox" name="tls_insecure" ${x.tls_insecure?"checked":""}> Accept a certificate that cannot be verified</label>
  <div style="margin-top:16px;display:flex;gap:10px"><button class="b" data-a="test">Test connection</button><button class="b p" data-a="save">Save and restart the Link</button></div><div class="msg"></div></div>`}).join("");
 document.querySelectorAll("#forms button").forEach(b=>b.onclick=async()=>{const c=b.closest(".card"),m=c.querySelector(".msg"),v={which:c.dataset.k};
  c.querySelectorAll("input").forEach(i=>v[i.name]=i.type=="checkbox"?i.checked:i.value);
  c.querySelectorAll("button").forEach(x=>x.disabled=true);m.className="msg";m.textContent=b.dataset.a=="test"?"Testing…":"Testing, then saving…";
  try{const r=await post("/api/mqtt/"+b.dataset.a,v);m.className="msg "+(r.ok?"ok":"bad");m.textContent=r.text;if(r.ok&&b.dataset.a=="save")setTimeout(()=>location.reload(),9000)}catch(e){m.className="msg bad";m.textContent="No answer from the Link"}
  c.querySelectorAll("button").forEach(x=>x.disabled=false)})}
function drawTrace(){const q=$("#q").value.toLowerCase(),rows=trace.filter(e=>!off.has(e.kind)&&(!q||JSON.stringify(e).toLowerCase().includes(q))).slice(-800).reverse();
 $("#rows").innerHTML=rows.map(e=>`<tr><td class="t">${e.n??""}</td><td class="t">${esc((e.time||"").replace("T"," ").replace("Z",""))}</td><td><span class="tag k-${esc(e.kind)}">${esc(e.kind)}</span></td><td>${esc(e.event)}</td><td>${esc(e.who)}</td><td>${esc(e.detail)}</td></tr>`).join("");
 $("#tcount").textContent=`${rows.length} of ${trace.length} entries shown. The file on the server keeps everything. Times are UTC as this server's clock had them; # gives the true order.`}
$("#chips").innerHTML=KINDS.map(k=>`<span class="tag chip k-${k}" data-k="${k}">${k}</span>`).join("");
document.querySelectorAll(".chip").forEach(c=>c.onclick=()=>{off.has(c.dataset.k)?off.delete(c.dataset.k):off.add(c.dataset.k);c.classList.toggle("off");drawTrace()});
$("#q").oninput=drawTrace;
$("#nadd").onclick=async()=>{const t=$("#ntext").value.trim();if(!t)return;await post("/api/note",{text:t,by:$("#nby").value});$("#ntext").value="";tick()};
$("#ntext").onkeydown=e=>{if(e.key=="Enter")$("#nadd").click()};
async function tick(){try{const s=await(await fetch("/api/state")).json();token=s.token;$("#vessel").textContent="· "+s.vessel;$("#ver").textContent="version "+s.version;$("#clock").textContent="";$("#addr").textContent=((s.status.health||{}).ip||location.hostname)+" : "+(location.port||"80");overview(s);forms(s);$("#streamstab").style.display=s.streams?"contents":"none";
  if(s.trace_seq<seq){trace=[];seq=0}
  if(s.trace_seq>seq){const n=await(await fetch("/api/trace?since="+seq)).json();trace=trace.concat(n);if(n.length)seq=n[n.length-1].seq;drawTrace()}
 }catch(e){$("#clock").innerHTML='<span class="bad">no answer from the Link – it may be restarting</span>'}}
tick();setInterval(tick,3000);
</script></body></html>
"""
