"""The collector's page: Data streams.

Lists every stream and broker, lets you add, change, switch off and remove them, and opens a
terminal per stream that shows its traffic live. Served by the collector itself.

By default it listens on 127.0.0.1 only and SOLREX Link's dashboard shows it under /streams/
(one address, one password). With a password in [web] it can also be reached directly.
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

from . import __version__
from .streams import Invalid

log = logging.getLogger("web")
ASSETS = {"/logo.png": "solrex-logo.png", "/mark.png": "solrex-mark.png"}


def primary_ip():
    """The address of this server on its network (no packet is sent: the system only picks the route)."""
    import socket as _socket
    for target in ("10.255.255.255", "192.168.255.255", "8.8.8.8"):
        probe = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
        try:
            probe.connect((target, 9))
            address = probe.getsockname()[0]
            if address and not address.startswith("127."):
                return address
        except OSError:
            pass
        finally:
            probe.close()
    return ""


class Web:
    def __init__(self, collector, section):
        self.collector = collector
        get = (lambda k, d: section.get(k, d)) if section is not None else (lambda k, d: d)
        self.password = str(get("password", "")).strip()
        bind = str(get("bind", "127.0.0.1")).strip()
        if not self.password and bind not in ("127.0.0.1", "localhost"):
            log.warning("[web] has no password: the page is only reachable on the server itself (127.0.0.1)")
            bind = "127.0.0.1"
        self.token = secrets.token_hex(16)
        web = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "SOLREXCollector/" + __version__

            def log_message(self, *_args):
                pass

            def _send(self, code, body, kind="application/json", extra=None):
                data = body if isinstance(body, bytes) else (json.dumps(body) if kind == "application/json" else body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", kind + ("; charset=utf-8" if "text" in kind or "json" in kind else ""))
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store" if kind != "image/png" else "max-age=86400")
                for name, value in (extra or {}).items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(data)

            def _allowed(self):
                if not web.password:
                    return True
                header = self.headers.get("Authorization", "")
                if header.startswith("Basic "):
                    try:
                        given = base64.b64decode(header[6:]).decode("utf-8").partition(":")[2]
                    except (ValueError, UnicodeDecodeError):
                        given = ""
                    if hmac.compare_digest(given.encode(), web.password.encode()):
                        return True
                    time.sleep(1)
                self._send(401, "password needed", "text/plain", {"WWW-Authenticate": 'Basic realm="SOLREX collector"'})
                return False

            def do_GET(self):
                if not self._allowed():
                    return
                url = urlparse(self.path)
                if url.path == "/":
                    self._send(200, PAGE, "text/html")
                elif url.path in ASSETS:
                    try:
                        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", ASSETS[url.path]), "rb") as handle:
                            self._send(200, handle.read(), "image/png")
                    except OSError:
                        self._send(404, "not found", "text/plain")
                elif url.path == "/api/state":
                    self._send(200, web.state())
                elif url.path == "/api/traffic":
                    query = parse_qs(url.query)
                    stream = web.collector.streams.streams.get(query.get("id", [""])[0])
                    try:
                        since = int(query.get("since", ["0"])[0])
                    except ValueError:
                        since = 0
                    self._send(200, stream.traffic.since(since) if stream else [])
                elif url.path == "/api/clients":
                    self._send(200, web.collector.clients.summary())
                elif url.path == "/api/suggestions":
                    self._send(200, web.collector.streams.suggestions())
                elif url.path == "/api/signals":
                    self._send(200, web.collector.streams.signals(parse_qs(url.query).get("id", [""])[0]))
                else:
                    self._send(404, "not found", "text/plain")

            def do_POST(self):
                if not self._allowed():
                    return
                if not hmac.compare_digest(self.headers.get("X-Solrex-Token", ""), web.token):
                    return self._send(403, {"ok": False, "text": "reload the page and try again"})
                try:
                    length = min(int(self.headers.get("Content-Length", "0")), 200000)
                    body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
                    if not isinstance(body, dict):
                        raise ValueError
                except (ValueError, UnicodeDecodeError):
                    return self._send(400, {"ok": False, "text": "request not readable"})
                manager = web.collector.streams
                try:
                    if self.path == "/api/stream":
                        return self._send(200, {"ok": True, "id": manager.put_stream(body)})
                    if self.path == "/api/stream/delete":
                        manager.delete_stream(str(body.get("id", "")))
                    elif self.path == "/api/stream/enable":
                        manager.enable_stream(str(body.get("id", "")), bool(body.get("enabled")))
                    elif self.path == "/api/broker":
                        return self._send(200, {"ok": True, "id": manager.put_broker(body)})
                    elif self.path == "/api/broker/delete":
                        manager.delete_broker(str(body.get("id", "")))
                    elif self.path == "/api/login":
                        return self._send(200, {"ok": True, "id": web.collector.broker_admin.put(body)})
                    elif self.path == "/api/login/delete":
                        web.collector.broker_admin.delete(str(body.get("name", "")))
                    elif self.path == "/api/user":
                        return self._send(200, {"ok": True, "id": web.collector.users.put_user(body)})
                    elif self.path in ("/api/user/reset", "/api/user/link"):
                        token = web.collector.users.link(str(body.get("id", "")), reset=self.path.endswith("reset"))
                        return self._send(200, {"ok": True, "link": web.user_link() + "p/" + token})
                    elif self.path == "/api/user/password":
                        web.collector.users.set_manual(str(body.get("id", "")), body.get("password"), body.get("admin_name"), body.get("admin_password"))
                    elif self.path == "/api/users/manual":
                        web.collector.users.set_switch(bool(body.get("on")))
                    elif self.path == "/api/user/delete":
                        web.collector.users.delete_user(str(body.get("id", "")))
                    elif self.path == "/api/level":
                        return self._send(200, {"ok": True, "id": web.collector.users.put_level(body)})
                    elif self.path == "/api/level/delete":
                        web.collector.users.delete_level(body.get("number"))
                    elif self.path == "/api/client/forget":
                        if not web.collector.clients.forget(str(body.get("id", ""))):
                            raise Invalid("this client is not in the list")
                    elif self.path == "/api/data":
                        return self._send(200, {"ok": True, "id": manager.put_data(body)})
                    elif self.path == "/api/data/delete":
                        manager.delete_data(str(body.get("id", "")))
                    else:
                        return self._send(404, {"ok": False, "text": "not found"})
                    return self._send(200, {"ok": True})
                except Invalid as error:
                    return self._send(200, {"ok": False, "text": str(error)})
                except OSError as error:
                    return self._send(200, {"ok": False, "text": "cannot save: %s" % error})

        self.server = ThreadingHTTPServer((bind, int(get("port", "8788"))), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.address = "%s:%d" % (bind, self.port)

    def start(self):
        threading.Thread(target=self.server.serve_forever, name="web", daemon=True).start()
        log.info("data streams page on http://%s", self.address)

    def user_link(self):
        """Address of the password page as the people on board reach it: this server on the vessel's network."""
        page = self.collector.userweb
        return "http://%s:%d/" % (primary_ip() or "this-server", page.port) if page else ""

    def state(self):
        c = self.collector
        out = c.streams.summary()
        out.update(onboard=c.broker_admin.summary(), vop=dict(c.users.summary(), page=self.user_link()), ip=primary_ip(), token=self.token, vessel=c.key, version=__version__, utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   running_s=int(time.monotonic() - c.streams.started))
        return out


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SOLREX data streams</title><link rel="icon" type="image/png" href="mark.png">
<style>
:root{--bg:#0b1420;--panel:#121e2e;--line:#22344b;--text:#e6edf5;--dim:#8fa3ba;--accent:#4db3ff;--ok:#3ecf8e;--warn:#f5b942;--bad:#ff6b6b;--mono:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
header{display:flex;align-items:center;gap:16px;padding:14px 22px;border-bottom:1px solid var(--line);position:sticky;top:0;background:var(--bg);z-index:5;flex-wrap:wrap}
.logo{height:24px;display:block}.addr{font-family:var(--mono);text-transform:none;color:var(--text);font-size:12.5px;padding:3px 10px}h1{font-size:16px;margin:0;font-weight:650}h1 span{color:var(--dim);font-weight:400}
nav{display:flex;gap:4px;margin-left:auto}nav:empty{display:none}nav:empty+.addr{margin-left:auto}nav a{color:var(--dim);padding:7px 14px;border-radius:8px;text-decoration:none;border:1px solid transparent}nav a.on{color:var(--text);background:var(--panel);border-color:var(--line)}
main{padding:20px 22px;max-width:1280px;margin:0 auto}h2{font-size:11.5px;text-transform:uppercase;letter-spacing:.09em;color:var(--dim);margin:22px 0 10px;font-weight:600;display:flex;align-items:center;gap:12px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:14px 18px;margin-bottom:10px}
.row{display:flex;align-items:center;gap:14px;flex-wrap:wrap}.name{font-size:16px;font-weight:650}.sub{color:var(--dim);font-size:13px;word-break:break-word}
.dot{width:10px;height:10px;border-radius:50%;background:var(--dim);flex:none}.dot.ok{background:var(--ok)}.dot.bad{background:var(--bad)}.dot.warn{background:var(--warn)}
.tag{display:inline-block;font-size:11.5px;padding:1px 9px;border-radius:20px;border:1px solid var(--line);color:var(--dim);white-space:nowrap;text-transform:uppercase;letter-spacing:.05em}
.t-nmea{color:#7fd6c2;border-color:#2c5a51}.t-modbus{color:#ffa36b;border-color:#70452a}.t-mqtt{color:#c9a6ff;border-color:#4b3b73}
.nums{display:flex;gap:18px;margin-left:auto;font-size:13px;color:var(--dim)}.nums b{color:var(--text);font-weight:600;font-family:var(--mono)}
button,.b{background:#1b2c42;border:1px solid var(--line);color:var(--text);padding:7px 13px;border-radius:8px;font:inherit;cursor:pointer}button.p{background:var(--accent);border-color:var(--accent);color:#04121f;font-weight:600}
button.s{padding:5px 10px;font-size:13px}button.on{border-color:var(--accent);color:var(--accent)}button.d{color:var(--bad)}button:disabled{opacity:.5}
.term{margin-top:12px;border:1px solid var(--line);border-radius:10px;overflow:hidden;background:#060b12}
.bar{display:flex;gap:8px;align-items:center;padding:7px 10px;background:#0d1826;border-bottom:1px solid var(--line);flex-wrap:wrap}.bar input:not([type=checkbox]){background:#060b12;border:1px solid var(--line);color:var(--text);border-radius:6px;padding:5px 9px;font:inherit;width:210px}
.out{height:300px;overflow:auto;font:12.5px/1.5 var(--mono);padding:8px 10px;white-space:pre-wrap;word-break:break-all}
.out div{display:flex;gap:10px}.out .n{color:#4a5d75;flex:none;width:52px;text-align:right}.out .t{color:#5d7390;flex:none}.out .d{flex:none;width:18px;text-align:center}
.rx .d{color:var(--ok)}.tx .d{color:var(--accent)}.err{color:var(--bad)}.info{color:var(--warn)}.out .x{flex:1}
dialog{background:var(--panel);color:var(--text);border:1px solid var(--line);border-radius:14px;padding:22px;width:min(620px,94vw)}dialog::backdrop{background:rgba(3,8,14,.7)}
dialog h3{margin:0 0 4px;font-size:17px}label{display:block;font-size:12px;color:var(--dim);margin:12px 0 4px}
input[type=text],input[type=password],input[type=number],select,textarea{width:100%;background:#0d1826;border:1px solid var(--line);color:var(--text);border-radius:8px;padding:9px 11px;font:inherit}
textarea{font:12.5px/1.5 var(--mono);min-height:130px;resize:vertical}.two{display:flex;gap:12px}.two>div{flex:1}.check{display:flex;align-items:center;gap:8px;margin-top:12px;color:var(--text);font-size:13.5px}
table{width:100%;border-collapse:collapse;font-size:13.5px}th{font-size:11.5px;text-transform:uppercase;letter-spacing:.07em;color:var(--dim);text-align:left;font-weight:600;padding:6px 10px;border-bottom:1px solid var(--line)}
td{padding:6px 10px;border-bottom:1px solid #1a2a3d;vertical-align:middle}td.k,td.v{font-family:var(--mono);font-size:12.5px}td.v{color:var(--ok)}.idt{font-family:var(--mono);font-size:12.5px;color:var(--accent)}
.sig{margin-top:12px;border:1px solid var(--line);border-radius:10px;overflow:hidden}.sig .head{padding:8px 12px;background:#0d1826;border-bottom:1px solid var(--line);display:flex;gap:10px;align-items:center}.sig .body{max-height:320px;overflow:auto}
.msg{min-height:20px;margin-top:10px;font-size:13.5px;color:var(--bad)}.hint{color:var(--dim);font-size:12.5px;margin-top:5px}.empty{color:var(--dim);padding:6px 0}.view{display:none}.view.on{display:block}
.tabs{display:flex;gap:4px;margin:14px 0 10px;border-bottom:1px solid var(--line)}.tabs a{color:var(--dim);padding:8px 16px;text-decoration:none;border-bottom:2px solid transparent;margin-bottom:-1px}.tabs a.on{color:var(--text);border-bottom-color:var(--accent)}.tabs a b{font-family:var(--mono);font-weight:600;color:var(--dim);margin-left:6px}
.sv{display:none}.sv.on{display:block}.cn{font-family:var(--mono);font-size:13px;font-weight:600;white-space:nowrap}#clients .idt{white-space:nowrap}.lv-ok{color:var(--ok)}.lv-warn{color:var(--warn)}.lv-bad{color:var(--bad)}tr.hist td{background:#0d1826;padding:8px 14px 10px 34px}.ev{font:12.5px/1.6 var(--mono);display:flex;gap:12px}.ev .t{color:#5d7390;flex:none}
</style></head><body>
<header><img src="logo.png" alt="SOLREX" class="logo"><h1><span id="title" style="color:var(--text);font-weight:650">Data streams</span> <span id="vessel"></span></h1><span class="tag" id="ver" style="text-transform:none"></span><span class="sub" id="clock"></span>
<nav id="nav"></nav><span class="tag addr" id="addr" title="Address of this server and port of the platform"></span></header>
<main>
<div class="view" id="view-streams">
<h2>Streams <span style="flex:1"></span><button class="s" data-add="nmea">+ NMEA</button><button class="s" data-add="modbus">+ Modbus</button><button class="s" data-add="mqtt">+ MQTT</button></h2>
<div id="streams"></div>
<h2>Brokers for MQTT streams <span style="flex:1"></span><button class="s" id="addbroker">+ Broker</button></h2>
<div id="brokers"></div>
<div class="hint">A broker is defined once and shared: each MQTT stream takes its own topics from it. The collector only reads from streams: Modbus is polled with read functions only, MQTT is subscribed only.</div>
</div>
<div class="view" id="view-ids">
<h2>Data IDs <span style="flex:1"></span><button class="s" id="adddata">+ Data ID</button></h2>
<div class="card" style="padding:6px 8px"><div id="data"></div></div>
<div class="hint">A data ID pairs one piece of data of one stream with a name of your own. Each ID is published on the on-board broker under <span class="idt" id="dataprefix"></span> and is the handle for routing later.</div>
<h2>Found in the streams, no ID yet <span style="flex:1"></span><button class="s" id="giveall" style="display:none"></button></h2>
<div class="card" style="padding:6px 8px"><div id="sugg"></div></div>
<div class="hint">The collector reads every message of every stream and lists the data it finds. Give an ID to the ones you need; the rest can stay without.</div>
</div>
<div class="view" id="view-broker">
<h2>On-board broker (this server)</h2>
<div class="card"><div class="row"><span class="dot" id="obdot"></span><span class="name">Mosquitto</span><span class="sub" id="obinfo"></span><span class="nums" id="obnums"></span></div></div>
<div class="tabs"><a href="#broker" data-sv="broker-logins">Logins</a><a href="#broker-clients" data-sv="broker-clients">Clients<b id="clcount"></b></a></div>
<div class="sv" id="sv-broker-logins">
<h2 style="margin-top:14px">Logins <span style="flex:1"></span><button class="s" id="addlogin">+ Login</button></h2>
<div class="card"><div class="sub" id="obapply"></div><div id="logins" style="margin-top:6px"></div></div>
<div class="hint">The server's own MQTT broker: everything the collector gathers is published here, and the VOP stations read from it. A login lets one device or program connect; it can only publish to and read the topics you give it. Topics under <span class="idt" id="reserved"></span> belong to the server.</div>
</div>
<div class="sv" id="sv-broker-clients">
<h2 style="margin-top:14px">Clients <span class="sub" id="clsum" style="text-transform:none;letter-spacing:0"></span><span style="flex:1"></span><label class="check" style="margin:0;text-transform:none;letter-spacing:0"><input type="checkbox" id="clonly"> only clients with trouble</label></h2>
<div class="card" style="padding:6px 8px"><div id="clients"></div></div>
<div class="sub" id="clrefused" style="margin:8px 2px"></div>
<div class="hint">The name is the client ID each device or program gives itself when it connects. The list is read from the broker's own log, from the moment the collector runs: a client that was already connected shows up at its next connect or disconnect. "Lost" counts connections that ended without the client saying goodbye: silent past its keep-alive time, connection closed, network error, or pushed out by a second connection with the same name. Times are UTC.</div>
</div>
</div>
<div class="view" id="view-users">
<div class="tabs" style="margin-top:0"><a href="#users" data-sv="users-users">Users<b id="ucount"></b></a><a href="#users-levels" data-sv="users-levels">Levels<b id="lcount"></b></a></div>
<div class="sv" id="sv-users-users">
<h2 style="margin-top:14px">VOP users <span style="flex:1"></span><label class="check" style="margin:0;text-transform:none;letter-spacing:0;font-size:13px" title="When on, an Admin (level 2) or above may type a password for a user of the same or a lower level"><input type="checkbox" id="manual"> Manual passwords</label><button class="s" id="adduser">+ User</button></h2>
<div class="card" style="padding:6px 8px"><div id="users"></div></div>
<div class="hint">The people who use the VOP on this vessel. Each has a full name, a position and one level. The list is kept on this server and published for the VOP stations on <span class="idt" id="utopic"></span>.</div>
<div class="hint"><b style="color:var(--text)">Passwords.</b> Each user sets the password alone, on board only: the first time and after Reset password with a personal link that works once, later at <span class="idt" id="upage"></span> with the current password. The links do not work from outside the vessel's network. <span id="manualhint"></span></div>
</div>
<div class="sv" id="sv-users-levels">
<h2 style="margin-top:14px">Access levels <span style="flex:1"></span><button class="s" id="addlevel">+ Level</button></h2>
<div class="card" style="padding:6px 8px"><div id="levels"></div></div>
<div class="hint">The lower the number, the greater the access. Levels 0, 1 and 2 are fixed and cannot be changed. Your own levels take the numbers 3 to 99.</div>
</div>
</div>
</main>
<dialog id="dlg"><form method="dialog" id="form"></form></dialog>
<script>
const $=s=>document.querySelector(s),esc=s=>String(s??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
let token="",state=null,open={},built="",sig={};
const VIEWS={streams:"Data streams",ids:"Data IDs",broker:"Broker",users:"Users"},SUBS={broker:["logins","clients"],users:["users","levels"]};
$("#nav").innerHTML=(location.pathname.startsWith("/streams")?'<a href="/">Overview</a><a href="/#mqtt">MQTT settings</a><a href="/#trace">Trace</a>':"")+Object.entries(VIEWS).map(([k,t])=>`<a href="#${k}" data-v="${k}">${t}</a>`).join("");
function show(){const h=location.hash.slice(1),v=VIEWS[h.split("-")[0]]?h.split("-")[0]:"streams",sv=SUBS[v]?v+"-"+(SUBS[v].includes(h.split("-")[1])?h.split("-")[1]:SUBS[v][0]):"";
 document.querySelectorAll(".sv").forEach(e=>e.classList.toggle("on",e.id=="sv-"+sv));document.querySelectorAll(".tabs a").forEach(a=>a.classList.toggle("on",a.dataset.sv==sv));if(v=="broker")clients();document.querySelectorAll(".view").forEach(e=>e.classList.toggle("on",e.id=="view-"+v));
 document.querySelectorAll("#nav a[data-v]").forEach(a=>a.classList.toggle("on",a.dataset.v==v));$("#title").textContent=VIEWS[v];document.title="SOLREX "+VIEWS[v].toLowerCase();if(v=="ids")suggestions()}
window.addEventListener("hashchange",show);show();
const span=s=>{s=Math.max(0,Math.floor(s));const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);return d?`${d}d ${h}h`:h?`${h}h ${m}m`:m?`${m}m`:`${s}s`};
async function post(path,body){const r=await fetch(path,{method:"POST",headers:{"Content-Type":"application/json","X-Solrex-Token":token},body:JSON.stringify(body)});return r.json()}
const dot=s=>s.state=="connected"?"ok":s.state=="off"||s.state=="stopped"||(s.state=="waiting"&&s.age_s==null)?"":s.state=="error"?"bad":"warn";
function numbers(s){return `<span>in <b>${s.rx}</b></span>${s.type=="modbus"?`<span>out <b>${s.tx}</b></span>`:""}<span>errors <b>${s.errors}</b></span><span><b>${s.rate}</b>/s</span><span>last ${s.age_s==null?"<b>never</b>":"<b>"+(s.age_s<100?s.age_s.toFixed(1)+" s":span(s.age_s))+"</b> ago"}</span>`}
function draw(){const s=state,key=JSON.stringify(s.streams.map(x=>[x.id,x.name,x.type,x.fixed,x.enabled]))+JSON.stringify(s.brokers.map(b=>[b.id,b.name,b.fixed,b.target,b.streams]));
 if(key!=built){built=key;
  $("#streams").innerHTML=s.streams.length?s.streams.map(x=>`<div class="card" id="s-${esc(x.id)}"><div class="row"><span class="dot"></span><span class="name">${esc(x.name)}</span><span class="tag t-${x.type}">${x.type}</span>
   <span class="sub tg"></span><span class="nums"></span>
   <button class="s dat" data-id="${esc(x.id)}">Data</button><button class="s mon" data-id="${esc(x.id)}">Monitor</button>${x.fixed?'<span class="sub">vessel.ini</span>':`<button class="s en" data-id="${esc(x.id)}"></button><button class="s ed" data-id="${esc(x.id)}">Edit</button><button class="s d del" data-id="${esc(x.id)}">Remove</button>`}</div>
   <div class="sub st" style="margin-top:4px"></div><div class="sigbox"></div><div class="termbox"></div></div>`).join(""):'<div class="empty">No streams yet. Add one with the buttons above.</div>';
  $("#brokers").innerHTML=s.brokers.map(b=>`<div class="card" id="b-${esc(b.id)}"><div class="row"><span class="dot"></span><span class="name">${esc(b.name)}</span><span class="sub tg"></span>
   <span class="sub" style="margin-left:auto">${b.streams.length} stream${b.streams.length==1?"":"s"}</span>${b.fixed?'<span class="sub">vessel.ini</span>':`<button class="s bed" data-id="${esc(b.id)}">Edit</button><button class="s d bdel" data-id="${esc(b.id)}">Remove</button>`}</div><div class="sub st bad" style="margin-top:4px"></div></div>`).join("");
  document.querySelectorAll(".mon").forEach(b=>b.onclick=()=>toggle(b.dataset.id));
  document.querySelectorAll(".dat").forEach(b=>b.onclick=()=>{sig[b.dataset.id]?delete sig[b.dataset.id]:sig[b.dataset.id]=true;if(!sig[b.dataset.id])$("#s-"+CSS.escape(b.dataset.id)+" .sigbox").innerHTML="";draw();signals()});
  document.querySelectorAll(".ed").forEach(b=>b.onclick=()=>streamForm(state.streams.find(x=>x.id==b.dataset.id)));
  document.querySelectorAll(".del").forEach(b=>b.onclick=async()=>{if(confirm("Remove this stream?")){await post("api/stream/delete",{id:b.dataset.id});delete open[b.dataset.id];tick()}});
  document.querySelectorAll(".en").forEach(b=>b.onclick=async()=>{const x=state.streams.find(y=>y.id==b.dataset.id);await post("api/stream/enable",{id:x.id,enabled:!x.enabled});tick()});
  document.querySelectorAll(".bed").forEach(b=>b.onclick=()=>brokerForm(state.brokers.find(x=>x.id==b.dataset.id)));
  document.querySelectorAll(".bdel").forEach(b=>b.onclick=async()=>{const r=await post("api/broker/delete",{id:b.dataset.id});if(!r.ok)alert(r.text);tick()});
  for(const id in open)if(state.streams.find(x=>x.id==id))mount(id);else delete open[id];}
 for(const x of s.streams){const c=$("#s-"+CSS.escape(x.id));if(!c)continue;c.querySelector(".dot").className="dot "+dot(x);c.querySelector(".tg").textContent=x.target;c.querySelector(".nums").innerHTML=numbers(x);
  const st=c.querySelector(".st");st.textContent=x.state+(x.detail?" · "+x.detail:"");st.className="sub st"+(x.state=="error"?" err":"");const e=c.querySelector(".en");if(e)e.textContent=x.enabled?"Switch off":"Switch on";
  c.querySelector(".mon").classList.toggle("on",!!open[x.id]);const d=c.querySelector(".dat");d.classList.toggle("on",!!sig[x.id]);d.textContent=`Data ${x.signals}`+(x.ids?` · ${x.ids} ID${x.ids>1?"s":""}`:"")}
 drawData();drawOnboard();drawUsers();
 for(const b of s.brokers){const c=$("#b-"+CSS.escape(b.id));if(!c)continue;c.querySelector(".dot").className="dot "+(b.connected?"ok":"bad");c.querySelector(".tg").textContent=b.target+(b.settings.username?" · user "+b.settings.username:"");c.querySelector(".st").textContent=b.connected?"":(b.error||"not connected")}}
function drawOnboard(){const o=state.onboard,g=o.figures||{};$("#obdot").className="dot "+(o.connected?"ok":"bad");
 $("#obinfo").innerHTML=o.connected?`running · port ${o.port}${g.version?" · "+esc(g.version.replace("mosquitto version ","version ")):""}${g.uptime?" · up "+span(parseInt(g.uptime)):""}`:`<span class="err">not reachable${o.error?": "+esc(o.error):""}</span>`;
 $("#obnums").innerHTML=g.clients!=null?`<span>clients <b>${esc(g.clients)}</b></span><span>in <b>${Math.round(g.in_per_min||0)}</b>/min</span><span>out <b>${Math.round(g.out_per_min||0)}</b>/min</span><span>kept <b>${esc(g.retained??"–")}</b></span>`:"";
 const a=o.apply;$("#obapply").innerHTML=a.state=="waiting"?'<span class="info">Saved. Waiting for the server to apply it to the broker…</span>':a.state=="refused"?`<span class="err">The server did not apply the logins: ${esc(a.text)}</span>`:(o.logins.length?`Logins applied to the broker${a.utc?" at "+esc(a.utc.replace("T"," ").replace("Z"," UTC")):""}.`:"");
 $("#reserved").textContent=state.vessel+"/nav, /nmea, /modbus, /ext, /data, /vop, /collector";
 $("#logins").innerHTML="<table><tr><th>Login</th><th>May publish to</th><th>May read</th><th>Note</th><th></th></tr>"+o.system.map(l=>`<tr><td class="idt">${esc(l.name)}</td><td class="k">${l.name=="collector"?esc(state.vessel)+"/#":"–"}</td><td class="k">${l.name=="collector"?"#":esc(state.vessel)+"/#"}</td><td class="sub">${esc(l.note)}</td><td class="sub" style="text-align:right">system</td></tr>`).join("")+
  o.logins.map(l=>`<tr><td class="idt">${esc(l.name)}</td><td class="k">${l.publish.map(esc).join("<br>")||"–"}</td><td class="k">${l.read.map(esc).join("<br>")||"–"}</td><td class="sub">${esc(l.note)}</td><td style="text-align:right;white-space:nowrap"><button class="s" data-le="${esc(l.name)}">Edit</button> <button class="s d" data-ld="${esc(l.name)}">Remove</button></td></tr>`).join("")+"</table>";
 document.querySelectorAll("[data-le]").forEach(b=>b.onclick=()=>loginForm(state.onboard.logins.find(l=>l.name==b.dataset.le)));
 document.querySelectorAll("[data-ld]").forEach(b=>b.onclick=async()=>{if(confirm("Remove the login "+b.dataset.ld+"? The device will not be able to connect any more.")){await post("api/login/delete",{name:b.dataset.ld});tick()}})}
function loginForm(l){const v=l||{publish:[],read:[]};dialog(l?"Edit login":"New login for the on-board broker","For one device or program that connects to this server's broker.",
 f("Login name","name",v.name,"text",'placeholder="tank-system"')+f("Password","password","","password",`placeholder="${l?"stored – leave empty to keep":"8 characters or more"}" autocomplete="new-password"`)+
 `<label>May publish to, one topic per line</label><textarea name="publish" style="min-height:70px" placeholder="devices/tank-system/#">${esc(v.publish.join("\n"))}</textarea><label>May read, one topic per line (can be empty)</label><textarea name="read" style="min-height:50px">${esc(v.read.join("\n"))}</textarea>`+f("Note (optional)","note",v.note),
 x=>post("api/login",{...x,old_name:l?l.name:""}))}
$("#addlogin").onclick=()=>loginForm(null);
function drawUsers(){const u=state.vop.users,l=state.vop.levels;$("#ucount").textContent=u.length||"";$("#lcount").textContent=l.length;$("#utopic").textContent=state.vessel+"/vop/users";$("#upage").textContent=state.vop.page||"(password page not running)";if(document.activeElement!=$("#manual"))$("#manual").checked=state.vop.manual;
 $("#manualhint").textContent=state.vop.manual?"Manual passwords is on: an Admin (level 2) or above may also type a password for a user of the same or a lower level, after giving the Admin's own name and password.":"With Manual passwords on, an Admin (level 2) or above may also type a password for a user.";
 $("#users").innerHTML=u.length?"<table><tr><th>Full name</th><th>Position</th><th>Level</th><th>Password</th><th></th></tr>"+u.map(x=>`<tr><td style="font-weight:600">${esc(x.name)}</td><td>${esc(x.position)}</td><td><span class="idt">${x.level}</span> · ${esc(x.level_name)}</td>
  <td>${x.has_password?`<span class="lv-ok">set</span>${x.password_by?` <span class="sub">by ${esc(x.password_by)}</span>`:""}`:x.link_waiting?'<span class="lv-warn">link handed out, not used yet</span>':'<span class="sub">none yet</span>'}</td>
  <td style="text-align:right;white-space:nowrap">${x.has_password?`<button class="s" data-ur="${esc(x.id)}">Reset password</button>`:`<button class="s" data-ul="${esc(x.id)}">${x.link_waiting?"Show link":"Password link"}</button>`}${state.vop.manual?` <button class="s" data-um="${esc(x.id)}">Set password</button>`:""} <button class="s" data-ue="${esc(x.id)}">Edit</button> <button class="s d" data-ud="${esc(x.id)}">Remove</button></td></tr>`).join("")+"</table>":'<div class="empty" style="padding:8px 10px">No users yet. Add the first one with + User.</div>';
 $("#levels").innerHTML="<table><tr><th>Number</th><th>Name</th><th>Users</th><th></th></tr>"+l.map(x=>`<tr><td class="idt">${x.number}</td><td style="font-weight:600">${esc(x.name)}</td><td class="k">${x.users}</td><td style="text-align:right;white-space:nowrap">${x.fixed?'<span class="sub">fixed</span>':`<button class="s" data-ve="${x.number}">Edit</button> <button class="s d" data-vd="${x.number}">Remove</button>`}</td></tr>`).join("")+"</table>";
 document.querySelectorAll("[data-ur]").forEach(b=>b.onclick=()=>userLink(b.dataset.ur,true));document.querySelectorAll("[data-ul]").forEach(b=>b.onclick=()=>userLink(b.dataset.ul,false));
 document.querySelectorAll("[data-um]").forEach(b=>b.onclick=()=>manualForm(state.vop.users.find(x=>x.id==b.dataset.um)));
 document.querySelectorAll("[data-ue]").forEach(b=>b.onclick=()=>userForm(state.vop.users.find(x=>x.id==b.dataset.ue)));
 document.querySelectorAll("[data-ud]").forEach(b=>b.onclick=async()=>{const x=state.vop.users.find(y=>y.id==b.dataset.ud);if(confirm("Remove the user "+x.name+"?")){await post("api/user/delete",{id:x.id});tick()}});
 document.querySelectorAll("[data-ve]").forEach(b=>b.onclick=()=>levelForm(state.vop.levels.find(x=>x.number==b.dataset.ve)));
 document.querySelectorAll("[data-vd]").forEach(b=>b.onclick=async()=>{const r=await post("api/level/delete",{number:+b.dataset.vd});if(!r.ok)alert(r.text);tick()})}
function linkBox(x,link,reset){$("#form").innerHTML=`<h3>${reset?"Password reset":"Password link"} · ${esc(x.name)}</h3><div class="sub">${reset?"The old password is gone. ":""}Give this link to ${esc(x.name)}. It opens the page to set a password, works once, and only on board (vessel network).</div>
 <label>Personal link</label><input type="text" id="thelink" readonly value="${esc(link)}" style="font-family:var(--mono)"><div class="msg" style="color:var(--ok)"></div><div class="row" style="justify-content:flex-end;margin-top:6px"><button type="button" id="copy">Copy</button><button type="button" class="p" id="cancel">Close</button></div>`;
 $("#cancel").onclick=()=>$("#dlg").close();$("#copy").onclick=()=>{const i=$("#thelink");i.select();let ok=false;try{ok=document.execCommand("copy")}catch(e){}$("#form .msg").textContent=ok?"Copied":"Selected: press ⌘C / Ctrl+C"};$("#dlg").showModal();$("#thelink").select()}
async function userLink(id,reset){const x=state.vop.users.find(y=>y.id==id);if(reset&&!confirm("Reset the password of "+x.name+"? The current password stops working and a new personal link is made."))return;
 const r=await post(reset?"api/user/reset":"api/user/link",{id});if(r.ok){linkBox(x,r.link,reset);tick()}else alert(r.text)}
function manualForm(x){dialog("Set password · "+esc(x.name),"Manual passwords is on. Give your own VOP name and password (Admin, level 2, or above), then the new password for "+esc(x.name)+".",
 f("Your full name","admin_name","")+f("Your password","admin_password","","password",'autocomplete="off"')+f("New password for "+esc(x.name)+" (8 characters or more)","password","","password",'autocomplete="new-password"'),v=>post("api/user/password",{...v,id:x.id}))}
$("#manual").onchange=async e=>{await post("api/users/manual",{on:e.target.checked});tick()};
function userForm(u){const v=u||{};dialog(u?"Edit user":"New VOP user","A person who uses the VOP on this vessel.",f("Full name","name",v.name)+f("Position","position",v.position,"text",'placeholder="Chief Engineer"')+
 `<label>Level</label><select name="level">${u?"":'<option value="">choose…</option>'}${state.vop.levels.map(l=>`<option value="${l.number}" ${v.level===l.number?"selected":""}>${l.number} · ${esc(l.name)}</option>`).join("")}</select><div class="hint">The lower the number, the greater the access.</div>`,x=>post("api/user",{...x,id:u?u.id:""}))}
function levelForm(l){const v=l||{};dialog(l?"Edit level":"New level","The lower the number, the greater the access. 0, 1 and 2 are taken by the fixed levels.",`<div class="two">${f("Number (3 to 99)","number",v.number,"number",'min="3" max="99"')}<div style="flex:3">${f("Name","name",v.name,"text",'placeholder="Captain"')}</div></div>`,x=>post("api/level",{...x,old_number:l?l.number:""}))}
$("#adduser").onclick=()=>userForm(null);$("#addlevel").onclick=()=>levelForm(null);
let clopen={},cllist=null;const when=t=>t?t.replace("T"," ").replace("Z",""):"–";
async function clients(){if(!location.hash.startsWith("#broker"))return;let r;try{r=await(await fetch("api/clients")).json()}catch(e){return}cllist=r;drawClients()}
function drawClients(){const r=cllist;if(!r)return;const all=r.list,on=all.filter(c=>c.connected).length,trouble=all.filter(c=>c.level=="bad"||c.level=="warn"),list=$("#clonly").checked?trouble:all;
 $("#clcount").textContent=all.length?on+"/"+all.length:"";$("#clsum").textContent=all.length?`${on} connected of ${all.length} known${trouble.length?" · "+trouble.length+" with trouble":""}`:"";
 $("#clients").innerHTML=list.length?"<table><tr><th></th><th>Client name</th><th>Login</th><th>Address</th><th>State</th><th>First seen</th><th>Connections</th><th>Lost</th><th>Staying connected</th><th></th></tr>"+list.map(c=>{const e=c.ends||{};
  return `<tr><td style="width:14px;padding-right:0"><span class="dot ${c.connected?c.level||"ok":c.level}"></span></td><td class="cn">${esc(c.id)}</td><td class="idt">${esc(c.login||"–")}</td><td class="k">${esc(c.address||"–")}</td>
  <td>${c.connected?`connected${c.session_s!=null?" for "+span(c.session_s):""}`:c.unconfirmed?'<span class="sub">unknown</span>':`<span class="sub">offline since ${esc(when(c.last_end))}</span>`}</td>
  <td class="sub" style="white-space:nowrap">${esc(when(c.first_seen))}</td><td class="k">${c.connects}${c.connects_hour>1?` <span class="sub">(${c.connects_hour} in the last hour)</span>`:""}</td>
  <td class="k" title="silent ${e.timeout||0} · closed ${e.closed||0} · network ${e.socket||0} · pushed out ${e.takeover||0} · protocol ${e.error||0}">${c.lost}${c.lost_hour?` <span class="lv-${c.level}">(${c.lost_hour} in the last hour)</span>`:""}</td>
  <td class="${c.level?"lv-"+c.level:"sub"}">${esc(c.verdict)}</td><td style="text-align:right;white-space:nowrap"><button class="s ${clopen[c.id]?"on":""}" data-ch="${esc(c.id)}">History</button>${c.connected?"":` <button class="s d" data-cf="${esc(c.id)}">Forget</button>`}</td></tr>`+
  (clopen[c.id]?`<tr class="hist"><td colspan="10"><div class="sub" style="margin-bottom:6px">MQTT ${esc(c.protocol||"?")} · keep-alive ${c.keepalive?c.keepalive+" s":"off"} · last connect ${esc(when(c.last_connect))} · longest connection ${span(c.longest_s||0)}${c.shortest_s!=null?" · shortest "+span(c.shortest_s):""} · ended: goodbye ${e.clean||0}, silent ${e.timeout||0}, closed ${e.closed||0}, network ${e.socket||0}, pushed out ${e.takeover||0}, protocol ${e.error||0}</div>${c.events.map(v=>`<div class="ev"><span class="t">${esc(when(v.utc))}</span><span class="${v.kind=="connect"?"lv-ok":v.kind=="clean"?"sub":"lv-warn"}">${esc(v.text)}</span></div>`).join("")||'<div class="sub">nothing recorded yet</div>'}</td></tr>`:"")}).join("")+"</table>":`<div class="empty" style="padding:8px 10px">${all.length?"No client has trouble staying connected.":r.log_lines?"No client seen yet.":"No client seen yet. The broker has not sent a log line since the collector started: clients appear here when they connect."}</div>`;
 const x=r.refused||{};$("#clrefused").innerHTML=x.count?`<span class="lv-warn">Refused sign-ins (wrong login or password): ${x.count}</span> · last ${esc(when(x.utc))} UTC${x.address?" · probably from "+esc(x.address):""}`:"";
 document.querySelectorAll("[data-ch]").forEach(b=>b.onclick=()=>{clopen[b.dataset.ch]?delete clopen[b.dataset.ch]:clopen[b.dataset.ch]=true;drawClients()});
 document.querySelectorAll("[data-cf]").forEach(b=>b.onclick=async()=>{if(confirm("Forget the client "+b.dataset.cf+"? Its history is removed; it comes back as new when it connects again.")){await post("api/client/forget",{id:b.dataset.cf});clients()}})}
$("#clonly").onchange=drawClients;
const val=v=>v===null||v===undefined?"–":typeof v=="number"?(Number.isInteger(v)?v:+v.toFixed(5)):String(v);
function drawData(){const d=state.data||[];$("#dataprefix").textContent=state.vessel+"/data/…";
 $("#data").innerHTML=d.length?"<table><tr><th>ID</th><th>Name</th><th>From stream</th><th>Key in the stream</th><th>Value</th><th>Last</th><th></th></tr>"+d.map(p=>`<tr><td class="idt">${esc(p.id)}</td><td>${esc(p.name)}</td><td>${esc(p.stream_name??p.stream+" (missing)")}</td><td class="k">${esc(p.key)}</td><td class="v">${esc(val(p.value))} ${esc(p.unit)}</td><td class="sub">${p.age_s==null?"never":p.age_s<100?p.age_s.toFixed(1)+" s ago":span(p.age_s)+" ago"}</td><td style="text-align:right;white-space:nowrap"><button class="s" data-de="${esc(p.id)}">Edit</button> <button class="s d" data-dd="${esc(p.id)}">Remove</button></td></tr>`).join("")+"</table>":'<div class="empty" style="padding:8px 10px">No data IDs yet.</div>';
 document.querySelectorAll("[data-de]").forEach(b=>b.onclick=()=>dataForm(state.data.find(p=>p.id==b.dataset.de)));
 document.querySelectorAll("[data-dd]").forEach(b=>b.onclick=async()=>{if(confirm("Remove the data ID "+b.dataset.dd+"?")){await post("api/data/delete",{id:b.dataset.dd});tick();signals()}})}
async function signals(){for(const id in sig){const box=$("#s-"+CSS.escape(id)+" .sigbox");if(!box)continue;let list=[];try{list=await(await fetch("api/signals?id="+encodeURIComponent(id))).json()}catch(e){continue}
 const free=list.filter(x=>!x.ids.length);
 box.innerHTML=`<div class="sig"><div class="head"><span class="sub">Found in the messages of this stream: ${list.length}</span><span style="flex:1"></span>${free.length>1?`<button class="s" data-all="${esc(id)}">Give IDs to all ${free.length} without one</button>`:""}</div><div class="body">${list.length?"<table><tr><th>Key</th><th>Value now</th><th>Seen</th><th>Last</th><th>Data ID</th></tr>"+list.map((x,i)=>`<tr><td class="k">${esc(x.key)}</td><td class="v">${esc(val(x.value))}</td><td class="sub">${x.count}×</td><td class="sub">${x.age_s<100?x.age_s.toFixed(1)+" s":span(x.age_s)}</td><td>${x.ids.length?x.ids.map(i=>`<span class="idt">${esc(i)}</span>`).join(", "):`<button class="s" data-give="${i}">Give ID: ${esc(x.suggest)}</button>`}</td></tr>`).join("")+"</table>":'<div class="empty" style="padding:8px 12px">Nothing yet. Data appears here as soon as messages arrive.</div>'}</div></div>`;
 box.querySelectorAll("[data-give]").forEach(b=>b.onclick=()=>{const x=list[+b.dataset.give];dataForm(null,{id:x.suggest,stream:id,key:x.key})});
 const all=box.querySelector("[data-all]");if(all)all.onclick=async()=>{all.disabled=true;for(const x of free){await post("api/data",{id:x.suggest,stream:id,key:x.key,name:""})}tick();signals()}}}
async function suggestions(){if(!state||!$("#view-ids").classList.contains("on"))return;let list=[];try{list=await(await fetch("api/suggestions")).json()}catch(e){return}
 const all=$("#giveall");all.style.display=list.length>1?"":"none";all.textContent=`Give IDs to all ${list.length}`;
 all.onclick=async()=>{all.disabled=true;for(const x of list){await post("api/data",{id:x.suggest,stream:x.stream,key:x.key,name:""})}all.disabled=false;tick();suggestions()};
 $("#sugg").innerHTML=list.length?"<table><tr><th>Stream</th><th>Key in the stream</th><th>Value now</th><th>Last</th><th></th></tr>"+list.map((x,i)=>`<tr><td>${esc(x.stream_name)} <span class="tag t-${x.type}">${x.type}</span></td><td class="k">${esc(x.key)}</td><td class="v">${esc(val(x.value))}</td><td class="sub">${x.age_s<100?x.age_s.toFixed(1)+" s":span(x.age_s)}</td><td style="text-align:right"><button class="s" data-sg="${i}">Give ID: ${esc(x.suggest)}</button></td></tr>`).join("")+"</table>":'<div class="empty" style="padding:8px 10px">Nothing without an ID. New data appears here as soon as a stream receives it.</div>';
 document.querySelectorAll("[data-sg]").forEach(b=>b.onclick=()=>{const x=list[+b.dataset.sg];dataForm(null,{id:x.suggest,stream:x.stream,key:x.key})})}
function dataForm(p,pre){const v=p||pre||{};dialog(p?"Edit data ID":"New data ID","Pairs one piece of data of one stream with an ID.",
 f("ID","id",v.id,"text",'placeholder="nav.heading.true"')+f("Name (optional)","name",v.name)+`<label>From stream</label><select name="stream">${state.streams.map(x=>`<option value="${esc(x.id)}" ${v.stream==x.id?"selected":""}>${esc(x.name)} (${x.type})</option>`).join("")}</select>`+
 f("Key in the stream","key",v.key,"text",'placeholder="HEHDT:heading.true"')+`<div class="hint">Take it from the stream's Data list. * stands for any text, e.g. *HDT:heading.true for any talker.</div>`+f("Unit (optional)","unit",v.unit),
 async x=>{const r=await post("api/data",{...x,old_id:p?p.id:""});if(r.ok){signals();suggestions()}return r})}
$("#adddata").onclick=()=>dataForm(null,{});
function toggle(id){if(open[id]){delete open[id];$("#s-"+CSS.escape(id)+" .termbox").innerHTML=""}else{open[id]={since:0,paused:false,filter:"",lines:[]};mount(id)}draw()}
function mount(id){const box=$("#s-"+CSS.escape(id)+" .termbox"),o=open[id];
 box.innerHTML=`<div class="term"><div class="bar"><button class="s pz">${o.paused?"Resume":"Pause"}</button><button class="s cl">Clear</button><input placeholder="Show only lines with…" value="${esc(o.filter)}"><label class="check" style="margin:0"><input type="checkbox" class="hx" ${o.raw===false?"":"checked"}> raw data</label><span class="sub cnt" style="margin-left:auto"></span></div><div class="out"></div></div>`;
 box.querySelector(".pz").onclick=e=>{o.paused=!o.paused;e.target.textContent=o.paused?"Resume":"Pause"};
 box.querySelector(".cl").onclick=()=>{o.lines=[];paint(id,true)};
 box.querySelector("input").oninput=e=>{o.filter=e.target.value.toLowerCase();paint(id,true)};
 box.querySelector(".hx").onchange=e=>{o.raw=e.target.checked;paint(id,true)};paint(id,true)}
function lineHtml(l,o){let text=l.text;if(o.raw===false&&text.includes("   "))text=text.split("   ").slice(1).join("   ");
 return `<div class="${l.dir}"><span class="n">${l.n}</span><span class="t">${l.t.slice(11,23)}</span><span class="d">${l.dir=="rx"?"←":l.dir=="tx"?"→":l.dir=="err"?"!":"·"}</span><span class="x">${esc(text)}</span></div>`}
function paint(id,all,fresh){const box=$("#s-"+CSS.escape(id)+" .out");if(!box)return;const o=open[id],pass=l=>!o.filter||l.text.toLowerCase().includes(o.filter),stick=box.scrollTop+box.clientHeight>=box.scrollHeight-30;
 if(all)box.innerHTML=o.lines.filter(pass).map(l=>lineHtml(l,o)).join("");else if(fresh&&fresh.length){box.insertAdjacentHTML("beforeend",fresh.filter(pass).map(l=>lineHtml(l,o)).join(""));while(box.childElementCount>700)box.firstChild.remove()}
 if(stick||all)box.scrollTop=box.scrollHeight;$("#s-"+CSS.escape(id)+" .cnt").textContent=`${o.lines.length} lines kept · time is UTC`}
async function traffic(){for(const id in open){const o=open[id];if(o.paused)continue;try{const n=await(await fetch(`api/traffic?id=${encodeURIComponent(id)}&since=${o.since}`)).json();
  if(n.length){o.since=n[n.length-1].n;o.lines=o.lines.concat(n).slice(-700);paint(id,false,n)}}catch(e){}}}
const f=(l,n,v,t="text",extra="")=>`<div><label>${l}</label><input type="${t}" name="${n}" value="${esc(v??"")}" ${extra}></div>`;
function dialog(title,hint,body,save){$("#form").innerHTML=`<h3>${title}</h3><div class="sub">${hint}</div>${body}<div class="msg"></div><div class="row" style="justify-content:flex-end;margin-top:6px"><button type="button" id="cancel">Cancel</button><button type="button" class="p" id="save">Save</button></div>`;
 $("#cancel").onclick=()=>$("#dlg").close();$("#save").onclick=async()=>{const v={};$("#form").querySelectorAll("input,select,textarea").forEach(i=>v[i.name]=i.type=="checkbox"?i.checked:i.value);
  $("#save").disabled=true;try{const r=await save(v);if(r.ok){$("#dlg").close();built="";tick()}else $("#form .msg").textContent=r.text}catch(e){$("#form .msg").textContent="No answer from the collector"}$("#save").disabled=false};$("#dlg").showModal()}
function streamForm(x,type){type=x?x.type:type;const s=x?x.settings:{},id=x?x.id:"";let body=f("Name",`name`,x?x.name:"");
 if(type=="nmea"){const tr=s.transport||"udp";body+=`<label>Arrives by</label><select name="transport"><option value="udp" ${tr=="udp"?"selected":""}>UDP (listen on a port)</option><option value="tcp" ${tr=="tcp"?"selected":""}>TCP (connect to a device)</option><option value="serial" ${tr=="serial"?"selected":""}>Serial port</option></select>
  <div class="two">${f("Host (TCP)","host",s.host)}${f("Port (UDP, TCP)","port",s.port,"number")}</div><div class="two">${f("Serial device","device",s.device,"text",'placeholder="/dev/ttyUSB0"')}${f("Baud","baud",s.baud||4800,"number")}</div>
  <div class="two">${f("Used for","roles",s.roles,"text",'placeholder="position, motion, time, heading, wind"')}${f("Priority (1 = first)","priority",s.priority||10,"number")}</div>`}
 else if(type=="modbus"){const reg=(s.registers||[]).map(r=>[r.name,r.kind,r.address,r.type,r.scale,r.unit].join(", ").replace(/(, )+$/,"")).join("\n");
  body+=`<div class="two"><div style="flex:3">${f("Host","host",s.host)}</div>${f("Port","port",s.port||502,"number")}${f("Unit","unit",s.unit??1,"number")}</div>
  <div class="two">${f("Read every (seconds)","interval",s.interval||1,"number",'step="0.1"')}<div><label>32-bit word order</label><select name="word_order"><option value="big" ${s.word_order!="little"?"selected":""}>high word first</option><option value="little" ${s.word_order=="little"?"selected":""}>low word first</option></select></div></div>
  <label>What to read, one per line</label><textarea name="registers" placeholder="me1_rpm, holding, 100, u16, 0.1, rpm&#10;bilge_alarm, coil, 5&#10;fo_tank_level, input, 16, f32">${esc(reg)}</textarea>
  <div class="hint">name, kind (holding · input · coil · discrete), address, type (u16 · i16 · u32 · i32 · f32 · bit), scale, unit. Addresses start at 0.</div>`}
 else{body+=`<label>Broker</label><select name="broker">${state.brokers.map(b=>`<option value="${esc(b.id)}" ${s.broker==b.id?"selected":""}>${esc(b.name)} (${esc(b.target)})</option>`).join("")}</select>
  <label>Topics of this stream, one per line</label><textarea name="topics" placeholder="devices/tank-system/#&#10;devices/alarm/+/state">${esc((s.topics||[]).join("\n"))}</textarea>
  <label class="check"><input type="checkbox" name="republish" ${s.republish===false?"":"checked"}> Copy the messages to the on-board broker under ${esc(state.vessel)}/ext/&lt;stream&gt;/…</label>`}
 dialog((x?"Edit ":"New ")+type.toUpperCase()+" stream",type=="mqtt"?"Reads the topics below from a shared broker.":type=="modbus"?"Polls one Modbus TCP server. Reading only.":"NMEA 0183 sentences.",body,v=>post("api/stream",{...v,id,type}))}
function brokerForm(b){const s=b?b.settings:{};dialog(b?"Edit broker":"New broker","One connection, shared by all MQTT streams that use it.",
 f("Name","name",b?b.name:"")+`<div class="two"><div style="flex:3">${f("Host","host",s.host)}</div>${f("Port","port",s.port||1883,"number")}</div><div class="two">${f("User","username",s.username)}${f("Password","password","","password",`placeholder="${b&&b.has_password?"stored – leave empty to keep":"none"}" autocomplete="new-password"`)}</div>
 <label class="check"><input type="checkbox" name="tls" ${s.tls?"checked":""}> TLS (encrypted)</label><label class="check"><input type="checkbox" name="tls_insecure" ${s.tls_insecure?"checked":""}> Accept a certificate that cannot be verified</label>`,v=>post("api/broker",{...v,id:b?b.id:""}))}
document.querySelectorAll("[data-add]").forEach(b=>b.onclick=()=>streamForm(null,b.dataset.add));$("#addbroker").onclick=()=>brokerForm(null);
async function tick(){try{state=await(await fetch("api/state")).json();token=state.token;$("#vessel").textContent="· "+state.vessel;$("#ver").textContent="collector "+state.version;$("#clock").textContent=state.utc.replace("T"," ").replace("Z","")+" UTC";$("#addr").textContent=(state.ip||location.hostname)+" : "+(location.port||"80");draw()}
 catch(e){$("#clock").innerHTML='<span class="err">no answer from the collector</span>'}}
tick();setInterval(tick,2000);setInterval(traffic,700);setInterval(signals,2000);setInterval(suggestions,3000);setInterval(clients,3000);
</script></body></html>
"""
