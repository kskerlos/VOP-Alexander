"""The password page for the VOP's users. Works on board only.

A small page of its own, on its own port (8790), open to the vessel's network without the dashboard
password, and to nothing else: a request that does not come from a private address of the local
network is refused, and so is one that comes from the server itself (127.0.0.1), because that is how
remote access arrives (SOLREX Link, an SSH tunnel).

    /                  change my password (name, current password, new password)
    /p/<link>          set my password the first time, or after a reset: the personal link, good once
    /api/signin        for the VOP stations: name + password -> who this is and the level
"""
import ipaddress
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import __version__
from .streams import Invalid

log = logging.getLogger("userweb")
TRIES, LOCKED = 12, 60.0          # wrong attempts from one address, then a minute of silence


def on_board(address):
    try:
        ip = ipaddress.ip_address(address.split("%")[0])
    except ValueError:
        return False
    if ip.version == 6 and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return (ip.is_private or ip.is_link_local) and not ip.is_loopback


class UserWeb:
    def __init__(self, collector, section):
        self.collector = collector
        get = (lambda k, d: section.get(k, d)) if section is not None else (lambda k, d: d)
        self.failed = {}          # address -> (count, locked until)
        self.lock = threading.Lock()
        web = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "SOLREXUsers/" + __version__

            def log_message(self, *_args):
                pass

            def _send(self, code, body, kind="application/json"):
                data = body if isinstance(body, bytes) else (json.dumps(body) if kind == "application/json" else body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", kind + ("; charset=utf-8" if kind != "image/png" else ""))
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store" if kind != "image/png" else "max-age=86400")
                self.send_header("X-Frame-Options", "DENY")
                self.end_headers()
                self.wfile.write(data)

            def _local(self):
                if web.allowed(self.client_address[0]):
                    return True
                self._send(403, "This page works on board only, from the vessel's own network.", "text/plain")
                return False

            def do_GET(self):
                if not self._local():
                    return
                path = self.path.split("?")[0]
                if path == "/logo.png":
                    try:
                        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "solrex-logo.png"), "rb") as handle:
                            return self._send(200, handle.read(), "image/png")
                    except OSError:
                        return self._send(404, "not found", "text/plain")
                if path == "/" or path.startswith("/p/"):
                    return self._send(200, PAGE.replace("@VESSEL@", web.collector.key), "text/html")
                if path == "/api/link":
                    owner = web.collector.users.token_owner(self.path.partition("?t=")[2])
                    if owner is None:
                        web.miss(self.client_address[0])
                    return self._send(200, dict(ok=owner is not None, **(owner or {})))
                self._send(404, "not found", "text/plain")

            def do_POST(self):
                if not self._local():
                    return
                address = self.client_address[0]
                if web.locked(address):
                    return self._send(200, {"ok": False, "text": "too many wrong attempts from this device: wait a minute"})
                try:
                    body = json.loads(self.rfile.read(min(int(self.headers.get("Content-Length", "0")), 4000)).decode("utf-8") or "{}")
                    if not isinstance(body, dict):
                        raise ValueError
                except (ValueError, UnicodeDecodeError):
                    return self._send(400, {"ok": False, "text": "request not readable"})
                users = web.collector.users
                try:
                    if self.path == "/api/set":
                        name = users.set_by_token(body.get("token"), body.get("password"), body.get("again"))
                    elif self.path == "/api/change":
                        name = users.change(body.get("name"), body.get("current"), body.get("password"), body.get("again"))
                    elif self.path == "/api/signin":
                        return self._send(200, dict(ok=True, **users.signin(body.get("name"), body.get("password"))))
                    else:
                        return self._send(404, {"ok": False, "text": "not found"})
                    return self._send(200, {"ok": True, "name": name})
                except Invalid as error:
                    if "not right" in str(error) or "not valid" in str(error):
                        web.miss(address)
                    return self._send(200, {"ok": False, "text": str(error)})
                except OSError as error:
                    return self._send(200, {"ok": False, "text": "cannot save: %s" % error})

        self.server = ThreadingHTTPServer((str(get("bind", "0.0.0.0")).strip(), int(get("port", "8790"))), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.any_address = str(get("any_address", "no")).strip().lower() in ("yes", "true", "1")      # for the self-test only

    def allowed(self, address):
        return self.any_address or on_board(address)

    def locked(self, address):
        with self.lock:
            return time.monotonic() < self.failed.get(address, (0, 0.0))[1]

    def miss(self, address):
        with self.lock:
            if len(self.failed) > 2000:
                self.failed.clear()
            count = self.failed.get(address, (0, 0.0))[0] + 1
            self.failed[address] = (0, time.monotonic() + LOCKED) if count >= TRIES else (count, 0.0)

    def start(self):
        threading.Thread(target=self.server.serve_forever, name="userweb", daemon=True).start()
        log.info("password page for the VOP users on port %d (on board only)", self.port)


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SOLREX VOP password</title>
<style>
body{margin:0;background:#0b1420;color:#e6edf5;font:15px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center}
.box{background:#121e2e;border:1px solid #22344b;border-radius:14px;padding:26px;width:min(400px,92vw)}img{height:22px;display:block;margin-bottom:18px}
h1{font-size:18px;margin:0 0 4px}.sub{color:#8fa3ba;font-size:13.5px}label{display:block;font-size:12px;color:#8fa3ba;margin:14px 0 4px}
input{width:100%;box-sizing:border-box;background:#0d1826;border:1px solid #22344b;color:#e6edf5;border-radius:8px;padding:10px 12px;font:inherit}
button{margin-top:18px;width:100%;background:#4db3ff;border:0;color:#04121f;font:inherit;font-weight:600;padding:11px;border-radius:8px;cursor:pointer}button:disabled{opacity:.5}
.msg{min-height:20px;margin-top:12px;font-size:13.5px;color:#ff6b6b}.ok{color:#3ecf8e}
</style></head><body><div class="box"><img src="/logo.png" alt="SOLREX"><div id="body"></div></div>
<script>
const $=s=>document.querySelector(s),esc=s=>String(s??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const token=location.pathname.startsWith("/p/")?decodeURIComponent(location.pathname.slice(3)):"";
const fields=`<label>New password (8 characters or more)</label><input type="password" id="pw" autocomplete="new-password"><label>New password again</label><input type="password" id="again" autocomplete="new-password"><button id="go">Save password</button><div class="msg" id="msg"></div>`;
async function post(path,body){const r=await fetch(path,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)});return r.json()}
function done(name){$("#body").innerHTML=`<h1>Password saved</h1><div class="sub ok" style="margin-top:8px">${esc(name)}, your VOP password is set. You can close this page.</div>`}
function wire(send){$("#go").onclick=async()=>{$("#go").disabled=true;$("#msg").textContent="";try{const r=await send();if(r.ok)done(r.name);else $("#msg").textContent=r.text}catch(e){$("#msg").textContent="No answer from the server"}if($("#go"))$("#go").disabled=false}}
async function start(){
 if(token){let o={};try{o=await(await fetch("/api/link?t="+encodeURIComponent(token))).json()}catch(e){}
  if(!o.ok){$("#body").innerHTML='<h1>This link is not valid any more</h1><div class="sub" style="margin-top:8px">It works once. Ask for a new one, or <a href="/" style="color:#4db3ff">change your password</a> with the current one.</div>';return}
  $("#body").innerHTML=`<h1>Set your VOP password</h1><div class="sub">${esc(o.name)} · ${esc(o.position)} · @VESSEL@</div>`+fields;
  wire(()=>post("/api/set",{token,password:$("#pw").value,again:$("#again").value}))}
 else{$("#body").innerHTML=`<h1>Change your VOP password</h1><div class="sub">@VESSEL@ · works on board only</div><label>Your full name</label><input type="text" id="name" autocomplete="username"><label>Current password</label><input type="password" id="cur" autocomplete="current-password">`+fields+
  '<div class="sub" style="margin-top:10px">No password yet, or forgotten? Ask for your personal link.</div>';
  wire(()=>post("/api/change",{name:$("#name").value,current:$("#cur").value,password:$("#pw").value,again:$("#again").value}))}}
start();
</script></body></html>
"""
