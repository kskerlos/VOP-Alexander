"""SOLREX Link agent: runs on the vessel server, independent of everything else on it.

  1. Remote SSH over MQTT   one outgoing connection to the remote broker carries SSH sessions
  2. Monitor                server health and the state of the watched services, every few seconds
  3. Watchdogs              restarts watched services that stopped working (see watchdog.py)
  4. Remote actions         restart a watched service, reboot the server, restart the Link itself

Topics under <vessel key>/link/ :
    status              everything about the server in one retained message (last will: offline)
    event               what the watchdogs and the remote actions did
    req                 request for an SSH session        s/<session>/up , s/<session>/down
    cmd                 request for an action             reply/<id>

Every request is signed with the key of a person listed in [keys]. Anything not signed correctly
gets no answer. SSH sessions also need the grant on board (grant.py). An action can only be one
from the fixed list above, on a service named in the configuration.

Run:  python3 -m solrexlink.agent --config /etc/solrex-link/link.ini
"""
import argparse
import hashlib
import hmac
import json
import logging
import os
import re
import signal
import socket
import threading
import time

from . import __version__, clock, config, grant
from .dashboard import Dashboard
from .health import Health
from .trace import Trace, parse_broker_log
from .tunnel import CHUNK, Link
from .watchdog import Watch, run

log = logging.getLogger("link")
REQUEST_ID = re.compile(r"^[0-9a-f]{16}$")
COMMANDS = {
    "is_active": "systemctl is-active {unit}",
    "restart": "sudo -n /usr/bin/systemctl restart {unit}",
    "reboot": "sudo -n /usr/bin/systemctl reboot",
}


def key_bytes(key):
    """A key is 64 hex characters, or the easy-to-type form (groups of letters and digits, e.g.
    k7mp-x3rd-9hqa-...; at least 24 characters without the dashes)."""
    key = key.strip()
    if re.fullmatch(r"[0-9a-fA-F]{32,}", key) and len(key) % 2 == 0:
        return bytes.fromhex(key)
    return hashlib.sha256(key.replace("-", "").replace(" ", "").lower().encode()).digest()


def key_ok(key):
    key = key.strip()
    if re.fullmatch(r"[0-9a-fA-F]{32,}", key) and len(key) % 2 == 0:
        return True
    plain = key.replace("-", "").replace(" ", "")
    return len(plain) >= 24 and re.fullmatch(r"[A-Za-z0-9]+", plain) is not None


def sign(key, vessel, user, request_id, ticket, action="ssh", arg="", client_utc=""):
    """Signature of a request. `ticket` is the one-time number the vessel handed out for this request."""
    message = "|".join((vessel, user, request_id, ticket, action, arg, str(client_utc))).encode()
    return hmac.new(key_bytes(key), message, hashlib.sha256).hexdigest()


def sign_stamped(key, vessel, user, request_id, stamp, nonce, action="ssh", arg=""):
    """The form of versions before 0.4.0, with a time stamp. Still accepted while accept_stamped = yes."""
    message = "|".join((vessel, user, request_id, str(stamp), nonce, action, arg)).encode()
    return hmac.new(key_bytes(key), message, hashlib.sha256).hexdigest()


def notify(state):
    """Tells systemd we are alive (the service has WatchdogSec: systemd restarts a hung Link)."""
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.sendto(state.encode(), address)
    except OSError:
        pass


class Session:
    def __init__(self, agent, sid, user, sock):
        self.agent, self.sid, self.user, self.sock = agent, sid, user, sock
        self.started = clock.stopwatch()
        self.link = Link(agent.mqtt, "%s/s/%s/down" % (agent.base, sid), sock.sendall, self._closed, agent.window)
        threading.Thread(target=self._pump, name="ssh-" + sid, daemon=True).start()

    def _pump(self):                          # SSH server -> shore
        try:
            while not self.link.closed.is_set():
                data = self.sock.recv(CHUNK)
                if not data:
                    self.link.close("closed by the SSH server")
                    return
                if not self.link.send_data(data):
                    return
        except OSError as error:
            self.link.close("SSH server connection: %s" % error)

    def _closed(self, reason):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
        self.agent.ended(self, reason)


class Agent:
    def __init__(self, cfg):
        self.cfg = cfg
        s = cfg["link"]
        self.vessel = config.vessel_key(cfg)
        self.base = self.vessel + "/link"
        self.target = (s.get("target_host", "127.0.0.1").strip(), s.getint("target_port", fallback=22))
        self.require_grant = s.getboolean("require_grant", fallback=True)
        self.actions_require_grant = s.getboolean("actions_require_grant", fallback=False)
        self.allow_reboot = s.getboolean("allow_reboot", fallback=True)
        self.grant_file = s.get("grant_file", grant.DEFAULT_FILE).strip()
        self.max_sessions = s.getint("max_sessions", fallback=4)
        self.session_idle = s.getint("session_idle_seconds", fallback=75)
        self.skew = s.getfloat("max_clock_skew", fallback=300)        # only for requests of versions before 0.4.0
        self.accept_stamped = s.getboolean("accept_stamped", fallback=True)
        self.ticket_seconds = s.getfloat("ticket_seconds", fallback=60)
        self.tickets = {}                     # request id -> (ticket, stopwatch value when it ends)
        self.clock_reference = None           # last time a remote computer told us its UTC time
        self.window = s.getint("window_bytes", fallback=1 << 20)
        self.trace = Trace(s.get("trace_log", s.get("audit_log", "")).strip())
        self.link_since = {}                  # remote / local: connected since
        self.clients = {}                     # clients of the on-board broker, as seen in its log
        self.clients_count = None
        self.status_interval = s.getfloat("status_interval", fallback=15)
        self.check_interval = s.getfloat("check_interval", fallback=5)
        self.alive_file = s.get("alive_file", "").strip()
        self.keys = {u: k.strip() for u, k in cfg.items("keys")} if cfg.has_section("keys") else {}
        for user, key in self.keys.items():
            if not key_ok(key):
                raise SystemExit("[keys] %s: the key must be 64 hex characters, or groups of letters and digits (24 or more)" % user)
        self.commands = dict(COMMANDS)
        if cfg.has_section("commands"):
            self.commands.update({k: v for k, v in cfg.items("commands") if k in COMMANDS})
        self.health = Health(config.csv(s.get("disks", "/")) or ["/"])
        self.watches = {name.split(":", 1)[1].strip(): Watch(name.split(":", 1)[1].strip(), cfg[name], self.commands)
                        for name in cfg.sections()
                        if name.startswith("watch:") and cfg.getboolean(name, "enabled", fallback=True)}
        self.events = []
        self.sessions, self.nonces = {}, {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.exit_code = 0
        self._status_due = 0
        self.started = clock.stopwatch()
        self.mqtt = config.broker(cfg, "link", "solrex-link-" + self.vessel, name="link.mqtt",
                                  will=(self.base + "/status", json.dumps({"online": False}).encode(), True))
        self.mqtt.on_connect = self._on_connect
        self.mqtt.on_message = self._on_message
        self.mqtt.on_disconnect = lambda _c: self._link_event("remote", False)
        # the on-board broker: "topic" checks of the watchdogs, and the list of its clients
        self.local = None
        self.topics = {w.topic: w for w in self.watches.values() if w.topic}
        if self.topics and not cfg.has_section("local-broker"):
            raise SystemExit("a [watch:...] uses 'topic' but there is no [local-broker] section")
        if cfg.has_section("local-broker") and cfg.get("local-broker", "host", fallback="").strip():
            self.local = config.broker(cfg, "local-broker", "solrex-link-watch-" + self.vessel, name="link.local")
            self.local.on_message = self._on_local
            self.local.on_connect = lambda _c: self._link_event("local", True)
            self.local.on_disconnect = lambda _c: self._link_event("local", False)
            for topic in self.topics:
                self.local.subscribe(topic)
            self.local.subscribe("$SYS/broker/log/#")
            self.local.subscribe("$SYS/broker/clients/connected")
        self.dashboard = None
        if cfg.has_section("dashboard") and cfg.getboolean("dashboard", "enabled", fallback=True):
            try:
                self.dashboard = Dashboard(self, cfg["dashboard"])
            except OSError as error:
                log.error("the dashboard cannot start: %s", error)

    # ----------------------------------------------------- brokers, clients
    def _link_event(self, which, up):
        client = self.mqtt if which == "remote" else self.local
        name = "remote broker" if which == "remote" else "on-board broker"
        self.link_since[which] = clock.stopwatch() if up else None
        self.trace.add("broker", "%s %s" % (name, "connected" if up else "connection lost"),
                       detail="%s:%s%s" % (client.host, client.port, "" if up or not client.last_error else " - " + client.last_error))

    def _on_local(self, topic, payload, _retain):
        if topic in self.topics:
            self.topics[topic].on_topic(payload)
        elif topic == "$SYS/broker/clients/connected":
            try:
                self.clients_count = int(payload.decode().strip())
            except (ValueError, UnicodeDecodeError):
                pass
        elif topic.startswith("$SYS/broker/log/"):
            found = parse_broker_log(payload.decode("utf-8", "replace"))
            if not found:
                return
            event, client_id, address, user, detail = found
            if client_id.startswith("solrex-link-test-"):
                return
            if client_id == "<unknown>" and event == "disconnected":
                return                                # a port check (the Link's own watchdog), not a client
            with self.lock:
                entry = self.clients.setdefault(client_id, dict(id=client_id, address="", user="", count=0, connected=False, at=0, reason=""))
                entry["at"] = clock.stopwatch()
                if event == "connected":
                    entry.update(connected=True, address=address, user=user, reason="", count=entry["count"] + 1)
                else:
                    entry.update(connected=False, reason=detail or event)
                address, user = entry["address"], entry["user"]
                if len(self.clients) > 500:
                    for old in sorted(self.clients.values(), key=lambda c: c["at"])[:100]:
                        self.clients.pop(old["id"], None)
            self.trace.add("client", event, who=client_id, detail=", ".join(x for x in (address, ("user " + user) if user else "", detail) if x))

    def clients_list(self):
        with self.lock:
            now = clock.stopwatch()
            return sorted((dict(c, ago_s=int(now - c["at"])) for c in self.clients.values()), key=lambda c: (not c["connected"], c["id"]))

    def save_broker(self, section, values):
        config.save_broker(self.cfg, section, values)

    def restart_soon(self):
        def later():
            time.sleep(1.5)                               # let the answer to the browser leave first
            self.exit_code = 75
            self.stop.set()
        threading.Thread(target=later, daemon=True).start()

    # ------------------------------------------------------------ reporting
    def audit(self, event, **fields):
        kind = fields.pop("kind", None) or ("ssh" if event.startswith("ssh") else event if event in ("action", "watchdog") else "link")
        who = fields.pop("user", "") or fields.pop("watch", "")
        if kind == "watchdog":
            self.trace.add(kind, fields.pop("what", event), who=who, detail=fields.pop("detail", ""))
        elif kind == "action":
            self.trace.add(kind, ("%s %s" % (fields.pop("action", ""), fields.pop("arg", ""))).strip(), who=who, **fields)
        else:
            self.trace.add(kind, event, who=who, **fields)

    def event(self, watch, kind, detail):
        entry = dict(ts=int(time.time()), utc=clock.utc(), watch=watch, event=kind, detail=detail)
        with self.lock:
            self.events = (self.events + [entry])[-20:]
        log.warning("watch %s: %s - %s", watch, kind, detail)
        self.audit("watchdog", watch=watch, what=kind, detail=detail)
        self.mqtt.publish(self.base + "/event", json.dumps(entry, separators=(",", ":")), qos=1, timeout=2)

    def snapshot(self):
        is_open, left, by = grant.read(self.grant_file)
        now = clock.stopwatch()
        with self.lock:
            sessions = [dict(id=x.sid, user=x.user, for_s=int(now - x.started)) for x in self.sessions.values()]
            events = list(self.events)
            reference = dict(self.clock_reference) if self.clock_reference else None
        if reference:
            reference["ago_s"] = int(now - reference.pop("at"))
        payload = dict(
            online=True, version=__version__, running_s=int(now - self.started),
            # the date and time this server believes in (UTC). Never used to decide anything.
            ts=int(time.time()), utc=clock.utc(), clock_reference=reference,
            ssh=dict(require_grant=self.require_grant, open=is_open or not self.require_grant,
                     left_s=int(left) if is_open else None, granted_by=by if is_open else None, sessions=sessions),
            actions=dict(require_grant=self.actions_require_grant, reboot=self.allow_reboot),
            health=self.health.read(),
            services={name: w.summary() for name, w in self.watches.items()},
            events=events)
        return payload

    def status(self):
        self.mqtt.publish(self.base + "/status", json.dumps(self.snapshot(), separators=(",", ":")), retain=True)

    # ------------------------------------------------------------- requests
    def _on_connect(self, _client):
        for session in list(self.sessions.values()):     # frames may be gone: sessions do not survive
            session.link.close("vessel lost the broker connection", tell=False)
        self._status_due = 0
        self._link_event("remote", True)

    def _on_message(self, topic, payload, _retain):
        if topic == self.base + "/hello":
            self._hello(payload)
        elif topic == self.base + "/req":
            threading.Thread(target=self._ssh_request, args=(payload,), daemon=True).start()
        elif topic == self.base + "/cmd":
            threading.Thread(target=self._action_request, args=(payload,), daemon=True).start()
        else:
            parts = topic.split("/")
            if len(parts) >= 2 and parts[-1] == "up":
                session = self.sessions.get(parts[-2])
                if session:
                    session.link.feed(payload)

    def _hello(self, payload):
        """Hands out a ticket: a random number, good for one request and for ticket_seconds on the stopwatch.
        Anybody on the broker may ask; a ticket is worth nothing without a key."""
        try:
            rid = str(json.loads(payload.decode("utf-8"))["id"])
        except (ValueError, KeyError, TypeError, UnicodeDecodeError):
            return
        if not REQUEST_ID.match(rid):
            return
        now = clock.stopwatch()
        with self.lock:
            for old in [i for i, (_t, end) in self.tickets.items() if end < now]:
                del self.tickets[old]
            if len(self.tickets) >= 500:              # flooded with hellos: let the old ones run out first
                return
            ticket = os.urandom(16).hex()
            self.tickets[rid] = (ticket, now + self.ticket_seconds)
        self.mqtt.publish("%s/ticket/%s" % (self.base, rid), json.dumps(
            dict(ticket=ticket, seconds=int(self.ticket_seconds), vessel_utc=clock.utc(), version=__version__)), qos=1)

    def _verify(self, payload, kind):
        """The signed request as a dict, or None. Refusals of requests that are not signed correctly are silent.
        No clock of any machine is compared: a request is fresh because it carries a ticket of this vessel."""
        try:
            r = json.loads(payload.decode("utf-8"))
            stamped = "ticket" not in r
            r = dict(user=str(r["user"]), id=str(r["id"]), mac=str(r["mac"]), ticket=str(r.get("ticket", ""))[:64],
                     nonce=str(r.get("nonce", ""))[:64], ts=int(r.get("ts", 0)), client_utc=str(r.get("client_utc", ""))[:20],
                     client=str(r.get("from", ""))[:60], action=str(r.get("action", "ssh"))[:20], arg=str(r.get("arg", ""))[:60])
        except (ValueError, KeyError, TypeError, UnicodeDecodeError, AttributeError):
            self.audit("refused", kind=kind, reason="request not readable")
            return None
        if not REQUEST_ID.match(r["id"]):
            self.audit("refused", kind=kind, reason="bad request id", user=r["user"][:40])
            return None
        key = self.keys.get(r["user"].lower())
        if not key:
            expected = ""
        elif stamped:
            expected = sign_stamped(key, self.vessel, r["user"], r["id"], r["ts"], r["nonce"], r["action"], r["arg"])
        else:
            expected = sign(key, self.vessel, r["user"], r["id"], r["ticket"], r["action"], r["arg"], r["client_utc"])
        if not key or not hmac.compare_digest(expected, r["mac"]):
            self.audit("refused", kind=kind, reason="unknown user or wrong key", user=r["user"][:40], client=r["client"])
            return None
        if stamped:                                   # a client older than 0.4.0
            if not self.accept_stamped:
                r["error"] = "this vessel needs a newer client (0.4.0 or later)"
                return r
            if abs(time.time() - r["ts"]) > self.skew:
                self.audit("refused", kind=kind, reason="old client, and its time stamp does not fit the vessel clock", user=r["user"], client=r["client"])
                r["error"] = "request time differs from the vessel clock by more than %d s" % self.skew
                return r
            now = clock.stopwatch()
            with self.lock:
                for old in [n for n, end in self.tickets.items() if end[1] < now]:
                    del self.tickets[old]
                if ("stamp", r["nonce"]) in self.tickets:
                    self.audit("refused", kind=kind, reason="request repeated", user=r["user"], client=r["client"])
                    return None
                self.tickets[("stamp", r["nonce"])] = ("", now + 2 * self.skew)
            r["note"] = "old client (time stamp)"
            return r
        with self.lock:
            ticket, end = self.tickets.pop(r["id"], ("", 0))          # one ticket, one request
        if not ticket or not hmac.compare_digest(ticket, r["ticket"]) or end < clock.stopwatch():
            self.audit("refused", kind=kind, reason="ticket unknown, used or run out", user=r["user"], client=r["client"])
            r["error"] = "the ticket is not valid any more - try again"
            return r
        # the other computer told us its UTC time: keep the difference, for reading the logs later
        try:
            theirs = int(r["client_utc"])
            gap = int(time.time()) - theirs
            r["times"] = dict(client_utc=clock.utc(theirs), clock_difference=clock.difference(gap))
            with self.lock:
                self.clock_reference = dict(by=r["user"], client=r["client"], difference_s=gap, at=clock.stopwatch())
        except ValueError:
            r["times"] = {}
        return r

    def _refuse_ssh(self, sid, reason):
        self.mqtt.publish("%s/s/%s/down" % (self.base, sid), b"C" + (1).to_bytes(4, "big") + reason.encode(), qos=1)

    def _ssh_request(self, payload):
        r = self._verify(payload, "ssh")
        if not r or r["action"] != "ssh":
            return
        sid, user = r["id"], r["user"]
        if r.get("error"):
            return self._refuse_ssh(sid, r["error"])
        is_open, _left, by = grant.read(self.grant_file)
        if self.require_grant and not is_open:
            self.audit("refused", kind="ssh", reason="remote access is closed on board", user=user, client=r["client"])
            return self._refuse_ssh(sid, "remote access is closed on board (ask the vessel to open it)")
        with self.lock:
            full = len(self.sessions) >= self.max_sessions or sid in self.sessions
        if full:
            self.audit("refused", kind="ssh", reason="all session slots in use", user=user, client=r["client"])
            return self._refuse_ssh(sid, "all %d remote session slots are in use" % self.max_sessions)
        try:
            sock = socket.create_connection(self.target, timeout=8)
            sock.settimeout(None)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError as error:
            self.audit("failed", kind="ssh", reason="SSH server not reachable: %s" % error, user=user)
            return self._refuse_ssh(sid, "the vessel's SSH server does not answer")
        session = Session(self, sid, user, sock)
        with self.lock:
            self.sessions[sid] = session
        session.link.send_open()
        self.audit("ssh opened", session=sid, user=user, client=r["client"], granted_by=by if is_open else None,
                   note=r.get("note"), **r.get("times", {}))
        self._status_due = 0

    def ended(self, session, reason):
        with self.lock:
            known = self.sessions.pop(session.sid, None)
        if known:
            self.audit("ssh closed", session=session.sid, user=session.user, reason=reason,
                       seconds=int(clock.stopwatch() - session.started),
                       bytes_to_vessel=session.link.bytes_in, bytes_from_vessel=session.link.bytes_out)
            self._status_due = 0

    def _action_request(self, payload):
        r = self._verify(payload, "action")
        if not r or r["action"] == "ssh":
            return
        action, arg, user = r["action"], r["arg"], r["user"]

        def reply(ok, text):
            self.audit("action", action=action, arg=arg, user=user, client=r["client"], ok=ok, result=text, **r.get("times", {}))
            self.mqtt.publish("%s/reply/%s" % (self.base, r["id"]), json.dumps(dict(ok=ok, text=text)), qos=1)

        if r.get("error"):
            return reply(False, r["error"])
        if action == "ping":
            return reply(True, "link %s is running" % __version__)
        if self.actions_require_grant and not grant.read(self.grant_file)[0]:
            return reply(False, "remote access is closed on board (ask the vessel to open it)")
        if action == "restart":
            # a service by its name, or a whole group (e.g. "vop" = every service of the VOP on this server)
            chosen = [self.watches[arg]] if arg in self.watches else [w for w in self.watches.values() if w.group == arg]
            chosen = [w for w in chosen if w.unit]
            if not chosen:
                known = sorted(set(self.watches) | {w.group for w in self.watches.values() if w.group})
                return reply(False, "'%s' is not a watched service or group (known: %s)" % (arg, ", ".join(known) or "none"))
            if not all(w.remote_restart for w in chosen):
                return reply(False, "remote restart is switched off for '%s'" % arg)
            done, failed = [], []
            for watch in chosen:
                code, text = watch.restart()
                watch.state, watch.failing_since, watch.restarts = "restarting", None, []
                (done if code == 0 else failed).append(watch.unit if code == 0 else "%s (%s)" % (watch.unit, text))
                self.event(watch.name, "restarted by %s" % user if code == 0 else "remote restart failed", watch.unit + ("" if code == 0 else " -> " + text))
            return reply(not failed, ("restarted: %s" % ", ".join(done) if done else "") + (("  FAILED: %s" % ", ".join(failed)) if failed else ""))
        if action == "restart-link":
            reply(True, "the Link restarts now; it is back in a few seconds")
            self.exit_code = 75                           # systemd (Restart=always) starts it again
            self.stop.set()
            return None
        if action == "reboot":
            if not self.allow_reboot:
                return reply(False, "remote reboot is switched off on this server")
            self.event("server", "reboot by %s" % user, "requested from %s" % (r["client"] or "?"))
            reply(True, "the server reboots now")
            time.sleep(1.5)                               # let the answer leave first
            code, text = run(self.commands["reboot"])
            if code != 0:
                self.event("server", "reboot failed", text)
            return None
        return reply(False, "unknown action '%s'" % action)

    # ----------------------------------------------------------------- loop
    def run(self):
        log.info("SOLREX Link %s for '%s': SSH target %s:%d, grant %s, %d key(s), watching: %s", __version__, self.vessel,
                 self.target[0], self.target[1], "required" if self.require_grant else "NOT required", len(self.keys),
                 ", ".join(sorted(self.watches)) or "nothing")
        if not self.keys:
            log.warning("no keys in [keys]: every remote request will be refused")
        self.mqtt.subscribe(self.base + "/hello", qos=1)
        self.mqtt.subscribe(self.base + "/req", qos=1)
        self.mqtt.subscribe(self.base + "/cmd", qos=1)
        self.mqtt.subscribe(self.base + "/s/+/up", qos=1)
        self.mqtt.start()
        if self.local:
            self.local.start()
        if self.dashboard:
            self.dashboard.start()
        self.trace.add("link", "Link started", detail="version %s, watching: %s; server up for %s" % (
            __version__, ", ".join(sorted(self.watches)) or "nothing", clock.span(clock.stopwatch())))
        notify("READY=1")
        self._status_due, check_due, was_open = 0, time.monotonic() + self.check_interval, None
        while not self.stop.wait(1):
            now = time.monotonic()
            notify("WATCHDOG=1")
            for session in list(self.sessions.values()):       # a client that died without closing: free its slot
                if session.link.keepalive_seen and now - session.link.last_rx > self.session_idle:
                    session.link.close("the client went silent (no sign of life for %d s)" % self.session_idle)
            is_open, left, by = grant.read(self.grant_file)
            if was_open is not None and is_open != was_open:
                if is_open:
                    self.trace.add("grant", "remote access opened on board", who=by, detail="for %s" % clock.span(left))
                else:
                    self.trace.add("grant", "remote access closed", detail="closed on board, or its time ran out")
            if self.require_grant and not is_open:
                for session in list(self.sessions.values()):
                    session.link.close("remote access was closed on board")
            if now >= check_due:
                check_due = now + self.check_interval
                for watch in self.watches.values():
                    try:
                        watch.evaluate(self.event)
                    except Exception:                     # one faulty check must not stop the others
                        log.exception("watch %s failed", watch.name)
            if is_open != was_open or now >= self._status_due:
                was_open, self._status_due = is_open, now + self.status_interval
                self.status()
            if self.alive_file and self.mqtt.connected.is_set():
                try:                                      # the updater checks this after a new release
                    with open(self.alive_file, "w") as handle:
                        handle.write(str(int(clock.stopwatch())))      # stopwatch seconds, not date and time
                except OSError:
                    pass
        notify("STOPPING=1")
        self.trace.add("link", "Link restarting" if self.exit_code == 75 else "Link stopped")
        for session in list(self.sessions.values()):
            session.link.close("the Link is stopping")
        self.mqtt.publish(self.base + "/status", json.dumps({"online": False}), retain=True)
        deadline = time.time() + 3
        while self.mqtt.pending() and time.time() < deadline:
            time.sleep(0.05)
        time.sleep(0.2)
        self.mqtt.stop()
        if self.local:
            self.local.stop()
        return self.exit_code


def main():
    ap = argparse.ArgumentParser(description="SOLREX Link agent (vessel side)")
    ap.add_argument("--config", default=None)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    agent = Agent(config.load(args.config))
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: agent.stop.set())
    raise SystemExit(agent.run())


if __name__ == "__main__":
    main()
