#!/usr/bin/env python3
"""Self-test of SOLREX Link on one machine with the test broker. No network, no ship, no systemd:
an echo server stands in for the SSH server and small files stand in for the services.
    python3 tests/selftest.py
"""
import configparser
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
from minibroker import Broker  # noqa: E402
from solrexlink import grant  # noqa: E402
from solrexlink.agent import Agent  # noqa: E402
from solrexlink.mqtt import MQTTClient  # noqa: E402

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print("%s  %s%s" % ("PASS" if ok else "FAIL", name, ("   [%s]" % detail) if detail and not ok else ""), flush=True)


def wait(condition, seconds=8):
    end = time.time() + seconds
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.05)
    return False


tmp = tempfile.mkdtemp(prefix="solrex-link-test-")
shore, onboard = Broker(), Broker()          # two brokers, as in real life
seen = {}
watcher = MQTTClient("127.0.0.1", shore.port, client_id="watcher")
watcher.on_message = lambda t, p, r: seen.__setitem__(t, p)
watcher.subscribe("#", qos=1)
watcher.start()
watcher.wait_connected()
feeder = MQTTClient("127.0.0.1", onboard.port, client_id="collector-stand-in").start()
feeder.wait_connected()

echo = socket.socket()
echo.bind(("127.0.0.1", 0))
echo.listen(8)


def echo_serve():
    while True:
        try:
            conn, _ = echo.accept()
        except OSError:
            return

        def loop(c=conn):
            try:
                c.sendall(b"SSH-2.0-echo\r\n")
                while True:
                    data = c.recv(65536)
                    if not data:
                        break
                    c.sendall(data)
            except OSError:
                pass
            c.close()
        threading.Thread(target=loop, daemon=True).start()


threading.Thread(target=echo_serve, daemon=True).start()
port_service = socket.socket()                # stands for a service port (e.g. the broker's)
port_service.bind(("127.0.0.1", 0))
port_service.listen(8)

# stand-in services: a unit is "active" while the file <unit>.up exists; "restart" creates it and counts
up = lambda unit: os.path.join(tmp, unit + ".up")          # noqa: E731
count = lambda unit: len(open(os.path.join(tmp, unit + ".count")).read()) if os.path.exists(os.path.join(tmp, unit + ".count")) else 0  # noqa: E731
for unit in ("collector.service", "stubborn.service", "manual.service"):
    open(up(unit), "w").close()
key = "ab" * 32
grant_file, audit, alive = os.path.join(tmp, "grant.json"), os.path.join(tmp, "audit.log"), os.path.join(tmp, "alive")
cfg = configparser.ConfigParser(interpolation=None)
cfg.read_dict({
    "vessel": {"key": "testship"},
    "link": {"host": "127.0.0.1", "port": str(shore.port), "target_host": "127.0.0.1", "target_port": str(echo.getsockname()[1]),
             "grant_file": grant_file, "audit_log": audit, "alive_file": alive, "max_sessions": "1",
             "status_interval": "1", "check_interval": "0.5", "disks": "/", "settings_file": os.path.join(tmp, "settings", "mqtt.ini")},
    "dashboard": {"bind": "127.0.0.1", "port": "0", "password": "pw"},
    "keys": {"kostas": key, "easy": "k7mp-x3rd-9hqa-w2fe-n8ts-b4yc-u6vj-z5gd"},
    "local-broker": {"host": "127.0.0.1", "port": str(onboard.port)},
    "commands": {"is_active": "sh -c 'test -f %s/{unit}.up && echo active || echo failed'" % tmp,
                 "restart": "sh -c 'touch %s/{unit}.up; printf x >> %s/{unit}.count'" % (tmp, tmp),
                 "reboot": "touch %s/REBOOTED" % tmp},
    "watch:collector": {"unit": "collector.service", "topic": "testship/collector/status", "topic_max_age": "2",
                        "tcp": "127.0.0.1:%d" % port_service.getsockname()[1], "grace": "1", "settle": "1", "max_restarts": "3", "group": "vop"},
    "watch:stubborn": {"unit": "stubborn.service", "grace": "0.5", "settle": "0.5", "max_restarts": "2", "group": "vop"},
    "watch:off": {"unit": "never.service", "enabled": "no"},
    "watch:manual": {"unit": "manual.service", "auto_restart": "no", "remote_restart": "no", "grace": "0.5", "settle": "0.5"},
})
feeding = threading.Event()
feeding.set()


def feed():
    while True:
        if feeding.is_set():
            feeder.publish("testship/collector/status", json.dumps({"online": True}))
        time.sleep(0.3)


threading.Thread(target=feed, daemon=True).start()
agent = Agent(cfg)
threading.Thread(target=agent.run, daemon=True).start()


def st():
    try:
        return json.loads(seen["testship/link/status"])
    except (KeyError, ValueError):
        return {}


def svc(name):
    return st().get("services", {}).get(name, {})


def events(name):
    return [e["event"] for e in st().get("events", []) if e["watch"] == name]


# ------------------------------------------------------------------ 1. monitor
print("\n1. Monitor")
check("status is published", wait(lambda: st().get("online") is True))
h = st().get("health", {})
check("server health: uptime, load, memory, disk", all(k in h for k in ("uptime_s", "load", "memory_used_percent")) and "/" in h.get("disks", {}), str(h))
check("cpu use appears from the second reading", wait(lambda: "cpu_percent" in st().get("health", {}), 5))
check("watched services are all ok", wait(lambda: all(svc(n).get("state") == "ok" for n in ("collector", "stubborn", "manual")), 6), str(st().get("services")))
check("a watch with enabled = no is not loaded", "off" not in st().get("services", {}))
check("alive file is written while connected (used by the updater)", wait(lambda: os.path.exists(alive)))

# ------------------------------------------------------------------ 2. watchdogs
print("\n2. Watchdogs")
os.remove(up("collector.service"))
check("stopped unit is restarted", wait(lambda: count("collector.service") == 1 and os.path.exists(up("collector.service")), 8))
check("...and reported as an event, then ok again", wait(lambda: "restarted" in events("collector") and "recovered" in events("collector")
                                                          and svc("collector").get("state") == "ok", 8), str(events("collector")))
feeding.clear()                               # unit still "active" but it stopped publishing: a hung service
check("hung service (active but silent on its topic) is restarted", wait(lambda: count("collector.service") == 2, 10), str(svc("collector")))
feeding.set()
check("...and is ok again when the topic is alive", wait(lambda: svc("collector").get("state") == "ok", 8), str(svc("collector")))
port_service.close()
check("dead port is noticed and the unit restarted", wait(lambda: count("collector.service") == 3, 10), str(svc("collector")))
check("...after 3 restarts in an hour it gives up and says so", wait(lambda: svc("collector").get("state") == "gave up"
                                                                     and "gave up" in events("collector"), 12), str(svc("collector")))
time.sleep(2)
check("...and does not restart any more", count("collector.service") == 3)
os.remove(up("manual.service"))
check("auto_restart = no: reported as failing, not restarted", wait(lambda: svc("manual").get("state") == "failing", 6) and count("manual.service") == 0)
check("watchdog events are sent on the event topic", wait(lambda: b"gave up" in seen.get("testship/link/event", b"") or b"failing" in seen.get("testship/link/event", b"")))

# ------------------------------------------------------------------ 3. remote actions


def client_ini(name, user_key=key):
    path = os.path.join(tmp, name)
    with open(path, "w") as handle:
        handle.write("[vessel]\nkey = testship\n[link]\nhost = 127.0.0.1\nport = %d\nuser = kostas\nkey = %s\n" % (shore.port, user_key))
    return path


def client(ini, *command, **kw):
    return subprocess.Popen([sys.executable, "-m", "solrexlink.client", "--config", ini] + list(command),
                            cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kw)


def call(ini, *command):
    p = client(ini, *command)
    out, err = p.communicate(timeout=30)
    return p.returncode, out.decode(), err.decode()


print("\n3. Remote actions")
good, bad = client_ini("client.ini"), client_ini("bad.ini", "cd" * 32)
code, out, err = call(good, "ping")
check("ping is answered", code == 0 and "running" in out, out + err)
easy = os.path.join(tmp, "easy.ini")
with open(easy, "w") as handle:
    handle.write("[vessel]\nkey = testship\n[link]\nhost = 127.0.0.1\nport = %d\nuser = easy\nkey = K7MP x3rd 9hqa-w2fe-n8ts-b4yc-u6vj-z5gd\n" % shore.port)
code, out, err = call(easy, "ping")
check("a key in the easy-to-type form works (dashes, spaces and capitals do not matter)", code == 0 and "running" in out, out + err)
import solrexlink.agent as agent_module  # noqa: E402


class ShiftedClock:                               # the vessel's clock 8.5 hours ahead, as met on the first real server
    def __getattr__(self, name):
        return getattr(time, name)

    @staticmethod
    def time():
        return time.time() + 30610


real_clock, agent_module.time = agent_module.time, ShiftedClock()
wait(lambda: st().get("ts", 0) > time.time() + 30000, 6)
code, out, err = call(good, "ping")
check("vessel clock hours off: requests still work (stamped with the vessel's time) and the client says so",
      code == 0 and "running" in out and "vessel clock" in err, out + err)
code, out, err = call(good, "status")
check("...and status names the clock difference instead of a negative age", "CLOCK" in out and "ahead of" in out and "-" not in out.split("\n")[0], out)
agent_module.time = real_clock
wait(lambda: abs(st().get("ts", 0) - time.time()) < 60, 6)
code, out, err = call(good, "status")
check("status shows health, services and events", code == 0 and "ONLINE" in out and "GAVE UP" in out and "memory" in out and "last events" in out, out + err)
code, out, err = call(bad, "--timeout", "3", "restart", "stubborn")
check("wrong key: no answer and nothing restarted", code == 1 and "no answer" in err and count("stubborn.service") == 0, out + err)
code, out, err = call(good, "restart", "stubborn")
check("remote restart of a watched service", code == 0 and count("stubborn.service") == 1, out + err)
code, out, err = call(good, "restart", "collector")
check("remote restart also clears a watchdog that gave up", code == 0 and count("collector.service") == 4, out + err)
code, out, err = call(good, "restart", "vop")
check("'restart vop' restarts every service of the group", code == 0 and count("stubborn.service") == 2 and count("collector.service") == 5, out + err)
code, out, err = call(good, "restart", "sshd")
check("a service that is not in the list cannot be restarted", code == 1 and "not a watched service or group" in out, out + err)
code, out, err = call(good, "restart", "manual")
check("remote_restart = no is respected", code == 1 and "switched off" in out and count("manual.service") == 0, out + err)
code, out, err = call(good, "reboot")
check("reboot needs --yes on the client", code == 2 and not os.path.exists(os.path.join(tmp, "REBOOTED")))
agent.actions_require_grant = True
code, out, err = call(good, "restart", "stubborn")
check("actions_require_grant = yes: refused while closed on board", code == 1 and "closed on board" in out and count("stubborn.service") == 2, out + err)
agent.actions_require_grant = False
code, out, err = call(good, "--yes", "reboot")
check("remote reboot runs the reboot command", code == 0 and wait(lambda: os.path.exists(os.path.join(tmp, "REBOOTED")), 5), out + err)

# ------------------------------------------------------------------ 4. SSH over MQTT
print("\n4. Remote SSH over MQTT (an echo server stands in for the SSH server)")
code, out, err = call(good, "--timeout", "6", "proxy")
check("grant closed on board: SSH is refused with the reason", code == 1 and "closed on board" in err, err)
code, out, err = call(bad, "--timeout", "3", "proxy")
check("wrong key: no answer at all", code == 1 and "no answer" in err and out == "", err)
grant.write(grant_file, time.time() + 3600, "Chief Engineer")
check("grant opened: status shows it", wait(lambda: st().get("ssh", {}).get("open") is True, 6))
p = client(good, "proxy")
banner = p.stdout.read(14)
check("session opens and the server banner arrives", banner == b"SSH-2.0-echo\r\n", repr(banner))
blob = os.urandom(6 * 1024 * 1024)
received = bytearray()


def collect():
    while len(received) < len(blob):
        chunk = p.stdout.read(min(65536, len(blob) - len(received)))
        if not chunk:
            break
        received.extend(chunk)


t = threading.Thread(target=collect, daemon=True)
t.start()
p.stdin.write(blob)
p.stdin.flush()
t.join(60)
check("6 MB there and back arrive complete and identical",
      hashlib.sha256(bytes(received)).digest() == hashlib.sha256(blob).digest(), "%d of %d bytes" % (len(received), len(blob)))
code, out, err = call(good, "--timeout", "5", "proxy")
check("second session is refused when the slots are full", code == 1 and "slots" in err, err)
code, out, err = call(good, "restart", "stubborn")
check("actions work while an SSH session is running", code == 0 and count("stubborn.service") == 3, out + err)
grant.write(grant_file, 0, "Chief Engineer")
try:
    p.wait(timeout=10)
    err = p.stderr.read()
    check("closing the grant on board ends the running session", b"closed on board" in err, err.decode())
except subprocess.TimeoutExpired:
    p.kill()
    check("closing the grant on board ends the running session", False, "client still running")

# ------------------------------------------------------------------ 5. trace and dashboard
print("\n5. Trace and dashboard")
import base64  # noqa: E402
import urllib.error  # noqa: E402
import urllib.request  # noqa: E402
from solrexlink import config as link_config  # noqa: E402

lines = [json.loads(line) for line in open(audit)]
kinds, evs = {e["kind"] for e in lines}, {e["event"] for e in lines}
check("trace file has SSH sessions with user and bytes, actions, refusals, watchdog actions",
      {"ssh", "action", "watchdog", "link", "broker", "grant"} <= kinds and {"ssh opened", "ssh closed", "refused", "restart vop", "gave up"} <= evs
      and any(e.get("bytes_to_vessel", 0) >= len(blob) and e["who"] == "kostas" for e in lines), str(sorted(kinds)) + str(sorted(evs)))
check("trace has broker connected, grant opened and closed, Link started",
      {"remote broker connected", "on-board broker connected", "remote access opened on board", "remote access closed", "Link started"} <= evs, str(sorted(evs)))
for text in ("1765300000: New client connected from 192.168.10.21:51522 as vop-bridge (p2, c1, k60, u'vop').",
             "1765300001: New client connected from 192.168.10.30:40112 as ipad-captain (p2, c1, k60, u'vop').",
             "1765300050: Client ipad-captain has exceeded timeout, disconnecting.",
             "1765300060: Client <unknown> disconnected, not authorised."):
    feeder.publish("$SYS/broker/log/N", text)
feeder.publish("$SYS/broker/clients/connected", "4")
URL = "http://127.0.0.1:%d" % agent.dashboard.port


def http(path, body=None, password="pw", token=None):
    request = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body is not None else None)
    if password:
        request.add_header("Authorization", "Basic " + base64.b64encode(("solrex:" + password).encode()).decode())
    if token:
        request.add_header("X-Solrex-Token", token)
    try:
        with urllib.request.urlopen(request, timeout=20) as answer:
            data = answer.read()
            return answer.status, (json.loads(data) if answer.headers.get("Content-Type", "").startswith("application/json") else data.decode())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


code, page = http("/")
check("dashboard page is served", code == 200 and "SOLREX Link" in page and "/logo.png" in page and "MQTT settings" in page)
request = urllib.request.Request(URL + "/logo.png")
request.add_header("Authorization", "Basic " + base64.b64encode(b"solrex:pw").decode())
with urllib.request.urlopen(request, timeout=10) as answer:
    check("the SOLREX logo is served", answer.status == 200 and answer.read(8) == b"\x89PNG\r\n\x1a\n")
check("no password or a wrong one: refused", http("/api/state", password=None)[0] == 401 and http("/api/state", password="nope")[0] == 401)
code, state = http("/api/state")
check("state shows both brokers connected and never sends a stored password",
      code == 200 and state["brokers"]["remote"]["connected"] and state["brokers"]["local"]["connected"] and '"password"' not in json.dumps(state["brokers"]), str(state.get("brokers")))
ok = wait(lambda: {c["id"]: c for c in http("/api/state")[1]["clients"]}.get("ipad-captain", {}).get("reason", "").startswith("timeout"))
clients = {c["id"]: c for c in http("/api/state")[1]["clients"]}
check("clients of the on-board broker: who connected, from where, who left and why",
      ok and clients["vop-bridge"]["connected"] and clients["vop-bridge"]["address"] == "192.168.10.21" and clients["vop-bridge"]["user"] == "vop"
      and not clients["ipad-captain"]["connected"] and http("/api/state")[1]["clients_count"] == 4, str(clients))
token = state["token"]
check("a change without the page's token is refused", http("/api/note", {"text": "x"})[0] == 403)
code, answer = http("/api/note", {"text": "GPS 1 checked against the bridge display", "by": "Kostas"}, token=token)
trace_now = http("/api/trace?since=0")[1]
check("commissioning note is added to the trace", code == 200 and any(e["kind"] == "note" and e["who"] == "Kostas" and "GPS 1" in e["detail"] for e in trace_now))
check("trace has the client events and the wrong dashboard password",
      any(e["kind"] == "client" and e["event"] == "connected" and e["who"] == "vop-bridge" for e in trace_now)
      and any(e["kind"] == "client" and e["event"] == "refused" for e in trace_now)
      and any(e["kind"] == "dashboard" and e["event"] == "wrong password" for e in trace_now))
code, text = http("/api/trace.csv")
check("trace downloads as CSV", code == 200 and text.startswith("time (UTC),kind,event,who,detail") and "GPS 1 checked" in text)
code, answer = http("/api/mqtt/test", {"which": "remote", "host": "127.0.0.1", "port": shore.port, "tls": False}, token=token)
check("test connection: working settings pass", code == 200 and answer["ok"], str(answer))
dead = socket.socket()
dead.bind(("127.0.0.1", 0))
dead_port = dead.getsockname()[1]
dead.close()
restarted = []
agent.restart_soon = lambda: restarted.append(1)
code, answer = http("/api/mqtt/save", {"which": "remote", "host": "127.0.0.1", "port": dead_port, "tls": False}, token=token)
settings = os.path.join(tmp, "settings", "mqtt.ini")
check("save with settings that do not connect: nothing saved, no restart",
      code == 200 and not answer["ok"] and "NOT saved" in answer["text"] and not os.path.exists(settings) and not restarted, str(answer))
code, answer = http("/api/mqtt/save", {"which": "remote", "host": "localhost", "port": shore.port, "tls": False, "username": "alexander-vessel", "password": "s3cret"}, token=token)
check("save with working settings: written and the Link restarts", code == 200 and answer["ok"] and restarted == [1] and os.path.exists(settings), str(answer))
ini = os.path.join(tmp, "link.ini")
with open(ini, "w") as handle:
    cfg.write(handle)
reloaded = link_config.load(ini)
check("saved settings win over link.ini at the next start; keys and watchdogs are untouched",
      reloaded.get("link", "host") == "localhost" and reloaded.get("link", "password") == "s3cret"
      and reloaded.get("keys", "kostas") == key and reloaded.get("watch:collector", "unit") == "collector.service"
      and oct(os.stat(settings).st_mode & 0o777) == "0o600")
check("settings changes are in the trace with the address they came from",
      any(e["kind"] == "settings" and e["event"] == "remote broker changed" and e["who"] == "127.0.0.1" for e in http("/api/trace?since=0")[1]))
code, out, err = call(good, "restart-link")
check("restart-link: the Link answers, then stops with the code that makes systemd restart it",
      code == 0 and wait(lambda: agent.stop.is_set()) and agent.exit_code == 75, out + err)
check("the Link says offline when it stops", wait(lambda: st().get("online") is False))

print("\n%d of %d checks passed" % (sum(results), len(results)))
os._exit(0 if all(results) else 1)
