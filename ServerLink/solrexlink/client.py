"""SOLREX Link client: the developer's side. Python 3.9 or newer, nothing to install.

    solrex-link status                 server health, services, watchdog events, remote access
    solrex-link watch                  the same, live
    solrex-link restart vop            restart the VOP on the server (every service of the group "vop")
    solrex-link restart <service>      restart one watched service
    solrex-link restart-link           restart the Link itself
    solrex-link reboot --yes           reboot the vessel server
    solrex-link ping                   does the Link answer
    solrex-link proxy                  SSH transport, used by ssh as ProxyCommand
    solrex-link new-key                make a key for [keys]

Options before the command:  --config ~/.solrex/alexander.ini
"""
import argparse
import json
import os
import secrets
import signal
import socket
import sys
import threading
import time

from . import config
from . import clock
from .agent import sign, sign_stamped
from .tunnel import CHUNK, Link


def say(text):
    sys.stderr.write("solrex-link: %s\n" % text)
    sys.stderr.flush()


def _size(n):
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return "%.0f %s" % (n, unit) if unit in ("B", "KB") else "%.1f %s" % (n, unit)
        n /= 1024.0


def render(vessel, status):
    if not status:
        return "%s: no status on the broker (the Link has never connected here)" % vessel
    if not status.get("online"):
        return "%s: OFFLINE (the vessel server's Link is not connected to the broker)" % vessel
    ssh, h = status.get("ssh", {}), status.get("health", {})
    if ssh.get("open"):
        access = "OPEN" + (" for another %s (by %s)" % (clock.span(ssh["left_s"]), ssh.get("granted_by") or "?")
                           if ssh.get("left_s") is not None else " (no grant required)")
    else:
        access = "CLOSED on board"
    gap = status.get("ts", 0) - time.time()
    lines = ["%s: ONLINE   Link %s, running %s" % (vessel, status.get("version", "?"), clock.span(status.get("running_s", 0))),
             "  vessel clock: %s UTC, %s" % (status.get("utc", "?").replace("T", " ").replace("Z", ""),
                                             "same as this computer" if abs(gap) < 120 else
                                             "%s %s this computer (nothing depends on it)" % (clock.span(gap), "ahead of" if gap > 0 else "behind")),
             "  remote SSH: %s, %d session(s)" % (access, len(ssh.get("sessions", [])))]
    for s in ssh.get("sessions", []):
        lines.append("      %s for %s" % (s.get("user"), clock.span(s.get("for_s", 0))))
    parts = []
    if "uptime_s" in h:
        parts.append("up %s" % clock.span(h["uptime_s"]))
    if "load" in h:
        parts.append("load %s (%s cpu)" % (" ".join("%.2f" % x for x in h["load"]), h.get("cpus", "?")))
    if "cpu_percent" in h:
        parts.append("cpu %.0f%%" % h["cpu_percent"])
    if "memory_used_percent" in h:
        parts.append("memory %.0f%% of %s" % (h["memory_used_percent"], _size(h.get("memory_total", 0))))
    if "temperature_c" in h:
        parts.append("%.0f °C" % h["temperature_c"])
    lines.append("  server %s%s: %s" % (h.get("host", "?"), (" (%s)" % h["ip"]) if h.get("ip") else "", ", ".join(parts)))
    for path, d in sorted(h.get("disks", {}).items()):
        lines.append("  disk %-12s %.0f%% of %s" % (path, d.get("used_percent", 0), _size(d.get("total", 0))))
    services = status.get("services", {})
    if services:
        lines.append("  services")
        for name, s in sorted(services.items()):
            state = s.get("state", "?")
            note = "; ".join(s.get("problems", []))
            lines.append("    %-14s %-11s %s%s%s" % (name, state.upper() if state != "ok" else "ok", s.get("unit") or "",
                                                     ("   restarts: %d" % s["restarts"]) if s.get("restarts") else "", ("   -> " + note) if note else ""))
    events = status.get("events", [])
    if events:
        lines.append("  last events")
        for e in events[-8:]:
            lines.append("    %s  %-12s %s: %s" % (e.get("utc", "").replace("T", " ").replace("Z", " UTC"), e.get("watch", ""), e.get("event", ""), e.get("detail", "")))
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="SOLREX Link client")
    ap.add_argument("--config", default="~/.solrex/vessel.ini")
    ap.add_argument("--timeout", type=float, default=25.0)
    ap.add_argument("--yes", action="store_true", help="needed for reboot")
    ap.add_argument("command", choices=("status", "watch", "restart", "restart-link", "reboot", "ping", "proxy", "new-key"))
    ap.add_argument("arg", nargs="?", default="")
    args = ap.parse_args()
    if args.command == "new-key":
        print(secrets.token_hex(32))
        return 0
    if args.command == "restart" and not args.arg:
        say("which service?  solrex-link restart <service>")
        return 2
    if args.command == "reboot" and not args.yes:
        say("this reboots the vessel server. Repeat with --yes if that is what you want.")
        return 2
    cfg = config.load(args.config)
    vessel = config.vessel_key(cfg)
    base = vessel + "/link"
    s = cfg["link"]
    user, key = s.get("user", "").strip().lower(), s.get("key", "").strip()
    rid = secrets.token_hex(8)
    state = {"status": None, "reply": None, "offset": 0.0, "ticket": None}
    opened, got_status, got_reply, done = threading.Event(), threading.Event(), threading.Event(), threading.Event()
    got_ticket = threading.Event()
    out = sys.stdout.buffer

    def deliver(data):
        out.write(data)
        out.flush()

    mqtt = config.broker(cfg, "link", "solrex-link-client-%s-%s" % (user or "x", rid), name="client.mqtt")
    link = Link(mqtt, "%s/s/%s/up" % (base, rid), deliver, lambda _reason: done.set(),
                s.getint("window_bytes", fallback=1 << 20), on_open=opened.set)

    def on_message(topic, payload, _retain):
        if topic == base + "/status":
            try:
                state["status"] = json.loads(payload.decode())
            except ValueError:
                return
            if state["status"].get("online") and state["status"].get("ts"):       # only used for a vessel older than 0.4.0
                state["offset"] = state["status"]["ts"] - time.time()
            got_status.set()
            if args.command == "watch":
                print("\033[2J\033[H" + render(vessel, state["status"]), flush=True)
            if opened.is_set() and not state["status"].get("online"):
                link.close("the vessel went offline", tell=False)
        elif topic == "%s/ticket/%s" % (base, rid):
            try:
                state["ticket"] = json.loads(payload.decode()).get("ticket")
            except ValueError:
                return
            got_ticket.set()
        elif topic == "%s/reply/%s" % (base, rid):
            try:
                state["reply"] = json.loads(payload.decode())
            except ValueError:
                state["reply"] = {"ok": False, "text": "answer not readable"}
            got_reply.set()
        elif topic == base + "/event":
            pass
        else:
            link.feed(payload)

    mqtt.on_message = on_message
    mqtt.on_disconnect = lambda _c: link.close("connection to the broker lost", tell=False) if opened.is_set() else None
    mqtt.start()
    if not mqtt.wait_connected(args.timeout):
        say("cannot reach the broker %s:%s" % (mqtt.host, mqtt.port))
        return 2
    mqtt.subscribe(base + "/status", qos=1, wait=10)

    if args.command in ("status", "watch"):
        got_status.wait(4)
        if args.command == "status" or not state["status"]:
            print(render(vessel, state["status"]))
        if args.command == "watch":
            try:
                while True:
                    time.sleep(1)
            except KeyboardInterrupt:
                pass
        mqtt.stop()
        return 0 if (state["status"] or {}).get("online") else 1

    if not user or not key:
        say("[link] user and key are missing in %s" % args.config)
        return 2

    # Session clock: no machine's date and time is compared. We ask the vessel for a ticket (a random
    # number, good for one request) and sign the request together with it.
    got_status.wait(4)
    mqtt.subscribe("%s/ticket/%s" % (base, rid), qos=1, wait=10)
    mqtt.publish(base + "/hello", json.dumps({"id": rid}), qos=1)
    got_ticket.wait(6)

    def request(action, arg=""):
        body = dict(user=user, id=rid, action=action, arg=arg)
        if state["ticket"]:
            body["ticket"] = state["ticket"]
            body["client_utc"] = str(int(time.time()))          # only written into the vessel's log, never checked
            body["mac"] = sign(key, vessel, user, rid, state["ticket"], action, arg, body["client_utc"])
        else:                                                   # a vessel older than 0.4.0: stamp with the vessel's own time
            stamp, nonce = int(time.time() + state["offset"]), secrets.token_hex(12)
            body.update(ts=stamp, nonce=nonce, mac=sign_stamped(key, vessel, user, rid, stamp, nonce, action, arg))
        body["from"] = socket.gethostname()
        return json.dumps(body)

    def no_answer():
        status = state["status"]
        if status is not None and not status.get("online"):
            say("the vessel is OFFLINE (its Link is not connected to the broker)")
        else:
            say("no answer from the vessel in %.0f s (offline, or user/key not accepted)" % args.timeout)

    if args.command != "proxy":
        if not mqtt.subscribe("%s/reply/%s" % (base, rid), qos=1, wait=10):
            say("the broker did not confirm the subscription (check the user's rights on the broker)")
            return 2
        mqtt.publish(base + "/cmd", request(args.command, args.arg), qos=1)
        if not got_reply.wait(args.timeout):
            no_answer()
            mqtt.stop()
            return 1
        print(("OK: " if state["reply"].get("ok") else "REFUSED: ") + str(state["reply"].get("text", "")))
        mqtt.stop()
        return 0 if state["reply"].get("ok") else 1

    # ---- proxy: carry one SSH connection
    # ssh ends its ProxyCommand with a signal, not by closing the pipe: tell the vessel, or the session keeps its slot
    def leave(_number, _frame):
        threading.Thread(target=link.close, args=("closed by the client",), daemon=True).start()

    for number in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT):
        signal.signal(number, leave)
    if not mqtt.subscribe("%s/s/%s/down" % (base, rid), qos=1, wait=10):
        say("the broker did not confirm the subscription (check the user's rights on the broker)")
        return 2
    mqtt.publish(base + "/req", request("ssh"), qos=1)
    deadline = time.time() + args.timeout
    while not opened.is_set() and not done.is_set() and time.time() < deadline:
        time.sleep(0.05)
    if not opened.is_set():
        if done.is_set():
            say("refused: %s" % link.reason)
        else:
            no_answer()
        mqtt.stop()
        return 1

    def pump():                               # ssh -> vessel
        try:
            while True:
                data = os.read(0, CHUNK)
                if not data:
                    link.close("closed by the client")
                    return
                if not link.send_data(data):
                    return
        except OSError:
            link.close("closed by the client")

    def alive():                              # the vessel frees the session if these stop (this computer asleep, killed, offline)
        every = float(os.environ.get("SOLREX_KEEPALIVE", "20"))
        while not done.wait(every):
            try:
                link.send_keepalive()
            except OSError:
                return

    threading.Thread(target=pump, daemon=True).start()
    threading.Thread(target=alive, daemon=True).start()
    while not done.wait(0.5):                 # (a plain wait() would hold back the signals below)
        pass
    end = time.time() + 5
    while mqtt.pending() and time.time() < end:
        time.sleep(0.05)
    if link.reason and "closed by the client" not in link.reason and "closed by the SSH server" not in link.reason:
        say(link.reason)
    mqtt.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
