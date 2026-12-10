"""The trace: one time line of everything that happens around the Link, for commissioning and after.

Every line carries three things about time: `n`, a running number that never repeats (the order
of events is always certain); `up`, the seconds on the Link's stopwatch since it started (exact
durations); and `time`, the date and time the server believed in, in UTC. The server's clock may
be wrong, so lines made by a remote request also carry the UTC time of the computer that asked
(`client_utc`) and the difference between the two clocks.

Who connected and disconnected (remote broker, on-board broker, every client of the on-board
broker, SSH sessions), every request with its result, watchdog actions, grant opened and closed,
settings changed, and notes written by hand. One JSON object per line in the trace file; the
last entries are kept in memory for the dashboard.

kinds: link, broker, client, ssh, action, watchdog, grant, settings, dashboard, note
"""
import csv
import io
import json
import logging
import os
import re
import threading
import time

from . import clock

log = logging.getLogger("link.trace")
KEEP = 3000
MAX_FILE = 5 * 1024 * 1024


class Trace:
    def __init__(self, path=""):
        self.path = path
        self.entries = []
        self.seq = 0
        self.lock = threading.Lock()
        self.started = clock.stopwatch()
        if path and os.path.exists(path):        # show the history again after a restart
            try:
                with open(path) as handle:
                    for line in handle.readlines()[-KEEP:]:
                        try:
                            entry = json.loads(line)
                            self.seq += 1
                            entry["seq"] = self.seq
                            self.entries.append(entry)
                        except ValueError:
                            pass
            except OSError:
                pass

    def add(self, kind, event, who="", detail="", **extra):
        extra = {k: v for k, v in extra.items() if v not in (None, "")}
        if not detail:
            detail = ", ".join("%s: %s" % (k.replace("_", " "), v) for k, v in extra.items())
        entry = dict(ts=round(time.time(), 3), time=clock.utc(), up=round(clock.stopwatch() - self.started, 1),
                     kind=kind, event=event, who=who or "", detail=detail, **extra)
        with self.lock:
            self.seq += 1
            entry["n"] = self.seq
            self.entries.append(dict(entry, seq=self.seq))
            del self.entries[:-KEEP]
            if self.path:
                try:
                    if os.path.exists(self.path) and os.path.getsize(self.path) > MAX_FILE:
                        os.replace(self.path, self.path + ".1")
                    with open(self.path, "a") as handle:
                        handle.write(json.dumps(entry) + "\n")
                except OSError as error:
                    log.error("cannot write the trace file: %s", error)
        log.info("%s | %s | %s | %s", kind, event, who, detail)
        return entry

    def since(self, seq=0, limit=KEEP):
        with self.lock:
            return [e for e in self.entries if e["seq"] > seq][-limit:]

    def csv(self):
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(["n", "time (UTC, vessel clock)", "stopwatch s", "kind", "event", "who", "detail", "client time (UTC)", "vessel clock minus client"])
        for e in self.since(0):
            writer.writerow([e.get("n", e.get("seq", "")), e.get("time", ""), e.get("up", ""), e.get("kind", ""), e.get("event", ""),
                             e.get("who", ""), e.get("detail", ""), e.get("client_utc", ""), e.get("clock_difference", "")])
        return out.getvalue()


# ---- clients of the on-board broker, read from Mosquitto's own log (log_dest topic -> $SYS/broker/log/N)
_CONNECT = re.compile(r"New client connected from (\S+?)(?::(\d+))? as (\S+) \((?:[^)]*?u'([^']*)')?[^)]*\)")
_PATTERNS = (
    (re.compile(r"Client (\S+) closed its connection"), "disconnected", "closed its connection"),
    (re.compile(r"Client (\S+) has exceeded timeout"), "disconnected", "timeout: no sign of life"),
    (re.compile(r"Client (\S+) disconnected, not authori[sz]ed"), "refused", "wrong user or password"),
    (re.compile(r"Client (\S+) disconnected due to (.+?)\.?$"), "disconnected", None),
    (re.compile(r"Client (\S+) already connected, closing old connection"), "replaced", "same client id connected again"),
    (re.compile(r"Socket error on client (\S+), disconnecting"), "disconnected", "connection broke"),
    (re.compile(r"Client (\S+) disconnected"), "disconnected", ""),
)


def parse_broker_log(text):
    """(event, client id, address, user, detail) from one Mosquitto log line, or None."""
    text = re.sub(r"^\d+: ", "", text.strip())
    m = _CONNECT.search(text)
    if m:
        return "connected", m.group(3), m.group(1), m.group(4) or "", ""
    for pattern, event, detail in _PATTERNS:
        m = pattern.search(text)
        if m:
            return event, m.group(1), "", "", detail if detail is not None else m.group(2)
    return None
