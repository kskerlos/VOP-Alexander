"""The clients of the on-board broker: who connects, since when, and how well they stay connected.

Mosquitto publishes its own log on $SYS/broker/log/# (log_dest topic, set by setup-broker.sh). The
collector reads the connect and disconnect lines from it and keeps one record per client name
(the MQTT client ID the device gives itself): login, address, first seen, connections, how each
connection ended, and a verdict on whether the client has trouble staying connected.

The records are kept in broker-clients.json, so "first seen" and the counts survive a restart.
Times are UTC from the server's clock; durations and the "last hour" window come from the stopwatch
(time.monotonic), so a clock that jumps does not disturb them.
"""
import collections
import json
import logging
import os
import re
import threading
import time

log = logging.getLogger("clients")
CONNECT = re.compile(r"New client connected from (\S+?)(?::(\d+))? as (.+) \(p(\d+), c(\d+), k(\d+)(?:, u'(.*)')?\)\.?\s*$")
OPENED = re.compile(r"New connection from (\S+?)(?::\d+)? on port \d+\.?\s*$")
# how a connection ended: (pattern, cause). The order matters: the plain "disconnected." comes last.
ENDS = ((re.compile(r"Client (.+) already connected, closing old connection\.?\s*$"), "takeover"),
        (re.compile(r"Client (.+) has exceeded timeout, disconnecting\.?\s*$"), "timeout"),
        (re.compile(r"Client (.+) closed its connection\.?\s*$"), "closed"),
        (re.compile(r"Client (.+) disconnected, not authorised\.?\s*$"), "refused"),
        (re.compile(r"Client (.+?) (?:has )?been disconnected by administrative action\.?\s*$"), "admin"),
        (re.compile(r"Client (.+) disconnected due to (.+?)\.?\s*$"), "error"),
        (re.compile(r"Client (.+) disconnected: (.+?)\.?\s*$"), "error"),
        (re.compile(r"Socket error on client (.+), disconnecting\.?\s*$"), "socket"),
        (re.compile(r"Bad socket read/write on client (.+?): (.+?)\.?\s*$"), "socket"),
        (re.compile(r"Client (.+) disconnected\.?\s*$"), "clean"))
CAUSES = {"clean": "said goodbye and disconnected", "closed": "closed the connection without goodbye", "timeout": "went silent: keep-alive time passed",
          "socket": "network error", "takeover": "pushed out by another connection with the same name", "admin": "disconnected by the broker",
          "error": "protocol error", "refused": "refused: not authorised"}
UNEXPECTED = ("closed", "timeout", "socket", "takeover", "error")
HOUR, EVENTS, LIMIT = 3600.0, 40, 400


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


class Clients:
    def __init__(self, collector, path):
        self.collector = collector
        self.path = path
        self.lock = threading.Lock()
        self.clients = collections.OrderedDict()      # client name -> record (plain dict, saved as it is)
        self.live = {}                                # client name -> dict(since=monotonic, drops=[monotonic], connects=[monotonic])
        self.refused = dict(count=0, utc="", address="")
        self.last_opened = ""
        self.lines = 0                                # log lines of the broker read since the start
        self.dirty, self.saved_at = False, time.monotonic()
        if path and os.path.exists(path):
            try:
                with open(path) as handle:
                    saved = json.load(handle)
                for record in saved.get("clients", []):
                    if record.get("id"):
                        if record.get("connected"):       # not seen leaving, but the collector was not watching meanwhile
                            record["connected"], record["unconfirmed"] = False, True
                        self.clients[record["id"]] = record
                self.refused.update(saved.get("refused", {}))
            except (OSError, ValueError) as error:
                log.error("cannot read %s: %s", path, error)

    # --- the broker's log
    def on_log(self, payload):
        text = payload.decode("utf-8", "replace").strip()
        text = re.sub(r"^\d{9,}: ", "", text)
        with self.lock:
            self.lines += 1
            found = CONNECT.search(text)
            if found:
                address, _port, name, protocol, clean, keepalive, user = found.groups()
                return self._connected(name, address, user or "", int(protocol), clean == "1", int(keepalive))
            for pattern, cause in ENDS:
                found = pattern.search(text)
                if found:
                    detail = found.group(2) if pattern.groups > 1 else ""
                    return self._ended(found.group(1), cause, detail)
            found = OPENED.search(text)
            if found:
                self.last_opened = found.group(1)

    def own(self, name, user):
        """The collector's own connection: it cannot read its own connect line (it subscribes after connecting)."""
        with self.lock:
            if not self.clients.get(name, {}).get("connected"):
                self._connected(name, "this server", user, 4, True, 0)

    def _record(self, name):
        record = self.clients.get(name)
        if record is None:
            if len(self.clients) >= LIMIT:            # a device that makes up a new name each time must not fill the list
                gone = next((k for k, r in self.clients.items() if not r.get("connected")), None)
                if gone is None:
                    return None
                del self.clients[gone]
                self.live.pop(gone, None)
            record = self.clients[name] = dict(id=name, login="", address="", first_seen=utc(), last_connect="", last_end="", last_cause="", last_detail="",
                                               connected=False, connects=0, ends={}, connected_s=0.0, longest_s=0.0, shortest_s=None, events=[])
        return record

    def _event(self, record, kind, text):
        record["events"] = (record.get("events", []) + [dict(utc=utc(), kind=kind, text=text)])[-EVENTS:]
        self.dirty = True

    def _connected(self, name, address, user, protocol, clean, keepalive):
        record = self._record(name)
        if record is None:
            return
        now = time.monotonic()
        live = self.live.setdefault(name, dict(since=None, drops=[], connects=[]))
        if record.get("connected") and live["since"] is not None:      # connected again with no end seen in between
            self._close(record, live, now)
        changed = [t for t, old, new in (("address", record["address"], address), ("login", record["login"], user)) if old and old != new]
        record.update(login=user, address=address, protocol={3: "3.1", 4: "3.1.1", 5: "5"}.get(protocol, str(protocol)), clean=clean, keepalive=keepalive,
                      connected=True, unconfirmed=False, last_connect=utc(), connects=record.get("connects", 0) + 1)
        live["since"] = now
        live["connects"] = [t for t in live["connects"] if now - t < HOUR] + [now]
        self._event(record, "connect", "connected from %s%s%s" % (address, " as login " + user if user else "", " (%s changed)" % " and ".join(changed) if changed else ""))

    def _close(self, record, live, now):
        if live.get("since") is not None:
            lasted = now - live["since"]
            record["connected_s"] = record.get("connected_s", 0.0) + lasted
            record["longest_s"] = max(record.get("longest_s", 0.0), lasted)
            record["shortest_s"] = lasted if record.get("shortest_s") is None else min(record["shortest_s"], lasted)
            live["since"] = None
            return lasted
        return None

    def _ended(self, name, cause, detail):
        if name == "<unknown>" or cause == "refused":
            if cause == "refused":
                self.refused = dict(count=self.refused.get("count", 0) + 1, utc=utc(), address=self.last_opened)
                self.dirty = True
            return                                       # a connection that never gave a name: port checks, wrong passwords
        record = self.clients.get(name)
        if record is None:                               # connected before the collector watched: known from now on
            record = self._record(name)
            if record is None:
                return
        now = time.monotonic()
        live = self.live.setdefault(name, dict(since=None, drops=[], connects=[]))
        lasted = self._close(record, live, now)
        if cause == "takeover":                          # the old connection is closed; the new one's connect line follows
            record["ends"]["takeover"] = record["ends"].get("takeover", 0) + 1
            live["drops"] = [t for t in live["drops"] if now - t < HOUR] + [now]
            record.update(last_end=utc(), last_cause=cause, last_detail=detail)
            return self._event(record, cause, CAUSES[cause])
        if not record.get("connected") and not record.get("unconfirmed") and lasted is None and record.get("last_cause") == "takeover":
            return                                       # the second line about the connection that was already pushed out
        record["ends"][cause] = record["ends"].get(cause, 0) + 1
        if cause in UNEXPECTED:
            live["drops"] = [t for t in live["drops"] if now - t < HOUR] + [now]
        record.update(connected=False, unconfirmed=False, last_end=utc(), last_cause=cause, last_detail=detail)
        self._event(record, cause, CAUSES[cause] + (": " + detail if detail else "") + (" after %s" % span(lasted) if lasted is not None else ""))

    # --- for the page
    def summary(self):
        now = time.monotonic()
        out = []
        with self.lock:
            for name, r in self.clients.items():
                live = self.live.get(name, {})
                drops = [t for t in live.get("drops", []) if now - t < HOUR]
                connects = [t for t in live.get("connects", []) if now - t < HOUR]
                ends = r.get("ends", {})
                total = sum(ends.get(c, 0) for c in UNEXPECTED)
                session = now - live["since"] if r.get("connected") and live.get("since") is not None else None
                worst = max(UNEXPECTED, key=lambda c: ends.get(c, 0)) if total else ""
                if len(drops) >= 3 or len([t for t in connects if now - t < 600]) >= 4:
                    level, verdict = "bad", "unstable: lost %d time%s in the last hour" % (len(drops), "" if len(drops) == 1 else "s")
                elif drops:
                    level, verdict = "warn", "lost %d time%s in the last hour" % (len(drops), "" if len(drops) == 1 else "s")
                elif r.get("connected"):
                    level, verdict = "ok", "stable" if total == 0 else "stable now, lost %d time%s before" % (total, "" if total == 1 else "s")
                elif r.get("unconfirmed"):
                    level, verdict = "", "not seen since the collector restarted"
                elif r.get("last_cause") in UNEXPECTED:
                    level, verdict = "warn", "lost and not back"
                else:
                    level, verdict = "", "disconnected"
                if worst and level in ("bad", "warn"):
                    verdict += " · mostly: " + CAUSES[worst]
                if ends.get("takeover"):
                    verdict += " · two devices may be using this name"
                out.append(dict(id=name, login=r.get("login", ""), address=r.get("address", ""), protocol=r.get("protocol", ""), keepalive=r.get("keepalive", 0),
                                connected=bool(r.get("connected")), unconfirmed=bool(r.get("unconfirmed")), session_s=session,
                                first_seen=r.get("first_seen", ""), last_connect=r.get("last_connect", ""), last_end=r.get("last_end", ""),
                                last_cause=CAUSES.get(r.get("last_cause", ""), ""), connects=r.get("connects", 0), ends=dict(ends), lost=total, lost_hour=len(drops),
                                connects_hour=len(connects), longest_s=max(r.get("longest_s", 0.0), session or 0.0), shortest_s=r.get("shortest_s"),
                                level=level, verdict=verdict, events=list(reversed(r.get("events", [])))))
            refused, lines = dict(self.refused), self.lines
        out.sort(key=lambda c: ({"bad": 0, "warn": 1}.get(c["level"], 2), not c["connected"], c["id"]))
        self.save()
        return dict(list=out, refused=refused, log_lines=lines)

    def forget(self, name):
        with self.lock:
            record = self.clients.get(name)
            if record is None:
                return False
            del self.clients[name]
            self.live.pop(name, None)
            self.dirty = True
        self.save(now=True)
        return True

    def save(self, now=False):
        with self.lock:
            if not self.path or not self.dirty or (not now and time.monotonic() - self.saved_at < 10):
                return
            self.dirty, self.saved_at = False, time.monotonic()
            running = time.monotonic()
            records = []
            for name, record in self.clients.items():         # the time of a connection still open counts up to this moment
                copy = dict(record)
                since = self.live.get(name, {}).get("since")
                if copy.get("connected") and since is not None:
                    copy["longest_s"] = max(copy.get("longest_s", 0.0), running - since)
                records.append(copy)
            data = dict(saved=utc(), refused=self.refused, clients=records)
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            temporary = self.path + ".tmp"
            with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
                json.dump(data, handle, indent=1)
            os.replace(temporary, self.path)
        except OSError as error:
            log.error("cannot save %s: %s", self.path, error)


def span(seconds):
    seconds = max(0, int(seconds))
    days, hours, minutes = seconds // 86400, seconds % 86400 // 3600, seconds % 3600 // 60
    return "%dd %dh" % (days, hours) if days else "%dh %dm" % (hours, minutes) if hours else "%dm %ds" % (minutes, seconds % 60) if minutes else "%ds" % seconds
