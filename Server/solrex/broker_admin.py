"""The on-board MQTT broker (Mosquitto on this server), seen from the collector.

Two things: the broker's own figures (version, clients, messages), read from its $SYS topics, and
the logins for the vessel's devices. The collector does not touch the broker's files. It writes the
wanted list to broker.json; a root service (tools/broker-apply.py, started by solrex-broker.path)
checks it and applies it, and reports back in broker-applied.json.
"""
import json
import logging
import os
import re
import threading
import time

from .streams import Invalid

log = logging.getLogger("broker")
SYSTEM = (("collector", "the collector: writes the vessel's data"), ("vop", "the VOP stations: read only"),
          ("link", "SOLREX Link: read only"))
RESERVED = ("nav", "nmea", "modbus", "ext", "collector", "data", "link", "vop")
NAME = re.compile(r"^[a-z0-9][a-z0-9_\-]{1,31}$")
FIGURES = {"$SYS/broker/version": "version", "$SYS/broker/uptime": "uptime", "$SYS/broker/clients/connected": "clients",
           "$SYS/broker/load/messages/received/1min": "in_per_min", "$SYS/broker/load/messages/sent/1min": "out_per_min",
           "$SYS/broker/subscriptions/count": "subscriptions", "$SYS/broker/retained messages/count": "retained"}


def _topics(text):
    topics = [t.strip() for t in (text if isinstance(text, list) else str(text or "").splitlines()) if str(t).strip()]
    for topic in topics:
        if len(topic) > 200 or "#" in topic[:-1] or re.search(r"[\x00-\x1f]", topic):
            raise Invalid("'%s' is not a valid topic" % topic[:60])
    return topics


class BrokerAdmin:
    def __init__(self, collector, path):
        self.collector = collector
        self.path = path
        self.result_path = os.path.join(os.path.dirname(path), "broker-applied.json") if path else ""
        self.lock = threading.Lock()
        self.logins, self.n = [], 0
        self.figures, self.figures_at = {}, None
        if path and os.path.exists(path):
            try:
                with open(path) as handle:
                    saved = json.load(handle)
                self.logins, self.n = list(saved.get("logins", [])), int(saved.get("n", 0))
            except (OSError, ValueError) as error:
                log.error("cannot read %s: %s", path, error)

    def on_sys(self, topic, payload):
        if topic.startswith("$SYS/broker/log/"):
            return self.collector.clients.on_log(payload)
        name = FIGURES.get(topic)
        if name:
            self.figures[name] = payload.decode("utf-8", "replace").strip()[:60]
            self.figures_at = time.monotonic()

    def _save(self):
        self.n += 1
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        temporary = self.path + ".tmp"
        with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
            json.dump(dict(n=self.n, logins=self.logins), handle, indent=1)
        os.replace(temporary, self.path)              # the root service sees the change and applies it

    def put(self, body):
        with self.lock:
            name, old = str(body.get("name") or "").strip().lower(), str(body.get("old_name") or "").strip()
            if not NAME.match(name):
                raise Invalid("the login name may have small letters, digits, _ and -, 2 to 32 characters")
            if name in [s[0] for s in SYSTEM]:
                raise Invalid("'%s' is a system login" % name)
            existing = next((l for l in self.logins if l["name"] == (old or name)), None)
            if any(l["name"] == name for l in self.logins) and (not existing or existing["name"] != name):
                raise Invalid("the login '%s' already exists" % name)
            password = str(body.get("password") or "") or (existing["password"] if existing else "")
            if len(password) < 8:
                raise Invalid("the password needs 8 characters or more")
            publish, read = _topics(body.get("publish")), _topics(body.get("read"))
            if not publish and not read:
                raise Invalid("write at least one topic the login may publish to or read")
            key = self.collector.key
            for topic in publish:
                first = topic.split("/")
                if topic in ("#", "+/#") or topic.startswith("$") or (first[0] in (key, "+", "#") and (len(first) < 2 or first[1] in RESERVED + ("#", "+"))):
                    raise Invalid("a device may not publish to '%s': those topics belong to the server. Use e.g. %s/in/%s/# or devices/%s/#" % (topic, key, name, name))
            login = dict(name=name, password=password, publish=publish, read=read, note=str(body.get("note") or "").strip()[:80])
            self.logins = [l for l in self.logins if l["name"] not in (name, old)] + [login]
            self.logins.sort(key=lambda l: l["name"])
            self._save()
            return name

    def delete(self, name):
        with self.lock:
            if not any(l["name"] == name for l in self.logins):
                raise Invalid("this login does not exist")
            self.logins = [l for l in self.logins if l["name"] != name]
            self._save()

    def summary(self):
        applied = {}
        if self.result_path and os.path.exists(self.result_path):
            try:
                with open(self.result_path) as handle:
                    applied = json.load(handle)
            except (OSError, ValueError):
                pass
        client = self.collector.mqtt
        fresh = self.figures_at is not None and time.monotonic() - self.figures_at < 120
        if self.n == 0 or applied.get("n") == self.n:
            state = "applied" if applied.get("ok", self.n == 0) else "refused"
        else:
            state = "waiting"
        return dict(connected=client.connected.is_set(), host=client.host, port=client.port, error=client.last_error or "",
                    figures=self.figures if fresh else {},
                    system=[dict(name=n, note=t) for n, t in SYSTEM],
                    logins=[dict(name=l["name"], publish=l.get("publish", []), read=l.get("read", []), note=l.get("note", "")) for l in self.logins],
                    apply=dict(state=state, text=applied.get("text", ""), utc=applied.get("utc", "")))
