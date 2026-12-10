"""Data streams: every source of data the collector reads, each with its own traffic monitor.

Three kinds of stream:
    nmea     NMEA 0183 by UDP, TCP or serial
    modbus   a Modbus TCP server that is polled (reading only)
    mqtt     topics on an MQTT broker (subscribing only)

Brokers are defined once and shared: several MQTT streams can use the same broker connection, each
with its own predefined topics. The on-board broker is always there as the broker "onboard".

Streams and brokers made on the Data streams page are kept in one JSON file (streams_file). NMEA
sources written in vessel.ini are shown too, but are changed there.

Data IDs. Every stream also keeps a list of the data it has seen in its messages (found
automatically): NMEA fields per sentence, JSON values per MQTT topic, Modbus items. Each of those
has a key inside its stream. A data ID pairs one such key of one stream with a name of your own,
e.g.  nav.heading.true  <-  stream gyro1, key HEHDT:heading.true. The value is then published
under <vessel>/data/nav/heading/true, and the ID is the handle for routing it later.

Every stream keeps the last lines of its traffic in memory (what was sent, what came back, what it
meant, what went wrong) for the terminal on the page. Each line has a running number, the stopwatch
seconds since the collector started, and the UTC time as the server's clock had it.
"""
import collections
import fnmatch
import json
import logging
import os
import re
import threading
import time

from . import modbus

log = logging.getLogger("streams")
KEEP_LINES = 600
SLUG = re.compile(r"^[a-z0-9][a-z0-9_\-]{0,23}$")
DATA_ID = re.compile(r"^[a-z0-9][a-z0-9_\-]*(\.[a-z0-9][a-z0-9_\-]*)*$")
KEEP_SIGNALS = 400
TYPES = ("nmea", "modbus", "mqtt")


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + ".%03dZ" % (time.time() % 1 * 1000)


def slug(text):
    out = re.sub(r"[^a-z0-9_\-]+", "-", str(text).strip().lower()).strip("-")[:24]
    return out or "stream"


def topic_matches(pattern, topic):
    p, t = pattern.split("/"), topic.split("/")
    for i, part in enumerate(p):
        if part == "#":
            return True
        if i >= len(t) or (part != "+" and part != t[i]):
            return False
    return len(p) == len(t)


class Settings:
    """A dict with the reading methods of a configparser section (the NMEA Source expects those)."""

    def __init__(self, values):
        self.values = {k: v for k, v in values.items() if v not in (None, "")}

    def get(self, key, fallback=None, **_kw):
        return str(self.values[key]) if key in self.values else fallback

    def getint(self, key, fallback=None):
        return int(self.values[key]) if key in self.values else fallback

    def getfloat(self, key, fallback=None):
        return float(self.values[key]) if key in self.values else fallback

    def getboolean(self, key, fallback=None):
        return str(self.values[key]).lower() in ("yes", "true", "1", "on") if key in self.values else fallback


class Traffic:
    def __init__(self, started):
        self.lines = collections.deque(maxlen=KEEP_LINES)
        self.n = 0
        self.started = started
        self.lock = threading.Lock()
        self.counts = {"rx": 0, "tx": 0, "err": 0}
        self.last_rx = None
        self._marks = collections.deque(maxlen=64)      # (stopwatch, rx count) for the rate

    def add(self, direction, text):
        now = time.monotonic()
        with self.lock:
            self.n += 1
            if direction in self.counts:
                self.counts[direction] += 1
            if direction == "rx":
                self.last_rx = now
            self.lines.append(dict(n=self.n, t=utc_now(), up=round(now - self.started, 3), dir=direction, text=str(text)[:600]))

    def since(self, n):
        with self.lock:
            return [line for line in self.lines if line["n"] > n]

    def rate(self):
        now = time.monotonic()
        with self.lock:
            self._marks.append((now, self.counts["rx"]))
            old = [m for m in self._marks if now - m[0] >= 5]
            first = old[-1] if old else self._marks[0]
            span = now - first[0]
            return round((self.counts["rx"] - first[1]) / span, 1) if span > 0.5 else 0.0


class Stream:
    kind = ""

    def __init__(self, manager, definition, fixed=False):
        self.manager = manager
        self.id = definition["id"]
        self.name = definition.get("name") or self.id
        self.settings = dict(definition.get("settings") or {})
        self.enabled = bool(definition.get("enabled", True))
        self.fixed = fixed                            # defined in vessel.ini: shown, not editable on the page
        self.traffic = Traffic(manager.started)
        self.state, self.detail = "stopped", ""
        self.signals = collections.OrderedDict()      # key -> [value, count, stopwatch]: the data found in the messages

    def observe(self, key, value):
        """One piece of data was seen in a message of this stream."""
        now = time.monotonic()
        entry = self.signals.get(key)
        if entry is None:
            if len(self.signals) >= KEEP_SIGNALS:
                return
            entry = self.signals[key] = [value, 0, now]
        entry[0], entry[1], entry[2] = value, entry[1] + 1, now
        self.manager.value(self.id, key, value)

    def start(self):
        pass

    def stop(self):
        pass

    def target(self):
        return ""

    def set_state(self, state, detail=""):
        if (state, detail) != (self.state, self.detail):
            self.state, self.detail = state, detail
            self.traffic.add("err" if state == "error" else "info", "%s%s" % (state, (": " + detail) if detail else ""))

    def definition(self, secrets=True):
        settings = dict(self.settings)
        return dict(id=self.id, name=self.name, type=self.kind, enabled=self.enabled, settings=settings)

    def summary(self):
        t = self.traffic
        now = time.monotonic()
        return dict(id=self.id, name=self.name, type=self.kind, enabled=self.enabled, fixed=self.fixed,
                    state=self.state if self.enabled else "off", detail=self.detail, target=self.target(),
                    rx=t.counts["rx"], tx=t.counts["tx"], errors=t.counts["err"], rate=t.rate(),
                    age_s=None if t.last_rx is None else round(now - t.last_rx, 1), lines=t.n,
                    settings=self.definition()["settings"])


# ------------------------------------------------------------------------ NMEA
class NmeaStream(Stream):
    kind = "nmea"

    def __init__(self, manager, definition, source=None):
        super().__init__(manager, definition, fixed=source is not None)
        self.source = source                          # a Source from vessel.ini, already running

    def start(self):
        if self.fixed or self.source:
            return
        from .collector import Source
        s = dict(self.settings)
        s["type"] = s.pop("transport", "udp")
        self.source = Source(self.id, Settings(s), self.manager.collector.on_line)
        self.manager.collector.sources = self.manager.collector.sources + [self.source]
        self.source.start()

    def stop(self):
        if self.fixed or not self.source:
            return
        self.source.halt()
        self.manager.collector.sources = [s for s in self.manager.collector.sources if s is not self.source]
        self.source = None
        self.state = "stopped"

    def target(self):
        return self.source.describe() if self.source else "%s %s" % (self.settings.get("transport", "udp"), self.settings.get("port", ""))

    def summary(self):
        if self.source:
            # green only while sentences really arrive: an open port with nothing on it is "waiting"
            age = None if self.traffic.last_rx is None else time.monotonic() - self.traffic.last_rx
            if not self.source.connected:
                state, detail = ("error" if self.source.detail else "connecting"), self.source.detail
            elif age is None:
                state, detail = "waiting", "port open, nothing received yet"
            elif age > 15:
                state, detail = "waiting", "no data any more"
            else:
                state, detail = "connected", "receiving"
            if (state, detail) != (self.state, self.detail):
                self.set_state(state, detail)
        out = super().summary()
        if self.source:
            out["errors"] = self.source.bad_checksum + self.source.garbage
        return out


# ---------------------------------------------------------------------- Modbus
class ModbusStream(Stream):
    kind = "modbus"

    def __init__(self, manager, definition):
        super().__init__(manager, definition)
        self._halt = threading.Event()
        self._thread = None
        self.values = {}

    def target(self):
        return "%s:%s unit %s" % (self.settings.get("host", "?"), self.settings.get("port", 502), self.settings.get("unit", 1))

    def start(self):
        self._halt.clear()
        self._thread = threading.Thread(target=self._run, name="modbus-" + self.id, daemon=True)
        self._thread.start()

    def stop(self):
        self._halt.set()
        self.state = "stopped"

    def _run(self):
        s = self.settings
        host, port, unit = s.get("host", ""), int(s.get("port", 502)), int(s.get("unit", 1))
        interval, timeout = max(0.1, float(s.get("interval", 1.0))), float(s.get("timeout", 3))
        order = s.get("word_order", "big")
        registers = s.get("registers") or []
        key, publish = self.manager.collector.key, self.manager.collector.mqtt.publish
        wait, transaction = 1, 0
        while not self._halt.is_set():
            sock = None
            try:
                self.set_state("connecting", "%s:%d" % (host, port))
                sock = modbus.connect(host, port, timeout)
                self.set_state("connected", "%s:%d, %d item(s) every %g s" % (host, port, len(registers), interval))
                wait = 1
                while not self._halt.is_set():
                    started = time.monotonic()
                    for item in registers:
                        if self._halt.is_set():
                            break
                        kind, value_type = item.get("kind", "holding"), item.get("type", "u16")
                        function = modbus.READ[kind]
                        count = 1 if kind in ("coil", "discrete") else modbus.WORDS.get(value_type, 1)
                        transaction = transaction % 65535 + 1
                        frame = modbus.request(transaction, unit, function, int(item["address"]), count)
                        sock.sendall(frame)
                        self.traffic.add("tx", "%s   read %s %d x%d" % (modbus.hexs(frame), kind, int(item["address"]), count))
                        answer, got, _unit, pdu = modbus.read_frame(sock)
                        while got != transaction:                     # a late answer to an earlier question
                            answer, got, _unit, pdu = modbus.read_frame(sock)
                        try:
                            value, raw = modbus.decode(modbus.payload(pdu, function), kind, value_type, order, float(item.get("scale", 1) or 1))
                        except modbus.ModbusError as error:
                            self.traffic.add("err", "%s   %s: %s" % (modbus.hexs(answer), item["name"], error))
                            continue
                        self.traffic.add("rx", "%s   %s = %s%s" % (modbus.hexs(answer), item["name"], value, (" " + item["unit"]) if item.get("unit") else ""))
                        self.values[item["name"]] = value
                        self.observe(item["name"], value)
                        publish("%s/modbus/%s/%s" % (key, self.id, item["name"]), json.dumps(
                            dict(ts=utc_now(), source=self.id, value=value, raw=raw, unit=item.get("unit") or None), separators=(",", ":")), retain=True)
                    self._halt.wait(max(0.0, interval - (time.monotonic() - started)))
            except (OSError, ValueError, KeyError) as error:
                if not self._halt.is_set():
                    self.set_state("error", str(error))
            finally:
                if sock:
                    try:
                        sock.close()
                    except OSError:
                        pass
            self._halt.wait(wait)
            wait = min(15, wait * 2)


# ------------------------------------------------------------------------ MQTT
class BrokerLink:
    """One connection to one broker, shared by all the MQTT streams that use it."""

    def __init__(self, manager, definition, client=None):
        self.manager = manager
        self.id = definition["id"]
        self.name = definition.get("name") or self.id
        self.settings = dict(definition.get("settings") or {})
        self.fixed = client is not None               # the on-board broker: the collector's own connection
        self.client = client
        self.streams = []
        self.lock = threading.Lock()

    def start(self):
        if self.client:
            self.client.on_message = self._on_message
            return
        from .mqtt import MQTTClient
        s = self.settings
        tls = bool(s.get("tls"))
        self.client = MQTTClient(s.get("host", ""), int(s.get("port") or (8883 if tls else 1883)),
                                 client_id="solrex-collector-%s-%s" % (self.manager.collector.key, self.id),
                                 username=s.get("username") or None, password=s.get("password") or None,
                                 tls=tls, tls_insecure=bool(s.get("tls_insecure")), name="streams.broker." + self.id)
        self.client.on_message = self._on_message
        self.client.on_connect = lambda _c: [st.set_state("connected", self.describe()) for st in list(self.streams)]
        self.client.on_disconnect = lambda _c: [st.set_state("error", "broker connection lost: %s" % (self.client.last_error or "?")) for st in list(self.streams)]
        self.client.start()

    def stop(self):
        if self.client and not self.fixed:
            self.client.stop()

    def describe(self):
        if self.fixed:
            return "on-board broker"
        return "%s:%s%s" % (self.settings.get("host", "?"), self.settings.get("port", ""), " TLS" if self.settings.get("tls") else "")

    def attach(self, stream):
        with self.lock:
            self.streams.append(stream)
        for topic in stream.topics():
            self.client.subscribe(topic, qos=0)
        connected = self.client.connected.is_set()
        stream.set_state("connected" if connected else "connecting", self.describe() if connected else (self.client.last_error or self.describe()))

    def detach(self, stream):
        with self.lock:
            self.streams = [s for s in self.streams if s is not stream]
            still = {t for s in self.streams for t in s.topics()}
        for topic in stream.topics():
            if topic not in still:
                self.client.unsubscribe(topic)

    def _on_message(self, topic, payload, retain):
        if self.fixed and topic.startswith("$SYS/"):
            self.manager.collector.broker_admin.on_sys(topic, payload)
            return
        key = self.manager.collector.key
        mine = self.fixed and topic.startswith(tuple("%s/%s/" % (key, part) for part in ("nav", "nmea", "modbus", "ext", "collector", "data", "vop")))
        for stream in list(self.streams):
            if any(topic_matches(pattern, topic) for pattern in stream.topics()):
                if mine:
                    continue                          # never read back what the collector itself publishes
                stream.message(topic, payload, retain)

    def summary(self):
        connected = bool(self.client and self.client.connected.is_set())
        s = {k: v for k, v in self.settings.items() if k != "password"}
        return dict(id=self.id, name=self.name, fixed=self.fixed, connected=connected, target=self.describe(),
                    error="" if connected or not self.client else (self.client.last_error or ""),
                    streams=[st.id for st in self.streams], settings=s, has_password=bool(self.settings.get("password")))


class MqttStream(Stream):
    kind = "mqtt"

    def topics(self):
        return [t for t in (self.settings.get("topics") or []) if t]

    def target(self):
        link = self.manager.brokers.get(self.settings.get("broker", ""))
        return "%s · %s" % (link.name if link else "broker missing", ", ".join(self.topics()) or "no topics")

    def start(self):
        link = self.manager.brokers.get(self.settings.get("broker", ""))
        if not link:
            self.set_state("error", "the broker '%s' does not exist" % self.settings.get("broker", ""))
            return
        if not self.topics():
            self.set_state("error", "no topics")
            return
        link.attach(self)

    def stop(self):
        link = self.manager.brokers.get(self.settings.get("broker", ""))
        if link:
            link.detach(self)
        self.state = "stopped"

    def message(self, topic, payload, retain):
        try:
            text = payload.decode("utf-8")
            if not text.isprintable():
                raise ValueError
        except (UnicodeDecodeError, ValueError):
            text = "(%d bytes) %s" % (len(payload), modbus.hexs(payload[:48]))
        self.traffic.add("rx", "%s%s   %s" % (topic, " [retained]" if retain else "", text))
        for key, value in payload_values(topic, text):
            self.observe(key, value)
        link = self.manager.brokers.get(self.settings.get("broker", ""))
        if self.settings.get("republish", True) and link and not link.fixed:
            c = self.manager.collector
            c.mqtt.publish("%s/ext/%s/%s" % (c.key, self.id, topic), payload)


def _scalar(text):
    text = text.strip()
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return {"true": True, "false": False, "on": True, "off": False}.get(text.lower(), text[:120])


def payload_values(topic, text):
    """The data in one MQTT message: (key, value) pairs. A plain payload is one value with the topic as
    its key; a JSON object gives one value per member, key  topic#member  (nested: a.b, lists: a.0)."""
    out = []
    stripped = text.strip()
    if stripped[:1] in "{[":
        try:
            def walk(node, path, depth):
                if len(out) >= 60:
                    return
                if isinstance(node, dict) and depth < 5:
                    for name, child in node.items():
                        walk(child, path + [str(name)], depth + 1)
                elif isinstance(node, list) and depth < 5:
                    for i, child in enumerate(node[:16]):
                        walk(child, path + [str(i)], depth + 1)
                elif isinstance(node, (int, float, bool)) or node is None:
                    out.append(("%s#%s" % (topic, ".".join(path)), node))
                elif isinstance(node, str):
                    out.append(("%s#%s" % (topic, ".".join(path)), node[:120]))
            walk(json.loads(stripped), [], 0)
            return out
        except ValueError:
            pass
    if "(" in stripped[:1]:                           # binary payload, shown as hex: no value
        return []
    return [(topic, _scalar(stripped))]


def nmea_values(sentence, decoded):
    """The data in one NMEA sentence. Known sentences give named values (HEHDT:heading.true); of the
    others every field that is not empty is offered by its number (IIXDR:f2)."""
    tag = sentence.talker + sentence.formatter
    out = [("%s:%s.%s" % (tag, group, field), value) for group, fields in decoded.items() for field, value in fields.items()]
    if not out:
        for i, field in enumerate(sentence.fields, 1):
            if field != "" and i <= 30:
                out.append(("%s:f%d" % (tag, i), _scalar(field)))
    return out


KINDS = {"nmea": NmeaStream, "modbus": ModbusStream, "mqtt": MqttStream}


# --------------------------------------------------------------------- manager
class Invalid(Exception):
    pass


def _port(value, default=None):
    if value in (None, "") and default is not None:
        return default
    try:
        port = int(value)
    except (TypeError, ValueError):
        raise Invalid("the port must be a number")
    if not 1 <= port <= 65535:
        raise Invalid("the port must be between 1 and 65535")
    return port


def parse_registers(text):
    """One item per line:  name, kind, address, type, scale, unit   (type, scale and unit may be left out)"""
    items, names = [], set()
    for number, line in enumerate(str(text).splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 3:
            raise Invalid("line %d: write  name, kind, address  (then type, scale, unit if needed)" % number)
        name, kind = slug(parts[0]).replace("-", "_"), parts[1].lower()
        if kind not in modbus.READ:
            raise Invalid("line %d: kind must be holding, input, coil or discrete" % number)
        try:
            address = int(parts[2], 0)
        except ValueError:
            raise Invalid("line %d: the address must be a number" % number)
        value_type = (parts[3].lower() if len(parts) > 3 and parts[3] else ("bit" if kind in ("coil", "discrete") else "u16"))
        if value_type not in modbus.WORDS:
            raise Invalid("line %d: type must be one of %s" % (number, ", ".join(modbus.WORDS)))
        try:
            scale = float(parts[4]) if len(parts) > 4 and parts[4] else 1.0
        except ValueError:
            raise Invalid("line %d: the scale must be a number" % number)
        if not 0 <= address <= 65535:
            raise Invalid("line %d: the address must be between 0 and 65535" % number)
        if name in names:
            raise Invalid("line %d: the name '%s' is used twice" % (number, name))
        names.add(name)
        items.append(dict(name=name, kind=kind, address=address, type=value_type, scale=scale, unit=parts[5] if len(parts) > 5 else ""))
    return items


class Manager:
    def __init__(self, collector, path):
        self.collector = collector
        self.path = path
        self.started = time.monotonic()
        self.lock = threading.RLock()
        self.streams = collections.OrderedDict()
        self.brokers = collections.OrderedDict()
        self.data = collections.OrderedDict()         # data id -> dict(id, name, stream, key, unit, value, count, at, sent)
        self.imported = []                            # NMEA sections of vessel.ini already taken over as streams
        self._index = {}                              # (stream, key) -> [data points]; rebuilt when the list changes
        self._patterns = []                           # data points whose key has * or ?

    # ---- data ids
    def _reindex(self):
        index, patterns = {}, []
        for point in self.data.values():
            if any(c in point["key"] for c in "*?["):
                patterns.append(point)
            else:
                index.setdefault((point["stream"], point["key"]), []).append(point)
        self._index, self._patterns = index, patterns

    def value(self, stream, key, value):
        """Called for every piece of data a stream sees: passes it on to the data IDs that want it."""
        points = self._index.get((stream, key), ())
        if self._patterns:
            points = list(points) + [p for p in self._patterns if p["stream"] == stream and fnmatch.fnmatchcase(key, p["key"])]
        if not points:
            return
        now = time.monotonic()
        for point in points:
            changed = point.get("value") != value
            point["value"], point["count"], point["at"] = value, point.get("count", 0) + 1, now
            if changed or now - point.get("sent", 0) >= 1.0:            # at once when it changes, else once a second
                point["sent"] = now
                c = self.collector
                c.mqtt.publish("%s/data/%s" % (c.key, point["id"].replace(".", "/")), json.dumps(
                    dict(ts=utc_now(), id=point["id"], value=value, unit=point.get("unit") or None, stream=stream), separators=(",", ":")), retain=True)

    def suggest_id(self, stream, key):
        """A proposal for the data ID of one key: by meaning where it is known, else by where it comes from."""
        kind = self.streams[stream].kind if stream in self.streams else ""
        if kind == "nmea" and ":" in key:
            tag, field = key.split(":", 1)
            base = "nav." + field if "." in field else "%s.%s.%s" % (stream, tag[2:] or tag, field)
        elif kind == "mqtt":
            base = key.replace("#", ".").replace("/", ".")
        else:
            base = "%s.%s" % (stream, key)
        base = ".".join(p for p in (re.sub(r"[^a-z0-9_\-]+", "_", part.lower()).strip("_") for part in base.split(".")) if p)[:60] or "data"
        if base in self.data and self.data[base]["stream"] != stream:
            base = ("%s.%s" % (base, re.sub(r"[^a-z0-9_\-]+", "_", stream.lower())))[:64]
        return base

    def signals(self, stream_id):
        stream = self.streams.get(stream_id)
        if not stream:
            return []
        now = time.monotonic()
        taken = {}
        for point in self.data.values():
            if point["stream"] == stream_id:
                taken.setdefault(point["key"], []).append(point["id"])
        return [dict(key=key, value=entry[0], count=entry[1], age_s=round(now - entry[2], 1),
                     ids=taken.get(key, []) + [p["id"] for p in self._patterns if p["stream"] == stream_id and fnmatch.fnmatchcase(key, p["key"])],
                     suggest=self.suggest_id(stream_id, key)) for key, entry in list(stream.signals.items())]

    def suggestions(self, limit=300):
        """Everything found in all streams that has no data ID yet."""
        out = []
        for stream in list(self.streams.values()):
            for item in self.signals(stream.id):
                if not item["ids"]:
                    out.append(dict(item, stream=stream.id, stream_name=stream.name, type=stream.kind))
                    if len(out) >= limit:
                        return out
        return out

    def put_data(self, body):
        with self.lock:
            identity = str(body.get("id") or "").strip().lower()
            old = str(body.get("old_id") or "").strip()
            if not DATA_ID.match(identity) or len(identity) > 64:
                raise Invalid("the ID may have small letters, digits, _ and -, in parts joined by dots, e.g. nav.heading.true")
            if identity in self.data and identity != old:
                raise Invalid("the ID '%s' is already used" % identity)
            stream, key = str(body.get("stream") or ""), str(body.get("key") or "").strip()[:300]
            if stream not in self.streams:
                raise Invalid("choose the stream the data comes from")
            if not key:
                raise Invalid("the key (which data of the stream) is needed")
            point = dict(id=identity, name=str(body.get("name") or "").strip()[:60], stream=stream, key=key, unit=str(body.get("unit") or "").strip()[:16])
            if old and old in self.data and old != identity:
                del self.data[old]
            previous = self.data.get(identity)
            if previous and (previous["stream"], previous["key"]) == (stream, key):
                point.update({k: previous[k] for k in ("value", "count", "at") if k in previous})
            self.data[identity] = point
            self._reindex()
            self.save()
            return identity

    def delete_data(self, identity):
        with self.lock:
            if identity not in self.data:
                raise Invalid("this data ID does not exist")
            del self.data[identity]
            self._reindex()
            self.save()
            c = self.collector
            c.mqtt.publish("%s/data/%s" % (c.key, identity.replace(".", "/")), b"", retain=True)       # take the kept value off the broker

    def data_list(self):
        now = time.monotonic()
        return [dict(id=p["id"], name=p.get("name", ""), stream=p["stream"], key=p["key"], unit=p.get("unit", ""),
                     value=p.get("value"), count=p.get("count", 0), age_s=None if "at" not in p else round(now - p["at"], 1),
                     stream_name=self.streams[p["stream"]].name if p["stream"] in self.streams else None) for p in list(self.data.values())]

    # ---- start
    def start(self):
        self.brokers["onboard"] = BrokerLink(self, dict(id="onboard", name="On-board broker"), client=self.collector.mqtt)
        self.brokers["onboard"].start()
        self.collector.mqtt.subscribe("$SYS/broker/#")              # the broker's own figures, for the page
        saved = {"brokers": [], "streams": []}
        if self.path and os.path.exists(self.path):
            try:
                with open(self.path) as handle:
                    saved = json.load(handle)
            except (OSError, ValueError) as error:
                log.error("cannot read %s: %s", self.path, error)
        # NMEA sources written in vessel.ini are taken over once and are ordinary, editable streams from then on
        self.imported = list(saved.get("imported", []))
        taken_over = False
        for name, section in self.collector.ini_sources():
            if name in self.imported:
                continue
            self.imported.append(name)
            taken_over = True
            if any(d.get("id") == name for d in saved.get("streams", [])):
                continue
            settings = {k: section.get(k) for k in ("bind", "port", "host", "device", "baud", "roles", "priority", "multicast", "interface", "from") if section.get(k)}
            settings["transport"] = (section.get("type") or "udp").strip().lower()
            saved.setdefault("streams", []).append(dict(id=name, name=name, type="nmea", enabled=True, settings=settings))
        for definition in saved.get("brokers", []):
            if definition.get("id") and definition["id"] not in self.brokers:
                self.brokers[definition["id"]] = BrokerLink(self, definition)
                self.brokers[definition["id"]].start()
        for definition in saved.get("streams", []):
            if definition.get("id") and definition["id"] not in self.streams and definition.get("type") in KINDS:
                stream = KINDS[definition["type"]](self, definition)
                self.streams[stream.id] = stream
                if stream.enabled:
                    stream.start()
        for point in saved.get("data", []):
            if point.get("id") and point.get("stream") and point.get("key"):
                self.data[point["id"]] = dict(id=point["id"], name=point.get("name", ""), stream=point["stream"], key=point["key"], unit=point.get("unit", ""))
        self._reindex()
        if taken_over:
            try:
                self.save()
            except OSError as error:
                log.error("cannot save %s: %s", self.path, error)
        log.info("data streams: %d stream(s), %d broker(s), %d data ID(s)", len(self.streams), len(self.brokers), len(self.data))

    def stop(self):
        for stream in list(self.streams.values()):
            stream.stop()
        for link in list(self.brokers.values()):
            link.stop()

    def save(self):
        if not self.path:
            return
        data = dict(brokers=[dict(id=b.id, name=b.name, settings=b.settings) for b in self.brokers.values() if not b.fixed],
                    streams=[s.definition() for s in self.streams.values() if not s.fixed], imported=self.imported,
                    data=[dict(id=p["id"], name=p.get("name", ""), stream=p["stream"], key=p["key"], unit=p.get("unit", "")) for p in self.data.values()])
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        temporary = self.path + ".tmp"
        with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
            json.dump(data, handle, indent=1)
        os.replace(temporary, self.path)

    # ---- traffic of NMEA lines (called by the collector)
    def nmea_line(self, source, direction, text):
        stream = self.streams.get(source)
        if stream:
            stream.traffic.add(direction, text)

    def nmea_data(self, source, sentence, decoded):
        stream = self.streams.get(source)
        if stream:
            for key, value in nmea_values(sentence, decoded):
                stream.observe(key, value)

    # ---- changes from the page
    def _new_id(self, wanted, taken):
        base = slug(wanted)
        candidate, i = base, 2
        while candidate in taken:
            candidate = "%s-%d" % (base[:21], i)
            i += 1
        return candidate

    def put_broker(self, body):
        with self.lock:
            existing = self.brokers.get(str(body.get("id") or ""))
            if existing and existing.fixed:
                raise Invalid("the on-board broker is set in vessel.ini")
            name = str(body.get("name") or "").strip()[:40]
            host = str(body.get("host") or "").strip()[:200]
            if not name or not host:
                raise Invalid("name and host are needed")
            tls = bool(body.get("tls"))
            settings = dict(host=host, port=_port(body.get("port"), 8883 if tls else 1883), tls=tls, tls_insecure=bool(body.get("tls_insecure")),
                            username=str(body.get("username") or "").strip()[:100],
                            password=str(body.get("password") or "")[:200] or (existing.settings.get("password", "") if existing else ""))
            if body.get("clear_password"):
                settings["password"] = ""
            identity = existing.id if existing else self._new_id(name, self.brokers)
            users = [s for s in self.streams.values() if s.kind == "mqtt" and s.settings.get("broker") == identity]
            for stream in users:
                stream.stop()
            if existing:
                existing.stop()
            self.brokers[identity] = BrokerLink(self, dict(id=identity, name=name, settings=settings))
            self.brokers[identity].start()
            for stream in users:
                if stream.enabled:
                    stream.start()
            self.save()
            return identity

    def delete_broker(self, identity):
        with self.lock:
            link = self.brokers.get(identity)
            if not link or link.fixed:
                raise Invalid("this broker cannot be removed")
            users = [s.name for s in self.streams.values() if s.kind == "mqtt" and s.settings.get("broker") == identity]
            if users:
                raise Invalid("still used by: %s" % ", ".join(users))
            link.stop()
            del self.brokers[identity]
            self.save()

    def put_stream(self, body):
        with self.lock:
            existing = self.streams.get(str(body.get("id") or ""))
            if existing and existing.fixed:
                raise Invalid("this stream is defined in vessel.ini; change it there")
            kind = existing.kind if existing else str(body.get("type") or "")
            if kind not in KINDS:
                raise Invalid("type must be nmea, modbus or mqtt")
            name = str(body.get("name") or "").strip()[:40]
            if not name:
                raise Invalid("the stream needs a name")
            if kind == "nmea":
                transport = str(body.get("transport") or "udp")
                if transport == "udp":
                    settings = dict(transport="udp", bind=str(body.get("bind") or "0.0.0.0").strip(), port=_port(body.get("port")))
                elif transport == "tcp":
                    if not str(body.get("host") or "").strip():
                        raise Invalid("the host is needed")
                    settings = dict(transport="tcp", host=str(body["host"]).strip(), port=_port(body.get("port")))
                elif transport == "serial":
                    if not str(body.get("device") or "").strip():
                        raise Invalid("the device is needed, e.g. /dev/ttyUSB0")
                    settings = dict(transport="serial", device=str(body["device"]).strip(), baud=int(body.get("baud") or 4800))
                else:
                    raise Invalid("transport must be udp, tcp or serial")
                roles = [r for r in re.split(r"[,\s]+", str(body.get("roles") or "")) if r in ("position", "motion", "time", "heading", "wind")]
                settings["roles"] = ", ".join(roles)
                settings["priority"] = int(body.get("priority") or 10)
            elif kind == "modbus":
                if not str(body.get("host") or "").strip():
                    raise Invalid("the host is needed")
                registers = parse_registers(body.get("registers") or "")
                if not registers:
                    raise Invalid("write at least one item to read")
                try:
                    unit, interval = int(body.get("unit") or 1), float(body.get("interval") or 1)
                except ValueError:
                    raise Invalid("unit and interval must be numbers")
                if not 0 <= unit <= 255:
                    raise Invalid("the unit must be between 0 and 255")
                settings = dict(host=str(body["host"]).strip()[:200], port=_port(body.get("port"), 502), unit=unit,
                                interval=min(3600.0, max(0.1, interval)), timeout=3,
                                word_order="little" if body.get("word_order") == "little" else "big", registers=registers)
            else:
                broker = str(body.get("broker") or "")
                if broker not in self.brokers:
                    raise Invalid("choose a broker")
                topics = [t.strip() for t in str(body.get("topics") or "").splitlines() if t.strip()]
                if not topics:
                    raise Invalid("write at least one topic")
                for topic in topics:
                    if len(topic) > 200 or "#" in topic[:-1] or (topic.endswith("#") and len(topic) > 1 and topic[-2] != "/"):
                        raise Invalid("'%s' is not a valid topic filter" % topic)
                settings = dict(broker=broker, topics=topics, republish=bool(body.get("republish", True)))
            identity = existing.id if existing else self._new_id(name, self.streams)
            if existing:
                existing.stop()
            stream = KINDS[kind](self, dict(id=identity, name=name, type=kind, settings=settings,
                                            enabled=bool(body.get("enabled", existing.enabled if existing else True))))
            if existing:
                stream.signals = existing.signals
                stream.traffic = existing.traffic        # keep the terminal's history over an edit
                stream.traffic.add("info", "settings changed")
            self.streams[identity] = stream
            if stream.enabled:
                stream.start()
            self.save()
            return identity

    def delete_stream(self, identity):
        with self.lock:
            stream = self.streams.get(identity)
            if not stream or stream.fixed:
                raise Invalid("this stream cannot be removed here")
            users = [p["id"] for p in self.data.values() if p["stream"] == identity]
            if users:
                raise Invalid("data IDs still use this stream: %s" % ", ".join(users[:6]))
            stream.stop()
            del self.streams[identity]
            self.save()

    def enable_stream(self, identity, enabled):
        with self.lock:
            stream = self.streams.get(identity)
            if not stream or stream.fixed:
                raise Invalid("this stream cannot be switched here")
            if stream.enabled != bool(enabled):
                stream.enabled = bool(enabled)
                if stream.enabled:
                    stream.traffic.add("info", "switched on")
                    stream.start()
                else:
                    stream.stop()
                    stream.traffic.add("info", "switched off")
                self.save()

    def summary(self):
        out = []
        for stream in list(self.streams.values()):
            item = stream.summary()
            item["signals"] = len(stream.signals)
            item["ids"] = sum(1 for p in self.data.values() if p["stream"] == stream.id)
            out.append(item)
        return dict(streams=out, brokers=[b.summary() for b in list(self.brokers.values())], data=self.data_list())
