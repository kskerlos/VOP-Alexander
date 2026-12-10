"""Data streams: every source of data the collector reads, each with its own traffic monitor.

Three kinds of stream:
    nmea     NMEA 0183 by UDP, TCP or serial
    modbus   a Modbus TCP server that is polled (reading only)
    mqtt     topics on an MQTT broker (subscribing only)

Brokers are defined once and shared: several MQTT streams can use the same broker connection, each
with its own predefined topics. The on-board broker is always there as the broker "onboard".

Streams and brokers made on the Data streams page are kept in one JSON file (streams_file). NMEA
sources written in vessel.ini are shown too, but are changed there.

Every stream keeps the last lines of its traffic in memory (what was sent, what came back, what it
meant, what went wrong) for the terminal on the page. Each line has a running number, the stopwatch
seconds since the collector started, and the UTC time as the server's clock had it.
"""
import collections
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
        key = self.manager.collector.key
        mine = self.fixed and topic.startswith(tuple("%s/%s/" % (key, part) for part in ("nav", "nmea", "modbus", "ext", "collector")))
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
        link = self.manager.brokers.get(self.settings.get("broker", ""))
        if self.settings.get("republish", True) and link and not link.fixed:
            c = self.manager.collector
            c.mqtt.publish("%s/ext/%s/%s" % (c.key, self.id, topic), payload)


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

    # ---- start
    def start(self):
        self.brokers["onboard"] = BrokerLink(self, dict(id="onboard", name="On-board broker"), client=self.collector.mqtt)
        self.brokers["onboard"].start()
        for source in self.collector.sources:         # NMEA sources from vessel.ini
            self.streams[source.label] = NmeaStream(self, dict(id=source.label, name=source.label), source=source)
        saved = {"brokers": [], "streams": []}
        if self.path and os.path.exists(self.path):
            try:
                with open(self.path) as handle:
                    saved = json.load(handle)
            except (OSError, ValueError) as error:
                log.error("cannot read %s: %s", self.path, error)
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
        log.info("data streams: %d stream(s), %d broker(s)", len(self.streams), len(self.brokers))

    def stop(self):
        for stream in list(self.streams.values()):
            stream.stop()
        for link in list(self.brokers.values()):
            link.stop()

    def save(self):
        if not self.path:
            return
        data = dict(brokers=[dict(id=b.id, name=b.name, settings=b.settings) for b in self.brokers.values() if not b.fixed],
                    streams=[s.definition() for s in self.streams.values() if not s.fixed])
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
        return dict(streams=[s.summary() for s in list(self.streams.values())], brokers=[b.summary() for b in list(self.brokers.values())])
