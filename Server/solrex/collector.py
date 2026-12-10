"""SOLREX collector: gathers the vessel's data streams on the server and publishes them on MQTT.

First version: NMEA 0183 from GPS, gyrocompass and wind stations, arriving by UDP, TCP or serial.
The collector only listens. It never writes to a source (serial ports are opened read-only and
nothing is ever sent on a TCP link to an instrument).

Published under <vessel key>/ :
    nmea/raw/<source>            every valid sentence as received (not retained)
    nmea/<source>/<group>        decoded values of that one source            (retained JSON)
    nav/<group>                  the selected source for that group           (retained JSON)
    collector/status             health of the collector and of each source   (retained JSON, last will)
groups: position, motion, time, heading, wind

Run:  python3 -m solrex.collector --config /etc/solrex/vessel.ini
"""
import argparse
import datetime
import json
import logging
import os
import select
import signal
import socket
import threading
import time

from . import __version__, config, nmea
from .broker_admin import BrokerAdmin
from .clients import Clients
from .users import Users
from .userweb import UserWeb
from .streams import Manager
from .web import Web

GROUPS = ("position", "motion", "time", "heading", "wind")
# a source can only be selected for a group when it delivers at least one of these
KEY_FIELDS = {
    "position": ("lat",), "motion": ("sog_kn", "cog_true"), "time": ("utc",),
    "heading": ("true", "magnetic"),
    "wind": ("apparent_angle", "true_angle", "direction_true", "apparent_speed_kn", "true_speed_kn"),
}
log = logging.getLogger("collector")


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# ------------------------------------------------------------------ sources
class Source(threading.Thread):
    """One NMEA input. Reconnects for ever; hands complete lines to `sink(source, line)`."""

    def __init__(self, name, section, sink):
        super().__init__(name="nmea-" + name, daemon=True)
        self.label = name
        self.kind = section.get("type", "udp").strip().lower()
        self.section = section
        self.roles = [r for r in config.csv(section.get("roles", "")) if r in GROUPS] or list(GROUPS)
        self.priority = section.getint("priority", fallback=10)
        self.sink = sink
        self.connected = False
        self.detail = ""
        self.sentences = self.bad_checksum = self.garbage = 0
        self.last_seen = None
        self._buffer = b""
        self._halt = threading.Event()

    def halt(self):
        self._halt.set()

    def describe(self):
        s = self.section
        if self.kind == "udp":
            return "udp %s:%s" % (s.get("bind", "0.0.0.0"), s.get("port", ""))
        if self.kind == "tcp":
            return "tcp %s:%s" % (s.get("host", ""), s.get("port", ""))
        return "serial %s %s" % (s.get("device", ""), s.get("baud", "4800"))

    def _feed(self, data):
        self._buffer += data
        if len(self._buffer) > 8192 and b"\n" not in self._buffer:
            self._buffer = b""                # noise without line ends: do not let it grow
            self.garbage += 1
        while b"\n" in self._buffer:
            line, self._buffer = self._buffer.split(b"\n", 1)
            text = line.decode("ascii", "replace").strip()
            if text:
                self.sink(self, text)

    def run(self):
        wait = 1
        while not self._halt.is_set():
            try:
                self._buffer = b""
                {"udp": self._udp, "tcp": self._tcp, "serial": self._serial}[self.kind]()
                wait = 1
            except KeyError:
                self.detail = "unknown type '%s'" % self.kind
                log.error("source %s: %s", self.label, self.detail)
                return
            except (OSError, ValueError) as error:
                self.detail = str(error)
                if self.connected or wait == 1:
                    log.warning("source %s (%s): %s", self.label, self.describe(), error)
            self.connected = False
            self._halt.wait(wait)
            wait = min(15, wait * 2)

    def _udp(self):
        s = self.section
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            sock.bind((s.get("bind", "0.0.0.0").strip(), s.getint("port")))
            group = s.get("multicast", "").strip()
            if group:
                member = socket.inet_aton(group) + socket.inet_aton(s.get("interface", "0.0.0.0").strip())
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, member)
            sock.settimeout(1.0)
            only = s.get("from", "").strip()          # optional: accept one sender only
            self.connected, self.detail = True, "listening"
            while not self._halt.is_set():
                try:
                    data, sender = sock.recvfrom(4096)
                except socket.timeout:
                    continue
                if only and sender[0] != only:
                    continue
                self._feed(data + b"\n")
        finally:
            sock.close()

    def _tcp(self):
        s = self.section
        silent_limit = s.getfloat("silent_seconds", fallback=30)
        sock = socket.create_connection((s.get("host").strip(), s.getint("port")), timeout=8)
        try:
            sock.shutdown(socket.SHUT_WR)             # read-only: we can never send to the instrument
        except OSError:
            pass
        try:
            sock.settimeout(1.0)
            self.connected, self.detail = True, "connected"
            log.info("source %s: connected to %s", self.label, self.describe())
            quiet_since = time.monotonic()
            while not self._halt.is_set():
                try:
                    data = sock.recv(4096)
                except socket.timeout:
                    if time.monotonic() - quiet_since > silent_limit:
                        raise OSError("no data for %.0f s, reconnecting" % silent_limit)
                    continue
                if not data:
                    raise OSError("closed by the other side")
                quiet_since = time.monotonic()
                self._feed(data)
        finally:
            sock.close()

    def _serial(self):
        import termios
        s = self.section
        baud = s.getint("baud", fallback=4800)
        speed = getattr(termios, "B%d" % baud, None)
        if speed is None:
            raise ValueError("baud rate %s is not supported" % baud)
        fd = os.open(s.get("device").strip(), os.O_RDONLY | os.O_NOCTTY | os.O_NONBLOCK)
        try:
            attrs = termios.tcgetattr(fd)
            attrs[0] = termios.IGNPAR                                   # input: raw
            attrs[1] = 0                                                # output: nothing
            attrs[2] = termios.CS8 | termios.CREAD | termios.CLOCAL     # 8N1, ignore modem lines
            attrs[3] = 0                                                # no echo, no line editing
            attrs[4] = attrs[5] = speed
            attrs[6][termios.VMIN], attrs[6][termios.VTIME] = 0, 0
            termios.tcsetattr(fd, termios.TCSANOW, attrs)
            self.connected, self.detail = True, "open"
            log.info("source %s: %s open", self.label, self.describe())
            while not self._halt.is_set():
                ready, _, _ = select.select([fd], [], [], 1.0)
                if not ready:
                    continue
                data = os.read(fd, 4096)
                if not data:
                    raise OSError("serial device gone")
                self._feed(data)
        finally:
            os.close(fd)


# ------------------------------------------------------------- raw log, forward
class RawLog:
    """One text file per UTC day:  <time> <source> <sentence>"""

    def __init__(self, folder, keep_days):
        self.folder, self.keep_days = folder, keep_days
        self._day, self._file, self._lock = None, None, threading.Lock()
        os.makedirs(folder, exist_ok=True)

    def write(self, source, line):
        now = utc_now()
        with self._lock:
            if now[:10] != self._day:
                if self._file:
                    self._file.close()
                self._day = now[:10]
                self._file = open(os.path.join(self.folder, "nmea-%s.log" % self._day), "a", buffering=1 << 16)
                self._clean()
            self._file.write("%s %s %s\n" % (now, source, line))

    def flush(self):
        with self._lock:
            if self._file:
                self._file.flush()

    def _clean(self):
        if self.keep_days <= 0:
            return
        limit = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=self.keep_days)).strftime("%Y-%m-%d")
        for name in os.listdir(self.folder):
            if name.startswith("nmea-") and name.endswith(".log") and name[5:15] < limit:
                try:
                    os.remove(os.path.join(self.folder, name))
                except OSError:
                    pass


class Forwarder(threading.Thread):
    """Serves all valid sentences on one TCP port, so a VOP station reads the server, not each device.
    Whatever a client sends is thrown away."""

    def __init__(self, bind, port):
        super().__init__(name="nmea-forward", daemon=True)
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((bind, port))
        self.server.listen(16)
        self.port = self.server.getsockname()[1]
        self.clients, self._lock = [], threading.Lock()

    def run(self):
        while True:
            try:
                client, address = self.server.accept()
            except OSError:
                return
            client.setblocking(False)
            with self._lock:
                self.clients.append(client)
            log.info("forward: %s connected (%d clients)", address[0], len(self.clients))

    def send(self, line):
        if not self.clients:
            return
        data = line.encode("ascii", "replace") + b"\r\n"
        with self._lock:
            for client in list(self.clients):
                try:
                    try:
                        while client.recv(4096):      # discard anything a client sends
                            pass
                        raise OSError("client closed")
                    except BlockingIOError:
                        pass
                    if client.send(data) != len(data):
                        raise OSError("client too slow")
                except OSError:                       # includes a full buffer: drop slow clients
                    self.clients.remove(client)
                    client.close()


# ---------------------------------------------------------------- collector
class Collector:
    def __init__(self, cfg):
        self.cfg = cfg
        self.key = config.vessel_key(cfg)
        c = cfg["collector"] if cfg.has_section("collector") else {}
        get = lambda name, default: c.get(name, default) if c else default
        self.stale = float(get("stale_seconds", "10"))
        self.interval = float(get("publish_interval", "1.0"))
        self.raw_topics = str(get("raw_topics", "yes")).strip().lower() in ("yes", "true", "1", "on")
        folder = str(get("raw_log_dir", "")).strip()
        self.rawlog = RawLog(folder, int(get("raw_log_keep_days", "30"))) if folder else None
        port = int(get("forward_tcp_port", "0"))
        self.forward = Forwarder(str(get("forward_bind", "0.0.0.0")).strip(), port) if port else None
        self.sources = []         # filled by the stream manager (NMEA streams)
        self.values = {}          # (source, group) -> {field: (value, monotonic time)}
        self.dirty = set()        # (source, group) changed since the last publish
        self.selected = {}        # group -> source name, or None when no source is fresh
        self.lock = threading.Lock()
        self.started = utc_now()
        self.stop = threading.Event()
        status = self.key + "/collector/status"
        self.mqtt = config.broker(cfg, "broker", "solrex-collector-" + self.key, name="collector.mqtt",
                                  will=(status, json.dumps({"online": False}).encode(), True))
        self.mqtt.on_connect = self._on_connect
        self._republish = False
        # data streams made on the page (Modbus, MQTT, more NMEA) and the page itself
        self.streams = Manager(self, str(get("streams_file", "")).strip())
        streams_file = str(get("streams_file", "")).strip()
        self.broker_admin = BrokerAdmin(self, str(get("broker_file", os.path.join(os.path.dirname(streams_file), "broker.json") if streams_file else "")).strip())
        self.users = Users(self, str(get("users_file", os.path.join(os.path.dirname(streams_file), "users.json") if streams_file else "")).strip())
        self.clients = Clients(self, str(get("clients_file", os.path.join(os.path.dirname(streams_file), "broker-clients.json") if streams_file else "")).strip())
        self.web = None
        self.userweb = None
        section = cfg["users"] if cfg.has_section("users") else None
        if section is None or section.getboolean("enabled", fallback=True):
            try:
                self.userweb = UserWeb(self, section)
            except OSError as error:
                log.error("the password page for the VOP users cannot start: %s", error)
        web = cfg["web"] if cfg.has_section("web") else None
        if web is None or web.getboolean("enabled", fallback=True):
            try:
                self.web = Web(self, web)
            except OSError as error:
                log.error("the data streams page cannot start: %s", error)

    def ini_sources(self):
        """[nmea:<name>] sections of the configuration file: (name, section)."""
        return [(name.split(":", 1)[1].strip(), self.cfg[name]) for name in self.cfg.sections() if name.startswith("nmea:")]

    def _on_connect(self, _client):
        self._republish = True    # the broker may have been restarted: send every retained value again
        self.clients.own(self.mqtt.client_id, self.mqtt.username or "")
        self.users.dirty = True

    # called from the source threads
    def on_line(self, source, line):
        sentence = nmea.parse(line)
        if sentence is None:
            source.garbage += 1
            self.streams.nmea_line(source.label, "err", "not NMEA: " + line[:120])
            return
        if not sentence.valid:
            source.bad_checksum += 1
            self.streams.nmea_line(source.label, "err", "bad checksum: " + line[:120])
            return
        self.streams.nmea_line(source.label, "rx", sentence.raw)
        source.sentences += 1
        source.last_seen = time.monotonic()
        if self.rawlog:
            self.rawlog.write(source.label, sentence.raw)
        if self.forward:
            self.forward.send(sentence.raw)
        if self.raw_topics:
            self.mqtt.publish("%s/nmea/raw/%s" % (self.key, source.label), sentence.raw)
        try:
            decoded = nmea.decode(sentence)
        except (ValueError, IndexError):
            source.garbage += 1
            return
        self.streams.nmea_data(source.label, sentence, decoded)
        if decoded:
            now = time.monotonic()
            with self.lock:
                for group, fields in decoded.items():
                    store = self.values.setdefault((source.label, group), {})
                    for field, value in fields.items():
                        store[field] = (value, now)
                    self.dirty.add((source.label, group))

    def _fresh(self, source, group, now):
        store = self.values.get((source, group), {})
        return {f: v for f, (v, seen) in store.items() if now - seen <= self.stale}

    def publish_state(self):
        now, stamp = time.monotonic(), utc_now()
        with self.lock:
            dirty, self.dirty = self.dirty, set()
            if self._republish:
                self._republish = False
                dirty = set(self.values)
                reselect = True
            else:
                reselect = False
            out = []
            for source, group in sorted(dirty):
                fields = self._fresh(source, group, now)
                if fields:
                    out.append(("%s/nmea/%s/%s" % (self.key, source, group), dict(ts=stamp, source=source, **fields)))
            for group in GROUPS:
                best = None
                for source in sorted(self.sources, key=lambda s: s.priority):
                    if group not in source.roles:
                        continue
                    fields = self._fresh(source.label, group, now)
                    if any(k in fields for k in KEY_FIELDS[group]):
                        best = (source.label, fields)
                        break
                previous = self.selected.get(group, "")
                if best:
                    if best[0] != previous or (best[0], group) in dirty or reselect:
                        if previous != best[0]:
                            log.log(logging.WARNING if previous else logging.INFO,
                                    "%s: now from %s (was %s)", group, best[0], previous or "nothing")
                        out.append(("%s/nav/%s" % (self.key, group), dict(ts=stamp, valid=True, source=best[0], **best[1])))
                    self.selected[group] = best[0]
                elif previous != None or reselect:    # noqa: E711  ("" = never published, None = published invalid)
                    if previous:
                        log.warning("%s: no fresh source (was %s)", group, previous)
                    out.append(("%s/nav/%s" % (self.key, group), dict(ts=stamp, valid=False, source=previous or None)))
                    self.selected[group] = None
        for topic, payload in out:
            self.mqtt.publish(topic, json.dumps(payload, separators=(",", ":")), retain=True)

    def publish_status(self):
        now = time.monotonic()
        sources = {}
        for s in self.sources:
            sources[s.label] = dict(
                input=s.describe(), connected=s.connected, detail=s.detail, priority=s.priority, roles=s.roles,
                sentences=s.sentences, bad_checksum=s.bad_checksum, garbage=s.garbage,
                age_s=None if s.last_seen is None else round(now - s.last_seen, 1),
                receiving=s.last_seen is not None and now - s.last_seen <= self.stale)
        streams = {x["id"]: dict(type=x["type"], state=x["state"], rx=x["rx"], errors=x["errors"], age_s=x["age_s"])
                   for x in self.streams.summary()["streams"]}
        status = dict(online=True, ts=utc_now(), version=__version__, started=self.started,
                      selected=self.selected, sources=sources, streams=streams,
                      forward_clients=len(self.forward.clients) if self.forward else 0)
        self.mqtt.publish(self.key + "/collector/status", json.dumps(status, separators=(",", ":")), retain=True)

    def run(self):
        log.info("SOLREX collector %s for '%s'", __version__, self.key)
        self.mqtt.start()
        if self.forward:
            self.forward.start()
            log.info("forwarding all sentences on TCP port %d", self.forward.port)
        self.streams.start()
        for s in self.sources:
            log.info("  %-10s %-34s priority %d  roles %s", s.label, s.describe(), s.priority, ",".join(s.roles))
        if self.web:
            self.web.start()
        if self.userweb:
            self.userweb.start()
        last_status = 0
        while not self.stop.wait(self.interval):
            self.publish_state()
            self.users.publish()
            if time.monotonic() - last_status >= 5:
                last_status = time.monotonic()
                self.publish_status()
                self.clients.save()
                if self.rawlog:
                    self.rawlog.flush()
        self.streams.stop()
        self.clients.save(now=True)
        for s in self.sources:
            s.halt()
        if self.rawlog:
            self.rawlog.flush()
        self.mqtt.publish(self.key + "/collector/status", json.dumps({"online": False, "ts": utc_now()}), retain=True)
        time.sleep(0.2)
        self.mqtt.stop()


def main():
    ap = argparse.ArgumentParser(description="SOLREX data collector")
    ap.add_argument("--config", default=None)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    collector = Collector(config.load(args.config))
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: collector.stop.set())
    collector.run()


if __name__ == "__main__":
    main()
