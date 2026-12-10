"""Small MQTT 3.1.1 client using only the Python standard library.

Why not a package: the vessel server must install and update with nothing but the Python that
ships with Ubuntu, also when it has no internet.

What it does: TLS, user/password, last will, keep-alive, automatic reconnect with back-off,
re-subscribe after reconnect, QoS 0 and QoS 1 in both directions. QoS 1 publishes are kept until
the broker acknowledges them and are sent again, in their original order, after a reconnect.
`publish(qos=1)` blocks while too many are unacknowledged, which gives back-pressure to whoever
is producing the data (used by the SSH tunnel).
"""
import collections
import logging
import socket
import ssl
import struct
import threading
import time


def _remaining_length(n):
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _utf8(text):
    data = text.encode("utf-8")
    return struct.pack(">H", len(data)) + data


class MQTTClient:
    def __init__(self, host, port=1883, client_id="", username=None, password=None,
                 tls=False, ca_file=None, tls_insecure=False, keepalive=30,
                 will=None, max_inflight=32, name="mqtt"):
        self.host, self.port = host, int(port)
        self.client_id = client_id
        self.username, self.password = username, password
        self.tls, self.ca_file, self.tls_insecure = tls, ca_file, tls_insecure
        self.keepalive = int(keepalive)
        self.will = will                      # (topic, payload bytes, retain)
        self.log = logging.getLogger(name)
        self.on_connect = None                # f(client)
        self.on_message = None                # f(topic, payload, retain)
        self.on_disconnect = None             # f(client)
        self.connected = threading.Event()
        self._sock = None
        self._wlock = threading.Lock()
        self._plock = threading.Lock()        # keeps QoS 1 publishes in order across a reconnect
        self._stop = threading.Event()
        self._thread = None
        self._subs = {}                       # topic filter -> qos
        self._pid = 0
        self._pid_lock = threading.Lock()
        self._pending = collections.OrderedDict()   # pid -> (topic, payload, retain)
        self._inflight = threading.BoundedSemaphore(max_inflight)
        self._suback = {}                     # pid -> Event
        self._last_in = 0.0
        self._last_out = 0.0
        self.last_error = ""

    # ---------------------------------------------------------------- public
    def start(self):
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name=self.log.name, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        try:
            if self.connected.is_set():
                self._send(b"\xe0\x00")       # DISCONNECT: the broker drops the will
        except OSError:
            pass
        self._close()
        if self._thread:
            self._thread.join(timeout=3)

    def wait_connected(self, timeout=10):
        return self.connected.wait(timeout)

    def subscribe(self, topic, qos=0, wait=None):
        """Remembers the subscription (it is made again after every reconnect)."""
        self._subs[topic] = qos
        if not self.connected.is_set():
            return False
        pid = self._next_pid()
        done = threading.Event()
        self._suback[pid] = done
        try:
            self._send(self._subscribe_packet(pid, [(topic, qos)]))
        except OSError:
            return False
        if wait:
            ok = done.wait(wait)
            self._suback.pop(pid, None)
            return ok
        return True

    def unsubscribe(self, topic):
        self._subs.pop(topic, None)
        if not self.connected.is_set():
            return
        body = struct.pack(">H", self._next_pid()) + _utf8(topic)
        try:
            self._send(b"\xa2" + _remaining_length(len(body)) + body)
        except OSError:
            pass

    def publish(self, topic, payload=b"", qos=0, retain=False, timeout=30):
        """QoS 0: sent if connected, otherwise dropped (returns False).
        QoS 1: kept until acknowledged; blocks while the unacknowledged queue is full."""
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        if qos == 0:
            if not self.connected.is_set():
                return False
            try:
                self._send(self._publish_packet(topic, payload, 0, retain, 0, False))
                return True
            except OSError:
                return False
        if not self._inflight.acquire(timeout=timeout):
            return False
        pid = self._next_pid()
        with self._plock:
            self._pending[pid] = (topic, payload, retain)
            if self.connected.is_set():
                try:
                    self._send(self._publish_packet(topic, payload, 1, retain, pid, False))
                except OSError:
                    pass                      # sent again after the reconnect
        return True

    def pending(self):
        return len(self._pending)

    # -------------------------------------------------------------- packets
    def _next_pid(self):
        with self._pid_lock:
            while True:
                self._pid = self._pid % 65535 + 1
                if self._pid not in self._pending and self._pid not in self._suback:
                    return self._pid

    @staticmethod
    def _publish_packet(topic, payload, qos, retain, pid, dup):
        header = 0x30 | (0x08 if dup else 0) | (qos << 1) | (1 if retain else 0)
        body = _utf8(topic) + (struct.pack(">H", pid) if qos else b"") + payload
        return bytes([header]) + _remaining_length(len(body)) + body

    @staticmethod
    def _subscribe_packet(pid, topics):
        body = struct.pack(">H", pid) + b"".join(_utf8(t) + bytes([q]) for t, q in topics)
        return b"\x82" + _remaining_length(len(body)) + body

    def _connect_packet(self):
        flags = 0x02                          # clean session
        payload = _utf8(self.client_id)
        if self.will:
            topic, message, retain = self.will
            flags |= 0x04 | (0x20 if retain else 0)
            payload += _utf8(topic) + struct.pack(">H", len(message)) + message
        if self.username is not None:
            flags |= 0x80
            payload += _utf8(self.username)
            if self.password is not None:
                flags |= 0x40
                payload += _utf8(self.password)
        body = _utf8("MQTT") + bytes([4, flags]) + struct.pack(">H", self.keepalive) + payload
        return b"\x10" + _remaining_length(len(body)) + body

    # ------------------------------------------------------------------ i/o
    def _send(self, data):
        with self._wlock:
            sock = self._sock
            if sock is None:
                raise OSError("not connected")
            sock.sendall(data)
            self._last_out = time.monotonic()

    def _close(self):
        self.connected.clear()
        sock, self._sock = self._sock, None
        if sock:
            try:
                sock.close()
            except OSError:
                pass

    def _read(self, n):
        """Exactly n bytes. While waiting it keeps the connection alive."""
        out = bytearray()
        while len(out) < n:
            if self._stop.is_set():
                raise OSError("stopped")
            try:
                chunk = self._sock.recv(n - len(out))
            except socket.timeout:
                now = time.monotonic()
                if now - self._last_in > self.keepalive * 1.5 + 2:
                    raise OSError("broker silent")
                if now - self._last_out > self.keepalive / 2:
                    self._send(b"\xc0\x00")   # PINGREQ
                continue
            except AttributeError:
                raise OSError("closed")
            if not chunk:
                raise OSError("connection closed by broker")
            out += chunk
            self._last_in = time.monotonic()
        return bytes(out)

    def _read_packet(self):
        first = self._read(1)[0]
        length, shift = 0, 0
        while True:
            byte = self._read(1)[0]
            length |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
            if shift > 21:
                raise OSError("bad packet length")
        return first, self._read(length) if length else b""

    def _open(self):
        sock = socket.create_connection((self.host, self.port), timeout=10)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if self.tls:
            context = ssl.create_default_context(cafile=self.ca_file)
            if self.tls_insecure:
                context.check_hostname = False
                context.verify_mode = ssl.CERT_NONE
            sock = context.wrap_socket(sock, server_hostname=self.host)
        sock.settimeout(1.0)
        return sock

    def _run(self):
        failures = 0
        while not self._stop.is_set():
            try:
                self._sock = self._open()
                self._last_in = self._last_out = time.monotonic()
                self._send(self._connect_packet())
                kind, body = self._read_packet()
                if kind >> 4 != 2 or len(body) < 2 or body[1] != 0:
                    raise OSError("broker refused the connection (code %s)" % (body[1] if len(body) > 1 else "?"))
                failures = 0
                self.last_error = ""
                # subscriptions first, then anything still waiting for its acknowledgement
                if self._subs:
                    self._send(self._subscribe_packet(self._next_pid(), list(self._subs.items())))
                with self._plock:
                    for pid, (topic, payload, retain) in list(self._pending.items()):
                        self._send(self._publish_packet(topic, payload, 1, retain, pid, True))
                    self.connected.set()
                self.log.info("connected to %s:%s", self.host, self.port)
                if self.on_connect:
                    self.on_connect(self)
                while not self._stop.is_set():
                    self._handle(*self._read_packet())
            except (OSError, ssl.SSLError) as error:
                if not self._stop.is_set():
                    self.last_error = str(error)
                    self.log.warning("broker link down: %s", error)
            was = self.connected.is_set()
            self._close()
            if was and self.on_disconnect:
                self.on_disconnect(self)
            if self._stop.is_set():
                break
            failures += 1
            self._stop.wait(min(30, 2 * failures))

    def _handle(self, first, body):
        kind = first >> 4
        if kind == 3:                         # PUBLISH
            qos = (first >> 1) & 3
            tlen = struct.unpack(">H", body[:2])[0]
            topic = body[2:2 + tlen].decode("utf-8", "replace")
            at = 2 + tlen
            if qos:
                pid = struct.unpack(">H", body[at:at + 2])[0]
                at += 2
                self._send(b"\x40\x02" + struct.pack(">H", pid))
            if self.on_message:
                try:
                    self.on_message(topic, body[at:], bool(first & 1))
                except Exception:             # a faulty handler must not drop the link
                    self.log.exception("message handler failed for %s", topic)
        elif kind == 4:                       # PUBACK
            pid = struct.unpack(">H", body[:2])[0]
            known = self._pending.pop(pid, None)
            if known is not None:
                try:
                    self._inflight.release()
                except ValueError:
                    pass
        elif kind == 9:                       # SUBACK
            pid = struct.unpack(">H", body[:2])[0]
            done = self._suback.get(pid)
            if done:
                done.set()
        # PINGRESP (13) and anything else: nothing to do
