"""Very small MQTT 3.1.1 broker FOR TESTS ONLY (bench and self-test). On the vessel use Mosquitto.
Knows: connect, last will, subscribe with + and #, publish QoS 0/1, retained messages, ping.
No users, no TLS, no rights.   python3 tests/minibroker.py [port]"""
import socket
import struct
import sys
import threading


def _len(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def match(pattern, topic):
    p, t = pattern.split("/"), topic.split("/")
    for i, part in enumerate(p):
        if part == "#":
            return True
        if i >= len(t) or (part != "+" and part != t[i]):
            return False
    return len(p) == len(t)


class Broker:
    def __init__(self, port=0, host="127.0.0.1"):
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((host, port))
        self.server.listen(64)
        self.port = self.server.getsockname()[1]
        self.lock = threading.Lock()
        self.clients = {}         # socket -> {"subs": {filter: qos}, "wlock": Lock}
        self.retained = {}
        self.pid = 0
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self):
        self.server.close()
        for sock in list(self.clients):
            try:
                sock.close()
            except OSError:
                pass

    def drop_all(self):
        """Cut every client (to test reconnects)."""
        for sock in list(self.clients):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _accept(self):
        while True:
            try:
                sock, _ = self.server.accept()
            except OSError:
                return
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self._serve, args=(sock,), daemon=True).start()

    @staticmethod
    def _read(sock, n):
        out = b""
        while len(out) < n:
            chunk = sock.recv(n - len(out))
            if not chunk:
                raise OSError("closed")
            out += chunk
        return out

    def _packet(self, sock):
        first = self._read(sock, 1)[0]
        length, shift = 0, 0
        while True:
            b = self._read(sock, 1)[0]
            length |= (b & 0x7F) << shift
            if not b & 0x80:
                break
            shift += 7
        return first, self._read(sock, length) if length else b""

    def _send(self, sock, data):
        info = self.clients.get(sock)
        if not info:
            return
        try:
            with info["wlock"]:
                sock.sendall(data)
        except OSError:
            pass

    def _deliver(self, sock, topic, payload, qos, retain):
        header = 0x30 | (qos << 1) | (1 if retain else 0)
        body = struct.pack(">H", len(topic.encode())) + topic.encode()
        if qos:
            with self.lock:
                self.pid = self.pid % 65535 + 1
                body += struct.pack(">H", self.pid)
        body += payload
        self._send(sock, bytes([header]) + _len(len(body)) + body)

    def publish(self, topic, payload, retain):
        if retain:
            if payload:
                self.retained[topic] = payload
            else:
                self.retained.pop(topic, None)
        for sock, info in list(self.clients.items()):
            best = max([q for f, q in info["subs"].items() if match(f, topic)], default=None)
            if best is not None:
                self._deliver(sock, topic, payload, best, False)

    def _serve(self, sock):
        will, clean = None, False
        try:
            first, body = self._packet(sock)
            if first >> 4 != 1:
                return
            at = 2 + struct.unpack(">H", body[:2])[0]
            flags = body[at + 1]
            at += 4

            def field():
                nonlocal at
                n = struct.unpack(">H", body[at:at + 2])[0]
                value = body[at + 2:at + 2 + n]
                at += 2 + n
                return value
            field()
            if flags & 0x04:
                will = (field().decode(), field(), bool(flags & 0x20))
            self.clients[sock] = {"subs": {}, "wlock": threading.Lock()}
            self._send(sock, b"\x20\x02\x00\x00")
            while True:
                first, body = self._packet(sock)
                kind = first >> 4
                if kind == 3:
                    qos = (first >> 1) & 3
                    n = struct.unpack(">H", body[:2])[0]
                    topic = body[2:2 + n].decode()
                    at = 2 + n
                    if qos:
                        self._send(sock, b"\x40\x02" + body[at:at + 2])
                        at += 2
                    self.publish(topic, body[at:], bool(first & 1))
                elif kind == 8:
                    pid, at, codes = body[:2], 2, b""
                    added = []
                    while at < len(body):
                        n = struct.unpack(">H", body[at:at + 2])[0]
                        topic = body[at + 2:at + 2 + n].decode()
                        qos = min(body[at + 2 + n], 1)
                        at += 3 + n
                        self.clients[sock]["subs"][topic] = qos
                        codes += bytes([qos])
                        added.append((topic, qos))
                    self._send(sock, b"\x90" + _len(2 + len(codes)) + pid + codes)
                    for pattern, qos in added:
                        for topic, payload in list(self.retained.items()):
                            if match(pattern, topic):
                                self._deliver(sock, topic, payload, qos, True)
                elif kind == 10:                      # UNSUBSCRIBE
                    pid, at = body[:2], 2
                    while at < len(body):
                        n = struct.unpack(">H", body[at:at + 2])[0]
                        self.clients[sock]["subs"].pop(body[at + 2:at + 2 + n].decode(), None)
                        at += 2 + n
                    self._send(sock, b"\xb0\x02" + pid)
                elif kind == 12:
                    self._send(sock, b"\xd0\x00")
                elif kind == 14:
                    clean = True
                    return
        except (OSError, struct.error, IndexError):
            pass
        finally:
            self.clients.pop(sock, None)
            try:
                sock.close()
            except OSError:
                pass
            if will and not clean:
                self.publish(*will)


if __name__ == "__main__":
    broker = Broker(int(sys.argv[1]) if len(sys.argv) > 1 else 1883, "0.0.0.0")
    print("test broker on port %d (Ctrl-C to stop)" % broker.port)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
