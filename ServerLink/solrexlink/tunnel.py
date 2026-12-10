"""Byte stream over MQTT, shared by the vessel agent and the shore client.

One session uses two topics, one per direction. Every message is a frame:
    1 byte type, 4 bytes sequence number, payload
    D data        A acknowledge (8 bytes: total data bytes delivered)
    O opened      C close (payload: reason as text)
Frames go out with QoS 1 and are numbered, so a repeat after a reconnect is dropped and a hole
ends the session instead of corrupting it. The receiver acknowledges what it has really delivered
and the sender never has more than `window` bytes unacknowledged: a slow satellite link slows the
sender down instead of filling the broker.
"""
import queue
import struct
import threading
import time

CHUNK = 16384
ACK_EVERY = 65536             # the receiver confirms after this many delivered bytes


class Link:
    def __init__(self, mqtt, tx_topic, deliver, on_close, window=1 << 20, on_open=None):
        self.mqtt, self.tx_topic = mqtt, tx_topic
        self.deliver, self.on_close, self.on_open = deliver, on_close, on_open
        self.window = max(window, 4 * ACK_EVERY)
        self.closed = threading.Event()
        self.reason = ""
        self.bytes_out = self.bytes_in = 0
        self._tx_seq = 0
        self._rx_next = 1
        self.last_rx = time.monotonic()       # when the other side was last heard
        self.keepalive_seen = False           # the other side sends 'K' frames (clients from 0.5.5)
        self._tx_lock = threading.Lock()
        self._flow = threading.Condition()
        self._acked = 0
        self._ack_sent = 0
        self._inbox = queue.Queue()
        self._writer = threading.Thread(target=self._write_loop, daemon=True)
        self._writer.start()

    # ------------------------------------------------------------- sending
    def _frame(self, kind, payload=b""):
        with self._tx_lock:                   # sequence order = publish order
            self._tx_seq += 1
            return self.mqtt.publish(self.tx_topic, kind + struct.pack(">I", self._tx_seq) + payload, qos=1, timeout=60)

    def send_open(self):
        self._frame(b"O")

    def send_keepalive(self):
        """'I am still here': lets the vessel free the session of a client that died without a word."""
        if not self.closed.is_set():
            self._frame(b"K")

    def send_data(self, data):
        """Blocks while the other side is behind. False when the session is closed."""
        with self._flow:
            while self.bytes_out - self._acked > self.window and not self.closed.is_set():
                self._flow.wait(1.0)
        if self.closed.is_set():
            return False
        self.bytes_out += len(data)
        if not self._frame(b"D", data):
            self.close("broker does not accept data", tell=False)
            return False
        return True

    def close(self, reason="", tell=True):
        if self.closed.is_set():
            return
        self.reason = reason
        self.closed.set()
        if tell:
            try:
                self._frame(b"C", reason.encode("utf-8", "replace")[:200])
            except OSError:
                pass
        with self._flow:
            self._flow.notify_all()
        self._inbox.put(None)
        self.on_close(reason)

    # ----------------------------------------------------------- receiving
    def feed(self, frame):
        """Called by the MQTT thread for every message on this session's receive topic."""
        if len(frame) < 5 or self.closed.is_set():
            return
        kind, seq, payload = frame[:1], struct.unpack(">I", frame[1:5])[0], frame[5:]
        if seq < self._rx_next:
            return                            # repeated after a reconnect
        if seq > self._rx_next:
            # closed by the writer thread: the MQTT thread must never wait for the broker
            self._inbox.put(("lost", "data lost on the way (frame %d expected, %d arrived)" % (self._rx_next, seq)))
            self._rx_next = 1 << 40
            return
        self._rx_next += 1
        self.last_rx = time.monotonic()
        if kind == b"K":
            self.keepalive_seen = True
        elif kind == b"D":
            self._inbox.put(payload)
        elif kind == b"A" and len(payload) == 8:
            with self._flow:
                self._acked = max(self._acked, struct.unpack(">Q", payload)[0])
                self._flow.notify_all()
        elif kind == b"O":
            if self.on_open:
                self.on_open()
        elif kind == b"C":
            self._inbox.put(("close", payload.decode("utf-8", "replace")))

    def _write_loop(self):
        while True:
            item = self._inbox.get()
            if item is None:
                return
            if isinstance(item, tuple):       # close, after all data before it is delivered
                self.close(item[1], tell=item[0] == "lost")
                return
            try:
                self.deliver(item)
            except OSError as error:
                self.close("cannot deliver: %s" % error)
                return
            self.bytes_in += len(item)
            if self.bytes_in - self._ack_sent >= ACK_EVERY:
                self._ack_sent = self.bytes_in
                self._frame(b"A", struct.pack(">Q", self.bytes_in))
