"""Modbus TCP, reading only.

The collector is a Modbus client that reads from the vessel's Modbus servers (PLCs, power
management, alarm systems ...). Only the four read functions exist in this file:
    coil 1, discrete 2, holding 3, input 4
There is no code here that can write to a device.
"""
import socket
import struct

READ = {"coil": 1, "discrete": 2, "holding": 3, "input": 4}
WORDS = {"u16": 1, "i16": 1, "u32": 2, "i32": 2, "f32": 2, "bit": 1}
ERRORS = {1: "illegal function", 2: "illegal address", 3: "illegal value", 4: "device failure",
          5: "acknowledge", 6: "device busy", 10: "gateway path unavailable", 11: "gateway target does not answer"}


class ModbusError(Exception):
    pass


def hexs(data):
    return " ".join("%02X" % b for b in data)


def request(transaction, unit, function, address, count):
    return struct.pack(">HHHBBHH", transaction & 0xFFFF, 0, 6, unit, function, address, count)


def _exactly(sock, n):
    out = b""
    while len(out) < n:
        chunk = sock.recv(n - len(out))
        if not chunk:
            raise OSError("connection closed by the Modbus server")
        out += chunk
    return out


def read_frame(sock):
    """One answer from the socket: (whole frame as bytes, transaction, unit, pdu)."""
    header = _exactly(sock, 7)
    transaction, _protocol, length, unit = struct.unpack(">HHHB", header)
    if not 2 <= length <= 256:
        raise OSError("answer has an impossible length (%d)" % length)
    pdu = _exactly(sock, length - 1)
    return header + pdu, transaction, unit, pdu


def payload(pdu, function):
    """The data bytes of a read answer; raises ModbusError for an exception answer."""
    if pdu[0] == function | 0x80:
        code = pdu[1] if len(pdu) > 1 else 0
        raise ModbusError("exception %d: %s" % (code, ERRORS.get(code, "unknown")))
    if pdu[0] != function or len(pdu) < 2 or len(pdu) < 2 + pdu[1]:
        raise ModbusError("answer does not fit the request")
    return pdu[2:2 + pdu[1]]


def decode(data, kind, value_type, word_order="big", scale=1.0):
    """(value, raw words or bit) from the data bytes of one item."""
    if kind in ("coil", "discrete"):
        bit = data[0] & 1
        return bool(bit), bit
    words = list(struct.unpack(">%dH" % (len(data) // 2), data[:len(data) // 2 * 2]))
    need = WORDS.get(value_type, 1)
    if len(words) < need:
        raise ModbusError("answer too short")
    words = words[:need]
    if value_type == "bit":
        return bool(words[0] & 1), words
    ordered = words if word_order == "big" else list(reversed(words))
    raw = b"".join(struct.pack(">H", w) for w in ordered)
    value = struct.unpack({"u16": ">H", "i16": ">h", "u32": ">I", "i32": ">i", "f32": ">f"}[value_type], raw)[0]
    if scale not in (1, 1.0):
        value = value * scale
    if isinstance(value, float):
        value = round(value, 6)
    return value, words


def connect(host, port, timeout):
    sock = socket.create_connection((host, int(port)), timeout=timeout)
    sock.settimeout(timeout)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock
