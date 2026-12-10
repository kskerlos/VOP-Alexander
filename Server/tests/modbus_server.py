"""Small Modbus TCP server FOR TESTS: holding/input registers and coils from dictionaries.
Remembers every function code it was asked, so a test can prove that nothing ever wrote."""
import socket
import struct
import threading


class ModbusServer:
    def __init__(self, holding=None, inputs=None, coils=None):
        self.holding, self.inputs, self.coils = holding or {}, inputs or {}, coils or {}
        self.functions = []
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(8)
        self.port = self.server.getsockname()[1]
        self.clients = []
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self):
        self.server.close()
        for c in self.clients:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _accept(self):
        while True:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            self.clients.append(conn)
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            while True:
                header = conn.recv(7)
                if len(header) < 7:
                    return
                tid, _p, length, unit = struct.unpack(">HHHB", header)
                pdu = conn.recv(length - 1)
                function, address, count = struct.unpack(">BHH", pdu[:5])
                self.functions.append(function)
                table = {1: self.coils, 2: self.coils, 3: self.holding, 4: self.inputs}.get(function)
                if table is None:
                    answer = bytes([function | 0x80, 1])
                elif any(address + i not in table for i in range(count)):
                    answer = bytes([function | 0x80, 2])
                elif function in (1, 2):
                    bits = 0
                    for i in range(count):
                        bits |= (1 if table[address + i] else 0) << i
                    data = bits.to_bytes((count + 7) // 8, "little")
                    answer = bytes([function, len(data)]) + data
                else:
                    data = b"".join(struct.pack(">H", table[address + i] & 0xFFFF) for i in range(count))
                    answer = bytes([function, len(data)]) + data
                conn.sendall(struct.pack(">HHHB", tid, 0, len(answer) + 1, unit) + answer)
        except OSError:
            pass
        finally:
            conn.close()
