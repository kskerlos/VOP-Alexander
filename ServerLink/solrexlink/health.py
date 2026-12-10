"""Server health read straight from Linux (/proc, /sys). Every value is optional: what cannot be
read is left out, so the same code runs on any machine."""
import os
import socket
import time


def _read(path):
    try:
        with open(path) as handle:
            return handle.read()
    except OSError:
        return ""


def primary_ip():
    """The address of this server on its network (no packet is sent: the system only picks the route)."""
    import socket as _socket
    for target in ("10.255.255.255", "192.168.255.255", "8.8.8.8"):
        probe = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
        try:
            probe.connect((target, 9))
            address = probe.getsockname()[0]
            if address and not address.startswith("127."):
                return address
        except OSError:
            pass
        finally:
            probe.close()
    return ""


class Health:
    def __init__(self, disks=("/",)):
        self.disks = list(disks)
        self._cpu = self._cpu_times()

    @staticmethod
    def _cpu_times():
        parts = _read("/proc/stat").split("\n", 1)[0].split()[1:]
        try:
            values = [int(p) for p in parts]
        except ValueError:
            return None
        if len(values) < 4:
            return None
        return sum(values), values[3] + (values[4] if len(values) > 4 else 0)

    def read(self):
        out = {"host": socket.gethostname(), "ip": primary_ip(), "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        try:
            out["uptime_s"] = int(float(_read("/proc/uptime").split()[0]))
        except (ValueError, IndexError):
            pass
        try:
            out["load"] = [round(x, 2) for x in os.getloadavg()]
        except OSError:
            pass
        out["cpus"] = os.cpu_count()
        now = self._cpu_times()
        if now and self._cpu and now[0] > self._cpu[0]:
            out["cpu_percent"] = round(100 * (1 - (now[1] - self._cpu[1]) / (now[0] - self._cpu[0])), 1)
        self._cpu = now
        memory = {}
        for line in _read("/proc/meminfo").splitlines():
            name, _, rest = line.partition(":")
            if name in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                try:
                    memory[name] = int(rest.split()[0]) * 1024
                except (ValueError, IndexError):
                    pass
        if memory.get("MemTotal"):
            out["memory_total"] = memory["MemTotal"]
            out["memory_used_percent"] = round(100 * (1 - memory.get("MemAvailable", 0) / memory["MemTotal"]), 1)
        if memory.get("SwapTotal"):
            out["swap_used_percent"] = round(100 * (1 - memory.get("SwapFree", 0) / memory["SwapTotal"]), 1)
        disks = {}
        for path in self.disks:
            try:
                s = os.statvfs(path)
                total = s.f_blocks * s.f_frsize
                if total:
                    disks[path] = {"total": total, "used_percent": round(100 * (1 - s.f_bavail / s.f_blocks), 1)}
            except OSError:
                pass
        out["disks"] = disks
        hottest = None
        try:
            for zone in os.listdir("/sys/class/thermal"):
                if zone.startswith("thermal_zone"):
                    try:
                        value = int(_read("/sys/class/thermal/%s/temp" % zone).strip()) / 1000
                    except ValueError:
                        continue
                    if 0 < value < 150 and (hottest is None or value > hottest):
                        hottest = value
        except OSError:
            pass
        if hottest is not None:
            out["temperature_c"] = round(hottest, 1)
        return out
