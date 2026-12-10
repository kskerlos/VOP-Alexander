"""Time on a vessel server.

A vessel has no fixed time: the server's date and time can be hours off and can jump. So the Link
never decides anything by the date and time:

    stopwatch()   seconds since the machine started. Only runs forward, ignores every change of
                  date and time. All durations and time limits use it: tickets, sessions, the
                  grant, watchdogs, the check after an update.
    boot_id()     changes at every start of the machine: a stopwatch value is only valid together
                  with the boot it belongs to.
    utc()         the date and time the server believes in, always written in UTC (GMT+0). Used
                  to label log lines, never to decide.

The Link does not set the server's clock.
"""
import time

_BOOTTIME = getattr(time, "CLOCK_BOOTTIME", None)


def stopwatch():
    if _BOOTTIME is not None:
        try:
            return time.clock_gettime(_BOOTTIME)
        except OSError:
            pass
    return time.monotonic()


def boot_id():
    try:
        with open("/proc/sys/kernel/random/boot_id") as handle:
            return handle.read().strip()
    except OSError:
        return ""


def utc(epoch=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def span(seconds):
    seconds = int(abs(seconds))
    d, h, m = seconds // 86400, seconds % 86400 // 3600, seconds % 3600 // 60
    return "%dd %dh" % (d, h) if d else ("%dh %dm" % (h, m) if h else ("%dm" % m if m else "%ds" % seconds))


def difference(seconds):
    """'+8h 30m' / '-12s' / 'the same'"""
    if abs(seconds) < 5:
        return "the same"
    return ("+" if seconds > 0 else "-") + span(seconds)
