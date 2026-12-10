"""External watchdogs: SOLREX Link looks at the other services from the outside and restarts
the ones that stopped working, also when the service itself still believes it is fine.

One [watch:<name>] section per service. Three kinds of check, any combination:
    unit   the systemd unit must be "active"
    tcp    a TCP port must accept a connection
    topic  a topic on the on-board broker must have had a message in the last topic_max_age seconds
           (and the message must not say "online": false)
A check has to fail for `grace` seconds before anything is done. Then the unit is restarted, at
most `max_restarts` times per hour; after that the watchdog stops trying and reports it.
"""
import json
import logging
import shlex
import socket
import subprocess
import time

log = logging.getLogger("link.watch")


def run(template, timeout=40, **values):
    """Runs a command line from the configuration. ({unit} etc. are filled in; no shell.)"""
    args = [part.format(**values) for part in shlex.split(template)]
    try:
        done = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
        return done.returncode, done.stdout.decode("utf-8", "replace").strip()[-300:]
    except (OSError, subprocess.TimeoutExpired) as error:
        return 255, str(error)


class Watch:
    def __init__(self, name, section, commands):
        self.name = name
        self.unit = section.get("unit", "").strip()
        self.group = section.get("group", "").strip()
        self.tcp = section.get("tcp", "").strip()
        self.topic = section.get("topic", "").strip()
        self.topic_max_age = section.getfloat("topic_max_age", fallback=30)
        self.grace = section.getfloat("grace", fallback=30)
        self.settle = section.getfloat("settle", fallback=30)
        self.max_restarts = section.getint("max_restarts", fallback=3)
        self.auto_restart = section.getboolean("auto_restart", fallback=True)
        self.remote_restart = section.getboolean("remote_restart", fallback=True)
        self.commands = commands
        self.state = "starting"               # ok, failing, restarting, gave up
        self.problems = []
        self.failing_since = None
        self.settle_until = time.monotonic() + self.settle
        self.restarts = []                    # monotonic times of automatic restarts
        self.total_restarts = 0
        self.topic_seen = None
        self.topic_offline = False
        self.created = time.monotonic()

    def on_topic(self, payload):
        self.topic_seen = time.monotonic()
        try:
            self.topic_offline = json.loads(payload.decode("utf-8")).get("online") is False
        except (ValueError, AttributeError, UnicodeDecodeError):
            self.topic_offline = False

    def check(self):
        problems = []
        if self.unit:
            code, text = run(self.commands["is_active"], timeout=10, unit=self.unit)
            if text.splitlines()[-1:] != ["active"]:
                problems.append("unit is %s" % (text.splitlines()[-1] if text else "unknown"))
        if self.tcp:
            host, _, port = self.tcp.rpartition(":")
            try:
                socket.create_connection((host or "127.0.0.1", int(port)), timeout=3).close()
            except (OSError, ValueError) as error:
                problems.append("port %s does not answer (%s)" % (self.tcp, error))
        if self.topic:
            now = time.monotonic()
            if self.topic_offline:
                problems.append("topic says offline")
            elif self.topic_seen is None:
                if now - self.created > self.topic_max_age:
                    problems.append("no message on %s" % self.topic)
            elif now - self.topic_seen > self.topic_max_age:
                problems.append("last message on the topic %.0f s ago" % (now - self.topic_seen))
        return problems

    def restart(self):
        self.settle_until = time.monotonic() + self.settle
        self.total_restarts += 1
        self.topic_seen, self.topic_offline, self.created = None, False, time.monotonic()
        return run(self.commands["restart"], unit=self.unit)

    def evaluate(self, event):
        """Called every few seconds. `event(watch, kind, detail)` reports what was done."""
        now = time.monotonic()
        self.problems = self.check()
        if not self.problems:
            if self.state in ("failing", "restarting", "gave up"):
                event(self.name, "recovered", "all checks pass again")
            self.state, self.failing_since = "ok", None
            return
        if now < self.settle_until:           # just started or just restarted: give it time
            if self.state not in ("restarting", "gave up"):
                self.state = "starting"
            return
        if self.failing_since is None:
            self.failing_since = now
            if self.state != "gave up":
                self.state = "failing"
                event(self.name, "failing", "; ".join(self.problems))
        if self.state == "gave up" or now - self.failing_since < self.grace:
            return
        if not (self.auto_restart and self.unit):
            return
        self.restarts = [t for t in self.restarts if now - t < 3600]
        if len(self.restarts) >= self.max_restarts:
            self.state = "gave up"
            event(self.name, "gave up", "%d restarts in the last hour did not help: %s" % (len(self.restarts), "; ".join(self.problems)))
            return
        self.restarts.append(now)
        self.state = "restarting"
        code, text = self.restart()
        self.failing_since = None
        event(self.name, "restarted" if code == 0 else "restart failed",
              "%s (%s)%s" % (self.unit, "; ".join(self.problems), "" if code == 0 else " -> " + text))

    def summary(self):
        return dict(state=self.state, unit=self.unit or None, group=self.group or None, problems=self.problems,
                    restarts=self.total_restarts, remote_restart=self.remote_restart and bool(self.unit))
