#!/usr/bin/env python3
"""Applies the logins made on the Data streams page to the on-board MQTT broker (Mosquitto).

Runs as root, started by systemd whenever the collector saves /var/lib/solrex/broker.json
(solrex-broker.path). The collector itself has no rights on the broker's files: it only writes down
what it wants, and this script checks every value before it touches anything.

  - the three system logins (collector, vop, link) and their passwords are never changed here
  - every other login in the broker's password file is replaced by the list in broker.json
  - the rights file is written new: the system block, then one block per login
  - the broker re-reads both files without dropping its clients (reload)
The result is written to /var/lib/solrex/broker-applied.json for the page.
"""
import configparser
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

E = os.environ.get
STATE = E("SOLREX_BROKER_STATE", "/var/lib/solrex/broker.json")
RESULT = E("SOLREX_BROKER_RESULT", "/var/lib/solrex/broker-applied.json")
PASSWD = E("SOLREX_BROKER_PASSWD", "/etc/mosquitto/solrex.passwd")
ACL = E("SOLREX_BROKER_ACL", "/etc/mosquitto/solrex.acl")
VCONF = E("SOLREX_VESSEL_CONF", "/etc/solrex/vessel.ini")
SYSTEM = ("collector", "vop", "link")
RESERVED = ("nav", "nmea", "modbus", "ext", "collector", "data", "link", "vop")      # under <vessel>/: only the server writes these
NAME = re.compile(r"^[a-z0-9][a-z0-9_\-]{1,31}$")


def topic_ok(topic):
    return bool(topic) and len(topic) <= 200 and topic == topic.strip() and not re.search(r"[\x00-\x1f]", topic) and "#" not in topic[:-1]


def check(logins, key):
    """Raises ValueError with a readable text when anything in the wanted list is not acceptable."""
    seen = set()
    for login in logins:
        name = str(login.get("name", ""))
        if not NAME.match(name):
            raise ValueError("login name '%s': small letters, digits, _ and -, 2 to 32 characters" % name[:40])
        if name in SYSTEM:
            raise ValueError("'%s' is a system login and cannot be changed here" % name)
        if name in seen:
            raise ValueError("login '%s' is listed twice" % name)
        seen.add(name)
        password = str(login.get("password", ""))
        if len(password) < 8 or re.search(r"[\x00-\x1f]", password) or len(password) > 200:
            raise ValueError("login '%s': the password needs 8 characters or more" % name)
        for kind in ("publish", "read"):
            for topic in login.get(kind, []):
                if not isinstance(topic, str) or not topic_ok(topic):
                    raise ValueError("login '%s': '%s' is not a valid topic" % (name, str(topic)[:60]))
        for topic in login.get("publish", []):
            first = topic.split("/")
            if topic in ("#", "+/#") or (first[0] in (key, "+", "#") and (len(first) < 2 or first[1] in RESERVED + ("#", "+"))) or topic.startswith("$"):
                raise ValueError("login '%s' may not publish to '%s': those topics belong to the server" % (name, topic))


def rights(logins, key):
    lines = ["# written by SOLREX broker-apply.py - do not edit; logins are made on the Data streams page", "",
             "user collector", "topic readwrite %s/#" % key, "topic read #", "topic read $SYS/#", "",
             "user vop", "topic read %s/#" % key, "",
             "user link", "topic read %s/#" % key, "topic read $SYS/#", ""]
    for login in logins:
        lines.append("user %s" % login["name"])
        lines += ["topic write %s" % t for t in login.get("publish", [])]
        lines += ["topic read %s" % t for t in login.get("read", [])]
        lines.append("")
    return "\n".join(lines)


def main():
    result = dict(ok=False, text="", utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), n=0, logins=[])
    try:
        parser = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";"))
        parser.read(VCONF)
        key = parser.get("vessel", "key")
        state = {"logins": [], "n": 0}
        if os.path.exists(STATE):
            with open(STATE) as handle:
                state = json.load(handle)
        logins = state.get("logins", [])
        result["n"] = int(state.get("n", 0))
        check(logins, key)
        if not os.path.exists(PASSWD):
            raise ValueError("the broker is not set up on this server yet (run setup-broker.sh)")
        folder = os.path.dirname(PASSWD)
        with open(PASSWD) as handle:
            kept = [line for line in handle.read().splitlines() if line.split(":", 1)[0] in SYSTEM]
        handle, temporary = tempfile.mkstemp(dir=folder, prefix=".solrex-passwd-")
        with os.fdopen(handle, "w") as out:
            out.write("\n".join(kept) + ("\n" if kept else ""))
        for login in logins:
            done = subprocess.run(["mosquitto_passwd", "-b", temporary, login["name"], login["password"]],
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
            if done.returncode != 0:
                os.remove(temporary)
                raise ValueError("mosquitto_passwd failed for '%s': %s" % (login["name"], done.stdout.decode("utf-8", "replace")[-200:]))
        handle, acl_temporary = tempfile.mkstemp(dir=os.path.dirname(ACL), prefix=".solrex-acl-")
        with os.fdopen(handle, "w") as out:
            out.write(rights(logins, key))
        for path in (temporary, acl_temporary):
            os.chmod(path, 0o600)
            try:
                shutil.chown(path, "mosquitto", "mosquitto")
            except (LookupError, PermissionError):
                pass
        os.replace(temporary, PASSWD)
        os.replace(acl_temporary, ACL)
        reload = subprocess.run(["systemctl", "reload", "mosquitto"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
        if reload.returncode != 0:
            subprocess.run(["systemctl", "restart", "mosquitto"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60)
        result.update(ok=True, text="%d login(s) applied" % len(logins), logins=[l["name"] for l in logins])
    except (ValueError, OSError, KeyError, configparser.Error, subprocess.TimeoutExpired) as error:
        result["text"] = str(error)
    try:
        temporary = RESULT + ".tmp"
        with open(temporary, "w") as out:
            json.dump(result, out)
        os.chmod(temporary, 0o644)
        os.replace(temporary, RESULT)
    except OSError:
        pass
    print(("applied: " if result["ok"] else "NOT applied: ") + result["text"])
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
