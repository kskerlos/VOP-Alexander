"""The VOP's users and access levels, kept on the server.

A level has a number and a name; the lower the number, the greater the access. Levels 0, 1 and 2
(SolrexCorp, Developer, Admin) are fixed. A user has a full name, a position on board and one level
from the list.

Kept in users.json and published, retained, on the on-board broker for the VOP stations:
    <vessel>/vop/levels     [{"number": 0, "name": "SolrexCorp", "fixed": true}, ...]
    <vessel>/vop/users      [{"id": "u1", "name": "...", "position": "...", "level": 3}, ...]
"""
import json
import logging
import os
import threading
import time

from .streams import Invalid

log = logging.getLogger("users")
FIXED = ((0, "SolrexCorp"), (1, "Developer"), (2, "Admin"))
HIGHEST = 99


def _text(value, what, most=60):
    text = " ".join(str(value or "").split())
    if not text:
        raise Invalid("write the %s" % what)
    if len(text) > most:
        raise Invalid("the %s is too long (%d characters at most)" % (what, most))
    return text


class Users:
    def __init__(self, collector, path):
        self.collector = collector
        self.path = path
        self.lock = threading.Lock()
        self.levels = {}          # number -> name (the fixed ones are added on top, always)
        self.users = []           # dict(id, name, position, level, created)
        self.next = 1
        self.dirty = True         # publish at the start and after every (re)connect
        if path and os.path.exists(path):
            try:
                with open(path) as handle:
                    saved = json.load(handle)
                self.levels = {int(l["number"]): str(l["name"]) for l in saved.get("levels", [])}
                self.users, self.next = list(saved.get("users", [])), int(saved.get("next", 1))
            except (OSError, ValueError, KeyError, TypeError) as error:
                log.error("cannot read %s: %s", path, error)
        self.levels.update(dict(FIXED))

    def _save(self):
        self.dirty = True
        if not self.path:
            return
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        temporary = self.path + ".tmp"
        with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
            json.dump(dict(next=self.next, levels=[dict(number=n, name=t) for n, t in sorted(self.levels.items()) if n > 2], users=self.users), handle, indent=1)
        os.replace(temporary, self.path)

    # --- levels
    def put_level(self, body):
        with self.lock:
            try:
                number = int(str(body.get("number", "")).strip())
            except ValueError:
                raise Invalid("the level number is a whole number, 3 to %d" % HIGHEST)
            old = body.get("old_number")
            old = int(old) if str(old if old is not None else "").strip() != "" else None
            if old is not None and old in dict(FIXED) or number in dict(FIXED):
                raise Invalid("levels 0, 1 and 2 (SolrexCorp, Developer, Admin) are fixed and cannot be changed")
            if not 3 <= number <= HIGHEST:
                raise Invalid("the level number is a whole number, 3 to %d" % HIGHEST)
            if old is not None and old not in self.levels:
                raise Invalid("this level does not exist any more")
            name = _text(body.get("name"), "name of the level", 40)
            if number in self.levels and number != old:
                raise Invalid("level %d already exists (%s)" % (number, self.levels[number]))
            if any(t.lower() == name.lower() and n != old for n, t in self.levels.items()):
                raise Invalid("a level with the name '%s' already exists" % name)
            if old is not None and old != number:
                del self.levels[old]
                for user in self.users:           # the people of this level keep it under its new number
                    if user["level"] == old:
                        user["level"] = number
            self.levels[number] = name
            self._save()
            return number

    def delete_level(self, number):
        with self.lock:
            try:
                number = int(number)
            except (ValueError, TypeError):
                raise Invalid("this level does not exist")
            if number in dict(FIXED):
                raise Invalid("levels 0, 1 and 2 (SolrexCorp, Developer, Admin) are fixed and cannot be removed")
            if number not in self.levels:
                raise Invalid("this level does not exist")
            holders = [u["name"] for u in self.users if u["level"] == number]
            if holders:
                raise Invalid("%d user%s still ha%s this level (%s): give them another level first" % (len(holders), "" if len(holders) == 1 else "s",
                                                                                                    "s" if len(holders) == 1 else "ve", ", ".join(holders[:4])))
            del self.levels[number]
            self._save()

    # --- users
    def put_user(self, body):
        with self.lock:
            identity = str(body.get("id") or "")
            existing = next((u for u in self.users if u["id"] == identity), None)
            if identity and existing is None:
                raise Invalid("this user does not exist any more")
            name, position = _text(body.get("name"), "full name"), _text(body.get("position"), "position")
            try:
                level = int(str(body.get("level", "")).strip())
            except ValueError:
                raise Invalid("choose a level from the list")
            if level not in self.levels:
                raise Invalid("choose a level from the list")
            if any(u["name"].lower() == name.lower() and u is not existing for u in self.users):
                raise Invalid("a user with the name '%s' already exists" % name)
            if existing:
                existing.update(name=name, position=position, level=level)
            else:
                identity = "u%d" % self.next
                self.next += 1
                self.users.append(dict(id=identity, name=name, position=position, level=level, created=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())))
            self._save()
            return identity

    def delete_user(self, identity):
        with self.lock:
            if not any(u["id"] == identity for u in self.users):
                raise Invalid("this user does not exist")
            self.users = [u for u in self.users if u["id"] != identity]
            self._save()

    # --- out
    def summary(self):
        with self.lock:
            count = {}
            for user in self.users:
                count[user["level"]] = count.get(user["level"], 0) + 1
            levels = [dict(number=n, name=t, fixed=n in dict(FIXED), users=count.get(n, 0)) for n, t in sorted(self.levels.items())]
            users = sorted((dict(u, level_name=self.levels.get(u["level"], "?")) for u in self.users), key=lambda u: (u["level"], u["name"].lower()))
            return dict(levels=levels, users=users)

    def publish(self):
        """Called from the collector's loop: sends the lists when they changed or the broker connection is new."""
        if not self.dirty or not self.collector.mqtt.connected.is_set():
            return
        self.dirty = False
        now = self.summary()
        key = self.collector.key
        self.collector.mqtt.publish(key + "/vop/levels", json.dumps([dict(number=l["number"], name=l["name"], fixed=l["fixed"]) for l in now["levels"]], separators=(",", ":")), qos=1, retain=True)
        self.collector.mqtt.publish(key + "/vop/users", json.dumps([dict(id=u["id"], name=u["name"], position=u["position"], level=u["level"]) for u in now["users"]], separators=(",", ":")), qos=1, retain=True)
