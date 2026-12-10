"""The VOP's users and access levels, kept on the server.

A level has a number and a name; the lower the number, the greater the access. Levels 0, 1 and 2
(SolrexCorp, Developer, Admin) are fixed. A user has a full name, a position on board and one level
from the list.

Passwords. A user sets the password alone, on a page that only works on board (userweb.py): the
first time and after "Reset password" through a personal link that works once, later with the
current password. With the switch "Manual passwords" on, an Admin (level 2) or above may also type
a password for a user of the same or a lower level, after giving the Admin's own name and password.
Passwords are kept salted and hashed (PBKDF2-SHA256) and never leave this file.

Kept in users.json and published, retained, on the on-board broker for the VOP stations:
    <vessel>/vop/levels     [{"number": 0, "name": "SolrexCorp", "fixed": true}, ...]
    <vessel>/vop/users      [{"id": "u1", "name": "...", "position": "...", "level": 3, "has_password": true}, ...]
"""
import hashlib
import hmac
import json
import logging
import os
import secrets
import threading
import time

from .streams import Invalid

log = logging.getLogger("users")
FIXED = ((0, "SolrexCorp"), (1, "Developer"), (2, "Admin"))
HIGHEST = 99
ADMIN = 2                 # this level and above (lower numbers) may set passwords by hand when the switch is on
ROUNDS = 200000
EASY = "abcdefghjkmnpqrstuvwxyz23456789"      # no 0/o, 1/l/i: a link can be read out or typed
TRIES, LOCKED = 5, 60.0


def _hash(password, salt=None, rounds=ROUNDS):
    salt = salt or secrets.token_hex(16)
    return dict(salt=salt, rounds=rounds, hash=hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), rounds).hex())


def _new_password(password, again=None):
    password = str(password or "")
    if len(password) < 8:
        raise Invalid("the password needs 8 characters or more")
    if len(password) > 128:
        raise Invalid("the password is too long")
    if again is not None and str(again) != password:
        raise Invalid("the two passwords are not the same")
    return _hash(password)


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
        self.manual = False       # the switch "Manual passwords"
        self.failed = {}          # user id -> (wrong passwords in a row, locked until, on the stopwatch)
        self.dirty = True         # publish at the start and after every (re)connect
        if path and os.path.exists(path):
            try:
                with open(path) as handle:
                    saved = json.load(handle)
                self.levels = {int(l["number"]): str(l["name"]) for l in saved.get("levels", [])}
                self.users, self.next = list(saved.get("users", [])), int(saved.get("next", 1))
                self.manual = bool(saved.get("manual", False))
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
            json.dump(dict(next=self.next, manual=self.manual, levels=[dict(number=n, name=t) for n, t in sorted(self.levels.items()) if n > 2], users=self.users), handle, indent=1)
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

    # --- passwords
    def _user(self, identity):
        user = next((u for u in self.users if u["id"] == identity), None)
        if user is None:
            raise Invalid("this user does not exist")
        return user

    def _by_name(self, name):
        name = " ".join(str(name or "").split()).lower()
        return next((u for u in self.users if u["name"].lower() == name or u["id"] == name), None)

    def _check(self, user, password):
        """True when the password is right. Five wrong ones in a row lock the user for a minute."""
        count, until = self.failed.get(user["id"], (0, 0.0))
        if time.monotonic() < until:
            raise Invalid("too many wrong passwords: wait a minute and try again")
        kept = user.get("pw")
        right = bool(kept) and hmac.compare_digest(_hash(str(password or ""), kept["salt"], kept.get("rounds", ROUNDS))["hash"], kept["hash"])
        if right:
            self.failed.pop(user["id"], None)
        else:
            count += 1
            self.failed[user["id"]] = (0, time.monotonic() + LOCKED) if count >= TRIES else (count, 0.0)
        return right

    def link(self, identity, reset=False):
        """The personal link of a user, made when needed. reset=True also takes the password away."""
        with self.lock:
            user = self._user(identity)
            if reset:
                user.pop("pw", None)
                user.pop("pw_set", None)
                user["token"] = ""
            elif user.get("pw"):
                raise Invalid("%s already has a password: use Reset password to hand out a new link" % user["name"])
            if not user.get("token"):
                user["token"] = "-".join("".join(secrets.choice(EASY) for _ in range(4)) for _ in range(4))
            self._save()
            return user["token"]

    def token_owner(self, token):
        token = str(token or "").strip().lower()
        with self.lock:
            user = next((u for u in self.users if u.get("token") and hmac.compare_digest(u["token"], token)), None) if token else None
            return dict(name=user["name"], position=user["position"]) if user else None

    def set_by_token(self, token, password, again=None):
        token = str(token or "").strip().lower()
        with self.lock:
            user = next((u for u in self.users if u.get("token") and hmac.compare_digest(u["token"], token)), None) if token else None
            if user is None:
                raise Invalid("this link is not valid any more: ask for a new one")
            user["pw"] = _new_password(password, again)
            user["token"], user["pw_set"] = "", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            user.pop("pw_by", None)
            self.failed.pop(user["id"], None)
            self._save()
            return user["name"]

    def change(self, name, current, password, again=None):
        with self.lock:
            user = self._by_name(name)
            if user is None or not user.get("pw") or not self._check(user, current):
                raise Invalid("name or current password not right")
            user["pw"] = _new_password(password, again)
            user["token"], user["pw_set"] = "", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            user.pop("pw_by", None)
            self._save()
            return user["name"]

    def set_switch(self, on):
        with self.lock:
            self.manual = bool(on)
            self._save()

    def set_manual(self, identity, password, admin_name, admin_password):
        """An Admin or above types the password of a user of the same or a lower level. Only with the switch on."""
        with self.lock:
            if not self.manual:
                raise Invalid("manual passwords are switched off")
            user = self._user(identity)
            admin = self._by_name(admin_name)
            if admin is None or not admin.get("pw") or not self._check(admin, admin_password):
                raise Invalid("your own name or password is not right")
            if admin["level"] > ADMIN:
                raise Invalid("only %s (level %d) and above may set a password by hand" % (self.levels.get(ADMIN, "Admin"), ADMIN))
            if user["level"] < admin["level"]:
                raise Invalid("%s has a higher level than you: only the same level or lower" % user["name"])
            user["pw"] = _new_password(password)
            user["token"], user["pw_set"] = "", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            user["pw_by"] = admin["name"]
            self.failed.pop(user["id"], None)
            self._save()
            return user["name"]

    def signin(self, name, password):
        """For the VOP stations: who this is and at which level, when name and password are right."""
        with self.lock:
            user = self._by_name(name)
            if user is None or not user.get("pw") or not self._check(user, password):
                raise Invalid("name or password not right")
            return dict(id=user["id"], name=user["name"], position=user["position"], level=user["level"], level_name=self.levels.get(user["level"], "?"))

    # --- out
    def summary(self):
        with self.lock:
            count = {}
            for user in self.users:
                count[user["level"]] = count.get(user["level"], 0) + 1
            levels = [dict(number=n, name=t, fixed=n in dict(FIXED), users=count.get(n, 0)) for n, t in sorted(self.levels.items())]
            users = sorted((dict(id=u["id"], name=u["name"], position=u["position"], level=u["level"], created=u.get("created", ""), level_name=self.levels.get(u["level"], "?"),
                                 has_password=bool(u.get("pw")), link_waiting=bool(u.get("token")), password_set=u.get("pw_set", ""), password_by=u.get("pw_by", "") if u.get("pw") else "")
                            for u in self.users), key=lambda u: (u["level"], u["name"].lower()))
            return dict(levels=levels, users=users, manual=self.manual)

    def publish(self):
        """Called from the collector's loop: sends the lists when they changed or the broker connection is new."""
        if not self.dirty or not self.collector.mqtt.connected.is_set():
            return
        self.dirty = False
        now = self.summary()
        key = self.collector.key
        self.collector.mqtt.publish(key + "/vop/levels", json.dumps([dict(number=l["number"], name=l["name"], fixed=l["fixed"]) for l in now["levels"]], separators=(",", ":")), qos=1, retain=True)
        self.collector.mqtt.publish(key + "/vop/users", json.dumps([dict(id=u["id"], name=u["name"], position=u["position"], level=u["level"], has_password=u["has_password"]) for u in now["users"]], separators=(",", ":")), qos=1, retain=True)
