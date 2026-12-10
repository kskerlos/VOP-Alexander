#!/usr/bin/env python3
"""Small edits of link.ini that setup.sh does for you, so nothing has to be typed on the server.
Changes single lines only; comments and everything else in the file stay as they are.

    configure.py --config FILE --watches        switch each [watch:...] on or off: on when its systemd unit is installed
    configure.py --config FILE --key NAME       make a key for NAME in [keys] if [keys] has no key yet; prints the key
    configure.py --config FILE --key NAME --easy-key   also replace NAME's key when it is the long hex form
    configure.py --config FILE --set SECTION KEY VALUE change one value
    configure.py --config FILE --easy-password  replace a dashboard password that has look-alike characters (O 0 l 1 I)
    configure.py --new-password                 print a password that is easy to read and type
"""
import argparse
import re
import secrets
import subprocess
import sys


def sections(lines):
    """[(name, first line index, index after the last line)]"""
    found, current = [], None
    for i, line in enumerate(lines):
        m = re.match(r"^\[(.+)\]\s*$", line.strip())
        if m:
            if current:
                found.append((current[0], current[1], i))
            current = (m.group(1), i)
    if current:
        found.append((current[0], current[1], len(lines)))
    return found


def value(lines, start, end, key):
    for line in lines[start + 1:end]:
        m = re.match(r"^%s\s*=\s*([^#;]*)" % re.escape(key), line)
        if m:
            return m.group(1).strip()
    return None


def set_value(lines, start, end, key, new):
    for i in range(start + 1, end):
        if re.match(r"^%s\s*=" % re.escape(key), lines[i]):
            lines[i] = "%s = %s" % (key, new)
            return
    last = end
    while last > start + 1 and (not lines[last - 1].strip() or lines[last - 1].lstrip().startswith("#")):
        last -= 1                                   # after the section's last real line
    lines.insert(last, "%s = %s" % (key, new))


def installed(unit, check):
    try:
        return subprocess.run(check.split() + [unit], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


EASY = "abcdefghjkmnpqrstuvwxyz23456789"          # lower case, no o 0 l 1 i


def new_password():
    return "-".join("".join(secrets.choice(EASY) for _ in range(4)) for _ in range(3))      # e.g. k7mp-x3rd-9hqa


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config")
    ap.add_argument("--easy-password", action="store_true")
    ap.add_argument("--new-password", action="store_true")
    ap.add_argument("--easy-key", action="store_true")
    ap.add_argument("--has-key", action="store_true", help="exit 0 when [keys] holds a key (either form)")
    ap.add_argument("--set", nargs=3, metavar=("SECTION", "KEY", "VALUE"))
    ap.add_argument("--watches", action="store_true")
    ap.add_argument("--key", default="")
    ap.add_argument("--unit-check", default="systemctl cat", help="command that succeeds when a unit is installed")
    args = ap.parse_args()
    if args.new_password:
        print(new_password())
        return
    if not args.config:
        ap.error("--config is needed")
    with open(args.config) as handle:
        lines = handle.read().split("\n")
    if args.has_key:
        found = [s for s in sections(lines) if s[0] == "keys"]
        keys = [l for l in lines[found[0][1] + 1:found[0][2]] if re.match(r"^[A-Za-z0-9_.\-]+\s*=\s*[A-Za-z0-9\-]{24,}", l)] if found else []
        sys.exit(0 if keys else 1)
    changed = False
    if args.watches:
        for name in [s[0] for s in sections(lines) if s[0].startswith("watch:")]:
            _, start, end = [s for s in sections(lines) if s[0] == name][0]      # indexes move when a line is added
            unit = value(lines, start, end, "unit")
            if not unit:
                continue
            want = "yes" if installed(unit, args.unit_check) else "no"
            if (value(lines, start, end, "enabled") or "yes") != want:
                set_value(lines, start, end, "enabled", want)
                changed = True
            sys.stderr.write("  watch %-12s %-28s %s\n" % (name[6:], unit, "on" if want == "yes" else "OFF - the service is not installed on this server"))
    if args.easy_password:
        found = [s for s in sections(lines) if s[0] == "dashboard"]
        if found:
            _, start, end = found[0]
            now = value(lines, start, end, "password") or ""
            if now and now != "SET-BY-INSTALL" and any(c not in EASY + "-" for c in now):
                set_value(lines, start, end, "password", new_password())
                changed = True
                sys.stderr.write("  the dashboard password had look-alike characters: a new one was made\n")
    if args.key:
        found = [s for s in sections(lines) if s[0] == "keys"]
        if not found:
            lines += ["", "[keys]"]
            found = [("keys", len(lines) - 1, len(lines))]
        _, start, end = found[0]
        mine = [i for i in range(start + 1, end) if re.match(r"^%s\s*=" % re.escape(args.key.lower()), lines[i])]
        have = [l for l in lines[start + 1:end] if re.match(r"^[A-Za-z0-9_.\-]+\s*=\s*[A-Za-z0-9\-]{24,}", l)]
        old_hex = bool(mine) and re.match(r"^[^=]+=\s*[0-9a-fA-F]{32,}\s*$", lines[mine[0]]) is not None
        if not have or (args.easy_key and old_hex):
            # 8 groups of 4 from 31 characters: about 158 bits, and nothing that looks like something else
            key = "-".join("".join(secrets.choice(EASY) for _ in range(4)) for _ in range(8))
            if mine:
                lines[mine[0]] = "%s = %s" % (args.key.lower(), key)
            else:
                lines.insert(start + 1, "%s = %s" % (args.key.lower(), key))
            changed = True
            print(key)
    if args.set:
        section, key, new = args.set
        found = [s for s in sections(lines) if s[0] == section]
        if not found:
            lines += ["", "[%s]" % section]
            found = [(section, len(lines) - 1, len(lines))]
        if value(lines, found[0][1], found[0][2], key) != new:
            set_value(lines, found[0][1], found[0][2], key, new)
            changed = True
    if changed:
        with open(args.config, "w") as handle:
            handle.write("\n".join(lines))


if __name__ == "__main__":
    main()
