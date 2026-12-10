"""The switch on board that allows remote SSH sessions for a limited time.

    sudo solrex-link-grant open --hours 2 --by "Chief Engineer"
    sudo solrex-link-grant close
    solrex-link-grant status

The time limit runs on the server's stopwatch (see clock.py), not on its date and time: two hours
are two hours even when the server's clock is wrong or jumps. A restart of the server closes it.
"""
import argparse
import json
import os
import sys

from . import clock, config

DEFAULT_FILE = "/var/lib/solrex-link/grant.json"


def read(path):
    """(open?, seconds left, by). A file that is missing, unreadable or from an earlier boot means closed."""
    try:
        with open(path) as handle:
            data = json.load(handle)
        left = float(data.get("until_stopwatch", 0)) - clock.stopwatch()
        if data.get("boot") != clock.boot_id() or left <= 0:
            return False, 0.0, ""
        return True, left, str(data.get("by", ""))
    except (OSError, ValueError, TypeError, AttributeError):
        return False, 0.0, ""


def write(path, seconds, by):
    """Opens for `seconds` from now; 0 closes."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w") as handle:
        json.dump({"until_stopwatch": clock.stopwatch() + seconds if seconds > 0 else 0, "boot": clock.boot_id(),
                   "by": by, "seconds": seconds, "written_utc": clock.utc()}, handle)
    os.replace(temporary, path)


def main():
    ap = argparse.ArgumentParser(description="SOLREX Link: remote access grant")
    ap.add_argument("action", choices=("open", "close", "status"))
    ap.add_argument("--hours", type=float, default=2.0)
    ap.add_argument("--by", default=os.environ.get("SUDO_USER") or os.environ.get("USER") or "")
    ap.add_argument("--config", default=None)
    args = ap.parse_args()
    cfg = config.load(args.config)
    path = cfg.get("link", "grant_file", fallback=DEFAULT_FILE).strip()
    limit = cfg.getfloat("link", "max_grant_hours", fallback=24.0)
    try:
        if args.action == "open":
            if not 0 < args.hours <= limit:
                sys.exit("hours must be more than 0 and at most %g" % limit)
            write(path, args.hours * 3600, args.by)
        elif args.action == "close":
            write(path, 0, args.by)
    except PermissionError:
        sys.exit("not allowed: run it with sudo")
    is_open, left, by = read(path)
    if is_open:
        print("Remote access is OPEN for another %s, granted by %s" % (clock.span(left), by or "?"))
    elif not cfg.getboolean("link", "require_grant", fallback=True):
        print("Remote access needs no grant on this server (require_grant = no)")
    else:
        print("Remote access is CLOSED")


if __name__ == "__main__":
    main()
