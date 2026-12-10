"""The switch on board that allows remote SSH sessions for a limited time.

    sudo solrex-link-grant open --hours 2 --by "Chief Engineer"
    sudo solrex-link-grant close
    solrex-link-grant status
"""
import argparse
import json
import os
import sys
import time

from . import config

DEFAULT_FILE = "/var/lib/solrex-link/grant.json"


def read(path):
    """(open?, until, by). A file that is missing or unreadable means closed."""
    try:
        with open(path) as handle:
            data = json.load(handle)
        until = float(data.get("until", 0))
        return until > time.time(), until, str(data.get("by", ""))
    except (OSError, ValueError, TypeError, AttributeError):
        return False, 0.0, ""


def write(path, until, by):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w") as handle:
        json.dump({"until": until, "by": by, "granted_at": time.time()}, handle)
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
            write(path, time.time() + args.hours * 3600, args.by)
        elif args.action == "close":
            write(path, 0, args.by)
    except PermissionError:
        sys.exit("not allowed: run it with sudo")
    is_open, until, by = read(path)
    if is_open:
        print("Remote access is OPEN until %s (%.0f min left), granted by %s"
              % (time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(until)), (until - time.time()) / 60, by or "?"))
    else:
        print("Remote access is CLOSED")


if __name__ == "__main__":
    main()
