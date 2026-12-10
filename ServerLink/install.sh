#!/bin/bash
# SOLREX Link: first installation and every update. Independent of the server software.
#   sudo ./install.sh              install this folder as a new release and restart the Link
#   sudo ./install.sh --rollback   go back to the release before the current one
# After an update the Link is checked: if it is not running and connected to the remote broker
# within 2 minutes, the release before is put back automatically (so an update cannot cut the line).
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
BASE=/opt/solrex-link
REL="$BASE/releases"
CONF=/etc/solrex-link/link.ini

restart_later() {      # the Link may be carrying the SSH session that runs this: restart it detached
    systemctl daemon-reload
    systemd-run --quiet --on-active=5 --unit="solrex-link-restart-$(date +%s)" systemctl restart solrex-link.service
}

if [ "${1:-}" = "--verify" ]; then        # called by a timer after an update; $2 = release to go back to, $3 = was it connected before
    PREV="${2:-}"; WAS_CONNECTED="${3:-0}"
    # stopwatch seconds (time since the machine started), not date and time: see solrexlink/clock.py
    NOW=$(cut -d. -f1 /proc/uptime); SEEN=$(cat /run/solrex-link/alive 2>/dev/null || echo 0)
    ACTIVE=0; systemctl is-active --quiet solrex-link.service && ACTIVE=1
    CONNECTED=0; [ $((NOW - SEEN)) -lt 30 ] && CONNECTED=1
    # good: running, and connected - or not connected but the release before was not connected either
    # (broker not set up yet, vessel offline): then the new release is not the reason
    if [ "$ACTIVE" = 1 ] && { [ "$CONNECTED" = 1 ] || [ "$WAS_CONNECTED" != 1 ]; }; then
        logger -t solrex-link "update check passed (running: yes, connected: $CONNECTED)"
        exit 0
    fi
    CUR="$(readlink -f "$BASE/current" 2>/dev/null || true)"
    case "$PREV" in "$REL"/*) ;; *) PREV="" ;; esac          # only a real release folder
    if [ -n "$PREV" ] && [ -d "$PREV" ] && [ "$PREV" != "$CUR" ]; then
        logger -t solrex-link "update check FAILED: going back to $(basename "$PREV")"
        ln -sfn "$PREV" "$BASE/current"
        cp "$PREV/systemd/solrex-link.service" /etc/systemd/system/
        systemctl daemon-reload
        systemctl restart solrex-link.service
    else
        logger -t solrex-link "update check FAILED and there is no older release to go back to"
    fi
    exit 0
fi

if [ "${1:-}" = "--rollback" ]; then
    CUR="$(readlink -f "$BASE/current")"
    PREV="$(ls -1d "$REL"/*/ | sed 's#/$##' | sort | grep -B1 -x "$CUR" | head -1)"
    [ -n "$PREV" ] && [ "$PREV" != "$CUR" ] || { echo "no older release to go back to"; exit 1; }
    ln -sfn "$PREV" "$BASE/current"
    cp "$PREV/systemd/solrex-link.service" /etc/systemd/system/
    echo "rolled back to $(basename "$PREV") (version $(cat "$PREV/VERSION")); the Link restarts in 5 s"
    restart_later
    exit 0
fi

command -v python3 >/dev/null || { echo "python3 is missing"; exit 1; }
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' || { echo "python 3.8 or newer is needed"; exit 1; }

id solrex-link >/dev/null 2>&1 || useradd --system --home-dir "$BASE" --shell /usr/sbin/nologin solrex-link
mkdir -p "$REL" /etc/solrex-link /var/lib/solrex-link/settings /var/log/solrex-link
chown solrex-link:solrex-link /var/lib/solrex-link/settings; chmod 700 /var/lib/solrex-link/settings   # MQTT settings saved from the dashboard
chown solrex-link:solrex-link /var/log/solrex-link
chown root:root /var/lib/solrex-link; chmod 755 /var/lib/solrex-link     # only root (sudo solrex-link-grant) opens remote access

STAMP="$(date -u +%Y%m%d-%H%M%S)-$(cat "$HERE/VERSION")"
NEW="$REL/$STAMP"
OLD=""; [ -e "$BASE/current" ] && OLD="$(readlink -f "$BASE/current")"      # empty on a first installation
WAS_CONNECTED=0
[ -f /run/solrex-link/alive ] && [ $(( $(cut -d. -f1 /proc/uptime) - $(cat /run/solrex-link/alive) )) -lt 30 ] && WAS_CONNECTED=1
mkdir -p "$NEW"
cp -R "$HERE/solrexlink" "$HERE/tools" "$HERE/systemd" "$HERE/config" "$HERE/tests" "$HERE/VERSION" "$HERE/install.sh" "$HERE/README.md" "$NEW/"
find "$NEW" -name __pycache__ -type d -prune -exec rm -rf {} +
chown -R root:root "$NEW"
# Readable by the service user whatever the modes were on the computer the files came from
# (files sent from a Mac can arrive readable by their owner only: the service then cannot load its own code).
chmod -R u=rwX,go=rX "$NEW"; chmod 755 "$BASE" "$REL" "$NEW/install.sh"

# a release that the service user cannot load is never switched on (tested as that user, not as root)
runuser -u solrex-link -- sh -c "cd '$NEW' && python3 -c 'import solrexlink.agent, solrexlink.client, solrexlink.grant'" \
    || { echo "the new release does not load for the user solrex-link - nothing changed"; rm -rf "$NEW"; exit 1; }

# 0.5.5: four remote sessions at a time (the old default of two is used up by one deploy plus the dashboard window)
[ -f "$CONF" ] && sed -i -E 's/^max_sessions( *)= *2( .*)?$/max_sessions\1= 4\2/' "$CONF"
if [ ! -f "$CONF" ]; then
    cp "$HERE/config/link.ini" "$CONF"
    DASH="$(python3 "$HERE/tools/configure.py" --new-password)"
    sed -i "s/^password = SET-BY-INSTALL.*/password = $DASH/" "$CONF"
    chown root:solrex-link "$CONF"; chmod 640 "$CONF"
    echo "DASHBOARD: http://<this server>:8787   password: $DASH   (it is in $CONF, section [dashboard])"
    echo "NEW configuration written: $CONF  -> set the [link] user/password, [keys] and the [watch:...] services"
fi

# the Link may restart exactly the units named in the configuration, and reboot - nothing else
SUDOERS="$(mktemp)"
python3 - "$CONF" > "$SUDOERS" <<'PY'
import configparser, re, sys
c = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";")); c.read(sys.argv[1])
print("# written by SOLREX Link install.sh from %s - do not edit" % sys.argv[1])
for name in c.sections():
    unit = c.get(name, "unit", fallback="").strip() if name.startswith("watch:") else ""
    if unit and re.match(r"^[A-Za-z0-9@_.\-]+$", unit):
        print("solrex-link ALL=(root) NOPASSWD: /usr/bin/systemctl restart %s" % unit)
if c.getboolean("link", "allow_reboot", fallback=True):
    print("solrex-link ALL=(root) NOPASSWD: /usr/bin/systemctl reboot")
PY
if visudo -cf "$SUDOERS" >/dev/null; then install -m 440 -o root -g root "$SUDOERS" /etc/sudoers.d/solrex-link; else echo "WARNING: sudoers file not valid, not installed"; fi
rm -f "$SUDOERS"

[ -L "$BASE/current" ] && [ ! -e "$BASE/current" ] && rm -f "$BASE/current"      # a broken link: remove it first
# a check still waiting from an install before this one must not judge this one
systemctl stop 'solrex-link-verify-*.timer' 'solrex-link-verify-*.service' 2>/dev/null || true
ln -sfn "$NEW" "$BASE/current"
cp "$NEW/systemd/solrex-link.service" /etc/systemd/system/
printf '#!/bin/sh\ncd /opt/solrex-link/current && exec /usr/bin/python3 -m solrexlink.grant "$@" --config %s\n' "$CONF" > /usr/local/bin/solrex-link-grant
chmod 755 /usr/local/bin/solrex-link-grant
ls -1d "$REL"/*/ | sed 's#/$##' | sort | head -n -5 | while read -r old; do rm -rf "$old"; done

systemctl daemon-reload
if true; then
    systemctl enable --quiet solrex-link.service
    restart_later
    echo "the Link (re)starts in 5 s (a remote session drops once and can reconnect)"
    if [ -n "$OLD" ] && [ "$OLD" != "$NEW" ]; then
        systemd-run --quiet --on-active=120 --unit="solrex-link-verify-$(date +%s)" /bin/bash "$NEW/install.sh" --verify "$OLD" "$WAS_CONNECTED"
        echo "it is checked in 2 minutes; if it does not run (or lost the broker connection it had), the release before comes back"
    fi
    python3 "$NEW/tools/configure.py" --config "$CONF" --has-key || echo "no key in [keys] yet: remote SSH and remote restart stay refused until you add one"
fi
echo "installed SOLREX Link release $STAMP"
echo "after a change of [watch:...] units in $CONF run this install again (it rewrites the restart rights)"
