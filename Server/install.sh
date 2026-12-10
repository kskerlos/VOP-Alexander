#!/bin/bash
# SOLREX vessel server: first installation and every update.
#   sudo ./install.sh              install this folder as a new release and (re)start the services
#   sudo ./install.sh --rollback   go back to the release before the current one
# Needs only python3 (3.8 or newer). The configuration /etc/solrex/vessel.ini is never overwritten.
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
BASE=/opt/solrex
REL="$BASE/releases"

restart_services() {
    systemctl daemon-reload
    systemctl restart solrex-collector.service
}

if [ "${1:-}" = "--rollback" ]; then
    CUR="$(readlink -f "$BASE/current")"
    PREV="$(ls -1d "$REL"/*/ | sed 's#/$##' | sort | grep -B1 -x "$CUR" | head -1)"
    [ -n "$PREV" ] && [ "$PREV" != "$CUR" ] || { echo "no older release to go back to"; exit 1; }
    ln -sfn "$PREV" "$BASE/current"
    echo "rolled back to $(basename "$PREV") (version $(cat "$PREV/VERSION"))"
    restart_services
    exit 0
fi

command -v python3 >/dev/null || { echo "python3 is missing"; exit 1; }
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' || { echo "python 3.8 or newer is needed"; exit 1; }

id solrex >/dev/null 2>&1 || useradd --system --home-dir "$BASE" --shell /usr/sbin/nologin solrex
getent group dialout >/dev/null && usermod -a -G dialout solrex || true
mkdir -p "$REL" /etc/solrex /var/log/solrex/nmea /var/lib/solrex
chown solrex:solrex /var/lib/solrex; chmod 750 /var/lib/solrex          # streams and brokers made on the Data streams page
chown -R solrex:solrex /var/log/solrex

STAMP="$(date -u +%Y%m%d-%H%M%S)-$(cat "$HERE/VERSION")"
NEW="$REL/$STAMP"
mkdir -p "$NEW"
cp -R "$HERE/solrex" "$HERE/tools" "$HERE/systemd" "$HERE/config" "$HERE/tests" "$HERE/VERSION" "$HERE/install.sh" "$HERE/README.md" "$NEW/"
find "$NEW" -name __pycache__ -type d -prune -exec rm -rf {} +
chown -R root:root "$NEW"
# Readable by the service user whatever the modes were on the computer the files came from
# (files sent from a Mac can arrive readable by their owner only: the service then cannot load its own code).
chmod -R u=rwX,go=rX "$NEW"; chmod 755 "$BASE" "$REL" "$NEW/install.sh"

# a release that does not even load is never switched on
# a release that the service user cannot load is never switched on (tested as that user, not as root)
runuser -u solrex -- sh -c "cd '$NEW' && python3 -c 'import solrex.collector'" \
    || { echo "the new release does not load for the user solrex - nothing changed"; rm -rf "$NEW"; exit 1; }

if [ ! -f /etc/solrex/vessel.ini ]; then
    cp "$HERE/config/alexander.ini" /etc/solrex/vessel.ini
    chown root:solrex /etc/solrex/vessel.ini; chmod 640 /etc/solrex/vessel.ini
    echo "NEW configuration written: /etc/solrex/vessel.ini  -> set the NMEA sources"
fi

ln -sfn "$NEW" "$BASE/current"
cp "$NEW/systemd/solrex-collector.service" "$NEW/systemd/solrex-broker.service" "$NEW/systemd/solrex-broker.path" /etc/systemd/system/
printf '#!/bin/sh\nexec /usr/bin/python3 /opt/solrex/current/tools/watch.py --config /etc/solrex/vessel.ini "$@"\n' > /usr/local/bin/solrex-watch
chmod 755 /usr/local/bin/solrex-watch

# keep the 5 newest releases
ls -1d "$REL"/*/ | sed 's#/$##' | sort | head -n -5 | while read -r old; do rm -rf "$old"; done

systemctl daemon-reload
systemctl enable --quiet solrex-collector.service
# the on-board broker's logins are made on the page; this root service applies them when they change
systemctl enable --quiet --now solrex-broker.path
if [ -f /etc/mosquitto/conf.d/solrex.conf ]; then
    python3 "$NEW/tools/broker-apply.py" | sed 's/^/broker: /' || true
fi
restart_services
echo "installed release $STAMP"
echo "check:  systemctl status solrex-collector   |   solrex-watch"
