#!/bin/bash
# Runs ON THE SERVER (deploy.sh sends it and starts it):   sudo bash onboard.sh
# Installs or updates the collector and SOLREX Link, sets up the on-board MQTT broker the first
# time, and switches on the watchdogs of what is now installed. Safe to run again.
# The Link is done last and restarts a few seconds after the end: a remote session drops then.
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run it with sudo"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
LCONF=/etc/solrex-link/link.ini

echo "== 1. collector"
[ -f /etc/solrex/vessel.ini ] && python3 "$HERE/Server/tools/remove-examples.py" /etc/solrex/vessel.ini | sed 's/^/   /'
bash "$HERE/Server/install.sh" 2>&1 | sed 's/^/   /'

echo "== 2. on-board MQTT broker"
if [ -f /etc/mosquitto/conf.d/solrex.conf ]; then
    echo "   already set up - nothing changed"
else
    SOLREX_NO_LINK_RESTART=1 bash "$HERE/Server/tools/setup-broker.sh" 2>&1 | sed 's/^/   /' \
        || echo "   the broker could NOT be set up (see above). The collector runs, but its data has nowhere to go until it is."
fi

echo "== 3. SOLREX Link"
if [ -f "$LCONF" ]; then
    python3 "$HERE/ServerLink/tools/configure.py" --config "$LCONF" --watches 2>&1 | sed 's/^/ /'
    chown root:solrex-link "$LCONF"; chmod 640 "$LCONF"
fi
bash "$HERE/ServerLink/install.sh" 2>&1 | sed 's/^/   /'

sleep 2
state() { if systemctl is-active --quiet "$1"; then echo running; else echo "NOT running"; fi; }
echo
echo "=================================================================="
echo " collector  $(cat "$HERE/Server/VERSION")   $(state solrex-collector.service)"
echo " broker               $(state mosquitto.service)"
echo " SOLREX Link $(cat "$HERE/ServerLink/VERSION")  restarting now"
for IP in $(hostname -I 2>/dev/null); do case "$IP" in *:*) ;; *) echo " Data streams:  http://$IP:8787/streams/" ;; esac; done
echo "=================================================================="
