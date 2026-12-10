#!/bin/bash
# SOLREX Link - everything in one command, nothing else to type on the server:
#
#       sudo bash setup.sh
#
# Installs or updates the Link, repairs an installation damaged by version 0.3.0, switches off the
# watchdogs of services that are not installed yet, makes your remote key if there is none, starts
# the Link and shows the dashboard address and password. Safe to run again at any time.
#   sudo bash setup.sh <name>     name for the remote key (default: kostas)
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run it with sudo:   sudo bash setup.sh"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
NAME="${1:-kostas}"
CONF=/etc/solrex-link/link.ini
OWNER="${SUDO_USER:-root}"
OWNER_HOME="$(getent passwd "$OWNER" | cut -d: -f6)"

echo "== 1. install"
bash "$HERE/ServerLink/install.sh"

echo
echo "== 2. watchdogs"
python3 "$HERE/ServerLink/tools/configure.py" --config "$CONF" --watches

python3 "$HERE/ServerLink/tools/configure.py" --config "$CONF" --easy-password

echo
echo "== 3. remote key"
KEY="$(python3 "$HERE/ServerLink/tools/configure.py" --config "$CONF" --key "$NAME")"
KEYFILE="$OWNER_HOME/solrex-link-key-$NAME.txt"
if [ -n "$KEY" ]; then
    printf 'SOLREX Link remote key\nvessel server: %s\nuser = %s\nkey  = %s\n\nPut user and key in ~/.solrex/alexander.ini on your own computer, then delete this file.\n' "$(hostname)" "$NAME" "$KEY" > "$KEYFILE"
    chown "$OWNER": "$KEYFILE"; chmod 600 "$KEYFILE"
    echo "  new key for '$NAME' written to the configuration and saved in: $KEYFILE"
else
    echo "  a key is already in the configuration - nothing changed"
fi
chown root:solrex-link "$CONF"; chmod 640 "$CONF"

echo
echo "== 4. start"
systemctl enable --quiet solrex-link.service
systemctl restart solrex-link.service
sleep 4
if systemctl is-active --quiet solrex-link.service; then STATE="RUNNING"; else STATE="NOT RUNNING  ->  journalctl -u solrex-link -n 30"; fi
PASS="$(python3 - "$CONF" <<'PY'
import configparser, sys
c = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";")); c.read(sys.argv[1]); print(c.get("dashboard", "password", fallback=""))
PY
)"
echo
echo "=================================================================="
echo " SOLREX Link $(cat "$HERE/ServerLink/VERSION") is $STATE"
for IP in $(hostname -I 2>/dev/null); do case "$IP" in *:*) ;; *) echo " Dashboard:  http://$IP:8787" ;; esac; done
echo " Password:   $PASS      (lower case letters and digits; user name: anything)"
echo " Next: open the dashboard, tab 'MQTT settings', enter the user and password"
echo "       of solrex1.mqtt.net, Test connection, then Save."
echo "=================================================================="
