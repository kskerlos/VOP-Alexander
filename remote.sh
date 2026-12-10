#!/bin/bash
# SOLREX Link - make this server fully reachable from far away, so nobody has to sit at it again:
#
#       sudo bash remote.sh
#
# After this one run everything else is done from your own computer (ssh, updates, restarts).
# It does, in this order:
#   1. setup.sh            install or update the Link, start it
#   2. SSH server          installs openssh-server if it is missing, starts it, switches its watchdog on
#   3. commissioning mode  remote SSH no longer needs somebody on board to open access first
#                          (your personal key and the normal SSH login are still needed)
#   4. easy key            your remote key in a form you can read off the screen and type
#   5. shows exactly what to put on your own computer
#
# Back to normal later, from your own computer:   ssh alexander sudo bash /opt/solrex-link/current/tools/lock.sh
#   sudo bash remote.sh <name>     name for the remote key (default: kostas)
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run it with sudo:   sudo bash remote.sh"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
NAME="${1:-kostas}"
CONF=/etc/solrex-link/link.ini
CFG="$HERE/ServerLink/tools/configure.py"
OWNER="${SUDO_USER:-root}"
OWNER_HOME="$(getent passwd "$OWNER" | cut -d: -f6)"

bash "$HERE/setup.sh" "$NAME" > /tmp/solrex-setup.log 2>&1 || { cat /tmp/solrex-setup.log; echo "setup.sh failed - see above"; exit 1; }
echo "== 1. Link installed (details: /tmp/solrex-setup.log)"

echo "== 2. SSH server"
if ! systemctl cat ssh.service >/dev/null 2>&1; then
    echo "   installing openssh-server (needs internet, can take a minute)..."
    DEBIAN_FRONTEND=noninteractive apt-get install -y openssh-server >/tmp/solrex-apt.log 2>&1 \
        || { apt-get update >/dev/null 2>&1; DEBIAN_FRONTEND=noninteractive apt-get install -y openssh-server >>/tmp/solrex-apt.log 2>&1; } \
        || echo "   COULD NOT install openssh-server (see /tmp/solrex-apt.log). Remote SSH will not work until it is installed."
fi
SSH_OK=no
if systemctl cat ssh.service >/dev/null 2>&1; then
    systemctl enable --now ssh.service >/dev/null 2>&1 || true
    systemctl is-active --quiet ssh.service && SSH_OK=yes
    echo "   SSH server running: $SSH_OK"
fi
python3 "$CFG" --config "$CONF" --watches 2>&1 | sed 's/^/ /'

echo "== 3. commissioning mode: remote SSH without the grant on board"
python3 "$CFG" --config "$CONF" --set link require_grant no

echo "== 4. remote key"
KEY="$(python3 "$CFG" --config "$CONF" --key "$NAME" --easy-key)"
KEYFILE="$OWNER_HOME/solrex-link-key-$NAME.txt"
if [ -z "$KEY" ]; then
    KEY="$(python3 - "$CONF" "$NAME" <<'PY'
import configparser, sys
c = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";")); c.read(sys.argv[1]); print(c.get("keys", sys.argv[2].lower(), fallback=""))
PY
)"
fi
printf 'user = %s\nkey  = %s\n' "$NAME" "$KEY" > "$KEYFILE"; chown "$OWNER": "$KEYFILE"; chmod 600 "$KEYFILE"
chown root:solrex-link "$CONF"; chmod 640 "$CONF"

# the Link may restart exactly the watched units: rewrite the rights now that SSH is watched, then restart
bash "$HERE/ServerLink/install.sh" >> /tmp/solrex-setup.log 2>&1 || true
systemctl restart solrex-link.service
sleep 5
if systemctl is-active --quiet solrex-link.service; then STATE="RUNNING"; else STATE="NOT RUNNING  ->  journalctl -u solrex-link -n 30"; fi

# what the broker settings are now (they may have been changed in the dashboard)
read -r BHOST BPORT BTLS VESSEL DPASS <<EOF2
$(cd /opt/solrex-link/current && python3 - <<'PY'
from solrexlink import config
c = config.load("/etc/solrex-link/link.ini")
s = c["link"]
tls = s.getboolean("tls", fallback=False)
print(s.get("host", "?"), s.get("port", "8883" if tls else "1883"), "yes" if tls else "no", c.get("vessel", "key"), c.get("dashboard", "password", fallback="") or "-")
PY
)
EOF2
CONNECTED=no; [ -f /run/solrex-link/alive ] && [ $(( $(cut -d. -f1 /proc/uptime) - $(cat /run/solrex-link/alive) )) -lt 30 ] && CONNECTED=yes

cat <<TXT

======================================================================
 SOLREX Link $(cat "$HERE/ServerLink/VERSION") is $STATE
 Connected to the remote broker: $CONNECTED        SSH server: $SSH_OK
 Dashboard password: $DPASS
======================================================================
 NOTHING MORE TO DO ON THIS SERVER.  On your own computer:

 1)  In the folder ServerLink:     ./tools/install-client-mac.sh $VESSEL

 2)  Put this into  ~/.solrex/$VESSEL.ini   (letters are lower case):

        [vessel]
        key = $VESSEL

        [link]
        host     = $BHOST
        port     = $BPORT
        tls      = $BTLS
        username = <your user on the broker>
        password = <its password>
        user     = $NAME
        key      = $KEY

 3)  In  ~/.ssh/config  the line   User $OWNER

 4)  $VESSEL-link status        then        ssh $VESSEL
     (ssh asks for the password of '$OWNER' on this server)
======================================================================
TXT
