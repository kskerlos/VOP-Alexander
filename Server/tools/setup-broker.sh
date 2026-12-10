#!/bin/bash
# This server is the MQTT broker on board. Sets up Mosquitto for it, once:
#   users      collector (writes the vessel data), vop (the VOP stations: read), link (SOLREX Link: read)
#   listener   1883 on the vessel LAN, no anonymous access
# and writes the collector's and the Link's passwords into their configuration files.
#   sudo ./tools/setup-broker.sh            (run again = new passwords)
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
VCONF=/etc/solrex/vessel.ini
LCONF=/etc/solrex-link/link.ini
[ -f "$VCONF" ] || { echo "$VCONF is missing: run install.sh first"; exit 1; }
if ! command -v mosquitto >/dev/null; then
    echo "installing mosquitto..."
    apt-get install -y mosquitto || { echo "mosquitto could not be installed (no internet?). Install the package, then run this again."; exit 1; }
fi
KEY="$(python3 - "$VCONF" <<'PY'
import configparser, sys
c = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";")); c.read(sys.argv[1]); print(c.get("vessel", "key"))
PY
)"
PASSWD=/etc/mosquitto/solrex.passwd
ACL=/etc/mosquitto/solrex.acl
P_COLLECTOR="$(python3 -c 'import secrets; print(secrets.token_urlsafe(18))')"
P_VOP="$(python3 -c 'import secrets; print(secrets.token_urlsafe(12))')"
P_LINK="$(python3 -c 'import secrets; print(secrets.token_urlsafe(18))')"
: > "$PASSWD"; chmod 600 "$PASSWD"
mosquitto_passwd -b "$PASSWD" collector "$P_COLLECTOR"
mosquitto_passwd -b "$PASSWD" vop "$P_VOP"
mosquitto_passwd -b "$PASSWD" link "$P_LINK"
cat > "$ACL" <<TXT
user collector
topic readwrite $KEY/#
topic read #
topic read \$SYS/#

user vop
topic read $KEY/#

user link
topic read $KEY/#
topic read \$SYS/#
TXT
chown mosquitto:mosquitto "$PASSWD" "$ACL" 2>/dev/null || true
chmod 600 "$ACL"
cat > /etc/mosquitto/conf.d/solrex.conf <<TXT
# written by SOLREX setup-broker.sh
listener 1883
allow_anonymous false
password_file $PASSWD
acl_file $ACL
# the broker also publishes its own log: SOLREX Link reads from it who connected and disconnected
log_dest topic
connection_messages true
TXT

set_value() {   # file section key value : changes one line inside one section, keeps everything else
    python3 - "$1" "$2" "$3" "$4" <<'PY'
import re, sys
path, section, key, value = sys.argv[1:5]
lines, inside, done = open(path).read().split("\n"), False, False
for i, line in enumerate(lines):
    if line.strip().startswith("["):
        if inside and not done:
            lines.insert(i, "%s = %s" % (key, value)); done = True; break
        inside = line.strip() == "[%s]" % section
    elif inside and re.match(r"^%s\s*=" % re.escape(key), line):
        lines[i] = "%s = %s" % (key, value); done = True; break
if inside and not done:
    lines.append("%s = %s" % (key, value))
open(path, "w").write("\n".join(lines))
PY
}
set_value "$VCONF" broker username collector
set_value "$VCONF" broker password "$P_COLLECTOR"
if [ -f "$LCONF" ]; then
    set_value "$LCONF" local-broker username link
    set_value "$LCONF" local-broker password "$P_LINK"
fi
systemctl enable --quiet mosquitto
systemctl restart mosquitto
systemctl restart solrex-collector 2>/dev/null || true
# (onboard.sh restarts the Link itself, later and detached: a remote session may be riding on it)
[ -n "${SOLREX_NO_LINK_RESTART:-}" ] || { systemctl is-enabled --quiet solrex-link 2>/dev/null && systemctl restart solrex-link || true; }
echo
echo "The broker on board is ready: this server, port 1883."
echo "For the VOP stations:   user  vop     password  $P_VOP     topics  $KEY/#  (read only)"
[ -f "$LCONF" ] || echo "SOLREX Link is not installed yet: after installing it, run this again (it sets the Link's password)."
