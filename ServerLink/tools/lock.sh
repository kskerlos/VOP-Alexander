#!/bin/bash
# End of commissioning mode: remote SSH needs the grant on board again.
#   sudo bash /opt/solrex-link/current/tools/lock.sh
# A running remote session ends a few seconds later (the Link restarts detached).
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run it with sudo"; exit 1; }
python3 "$(dirname "$0")/configure.py" --config /etc/solrex-link/link.ini --set link require_grant yes
chown root:solrex-link /etc/solrex-link/link.ini; chmod 640 /etc/solrex-link/link.ini
systemd-run --quiet --on-active=3 systemctl restart solrex-link.service
echo "Remote SSH now needs the grant on board:  sudo solrex-link-grant open --hours 2"
