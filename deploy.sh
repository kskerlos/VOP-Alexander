#!/bin/bash
# Your own computer: send the collector and SOLREX Link to the vessel server and install both there.
#
#       ./deploy.sh alexander          (the Host name from ~/.ssh/config)
#
# Goes over the remote SSH of SOLREX Link. Asks for the server password (ssh, then sudo).
# The Link restarts at the end, so the connection drops once; wait ten seconds and it is back.
set -euo pipefail
HOST="${1:-alexander}"
HERE="$(cd "$(dirname "$0")" && pwd)"
if [ "$(uname)" = Linux ]; then      # the self-tests need Linux; on a Mac the release was tested before it was published
    echo "self-tests before sending..."
    ( cd "$HERE/Server" && python3 tests/selftest.py >/dev/null 2>&1 ) || { echo "collector self-test FAILED - nothing sent"; exit 1; }
    ( cd "$HERE/ServerLink" && python3 tests/selftest.py >/dev/null 2>&1 ) || { echo "Link self-test FAILED - nothing sent"; exit 1; }
fi
# keep the client on this computer at the same version as what is being sent
bash "$HERE/ServerLink/tools/install-client-mac.sh" "$HOST" >/dev/null
echo "sending collector $(cat "$HERE/Server/VERSION") and Link $(cat "$HERE/ServerLink/VERSION") to $HOST ..."
COPYFILE_DISABLE=1 tar -C "$HERE" --exclude __pycache__ --exclude '.DS_Store' -czf - Server ServerLink onboard.sh \
    | ssh "$HOST" 'rm -rf ~/solrex-update && mkdir -p ~/solrex-update && tar --warning=no-unknown-keyword -xzf - -C ~/solrex-update'
echo "installing on $HOST ..."
ssh -t "$HOST" 'sudo bash ~/solrex-update/onboard.sh'
echo
echo "Done. In ten seconds:   ~/.solrex/bin/$HOST-link status"
