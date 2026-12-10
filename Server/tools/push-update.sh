#!/bin/bash
# Developer computer: send this Server folder to the vessel and install it there, over the remote SSH.
#   ./tools/push-update.sh alexander            (the Host name from ~/.ssh/config)
#   ./tools/push-update.sh alexander --rollback
# Goes over the remote SSH of SOLREX Link. On board: sudo solrex-link-grant open --hours 2
set -euo pipefail
HOST="${1:?usage: push-update.sh <ssh host> [--rollback]}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"
if [ "${2:-}" = "--rollback" ]; then
    ssh -t "$HOST" 'sudo /opt/solrex/current/install.sh --rollback'
    exit 0
fi
if [ "$(uname)" = Linux ]; then      # the self-test needs Linux; on a Mac the release was tested before it was published
    echo "self-test before sending..."
    ( cd "$HERE" && python3 tests/selftest.py >/dev/null 2>&1 ) || { echo "self-test FAILED - nothing sent"; exit 1; }
fi
VERSION="$(cat "$HERE/VERSION")"
echo "sending version $VERSION to $HOST..."
COPYFILE_DISABLE=1 tar -C "$HERE" --exclude __pycache__ --exclude '.DS_Store' -czf - solrex tools systemd config tests VERSION install.sh README.md \
    | ssh "$HOST" 'rm -rf ~/solrex-update && mkdir -p ~/solrex-update && tar --warning=no-unknown-keyword -xzf - -C ~/solrex-update'
ssh -t "$HOST" 'sudo bash ~/solrex-update/install.sh'
echo "done. Check with:  alexander-link status"
