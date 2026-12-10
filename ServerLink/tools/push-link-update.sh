#!/bin/bash
# Developer computer: send this folder to the vessel and install it there, over the remote SSH.
#   ./tools/push-link-update.sh alexander            (the Host name from ~/.ssh/config)
#   ./tools/push-link-update.sh alexander --rollback
# The Link updates itself through its own line: the vessel puts the old release back by itself
# if the new one is not connected again within 2 minutes.
set -euo pipefail
HOST="${1:?usage: push-link-update.sh <ssh host> [--rollback]}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"
if [ "${2:-}" = "--rollback" ]; then
    ssh -t "$HOST" 'sudo /opt/solrex-link/current/install.sh --rollback'
    exit 0
fi
if [ "$(uname)" = Linux ]; then      # the self-test needs Linux; on a Mac the release was tested before it was published
    echo "self-test before sending..."
    ( cd "$HERE" && python3 tests/selftest.py >/dev/null 2>&1 ) || { echo "self-test FAILED - nothing sent"; exit 1; }
fi
echo "sending SOLREX Link $(cat "$HERE/VERSION") to $HOST..."
COPYFILE_DISABLE=1 tar -C "$HERE" --exclude __pycache__ --exclude '.DS_Store' -czf - solrexlink tools systemd config tests VERSION install.sh README.md \
    | ssh "$HOST" 'rm -rf ~/solrex-link-update && mkdir -p ~/solrex-link-update && tar --warning=no-unknown-keyword -xzf - -C ~/solrex-link-update'
ssh -t "$HOST" 'sudo bash ~/solrex-link-update/install.sh'
