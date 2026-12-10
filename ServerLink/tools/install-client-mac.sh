#!/bin/bash
# Developer computer (Mac or Linux): puts the Link client in ~/.solrex/link and prepares ssh.
#   ./tools/install-client-mac.sh alexander
set -euo pipefail
VESSEL="${1:-alexander}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"
DEST="$HOME/.solrex"
mkdir -p "$DEST/link/tools" "$DEST/bin"; chmod 700 "$DEST"
rm -rf "$DEST/link/solrexlink"
cp -R "$HERE/solrexlink" "$DEST/link/"
cp "$HERE/tools/solrex-link" "$DEST/link/tools/"; chmod 755 "$DEST/link/tools/solrex-link"
if [ ! -f "$DEST/$VESSEL.ini" ]; then
    sed "s/^key = alexander/key = $VESSEL/" "$HERE/config/client-example.ini" > "$DEST/$VESSEL.ini"
    chmod 600 "$DEST/$VESSEL.ini"
    echo "new: $DEST/$VESSEL.ini  -> set the broker, your user and your key"
fi
# short command per vessel:  alexander-link status | restart collector | reboot --yes ...
printf '#!/bin/sh\nexec python3 "%s/link/tools/solrex-link" --config "%s/%s.ini" "$@"\n' "$DEST" "$DEST" "$VESSEL" > "$DEST/bin/$VESSEL-link"
chmod 755 "$DEST/bin/$VESSEL-link"
cat <<TXT

Add to ~/.ssh/config:

Host $VESSEL
    User <your login on the vessel server>
    ProxyCommand $DEST/bin/$VESSEL-link proxy
    HostKeyAlias $VESSEL-server
    ServerAliveInterval 20
    ServerAliveCountMax 3

Add to ~/.zshrc:   export PATH="\$HOME/.solrex/bin:\$PATH"

Then:   $VESSEL-link status
        $VESSEL-link restart collector
        ssh $VESSEL
TXT
