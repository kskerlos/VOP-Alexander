#!/bin/bash
# Mac: makes the app "SOLREX <Vessel>" in ~/Applications. Double-click it and the vessel server's
# dashboard opens in a window of its own, carried over MQTT by SOLREX Link. No address, no VPN.
#   bash ServerLink/tools/make-mac-app.sh alexander
# Needs: the Link client already working on this Mac (ssh <vessel> works in the Terminal).
set -euo pipefail
VESSEL="${1:-alexander}"
REMOTE="${2:-8787}"                      # port of the dashboard on the server
LOCAL="${3:-18787}"                      # port on this Mac the page is loaded from
HERE="$(cd "$(dirname "$0")/.." && pwd)"
[ "$(uname)" = Darwin ] || { echo "this script is for the Mac"; exit 1; }
NAME="$(printf '%s' "$VESSEL" | awk '{print toupper(substr($0,1,1)) substr($0,2)}')"
TITLE="SOLREX $NAME"
APP="$HOME/Applications/$TITLE.app"

# the Link client on this Mac, refreshed from this folder (from 0.5.5 it gives its session back when ssh ends it)
if [ -d "$HOME/.solrex/link" ]; then
    rm -rf "$HOME/.solrex/link/solrexlink"
    cp -R "$HERE/solrexlink" "$HOME/.solrex/link/"
    find "$HOME/.solrex/link" -name __pycache__ -prune -exec rm -rf {} + 2>/dev/null || true
fi
echo "1. Sign-in to the server without a password (the app cannot type one)"
if ssh -o BatchMode=yes -o ConnectTimeout=60 "$VESSEL" true 2>/dev/null; then
    echo "   ok: ssh $VESSEL already signs in with a key"
else
    echo "   ssh $VESSEL still asks for the password (or the vessel is offline: check  $VESSEL-link status)."
    printf "   Put an SSH key of this Mac on the server now? You type the server password once. [y/N] "
    read -r answer
    case "$answer" in
        y|Y|yes)
            ls "$HOME"/.ssh/id_ed25519.pub "$HOME"/.ssh/id_rsa.pub >/dev/null 2>&1 || ssh-keygen -t ed25519 -N "" -f "$HOME/.ssh/id_ed25519"
            ssh-copy-id "$VESSEL"
            ssh -o BatchMode=yes -o ConnectTimeout=60 "$VESSEL" true || { echo "   still not signing in with the key: stop here"; exit 1; }
            echo "   ok";;
        *) echo "   skipped: the app will say 'Permission denied' until a key is on the server";;
    esac
fi

echo "2. Building $APP"
BUILD="$(mktemp -d)"
mkdir -p "$BUILD/app/Contents/MacOS" "$BUILD/app/Contents/Resources"
sed -e "s/@HOST@/$VESSEL/" -e "s/@LOCAL@/$LOCAL/" -e "s/@REMOTE@/$REMOTE/" -e "s/@TITLE@/$TITLE/" "$HERE/macapp/main.swift" > "$BUILD/main.swift"
KIND=window
if command -v swiftc >/dev/null 2>&1 && swiftc -O "$BUILD/main.swift" -o "$BUILD/app/Contents/MacOS/app" -framework Cocoa -framework WebKit 2> "$BUILD/swift.log"; then
    :
else
    KIND=browser      # no Swift compiler here (or it refused): a small launcher that opens the page in Chrome's app window, or the default browser
    [ -s "$BUILD/swift.log" ] && { echo "   the Swift compiler stopped:"; sed 's/^/      /' "$BUILD/swift.log" | head -30; }
    cat > "$BUILD/app/Contents/MacOS/app" <<LAUNCH
#!/bin/bash
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:\$PATH"
URL="http://127.0.0.1:$LOCAL/"
show() { if [ -d "/Applications/Google Chrome.app" ]; then open -na "Google Chrome" --args --app="\$URL"; else open "\$URL"; fi; }
if nc -z 127.0.0.1 $LOCAL 2>/dev/null; then show; exit 0; fi
( for i in \$(seq 1 180); do nc -z 127.0.0.1 $LOCAL 2>/dev/null && { show; exit 0; }; sleep 0.5; done ) &
ERR="\$(ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=20 -o ServerAliveCountMax=3 -L 127.0.0.1:$LOCAL:127.0.0.1:$REMOTE $VESSEL 2>&1)"
kill %1 2>/dev/null
osascript -e "display dialog \"$TITLE: the link closed.\n\n\$(printf '%s' "\$ERR" | tr -d '\"\\\\' | tail -5)\" buttons {\"OK\"} default button 1 with icon caution" >/dev/null 2>&1
LAUNCH
fi
chmod 755 "$BUILD/app/Contents/MacOS/app"
ICON=""
if command -v sips >/dev/null && command -v iconutil >/dev/null; then
    mkdir "$BUILD/i.iconset"
    for s in 16 32 128 256 512; do
        sips -z $s $s "$HERE/solrexlink/assets/solrex-mark.png" --out "$BUILD/i.iconset/icon_${s}x${s}.png" >/dev/null 2>&1 || true
    done
    iconutil -c icns "$BUILD/i.iconset" -o "$BUILD/app/Contents/Resources/app.icns" 2>/dev/null && ICON="<key>CFBundleIconFile</key><string>app</string>"
fi
cat > "$BUILD/app/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>CFBundleName</key><string>$TITLE</string>
<key>CFBundleDisplayName</key><string>$TITLE</string>
<key>CFBundleIdentifier</key><string>tech.solrex.link.web.$VESSEL</string>
<key>CFBundleExecutable</key><string>app</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleShortVersionString</key><string>$(cat "$HERE/VERSION")</string>
<key>LSMinimumSystemVersion</key><string>11.0</string>
<key>NSHighResolutionCapable</key><true/>
<key>NSAppTransportSecurity</key><dict><key>NSAllowsLocalNetworking</key><true/><key>NSAllowsArbitraryLoadsInWebContent</key><true/></dict>
$ICON
</dict></plist>
PLIST
mkdir -p "$HOME/Applications"
[ -d "$APP" ] && mv "$APP" "$BUILD/old.app"
mv "$BUILD/app" "$APP"
codesign --force --deep -s - "$APP" >/dev/null 2>&1 || true
echo
if [ "$KIND" = window ]; then
    echo "Done: $APP  (own window)"
else
    echo "Done: $APP  (opens the page in the browser: no Swift compiler was usable on this Mac)"
fi
echo "Opening it now. Later: double-click it in ~/Applications, or drag it to the Dock."
open "$APP"
