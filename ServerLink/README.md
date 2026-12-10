# SOLREX Link – ALEXANDER

Version 0.5.5 · 10 December 2026

A small, independent app on the vessel server. It is the line to the server and the thing
that keeps the server alive. It shares no code, no folder, no user and no update with the
server software (collector etc.), so whatever happens to that software, the Link still answers.

```
developer ── solrex-link / ssh ──▶ remote broker (shore) ◀── SOLREX LINK ──▶ sshd on the server
                                                              │  watches ──▶ collector, mosquitto, ssh …
                                                              │  restarts what stopped working
                                               systemd ──────▶│  restarts the Link if it hangs or dies
```

## What it does

| | |
|---|---|
| **Remote SSH over MQTT** | ssh, scp, sftp, rsync through one outgoing MQTT connection. No open port on the vessel. |
| **Monitor** | every 15 s one status message: uptime, load, CPU, memory, disks, temperature, each watched service, last watchdog events, remote access open/closed, sessions |
| **Watchdogs** | looks at each service from the outside: systemd unit active, TCP port answers, MQTT topic still alive. Restarts a service that fails, at most 3 times per hour, then reports that it gave up |
| **Remote actions** | restart a watched service, restart the Link, reboot the server – without SSH |
| **Dashboard** | a web page served by the Link itself: overview, MQTT settings with a connection test, and the trace |
| **Data streams tab** | shows the collector's Data streams page under `/streams/` (same address, same password); the page itself belongs to the collector |
| **Trace** | one time line of who connected and disconnected and what was done; notes by hand; CSV download – the commissioning record |
| **Its own watchdog** | systemd restarts the Link when it stops reporting for 60 s or exits |

The topic check is what catches a hung service: the unit is still "active" for systemd, but it
no longer publishes. The collector is watched on `alexander/collector/status`.

## Dashboard and trace (commissioning tool)

`http://<server address>:8787` – any user name, the password that `install.sh` showed (it is in
`/etc/solrex-link/link.ini`, section `[dashboard]`). Plain HTTP on the vessel LAN; with
`bind = 127.0.0.1` it is only reachable through `ssh -L 8787:127.0.0.1:8787 alexander`.

- **Overview** – remote broker and on-board broker connected or not (with the error text), SSH
  access, server health, watched services, and every client of the on-board broker: client id,
  address, user, connected or gone and why.
- **MQTT settings** – host, port, user, password, TLS for both brokers. *Test connection* tries
  them. *Save* tests first and refuses settings that do not connect, so a typing mistake cannot
  cut the remote line; then the Link restarts with them. Stored passwords are never shown.
  Keys, watchdogs and rights are not editable here – they stay in `link.ini`.
- **Trace** – filter by kind, search, add a note with your name, download as CSV.

What the trace records (file: `/var/log/solrex-link/trace.log`, one JSON line per entry):

| Kind | Entries |
|---|---|
| `broker` | remote / on-board broker connected, connection lost (with the reason) |
| `client` | each client of the on-board broker: connected (address, user), disconnected (why), refused (wrong password) |
| `ssh` | session opened and closed (who, from which computer, duration, bytes), refused requests |
| `action` | remote restart / reboot: who, what, result |
| `watchdog` | failing, restarted, recovered, gave up |
| `grant` | remote access opened on board (by whom, until when), closed |
| `settings` | broker test passed / failed, broker settings changed (from which address) |
| `dashboard` | wrong dashboard password (address) |
| `link` | Link started, stopped, restarting |
| `note` | commissioning notes written by hand |

The client list needs the on-board broker to publish its log; `Server/tools/setup-broker.sh`
sets that (`log_dest topic`) and lets the user `link` read it.

## Commands (developer computer)

```
alexander-link status                 health, services, events, remote access
alexander-link watch                  the same, live
alexander-link restart vop            restart the VOP on the server
alexander-link restart collector      restart one watched service
alexander-link restart-link           restart the Link itself
alexander-link reboot --yes           reboot the vessel server
alexander-link ping
ssh alexander                         (uses "alexander-link proxy")
```

On board:

```
sudo solrex-link-grant open --hours 2 --by "Chief Engineer"
sudo solrex-link-grant close
solrex-link-grant status
```

Remote broker: `solrex1.mqtt.net` (port 8883 with TLS in the configuration – change it there if
the broker uses another port). Anything else is done by hand over `ssh alexander`.

## Time: the session clock

A vessel has no fixed time. The server's date and time can be hours off and can jump, and the
Link does not set it. So nothing in the Link is decided by the date and time of any machine:

- **Requests carry a ticket, not a time stamp.** The client asks the vessel for a ticket (a random
  number), signs the request together with it, and the vessel accepts each ticket once and for
  60 seconds on its own stopwatch.
- **The stopwatch** is the time since the server started. It only runs forward and ignores every
  change of date and time. Tickets, session lengths, the grant, the watchdogs and the check after
  an update all run on it.
- **The grant** is "2 hours on the stopwatch". A restart of the server closes it.
- **Logs are in UTC (GMT+0)**, as the server's clock had it. Because that clock may be wrong, every
  trace line also has a running number `n` (true order) and `up` (stopwatch seconds since the Link
  started), and lines made by a remote request record the UTC time of the computer that asked and
  the difference between the two clocks. With that, any line can be placed in real time later.
- The dashboard shows UTC and a "Vessel clock" card with the difference to your browser's clock.

## Who may do what

1. **Key per person.** Every request is signed (HMAC-SHA256) with a key from `[keys]`.
   A request that is not signed correctly gets no answer.
2. **SSH sessions** also need the **grant on board** (closes by itself; closing it ends
   sessions) and then the normal SSH login. `require_grant = no` switches the grant off.
3. **Actions** (restart, reboot) need the key only, so a dead service can be restarted when
   nobody on board is available. `actions_require_grant = yes` puts them behind the grant too.
   `allow_reboot = no` removes the reboot.
4. An action can only be one of the fixed list, on a service named in `link.ini`. The Link
   runs as its own user; `sudo` lets it restart exactly those units and reboot, nothing else.
5. Everything is written to the trace (`/var/log/solrex-link/trace.log`): user, computer, what, result.

## Install on the server

The short way: `sudo bash setup.sh` in the repository's top folder. It runs `install.sh`, switches off
the watchdogs of services that are not installed, makes your remote key if there is none (saved
in `~/solrex-link-key-<name>.txt`), starts the Link and shows the dashboard address and password.

`sudo bash remote.sh` does the same and also installs the SSH server, switches the on-board grant
off for commissioning (`require_grant = no`; back with `tools/lock.sh`) and shows what to put on
your own computer. Keys can be 64 hex characters or the easy form (`k7mp-x3rd-…`, 8 groups).

By hand:

```
sudo ./install.sh                          # starts the Link and shows the dashboard password
#   -> open the dashboard, tab MQTT settings: user and password for solrex1.mqtt.net, Test, Save
sudo nano /etc/solrex-link/link.ini        # [keys] (your key), [watch:...] if services change
sudo ./install.sh                          # again after a change of [watch:...]: writes the restart rights
```

Places: `/opt/solrex-link/current` → `/opt/solrex-link/releases/<date>-<version>`,
`/etc/solrex-link/link.ini`, `/var/log/solrex-link`, service `solrex-link`, user `solrex-link`.

Developer computer: `./tools/install-client-mac.sh alexander` (prints the ssh lines).
Broker rights: `config/mosquitto-remote-acl.example`.

## Updating the Link

```
./tools/push-link-update.sh alexander
./tools/push-link-update.sh alexander --rollback
```

The Link updates itself through its own line, so the update protects the line: a release
that does not load is not switched on, and two minutes after the switch the server checks
that the Link is running and connected to the remote broker. If not, it puts the release
before back by itself.

## Test without a ship

```
python3 tests/selftest.py      # 68 checks: monitor, watchdogs, remote actions, SSH transport, trace, dashboard
```

## Limits of this version

- A session does not survive a lost broker connection: ssh ends and is started again.
- If the server has no power, no network or a dead operating system, the Link is dead too.
  A hardware watchdog or a managed power outlet is the layer below this one.
- The grant is a command on the server; opening it from the VOP screen comes later.

## The dashboard in a window on the Mac, over MQTT

    bash ServerLink/tools/make-mac-app.sh alexander

makes `~/Applications/SOLREX Alexander.app`. Double-click: the app starts `ssh -N -L 18787:127.0.0.1:8787 alexander`
(the same ssh-over-MQTT session as `ssh alexander`, so it is encrypted end to end and needs nothing new on the
server) and shows the dashboard from the Mac's own 127.0.0.1 in a window with no address bar. Quit the app and
the link closes. View › Connect Again (⌘K) after the vessel was offline.

The app signs in with an SSH key (it cannot type the server password); the script offers to put the Mac's key
on the server once. With Xcode's Swift compiler the app has a window of its own (`macapp/main.swift`); without,
it is a launcher that opens the page in Chrome's app window or the default browser.
Not in the app's own window: downloading the trace as CSV.
