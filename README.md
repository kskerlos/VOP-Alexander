# VOP – ALEXANDER

Software for M/V ALEXANDER's SOLREX VOP installation. Each part has its own version and its own
release tag.

| Part | Folder | Tag | What it is |
|---|---|---|---|
| SOLREX Link | `ServerLink/` | `link-v<version>` | Independent app on the vessel's Linux server: remote SSH over MQTT, monitor, watchdogs, remote restart, dashboard and trace |

| Collector | `Server/` | `server-v<version>` | Collects the vessel's data streams (NMEA, Modbus, MQTT) on the server, publishes them on the on-board MQTT broker, and serves the Data streams page with a traffic terminal per stream |

The VOP app is added when it is ready for it.

## Update the server from your own computer

Once `remote.sh` has run on the server (see below), everything else is done from far away:

```
./deploy.sh alexander
```

It sends the collector and the Link to the server over the remote SSH and installs both
(`onboard.sh` runs there: collector, on-board broker on the first time, watchdogs, Link). It asks
for the server password once.

## Rules of this repository

- No real configurations, keys or passwords. Only the example files in `config/`.
- No data of other vessels.
- A release is a tag. What runs on board must match a tag.

## Install on the vessel server

Download this repository (Code → Download ZIP), unpack it, open a terminal in the folder and run:

```
sudo bash setup.sh
```

To make the server fully reachable from far away in the same run (SSH server, commissioning mode,
a key you can read off the screen), use `sudo bash remote.sh` instead. After it, nothing more has to
be done at the server.

That is the only command. It installs or updates SOLREX Link, starts it, and shows the dashboard
address and password. Details: `ServerLink/README.md`.
