# VOP – ALEXANDER

Software for M/V ALEXANDER's SOLREX VOP installation. Each part has its own version and its own
release tag.

| Part | Folder | Tag | What it is |
|---|---|---|---|
| SOLREX Link | `ServerLink/` | `link-v<version>` | Independent app on the vessel's Linux server: remote SSH over MQTT, monitor, watchdogs, remote restart, dashboard and trace |

More parts (the server's collector, the VOP app) are added when they are ready for it.

## Rules of this repository

- No real configurations, keys or passwords. Only the example files in `config/`.
- No data of other vessels.
- A release is a tag. What runs on board must match a tag.

## Install on the vessel server

Download this repository (Code → Download ZIP), unpack it, open a terminal in the folder and run:

```
sudo bash setup.sh
```

That is the only command. It installs or updates SOLREX Link, starts it, and shows the dashboard
address and password. Details: `ServerLink/README.md`.
