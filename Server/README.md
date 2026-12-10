# ALEXANDER – vessel server (SOLREX)

Version 0.7.0 · 10 December 2026

The Linux server on board is the place where all data and data streams of the vessel come
together. This folder is everything that runs on it. Python 3 only, nothing to install from
the internet (it has its own small MQTT client), so it installs and updates on a vessel
with no connection.

```
instruments ──NMEA──▶  COLLECTOR  ──▶  MQTT broker on board  ──▶  VOP stations, later: history, alarms …
 (GPS, gyro, wind)     (read only)      (Mosquitto, this server)
                           └──▶ TCP 10110: all sentences for the existing VOP NMEA reader
                           └──▶ raw log on disk, one file per day
```

## What is in the first version

| Part | File | What it does |
|---|---|---|
| Collector | `solrex/collector.py` | NMEA 0183 inputs by UDP, TCP and serial; checks, decodes, selects the source, publishes |
| NMEA | `solrex/nmea.py` | GPS: RMC GGA GNS GLL VTG ZDA · gyro: HDT THS HDG HDM ROT · wind: MWV MWD VWR VWT |
| MQTT client | `solrex/mqtt.py` | MQTT 3.1.1, TLS, QoS 0/1, reconnect, last will |

## Data streams

A stream is one source of data. Three kinds:

| Kind | What | The collector |
|---|---|---|
| NMEA | NMEA 0183 by UDP, TCP or serial | listens only |
| Modbus | one Modbus TCP server (PLC, power management, alarm system …), polled | uses the read functions only (1, 2, 3, 4); there is no write code |
| MQTT | topics on an MQTT broker | subscribes only |

**Brokers are shared.** A broker is defined once; several MQTT streams use the same connection,
each with its own predefined topics. The on-board broker is always there as "On-board broker", so
devices that publish straight to it can be split into streams by topic too.

**The page** (`Data streams` tab of the SOLREX Link dashboard, address `/streams/`): add, edit,
switch off and remove streams and brokers, and open a **terminal per stream** that shows its
traffic live – NMEA sentences, Modbus questions and answers in hex with their meaning, MQTT topics
and payloads, and every error. Pause, clear, filter. Each line has a running number and UTC time.

Everything made on the page is kept in `/var/lib/solrex/streams.json`. NMEA sources written in
`vessel.ini` are taken over once and are ordinary streams from then on: every stream can be edited,
switched off and removed on the page.

## Data IDs

The collector looks into the messages of every stream and lists the data it finds (button **Data**
on a stream):

| Stream | What is found | Key inside the stream |
|---|---|---|
| NMEA | every value of a known sentence; of other sentences every field by its number | `HEHDT:heading.true` · `IIXDR:f2` |
| MQTT | a plain payload as one value; a JSON payload taken apart into its members | `tanks/fo/1/level` · `tanks/fo/1/status#level` |
| Modbus | every item read | `me1_rpm` |

A **data ID** pairs one such key of one stream with an ID of your own, for example
`nav.heading.true` ← stream `gyro1`, key `HEHDT:heading.true`. The page proposes an ID for each key
(by meaning for NMEA, from the topic for MQTT, from stream and item for Modbus); one click gives it,
"Give IDs to all" does a whole stream. In a key, `*` stands for any text (`*HDT:heading.true` = any
talker). IDs can be renamed, edited and removed in the **Data IDs** list.

Each data ID is published on the on-board broker, retained, at once when the value changes and at
least once a second while it arrives:

`alexander/data/<id with / for .>` = `{ts, id, value, unit, stream}`, e.g. `alexander/data/nav/heading/true`

The ID is the stable handle for what comes next (routing): a consumer asks for `nav.heading.true`
and does not need to know which device or protocol it comes from.

Published by the new stream kinds:

| Topic | Content |
|---|---|
| `alexander/modbus/<stream>/<name>` | `{ts, source, value, raw, unit}` retained, one per item read |
| `alexander/ext/<stream>/<original topic>` | messages of an MQTT stream copied from another broker (can be switched off per stream) |

Modbus items are written one per line: `name, kind, address, type, scale, unit`
(kind: holding · input · coil · discrete; type: u16 · i16 · u32 · i32 · f32 · bit; addresses start at 0).

## The on-board MQTT broker

This server hosts the vessel's local broker: Mosquitto, installed and set up by the install
(`tools/setup-broker.sh`), port 1883 on the vessel network, no anonymous access, started with the
server and restarted by SOLREX Link's watchdog if it stops. Everything the collector gathers is
published there and the VOP stations read from it.

On the Data streams page, section **On-board broker**:

- its state and own figures: version, time running, clients connected, messages in and out per minute
- **logins**: one per device or program that connects. A login can only publish to and read the
  topics it was given. The three system logins (`collector`, `vop`, `link`) are shown and cannot be
  changed there. Topics under `alexander/nav, /nmea, /modbus, /ext, /data, /collector` belong to
  the server; no device login can publish to them.

The collector has no rights on the broker's files. It writes the wanted logins to
`/var/lib/solrex/broker.json`; the root service `solrex-broker` (started by `solrex-broker.path`
when that file changes) checks every value again and applies them with `tools/broker-apply.py`,
then tells the broker to re-read its files without dropping its clients. The page shows whether
the server applied them.

## Topics (all start with the vessel key, here `alexander`)

| Topic | Content |
|---|---|
| `alexander/nav/position` | lat, lon, fix, satellites, hdop — from the selected GPS |
| `alexander/nav/motion` | sog_kn, cog_true, cog_magnetic |
| `alexander/nav/time` | utc |
| `alexander/nav/heading` | true, magnetic, variation, rot_dpm — from the selected gyro |
| `alexander/nav/wind` | apparent_angle, apparent_speed_kn, true_angle, true_speed_kn, direction_true, ground_speed_kn |
| `alexander/nmea/<source>/<group>` | the same values of one source alone (every wind station has its own) |
| `alexander/nmea/raw/<source>` | every valid sentence as received |
| `alexander/collector/status` | health: each source connected / receiving / counters; `online:false` if the collector dies |

The `nav/…` and `nmea/<source>/…` topics are retained JSON with `ts`, `source`, and in `nav` a
`valid` flag. A new subscriber gets the current state at once. When the selected source is
silent for `stale_seconds` the next source by priority takes over; when none is left the topic
says `valid:false`. Speeds are in knots, angles in degrees.

The collector never sends anything to an instrument: serial ports are opened read-only, TCP
links are closed for sending, UDP is only listened to.

## Install on the server (Ubuntu)

This server is also the local MQTT broker (Mosquitto, port 1883 on the vessel LAN). `setup-broker.sh`
creates three users: `collector` (writes), `vop` (VOP stations, read only), `link` (SOLREX Link, read only).

```
sudo ./install.sh
sudo ./tools/setup-broker.sh          # this server is the MQTT broker on board: Mosquitto, users, passwords
sudo nano /etc/solrex/vessel.ini      # NMEA sources
sudo systemctl restart solrex-collector
solrex-watch                          # see the topics live
```

Places: program `/opt/solrex/current` (a link to `/opt/solrex/releases/<date>-<version>`),
configuration `/etc/solrex/vessel.ini`, logs `/var/log/solrex`, service `solrex-collector`
(user `solrex`).

## Remote access, monitoring, watchdogs

Not in this folder. They are a separate, independent app: **SOLREX Link** (`../ServerLink`).
The Link watches the collector from the outside (unit, port 10110, status topic) and restarts it.

## Updates

```
./tools/push-update.sh alexander             # self-test, send, install as a new release, restart
./tools/push-update.sh alexander --rollback  # back to the release before
```

Every update is a new folder under `/opt/solrex/releases`; the last five are kept. A release
that does not load is not switched on. The configuration is not touched. The update travels
over the remote SSH of SOLREX Link, which is not touched by it.

## Test without a ship

```
python3 tests/selftest.py                    # 78 checks: MQTT, collector, failover, data streams, data IDs, broker logins
python3 tests/minibroker.py 1883             # small test broker (tests only – on board use Mosquitto)
python3 tools/nmea-sim.py                    # GPS, gyro and two wind stations off Jeddah by UDP
python3 -m solrex.collector --config config/alexander.ini
```

## Not in this version

- NMEA 2000, AIS decoding (AIS sentences are passed on raw), Modbus RTU (serial), Modbus writing (by design)
- history database; the VOP app reading from MQTT (it can already read TCP 10110)

## Clients of the on-board broker (0.6.0)

Broker tab, sub tab **Clients**. One row per client name (the MQTT client ID the device gives itself):
login, address, connected or offline, first seen, number of connections, how many were lost, and a
verdict: stable, lost N times in the last hour, unstable (3 or more losses in an hour, or 4 connects
in 10 minutes). "History" shows the last 40 events of one client. Refused sign-ins are counted below
the table.

Read from Mosquitto's own log on `$SYS/broker/log/#` (`log_dest topic` in
`/etc/mosquitto/conf.d/solrex.conf`). Kept in `/var/lib/solrex/broker-clients.json`. A client that was
already connected when the collector started appears at its next connect or disconnect.

## VOP users and levels (0.6.0)

Users tab, sub tabs **Users** and **Levels**. A level has a number and a name; the lower the number,
the greater the access. Levels 0 SolrexCorp, 1 Developer and 2 Admin are fixed. Own levels take 3 to 99.
A user has a full name, a position and one level from the list.

Kept in `/var/lib/solrex/users.json` and published, retained, for the VOP stations:

    <vessel>/vop/levels    [{"number":0,"name":"SolrexCorp","fixed":true}, ...]
    <vessel>/vop/users     [{"id":"u1","name":"...","position":"...","level":3}, ...]

### Passwords (0.7.0)

Each user sets the password alone, on a page of its own on port 8790 (`solrex/userweb.py`). The page
works on board only: it answers private addresses of the vessel's network and refuses everything
else, including 127.0.0.1 (that is how remote access arrives).

    http://<server>:8790/p/<link>    personal link: first password, or after Reset password. Works once.
    http://<server>:8790/            change the password with the current one
    POST /api/signin {name, password}    for the VOP stations: answers id, name, position, level

On the Users tab: **Password link** / **Show link** for a user without password, **Reset password**
(takes the password away, makes a new link). The switch **Manual passwords**: when on, an Admin
(level 2) or above may type a password for a user of the same or a lower level, after giving the
Admin's own VOP name and password.

Passwords are kept salted and hashed (PBKDF2-SHA256, 200 000 rounds) in `users.json`; they and the
links are never published. Five wrong passwords lock a user for a minute. The page is plain http on
the vessel's network. Section `[users]` in vessel.ini: `port`, `bind`, `enabled`.
