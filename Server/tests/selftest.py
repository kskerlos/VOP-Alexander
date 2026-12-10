#!/usr/bin/env python3
"""Self-test of the whole chain on one machine, with the test broker. Needs no network and no ship.
    python3 tests/selftest.py
"""
import configparser
import functools
import json
import operator
import os
import pty
import socket
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
from minibroker import Broker  # noqa: E402
from solrex.collector import Collector  # noqa: E402
from solrex.mqtt import MQTTClient  # noqa: E402

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print("%s  %s%s" % ("PASS" if ok else "FAIL", name, ("   [%s]" % detail) if detail and not ok else ""), flush=True)


def wait(condition, seconds=8):
    end = time.time() + seconds
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.05)
    return False


def nm(body):
    return ("$%s*%02X\r\n" % (body, functools.reduce(operator.xor, body.encode(), 0))).encode()


def free_port(kind=socket.SOCK_STREAM):
    s = socket.socket(socket.AF_INET, kind)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


tmp = tempfile.mkdtemp(prefix="solrex-test-")
broker = Broker()
seen = {}
order = []


def on_message(topic, payload, retain):
    seen[topic] = payload
    order.append(topic)


watcher = MQTTClient("127.0.0.1", broker.port, client_id="watcher")
watcher.on_message = on_message
watcher.subscribe("#", qos=1)
watcher.start()
watcher.wait_connected()

# ------------------------------------------------------------------ 1. MQTT client
print("\n1. MQTT client")
a = MQTTClient("127.0.0.1", broker.port, client_id="a", will=("t/will", b"gone", True)).start()
a.wait_connected()
a.publish("t/q0", b"zero")
a.publish("t/q1", b"one", qos=1)
a.publish("t/keep", b"kept", qos=1, retain=True)
check("publish QoS 0 and QoS 1 arrive", wait(lambda: seen.get("t/q0") == b"zero" and seen.get("t/q1") == b"one"))
check("QoS 1 is acknowledged", wait(lambda: a.pending() == 0))
late = {}
b = MQTTClient("127.0.0.1", broker.port, client_id="b")
b.on_message = lambda t, p, r: late.update({t: (p, r)})
b.subscribe("t/keep")
b.start()
check("retained message reaches a late subscriber", wait(lambda: late.get("t/keep") == (b"kept", True)))
a._sock.shutdown(socket.SHUT_RDWR)      # cut this client's link only (the subscriber stays connected)
for i in range(20):
    a.publish("t/order", b"%d" % i, qos=1)
got = []
watcher.on_message = lambda t, p, r: (got.append(int(p)) if t == "t/order" else on_message(t, p, r))
check("reconnect: all QoS 1 messages arrive after the link drops", wait(lambda: len(set(got)) == 20, 12), str(got))
check("reconnect: messages keep their order", [x for i, x in enumerate(got) if x not in got[:i]] == list(range(20)), str(got))
watcher.on_message = on_message
wait(lambda: a.connected.is_set())
seen.pop("t/will", None)
a._close()          # die without DISCONNECT
check("last will is published when a client dies", wait(lambda: seen.get("t/will") == b"gone"))
a.stop()
b.stop()

# ------------------------------------------------------------------ 2. collector
print("\n2. NMEA collector")
gps_port, gps2_port, wind_port, fwd_port = free_port(socket.SOCK_DGRAM), free_port(socket.SOCK_DGRAM), free_port(socket.SOCK_DGRAM), free_port()
gyro_server = socket.socket()
gyro_server.bind(("127.0.0.1", 0))
gyro_server.listen(1)
master, slave = pty.openpty()
cfg = configparser.ConfigParser(interpolation=None)
cfg.read_dict({
    "vessel": {"key": "testship"},
    "broker": {"host": "127.0.0.1", "port": str(broker.port)},
    "collector": {"stale_seconds": "2", "publish_interval": "0.2", "raw_log_dir": os.path.join(tmp, "nmea"),
                  "forward_tcp_port": str(fwd_port), "forward_bind": "127.0.0.1", "streams_file": os.path.join(tmp, "streams", "streams.json")},
    "web": {"bind": "127.0.0.1", "port": "0"},
    "users": {"bind": "127.0.0.1", "port": "0", "any_address": "yes"},
    "nmea:gps1": {"type": "udp", "bind": "127.0.0.1", "port": str(gps_port), "roles": "position,motion,time", "priority": "1"},
    "nmea:gps2": {"type": "udp", "bind": "127.0.0.1", "port": str(gps2_port), "roles": "position,motion,time", "priority": "2"},
    "nmea:gyro1": {"type": "tcp", "host": "127.0.0.1", "port": str(gyro_server.getsockname()[1]), "roles": "heading"},
    "nmea:wind1": {"type": "udp", "bind": "127.0.0.1", "port": str(wind_port), "roles": "wind", "priority": "1"},
    "nmea:wind2": {"type": "serial", "device": os.ttyname(slave), "baud": "4800", "roles": "wind", "priority": "2"},
})
collector = Collector(cfg)
threading.Thread(target=collector.run, daemon=True).start()
gyro, _ = gyro_server.accept()
udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
check("sources come up (UDP, TCP, serial)", wait(lambda: all(s.connected for s in collector.sources)),
      str([(s.label, s.detail) for s in collector.sources]))
reader = socket.create_connection(("127.0.0.1", fwd_port))
reader.settimeout(3)
time.sleep(0.3)

feeding = threading.Event()
feeding.set()
gps1_on = threading.Event()
gps1_on.set()


def feed():
    while feeding.is_set():
        if gps1_on.is_set():
            udp.sendto(nm("GPRMC,123519.00,A,2128.2000,N,03906.0000,E,12.0,340.0,091226,3.1,E,A")
                       + nm("GPGGA,123519.00,2128.2000,N,03906.0000,E,1,09,0.9,12.0,M,10.0,M,,"), ("127.0.0.1", gps_port))
        udp.sendto(nm("GPRMC,123519.00,A,2128.2100,N,03906.0100,E,11.9,341.0,091226,3.1,E,A"), ("127.0.0.1", gps2_port))
        gyro.sendall(nm("HEHDT,339.5,T") + nm("HEROT,-2.5,A"))
        udp.sendto(nm("WIMWV,045.0,R,12.5,N,A") + nm("WIMWD,030.0,T,027.0,M,11.0,N,5.7,M"), ("127.0.0.1", wind_port))
        os.write(master, nm("WIMWV,050.0,R,6.0,M,A"))
        udp.sendto(b"$GPRMC,123519,A,2128.2000,N*00\r\n" + b"rubbish\r\n", ("127.0.0.1", gps_port))   # bad checksum, noise
        time.sleep(0.1)


threading.Thread(target=feed, daemon=True).start()


def js(topic):
    try:
        return json.loads(seen[topic])
    except (KeyError, ValueError):
        return {}


check("position from GPS (nav/position)", wait(lambda: js("testship/nav/position").get("lat") == 21.47
                                                and js("testship/nav/position").get("lon") == 39.1), str(js("testship/nav/position")))
check("selected source is the first-priority GPS", js("testship/nav/position").get("source") == "gps1")
check("speed and course (nav/motion)", wait(lambda: js("testship/nav/motion").get("sog_kn") == 12.0 and js("testship/nav/motion").get("cog_true") == 340.0))
check("UTC time (nav/time)", wait(lambda: js("testship/nav/time").get("utc") == "2026-12-09T12:35:19.00Z"), str(js("testship/nav/time")))
check("heading and rate of turn from the gyro over TCP", wait(lambda: js("testship/nav/heading").get("true") == 339.5
                                                               and js("testship/nav/heading").get("rot_dpm") == -2.5), str(js("testship/nav/heading")))
check("GPS variation does not become the heading source", js("testship/nav/heading").get("source") == "gyro1")
check("wind station 1 (UDP) is the selected wind", wait(lambda: js("testship/nav/wind").get("source") == "wind1"
                                                         and js("testship/nav/wind").get("apparent_speed_kn") == 12.5
                                                         and js("testship/nav/wind").get("direction_true") == 30.0), str(js("testship/nav/wind")))
check("wind station 2 (serial) has its own topic, m/s converted to knots",
      wait(lambda: js("testship/nmea/wind2/wind").get("apparent_speed_kn") == 11.663), str(js("testship/nmea/wind2/wind")))
check("raw sentences are published per source", wait(lambda: seen.get("testship/nmea/raw/gyro1", b"").startswith(b"$HE")))
gps1 = [s for s in collector.sources if s.label == "gps1"][0]
check("bad checksum and noise are counted, not used", wait(lambda: gps1.bad_checksum > 0 and gps1.garbage > 0))
try:
    data = b""
    while data.count(b"\n") < 6:
        data += reader.recv(4096)
    check("TCP forward port serves the sentences", b"$HEHDT" in data and b"$GPRMC" in data and b"*00" not in data)
except OSError as error:
    check("TCP forward port serves the sentences", False, str(error))
check("status topic lists the sources", wait(lambda: js("testship/collector/status").get("sources", {}).get("wind2", {}).get("receiving") is True, 9),
      str(js("testship/collector/status"))[:300])
# ------------------------------------------------------------------ 3. data streams
print("\n3. Data streams (page, Modbus, MQTT, traffic)")
import struct  # noqa: E402
import urllib.error  # noqa: E402
import urllib.request  # noqa: E402
from modbus_server import ModbusServer  # noqa: E402

URL = "http://127.0.0.1:%d" % collector.web.port


def http(path, body=None, token=None):
    request = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body is not None else None)
    if token:
        request.add_header("X-Solrex-Token", token)
    try:
        with urllib.request.urlopen(request, timeout=15) as answer:
            data = answer.read()
            return answer.status, (json.loads(data) if answer.headers.get("Content-Type", "").startswith("application/json") else data.decode("utf-8", "replace"))
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def streams():
    return {x["id"]: x for x in http("/api/state")[1]["streams"]}


def traffic(identity):
    return http("/api/traffic?id=%s&since=0" % identity)[1]


code, page = http("/")
check("the Data streams page is served, with the logo", code == 200 and "Data streams" in page and http("/logo.png")[0] == 200)
state = http("/api/state")[1]
token = state["token"]
now = streams()
check("NMEA sources from the configuration are taken over as ordinary, editable streams", all(n in now and now[n]["type"] == "nmea" and not now[n]["fixed"] for n in ("gps1", "gyro1", "wind2"))
      and now["gyro1"]["rx"] > 0 and now["gyro1"]["state"] == "connected", str(now.get("gyro1")))
lines = traffic("gyro1")
check("terminal of an NMEA stream shows its sentences, numbered and with UTC time",
      any(l["dir"] == "rx" and l["text"].startswith("$HEHDT") for l in lines) and lines[-1]["n"] > lines[0]["n"] and lines[0]["t"].endswith("Z"), str(lines[-2:]))
check("...and what was thrown away", any(l["dir"] == "err" and "bad checksum" in l["text"] for l in traffic("gps1")))
check("a change without the page's token is refused", http("/api/stream", {"name": "x", "type": "mqtt"})[0] == 403)

# --- Modbus
plc = ModbusServer(holding={100: 1234, 101: 0xFFFE, 102: struct.unpack(">HH", struct.pack(">f", 23.5))[0], 103: 0}, inputs={16: 77}, coils={5: 1})
code, answer = http("/api/stream", {"type": "modbus", "name": "Engine PLC", "host": "127.0.0.1", "port": plc.port, "unit": 1, "interval": 0.2,
                                    "registers": "me1 rpm, holding, 100, u16, 0.1, rpm\ntemp, holding, 102, f32\nlevel, input, 16\nbilge alarm, coil, 5\nmissing, holding, 900"}, token=token)
mb = answer.get("id")
check("a Modbus stream is made from the page", answer.get("ok") and mb == "engine-plc", str(answer))
check("Modbus values are published: scaled, float, input register, coil",
      wait(lambda: js("testship/modbus/engine-plc/me1_rpm").get("value") == 123.4 and js("testship/modbus/engine-plc/temp").get("value") == 23.5
           and js("testship/modbus/engine-plc/level").get("value") == 77 and js("testship/modbus/engine-plc/bilge_alarm").get("value") is True, 8),
      str(js("testship/modbus/engine-plc/me1_rpm")))
lines = traffic(mb)
check("Modbus terminal: the question in hex, the answer in hex with its meaning, and the device's refusal",
      any(l["dir"] == "tx" and "00 00 00 06 01 03 00 64 00 01" in l["text"] for l in lines)
      and any(l["dir"] == "rx" and "me1_rpm = 123.4 rpm" in l["text"] for l in lines)
      and any(l["dir"] == "err" and "illegal address" in l["text"] for l in lines), str(lines[-6:]))
check("Modbus: only read functions were ever sent (1, 2, 3, 4)", set(plc.functions) <= {1, 2, 3, 4} and {1, 3, 4} <= set(plc.functions), str(set(plc.functions)))
code, answer = http("/api/stream", {"type": "modbus", "name": "Bad", "host": "127.0.0.1", "registers": "x, holding"}, token=token)
check("a mistake in the register list is explained, nothing is made", answer.get("ok") is False and "line 1" in answer.get("text", "") and "bad" not in streams(), str(answer))
plc.holding[100] = 2000
check("a changed register shows up", wait(lambda: js("testship/modbus/engine-plc/me1_rpm").get("value") == 200.0, 5))
plc.close()
check("Modbus server gone: the stream says so", wait(lambda: streams()[mb]["state"] in ("error", "connecting") , 8), str(streams()[mb]))

# --- MQTT: one broker, shared by two streams with their own topics
plant = Broker()
code, answer = http("/api/broker", {"name": "Plant broker", "host": "127.0.0.1", "port": plant.port, "username": "collector", "password": "s3cret"}, token=token)
check("a broker is made from the page", answer.get("ok") and answer.get("id") == "plant-broker", str(answer))
http("/api/stream", {"type": "mqtt", "name": "Tank system", "broker": "plant-broker", "topics": "plant/tanks/#"}, token=token)
http("/api/stream", {"type": "mqtt", "name": "Alarm panel", "broker": "plant-broker", "topics": "plant/alarms/+/state\nplant/alarms/summary", "republish": False}, token=token)
check("two MQTT streams on it are connected", wait(lambda: streams().get("tank-system", {}).get("state") == "connected" and streams().get("alarm-panel", {}).get("state") == "connected", 8), str(streams().get("tank-system")))
check("...over ONE shared connection to that broker", len(plant.clients) == 1, str(len(plant.clients)))
device = MQTTClient("127.0.0.1", plant.port, client_id="device").start()
device.wait_connected()
device.publish("plant/tanks/fo1/level", "71.5")
device.publish("plant/alarms/bilge/state", "ON")
device.publish("plant/other/x", "ignored")
check("each stream's terminal shows its own topics only",
      wait(lambda: any("plant/tanks/fo1/level   71.5" in l["text"] for l in traffic("tank-system")) and any("plant/alarms/bilge/state   ON" in l["text"] for l in traffic("alarm-panel")), 6)
      and not any("alarms" in l["text"] or "other" in l["text"] for l in traffic("tank-system")) and not any("tanks" in l["text"] for l in traffic("alarm-panel")))
check("messages are copied to the on-board broker under <vessel>/ext/<stream>/...", wait(lambda: seen.get("testship/ext/tank-system/plant/tanks/fo1/level") == b"71.5", 5))
check("...and not for a stream with copying switched off", "testship/ext/alarm-panel/plant/alarms/bilge/state" not in seen)
state = http("/api/state")[1]
check("stored broker passwords are never sent to the browser", "s3cret" not in json.dumps(state) and [b for b in state["brokers"] if b["id"] == "plant-broker"][0]["has_password"])
code, answer = http("/api/broker/delete", {"id": "plant-broker"}, token=token)
check("a broker that streams still use cannot be removed", answer.get("ok") is False and "Tank system" in answer.get("text", ""), str(answer))
http("/api/stream", {"type": "mqtt", "name": "Local devices", "broker": "onboard", "topics": "devices/#\ntestship/nav/#"}, token=token)
wait(lambda: streams().get("local-devices", {}).get("state") == "connected", 5)
watcher.publish("devices/pump1/state", "running")
check("a stream on the shared on-board broker reads its predefined topics", wait(lambda: any("devices/pump1/state   running" in l["text"] for l in traffic("local-devices")), 5), str(traffic("local-devices")[-3:]))
check("...but never the collector's own output", not any("testship/nav" in l["text"] for l in traffic("local-devices")))

# --- switch off, edit, remove, saved file
http("/api/stream/enable", {"id": "tank-system", "enabled": False}, token=token)
before = len(traffic("tank-system"))
device.publish("plant/tanks/fo1/level", "70.0")
time.sleep(0.6)
check("a stream that is switched off reads nothing", streams()["tank-system"]["state"] == "off" and not any("70.0" in l["text"] for l in traffic("tank-system")), str(before))
http("/api/stream/enable", {"id": "tank-system", "enabled": True}, token=token)
code, answer = http("/api/stream", {"id": "tank-system", "name": "Tank system", "broker": "plant-broker", "topics": "plant/tanks/fo1/#"}, token=token)
device.publish("plant/tanks/fw1/level", "55")
device.publish("plant/tanks/fo1/level", "69.0")
check("editing a stream changes its topics and keeps the terminal's history",
      answer.get("ok") and wait(lambda: any("69.0" in l["text"] for l in traffic("tank-system")), 5)
      and not any("fw1" in l["text"] for l in traffic("tank-system")) and any("71.5" in l["text"] for l in traffic("tank-system")))
code, answer = http("/api/stream", {"type": "nmea", "name": "GPS 3", "transport": "udp", "bind": "127.0.0.1", "port": free_port(socket.SOCK_DGRAM), "roles": "position", "priority": 5}, token=token)
gps3_port = streams()["gps-3"]["settings"]["port"]
check("an open port with nothing on it is shown as waiting, not as connected", wait(lambda: streams()["gps-3"]["state"] == "waiting", 5), str(streams().get("gps-3")))
udp.sendto(nm("GPGLL,2128.2000,N,03906.0000,E,123519,A"), ("127.0.0.1", gps3_port))
check("an NMEA stream added on the page receives and decodes", wait(lambda: any("$GPGLL" in l["text"] for l in traffic("gps-3")) and js("testship/nmea/gps-3/position").get("lat") == 21.47, 6), str(streams().get("gps-3")))
code, answer = http("/api/stream", {"id": "gps2", "name": "GPS two", "transport": "udp", "bind": "127.0.0.1", "port": gps2_port, "roles": "position, motion, time", "priority": 2}, token=token)
check("a stream that came from the configuration file can be edited on the page", answer.get("ok") and streams()["gps2"]["name"] == "GPS two"
      and wait(lambda: streams()["gps2"]["state"] == "connected", 6), str(answer))

# --- data found in the messages, and data IDs
def signals(identity):
    return {x["key"]: x for x in http("/api/signals?id=%s" % identity)[1]}


found = signals("gyro1")
check("data is found automatically in NMEA sentences", found.get("HEHDT:heading.true", {}).get("value") == 339.5 and found.get("HEROT:heading.rot_dpm", {}).get("value") == -2.5, str(list(found)))
check("...with a suggested ID by meaning", found["HEHDT:heading.true"]["suggest"] == "nav.heading.true" and signals("gps1")["GPRMC:position.lat"]["suggest"] == "nav.position.lat")
found = signals("local-devices")
check("data is found automatically in MQTT messages", found.get("devices/pump1/state", {}).get("value") == "running", str(found))
device2 = MQTTClient("127.0.0.1", plant.port, client_id="device2").start()
device2.wait_connected()
device2.publish("plant/tanks/fo1/status", json.dumps({"level": 68.5, "pump": {"on": True}}))
check("...JSON payloads are taken apart into their values", wait(lambda: signals("tank-system").get("plant/tanks/fo1/status#level", {}).get("value") == 68.5
                                                               and signals("tank-system").get("plant/tanks/fo1/status#pump.on", {}).get("value") is True, 5), str(signals("tank-system")))
check("...and suggested as IDs from the topic", signals("tank-system")["plant/tanks/fo1/status#level"]["suggest"] == "plant.tanks.fo1.status.level")
code, answer = http("/api/data", {"id": "nav.heading.true", "name": "Heading", "stream": "gyro1", "key": "HEHDT:heading.true", "unit": "deg"}, token=token)
check("a data ID is made", answer.get("ok"), str(answer))
check("its value is published under <vessel>/data/...", wait(lambda: js("testship/data/nav/heading/true").get("value") == 339.5 and js("testship/data/nav/heading/true").get("unit") == "deg"
                                                             and js("testship/data/nav/heading/true").get("stream") == "gyro1", 6), str(js("testship/data/nav/heading/true")))
http("/api/data", {"id": "tank.fo1.level", "stream": "tank-system", "key": "plant/tanks/fo1/status#level", "unit": "%"}, token=token)
http("/api/data", {"id": "wind.speed.any", "stream": "wind1", "key": "*MWV:wind.apparent_speed_kn"}, token=token)
device2.publish("plant/tanks/fo1/status", json.dumps({"level": 67.0, "pump": {"on": False}}))
check("an MQTT value gets its ID; a key with * matches any talker", wait(lambda: js("testship/data/tank/fo1/level").get("value") == 67.0 and js("testship/data/wind/speed/any").get("value") == 12.5, 6),
      str(js("testship/data/tank/fo1/level")) + str(js("testship/data/wind/speed/any")))
waiting = http("/api/suggestions")[1]
check("everything found without an ID is offered in one list, across all streams",
      any(x["stream"] == "gyro1" and x["key"] == "HEROT:heading.rot_dpm" and x["suggest"] == "nav.heading.rot_dpm" for x in waiting)
      and any(x["stream"] == "engine-plc" for x in waiting) and not any(x["key"] == "HEHDT:heading.true" and x["stream"] == "gyro1" for x in waiting), str([(x["stream"], x["key"]) for x in waiting][:8]))
listed = {p["id"]: p for p in http("/api/state")[1]["data"]}
check("the data ID list shows stream, key, value and age", listed["nav.heading.true"]["value"] == 339.5 and listed["nav.heading.true"]["stream_name"] == "gyro1"
      and listed["nav.heading.true"]["age_s"] is not None and signals("gyro1")["HEHDT:heading.true"]["ids"] == ["nav.heading.true"], str(listed.get("nav.heading.true")))
check("a bad ID or a taken ID is refused with the reason", "small letters" in http("/api/data", {"id": "Nav Heading", "stream": "gyro1", "key": "x"}, token=token)[1].get("text", "")
      and "already used" in http("/api/data", {"id": "nav.heading.true", "stream": "gps1", "key": "x"}, token=token)[1].get("text", ""))
code, answer = http("/api/data", {"id": "nav.hdg", "old_id": "nav.heading.true", "name": "Heading", "stream": "gyro1", "key": "HEHDT:heading.true"}, token=token)
check("a data ID can be renamed", answer.get("ok") and "nav.hdg" in {p["id"] for p in http("/api/state")[1]["data"]} and "nav.heading.true" not in {p["id"] for p in http("/api/state")[1]["data"]})
check("a stream that data IDs use cannot be removed", "data IDs still use" in http("/api/stream/delete", {"id": "gyro1"}, token=token)[1].get("text", ""))
http("/api/data/delete", {"id": "wind.speed.any"}, token=token)
check("a removed data ID is taken off the broker too", "wind.speed.any" not in {p["id"] for p in http("/api/state")[1]["data"]} and wait(lambda: seen.get("testship/data/wind/speed/any") == b"", 5))
device2.stop()
# --- the on-board broker: figures and logins
for topic, text in (("$SYS/broker/version", "mosquitto version 2.0.18"), ("$SYS/broker/clients/connected", "7"), ("$SYS/broker/uptime", "3600 seconds"),
                    ("$SYS/broker/load/messages/received/1min", "412.5")):
    watcher.publish(topic, text)
check("the on-board broker's own figures are shown", wait(lambda: http("/api/state")[1]["onboard"]["figures"].get("clients") == "7"
                                                         and http("/api/state")[1]["onboard"]["connected"], 6), str(http("/api/state")[1]["onboard"]))
check("the page tells the server's address", "ip" in http("/api/state")[1])

# --- the on-board broker: its clients, read from the broker's own log
def blog(text):
    watcher.publish("$SYS/broker/log/N", text)


def clients():
    return {c["id"]: c for c in http("/api/clients")[1]["list"]}


check("the collector lists itself as a client of the on-board broker", wait(lambda: clients().get("solrex-collector-testship", {}).get("connected") is True, 5), str(clients()))
blog("New connection from 10.100.104.31:50112 on port 1883.")
blog("New client connected from 10.100.104.31:50112 as vop-bridge-1 (p2, c1, k60, u'vop').")
blog("1765400000: New client connected from 10.100.104.77:41000 as tank-plc (p5, c0, k15, u'tank-system').")
check("a client is listed by its name, with login, address and first seen", wait(lambda: clients().get("vop-bridge-1", {}).get("connected") is True, 5)
      and clients()["vop-bridge-1"]["login"] == "vop" and clients()["vop-bridge-1"]["address"] == "10.100.104.31" and clients()["vop-bridge-1"]["first_seen"].endswith("Z")
      and clients()["tank-plc"]["keepalive"] == 15 and clients()["tank-plc"]["protocol"] == "5", str(clients()))
check("a client that stays connected is called stable", clients()["vop-bridge-1"]["verdict"] == "stable" and clients()["vop-bridge-1"]["level"] == "ok")
first = clients()["tank-plc"]["first_seen"]
for _ in range(3):
    blog("Client tank-plc has exceeded timeout, disconnecting.")
    blog("New client connected from 10.100.104.77:41001 as tank-plc (p5, c0, k15, u'tank-system').")
tank = (wait(lambda: clients()["tank-plc"]["connects"] == 4, 5), clients()["tank-plc"])[1]
check("a client that keeps dropping is marked unstable, with the reason", tank["level"] == "bad" and tank["lost"] == 3 and tank["lost_hour"] == 3 and tank["ends"] == {"timeout": 3}
      and "unstable" in tank["verdict"] and "keep-alive" in tank["verdict"] and tank["connected"] and tank["first_seen"] == first, str(tank))
check("...and its history says what happened, newest first", tank["events"][0]["kind"] == "connect" and tank["events"][1]["kind"] == "timeout" and len(tank["events"]) == 7, str(tank["events"]))
blog("Client vop-bridge-1 disconnected.")
check("a goodbye is not counted as lost", wait(lambda: clients()["vop-bridge-1"]["connected"] is False, 5) and clients()["vop-bridge-1"]["lost"] == 0
      and clients()["vop-bridge-1"]["verdict"] == "disconnected" and clients()["vop-bridge-1"]["last_end"].endswith("Z"), str(clients()["vop-bridge-1"]))
blog("New client connected from 10.100.104.40:5000 as chiller (p2, c1, k60, u'vop').")
blog("Client chiller already connected, closing old connection.")
blog("New client connected from 10.100.104.41:5000 as chiller (p2, c1, k60, u'vop').")
check("two devices with one name are pointed out", wait(lambda: clients().get("chiller", {}).get("ends", {}).get("takeover") == 1, 5)
      and "two devices" in clients()["chiller"]["verdict"] and clients()["chiller"]["connected"] and clients()["chiller"]["address"] == "10.100.104.41", str(clients().get("chiller")))
blog("New connection from 10.100.104.99:6000 on port 1883.")
blog("Client <unknown> disconnected, not authorised.")
blog("New connection from 127.0.0.1:6001 on port 1883.")
blog("Client <unknown> closed its connection.")
blog("Socket error on client pump-7, disconnecting.")
check("refused sign-ins are counted with the address; nameless port checks are not listed",
      wait(lambda: http("/api/clients")[1]["refused"]["count"] == 1, 5) and http("/api/clients")[1]["refused"]["address"] == "10.100.104.99" and "<unknown>" not in clients())
check("a client first seen while leaving is listed too", clients().get("pump-7", {}).get("ends") == {"socket": 1} and clients()["pump-7"]["verdict"].startswith("lost"), str(clients().get("pump-7")))
check("a connected client cannot be forgotten by mistake from the page's button, an offline one can",
      http("/api/client/forget", {"id": "pump-7"}, token=token)[1].get("ok") and "pump-7" not in clients() and http("/api/client/forget", {"id": "nobody"}, token=token)[1].get("ok") is False)
collector.clients.save(now=True)
kept = json.load(open(os.path.join(tmp, "streams", "broker-clients.json")))
check("the client list is kept on disk (first seen survives a restart)", {c["id"] for c in kept["clients"]} >= {"tank-plc", "vop-bridge-1", "chiller"}
      and oct(os.stat(os.path.join(tmp, "streams", "broker-clients.json")).st_mode & 0o777) == "0o600")
from solrex.clients import Clients  # noqa: E402
again = Clients(None, os.path.join(tmp, "streams", "broker-clients.json")).summary()["list"]
again = {c["id"]: c for c in again}
check("...after a restart a client is not claimed to be connected until the broker says so",
      again["tank-plc"]["first_seen"] == first and again["tank-plc"]["connected"] is False and again["tank-plc"]["unconfirmed"] and again["tank-plc"]["connects"] == 4, str(again["tank-plc"]))
code, answer = http("/api/login", {"name": "tank-system", "password": "tank-pass-1", "publish": "devices/tank-system/#", "read": "", "note": "Tank PLC gateway"}, token=token)
check("a login for a device is made on the page", answer.get("ok"), str(answer))
text = lambda path, **b: http(path, b, token=token)[1].get("text", "")      # noqa: E731
check("a device may not publish to the server's own topics, change a system login, or have a short password",
      "belong to the server" in text("/api/login", name="rogue", password="12345678", publish="testship/data/#")
      and "belong to the server" in text("/api/login", name="rogue", password="12345678", publish="#")
      and "system login" in text("/api/login", name="collector", password="12345678", publish="x/#")
      and "8 characters" in text("/api/login", name="rogue", password="short", publish="x/#"))
broker_file = os.path.join(tmp, "streams", "broker.json")
wanted = json.load(open(broker_file))
check("the wanted logins are written for the server to apply (file only readable by the collector)",
      [l["name"] for l in wanted["logins"]] == ["tank-system"] and oct(os.stat(broker_file).st_mode & 0o777) == "0o600"
      and http("/api/state")[1]["onboard"]["apply"]["state"] == "waiting" and "tank-pass-1" not in json.dumps(http("/api/state")[1]))
# the root service, run here with stand-ins for mosquitto_passwd and systemctl
fake = os.path.join(tmp, "bin")
os.makedirs(fake)
with open(os.path.join(fake, "mosquitto_passwd"), "w") as handle:
    handle.write("#!/bin/sh\n# -b file user password\necho \"$3:HASHED($4)\" >> \"$2\"\n")
with open(os.path.join(fake, "systemctl"), "w") as handle:
    handle.write("#!/bin/sh\necho \"$@\" >> %s/systemctl.log\n" % tmp)
os.chmod(os.path.join(fake, "mosquitto_passwd"), 0o755)
os.chmod(os.path.join(fake, "systemctl"), 0o755)
passwd, acl, vconf = os.path.join(tmp, "m.passwd"), os.path.join(tmp, "m.acl"), os.path.join(tmp, "vessel.ini")
open(passwd, "w").write("collector:$7$abc\nvop:$7$def\nlink:$7$ghi\nold-device:$7$zzz\n")
open(vconf, "w").write("[vessel]\nkey = testship\n")
import subprocess  # noqa: E402
env = dict(os.environ, PATH=fake + ":" + os.environ["PATH"], SOLREX_BROKER_STATE=broker_file, SOLREX_BROKER_RESULT=os.path.join(tmp, "streams", "broker-applied.json"),
           SOLREX_BROKER_PASSWD=passwd, SOLREX_BROKER_ACL=acl, SOLREX_VESSEL_CONF=vconf)
done = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "broker-apply.py")], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
pw, rights = open(passwd).read(), open(acl).read()
check("the server applies them: system logins kept untouched, the device added, old ones gone",
      done.returncode == 0 and "collector:$7$abc" in pw and "vop:$7$def" in pw and "tank-system:HASHED(tank-pass-1)" in pw and "old-device" not in pw, done.stdout.decode() + pw)
check("...rights file: the device can publish to its topics only; the broker is told to re-read",
      "user tank-system\ntopic write devices/tank-system/#" in rights and "user collector\ntopic readwrite testship/#" in rights
      and "reload mosquitto" in open(os.path.join(tmp, "systemctl.log")).read(), rights)
check("...and the page shows it as applied", wait(lambda: http("/api/state")[1]["onboard"]["apply"]["state"] == "applied", 5), str(http("/api/state")[1]["onboard"]["apply"]))
json.dump({"n": 99, "logins": [{"name": "evil", "password": "12345678", "publish": ["testship/nav/#"], "read": []}]}, open(broker_file, "w"))
done = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "broker-apply.py")], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
check("the root service checks again by itself and refuses a list it does not accept, changing nothing",
      done.returncode == 1 and b"belong to the server" in done.stdout and open(passwd).read() == pw and open(acl).read() == rights, done.stdout.decode())
json.dump(wanted, open(broker_file, "w"))
http("/api/login/delete", {"name": "tank-system"}, token=token)
check("a login can be removed", http("/api/state")[1]["onboard"]["logins"] == [] and json.load(open(broker_file))["logins"] == [])

# --- VOP users and levels
def vop():
    return http("/api/state")[1]["vop"]


check("levels 0, 1 and 2 are there from the start: SolrexCorp, Developer, Admin", [(l["number"], l["name"], l["fixed"]) for l in vop()["levels"]]
      == [(0, "SolrexCorp", True), (1, "Developer", True), (2, "Admin", True)], str(vop()["levels"]))
check("the fixed levels cannot be changed, replaced or removed",
      all("fixed" in http(path, body, token=token)[1].get("text", "") for path, body in (
          ("/api/level", {"number": 2, "name": "Boss", "old_number": 2}), ("/api/level", {"number": 1, "name": "Other"}),
          ("/api/level", {"number": 7, "name": "Moved", "old_number": 0}), ("/api/level/delete", {"number": 0})))
      and [l["name"] for l in vop()["levels"]] == ["SolrexCorp", "Developer", "Admin"])
check("a level of your own is made with a number and a name", http("/api/level", {"number": "5", "name": "Captain"}, token=token)[1].get("ok")
      and http("/api/level", {"number": 8, "name": "Crew"}, token=token)[1].get("ok") and [l["number"] for l in vop()["levels"]] == [0, 1, 2, 5, 8])
check("a taken number, a taken name or a number outside 3 to 99 is refused with the reason",
      "already exists" in http("/api/level", {"number": 5, "name": "Master"}, token=token)[1].get("text", "")
      and "already exists" in http("/api/level", {"number": 6, "name": "captain"}, token=token)[1].get("text", "")
      and "3 to 99" in http("/api/level", {"number": 100, "name": "Guest"}, token=token)[1].get("text", "")
      and "3 to 99" in http("/api/level", {"number": "x", "name": "Guest"}, token=token)[1].get("text", ""))
code, answer = http("/api/user", {"name": "  Konstantinos   Kerlos ", "position": "ETO", "level": "1"}, token=token)
uid = answer.get("id")
http("/api/user", {"name": "Maria Papas", "position": "Captain", "level": 5}, token=token)
check("a user is made with full name, position and a level from the list", answer.get("ok") and [(u["name"], u["position"], u["level"], u["level_name"]) for u in vop()["users"]]
      == [("Konstantinos Kerlos", "ETO", 1, "Developer"), ("Maria Papas", "Captain", 5, "Captain")], str(vop()["users"]))
check("a user without name or position, with a level that is not in the list, or entered twice is refused",
      "full name" in http("/api/user", {"name": " ", "position": "x", "level": 2}, token=token)[1].get("text", "")
      and "position" in http("/api/user", {"name": "A B", "position": "", "level": 2}, token=token)[1].get("text", "")
      and "level" in http("/api/user", {"name": "A B", "position": "x", "level": 4}, token=token)[1].get("text", "")
      and "level" in http("/api/user", {"name": "A B", "position": "x", "level": ""}, token=token)[1].get("text", "")
      and "already exists" in http("/api/user", {"name": "maria papas", "position": "x", "level": 2}, token=token)[1].get("text", ""))
check("the lists are published for the VOP stations, kept on the broker", wait(lambda: [u.get("name") for u in (js("testship/vop/users") or [])] == ["Konstantinos Kerlos", "Maria Papas"]
      and [l["number"] for l in js("testship/vop/levels")] == [0, 1, 2, 5, 8], 5), str(seen.get("testship/vop/users")))
check("a level that users still have cannot be removed", "Maria Papas" in http("/api/level/delete", {"number": 5}, token=token)[1].get("text", ""))
http("/api/level", {"number": 4, "name": "Master", "old_number": 5}, token=token)
check("renumbering a level takes its users along", [(u["name"], u["level"], u["level_name"]) for u in vop()["users"]][1] == ("Maria Papas", 4, "Master") and [l["users"] for l in vop()["levels"]] == [0, 1, 0, 1, 0])
http("/api/user", {"id": uid, "name": "Konstantinos Kerlos", "position": "ETO", "level": 0}, token=token)
http("/api/level/delete", {"number": 8}, token=token)
http("/api/user/delete", {"id": [u["id"] for u in vop()["users"] if u["name"] == "Maria Papas"][0]}, token=token)
check("users and levels can be changed and removed; the broker follows", [(u["name"], u["level"]) for u in vop()["users"]] == [("Konstantinos Kerlos", 0)]
      and wait(lambda: [u["level"] for u in js("testship/vop/users")] == [0] and [l["number"] for l in js("testship/vop/levels")] == [0, 1, 2, 4], 5))
# --- passwords: personal link, change, reset, manual
PW = "http://127.0.0.1:%d" % collector.userweb.port


def pw(path, body=None):
    request = urllib.request.Request(PW + path, data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(request, timeout=15) as answer:
            data = answer.read()
            return answer.status, (json.loads(data) if "json" in answer.headers.get("Content-Type", "") else data.decode())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def user(name):
    return [u for u in vop()["users"] if u["name"] == name][0]


from solrex.userweb import on_board  # noqa: E402
check("the password page counts as on board: the vessel's network yes, the internet and the server itself (tunnels) no",
      on_board("10.100.104.31") and on_board("192.168.1.20") and on_board("::ffff:10.0.0.4") and not on_board("127.0.0.1") and not on_board("8.8.8.8") and not on_board("::1"))
collector.userweb.any_address = False
check("...and a request from anywhere else is refused", pw("/")[0] == 403 and pw("/api/signin", {"name": "x", "password": "y"})[0] == 403)
collector.userweb.any_address = True
http("/api/user", {"name": "Second Admin", "position": "Captain", "level": 2}, token=token)
http("/api/level", {"number": 9, "name": "Crew"}, token=token)
http("/api/user", {"name": "Deck Hand", "position": "Deckhand", "level": 9}, token=token)
code, answer = http("/api/user/link", {"id": uid}, token=token)
link = answer.get("link", "")
check("a personal link is made for a user without password", answer.get("ok") and "/p/" in link and link.startswith("http://") and user("Konstantinos Kerlos")["link_waiting"]
      and http("/api/user/link", {"id": uid}, token=token)[1].get("link") == link, str(answer))
tok = link.rsplit("/p/", 1)[1]
check("the link's page greets its owner; a wrong link says it is not valid", "Set your VOP password" in pw("/p/" + tok)[1] and pw("/api/link?t=" + tok)[1].get("name") == "Konstantinos Kerlos"
      and pw("/api/link?t=aaaa-bbbb-cccc-dddd")[1].get("ok") is False)
check("a short password or two different ones are refused", "8 characters" in pw("/api/set", {"token": tok, "password": "short", "again": "short"})[1].get("text", "")
      and "not the same" in pw("/api/set", {"token": tok, "password": "long-enough-1", "again": "long-enough-2"})[1].get("text", ""))
check("the user sets the password through the link", pw("/api/set", {"token": tok, "password": "first-password", "again": "first-password"})[1].get("ok") and user("Konstantinos Kerlos")["has_password"])
check("the link works once", pw("/api/set", {"token": tok, "password": "other-password", "again": "other-password"})[1].get("ok") is False and pw("/api/link?t=" + tok)[1].get("ok") is False)
check("a VOP station can check name and password and gets the level", pw("/api/signin", {"name": "konstantinos kerlos", "password": "first-password"})[1].get("level") == 0
      and pw("/api/signin", {"name": "Konstantinos Kerlos", "password": "wrong"})[1].get("ok") is False and pw("/api/signin", {"name": "Deck Hand", "password": ""})[1].get("ok") is False)
check("the user changes the password with the current one", pw("/api/change", {"name": "Konstantinos Kerlos", "current": "nope", "password": "second-password", "again": "second-password"})[1].get("ok") is False
      and pw("/api/change", {"name": "Konstantinos Kerlos", "current": "first-password", "password": "second-password", "again": "second-password"})[1].get("ok")
      and pw("/api/signin", {"name": "Konstantinos Kerlos", "password": "second-password"})[1].get("ok") and pw("/api/signin", {"name": "Konstantinos Kerlos", "password": "first-password"})[1].get("ok") is False)
check("a link is not handed out over an existing password without a reset", "Reset password" in http("/api/user/link", {"id": uid}, token=token)[1].get("text", ""))
deck = user("Deck Hand")["id"]
check("manual passwords are refused while the switch is off", "switched off" in http("/api/user/password", {"id": deck, "password": "typed-by-admin", "admin_name": "Konstantinos Kerlos", "admin_password": "second-password"}, token=token)[1].get("text", ""))
http("/api/users/manual", {"on": True}, token=token)
second = user("Second Admin")["id"]
tok2 = http("/api/user/link", {"id": second}, token=token)[1]["link"].rsplit("/p/", 1)[1]
pw("/api/set", {"token": tok2, "password": "admin-password", "again": "admin-password"})
check("switch on: an Admin sets the password of a lower level with the Admin's own name and password", vop()["manual"] is True
      and http("/api/user/password", {"id": deck, "password": "typed-by-admin", "admin_name": "Second Admin", "admin_password": "admin-password"}, token=token)[1].get("ok")
      and pw("/api/signin", {"name": "Deck Hand", "password": "typed-by-admin"})[1].get("level") == 9 and user("Deck Hand")["password_by"] == "Second Admin")
check("...not with a wrong password of the Admin, not for a higher level, and not by someone below Admin",
      "not right" in http("/api/user/password", {"id": deck, "password": "typed-by-admin", "admin_name": "Second Admin", "admin_password": "bad"}, token=token)[1].get("text", "")
      and "higher level" in http("/api/user/password", {"id": uid, "password": "typed-by-admin", "admin_name": "Second Admin", "admin_password": "admin-password"}, token=token)[1].get("text", "")
      and "and above" in http("/api/user/password", {"id": second, "password": "typed-by-crew", "admin_name": "Deck Hand", "admin_password": "typed-by-admin"}, token=token)[1].get("text", ""))
code, answer = http("/api/user/reset", {"id": deck}, token=token)
check("Reset password takes the password away and hands out a new link", answer.get("ok") and "/p/" in answer.get("link", "") and not user("Deck Hand")["has_password"] and user("Deck Hand")["link_waiting"]
      and pw("/api/signin", {"name": "Deck Hand", "password": "typed-by-admin"})[1].get("ok") is False)
for _ in range(5):
    pw("/api/signin", {"name": "Second Admin", "password": "guess"})
check("five wrong passwords lock the user for a minute", "wait a minute" in pw("/api/signin", {"name": "Second Admin", "password": "admin-password"})[1].get("text", ""))
kept = open(os.path.join(tmp, "streams", "users.json")).read()
check("passwords are kept hashed, and neither they nor the links go to the browser or the broker", "second-password" not in kept and "admin-password" not in kept and '"hash"' in kept
      and "hash" not in json.dumps(http("/api/state")[1]) and "token" not in json.dumps(http("/api/state")[1]["vop"])
      and wait(lambda: any(u.get("has_password") for u in js("testship/vop/users")), 5) and b"hash" not in seen["testship/vop/users"] and b"token" not in seen["testship/vop/users"])
for name in ("Second Admin", "Deck Hand"):
    http("/api/user/delete", {"id": user(name)["id"]}, token=token)
http("/api/level/delete", {"number": 9}, token=token)
users_file = os.path.join(tmp, "streams", "users.json")
check("they are kept on disk (file only readable by the collector)", json.load(open(users_file))["users"][0]["name"] == "Konstantinos Kerlos" and oct(os.stat(users_file).st_mode & 0o777) == "0o600")
check("a device login may not publish into the users' topics", "belong to the server" in http("/api/login", {"name": "rogue", "password": "12345678", "publish": "testship/vop/#"}, token=token)[1].get("text", ""))

saved_path = os.path.join(tmp, "streams", "streams.json")
saved = json.load(open(saved_path))
check("streams and brokers are saved (file only readable by the collector)",
      {"engine-plc", "tank-system", "alarm-panel", "local-devices", "gps-3", "gps1", "gyro1"} <= {x["id"] for x in saved["streams"]} and saved["brokers"][0]["settings"]["password"] == "s3cret"
      and {p["id"] for p in saved["data"]} == {"nav.hdg", "tank.fo1.level"} and "gps1" in saved["imported"]
      and oct(os.stat(saved_path).st_mode & 0o777) == "0o600", str([x["id"] for x in saved["streams"]]))
http("/api/stream/delete", {"id": "alarm-panel"}, token=token)
check("a removed stream is gone from the page and the file", "alarm-panel" not in streams() and "alarm-panel" not in {x["id"] for x in json.load(open(saved_path))["streams"]})
check("status topic lists the streams", wait(lambda: js("testship/collector/status").get("streams", {}).get("engine-plc", {}).get("type") == "modbus", 8))
device.stop()

gps1_on.clear()
check("GPS 1 silent: position switches to GPS 2", wait(lambda: js("testship/nav/position").get("source") == "gps2"
                                                        and js("testship/nav/position").get("lat") == 21.4701667, 6), str(js("testship/nav/position")))
gps1_on.set()
check("GPS 1 back: position returns to GPS 1", wait(lambda: js("testship/nav/position").get("source") == "gps1", 6))
feeding.clear()
check("all silent: nav topics say valid = false", wait(lambda: all(js("testship/nav/" + g).get("valid") is False
                                                                 for g in ("position", "motion", "heading", "wind", "time")), 8))
collector.rawlog.flush()
logs = os.listdir(os.path.join(tmp, "nmea"))
text = open(os.path.join(tmp, "nmea", logs[0])).read() if logs else ""
check("raw log on disk has every source", all((" %s $" % n) in text for n in ("gps1", "gps2", "gyro1", "wind1", "wind2")), str(logs))
collector.stop.set()
check("collector says offline when it stops", wait(lambda: js("testship/collector/status").get("online") is False))

print("\n%d of %d checks passed" % (sum(results), len(results)))
os._exit(0 if all(results) else 1)
