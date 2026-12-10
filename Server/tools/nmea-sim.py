#!/usr/bin/env python3
"""NMEA simulator for the bench: a ship under way off Jeddah, sent by UDP.
GPS (RMC, GGA, VTG, ZDA), gyro (HDT, ROT) and two wind stations (MWV, MWD), one port each.

    python3 tools/nmea-sim.py --host 127.0.0.1 --gps 10111 --gyro 10112 --wind1 10113 --wind2 10114
"""
import argparse
import datetime
import functools
import math
import operator
import random
import socket
import time


def sentence(body):
    return ("$%s*%02X\r\n" % (body, functools.reduce(operator.xor, body.encode(), 0))).encode()


def dm(value, width, pos, neg):
    hemi = pos if value >= 0 else neg
    value = abs(value)
    return "%0*d%07.4f,%s" % (width, int(value), (value - int(value)) * 60, hemi)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--gps", type=int, default=10111)
    ap.add_argument("--gyro", type=int, default=10112)
    ap.add_argument("--wind1", type=int, default=10113)
    ap.add_argument("--wind2", type=int, default=10114)
    ap.add_argument("--seconds", type=float, default=0, help="stop after this time (0 = run until Ctrl-C)")
    args = ap.parse_args()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    lat, lon, heading, sog = 21.4700, 39.1000, 340.0, 12.0
    wind_dir, wind_kn = 320.0, 14.0
    start = last = time.time()
    tick = 0
    print("sending NMEA to %s  gps:%d gyro:%d wind1:%d wind2:%d" % (args.host, args.gps, args.gyro, args.wind1, args.wind2))
    while not args.seconds or time.time() - start < args.seconds:
        now = time.time()
        dt, last = now - last, now
        rot = 6 * math.sin(now / 20)                      # degrees per minute
        heading = (heading + rot / 60 * dt) % 360
        cog = (heading + 2 * math.sin(now / 7)) % 360
        lat += sog * dt / 3600 / 60 * math.cos(math.radians(cog))
        lon += sog * dt / 3600 / 60 * math.sin(math.radians(cog)) / math.cos(math.radians(lat))
        wind_dir = (wind_dir + random.uniform(-1, 1)) % 360
        wind_kn = max(2, min(35, wind_kn + random.uniform(-0.4, 0.4)))
        sock.sendto(sentence("HEHDT,%.1f,T" % heading) + sentence("HEROT,%.1f,A" % rot), (args.host, args.gyro))
        if tick % 10 == 0:                                # 1 Hz
            utc = datetime.datetime.now(datetime.timezone.utc)
            clock, date = utc.strftime("%H%M%S.00"), utc.strftime("%d%m%y")
            pos = "%s,%s" % (dm(lat, 2, "N", "S"), dm(lon, 3, "E", "W"))
            sock.sendto(sentence("GPRMC,%s,A,%s,%.1f,%.1f,%s,3.1,E,A" % (clock, pos, sog, cog, date))
                        + sentence("GPGGA,%s,%s,1,09,0.9,12.0,M,10.0,M,," % (clock, pos))
                        + sentence("GPVTG,%.1f,T,%.1f,M,%.1f,N,%.1f,K,A" % (cog, (cog - 3.1) % 360, sog, sog * 1.852))
                        + sentence("GPZDA,%s,%s,00,00" % (clock, utc.strftime("%d,%m,%Y"))), (args.host, args.gps))
            # apparent wind from true wind and the ship's own movement
            twa = math.radians((wind_dir - heading) % 360)
            ax, ay = wind_kn * math.cos(twa) + sog, wind_kn * math.sin(twa)
            awa, aws = math.degrees(math.atan2(ay, ax)) % 360, math.hypot(ax, ay)
            sock.sendto(sentence("WIMWV,%.1f,R,%.1f,N,A" % (awa, aws))
                        + sentence("WIMWD,%.1f,T,%.1f,M,%.1f,N,%.1f,M" % (wind_dir, (wind_dir - 3.1) % 360, wind_kn, wind_kn / 1.943844)),
                        (args.host, args.wind1))
            sock.sendto(sentence("WIMWV,%.1f,R,%.1f,N,A" % ((awa + 4) % 360, aws * 0.93)), (args.host, args.wind2))
        tick += 1
        time.sleep(0.1)


if __name__ == "__main__":
    main()
