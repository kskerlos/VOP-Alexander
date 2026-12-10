#!/usr/bin/env python3
"""Takes the four EXAMPLE NMEA sources of the first versions out of a vessel.ini:
gps1, gyro1, wind1, wind2 listening on UDP ports 10111-10114. They were placeholders, not real
sources of the vessel. A section is only removed when it is still exactly such an example (same
name, udp, same port); anything that was changed is left alone. Other lines are not touched.

    remove-examples.py /etc/solrex/vessel.ini
"""
import re
import sys

EXAMPLES = {"nmea:gps1": "10111", "nmea:gyro1": "10112", "nmea:wind1": "10113", "nmea:wind2": "10114"}
path = sys.argv[1]
lines = open(path).read().split("\n")
out, removed, i = [], [], 0
while i < len(lines):
    m = re.match(r"^\[(.+)\]\s*$", lines[i].strip())
    if m and m.group(1) in EXAMPLES:
        j = i + 1
        while j < len(lines) and not lines[j].strip().startswith("["):
            j += 1
        body = [l.split("#")[0].strip() for l in lines[i + 1:j]]
        values = dict(tuple(x.strip() for x in l.split("=", 1)) for l in body if "=" in l)
        if values.get("type") == "udp" and values.get("port") == EXAMPLES[m.group(1)] and values.get("bind", "0.0.0.0") == "0.0.0.0":
            removed.append(m.group(1)[5:])
            while j > i + 1 and (not lines[j - 1].strip() or lines[j - 1].lstrip().startswith("#")):
                j -= 1                        # keep comments that belong to what follows
            i = j
            continue
    out.append(lines[i])
    i += 1
if removed:
    open(path, "w").write("\n".join(out))
    print("removed the example sources: " + ", ".join(removed))
else:
    print("no example sources in the configuration")
