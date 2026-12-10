#!/usr/bin/env python3
"""Show what is on the broker (no mosquitto tools needed).
    python3 tools/watch.py --config /etc/solrex/vessel.ini            everything of this vessel
    python3 tools/watch.py --config ... --topic 'alexander/nav/#'
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from solrex import config  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--config", default=None)
ap.add_argument("--section", default="broker", help="broker (on board) or remote (remote-access broker)")
ap.add_argument("--topic", default=None)
args = ap.parse_args()
cfg = config.load(args.config)
topic = args.topic or config.vessel_key(cfg) + "/#"
client = config.broker(cfg, args.section, "solrex-watch-%d" % os.getpid())
client.on_message = lambda t, p, r: print("%s %s%s  %s" % (time.strftime("%H:%M:%S"), t, " (retained)" if r else "",
                                                           p[:300].decode("utf-8", "replace")), flush=True)
client.subscribe(topic)
client.start()
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    client.stop()
