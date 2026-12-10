"""Configuration: one INI file per vessel (configparser is in every Python 3, also on older Ubuntu)."""
import configparser
import os

from .mqtt import MQTTClient

DEFAULT_PATH = "/etc/solrex/vessel.ini"


def load(path=None):
    path = path or os.environ.get("SOLREX_CONFIG") or DEFAULT_PATH
    parser = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";"))
    if not parser.read(path):
        raise SystemExit("configuration not found or not readable: %s" % path)
    return parser


def csv(text):
    return [item.strip() for item in (text or "").split(",") if item.strip()]


def vessel_key(cfg):
    key = cfg.get("vessel", "key", fallback="").strip()
    if not key or any(c in key for c in "/+# "):
        raise SystemExit("[vessel] key is missing or has characters that MQTT topics do not allow")
    return key


def broker(cfg, section, client_id, will=None, name="mqtt", max_inflight=32):
    """An MQTTClient from a section holding host, port, username, password, tls, ca_file."""
    s = cfg[section]
    host = s.get("host", "").strip()
    if not host:
        raise SystemExit("[%s] host is empty" % section)
    tls = s.getboolean("tls", fallback=False)
    return MQTTClient(
        host, s.getint("port", fallback=8883 if tls else 1883), client_id=client_id,
        username=s.get("username", "").strip() or None, password=s.get("password", "").strip() or None,
        tls=tls, ca_file=s.get("ca_file", "").strip() or None,
        tls_insecure=s.getboolean("tls_insecure", fallback=False),
        keepalive=s.getint("keepalive", fallback=30), will=will, name=name, max_inflight=max_inflight)
