"""Configuration of SOLREX Link: one INI file (/etc/solrex-link/link.ini on the vessel server)."""
import configparser
import os

from .mqtt import MQTTClient

DEFAULT_PATH = "/etc/solrex-link/link.ini"


def load(path=None):
    path = path or os.environ.get("SOLREX_LINK_CONFIG") or DEFAULT_PATH
    parser = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=("#", ";"))
    if not parser.read(os.path.expanduser(path)):
        raise SystemExit("configuration not found or not readable: %s" % path)
    overlay(parser)
    return parser


BROKER_KEYS = ("host", "port", "tls", "tls_insecure", "username", "password")
SETTINGS_FILE = "/var/lib/solrex-link/settings/mqtt.ini"


def settings_file(cfg):
    return cfg.get("link", "settings_file", fallback=SETTINGS_FILE).strip() if cfg.has_section("link") else SETTINGS_FILE


def overlay(cfg):
    """Broker settings saved from the dashboard win over link.ini. Only the two broker sections and
    only the connection values: keys, watchdogs and rights cannot be changed this way."""
    extra = configparser.ConfigParser(interpolation=None)
    try:
        if not extra.read(settings_file(cfg)):
            return
    except configparser.Error:
        return
    for section in ("link", "local-broker"):
        if extra.has_section(section):
            if not cfg.has_section(section):
                cfg.add_section(section)
            for key in BROKER_KEYS:
                if extra.has_option(section, key):
                    cfg.set(section, key, extra.get(section, key))


def save_broker(cfg, section, values):
    path = settings_file(cfg)
    extra = configparser.ConfigParser(interpolation=None)
    try:
        extra.read(path)
    except configparser.Error:
        pass
    if not extra.has_section(section):
        extra.add_section(section)
    for key in BROKER_KEYS:
        if key in values:
            extra.set(section, key, str(values[key]))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temporary = path + ".tmp"
    with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
        handle.write("# written by the SOLREX Link dashboard; these values win over link.ini\n")
        extra.write(handle)
    os.replace(temporary, path)


def csv(text):
    return [item.strip() for item in (text or "").split(",") if item.strip()]


def vessel_key(cfg):
    key = cfg.get("vessel", "key", fallback="").strip()
    if not key or any(c in key for c in "/+# "):
        raise SystemExit("[vessel] key is missing or has characters that MQTT topics do not allow")
    return key


def broker(cfg, section, client_id, will=None, name="mqtt"):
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
        keepalive=s.getint("keepalive", fallback=30), will=will, name=name)
