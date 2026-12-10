"""NMEA 0183: checksum, splitting, and decoding of the sentences needed first on ALEXANDER:
position and time (GPS), heading and rate of turn (gyrocompass), wind (wind stations).

`decode()` returns updates per group:
    position  lat, lon, fix, satellites, hdop, altitude_m
    motion    sog_kn, cog_true, cog_magnetic
    time      utc (ISO 8601)
    heading   true, magnetic, variation, deviation, rot_dpm
    wind      apparent_angle, apparent_speed_kn, true_angle, true_speed_kn,
              direction_true, direction_magnetic, ground_speed_kn
A sentence that is not known is still valid traffic: it is logged, forwarded and counted.
"""
import functools
import operator

KNOTS_PER_MS = 1.943844
KNOTS_PER_KMH = 0.539957


class Sentence:
    __slots__ = ("raw", "talker", "formatter", "fields", "valid")

    def __init__(self, raw, talker, formatter, fields, valid):
        self.raw, self.talker, self.formatter, self.fields, self.valid = raw, talker, formatter, fields, valid


def checksum(body):
    return functools.reduce(operator.xor, body.encode("ascii", "replace"), 0)


def parse(line):
    """A Sentence, or None when the line is not NMEA at all. `.valid` is False on a bad checksum."""
    line = line.strip()
    if len(line) < 7 or line[0] not in "$!":
        return None
    body, star, given = line[1:].partition("*")
    valid = True
    if star:
        try:
            valid = int(given[:2], 16) == checksum(body)
        except ValueError:
            valid = False
    fields = body.split(",")
    tag = fields[0]
    if len(tag) < 4:
        return None
    if tag.startswith("P"):                   # proprietary: no talker
        talker, formatter = "P", tag[1:]
    else:
        talker, formatter = tag[:2], tag[2:]
    return Sentence(line, talker, formatter, fields[1:], valid)


def _f(fields, i):
    try:
        return float(fields[i]) if fields[i] != "" else None
    except (IndexError, ValueError):
        return None


def _s(fields, i):
    try:
        return fields[i]
    except IndexError:
        return ""


def _angle(value, hemisphere, degrees_digits):
    """ddmm.mmm / dddmm.mmm with N/S/E/W to signed decimal degrees."""
    if not value or not hemisphere:
        return None
    try:
        degrees = int(value[:degrees_digits])
        minutes = float(value[degrees_digits:])
    except ValueError:
        return None
    result = degrees + minutes / 60
    return -result if hemisphere in "SW" else result


def _time(hhmmss):
    if len(hhmmss) < 6:
        return None
    return "%s:%s:%s" % (hhmmss[0:2], hhmmss[2:4], hhmmss[4:])


def _put(out, group, **values):
    kept = {k: v for k, v in values.items() if v is not None}
    if kept:
        out.setdefault(group, {}).update(kept)


def decode(sentence):
    f, out, kind = sentence.fields, {}, sentence.formatter
    if kind == "RMC":
        if _s(f, 1) == "A":
            _put(out, "position", lat=_angle(_s(f, 2), _s(f, 3), 2), lon=_angle(_s(f, 4), _s(f, 5), 3))
            _put(out, "motion", sog_kn=_f(f, 6), cog_true=_f(f, 7))
        date, clock = _s(f, 8), _time(_s(f, 0))
        if len(date) == 6 and clock:
            _put(out, "time", utc="20%s-%s-%sT%sZ" % (date[4:6], date[2:4], date[0:2], clock))
        variation = _f(f, 9)
        if variation is not None:
            _put(out, "heading", variation=-variation if _s(f, 10) == "W" else variation)
    elif kind == "GGA":
        quality = _s(f, 5)
        if quality not in ("", "0"):
            _put(out, "position", lat=_angle(_s(f, 1), _s(f, 2), 2), lon=_angle(_s(f, 3), _s(f, 4), 3),
                 fix=int(quality) if quality.isdigit() else None, satellites=_f(f, 6), hdop=_f(f, 7), altitude_m=_f(f, 8))
    elif kind == "GNS":
        if any(c not in "N" for c in _s(f, 5)):
            _put(out, "position", lat=_angle(_s(f, 1), _s(f, 2), 2), lon=_angle(_s(f, 3), _s(f, 4), 3),
                 satellites=_f(f, 6), hdop=_f(f, 7), altitude_m=_f(f, 8))
    elif kind == "GLL":
        if _s(f, 5) in ("A", ""):
            _put(out, "position", lat=_angle(_s(f, 0), _s(f, 1), 2), lon=_angle(_s(f, 2), _s(f, 3), 3))
    elif kind == "VTG":
        _put(out, "motion", cog_true=_f(f, 0), cog_magnetic=_f(f, 2), sog_kn=_f(f, 4))
    elif kind == "ZDA":
        clock = _time(_s(f, 0))
        if clock and _s(f, 1) and _s(f, 2) and len(_s(f, 3)) == 4:
            _put(out, "time", utc="%s-%02d-%02dT%sZ" % (f[3], int(f[2]), int(f[1]), clock))
    elif kind == "HDT":
        _put(out, "heading", true=_f(f, 0))
    elif kind == "THS":
        if _s(f, 1) in ("A", ""):
            _put(out, "heading", true=_f(f, 0))
    elif kind == "HDM":
        _put(out, "heading", magnetic=_f(f, 0))
    elif kind == "HDG":
        deviation, variation = _f(f, 1), _f(f, 3)
        _put(out, "heading", magnetic=_f(f, 0),
             deviation=None if deviation is None else (-deviation if _s(f, 2) == "W" else deviation),
             variation=None if variation is None else (-variation if _s(f, 4) == "W" else variation))
    elif kind == "ROT":
        if _s(f, 1) in ("A", ""):
            _put(out, "heading", rot_dpm=_f(f, 0))
    elif kind == "MWV":
        if _s(f, 4) == "A":
            speed, unit = _f(f, 2), _s(f, 3)
            if speed is not None:
                speed *= {"N": 1.0, "M": KNOTS_PER_MS, "K": KNOTS_PER_KMH}.get(unit, 1.0)
            if _s(f, 1) == "T":
                _put(out, "wind", true_angle=_f(f, 0), true_speed_kn=speed)
            else:
                _put(out, "wind", apparent_angle=_f(f, 0), apparent_speed_kn=speed)
    elif kind == "MWD":
        speed = _f(f, 4)
        if speed is None and _f(f, 6) is not None:
            speed = _f(f, 6) * KNOTS_PER_MS
        _put(out, "wind", direction_true=_f(f, 0), direction_magnetic=_f(f, 2), ground_speed_kn=speed)
    elif kind in ("VWR", "VWT"):
        angle, side, speed = _f(f, 0), _s(f, 1), _f(f, 2)
        if angle is not None and side == "L":
            angle = 360 - angle
        if kind == "VWR":
            _put(out, "wind", apparent_angle=angle, apparent_speed_kn=speed)
        else:
            _put(out, "wind", true_angle=angle, true_speed_kn=speed)
    for group in out.values():
        for key, value in list(group.items()):
            if isinstance(value, float):
                group[key] = round(value, 7 if key in ("lat", "lon") else 3)
    return out
