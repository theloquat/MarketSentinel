"""Fast strict transport encoding, deliberately separate from canonical hashing.

Dataset, event and model identities MUST keep contracts.canonical/identity.
Transport field order is not an identity and is decoded before comparison.
"""

import math
import base64
from datetime import date
from functools import lru_cache
import struct
import zlib
import orjson


def wire(value):
    return wire_bytes(value).decode("utf-8")


def wire_bytes(value):
    stack = [value]
    seen = set()
    while stack:
        item = stack.pop()
        if isinstance(item, float):
            if not math.isfinite(item):
                raise ValueError("Non-finite transport value")
        elif isinstance(item, (dict, list, tuple)):
            key = id(item)
            if key in seen:
                continue
            seen.add(key)
            stack.extend(item.values() if isinstance(item, dict) else item)
    return orjson.dumps(value, default=str)


@lru_cache(maxsize=256)
def columnar_day(day):
    days = (date.fromisoformat(day) - date(1970, 1, 1)).days
    return struct.pack("<H", days)


def _append_columnar_string(output, field):
    remaining = len(field)
    while remaining >= 0x80:
        output.append((remaining & 0x7F) | 0x80)
        remaining >>= 7
    output.append(remaining)
    output.extend(field)


def append_columnar_fact(output, event_id, run_id, day_bytes, payload):
    """Append a ClickHouse RowBinary row for String, String, Date, String."""
    _append_columnar_string(output, event_id)
    _append_columnar_string(output, run_id)
    output.extend(day_bytes)
    _append_columnar_string(output, payload)


def window_payload(batch, latest, *, compress=False):
    payload = {**batch, "latest": list(latest.values())}
    if not compress or len(batch["features"]) < 128:
        return wire(payload)
    features = wire(payload.pop("features")).encode()
    packed = base64.b64encode(zlib.compress(features, level=1)).decode("ascii")
    payload["feature_count"] = len(batch["features"])
    payload["features_zlib_v1"] = packed
    return wire(payload)


def window_features(payload):
    if "features" in payload:
        return payload["features"]
    features = orjson.loads(zlib.decompress(base64.b64decode(
        payload["features_zlib_v1"], validate=True,
    )))
    if not isinstance(features, list) or len(features) != payload["feature_count"]:
        raise ValueError("Feature window payload count mismatch")
    return features
