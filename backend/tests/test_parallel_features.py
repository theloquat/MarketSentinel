from types import SimpleNamespace

import orjson
import pytest

from marketlab.parallel_features import unique_windows
from marketlab.payloads import (
    append_columnar_fact,
    columnar_day,
    window_features,
    window_payload,
)


def test_window_payload_preserves_legacy_and_compressed_feature_values():
    features = [
        {"event_id": str(i), "mean20": 0.01 * i, "vol20": None} for i in range(128)
    ]
    batch = {"day": "2026-01-01", "features": features}
    latest = {"core": features[0]}
    plain = orjson.loads(window_payload(batch, latest))
    packed = orjson.loads(window_payload(batch, latest, compress=True))
    assert window_features(plain) == window_features(packed) == features
    assert plain["latest"] == packed["latest"] == [features[0]]
    with pytest.raises(ValueError, match="count mismatch"):
        window_features({**packed, "feature_count": 1})


def test_rowbinary_fact_encodes_clickhouse_date_and_utf8_byte_lengths():
    row = bytearray()
    payload = "价".encode() * 44
    append_columnar_fact(row, b"id", b"run", columnar_day("1970-09-15"), payload)
    assert row == b"\x02id\x03run\x01\x01\x84\x01" + payload


def test_parallel_poll_deduplicates_windows_and_rejects_conflicting_or_unscored_rows():
    batch = {
        "stream_run_id": "run",
        "day": "2026-01-01",
        "scored_in_flink": True,
        "features": [{"event_id": "a"}],
    }
    message = SimpleNamespace(value=batch, offset=1)
    result = unique_windows([message, message])
    assert list(result["run"]) == [batch["day"]]
    assert result["run"][batch["day"]]["features"] == batch["features"]
    changed = SimpleNamespace(value={**batch, "features": [{"event_id": "b"}]}, offset=2)
    with pytest.raises(ValueError, match="Conflicting"):
        unique_windows([message, changed])
    with pytest.raises(ValueError, match="scored"):
        unique_windows([SimpleNamespace(value={**batch, "scored_in_flink": False})])


def test_parallel_poll_reads_old_and_packed_feature_identities():
    keys = {"stream_run_id": "run", "day": "2026-01-01", "scored_in_flink": True}
    legacy = SimpleNamespace(value={**keys, "features": [{"event_id": "甲"}]})
    packed = SimpleNamespace(value={
        **keys, "feature_count": 1, "feature_ids_v1": ["甲"], "feature_rowbinary_v1": "YQ==",
    })
    assert list(unique_windows([legacy, packed])["run"]) == [keys["day"]]
    with pytest.raises(ValueError, match="identity"):
        unique_windows([SimpleNamespace(value={**packed.value, "feature_count": 2})])
