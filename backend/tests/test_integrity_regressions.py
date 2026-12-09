import io
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from marketlab.api import create_app
from marketlab.contracts import canonical
from marketlab.ingest import import_archive
from marketlab.model_connection import model_destination, normalize
from marketlab.modeling import filtered_inference
from marketlab.models import validate_features
from marketlab.research import ablation_partitions, create, execute
from marketlab.security import auth_required
from marketlab.stream_integrity import InvalidReplayData, consume_partition, decode_message, feature_progress
from test_contest import lab, official  # noqa: F401


def test_missing_auth_config_and_nonlocal_bypass_are_denied(lab, monkeypatch):
    monkeypatch.delenv("CONTEST_AUTH_REQUIRED")
    monkeypatch.delenv("CONTEST_INTERNAL_TOKEN", raising=False)
    with TestClient(create_app(lab), client=("127.0.0.1", 50000)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/api/lab/summary").status_code == 403
        assert client.get("/api/lab/summary", headers={"X-Internal-Token": "disabled"}).status_code == 403
        from starlette.websockets import WebSocketDisconnect

        with pytest.raises(WebSocketDisconnect) as closed:
            with client.websocket_connect("/api/lab/events", headers={"Host": "localhost"}):
                pass
        assert closed.value.code == 1008
    monkeypatch.setenv("CONTEST_AUTH_REQUIRED", "0")
    assert auth_required(SimpleNamespace(client=SimpleNamespace(host="192.0.2.1")))
    assert not auth_required(SimpleNamespace(client=SimpleNamespace(host="::1")))


def test_consumer_isolates_bad_input_and_preserves_transient_failures():
    def message(offset, value):
        return SimpleNamespace(offset=offset, value=value)

    good = {"stream_run_id": "r", "day": "2026-01-01", "features": []}
    batches = [message(1, good), message(2, decode_message(b"{")), message(3, good)]
    completed, rejected = [], []

    def reject(msg, exc):
        rejected.append((msg.offset, exc.reason))

    consume_partition(batches, "features", lambda items: completed.extend(m.offset for m in items), reject)
    assert completed == [1, 3]
    assert rejected == [(2, "Invalid replay message JSON object")]

    def transient(_):
        raise ConnectionError("unavailable")

    with pytest.raises(ConnectionError):
        consume_partition([batches[0]], "features", transient, reject)
    assert len(rejected) == 1
    assert not feature_progress({"expected_days": 2, "input_records": 8}, 1, 4)
    assert feature_progress({"expected_days": 2, "input_records": 8}, 2, 8)
    with pytest.raises(InvalidReplayData, match="manifest"):
        feature_progress({"expected_days": 2, "input_records": 8}, 2, 7)


def test_research_pins_dataset_and_sources_after_new_import(lab):
    ds = lab.dataset()
    lab.execute("INSERT INTO sources VALUES(?,?,?,?,?)", (ds["id"], "pinned.csv", "ready", 3, "{}"))
    rid = create(lab, "reviewer", {"tool": "quality_audit"})
    lab.execute("UPDATE research SET status='approved' WHERE id=?", (rid,))
    lab.execute("INSERT INTO datasets VALUES(?,?,?)", ("new", canonical({"id": "new"}), "ready"))
    lab.execute("INSERT INTO sources VALUES(?,?,?,?,?)", ("new", "unrelated.csv", "ready", 1, "{}"))
    result = execute(lab, rid, "reviewer")
    assert result["dataset_id"] == ds["id"]
    assert [s["path"] for s in result["result"]["unknown_timing_sources"]] == ["pinned.csv"]


def test_ablation_respects_label_visibility_in_both_splits():
    data = pd.DataFrame({
        "day": ["2024-12-20", "2024-12-30", "2025-06-15", "2025-06-29", "2025-07-01"],
        "target_known_at": ["2024-12-28", "2025-01-10", "2025-06-29", "2025-07-10", "2025-07-11"],
    })
    train, validation, test = ablation_partitions(data)
    assert list(data.index[train]) == [0]
    assert list(data.index[validation]) == [2]
    assert list(data.index[test]) == [4]


def test_failed_document_upgrade_preserves_ready_dataset(lab, official):
    original = lab.dataset()
    nested = io.BytesIO()
    with zipfile.ZipFile(nested, "w") as z:
        z.writestr("bad.csv", "wrong,length\n")
    # Fixtures already reference cached original bytes. Add a document source
    # to that temporary cache to exercise the upgrade and keep the archive ID.
    inner = lab.root / original["raw_object"]
    with zipfile.ZipFile(inner, "a") as source:
        source.writestr("新闻.zip", nested.getvalue())
    with pytest.raises(ValueError, match="没有匹配"):
        import_archive(lab, official, True)
    assert lab.dataset()["id"] == original["id"]
    assert lab.dataset()["status"] == "ready"
    with TestClient(create_app(lab), client=("127.0.0.1", 50000)) as client:
        summary = client.get("/api/lab/summary").json()
    assert all(s["dataset_id"] == original["id"] for s in summary["series"])


def test_frozen_feature_contract_and_cross_language_scores():
    fixtures = Path(__file__).resolve().parents[2] / "services/flink-features/src/test/resources/scorer-fixtures.json"
    for fixture in json.loads(fixtures.read_text()):
        artifact = fixture["artifact"]
        validate_features(artifact, artifact["columns"])
        with pytest.raises(ValueError, match="不兼容"):
            validate_features(artifact, artifact["columns"][::-1])
        with pytest.raises(ValueError, match="不兼容"):
            validate_features(artifact, artifact["columns"], "other-version")
        for step in fixture["steps"]:
            actual = filtered_inference(artifact, step["values"], step["previous"])
            assert actual["state"] == step["expected"]["state"]
            assert actual["probabilities"] == pytest.approx(step["expected"]["probabilities"], abs=1e-12)


def test_model_destination_validates_and_pins_dns(monkeypatch):
    with pytest.raises(ValueError):
        normalize({"base_url": "https://10.0.0.1/v1"})
    monkeypatch.setattr(
        "marketlab.model_connection.socket.getaddrinfo",
        lambda *args, **kwargs: [(None, None, None, "", ("93.184.216.34", 443))],
    )
    target, authority, tls_host = model_destination("https://model.example:8443/v1")
    assert target.host == "93.184.216.34"
    assert authority == "model.example:8443"
    assert tls_host == "model.example"
    monkeypatch.setattr(
        "marketlab.model_connection.socket.getaddrinfo",
        lambda *args, **kwargs: [(None, None, None, "", ("127.0.0.1", 443))],
    )
    with pytest.raises(ValueError, match="不允许"):
        model_destination("https://model.example/v1")
