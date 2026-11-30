import pandas as pd
import pytest

from marketlab import distributed
from marketlab.parallel_publisher import NativeShardProducer


def test_replay_cursor_keeps_order_across_bounded_date_blocks(tmp_path, monkeypatch):
    monkeypatch.setattr(distributed, "MAX_REPLAY_BLOCK_ROWS", 3)
    paths = []
    for series in ("b", "a"):
        path = tmp_path / (series + ".parquet")
        pd.DataFrame({
            "series_id": series,
            "available_date": ["2019-09-30", "2020-01-03", "2020-01-01", "2020-01-02"],
        }).to_parquet(path)
        paths.append(path)
    count, days, blocks = distributed.replay_blocks(paths, "2020-01-02")
    assert (count, days, len(blocks)) == (4, 2, 2)
    assert distributed.replay_blocks(paths, "2020-01-02", arrow=True) == (count, days, blocks)
    all_rows = list(distributed.replay_rows(paths, blocks, 0, count))
    assert [(r["available_date"], r["series_id"]) for r in all_rows] == [
        ("2020-01-01", "a"), ("2020-01-01", "b"),
        ("2020-01-02", "a"), ("2020-01-02", "b"),
    ]
    assert list(distributed.replay_rows(paths, blocks, 1, 3)) == all_rows[1:3]
    assert list(distributed.replay_rows(paths, blocks, 2, 4)) == all_rows[2:4]
    assert list(distributed.replay_rows(paths, blocks, 1, 3, arrow=True)) == all_rows[1:3]


def test_arrow_replay_unifies_source_columns_and_rejects_changed_block_counts(tmp_path):
    first = tmp_path / "a.parquet"
    second = tmp_path / "b.parquet"
    pd.DataFrame({"series_id": ["a"], "available_date": ["2020-01-01"]}).to_parquet(first)
    pd.DataFrame({
        "series_id": ["b"], "available_date": ["2020-01-01"], "source_row": [17],
    }).to_parquet(second)
    paths = [first, second]
    assert list(distributed.replay_rows(
        paths, [("2020-01-01", "2020-01-01", 2)], 0, 2, arrow=True,
    )) == [
        {"series_id": "a", "available_date": "2020-01-01", "source_row": None},
        {"series_id": "b", "available_date": "2020-01-01", "source_row": 17},
    ]
    with pytest.raises(ValueError, match="immutable snapshot"):
        list(distributed.replay_rows(
            paths, [("2020-01-01", "2020-01-01", 3)], 0, 3, arrow=True,
        ))


def test_materialization_expands_committed_windows_alongside_old_envelopes():
    class Cursor:
        def execute(self, statement, params):
            assert "day_features" in statement
            assert params == ("run", "2020-01-01")

        def fetchall(self):
            return [{
                "run_id": "run", "day": "2020-01-01",
                "payload": '{"features":[{"event_id":"new","value":1.0}]}',
            }]

    rows = [
        {"payload": '{"batch":[{"id":"old"}]}'},
        {"payload": '{"feature_window":["run","2020-01-01"]}'},
    ]
    facts = list(distributed.feature_window_facts(Cursor(), rows))
    assert [fact["id"] for fact in facts] == ["old", "new"]
    assert facts[1]["payload"] == '{"event_id":"new","value":1.0}'

    class MissingWindow(Cursor):
        def fetchall(self):
            return []

    with pytest.raises(RuntimeError, match="missing committed feature window"):
        list(distributed.feature_window_facts(MissingWindow(), rows))


def test_native_shard_confirm_checks_delivery_failure_and_timeout():
    producer = NativeShardProducer.__new__(NativeShardProducer)
    producer.error = None

    class Client:
        remaining = 0
        error = None

        def flush(self, timeout):
            assert timeout == 30
            producer._ack(self.error, None)
            return self.remaining

    producer.client = Client()
    producer.confirm()
    producer.client.remaining = 1
    with pytest.raises(TimeoutError, match="acknowledge"):
        producer.confirm()
    producer.client.error = "broker rejected the batch"
    producer.client.remaining = 0
    with pytest.raises(RuntimeError, match="broker rejected"):
        producer.confirm()
