import json
import time
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from marketlab import api
from marketlab.desk import events, indicators, macro_events, Monitor
from marketlab.models import load_for_replay
from marketlab.modeling import fit_candidate
from marketlab.features import panel
from marketlab.validation import targets, metrics, confirmations, compare_forecasts
from test_contest import lab, official  # noqa: F401


def test_grouped_api_asof_snapshot(lab, monkeypatch):  # noqa: F811
    monkeypatch.setenv("CONTEST_AUTH_REQUIRED", "0")
    ds = lab.dataset()["id"]
    card = fit_candidate(
        lab, ds, "2020-10-31", method="hmm", reduction="grouped", since="2006-01-01"
    )
    assert card["converged"] and card["latent_dimensions"] == 14
    monitor = Monitor(lab, *load_for_replay(lab, card["id"]))
    r = monitor.snapshot("2020-12-31", 2, 3)
    assert len(r["quotes"]) == 8 and len(r["explain"]["impact"]) == 7
    assert all(q["observed"] <= q["available"] <= r["day"] for q in r["quotes"])
    assert r["next"] == "2021-01-01"
    assert sum(r["probabilities"].values()) == pytest.approx(1)
    e = r["explain"]
    assert e["prior"] + e["observations"] == pytest.approx(
        np.log(max(r["probabilities"][r["state"]], 1e-300))
        - np.log(max(r["probabilities"][e["other"]], 1e-300))
    )
    f, _, _ = panel(lab, ds, until=r["day"])
    assert [v["event_id"] for v in f.attrs["evidence"][r["day"]]] == [
        q["trace"] for q in r["quotes"]
    ]
    with TestClient(api.create_app(lab), client=("127.0.0.1", 50000)) as client:
        uri = "/api/lab/market/" + card["id"]
        assert client.get(uri + "?day=2020-12-31").json() == r
        assert client.get(uri + "?day=1990-01-01").status_code == 404
        assert client.get(uri + "?minimum=1").status_code == 422
        assert client.get("/api/lab/validation/" + ds).json() == {}
        assert (
            client.get("/api/lab/calendar/" + ds + "?day=2020-12-31").json()["verified"]
            is False
        )


def test_one_click_preparation(lab, official, monkeypatch):  # noqa: F811
    monkeypatch.setenv("CONTEST_AUTH_REQUIRED", "0")
    monkeypatch.setattr(api, "ROOT", official.parent)
    folder = official.parent / "data"
    folder.mkdir()
    official.rename(folder / "fixture.zip")
    with TestClient(api.create_app(lab), client=("127.0.0.1", 50000)) as client:
        queued = client.post("/api/lab/prepare")
        assert queued.status_code == 202
        for _ in range(200):
            task = client.get("/api/lab/tasks/" + queued.json()["task_id"]).json()
            if task["status"] not in ("queued", "running"):
                break
            time.sleep(0.05)
        assert task["status"] == "completed", task
        assert (
            client.get("/api/lab/market/" + task["detail"]["model_id"]).status_code
            == 200
        )


def test_calendar_gap_requires_both_values(lab):  # noqa: F811
    ds = lab.dataset()["id"]
    for i, forecast in enumerate([None, "", 0, 4]):
        raw = json.dumps({"IndicatorFact": 3, "IndicatorForecast": forecast})
        lab.execute(
            "INSERT INTO documents VALUES(?,?,?,?,?,?,?,?,?,?)",
            (str(i), ds, "calendar", "2021-01-01", "title", "", "", i, raw, "raw"),
        )
    assert [row["gap"] for row in macro_events(lab, ds, "2021-01-07")["items"]] == [
        -1.0,
        3.0,
        None,
        None,
    ]
    assert not macro_events(lab, ds, "2021-01-08")["items"]


def test_tail_is_frozen_before_shock_and_threshold_expires():
    dates = pd.date_range("2019-01-01", periods=300).strftime("%Y-%m-%d")
    raw = pd.DataFrame(
        dict(
            observation_date=dates,
            available_date=dates,
            quote_kind="close",
            value=100.0,
        )
    )
    base = indicators(raw)
    raw.loc[290:, "value"] = 70
    f = indicators(raw)
    pd.testing.assert_frame_equal(f.iloc[:290], base.iloc[:290])
    assert f["tail"].iat[290] == 0 and f.shock.iat[290] and not f.shock.iat[-1]
    assert [
        e["action"] for e in events(dates, [{"US"}, {"US"}, {"JP"}, set(), set()], 2, 2)
    ] == ["局部冲击", "跨市场确认", "降级", "解除"]


def test_forecast_clock_censoring_and_cooldown():
    dates = pd.bdate_range("2024-01-05", periods=12)
    raw = pd.DataFrame(
        dict(
            observation_date=dates.strftime("%Y-%m-%d"),
            available_date=(dates + pd.Timedelta(days=2)).strftime("%Y-%m-%d"),
            value=100.0,
        )
    )
    raw.loc[3, "value"] = 95
    t = targets(raw, np.array(["2024-01-05", "2024-01-06", "2024-01-07", "2024-01-08"]))
    assert len(t) == 1
    assert t.entry.iat[0] == "2024-01-08" and t.lead.iat[0] == 2
    assert t.known.iat[0] == raw.available_date.iat[-1]
    ticks = pd.DataFrame(
        dict(
            day=pd.date_range("2024-01-01", periods=101),
            target=[1] * 8 + [0] * 93,
            cross="same",
            lead=4,
        )
    )
    result = metrics(ticks, np.ones(len(ticks)), 0.5, budget=2)
    assert (
        result["alerts"],
        result["events"],
        result["hits"],
        result["duplicates"],
        result["false"],
    ) == (3, 1, 1, 1, 1)


def test_reference_rates_and_walk_forward():
    dates = pd.date_range("2014-01-01", "2017-04-30").strftime("%Y-%m-%d")
    x = pd.DataFrame(
        {
            "Ar2": 1.0,
            "Ar5": 2.0,
            "Adrawdown": 3.0,
            "Avol_ratio": 1.0,
            "breadth": np.arange(len(dates)) % 3,
        },
        index=dates,
    )
    y = pd.DataFrame(
        dict(
            day=dates,
            known=dates,
            target=(np.arange(len(dates)) % 11 == 0).astype(int),
            cross=dates,
            lead=2,
        )
    )
    report = compare_forecasts(x, y, "A")
    assert list(report["years"]) == ["2017"]
    assert report["aggregate"]["multi"]["rows"] == 120
    obs = pd.DataFrame(
        {"eligible": [True, False, True], "stress": [True, True, False]},
        index=dates[-3:],
    )
    c = confirmations(x, obs)["aggregate"]
    assert all(v["rows"] == 2 and v["stress"] == 1 for v in c)
    assert c[-1]["precision"] is None


def test_validation_rejects_short_history_and_no_witness_overlap(lab):  # noqa: F811
    from marketlab.validation import walk_forward, witnesses

    ds = lab.dataset()["id"]
    actual = witnesses(lab, ds, np.array(["2021-01-01", "2021-01-02"]))
    assert not actual.eligible.any()
    assert actual.daily_vol.isna().all()
    with pytest.raises(ValueError, match="可用历史不足"):
        walk_forward(lab, ds)
    assert not lab.rows("SELECT id FROM analyses WHERE kind='walk_forward'")


def test_comparison_uses_only_eligible_days_and_reports_misses():
    days = ["2016-12-31", "2017-01-01", "2017-01-02", "2017-01-03", "2017-01-04"]
    x = pd.DataFrame({"breadth": [2, 2, 2, 0, 2]}, index=days)
    w = pd.DataFrame(
        {
            "eligible": [True, False, True, True, True],
            "stress": [True, True, True, True, False],
        },
        index=days,
    )
    c = confirmations(x, w)
    assert c["aggregate"][1] == dict(
        groups=2, rows=3, stress=2, signals=2, hits=1, coverage=0.5, precision=0.5
    )
    assert c["years"]["2017"] == c["aggregate"]
    assert [r["day"] for r in c["cases"]] == days[2:][::-1]
