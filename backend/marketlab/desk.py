"""As-of market monitor. Cached data are tied to an immutable dataset/model pair."""

from __future__ import annotations
import json
import math
import threading
from datetime import date, timedelta
from functools import lru_cache

import numpy as np
import pandas as pd
from fastapi import HTTPException, Query

from .features import CORE_NAMES, panel, per_series
from .models import load_for_replay
from .modeling import filtered_inference, score_frame

GROUPS = (
    "美国权益",
    "中国权益",
    "美国权益",
    "日本权益",
    "贵金属",
    "能源",
    "美元",
    "利率",
)
HORIZONS = (1, 2, 5, 20, 60)


def number(value):
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def indicators(raw):
    """Compute on each market's actual observations, before joining calendars."""
    f = per_series(raw)
    is_rate = f.quote_kind.iloc[0] == "yield"
    v = f.value
    for h in HORIZONS:
        change = (v - v.shift(h)) * 100 if is_rate else (v / v.shift(h) - 1) * 100
        f[f"r{h}"] = change.where(f.change1.rolling(h).count() == h)
    f["vol_ratio"] = f.change1.rolling(5).std(ddof=0) / f.vol20.replace(0, np.nan)
    if not is_rate:
        f["drawdown"] = (v / v.rolling(60).max() - 1) * 100
    else:
        f["drawdown"] = np.nan
    # The current return is ranked against ONLY preceding observations. Equal
    # prices count against declaring an extreme (notably for flat series).
    r = f.r2.abs() if is_rate else f.r2
    history = r.shift().rolling(1260, min_periods=252)
    f["tail"] = history.quantile(0.99 if is_rate else 0.01)
    f["shock"] = (r > f["tail"]) if is_rate else (r < f["tail"])
    return f.set_index("available_date").sort_index()


def events(days, groups, minimum=2, window=3):
    """Assemble first observation, independent confirmation and expiry."""
    seen, level = {}, 0
    out = []
    for i, (day, hits) in enumerate(zip(days, groups)):
        seen = {g: t for g, t in seen.items() if i - t < window}
        for g in hits:
            seen[g] = i
        new = 2 if len(seen) >= minimum else int(bool(seen))
        if new != level:
            out.append(
                {
                    "day": day,
                    "action": (
                        "解除",
                        "局部冲击" if not level else "降级",
                        "跨市场确认",
                    )[new],
                    "groups": sorted(seen),
                }
            )
        level = new
    return out


def explanation(a, values, previous):
    full = filtered_inference(a, values, previous)
    names = a["names"]
    winner = full["state"]
    other = max(
        (k for k in full["probabilities"] if k != winner), key=full["probabilities"].get
    )
    prior = (
        np.array(a["weights"])
        if previous is None
        else np.array(previous) @ a["transition"]
    )
    ix = {n: int(i) for i, n in names.items()}

    def odds(x, y):
        return float(np.log(max(x, 1e-300)) - np.log(max(y, 1e-300)))

    prior_odds = odds(prior[ix[winner]], prior[ix[other]])
    posterior = odds(full["probability"], full["probabilities"][other])
    impacts = []
    for group in dict.fromkeys(GROUPS):
        neutral = values.copy()
        for i, g in enumerate(GROUPS):
            if group == g:
                neutral[2 * i : 2 * i + 2] = a["mean"][2 * i : 2 * i + 2]
        reduced = filtered_inference(a, neutral, previous)
        impacts.append(
            {
                "group": group,
                "delta": 100 * (full["probability"] - reduced["probabilities"][winner]),
            }
        )
    return {
        "other": other,
        "prior": prior_odds,
        "observations": posterior - prior_odds,
        "impact": sorted(impacts, key=lambda x: -abs(x["delta"])),
    }


class Monitor:
    def __init__(self, lab, card, artifact):
        self.card = card
        self.a = artifact
        ds = card["dataset_id"]
        f, cols, _ = panel(
            lab,
            ds,
            since=artifact.get("history_start", "2020-01-01"),
            evidence_rows=False,
        )
        self.values = f[cols].to_numpy(float)
        self.rows = score_frame(artifact, f, cols)
        self.days = f.day.tolist()
        self.series = []
        self.snapshots = []
        self.groups = [set() for _ in self.days]
        items = {s["name"]: s for s in lab.series(ds) if s["status"] == "ready"}
        for name, group in zip(CORE_NAMES, GROUPS):
            s = items[name]
            raw = pd.read_parquet(lab.root / s["path"])
            features = indicators(raw)
            indices = features.index.searchsorted(self.days, side="right") - 1
            for i, j in enumerate(indices):
                if (
                    j >= 0
                    and features.index[j] == self.days[i]
                    and features.shock.iat[j]
                ):
                    self.groups[i].add(group)
            self.series.append((s, group, features, indices))
        _, _, benchmark, indices = self.series[0]
        for i, r in enumerate(self.rows):
            self.snapshots.append(
                [
                    r["day"],
                    round(r["probabilities"]["高压力"], 6),
                    r["state"],
                    len(self.groups[i]),
                    float(benchmark.value.iat[indices[i]]),
                ]
            )
        self.macro = {}
        for name in (
            "中国1年国债收益率",
            "中国10年国债收益率",
            "COMEX铜期货",
            "中证500",
            "美元兑离岸人民币",
        ):
            if name in items:
                self.macro[name] = indicators(
                    pd.read_parquet(lab.root / items[name]["path"])
                )

    def snapshot(self, day, minimum, window):
        import bisect

        i = bisect.bisect_right(self.days, day) - 1 if day else len(self.days) - 1
        if i < 0:
            raise HTTPException(404, "此日期之前没有有效快照")
        day = self.days[i]
        row = self.rows[i]
        quotes = []
        for s, g, f, indices in self.series:
            j = indices[i]
            x = f.iloc[j]
            fresh = f.index[j] == day
            quotes.append(
                {
                    "name": s["name"],
                    "group": g,
                    "series": s["id"],
                    "unit": "bp" if s["quote_kind"] == "yield" else "%",
                    "value": float(x.value),
                    "observed": x.observation_date,
                    "available": f.index[j],
                    "fresh": fresh,
                    "shock": bool(x.shock) and fresh,
                    "source": s["source_file"],
                    "line": int(x.source_row),
                    "trace": x.event_id,
                    "tail": number(x["tail"]),
                    "volRatio": number(x.vol_ratio),
                    "drawdown": number(x.drawdown),
                    "changes": [number(x[f"r{h}"]) for h in HORIZONS],
                    "history": f.value.iloc[max(0, j - 49) : j + 1].tolist(),
                }
            )
        context = {}
        for name, f in self.macro.items():
            j = f.index.searchsorted(day, side="right") - 1
            if (
                j >= 0
                and (date.fromisoformat(day) - date.fromisoformat(f.index[j])).days <= 7
            ):
                context[name] = {
                    "value": number(f.value.iat[j]),
                    "change": number(f.r5.iat[j]),
                    "observed": f.observation_date.iat[j],
                }
        short, long = (context.get(f"中国{y}年国债收益率") for y in (1, 10))
        slope = (
            100 * (long["value"] - short["value"])
            if short and long and short["observed"] == long["observed"]
            else None
        )
        prior = self.rows[i - 1].get("filtering_state") if i else None
        since = i
        while since > 0 and self.rows[since - 1]["state"] == row["state"]:
            since -= 1
        history = events(self.days[: i + 1], self.groups[: i + 1], minimum, window)
        return {
            "day": day,
            "first": self.days[0],
            "last": self.days[-1],
            "next": self.days[i + 1] if i + 1 < len(self.days) else None,
            "state": row["state"],
            "probabilities": row["probabilities"],
            "duration": i - since + 1,
            "since": self.days[since],
            "model": self.card["id"],
            "trainEnd": self.card["train_end"],
            "dataset": self.card["dataset_id"],
            "rules": {"minimum": minimum, "window": window},
            "events": history[-30:][::-1],
            "quotes": quotes,
            "context": context,
            "slope": slope,
            "explain": explanation(self.a, self.values[i], prior),
            "history": self.snapshots[max(0, i - 259) : i + 1],
        }


def macro_events(lab, ds, day):
    """Calendar timestamps lack zone/vintage metadata. This view is retrospective only."""
    start = (date.fromisoformat(day) - timedelta(days=6)).isoformat()
    records = lab.rows(
        """SELECT id, day,title,raw_json,source_row FROM documents
       WHERE dataset_id=? AND kind='calendar' AND day BETWEEN ? AND ?
       ORDER BY day DESC,source_row DESC""",
        (ds, start, day),
    )
    data = []
    for row in records:
        x = json.loads(row.pop("raw_json"))
        a, b = x.get("IndicatorFact"), x.get("IndicatorForecast")
        gap = number(a) - number(b) if None not in (number(a), number(b)) else None
        data.append(
            {
                **row,
                "time": x.get("OccurTime"),
                "actual": a,
                "forecast": b,
                "prior": x.get("IndicatorFormer"),
                "gap": gap,
            }
        )
    return {"items": data, "start": start, "end": day, "verified": False}


def install(app, lab, task):
    lock = threading.Lock()

    @lru_cache(maxsize=2)
    def monitor(model_id):
        return Monitor(lab, *load_for_replay(lab, model_id))

    @app.get("/api/lab/market/{model_id}")
    def market(
        model_id: str,
        day: date | None = None,
        minimum: int = Query(2, ge=2, le=7),
        window: int = Query(3, ge=1, le=10),
    ):
        with lock:
            m = monitor(model_id)
        return m.snapshot(day.isoformat() if day else None, minimum, window)

    @app.get("/api/lab/calendar/{dataset_id}")
    def calendar(dataset_id: str, day: date):
        return macro_events(lab, dataset_id, day.isoformat())

    @app.post("/api/lab/validation", status_code=202)
    def validation():
        from .validation import walk_forward

        ds = lab.dataset()["id"]
        return task("walk_forward", lambda: walk_forward(lab, ds))

    @app.get("/api/lab/validation/{dataset_id}")
    def validated(dataset_id: str):
        rows = lab.rows(
            "SELECT payload FROM analyses WHERE kind='walk_forward' AND json_extract(payload,'$.dataset_id')=? ORDER BY rowid DESC LIMIT 1",
            (dataset_id,),
        )
        return json.loads(rows[0]["payload"]) if rows else {}
