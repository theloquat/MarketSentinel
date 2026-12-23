"""Expanding calendar folds. Targets use market time, never arrival order."""

from __future__ import annotations
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from .contracts import identity, canonical
from .features import panel, CORE_NAMES
from .desk import indicators, GROUPS
from .modeling import fit_matrix, score_frame


def targets(prices, days):
    """Enter at the first *later* close, then observe ten additional closes."""
    q = prices.sort_values("observation_date").reset_index(drop=True)
    dates = q.observation_date.to_numpy()
    values = q.value.to_numpy()
    seen = set()
    rows = []
    for day, j in zip(days, dates.searchsorted(days, side="right")):
        if j in seen or j + 10 >= len(q):
            continue
        seen.add(j)
        hits = np.flatnonzero(values[j + 1 : j + 11] <= values[j] * 0.95)
        k = int(hits[0]) + j + 1 if len(hits) else None
        rows.append(
            dict(
                day=day,
                entry=dates[j],
                known=q.available_date.iat[j + 10],
                target=int(k is not None),
                cross=dates[k] if k is not None else None,
                lead=k - j if k is not None else None,
            )
        )
    return pd.DataFrame(
        rows, columns=["day", "entry", "known", "target", "cross", "lead"]
    )


def metrics(data, scores, threshold, cooldown=5, budget=None):
    """Collapse overlapping positives into episodes. Never credit a later warning twice."""
    alerts = []
    previous = None
    for i, (day, p) in enumerate(zip(pd.to_datetime(data.day), scores)):
        if budget and len(alerts) >= budget and i - alerts[-budget] < 100:
            continue
        if p >= threshold and (previous is None or (day - previous).days > cooldown):
            alerts.append(i)
            previous = day
    episodes = {}
    prev = None
    for i, row in enumerate(data.itertuples()):
        if not row.target:
            prev = None
        else:
            prev = prev or row.cross
            episodes.setdefault(prev, []).append(i)
    used = set()
    lead = []
    for ids in episodes.values():
        match = next((i for i in ids if i in alerts), None)
        if match is not None:
            used.add(match)
            lead.append(int(data.iloc[match].lead))
    n = len(data)
    false = sum(data.iloc[i].target == 0 for i in alerts)
    return dict(
        rows=n,
        alerts=len(alerts),
        hits=len(used),
        events=len(episodes),
        false=int(false),
        duplicates=len(alerts) - len(used) - int(false),
        recall=len(used) / len(episodes) if episodes else None,
        per100=100 * len(alerts) / n if n else None,
        median_lead=float(np.median(lead)) if lead else None,
    )


def features(lab, ds, frame, metadata):
    days = frame.day.to_numpy()
    out = pd.DataFrame(index=days)
    groups = {}
    for s in lab.series(ds):
        if s["name"] not in CORE_NAMES or s["status"] != "ready":
            continue
        f = indicators(pd.read_parquet(lab.root / s["path"]))
        g = GROUPS[CORE_NAMES.index(s["name"])]
        hits = f.shock.reindex(days, fill_value=False)
        groups[g] = groups.get(g, False) | hits
        aligned = f.reindex(days, method="ffill")
        if s["name"] in ("沪深300", "标普500"):
            for name in ("r2", "r5", "drawdown", "vol_ratio"):
                out[s["name"] + name] = aligned[name]
    out["breadth"] = pd.DataFrame(groups).sum(axis=1)
    out["equity_mom"] = (
        frame[
            [
                m["key"]
                for m in metadata
                if m["measure"] == "momentum20" and m["name"] in CORE_NAMES[:4]
            ]
        ]
        .mean(axis=1)
        .values
    )
    return out.replace([np.inf, -np.inf], np.nan)


def compare_forecasts(x, t, name):
    basic = [name + k for k in ("r2", "r5", "drawdown", "vol_ratio")]
    d = t.join(x, on="day").dropna(subset=list(x.columns)).reset_index(drop=True)
    forecasts = []
    for year in range(2017, 1 + int(d.day.max()[:4]) if len(d) else 2017):
        val = f"{year - 1}-01-01"
        test = f"{year}-01-01"
        train = d[d.known < val]
        valid = d[(d.day >= val) & (d.known < test)]
        hold = d[(d.day >= test) & (d.day < f"{year + 1}-01-01")]
        if (
            train.target.nunique() < 2
            or len(train) < 500
            or len(valid) < 100
            or hold.empty
        ):
            continue
        report = hold[["day", "target", "cross", "lead"]].copy()
        report["base"] = train.target.mean()
        for label, cols in [("price", basic), ("multi", list(x.columns))]:
            model = make_pipeline(
                StandardScaler(), LogisticRegression(C=0.1, max_iter=500)
            )
            model.fit(train[cols], train.target)
            prob = model.predict_proba(valid[cols])[:, 1]
            # Select a cutoff only from the preceding year, counting real notifications.
            threshold = 1.01
            for limit in np.unique(prob)[::-1]:
                if metrics(valid, prob, limit)["per100"] > 2:
                    break
                threshold = float(limit)
            report[label] = model.predict_proba(hold[cols])[:, 1]
            report[label + "_threshold"] = threshold
        forecasts.append(report)
    if not forecasts:
        return {}
    oos = pd.concat(forecasts, ignore_index=True)

    def report(g):
        results = {}
        for label in ("base", "price", "multi"):
            score = g[label].to_numpy()
            y = g.target.to_numpy()
            results[label] = {
                "rows": len(y),
                "brier": float(np.mean((score - y) ** 2)),
                "ap": float(average_precision_score(y, score)) if y.sum() else None,
            }
            if label != "base":
                results[label].update(
                    metrics(g, score - g[label + "_threshold"].to_numpy(), 0, budget=2)
                )
        return results

    years = oos.day.str[:4]
    # Overlapping labels preclude iid resampling. Remove one complete year at
    # a time to expose sensitivity to a single episode or market environment.
    omitted = {}
    for year in years.unique():
        remaining = oos.loc[years != year]
        if remaining.target.nunique() == 2:
            omitted[year] = float(
                average_precision_score(remaining.target, remaining.multi)
                - average_precision_score(remaining.target, remaining.price)
            )
    return {
        "aggregate": report(oos),
        "omit_year_ap_delta": omitted,
        "years": {y: report(g) for y, g in oos.groupby(years)},
    }


# Reserved for external validation. None of these markets is an HMM input.
WITNESSES = ("恒生指数", "英国富时100", "泛欧斯托克50")


def witnesses(lab, ds, days):
    """Compare only newly available two-close returns with their own history."""
    shock, vol = {}, {}
    for s in lab.series(ds):
        if s["name"] in WITNESSES and s["status"] == "ready":
            f = indicators(pd.read_parquet(lab.root / s["path"]))
            cutoff = f.r2.shift().rolling(1260, min_periods=252).quantile(0.05)
            shock[s["name"]] = (
                (f.r2 < cutoff).where(cutoff.notna() & f.r2.notna()).reindex(days)
            )
            vol[s["name"]] = f.vol20.reindex(days) * 100
    hits = pd.DataFrame(shock, index=days)
    risk = pd.DataFrame(vol, index=days)
    return pd.DataFrame(
        {
            "eligible": hits.count(axis=1) >= 2,
            "stress": hits.sum(axis=1) >= 2,
            "daily_vol": risk.median(axis=1).where(risk.count(axis=1) >= 2),
        },
        index=days,
    )


def confirmations(x, witness):
    """Same-snapshot agreement only. Do not call co-occurrence a prediction."""
    joined = witness.join(x["breadth"])
    joined = joined.loc[joined.eligible & (joined.index >= "2017-01-01")]

    def compare(g):
        result = []
        for n in (1, 2, 3):
            flagged = g.breadth >= n
            hits = int((flagged & g.stress).sum())
            count = int(flagged.sum())
            base = int(g.stress.sum())
            result.append(
                dict(
                    groups=n,
                    rows=len(g),
                    stress=base,
                    signals=count,
                    hits=hits,
                    precision=hits / count if count else None,
                    coverage=hits / base if base else None,
                )
            )
        return result

    cases = [
        {"day": day, "groups": int(row.breadth), "stress": bool(row.stress)}
        for day, row in joined[(joined.breadth >= 1) | joined.stress]
        .iloc[::-1]
        .iterrows()
    ]
    return {
        "assets": list(WITNESSES),
        "cases": cases,
        "aggregate": compare(joined),
        "years": {k: compare(g) for k, g in joined.groupby(joined.index.str[:4])},
    }


def walk_forward(lab, ds):
    frame, cols, meta = panel(lab, ds, since="2006-01-01", evidence_rows=False)
    x = features(lab, ds, frame, meta)
    witness = witnesses(lab, ds, frame.day.to_numpy())
    prediction = {}
    for s in lab.series(ds):
        if s["name"] in ("标普500", "沪深300"):
            t = targets(pd.read_parquet(lab.root / s["path"]), frame.day.to_numpy())
            prediction[s["name"]] = compare_forecasts(x, t, s["name"])
    folds = []
    for year in range(2017, 1 + int(frame.day.max()[:4]) if len(frame) else 2017):
        val = f"{year - 1}-01-01"
        test = f"{year}-01-01"
        prior = frame[frame.day < val]
        after = frame[(frame.day >= val) & (frame.day < f"{year + 1}-01-01")]
        if len(prior) < 500 or not (after.day >= test).any():
            continue
        for method, reduction, lookback in [
            ("gmm", "none", 0),
            ("hmm", "pca95", 0),
            ("hmm", "grouped", 0),
            ("hmm", "grouped", 5),
            ("hmm", "grouped", 10),
        ]:
            train = (
                prior.loc[prior.day >= f"{year - 1 - lookback}-01-01"]
                if lookback
                else prior
            )
            if len(train) < 500:
                continue
            a, fit, _ = fit_matrix(
                train[cols].to_numpy(), cols, meta, method, 3, reduction
            )
            rec = {
                "year": year,
                "method": method,
                "basis": reduction,
                "fit": fit,
                "train_start": train.day.iloc[0],
                "lookback": lookback,
                "train_end": train.day.iloc[-1],
                "model": identity(a)[:24],
            }
            if fit["converged"]:
                rows = [r for r in score_frame(a, after, cols) if r["day"] >= test]
                states = [r["state"] for r in rows]
                vol = witness.daily_vol.reindex([r["day"] for r in rows])
                rec["volatility"] = {}
                for level in ("低压力", "中等压力", "高压力"):
                    subset = vol[np.array(states) == level].dropna()
                    rec["volatility"][level] = {
                        "rows": len(subset),
                        "median": float(subset.median()) if len(subset) else None,
                    }
                rec.update(
                    rows=len(rows),
                    high=states.count("高压力"),
                    switches=sum(i != j for i, j in zip(states, states[1:])),
                )
            folds.append(rec)
    if not folds:
        raise ValueError("可用历史不足，至少需要两个完整历史区间")
    result = {
        "dataset_id": ds,
        "folds": folds,
        "prediction": prediction,
        "version": "market-clock-v4",
        "confirmation": confirmations(x, witness),
    }
    result["id"] = identity(result)[:24]
    lab.execute(
        "INSERT OR REPLACE INTO analyses VALUES(?,?,?)",
        (result["id"], "walk_forward", canonical(result)),
    )
    return {"id": result["id"], "folds": len(folds)}
