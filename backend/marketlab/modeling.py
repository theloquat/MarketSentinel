"""Frozen statistical models. HMM filtering uses only the prefix available at t."""

from __future__ import annotations
import numpy as np
from scipy.special import logsumexp
from sklearn.decomposition import PCA
from sklearn.mixture import GaussianMixture
from sklearn.preprocessing import StandardScaler
from .contracts import FEATURE_VERSION, POLICY, identity, canonical, utcnow
from .features import panel


def fit_candidate(
    lab,
    dataset_id,
    train_end="2022-12-31",
    method="hmm",
    components=3,
    reduction="pca95",
    since="2020-01-01",
):
    if (
        method not in ("gmm", "hmm")
        or components not in (2, 3, 4)
        or reduction not in ("none", "pca95", "grouped")
    ):
        raise ValueError("invalid model specification")
    frame, columns, metadata = panel(
        lab, dataset_id, until=train_end, since=since, evidence_rows=False
    )
    artifact, fit_status, dimensions = fit_matrix(
        frame[columns].to_numpy(float), columns, metadata, method, components, reduction
    )
    artifact["history_start"] = since
    model_id = identity(
        {"artifact": artifact, "dataset_id": dataset_id, "train_end": train_end}
    )[:24]
    path = lab.root / "models" / (model_id + ".json")
    path.write_text(canonical(artifact))
    card = {
        "history_start": since,
        "id": model_id,
        "dataset_id": dataset_id,
        "train_end": train_end,
        "train_start": frame.day.iloc[0],
        "train_rows": len(frame),
        "created_at": utcnow(),
        "features": metadata,
        "artifact_hash": identity(artifact),
        "path": str(path.relative_to(lab.root)),
        "method": method,
        "components": components,
        "reduction": reduction,
        "latent_dimensions": dimensions,
        "fit": fit_status,
        "limitations": [
            "历史可得性采用披露的重建假设，非PIT认证",
            "状态概率不是涨跌准确率",
            "HMM使用单向过滤，禁止测试区间后向平滑",
            "效果需独立时间留出比较",
        ],
        "converged": fit_status["converged"],
    }
    lab.execute("INSERT OR IGNORE INTO models VALUES(?,?)", (model_id, canonical(card)))
    return card


def factor_projection(metadata):
    """Orthonormal block averages. US indices share one vote per measure."""
    groups = {}
    for i, m in enumerate(metadata):
        name = "美国权益" if m["name"] in ("标普500", "纳斯达克100") else m["name"]
        groups.setdefault(name + ":" + m["measure"], []).append(i)
    weights = np.zeros((len(groups), len(metadata)))
    for row, members in zip(weights, groups.values()):
        row[members] = 1 / np.sqrt(len(members))
    return weights, list(groups)


def fit_matrix(x, columns, metadata, method, components, reduction):
    if len(x) < 100:
        raise ValueError("训练快照不足100个")
    scaler = StandardScaler().fit(x)
    z = scaler.transform(x)
    working = z
    projection = None
    if reduction == "pca95":
        pca = PCA(n_components=0.95, svd_solver="full").fit(z)
        working = pca.transform(z)
        projection = {
            "components": pca.components_.tolist(),
            "center": pca.mean_.tolist(),
            "variance": pca.explained_variance_ratio_.tolist(),
        }
    elif reduction == "grouped":
        factors, labels = factor_projection(metadata)
        working = z @ factors.T
        projection = {
            "components": factors.tolist(),
            "center": [0.0] * len(columns),
            "factors": labels,
        }
    if method == "hmm":
        from hmmlearn.hmm import GaussianHMM

        candidates = []
        for seed in (17, 29, 43, 59, 71) if reduction == "grouped" else (17,):
            candidate = GaussianHMM(
                n_components=components,
                covariance_type="diag",
                n_iter=200,
                tol=1e-4,
                random_state=seed,
                min_covar=1e-3,
            ).fit(working)
            history = candidate.monitor_.history
            converged = (
                len(history) >= 2
                and -1e-6 <= history[-1] - history[-2] < candidate.monitor_.tol
            )
            score = float(candidate.score(working))
            if np.isfinite(score):
                candidates.append((bool(converged), score, seed, candidate))
        if not candidates:
            raise ValueError("没有可用的收敛候选")
        _, _, seed, estimator = max(candidates)
        means = estimator.means_
        cov = estimator.covars_
        if cov.ndim == 3:
            cov = np.diagonal(cov, axis1=1, axis2=2)
        weights = estimator.startprob_
        trans = estimator.transmat_
        fit_status = {
            "converged": bool(
                len(estimator.monitor_.history) >= 2
                and -1e-6
                <= estimator.monitor_.history[-1] - estimator.monitor_.history[-2]
                < estimator.monitor_.tol
            ),
            "iterations": estimator.monitor_.iter,
            "initializations": len(candidates),
            "seed": seed,
            "train_log_likelihood": float(estimator.score(working)),
        }
    else:
        estimator = GaussianMixture(
            n_components=components,
            covariance_type="diag",
            n_init=5,
            random_state=17,
            reg_covar=1e-5,
        ).fit(working)
        means, cov, weights = (
            estimator.means_,
            estimator.covariances_,
            estimator.weights_,
        )
        trans = None
        fit_status = {
            "converged": bool(estimator.converged_),
            "iterations": int(estimator.n_iter_),
            "train_log_likelihood": float(estimator.score(working) * len(working)),
        }
    if not np.isfinite(cov).all() or np.any(cov <= 0):
        raise ValueError("invalid fitted covariance")
    axis = np.array(
        [
            (
                -1
                if any(n in m["name"] for n in ("标普", "沪深", "纳斯达克", "日经"))
                else 0
            )
            if m["measure"] == "momentum20"
            else (1 if m["unit"] == "fraction" else 0)
            for m in metadata
        ],
        float,
    )
    axis /= max(abs(axis).sum(), 1)
    original_means = (
        means @ np.array(projection["components"]) + projection["center"]
        if projection
        else means
    )
    rank = np.argsort(original_means @ axis)
    labels = {
        2: ["低压力", "高压力"],
        3: ["低压力", "中等压力", "高压力"],
        4: ["低压力", "中等压力", "偏高压力", "高压力"],
    }[components]
    artifact = {
        "method": method,
        "columns": columns,
        "mean": scaler.mean_.tolist(),
        "scale": scaler.scale_.tolist(),
        "projection": projection,
        "means": means.tolist(),
        "covariances": cov.tolist(),
        "weights": weights.tolist(),
        "transition": None if trans is None else trans.tolist(),
        "names": {str(int(k)): labels[i] for i, k in enumerate(rank)},
        "risk_axis": axis.tolist(),
        "feature_version": FEATURE_VERSION,
        "policy": POLICY,
        "inference": "causal-filter-v1",
    }
    return artifact, fit_status, working.shape[1]


def filtered_inference(artifact, values, previous=None):
    x = np.asarray(values, float)
    if x.shape != (len(artifact["columns"]),) or not np.isfinite(x).all():
        raise ValueError("invalid model input")
    z = (x - np.array(artifact["mean"])) / np.array(artifact["scale"])
    projection = artifact.get("projection")
    working = (
        (z - np.array(projection["center"])) @ np.array(projection["components"]).T
        if projection
        else z
    )
    mu, var = np.array(artifact["means"]), np.array(artifact["covariances"])
    emission = -0.5 * np.sum(
        np.log(2 * np.pi * var) + (working - mu) ** 2 / var, axis=1
    )
    if artifact.get("method") == "hmm":
        prior = (
            np.asarray(artifact["weights"])
            if previous is None
            else np.asarray(previous) @ np.asarray(artifact["transition"])
        )
        if (
            prior.shape != (len(mu),)
            or not np.isfinite(prior).all()
            or np.any(prior < 0)
            or not np.isclose(prior.sum(), 1)
        ):
            raise ValueError("invalid filtering state")
    else:
        prior = np.array(artifact["weights"])
    log_joint = np.log(np.maximum(prior, 1e-300)) + emission
    log_evidence = logsumexp(log_joint)
    posterior = np.exp(log_joint - log_evidence)
    k = int(posterior.argmax())
    score = float(z @ artifact["risk_axis"])
    result = {
        "state": artifact["names"][str(k)],
        "probability": float(posterior[k]),
        "probabilities": {
            artifact["names"][str(i)]: float(v) for i, v in enumerate(posterior)
        },
        "rule_baseline": "高压力"
        if score > 0.75
        else "低压力"
        if score < -0.75
        else "中等压力",
        "risk_score": score,
        "contributions": (z * np.array(artifact["risk_axis"])).tolist(),
        "log_evidence": float(log_evidence),
    }
    if artifact.get("method") == "hmm":
        result["filtering_state"] = posterior.tolist()
    return result


def score_frame(artifact, frame, columns):
    from .models import validate_features

    validate_features(artifact, columns)
    previous = None
    results = []
    # pandas attrs hold the evidence graph; never copy it once per row.
    values = frame[columns].to_numpy(float)
    for day, vector in zip(frame.day.tolist(), values):
        result = filtered_inference(artifact, vector, previous)
        previous = result.get("filtering_state")
        results.append({"day": day, **result})
    return results
