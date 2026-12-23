#!/usr/bin/env python3
"""Run the six local analysis tools in an isolated copy of the imported lab."""

import argparse
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
from marketlab.storage import Lab
from marketlab.research import create, execute
from marketlab.models import load_for_replay
from marketlab.contracts import utcnow

QUESTIONS = {
    "quality_audit": "核对来源、缺口与可得性。",
    "event_evidence": "核查四月跨市场冲击发生前后的真实观测和文本。",
    "feature_ablation": "在同一时间窗比较价格与文本的条件性增益。",
    "macro_lag_sensitivity": "检验匿名序列对 7、30、60 日可用滞后的敏感性。",
    "warning_sweep": "在验证区间比较提醒、事件命中和冷却规则。",
    "model_compare": "核查冻结模型的时间留出评价。",
}


def run(lab, model_id):
    ds = lab.dataset()["id"]
    if not model_id:
        ids = lab.rows(
            """SELECT id FROM models WHERE json_extract(card,'$.dataset_id')=?
                    AND json_extract(card,'$.train_end') < '2023-01-01'
                    AND coalesce(json_extract(card,'$.converged'),1)
                    ORDER BY rowid DESC LIMIT 1""",
            (ds,),
        )
        if not ids:
            raise ValueError("请先导入数据并训练截至 2022 年的模型")
        model_id = ids[0]["id"]
    card, _ = load_for_replay(lab, model_id)
    if card["dataset_id"] != ds:
        raise ValueError("所选模型与数据集不一致")
    out = {"created_at": utcnow(), "dataset": ds, "model": model_id, "items": []}
    for tool, hypothesis in QUESTIONS.items():
        spec = {
            "tool": tool,
            "hypothesis": hypothesis,
            "day": "2025-04-06",
            "model_ids": [model_id],
        }
        rid = create(lab, "acceptance-local", spec)
        lab.execute("UPDATE research SET status='approved' WHERE id=?", (rid,))
        record = execute(lab, rid, "acceptance-local")
        out["items"].append({"tool": tool, "result": record["result"]})
        print(tool, "completed", flush=True)
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-id")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    src = Lab()
    with tempfile.TemporaryDirectory() as tmp:
        # The workflow and analysis writes must not pollute a real research queue.
        with (
            src.db() as original,
            sqlite3.connect(str(Path(tmp) / "lab.sqlite")) as target,
        ):
            original.backup(target)
        lab = Lab(tmp)
        for name in ("lake", "models"):
            (lab.root / name).rmdir()
            (lab.root / name).symlink_to(src.root / name, target_is_directory=True)
        result = run(lab, args.model_id)
    path = args.output or src.root / "reports/research-checks.json"
    path.write_text(
        json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    )
    print("Saved", path)


if __name__ == "__main__":
    main()
