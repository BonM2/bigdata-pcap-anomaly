"""Train and evaluate the two PPNCKH classifiers on CICIDS2017.

The Big Data pipeline deliberately stops before machine learning.  This module is
the separate modelling layer used by the PPNCKH report.  It keeps quality flags
out of the model feature vector and uses them only in the selective-decision
policies (A/B/C).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import sklearn
from sklearn.base import clone
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    confusion_matrix,
    f1_score,
    log_loss,
    recall_score,
)
from sklearn.model_selection import StratifiedGroupKFold, train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


RANDOM_STATE = 42
QUALITY_RATE_INVALID = np.uint8(1)
QUALITY_WINDOW_MISSING = np.uint8(2)
QUALITY_RATE_MISMATCH = np.uint8(4)


@dataclass(frozen=True)
class Dataset:
    features: np.ndarray
    labels: np.ndarray
    groups: np.ndarray
    hard_fail: np.ndarray
    quality_bits: np.ndarray
    feature_names: tuple[str, ...]
    file_rows: dict[str, int]


@dataclass(frozen=True)
class SelectedPolicy:
    target_coverage: float
    threshold: float
    quality_policy: str
    validation_coverage: float
    validation_selective_risk: float


def load_feature_contract(path: Path) -> list[dict]:
    contract = json.loads(path.read_text(encoding="utf-8"))
    return sorted(
        [field for field in contract["fields"] if field["in_cleaned_core"]],
        key=lambda field: field["source_index"],
    )


def _binary_label(values: pd.Series) -> np.ndarray:
    normalized = values.astype("string").fillna("").str.strip().str.upper()
    return normalized.ne("BENIGN").to_numpy(dtype=np.uint8)


def _quality_and_hard_fail(
    frame: pd.DataFrame, feature_names: list[str]
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Convert a raw chunk and return numeric X, hard-fail mask and quality bits."""
    numeric = frame[feature_names].apply(pd.to_numeric, errors="coerce")
    x = numeric.to_numpy(dtype=np.float64, na_value=np.nan)
    x[~np.isfinite(x)] = np.nan
    name_to_index = {name: index for index, name in enumerate(feature_names)}
    n_rows = len(frame)
    hard = np.zeros(n_rows, dtype=bool)
    bits = np.zeros(n_rows, dtype=np.uint8)

    rate_names = ("flow_bytes_s", "flow_packets_s")
    window_names = ("init_win_bytes_forward", "init_win_bytes_backward")

    for name in feature_names:
        index = name_to_index[name]
        values = x[:, index]
        missing = np.isnan(values)
        if name in rate_names:
            invalid = missing | (values < 0)
            bits[invalid] |= QUALITY_RATE_INVALID
            values[invalid] = np.nan
            continue
        if name in window_names:
            sentinel = values == -1
            invalid_negative = (values < 0) & ~sentinel
            bits[sentinel] |= QUALITY_WINDOW_MISSING
            values[sentinel] = np.nan
            hard |= missing | invalid_negative
            continue

        hard |= missing | (values < 0)

        if name == "destination_port":
            hard |= values > 65535
        if name in {
            "fin_flag_count",
            "syn_flag_count",
            "rst_flag_count",
            "psh_flag_count",
            "ack_flag_count",
        }:
            hard |= ~np.isin(values, (0, 1))

    # A 5% relative tolerance is fixed before model fitting.  These flags never
    # enter X; they only affect policy C.
    duration = x[:, name_to_index["flow_duration"]]
    seconds = duration / 1_000_000.0
    positive_duration = seconds > 0
    total_packets = (
        x[:, name_to_index["total_fwd_packets"]]
        + x[:, name_to_index["total_backward_packets"]]
    )
    total_bytes = (
        x[:, name_to_index["total_length_of_fwd_packets"]]
        + x[:, name_to_index["total_length_of_bwd_packets"]]
    )
    for observed_name, numerator in (
        ("flow_packets_s", total_packets),
        ("flow_bytes_s", total_bytes),
    ):
        observed = x[:, name_to_index[observed_name]]
        comparable = positive_duration & np.isfinite(observed)
        expected = np.full(n_rows, np.nan, dtype=np.float64)
        np.divide(numerator, seconds, out=expected, where=positive_duration)
        difference = np.abs(observed - expected)
        tolerance = np.maximum(1e-6, 0.05 * np.abs(expected))
        mismatch = comparable & (difference > tolerance)
        bits[mismatch] |= QUALITY_RATE_MISMATCH

    return x.astype(np.float32), hard, bits


def load_dataset(
    input_dir: Path,
    contract_path: Path,
    expected_files: int,
    expected_records: int,
    chunk_size: int,
    block_size: int,
) -> Dataset:
    paths = sorted(input_dir.glob("*.csv"))
    if len(paths) != expected_files:
        raise ValueError(f"Expected {expected_files} CSV files, found {len(paths)}")

    fields = load_feature_contract(contract_path)
    feature_fields = [field for field in fields if field["name"] != "label"]
    label_field = next(field for field in fields if field["name"] == "label")
    indices = [field["source_index"] for field in feature_fields] + [label_field["source_index"]]
    feature_names = [field["name"] for field in feature_fields]
    source_names = [field["source_header_exact"] for field in feature_fields] + [
        label_field["source_header_exact"]
    ]

    features = np.empty((expected_records, len(feature_names)), dtype=np.float32)
    labels = np.empty(expected_records, dtype=np.uint8)
    groups = np.empty(expected_records, dtype=np.int32)
    hard_fail = np.empty(expected_records, dtype=bool)
    quality_bits = np.empty(expected_records, dtype=np.uint8)

    cursor = 0
    group_offset = 0
    file_rows: dict[str, int] = {}
    for path in paths:
        file_row = 0
        reader = pd.read_csv(
            path,
            usecols=indices,
            dtype=str,
            keep_default_na=False,
            chunksize=chunk_size,
            low_memory=False,
        )
        for chunk in reader:
            if list(chunk.columns) != source_names:
                raise ValueError(f"Unexpected selected header in {path.name}")
            chunk.columns = feature_names + ["label"]
            x_chunk, hard_chunk, bits_chunk = _quality_and_hard_fail(chunk, feature_names)
            size = len(chunk)
            end = cursor + size
            if end > expected_records:
                raise ValueError("Input contains more records than expected")
            features[cursor:end] = x_chunk
            labels[cursor:end] = _binary_label(chunk["label"])
            hard_fail[cursor:end] = hard_chunk
            quality_bits[cursor:end] = bits_chunk
            local_rows = np.arange(file_row, file_row + size, dtype=np.int64)
            groups[cursor:end] = group_offset + (local_rows // block_size).astype(np.int32)
            cursor = end
            file_row += size
        file_rows[path.name] = file_row
        group_offset += math.ceil(file_row / block_size)

    if cursor != expected_records:
        raise ValueError(f"Expected {expected_records} records, loaded {cursor}")
    if np.any(labels > 1):
        raise ValueError("Binary label conversion failed")
    return Dataset(
        features=features,
        labels=labels,
        groups=groups,
        hard_fail=hard_fail,
        quality_bits=quality_bits,
        feature_names=tuple(feature_names),
        file_rows=file_rows,
    )


def grouped_split(labels: np.ndarray, groups: np.ndarray) -> dict[str, np.ndarray]:
    """Return about 71/14/14 using contiguous source-file blocks as groups."""
    dummy = np.zeros((len(labels), 1), dtype=np.uint8)
    outer = StratifiedGroupKFold(n_splits=7, shuffle=True, random_state=RANDOM_STATE)
    remain, test = next(outer.split(dummy, labels, groups))
    inner = StratifiedGroupKFold(n_splits=6, shuffle=True, random_state=RANDOM_STATE + 1)
    inner_train, inner_validation = next(
        inner.split(dummy[remain], labels[remain], groups[remain])
    )
    train = remain[inner_train]
    validation = remain[inner_validation]
    return {"train": train, "validation": validation, "test": test}


def stratified_row_split(labels: np.ndarray) -> dict[str, np.ndarray]:
    """70/15/15 row split used only as a leakage-sensitive robustness check."""
    all_indices = np.arange(len(labels), dtype=np.int64)
    train, remainder = train_test_split(
        all_indices,
        test_size=0.30,
        stratify=labels,
        random_state=RANDOM_STATE,
    )
    validation, test = train_test_split(
        remainder,
        test_size=0.50,
        stratify=labels[remainder],
        random_state=RANDOM_STATE + 1,
    )
    return {
        "train": np.sort(train),
        "validation": np.sort(validation),
        "test": np.sort(test),
    }


def quality_review(bits: np.ndarray, policy: str) -> np.ndarray:
    if policy == "none":
        return np.zeros(len(bits), dtype=bool)
    rate_or_mismatch = (bits & (QUALITY_RATE_INVALID | QUALITY_RATE_MISMATCH)) != 0
    if policy == "rate_only":
        return rate_or_mismatch
    if policy == "multi_soft":
        categories = (
            ((bits & QUALITY_RATE_INVALID) != 0).astype(np.uint8)
            + ((bits & QUALITY_WINDOW_MISSING) != 0).astype(np.uint8)
            + ((bits & QUALITY_RATE_MISMATCH) != 0).astype(np.uint8)
        )
        return categories >= 2
    if policy == "all_soft":
        return bits != 0
    raise ValueError(f"Unknown quality policy: {policy}")


def confidence_threshold(
    confidence: np.ndarray,
    eligible: np.ndarray,
    target_coverage: float,
) -> float | None:
    n_total = len(confidence)
    required = int(round(target_coverage * n_total))
    values = confidence[eligible & np.isfinite(confidence)]
    if required <= 0:
        return 1.0
    if len(values) < required:
        return None
    # Partition avoids sorting millions of values.  nextafter includes ties at
    # the boundary and makes the policy deterministic.
    position = len(values) - required
    threshold = float(np.partition(values, position)[position])
    return float(np.nextafter(threshold, -np.inf))


def expected_calibration_error(y_true: np.ndarray, probability: np.ndarray, bins: int = 10) -> float:
    if len(y_true) == 0:
        return float("nan")
    edges = np.linspace(0.0, 1.0, bins + 1)
    ids = np.minimum(np.digitize(probability, edges[1:-1], right=True), bins - 1)
    result = 0.0
    for index in range(bins):
        mask = ids == index
        if np.any(mask):
            result += float(mask.mean()) * abs(float(probability[mask].mean()) - float(y_true[mask].mean()))
    return result


def evaluate_policy(
    labels: np.ndarray,
    probability: np.ndarray,
    hard_fail: np.ndarray,
    quality_bits: np.ndarray,
    threshold: float,
    quality_policy: str,
) -> dict[str, float | int | str]:
    confidence = np.maximum(probability, 1.0 - probability)
    accepted = (
        ~hard_fail
        & np.isfinite(probability)
        & (confidence >= threshold)
        & ~quality_review(quality_bits, quality_policy)
    )
    prediction = (probability >= 0.5).astype(np.uint8)
    n = len(labels)
    accepted_count = int(accepted.sum())
    review_count = n - accepted_count
    if accepted_count == 0:
        raise ValueError("Policy accepts no test records")
    y = labels[accepted]
    pred = prediction[accepted]
    prob = probability[accepted]
    tn, fp, fn, tp = confusion_matrix(y, pred, labels=[0, 1]).ravel()
    errors = int((y != pred).sum())
    return {
        "records": n,
        "accepted": accepted_count,
        "review": review_count,
        "coverage": accepted_count / n,
        "rejection_rate": review_count / n,
        "selective_risk": errors / accepted_count,
        "macro_f1": f1_score(y, pred, average="macro", zero_division=0),
        "recall_anomalous": recall_score(y, pred, pos_label=1, zero_division=0),
        "false_alarm_rate": fp / (fp + tn) if fp + tn else float("nan"),
        "brier_score": float(np.mean((prob - y) ** 2)),
        "ece_10": expected_calibration_error(y, prob),
        "log_loss": log_loss(y, prob, labels=[0, 1]),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn),
        "tp": int(tp),
        "threshold": threshold,
        "quality_policy": quality_policy,
    }


def choose_b_policy(
    labels: np.ndarray,
    probability: np.ndarray,
    hard_fail: np.ndarray,
    quality_bits: np.ndarray,
    target: float,
) -> SelectedPolicy:
    confidence = np.maximum(probability, 1.0 - probability)
    threshold = confidence_threshold(confidence, ~hard_fail, target)
    if threshold is None:
        raise ValueError(f"Cannot reach target coverage {target:.0%}")
    metrics = evaluate_policy(labels, probability, hard_fail, quality_bits, threshold, "none")
    return SelectedPolicy(target, threshold, "none", metrics["coverage"], metrics["selective_risk"])


def choose_c_policy(
    labels: np.ndarray,
    probability: np.ndarray,
    hard_fail: np.ndarray,
    quality_bits: np.ndarray,
    target: float,
) -> SelectedPolicy:
    confidence = np.maximum(probability, 1.0 - probability)
    candidates: list[SelectedPolicy] = []
    for policy in ("rate_only", "multi_soft", "all_soft"):
        eligible = ~hard_fail & ~quality_review(quality_bits, policy)
        threshold = confidence_threshold(confidence, eligible, target)
        if threshold is None:
            continue
        metrics = evaluate_policy(labels, probability, hard_fail, quality_bits, threshold, policy)
        candidates.append(
            SelectedPolicy(
                target,
                threshold,
                policy,
                float(metrics["coverage"]),
                float(metrics["selective_risk"]),
            )
        )
    if not candidates:
        raise ValueError(f"No quality policy can reach target coverage {target:.0%}")
    return min(
        candidates,
        key=lambda item: (
            item.validation_selective_risk,
            abs(item.validation_coverage - target),
            item.quality_policy,
        ),
    )


def build_models(rf_trees: int, rf_max_depth: int | None) -> dict[str, Pipeline]:
    common_imputer = SimpleImputer(strategy="median", add_indicator=True)
    rf = Pipeline(
        [
            ("imputer", clone(common_imputer)),
            (
                "classifier",
                RandomForestClassifier(
                    n_estimators=rf_trees,
                    max_depth=rf_max_depth,
                    min_samples_leaf=2,
                    max_features="sqrt",
                    class_weight="balanced_subsample",
                    n_jobs=-1,
                    random_state=RANDOM_STATE,
                ),
            ),
        ]
    )
    lr = Pipeline(
        [
            ("imputer", clone(common_imputer)),
            ("scaler", StandardScaler()),
            (
                "classifier",
                LogisticRegression(
                    C=1.0,
                    class_weight="balanced",
                    max_iter=500,
                    solver="lbfgs",
                    random_state=RANDOM_STATE,
                ),
            ),
        ]
    )
    return {"RF": rf, "LR": lr}


def _split_summary(dataset: Dataset, splits: dict[str, np.ndarray]) -> dict[str, dict[str, int | float]]:
    output: dict[str, dict[str, int | float]] = {}
    for name, indices in splits.items():
        y = dataset.labels[indices]
        hard = dataset.hard_fail[indices]
        output[name] = {
            "records": len(indices),
            "normal": int((y == 0).sum()),
            "anomalous": int((y == 1).sum()),
            "anomalous_rate": float(y.mean()),
            "hard_fail": int(hard.sum()),
            "groups": int(np.unique(dataset.groups[indices]).size),
        }
    return output


def _write_csv(path: Path, rows: Iterable[dict]) -> None:
    rows = list(rows)
    with path.open("w", newline="", encoding="utf-8-sig") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def render_chart(path: Path, rows: list[dict]) -> None:
    selected = [row for row in rows if row["configuration"].endswith(("B", "C"))]
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.5), constrained_layout=True)
    colors = {"RF-B": "#2f80ed", "RF-C": "#27ae60", "LR-B": "#f2994a", "LR-C": "#9b51e0"}
    for config in colors:
        points = sorted(
            [row for row in selected if row["configuration"] == config],
            key=lambda row: row["coverage"],
        )
        axes[0].plot(
            [row["coverage"] for row in points],
            [row["selective_risk"] for row in points],
            marker="o",
            label=config,
            color=colors[config],
        )
        axes[1].plot(
            [row["coverage"] for row in points],
            [row["macro_f1"] for row in points],
            marker="o",
            label=config,
            color=colors[config],
        )
    axes[0].set_title("Coverage – Selective Risk (test)")
    axes[0].set_xlabel("Coverage")
    axes[0].set_ylabel("Selective Risk")
    axes[1].set_title("Coverage – Macro-F1 (test)")
    axes[1].set_xlabel("Coverage")
    axes[1].set_ylabel("Macro-F1 trên luồng được chấp nhận")
    for axis in axes:
        axis.grid(alpha=0.25)
        axis.legend()
    fig.suptitle("PPNCKH: Random Forest và Logistic Regression")
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data/raw/cicids2017"))
    parser.add_argument("--contract", type=Path, default=Path("data/schemas/raw_flow_schema.json"))
    parser.add_argument(
        "--output-dir", type=Path,
        default=Path("docs/evidence/local") / ("ppnckh-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")),
        help="New writable artifact directory; existing directories are never overwritten. In Docker, use /tmp/<run-id>.",
    )
    parser.add_argument("--expected-files", type=int, default=8)
    parser.add_argument("--expected-records", type=int, default=2_830_743)
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--block-size", type=int, default=25_000)
    parser.add_argument("--rf-trees", type=int, default=100)
    parser.add_argument("--rf-max-depth", type=int, default=20)
    parser.add_argument("--targets", type=float, nargs="+", default=(0.80, 0.90, 0.95))
    parser.add_argument(
        "--split-method",
        choices=("grouped", "row"),
        default="grouped",
        help="Use grouped for the primary result; row is only a sensitivity analysis.",
    )
    args = parser.parse_args()

    # Fail before reading data or training if the destination already exists
    # or its parent mount is read-only. Every run keeps its own evidence.
    args.output_dir.mkdir(parents=True, exist_ok=False)
    started = time.perf_counter()
    dataset = load_dataset(
        args.input_dir,
        args.contract,
        args.expected_files,
        args.expected_records,
        args.chunk_size,
        args.block_size,
    )
    splits = (
        grouped_split(dataset.labels, dataset.groups)
        if args.split_method == "grouped"
        else stratified_row_split(dataset.labels)
    )
    split_summary = _split_summary(dataset, splits)

    rows: list[dict] = []
    model_details: dict[str, dict] = {}
    for model_name, model in build_models(args.rf_trees, args.rf_max_depth).items():
        model_started = time.perf_counter()
        train = splits["train"]
        train_valid = train[~dataset.hard_fail[train]]
        model.fit(dataset.features[train_valid], dataset.labels[train_valid])
        fit_seconds = time.perf_counter() - model_started

        probabilities: dict[str, np.ndarray] = {}
        for split_name in ("validation", "test"):
            indices = splits[split_name]
            probability = np.full(len(indices), np.nan, dtype=np.float64)
            valid_local = ~dataset.hard_fail[indices]
            probability[valid_local] = model.predict_proba(dataset.features[indices[valid_local]])[:, 1]
            probabilities[split_name] = probability

        test_indices = splits["test"]
        validation_indices = splits["validation"]
        a_metrics = evaluate_policy(
            dataset.labels[test_indices],
            probabilities["test"],
            dataset.hard_fail[test_indices],
            dataset.quality_bits[test_indices],
            0.5,
            "none",
        )
        rows.append(
            {
                "model": model_name,
                "configuration": f"{model_name}-A",
                "target_coverage": 1.0,
                "validation_coverage": "",
                "validation_selective_risk": "",
                **a_metrics,
            }
        )

        selected_policies: list[dict] = []
        for target in args.targets:
            b = choose_b_policy(
                dataset.labels[validation_indices],
                probabilities["validation"],
                dataset.hard_fail[validation_indices],
                dataset.quality_bits[validation_indices],
                target,
            )
            c = choose_c_policy(
                dataset.labels[validation_indices],
                probabilities["validation"],
                dataset.hard_fail[validation_indices],
                dataset.quality_bits[validation_indices],
                target,
            )
            selected_policies.extend([asdict(b), asdict(c)])
            for suffix, policy in (("B", b), ("C", c)):
                metrics = evaluate_policy(
                    dataset.labels[test_indices],
                    probabilities["test"],
                    dataset.hard_fail[test_indices],
                    dataset.quality_bits[test_indices],
                    policy.threshold,
                    policy.quality_policy,
                )
                rows.append(
                    {
                        "model": model_name,
                        "configuration": f"{model_name}-{suffix}",
                        "target_coverage": target,
                        "validation_coverage": policy.validation_coverage,
                        "validation_selective_risk": policy.validation_selective_risk,
                        **metrics,
                    }
                )
        model_details[model_name] = {
            "fit_seconds": fit_seconds,
            "estimator": repr(model),
            "selected_policies_in_order_B_then_C_by_target": selected_policies,
        }

    csv_path = args.output_dir / "test_metrics.csv"
    json_path = args.output_dir / "evaluation.json"
    chart_path = args.output_dir / "coverage_risk.png"
    _write_csv(csv_path, rows)
    render_chart(chart_path, rows)
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "PPNCKH binary anomaly-detection evaluation",
        "models": ["Random Forest", "Logistic Regression"],
        "dataset": {
            "name": "CICIDS2017",
            "input_dir": args.input_dir.as_posix(),
            "records": len(dataset.labels),
            "features": list(dataset.feature_names),
            "feature_count": len(dataset.feature_names),
            "normal": int((dataset.labels == 0).sum()),
            "anomalous": int((dataset.labels == 1).sum()),
            "hard_fail": int(dataset.hard_fail.sum()),
            "quality_bit_counts": {
                "rate_invalid": int(((dataset.quality_bits & QUALITY_RATE_INVALID) != 0).sum()),
                "window_missing": int(((dataset.quality_bits & QUALITY_WINDOW_MISSING) != 0).sum()),
                "rate_mismatch": int(((dataset.quality_bits & QUALITY_RATE_MISMATCH) != 0).sum()),
            },
            "file_rows": dataset.file_rows,
        },
        "split": {
            "method": (
                "StratifiedGroupKFold over source-file contiguous blocks"
                if args.split_method == "grouped"
                else "Stratified random row split (sensitivity analysis only)"
            ),
            "block_size": args.block_size,
            "summary": split_summary,
        },
        "protocol": {
            "random_state": RANDOM_STATE,
            "quality_flags_in_model_features": False,
            "imputation_fit_on_train_only": True,
            "scaling_for_logistic_regression_fit_on_train_only": True,
            "threshold_and_quality_policy_selected_on": "validation",
            "final_metrics_reported_on": "held-out test",
            "coverage_targets": args.targets,
        },
        "model_details": model_details,
        "test_results": rows,
        "runtime": {
            "total_seconds": time.perf_counter() - started,
            "python": platform.python_version(),
            "platform": platform.platform(),
            "pandas": pd.__version__,
            "numpy": np.__version__,
            "scikit_learn": sklearn.__version__,
        },
        "artifacts": {
            "metrics_csv": csv_path.as_posix(),
            "chart": chart_path.as_posix(),
        },
    }
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"json": str(json_path), "csv": str(csv_path), "chart": str(chart_path), "runtime": report["runtime"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
