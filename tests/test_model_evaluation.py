import csv
import io
import json
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np
import pandas as pd

from experiments.evaluate_ppnckh_models import (
    Dataset,
    QUALITY_RATE_INVALID,
    QUALITY_RATE_MISMATCH,
    QUALITY_WINDOW_MISSING,
    _quality_and_hard_fail,
    confidence_threshold,
    evaluate_policy,
    main as evaluate_main,
    quality_review,
    stratified_row_split,
)


FEATURES = [
    "destination_port",
    "flow_duration",
    "total_fwd_packets",
    "total_backward_packets",
    "total_length_of_fwd_packets",
    "total_length_of_bwd_packets",
    "flow_bytes_s",
    "flow_packets_s",
    "flow_iat_mean",
    "flow_iat_std",
    "fin_flag_count",
    "syn_flag_count",
    "rst_flag_count",
    "psh_flag_count",
    "ack_flag_count",
    "packet_length_mean",
    "packet_length_std",
    "min_packet_length",
    "max_packet_length",
    "init_win_bytes_forward",
    "init_win_bytes_backward",
]


def row(**updates):
    values = {
        "destination_port": "80",
        "flow_duration": "1000000",
        "total_fwd_packets": "4",
        "total_backward_packets": "6",
        "total_length_of_fwd_packets": "400",
        "total_length_of_bwd_packets": "600",
        "flow_bytes_s": "1000",
        "flow_packets_s": "10",
        "flow_iat_mean": "100",
        "flow_iat_std": "20",
        "fin_flag_count": "0",
        "syn_flag_count": "1",
        "rst_flag_count": "0",
        "psh_flag_count": "1",
        "ack_flag_count": "1",
        "packet_length_mean": "100",
        "packet_length_std": "10",
        "min_packet_length": "40",
        "max_packet_length": "150",
        "init_win_bytes_forward": "1000",
        "init_win_bytes_backward": "2000",
    }
    values.update(updates)
    return values


class ModelEvaluationTests(unittest.TestCase):
    def test_existing_output_is_rejected_before_reading_or_training(self):
        with TemporaryDirectory() as folder:
            output = Path(folder)
            previous = output / "evaluation.json"
            previous.write_text('previous evidence\n', encoding="utf-8")
            for destination in (output, previous):
                with self.subTest(destination=destination), patch(
                    "sys.argv", ["evaluate_ppnckh_models", "--output-dir", str(destination)]
                ), patch("experiments.evaluate_ppnckh_models.load_dataset") as load:
                    with self.assertRaises(FileExistsError):
                        evaluate_main()
                    load.assert_not_called()
                    self.assertEqual(previous.read_text(encoding="utf-8"), 'previous evidence\n')

    def test_cli_writes_json_csv_and_chart_to_new_output(self):
        dataset = Dataset(
            features=np.random.RandomState(42).uniform(size=(100, len(FEATURES))),
            labels=np.array([0, 1] * 50, dtype=np.uint8),
            groups=np.arange(100), hard_fail=np.zeros(100, dtype=bool),
            quality_bits=np.zeros(100, dtype=np.uint8), feature_names=tuple(FEATURES),
            file_rows={"synthetic-unit-fixture.csv": 100},
        )
        with TemporaryDirectory() as folder:
            output = Path(folder) / "new-run"
            with patch("sys.argv", ["evaluate_ppnckh_models", "--output-dir", str(output),
                                    "--split-method", "row", "--rf-trees", "2"]), patch(
                "experiments.evaluate_ppnckh_models.load_dataset", return_value=dataset
            ), redirect_stdout(io.StringIO()):
                evaluate_main()
            report = json.loads((output / "evaluation.json").read_text(encoding="utf-8"))
            self.assertEqual(report["purpose"], "PPNCKH binary anomaly-detection evaluation")
            with (output / "test_metrics.csv").open(encoding="utf-8-sig", newline="") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual({row["configuration"] for row in rows}, {"RF-A", "RF-B", "RF-C", "LR-A", "LR-B", "LR-C"})
            self.assertTrue((output / "coverage_risk.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n"))

    def test_quality_flags_are_separate_from_hard_fail(self):
        frame = pd.DataFrame(
            [
                row(),
                row(flow_bytes_s="Infinity", init_win_bytes_forward="-1"),
                row(flow_duration="-1"),
                row(flow_packets_s="100"),
            ]
        )
        x, hard, bits = _quality_and_hard_fail(frame, FEATURES)
        self.assertFalse(hard[0])
        self.assertFalse(hard[1])
        self.assertTrue(np.isnan(x[1, FEATURES.index("flow_bytes_s")]))
        self.assertEqual(bits[1] & QUALITY_RATE_INVALID, QUALITY_RATE_INVALID)
        self.assertEqual(bits[1] & QUALITY_WINDOW_MISSING, QUALITY_WINDOW_MISSING)
        self.assertTrue(hard[2])
        self.assertEqual(bits[3] & QUALITY_RATE_MISMATCH, QUALITY_RATE_MISMATCH)

    def test_quality_policies(self):
        bits = np.array(
            [0, QUALITY_WINDOW_MISSING, QUALITY_RATE_INVALID, QUALITY_RATE_INVALID | QUALITY_WINDOW_MISSING],
            dtype=np.uint8,
        )
        np.testing.assert_array_equal(quality_review(bits, "rate_only"), [False, False, True, True])
        np.testing.assert_array_equal(quality_review(bits, "multi_soft"), [False, False, False, True])
        np.testing.assert_array_equal(quality_review(bits, "all_soft"), [False, True, True, True])

    def test_threshold_and_metrics(self):
        probability = np.array([0.01, 0.10, 0.40, 0.60, 0.90, 0.99])
        labels = np.array([0, 0, 0, 1, 1, 1], dtype=np.uint8)
        hard = np.zeros(6, dtype=bool)
        bits = np.zeros(6, dtype=np.uint8)
        confidence = np.maximum(probability, 1 - probability)
        threshold = confidence_threshold(confidence, ~hard, 0.5)
        metrics = evaluate_policy(labels, probability, hard, bits, threshold, "none")
        self.assertGreaterEqual(metrics["coverage"], 0.5)
        self.assertEqual(metrics["selective_risk"], 0.0)

    def test_row_split_is_disjoint_and_stratified(self):
        labels = np.array(([0] * 80) + ([1] * 20), dtype=np.uint8)
        splits = stratified_row_split(labels)
        self.assertEqual([len(splits[name]) for name in ("train", "validation", "test")], [70, 15, 15])
        combined = np.concatenate(list(splits.values()))
        self.assertEqual(len(np.unique(combined)), 100)
        for indices in splits.values():
            self.assertAlmostEqual(float(labels[indices].mean()), 0.2, places=2)


if __name__ == "__main__":
    unittest.main()
