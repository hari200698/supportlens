"""Validate the frozen public report without network access or model calls."""
import json
import unittest
from pathlib import Path


class LiveEvidence(unittest.TestCase):
    def test_paired_rescore(self):
        folder = Path(__file__).parent / "evidence" / "v2"
        result = json.loads((folder / "tagging.json").read_text())
        old = json.loads((folder.parent / "live" / "tagging.json").read_text())
        ledger = json.loads((folder / "issue_runs.json").read_text())
        run, = [r for r in ledger if r["status"] == "evaluated"]
        self.assertEqual(run["run_mode"], "rescore")
        self.assertEqual((run["tagged"], run["rejected"], run["reused"]), (300, 0, 0))
        self.assertEqual(result["content_audit"]["unchanged"], result["holdout"])
        paired = result["paired_type_results"]
        for version, data in [("v1", old), ("v2", result)]:
            matrix = data["confusion_actual_by_predicted"]
            n = sum(sum(row.values()) for row in matrix.values())
            hits = sum(row[k] for k, row in matrix.items())
            self.assertEqual(n, sum(paired.values()))
            self.assertEqual(hits, paired["both_correct"] + paired["only_" + version])
            self.assertEqual(round(hits / n, 5), data["agreement"])
            self.assertEqual(n + data["type_excluded"], data["holdout"])

    def test_frozen_report(self):
        folder = Path(__file__).parent / "evidence" / "live"
        data = json.loads((folder / "tagging.json").read_text())
        ledger = json.loads((folder / "issue_runs.json").read_text())
        run, = [r for r in ledger if r["status"] == "success"]
        self.assertEqual(run["fetched"], run["tagged"] + run["reused"] + run["rejected"])
        self.assertEqual(run["fetched"], data["development"] + data["holdout"])
        self.assertEqual(run["calls"], run["metered_calls"])
        self.assertAlmostEqual(run["estimated_usd"],
                               (run["input_tokens"] * .30 + run["output_tokens"] * 2.50) / 1e6)
        matrix = data["confusion_actual_by_predicted"]
        n = sum(sum(row.values()) for row in matrix.values())
        self.assertEqual(n, data["type_scored"])
        self.assertEqual(n + data["type_excluded"], data["holdout"])
        hits = sum(row[k] for k, row in matrix.items())
        self.assertEqual(round(hits / n, 5), data["agreement"])
        self.assertEqual(round(sum(matrix[data["baseline"]].values()) / n, 5),
                         data["baseline_agreement"])
        self.assertEqual(data["component_scored"] + data["component_excluded"], data["holdout"])
        for values in data["components"].values():
            self.assertAlmostEqual(values["predicted"] * values["precision"],
                                   values["support"] * values["recall"], delta=.002)
