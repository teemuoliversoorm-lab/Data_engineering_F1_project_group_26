"""Verify the DuckDB scripts against Gold using a disposable /data mount."""

import subprocess
import sys
import unittest
from pathlib import Path

import duckdb


class DuckDBSnapshotTests(unittest.TestCase):
    def test_comparison_writes_results_and_fails_on_mismatch(self):
        data_dir = Path("/data")
        self.assertFalse(any(data_dir.iterdir()), "Run the test with an empty /data mount")

        subprocess.run([sys.executable, "refresh_duckdb.py"], check=True)
        command = [sys.executable, "compare_engines.py"]
        report = data_dir / "results" / "comparison.md"

        matching = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(matching.returncode, 0, matching.stderr)
        self.assertEqual(report.read_text(encoding="utf-8").count("| Yes |"), 2)

        # Add a Q2 result in a season outside the supported source range.
        with duckdb.connect(str(data_dir / "f1_analytics.duckdb")) as connection:
            connection.execute(
                "INSERT INTO dimevent (eventkey, season) VALUES ('9999', 9999)"
            )
            connection.execute(
                "INSERT INTO dimteam (teamkey, teamname) VALUES ('9999', '9999')"
            )
            connection.execute(
                "INSERT INTO factdrivereventresult (eventkey, teamkey, placesgainedlost)"
                " VALUES ('9999', '9999', 3)"
            )

        mismatching = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(mismatching.returncode, 1, mismatching.stderr)
        self.assertIn("results differ for: Q2", mismatching.stderr)
        summary = report.read_text(encoding="utf-8")
        self.assertIn("| Q2 - team position change | No |", summary)
        self.assertIn("| Q4 - P1 retained lead after lap 1 | Yes |", summary)


if __name__ == "__main__":
    unittest.main()
