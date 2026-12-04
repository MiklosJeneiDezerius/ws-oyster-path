import ast
import re
import unittest
from datetime import datetime
from pathlib import Path


NOTEBOOKS = (
    Path(__file__).resolve().parents[1]
    / "040_Notebooks" / "030_Framework_notebooks" / "020_Landing_delta"
)
CUTOFF = datetime(2026, 11, 26)


def load_filter(notebook_name):
    source_path = NOTEBOOKS / notebook_name / "notebook-content.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    function = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "filter_source_files_by_date"
    )
    module = ast.fix_missing_locations(ast.Module(body=[function], type_ignores=[]))
    scope = {"datetime": datetime, "re": re}
    exec(compile(module, str(source_path), "exec"), scope)
    return scope["filter_source_files_by_date"]


class LandingDateFilterTests(unittest.TestCase):
    def test_csv_includes_all_batches_through_cutoff_and_excludes_future(self):
        filter_files = load_filter("nb_csv_load_source_to_ld.Notebook")
        source_files = [
            ("/landing/20261125120000/Customer_old.csv", b"old"),
            ("/landing/20261126_235959/Customer_today.csv", b"today"),
            ("/landing/20261127000000/Customer_future.csv", b"future"),
        ]

        selected = filter_files(source_files, CUTOFF)

        self.assertEqual(
            [(path, content) for path, content, _ in selected],
            source_files[:2],
        )

    def test_json_includes_batches_through_cutoff_and_excludes_future(self):
        filter_files = load_filter("nb_json_load_source_to_ld.Notebook")
        source_files = [
            "/landing/20261125/Transaction_Ledger_old_core.json",
            "/landing/20261126_235959/Transaction_Ledger_today_core.json",
            "/landing/20261127000000/Transaction_Ledger_future_core.json",
        ]

        selected = filter_files(source_files, CUTOFF)

        self.assertEqual(
            [path for path, _ in selected],
            source_files[:2],
        )

    def test_missing_batch_timestamp_fails(self):
        for notebook_name, source_files in (
            ("nb_csv_load_source_to_ld.Notebook", [("/landing/no-batch/file.csv", b"")]),
            ("nb_json_load_source_to_ld.Notebook", ["/landing/no-batch/file.json"]),
        ):
            with self.subTest(notebook=notebook_name):
                with self.assertRaisesRegex(ValueError, "Missing source batch timestamp"):
                    load_filter(notebook_name)(source_files, CUTOFF)


if __name__ == "__main__":
    unittest.main()
