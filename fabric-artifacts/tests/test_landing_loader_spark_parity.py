import ast
import contextlib
import csv
import importlib.util
import io
import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from loader_test_support import NOTEBOOKS, fabric_glob_paths


HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
FIELDS = ["TransactionID", "AccountID", "Amount", "Timestamp"]


def run_loader(name, root, spark):
    path = NOTEBOOKS / name / "notebook-content.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    statements = []
    started = False
    for node in tree.body:
        if isinstance(node, ast.Import):
            started = True
        if not started:
            continue
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            call = node.value
            if isinstance(call.func, ast.Attribute) and call.func.attr == "saveAsTable":
                continue
        statements.append(node)
    scope = {
        "p_load_date": "20261126", "p_root_path": root, "p_in_table_name": "Transaction_Ledger",
        "p_debug": 0, "spark": spark, "p_batch_upper_bound": "",
    }
    with contextlib.redirect_stdout(io.StringIO()), fabric_glob_paths():
        exec(compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])), str(path), "exec"), scope)
    return scope["output"]


@unittest.skipUnless(HAS_PYSPARK, "requires PySpark and a local Java runtime")
class LandingLoaderSparkParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master("local[2]").appName("landing-loader-parity-test").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_csv_and_json_transform_same_ledger(self):
        rows = [
            {"TransactionID": 1, "AccountID": 2, "Amount": "3.30", "Timestamp": "2026-10-02 14:05:11"},
            {"TransactionID": 2, "AccountID": 2, "Amount": "4.30", "Timestamp": "2026-10-02 14:05:12"},
        ]
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "20261126080003"
            directory.mkdir()
            with (directory / "Transaction_Ledger_test_core.csv").open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=FIELDS)
                writer.writeheader()
                writer.writerows(rows)
            (directory / "Transaction_Ledger_test_core.json").write_text(
                json.dumps({"Data": {"TransactionBatches": [rows]}}), encoding="utf-8"
            )
            root_path = Path(root).as_posix()
            csv_output = run_loader("nb_csv_load_source_to_ld.Notebook", root_path, self.spark)
            json_output = run_loader("nb_json_load_source_to_ld.Notebook", root_path, self.spark)
            self.assertEqual(
                Counter(tuple(row) for row in csv_output.select(*FIELDS).collect()),
                Counter(tuple(row) for row in json_output.select(*FIELDS).collect()),
            )
            self.assertEqual(csv_output.count(), len(rows))


if __name__ == "__main__":
    unittest.main()
