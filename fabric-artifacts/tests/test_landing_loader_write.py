import ast
import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from loader_test_support import NOTEBOOKS, fabric_glob_paths
from test_json_landing_loader import RECORD, write_document


def execute_notebook(name, scope):
    path = NOTEBOOKS / name / "notebook-content.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    statements = []
    started = False
    for node in tree.body:
        if isinstance(node, ast.Import):
            started = True
        if started:
            statements.append(node)
    modules = {name: MagicMock() for name in (
        "pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types",
    )}
    with patch.dict(sys.modules, modules), contextlib.redirect_stdout(io.StringIO()), fabric_glob_paths():
        exec(compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])), str(path), "exec"), scope)


class LandingLoaderWriteTests(unittest.TestCase):
    def test_writes_delta_to_expected_table(self):
        for kind in ("csv", "json"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as root:
                spark = MagicMock()
                if kind == "csv":
                    spark.sparkContext.binaryFiles.return_value.collect.return_value = [(
                        "/raw/20261126/Transaction_Ledger_a.csv",
                        b"TransactionID,AccountID,Amount,Timestamp\n1,2,3,2026-01-01\n",
                    )]
                    name = "nb_csv_load_source_to_ld.Notebook"
                else:
                    write_document(root, json.dumps({"Data": {"TransactionBatches": [[RECORD]]}}))
                    name = "nb_json_load_source_to_ld.Notebook"
                scope = {
                    "spark": spark, "p_load_date": "20261126", "p_root_path": Path(root).as_posix(),
                    "p_in_table_name": "Transaction_Ledger", "p_debug": 0, "p_batch_upper_bound": "",
                }
                execute_notebook(name, scope)
                self.assertEqual(scope["table_name"], "ld_oys_transaction_ledger")
                writer = scope["output"].write.format
                writer.assert_called_once_with("delta")
                writer.return_value.option.assert_called_once_with("overwriteSchema", "true")
                writer.return_value.option.return_value.mode.assert_called_once_with("overwrite")
                writer.return_value.option.return_value.mode.return_value.saveAsTable.assert_called_once_with(
                    "ld_oys_transaction_ledger"
                )


if __name__ == "__main__":
    unittest.main()
