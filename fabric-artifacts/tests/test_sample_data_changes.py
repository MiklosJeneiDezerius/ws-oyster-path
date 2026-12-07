import ast
import contextlib
import csv
import io
import json
import tempfile
import unittest
from pathlib import Path

from loader_test_support import NOTEBOOKS


NOTEBOOK = NOTEBOOKS / "nb_generate_deterministic_sample_data.Notebook" / "notebook-content.py"


def generate(root, num_customers=7, simulate_changes=0):
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    statements = []
    started = False
    for node in tree.body:
        if isinstance(node, ast.Import):
            started = True
        if not started:
            continue
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "output_dir" for target in node.targets
        ):
            node.value = ast.Constant(value=str(Path(root) / "generated"))
        statements.append(node)
    scope = {"num_customers": num_customers, "anchor_date": "2026-09-01", "p_simulate_changes": simulate_changes}
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])), str(NOTEBOOK), "exec"), scope)
    return scope


class SampleDataTests(unittest.TestCase):
    def test_pipeline_passes_simulation_parameter_to_generator(self):
        artifacts = NOTEBOOKS.parent
        master_path = artifacts / "030_Pipelines" / "020_Flows" / "e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline" / "pipeline-content.json"
        raw_path = artifacts / "030_Pipelines" / "040_Jobs" / "010_Landing_Raw" / "pl_jb_landing_raw.DataPipeline" / "pipeline-content.json"
        master = json.loads(master_path.read_text(encoding="utf-8"))["properties"]
        raw = json.loads(raw_path.read_text(encoding="utf-8"))["properties"]
        self.assertEqual(master["parameters"]["p_simulate_changes"]["defaultValue"], 0)
        self.assertEqual(raw["parameters"]["p_simulate_changes"]["defaultValue"], 0)
        generate_activity = next(activity for activity in master["activities"] if activity["name"] == "Generate Data")
        self.assertEqual(generate_activity["typeProperties"]["parameters"]["p_simulate_changes"]["value"],
                         "@pipeline().parameters.p_simulate_changes")
        self.assertEqual(raw["activities"][0]["typeProperties"]["parameters"]["p_simulate_changes"]["value"]["value"],
                         "@pipeline().parameters.p_simulate_changes")

    def test_deterministic_rows_and_matching_ledger_formats(self):
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            one = generate(first)
            two = generate(second)
            self.assertEqual(one["transaction_rows"], two["transaction_rows"])
            self.assertEqual(len(one["customer_rows"]), 7)
            self.assertEqual(len({row[0] for row in one["transaction_rows"]}), len(one["transaction_rows"]))
            with next((Path(first) / "generated").glob("Transaction_Ledger_*.csv")).open(encoding="utf-8", newline="") as file:
                csv_rows = list(csv.DictReader(file))
            with next((Path(first) / "generated").glob("Transaction_Ledger_*.json")).open(encoding="utf-8") as file:
                documents = [json.loads(line) for line in file]
            json_rows = [
                {key: str(value) for key, value in row.items()}
                for document in documents
                for batch in document["Data"]["TransactionBatches"]
                for row in batch
            ]
            self.assertTrue(all(len(batch) <= 5 for document in documents for batch in document["Data"]["TransactionBatches"]))
            self.assertEqual(sorted(csv_rows, key=lambda row: int(row["TransactionID"])),
                             sorted(json_rows, key=lambda row: int(row["TransactionID"])))
            self.assertEqual(len(csv_rows), len(one["transaction_rows"]))

    def test_nonpositive_customer_count_is_rejected(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(ValueError, "num_customers must be positive"):
                generate(root, 0)

    def test_change_scenario_is_reproducible_and_adds_seven_events(self):
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second, tempfile.TemporaryDirectory() as third:
            base = generate(first)
            changed = generate(second, simulate_changes=1)
            repeat = generate(third, simulate_changes=1)
            self.assertNotEqual(base["customer_rows"][0], changed["customer_rows"][0])
            self.assertEqual(base["customer_rows"][1:], changed["customer_rows"][1:])
            self.assertEqual(changed["transaction_rows"][:len(base["transaction_rows"])], base["transaction_rows"])
            self.assertEqual(len(changed["transaction_rows"]) - len(base["transaction_rows"]), 7)
            self.assertEqual(changed["transaction_rows"], repeat["transaction_rows"])
            self.assertEqual(changed["customer_rows"], repeat["customer_rows"])
            with next((Path(second) / "generated").glob("Transaction_Ledger_*.csv")).open(encoding="utf-8", newline="") as file:
                csv_rows = list(csv.DictReader(file))
            with next((Path(second) / "generated").glob("Transaction_Ledger_*.json")).open(encoding="utf-8") as file:
                json_rows = [{key: str(value) for key, value in row.items()} for line in file
                             for batch in json.loads(line)["Data"]["TransactionBatches"] for row in batch]
            self.assertEqual(sorted(csv_rows, key=lambda row: int(row["TransactionID"])),
                             sorted(json_rows, key=lambda row: int(row["TransactionID"])))
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(ValueError, "at least two"):
                generate(root, num_customers=1, simulate_changes=1)


if __name__ == "__main__":
    unittest.main()
