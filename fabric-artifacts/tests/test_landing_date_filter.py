import json
import tempfile
import unittest
from pathlib import Path

from loader_test_support import csv_scope, json_scope
from test_json_landing_loader import RECORD, write_document


class LandingDateBehaviorTests(unittest.TestCase):
    def test_load_date_excludes_future_batches(self):
        files = [
            ("/raw/20261125/Customer_a.csv", b"CustomerID,FirstName,LastName\n1,A,B\n"),
            ("/raw/20261127/Customer_b.csv", b"CustomerID,FirstName,LastName\n2,C,D\n"),
        ]
        csv = csv_scope(files)
        self.assertEqual([row[0] for row in csv["rows"]], ["1"])
        self.assertEqual(csv["valid_date"].strftime("%Y%m%d"), "20261126")
        with tempfile.TemporaryDirectory() as root:
            for batch in ("20261125", "20261127"):
                write_document(root, json.dumps({"Data": {"TransactionBatches": [[RECORD]]}}), batch)
            result = json_scope(Path(root).as_posix())
            self.assertEqual(len(result["envelopes"]), 1)
            self.assertEqual(result["valid_date"].strftime("%Y%m%d"), "20261126")

    def test_common_upper_bound_excludes_later_same_day(self):
        bound = "20261126120000"
        files = [
            ("/raw/20261125120000/Customer_a.csv", b"CustomerID,FirstName,LastName\n1,A,B\n"),
            ("/raw/20261126120000/Customer_b.csv", b"CustomerID,FirstName,LastName\n2,C,D\n"),
            ("/raw/20261126130000/Customer_c.csv", b"CustomerID,FirstName,LastName\n3,E,F\n"),
        ]
        self.assertEqual([row[0] for row in csv_scope(files, batch_upper_bound=bound)["rows"]], ["1", "2"])
        with tempfile.TemporaryDirectory() as root:
            for batch in ("20261125120000", "20261126120000", "20261126130000"):
                write_document(root, json.dumps({"Data": {"TransactionBatches": [[RECORD]]}}), batch)
            result = json_scope(Path(root).as_posix(), batch_upper_bound=bound)
            self.assertEqual(len(result["envelopes"]), 2)

    def test_no_eligible_data_fails(self):
        with self.assertRaisesRegex(ValueError, "No data rows"):
            csv_scope([("/raw/20261127/Customer.csv", b"CustomerID,FirstName,LastName\n1,A,B\n")])
        with tempfile.TemporaryDirectory() as root:
            write_document(root, json.dumps({"Data": {"TransactionBatches": [[RECORD]]}}), "20261127")
            with self.assertRaisesRegex(ValueError, "No eligible"):
                json_scope(Path(root).as_posix())


if __name__ == "__main__":
    unittest.main()
