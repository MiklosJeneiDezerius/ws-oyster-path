import json
import tempfile
import unittest
from pathlib import Path

from loader_test_support import json_scope


RECORD = {"TransactionID": 1, "AccountID": 2, "Amount": 3, "Timestamp": "2026-01-01"}


def write_document(root, content, batch="20261126080003"):
    directory = Path(root) / batch
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "Transaction_Ledger_test_core.json"
    path.write_text(content, encoding="utf-8")
    return path


class JsonLandingLoaderTests(unittest.TestCase):
    def test_normalizes_plain_and_wrapped_transactions(self):
        with tempfile.TemporaryDirectory() as root:
            path = write_document(root, json.dumps({"Data": {"TransactionBatches": [[RECORD, {"transaction": RECORD}]]}}))
            scope = json_scope(Path(root).as_posix())
            batches, timestamp, source = scope["envelopes"][0]
            expected = {"transaction": {key: str(value) for key, value in RECORD.items()}}
            self.assertEqual(batches, [[expected, expected]])
            self.assertEqual(timestamp, "2026-11-26 08:00:03")
            self.assertEqual(Path(source), path)

    def test_invalid_documents_and_rows_fail(self):
        cases = [
            ("{", "Invalid JSON"),
            (json.dumps({"Data": {}}), "Expected non-empty Data.TransactionBatches"),
            (json.dumps({"Data": {"TransactionBatches": [[]]}}), "Expected a non-empty transaction batch"),
            (json.dumps({"Data": {"TransactionBatches": [[1]]}}), "Expected transaction object"),
            (json.dumps({"Data": {"TransactionBatches": [[{"TransactionID": 1}]]}}), "Missing required columns"),
            (json.dumps({"Data": {"TransactionBatches": [[dict(RECORD, Amount=None)]]}}), "Invalid transaction field"),
            ("", "No transaction batches"),
        ]
        for content, message in cases:
            with self.subTest(message=message), tempfile.TemporaryDirectory() as root:
                write_document(root, content)
                with self.assertRaisesRegex(ValueError, message):
                    json_scope(Path(root).as_posix())

    def test_unsupported_source_and_missing_files(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaisesRegex(ValueError, "Unsupported JSON source"):
                json_scope(root, "Customer")
            with self.assertRaisesRegex(FileNotFoundError, "No JSON files"):
                json_scope(root)


if __name__ == "__main__":
    unittest.main()
