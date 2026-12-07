import unittest

from loader_test_support import csv_scope


class CsvLandingLoaderTests(unittest.TestCase):
    def test_reads_all_batches_with_metadata(self):
        files = [
            ("/raw/20261125120000/Customer_a.csv", b"CustomerID,FirstName,LastName\n1,A,B\n"),
            ("/raw/20261126_235959/Customer_b.csv", b"CustomerID,FirstName,LastName\n1,C,D\n"),
        ]
        scope = csv_scope(files)
        scope["spark"].sparkContext.binaryFiles.assert_called_once_with(
            "Files/oyster/landing_raw/**/Customer_*.csv"
        )
        self.assertEqual(scope["business_key"], "CustomerID")
        self.assertEqual(scope["rows"], [
            ["1", "A", "B", "2026-11-25 12:00:00", files[0][0], "2"],
            ["1", "C", "D", "2026-11-26 23:59:59", files[1][0], "2"],
        ])

    def test_supports_four_core_entities_and_utf16(self):
        entities = {
            "Customer": ("CustomerID,FirstName,LastName", "1,A,B"),
            "Account": ("AccountID,CustomerID,Balance", "2,1,123"),
            "DebitCard": ("CardID,AccountID,CardTier", "3,2,Gold"),
            "Transaction_Ledger": ("TransactionID,AccountID,Amount,Timestamp", "4,2,3,2026-01-01"),
        }
        for table, (header, row) in entities.items():
            with self.subTest(table=table):
                scope = csv_scope([("/raw/20261126/file.csv", (header + "\n" + row).encode("utf-16"))], table)
                self.assertEqual(scope["rows"][0][:len(row.split(","))], row.split(","))

    def test_rejects_unsupported_source_and_missing_files(self):
        with self.assertRaisesRegex(ValueError, "Unsupported core table"):
            csv_scope([], "CustomerAdress")
        with self.assertRaisesRegex(FileNotFoundError, "No raw files"):
            csv_scope([])
        with self.assertRaisesRegex(ValueError, "p_root_path is required"):
            csv_scope([], root="")


if __name__ == "__main__":
    unittest.main()
