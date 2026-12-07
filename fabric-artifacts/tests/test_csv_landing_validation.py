import unittest

from loader_test_support import csv_scope


class CsvLandingValidationTests(unittest.TestCase):
    def test_invalid_csv_is_rejected(self):
        cases = [
            (b"", "Missing or duplicate CSV header"),
            (b"CustomerID,FirstName,FirstName\n1,A,B\n", "Missing or duplicate CSV header"),
            (b"CustomerID,FirstName\n1,A\n", "Missing required columns"),
            (b"CustomerID,FirstName,LastName\n1,A\n", "Invalid CSV column count"),
            (b"CustomerID,FirstName,LastName\n,A,B\n", "Missing CustomerID"),
            (b"CustomerID,FirstName,LastName\n", "No data rows"),
        ]
        for data, message in cases:
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    csv_scope([("/raw/20261126/Customer.csv", data)])

    def test_invalid_batch_timestamp_fails(self):
        with self.assertRaisesRegex(ValueError, "Missing source batch timestamp"):
            csv_scope([("/raw/no-batch/Customer.csv", b"CustomerID,FirstName,LastName\n1,A,B\n")])
        with self.assertRaises(ValueError):
            csv_scope([("/raw/20261301/Customer.csv", b"CustomerID,FirstName,LastName\n1,A,B\n")])


if __name__ == "__main__":
    unittest.main()
