import ast
import contextlib
import csv
import io
import json
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path
from unittest.mock import patch
from unittest.mock import Mock


NOTEBOOK = (Path(__file__).resolve().parents[1] / "notebooks" /
            "nb_run_dbt.Notebook" / "notebook-content.py")
CONTEXT = {"defaultLakehouseWorkspaceId": "workspace", "defaultLakehouseId": "lakehouse"}


def load_refresh():
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    function = next(node for node in tree.body
                    if isinstance(node, ast.FunctionDef) and node.name == "refresh_landing_metadata")
    scope = {"csv": csv, "json": json, "time": time, "urllib": urllib}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    return scope["refresh_landing_metadata"]


class Response:
    def __init__(self, value, status=200, headers=None):
        self.status = status
        self.headers = headers or {}
        self.value = value

    def read(self):
        return json.dumps(self.value).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class SqlMetadataRefreshTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.config = Path(self.directory.name) / "load_config.csv"
        self.config.write_text(
            "source_object_name,is_active,is_active_delta\n"
            "Customer,1,1\nTransaction_Ledger,1,1\nAccount,0,1\n",
            encoding="utf-8",
        )
        self.lakehouse = Response({"properties": {"sqlEndpointProperties": {"id": "endpoint"}}})
        self.success = {"value": [
            {"tableName": "ld_oys_customer", "status": "Success"},
            {"tableName": "ld_oys_transaction_ledger", "status": "Success"},
        ]}

    def test_synchronous_refresh_targets_active_tables(self):
        with patch("urllib.request.urlopen", side_effect=[self.lakehouse, Response(self.success)]) as call:
            load_refresh()(CONTEXT, "test-token", self.config)
        request = call.call_args_list[1].args[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(json.loads(request.data), {"tables": [{
            "schema": "dbo", "tableNames": ["ld_oys_customer", "ld_oys_transaction_ledger"],
        }]})

    def test_async_refresh_polls_and_reads_result(self):
        responses = [
            self.lakehouse,
            Response(None, 202, {"x-ms-operation-id": "operation", "Retry-After": "0"}),
            Response({"status": "Running"}, headers={"Retry-After": "0"}),
            Response({"status": "Succeeded"}),
            Response(self.success),
        ]
        with patch("urllib.request.urlopen", side_effect=responses) as call, patch("time.sleep"):
            load_refresh()(CONTEXT, "test-token", self.config)
        self.assertTrue(call.call_args_list[-1].args[0].full_url.endswith("/operations/operation/result"))

    def test_missing_failed_or_not_run_tables_fail(self):
        for result in (
            {"value": []},
            {"value": [{"tableName": "ld_oys_customer", "status": "Failure"}]},
            {"value": [{"tableName": "ld_oys_customer", "status": "NotRun"}]},
        ):
            with self.subTest(result=result), patch("urllib.request.urlopen",
                                                     side_effect=[self.lakehouse, Response(result)]):
                with self.assertRaisesRegex(RuntimeError, "did not succeed"):
                    load_refresh()(CONTEXT, "test-token", self.config)

    def test_async_failure_does_not_run_result(self):
        responses = [self.lakehouse,
                     Response(None, 202, {"x-ms-operation-id": "operation", "Retry-After": "0"}),
                     Response({"status": "Failed", "error": {"code": "error"}})]
        with patch("urllib.request.urlopen", side_effect=responses) as call, patch("time.sleep"):
            with self.assertRaisesRegex(RuntimeError, "refresh failed"):
                load_refresh()(CONTEXT, "test-token", self.config)
        self.assertEqual(call.call_count, 3)

    def test_async_timeout_and_missing_operation_id_fail(self):
        for headers, message in (
            ({}, "operation ID"),
            ({"x-ms-operation-id": "operation", "Retry-After": "1000"}, "still running"),
        ):
            with self.subTest(headers=headers), patch("urllib.request.urlopen",
                    side_effect=[self.lakehouse, Response(None, 202, headers)]):
                with self.assertRaisesRegex((RuntimeError, TimeoutError), message):
                    load_refresh()(CONTEXT, "test-token", self.config, timeout_seconds=1)

    def test_network_failure_is_not_silenced(self):
        with patch("urllib.request.urlopen", side_effect=OSError("network unavailable")):
            with self.assertRaisesRegex(OSError, "network unavailable"):
                load_refresh()(CONTEXT, "test-token", self.config)

    def test_gate_disabled_enabled_and_invalid_values(self):
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        checks = [node for node in tree.body if isinstance(node, ast.If)
                  and "p_require_metadata_refresh" in ast.unparse(node.test)]
        self.assertEqual(len(checks), 2)
        code = compile(ast.Module(body=checks, type_ignores=[]), str(NOTEBOOK), "exec")
        for value in (0, 1, 2):
            with self.subTest(value=value):
                refresh = Mock()
                credentials = Mock()
                runtime = Mock(context=CONTEXT)
                scope = {"p_require_metadata_refresh": value, "refresh_landing_metadata": refresh,
                         "credentials": credentials, "runtime": runtime}
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    if value == 2:
                        with self.assertRaisesRegex(ValueError, "must be 0 or 1"):
                            exec(code, scope)
                    else:
                        exec(code, scope)
                if value == 1:
                    refresh.assert_called_once()
                    credentials.getToken.assert_called_once_with("pbi")
                else:
                    refresh.assert_not_called()
                    credentials.getToken.assert_not_called()
                    if value == 0:
                        self.assertIn("freshness is not verified", output.getvalue())

    def test_gate_parameter_is_wired_from_master_to_notebook(self):
        artifacts = NOTEBOOK.parents[2]
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        default = next(node for node in tree.body if isinstance(node, ast.Assign)
                       and any(isinstance(target, ast.Name) and target.id == "p_require_metadata_refresh"
                               for target in node.targets))
        self.assertEqual(default.value.args[1].value, 1)
        master = json.loads((artifacts / "030_Pipelines" / "020_Flows" /
                             "e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline" /
                             "pipeline-content.json").read_text(encoding="utf-8"))["properties"]
        child = json.loads((artifacts / "030_Pipelines" / "040_Jobs" / "pl_jb_create_dw.DataPipeline" /
                            "pipeline-content.json").read_text(encoding="utf-8"))["properties"]
        key = "p_require_metadata_refresh"
        self.assertEqual(master["parameters"][key]["defaultValue"], 1)
        self.assertEqual(child["parameters"][key]["defaultValue"], 1)
        dw = next(a for a in master["activities"] if a["name"] == "DW create and load")
        self.assertEqual(dw["typeProperties"]["parameters"][key]["value"],
                         "@pipeline().parameters.p_require_metadata_refresh")
        self.assertEqual(child["activities"][0]["typeProperties"]["parameters"][key]["value"]["value"],
                         "@pipeline().parameters.p_require_metadata_refresh")


if __name__ == "__main__":
    unittest.main()
