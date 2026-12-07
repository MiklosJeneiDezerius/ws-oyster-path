import contextlib
import csv
import io
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


ARTIFACTS = Path(__file__).resolve().parents[1]
RESOLVER = (ARTIFACTS / "notebooks"
            / "nb_resolve_landing_batch.Notebook")
SOURCE = (RESOLVER / "notebook-content.py").read_text(encoding="utf-8")
BODY = SOURCE.rsplit("# CELL ********************", 1)[1]
OLDER = "20261117080003"
NEWER = "20261118080003"


def directory(name):
    return SimpleNamespace(name=name, isDir=True)


class NotebookExit(BaseException):
    pass


class LandingBatchTests(unittest.TestCase):
    def resolve(self, entries, batch="", root="Files/landing/oyster", load_date="", config=""):
        fs = SimpleNamespace(ls=Mock(return_value=entries))
        notebook = SimpleNamespace(exit=Mock(side_effect=NotebookExit))
        scope = {
            "p_root_path": root,
            "p_batch_folder": batch,
            "p_load_date": load_date,
            "p_load_config_json": config,
            "notebookutils": SimpleNamespace(fs=fs, notebook=notebook),
        }
        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(NotebookExit):
                exec(compile(BODY, str(RESOLVER / "notebook-content.py"), "exec"), scope)
        fs.ls.assert_called_once_with(root)
        notebook.exit.assert_called_once_with(scope["batch_upper_bound"])
        return scope["batch_upper_bound"]

    def test_latest_ignores_non_batch_directories_and_files(self):
        entries = [
            directory(NEWER + "/"),
            directory("config"),
            directory("z" * 14),
            directory(OLDER),
            SimpleNamespace(name="20261119080003", isDir=False),
        ]
        self.assertEqual(self.resolve(entries), NEWER)

    def test_explicit_batch_does_not_change_when_newer_batch_exists(self):
        self.assertEqual(self.resolve([directory(NEWER), directory(OLDER)], OLDER), OLDER)

    def test_custom_root(self):
        self.assertEqual(self.resolve([directory(OLDER)], root="Files/landing/custom"), OLDER)

    def test_no_batch_fails_before_returning(self):
        for entries in ([], [directory("config")], [directory("x" * 14)]):
            with self.subTest(entries=entries):
                with self.assertRaisesRegex(FileNotFoundError, "NO_BATCH_FOLDER"):
                    self.resolve(entries)

    def test_missing_explicit_batch_fails(self):
        with self.assertRaisesRegex(FileNotFoundError, "not found"):
            self.resolve([directory(NEWER)], OLDER)

    def test_invalid_timestamp_fails(self):
        with self.assertRaises(ValueError):
            self.resolve([directory("20261318080003")])

    def test_storage_errors_propagate(self):
        utils = SimpleNamespace(fs=SimpleNamespace(ls=Mock(side_effect=PermissionError("denied"))))
        with self.assertRaisesRegex(PermissionError, "denied"):
            exec(BODY, {"p_root_path": "Files/landing/oyster", "p_batch_folder": "", "p_load_date": "",
                        "p_load_config_json": "", "notebookutils": utils})

    def test_date_cutoff_and_mixed_timestamp_formats(self):
        entries = [directory("20261118"), directory("20261117_120000"), directory(NEWER)]
        self.assertEqual(self.resolve(entries, load_date="20261117"), "20261117120000")
        self.assertEqual(self.resolve(entries, load_date="20261118"), NEWER)
        with self.assertRaisesRegex(FileNotFoundError, "exceeds p_load_date"):
            self.resolve(entries, batch=NEWER, load_date="20261117")

    def test_duplicate_active_targets_fail(self):
        config = json.dumps([
            {"source_object_name": "Transaction_Ledger", "is_active": "1", "is_active_delta": "1", "type": "csv"},
            {"source_object_name": "Transaction_Ledger", "is_active": "1", "is_active_delta": "1", "type": "json"},
        ])
        with self.assertRaisesRegex(ValueError, "duplicate active"):
            self.resolve([directory(OLDER)], config=config)

    def test_inactive_duplicate_is_allowed(self):
        config = json.dumps([
            {"source_object_name": "Transaction_Ledger", "is_active": "1", "is_active_delta": "1"},
            {"source_object_name": "Transaction_Ledger", "is_active": "0", "is_active_delta": "1"},
        ])
        self.assertEqual(self.resolve([directory(OLDER)], config=config), OLDER)

    def test_pipeline_wiring(self):
        pipeline_path = (ARTIFACTS / "030_Pipelines" / "040_Jobs" / "020_Landing_delta"
                         / "pl_jb_landing_delta.DataPipeline" / "pipeline-content.json")
        properties = json.loads(pipeline_path.read_text(encoding="utf-8"))["properties"]
        activities = {activity["name"]: activity for activity in properties["activities"]}
        chain = ["Set Variable v_load_date", "lkp_GetLoadConfig", "nb_resolve_landing_batch", "Filter - active tables", "forEach_FileLoader"]
        self.assertEqual(set(activities), set(chain))
        for current, previous in zip(chain[1:], chain):
            self.assertEqual(activities[current]["dependsOn"], [
                {"activity": previous, "dependencyConditions": ["Succeeded"]}
            ])
        resolver = activities["nb_resolve_landing_batch"]
        platform = json.loads((RESOLVER / ".platform").read_text(encoding="utf-8"))
        self.assertEqual(resolver["typeProperties"]["notebookId"], platform["config"]["logicalId"])
        switch = activities["forEach_FileLoader"]["typeProperties"]["activities"][0]
        self.assertEqual(switch["type"], "Switch")
        self.assertIn("item().type", switch["typeProperties"]["on"]["value"])
        cases = {case["value"]: case for case in switch["typeProperties"]["cases"]}
        self.assertEqual(set(cases), {"csv", "json"})
        for kind in ("csv", "json"):
            loader = cases[kind]["activities"][0]
            platform = json.loads((ARTIFACTS / "notebooks" / f"nb_{kind}_load_source_to_ld.Notebook" / ".platform").read_text(encoding="utf-8"))
            self.assertEqual(loader["typeProperties"]["notebookId"], platform["config"]["logicalId"])
            self.assertEqual(loader["typeProperties"]["workspaceId"], "00000000-0000-0000-0000-000000000000")
            parameters = loader["typeProperties"]["parameters"]
            self.assertEqual(parameters["p_load_date"]["value"]["value"], "@variables('v_load_date')")
            self.assertEqual(parameters["p_batch_upper_bound"]["value"]["value"], "@activity('nb_resolve_landing_batch').output.result.exitValue")
            self.assertEqual(parameters["p_in_table_name"]["value"]["value"], "@item().source_object_name")
            self.assertEqual(parameters["p_root_path"]["value"], "Files/oyster/landing_raw")
        config_path = ARTIFACTS / "config" / "oyster_path_core" / "load_config.csv"
        with config_path.open(encoding="utf-8", newline="") as file:
            config = list(csv.DictReader(file))
        self.assertEqual({row["type"] for row in config}, {"csv"})
        self.assertEqual(len({row["source_object_name"] for row in config}), len(config))
        self.assertNotIn("v_batch_folder", properties["variables"])
        self.assertIn("# PARAMETERS CELL ********************", SOURCE)
        compile(SOURCE, str(RESOLVER / "notebook-content.py"), "exec")

    def test_unknown_file_type_routes_to_explicit_failure(self):
        pipeline_path = (ARTIFACTS / "030_Pipelines" / "040_Jobs" / "020_Landing_delta"
                         / "pl_jb_landing_delta.DataPipeline" / "pipeline-content.json")
        activities = json.loads(pipeline_path.read_text(encoding="utf-8"))["properties"]["activities"]
        loop = next(activity for activity in activities if activity["name"] == "forEach_FileLoader")
        switch = loop["typeProperties"]["activities"][0]
        self.assertEqual(switch["type"], "Switch")
        settings = switch["typeProperties"]
        self.assertEqual(settings["on"], {
            "value": "@toLower(trim(string(item().type)))",
            "type": "Expression",
        })
        self.assertEqual({case["value"] for case in settings["cases"]}, {"csv", "json"})
        self.assertNotIn("parquet", {case["value"] for case in settings["cases"]})
        self.assertEqual(len(settings["defaultActivities"]), 1)
        fail = settings["defaultActivities"][0]
        self.assertEqual(fail["type"], "Fail")
        self.assertEqual(fail["typeProperties"]["errorCode"], "UNKNOWN_FILE_TYPE")
        self.assertEqual(fail["typeProperties"]["message"], {
            "value": "@concat('Unknown file type for ', item().source_object_name, ': ', string(item().type))",
            "type": "Expression",
        })

    def test_master_passes_one_resolved_load_date_to_landing(self):
        master_path = (ARTIFACTS / "030_Pipelines" / "020_Flows"
                       / "e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline"
                       / "pipeline-content.json")
        master = json.loads(master_path.read_text(encoding="utf-8"))["properties"]
        activities = {activity["name"]: activity for activity in master["activities"]}
        self.assertEqual(master["parameters"]["p_load_date"]["defaultValue"], "")
        self.assertEqual(master["variables"]["v_load_date"]["type"], "String")
        resolve_date = activities["Set Variable v_load_date"]
        self.assertEqual(resolve_date["type"], "SetVariable")
        self.assertEqual(resolve_date["typeProperties"]["variableName"], "v_load_date")
        self.assertEqual(resolve_date["typeProperties"]["value"]["value"],
                         "@if(empty(pipeline().parameters.p_load_date), "
                         "formatDateTime(convertFromUtc(utcNow(), 'Central Europe Standard Time'), "
                         "'yyyyMMdd'), pipeline().parameters.p_load_date)")
        self.assertEqual(activities["Generate Data"]["dependsOn"], [
            {"activity": "Set Variable v_load_date", "dependencyConditions": ["Succeeded"]}
        ])
        landing = activities["Load Delta"]
        self.assertEqual(landing["dependsOn"], [
            {"activity": "Generate Data", "dependencyConditions": ["Succeeded"]}
        ])
        self.assertEqual(landing["typeProperties"]["parameters"]["p_load_date"], {
            "value": "@variables('v_load_date')", "type": "Expression"
        })


if __name__ == "__main__":
    unittest.main()
