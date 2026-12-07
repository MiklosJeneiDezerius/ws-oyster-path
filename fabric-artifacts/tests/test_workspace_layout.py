import json
import unittest
from pathlib import Path


ARTIFACTS = Path(__file__).resolve().parents[1]


class WorkspaceLayoutTests(unittest.TestCase):
    def test_item_locations_and_display_names(self):
        items = {
            "030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline": "pl_fl_master",
            "030_Pipelines/040_Jobs/010_Landing_Raw/pl_jb_landing_raw.DataPipeline": "pl_jb_landing_raw",
            "030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline": "pl_jb_landing_delta",
            "030_Pipelines/040_Jobs/pl_jb_create_dw.DataPipeline": "pl_jb_create_dw",
            "030_Pipelines/040_Jobs/pl_Refresh_Semantic_Model_Core.DataPipeline": "pl_Refresh_Semantic_Model_Core",
            "notebooks/nb_generate_deterministic_sample_data.Notebook": "nb_generate_deterministic_sample_data",
            "notebooks/nb_csv_load_source_to_ld.Notebook": "nb_csv_load_source_to_ld",
            "notebooks/nb_json_load_source_to_ld.Notebook": "nb_json_load_source_to_ld",
            "notebooks/nb_resolve_landing_batch.Notebook": "nb_resolve_landing_batch",
            "notebooks/nb_run_dbt.Notebook": "nb_run_dbt",
            "rpt_oyster_core.Report": "rpt_oyster_core",
            "sm_reporting.SemanticModel": "sm_reporting",
            "lh_oyster_path.Lakehouse": "lh_oyster_path",
            "dw_oyster_path.Warehouse": "dw_oyster_path",
        }
        ids = set()
        for path, name in items.items():
            with self.subTest(path=path):
                platform = json.loads((ARTIFACTS / path / ".platform").read_text(encoding="utf-8"))
                self.assertEqual(platform["metadata"]["displayName"], name)
                self.assertNotIn(platform["config"]["logicalId"], ids)
                ids.add(platform["config"]["logicalId"])

    def test_report_reference_resolves_to_semantic_model(self):
        report = ARTIFACTS / "rpt_oyster_core.Report"
        definition = json.loads((report / "definition.pbir").read_text(encoding="utf-8"))
        target = (report / definition["datasetReference"]["byPath"]["path"]).resolve()
        self.assertEqual(target, (ARTIFACTS / "sm_reporting.SemanticModel").resolve())
        self.assertTrue(target.is_dir())

    def test_master_pipeline_references_moved_children_by_logical_id(self):
        root = ARTIFACTS / "030_Pipelines"
        master_path = root / "020_Flows" / "e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline"
        master = json.loads((master_path / "pipeline-content.json").read_text(encoding="utf-8"))
        children = {
            "Generate Data": root / "040_Jobs" / "010_Landing_Raw" / "pl_jb_landing_raw.DataPipeline",
            "Load Delta": root / "040_Jobs" / "020_Landing_delta" / "pl_jb_landing_delta.DataPipeline",
            "DW create and load": root / "040_Jobs" / "pl_jb_create_dw.DataPipeline",
            "pl_Refresh_Semantic_Model": root / "040_Jobs" / "pl_Refresh_Semantic_Model_Core.DataPipeline",
        }
        activities = {activity["name"]: activity for activity in master["properties"]["activities"]}
        for name, child in children.items():
            with self.subTest(activity=name):
                platform = json.loads((child / ".platform").read_text(encoding="utf-8"))
                self.assertEqual(activities[name]["typeProperties"]["pipelineId"], platform["config"]["logicalId"])


if __name__ == "__main__":
    unittest.main()
