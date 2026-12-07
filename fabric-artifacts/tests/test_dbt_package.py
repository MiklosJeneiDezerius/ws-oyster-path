import ast
import contextlib
import hashlib
import importlib.util
import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path


ARTIFACTS = Path(__file__).resolve().parents[1]
SCRIPT = ARTIFACTS / "scripts" / "package_dbt.py"
NOTEBOOK = ARTIFACTS / "notebooks" / "nb_run_dbt.Notebook" / "notebook-content.py"


def load_packager():
    spec = importlib.util.spec_from_file_location("package_dbt", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def extract_archive(archive_path, destination, expected):
    tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
    statements = []
    started = False
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "archive_path" for target in node.targets
        ):
            node.value = ast.Constant(str(archive_path))
            started = True
        if started:
            statements.append(node)
        if started and isinstance(node, ast.With) and any(
            isinstance(item.context_expr, ast.Call)
            and isinstance(item.context_expr.func, ast.Attribute)
            and item.context_expr.func.attr == "ZipFile"
            for item in node.items
        ):
            break
    scope = {
        "hashlib": hashlib, "json": json, "zipfile": zipfile,
        "p_dbt_archive_sha256": expected, "dbt_dir": str(destination),
    }
    with contextlib.redirect_stdout(io.StringIO()) as output:
        exec(compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])),
                     str(NOTEBOOK), "exec"), scope)
    return output.getvalue()


class DbtPackageTests(unittest.TestCase):
    def test_committed_project_packages_reproducibly_with_git_provenance(self):
        packager = load_packager()
        with tempfile.TemporaryDirectory() as root:
            first, second = Path(root) / "one.zip", Path(root) / "two.zip"
            commit, digest = packager.build_package(first, "HEAD")
            self.assertEqual((commit, digest), packager.build_package(second, commit))
            with zipfile.ZipFile(first) as archive:
                manifest = json.loads(archive.read(packager.MANIFEST))
                self.assertEqual(manifest["git_commit"], commit)
                self.assertIn("dbt_project.yml", archive.namelist())
                self.assertIn("profiles.yml", archive.namelist())
                self.assertFalse(any("__pycache__" in name for name in archive.namelist()))
            with self.assertRaises(FileExistsError):
                packager.build_package(first, commit)
            extracted = Path(root) / "extracted"
            extracted.mkdir()
            self.assertIn(commit, extract_archive(first, extracted, digest))
            self.assertTrue((extracted / "dbt_project.yml").is_file())
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                extract_archive(first, extracted, "0" * 64)

    def test_checksum_is_wired_from_master_to_notebook(self):
        master = json.loads((ARTIFACTS / "030_Pipelines" / "020_Flows" /
                             "e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline" /
                             "pipeline-content.json").read_text(encoding="utf-8"))["properties"]
        child = json.loads((ARTIFACTS / "030_Pipelines" / "040_Jobs" / "pl_jb_create_dw.DataPipeline" /
                            "pipeline-content.json").read_text(encoding="utf-8"))["properties"]
        self.assertEqual(master["parameters"]["p_dbt_archive_sha256"]["defaultValue"], "")
        self.assertEqual(child["parameters"]["p_dbt_archive_sha256"]["defaultValue"], "")
        dw = next(a for a in master["activities"] if a["name"] == "DW create and load")
        self.assertEqual(dw["typeProperties"]["parameters"]["p_dbt_archive_sha256"]["value"],
                         "@pipeline().parameters.p_dbt_archive_sha256")
        parameter = child["activities"][0]["typeProperties"]["parameters"]["p_dbt_archive_sha256"]
        self.assertEqual(parameter["value"]["value"], "@pipeline().parameters.p_dbt_archive_sha256")


if __name__ == "__main__":
    unittest.main()
