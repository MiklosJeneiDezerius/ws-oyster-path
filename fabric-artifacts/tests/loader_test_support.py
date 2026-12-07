import ast
import glob
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks"


def load_pre_spark_code(name, boundary):
    path = NOTEBOOKS / name / "notebook-content.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    statements = []
    started = False
    for node in tree.body:
        if isinstance(node, ast.Import):
            started = True
        if not started:
            continue
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == boundary for target in node.targets
        ):
            break
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("pyspark"):
            continue
        statements.append(node)
    else:
        raise ValueError(f"Could not find {boundary} in {path}")
    return compile(ast.fix_missing_locations(ast.Module(body=statements, type_ignores=[])), str(path), "exec")


def csv_scope(files, table="Customer", load_date="20261126", root="Files/oyster/landing_raw", batch_upper_bound=""):
    spark = SimpleNamespace(sparkContext=SimpleNamespace(binaryFiles=Mock()))
    spark.sparkContext.binaryFiles.return_value.collect.return_value = files
    scope = {
        "p_load_date": load_date, "p_root_path": root, "p_in_table_name": table,
        "p_debug": 0, "spark": spark, "p_batch_upper_bound": batch_upper_bound,
    }
    exec(load_pre_spark_code("nb_csv_load_source_to_ld.Notebook", "schema"), scope)
    return scope


@contextmanager
def fabric_glob_paths():
    real_glob = glob.glob
    with patch("glob.glob", side_effect=lambda pattern, recursive: [
        Path(path).as_posix() for path in real_glob(pattern, recursive=recursive)
    ]):
        yield


def json_scope(root, table="Transaction_Ledger", load_date="20261126", batch_upper_bound=""):
    scope = {
        "p_load_date": load_date, "p_root_path": str(root), "p_in_table_name": table,
        "p_debug": 0, "p_batch_upper_bound": batch_upper_bound,
    }
    with fabric_glob_paths():
        exec(load_pre_spark_code("nb_json_load_source_to_ld.Notebook", "transaction_schema"), scope)
    return scope
