import argparse
import hashlib
import json
import subprocess
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
PROJECT = "dbt_oyster_path"
DIRECTORIES = {"analyses", "macros", "models", "seeds", "snapshots", "tests"}
ROOT_FILES = {"dbt_project.yml", "profiles.yml", "packages.yml", "dependencies.yml"}
MANIFEST = "_oyster_package_manifest.json"


def git(*args):
    return subprocess.run(
        ["git", "-C", str(ROOT), *args], check=True, stdout=subprocess.PIPE
    ).stdout


def build_package(destination, revision):
    commit = git("rev-parse", "--verify", revision + "^{commit}").decode("ascii").strip()
    paths = git("ls-tree", "-r", "--name-only", "-z", commit, "--", PROJECT).decode("utf-8").split("\0")
    files = []
    for path in filter(None, paths):
        relative = path.removeprefix(PROJECT + "/")
        if relative in ROOT_FILES or relative.split("/", 1)[0] in DIRECTORIES:
            files.append((path, relative))
    if not {"dbt_project.yml", "profiles.yml"}.issubset({name for _, name in files}):
        raise ValueError("The selected commit does not contain dbt_project.yml and profiles.yml.")

    manifest = json.dumps(
        {"version": 1, "git_commit": commit, "project_path": PROJECT},
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    with destination.open("xb") as output:
        with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for path, relative in sorted(files):
                entry = zipfile.ZipInfo(relative, (1980, 1, 1, 0, 0, 0))
                entry.compress_type = zipfile.ZIP_DEFLATED
                entry.external_attr = 0o644 << 16
                archive.writestr(entry, git("show", f"{commit}:{path}"))
            entry = zipfile.ZipInfo(MANIFEST, (1980, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o644 << 16
            archive.writestr(entry, manifest)
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    return commit, digest


def main():
    parser = argparse.ArgumentParser(description="Package the committed dbt project for Fabric.")
    parser.add_argument("destination", type=Path, help="New ZIP file; existing files are not overwritten")
    parser.add_argument("--revision", default="HEAD", help="Git commit or ref, default HEAD")
    args = parser.parse_args()
    commit, digest = build_package(args.destination, args.revision)
    print(f"Git commit: {commit}")
    print(f"SHA-256: {digest}")
    print(f"Archive: {args.destination}")


if __name__ == "__main__":
    main()
