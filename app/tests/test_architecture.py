"""The folder rules from ADR-011, checked against the real imports."""

import ast
from pathlib import Path

APP = Path(__file__).resolve().parents[1]
FOLDERS = ("connections", "contracts", "services", "tools")


def _project_imports(path: Path) -> set[str]:
    """Absolute names of the project modules a file imports, e.g. "services.lake_ingest.land_batch"."""
    package = path.relative_to(APP).parent.parts
    names = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = package[: len(package) - node.level + 1] if node.level else ()
            module = ".".join((*base, *filter(None, [node.module])))
            names.update(f"{module}.{alias.name}" for alias in node.names)
    return {name for name in names if name.split(".")[0] in FOLDERS}


def _violations() -> list[str]:
    found = []
    for folder in FOLDERS:
        for path in (APP / folder).rglob("*.py"):
            for name in _project_imports(path):
                target = name.split(".")
                if folder == "services":
                    own_service = path.relative_to(APP).parts[1]
                    allowed = target[0] in ("connections", "contracts") or target[:2] == ["services", own_service]
                elif folder == "connections":
                    allowed = target[0] in ("connections", "contracts")
                elif folder == "contracts":
                    allowed = target[0] == "contracts"
                else:  # tools check and grade the services, so they may import anything
                    allowed = True
                if not allowed:
                    found.append(f"{path.relative_to(APP)} imports {name}")
    return found


def test_folders_only_import_what_adr_011_allows():
    assert _violations() == []
