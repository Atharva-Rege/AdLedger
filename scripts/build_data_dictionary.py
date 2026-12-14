"""Build docs/data_dictionary.md from the dbt YAML descriptions (the single place they live).

    python -m scripts.build_data_dictionary
"""
import yaml

from common.config import DBT_DIR, REPO_ROOT

OUT = REPO_ROOT / "docs" / "data_dictionary.md"
ORDER = ["sources", "seeds", "models"]


def main() -> None:
    lines = ["# Data dictionary", "", "Generated from the dbt YAML by `scripts/build_data_dictionary.py`. "
             "Grain and keys per table are in [design_doc.md](design_doc.md#5-data-model).", ""]
    files = sorted(DBT_DIR.glob("models/**/_*.yml")) + sorted(DBT_DIR.glob("seeds/_*.yml"))
    for path in files:
        doc = yaml.safe_load(path.read_text())
        for source in doc.get("sources", []):
            for t in source["tables"]:
                lines += [f"## `{source['name']}.{t['name']}` (source)", "", " ".join(t.get("description", "").split()), ""]
                lines += _columns(t.get("columns", []))
        for kind in ("seeds", "models"):
            for m in doc.get(kind, []):
                folder = path.parent.name
                lines += [f"## `{m['name']}` ({kind[:-1]}, {folder})", "", " ".join(m.get("description", "").split()), ""]
                lines += _columns(m.get("columns", []))
    OUT.write_text("\n".join(lines))
    print(f"wrote {OUT}")


def _columns(cols):
    if not cols:
        return []
    return ["| column | description |", "|---|---|",
            *[f"| `{c['name']}` | {' '.join(c.get('description', '').split())} |" for c in cols], ""]


if __name__ == "__main__":
    main()
