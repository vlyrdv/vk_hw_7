"""Verify Iceberg against the selected batch and export the persisted answers."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

from catalog import open_catalog
from common import read_jsonl, validator
from sink import ARROW_SCHEMA, TABLE


def verify(lake, identifier, input_path, output_path):
    expected_rows = read_jsonl(input_path)
    expected = {row["vacancy_id"] for row in expected_rows}
    table = open_catalog(lake).load_table(identifier)
    rows = table.scan(selected_fields=tuple(ARROW_SCHEMA.names)).to_arrow().to_pylist()
    counts = Counter(row["vacancy_id"] for row in rows)
    summary = {
        "table": identifier,
        "snapshot_id": table.current_snapshot().snapshot_id if table.current_snapshot() else None,
        "expected_rows": len(expected_rows),
        "rows": len(rows),
        "unique_ids": len(counts),
        "duplicates": sorted(key for key, count in counts.items() if count > 1),
        "missing": sorted(expected - counts.keys()),
        "unexpected": sorted(counts.keys() - expected),
        "grades": dict(Counter(row["grade"] for row in rows)),
        "work_formats": dict(Counter(row["work_format"] for row in rows)),
    }
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    if len(expected_rows) != len(expected) or len(rows) != len(expected) or any(
        summary[key] for key in ("duplicates", "missing", "unexpected")
    ):
        raise ValueError("Iceberg rows do not match the selected batch")
    schema = validator("answers")
    for row in rows:
        schema.validate(row)
    by_id = {row["vacancy_id"]: row for row in rows}
    with output_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=ARROW_SCHEMA.names, lineterminator="\n")
        writer.writeheader()
        writer.writerows(by_id[row["vacancy_id"]] for row in expected_rows)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--table", default=TABLE)
    parser.add_argument("--input", type=Path, default=Path("data/vacancies.jsonl"))
    parser.add_argument("--output", type=Path, default=Path("answers.csv"))
    args = parser.parse_args()
    verify(args.lake, args.table, args.input, args.output)


if __name__ == "__main__":
    main()
