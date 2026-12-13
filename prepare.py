"""Select vacancies from HW6 Silver and recover omitted text from the original HH archive."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile

from catalog import open_catalog


def publication_time(value):
    text = str(value)
    if text.isdecimal() and len(text) in (10, 13):
        seconds = int(text) / (1000 if len(text) == 13 else 1)
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    result = datetime.fromisoformat(text)
    return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result


def select_batch(silver, hh_archive, limit):
    scan = silver.scan(selected_fields=("vacancy_id", "published_date"))
    silver_rows = scan.to_arrow().to_pylist()
    source = {}
    allowed_ids = {row["vacancy_id"] for row in silver_rows}
    with ZipFile(hh_archive) as archive:
        for entry in archive.namelist():
            if not entry.startswith("hh/") or not entry.endswith(".json"):
                continue
            vacancy_id = int(Path(entry).stem)
            if vacancy_id not in allowed_ids:
                continue
            if vacancy_id in source:
                raise ValueError(f"Repeated HH ID {vacancy_id}")
            item = json.loads(archive.read(entry))
            if int(item["vacancy_id"]) != vacancy_id:
                raise ValueError(f"HH ID differs from filename {entry}")
            source[vacancy_id] = item

    eligible = []
    missing_hh = missing_text = missing_date = 0
    for row in silver_rows:
        vacancy_id = row["vacancy_id"]
        item = source.get(vacancy_id)
        if item is None:
            missing_hh += 1
            continue
        name, description = item["name"], item["description"]
        if not name or not description or not description.strip():
            missing_text += 1
            continue
        published_date = row["published_date"]
        if published_date is None or not item.get("published_at"):
            missing_date += 1
            continue
        full_time = publication_time(item["published_at"])
        eligible.append((published_date, full_time, vacancy_id, name, description))

    # Use the publication date from Silver, with vacancy_id as the tie-breaker.
    eligible.sort(key=lambda row: (row[0], row[2]), reverse=True)
    seen_descriptions = set()
    prepared = []
    for published_date, published_at, vacancy_id, name, description in eligible:
        if description in seen_descriptions:
            continue
        seen_descriptions.add(description)
        prepared.append(dict(vacancy_id=vacancy_id, name=name, description=description,
                             published_at=published_at.isoformat(),
                             published_date=published_date.isoformat()))
    if len(prepared) < limit:
        raise ValueError(f"Only {len(prepared)} eligible unique vacancies, expected {limit}")
    if len({row["vacancy_id"] for row in prepared[:limit]}) != limit:
        raise ValueError("Selected vacancy IDs must be unique")
    summary = {
        "silver_rows": len(silver_rows),
        "snapshot_id": silver.current_snapshot().snapshot_id,
        "missing_hh": missing_hh,
        "silver_rows_without_date": sum(row["published_date"] is None for row in silver_rows),
        "missing_text": missing_text,
        "missing_date": missing_date,
        "eligible_before_dedup": len(eligible),
        "unique_descriptions": len(prepared),
        "selected": limit,
        "newest": prepared[0]["published_date"],
        "oldest": prepared[limit - 1]["published_date"],
    }
    return prepared[:limit], summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--hh", type=Path, required=True)
    parser.add_argument("--silver", default="silver.analyst")
    parser.add_argument("--limit", type=int, default=150)
    parser.add_argument("--output", type=Path, default=Path("data/vacancies.jsonl"))
    args = parser.parse_args()
    if args.limit < 150:
        parser.error("--limit must be at least 150")
    silver = open_catalog(args.lake).load_table(args.silver)
    rows, summary = select_batch(silver, args.hh, args.limit)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(json.dumps({"silver": args.silver, **summary}, ensure_ascii=False))


if __name__ == "__main__":
    main()
