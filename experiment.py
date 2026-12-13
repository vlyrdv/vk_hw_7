"""Compare format predictions on the 20 longest selected vacancies."""

import argparse
import csv
import json
from pathlib import Path
from statistics import mean
from time import perf_counter

from common import read_jsonl
from model import FORMAT_PROMPT, MODEL, ask, chunked_format, clean_text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/vacancies.jsonl"))
    parser.add_argument("--output", type=Path, default=Path("evidence/experiment.csv"))
    args = parser.parse_args()
    rows = read_jsonl(args.input)
    sample = sorted(rows, key=lambda row: (len(row["description"]), row["vacancy_id"]), reverse=True)[:20]
    if len(sample) != 20:
        raise ValueError("The experiment needs 20 vacancies")

    # Exclude model startup from both measurements.
    ask("Аналитик", "Работа в офисе.", ["work_format"])
    results = []
    for index, row in enumerate(sample):
        text = clean_text(row["description"])
        name = row["name"]
        order = ("full", "chunked") if index % 2 == 0 else ("chunked", "full")
        timings = {}
        for variant in order:
            start = perf_counter()
            if variant == "full":
                full = ask(name, text, ["work_format"])["work_format"]
            else:
                chunked, parts = chunked_format(name, text)
            timings[variant] = perf_counter() - start
        results.append({
            "vacancy_id": row["vacancy_id"],
            "description_chars": len(row["description"]),
            "plain_text_chars": len(text),
            "chunks": len(parts),
            "full": full,
            "chunked": chunked,
            "full_seconds": round(timings["full"], 4),
            "chunked_seconds": round(timings["chunked"], 4),
            "first_measured": order[0],
            "chunk_labels": json.dumps(parts, ensure_ascii=False),
        })
        print(json.dumps(results[-1], ensure_ascii=False), flush=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(results[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    full_mean = mean(r["full_seconds"] for r in results)
    chunk_mean = mean(r["chunked_seconds"] for r in results)
    summary = {
        "model": MODEL,
        "format_prompt": FORMAT_PROMPT,
        "sample_size": len(results),
        "changed": sum(r["full"] != r["chunked"] for r in results),
        "full_mean_seconds": full_mean,
        "chunked_mean_seconds": chunk_mean,
        "time_ratio": chunk_mean / full_mean,
    }
    args.output.with_suffix(".json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
