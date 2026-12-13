import argparse
import logging
from pathlib import Path

from common import configure_logging, make_producer, read_jsonl, send, utc_now, validator


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=Path("data/vacancies.jsonl"))
    args = parser.parse_args()
    configure_logging()
    client = make_producer()
    schema = validator("vacancies")
    for row in read_jsonl(args.input):
        value = {field: row[field] for field in ("vacancy_id", "name", "description")}
        value["sent_at"] = utc_now()
        schema.validate(value)
        offset = send(client, "vacancies", value)
        logging.info("sent vacancy_id=%s offset=%s", value["vacancy_id"], offset)


if __name__ == "__main__":
    main()
