import argparse
import json
import logging
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from catalog import open_catalog
from common import SINK_GROUP, commit, configure_logging, make_consumer, poll, validator

TABLE = "gold.vacancy_answers"
ARROW_SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    *(pa.field(name, pa.string(), nullable=False)
      for name in ("grade", "work_format", "model", "answered_at")),
])
ICEBERG_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    *(NestedField(field_id, field.name, StringType(), required=True)
      for field_id, field in enumerate(list(ARROW_SCHEMA)[1:], 2)),
    identifier_field_ids=[1],
)


def persist(table, answer):
    # The single answers partition has one active consumer. A replay of an
    # already committed Iceberg append keeps the first result for the vacancy.
    vacancy_id = answer["vacancy_id"]
    table.refresh()
    if table.scan(row_filter=EqualTo("vacancy_id", vacancy_id), limit=1).to_arrow().num_rows:
        return "duplicate_skipped"
    table.append(pa.Table.from_pylist([answer], schema=ARROW_SCHEMA))
    return "inserted"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--table", default=TABLE)
    args = parser.parse_args()
    configure_logging()
    catalog = open_catalog(args.lake)
    table = catalog.create_table_if_not_exists(args.table, schema=ICEBERG_SCHEMA)
    schema = validator("answers")
    consumer = make_consumer("answers", SINK_GROUP)
    logging.info("sink started group=%s table=%s", SINK_GROUP, args.table)
    try:
        while True:
            message = poll(consumer)
            if message is None:
                continue
            answer = json.loads(message.value())
            schema.validate(answer)
            outcome = persist(table, answer)
            commit(consumer, message)
            logging.info("%s vacancy_id=%s next_offset=%s", outcome, answer["vacancy_id"], message.offset() + 1)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
