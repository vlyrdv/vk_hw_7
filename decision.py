import argparse
import json
import logging

from common import (DECISION_GROUP, commit, configure_logging, make_consumer,
                    make_producer, poll, send, utc_now, validator)
from model import FORMAT_PROMPT, GRADE_PROMPT, MODEL, classify


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunked", action="store_true")
    args = parser.parse_args()
    configure_logging()
    incoming = validator("vacancies")
    outgoing = validator("answers")
    producer = make_producer()
    consumer = make_consumer("vacancies", DECISION_GROUP)
    logging.info(
        "decision started group=%s model=%s chunked=%s grade_prompt=%s format_prompt=%s",
        DECISION_GROUP, MODEL, args.chunked, GRADE_PROMPT, FORMAT_PROMPT,
    )
    try:
        while True:
            message = poll(consumer)
            if message is None:
                continue
            vacancy = json.loads(message.value())
            incoming.validate(vacancy)
            logging.info("read vacancy_id=%s offset=%s", vacancy["vacancy_id"], message.offset())
            prediction = classify(vacancy["name"], vacancy["description"], args.chunked)
            answer = dict(vacancy_id=vacancy["vacancy_id"], **prediction, model=MODEL, answered_at=utc_now())
            outgoing.validate(answer)
            answer_offset = send(producer, "answers", answer)
            commit(consumer, message)
            logging.info(
                "committed vacancy_id=%s next_offset=%s answer_offset=%s",
                vacancy["vacancy_id"], message.offset() + 1, answer_offset,
            )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
