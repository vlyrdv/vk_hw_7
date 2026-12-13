"""Run an empty Kafka/Iceberg pipeline and record a mid-stream SIGKILL test."""

import argparse
import csv
import json
import re
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from catalog import open_catalog
from common import BROKER, DECISION_GROUP, ROOT, SINK_GROUP, read_jsonl, utc_now
from sink import TABLE
from verify import verify

INPUT_PARTITION = TopicPartition("vacancies", 0)
OUTPUT_PARTITION = TopicPartition("answers", 0)


def group_offset(client, partition):
    offset = client.committed([partition], timeout=5)[0]
    if offset.error:
        raise RuntimeError(str(offset.error))
    return max(0, offset.offset)


def group_log(directory, stage):
    for group in (DECISION_GROUP, SINK_GROUP):
        with (directory / "consumer-groups.log").open("a", encoding="utf-8") as log:
            log.write(f"\n{utc_now()} {stage} {group}\n")
            log.flush()
            subprocess.run(
                ["docker", "compose", "exec", "-T", "kafka", "kafka-consumer-groups",
                 "--bootstrap-server", "kafka:29092", "--describe", "--group", group],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=30,
            )


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, required=True)
    parser.add_argument("--table", default=TABLE)
    parser.add_argument("--input", type=Path, default=Path("data/vacancies.jsonl"))
    parser.add_argument("--evidence", type=Path, default=Path("evidence"))
    parser.add_argument("--output", type=Path, default=Path("answers.csv"))
    parser.add_argument("--pause", type=int, default=120)
    parser.add_argument("--chunked", action="store_true")
    args = parser.parse_args()
    if args.pause < 1:
        parser.error("--pause must be positive")
    lake, batch, evidence = args.lake.resolve(), args.input.resolve(), args.evidence.resolve()
    expected = len(read_jsonl(batch))
    if expected < 150:
        raise ValueError("Expected at least 150 vacancies")
    catalog = open_catalog(lake)
    if catalog.table_exists(args.table) and catalog.load_table(args.table).scan().count():
        raise ValueError(f"{args.table} already contains rows. Choose an empty target table.")
    evidence.mkdir(parents=True, exist_ok=True)
    for filename in ("producer.log", "sink.log", "decision-1.log", "decision-2.log",
                     "consumer-groups.log", "metrics.csv", "run.json"):
        if (evidence / filename).exists():
            raise FileExistsError(evidence / filename)

    with ExitStack() as stack:
        def monitor(group):
            client = Consumer({"bootstrap.servers": BROKER, "group.id": group})
            stack.callback(client.close)
            return client

        def spawn(script, file, *flags):
            log = stack.enter_context((evidence / file).open("w", encoding="utf-8"))
            process = subprocess.Popen(
                [sys.executable, "-u", str(ROOT / script), *map(str, flags)],
                stdout=log, stderr=subprocess.STDOUT, cwd=ROOT,
            )
            stack.callback(stop, process)
            return process

        decision_monitor, sink_monitor = monitor(DECISION_GROUP), monitor(SINK_GROUP)
        for partition in (INPUT_PARTITION, OUTPUT_PARTITION):
            _, end_offset = decision_monitor.get_watermark_offsets(partition, timeout=5)
            if end_offset:
                raise ValueError(f"Topic {partition.topic} is not empty. Use a fresh Kafka volume.")

        producer = spawn("producer.py", "producer.log", "--input", batch)
        if producer.wait(timeout=90):
            raise RuntimeError("Producer failed. See producer.log.")
        sink = spawn("sink.py", "sink.log", "--lake", lake, "--table", args.table)
        mode = ["--chunked"] if args.chunked else []
        active_start = time.monotonic()
        decision = spawn("decision.py", "decision-1.log", *mode)
        phase = "before_kill"
        break_offset = None
        outage_seconds = None
        last_sample_at = float("-inf")
        deadline = active_start + 3600
        metric_log = stack.enter_context((evidence / "metrics.csv").open("w", encoding="utf-8", newline=""))
        samples = csv.writer(metric_log, lineterminator="\n")
        samples.writerow(("timestamp_utc", "phase", "vacancies_end_offset", "decision_next_offset",
                          "decision_lag", "answers_end_offset", "sink_next_offset", "sink_lag",
                          "sent_minus_persisted_ids"))
        last_sample = None
        lag_values = []

        def sample(label, force=False):
            nonlocal last_sample, last_sample_at
            decision_next = group_offset(decision_monitor, INPUT_PARTITION)
            sink_next = group_offset(sink_monitor, OUTPUT_PARTITION)
            _, answers_end = sink_monitor.get_watermark_offsets(OUTPUT_PARTITION, timeout=5)
            marker = (label, decision_next, sink_next, answers_end)
            if force or (marker != last_sample and time.monotonic() - last_sample_at >= 2):
                persisted_ids = set(re.findall(
                    r"(?:inserted|duplicate_skipped) vacancy_id=(\d+) next_offset=",
                    (evidence / "sink.log").read_text(),
                ))
                lag = expected - decision_next
                samples.writerow((utc_now(), label, expected, decision_next, lag, answers_end,
                                  sink_next, answers_end - sink_next, expected - len(persisted_ids)))
                metric_log.flush()
                last_sample, last_sample_at = marker, time.monotonic()
                lag_values.append(lag)
            return decision_next, sink_next, answers_end

        sample(phase, force=True)
        while time.monotonic() < deadline:
            if sink.poll() is not None or decision.poll() is not None:
                raise RuntimeError(f"A streaming service stopped unexpectedly during {phase}")
            decision_next, sink_next, answers_end = sample(phase)
            if break_offset is None and decision_next >= expected // 2:
                killed_at = time.monotonic()
                decision.kill()
                decision.wait(timeout=10)
                if decision.returncode != -9:
                    raise RuntimeError("Decision Service did not exit via SIGKILL")
                break_offset, _, _ = sample("stopped", force=True)
                if not 0 < break_offset < expected:
                    raise RuntimeError(f"Stop was not mid-stream: offset={break_offset}")
                print(f"SIGKILL at Kafka next offset {break_offset}; waiting {args.pause} seconds", flush=True)
                group_log(evidence, "after SIGKILL")
                time.sleep(max(0, args.pause - (time.monotonic() - killed_at)))
                stopped_offset, _, _ = sample("stopped", force=True)
                if stopped_offset != break_offset:
                    raise RuntimeError("Decision offset advanced while the service was stopped")
                outage_seconds = time.monotonic() - killed_at
                decision = spawn("decision.py", "decision-2.log", *mode)
                phase = "after_restart"
            elif decision_next == expected and sink_next == answers_end:
                finished = time.monotonic()
                sample("finished", force=True)
                break
            time.sleep(0.25)
        else:
            raise TimeoutError("Pipeline did not finish in one hour")

        restart_log = (evidence / "decision-2.log").read_text()
        first_read = re.search(r"read vacancy_id=\d+ offset=(\d+)", restart_log)
        if first_read is None or int(first_read[1]) != break_offset:
            raise RuntimeError("Restart did not resume at the committed Kafka offset")
        group_log(evidence, "finished")
        summary = verify(lake, args.table, batch, args.output.resolve())
        active_seconds = finished - active_start - outage_seconds
        result = {
            "decision_offset_at_stop": break_offset,
            "first_offset_after_restart": int(first_read[1]),
            "forced_pause_seconds": round(outage_seconds, 2),
            "elapsed_seconds": round(finished - active_start, 2),
            "active_seconds": round(active_seconds, 2),
            "vacancies_per_active_minute": round(expected * 60 / active_seconds, 2),
            "vacancies_per_wall_minute": round(expected * 60 / (finished - active_start), 2),
            "initial_lag": lag_values[0],
            "maximum_sampled_lag": max(lag_values),
            "decision_lag_at_stop": expected - break_offset,
            "final_lag": lag_values[-1],
            "answers_messages": answers_end,
            "chunked": args.chunked,
            "integrity": summary,
        }
        (evidence / "run.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
        print(json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
