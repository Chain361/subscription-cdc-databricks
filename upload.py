"""Sends every change waiting in Kafka to Databricks as one file, then updates the tables.

Run: uv run upload.py   (needs "docker compose up -d", "databricks bundle deploy" and DATABRICKS_CONFIG_PROFILE)

The file is sent first and the position in Kafka is saved second. So a crash can repeat changes, but never lose them.
"""
import json
import pathlib
import subprocess
import sys
import tempfile
from datetime import UTC, datetime

from confluent_kafka import Consumer, KafkaException, TopicPartition

HERE = pathlib.Path(__file__).parent
GROUP = None  # the name Kafka keeps our position under, set by find_pipeline()
TOPIC, PARTITION = "cdc.changes", 0  # connector.json puts all tables in one topic with one partition


def connect():
    return Consumer({
        "bootstrap.servers": "127.0.0.1:29092",
        "group.id": GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "error",  # stop if the saved position no longer exists, instead of skipping changes
    })


def waiting(consumer):
    """The first offset that is not uploaded yet, and the end of the topic right now."""
    partition = TopicPartition(TOPIC, PARTITION)
    first, end = consumer.get_watermark_offsets(partition, timeout=30)
    saved = consumer.committed([partition], timeout=30)[0].offset
    return (saved if saved >= 0 else first), end  # negative means nothing was uploaded yet


def read(consumer, start, end):
    # ponytail: holds the whole file in memory; fine up to a few million changes, then upload in parts
    consumer.assign([TopicPartition(TOPIC, PARTITION, start)])
    lines = []
    while start < end:
        messages = consumer.consume(min(end - start, 10_000), timeout=30)
        if not messages:
            raise TimeoutError(f"Kafka sent nothing for 30 seconds at offset {start}")
        for message in messages:
            if message.error():
                raise KafkaException(message.error())
            lines.append(json.dumps({"kafka_offset": message.offset(), "event": message.value().decode()}))
        start = messages[-1].offset() + 1
    return lines


def databricks(*args, **options):
    """Run the Databricks command line tool. Stops this script if the command fails."""
    return subprocess.run(["databricks", *args], cwd=HERE, check=True, encoding="utf-8", **options).stdout


def send(name, lines, folder):
    with tempfile.TemporaryDirectory() as temporary:
        path = pathlib.Path(temporary, name)
        path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
        databricks("fs", "cp", str(path), f"dbfs:{folder}/{name}", stdout=subprocess.DEVNULL)


def commit(consumer, end):
    consumer.commit(offsets=[TopicPartition(TOPIC, PARTITION, end)], asynchronous=False)


def upload(folder):
    consumer = connect()
    try:
        start, end = waiting(consumer)
        if start == end:
            print("Nothing new in Kafka", flush=True)
            return
        lines = read(consumer, start, end)
        # The time keeps names unique even after Kafka is reset and its offsets start at 0 again.
        send(f"{datetime.now(UTC):%Y%m%dT%H%M%S%f}_{start}-{end - 1}.json", lines, folder)
        commit(consumer, end)
        print(f"Uploaded {len(lines)} changes to {folder}", flush=True)
    finally:
        consumer.close()


def find_pipeline():
    """The settings of the deployed pipeline. Also picks the position in Kafka that belongs to it.

    So the test and main targets each get every change, and a pipeline that was deleted and made again starts from the first.
    """
    global GROUP
    summary = json.loads(databricks("bundle", "summary", "-o", "json", stdout=subprocess.PIPE))
    pipeline = summary["resources"]["pipelines"]["subscription_cdc"]
    if "id" not in pipeline:
        sys.exit('FAILED: the pipeline does not exist yet, run "databricks bundle deploy" first')
    GROUP = f"databricks-{pipeline['id']}"
    return pipeline


def main():
    upload(find_pipeline()["parameters"]["landing_folder"])
    # Also when nothing is new: the last run may have stopped between the upload and this line.
    databricks("bundle", "run", "subscription_cdc")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(f"FAILED: databricks {' '.join(error.cmd[1:3])}, see the message above")
