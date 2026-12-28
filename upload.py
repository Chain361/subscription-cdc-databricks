"""Sends every change waiting in Kafka to Databricks as one file, then updates the tables.

Run: uv run upload.py            once
     uv run upload.py --follow   live: keeps sending and keeps the pipeline running, until Ctrl+C
(needs "docker compose up -d", "databricks bundle deploy" and DATABRICKS_CONFIG_PROFILE)

The file is sent first and the position in Kafka is saved second. So a crash can repeat changes, but never lose them.
"""
import json
import pathlib
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime

from confluent_kafka import Consumer, KafkaException, TopicPartition

HERE = pathlib.Path(__file__).parent
GROUP = None  # the name Kafka keeps our position under, set by find_pipeline()
HOST = None  # the address of the Databricks workspace, also set by find_pipeline()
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
    # Not with "databricks fs cp": that takes a second longer for every file, which counts in live mode.
    token = json.loads(databricks("auth", "token", "-o", "json", stdout=subprocess.PIPE))["access_token"]
    request = urllib.request.Request(f"{HOST}/api/2.0/fs/files{folder}/{name}", method="PUT",
                                     data=("\n".join(lines) + "\n").encode(), headers={"Authorization": f"Bearer {token}"})
    urllib.request.urlopen(request, timeout=60).close()


def commit(consumer, end):
    consumer.commit(offsets=[TopicPartition(TOPIC, PARTITION, end)], asynchronous=False)


def send_waiting(consumer, folder):
    """Send everything that is waiting as one file. Returns the number of changes."""
    start, end = waiting(consumer)
    if start < end:
        lines = read(consumer, start, end)
        # The time keeps names unique even after Kafka is reset and its offsets start at 0 again.
        send(f"{datetime.now(UTC):%Y%m%dT%H%M%S%f}_{start}-{end - 1}.json", lines, folder)
        commit(consumer, end)
        print(f"Uploaded {len(lines)} changes to {folder}", flush=True)
    return end - start


def upload(folder):
    consumer = connect()
    try:
        if not send_waiting(consumer, folder):
            print("Nothing new in Kafka", flush=True)
    finally:
        consumer.close()


def follow(folder):
    consumer = connect()
    try:
        while True:
            if not send_waiting(consumer, folder):
                time.sleep(0.5)
    finally:
        consumer.close()


def set_live(pipeline, on):
    """Start or stop the job that keeps the pipeline running."""
    settings = {"continuous": {"pause_status": "UNPAUSED" if on else "PAUSED"}}
    databricks("jobs", "update", "--json", json.dumps({"job_id": int(pipeline["live_job"]), "new_settings": settings}))
    if not on:
        databricks("jobs", "cancel-all-runs", "--job-id", pipeline["live_job"])  # pausing does not stop the current run
        databricks("pipelines", "stop", pipeline["id"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # waits until it has stopped


def find_pipeline():
    """The settings of the deployed pipeline, with the id of its live job. Also picks the position in Kafka that belongs to it.

    So the test and main targets each get every change, and a pipeline that was deleted and made again starts from the first.
    """
    global GROUP, HOST
    summary = json.loads(databricks("bundle", "summary", "-o", "json", stdout=subprocess.PIPE))
    pipeline = summary["resources"]["pipelines"]["subscription_cdc"]
    if "id" not in pipeline:
        sys.exit('FAILED: the pipeline does not exist yet, run "databricks bundle deploy" first')
    GROUP = f"databricks-{pipeline['id']}"
    HOST = pipeline["url"].split("/pipelines/")[0]
    pipeline["live_job"] = summary["resources"]["jobs"]["live"]["id"]
    return pipeline


def main():
    pipeline = find_pipeline()
    folder = pipeline["parameters"]["landing_folder"]
    try:
        if "--follow" in sys.argv:
            set_live(pipeline, on=True)
            print("Live. The first tables are updated after about a minute. Stop with Ctrl+C", flush=True)
            follow(folder)
    except KeyboardInterrupt:
        print("Stopping. One normal update follows", flush=True)
    finally:
        set_live(pipeline, on=False)  # always: a live run that crashed may have left it on
    upload(folder)
    # Also when nothing is new: the last run may have stopped between the upload and this line.
    databricks("bundle", "run", "subscription_cdc")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(f"FAILED: databricks {' '.join(error.cmd[1:3])}, see the message above")
