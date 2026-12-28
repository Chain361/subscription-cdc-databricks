"""Proves that the uploaded files hold every change made in Postgres, even when upload.py or Kafka Connect crashes.

Run: uv run check_upload.py   (about a minute; needs "docker compose up -d")

It never contacts Databricks. The files go to a temporary folder, and the real position in Kafka does not move.
"""
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from datetime import datetime

import upload

HERE = pathlib.Path(__file__).parent
KEYS = {"plans": "plan_id", "customers": "customer_id", "subscriptions": "subscription_id"}
CONNECTOR = "http://localhost:8083/connectors/subscriptions/"


def isolate(group, folder):
    """Give upload.py its own position in Kafka, and a local folder in place of the Databricks one."""
    upload.GROUP = group
    upload.send = lambda name, lines, _: pathlib.Path(folder, name).write_text("\n".join(lines) + "\n", encoding="utf-8")


def compose(*args):
    result = subprocess.run(["docker", "compose", *args], cwd=HERE, capture_output=True, encoding="utf-8")
    assert result.returncode == 0, f"docker compose {args[0]} failed:\n{result.stderr}"
    return result.stdout


def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "app", "-v", "ON_ERROR_STOP=1", "-qAtc", query)


def log_position():
    return int(sql("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn"))


def connector_ready():
    """Running, and the position of the finished first snapshot is saved.

    A crash before that point makes Debezium take a second snapshot and skip the changes in between.
    """
    try:
        status = json.load(urllib.request.urlopen(CONNECTOR + "status", timeout=5))
        offsets = json.load(urllib.request.urlopen(CONNECTOR + "offsets", timeout=5))["offsets"]
    except OSError:
        return False
    return ([t["state"] for t in status["tasks"]] == ["RUNNING"] and bool(offsets)
            and (not offsets[0]["offset"].get("snapshot") or offsets[0]["offset"].get("last_snapshot_record", False)))


def wait_for(condition, what, seconds=90):
    deadline = time.time() + seconds
    while not condition():
        assert time.time() < deadline, f"waited {seconds} seconds for {what}"
        time.sleep(1)


def position():
    """upload.waiting() from a new connection."""
    consumer = upload.connect()
    try:
        return upload.waiting(consumer)
    finally:
        consumer.close()


def crash_upload(step, folder):
    """Run upload.py, but let the process die the moment it reaches this step."""
    before = position()
    assert before[0] < before[1], "no changes were waiting, so the crash would prove nothing"
    code = (f"import os, upload, check_upload; check_upload.isolate({upload.GROUP!r}, {folder!r}); "
            f"{step} = lambda *args, **options: os._exit(9); upload.upload('')")
    crashed = subprocess.run([sys.executable, "-c", code], cwd=HERE, capture_output=True, encoding="utf-8")
    assert crashed.returncode == 9, f"upload.py did not crash at {step}:\n{crashed.stderr}"
    assert position()[0] == before[0], "the crash moved the position in Kafka"


def read_files(folder):
    """Every (offset, event) in the files, in offset order."""
    events = []
    for path in pathlib.Path(folder).iterdir():
        for line in path.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            events.append((row["kafka_offset"], json.loads(row["event"])))
    return sorted(events, key=lambda item: item[0])


def normalize(row):
    """Postgres and Debezium write the same timestamp differently, so parse them before comparing."""
    return {k: datetime.fromisoformat(v.replace("Z", "+00:00")) if k.endswith("_at") else v for k, v in row.items()}


def find_problems(events):
    """Rebuild the tables from the files and compare them with Postgres."""
    problems, unique, seen = [], {}, set()
    for _, e in events:
        table = e["source"]["table"]
        row = e["after"] or e["before"]
        # A subscription must come after its customer and plan, or a file could end between them.
        for parent in ("plans", "customers"):
            if table == "subscriptions" and (parent, row[KEYS[parent]]) not in seen:
                problems.append(f"subscription {row['subscription_id']} arrived before its {parent} row")
        seen.add((table, row[KEYS[table]]))
        # The same row at the same log position is the same change. A snapshot copy ("r") comes before a real change there.
        unique.setdefault((table, row[KEYS[table]], e["source"]["lsn"], e["op"] != "r"), e)

    rebuilt = {}
    for (table, pk, *_), e in sorted(unique.items(), key=lambda item: item[0][2:]):
        # Each change must start from where the previous one ended. A gap means a lost change.
        start = e["after"] if e["op"] == "r" and (table, pk) in rebuilt else e["before"]
        if start != rebuilt.get((table, pk)):
            problems.append(f"{table} {pk}: change missing before {e}")
        rebuilt[table, pk] = e["after"]
    rebuilt = {key: normalize(row) for key, row in rebuilt.items() if row}

    actual = {}
    for table, key in KEYS.items():
        for line in sql(f"SELECT to_jsonb(t) FROM {table} t").splitlines():
            row = json.loads(line)
            actual[table, row[key]] = normalize(row)
    problems += [f"{key}: the files have {rebuilt.get(key)}, Postgres has {actual.get(key)}"
                 for key in rebuilt.keys() | actual.keys() if rebuilt.get(key) != actual.get(key)]
    return problems, unique, len(actual)


def main(folder):
    isolate(f"check-{uuid.uuid4()}", folder)
    wait_for(connector_ready, 'the connector (is "docker compose up -d" done?)')
    generator = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "generator", "--events", "500", "--rate", "15"],
                                 cwd=HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        # 1. Crash upload.py at its two worst moments.
        wait_for(lambda: position()[0] < position()[1], "the first changes")
        crash_upload("upload.send", folder)
        print("OK  upload.py crashed before sending its file: position in Kafka unchanged")
        crash_upload("upload.commit", folder)
        print("OK  upload.py crashed after sending its file: position in Kafka unchanged")

        # 2. Crash Kafka Connect while changes are being made.
        compose("kill", "connect")
        down_from = log_position()
        time.sleep(5)
        down_to = log_position()
        assert generator.poll() is None, "the generator stopped too early, so nothing was proven"
        compose("start", "connect")
        assert generator.wait(timeout=120) == 0, "the generator failed"
    finally:
        generator.terminate()

    # 3. Upload until the files match Postgres.
    deadline = time.time() + 90
    while True:
        upload.upload("")
        events = read_files(folder)
        problems, unique, rows = find_problems(events)
        if not problems or time.time() > deadline:
            break
        time.sleep(3)
    assert not problems, f"{len(problems)} differences:\n" + "\n".join(problems[:10])

    offsets = {offset for offset, _ in events}
    assert offsets == set(range(position()[1])), "some Kafka offsets are in no file"
    repeated = len(events) - len(offsets)
    assert repeated, "the crash after sending repeated nothing, so it proved nothing"
    while_down = sum(down_from < lsn <= down_to for _, _, lsn, _ in unique)
    assert while_down, "no changes happened while Kafka Connect was down, so nothing was proven"

    print(f"OK  {while_down} changes made while Kafka Connect was down all arrived")
    print(f"OK  all {len(offsets)} Kafka events are in the files, {repeated} of them repeated by the crash")
    print(f"OK  {rows} rows rebuilt from the files match Postgres exactly")
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        main(temporary)
