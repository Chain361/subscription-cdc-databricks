"""Proves that Silver and Gold match Postgres, that old events change nothing, and that a bad event is reported and skipped.

Run: uv run check_tables.py   (5 to 7 minutes, because it updates the real tables three or four times)

It needs the same things as upload.py, and nothing else may change Postgres while it runs.
"""
import ast
import collections
import json
import subprocess
import sys
import uuid
from decimal import Decimal

from confluent_kafka import Producer

import upload
from check_upload import HERE, KEYS, compose, connector_ready, normalize, position, sql, wait_for

# The MRR rules, calculated in Postgres. Both sides round each subscription to 10 decimals.
POSTGRES_MRR = """round(CASE WHEN s.status IN ('active', 'past_due')
    THEN p.price_cents / CASE p.billing_period WHEN 'annual' THEN 1200.0 ELSE 100.0 END ELSE 0 END, 10)"""


def query(*statements):
    """The rows of each statement, run on Databricks."""
    # One statement alone gives another output format, so there is always a second one.
    results = json.loads(upload.databricks("experimental", "aitools", "tools", "query", "--output=json", *statements,
                                           "SELECT 1", stdout=subprocess.PIPE))[:-1]
    for result in results:
        assert not result.get("error"), result["error"]
    return [result.get("rows") or [] for result in results]


def read_tables(schema):
    """Every Silver row by (table, primary key), and every Gold row by (subscription, event number)."""
    row = """to_json(struct(*), map('timestampFormat', "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"))"""
    names = [f"{table}_current" for table in KEYS] + ["fact_subscription_lifecycle"]
    silver, gold = {}, {}
    for table, rows in zip([*KEYS, None], query(*[f"SELECT {row} FROM {schema}.{name}" for name in names])):
        for (text,) in rows:
            row = json.loads(text, parse_float=Decimal)
            tables, key = (silver, (table, row[KEYS[table]])) if table else (gold, (row["subscription_id"], row["event_number"]))
            assert key not in tables, f"{table or 'Gold'} has {key} twice"
            tables[key] = normalize(row) if table else row
    return silver, dict(sorted(gold.items()))


def compare_with_postgres(silver, gold):
    """Compare every Silver row, and the status and MRR of every subscription in Gold. Returns the total MRR."""
    expected = {}
    for table, key in KEYS.items():
        for line in sql(f"SELECT to_jsonb(t) FROM {table} t").splitlines():
            row = json.loads(line)
            expected[table, row[key]] = normalize(row)
    found = {key: {k: v for k, v in row.items() if k != "kafka_offset"} for key, row in silver.items()}
    problems = [f"{key}: Silver has {found.get(key)}, Postgres has {expected.get(key)}"
                for key in found.keys() | expected.keys() if found.get(key) != expected.get(key)]

    expected = {}
    for line in sql(f"SELECT subscription_id, status, {POSTGRES_MRR} "
                    "FROM subscriptions s JOIN plans p USING (plan_id)").splitlines():
        subscription, status, mrr = line.split("|")
        expected[int(subscription)] = status, Decimal(mrr)
    last = {subscription: (row["to_status"], row["mrr"]) for (subscription, _), row in gold.items()}
    sums = collections.Counter()
    for (subscription, _), row in gold.items():
        sums[subscription] += row["mrr_delta"]
    problems += [f"subscription {s}: Gold has {last.get(s)}, Postgres has {expected.get(s)}"
                 for s in last.keys() | expected.keys()
                 # One that is gone from Postgres must have ended, with no MRR left.
                 if (last.get(s) != expected[s] if s in expected
                     else last[s] not in [(end, 0) for end in ("expired", "canceled", "deleted")])]
    problems += [f"subscription {s}: its mrr_delta adds up to {sums[s]}, not {mrr}"
                 for s, (_, mrr) in last.items() if sums[s] != mrr]
    assert not problems, f"{len(problems)} differences:\n" + "\n".join(problems[:10])
    return sum(sums.values())


def make_hard_cases():
    """Changes the generator never makes. Returns the ids, how to clean up, and the steps Gold must show for `busy`."""
    annual, monthly, same_price = sql("""INSERT INTO plans (name, billing_period, price_cents) VALUES
        ('check', 'annual', 10000), ('check', 'monthly', 2000), ('check', 'monthly', 2000) RETURNING plan_id""").split()
    customer = sql("""INSERT INTO customers (name, email, country) VALUES ('check', 'check@example.com', 'FR')
        RETURNING customer_id""").strip()
    # The second one stays active, so the totals are compared with a price that 12 does not divide.
    busy, active = sql(f"""INSERT INTO subscriptions (customer_id, plan_id, status) VALUES
        ({customer}, {annual}, 'trial'), ({customer}, {annual}, 'active') RETURNING subscription_id""").split()
    # One transaction, so every step has the same time and only the log position gives the order.
    sql("".join(f"UPDATE subscriptions SET {change} WHERE subscription_id = {busy};" for change in (
        "status = 'expired'", "status = 'active'", f"plan_id = {monthly}", f"plan_id = {same_price}",
        f"plan_id = {annual}, status = 'past_due'", "status = 'active'", "status = 'canceled'",
        f"plan_id = {monthly}, status = 'active'")))
    sql(f"DELETE FROM subscriptions WHERE subscription_id = {busy}")  # still paying
    sql(f"DELETE FROM plans WHERE plan_id = {monthly}")  # Gold still needs this price
    sql(f"DELETE FROM plans WHERE plan_id = {same_price}")
    wait_for_change("d", plan_id=int(same_price))
    cleanup = (f"DELETE FROM subscriptions WHERE customer_id = {customer}; "
               f"DELETE FROM customers WHERE customer_id = {customer}; DELETE FROM plans WHERE plan_id = {annual}")
    steps = [("trial_started", "0"), ("trial_expired", "0"), ("activated", "8.3333333333"),
             ("upgraded", "11.6666666667"), ("downgraded", "-11.6666666667"), ("past_due", "0"),
             ("payment_recovered", "0"), ("canceled", "-8.3333333333"), ("reactivated", "20"), ("canceled", "-20")]
    return int(annual), int(customer), int(busy), int(active), cleanup, [(name, Decimal(delta)) for name, delta in steps]


def read_kafka(start, end):
    consumer = upload.connect()
    try:
        return [json.loads(line)["event"] for line in upload.read(consumer, start, end)]
    finally:
        consumer.close()


def wait_for_change(op, **values):
    """Wait until this change is the last one in Kafka. Then everything before it is there too."""
    def arrived():
        end = position()[1]
        last = json.loads(read_kafka(end - 1, end)[0])
        return last["op"] == op and values.items() <= (last["after"] or last["before"]).items()
    wait_for(arrived, f"the last change to reach Kafka: {op} {values}")


def replay(events):
    """Put old events in Kafka again, at new offsets."""
    producer = Producer({"bootstrap.servers": "127.0.0.1:29092"})
    for event in events:
        producer.produce(upload.TOPIC, event.encode(), partition=upload.PARTITION)
    assert producer.flush(30) == 0, "Kafka did not accept the replayed events"


def run_upload():
    """Run upload.py like a user does. Returns its exit code and everything it printed."""
    result = subprocess.run([sys.executable, "upload.py"], cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            encoding="utf-8")
    return result.returncode, result.stdout


def update_tables():
    code, output = run_upload()
    assert code == 0, f"upload.py failed:\n{output[-3000:]}"


def check_generator_steps(made, new_rows):
    """Gold must have as many steps of each type as the generator made."""
    found = collections.Counter(row["event_type"] for row in new_rows)
    expected = {
        "trial_started": made["trial_start"], "trial_expired": made["trial_expire"], "canceled": made["cancel"],
        "past_due": made["past_due"], "payment_recovered": made["payment_recovered"],
        "upgraded": made["upgrade"], "downgraded": made["downgrade"],
        # The generator calls every return "reactivate". Gold does so only after a cancellation.
        "activated": made["trial_convert"] + made["reactivate"] - found["reactivated"],
    }
    found_rest = {name: count for name, count in found.items() if name != "reactivated"}
    assert found_rest == {k: v for k, v in expected.items() if v}, f"Gold has {found_rest}, generator made {expected}"


def main():
    pipeline = upload.find_pipeline()
    schema, folder = f"{pipeline['catalog']}.{pipeline['schema']}", pipeline["parameters"]["landing_folder"]
    wait_for(connector_ready, 'the connector (is "docker compose up -d" done?)')
    first, end = position()
    if first < end:
        update_tables()
    _, gold_before = read_tables(schema)
    start = position()[1]

    # 1. Make changes and compare the tables with Postgres.
    out = compose("run", "--rm", "-T", "generator", "--events", "300", "--rate", "50", "--seed", str(start))
    made = collections.Counter(ast.literal_eval(out.split("Finished:")[1].strip()))
    annual, customer, busy, active, cleanup, steps = make_hard_cases()
    try:
        update_tables()
        silver, gold = read_tables(schema)
        mrr = compare_with_postgres(silver, gold)
        print(f"OK  all {len(silver)} Silver rows match Postgres", flush=True)
        print(f"OK  MRR is {mrr:.2f} in Gold and in Postgres, and so is the status and MRR of every subscription", flush=True)
        assert gold_before.items() <= gold.items(), "new changes rewrote history"
        new = {key: row for key, row in gold.items() if key not in gold_before}
        check_generator_steps(made, [row for (s, _), row in new.items() if s not in (busy, active)])
        found = [(row["event_type"], row["mrr_delta"]) for (s, _), row in new.items() if s == busy]
        assert found == steps, f"wrong steps for the hard cases: {found}"
        print(f"OK  the {len(new)} new steps in Gold are the ones that were made, hard cases included", flush=True)

    finally:
        sql(cleanup)
    wait_for_change("d", plan_id=annual)

    # 2. The cleanup above, together with old events that arrive again and one bad event.
    # The bad one skips Kafka, because Kafka cannot delete a single event afterwards.
    old = read_kafka(0, min(200, start)) + read_kafka(start, position()[1])
    replay(old)
    bad = {"op": "c", "source": {"table": "subscriptions", "lsn": 2**60, "ts_ms": 1790000000000}, "before": None,
           "after": {"subscription_id": active, "customer_id": customer, "plan_id": annual, "status": "paused"}}
    name = f"bad-event-check_{uuid.uuid4()}.json"
    try:
        upload.send(name, [json.dumps({"kafka_offset": -1, "event": json.dumps(bad)})], folder)
        code, output = run_upload()
        assert code == 1 and "no_bad_events" in output, f"the bad event raised no alarm:\n{output[-3000:]}"
        problems = query(f"SELECT problem, file_name FROM {schema}.bad_events")[0]
        assert problems == [["unknown_status", name]], f"wrong bad_events: {problems}"
        silver_after, gold_after = read_tables(schema)
        compare_with_postgres(silver_after, gold_after)
        print("OK  a bad event raised the alarm and was skipped. The good changes next to it arrived", flush=True)
    finally:
        upload.databricks("fs", "rm", f"dbfs:{folder}/{name}", stdout=subprocess.DEVNULL)
        query(*[f"DELETE FROM {schema}.{table} WHERE file_name = '{name}'" for table in ("raw_events", "bad_events")])

    gone = {("subscriptions", active), ("customers", customer), ("plans", annual)}
    assert silver_after == {k: v for k, v in silver.items() if k not in gone}, "replayed old events changed Silver"
    assert gold.items() <= gold_after.items(), "replayed old events changed Gold"
    extra = [(s, row["event_type"]) for (s, n), row in gold_after.items() if (s, n) not in gold]
    assert extra == [(active, "canceled")], f"replayed old events added steps to Gold: {extra}"
    print(f"OK  {len(old)} old events replayed: Silver and Gold did not change", flush=True)

    # 3. Without the bad event, updates succeed again.
    update_tables()
    assert read_tables(schema) == (silver_after, gold_after), "deleting the bad event changed Silver or Gold"
    offsets = int(query(f"SELECT count(DISTINCT kafka_offset) FROM {schema}.raw_events")[0][0][0])
    assert offsets == position()[1], "Bronze does not hold exactly the events in Kafka"
    print("OK  after deleting it, the alarm is gone and nothing else changed", flush=True)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
