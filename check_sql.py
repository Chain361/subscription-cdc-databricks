"""Runs the pipeline's SQL on made-up events, for the cases that real data rarely or never shows.

Run: uv run check_sql.py   (under a minute; needs DATABRICKS_CONFIG_PROFILE)

It only runs SELECTs on made-up rows. It never reads or changes a table, so check_tables.py has to prove AUTO CDC itself.
"""
import json
import pathlib
import re
import subprocess
import tempfile
from decimal import Decimal

from upload import databricks

# In the order they read each other.
TABLES = ["changes", "bad_events", *[name for table in ("plan", "customer", "subscription")
                                     for name in (f"{table}_changes", f"{table}s", f"{table}s_current")],
          "lifecycle_step_changes", "lifecycle_steps", "fact_subscription_lifecycle"]
AUTO_CDC = re.compile(r"CREATE FLOW \w+ AS AUTO CDC INTO (\w+)\s+FROM STREAM\((\w+)\)\s+KEYS \((.+?)\)\s+SEQUENCE BY (\w+)\s+"
                      r"COLUMNS \* EXCEPT \((\w+)\)\s+STORED AS SCD TYPE 1")


def read_selects():
    """The SELECT behind each table and view, on normal tables instead of streams."""
    selects = {}
    for path in pathlib.Path(__file__).with_name("pipeline").glob("*.sql"):
        for statement in re.sub(r"--.*", "", path.read_text(encoding="utf-8")).split(";"):
            if flow := AUTO_CDC.search(statement):
                # AUTO CDC cannot run outside a pipeline. This does what it promises: keep the newest row of each key.
                table, source, keys, order, hidden = flow.groups()
                selects[table] = (f"SELECT * EXCEPT ({hidden}) FROM {source} "
                                  f"QUALIFY row_number() OVER (PARTITION BY {keys} ORDER BY {order} DESC) = 1")
            elif " AUTO CDC " in statement:
                raise ValueError(f"{path.name}: cannot read this AUTO CDC flow")
            elif query := re.search(r"CREATE .*?(?:VIEW|TABLE) (\w+).*?\nAS\s(.*)", statement, re.DOTALL):
                selects[query[1]] = re.sub(r"STREAM\((\w+)\)", r"\1", query[2]).replace(
                    "STREAM raw_events WITH (SKIPCHANGECOMMITS)", "raw_events")
    return {table: selects[table] for table in TABLES}


SELECTS = read_selects()
LIFECYCLE = """SELECT subscription_id, event_type, to_status, to_plan_id, mrr_delta, mrr
    FROM fact_subscription_lifecycle ORDER BY subscription_id, event_number"""
PLANS = "SELECT plan_id, kafka_offset, is_deleted FROM plans ORDER BY plan_id"
PROBLEMS = "SELECT problem, kafka_offset FROM bad_events ORDER BY kafka_offset"
MISSING_PRICES = "SELECT event_type, mrr_delta IS NULL FROM fact_subscription_lifecycle ORDER BY event_number"


def event(op, table, lsn, before=None, **row):
    before, after = (row, None) if op == "d" else (before, row)
    return {"op": op, "source": {"table": table, "lsn": lsn, "ts_ms": 1790000000000}, "before": before, "after": after}


def plan(op, lsn, plan_id, billing_period="monthly", price_cents=2000):
    row = {"plan_id": plan_id, "billing_period": billing_period, "price_cents": price_cents}
    return event(op, "plans", lsn, before=row if op == "u" else None, **row)


def subscription(op, lsn, status, plan_id=2, customer_id=5, subscription_id=7, was=None):
    """`was` is the status, or the (status, plan) before an update."""
    row = {"subscription_id": subscription_id, "customer_id": customer_id, "plan_id": plan_id, "status": status}
    old_status, old_plan = was if isinstance(was, tuple) else (was, plan_id)
    return event(op, "subscriptions", lsn, before={**row, "status": old_status, "plan_id": old_plan} if was else None, **row)


START = [plan("r", 100, 1, "annual", 10000), plan("r", 100, 2), event("r", "customers", 100, customer_id=5)]

# name: (query, events, expected rows)
CASES = {
    "repeated, replayed and out-of-order changes": (PLANS, [
        plan("u", 100, 1), plan("r", 100, 1),                       # a change at the same position as the snapshot
        plan("c", 200, 2), plan("d", 300, 2), plan("c", 200, 2),    # an old insert arrives again after the delete
        plan("c", 400, 3), plan("c", 400, 3),                       # the same change twice
        plan("d", 500, 4), plan("c", 500, 5),                       # plan 4 becomes plan 5
    ], [(1, 0, False), (2, 3, True), (3, 5, False), (4, 7, True), (5, 8, False)]),

    "first change at the snapshot position, plan and status change together": (LIFECYCLE, START + [
        subscription("u", 100, "past_due", plan_id=2, was=("active", 1)), subscription("r", 100, "active", plan_id=1),
    ], [(7, "opening_balance", "active", 1, "8.3333333333", "8.3333333333"),
        (7, "upgraded", "active", 2, "11.6666666667", "20"),
        (7, "past_due", "past_due", 2, "0", "20")]),

    "a whole life, on a plan that is deleted later": (LIFECYCLE, START + (LIFE := [
        subscription("c", 101, "trial"), subscription("u", 102, "expired", was="trial"),
        subscription("u", 103, "active", was="expired"), subscription("u", 104, "active", plan_id=1, was=("active", 2)),
        subscription("u", 105, "canceled", plan_id=1, was="active"), subscription("u", 106, "active", was=("canceled", 1)),
        subscription("u", 107, "past_due", was="active"), subscription("u", 108, "active", was="past_due"),
        subscription("d", 109, "active"), plan("d", 110, 2),
    ]), (STEPS := [(7, "trial_started", "trial", 2, "0", "0"), (7, "trial_expired", "expired", 2, "0", "0"),
        (7, "activated", "active", 2, "20", "20"), (7, "downgraded", "active", 1, "-11.6666666667", "8.3333333333"),
        (7, "canceled", "canceled", 1, "-8.3333333333", "0"), (7, "reactivated", "active", 2, "20", "20"),
        (7, "past_due", "past_due", 2, "0", "20"), (7, "payment_recovered", "active", 2, "0", "20"),
        (7, "canceled", "deleted", 2, "-20", "0")])),

    "the same life, everything twice and backwards": (LIFECYCLE, (START + LIFE + LIFE)[::-1], STEPS),

    "a second snapshot, a plan with the same price, and an ended subscription is deleted": (LIFECYCLE, START + [
        plan("r", 100, 3), subscription("c", 101, "active"), subscription("r", 150, "active"),
        subscription("u", 160, "active", plan_id=3, was=("active", 2)), subscription("u", 170, "canceled", plan_id=3, was="active"),
        subscription("d", 180, "canceled", plan_id=3),
    ], [(7, "activated", "active", 2, "20", "20"), (7, "canceled", "canceled", 3, "-20", "0")]),

    "good events are not bad events": (PROBLEMS, START + LIFE, []),

    "bad events": (PROBLEMS, [
        {}, subscription("c", 101, "paused"), subscription("c", 101, None), subscription("c", 101, "trial", customer_id=None),
        subscription("u", 101, "active"), plan("c", 101, 3, "weekly"), plan("c", 101, 3, price_cents=None),
        event("t", "plans", 101, plan_id=1, billing_period="annual", price_cents=1),
    ], [("incomplete_event", 0), ("unknown_status", 1), ("unknown_status", 2), ("incomplete_event", 3), ("incomplete_event", 4),
        ("unknown_price", 5), ("unknown_price", 6), ("incomplete_event", 7)]),

    "a plan that never arrived gives no MRR instead of a wrong one": (MISSING_PRICES, START + [
        subscription("c", 101, "active"), subscription("u", 102, "active", plan_id=99, was=("active", 2)),
    ], [("activated", False), ("plan_changed", True)]),
}


def statement(query, events):
    rows = ", ".join(f"({offset}L, '{json.dumps(e)}', 'file')" for offset, e in enumerate(events))
    tables = [f"raw_events AS (SELECT * FROM VALUES {rows} AS t(kafka_offset, event, file_name))"]
    tables += [f"{table} AS (\n{select}\n)" for table, select in SELECTS.items()]
    return "WITH " + ",\n".join(tables) + "\n" + query


def plain(value):
    """The tool may return numbers and booleans as text."""
    text = str(value).lower()
    return Decimal(text) if re.fullmatch(r"-?\d+(\.\d+)?(e-?\d+)?", text) else text


def main():
    with tempfile.TemporaryDirectory() as folder:
        files = []
        for number, (query, events, _) in enumerate(CASES.values()):
            files.append(pathlib.Path(folder, f"{number}.sql"))
            files[-1].write_text(statement(query, events), encoding="utf-8")
        results = json.loads(databricks("experimental", "aitools", "tools", "query", "--output=json",
                                        *[f"--file={file}" for file in files], stdout=subprocess.PIPE))
    assert len(results) == len(CASES)
    for (name, (_, _, expected)), result in zip(CASES.items(), results):
        assert not result.get("error"), f"{name}: {result['error']}"
        found = [tuple(map(plain, row)) for row in result.get("rows") or []]
        expected = [tuple(map(plain, row)) for row in expected]
        assert found == expected, f"{name}:\n  found    {found}\n  expected {expected}"
        print("OK ", name)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
