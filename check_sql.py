"""Runs the pipeline's SQL and rules on made-up events, for the cases that real data rarely or never shows.

Run: uv run check_sql.py   (under a minute; needs DATABRICKS_CONFIG_PROFILE)

It only runs SELECTs on made-up rows. It never reads or changes a table.
"""
import json
import pathlib
import re
import subprocess
import tempfile
from decimal import Decimal

from upload import databricks

TABLES = ["changes", "customers_current", "plans_current", "subscriptions_current", "fact_subscription_lifecycle"]
FILES = {t: pathlib.Path(__file__).with_name("pipeline").joinpath(t + ".sql").read_text(encoding="utf-8") for t in TABLES}
SELECTS = {t: re.split(r"\nAS\s", text, maxsplit=1)[1].rstrip().rstrip(";") for t, text in FILES.items()}
RULES = {f"{t}.{name}": (t, rule) for t, text in FILES.items()
         for name, rule in re.findall(r"CONSTRAINT (\w+) EXPECT \((.*?)\) ON VIOLATION FAIL UPDATE", text, re.DOTALL)}

LIFECYCLE = """SELECT subscription_id, event_type, to_status, to_plan_id, mrr_delta, mrr
    FROM fact_subscription_lifecycle ORDER BY subscription_id, event_number"""
CHANGES = "SELECT row_id, kafka_offset, is_newest FROM changes WHERE source_table = 'plans' ORDER BY kafka_offset"
BROKEN = " UNION ALL ".join(f"SELECT '{name}' AS rule FROM {table} WHERE NOT coalesce({rule}, false) GROUP BY ALL"
                            for name, (table, rule) in RULES.items())


def event(op, table, lsn, **row):
    before, after = (row, None) if op == "d" else (None, row)
    return {"op": op, "source": {"table": table, "lsn": lsn, "ts_ms": 1790000000000}, "before": before, "after": after}


def plan(op, lsn, plan_id, billing_period="monthly", price_cents=2000):
    return event(op, "plans", lsn, plan_id=plan_id, billing_period=billing_period, price_cents=price_cents)


def subscription(op, lsn, status, plan_id=2, customer_id=5, subscription_id=7):
    return event(op, "subscriptions", lsn, subscription_id=subscription_id, customer_id=customer_id, plan_id=plan_id,
                 status=status)


START = [plan("r", 100, 1, "annual", 10000), plan("r", 100, 2), event("r", "customers", 100, customer_id=5)]

# name: (query, events, expected rows)
CASES = {
    "repeated, replayed and out-of-order changes": (CHANGES, [
        plan("u", 100, 1), plan("r", 100, 1),                       # a change at the same position as the snapshot
        plan("c", 200, 2), plan("d", 300, 2), plan("c", 200, 2),    # an old insert arrives again after the delete
        plan("c", 400, 3), plan("c", 400, 3),                       # the same change twice
        plan("d", 500, 4), plan("c", 500, 5),                       # plan 4 becomes plan 5
    ], [(1, 0, True), (1, 1, False), (2, 2, False), (2, 3, True), (3, 5, True), (4, 7, True), (5, 8, True)]),

    "first change at the snapshot position, plan and status change together": (LIFECYCLE, START + [
        subscription("u", 100, "past_due", plan_id=2), subscription("r", 100, "active", plan_id=1),
    ], [(7, "opening_balance", "active", 1, "8.3333333333", "8.3333333333"),
        (7, "upgraded", "active", 2, "11.6666666667", "20"),
        (7, "past_due", "past_due", 2, "0", "20")]),

    "a whole life, on a plan that is deleted later": (LIFECYCLE, START + [
        subscription("c", 101, "trial"), subscription("u", 102, "expired"), subscription("u", 103, "active"),
        subscription("u", 104, "active", plan_id=1), subscription("u", 105, "canceled", plan_id=1),
        subscription("u", 106, "active"), subscription("u", 107, "past_due"), subscription("u", 108, "active"),
        subscription("d", 109, "active"), plan("d", 110, 2),
    ], [(7, "trial_started", "trial", 2, "0", "0"), (7, "trial_expired", "expired", 2, "0", "0"),
        (7, "activated", "active", 2, "20", "20"), (7, "downgraded", "active", 1, "-11.6666666667", "8.3333333333"),
        (7, "canceled", "canceled", 1, "-8.3333333333", "0"), (7, "reactivated", "active", 2, "20", "20"),
        (7, "past_due", "past_due", 2, "0", "20"), (7, "payment_recovered", "active", 2, "0", "20"),
        (7, "canceled", "deleted", 2, "-20", "0")]),

    "good events break no rule": (BROKEN, START + [subscription("r", 100, "trial")], []),

    "an event that is not a change": (BROKEN, START + [{}], ["changes.complete_event", "changes.known_status"]),
    "a status nobody decided on": (BROKEN, START + [subscription("c", 101, "paused")], ["changes.known_status"]),
    "no status": (BROKEN, START + [subscription("c", 101, None)], ["changes.known_status"]),
    "a customer that never arrived": (BROKEN, START + [subscription("c", 101, "trial", customer_id=99)],
        ["fact_subscription_lifecycle.known_customer", "subscriptions_current.known_customer"]),
    "a paying subscription moves to a plan that never arrived": (BROKEN, START + [
        subscription("c", 101, "active"), subscription("u", 102, "active", plan_id=99),
    ], ["fact_subscription_lifecycle.known_mrr", "fact_subscription_lifecycle.known_plan",
        "subscriptions_current.known_plan"]),
    "a billing period nobody decided on": (BROKEN, START + [
        plan("c", 101, 3, "weekly"), subscription("c", 102, "active", plan_id=3),
    ], ["fact_subscription_lifecycle.known_mrr"]),
}


def statement(query, events):
    rows = ", ".join(f"({offset}L, '{json.dumps(e)}')" for offset, e in enumerate(events))
    tables = [f"raw_events AS (SELECT * FROM VALUES {rows} AS t(kafka_offset, event))"]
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
    for (name, (query, _, expected)), result in zip(CASES.items(), results):
        assert not result.get("error"), f"{name}: {result['error']}"
        found = [tuple(map(plain, row)) for row in result.get("rows") or []]
        if query == BROKEN:
            found, expected = sorted(found), [(rule,) for rule in expected]
        expected = [tuple(map(plain, row)) for row in expected]
        assert found == expected, f"{name}:\n  found    {found}\n  expected {expected}"
        print("OK ", name)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
