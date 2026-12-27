"""Follows one customer from Postgres to the answers for Support, Product and Finance.

Run: uv run demo.py   (about 4 minutes; needs the same things as upload.py, and nothing else may change Postgres)
"""
import time

import upload
from check_tables import POSTGRES_MRR, position, query, sql, update_tables, wait_for_change


def say(text=""):
    print(text, flush=True)


def show(columns, rows):
    table = [columns, *rows]
    widths = [max(len(line[i]) for line in table) for i in range(len(columns))]
    for line in table:
        say("    " + "  ".join(cell.ljust(width) for cell, width in zip(line, widths)).rstrip())


def update():
    started = time.time()
    update_tables()
    say(f"... upload.py sent the changes and updated the tables in {time.time() - started:.0f} seconds")


def main():
    pipeline = upload.find_pipeline()
    schema = f"{pipeline['catalog']}.{pipeline['schema']}"
    gold = f"{schema}.fact_subscription_lifecycle"

    def compare_mrr():
        say(f"    Gold:      {query(f'SELECT cast(sum(mrr_delta) AS decimal(18, 2)) FROM {gold}')[0][0][0]}")
        say("    Postgres:  " + sql(f"SELECT round(sum({POSTGRES_MRR}), 2) FROM subscriptions s JOIN plans p USING (plan_id)").strip())

    first, end = position()
    if first < end:
        update_tables()  # start with nothing waiting

    say("SUBSCRIPTION CDC PIPELINE: one customer, from the database to the answers")
    say("\n1. MRR before we start")
    compare_mrr()

    say("\n2. In Postgres: Ana signs up, starts a Basic trial, pays, moves to Pro, and misses a payment")
    customer = int(sql("""INSERT INTO customers (name, email, country) VALUES ('Ana Demo', 'ana@example.com', 'FR')
        RETURNING customer_id"""))
    plan = "(SELECT min(plan_id) FROM plans WHERE name = '{}' AND billing_period = 'monthly')"
    sql(f"INSERT INTO subscriptions (customer_id, plan_id, status) VALUES ({customer}, {plan.format('Basic')}, 'trial')")
    for change in ("status = 'active'", f"plan_id = {plan.format('Pro')}", "status = 'past_due'"):
        sql(f"UPDATE subscriptions SET {change}, updated_at = now() WHERE customer_id = {customer}")
    wait_for_change("u", customer_id=customer, status="past_due")
    update()

    say("\n3. Support: what are this customer's details, plan and status now?")
    support = f"""SELECT c.name, c.email, p.name, p.billing_period, s.status FROM {schema}.customers_current c
        JOIN {schema}.subscriptions_current s ON s.customer_id = c.customer_id
        JOIN {schema}.plans_current p ON p.plan_id = s.plan_id WHERE c.customer_id = {customer}"""
    show(["name", "email", "plan", "billing_period", "status"], query(support)[0])

    say("\n4. Product: how did the subscription move?")
    columns = ["step", "event_type", "from_status", "to_status", "mrr_change"]
    movement = f"""SELECT event_number, event_type, coalesce(from_status, '-'), to_status, cast(mrr_delta AS decimal(18, 2))
        FROM {gold} WHERE customer_id = {customer} ORDER BY event_number"""
    show(columns, query(movement)[0])

    say("\n5. Finance: what is MRR now? Ana added 30.00, and the late payment changed nothing")
    compare_mrr()

    say("\n6. In Postgres: Ana cancels, then her customer row is deleted")
    sql(f"UPDATE subscriptions SET status = 'canceled', updated_at = now() WHERE customer_id = {customer}")
    sql(f"DELETE FROM subscriptions WHERE customer_id = {customer}; DELETE FROM customers WHERE customer_id = {customer}")
    wait_for_change("d", customer_id=customer, name="Ana Demo")
    update()

    say(f"\n7. Support finds {len(query(support)[0])} rows. Product still sees the history")
    show(columns, query(movement)[0])
    say("\n8. Finance: MRR is back where it started")
    compare_mrr()


if __name__ == "__main__":
    main()
