# Subscription CDC Pipeline on Databricks

[![check](https://github.com/Chain361/subscription-cdc-databricks/actions/workflows/check.yml/badge.svg?branch=main)](https://github.com/Chain361/subscription-cdc-databricks/actions/workflows/check.yml)

Turns a subscription company's live Postgres database into Databricks tables that teams can trust, and proves that the
numbers are correct. CDC (change data capture) means that every insert, update and delete is copied, not only the latest state.

It runs for free: Postgres and Kafka in Docker on your computer, the tables on
[Databricks Free Edition](https://www.databricks.com/learn/free-edition).

## Questions it answers

Three source tables: `customers`, `subscriptions`, `plans`.

| Team    | Question                                                                            | Answered by                                                   |
| ------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Support | What are this customer's details, plan and status now?                              | `customers_current`, `subscriptions_current`, `plans_current` |
| Product | How do subscriptions move between trial, active, upgraded, downgraded and canceled? | `fact_subscription_lifecycle`                                 |
| Finance | What is MRR (monthly recurring revenue), and what changed it?                       | `fact_subscription_lifecycle`                                 |

Out of scope: invoices, payments and refunds, so no billed or collected revenue.

## Demo

One customer, from Postgres to the three teams' answers. This is a recording of a real run of `demo.py`.
Only the waiting is shortened: the run took about 4 minutes.

![Recorded run of demo.py: a customer signs up, pays, upgrades and cancels, and MRR matches Postgres each time](demo.svg)

## How it works

```mermaid
flowchart TB
    subgraph local["Your computer, in Docker"]
        direction LR
        generator["<b>generator.py</b><br/>makes changes"] --> postgres[("<b>Postgres</b>")]
        postgres -- "change log" --> debezium["<b>Debezium</b><br/>reads every change"]
        debezium --> kafka["<b>Kafka</b><br/>keeps every change"]
    end

    local --> upload["<b>upload.py</b><br/>sends the new changes as files and runs the pipeline"]
    upload --> databricks

    subgraph databricks["Databricks, all described in databricks.yml"]
        direction LR
        landing[/"<b>landing</b><br/>folder for files"/] --> raw["<b>Bronze: raw_events</b><br/>every event as it arrived"]
        raw --> silver["<b>Silver: 3 current tables</b><br/>what exists now<br/><i>for Support</i>"]
        raw --> gold["<b>Gold: fact_subscription_lifecycle</b><br/>every step and its MRR<br/><i>for Product and Finance</i>"]
        raw --> bad["<b>bad_events</b><br/>skipped, with the reason"]
    end
```

1. **Debezium** reads the Postgres change log, so it also sees deletes. Kafka keeps every change.
2. **`upload.py`** sends the file first and saves its position in Kafka second. A crash can repeat changes, but never lose them.
3. **Silver and Gold** read only the new events. They order changes by their position in the Postgres log (LSN), and each change
   has its own key, so repeated or late events cannot change the result.
4. **Prices** are added when someone asks: `fact_subscription_lifecycle` is a view that adds the MRR to the stored steps.

The tables are one Databricks declarative pipeline: the files in `pipeline/` describe the tables, and Databricks works out the order.
To see the live graph and how tables depend on each other, open **Jobs & Pipelines > subscription-cdc** in Databricks.

## Run it

You need [Docker](https://docs.docker.com/get-docker/), [uv](https://docs.astral.sh/uv/), the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) (version 1.32 or newer) and a Databricks Free Edition workspace.
Docker needs about 3 GB of memory. The commands are for PowerShell.

1. Sign in to Databricks. Use the address of your own workspace.

   ```powershell
   databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile subscription-cdc
   $env:DATABRICKS_CONFIG_PROFILE = "subscription-cdc"
   ```

   The second line counts only for this terminal window. In bash, use `export DATABRICKS_CONFIG_PROFILE=subscription-cdc`.

2. Start Postgres, Kafka and Debezium.

   ```powershell
   docker compose up -d
   ```

3. Create the schema, the folder and the pipeline on Databricks. This makes a schema called `subscription_cdc` in the `workspace` catalog.

   ```powershell
   databricks bundle deploy
   ```

4. Make 100 changes in Postgres.

   ```powershell
   docker compose run --rm generator --events 100
   ```

5. Send them to Databricks and update the tables. This takes 1 to 2 minutes. Run it again whenever you want newer data.

   ```powershell
   uv run upload.py
   ```

6. Follow one customer through everything.

   ```powershell
   uv run demo.py
   ```

### Live mode

```powershell
uv run upload.py --follow
```

This keeps sending changes and keeps the pipeline running, until you press Ctrl+C. A change in Postgres is
usually in the tables about 20 seconds later, and at most about 30 (measured with 2 changes per second).

- **It uses the free daily quota the whole time**, and no other pipeline can run in your workspace. Use it for short demos.
- When you stop it, one normal update follows, so nothing is left behind.
- If your computer crashes, the pipeline keeps running. Run `uv run upload.py` once to stop it, or stop it in Databricks:
  **Jobs & Pipelines > subscription-cdc-live**, pause it and cancel its run.
- `bad_events` is filled, but the alarm waits until you stop.

### Pause or delete

`docker compose stop` pauses the containers and keeps the data.

To delete everything, run both commands. Never delete only the containers: a new Postgres would not match the tables on Databricks.

```powershell
databricks bundle destroy
docker compose down -v
```

## Try a change safely

The `test` target in `databricks.yml` is a second, separate copy of the Databricks side: its own schema (`subscription_cdc_test`),
folder and pipeline. It gets the same changes from Kafka, so you can try new SQL without touching the real tables.

1. Choose the test copy. This counts for every command in this terminal window, until you close it or do step 4.

   ```powershell
   $env:DATABRICKS_BUNDLE_TARGET = "test"
   ```

2. Edit the SQL in `pipeline/`, then deploy and check it. The check compares the test tables with Postgres.

   ```powershell
   databricks bundle deploy
   uv run check_tables.py
   ```

3. Repeat step 2 until all checks pass.
4. Go back to the real tables, and deploy the change there.

   ```powershell
   Remove-Item Env:DATABRICKS_BUNDLE_TARGET
   databricks bundle deploy
   uv run upload.py
   ```

`upload.py` prints the folder it sends to, so you can see which copy you are using. Both copies share one Postgres and the same daily limit.
You can delete the test copy at any time. The next deploy builds it again, and it gets every change from the start:

```powershell
databricks bundle destroy -t test
```

## Ask the questions

Run these in the Databricks SQL editor.

**Support: what are this customer's details, plan and status now?**

```sql
SELECT c.customer_id, c.name, c.email, c.country, p.name AS plan, p.billing_period, s.status, s.updated_at AS last_change
FROM workspace.subscription_cdc.customers_current c
LEFT JOIN workspace.subscription_cdc.subscriptions_current s ON s.customer_id = c.customer_id
LEFT JOIN workspace.subscription_cdc.plans_current p ON p.plan_id = s.plan_id
WHERE c.customer_id = 4
```

**Product: how did subscriptions move this month?**

```sql
SELECT coalesce(from_status, 'new') AS from_status, to_status, event_type, count(*) AS subscriptions
FROM workspace.subscription_cdc.fact_subscription_lifecycle
WHERE changed_at >= date_trunc('month', current_date())
GROUP BY ALL
ORDER BY subscriptions DESC
```

**Finance: what is MRR now?** For MRR at an earlier moment, add `WHERE changed_at < '2027-01-01'`.
`steps_without_price` must be 0. Otherwise a plan is missing and MRR is incomplete.

```sql
SELECT cast(sum(mrr_delta) AS decimal(18, 2)) AS mrr, count_if(mrr_delta IS NULL) AS steps_without_price
FROM workspace.subscription_cdc.fact_subscription_lifecycle
```

**Finance: what changed MRR this month?**

```sql
SELECT event_type, count(*) AS steps, cast(sum(mrr_delta) AS decimal(18, 2)) AS mrr_change
FROM workspace.subscription_cdc.fact_subscription_lifecycle
WHERE changed_at >= date_trunc('month', current_date())
GROUP BY event_type
ORDER BY mrr_change DESC
```

## Monitoring

Databricks emails whoever deployed the project when an update of the real tables fails. The test copy sends no emails.
To see what failed, open **Jobs & Pipelines > subscription-cdc** in Databricks.

If it is `bad_events_alarm`, some events were skipped and **MRR can be incomplete**. Everything else is up to date. To fix it:

1. See what was skipped and why: `SELECT * FROM workspace.subscription_cdc.bad_events`.
2. Decide how such an event should count, change the SQL in `pipeline/` and deploy it.
3. Calculate Silver and Gold again from Bronze, which keeps every event:

   ```powershell
   databricks bundle run subscription_cdc --full-refresh "customers plans subscriptions lifecycle_steps bad_events"
   ```

`check_tables.py` sends a bad event on purpose, so running it on the real tables sends one email too.

## MRR rules

MRR here means **contracted** MRR: what subscriptions should pay per month, not what was billed.

- A monthly plan counts for its full price, an annual plan for a twelfth of it.
- Trial, expired and canceled subscriptions count as 0.
- Past-due subscriptions count until they are canceled.
- One currency. No discounts or seat counts.
- Plan prices are never edited. A new price is a new plan. Postgres refuses anything else.

| `event_type`                    | When                                                                           | MRR change             |
| ------------------------------- | ------------------------------------------------------------------------------ | ---------------------- |
| `opening_balance`               | The subscription already existed when the first copy was taken                 | Its MRR at that moment |
| `trial_started`                 | A trial starts                                                                 | 0                      |
| `trial_expired`                 | A trial ends without a payment                                                 | 0                      |
| `activated`                     | First payment, also after an expired trial                                     | + its MRR              |
| `upgraded`, `downgraded`        | A paying subscription moves to a plan with a higher or lower **monthly** price | The difference         |
| `past_due`, `payment_recovered` | A payment fails, or arrives after all                                          | 0                      |
| `canceled`                      | The subscription is canceled, or deleted while it was still live               | − its MRR              |
| `reactivated`                   | It returns after a cancellation                                                | + its MRR              |

## How we know it is correct

**On every update**, the pipeline checks each event:

| Problem                                                                              | What happens                                               |
| ------------------------------------------------------------------------------------ | ---------------------------------------------------------- |
| A line in a file cannot be read                                                      | The update stops, and the file is read again next time     |
| An event is incomplete, or has an unknown subscription status, billing period or price | It goes to `bad_events` with the reason, and the alarm fails |
| The plan of a paying subscription is missing                                         | Its MRR is empty, never a wrong number                     |

**On demand**, three checks try to break the pipeline. Run them one at a time: `uv run check_upload.py`, and so on.

| Check             | What it proves                                                                                                                                                        | Takes            |
| ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------- |
| `check_upload.py` | No change is lost when `upload.py` or Debezium crashes. Runs without Databricks                                                                                       | About 1 minute   |
| `check_sql.py`    | The SQL handles rare cases, on made-up events. Never touches a table                                                                                                   | Under 1 minute   |
| `check_tables.py` | On the real tables: every Silver row, every subscription and total MRR match Postgres. Replaying old events changes nothing. A bad event is skipped and raises the alarm | 5 to 7 minutes   |

`check_upload.py` and `check_tables.py` add made-up changes to Postgres.

**On every change to the code**, GitHub runs `check_upload.py` on its own computers. It has no Databricks login, so it does not test the
SQL: run the other two checks yourself after changing anything in `pipeline/`.

## Decisions

| Decision                                                  | Why                                                                         | Downside we accept                                              |
| --------------------------------------------------------- | --------------------------------------------------------------------------- | --------------------------------------------------------------- |
| Postgres and Kafka run on your computer                   | Free, and nothing to keep running in a cloud                                | The computer must be on to send changes                         |
| Changes travel as files that `upload.py` sends            | Databricks never needs to reach a database on your computer                 | Tables are updated only while `upload.py` runs                  |
| All changes go through one Kafka topic with one partition | Keeps them in order, so a subscription never arrives before its customer    | One reader at a time. Plenty for this size                      |
| Bronze keeps each event as text                           | A new column in Postgres cannot break loading                               | The next table has to unpack the text                           |
| Order by log position, not by `updated_at`                | Two updates can have the same time                                          | None that matters here                                          |
| A bad event is skipped, with an alarm                     | One bad event does not block all other data                                 | MRR can be incomplete until someone fixes it                    |
| Silver and Gold only read new events                      | An update costs about the same when the history grows                       | A changed rule needs a full recalculation                       |
| Prices are added when someone asks                        | A new plan and its first subscription can arrive in any order               | Each MRR question reads all steps                               |
| Deleted rows stay in Silver, marked and hidden            | An old event that arrives late cannot bring them back                       | Deleted customers' details stay in `customers` and in Bronze    |
| Postgres checks that customers and plans exist            | It refuses a subscription without them, and Kafka keeps the order           | Databricks does not check it again                              |

Limits to know about:

- If Debezium stops during its very first copy of the database, changes made meanwhile can be missed. Delete everything and start again.
- Each table is updated by itself, so for a few seconds they can show different moments.
- Free Edition has a [daily limit](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). When it is reached, nothing
  runs for the rest of the day, in extreme cases the rest of the month. The data is kept.

## Files

| File                                                 | What it is                                                 |
| ---------------------------------------------------- | ---------------------------------------------------------- |
| `databricks.yml`                                     | Everything the project owns on Databricks                  |
| `pipeline/`                                          | The SQL and the rules                                      |
| `docker-compose.yml`, `connector.json`, `schema.sql` | Postgres, Kafka and Debezium                               |
| `upload.py`                                          | Sends new changes to Databricks and updates the tables     |
| `generator.py`                                       | Makes realistic changes in Postgres                        |
| `demo.py`                                            | Follows one customer                                       |
| `check_*.py`                                         | The checks                                                 |
| `.github/workflows/check.yml`                        | What GitHub runs on every change                           |
