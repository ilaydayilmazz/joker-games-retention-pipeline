# Mobile Game Retention Pipeline (Dagster + dbt + DuckDB)

A small modern-data-stack pipeline that measures **D1 / D3 / D7 player retention** for four mobile game apps.

It grew out of a data analyst case study I worked on for a mobile games company. The data here is **synthetic**: it copies the structure of the case (app_id 11, 12, 14, 16; all installs on 2025-03-01; sessions up to 2025-03-16) but none of the company's real data.

## What it does

```
raw.installs, raw.sessions    (Dagster Python assets → load into the warehouse)
          │
          ▼
stg_installs, stg_sessions    (dbt staging: type casting, cleaning → views)
          │
          ▼
fct_user_days                 (dbt: one row per user × active day, with day_n)
          │
          ▼
mart_retention                (dbt: D1/D3/D7 retention per app)
          │
          ▼
retention_report              (Dagster: CSV + preview table in the UI)
```

| Tool | Role in this project |
|---|---|
| **Dagster** | Orchestrates every step as one asset graph, with a daily 06:00 (London time) schedule |
| **dbt** | SQL transformations plus 7 data tests (`not_null`, `unique`, `accepted_values`, `relationships`) |
| **DuckDB** | Local warehouse standing in for Snowflake. `profiles.yml` also has a ready `snowflake` target |

### A note on the retention metric

Retention can be measured against two different denominators, and they give different answers:

- **D0-active users (primary):** only players who actually opened the app on install day. This is the main metric in `mart_retention`.
- **Install cohort (sensitivity check):** every player who installed, including those who never opened the app on D0.

Both are kept side by side so the choice is visible rather than hidden.

## Example output (synthetic data)

| app_id | installs | D0 active | D1 % | D3 % | D7 % | D1 % (install cohort) |
|---|---|---|---|---|---|---|
| 11 | 862 | 794 | 36.90 | 29.60 | 15.49 | 37.12 |
| 12 | 1341 | 1215 | 25.43 | 19.75 | 10.04 | 25.50 |
| 14 | 1258 | 1119 | 48.70 | 33.42 | 19.39 | 49.05 |
| 16 | 1107 | 1007 | 22.34 | 15.89 | 8.24 | 22.04 |

## Project structure

```
├── joker_dagster/definitions.py   # assets, dbt integration, schedule
├── joker_dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml               # dev (DuckDB) + snowflake target
│   └── models/
│       ├── sources.yml
│       ├── schema.yml             # data tests
│       ├── staging/  stg_installs.sql, stg_sessions.sql
│       └── marts/    fct_user_days.sql, mart_retention.sql
├── data/                          # joker.duckdb + retention_report.csv (created on run)
└── requirements.txt
```

## How to run

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Option 1: with the UI at http://localhost:3000 → Assets → "Materialize all"
dagster dev -m joker_dagster.definitions

# Option 2: from the command line in one go
dagster asset materialize -m joker_dagster.definitions --select '*'
```

To try dbt on its own (after the raw tables exist):

```bash
cd joker_dbt
dbt build --profiles-dir .         # run + test
dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .   # lineage graph
```

## Moving to Snowflake

1. `pip install dbt-snowflake`
2. Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER` and `SNOWFLAKE_PASSWORD`
3. Create a `JOKER` database and a `RAW` schema in Snowflake and load the raw tables there (swap `_write_raw` in `definitions.py` for `write_pandas` from `snowflake-connector-python`)
4. `dbt build --profiles-dir . --target snowflake`

The SQL models run unchanged, since `datediff('day', …)` works in both warehouses.

## Related project

[retention-agent](https://github.com/ilaydayilmazz/retention-agent) is an LLM agent that answers retention questions about the same kind of session data in plain language, while a deterministic Python engine does the maths.

## Next steps

- Make `fct_user_days` an **incremental** model
- Add daily **partitions** in Dagster (`DailyPartitionsDefinition`)
- Add a mart for mini-game popularity and rewarded ads
