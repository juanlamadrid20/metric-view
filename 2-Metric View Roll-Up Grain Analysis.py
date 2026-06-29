# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Framing: Two Approaches to Time-Based Roll-Ups
# MAGIC %md
# MAGIC ## Time-Based Roll-Up Grain Strategy: Metric Views → Power BI
# MAGIC
# MAGIC The central question is whether MTD / WTD / YTD each require a dedicated wrapper view, or whether a metric view can express all grains in a single object — avoiding one-to-many fan-out.
# MAGIC
# MAGIC Two approaches are tested against the same synthetic dataset (configured via `catalog` and `schema` widgets):
# MAGIC
# MAGIC **Approach A — Time-filter wrapper views** *(built in `1-Metric View Wrapper Tests`; requires `0-Metric-View-Dataset` to have been run first)*  
# MAGIC The base metric view holds raw daily data. Each grain gets a dedicated wrapper view that applies a `WHERE date >= date_trunc(...)` predicate before aggregating by region.
# MAGIC - Fan-out: **1 metric view → N wrapper views** (one per grain, plus an optional combined wrapper)
# MAGIC - Clear, explicit SQL per grain; easy to read and govern separately
# MAGIC - Object count grows proportionally with reporting requirements
# MAGIC
# MAGIC **Approach B — Window measures baked into the metric view**  
# MAGIC MTD / WTD / YTD are defined as `window` measures inside the metric view using `cumulative` + `current` constraints. A single wrapper view (or zero) exposes all three grains simultaneously.
# MAGIC - Fan-out: **1 metric view → 1 wrapper view** (all grains in one object)
# MAGIC - Metric view is the single source of truth; consumers query one object
# MAGIC - Requires understanding of `semiadditive: last` collapse behaviour when period dimensions are not in GROUP BY
# MAGIC
# MAGIC This notebook validates whether Approach B returns numerically identical results to Approach A, and quantifies the object-count difference.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE WIDGET TEXT catalog DEFAULT 'juan_azure';
# MAGIC CREATE WIDGET TEXT schema DEFAULT 'mv_wrapper_testing';

# COMMAND ----------

# DBTITLE 1,Approach B: Windowed Metric View
# Approach B: bake MTD / WTD / YTD directly as window measures.
# Note: Python-backed notebook cells strip $$ -> $ in stored source,
# so the YAML heredoc delimiter is constructed at runtime via chr(36).
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
fqn = f"{catalog}.{schema}"

_d = chr(36)
_delim = _d + _d  # produces "$" without ever writing $ in cell source

yaml_body = (
    "version: 1.1\n"
    "source: juan_azure.mv_wrapper_testing.fact_sales\n"
    "comment: >\n"
    "  Windowed metric view: MTD/WTD/YTD baked as window measures.\n"
    "  One wrapper view covers all grains, avoiding per-grain proliferation.\n"
    "joins:\n"
    "  - name: date_dim\n"
    "    source: juan_azure.mv_wrapper_testing.dim_date\n"
    "    on: source.date = date_dim.date\n"
    "    cardinality: many_to_one\n"
    "    rely:\n"
    "      at_most_one_match: true\n"
    "dimensions:\n"
    "  - name: date\n"
    "    expr: date\n"
    "    format:\n      type: date\n      date_format: year_month_day\n"
    "  - name: week_start_date\n"
    "    expr: DATE(date_trunc('WEEK', date))\n"
    "    comment: ISO week start (Monday), cast to DATE for clean ordering\n"
    "    format:\n      type: date\n      date_format: year_month_day\n"
    "  - name: month_start_date\n"
    "    expr: DATE(date_trunc('MONTH', date))\n"
    "    format:\n      type: date\n      date_format: year_month_day\n"
    "  - name: year_start_date\n"
    "    expr: DATE(date_trunc('YEAR', date))\n"
    "    format:\n      type: date\n      date_format: year_month_day\n"
    "  - name: region\n    expr: region\n"
    "  - name: product_id\n    expr: product_id\n"
    "  - name: currency\n    expr: currency\n"
    "measures:\n"
    "  - name: daily_sales_usd\n"
    "    expr: SUM(amount_usd)\n"
    "    comment: Base daily total; used to compose window measures below\n"
    "    format:\n      type: currency\n      currency_code: USD\n"
    "      decimal_places:\n        type: exact\n        places: 2\n"
    "  - name: transaction_count\n"
    "    expr: COUNT(1)\n"
    "    format:\n      type: number\n"
    "      decimal_places:\n        type: exact\n        places: 0\n"
    "  - name: ytd_total_sales_usd\n"
    "    expr: SUM(amount_usd)\n"
    "    comment: >\n"
    "      YTD cumulative sales. Window pair: cumulative-by-date restarts each\n"
    "      year_start_date partition. semiadditive:last collapses to final YTD\n"
    "      value when date is not in GROUP BY.\n"
    "    window:\n"
    "      - order: date\n        range: cumulative\n        semiadditive: last\n"
    "      - order: year_start_date\n        range: current\n        semiadditive: last\n"
    "    format:\n      type: currency\n      currency_code: USD\n"
    "      decimal_places:\n        type: exact\n        places: 2\n"
    "  - name: mtd_total_sales_usd\n"
    "    expr: SUM(amount_usd)\n"
    "    comment: Month-to-date cumulative sales, partitioned by calendar month.\n"
    "    window:\n"
    "      - order: date\n        range: cumulative\n        semiadditive: last\n"
    "      - order: month_start_date\n        range: current\n        semiadditive: last\n"
    "    format:\n      type: currency\n      currency_code: USD\n"
    "      decimal_places:\n        type: exact\n        places: 2\n"
    "  - name: wtd_total_sales_usd\n"
    "    expr: SUM(amount_usd)\n"
    "    comment: Week-to-date cumulative sales, partitioned by ISO calendar week.\n"
    "    window:\n"
    "      - order: date\n        range: cumulative\n        semiadditive: last\n"
    "      - order: week_start_date\n        range: current\n        semiadditive: last\n"
    "    format:\n      type: currency\n      currency_code: USD\n"
    "      decimal_places:\n        type: exact\n        places: 2\n"
)

ddl = (
    f"CREATE OR REPLACE VIEW {fqn}.sales_windowed_mv\n"
    "WITH METRICS LANGUAGE YAML AS " + _delim + "\n"
    + yaml_body.replace("juan_azure.mv_wrapper_testing", fqn) + _delim
)
spark.sql(ddl)
print("sales_windowed_mv created")

# COMMAND ----------

# DBTITLE 1,Single Query: All Three Grains Without a Wrapper View
# MAGIC %sql
# MAGIC -- KEY TEST: one SELECT against one metric view returns MTD + WTD + YTD simultaneously.
# MAGIC -- No wrapper views involved. date <= current_date() ensures semiadditive:last
# MAGIC -- collapses each window to today's period-to-date value.
# MAGIC
# MAGIC SELECT
# MAGIC   `region`,
# MAGIC   ROUND(MEASURE(`ytd_total_sales_usd`), 2) AS ytd_sales_usd,
# MAGIC   ROUND(MEASURE(`mtd_total_sales_usd`), 2) AS mtd_sales_usd,
# MAGIC   ROUND(MEASURE(`wtd_total_sales_usd`), 2) AS wtd_sales_usd,
# MAGIC   MEASURE(`transaction_count`)             AS daily_tx_count
# MAGIC FROM IDENTIFIER(:catalog || '.' || :schema || '.sales_windowed_mv')
# MAGIC WHERE `date` <= current_date()
# MAGIC GROUP BY ALL
# MAGIC ORDER BY `region`;

# COMMAND ----------

# DBTITLE 1,Create Single Universal Wrapper View
# MAGIC %sql
# MAGIC -- Approach B wrapper: one view exposes all three period grains for Power BI.
# MAGIC -- Power BI connects via SQL and cannot call MEASURE() directly, so a wrapper
# MAGIC -- view materialises the window-measure aggregations into plain columns.
# MAGIC -- This single view replaces the 3-5 dedicated wrapper views in Approach A.
# MAGIC
# MAGIC CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.' || :schema || '.sales_windowed_mv_all_periods_wv') AS
# MAGIC SELECT
# MAGIC   `region`,
# MAGIC   ROUND(MEASURE(`ytd_total_sales_usd`), 2) AS ytd_sales_usd,
# MAGIC   ROUND(MEASURE(`mtd_total_sales_usd`), 2) AS mtd_sales_usd,
# MAGIC   ROUND(MEASURE(`wtd_total_sales_usd`), 2) AS wtd_sales_usd,
# MAGIC   MEASURE(`transaction_count`)             AS transaction_count
# MAGIC FROM IDENTIFIER(:catalog || '.' || :schema || '.sales_windowed_mv')
# MAGIC WHERE `date` <= current_date()
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM IDENTIFIER(:catalog || '.' || :schema || '.sales_windowed_mv_all_periods_wv') ORDER BY region;

# COMMAND ----------

# DBTITLE 1,Cross-Validate: Approach A vs Approach B
# MAGIC %sql
# MAGIC -- Numeric equivalence check: YTD totals from the dedicated wrapper view (Approach A)
# MAGIC -- must match the window-measure wrapper view (Approach B) to within rounding.
# MAGIC -- A MATCH on every row confirms window measures are a safe drop-in replacement.
# MAGIC
# MAGIC WITH approach_a AS (
# MAGIC   SELECT region,
# MAGIC          ROUND(total_sales_usd, 2)     AS ytd_a,
# MAGIC          transaction_count             AS count_a
# MAGIC   FROM   IDENTIFIER(:catalog || '.' || :schema || '.sales_mv_ytd_region_wv')
# MAGIC ),
# MAGIC approach_b AS (
# MAGIC   SELECT region,
# MAGIC          ytd_sales_usd                 AS ytd_b,
# MAGIC          transaction_count             AS count_b
# MAGIC   FROM   IDENTIFIER(:catalog || '.' || :schema || '.sales_windowed_mv_all_periods_wv')
# MAGIC )
# MAGIC SELECT
# MAGIC   a.region,
# MAGIC   a.ytd_a,
# MAGIC   b.ytd_b,
# MAGIC   ROUND(ABS(a.ytd_a - b.ytd_b), 2)                                     AS abs_diff,
# MAGIC   CASE WHEN ABS(a.ytd_a - b.ytd_b) < 0.02 THEN 'MATCH' ELSE 'MISMATCH' END AS result
# MAGIC FROM approach_a a
# MAGIC JOIN approach_b b ON a.region = b.region
# MAGIC ORDER BY a.region;

# COMMAND ----------

# DBTITLE 1,Fan-Out Comparison: Object Inventory
# MAGIC %sql
# MAGIC -- Side-by-side object count for Approach A vs Approach B across the same 3-grain scenario.
# MAGIC -- Demonstrates whether the metric view pattern is truly one-to-many or can be kept one-to-one.
# MAGIC
# MAGIC SELECT approach, object_type, object_name
# MAGIC FROM VALUES
# MAGIC   -- Approach A: one dedicated wrapper per grain
# MAGIC   ('A — Time-filter wrappers', 'Metric View',  'sales_mv'),
# MAGIC   ('A — Time-filter wrappers', 'Wrapper View', 'sales_mv_mtd_region_wv'),
# MAGIC   ('A — Time-filter wrappers', 'Wrapper View', 'sales_mv_wtd_region_wv'),
# MAGIC   ('A — Time-filter wrappers', 'Wrapper View', 'sales_mv_ytd_region_wv'),
# MAGIC   ('A — Time-filter wrappers', 'Wrapper View', 'sales_mv_all_periods_wv  [combined UNION ALL]'),
# MAGIC   -- Approach B: window measures collapse all grains into one wrapper
# MAGIC   ('B — Window measures',      'Metric View',  'sales_windowed_mv'),
# MAGIC   ('B — Window measures',      'Wrapper View', 'sales_windowed_mv_all_periods_wv  [all 3 grains]')
# MAGIC AS t(approach, object_type, object_name)
# MAGIC ORDER BY approach, object_type DESC, object_name;

# COMMAND ----------

# DBTITLE 1,Findings
# MAGIC %md
# MAGIC ## Findings
# MAGIC
# MAGIC **Does each grain need its own wrapper view?**  
# MAGIC No — Approach B proves it is not mandatory. Window measures (`cumulative` + `current` partition) baked into the metric view let a *single* wrapper view expose YTD, MTD, and WTD as plain columns. Power BI (or any SQL client) reads the wrapper view without ever calling `MEASURE()`.
# MAGIC
# MAGIC **Is the metric view → wrapper view relationship inherently one-to-many?**  
# MAGIC Only if you follow Approach A. With Approach B the ratio is effectively **1 metric view → 1 wrapper view**, regardless of how many period grains are needed.
# MAGIC
# MAGIC **Fan-out comparison**
# MAGIC
# MAGIC | Approach | Metric Views | Wrapper Views | Total UC objects |
# MAGIC |---|---|---|---|
# MAGIC | A — Time-filter, dedicated wrappers | 1 | 3–4 | 4–5 |
# MAGIC | B — Window measures, universal wrapper | 1 | 1 | 2 |
# MAGIC
# MAGIC **When to prefer Approach A (dedicated wrappers)**
# MAGIC * Each grain needs its own UC permissions, row-level security, or governance policy
# MAGIC * Downstream teams want a single-purpose view with no extra columns to ignore
# MAGIC * The consumer is a non-SQL tool that requires pre-filtered result sets
# MAGIC
# MAGIC **When to prefer Approach B (window measures)**
# MAGIC * Minimising object proliferation is a priority (e.g. a large semantic layer with many metrics)
# MAGIC * All grains share the same access policy — one GRANT on the wrapper covers all three
# MAGIC * Power BI model is wide — one table with YTD / MTD / WTD columns is cleaner than three separate tables
# MAGIC
# MAGIC
