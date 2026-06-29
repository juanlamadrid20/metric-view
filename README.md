# Metric View Wrapper Strategy — Project Summary

## Objective

Determine the optimal pattern for exposing Databricks **metric views** to downstream consumers (Power BI, Tableau, JDBC clients) that cannot issue `MEASURE()` calls directly.

The central question: **does each time-based roll-up grain (MTD / WTD / YTD) require its own wrapper view, or can one metric view serve all grains through a single wrapper?**

---

## Context

Metric views define reusable business metrics (measures + dimensions) in Unity Catalog. External BI tools connect via SQL and need plain columns — they cannot use `MEASURE()` syntax. A **wrapper view** translates `MEASURE()` aggregations into standard columns.

The risk: a naive approach creates one wrapper view per grain per metric view, causing **object proliferation** — more views to govern, grant, version, and monitor.

---

## Approaches Tested

### Approach A — Time-Filter Wrapper Views

The base metric view (`sales_mv`) holds raw daily measures. Each reporting grain gets a dedicated wrapper view that applies a `WHERE date >= date_trunc(...)` filter.

```
sales_mv
├── sales_mv_mtd_region_wv   (MTD by region)
├── sales_mv_wtd_region_wv   (WTD by region)
├── sales_mv_ytd_region_wv   (YTD by region)
└── sales_mv_all_periods_wv  (combined UNION ALL — 3 scans)
```

**UC objects:** 1 metric view + 4 wrapper views = **5 total**

### Approach B — Window Measures

MTD / WTD / YTD are defined as `window` measures inside the metric view (`sales_windowed_mv`) using `cumulative` range + `current` partition + `semiadditive: last`. A single wrapper view exposes all three grains as columns.

```
sales_windowed_mv
└── sales_windowed_mv_all_periods_wv  (YTD + MTD + WTD as columns)
```

**UC objects:** 1 metric view + 1 wrapper view = **2 total**

---

## Validation

Cross-validated YTD totals from both approaches across all 4 regions:

| Region | Approach A (YTD) | Approach B (YTD) | Abs Diff | Result |
|---|---|---|---|---|
| Continental Europe | 1,014,959.27 | 1,014,959.27 | 0 | MATCH |
| Japan | 6,449.27 | 6,449.27 | 0 | MATCH |
| North America | 970,250.00 | 970,250.00 | 0 | MATCH |
| United Kingdom | 1,179,643.22 | 1,179,643.22 | 0 | MATCH |

**Result: numerically identical.** Window measures are a safe structural replacement for dedicated time-filter wrappers.

---

## Fan-Out Comparison

| | Approach A | Approach B |
|---|---|---|
| Metric views | 1 | 1 |
| Wrapper views | 3–4 | 1 |
| Total UC objects | 4–5 | 2 |
| Scans per cross-grain query | 3 (UNION ALL) | 1 |
| `MEASURE()` needed by consumer | No (wrappers) | No (wrapper) |
| Grain flexibility | Fixed per wrapper | All grains always present |

---

## Recommendation

**Default to Approach B (window measures)** for new metric view deployments when:

- Minimising object proliferation is a priority
- All grains share the same access policy — one `GRANT` covers everything
- Power BI model prefers wide tables (YTD / MTD / WTD as columns, not separate tables)

**Use Approach A (dedicated wrappers)** when:

- Each grain requires its own UC permissions or row-level security
- Downstream teams want a single-purpose view with no extra columns
- The consumer tool requires pre-filtered, single-grain result sets

---

## Notebook Inventory

Run in this order:

| # | Notebook | Purpose |
|---|---|---|
| 0 | `0-Metric-View-Dataset` | Creates synthetic tables: `dim_date`, `fact_sales` |
| 1 | `1-Metric View Wrapper Tests` | Defines `sales_mv` (base metric view) + Approach A wrapper views |
| 2 | `2-Metric View Roll-Up Grain Analysis` | Defines `sales_windowed_mv` (window measures) + Approach B wrapper + cross-validation |
| 3 | `3-Client-Queries` | End-user query guide: syntax rules, both approaches side-by-side, anti-patterns |

---

## Parameterization

All notebooks are parameterized with `catalog` and `schema` widgets (defaults: `juan_azure` / `mv_wrapper_testing`). To run in a different workspace or environment, set the widget values before execution.

- **SQL notebooks (0, 1, 3):** Use `IDENTIFIER(:catalog || '.' || :schema || '.table_name')` syntax
- **Python cells (notebook 2):** Use `dbutils.widgets.get("catalog")` with f-string interpolation

---

## Key Syntax Rules for Metric Views

1. Never `SELECT *` — list dimensions and wrap measures in `MEASURE()`
2. `GROUP BY ALL` is required when any `MEASURE()` appears
3. Backtick all column names: `` `region` ``, `` `date` ``
4. Use `date_trunc()` for time grouping — never `YEAR()` / `MONTH()`
5. Arithmetic outside: `MEASURE(a) / MEASURE(b)` — never `MEASURE(a / b)`
6. Wrapper views (`_wv` suffix) are plain SQL — no `MEASURE()` or `GROUP BY ALL` needed

