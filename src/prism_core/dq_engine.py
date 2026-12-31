"""Declarative DQ engine: evaluate rules, write ops.dq_results + dq_quarantine.

Architecture:
    - Rules come from YAML (configs/client360/dq_rules.yml) — data-driven, not code.
    - Each rule is evaluated against a Spark DataFrame (usually a batch-scoped slice
      of a Bronze/Silver/Gold table).
    - Per-rule outcomes go to ops.dq_results (one row per rule per dataset per batch).
    - Per-row failures go to ops.dq_quarantine (one row per (rule, failing record)).
    - The engine is layer-agnostic — same code runs at Bronze, Silver, and Gold.
    - Idempotent — re-running the same (layer, dataset, batch_id) deletes prior
      rows and re-inserts, so repeat runs don't accumulate duplicates.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional
import hashlib
import json

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, TimestampType,
)

from prism_core.config_loader import ops_table


# ─────────────────────────────────────────────────────────────────────────────
# RunContext — every row written to ops carries the context that produced it.
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class RunContext:
    """Identifies a single DQ evaluation run.

    Carried into every row of ops.dq_results and ops.dq_quarantine so results
    are traceable to the exact run (which config, which batch, when).
    """
    run_id: str                            # UUID per validation run
    batch_id: Optional[str] = None         # logical_batch_id (None for full-mode runs)
    layer: str = "bronze"                  # bronze | silver | gold — distinguishes rows in shared ops tables
    config_path: str = ""                  # path of config used (audit trail)
    generation_mode: str = "incremental"   # full | incremental — captured for audit
    # as_of — snapshot time of this evaluation. Timestamp-only UTC (no tz) so it
    # writes cleanly to Spark TIMESTAMP columns without conversion surprises.
    as_of: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None)
    )


# ─────────────────────────────────────────────────────────────────────────────
# Explicit schemas — used by createDataFrame so types match the Delta tables
# exactly (avoids type-inference mismatches on append).
# ─────────────────────────────────────────────────────────────────────────────
DQ_RESULTS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),           # from RunContext
    StructField("batch_id", StringType(), True),          # nullable — full-mode runs have no batch_id
    StructField("layer", StringType(), False),            # bronze | silver | gold
    StructField("dataset", StringType(), False),          # e.g. txn_ledger
    StructField("table_name", StringType(), False),       # fully-qualified catalog.schema.table
    StructField("rule_id", StringType(), False),          # machine id from dq_rules.yml
    StructField("rule_name", StringType(), False),        # human label
    StructField("rule_category", StringType(), False),    # expression | regex | domain | not_null | range | unique
    StructField("severity", StringType(), False),         # error | warn
    StructField("columns", StringType(), True),           # comma-joined column list
    StructField("rows_checked", LongType(), False),       # rows in scope (after filter)
    StructField("rows_passed", LongType(), False),        # rows_checked - rows_failed
    StructField("rows_failed", LongType(), False),        # rows that failed this rule
    StructField("pass_rate", DoubleType(), False),        # rows_passed / rows_checked (or 1.0 when rows_checked=0)
    StructField("threshold", DoubleType(), False),        # minimum pass rate (from config: dq_thresholds.min_pass_rate)
    StructField("status", StringType(), False),           # PASS | FAIL — per-rule outcome
    StructField("details_json", StringType(), True),      # rule-specific context (the filter used)
    StructField("config_path", StringType(), True),       # from RunContext
    StructField("generation_mode", StringType(), True),   # from RunContext
    StructField("evaluated_at", TimestampType(), False),  # from RunContext.as_of
])

DQ_QUARANTINE_SCHEMA = StructType([
    StructField("quarantine_id", StringType(), False),       # deterministic sha256(batch|dataset|rule|record_hash) — idempotent across re-runs
    StructField("run_id", StringType(), False),              # from RunContext
    StructField("batch_id", StringType(), True),             # nullable
    StructField("layer", StringType(), False),               # bronze | silver | gold
    StructField("dataset", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("rule_id", StringType(), False),             # which rule the row failed
    StructField("rule_name", StringType(), False),
    StructField("rule_category", StringType(), False),
    StructField("column_name", StringType(), True),          # comma-joined column list of the failing rule
    StructField("failure_reason", StringType(), True),       # human-readable text
    StructField("business_key_json", StringType(), True),    # JSON of PK columns for traceability
    StructField("record_payload_json", StringType(), True),  # reserved — currently None (payload could be large)
    StructField("record_hash", StringType(), True),          # from Bronze _record_hash — stable identifier for the row
    StructField("source_file", StringType(), True),          # from Bronze _source_file
    StructField("ingested_at", TimestampType(), True),       # from Bronze _ingested_at
    StructField("quarantined_at", TimestampType(), False),   # when this row was flagged
    StructField("severity", StringType(), False),            # error | warn
    StructField("status", StringType(), False),              # NEW | RESOLVED | IGNORED
])


# ─────────────────────────────────────────────────────────────────────────────
# _pass_condition — translate a rule into a boolean Spark Column
# where True = "row PASSES the rule". Caller inverts for failures.
# ─────────────────────────────────────────────────────────────────────────────
def _pass_condition(rule: dict):
    """Return a Spark Column expression: True = row passes this rule.

    The convention is 'nulls pass' for most rule categories — nullable fields
    shouldn't fail a rule that's about format/domain. Only explicit `not_null`
    rules fail on nulls. This keeps DQ from blocking legitimate missing data
    (e.g. crm_contact.email is nullable per dictionary).
    """
    cat = rule["rule_category"]
    cols = rule.get("columns", [])

    # expression — raw SQL expression; truthy means pass.
    # Used for custom business logic like "amount sign must match txn_type".
    if cat == "expression":
        return F.expr(rule["expression"])

    # regex — column value matches a pattern (or is null → passes).
    # Used for ID format, _record_hash hex format.
    if cat == "regex":
        return F.col(cols[0]).isNull() | F.col(cols[0]).rlike(rule["pattern"])

    # domain — column value is one of the allowed values (or null → passes).
    # Used for enum checks (kyc_status, txn_type, etc.).
    if cat == "domain":
        return F.col(cols[0]).isNull() | F.col(cols[0]).isin(*rule["allowed"])

    # not_null — every listed column must be non-null.
    # Builds an AND of multiple .isNotNull() conditions.
    if cat == "not_null":
        cond = F.lit(True)
        for c in cols:
            cond = cond & F.col(c).isNotNull()
        return cond

    # range — numeric or date value must be within [min, max] bounds.
    # Nulls pass by default (no value to violate bounds). Either bound can be
    # omitted — e.g. only min=0 (non-negative) or only max=today (not future).
    if cat == "range":
        c = F.col(cols[0])
        cond = c.isNull()
        if rule.get("min") is not None:
            cond = cond | (c >= rule["min"])
        if rule.get("max") is not None:
            cond = cond | (c <= rule["max"])
        return cond

    # Unknown category — fail loudly, don't silently skip.
    raise ValueError(f"Unsupported rule_category: {cat}")


# ─────────────────────────────────────────────────────────────────────────────
# _eval_one — evaluate a single rule; return counts + failing DF.
# ─────────────────────────────────────────────────────────────────────────────
def _eval_one(df: DataFrame, rule: dict):
    """Return (rows_checked, rows_passed, rows_failed, failing_df).

    failing_df is None when rows_failed == 0 — avoids building a pointless DF.
    """
    # Optional `filter` scopes the rule to a subset (e.g. only PRIMARY owners,
    # only non-null values). Applied before checking the rule condition.
    scope = rule.get("filter")
    scoped = df.filter(F.expr(scope)) if scope else df
    cat = rule["rule_category"]
    cols = rule.get("columns", [])

    # unique — special-cased; cannot be expressed as a single boolean column
    # because it's a cross-row check (groupBy → count > 1 → join back).
    # Returns rows_checked = scoped row count, rows_failed = all rows participating
    # in duplicate groups (not just the "extra" copies — all copies are flagged).
    if cat == "unique":
        checked = scoped.count()
        dups = scoped.groupBy(*cols).count().filter(F.col("count") > 1)
        dup_groups = dups.count()
        if dup_groups == 0:
            return checked, checked, 0, None
        # Inner-join failing keys back to get all rows that belong to dup groups.
        failing = scoped.join(dups.select(*cols), on=cols, how="inner")
        failed = failing.count()
        return checked, checked - failed, failed, failing

    # All other categories are row-level boolean checks.
    pass_cond = _pass_condition(rule)
    checked = scoped.count()
    failing_df = scoped.filter(~pass_cond)   # ~ inverts the boolean column
    failed = failing_df.count()
    return checked, checked - failed, failed, (failing_df if failed > 0 else None)


# ─────────────────────────────────────────────────────────────────────────────
# _qid — deterministic quarantine_id.
# ─────────────────────────────────────────────────────────────────────────────
def _qid(batch_id, dataset, rule_id, record_hash):
    """Deterministic quarantine_id = first 32 hex chars of sha256(batch|dataset|rule|record_hash).

    Deterministic so re-running the same batch+rule for the same row produces the
    same quarantine_id (idempotency). 32 hex = 128 bits = safe from collision.
    """
    h = hashlib.sha256(
        f"{batch_id or ''}|{dataset}|{rule_id}|{record_hash or ''}".encode()
    )
    return h.hexdigest()[:32]


# ─────────────────────────────────────────────────────────────────────────────
# _delete_existing_batch — idempotency helper.
# ─────────────────────────────────────────────────────────────────────────────
def _delete_existing_batch(spark: SparkSession, config: dict,
                           layer: str, batch_id: str, dataset: str):
    """Wipe prior rows for (layer, dataset, batch_id) so re-runs don't duplicate.

    Uses DeltaTable.delete() with a Delta-predicate condition — much faster
    than loading the whole table and re-writing.

    Scoped by layer + dataset + batch_id because:
      - layer: shared ops tables across Bronze / Silver / Gold
      - dataset: evaluate_rules is called once per dataset in the same run —
        without the dataset filter, each call would wipe prior datasets' rows
      - batch_id: re-running the same batch wipes and re-inserts its own rows
    """
    for tbl in ("dq_results", "dq_quarantine"):
        fq = ops_table(config, tbl)
        # Skip if table doesn't exist yet (first run before ensure_ops_tables).
        if not spark.catalog.tableExists(fq):
            continue
        dt = DeltaTable.forName(spark, fq)
        # Always scope by layer + dataset — Silver batch_id 'full_<ts>' and
        # Bronze 'full_<ts>' can coexist; per-dataset delete avoids wiping other
        # datasets' results from the same batch.
        condition = (F.col("layer") == layer) & (F.col("dataset") == dataset)
        # If batch_id is provided, also filter by it. When batch_id is None (rare
        # in this flow — full mode always has logical_batch_id), only
        # layer+dataset filter applies.
        if batch_id is not None:
            condition = condition & (F.col("batch_id") == batch_id)
        dt.delete(condition)


# ─────────────────────────────────────────────────────────────────────────────
# evaluate_rules — the public entry point.
# ─────────────────────────────────────────────────────────────────────────────
def evaluate_rules(
    spark: SparkSession,
    df: DataFrame,
    dataset: str,
    table_name: str,
    rules: list,
    ctx: RunContext,
    config: dict,
    threshold: float = 0.98,
    business_key_cols: Optional[list] = None,
    write_quarantine: bool = True,
    quarantine_limit: int = 50000,
    idempotent: bool = True,
) -> dict:
    """Evaluate all rules against df; write ops.dq_results + ops.dq_quarantine.

    Parameters:
        df                 — DataFrame to evaluate (batch-scoped at Bronze)
        rules              — list of rule dicts from dq_rules.yml
        ctx                — RunContext with run_id, batch_id, layer, etc.
        config             — full prism config dict (catalog, schemas, ops table names)
        threshold          — minimum pass rate to mark a rule PASS (config: dq_thresholds.min_pass_rate)
        business_key_cols  — PK columns to project into quarantine for traceability
        write_quarantine   — if False, don't write to ops.dq_quarantine (useful for smoke tests)
        quarantine_limit   — cap quarantine rows per rule per run (prevents runaway writes)
        idempotent         — if True, delete prior rows for (layer, dataset, batch_id) before insert

    Returns per-dataset summary:
        {dataset, total_rows, quarantined_distinct_hashes, overall_pass_rate, rules}
    """
    bk_cols = business_key_cols or []      # normalise None → [] for safe iteration
    now = ctx.as_of                        # single timestamp for all rows written in this call

    results_rows = []                      # accumulate dq_results rows before batch write
    quarantine_rows = []                   # accumulate dq_quarantine rows before batch write
    failed_hashes_for_dataset = set()      # distinct record_hashes that failed any rule (for overall pass rate)

    # ── Step 1: iterate every rule, evaluate, build output rows ──
    for rule in rules:
        checked, passed, failed, failing_df = _eval_one(df, rule)
        # Guard against divide-by-zero when scope is empty (no rows matched the filter).
        pr = passed / checked if checked > 0 else 1.0

        # Unique rules are binary: ANY duplicate fails the rule regardless of
        # pass_rate. This is stricter than the 98% threshold — a single duplicate
        # PK in a batch is a data integrity problem that should fail the job.
        if rule["rule_category"] == "unique":
            status = "PASS" if failed == 0 else "FAIL"
        else:
            status = "PASS" if pr >= threshold else "FAIL"

        # Build one dq_results row.
        results_rows.append({
            "run_id": ctx.run_id,
            "batch_id": ctx.batch_id,
            "layer": ctx.layer,
            "dataset": dataset,
            "table_name": table_name,
            "rule_id": rule["rule_id"],
            "rule_name": rule["rule_name"],
            "rule_category": rule["rule_category"],
            "severity": rule.get("severity", "error"),
            "columns": ",".join(rule.get("columns", [])),
            "rows_checked": int(checked),
            "rows_passed": int(passed),
            "rows_failed": int(failed),
            "pass_rate": float(pr),
            "threshold": float(threshold),
            "status": status,
            "details_json": json.dumps({"filter": rule.get("filter")})
                            if rule.get("filter") else None,
            "config_path": ctx.config_path,
            "generation_mode": ctx.generation_mode,
            "evaluated_at": now,
        })

        # ── Step 2: if any rows failed, build quarantine rows ──
        if write_quarantine and failing_df is not None and failed > 0:
            # Project failing rows to just the traceability columns — no need to carry
            # the full payload (could be dozens of columns). Silver will anti-join
            # on _record_hash, so that's the key column.
            proj = [c for c in bk_cols if c in failing_df.columns]
            proj += [c for c in ("_record_hash", "_source_file", "_ingested_at")
                     if c in failing_df.columns]
            # Fallback if the DataFrame has none of these — take first 2 columns
            # (prevents empty projection which would error on .select()).
            if not proj:
                proj = failing_df.columns[:2]
            # Cap at quarantine_limit to prevent runaway writes (e.g. a bug causing
            # 1M rows to fail a rule — we don't want 1M quarantine inserts).
            rows = failing_df.select(*proj).limit(quarantine_limit).collect()
            for row in rows:
                rd = row.asDict()
                rh = rd.get("_record_hash")
                # Track distinct hashes — used below for overall pass rate.
                # A row failing 3 rules counts once in the denominator.
                if rh:
                    failed_hashes_for_dataset.add(rh)
                # Business key JSON — for Silver traceability, e.g. {"txn_id": "TXN0000000001"}
                bk = json.dumps(
                    {c: str(rd.get(c)) for c in bk_cols if c in rd}
                ) if bk_cols else None
                quarantine_rows.append({
                    "quarantine_id": _qid(ctx.batch_id, dataset,
                                          rule["rule_id"], rh),
                    "run_id": ctx.run_id,
                    "batch_id": ctx.batch_id,
                    "layer": ctx.layer,
                    "dataset": dataset,
                    "table_name": table_name,
                    "rule_id": rule["rule_id"],
                    "rule_name": rule["rule_name"],
                    "rule_category": rule["rule_category"],
                    "column_name": ",".join(rule.get("columns", [])) or None,
                    "failure_reason": rule.get(
                        "failure_reason",
                        f"failed {rule['rule_id']} on {failed} rows",
                    ),
                    "business_key_json": bk,
                    "record_payload_json": None,
                    "record_hash": rh,
                    "source_file": rd.get("_source_file"),
                    "ingested_at": rd.get("_ingested_at"),
                    "quarantined_at": now,
                    "severity": rule.get("severity", "error"),
                    "status": "NEW",
                })

    # ── Step 3: idempotency — wipe prior rows for this (layer, dataset, batch_id) before insert ──
    # Do this AFTER evaluation so a failure mid-evaluation doesn't leave the table empty.
    # Scoped to this dataset only — otherwise the 10 per-dataset calls in the notebook
    # loop would wipe each other's rows.
    if idempotent and ctx.batch_id:
        _delete_existing_batch(spark, config, ctx.layer, ctx.batch_id, dataset)

    # ── Step 4: write results + quarantine to ops tables ──
    if results_rows:
        spark.createDataFrame(results_rows, DQ_RESULTS_SCHEMA).write \
            .format("delta").mode("append") \
            .saveAsTable(ops_table(config, "dq_results"))
    if quarantine_rows:
        spark.createDataFrame(quarantine_rows, DQ_QUARANTINE_SCHEMA).write \
            .format("delta").mode("append") \
            .saveAsTable(ops_table(config, "dq_quarantine"))

    # ── Step 5: compute overall pass rate for the dataset ──
    # Denominator = total rows in df. Numerator = rows that passed ALL rules
    # = total_rows - distinct failed hashes. Distinct (not per-rule sum) so a row
    # failing 3 rules doesn't count 3 times.
    total_rows = df.count()
    q_hashes = len(failed_hashes_for_dataset)
    overall_pr = (total_rows - q_hashes) / total_rows if total_rows > 0 else 1.0

    return {
        "dataset": dataset,
        "total_rows": total_rows,
        "quarantined_distinct_hashes": q_hashes,
        "overall_pass_rate": overall_pr,
        "rules": results_rows,
    }