"""Idempotent DDL for Prism ops tables."""


def ensure_ops_tables(spark, config):
    """Create ops schema + 4 tables if missing. Safe to call every run.

    Returns the list of fully-qualified table names.
    """
    catalog = config["catalog"]
    ops = config["schemas"]["ops"]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{ops}`")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`{ops}`.dq_results (
            run_id            STRING NOT NULL,
            batch_id          STRING,
            layer             STRING NOT NULL,
            dataset           STRING NOT NULL,
            table_name        STRING NOT NULL,
            rule_id           STRING NOT NULL,
            rule_name         STRING NOT NULL,
            rule_category     STRING NOT NULL,
            severity          STRING NOT NULL,
            columns           STRING,
            rows_checked      BIGINT NOT NULL,
            rows_passed       BIGINT NOT NULL,
            rows_failed       BIGINT NOT NULL,
            pass_rate         DOUBLE NOT NULL,
            threshold         DOUBLE NOT NULL,
            status            STRING NOT NULL,
            details_json      STRING,
            config_path       STRING,
            generation_mode   STRING,
            evaluated_at      TIMESTAMP NOT NULL
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`{ops}`.dq_quarantine (
            quarantine_id       STRING NOT NULL,
            run_id              STRING NOT NULL,
            batch_id            STRING,
            layer               STRING NOT NULL,
            dataset             STRING NOT NULL,
            table_name          STRING NOT NULL,
            rule_id             STRING NOT NULL,
            rule_name           STRING NOT NULL,
            rule_category       STRING NOT NULL,
            column_name         STRING,
            failure_reason      STRING,
            business_key_json   STRING,
            record_payload_json STRING,
            record_hash         STRING,
            source_file         STRING,
            ingested_at         TIMESTAMP,
            quarantined_at      TIMESTAMP NOT NULL,
            severity            STRING NOT NULL,
            status              STRING NOT NULL
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`{ops}`.er_review_queue (
            review_id                 STRING NOT NULL,
            run_id                    STRING NOT NULL,
            batch_id                  STRING,
            source_system_a           STRING NOT NULL,
            source_id_a               STRING NOT NULL,
            source_system_b           STRING NOT NULL,
            source_id_b               STRING NOT NULL,
            match_score               DOUBLE NOT NULL,
            candidate_attributes_json STRING,
            match_rule_candidates     STRING,
            status                    STRING NOT NULL,
            created_at                TIMESTAMP NOT NULL,
            reviewed_at               TIMESTAMP,
            reviewer                  STRING,
            notes                     STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalog}`.`{ops}`.recon_results (
            recon_id        STRING NOT NULL,
            run_id          STRING NOT NULL,
            batch_id        STRING,
            recon_type      STRING NOT NULL,
            layer           STRING NOT NULL,
            dataset         STRING,
            table_name      STRING,
            scope           STRING,
            expected_value  DOUBLE,
            actual_value    DOUBLE,
            difference      DOUBLE,
            tolerance       DOUBLE NOT NULL,
            status          STRING NOT NULL,
            details_json    STRING,
            evaluated_at    TIMESTAMP NOT NULL
        ) USING DELTA
    """)

    return [
        f"{catalog}.{ops}.dq_results",
        f"{catalog}.{ops}.dq_quarantine",
        f"{catalog}.{ops}.er_review_queue",
        f"{catalog}.{ops}.recon_results",
    ]