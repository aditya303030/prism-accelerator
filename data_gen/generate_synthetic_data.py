import argparse
import json
from datetime import datetime
import hashlib
import re
from pathlib import Path
import pandas as pd

from utilities.noise import (
    introduce_dq_anomalies
)

from utilities.config import (
    load_config,
    initialize_random_generators
)

from utilities.validation import (
    validate_required_columns,
    validate_not_null,
    validate_unique,
    validate_foreign_key,
    validate_non_negative,
    validate_id_formats
)

from generators.reference_data import (
    generate_branches,
    generate_advisors,
    generate_securities
)

from generators.client_data import (
    generate_households,
    generate_clients
)

from generators.financial_data import (
    generate_accounts,
    generate_account_owners,
    generate_holdings,
    generate_transactions
)

from generators.crm_data import (
    generate_crm_contacts,
    generate_crm_interactions
)

from generators.source_data import (
    generate_core_customers,
    generate_truth_client_map
)

def _resolve_config_path(config_arg: str) -> str:
    """
    Resolve the --config argument. Order:
      1. absolute path that exists
      2. relative to __file__ (works on classic clusters where __file__ is defined)
      3. relative to cwd
      4. walk up from cwd until found
    """
    p = Path(config_arg)

    # 1. absolute path
    if p.is_absolute() and p.exists():
        return str(p)

    # 2. relative to __file__ if defined (classic clusters / interactive)
    try:
        script_dir = Path(__file__).resolve().parent
        for base in (script_dir, script_dir.parent):
            candidate = base / config_arg
            if candidate.exists():
                return str(candidate)
    except NameError:
        pass  # serverless exec — __file__ not defined

    # 3. relative to cwd
    cwd_path = Path.cwd() / config_arg
    if cwd_path.exists():
        return str(cwd_path)

    # 4. walk up from cwd
    current = Path.cwd().resolve()
    for parent in (current, *current.parents):
        candidate = parent / config_arg
        if candidate.exists():
            return str(candidate)

    raise FileNotFoundError(
        f"Config file not found: {config_arg}. "
        f"Checked __file__ (if defined), cwd ({Path.cwd()}), and parents."
    )


def _max_data_date(source_data):
    """Deterministic as_of = max date across source tables (for reproducible
    anomalies). Avoids today() so seed=42 reproduces identical outputs."""
    candidates = []
    for tbl in ("txn_ledger", "cust_holding_snapshot", "crm_interaction", "acct_account"):
        df = source_data.get(tbl)
        if df is None or df.empty:
            continue
        for col in df.columns:
            if "date" in col.lower() or col in ("created_at", "updated_at"):
                s = df[col].dropna()
                if not s.empty:
                    candidates.append(s.max())
    if not candidates:
        return pd.Timestamp("2025-01-01").date()
    return pd.Timestamp(max(candidates)).date()


def apply_source_dq_anomalies(source_data, config, rngs):
    """Corrupt numeric/date fields after validation, source-only. PK/FK untouched."""
    rate = config["synthetic_data"]["noise_rates"].get("dq_anomalies", 0.0)
    if rate <= 0:
        return source_data

    as_of = _max_data_date(source_data)

    if source_data.get("cust_holding_snapshot") is not None and not source_data["cust_holding_snapshot"].empty:
        source_data["cust_holding_snapshot"] = introduce_dq_anomalies(
            source_data["cust_holding_snapshot"],
            numeric_columns=["quantity", "price", "market_value", "cost_basis"],
            date_columns=["snapshot_date"],
            rate=rate, rngs=rngs, as_of_date=as_of,
        )

    if source_data.get("txn_ledger") is not None and not source_data["txn_ledger"].empty:
        source_data["txn_ledger"] = introduce_dq_anomalies(
            source_data["txn_ledger"],
            numeric_columns=["quantity", "amount"],
            date_columns=["trade_date", "settle_date"],
            rate=rate, rngs=rngs, as_of_date=as_of,
        )

    if source_data.get("crm_interaction") is not None and not source_data["crm_interaction"].empty:
        source_data["crm_interaction"] = introduce_dq_anomalies(
            source_data["crm_interaction"],
            numeric_columns=[],
            date_columns=["interaction_date"],
            rate=rate, rngs=rngs, as_of_date=as_of,
        )

    if source_data.get("acct_account") is not None and not source_data["acct_account"].empty:
        source_data["acct_account"] = introduce_dq_anomalies(
            source_data["acct_account"],
            numeric_columns=[],
            date_columns=["open_date"],
            rate=rate, rngs=rngs, as_of_date=as_of,
        )

    return source_data


def _build_output_filename(
    table_name,
    source_prefix,
    run_timestamp,
    batch_id=None
):
    if batch_id:
        return (
            f"{source_prefix}_{table_name}_{batch_id}_"
            f"{run_timestamp}.parquet"
        )
    return f"{source_prefix}_{table_name}_{run_timestamp}.parquet"


def save_dataframes(
    dataframes,
    output_directory,
    source_prefixes,
    run_timestamp,
    default_source_prefix="private"
):
    output_directory = Path(output_directory)

    for table_name in dataframes:
        table_directory = output_directory / table_name
        existing_files = list(table_directory.glob("*.parquet"))
        if existing_files:
            raise FileExistsError(
                f"Existing Parquet files found for {table_name}. "
                "Use incremental mode instead of running full generation again."
            )

    for table_name, dataframe in dataframes.items():
        table_directory = output_directory / table_name
        table_directory.mkdir(parents=True, exist_ok=True)

        source_prefix = source_prefixes.get(table_name, default_source_prefix)
        output_path = table_directory / _build_output_filename(
            table_name, source_prefix, run_timestamp
        )

        if output_path.exists():
            raise FileExistsError(f"Output file already exists: {output_path}")

        dataframe.to_parquet(
            output_path,
            engine="pyarrow",
            index=False,
            coerce_timestamps="us"
        )

        print(f"Saved {table_name}: {len(dataframe):,} rows -> {output_path}")


def validate_generated_data(
    branches,
    advisors,
    securities,
    golden_clients,
    accounts,
    account_owners,
    holdings,
    transactions,
    crm_contacts,
    crm_interactions,
    core_customers,
    truth_client_map
):
    required_columns = {
        "branches": (branches, ["branch_id"]),
        "advisors": (advisors, ["advisor_id", "branch_id"]),
        "securities": (securities, ["security_id"]),
        "golden_clients": (golden_clients, ["golden_client_id"]),
        "accounts": (accounts, ["account_id", "golden_client_id", "advisor_id"]),
        "account_owners": (account_owners, ["account_id", "golden_client_id", "ownership_role"]),
        "holdings": (
            holdings,
            ["account_id", "security_id", "quantity", "price",
             "market_value", "cost_basis"]
        ),
        "transactions": (transactions, ["txn_id", "account_id", "security_id", "amount"]),
        "crm_contacts": (crm_contacts, ["contact_id"]),
        "crm_interactions": (crm_interactions, ["interaction_id", "contact_id"]),
        "core_customers": (core_customers, ["customer_id"]),
        "truth_client_map": (truth_client_map, ["source_system", "source_id", "golden_client_id"])
    }

    for dataframe_name, (dataframe, columns) in required_columns.items():
        validate_required_columns(dataframe, columns, dataframe_name)

    validate_not_null(branches, ["branch_id"], "branches")
    validate_unique(branches, "branch_id", "branches")

    validate_not_null(advisors, ["advisor_id", "branch_id"], "advisors")
    validate_unique(advisors, "advisor_id", "advisors")

    validate_not_null(securities, ["security_id"], "securities")
    validate_unique(securities, "security_id", "securities")

    validate_not_null(golden_clients, ["golden_client_id"], "golden_clients")
    validate_unique(golden_clients, "golden_client_id", "golden_clients")

    validate_not_null(accounts, ["account_id"], "accounts")
    validate_unique(accounts, "account_id", "accounts")

    validate_not_null(account_owners, ["account_id", "golden_client_id"], "account_owners")
    validate_not_null(holdings, ["account_id", "security_id"], "holdings")

    validate_not_null(transactions, ["txn_id", "account_id"], "transactions")
    validate_unique(transactions, "txn_id", "transactions")

    validate_not_null(crm_contacts, ["contact_id"], "crm_contacts")
    validate_unique(crm_contacts, "contact_id", "crm_contacts")

    validate_not_null(crm_interactions, ["interaction_id", "contact_id"], "crm_interactions")
    validate_unique(crm_interactions, "interaction_id", "crm_interactions")

    validate_not_null(core_customers, ["customer_id"], "core_customers")
    validate_unique(core_customers, "customer_id", "core_customers")

    validate_not_null(
        truth_client_map,
        ["source_system", "source_id", "golden_client_id"],
        "truth_client_map"
    )

    validate_foreign_key(advisors, "branch_id", branches, "branch_id", "advisors")
    validate_foreign_key(accounts, "golden_client_id", golden_clients, "golden_client_id", "accounts")
    validate_foreign_key(accounts, "advisor_id", advisors, "advisor_id", "accounts")
    validate_foreign_key(account_owners, "account_id", accounts, "account_id", "account_owners")
    validate_foreign_key(account_owners, "golden_client_id", golden_clients, "golden_client_id", "account_owners")
    validate_foreign_key(holdings, "account_id", accounts, "account_id", "holdings")
    validate_foreign_key(holdings, "security_id", securities, "security_id", "holdings")
    validate_foreign_key(transactions, "account_id", accounts, "account_id", "transactions")
    validate_foreign_key(transactions, "security_id", securities, "security_id", "transactions")
    validate_foreign_key(crm_contacts, "advisor_id", advisors, "advisor_id", "crm_contacts")
    validate_foreign_key(crm_interactions, "contact_id", crm_contacts, "contact_id", "crm_interactions")

    validate_non_negative(holdings, ["quantity", "price", "market_value", "cost_basis"], "holdings")

    # ID format validation (new — enforces fixed-width IDs)
    for df_name, df, id_cols in [
        ("branches", branches, ["branch_id"]),
        ("advisors", advisors, ["advisor_id", "branch_id"]),
        ("securities", securities, ["security_id"]),
        ("golden_clients", golden_clients, ["golden_client_id"]),
        ("accounts", accounts, ["account_id", "advisor_id", "golden_client_id"]),
        ("account_owners", account_owners, ["account_id", "golden_client_id"]),
        ("holdings", holdings, ["account_id", "security_id"]),
        ("transactions", transactions, ["txn_id", "account_id", "security_id"]),
        ("crm_contacts", crm_contacts, ["contact_id", "advisor_id"]),
        ("crm_interactions", crm_interactions, ["interaction_id", "contact_id"]),
        ("core_customers", core_customers, ["customer_id"]),
    ]:
        for col in id_cols:
            validate_id_formats(df, col, df_name)

    print("All generated-data validation checks passed.")


def generate_synthetic_data(config_path):
    config = load_config(config_path)
    rngs = initialize_random_generators(config["synthetic_data"]["seed"])

    print("Configuration loaded.")
    print("Random generators initialized.")

    branches = generate_branches(config, rngs)
    advisors = generate_advisors(config, branches, rngs)
    securities = generate_securities(config, rngs)

    print("Reference data generated.")

    households = generate_households(config, rngs)
    golden_clients = generate_clients(config, households, advisors, rngs)
    # NOTE: no format-noise applied to golden_clients; Core stays clean.
    # CRM gets phone/address format noise inside crm_data.generate_crm_contacts.

    print("Golden clients and households generated.")

    accounts = generate_accounts(config, golden_clients, rngs)
    account_owners = generate_account_owners(config, accounts, golden_clients, households, rngs)

    print("Minimum account AUM:", accounts["account_aum"].min())
    print("Negative account AUM:", (accounts["account_aum"] < 0).sum())

    holdings = generate_holdings(config, accounts, securities, rngs)
    transactions = generate_transactions(config, accounts, securities, rngs)

    print("Financial data generated.")

    crm_contacts = generate_crm_contacts(config, golden_clients, rngs)
    crm_interactions = generate_crm_interactions(crm_contacts, rngs)

    print("CRM data generated.")

    core_customers = generate_core_customers(golden_clients, rngs)

    print("Core customer data generated.")

    truth_client_map = generate_truth_client_map(crm_contacts, core_customers)

    print("Ground-truth mapping generated.")

    validate_generated_data(
        branches, advisors, securities,
        golden_clients, accounts, account_owners, holdings, transactions,
        crm_contacts, crm_interactions, core_customers, truth_client_map
    )

    # Source-aligned DataFrames
    customer_id_map = dict(
        zip(core_customers["golden_client_id"], core_customers["customer_id"])
    )

    source_account_owners = account_owners.copy()
    source_account_owners["customer_id"] = (
        source_account_owners["golden_client_id"].map(customer_id_map)
    )
    source_account_owners = source_account_owners.drop(columns=["golden_client_id"])

    source_accounts = accounts.drop(columns=["golden_client_id", "account_aum"])
    source_crm_contacts = crm_contacts.drop(columns=["golden_client_id"])
    source_core_customers = core_customers.drop(columns=["golden_client_id"])

    source_data = {
        "ref_branch": branches,
        "ref_advisor": advisors,
        "cust_security_master": securities,
        "acct_account": source_accounts,
        "acct_account_owner": source_account_owners,
        "cust_holding_snapshot": holdings,
        "txn_ledger": transactions,
        "crm_contact": source_crm_contacts,
        "crm_interaction": crm_interactions,
        "acct_customer": source_core_customers
    }

    # Apply dq_anomalies to source extracts only (after validation).
    source_data = apply_source_dq_anomalies(source_data, config, rngs)

    private_data = {
        "golden_clients": golden_clients,
        "households": households,
        "truth_client_map": truth_client_map
    }

    generated_data = {**source_data, **private_data}

    landing_zone = config["storage"]["landing_zone"]

    file_naming = config.get("file_naming", {})
    source_prefixes = file_naming.get("source_prefixes", {})
    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    save_dataframes(
        source_data,
        Path(landing_zone) / "source_data",
        source_prefixes,
        run_timestamp,
        default_source_prefix="source"
    )

    save_dataframes(
        private_data,
        Path(landing_zone) / "_private",
        source_prefixes,
        run_timestamp
    )

    print("Synthetic data generation completed successfully.")

    return generated_data


def _read_existing_dataset(base_directory, dataset_name):
    dataset_directory = Path(base_directory) / dataset_name
    parquet_files = sorted(dataset_directory.glob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError(
            f"No existing Parquet files found for '{dataset_name}' in {dataset_directory}"
        )

    dataframes = [pd.read_parquet(path) for path in parquet_files]
    return pd.concat(dataframes, ignore_index=True)


def _max_id_number(dataframe, column, prefix):
    if column not in dataframe.columns:
        raise ValueError(f"Column '{column}' not found while finding ID offset.")

    pattern = re.compile(rf"^{re.escape(prefix)}(\d+)$")
    numbers = []

    for value in dataframe[column].dropna().astype(str):
        match = pattern.match(value)
        if match:
            numbers.append(int(match.group(1)))

    return max(numbers, default=0)


def _batch_seed(base_seed, batch_id):
    numeric_suffix = re.search(r"(\d+)$", batch_id)

    if numeric_suffix:
        batch_number = int(numeric_suffix.group(1))
    else:
        batch_number = int(
            hashlib.sha256(batch_id.encode("utf-8")).hexdigest()[:8], 16
        )

    return base_seed + batch_number


def save_incremental_dataframes(
    dataframes,
    output_directory,
    source_prefixes,
    run_timestamp,
    batch_id,
    default_source_prefix="private"
):
    output_directory = Path(output_directory)
    pending_writes = []

    for table_name in dataframes:
        table_directory = output_directory / table_name
        source_prefix = source_prefixes.get(table_name, default_source_prefix)
        output_path = table_directory / _build_output_filename(
            table_name, source_prefix, run_timestamp, batch_id=batch_id
        )

        if output_path.exists():
            raise FileExistsError(
                f"Output file already exists: {output_path}. "
                "Use a new generation timestamp."
            )

        pending_writes.append((table_name, table_directory, output_path))

    published_paths = []
    temporary_paths = []

    try:
        for table_name, table_directory, output_path in pending_writes:
            table_directory.mkdir(parents=True, exist_ok=True)

            temporary_path = table_directory / f".{output_path.name}.tmp"
            temporary_paths.append(temporary_path)

            dataframes[table_name].to_parquet(
                temporary_path, engine="pyarrow", index=False,
                coerce_timestamps="us"
            )

            temporary_path.replace(output_path)
            published_paths.append(output_path)

            print(f"Saved {table_name}: {len(dataframes[table_name]):,} rows -> {output_path}")

        return published_paths

    except Exception:
        for path in temporary_paths + published_paths:
            if path.exists():
                path.unlink()
        raise


def generate_incremental_synthetic_data(config_path, batch_id=None, batch_size=None):
    config = load_config(config_path)

    incremental_config = config["synthetic_data"].get("incremental", {})

    if batch_id is None:
    # Auto-generate timestamp-based batch_id for job runs.
    # Prevents manifest collision on repeat runs.
        batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    if batch_size is None:
        batch_size = incremental_config.get("batch_size", 100)

    if not isinstance(batch_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
        raise ValueError("batch_id may contain only letters, numbers, underscores, and hyphens.")
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer.")

    landing_zone = Path(config["storage"]["landing_zone"])
    source_directory = landing_zone / "source_data"
    private_directory = landing_zone / "_private"

    manifest_directory = private_directory / "_batch_manifest"
    manifest_path = manifest_directory / f"{batch_id}.json"

    if manifest_path.exists():
        raise FileExistsError(
            f"Batch '{batch_id}' has already been recorded. "
            "Choose a new batch_id rather than regenerating it."
        )

    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    source_prefixes = config.get("file_naming", {}).get("source_prefixes", {})

    print(f"Preparing incremental batch '{batch_id}' ({batch_size:,} clients).")

    branches = _read_existing_dataset(source_directory, "ref_branch")
    advisors = _read_existing_dataset(source_directory, "ref_advisor")
    securities = _read_existing_dataset(source_directory, "cust_security_master")

    existing_accounts = _read_existing_dataset(source_directory, "acct_account")
    existing_transactions = _read_existing_dataset(source_directory, "txn_ledger")
    existing_crm_contacts = _read_existing_dataset(source_directory, "crm_contact")
    existing_crm_interactions = _read_existing_dataset(source_directory, "crm_interaction")
    existing_core_customers = _read_existing_dataset(source_directory, "acct_customer")

    existing_golden_clients = _read_existing_dataset(private_directory, "golden_clients")
    existing_households = _read_existing_dataset(private_directory, "households")

    client_start_number = _max_id_number(existing_golden_clients, "golden_client_id", "GC") + 1
    household_start_number = _max_id_number(existing_households, "household_id", "HH") + 1
    account_start_number = _max_id_number(existing_accounts, "account_id", "ACCT") + 1
    transaction_start_number = _max_id_number(existing_transactions, "txn_id", "TXN") + 1
    contact_start_number = _max_id_number(existing_crm_contacts, "contact_id", "CRM") + 1
    duplicate_start_number = _max_id_number(existing_crm_contacts, "contact_id", "CRM_DUP-") + 1
    orphan_start_number = _max_id_number(existing_crm_contacts, "contact_id", "CRM_ORPHAN") + 1
    interaction_start_number = _max_id_number(existing_crm_interactions, "interaction_id", "INT") + 1
    core_start_number = _max_id_number(existing_core_customers, "customer_id", "CORE") + 1

    rngs = initialize_random_generators(
        _batch_seed(config["synthetic_data"]["seed"], batch_id)
    )

    original_scale = config["synthetic_data"]["scale"]
    household_ratio = original_scale["households"] / original_scale["clients"]
    batch_household_count = max(1, min(batch_size, round(batch_size * household_ratio)))

    households = generate_households(
        config, rngs,
        client_count=batch_size,
        household_count=batch_household_count,
        client_start_number=client_start_number,
        household_start_number=household_start_number
    )

    golden_clients = generate_clients(
        config, households, advisors, rngs,
        client_count=batch_size,
        start_number=client_start_number
    )
    # NOTE: no format-noise applied to golden_clients; Core stays clean.

    accounts = generate_accounts(config, golden_clients, rngs, start_number=account_start_number)
    account_owners = generate_account_owners(config, accounts, golden_clients, households, rngs)
    holdings = generate_holdings(config, accounts, securities, rngs)
    transactions = generate_transactions(config, accounts, securities, rngs, start_number=transaction_start_number)

    crm_contacts = generate_crm_contacts(
        config, golden_clients, rngs,
        contact_start_number=contact_start_number,
        duplicate_start_number=duplicate_start_number,
        orphan_start_number=orphan_start_number
    )

    crm_interactions = generate_crm_interactions(crm_contacts, rngs, start_number=interaction_start_number)

    core_customers = generate_core_customers(golden_clients, rngs, start_number=core_start_number)

    truth_client_map = generate_truth_client_map(crm_contacts, core_customers)

    validate_generated_data(
        branches, advisors, securities,
        golden_clients, accounts, account_owners, holdings, transactions,
        crm_contacts, crm_interactions, core_customers, truth_client_map
    )

    customer_id_map = dict(
        zip(core_customers["golden_client_id"], core_customers["customer_id"])
    )

    source_account_owners = account_owners.copy()
    source_account_owners["customer_id"] = (
        source_account_owners["golden_client_id"].map(customer_id_map)
    )

    if source_account_owners["customer_id"].isna().any():
        raise ValueError("Some account owners could not be mapped to Core customer IDs.")

    source_account_owners = source_account_owners.drop(columns=["golden_client_id"])
    source_accounts = accounts.drop(columns=["golden_client_id", "account_aum"])
    source_crm_contacts = crm_contacts.drop(columns=["golden_client_id"])
    source_core_customers = core_customers.drop(columns=["golden_client_id"])

    source_data = {
        "ref_branch": pd.DataFrame(columns=branches.columns),
        "ref_advisor": pd.DataFrame(columns=advisors.columns),
        "cust_security_master": pd.DataFrame(columns=securities.columns),
        "acct_account": source_accounts,
        "acct_account_owner": source_account_owners,
        "cust_holding_snapshot": holdings,
        "txn_ledger": transactions,
        "crm_contact": source_crm_contacts,
        "crm_interaction": crm_interactions,
        "acct_customer": source_core_customers
    }

    source_data = {
        name: dataframe for name, dataframe in source_data.items()
        if not dataframe.empty
    }

    # Apply dq_anomalies to source extracts only.
    source_data = apply_source_dq_anomalies(source_data, config, rngs)

    private_data = {
        "golden_clients": golden_clients,
        "households": households,
        "truth_client_map": truth_client_map
    }

    published_paths = []

    try:
        manifest_directory.mkdir(parents=True, exist_ok=True)
        manifest = {
            "batch_id": batch_id,
            "run_timestamp": run_timestamp,
            "status": "in_progress"
        }
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        source_paths = save_incremental_dataframes(
            source_data, source_directory, source_prefixes, run_timestamp,
            batch_id=batch_id, default_source_prefix="source"
        )
        published_paths.extend(source_paths)

        private_paths = save_incremental_dataframes(
            private_data, private_directory, source_prefixes, run_timestamp,
            batch_id=batch_id
        )
        published_paths.extend(private_paths)

        manifest["status"] = "completed"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    except Exception:
        for path in published_paths:
            if path.exists():
                path.unlink()
        if manifest_path.exists():
            manifest_path.unlink()
        raise

    print(
        f"Incremental batch '{batch_id}' generated successfully: "
        f"{len(golden_clients):,} clients, "
        f"{len(accounts):,} accounts, "
        f"{len(transactions):,} transactions."
    )
    
    return {**source_data, **private_data}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Prism synthetic data.")
    parser.add_argument("--config", required=True, help="Path to the YAML configuration file.")
    parser.add_argument("--mode", choices=["full", "incremental"], default="full",
                        help="Generate the full dataset or an incremental batch.")
    parser.add_argument("--batch-id", help="Unique incremental batch identifier.")
    parser.add_argument("--batch-size", type=int, help="Number of new clients per batch.")

    args = parser.parse_args()
    config_path = _resolve_config_path(args.config)   # ← new

    if args.mode == "incremental":
        generate_incremental_synthetic_data(
            config_path, batch_id=args.batch_id, batch_size=args.batch_size
        )
    else:
        generate_synthetic_data(config_path)