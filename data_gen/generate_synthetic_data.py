import argparse
import json
from datetime import datetime
import hashlib
import re
from pathlib import Path
import pandas as pd

from utilities.noise import (
    vary_phone_formats,
    vary_address_format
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
    validate_non_negative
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


def apply_client_contact_formatting(golden_clients, config, rngs):
    """Apply configured phone and address variations to client records."""
    noise_rates = config["synthetic_data"]["noise_rates"]

    golden_clients = vary_phone_formats(
        golden_clients,
        "phone",
        noise_rates["phone_format_variations"],
        rngs
    )

    golden_clients = vary_address_format(
        golden_clients,
        "address_line1",
        noise_rates["address_format_variations"],
        rngs
    )

    return golden_clients


def _build_output_filename(
    table_name,
    source_prefix,
    run_timestamp,
    batch_id=None
):
    """Build a unique, source-prefixed filename for one generated dataset."""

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
    """
    This saves each DataFrame as a parquet file in its own table directory
    """
    output_directory = Path(output_directory)

    # Full generation is intended for the initial load only. Check every
    # dataset before writing anything so a partial rerun cannot append duplicate IDs.
    for table_name in dataframes:
        table_directory = output_directory / table_name
        existing_files = list(table_directory.glob("*.parquet"))

        if existing_files:
            raise FileExistsError(
                f"Existing Parquet files found for {table_name}. "
                "Use incremental mode instead of running full generation again."
            )

    for table_name, dataframe in dataframes.items():
        # Create a separate directory for each generated table.
        table_directory = output_directory / table_name
        table_directory.mkdir(parents=True, exist_ok=True)

        # Save the DataFrame without its pandas index.
        source_prefix = source_prefixes.get(
            table_name,
            default_source_prefix
        )
        output_path = table_directory / _build_output_filename(
            table_name,
            source_prefix,
            run_timestamp
        )

        if output_path.exists():
            raise FileExistsError(f"Output file already exists: {output_path}")

        dataframe.to_parquet(
            output_path,
            engine="pyarrow",
            index=False,
            coerce_timestamps="us"
        )            

        print(
            f"Saved {table_name}: "
            f"{len(dataframe):,} rows -> {output_path}"
        )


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
    """
    Validate required fields, unique identifiers, and relationships
    across the generated datasets.
    """

    # Check that the expected primary-key columns exist.
    # dataframe_name, (dataframe, columns)
    required_columns = {
        "branches": (branches, ["branch_id"]),
        "advisors": (advisors, ["advisor_id", "branch_id"]),
        "securities": (securities, ["security_id"]),
        "golden_clients": (golden_clients, ["golden_client_id"]),
        "accounts": (
            accounts,
            ["account_id", "golden_client_id", "advisor_id"]
        ),
        "account_owners": (
            account_owners,
            ["account_id", "golden_client_id", "ownership_role"]
        ),
        "holdings": (
            holdings,
            ["account_id", "security_id", "quantity", "price",
             "market_value", "cost_basis"]
        ),
        "transactions": (
            transactions,
            ["txn_id", "account_id", "security_id", "amount"]
        ),
        "crm_contacts": (crm_contacts, ["contact_id"]),
        "crm_interactions": (
            crm_interactions,
            ["interaction_id", "contact_id"]
        ),
        "core_customers": (core_customers, ["customer_id"]),
        "truth_client_map": (
            truth_client_map,
            ["source_system", "source_id", "golden_client_id"]
        )
    }

    for dataframe_name, (dataframe, columns) in required_columns.items():
        validate_required_columns(
            dataframe,
            columns,
            dataframe_name
        )

    # Check that primary identifiers are present and unique.
    validate_not_null(branches, ["branch_id"], "branches")
    validate_unique(branches, "branch_id", "branches")

    validate_not_null(advisors, ["advisor_id", "branch_id"], "advisors")
    validate_unique(advisors, "advisor_id", "advisors")

    validate_not_null(securities, ["security_id"], "securities")
    validate_unique(securities, "security_id", "securities")

    validate_not_null(
        golden_clients,
        ["golden_client_id"],
        "golden_clients"
    )
    validate_unique(
        golden_clients,
        "golden_client_id",
        "golden_clients"
    )

    validate_not_null(accounts, ["account_id"], "accounts")
    validate_unique(accounts, "account_id", "accounts")

    validate_not_null(
        account_owners,
        ["account_id", "golden_client_id"],
        "account_owners"
    )

    validate_not_null(holdings, ["account_id", "security_id"], "holdings")

    validate_not_null(
        transactions,
        ["txn_id", "account_id"],
        "transactions"
    )
    validate_unique(transactions, "txn_id", "transactions")

    validate_not_null(crm_contacts, ["contact_id"], "crm_contacts")
    validate_unique(crm_contacts, "contact_id", "crm_contacts")

    validate_not_null(
        crm_interactions,
        ["interaction_id", "contact_id"],
        "crm_interactions"
    )
    validate_unique(
        crm_interactions,
        "interaction_id",
        "crm_interactions"
    )

    validate_not_null(
        core_customers,
        ["customer_id"],
        "core_customers"
    )
    validate_unique(
        core_customers,
        "customer_id",
        "core_customers"
    )

    validate_not_null(
        truth_client_map,
        ["source_system", "source_id", "golden_client_id"],
        "truth_client_map"
    )

    # validate foreign-key relationships between generated datasets
    validate_foreign_key(
        advisors, "branch_id",
        branches, "branch_id",
        "advisors"
    )

    validate_foreign_key(
        accounts, "golden_client_id",
        golden_clients, "golden_client_id",
        "accounts"
    )

    validate_foreign_key(
        accounts, "advisor_id",
        advisors, "advisor_id",
        "accounts"
    )

    validate_foreign_key(
        account_owners, "account_id",
        accounts, "account_id",
        "account_owners"
    )

    validate_foreign_key(
        account_owners, "golden_client_id",
        golden_clients, "golden_client_id",
        "account_owners"
    )

    validate_foreign_key(
        holdings, "account_id",
        accounts, "account_id",
        "holdings"
    )

    validate_foreign_key(
        holdings, "security_id",
        securities, "security_id",
        "holdings"
    )

    validate_foreign_key(
        transactions, "account_id",
        accounts, "account_id",
        "transactions"
    )

    # Security IDs are optional for cash transactions.
    validate_foreign_key(
        transactions, "security_id",
        securities, "security_id",
        "transactions"
    )

    # Orphan CRM prospects can have a null advisor_id.
    validate_foreign_key(
        crm_contacts, "advisor_id",
        advisors, "advisor_id",
        "crm_contacts"
    )

    validate_foreign_key(
        crm_interactions, "contact_id",
        crm_contacts, "contact_id",
        "crm_interactions"
    )

    # Check that holding values are non-negative.
    # Transaction amounts are excluded because negative amounts
    # represent valid cash outflows.
    validate_non_negative(
        holdings,
        ["quantity", "price", "market_value", "cost_basis"],
        "holdings"
    )

    print("All generated-data validation checks passed.")


def generate_synthetic_data(config_path):
    """
    This generates the synthetic data, validates, and saves the data.
    """

    # 1. Load configuration and initialize random generators

    config = load_config(config_path)

    # initializes all random_generators
    rngs = initialize_random_generators(
        config["synthetic_data"]["seed"]
    )

    print("Configuration loaded.")
    print("Random generators initialized.")

    # 2. Generate reference data

    branches = generate_branches(config, rngs)

    advisors = generate_advisors(
        config,
        branches,
        rngs
    )

    securities = generate_securities(config, rngs)

    print("Reference data generated.")

    # 3. Generate the clean golden population

    households = generate_households(config, rngs)

    golden_clients = generate_clients(
        config,
        households,
        advisors,
        rngs
    )

    golden_clients = apply_client_contact_formatting(
        golden_clients,
        config,
        rngs
    )

    print("Golden clients and households generated.")

    # 4. Generate financial data

    accounts = generate_accounts(
        config,
        golden_clients,
        rngs
    )

    account_owners = generate_account_owners(
        config,
        accounts,
        golden_clients,
        households,
        rngs
    )

    print("Minimum account AUM:", accounts["account_aum"].min())
    print("Negative account AUM:", (accounts["account_aum"] < 0).sum())
    holdings = generate_holdings(
        config,
        accounts,
        securities,
        rngs
    )

    transactions = generate_transactions(
        config,
        accounts,
        securities,
        rngs
    )

    print("Financial data generated.")

    # 5. Generate CRM source data

    # CRM contact generation also applies the configured CRM noise.
    crm_contacts = generate_crm_contacts(
        config,
        golden_clients,
        rngs
    )

    crm_interactions = generate_crm_interactions(
        crm_contacts,
        rngs
    )

    print("CRM data generated.")

    # 6. Generate Core source data

    core_customers = generate_core_customers(
        golden_clients,
        rngs
    )

    print("Core customer data generated.")

    # 7. Generate the private ground-truth mapping

    truth_client_map = generate_truth_client_map(
        crm_contacts,
        core_customers
    )

    print("Ground-truth mapping generated.")

    # 8. Validate generated data before preparing source outputs

    validate_generated_data(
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
    )

    # 9. Prepare source-aligned DataFrames

    # Map each golden client ID to its separate Core customer ID.
    customer_id_map = dict(
        zip(
            core_customers["golden_client_id"],
            core_customers["customer_id"]
        )
    )

    # Convert internal golden client references into source-system IDs.
    source_account_owners = account_owners.copy()
    source_account_owners["customer_id"] = (
        source_account_owners["golden_client_id"].map(customer_id_map)
    )

    # Remove internal identifiers that do not belong in the source extracts.
    source_account_owners = source_account_owners.drop(
        columns=["golden_client_id"]
    )

    source_accounts = accounts.drop(
        columns=["golden_client_id", "account_aum"]
    )

    source_crm_contacts = crm_contacts.drop(
        columns=["golden_client_id"]
    )

    source_core_customers = core_customers.drop(
        columns=["golden_client_id"]
    )


    # 10. Organize source and private datasets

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

    # Keep the clean population and truth mapping separate from
    # the source-system extracts used by the Bronze ingestion process.
    private_data = {
        "golden_clients": golden_clients,
        "households": households,
        "truth_client_map": truth_client_map
    }

    generated_data = {
        **source_data,
        **private_data
    }

    # ---------------------------------------------------------
    # 11. Save generated datasets
    # ---------------------------------------------------------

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
    """
    Read every Parquet file already written for one generated dataset.
    This includes the original full-generation file and prior incremental files.
    """
    dataset_directory = Path(base_directory) / dataset_name

    parquet_files = sorted(dataset_directory.glob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError(
            f"No existing Parquet files found for '{dataset_name}' "
            f"in {dataset_directory}"
        )

    dataframes = [pd.read_parquet(path) for path in parquet_files]

    return pd.concat(dataframes, ignore_index=True)


def _max_id_number(dataframe, column, prefix):
    """Return the largest numeric suffix for IDs matching a prefix."""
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
    """Derive a repeatable random seed from the batch ID."""
    numeric_suffix = re.search(r"(\d+)$", batch_id)

    if numeric_suffix:
        batch_number = int(numeric_suffix.group(1))
    else:
        batch_number = int(
            hashlib.sha256(batch_id.encode("utf-8")).hexdigest()[:8],
            16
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
    """
    Save each batch to a new Parquet file without overwriting prior files.

    Temporary files are renamed only after each individual write succeeds.
    Returns the paths published by this save operation so the outer batch
    function can clean them up if a later operation fails.
    """
    output_directory = Path(output_directory)
    pending_writes = []

    # Check every destination before writing any batch files.
    for table_name in dataframes:
        table_directory = output_directory / table_name
        source_prefix = source_prefixes.get(
            table_name,
            default_source_prefix
        )
        output_path = table_directory / _build_output_filename(
            table_name,
            source_prefix,
            run_timestamp,
            batch_id=batch_id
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
                temporary_path,
                engine="pyarrow",
                index=False,
                coerce_timestamps="us"
            )

            temporary_path.replace(output_path)
            published_paths.append(output_path)

            print(
                f"Saved {table_name}: "
                f"{len(dataframes[table_name]):,} rows -> {output_path}"
            )

        # Return only files successfully published by this save operation.
        # The caller uses these paths if a later step in the overall batch fails.
        return published_paths

    except Exception:
        # Remove temporary and published files created by this save operation.
        # Pre-existing files are never added to these tracking lists.
        for path in temporary_paths + published_paths:
            if path.exists():
                path.unlink()
        raise


def generate_incremental_synthetic_data(
    config_path,
    batch_id=None,
    batch_size=None
):
    """
    Generate a new batch of clients and all dependent source records.

    Existing reference datasets are reused. Existing source and private
    Parquet files are read only to establish relationships and ID offsets.
    """
    config = load_config(config_path)

    incremental_config = config["synthetic_data"].get("incremental", {})

    if batch_id is None:
        batch_id = incremental_config.get("batch_id", "batch_001")

    if batch_size is None:
        batch_size = incremental_config.get("batch_size", 100)

    if not isinstance(batch_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]+",
        batch_id
    ):
        raise ValueError(
            "batch_id may contain only letters, numbers, underscores, and hyphens."
        )

    if (
        not isinstance(batch_size, int)
        or isinstance(batch_size, bool)
        or batch_size <= 0
    ):
        raise ValueError("batch_size must be a positive integer.")

    landing_zone = Path(config["storage"]["landing_zone"])
    source_directory = landing_zone / "source_data"
    private_directory = landing_zone / "_private"

    # Include the batch ID in filenames to identify each incremental batch.
    # A manifest also prevents the same batch ID from being generated twice.
    manifest_directory = private_directory / "_batch_manifest"
    manifest_path = manifest_directory / f"{batch_id}.json"

    if manifest_path.exists():
        raise FileExistsError(
            f"Batch '{batch_id}' has already been recorded. "
            "Choose a new batch_id rather than regenerating it."
        )

    # One timestamp is shared by every file created during this generation run.
    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    source_prefixes = config.get("file_naming", {}).get("source_prefixes", {})

    print(f"Preparing incremental batch '{batch_id}' ({batch_size:,} clients).")

    # 1. Load existing datasets. These are read-only inputs for the new batch.
    branches = _read_existing_dataset(source_directory, "ref_branch")
    advisors = _read_existing_dataset(source_directory, "ref_advisor")
    securities = _read_existing_dataset(
        source_directory,
        "cust_security_master"
    )

    existing_accounts = _read_existing_dataset(
        source_directory,
        "acct_account"
    )
    existing_transactions = _read_existing_dataset(
        source_directory,
        "txn_ledger"
    )
    existing_crm_contacts = _read_existing_dataset(
        source_directory,
        "crm_contact"
    )
    existing_crm_interactions = _read_existing_dataset(
        source_directory,
        "crm_interaction"
    )
    existing_core_customers = _read_existing_dataset(
        source_directory,
        "acct_customer"
    )

    existing_golden_clients = _read_existing_dataset(
        private_directory,
        "golden_clients"
    )
    existing_households = _read_existing_dataset(
        private_directory,
        "households"
    )

    # 2. Determine the next available ID for every generated entity.
    client_start_number = (
        _max_id_number(
            existing_golden_clients,
            "golden_client_id",
            "GC"
        ) + 1
    )
    household_start_number = (
        _max_id_number(existing_households, "household_id", "HH") + 1
    )
    account_start_number = (
        _max_id_number(existing_accounts, "account_id", "ACCT") + 1
    )
    transaction_start_number = (
        _max_id_number(existing_transactions, "txn_id", "TXN") + 1
    )
    contact_start_number = (
        _max_id_number(existing_crm_contacts, "contact_id", "CRM") + 1
    )
    duplicate_start_number = (
        _max_id_number(existing_crm_contacts, "contact_id", "CRM_DUP-") + 1
    )
    orphan_start_number = (
        _max_id_number(
            existing_crm_contacts,
            "contact_id",
            "CRM_ORPHAN"
        ) + 1
    )
    interaction_start_number = (
        _max_id_number(
            existing_crm_interactions,
            "interaction_id",
            "INT"
        ) + 1
    )
    core_start_number = (
        _max_id_number(
            existing_core_customers,
            "customer_id",
            "CORE"
        ) + 1
    )

    # 3. Create a separate RNG set for this batch.
    rngs = initialize_random_generators(
        _batch_seed(config["synthetic_data"]["seed"], batch_id)
    )

    # 4. Create new household assignments for the new clients only.
    # Keep approximately the same household-to-client ratio as the full dataset.
    original_scale = config["synthetic_data"]["scale"]
    household_ratio = (
        original_scale["households"] / original_scale["clients"]
    )
    batch_household_count = max(
        1,
        min(batch_size, round(batch_size * household_ratio))
    )

    households = generate_households(
        config,
        rngs,
        client_count=batch_size,
        household_count=batch_household_count,
        client_start_number=client_start_number,
        household_start_number=household_start_number
    )

    # 5. Generate the new golden clients using existing advisors.
    golden_clients = generate_clients(
        config,
        households,
        advisors,
        rngs,
        client_count=batch_size,
        start_number=client_start_number
    )

    golden_clients = apply_client_contact_formatting(
        golden_clients,
        config,
        rngs
    )

    # 6. Generate accounts and related financial data for the new clients.
    accounts = generate_accounts(
        config,
        golden_clients,
        rngs,
        start_number=account_start_number
    )

    account_owners = generate_account_owners(
        config,
        accounts,
        golden_clients,
        households,
        rngs
    )

    holdings = generate_holdings(
        config,
        accounts,
        securities,
        rngs
    )

    transactions = generate_transactions(
        config,
        accounts,
        securities,
        rngs,
        start_number=transaction_start_number
    )

    # 7. Generate CRM contacts, duplicates, orphans, and interactions.
    crm_contacts = generate_crm_contacts(
        config,
        golden_clients,
        rngs,
        contact_start_number=contact_start_number,
        duplicate_start_number=duplicate_start_number,
        orphan_start_number=orphan_start_number
    )

    crm_interactions = generate_crm_interactions(
        crm_contacts,
        rngs,
        start_number=interaction_start_number
    )

    # 8. Generate Core customers and the private ground-truth mapping.
    core_customers = generate_core_customers(
        golden_clients,
        rngs,
        start_number=core_start_number
    )

    truth_client_map = generate_truth_client_map(
        crm_contacts,
        core_customers
    )

    # 9. Validate all new records and their relationships before saving.
    validate_generated_data(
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
    )

    # 10. Prepare source-aligned DataFrames.
    customer_id_map = dict(
        zip(
            core_customers["golden_client_id"],
            core_customers["customer_id"]
        )
    )

    source_account_owners = account_owners.copy()
    source_account_owners["customer_id"] = (
        source_account_owners["golden_client_id"].map(customer_id_map)
    )

    if source_account_owners["customer_id"].isna().any():
        raise ValueError(
            "Some account owners could not be mapped to Core customer IDs."
        )

    source_account_owners = source_account_owners.drop(
        columns=["golden_client_id"]
    )

    source_accounts = accounts.drop(
        columns=["golden_client_id", "account_aum"]
    )

    source_crm_contacts = crm_contacts.drop(
        columns=["golden_client_id"]
    )

    source_core_customers = core_customers.drop(
        columns=["golden_client_id"]
    )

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

    # Do not write empty reference datasets into the landing zone.
    source_data = {
        name: dataframe
        for name, dataframe in source_data.items()
        if not dataframe.empty
    }

    private_data = {
        "golden_clients": golden_clients,
        "households": households,
        "truth_client_map": truth_client_map
    }


    # Track only files successfully published by this generation run.
    # This prevents cleanup from deleting files that existed beforehand.
    published_paths = []

    try:
        # 11. Publish the new batch and record its logical batch ID.
        manifest_directory.mkdir(parents=True, exist_ok=True)
        manifest = {
            "batch_id": batch_id,
            "run_timestamp": run_timestamp,
            "status": "in_progress"
        }
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        # Save source datasets and retain the paths created by this operation.
        source_paths = save_incremental_dataframes(
            source_data,
            source_directory,
            source_prefixes,
            run_timestamp,
            batch_id=batch_id,
            default_source_prefix="source"
        )
        published_paths.extend(source_paths)

        # Save private datasets and retain their successfully published paths.
        private_paths = save_incremental_dataframes(
            private_data,
            private_directory,
            source_prefixes,
            run_timestamp,
            batch_id=batch_id
        )
        published_paths.extend(private_paths)

        # Mark the batch completed only after both source and private data save.
        manifest["status"] = "completed"
        manifest_path.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8"
        )

    except Exception:
        # Remove only files published by this run.
        # Each save function also cleans up its own partial files if that
        # individual save operation fails.
        for path in published_paths:
            if path.exists():
                path.unlink()

        # Remove the in-progress manifest so the batch can be retried safely.
        if manifest_path.exists():
            manifest_path.unlink()

        raise

    print(
        f"Incremental batch '{batch_id}' generated successfully: "
        f"{len(golden_clients):,} clients, "
        f"{len(accounts):,} accounts, "
        f"{len(transactions):,} transactions."
    )

    return {
        **source_data,
        **private_data
    }



# -------------------------------------------------------------
# 12. Script entry point
# -------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate Prism synthetic data."
    )

    parser.add_argument(
        "--config",
        required=True,
        help="Path to the YAML configuration file."
    )

    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="Generate the full dataset or an incremental batch."
    )

    parser.add_argument(
        "--batch-id",
        help="Unique incremental batch identifier, e.g. batch_001."
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        help="Number of new clients to generate for an incremental batch."
    )

    args = parser.parse_args()

    if args.mode == "incremental":
        generate_incremental_synthetic_data(
            args.config,
            batch_id=args.batch_id,
            batch_size=args.batch_size
        )
    else:
        generate_synthetic_data(args.config)