import random
import re
from pathlib import Path

import numpy as np
import yaml
from faker import Faker


def load_config(config_path: str) -> dict:
    config_file = Path(config_path)

    # Reading the YAML file and checking whether it exists.
    if not config_file.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_file}"
        )

    with config_file.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    # Checks if the YAML is in the right format.
    if not isinstance(config, dict):
        raise ValueError("Configuration must contain a YAML dictionary.")

    # Checks for synthetic data.
    if "synthetic_data" not in config:
        raise ValueError("Missing 'synthetic_data' configuration section.")

    # Stores the synthetic_data information.
    synthetic_config = config["synthetic_data"]

    required_sections = ["seed", "scale", "noise_rates"]

    # Checks whether the required sections exist.
    for section in required_sections:
        if section not in synthetic_config:
            raise ValueError(
                f"Missing '{section}' in synthetic_data configuration."
            )

    scale = synthetic_config["scale"]
    noise_rates = synthetic_config["noise_rates"]

    required_scale = [
        "clients",
        "households",
        "advisors",
        "branches",
        "securities"
    ]

    # Checks whether the required scale attributes are present.
    for key in required_scale:
        if key not in scale:
            raise ValueError(f"Missing scale parameter: {key}")

        if (
            not isinstance(scale[key], int)
            or isinstance(scale[key], bool)
            or scale[key] <= 0
        ):
            raise ValueError(
                f"Scale parameter '{key}' must be a positive integer."
            )

    # Households cannot exceed clients.
    if scale["households"] > scale["clients"]:
        raise ValueError("Household count cannot exceed client count.")

    # Checks whether noise rates are numeric and between 0 and 1.
    for key, rate in noise_rates.items():
        if not isinstance(rate, (int, float)) or isinstance(rate, bool):
            raise ValueError(f"Noise rate '{key}' must be numeric.")

        if not 0 <= rate <= 1:
            raise ValueError(
                f"Noise rate '{key}' must be between 0 and 1."
            )

    if (
        not isinstance(synthetic_config["seed"], int)
        or isinstance(synthetic_config["seed"], bool)
    ):
        raise ValueError("Random seed must be an integer.")

    # Incremental generation settings are optional.
    incremental = synthetic_config.get("incremental", {})

    if not isinstance(incremental, dict):
        raise ValueError(
            "'synthetic_data.incremental' must be a YAML dictionary."
        )

    if "batch_size" in incremental:
        batch_size = incremental["batch_size"]

        if (
            not isinstance(batch_size, int)
            or isinstance(batch_size, bool)
            or batch_size <= 0
        ):
            raise ValueError(
                "Incremental batch_size must be a positive integer."
            )

    if "batch_id" in incremental:
        batch_id = incremental["batch_id"]

        if not isinstance(batch_id, str) or not batch_id.strip():
            raise ValueError(
                "Incremental batch_id must be a non-empty string."
            )

    # Source prefixes make generated filenames consistent across datasets.
    file_naming = config.get("file_naming", {})

    if not isinstance(file_naming, dict):
        raise ValueError("'file_naming' must be a YAML dictionary.")

    source_prefixes = file_naming.get("source_prefixes", {})

    if not isinstance(source_prefixes, dict):
        raise ValueError(
            "'file_naming.source_prefixes' must be a YAML dictionary."
        )

    for table_name, source_prefix in source_prefixes.items():
        if (
            not isinstance(table_name, str)
            or not table_name.strip()
            or not isinstance(source_prefix, str)
            or not source_prefix.strip()
            or not re.fullmatch(r"[A-Za-z0-9_-]+", source_prefix)
        ):
            raise ValueError(
                "Each file_naming source prefix must be a non-empty "
                "alphanumeric value with optional underscores or hyphens."
            )

    return config


def initialize_random_generators(seed: int) -> dict:
    python_rng = random.Random(seed)

    numpy_rng = np.random.default_rng(seed)

    fake = Faker("en_US")
    fake.seed_instance(seed)

    return {
        "python": python_rng,
        "numpy": numpy_rng,
        "faker": fake
    }
