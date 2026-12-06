import pandas as pd
import re


def _get_rng(rngs):
    return rngs["python"]


def _get_sample_indices(df, rate, rng):
    if not 0 <= rate <= 1:
        raise ValueError("Noise rate must be in between 0 and 1")

    # size of the noisy data
    sample_size = round(len(df) * rate)

    # returns a subset of df (number of rows = sample_size) and that will be
    # used to create noise in the data
    return rng.sample(list(df.index), sample_size)


# introducing typos in the synthetic data
def introduce_typos(df, column, rate, rngs):
    df = df.copy()
    rng = _get_rng(rngs)

    # get the indexes to add noise to
    indices = _get_sample_indices(df, rate, rng)

    for index in indices:
        # get value from a particular index and column
        # check if its a string or if it is a single character and if it is, continue
        value = df.at[index, column]
        if not isinstance(value, str) or len(value) < 2:
            continue

        # find a random position to replace and
        # find a random character to replace it with
        position = rng.randint(0, len(value) - 1)
        replacement = rng.choice("abcdefghijklmnopqrstuvwxyz")

        # replace the selected character in that record
        df.at[index, column] = (
            value[:position] + replacement + value[position + 1:]
        )

    return df


def apply_nicknames(df, column, rate, rngs):
    df = df.copy()
    rng = _get_rng(rngs)

    nickname_map = {
        "Robert": ["Bob", "Rob", "Bobby"],
        "William": ["Will", "Bill", "Billy"],
        "James": ["Jim", "Jimmy"],
        "Richard": ["Rick", "Rich"],
        "Michael": ["Mike", "Mikey"],
        "Elizabeth": ["Liz", "Beth", "Lizzie"],
        "Jennifer": ["Jen", "Jenny"],
        "Katherine": ["Kate", "Kathy", "Katie"],
        "Margaret": ["Maggie", "Meg", "Peggy"],
        "Patricia": ["Pat", "Patty", "Trish"],
        "Thomas": ["Tom", "Tommy"],
        "Charles": ["Charlie", "Chuck"],
        "Joseph": ["Joe", "Joey"],
        "Daniel": ["Dan", "Danny"],
        "Anthony": ["Tony"],
        "Christopher": ["Chris"],
        "Matthew": ["Matt"],
        "Benjamin": ["Ben", "Benny"],
        "Nicholas": ["Nick", "Nicky"],
        "Alexander": ["Alex"],
        "Samuel": ["Sam", "Sammy"],
        "Andrew": ["Andy", "Drew"],
        "Jonathan": ["Jon", "Johnny"],
        "Rebecca": ["Becky"],
        "Susan": ["Sue", "Susie"],
        "Deborah": ["Deb", "Debbie"],
        "Dorothy": ["Dot", "Dottie"],
        "Catherine": ["Cathy", "Cat"],
        "Stephanie": ["Steph"],
        "Christina": ["Chris", "Tina"]
    }

    eligible_indices = []

    for index in df.index:
        # select a particular record
        value = df.at[index, column]
        if not isinstance(value, str):
            continue

        if value not in nickname_map:
            continue

        # getting all indexes to change name to nickname
        eligible_indices.append(index)

    sample_size = round(len(df) * rate)

    # sample size from rate can't be greater than the number of eligible indices
    sample_size = min(sample_size, len(eligible_indices))

    # from eligible_indices list, it picks out sample_size number of indices
    indices = rng.sample(eligible_indices, sample_size)

    for index in indices:
        value = df.at[index, column]

        # picks a random nickname for that name
        nickname = rng.choice(nickname_map[value])

        # assigns that nickname to the df
        df.at[index, column] = nickname

    return df


def introduce_missing_values(df, columns, rate, rngs):
    df = df.copy()
    rng = _get_rng(rngs)

    if not columns:
        return df

    missing_columns = [column for column in columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Columns not found in DataFrame: {missing_columns}")

    indices = _get_sample_indices(df, rate, rng)

    for index in indices:
        # choose a random column
        column = rng.choice(columns)
        # make that value at (index, column) = None
        df.at[index, column] = None

    return df


def strip_phone_extensions(df, column):
    """Remove trailing phone extensions without changing the main number."""
    df = df.copy()

    # Faker can append extensions such as "x2961", "ext. 2961", or "#2961".
    extension_pattern = r"(?i)\s*(?:ext(?:ension)?\.?|x|#)\s*\d+\s*$"

    for index, value in df[column].items():
        if isinstance(value, str):
            df.at[index, column] = re.sub(
                extension_pattern,
                "",
                value
            ).strip()

    return df


def vary_phone_formats(df, column, rate, rngs):
    # Remove extensions from every phone number before applying variations.
    df = strip_phone_extensions(df, column)
    rng = _get_rng(rngs)

    # Keep one consistent base format for records not selected for variation.
    # Selected records are changed to one of the other three formats, leaving
    # four possible formats for Silver-layer standardization tests.
    indices = set(_get_sample_indices(df, rate, rng))

    for index, value in df[column].items():
        if not isinstance(value, str):
            continue

        digits = ""

        # only add to digits if its a string
        for char in value:
            if char.isdigit():
                digits += char

        # Faker may include the US country code. Remove it before formatting.
        if len(digits) == 11 and digits.startswith("1"):
            digits = digits[1:]

        if len(digits) != 10:
            # Leave an unrecognized phone value unchanged after extension removal.
            continue

        formats = [
            f"{digits[:3]}-{digits[3:6]}-{digits[6:]}",
            f"({digits[:3]}) {digits[3:6]}-{digits[6:]}",
            f"{digits[:3]}.{digits[3:6]}.{digits[6:]}",
            f"{digits[:3]} {digits[3:6]} {digits[6:]}"
        ]

        # Use hyphens as the base format, then introduce the other formats
        # only for the configured sample of records.
        df.at[index, column] = formats[0]

        if index in indices:
            # randomize the phone number format
            df.at[index, column] = rng.choice(formats[1:])

    return df


def vary_address_format(df, column, rate, rngs):
    df = df.copy()
    rng = _get_rng(rngs)

    replacements = {
        "Street": "St",
        "Road": "Rd",
        "Avenue": "Ave",
        "Boulevard": "Blvd",
        "Drive": "Dr",
        "Lane": "Ln",
        "Court": "Ct",
        "Apartment": "Apt"
    }

    indices = _get_sample_indices(df, rate, rng)

    for index in indices:
        value = df.at[index, column]

        if not isinstance(value, str):
            continue

        # Match complete words without regard to capitalization, so STREET,
        # street, Street, and mixed-case variants are all abbreviated.
        for original, abbreviated in replacements.items():
            value = re.sub(
                rf"\b{re.escape(original)}\b",
                abbreviated,
                value,
                flags=re.IGNORECASE
            )

        df.at[index, column] = value

    return df


# if there were any changes in contact details, they are compared using
# reference_df and
def introduce_stale_contact_details(
    df,
    reference_df,
    key_column,
    columns,
    rate,
    rngs
):
    df = df.copy()
    rng = _get_rng(rngs)

    reference = reference_df.set_index(key_column)

    indices = _get_sample_indices(df, rate, rng)

    for index in indices:
        key = df.at[index, key_column]

        if key not in reference.index:
            continue

        column = rng.choice(columns)

        old_value = reference.at[key, column]
        current_value = df.at[index, column]

        if isinstance(old_value, pd.Series):
            continue

        if pd.notna(old_value) and old_value != current_value:
            df.at[index, column] = old_value

    return df


def introduce_duplicates(
    df,
    rate,
    rngs,
    id_column,
    duplicate_id_prefix="DUP",
    start_number=1,
    existing_ids=None
):
    """
    Duplicate selected records while assigning IDs that can continue
    across separate generation batches.
    """
    df = df.copy()
    rng = _get_rng(rngs)

    if id_column not in df.columns:
        raise ValueError(f"ID column not found: {id_column}")

    if start_number < 1:
        raise ValueError("start_number must be a positive integer.")

    indices = _get_sample_indices(df, rate, rng)
    duplicates = df.loc[indices].copy()

    used_ids = set(df[id_column].dropna())
    if existing_ids is not None:
        used_ids.update(value for value in existing_ids if pd.notna(value))

    new_ids = []
    next_number = start_number

    # Generate IDs until every copied record has a globally unused ID.
    for _ in range(len(duplicates)):
        new_id = f"{duplicate_id_prefix}-{next_number:06d}"

        while new_id in used_ids:
            next_number += 1
            new_id = f"{duplicate_id_prefix}-{next_number:06d}"

        new_ids.append(new_id)
        used_ids.add(new_id)
        next_number += 1

    duplicates[id_column] = new_ids

    return pd.concat([df, duplicates], ignore_index=True)


def introduce_dq_anomalies(
    df,
    numeric_columns,
    date_columns,
    rate,
    rngs,
    as_of_date
):
    df = df.copy()
    rng = _get_rng(rngs)

    available_columns = numeric_columns + date_columns

    if not available_columns:
        return df

    indices = _get_sample_indices(df, rate, rng)

    for index in indices:
        # randomly selects a column for each row
        column = rng.choice(available_columns)

        # if the column is numeric, introduce numeric anomalies to it
        if column in numeric_columns:
            value = df.at[index, column]

            # if the data is not null, make it negative
            if pd.notna(value):
                if value != 0:
                    df.at[index, column] = -abs(value)
                else:
                    df.at[index, column] = -1

        # introduce date anomalies to the data
        elif column in date_columns:
            value = pd.to_datetime(
                df.at[index, column],
                errors="coerce"
            )

            # if the data is not null, move the date into the future
            if pd.notna(value):
                future_days = rng.randint(1, 365)

                df.at[index, column] = (
                    pd.Timestamp(as_of_date)
                    + pd.Timedelta(days=future_days)
                )

    return df
