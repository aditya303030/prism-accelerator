import pandas as pd

from utilities.noise import (
    introduce_name_variations,
    introduce_missing_values,
    introduce_stale_contact_details,
    introduce_duplicates,
    vary_phone_formats,
    vary_address_format
)


def generate_crm_contacts(
    config,
    golden_clients,
    rngs,
    contact_start_number=1,
    duplicate_start_number=1,
    orphan_start_number=1
):
    rng = rngs["python"]
    fake = rngs["faker"]

    noise_rates = config["synthetic_data"]["noise_rates"]

    if golden_clients.empty:
        raise ValueError("can't generate CRM contacts without any clients")

    contacts = []

    for number, (_, client) in enumerate(golden_clients.iterrows(), start=1):
        contact_id = f"CRM{contact_start_number + number - 1:08d}"

        dob = client["dob"].strftime(
            rng.choice(["%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y"])
        )

        
        created_at = fake.date_time_between(start_date="-10y", end_date="now")
        updated_at = fake.date_time_between(start_date=created_at, end_date="now")

        contact = {
            "contact_id": contact_id,
            "golden_client_id": client["golden_client_id"],
            "first_name": client["first_name"],
            "middle_name": client["middle_name"],
            "last_name": client["last_name"],
            "dob": dob,
            "email": client["email"],
            "phone": client["phone"],
            "address_line1": client["address_line1"],
            "city": client["city"],
            "state": client["state"],
            "zip": client["zip"],
            "segment": client["segment"],
            "advisor_id": client["advisor_id"],
            "created_at": created_at,
            "updated_at": updated_at
        }

        contacts.append(contact)

    contacts_df = pd.DataFrame(contacts)

    previous_contact_details = golden_clients[["golden_client_id"]].copy()
    previous_contact_details["address_line1"] = [
        fake.street_address() for _ in range(len(golden_clients))
    ]
    previous_contact_details["email"] = [
        fake.email() for _ in range(len(golden_clients))
    ]

    # Address-only staleness (matches the `stale_crm_address` key name).
    contacts_df = introduce_stale_contact_details(
        contacts_df,
        previous_contact_details,
        "golden_client_id",
        ["address_line1"],
        noise_rates["stale_crm_address"],
        rngs
    )

    # Single-sample nickname-or-typo on first_name; total modified = rate.
    contacts_df = introduce_name_variations(
        contacts_df,
        "first_name",
        noise_rates["nicknames_typos"],
        rngs
    )

    contacts_df = introduce_missing_values(
        contacts_df,
        ["email", "phone"],
        noise_rates["missing_contact_info"],
        rngs
    )

    contacts_df = introduce_duplicates(
        contacts_df,
        noise_rates["crm_duplicates"],
        rngs,
        "contact_id",
        "CRM_DUP",
        start_number=duplicate_start_number
    )

    orphan_count = round(len(golden_clients) * noise_rates["crm_orphans"])
    orphan_contacts = []

    for number in range(orphan_count):
        created_at = fake.date_time_between(start_date="-5y", end_date="now")

        orphan_contact = {
            "contact_id": f"CRM_ORPHAN{orphan_start_number + number:08d}",   # was :06d
            "golden_client_id": None,
            "first_name": fake.first_name(),
            "middle_name": fake.first_name(),
            "last_name": fake.last_name(),
            "dob": None,
            "email": fake.email(),
            "phone": fake.phone_number(),
            "address_line1": fake.street_address(),
            "city": fake.city(),
            "state": fake.state_abbr(),
            "zip": fake.zipcode(),
            "segment": None,
            "advisor_id": None,
            "created_at": created_at,
            "updated_at": created_at
        }

        orphan_contacts.append(orphan_contact)

    orphan_contacts_df = pd.DataFrame(orphan_contacts)

    contacts_df = pd.concat([contacts_df, orphan_contacts_df], ignore_index=True)

    contacts_df = vary_phone_formats(
        contacts_df,
        "phone",
        noise_rates["phone_format_variations"],
        rngs
    )

    contacts_df = vary_address_format(
        contacts_df,
        "address_line1",
        noise_rates["address_format_variations"],
        rngs
    )

    return contacts_df


def generate_crm_interactions(contacts, rngs, start_number=1):
    fake = rngs["faker"]
    rng = rngs["python"]

    if contacts.empty:
        raise ValueError("Cannot generate interactions without CRM contacts.")

    interaction_types = ["MEETING", "CALL", "EMAIL", "REVIEW", "COMPLAINT"]
    channels = ["IN_PERSON", "PHONE", "VIDEO", "PORTAL"]
    sentiments = ["POSITIVE", "NEUTRAL", "NEGATIVE"]
    case_statuses = ["OPEN", "CLOSED"]

    interactions = []
    interaction_number = start_number

    for _, contact in contacts.iterrows():
        contact_id = contact["contact_id"]
        number_of_interactions = rng.randint(1, 10)

        for _ in range(number_of_interactions):
            interaction_type = rng.choice(interaction_types)
            interaction_date = fake.date_between(
                start_date=contact["created_at"].date(),
                end_date="today"
            )

            is_complaint = (interaction_type == "COMPLAINT")

            if is_complaint:
                case_status = rng.choice(case_statuses)
            else:
                case_status = None

            interaction = {
                "interaction_id": f"INT{interaction_number:010d}",
                "contact_id": contact_id,
                "interaction_type": interaction_type,
                "channel": rng.choice(channels),
                "interaction_date": interaction_date,
                "sentiment": rng.choice(sentiments),
                "is_complaint": is_complaint,
                "case_status": case_status,
                "notes": fake.sentence(nb_words=10)
            }

            interactions.append(interaction)
            interaction_number += 1

    return pd.DataFrame(interactions)