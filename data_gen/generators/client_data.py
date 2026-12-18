import hashlib
import pandas as pd


def generate_households(
    config,
    rngs,
    client_count=None,
    household_count=None,
    client_start_number=1,
    household_start_number=1
):
    rng = rngs["python"]

    if client_count is None:
        client_count = config["synthetic_data"]["scale"]["clients"]

    if household_count is None:
        household_count = config["synthetic_data"]["scale"]["households"]

    if client_count <= 0 or household_count <= 0:
        raise ValueError("Client and household counts must be positive.")

    if household_count > client_count:
        raise ValueError("Household count cannot exceed client count.")

    if client_start_number < 1 or household_start_number < 1:
        raise ValueError("ID starting numbers must be positive.")

    client_ids = []
    for number in range(client_count):
        # make the ID with 8 digits
        golden_client_id = f"GC{client_start_number + number:08d}"   
        client_ids.append(golden_client_id)

    household_ids = []
    for number in range(household_count):
        # make the ID with 8 digits
        household_id = f"HH{household_start_number + number:08d}"   
        household_ids.append(household_id)

    rng.shuffle(client_ids)

    household_members = []

    for number, household_id in enumerate(household_ids):
        household_members.append({
            "household_id": household_id,
            "golden_client_id": client_ids[number],
            "relationship": "HEAD"
        })

    remaining_client_ids = client_ids[household_count:]

    for golden_client_id in remaining_client_ids:
        household_id = rng.choice(household_ids)
        relationship = rng.choice(["SPOUSE", "DEPENDENT"])
        household_members.append({
            "household_id": household_id,
            "golden_client_id": golden_client_id,
            "relationship": relationship
        })

    return pd.DataFrame(household_members)


def generate_clients(
    config,
    households,
    advisors,
    rngs,
    client_count=None,
    start_number=1
):
    fake = rngs["faker"]
    rng = rngs["python"]
    np_rng = rngs["numpy"]

    if client_count is None:
        client_count = config["synthetic_data"]["scale"]["clients"]

    if client_count <= 0:
        raise ValueError("Client count must be positive.")
    if start_number < 1:
        raise ValueError("Client ID starting number must be positive.")
    if households.empty:
        raise ValueError("Cannot generate clients without households.")
    if advisors.empty:
        raise ValueError("Cannot generate clients without advisors.")

    target_aum_values = np_rng.lognormal(mean=11, sigma=1.2, size=client_count)

    sorted_indices = target_aum_values.argsort()[::-1]

    uhnw_count = round(client_count * 0.05)
    hnw_count = round(client_count * 0.25)

    segments = [None] * client_count

    for index in sorted_indices[:uhnw_count]:
        segments[index] = "UHNW"
    for index in sorted_indices[uhnw_count:uhnw_count + hnw_count]:
        segments[index] = "HNW"
    for index in sorted_indices[uhnw_count + hnw_count:]:
        segments[index] = "MASS_AFFLUENT"

    household_lookup = {}
    for _, row in households.iterrows():
        household_lookup[row["golden_client_id"]] = row["household_id"]

    advisor_ids = list(advisors["advisor_id"])
    clients = []

    for number in range(client_count):
        golden_client_id = f"GC{start_number + number:08d}"   # was :06d

        if golden_client_id not in household_lookup:
            raise ValueError(
                f"No household assignment found for {golden_client_id}."
            )

        first_name = fake.first_name()
        middle_name = fake.first_name()
        last_name = fake.last_name()

        synthetic_tax_id = fake.ssn()
        tax_id_hash = hashlib.sha256(
            synthetic_tax_id.encode("utf-8")
        ).hexdigest()

        dob = fake.date_between(start_date="-90y", end_date="-18y")
        email = fake.email()
        phone = fake.phone_number()
        address_line1 = fake.street_address()
        city = fake.city()
        state = fake.state_abbr()
        zip_code = fake.zipcode()

        kyc_status = rng.choice(["VERIFIED", "PENDING", "EXPIRED"])
        risk_profile = rng.choice([
            "CONSERVATIVE", "MODERATE", "GROWTH", "AGGRESSIVE"
        ])

        onboarding_date = fake.date_between(start_date="-20y", end_date="today")
        advisor_id = rng.choice(advisor_ids)

        client = {
            "golden_client_id": golden_client_id,
            "household_id": household_lookup[golden_client_id],
            "first_name": first_name,
            "middle_name": middle_name,
            "last_name": last_name,
            "dob": dob,
            "tax_id_hash": tax_id_hash,
            "email": email,
            "phone": phone,
            "address_line1": address_line1,
            "city": city,
            "state": state,
            "zip": zip_code,
            "segment": segments[number],
            "advisor_id": advisor_id,
            "kyc_status": kyc_status,
            "risk_profile": risk_profile,
            "onboarding_date": onboarding_date,
            "target_aum": round(target_aum_values[number], 2)
        }

        clients.append(client)

    return pd.DataFrame(clients)