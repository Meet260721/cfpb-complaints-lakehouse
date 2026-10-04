import json
import math
import ssl
import urllib.parse
import urllib.request

import certifi


BASE_URL = (
    "https://www.consumerfinance.gov/"
    "data-research/consumer-complaints/search/api/v1/"
)

TARGET_DATE = "2026-09-23"
PAGE_SIZE = 100

STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
    "DC", "PR", "GU", "VI", "AS", "MP"
]

SMALL_CHANNELS = [
    "Postal mail",
    "Phone",
    "Referral",
    "Fax",
    "Email"
]

ssl_context = ssl.create_default_context(
    cafile=certifi.where()
)


def call_api(params):
    url = BASE_URL + "?" + urllib.parse.urlencode(params)

    with urllib.request.urlopen(
        url,
        timeout=30,
        context=ssl_context
    ) as response:
        return json.loads(
            response.read().decode("utf-8")
        )


def download_partition(extra_params):
    """
    Download one partition that contains fewer than 10,000 records.
    """

    base_params = {
        "date_received_min": TARGET_DATE,
        "date_received_max": TARGET_DATE,
        "size": PAGE_SIZE
    }

    base_params.update(extra_params)

    current_data = call_api(base_params)

    total = current_data["hits"]["total"]["value"]

    if total == 0:
        return []

    if total > 10000:
        raise RuntimeError(
            f"Partition too large: {extra_params} contains {total} records."
        )

    records = list(current_data["hits"]["hits"])

    total_pages = math.ceil(total / PAGE_SIZE)

    for page in range(2, total_pages + 1):

        break_points = current_data["_meta"]["break_points"]

        if str(page) not in break_points:
            raise RuntimeError(
                f"Missing breakpoint for page {page}: {extra_params}"
            )

        bp = break_points[str(page)]

        search_after = f"{bp[0]}_{bp[1]}"

        params = {
            "date_received_min": TARGET_DATE,
            "date_received_max": TARGET_DATE,
            "size": PAGE_SIZE,
            "page": page,
            "frm": (page - 1) * PAGE_SIZE,
            "search_after": search_after
        }

        params.update(extra_params)

        current_data = call_api(params)

        records.extend(
            current_data["hits"]["hits"]
        )

    return records


def recover_web_without_state():
    """
    Search the accessible Web result window for complaints
    that do not have a state.
    """

    records_found = []

    params = {
        "date_received_min": TARGET_DATE,
        "date_received_max": TARGET_DATE,
        "submitted_via": "Web",
        "size": PAGE_SIZE
    }

    current_data = call_api(params)

    for page in range(1, 101):

        records = current_data["hits"]["hits"]

        for hit in records:
            source = hit["_source"]

            if not source.get("state"):
                records_found.append(hit)

        if page == 100:
            break

        next_page = page + 1

        break_points = current_data["_meta"]["break_points"]

        if str(next_page) not in break_points:
            break

        bp = break_points[str(next_page)]

        search_after = f"{bp[0]}_{bp[1]}"

        current_data = call_api({
            "date_received_min": TARGET_DATE,
            "date_received_max": TARGET_DATE,
            "submitted_via": "Web",
            "size": PAGE_SIZE,
            "page": next_page,
            "frm": page * PAGE_SIZE,
            "search_after": search_after
        })

    return records_found


# --------------------------------------------------
# 1. GET EXPECTED DAILY TOTAL
# --------------------------------------------------

daily_info = call_api({
    "date_received_min": TARGET_DATE,
    "date_received_max": TARGET_DATE,
    "size": 1
})

expected_total = daily_info["hits"]["total"]["value"]

print(f"\nExpected CFPB records: {expected_total}")


# --------------------------------------------------
# 2. DOWNLOAD WEB COMPLAINTS BY STATE
# --------------------------------------------------

all_records = []

print("\nDownloading Web complaints by state...")

for state in STATES:

    records = download_partition({
        "submitted_via": "Web",
        "state": state
    })

    if records:
        print(f"{state}: {len(records)}")

    all_records.extend(records)


# --------------------------------------------------
# 3. DOWNLOAD SMALL SUBMISSION CHANNELS
# --------------------------------------------------

print("\nDownloading other submission channels...")

for channel in SMALL_CHANNELS:

    records = download_partition({
        "submitted_via": channel
    })

    print(f"{channel}: {len(records)}")

    all_records.extend(records)


# --------------------------------------------------
# 4. RECOVER WEB COMPLAINTS WITHOUT STATE
# --------------------------------------------------

print("\nRecovering Web complaints without state...")

missing_state_records = recover_web_without_state()

print(
    "No-state Web records recovered:",
    len(missing_state_records)
)

all_records.extend(missing_state_records)


# --------------------------------------------------
# 5. DEDUPLICATE BY COMPLAINT ID
# --------------------------------------------------

unique_records = {}

for hit in all_records:

    complaint = hit["_source"]

    complaint_id = str(
        complaint["complaint_id"]
    )

    unique_records[complaint_id] = complaint


# --------------------------------------------------
# 6. VALIDATE
# --------------------------------------------------

downloaded_total = len(all_records)
unique_total = len(unique_records)
duplicates = downloaded_total - unique_total
missing = expected_total - unique_total

print("\n==============================")
print("FINAL VALIDATION")
print("==============================")

print("Expected:", expected_total)
print("Downloaded:", downloaded_total)
print("Unique:", unique_total)
print("Duplicates removed:", duplicates)
print("Missing:", missing)


# --------------------------------------------------
# 7. DO NOT SAVE INCOMPLETE DATA
# --------------------------------------------------

if unique_total != expected_total:

    raise RuntimeError(
        f"""
VALIDATION FAILED.

CFPB says there should be {expected_total} complaints,
but we collected {unique_total} unique complaints.

Missing: {missing}

The file will NOT be saved.
"""
    )


# --------------------------------------------------
# 8. SAVE CLEAN JSON
# --------------------------------------------------

output_file = f"complaints_{TARGET_DATE}.json"

with open(
    output_file,
    "w",
    encoding="utf-8"
) as f:

    json.dump(
        list(unique_records.values()),
        f,
        ensure_ascii=False
    )


print("\nSUCCESS")
print(f"Saved {unique_total} complaints")
print(f"File: {output_file}")