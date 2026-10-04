import json
import boto3
import urllib.request
import urllib.parse

from datetime import datetime, timedelta, timezone


BUCKET_NAME = "cfpb-complaints-lakehouse-meet"

BASE_URL = (
    "https://www.consumerfinance.gov/"
    "data-research/consumer-complaints/search/api/v1/"
)

PAGE_SIZE = 100

s3 = boto3.client("s3")


def call_cfpb_api(params):

    url = BASE_URL + "?" + urllib.parse.urlencode(params)

    with urllib.request.urlopen(
        url,
        timeout=30
    ) as response:

        return json.loads(
            response.read().decode("utf-8")
        )


def lambda_handler(event, context):

    # ----------------------------------------
    # 1. Determine ingestion date
    # ----------------------------------------

    if event and event.get("date"):
        target_date = event["date"]
    else:
        target_date = (
            datetime.now(timezone.utc) - timedelta(days=1)
        ).strftime("%Y-%m-%d")

    print("Target date:", target_date)


    # ----------------------------------------
    # 2. Download first page
    # ----------------------------------------

    current_data = call_cfpb_api({
        "date_received_min": target_date,
        "date_received_max": target_date,
        "size": PAGE_SIZE
    })

    total_records = current_data["hits"]["total"]["value"]

    print("CFPB total records:", total_records)


    # ----------------------------------------
    # 3. No records
    # ----------------------------------------

    if total_records == 0:

        return {
            "statusCode": 200,
            "date": target_date,
            "message": "No complaints found.",
            "records_downloaded": 0
        }


    # ----------------------------------------
    # 4. Safety check
    # ----------------------------------------

    if total_records > 10000:

        raise RuntimeError(
            f"{target_date} contains {total_records} complaints. "
            "Daily volume exceeds the current Lambda pagination limit."
        )


    # ----------------------------------------
    # 5. Collect first page
    # ----------------------------------------

    all_hits = list(
        current_data["hits"]["hits"]
    )

    total_pages = (
        total_records + PAGE_SIZE - 1
    ) // PAGE_SIZE

    print("Total pages:", total_pages)


    # ----------------------------------------
    # 6. Download remaining pages
    # ----------------------------------------

    for page in range(2, total_pages + 1):

        break_points = (
            current_data["_meta"]["break_points"]
        )

        breakpoint_value = break_points[str(page)]

        search_after = (
            f"{breakpoint_value[0]}_"
            f"{breakpoint_value[1]}"
        )

        current_data = call_cfpb_api({
            "date_received_min": target_date,
            "date_received_max": target_date,
            "size": PAGE_SIZE,
            "page": page,
            "frm": (page - 1) * PAGE_SIZE,
            "search_after": search_after
        })

        page_hits = current_data["hits"]["hits"]

        all_hits.extend(page_hits)

        print(
            f"Page {page}/{total_pages}: "
            f"{len(page_hits)} records"
        )


    # ----------------------------------------
    # 7. Deduplicate by complaint_id
    # ----------------------------------------

    unique_records = {}

    for hit in all_hits:

        complaint = hit["_source"]

        complaint_id = str(
            complaint["complaint_id"]
        )

        unique_records[complaint_id] = complaint

    records = list(unique_records.values())

    downloaded = len(records)

    print("Unique records:", downloaded)


    # ----------------------------------------
    # 8. Validate
    # ----------------------------------------

    if downloaded != total_records:

        raise RuntimeError(
            f"Validation failed. "
            f"Expected {total_records}, "
            f"downloaded {downloaded} unique complaints."
        )


    # ----------------------------------------
    # 9. Build S3 path
    # ----------------------------------------

    date_object = datetime.strptime(
        target_date,
        "%Y-%m-%d"
    )

    s3_key = (
        "raw/complaints/incremental/"
        f"year={date_object.year}/"
        f"month={date_object.month:02d}/"
        f"day={date_object.day:02d}/"
        "complaints.json"
    )


    # ----------------------------------------
    # 10. Write to S3
    # ----------------------------------------

    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=json.dumps(records),
        ContentType="application/json"
    )

    print("Written to:", s3_key)


    # ----------------------------------------
    # 11. Return result
    # ----------------------------------------

    return {
        "statusCode": 200,
        "date": target_date,
        "expected_records": total_records,
        "records_downloaded": downloaded,
        "unique_records": downloaded,
        "pages_processed": total_pages,
        "s3_key": s3_key
    
