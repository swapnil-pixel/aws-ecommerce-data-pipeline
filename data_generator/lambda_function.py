"""
AWS Lambda entry point: TEST DATA SIMULATOR, not part of the pipeline.

It stands in for the shop's order system delivering its daily export to S3.
In a real project that delivery comes from the source team; here you run
this function by hand (Lambda console -> Test) whenever you want new data.

Function name:  ecom-source-data-generator   (runtime Python 3.12)
Handler:        lambda_function.lambda_handler
Environment:    ECOM_BUCKET = the data lake bucket

Event formats (the Test event JSON):
    {}                                                  -> yesterday (UTC), matches Airflow's latest run
    {"date": "2026-12-10"}                              -> one day
    {"start_date": "2026-12-10", "end_date": "2026-12-11"}  -> a range (backfill), in date order

Code is deployed by GitHub Actions (.github/workflows/deploy.yml), never edited in the console.
"""

import os
from datetime import datetime, timedelta, timezone

from generate_data import generate_for_date, parse_date

MAX_DAYS_PER_CALL = 31


def dates_from_event(event: dict):
    if event.get("start_date"):
        start = parse_date(event["start_date"])
        end = parse_date(event.get("end_date") or event["start_date"])
    elif event.get("date"):
        start = end = parse_date(event["date"])
    else:
        start = end = (datetime.now(timezone.utc) - timedelta(days=1)).date()

    if end < start:
        raise ValueError(f"end_date {end} is before start_date {start}")
    if (end - start).days + 1 > MAX_DAYS_PER_CALL:
        raise ValueError(f"at most {MAX_DAYS_PER_CALL} days per call")

    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def lambda_handler(event, context):
    bucket = os.environ["ECOM_BUCKET"]
    region = os.environ.get("AWS_REGION", "ap-southeast-2")
    done = []
    for d in dates_from_event(event or {}):
        files = generate_for_date(d, bucket=bucket, region=region)
        print(f"{d}: delivered {len(files)} files to s3://{bucket}/")
        done.append(d.isoformat())
    return {"bucket": bucket, "dates": done}
