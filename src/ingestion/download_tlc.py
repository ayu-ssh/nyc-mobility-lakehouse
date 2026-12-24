import argparse
import os
import tempfile
import time
from urllib.parse import urlparse

import boto3
import requests
from botocore.exceptions import ClientError

from src.ingestion.catalog_discovery import HTTP_HEADERS, get_official_tlc_urls


ALL_VEHICLES = ["yellow", "green", "fhv", "hvfhv"]
CHUNK_SIZE_BYTES = 8 * 1024 * 1024  # 8 MB streaming chunks (keeps RAM low)
MAX_RETRIES = 3


def get_s3_client():
    """Create a boto3 S3 client pointed at our local MinIO container."""
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )


def ensure_bucket_exists(s3_client, bucket_name: str) -> None:
    """Create the MinIO Bronze bucket automatically on the first run."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError:
        print(f"[MINIO] Bucket '{bucket_name}' not found. Creating it...")
        s3_client.create_bucket(Bucket=bucket_name)


def file_exists_in_minio(s3_client, bucket_name: str, s3_key: str) -> bool:
    """Check if an object is already in MinIO (makes re-runs idempotent)."""
    try:
        meta = s3_client.head_object(Bucket=bucket_name, Key=s3_key)
        return meta.get("ContentLength", 0) > 0
    except ClientError:
        return False


def download_to_minio(
    s3_client,
    bucket_name: str,
    url: str,
    s3_key: str,
    force: bool = False,
) -> str:
    """Stream a published TLC file to a temp file and upload it untouched to MinIO."""
    if not force and file_exists_in_minio(s3_client, bucket_name, s3_key):
        print(f"[SKIP] Already exists in Bronze: s3://{bucket_name}/{s3_key}")
        return "skipped"

    # Retry loop handles temporary CloudFront 403 rate limits or 5xx network blips
    for attempt in range(1, MAX_RETRIES + 1):
        tmp_path = None
        try:
            print(f"[PULL] Attempt {attempt}/{MAX_RETRIES} -> {url}")
            with requests.get(url, headers=HTTP_HEADERS, stream=True, timeout=60) as response:
                if response.status_code in (403, 429, 500, 502, 503, 504):
                    raise requests.HTTPError(
                        f"Temporary HTTP {response.status_code} for published link {url}"
                    )
                response.raise_for_status()

                with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
                    tmp_path = tmp_file.name
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE_BYTES):
                        if chunk:
                            tmp_file.write(chunk)

            file_size_bytes = os.path.getsize(tmp_path)
            if file_size_bytes == 0:
                raise ValueError(f"Downloaded empty 0-byte file from {url}")

            size_mb = file_size_bytes / (1024 * 1024)
            print(f"[UPLOAD] {size_mb:.1f} MB -> s3://{bucket_name}/{s3_key}")
            s3_client.upload_file(tmp_path, bucket_name, s3_key)
            return "uploaded"

        except Exception as exc:
            print(f"[WARN] Attempt {attempt} failed: {exc}")
            if attempt == MAX_RETRIES:
                raise RuntimeError(f"Failed to ingest {url} after {MAX_RETRIES} attempts.") from exc
            wait_sec = attempt * 5
            print(f"[RETRY] Waiting {wait_sec}s before retrying...")
            time.sleep(wait_sec)

        finally:
            # Always delete the temp file so container disk space never fills up
            if tmp_path and os.path.exists(tmp_path):
                os.remove(tmp_path)

    return "failed"


def expected_bronze_key(vehicle: str, year_month: str) -> str:
    prefix = "fhvhv" if vehicle == "hvfhv" else vehicle
    return f"bronze/trips/vehicle_type={vehicle}/year_month={year_month}/{prefix}_tripdata_{year_month}.parquet"


def run_bronze_ingestion(
    year_month: str,
    vehicles: list[str],
    force: bool = False,
    fail_if_missing: bool = False,
) -> dict[str, int]:
    bucket_name = os.getenv("MINIO_BUCKET", "nyc-tlc")
    s3_client = get_s3_client()
    ensure_bucket_exists(s3_client, bucket_name)

    # Fast path: skip scraping nyc.gov when all requested files are already in Bronze
    if not force:
        existing_all = all(
            file_exists_in_minio(s3_client, bucket_name, expected_bronze_key(v, year_month))
            for v in vehicles
        )
        zone_exists = file_exists_in_minio(
            s3_client, bucket_name, "bronze/reference/taxi_zone_lookup.csv"
        )
        if existing_all and zone_exists:
            print(
                f"[SKIP] All {len(vehicles)} Bronze file(s) and zone lookup already exist "
                f"for {year_month} — skipping catalog scrape."
            )
            return {"uploaded": 0, "skipped": len(vehicles), "not_published": 0}

    # Step 1: Discover verified URLs from the official NYC TLC catalog page
    trip_url_map, zone_lookup_url = get_official_tlc_urls()

    # Step 2: Seed the static taxi_zone_lookup.csv once
    download_to_minio(
        s3_client=s3_client,
        bucket_name=bucket_name,
        url=zone_lookup_url,
        s3_key="bronze/reference/taxi_zone_lookup.csv",
        force=False,
    )

    # Step 3: Download each requested vehicle dataset for the target month
    summary = {"uploaded": 0, "skipped": 0, "not_published": 0}

    for vehicle in vehicles:
        url = trip_url_map.get((vehicle, year_month))
        if not url:
            print(f"[NOT PUBLISHED] No official TLC link for {vehicle} {year_month}. Skipping.")
            summary["not_published"] += 1
            continue

        # Keep TLC's exact filename inside our clean Hive-partitioned Bronze path
        original_filename = os.path.basename(urlparse(url).path)
        s3_key = f"bronze/trips/vehicle_type={vehicle}/year_month={year_month}/{original_filename}"

        status = download_to_minio(
            s3_client=s3_client,
            bucket_name=bucket_name,
            url=url,
            s3_key=s3_key,
            force=force,
        )
        summary[status] += 1
        time.sleep(1)  # Polite pause between files to avoid CloudFront rate limits

    print(
        f"\n[DONE] Bronze ingestion for {year_month} complete -> "
        f"uploaded={summary['uploaded']}, skipped={summary['skipped']}, "
        f"not_published={summary['not_published']}"
    )

    if fail_if_missing and summary["not_published"] > 0:
        raise SystemExit(
            f"Missing {summary['not_published']} unpublished TLC file(s) for {year_month}."
        )
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest NYC TLC raw Parquet files to MinIO Bronze.")
    parser.add_argument("--year-month", required=True, help="Target month in YYYY-MM format (e.g. 2025-01)")
    parser.add_argument(
        "--vehicles",
        nargs="+",
        choices=ALL_VEHICLES,
        default=ALL_VEHICLES,
        help="Subset of vehicles to ingest (default: all 4)",
    )
    parser.add_argument("--force", action="store_true", help="Re-download even if file exists in MinIO")
    parser.add_argument(
        "--fail-if-missing",
        action="store_true",
        help="Exit non-zero if any requested vehicle file is not yet published by TLC",
    )
    args = parser.parse_args()

    run_bronze_ingestion(
        year_month=args.year_month,
        vehicles=args.vehicles,
        force=args.force,
        fail_if_missing=args.fail_if_missing,
    )
