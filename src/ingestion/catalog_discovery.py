import argparse
import re
import requests


TLC_CATALOG_URL = "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"
DEFAULT_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
HTTP_HEADERS = {"User-Agent": "nyc-mobility-lakehouse-project/1.0"}


def get_official_tlc_urls() -> tuple[dict[tuple[str, str], str], str]:
    """
    Fetch the official NYC TLC data page and extract published download links.

    Returns:
        trip_url_map: {(vehicle_type, 'YYYY-MM'): 'https://...parquet'}
        zone_lookup_url: verified CSV URL for taxi_zone_lookup.csv
    """
    print(f"[CATALOG] Fetching official TLC page: {TLC_CATALOG_URL}")
    response = requests.get(TLC_CATALOG_URL, headers=HTTP_HEADERS, timeout=30)
    response.raise_for_status()
    html = response.text

    # 1. Extract all .parquet URLs listed on the page
    parquet_links = re.findall(r'https?://[^\s"\'<>]+\.parquet', html)

    trip_url_map: dict[tuple[str, str], str] = {}
    filename_pattern = re.compile(
        r"(yellow|green|fhv|fhvhv)_tripdata_(\d{4}-\d{2})\.parquet$",
        re.IGNORECASE,
    )

    for raw_link in parquet_links:
        clean_link = raw_link.strip()
        match = filename_pattern.search(clean_link)
        if not match:
            continue

        raw_prefix = match.group(1).lower()
        year_month = match.group(2)

        # Standardize TLC's 'fhvhv' filename prefix to our clean 'hvfhv' name
        vehicle_type = "hvfhv" if raw_prefix == "fhvhv" else raw_prefix
        trip_url_map[(vehicle_type, year_month)] = clean_link

    # 2. Extract the official zone lookup CSV link (fallback to known URL if renamed)
    csv_links = re.findall(r'https?://[^\s"\'<>]+zone_lookup\.csv', html, re.IGNORECASE)
    zone_lookup_url = csv_links[0].strip() if csv_links else DEFAULT_ZONE_LOOKUP_URL

    print(f"[CATALOG] Discovered {len(trip_url_map)} published monthly Parquet links.")
    return trip_url_map, zone_lookup_url


if __name__ == "__main__":
    # Quick CLI test: python -m src.ingestion.catalog_discovery --year-month 2025-01
    parser = argparse.ArgumentParser(description="Verify official NYC TLC URLs for a month.")
    parser.add_argument("--year-month", required=True, help="Target month, e.g. 2025-01")
    args = parser.parse_args()

    url_map, zone_url = get_official_tlc_urls()
    print(f"\nZone Lookup URL: {zone_url}")
    print(f"Published trip files for {args.year_month}:")

    for vehicle in ["yellow", "green", "fhv", "hvfhv"]:
        url = url_map.get((vehicle, args.year_month))
        status = url if url else "NOT PUBLISHED"
        print(f"  - {vehicle:<6}: {status}")
