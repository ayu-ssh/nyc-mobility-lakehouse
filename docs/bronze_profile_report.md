# Bronze Data Quality & Schema Profile Report

Total Bronze Parquet files scanned: **12**

## 1. Schema & Column Drift Overview

| Vehicle | Month | Size (MB) | Rows | Cols | Schema Hash | `cbd_congestion_fee` | `request_source` | In-Month Days |
| :--- | :--- | ---: | ---: | ---: | :--- | :---: | :---: | ---: |
| fhv | 2024-12 | 19.7 | 1,913,200 | 7 | `799bd30a8c` | No | No | 31 |
| fhv | 2025-01 | 19.6 | 1,898,108 | 7 | `799bd30a8c` | No | No | 31 |
| fhv | 2026-01 | 20.6 | 1,941,722 | 7 | `799bd30a8c` | No | No | 31 |
| green | 2024-12 | 1.2 | 53,994 | 20 | `942c9e525b` | No | No | 31 |
| green | 2025-01 | 1.1 | 48,326 | 21 | `968426fbb1` | Yes | No | 31 |
| green | 2026-01 | 0.9 | 40,272 | 21 | `968426fbb1` | Yes | No | 31 |
| hvfhv | 2024-12 | 484.0 | 21,068,851 | 24 | `b7e5281b62` | No | No | 31 |
| hvfhv | 2025-01 | 468.3 | 20,405,666 | 25 | `d2b8fdb84c` | Yes | No | 31 |
| hvfhv | 2026-01 | 482.4 | 20,940,373 | 25 | `d2b8fdb84c` | Yes | No | 31 |
| yellow | 2024-12 | 58.7 | 3,668,371 | 19 | `10a02f9f02` | No | No | 31 |
| yellow | 2025-01 | 56.4 | 3,475,226 | 20 | `b4d3c3f828` | Yes | No | 31 |
| yellow | 2026-01 | 61.2 | 3,724,889 | 20 | `b4d3c3f828` | Yes | No | 31 |

## 2. Core Inconsistencies (Timestamps, Durations & Locations)

| Vehicle | Month | Null PU TS | Null DO TS | Outside Month | Dur <= 0s | Dur < 60s | Dur > 4h | Null PU Loc | Null DO Loc | PU=264 (Unk) | PU=265 (OutNYC) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fhv | 2024-12 | 0 | 0 | 0 | 0 (0.00%) | 7,635 (0.40%) | 4,804 | 1,663,107 (86.93%) | 334,245 (17.47%) | 0 | 2,322 |
| fhv | 2025-01 | 0 | 0 | 0 | 51 (0.00%) | 8,539 (0.45%) | 4,359 | 1,576,273 (83.04%) | 306,031 (16.12%) | 0 | 2,805 |
| fhv | 2026-01 | 0 | 0 | 0 | 1 (0.00%) | 6,265 (0.32%) | 3,385 | 1,646,462 (84.79%) | 216,251 (11.14%) | 0 | 855 |
| green | 2024-12 | 0 | 0 | 18 | 60 (0.11%) | 1,738 (3.22%) | 270 | 0 (0.00%) | 0 (0.00%) | 104 | 43 |
| green | 2025-01 | 0 | 0 | 43 | 48 (0.10%) | 1,459 (3.02%) | 242 | 0 (0.00%) | 0 (0.00%) | 105 | 18 |
| green | 2026-01 | 0 | 0 | 22 | 29 (0.07%) | 1,198 (2.97%) | 123 | 0 (0.00%) | 0 (0.00%) | 92 | 38 |
| hvfhv | 2024-12 | 0 | 0 | 0 | 3 (0.00%) | 1,571 (0.01%) | 179 | 0 (0.00%) | 0 (0.00%) | 0 | 757 |
| hvfhv | 2025-01 | 0 | 0 | 0 | 4 (0.00%) | 1,402 (0.01%) | 108 | 0 (0.00%) | 0 (0.00%) | 0 | 773 |
| hvfhv | 2026-01 | 0 | 0 | 0 | 1 (0.00%) | 1,463 (0.01%) | 256 | 0 (0.00%) | 0 (0.00%) | 0 | 1,030 |
| yellow | 2024-12 | 0 | 0 | 34 | 1,223 (0.03%) | 46,277 (1.26%) | 2,008 | 0 (0.00%) | 0 (0.00%) | 9,580 | 2,153 |
| yellow | 2025-01 | 0 | 0 | 22 | 2,051 (0.06%) | 38,060 (1.10%) | 1,278 | 0 (0.00%) | 0 (0.00%) | 8,141 | 1,380 |
| yellow | 2026-01 | 0 | 0 | 7 | 45,070 (1.21%) | 38,677 (1.04%) | 1,543 | 0 (0.00%) | 0 (0.00%) | 4,391 | 1,539 |

## 3. Dataset-Specific Anomalies (Distance, Fares, Payments & Wait Times)

### `fhv` — `2024-12` (1,913,200 rows)

### `fhv` — `2025-01` (1,898,108 rows)

### `fhv` — `2026-01` (1,941,722 rows)

### `green` — `2024-12` (53,994 rows)
- **Distance:** null=0, <=0 mi=3,002 (5.56%), >200 mi=14
- **Payments (Taxi):** void(6)=0, flex_fare(0)=0 (0.00%), null=1,981
- **Fares:** null_base=0, neg_base=165, zero_base=44, neg_total_amount=169
- **Passengers:** null=1,981 (3.67%), zero=747

### `green` — `2025-01` (48,326 rows)
- **Distance:** null=0, <=0 mi=2,671 (5.53%), >200 mi=21
- **Payments (Taxi):** void(6)=0, flex_fare(0)=0 (0.00%), null=1,836
- **Fares:** null_base=0, neg_base=150, zero_base=41, neg_total_amount=153
- **Passengers:** null=1,836 (3.80%), zero=647
- **CBD Congestion Fee:** positive=3,307 (6.84%), negative=0, null=1,836

### `green` — `2026-01` (40,272 rows)
- **Distance:** null=0, <=0 mi=1,290 (3.20%), >200 mi=7
- **Payments (Taxi):** void(6)=0, flex_fare(0)=0 (0.00%), null=5,414
- **Fares:** null_base=0, neg_base=119, zero_base=531, neg_total_amount=120
- **Passengers:** null=5,414 (13.44%), zero=562
- **CBD Congestion Fee:** positive=3,124 (7.76%), negative=0, null=0

### `hvfhv` — `2024-12` (21,068,851 rows)
- **Distance:** null=0, <=0 mi=3,218 (0.02%), >200 mi=89
- **Fares:** null_base=0, neg_base=2,010, zero_base=31,868
- **HVFHV Wait & Driver Pay:** null_req_ts=0, neg_wait=251,265, wait>2h=32, neg_driver_pay=995, licenses=['HV0003', 'HV0005']

### `hvfhv` — `2025-01` (20,405,666 rows)
- **Distance:** null=0, <=0 mi=2,606 (0.01%), >200 mi=67
- **Fares:** null_base=0, neg_base=2,427, zero_base=14,777
- **CBD Congestion Fee:** positive=6,300,212 (30.87%), negative=0, null=0
- **HVFHV Wait & Driver Pay:** null_req_ts=0, neg_wait=199,788, wait>2h=23, neg_driver_pay=313, licenses=['HV0003', 'HV0005']

### `hvfhv` — `2026-01` (20,940,373 rows)
- **Distance:** null=0, <=0 mi=2,782 (0.01%), >200 mi=120
- **Fares:** null_base=0, neg_base=29,965, zero_base=70,530
- **CBD Congestion Fee:** positive=6,585,944 (31.45%), negative=0, null=0
- **HVFHV Wait & Driver Pay:** null_req_ts=0, neg_wait=267,757, wait>2h=390, neg_driver_pay=56, licenses=['HV0003', 'HV0005']

### `yellow` — `2024-12` (3,668,371 rows)
- **Distance:** null=0, <=0 mi=75,450 (2.06%), >200 mi=91
- **Payments (Taxi):** void(6)=0, flex_fare(0)=326,291 (8.89%), null=0
- **Fares:** null_base=0, neg_base=78,444, zero_base=2,053, neg_total_amount=70,496
- **Passengers:** null=326,291 (8.89%), zero=30,397

### `yellow` — `2025-01` (3,475,226 rows)
- **Distance:** null=0, <=0 mi=90,893 (2.62%), >200 mi=122
- **Payments (Taxi):** void(6)=0, flex_fare(0)=540,149 (15.54%), null=0
- **Fares:** null_base=0, neg_base=144,118, zero_base=1,398, neg_total_amount=63,037
- **Passengers:** null=540,149 (15.54%), zero=24,656
- **CBD Congestion Fee:** positive=2,246,495 (64.64%), negative=6,553, null=0

### `yellow` — `2026-01` (3,724,889 rows)
- **Distance:** null=0, <=0 mi=125,738 (3.38%), >200 mi=115
- **Payments (Taxi):** void(6)=0, flex_fare(0)=1,088,058 (29.21%), null=0
- **Fares:** null_base=0, neg_base=39,463, zero_base=2,082, neg_total_amount=39,984
- **Passengers:** null=1,088,058 (29.21%), zero=14,787
- **CBD Congestion Fee:** positive=2,606,017 (69.96%), negative=25,197, null=0

## 4. Exact Physical Schemas Observed

### `fhv` (hash `799bd30a8c` — first seen in `2024-12`)
`dispatching_base_num` (string), `pickup_datetime` (timestamp_ntz), `dropOff_datetime` (timestamp_ntz), `PUlocationID` (bigint), `DOlocationID` (bigint), `SR_Flag` (bigint), `Affiliated_base_number` (string)

### `green` (hash `942c9e525b` — first seen in `2024-12`)
`VendorID` (int), `lpep_pickup_datetime` (timestamp_ntz), `lpep_dropoff_datetime` (timestamp_ntz), `store_and_fwd_flag` (string), `RatecodeID` (bigint), `PULocationID` (int), `DOLocationID` (int), `passenger_count` (bigint), `trip_distance` (double), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `ehail_fee` (double), `improvement_surcharge` (double), `total_amount` (double), `payment_type` (bigint), `trip_type` (bigint), `congestion_surcharge` (double)

### `green` (hash `968426fbb1` — first seen in `2025-01`)
`VendorID` (int), `lpep_pickup_datetime` (timestamp_ntz), `lpep_dropoff_datetime` (timestamp_ntz), `store_and_fwd_flag` (string), `RatecodeID` (bigint), `PULocationID` (int), `DOLocationID` (int), `passenger_count` (bigint), `trip_distance` (double), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `ehail_fee` (double), `improvement_surcharge` (double), `total_amount` (double), `payment_type` (bigint), `trip_type` (bigint), `congestion_surcharge` (double), `cbd_congestion_fee` (double)

### `hvfhv` (hash `b7e5281b62` — first seen in `2024-12`)
`hvfhs_license_num` (string), `dispatching_base_num` (string), `originating_base_num` (string), `request_datetime` (timestamp_ntz), `on_scene_datetime` (timestamp_ntz), `pickup_datetime` (timestamp_ntz), `dropoff_datetime` (timestamp_ntz), `PULocationID` (int), `DOLocationID` (int), `trip_miles` (double), `trip_time` (bigint), `base_passenger_fare` (double), `tolls` (double), `bcf` (double), `sales_tax` (double), `congestion_surcharge` (double), `airport_fee` (double), `tips` (double), `driver_pay` (double), `shared_request_flag` (string), `shared_match_flag` (string), `access_a_ride_flag` (string), `wav_request_flag` (string), `wav_match_flag` (string)

### `hvfhv` (hash `d2b8fdb84c` — first seen in `2025-01`)
`hvfhs_license_num` (string), `dispatching_base_num` (string), `originating_base_num` (string), `request_datetime` (timestamp_ntz), `on_scene_datetime` (timestamp_ntz), `pickup_datetime` (timestamp_ntz), `dropoff_datetime` (timestamp_ntz), `PULocationID` (int), `DOLocationID` (int), `trip_miles` (double), `trip_time` (bigint), `base_passenger_fare` (double), `tolls` (double), `bcf` (double), `sales_tax` (double), `congestion_surcharge` (double), `airport_fee` (double), `tips` (double), `driver_pay` (double), `shared_request_flag` (string), `shared_match_flag` (string), `access_a_ride_flag` (string), `wav_request_flag` (string), `wav_match_flag` (string), `cbd_congestion_fee` (double)

### `yellow` (hash `10a02f9f02` — first seen in `2024-12`)
`VendorID` (int), `tpep_pickup_datetime` (timestamp_ntz), `tpep_dropoff_datetime` (timestamp_ntz), `passenger_count` (bigint), `trip_distance` (double), `RatecodeID` (bigint), `store_and_fwd_flag` (string), `PULocationID` (int), `DOLocationID` (int), `payment_type` (bigint), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `improvement_surcharge` (double), `total_amount` (double), `congestion_surcharge` (double), `Airport_fee` (double)

### `yellow` (hash `b4d3c3f828` — first seen in `2025-01`)
`VendorID` (int), `tpep_pickup_datetime` (timestamp_ntz), `tpep_dropoff_datetime` (timestamp_ntz), `passenger_count` (bigint), `trip_distance` (double), `RatecodeID` (bigint), `store_and_fwd_flag` (string), `PULocationID` (int), `DOLocationID` (int), `payment_type` (bigint), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `improvement_surcharge` (double), `total_amount` (double), `congestion_surcharge` (double), `Airport_fee` (double), `cbd_congestion_fee` (double)

