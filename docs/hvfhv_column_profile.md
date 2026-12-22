# HVFHV (Uber & Lyft) — Column-by-Column Deep Profile

## HVFHV — `2024-12` (21,068,851 rows, 24 columns)

**Physical Schema:** `hvfhs_license_num` (string), `dispatching_base_num` (string), `originating_base_num` (string), `request_datetime` (timestamp_ntz), `on_scene_datetime` (timestamp_ntz), `pickup_datetime` (timestamp_ntz), `dropoff_datetime` (timestamp_ntz), `PULocationID` (int), `DOLocationID` (int), `trip_miles` (double), `trip_time` (bigint), `base_passenger_fare` (double), `tolls` (double), `bcf` (double), `sales_tax` (double), `congestion_surcharge` (double), `airport_fee` (double), `tips` (double), `driver_pay` (double), `shared_request_flag` (string), `shared_match_flag` (string), `access_a_ride_flag` (string), `wav_request_flag` (string), `wav_match_flag` (string)

### 1. Timestamps, Durations & Wait Times (seconds)
- **Pickup range:** `2024-12-01 00:00:00` to `2024-12-31 23:59:59` (nulls: `0`, outside `2024-12`: `0`)
- **Dropoff range:** `2024-12-01 00:01:33` to `2025-01-01 02:04:13` (nulls: `0`)
- **Request & On-Scene nulls:** `request_datetime` nulls=`0`, `on_scene_datetime` nulls=`5,121,638` (24.31%)
- **Duration flags (`dropoff - pickup`):** zero/neg=`3`, 1-59s=`1,571` (0.01%), over 4h=`179`, `|trip_time - dur_sec| > 5s`=`3` (0.00%)
- **Duration (sec):** min=`0`, p01=`190`, p05=`302`, p50=`980`, p95=`3,038`, p99=`4,557`, p99.9=`6,760`, max=`30,150`
- **Wait time (`pickup - request`, sec):** neg=`251,265` (1.19%), zero=`337`, over 2h=`32` | min=`-35,074`, p01=`-52`, p05=`92`, p50=`266`, p95=`714`, p99=`1,067`, p99.9=`1,805`, max=`12,235`
- **Negative wait magnitude (`wait < 0` only):** p05=`-1,062s`, p50=`-287s`, p95=`-1s`

### 2. Platform & Base Breakdown (`hvfhs_license_num`)
- **`dispatching_base_num`:** distinct=`2`, null/blank=`0` | **`originating_base_num`:** distinct=`6`, nulls=`5,121,647` (24.31%), blank=`0`

| License | Platform | Rows | Share | Null On-Scene | Null Orig Base | Neg Wait | Neg Fare | Zero Fare | Neg Driver Pay | Shared Req (Y) | Access-a-Ride (Y) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `HV0003` | Uber | 15,931,514 | 75.62% | 0 (0.00%) | 9 (0.00%) | 160,076 | 1,972 | 444 | 995 | 840,219 | 15,219 |
| `HV0005` | Lyft | 5,137,337 | 24.38% | 5,121,638 (99.69%) | 5,121,638 (99.69%) | 91,189 | 38 | 31,424 | 0 | 0 | 6,204 |

### 3. Location Columns
- **`PULocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`0`, `265 (Outside NYC)`=`757`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`0`, `265 (Outside NYC)`=`928,674`
- **Complete NYC OD pairs (`1..263` both):** `20,139,677` (95.59%)

### 4. Distance, Time & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_miles` | 0 | 0 | 3,218 | 0.00 | 0.46 | 2.95 | 27.87 | 53.33 | 555.25 |
| `trip_time` | 0 | 0 | 6 | 0.00 | 190.00 | 980.00 | 4,557.00 | 6,760.00 | 30,150.00 |
| `base_passenger_fare` | 0 | 2,010 | 31,868 | -25.59 | 6.44 | 20.03 | 130.95 | 238.56 | 2,473.36 |
| `tolls` | 0 | 0 | 18,211,487 | 0.00 | 0.00 | 0.00 | 21.32 | 35.01 | 109.61 |
| `bcf` | 0 | 0 | 105,974 | 0.00 | 0.15 | 0.55 | 3.73 | 6.69 | 68.02 |
| `sales_tax` | 0 | 0 | 723,721 | 0.00 | 0.00 | 1.67 | 10.41 | 16.84 | 101.47 |
| `congestion_surcharge` | 0 | 0 | 13,292,717 | 0.00 | 0.00 | 0.00 | 2.75 | 2.75 | 5.50 |
| `airport_fee` | 0 | 0 | 19,259,060 | 0.00 | 0.00 | 0.00 | 2.50 | 2.50 | 7.25 |
| `cbd_congestion_fee` | *(not in file)* | — | — | — | — | — | — | — | — |
| `tips` | 0 | 0 | 16,992,582 | 0.00 | 0.00 | 0.00 | 19.02 | 36.05 | 336.21 |
| `driver_pay` | 0 | 995 | 5,099 | -105.38 | 4.46 | 16.06 | 90.09 | 155.06 | 1,237.60 |

### 5. Y/N Flag Columns

| Flag Column | `Y` | `N` | `NULL` | Blank / Space | Other |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `shared_request_flag` | 840,219 (3.99%) | 20,228,632 (96.01%) | 0 | 0 | 0 |
| `shared_match_flag` | 484,586 (2.30%) | 20,584,265 (97.70%) | 0 | 0 | 0 |
| `access_a_ride_flag` | 21,423 (0.10%) | 21,047,428 (99.90%) | 0 | 0 | 0 |
| `wav_request_flag` | 54,651 (0.26%) | 21,014,200 (99.74%) | 0 | 0 | 0 |
| `wav_match_flag` | 1,967,665 (9.34%) | 19,101,186 (90.66%) | 0 | 0 | 0 |

---

## HVFHV — `2025-01` (20,405,666 rows, 25 columns)

**Physical Schema:** `hvfhs_license_num` (string), `dispatching_base_num` (string), `originating_base_num` (string), `request_datetime` (timestamp_ntz), `on_scene_datetime` (timestamp_ntz), `pickup_datetime` (timestamp_ntz), `dropoff_datetime` (timestamp_ntz), `PULocationID` (int), `DOLocationID` (int), `trip_miles` (double), `trip_time` (bigint), `base_passenger_fare` (double), `tolls` (double), `bcf` (double), `sales_tax` (double), `congestion_surcharge` (double), `airport_fee` (double), `tips` (double), `driver_pay` (double), `shared_request_flag` (string), `shared_match_flag` (string), `access_a_ride_flag` (string), `wav_request_flag` (string), `wav_match_flag` (string), `cbd_congestion_fee` (double)

### 1. Timestamps, Durations & Wait Times (seconds)
- **Pickup range:** `2025-01-01 00:00:00` to `2025-01-31 23:59:59` (nulls: `0`, outside `2025-01`: `0`)
- **Dropoff range:** `2025-01-01 00:01:48` to `2025-02-01 01:50:34` (nulls: `0`)
- **Request & On-Scene nulls:** `request_datetime` nulls=`0`, `on_scene_datetime` nulls=`5,035,135` (24.68%)
- **Duration flags (`dropoff - pickup`):** zero/neg=`4`, 1-59s=`1,402` (0.01%), over 4h=`108`, `|trip_time - dur_sec| > 5s`=`0` (0.00%)
- **Duration (sec):** min=`0`, p01=`187`, p05=`294`, p50=`903`, p95=`2,541`, p99=`3,673`, p99.9=`5,326`, max=`29,402`
- **Wait time (`pickup - request`, sec):** neg=`199,788` (0.98%), zero=`208`, over 2h=`23` | min=`-11,148`, p01=`10`, p05=`86`, p50=`231`, p95=`605`, p99=`926`, p99.9=`1,461`, max=`10,701`
- **Negative wait magnitude (`wait < 0` only):** p05=`-1,213s`, p50=`-356s`, p95=`-1s`

### 2. Platform & Base Breakdown (`hvfhs_license_num`)
- **`dispatching_base_num`:** distinct=`2`, null/blank=`0` | **`originating_base_num`:** distinct=`6`, nulls=`5,035,135` (24.68%), blank=`0`

| License | Platform | Rows | Share | Null On-Scene | Null Orig Base | Neg Wait | Neg Fare | Zero Fare | Neg Driver Pay | Shared Req (Y) | Access-a-Ride (Y) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `HV0003` | Uber | 15,356,455 | 75.26% | 0 (0.00%) | 0 (0.00%) | 120,967 | 2,393 | 832 | 313 | 837,272 | 14,491 |
| `HV0005` | Lyft | 5,049,211 | 24.74% | 5,035,135 (99.72%) | 5,035,135 (99.72%) | 78,821 | 34 | 13,945 | 0 | 0 | 5,979 |

### 3. Location Columns
- **`PULocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`0`, `265 (Outside NYC)`=`773`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`0`, `265 (Outside NYC)`=`815,255`
- **Complete NYC OD pairs (`1..263` both):** `19,589,883` (96.00%)

### 4. Distance, Time & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_miles` | 0 | 0 | 2,606 | 0.00 | 0.46 | 2.83 | 26.31 | 50.53 | 507.22 |
| `trip_time` | 0 | 0 | 4 | 0.00 | 187.00 | 903.00 | 3,673.00 | 5,326.00 | 29,402.00 |
| `base_passenger_fare` | 0 | 2,427 | 14,777 | -27.98 | 6.41 | 18.00 | 107.35 | 191.40 | 1,420.40 |
| `tolls` | 0 | 0 | 17,779,819 | 0.00 | 0.00 | 0.00 | 20.00 | 31.16 | 107.62 |
| `bcf` | 0 | 0 | 81,511 | 0.00 | 0.16 | 0.49 | 3.02 | 5.42 | 39.02 |
| `sales_tax` | 0 | 0 | 583,350 | 0.00 | 0.00 | 1.52 | 8.65 | 14.85 | 114.32 |
| `congestion_surcharge` | 0 | 0 | 12,729,465 | 0.00 | 0.00 | 0.00 | 2.75 | 2.75 | 5.50 |
| `airport_fee` | 0 | 0 | 18,862,790 | 0.00 | 0.00 | 0.00 | 2.50 | 2.50 | 7.25 |
| `cbd_congestion_fee` | 0 | 0 | 14,105,454 | 0.00 | 0.00 | 0.00 | 1.50 | 1.50 | 3.00 |
| `tips` | 0 | 0 | 16,642,254 | 0.00 | 0.00 | 0.00 | 15.00 | 31.40 | 201.98 |
| `driver_pay` | 0 | 313 | 4,225 | -55.02 | 4.02 | 13.94 | 77.16 | 140.01 | 994.20 |

### 5. Y/N Flag Columns

| Flag Column | `Y` | `N` | `NULL` | Blank / Space | Other |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `shared_request_flag` | 837,272 (4.10%) | 19,568,394 (95.90%) | 0 | 0 | 0 |
| `shared_match_flag` | 472,354 (2.31%) | 19,933,312 (97.69%) | 0 | 0 | 0 |
| `access_a_ride_flag` | 20,470 (0.10%) | 20,385,196 (99.90%) | 0 | 0 | 0 |
| `wav_request_flag` | 51,150 (0.25%) | 20,354,516 (99.75%) | 0 | 0 | 0 |
| `wav_match_flag` | 1,854,513 (9.09%) | 18,551,153 (90.91%) | 0 | 0 | 0 |

---

## HVFHV — `2026-01` (20,940,373 rows, 25 columns)

**Physical Schema:** `hvfhs_license_num` (string), `dispatching_base_num` (string), `originating_base_num` (string), `request_datetime` (timestamp_ntz), `on_scene_datetime` (timestamp_ntz), `pickup_datetime` (timestamp_ntz), `dropoff_datetime` (timestamp_ntz), `PULocationID` (int), `DOLocationID` (int), `trip_miles` (double), `trip_time` (bigint), `base_passenger_fare` (double), `tolls` (double), `bcf` (double), `sales_tax` (double), `congestion_surcharge` (double), `airport_fee` (double), `tips` (double), `driver_pay` (double), `shared_request_flag` (string), `shared_match_flag` (string), `access_a_ride_flag` (string), `wav_request_flag` (string), `wav_match_flag` (string), `cbd_congestion_fee` (double)

### 1. Timestamps, Durations & Wait Times (seconds)
- **Pickup range:** `2026-01-01 00:00:00` to `2026-01-31 23:59:59` (nulls: `0`, outside `2026-01`: `0`)
- **Dropoff range:** `2026-01-01 00:00:56` to `2026-02-01 04:46:31` (nulls: `0`)
- **Request & On-Scene nulls:** `request_datetime` nulls=`0`, `on_scene_datetime` nulls=`0` (0.00%)
- **Duration flags (`dropoff - pickup`):** zero/neg=`1`, 1-59s=`1,463` (0.01%), over 4h=`256`, `|trip_time - dur_sec| > 5s`=`1,339` (0.01%)
- **Duration (sec):** min=`0`, p01=`187`, p05=`294`, p50=`922`, p95=`2,651`, p99=`3,880`, p99.9=`5,696`, max=`44,997`
- **Wait time (`pickup - request`, sec):** neg=`267,757` (1.28%), zero=`363`, over 2h=`390` | min=`-29,631`, p01=`-93`, p05=`85`, p50=`248`, p95=`744`, p99=`1,103`, p99.9=`1,707`, max=`106,726`
- **Negative wait magnitude (`wait < 0` only):** p05=`-1,077s`, p50=`-336s`, p95=`-1s`

### 2. Platform & Base Breakdown (`hvfhs_license_num`)
- **`dispatching_base_num`:** distinct=`2`, null/blank=`0` | **`originating_base_num`:** distinct=`5`, nulls=`5,676,843` (27.11%), blank=`0`

| License | Platform | Rows | Share | Null On-Scene | Null Orig Base | Neg Wait | Neg Fare | Zero Fare | Neg Driver Pay | Shared Req (Y) | Access-a-Ride (Y) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `HV0003` | Uber | 15,245,631 | 72.80% | 0 (0.00%) | 0 (0.00%) | 173,792 | 29,934 | 29,715 | 56 | 412,535 | 12,981 |
| `HV0005` | Lyft | 5,694,742 | 27.20% | 0 (0.00%) | 5,676,843 (99.69%) | 93,965 | 31 | 40,815 | 0 | 1,469 | 5,772 |

### 3. Location Columns
- **`PULocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`0`, `265 (Outside NYC)`=`1,030`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`354`, `265 (Outside NYC)`=`847,744`
- **Complete NYC OD pairs (`1..263` both):** `20,091,598` (95.95%)

### 4. Distance, Time & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_miles` | 0 | 0 | 2,782 | 0.00 | 0.44 | 2.70 | 24.99 | 49.82 | 1,454.43 |
| `trip_time` | 0 | 0 | 737 | 0.00 | 187.00 | 921.00 | 3,881.00 | 5,651.00 | 44,998.00 |
| `base_passenger_fare` | 0 | 29,965 | 70,530 | -260.90 | 5.34 | 18.53 | 121.16 | 224.63 | 1,596.10 |
| `tolls` | 0 | 0 | 18,883,629 | 0.00 | 0.00 | 0.00 | 16.79 | 28.12 | 108.41 |
| `bcf` | 0 | 0 | 138,559 | 0.00 | 0.11 | 0.45 | 3.10 | 5.65 | 40.22 |
| `sales_tax` | 0 | 0 | 710,940 | 0.00 | 0.00 | 1.55 | 9.93 | 17.00 | 121.09 |
| `congestion_surcharge` | 0 | 0 | 13,827,906 | 0.00 | 0.00 | 0.00 | 2.75 | 2.75 | 5.50 |
| `airport_fee` | 0 | 0 | 19,388,230 | 0.00 | 0.00 | 0.00 | 2.50 | 3.00 | 6.85 |
| `cbd_congestion_fee` | 0 | 0 | 14,354,429 | 0.00 | 0.00 | 0.00 | 1.50 | 1.50 | 3.00 |
| `tips` | 0 | 0 | 16,872,055 | 0.00 | 0.00 | 0.00 | 16.83 | 34.97 | 223.25 |
| `driver_pay` | 0 | 56 | 52,153 | -29.68 | 4.00 | 15.02 | 80.95 | 147.90 | 1,243.91 |

### 5. Y/N Flag Columns

| Flag Column | `Y` | `N` | `NULL` | Blank / Space | Other |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `shared_request_flag` | 414,004 (1.98%) | 20,526,369 (98.02%) | 0 | 0 | 0 |
| `shared_match_flag` | 239,333 (1.14%) | 20,701,040 (98.86%) | 0 | 0 | 0 |
| `access_a_ride_flag` | 18,753 (0.09%) | 20,921,620 (99.91%) | 0 | 0 | 0 |
| `wav_request_flag` | 50,462 (0.24%) | 20,889,911 (99.76%) | 0 | 0 | 0 |
| `wav_match_flag` | 1,920,396 (9.17%) | 19,019,977 (90.83%) | 0 | 0 | 0 |

---

