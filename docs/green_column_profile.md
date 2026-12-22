# Green Taxi — Column-by-Column Deep Profile

## Green Taxi — `2024-12` (53,994 rows, 20 columns)

**Physical Schema:** `VendorID` (int), `lpep_pickup_datetime` (timestamp_ntz), `lpep_dropoff_datetime` (timestamp_ntz), `store_and_fwd_flag` (string), `RatecodeID` (bigint), `PULocationID` (int), `DOLocationID` (int), `passenger_count` (bigint), `trip_distance` (double), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `ehail_fee` (double), `improvement_surcharge` (double), `total_amount` (double), `payment_type` (bigint), `trip_type` (bigint), `congestion_surcharge` (double)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2008-12-31 23:08:01` to `2025-01-01 22:21:15` (nulls: `0`, outside `2024-12`: `18`)
- **Dropoff range:** `2009-01-01 00:07:45` to `2025-01-01 22:41:59` (nulls: `0`)
- **Duration (sec):** min=`0`, p01=`4`, p05=`160`, p50=`707`, p95=`2,299`, p99=`4,619`, p99.9=`85,090`, max=`86,386`

#### Diagnostic: Breakdown of `duration <= 0s` (60 rows)
| VendorID | payment_type | trip_type | Count | Min Dur (s) | Max Dur (s) | Avg Distance | Avg Total ($) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `1` | `2` | `1` | 16 | 0 | 0 | 0.14 | 15.58 |
| `2` | `None` | `None` | 11 | 0 | 0 | 0.00 | 25.32 |
| `2` | `2` | `1` | 10 | 0 | 0 | 0.00 | 6.96 |
| `2` | `1` | `2` | 9 | 0 | 0 | 0.01 | 17.47 |
| `1` | `1` | `1` | 7 | 0 | 0 | 0.37 | 24.40 |
| `2` | `1` | `1` | 4 | 0 | 0 | 6.55 | 46.98 |
| `1` | `1` | `None` | 2 | 0 | 0 | 0.00 | 29.94 |
| `1` | `3` | `None` | 1 | 0 | 0 | 0.00 | 23.85 |

### 2. Categorical & Code Columns (Distinct Values)
- **`VendorID`:** `2`: 47,005 (87.06%), `1`: 6,989 (12.94%)
- **`RatecodeID`:** `1`: 49,245 (91.20%), `5`: 2,515 (4.66%), `None`: 1,981 (3.67%), `2`: 151 (0.28%), `4`: 53 (0.10%), `3`: 43 (0.08%), `99`: 6 (0.01%)
- **`store_and_fwd_flag`:** `N`: 51,915 (96.15%), `None`: 1,981 (3.67%), `Y`: 98 (0.18%)
- **`payment_type`:** `1`: 37,984 (70.35%), `2`: 13,535 (25.07%), `None`: 1,981 (3.67%), `3`: 355 (0.66%), `4`: 139 (0.26%)
- **`trip_type`:** `1`: 49,637 (91.93%), `2`: 2,370 (4.39%), `None`: 1,987 (3.68%)
- **`passenger_count`:** `1`: 43,175 (79.96%), `2`: 5,129 (9.50%), `None`: 1,981 (3.67%), `5`: 1,221 (2.26%), `6`: 918 (1.70%), `0`: 747 (1.38%), `3`: 507 (0.94%), `4`: 303 (0.56%), `8`: 6 (0.01%), `9`: 4 (0.01%), `7`: 3 (0.01%)

### 3. Location Columns
- **`PULocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`104`, `265 (Outside NYC)`=`43`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`503`, `265 (Outside NYC)`=`202`

### 4. Distance & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_distance` | 0 | 0 | 3,002 | 0.00 | 0.00 | 1.81 | 16.68 | 27.92 | 64,935.37 |
| `fare_amount` | 0 | 165 | 44 | -250.08 | 3.00 | 13.50 | 80.00 | 196.20 | 705.10 |
| `extra` | 0 | 76 | 30,717 | -5.00 | 0.00 | 0.00 | 5.25 | 7.50 | 7.50 |
| `mta_tax` | 0 | 152 | 2,603 | -0.50 | 0.00 | 0.50 | 1.50 | 1.50 | 4.25 |
| `tip_amount` | 0 | 9 | 18,986 | -0.90 | 0.00 | 2.05 | 14.24 | 25.80 | 95.00 |
| `tolls_amount` | 0 | 1 | 52,479 | -6.94 | 0.00 | 0.00 | 6.94 | 13.38 | 36.51 |
| `ehail_fee` | 53,994 | 0 | 0 | NULL | NULL | NULL | NULL | NULL | NULL |
| `improvement_surcharge` | 0 | 169 | 208 | -1.00 | 0.30 | 1.00 | 1.00 | 1.00 | 1.00 |
| `congestion_surcharge` | 1,981 | 5 | 36,484 | -2.75 | 0.00 | 0.00 | 2.75 | 2.75 | 2.75 |
| `cbd_congestion_fee` | *(not in file)* | — | — | — | — | — | — | — | — |
| `total_amount` | 0 | 169 | 33 | -251.08 | 5.20 | 19.20 | 95.16 | 201.00 | 706.60 |

### 5. `payment_type IS NULL` (1,981 rows) Pattern Check
- `passenger_count` NULL: `1,981` | `RatecodeID` NULL: `1,981` | `store_and_fwd_flag` NULL: `1,981` | `trip_type` NULL: `1,981` | `congestion_surcharge` NULL: `1,981` | `cbd_congestion_fee` NULL: `NULL` | `tip_amount == 0`: `407` | avg_fare=`$27.59`, avg_total=`$34.65`

---

## Green Taxi — `2025-01` (48,326 rows, 21 columns)

**Physical Schema:** `VendorID` (int), `lpep_pickup_datetime` (timestamp_ntz), `lpep_dropoff_datetime` (timestamp_ntz), `store_and_fwd_flag` (string), `RatecodeID` (bigint), `PULocationID` (int), `DOLocationID` (int), `passenger_count` (bigint), `trip_distance` (double), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `ehail_fee` (double), `improvement_surcharge` (double), `total_amount` (double), `payment_type` (bigint), `trip_type` (bigint), `congestion_surcharge` (double), `cbd_congestion_fee` (double)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2024-12-25 23:13:15` to `2025-02-05 18:46:24` (nulls: `0`, outside `2025-01`: `43`)
- **Dropoff range:** `2024-12-25 23:13:17` to `2025-02-05 19:11:47` (nulls: `0`)
- **Duration (sec):** min=`0`, p01=`4`, p05=`166`, p50=`675`, p95=`1,940`, p99=`3,711`, p99.9=`84,336`, max=`86,379`

#### Diagnostic: Breakdown of `duration <= 0s` (48 rows)
| VendorID | payment_type | trip_type | Count | Min Dur (s) | Max Dur (s) | Avg Distance | Avg Total ($) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `1` | `2` | `1` | 15 | 0 | 0 | 0.11 | 14.78 |
| `1` | `1` | `1` | 9 | 0 | 0 | 0.47 | 18.42 |
| `2` | `1` | `2` | 8 | 0 | 0 | 0.01 | 20.29 |
| `2` | `1` | `1` | 5 | 0 | 0 | 0.81 | 32.70 |
| `2` | `2` | `1` | 5 | 0 | 0 | 0.00 | 31.90 |
| `2` | `None` | `None` | 4 | 0 | 0 | 0.05 | 20.76 |
| `1` | `3` | `None` | 2 | 0 | 0 | 0.00 | 64.20 |

### 2. Categorical & Code Columns (Distinct Values)
- **`VendorID`:** `2`: 42,054 (87.02%), `1`: 6,272 (12.98%)
- **`RatecodeID`:** `1`: 44,409 (91.89%), `5`: 1,906 (3.94%), `None`: 1,836 (3.80%), `2`: 100 (0.21%), `4`: 41 (0.08%), `3`: 26 (0.05%), `99`: 7 (0.01%), `6`: 1 (0.00%)
- **`store_and_fwd_flag`:** `N`: 46,339 (95.89%), `None`: 1,836 (3.80%), `Y`: 151 (0.31%)
- **`payment_type`:** `1`: 34,635 (71.67%), `2`: 11,424 (23.64%), `None`: 1,836 (3.80%), `3`: 332 (0.69%), `4`: 98 (0.20%), `5`: 1 (0.00%)
- **`trip_type`:** `1`: 44,680 (92.46%), `None`: 1,843 (3.81%), `2`: 1,803 (3.73%)
- **`passenger_count`:** `1`: 39,271 (81.26%), `2`: 4,196 (8.68%), `None`: 1,836 (3.80%), `5`: 1,030 (2.13%), `6`: 788 (1.63%), `0`: 647 (1.34%), `3`: 381 (0.79%), `4`: 171 (0.35%), `9`: 4 (0.01%), `7`: 1 (0.00%), `8`: 1 (0.00%)

### 3. Location Columns
- **`PULocationID`:** range `3`..`265`, nulls=`0`, `264 (Unknown)`=`105`, `265 (Outside NYC)`=`18`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`472`, `265 (Outside NYC)`=`127`

### 4. Distance & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_distance` | 0 | 0 | 2,671 | 0.00 | 0.00 | 1.74 | 14.84 | 28.40 | 84,731.57 |
| `fare_amount` | 0 | 150 | 41 | -113.00 | 3.00 | 13.50 | 70.00 | 129.00 | 336.20 |
| `extra` | 0 | 54 | 27,586 | -5.00 | 0.00 | 0.00 | 5.25 | 7.50 | 7.50 |
| `mta_tax` | 0 | 131 | 1,926 | -0.50 | 0.00 | 0.50 | 1.50 | 1.50 | 4.25 |
| `tip_amount` | 0 | 4 | 16,449 | -0.90 | 0.00 | 2.06 | 12.30 | 24.00 | 252.05 |
| `tolls_amount` | 0 | 0 | 47,126 | 0.00 | 0.00 | 0.00 | 6.94 | 6.94 | 48.76 |
| `ehail_fee` | 48,326 | 0 | 0 | NULL | NULL | NULL | NULL | NULL | NULL |
| `improvement_surcharge` | 0 | 153 | 127 | -1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| `congestion_surcharge` | 1,836 | 1 | 32,061 | -2.75 | 0.00 | 0.00 | 2.75 | 2.75 | 2.75 |
| `cbd_congestion_fee` | 1,836 | 0 | 43,183 | 0.00 | 0.00 | 0.00 | 0.75 | 0.75 | 0.75 |
| `total_amount` | 0 | 153 | 33 | -114.00 | 5.20 | 18.75 | 81.00 | 149.00 | 371.40 |

### 5. `payment_type IS NULL` (1,836 rows) Pattern Check
- `passenger_count` NULL: `1,836` | `RatecodeID` NULL: `1,836` | `store_and_fwd_flag` NULL: `1,836` | `trip_type` NULL: `1,836` | `congestion_surcharge` NULL: `1,836` | `cbd_congestion_fee` NULL: `1,836` | `tip_amount == 0`: `459` | avg_fare=`$24.46`, avg_total=`$30.82`

---

## Green Taxi — `2026-01` (40,272 rows, 21 columns)

**Physical Schema:** `VendorID` (int), `lpep_pickup_datetime` (timestamp_ntz), `lpep_dropoff_datetime` (timestamp_ntz), `store_and_fwd_flag` (string), `RatecodeID` (bigint), `PULocationID` (int), `DOLocationID` (int), `passenger_count` (bigint), `trip_distance` (double), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `ehail_fee` (double), `improvement_surcharge` (double), `total_amount` (double), `payment_type` (bigint), `trip_type` (bigint), `congestion_surcharge` (double), `cbd_congestion_fee` (double)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2025-12-27 16:49:41` to `2026-02-01 21:08:36` (nulls: `0`, outside `2026-01`: `22`)
- **Dropoff range:** `2025-12-27 17:02:11` to `2026-02-01 21:15:02` (nulls: `0`)
- **Duration (sec):** min=`0`, p01=`4`, p05=`178`, p50=`773`, p95=`2,640`, p99=`4,952`, p99.9=`84,247`, max=`86,388`

#### Diagnostic: Breakdown of `duration <= 0s` (29 rows)
| VendorID | payment_type | trip_type | Count | Min Dur (s) | Max Dur (s) | Avg Distance | Avg Total ($) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `2` | `1` | `2` | 7 | 0 | 0 | 0.02 | 17.55 |
| `1` | `2` | `1` | 7 | 0 | 0 | 0.00 | 16.25 |
| `2` | `1` | `1` | 5 | 0 | 0 | 0.00 | 18.30 |
| `2` | `2` | `1` | 4 | 0 | 0 | 0.97 | 35.15 |
| `2` | `None` | `None` | 4 | 0 | 0 | 0.01 | 18.58 |
| `1` | `4` | `1` | 1 | 0 | 0 | 0.00 | 0.00 |
| `1` | `1` | `None` | 1 | 0 | 0 | 0.00 | 60.46 |

### 2. Categorical & Code Columns (Distinct Values)
- **`VendorID`:** `2`: 32,629 (81.02%), `1`: 3,860 (9.58%), `6`: 3,783 (9.39%)
- **`RatecodeID`:** `1`: 32,982 (81.90%), `None`: 5,414 (13.44%), `5`: 1,723 (4.28%), `2`: 101 (0.25%), `4`: 30 (0.07%), `3`: 21 (0.05%), `99`: 1 (0.00%)
- **`store_and_fwd_flag`:** `N`: 34,784 (86.37%), `None`: 5,414 (13.44%), `Y`: 74 (0.18%)
- **`payment_type`:** `1`: 26,230 (65.13%), `2`: 8,297 (20.60%), `None`: 5,414 (13.44%), `3`: 237 (0.59%), `4`: 94 (0.23%)
- **`trip_type`:** `1`: 33,234 (82.52%), `None`: 5,415 (13.45%), `2`: 1,623 (4.03%)
- **`passenger_count`:** `1`: 28,772 (71.44%), `None`: 5,414 (13.44%), `2`: 3,637 (9.03%), `5`: 891 (2.21%), `0`: 562 (1.40%), `6`: 517 (1.28%), `3`: 301 (0.75%), `4`: 167 (0.41%), `7`: 5 (0.01%), `8`: 4 (0.01%), `9`: 2 (0.00%)

### 3. Location Columns
- **`PULocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`92`, `265 (Outside NYC)`=`38`
- **`DOLocationID`:** range `1`..`265`, nulls=`0`, `264 (Unknown)`=`488`, `265 (Outside NYC)`=`141`

### 4. Distance & Money Columns (Distribution & Extremes)

| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `trip_distance` | 0 | 0 | 1,290 | 0.00 | 0.00 | 1.96 | 17.47 | 26.65 | 179,830.92 |
| `fare_amount` | 0 | 119 | 531 | -70.00 | 0.00 | 12.80 | 70.00 | 130.00 | 960.00 |
| `extra` | 0 | 45 | 25,187 | -7.50 | 0.00 | 0.00 | 5.25 | 7.50 | 7.50 |
| `mta_tax` | 0 | 103 | 2,169 | -0.50 | 0.00 | 0.50 | 1.50 | 1.50 | 4.25 |
| `tip_amount` | 0 | 4 | 15,333 | -2.52 | 0.00 | 2.00 | 13.54 | 30.00 | 300.00 |
| `tolls_amount` | 0 | 0 | 38,893 | 0.00 | 0.00 | 0.00 | 7.46 | 13.38 | 85.00 |
| `ehail_fee` | 40,272 | 0 | 0 | NULL | NULL | NULL | NULL | NULL | NULL |
| `improvement_surcharge` | 0 | 120 | 529 | -1.00 | 0.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| `congestion_surcharge` | 5,414 | 0 | 24,066 | 0.00 | 0.00 | 0.00 | 2.75 | 2.75 | 2.75 |
| `cbd_congestion_fee` | 0 | 0 | 37,148 | 0.00 | 0.00 | 0.00 | 0.75 | 0.75 | 0.75 |
| `total_amount` | 0 | 120 | 56 | -76.50 | 5.20 | 20.00 | 86.11 | 155.12 | 961.00 |

### 5. `payment_type IS NULL` (5,414 rows) Pattern Check
- `passenger_count` NULL: `5,414` | `RatecodeID` NULL: `5,414` | `store_and_fwd_flag` NULL: `5,414` | `trip_type` NULL: `5,414` | `congestion_surcharge` NULL: `5,414` | `cbd_congestion_fee` NULL: `0` | `tip_amount == 0`: `4,270` | avg_fare=`$9.84`, avg_total=`$31.72`

---

