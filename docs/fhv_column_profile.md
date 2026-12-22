# Standard FHV — Column-by-Column Deep Profile

## Standard FHV — `2024-12` (1,913,200 rows, 7 columns)

**Physical Schema:** `dispatching_base_num` (string), `pickup_datetime` (timestamp_ntz), `dropOff_datetime` (timestamp_ntz), `PUlocationID` (bigint), `DOlocationID` (bigint), `SR_Flag` (bigint), `Affiliated_base_number` (string)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2024-12-01 00:00:00` to `2024-12-31 23:59:59` (nulls: `0`, outside `2024-12`: `0`)
- **Dropoff range:** `2024-12-01 00:01:56` to `2025-12-30 09:41:00` (nulls: `0`)
- **Duration flags:** zero/neg=`0` (0.00%), 1-59s=`7,635` (0.40%), over 4h=`4,804` (0.25%)
- **Duration (sec):** min=`1`, p01=`121`, p05=`248`, p50=`1,045`, p95=`3,945`, p99=`6,746`, p99.9=`25,917`, max=`31,538,520`

#### Diagnostic: Top Dispatching Bases with Extreme Durations (<=0s or >4h)
| dispatching_base_num | Count <=0s | Count >4h | Min Dur (s) | Max Dur (s) |
| :--- | ---: | ---: | ---: | ---: |
| `B03524` | 0 | 480 | 14,709 | 102,035 |
| `B00837` | 0 | 376 | 14,412 | 104,542 |
| `B01899` | 0 | 311 | 14,484 | 51,425 |
| `B03320` | 0 | 170 | 14,460 | 85,860 |
| `B02120` | 0 | 147 | 14,403 | 90,017 |
| `B02095` | 0 | 127 | 14,520 | 35,580 |
| `B02424` | 0 | 107 | 14,520 | 45,000 |
| `B01349` | 0 | 103 | 15,060 | 58,500 |

### 2. Location Columns & 4-Way Completeness Matrix
- **`PUlocationID`:** range `1`..`265`, nulls=`1,663,107` (86.93%), `264`=`0`, `265`=`2,322`
- **`DOlocationID`:** range `1`..`265`, nulls=`334,245` (17.47%), `264`=`0`, `265`=`39,990`
- **Both PU & DO valid NYC (1..263):** `232,691` (12.16%)
- **Only PU valid NYC (1..263):** `15,080` (0.79%)
- **Only DO valid NYC (1..263):** `1,306,274` (68.28%)
- **Neither PU nor DO valid NYC:** `359,155` (18.77%)

### 3. `SR_Flag` Distinct Values
- `None`: 1,913,200 (100.00%)

### 4. Base License Numbers
- **`dispatching_base_num`:** distinct=`405`, nulls=`0` (0.00%), blank=`0`, lowercase/whitespace=`1`
- **`Affiliated_base_number`:** distinct=`743`, nulls=`0` (0.00%), blank=`11,631`, lowercase/whitespace=`15,921`
- **Dispatching == Affiliated:** `637,377` (33.31%)

- **Top 8 Dispatching Bases:** `B03524`: 100,007 (5.23%), `B00856`: 93,848 (4.91%), `B02550`: 85,019 (4.44%), `B01338`: 79,065 (4.13%), `B01899`: 73,373 (3.84%), `B01536`: 73,250 (3.83%), `B00937`: 72,087 (3.77%), `B02968`: 47,371 (2.48%)

---

## Standard FHV — `2025-01` (1,898,108 rows, 7 columns)

**Physical Schema:** `dispatching_base_num` (string), `pickup_datetime` (timestamp_ntz), `dropOff_datetime` (timestamp_ntz), `PUlocationID` (bigint), `DOlocationID` (bigint), `SR_Flag` (bigint), `Affiliated_base_number` (string)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2025-01-01 00:00:00` to `2025-01-31 23:59:59` (nulls: `0`, outside `2025-01`: `0`)
- **Dropoff range:** `1900-01-01 15:42:19` to `2029-01-23 19:17:00` (nulls: `0`)
- **Duration flags:** zero/neg=`51` (0.00%), 1-59s=`8,539` (0.45%), over 4h=`4,359` (0.23%)
- **Duration (sec):** min=`-3,944,679,461`, p01=`118`, p05=`262`, p50=`1,035`, p95=`3,454`, p99=`5,891`, p99.9=`24,746`, max=`126,235,020`

#### Diagnostic: Top Dispatching Bases with Extreme Durations (<=0s or >4h)
| dispatching_base_num | Count <=0s | Count >4h | Min Dur (s) | Max Dur (s) |
| :--- | ---: | ---: | ---: | ---: |
| `B01800` | 0 | 449 | 14,460 | 35,940 |
| `B03524` | 0 | 288 | 14,632 | 118,418 |
| `B00837` | 0 | 259 | 14,435 | 119,629 |
| `B03100` | 0 | 182 | 14,438 | 61,457 |
| `B01899` | 0 | 171 | 14,475 | 35,712 |
| `B02832` | 0 | 132 | 14,880 | 64,389 |
| `B02120` | 0 | 129 | 14,520 | 97,260 |
| `B02095` | 0 | 115 | 14,700 | 35,520 |

### 2. Location Columns & 4-Way Completeness Matrix
- **`PUlocationID`:** range `1`..`265`, nulls=`1,576,273` (83.04%), `264`=`0`, `265`=`2,805`
- **`DOlocationID`:** range `1`..`265`, nulls=`306,031` (16.12%), `264`=`9`, `265`=`39,416`
- **Both PU & DO valid NYC (1..263):** `305,874` (16.11%)
- **Only PU valid NYC (1..263):** `13,156` (0.69%)
- **Only DO valid NYC (1..263):** `1,246,778` (65.69%)
- **Neither PU nor DO valid NYC:** `332,300` (17.51%)

### 3. `SR_Flag` Distinct Values
- `None`: 1,898,108 (100.00%)

### 4. Base License Numbers
- **`dispatching_base_num`:** distinct=`406`, nulls=`0` (0.00%), blank=`0`, lowercase/whitespace=`83`
- **`Affiliated_base_number`:** distinct=`749`, nulls=`0` (0.00%), blank=`17,815`, lowercase/whitespace=`7,190`
- **Dispatching == Affiliated:** `596,268` (31.41%)

- **Top 8 Dispatching Bases:** `B03614`: 105,336 (5.55%), `B03524`: 96,494 (5.08%), `B02550`: 94,681 (4.99%), `B00856`: 93,404 (4.92%), `B01536`: 69,854 (3.68%), `B00937`: 69,455 (3.66%), `B01899`: 42,807 (2.26%), `B02968`: 40,146 (2.12%)

---

## Standard FHV — `2026-01` (1,941,722 rows, 7 columns)

**Physical Schema:** `dispatching_base_num` (string), `pickup_datetime` (timestamp_ntz), `dropOff_datetime` (timestamp_ntz), `PUlocationID` (bigint), `DOlocationID` (bigint), `SR_Flag` (bigint), `Affiliated_base_number` (string)

### 1. Timestamps & Trip Duration (seconds)
- **Pickup range:** `2026-01-01 00:00:00` to `2026-01-31 23:59:59` (nulls: `0`, outside `2026-01`: `0`)
- **Dropoff range:** `2025-01-06 07:37:00` to `2029-01-13 08:06:00` (nulls: `0`)
- **Duration flags:** zero/neg=`1` (0.00%), 1-59s=`6,265` (0.32%), over 4h=`3,385` (0.17%)
- **Duration (sec):** min=`-31,532,580`, p01=`128`, p05=`274`, p50=`1,075`, p95=`3,792`, p99=`6,249`, p99.9=`20,057`, max=`94,697,700`

#### Diagnostic: Top Dispatching Bases with Extreme Durations (<=0s or >4h)
| dispatching_base_num | Count <=0s | Count >4h | Min Dur (s) | Max Dur (s) |
| :--- | ---: | ---: | ---: | ---: |
| `B01800` | 0 | 421 | 14,460 | 36,000 |
| `B01899` | 0 | 216 | 14,423 | 171,848 |
| `B00837` | 0 | 199 | 14,403 | 103,015 |
| `B02120` | 0 | 118 | 14,421 | 89,052 |
| `B03320` | 0 | 104 | 14,520 | 51,360 |
| `B02148` | 0 | 89 | 15,900 | 2,856,900 |
| `B03506` | 0 | 85 | 14,640 | 62,400 |
| `B02424` | 0 | 78 | 14,940 | 34,980 |

### 2. Location Columns & 4-Way Completeness Matrix
- **`PUlocationID`:** range `1`..`265`, nulls=`1,646,462` (84.79%), `264`=`0`, `265`=`855`
- **`DOlocationID`:** range `1`..`265`, nulls=`216,251` (11.14%), `264`=`0`, `265`=`30,940`
- **Both PU & DO valid NYC (1..263):** `290,189` (14.94%)
- **Only PU valid NYC (1..263):** `4,216` (0.22%)
- **Only DO valid NYC (1..263):** `1,404,342` (72.32%)
- **Neither PU nor DO valid NYC:** `242,975` (12.51%)

### 3. `SR_Flag` Distinct Values
- `None`: 1,941,722 (100.00%)

### 4. Base License Numbers
- **`dispatching_base_num`:** distinct=`340`, nulls=`0` (0.00%), blank=`0`, lowercase/whitespace=`0`
- **`Affiliated_base_number`:** distinct=`717`, nulls=`141,985` (7.31%), blank=`94`, lowercase/whitespace=`16,542`
- **Dispatching == Affiliated:** `434,588` (22.38%)

- **Top 8 Dispatching Bases:** `B03284`: 139,967 (7.21%), `B01338`: 113,690 (5.86%), `B01717`: 113,158 (5.83%), `B00856`: 91,041 (4.69%), `B02550`: 89,411 (4.60%), `B01536`: 89,194 (4.59%), `B00412`: 70,804 (3.65%), `B02437`: 70,078 (3.61%)

---

