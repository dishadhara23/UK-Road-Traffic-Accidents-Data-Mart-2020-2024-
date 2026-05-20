# 🚦 UK Road Traffic Accidents Data Mart (2020–2024)

> A full end-to-end big data pipeline analysing 1.4M+ UK STATS19 road collision records to answer five critical road safety business questions for the Department for Transport.



## 📋 Table of Contents

1. [Project Overview](#-project-overview)
2. [Tech Stack](#-tech-stack)
3. [Repository Structure](#-repository-structure)
4. [Datasets](#-datasets)
5. [System Architecture](#-system-architecture)
6. [ETL Pipeline](#-etl-pipeline)
7. [Data Mart Schema](#-data-mart-schema--constellation-schema)
8. [Business Questions & Findings](#-business-questions--findings)
9. [Tableau Visualisations](#-tableau-visualisations)
10. [How to Run](#-how-to-run)
11. [Key Results](#-key-results)
12. [Recommendations](#-recommendations)

---

## 📌 Project Overview

The Department for Transport commissioned this analysis to identify how different factors link to more severe road accidents. Using five years of official STATS19 data, the project examines how **weather, road surface, speed limits, vehicle characteristics, and location** influence the frequency and severity of road traffic accidents across England (2020–2024).

The project delivers:
- A fully operational **Hive data mart** on a Hadoop cluster
- A **constellation schema** with 5 fact tables and 12 shared dimension tables
- **Tableau dashboards** for interactive stakeholder reporting
- **0% data loss** across all 1.4M+ records

---

## 🛠 Tech Stack

| Tool | Role |
|------|------|
| ![R](https://img.shields.io/badge/R-276DC3?style=flat&logo=r&logoColor=white) **R** | Data cleaning & preprocessing (`tidyverse`, `lubridate`, `dplyr`) |
| **Apache NiFi** | Automated ETL ingestion (`GetFile → PutHDFS`) |
| **HDFS (Hadoop)** | Distributed big data storage with fault tolerance |
| **Apache Hive** | SQL-like querying via HiveQL; MapReduce execution engine |
| **DBSchema** | Constellation schema design and relationship management |
| **Tableau** | Interactive dashboards and stakeholder visualisations |

**Why Hadoop + Hive over alternatives?**

| Tool | Limitation |
|------|-----------|
| Excel | Memory-limited; cannot handle 500K+ rows |
| MySQL / RDBMS | No horizontal scalability; slow on large JOINs |
| Apache Spark | More complex than needed; less stable on the project VM |

---

## 📁 Repository Structure

```
rta-datamart/
│
├── data/
│   ├── clean_collision.csv        # Cleaned collision dataset (503,475 rows)
│   └── clean_vehicle.csv          # Cleaned vehicle dataset (920,692 rows)
│
├── sql/
│   ├── adm.sql                    # Full Hive DDL + DML (final version — Snowing BQ4)
│   └── create_table_dim_fact.sql  # Alternate version (Fine weather BQ4)
│
├── r/
│   └── ADM-GPROJECT.Rproj         # R project for cleaning & preprocessing
│
├── tableau/
│   ├── LIVE_CHART.twb             # Tableau workbook (all 5 BQ dashboards)
│   └── RTA-DATAMART-BQ2.hyper     # Tableau extract for BQ2
│
├── screenshots/
│   ├── database.png               # Hive database list
│   ├── table_dim.png              # All 19 tables in rta_datamart
│   ├── 7dimtable.png              # Dimension table row counts
│   ├── 8_map___3_reduce.png       # MapReduce job execution
│   ├── collision.png              # Collision source data preview
│   └── ...                        # Additional Hive & NiFi screenshots
│
├── presentation/
│   └── Group16_Presentation.pdf   # Full project presentation
│
└── README.md
```

---

## 📊 Datasets

Both datasets are sourced from the **UK Government STATS19 Road Safety Open Data**.

### Collision Dataset

| Property | Value |
|----------|-------|
| Source | UK Government STATS19 |
| Coverage | England, 2020–2024 |
| Records | **503,475 rows** |
| Columns | 44 (21 selected) |

Key variables: `collision_index`, `date`, `local_authority_ons_district`, `weather_conditions`, `road_surface_conditions`, `speed_limit`, `road_type`, `collision_severity`, `number_of_vehicles`, `number_of_casualties`

### Vehicle Dataset

| Property | Value |
|----------|-------|
| Coverage | England, 2020–2024 |
| Records | **920,692 rows** |
| Columns | 32 (9 selected) |

Key variables: `collision_index`, `vehicle_type`, `vehicle_manoeuvre`, `sex_of_driver`, `age_band_of_driver`, `age_of_vehicle`

> **Join key:** Both datasets linked on `collision_index` for multidimensional analysis.

---

## 🏗 System Architecture

The pipeline follows a linear flow from raw CSV to interactive dashboard:

```
Raw STATS19 CSVs
      │
      ▼
  ┌───────┐
  │   R   │  ← Data cleaning, NA handling, date parsing, label mapping
  └───────┘
      │  clean_collision.csv (503,475 rows)
      │  clean_vehicle.csv   (920,692 rows)
      ▼
┌────────────┐
│ Apache NiFi│  ← GetFile → PutHDFS (automated, repeatable, monitored)
└────────────┘
      │
      ▼
┌──────────┐
│  HDFS    │  ← Stored at /data/rta/ — distributed, fault-tolerant
└──────────┘
      │
      ▼
┌──────────┐
│  Hive    │  ← src_ tables → dim_ tables → fct_ tables → BQ queries
└──────────┘
      │
      ▼
┌──────────────┐
│  DBSchema    │  ← Constellation schema design & relationship mapping
└──────────────┘
      │
      ▼
┌──────────┐
│  Tableau │  ← 5 interactive dashboards (BQ-1 through BQ-5)
└──────────┘
```

**Why NiFi over manual `hdfs dfs -put`?** Manual commands are error-prone, one-time only, and hard to monitor. NiFi provides automated, repeatable ingestion with a visual pipeline interface.

---

## 🔄 ETL Pipeline

### Step 1 — Extract

Raw CSV files downloaded from the STATS19 open data portal covering 2020–2024.

### Step 2 — Transform (R)

```r
# Key cleaning steps:
# 1. Column subsetting — only business-relevant variables retained
# 2. Duplicate removal — 0 duplicates found in either dataset
# 3. Date parsing — DD/MM/YYYY → proper Date using dmy() from lubridate
# 4. Derived columns — day, year, month_name, month_num extracted from date
# 5. Missing value handling — DfT -1 codes → NA via na_if(), then mapped to
#    official "Unknown" codes (e.g. weather → 9, speed_limit → 99, sex → 3)
# 6. Code-to-label mapping — numeric codes decoded to human-readable strings
#    (e.g. collision_severity: 1→Fatal, 2→Serious, 3→Slight)
```

**Validation checks passed:**
- ✅ Month numbers 1–12
- ✅ Years 2020–2024 only
- ✅ Extracted year matches date column (0 mismatches)
- ✅ No impossible calendar dates (e.g. Feb 30th)
- ✅ All `collision_index` values in vehicle table exist in collision table
- ✅ Column data types verified pre/post transformation

**Final output: 100% data retained (0% loss)**

### Step 3 — Load (NiFi → HDFS)

Apache NiFi flow: `GetFile (1.28.1)` → `PutHDFS (1.28.1)`
- Detected and ingested both CSVs: **122.59 MB total**
- Destination: `/data/rta/clean_collision.csv` and `/data/rta/clean_vehicle.csv`

![NiFi Flow](screenshots/nifi_flow.png)

### ETL Validation in Hive

Row count queries immediately after ingestion confirmed:
```sql
SELECT COUNT(*) FROM src_collision;  -- Result: 503,475 ✅
SELECT COUNT(*) FROM src_vehicle;    -- Result: 920,692 ✅
```

---

## 🗄 Data Mart Schema — Constellation Schema

### Why Constellation Schema?

Multiple business questions share common dimensions (time, location, severity). A **constellation schema** avoids the duplication of a separate star schema per question, reducing redundancy and improving maintainability.

| Factor | Constellation | Star Schema |
|--------|--------------|-------------|
| Multi-BQ support | ✅ Shared dims | ❌ Duplicate dims |
| Redundancy | Low | High |
| Maintainability | Easy | Harder |
| Query performance | Better | Per-schema only |

### Schema Overview

```
dim_time ────────────────────────────────────────── dim_age
dim_location                                        dim_vehicle
dim_severity ──── fct_accidents_1 ──── fct_accidents_2 ──── dim_weather
                       │                    │
                  fct_accidents_3      fct_accidents_4
                       │                    │
              dim_vehicle_age         dim_road_type
              dim_vehicle             dim_road_surface
                                      dim_speed_limit
                  fct_accidents_5
                       │
              dim_gender ── dim_manoeuvre
```

### Dimension Tables (12 total)

| Table | Type | Rows |
|-------|------|------|
| `dim_time` | Derived | 60 (5 years × 12 months) |
| `dim_location` | Derived | ~340 ONS districts |
| `dim_severity` | Hardcoded | 3 |
| `dim_age` | Hardcoded | 11 |
| `dim_weather` | Hardcoded | 9 |
| `dim_vehicle` | Hardcoded | 21 |
| `dim_vehicle_age` | Derived | variable |
| `dim_road_type` | Hardcoded | 6 |
| `dim_road_surface` | Hardcoded | 7 |
| `dim_speed_limit` | Derived | variable |
| `dim_gender` | Hardcoded | 3 |
| `dim_manoeuvre` | Hardcoded | 18 |

### Fact Tables (5 total)

| Table | Dimensions | Rows | Business Question |
|-------|-----------|------|------------------|
| `fct_accidents_1` | time × location × severity × age | ~222K | BQ1 |
| `fct_accidents_2` | time × location × severity × weather | ~97K | BQ2 |
| `fct_accidents_3` | time × severity × vehicle × vehicle_age | 849 | BQ3 (fatal only) |
| `fct_accidents_4` | time × road_type × road_surface × speed_limit × weather | 711 | BQ4 |
| `fct_accidents_5` | time × age × gender × manoeuvre | ~1.6K | BQ5 (16–20 only) |

### Storage Format

All tables stored as **Apache Parquet with Snappy compression** — columnar format reads only required columns, providing reduced I/O and faster analytical query performance.

```sql
STORED AS PARQUET TBLPROPERTIES ('parquet.compression'='SNAPPY');
```

### Key Hive Configurations

```sql
SET hive.exec.dynamic.partition = true;               -- Flexible data insertion
SET hive.auto.convert.join = false;                   -- Prevent memory overflow on large JOINs
SET hive.execution.engine = mr;                       -- MapReduce (stable on project VM)
```

---

## ❓ Business Questions & Findings

### BQ1 — Monthly Breakdown by Location, Severity & Age Band

```sql
SELECT dt.year, dt.month, dl.district, ds.severity_level, da.age_band,
       SUM(f1.accident_count) AS accident_count
FROM fct_accidents_1 f1
JOIN dim_time dt     ON f1.time_id = dt.time_id
JOIN dim_location dl ON f1.location_id = dl.location_id
JOIN dim_severity ds ON f1.severity_id = ds.severity_id
JOIN dim_age da      ON f1.age_id = da.age_id
GROUP BY dt.year, dt.month, dl.district, ds.severity_level, da.age_band
ORDER BY dt.year, dt.month, accident_count DESC;
```

**Findings:** Accident counts successfully grouped by month, district, severity, and age band from 2020–2024, enabling comparison across locations and demographic groups. Seasonal patterns visible across months.

---

### BQ2 — Monthly Breakdown by Location, Severity & Weather Condition

```sql
SELECT dt.year, dt.month, dl.district, ds.severity_level, dw.weather_condition,
       SUM(f2.accident_count) AS accident_count
FROM fct_accidents_2 f2
JOIN dim_time dt     ON f2.time_id = dt.time_id
JOIN dim_location dl ON f2.location_id = dl.location_id
JOIN dim_severity ds ON f2.severity_id = ds.severity_id
JOIN dim_weather dw  ON f2.weather_id = dw.weather_id
GROUP BY dt.year, dt.month, dl.district, ds.severity_level, dw.weather_condition
ORDER BY dt.year, dt.month, accident_count DESC;
```

**Findings:** **Fine weather with no high winds** recorded the highest slight and serious casualty counts, likely reflecting higher traffic volume. Rain with no high winds also showed significant accident volumes. Casualties were overall highest under normal or moderate weather conditions.

---

### BQ3 — Fatal Accidents by Vehicle Type & Vehicle Age

```sql
SELECT dv.vehicle_type, dva.vehicle_age,
       SUM(f3.fatal_accident_count) AS fatal_count
FROM fct_accidents_3 f3
JOIN dim_vehicle dv     ON f3.vehicle_id = dv.vehicle_id
JOIN dim_vehicle_age dva ON f3.vehicle_age_id = dva.vehicle_age_id
GROUP BY dv.vehicle_type, dva.vehicle_age
ORDER BY fatal_count DESC;
```

**Findings:**

| Rank | Vehicle Type | Fatal Count |
|------|-------------|-------------|
| 1 | Car | 8,193 |
| 2 | Motorcycle over 500cc | 1,148 |
| 3 | Van/Goods up to 3.5t | 963 |
| 4 | Goods 7.5t and over | 927 |
| 5 | Pedal cycle | 551 |

Fatal accidents were concentrated among the most common vehicle types on UK roads.

---

### BQ4 — Accidents in Fine Weather by Road Type, Surface & Speed Limit

```sql
SELECT drt.road_type, drs.surface_condition, dsl.speed_limit_value,
       dw.weather_condition, SUM(f4.accident_count) AS accident_count
FROM fct_accidents_4 f4
JOIN dim_road_type drt    ON f4.road_type_id = drt.road_type_id
JOIN dim_road_surface drs ON f4.road_surface_id = drs.road_surface_id
JOIN dim_speed_limit dsl  ON f4.speed_limit_id = dsl.speed_limit_id
JOIN dim_weather dw       ON f4.weather_id = dw.weather_id
GROUP BY drt.road_type, drs.surface_condition, dsl.speed_limit_value, dw.weather_condition
ORDER BY accident_count DESC;
```

**Findings:** The highest accident count was on **single carriageways with a dry surface at 30 mph in fine weather (61,900 accidents)**. This highlights that seemingly safe conditions can coincide with the highest accident volumes, most likely due to higher traffic density.

---

### BQ5 — Young Drivers (16–20) by Gender & Manoeuvre

```sql
SELECT da.age_band, dg.sex_of_driver, dm.manoeuvre_type,
       SUM(f5.accident_count) AS accident_count
FROM fct_accidents_5 f5
JOIN dim_age da      ON f5.age_id = da.age_id
JOIN dim_gender dg   ON f5.gender_id = dg.gender_id
JOIN dim_manoeuvre dm ON f5.manoeuvre_id = dm.manoeuvre_id
GROUP BY da.age_band, dg.sex_of_driver, dm.manoeuvre_type
ORDER BY accident_count DESC;
```

**Findings:**

| Gender | Manoeuvre | Count |
|--------|----------|-------|
| Male | Turning right | 2,595 |
| Male | Slowing or stopping | 1,876 |
| Male | Moving off | 1,443 |
| Female | Turning right | 1,452 |
| Female | Slowing or stopping | 1,001 |

Male drivers aged 16–20 dominate accident counts across nearly every manoeuvre type.

---

## 📈 Tableau Visualisations

The Tableau workbook (`LIVE_CHART.twb`) contains all five BQ dashboards powered by the `.hyper` extract.

### BQ-1: Monthly Trends by Age Band
Line chart showing monthly accident counts across all age bands and severity levels, with a heatmap cross-referencing district and age band per month.

### BQ-2: Weather Condition Heat Map
Crosstab highlighting accident counts by district, month, and weather condition. Darker green = higher volume. Fine no high winds consistently dominant.

![BQ2 Tableau Dashboard](screenshots/bq2_tableau.png)

### BQ-3: Fatal Accidents by Vehicle Type
Horizontal bar chart ranking vehicle types by total fatal accident count (2020–2024). Cars dominate; motorcycles over 500cc are disproportionately represented relative to road share.

### BQ-4: Road Conditions Matrix
Heat map of accidents across road type × surface condition × speed limit ID combinations under fine weather. Single carriageway + dry surface + 30 mph is the highest-risk combination.

### BQ-5: Young Driver Accidents by Manoeuvre & Gender
Stacked horizontal bar chart segmented by Male (teal) and Female (purple). Turning right, slowing/stopping, and moving off are the top three accident manoeuvres for both genders.

![BQ5 Tableau Dashboard](screenshots/bq5_tableau.png)

---

## ▶ How to Run

### Prerequisites

- Hadoop cluster with HDFS and YARN running
- Apache Hive 2.x+ (HiveServer2 accessible via `jdbc:hive2://localhost:10000`)
- Apache NiFi 1.28.1
- R 4.x with packages: `tidyverse`, `lubridate`, `dplyr`, `readr`
- Tableau Desktop (to open `.twb` + `.hyper` files)

### 1. Clean the Data (R)

```r
# Open ADM-GPROJECT.Rproj in RStudio
# Run the cleaning script to produce:
# → clean_collision.csv (503,475 rows)
# → clean_vehicle.csv   (920,692 rows)
```

### 2. Ingest via NiFi

Configure the NiFi flow:
- **GetFile**: point to the directory containing the cleaned CSVs
- **PutHDFS**: set destination to `/data/rta/`
- Start the flow and confirm both files transfer (122.59 MB total)

### 3. Build the Data Mart (Hive)

```bash
# Connect to HiveServer2
beeline -u jdbc:hive2://localhost:10000

# Run the full DDL + DML script
!run /path/to/adm.sql
```

This script:
1. Creates the `rta_datamart` database
2. Creates and loads `src_collision` and `src_vehicle` from HDFS
3. Creates all 12 dimension tables and populates them
4. Creates all 5 fact tables and populates them via MapReduce JOINs
5. Runs all 5 BQ queries

### 4. Validate Row Counts

```sql
USE rta_datamart;
SELECT COUNT(*) FROM src_collision;  -- Expected: 503,475
SELECT COUNT(*) FROM src_vehicle;    -- Expected: 920,692

-- Check all 19 tables exist
SHOW TABLES;
```

### 5. Open Tableau Dashboards

Open `LIVE_CHART.twb` in Tableau Desktop. The workbook connects to `RTA-DATAMART-BQ2.hyper` — ensure the extract path is correct or reconnect as needed.

---

## 🔑 Key Results Summary

| Business Question | Key Finding |
|------------------|-------------|
| BQ1 — Age & Location | Slight severity accidents dominate across all age bands and districts; 36–45 age group shows highest counts |
| BQ2 — Weather | 305,248 slight accidents in fine no-wind conditions — the most dangerous weather category by volume |
| BQ3 — Fatal Vehicles | Cars account for 8,193 (65%+) of fatal accidents |
| BQ4 — Road Conditions | Single carriageway + dry + 30 mph = 61,900 accidents under fine weather |
| BQ5 — Young Drivers | Male 16–20 drivers involved in 2,595 turning-right accidents vs 1,452 for females |

---

## 💡 Recommendations

### Road Safety Policy
- **Introduce 20 mph zones** on high-risk single carriageways — similar to Wales' programme
- **Target young male drivers** with additional turning-right training in the driving curriculum
- **Investigate fine-weather complacency** — the counterintuitive finding that most accidents occur in good conditions
- **Focus on car safety** while proportionally assessing motorcycle and pedal cycle risk relative to road share

### Data Mart & Scalability
- **Resolve `dim_vehicle_age` population issue** — age of vehicle data had high NULL rates, limiting BQ3 depth
- **Use `INSERT INTO` (append) instead of `INSERT OVERWRITE`** to prevent data loss on re-runs
- **Migrate to cloud-based data mart** (e.g. Azure Synapse, BigQuery) for easier scalability and continuous data updates
- **Normalise district codes** — explore postcode or region-level aggregation for policy-level reporting

---

## 📚 References

- Department for Transport (2024). *STATS19 Road Safety Data 2020–2024*. UK Government Open Data.
- Malin, F., Norros, I. & Innamaa, S. (2019). Accident risk of road and weather conditions on different road types. *Accident Analysis and Prevention*, 122, 181–188.
- Kimball, R. & Ross, M. (2013). *The Data Warehouse Toolkit* (3rd ed.). Wiley.

---

## 📄 Licence

This project was produced for academic purposes at Sheffield Hallam University. The underlying STATS19 dataset is published under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).

---
