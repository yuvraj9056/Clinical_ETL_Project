# Clinical_ETL_Project — Clinical Trial Lakehouse (CDISC SDTM)

A production-style **medallion architecture** on Databricks (Unity Catalog) that ingests raw clinical trial
data (CDISC **SDTM** standard, with **PRO-ACT** source harmonization), refines it through
**Bronze → Silver → Gold**, and serves analysis-ready **ADaM-style** tables plus a safety &
observability dashboard.

The platform is **metadata-driven**: a config table in Unity Catalog decides which domains are
processed, YAML files define per-domain harmonization rules, and every run is audit-logged
with row counts.

---

## 1. Architecture

```
 Raw CSVs (SDTM / PRO-ACT)
        │
        ▼  dropped into UC volume
 /Volumes/clinical_lakehouse/bronze/raw_landing/sdtm/<domain>/
        │
        ▼  Auto Loader (cloudFiles, exactly-once, checkpointed)
 ┌──────────────────────────────────────────────────────────────┐
 │ BRONZE  clinical_lakehouse.bronze                            │
 │  sdtm_dm / sdtm_ae / sdtm_cm / sdtm_ds / sdtm_ex /          │
 │  sdtm_lb / sdtm_mh / sdtm_vs   (all STRING, immutable,      │
 │  + audit cols _source_system, _source_file,                 │
 │    _ingested_at, _batch_run_id, _rescued_data)              │
 └──────────────────────────────────────────────────────────────┘
        │
        │  incremental watermark:
        │    bronze._ingested_at >= last successful
        │    metadata.pipeline_runs.started_at
        ▼
 ┌──────────────────────────────────────────────────────────────┐
 │ SILVER  clinical_lakehouse.silver                            │
 │  SCD2 dimensions: dim_study, dim_site, dim_subject,            │
 │                  dim_visit (SCD1, derived from LB/VS/EX/DS)   │
 │  Harmonized domain tables (SCD1): ae, cm, ds, ex,            │
 │    lb, mh, vs  + surrogate key (record_sk),                   │
 │    dedup, terminology mapping, row hash (_row_hash)           │
 │  DQ failures -> quarantine_records                            │
 └──────────────────────────────────────────────────────────────┘
        │
        ▼
 ┌──────────────────────────────────────────────────────────────┐
 │ GOLD  clinical_lakehouse.gold   (ADaM, rebuilt via overwrite) │
 │    adsl (subject-level), adae, adlb, advs                     │
 └──────────────────────────────────────────────────────────────┘
        │
        ▼
 AI/BI Dashboard: "Clinical Trial Safety & Lakehouse Observability"
 (auto-refreshed + emailed after every successful gold build)
```

### Unity Catalog layout

| Object | Purpose |
| --- | --- |
| Catalog `clinical_lakehouse` | Top-level clinical lakehouse |
| Schema `bronze` | Raw immutable SDTM landing tables + `raw_landing` volume |
| Schema `silver` | Conformed model: SCD2 dims, SCD1 domain tables, `quarantine_records` |
| Schema `gold` | ADaM analytical tables: `adsl`, `adae`, `adlb`, `advs` |
| Schema `metadata` | Control plane: `pipeline_config`, `pipeline_runs`, `dq_rules`, `table_registry`, terminology mappings |
| Volume `bronze.raw_landing` | Landing zone for raw SDTM / PRO-ACT CSV files |

24 tables across all layers are registered in `metadata.table_registry`.

![catalog](docs/catalog.png)

---

## 2. Repository structure

```
Clinical_ETL_Project/
├── README.md                              # this file
├── Clinical_Lakehouse_Ingestion.yaml       # Job definition (DAB resources format)
├── Clinical Trial Safety & Lakehouse Observability.lvdash.json
├── notebooks/
│   ├── 00_setup_ddl                        # One-time: catalog/schemas/volume/DDL + seed data
│   ├── 01_get_pipeline_metadata           # Reads active configs -> emits config JSON lists to job
│   ├── 02_ingest_bronze                    # Auto Loader bronze worker (per config)
│   ├── 03_silver_dimensions                # SCD2 dims (DM) + dim_visit (SCD1)
│   ├── 04_silver_domain_worker             # Harmonize -> dedup -> DQ -> SCD1 merge (per domain)
│   └── 05_build_gold_adam                  # ADaM gold tables (adsl/adae/adlb/advs)
├── utils/
│   ├── config_loader.py                    # load_yaml_config: reads config/*.yaml from repo
│   ├── hashing.py                          # add_surrogate_key / add_row_hash (SHA-256)
│   ├── clinical_transforms.py              # ISO-8601 partial dates, terminology mapping, visit derivation
│   ├── delta_merges.py                      # execute_scd1_merge / execute_scd2_merge
│   ├── dq_engine.py                         # evaluate_dq_and_quarantine (FK + rule engine)
│   └── audit_logger.py                     # get_batch_run_id / log_pipeline_run
└── config/
    ├── sdtm_config.yaml                    # Per-domain: target columns, natural keys, date columns, terminology
    └── proact_config.yaml                  # PRO-ACT -> SDTM column mappings + study defaults
```

---

## 3. Orchestration & data flow (job `Clinical_Lakehouse_Ingestion`)

The job runs the notebooks in dependency order, fanning out per-domain workers:

1. **`get_pipeline_metadata`** — `01_get_pipeline_metadata` reads `metadata.pipeline_config`
   (`is_active = true`) and emits two JSON lists as task values:
   `bronze_configs` and `silver_domain_configs` (one JSON config string per domain).
2. **`ingest_bronze_foreach`** — for-each over `bronze_configs` (concurrency 2): each
   `02_ingest_bronze` worker receives its config via the `config_json` widget parameter.
3. **`build_silver_dimensions`** — `03_silver_dimensions` builds SCD2 dimensions from the
   DM domain and the SCD1 `dim_visit` from LB/VS/EX/DS bronze data.
4. **`transform_silver_domains_foreach`** — for-each over `silver_domain_configs`
   (concurrency 2): each `04_silver_domain_worker` processes one domain (AE, CM, DS, EX,
   LB, MH, VS) end-to-end.
5. **`gold_refresh`** — `05_build_gold_adam` rebuilds `gold.adsl/adae/adlb/advs`.
6. **`Refresh_Clinical_Dashboard`** — refreshes the AI/BI dashboard and emails
   `ranayuvrajsingh1111@gmail.com` on success or failure.

Job-level parameter: `source_system` (default `SDTM`).
![Clinical lakehouse job run](docs/orchestration.png)
*Successful run of the Clinical_lakehouse_Ingestion job*

![Bronze Iterations](docs/orchestration_bronze_for_loop.png)

![Silver Iterations](docs/orchestration_silver_for_loop.png)
---

## 4. Notebook details

### 00_setup_ddl (run once)
Creates the `clinical_lakehouse` catalog, the `bronze`/`silver`/`gold`/`metadata` schemas,
the `raw_landing` volume, all Delta table DDL (bronze 8 domains, silver dims + domains +
quarantine, gold ADaM, metadata control tables), seeds `metadata.pipeline_config` with the
8 active SDTM configs (DM, AE, CM, DS, EX, LB, MH, VS) and registers all 24 tables in
`metadata.table_registry`.

### 01_get_pipeline_metadata
Reads active configs from `metadata.pipeline_config` and outputs the config JSON lists that
the for-each tasks iterate over. Each config JSON contains: `config_id`, `source_system`,
`domain`, `raw_volume_path`, `checkpoint_path`, `bronze_table`, `silver_table`, `natural_keys`.

### 02_ingest_bronze (per domain)
* Validates the raw volume path contains CSV files (skips + logs SUCCESS/0 if not).
* **Auto Loader** (`cloudFiles` format CSV, `trigger(availableNow=True)`):
  * All columns ingested as STRING (`inferColumnTypes=false`) — Bronze stays schema-agnostic.
  * `schemaLocation` + `schemaEvolutionMode=addNewColumns` — new columns land automatically.
  * `rescuedDataColumn=_rescued_data` — malformed data preserved, never lost.
  * Checkpoint under `/Volumes/clinical_lakehouse/bronze/raw_landing/_checkpoints/<domain>/`
    → **exactly-once** ingestion; re-runs never duplicate rows.
* Uppercases column names, appends audit columns (`_source_system`, `_source_file`,
  `_ingested_at`, `_batch_run_id`) and writes to the bronze table via `foreachBatch` append.

### 03_silver_dimensions
* `dim_study`, `dim_site`, `dim_subject` — **SCD Type 2** (from the DM domain) via
  `execute_scd2_merge`: new versions close the old row (`is_current=false`, `effective_to`)
  and insert a new current row.
* `dim_visit` — **SCD Type 1** derived from LB/VS/EX/DS bronze data
  (`derive_visit_from_study_day` for missing VISIT values).

### 04_silver_domain_worker (per domain: AE, CM, DS, EX, LB, MH, VS)
1. **Incremental read** — only bronze rows with `_ingested_at >=` last successful silver
   `pipeline_runs.started_at` (skips + logs if nothing new).
2. **Harmonize** (`harmonize_domain_df`):
   * PRO-ACT: rename columns to SDTM names (per `proact_config.yaml`), inject
     `studyid`/`domain`, prefix `usubjid` with `PROACT-`, generate a deterministic `--SEQ`.
   * Normalize all names to lowercase, fill missing target columns with NULL,
     parse ISO-8601 partial dates (e.g. `2023-05` → date + imputation flag),
     map terminology (e.g. `AESEV` → standard grades), defensive `try_cast` for numerics
     (SDTM files may contain `NA` placeholders).
3. **Deduplicate** — `record_sk` = SHA-256 of natural keys (`STUDYID`, `USUBJID`, `--SEQ`);
   keeps latest `_ingested_at` row per key within the batch.
4. **Data quality** (`evaluate_dq_and_quarantine`):
   * Referential integrity: `usubjid` must exist in current `silver.dim_subject`.
   * Dynamic SQL rules from `metadata.dq_rules` (active, `severity='QUARANTINE'`, domain-matched).
   * Failing rows are written to `silver.quarantine_records` with rule id, reason, and JSON payload.
5. **SCD1 merge** — `execute_scd1_merge` on `record_sk`: inserts new rows; updates changed rows
   only when `_row_hash` (SHA-256 over all business attributes) differs.

### 05_build_gold_adam
Rebuilds (overwrite) `gold.adsl` (subject-level analysis dataset joining `dim_subject` + DS +
DM data, incl. safety flag `saffl`), `gold.adae` (adverse events), `gold.adlb` and `gold.advs`
(lab/vital-sign analysis datasets) from the conformed silver layer.

---

## 5. Metadata-driven configuration

* `metadata.pipeline_config` — one row per domain pipeline (config_id, source_system, domain,
  paths, table names, natural keys, `is_active`). Disabling a row removes the domain from the run.
* `metadata.pipeline_runs` — audit log per notebook execution (run_id, config_id, layer,
  status SUCCESS / PARTIAL_QUARANTINE / FAILED, records read/written/quarantined, started_at,
  error_message). Also drives the **silver incremental watermark**.
* `metadata.dq_rules` — active SQL-rule expressions per domain, evaluated in 04.
* `metadata.table_registry` — registry of all 24 lakehouse tables.
* `config/sdtm_config.yaml` — per-domain target columns, natural keys, date columns to parse,
  terminology mappings.
* `config/proact_config.yaml` — PRO-ACT → SDTM column mappings and study defaults.
  
![pipeline runs](docs/Metadata_driven_config.png)
---

## 6. Running the pipeline

**One-time setup:** run `notebooks/00_setup_ddl` (top to bottom) to create all objects and
seed the config tables. Drop raw SDTM CSVs into
`/Volumes/clinical_lakehouse/bronze/raw_landing/sdtm/<domain>/`.

**Orchestrated:** run the `Clinical_Lakehouse_Ingestion` job (definition in
`Clinical_Lakehouse_Ingestion.yaml`, DAB `resources.jobs` format).

**Manually / interactively:** run notebooks in order 01 → 02 (per domain, passing its
`config_json` widget parameter — the default sample config in the notebook is SDTM AE) →
03 → 04 (per domain) → 05.

---

## 7. Operational notes & known limitations

* **Auto Loader exactly-once:** re-running 02 with an existing checkpoint skips already-processed
  files. To force a full re-ingest, drop the bronze table **and** clear the checkpoint directory
  (`/Volumes/clinical_lakehouse/bronze/raw_landing/_checkpoints/<domain>/`).
* **Serverless / Spark Connect:** `foreachBatch` callbacks execute remotely, so mutating a local
  Python dict inside the callback does not propagate back — 02 therefore counts written rows
  from the table (`_batch_run_id`-filtered) instead of an in-callback counter.
* **SDTM `NA` placeholders:** numeric/date casts use `try_cast` in 04 and 05 where the data can
  contain `NA`; some casts in 03 (AGE, VISITNUM) and parts of 04 (visitnum/lbdy/vsdy/exdose,
  some `--SEQ` casts) are still strict `.cast()` (current data is clean).
* The job-level `source_system` parameter is not yet wired into 01's widget (defaults to SDTM).
* `gold.adsl.saffl` currently counts `rfstdtc='NA'` as non-null when deriving the safety flag.
* Gold tables are rebuilt with **overwrite** on every run (full refresh semantics).

---

## 8. Dashboard

**Clinical Trial Safety & Lakehouse Observability** (`Clinical Trial Safety & Lakehouse
Observability.lvdash.json`) — AI/BI dashboard over gold ADaM tables and `pipeline_runs`/
`quarantine_records` for observability. Refreshed automatically as the final job task, with
email notifications to the owner on success or failure.

![Dashboard](docs/dashboard_1.png)
![Dashboard](docs/dashboard_2.png)
![Dashboard](docs/dashboard_3.png)
![Dashboard](docs/dashboard_4.png)
