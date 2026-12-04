# GreekRESData

Scrapy + PostgreSQL (PostGIS, H3, TimescaleDB) data pipeline for collecting Greek renewable energy source (RES) plant registry data (photovoltaics, wind, hydro, biomass) and protected/exclusion zones from RAE (Regulatory Authority for Energy), cataloging HV/MV substations and transformer hosting-capacity margins from DEDDIE (HEDNO), linking plants to their connected substations and transformers, and pairing photovoltaic plants with hourly solar irradiance and normalized PV generation time-series from the EU JRC **PVGIS 6** Web API.

## Features

- **RAE RES Plants WFS Scraper (`rae_res_plants`)**: Paginates through RAE's WFS 2.0.0 layers (`rae_status:V_SDI_R_PHOTOVOLTAICS13`, `rae_status:V_SDI_R_AIOLIKA13`, `rae_status:V_SDI_R_HYDRO13`, `rae_status:V_SDI_R_BIOMAZA13`), normalizes per-layer power fields (`power` vs `power_mw`) and GeoJSON geometries (`MULTIPOLYGON` / `MULTIPOINT`) into 2D EWKT, collapses multi-part hydro features (`Y/S` powerhouse preferred over `Y/L` intake) to one row per `application_no`, and upserts in batches into `res_plants` (preserving existing `substation_id` and `transformer_id` links via `COALESCE`).
- **RAE Protected Zones WFS Scraper (`rae_protected_zones`)**: Paginates through RAE's `rae_status:V_ZONES_APOKLEISMOU_GEO` WFS 2.0.0 layer, normalizes zone names (`onomasia`), designations (`xarakthrismos`), Kallikratis administrative divisions, and `MULTIPOLYGON` EWKT geometries, and upserts in batches into `protected_zones` via `ProtectedZonePostgresPipeline`.
- **DEDDIE Substations & Transformers Scraper (`deddie_substations`)**: Fetches HV/MV substation locations, per-transformer technical margins (nominal power, thermal margin, short-circuit margin in MVA), and margin status (`RED` / `ORANGE` / `GREEN`) from DEDDIE's WebAPE margins API, groups records by substation so each unique `SubstationItem` is yielded before its `SubstationTransformerItem`s, and upserts them via two dedicated pipelines (`SubstationPostgresPipeline` and `SubstationTransformerPostgresPipeline`).
- **DEDDIE Connection Registry Scraper (`deddie_registry`)**: Downloads DEDDIE's RES/CHP connection registry spreadsheet from `https://deddie.gr/el/ypiresies/ape-sithya/`, parses it with `pandas` (`openpyxl`) after dropping the title banner row, matches `RESPlant.license_reference` against `Άδεια Παραγωγής (ΑΔ ΡΑΕ)` (preferring rows with transformer/substation info that are non-cancelled and activated), and resolves `Υποσταθμός ΥΤ / ΜΤ` and `Μετασχηματιστής ΥΤ / ΜΤ` against `substations` and `substation_transformers` using Greek-aware normalization (diacritics, case, Latin/Greek homoglyphs, `Μ/Σ` variants) and unit-guarded fuzzy fallback to update `res_plants.substation_id` and `res_plants.transformer_id`.
- **DEDDIE ADMIE-Ordered Curtailments Scraper (`deddie_curtailments`)**: Discovers and downloads all monthly/annual Excel curtailment reports from `https://www.deddie.gr/el/ypiresies/ananeosimes-piges-energeias/apokopes-stathmon-ape-sithya-kat-entoli-admhe/` (2024–present), handles all layout revisions (2024 master-list join via `Α/Α`, 2025 self-contained daily sheets including swapped-column detection, and 2026+ legend banners), aggregates installed curtailed RES capacity (MW) and curtailed plant counts per transformer across all 15-minute intervals of each curtailment day (converting `Europe/Athens` local times to UTC), fuzzy-matches transformers against `substations`/`substation_transformers` via the shared `SubstationTransformerCatalog` (summing spelling variants and combined `ΣΥΝΟΛΟ` units), and batch-upserts into the `transformer_curtailments` TimescaleDB hypertable.
- **Automatic Spatial & H3 Indexing (`res_plants`)**: Stored generated columns automatically compute each plant's representative point (`location`), **H3 resolution-7** cell (`h3_res7`), and that cell's centroid (`h3_centroid`) on every insert/update — no materialized views or refreshes needed.
- **PVGIS 6 Hourly Time-Series Scraper (`pvgis_power`)**: Queries `https://photovoltaic-geographic-information-system.ec.europa.eu/api/v6/power/broadband` (2014–2025 coverage, global land + 25 km offshore) for every distinct H3 resolution-7 cell centroid of `PHOTOVOLTAIC` rows in `res_plants` (grouping plants per cell to avoid redundant API calls), with resumable crawls (`skip_existing`), status filtering, optimal orientation & tilt, single-slot AutoThrottle, exponential `Retry-After` backoff on `429`s, and clean exit after 3 retries (`rate_limited_429`).
- **TimescaleDB Ingestion**: Persists weak-entity plant metadata in `pvgis_cells` and batch-upserts hourly time-series into the `pvgis_hourly` TimescaleDB hypertable via SQLAlchemy ORM models (`PVGISCell` / `PVGISHourly`) in a single transaction per plant.
- **Reproducible Database Stack & Migrations**: Custom `database.Dockerfile` built on `postgres:17` + `pglayers` (PostGIS, `h3-pg`, TimescaleDB) and Alembic migrations (`0001`–`0011`) with GeoAlchemy2 and custom `H3Index` reflection.

---

## Project Structure

```text
GreekRESData/
├── database.Dockerfile                # PostgreSQL 17 + PostGIS + h3-pg + TimescaleDB
├── alembic.ini                        # Alembic configuration
├── requirements.txt                   # Python dependencies
├── scrapy.cfg                         # Scrapy project entry point
├── alembic/
│   ├── env.py                         # GeoAlchemy2-aware Alembic environment
│   └── versions/
└── GreekRESData/
    ├── items.py                       # RESPlant, ProtectedZone, RESPlantTransformer, Substation, SubstationTransformer, TransformerCurtailmentDay & PVGISSeries items/loaders
    ├── models.py                      # SQLAlchemy models (RESPlant, PlantType, ProtectedZone, Substation, SubstationTransformer, TransformerStatus, TransformerCurtailment, PVGISCell, PVGISHourly)
    ├── pipelines.py                   # PostgreSQL/PostGIS/TimescaleDB item pipelines
    ├── settings.py                    # Scrapy & database settings
    ├── utils.py                       # Parsing, Shapely EWKT geometry & Greek name matching helpers
    └── spiders/
```

---

## Database Schema

### `res_plants` (`RESPlant`)
Primary registry table sourced from RAE GeoServer WFS (`rae_status:V_SDI_R_PHOTOVOLTAICS13`, `rae_status:V_SDI_R_AIOLIKA13`, `rae_status:V_SDI_R_HYDRO13`, `rae_status:V_SDI_R_BIOMAZA13`).

| Column(s) | Type / Notes |
|---|---|
| `id`, `rae_id`, `application_no` | Surrogate primary key, per-type unique `rae_id` (`UNIQUE(plant_type, rae_id)`), and globally unique `application_no` |
| `plant_type` | `plant_type` enum (`PHOTOVOLTAIC`, `WIND`, `HYDRO`, `BIOMASS`, `NOT NULL`, B-tree indexed) |
| `company` | Operator / company name |
| `status_code`, `status_description`, `license_reference` | Licensing status (indexed on `status_code`) |
| `substation_id` | Nullable FK → `substations.id` (`ON DELETE SET NULL`, B-tree indexed) |
| `transformer_id` | Nullable FK → `substation_transformers.id` (`ON DELETE SET NULL`, B-tree indexed) |
| `power_mw` | Installed/licensed capacity in MW |
| `region`, `regional_unit`, `municipality`, `municipal_unit`, `locality` | Kallikratis administrative divisions (indexed on `region`) |
| `geom` | `geometry(GEOMETRY, 4326)` (`MULTIPOLYGON` for PV/wind/biomass, `MULTIPOINT` for hydro) with GiST index |
| `location` | Generated stored `geometry(POINT, 4326)`: `ST_PointOnSurface(ST_MakeValid(geom))` with GiST index |
| `h3_res7` | Generated stored `h3index`: H3 resolution-7 cell of `ST_Centroid(ST_MakeValid(geom))` (B-tree indexed) |
| `h3_centroid` | Generated stored `geometry(POINT, 4326)`: center point of `h3_res7` (`h3_cell_to_lat_lng`) with GiST index |
| `application_date`, `license_issue_date`, `created_at`, `updated_at` | Licensing dates and record timestamps |

### `protected_zones` (`ProtectedZone`)
Protected/exclusion zones sourced from RAE GeoServer WFS (`rae_status:V_ZONES_APOKLEISMOU_GEO`).

| Column(s) | Type / Notes |
|---|---|
| `id`, `rae_id` | Surrogate primary key + unique RAE feature identifier (`id1`) |
| `name` | Protected zone Greek name (`onomasia`, `NOT NULL`) |
| `type` | Zone designation / classification (`xarakthrismos`, `NOT NULL`) |
| `region`, `regional_unit`, `municipality`, `municipal_unit` | Kallikratis administrative divisions |
| `geom` | `geometry(MULTIPOLYGON, 4326)` with GiST index (`idx_protected_zones_geom`) |
| `created_at`, `updated_at` | Record timestamps |

### `substations` (`Substation`)
HV/MV substations sourced from DEDDIE's WebAPE margins service.

| Column | Type | Description |
|---|---|---|
| `id` | `integer` | Surrogate primary key |
| `name` | `text` | Official substation name (`NOT NULL`, `UNIQUE`, case sensitive) |
| `geom` | `geometry(POINT, 4326)` | Substation location (WGS84) with GiST index (`idx_substations_geom`) |
| `created_at`, `updated_at` | `timestamptz` | Record timestamps |

### `substation_transformers` (`SubstationTransformer`)
Per-transformer technical capacity and hosting margins belonging to a substation (`FOREIGN KEY (substation_id) REFERENCES substations(id) ON DELETE CASCADE`, unique constraint on `(substation_id, name)`).

| Column | Type | Description |
|---|---|---|
| `id` | `integer` | Surrogate primary key |
| `substation_id` | `integer` | FK to `substations.id` (`ON DELETE CASCADE`, B-tree indexed) |
| `name` | `text` | Official transformer name (`NOT NULL`, case sensitive) |
| `nominal_power` | `real` | Nominal power in MVA (`ISXY_TOT`) |
| `thermal_margin` | `real` | Thermal margin in MVA (`TTHP`) |
| `short_circuit_margin` | `real` | Short-circuit level margin in MVA (`TPBK`) |
| `status` | `transformer_status` enum | Margin status indicator from DEDDIE: `RED`, `ORANGE`, or `GREEN` (`MARGIN_ICON`) |
| `created_at`, `updated_at` | `timestamptz` | Record timestamps |

### `transformer_curtailments` (`TransformerCurtailment`)
Weak entity of `substation_transformers` and TimescaleDB hypertable partitioned by `ts` (`INTERVAL '3 months'`), composite PK `(transformer_id, ts)` with `FOREIGN KEY (transformer_id) REFERENCES substation_transformers(id) ON DELETE CASCADE`, `FOREIGN KEY (substation_id) REFERENCES substations(id) ON DELETE CASCADE`, and indexes `ix_transformer_curtailments_ts` and `ix_transformer_curtailments_substation_id`. Stores all 15-minute intervals per curtailment day (including `0.0` MW intervals) in UTC.

| Column | Type | Description |
|---|---|---|
| `transformer_id` | `integer` | Identifying FK to `substation_transformers.id` (`ON DELETE CASCADE`) |
| `ts` | `timestamptz` | UTC start timestamp of the 15-minute interval |
| `substation_id` | `integer` | FK to `substations.id` (`ON DELETE CASCADE`, B-tree indexed) |
| `curtailed_power_mw` | `real` | Total installed RES power curtailed on this transformer during the interval (MW) |
| `curtailed_plant_count` | `integer` | Number of RES plants curtailed on this transformer during the interval |

### `pvgis_cells` (`PVGISCell`)
Weak entity of `res_plants` (`plant_id` PK + `FOREIGN KEY (plant_id) REFERENCES res_plants(id) ON DELETE CASCADE`) storing PVGIS metadata per PV plant: `plant_id`, `h3_res7` (indexed), `latitude`, `longitude`, `elevation_m`, `radiation_db`, `meteo_db`, `slope_deg`, `azimuth_deg`, `pv_tech`, `peak_power_kw`, `system_loss_pct`, `year_min`, `year_max`, `created_at`, `updated_at`. Used by `pvgis_power` to skip already-fetched plants.

### `pvgis_hourly` (`PVGISHourly`)
Weak entity of `res_plants` and TimescaleDB hypertable partitioned by `ts` (`INTERVAL '3 months'`), composite PK `(plant_id, ts)` with `FOREIGN KEY (plant_id) REFERENCES res_plants(id) ON DELETE CASCADE` plus index `ix_pvgis_hourly_ts`.

| Column | Type | Description |
|---|---|---|
| `plant_id` | `integer` | Identifying FK to `res_plants.id` (`ON DELETE CASCADE`) |
| `ts` | `timestamptz` | UTC observation timestamp |
| `h3_res7` | `h3index` | H3 resolution-7 cell index |
| `power_w` | `real` | PV output power in W per `peak_power_kw` (`P`) |
| `irradiance_wm2` | `real` | Global in-plane irradiance in W/m² (`G(i)`) |
| `sun_height_deg` | `real` | Sun elevation angle in degrees (`H_sun`) |
| `temp_2m_c` | `real` | 2-m air temperature in °C (`T2m`) |
| `wind_speed_10m_ms` | `real` | 10-m wind speed in m/s (`WS10m`) |
| `is_reconstructed` | `boolean` | `true` when solar radiation values were reconstructed (`Int = 1`) |

---

## Getting Started

### 1. Build and Start the Database
`database.Dockerfile` layers PostGIS, `h3-pg`, and TimescaleDB onto `postgres:17` using pre-built [`pglayers`](https://github.com/pglayers/pglayers) images and preloads `timescaledb`.

```bash
docker build -f database.Dockerfile -t postgis-h3-timescale:17 .

docker run -d \
  --name resdb \
  -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=solarpower \
  -v resdb_data:/var/lib/postgresql/data \
  postgis-h3-timescale:17
```

### 2. Install Python Dependencies
```bash
python -m venv .venv
# Windows (PowerShell): .venv\Scripts\Activate.ps1
# Linux/macOS:          source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure Environment
Create a `.env` file in the project root:
```env
DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost:5432/solarpower
```

Optional settings in `GreekRESData/settings.py`:
- `RES_DB_BATCH_SIZE` / `PV_DB_BATCH_SIZE` — Rows per batch in `RESPlantPostgresPipeline`, `ProtectedZonePostgresPipeline`, `RESPlantTransformerPostgresPipeline`, and `SubstationTransformerPostgresPipeline` (default: `500`).
- `CURTAILMENT_DB_BATCH_SIZE` — Rows per batch in `TransformerCurtailmentPostgresPipeline` (default: `2000`).

### 4. Run Database Migrations
```bash
alembic upgrade head
```
This installs all required PostgreSQL extensions (`postgis`, `postgis_raster`, `h3`, `h3_postgis`, `timescaledb`) and creates `substations`, `substation_transformers`, `res_plants` (with its `plant_type` enum, stored H3 columns, and foreign keys `substation_id`/`transformer_id`), `protected_zones`, `pvgis_cells`, and the `pvgis_hourly` hypertable.

---

## Running the Spiders

### 1. Fetch RES Plants from RAE GeoServer (`rae_res_plants`)
```bash
# Crawl all four RES layers (PHOTOVOLTAIC, WIND, HYDRO, BIOMASS)
scrapy crawl rae_res_plants

# Crawl a specific subset of technologies
scrapy crawl rae_res_plants -a plant_types=wind,hydro
```
Upserts plants on `application_no` in batches (collapsing multi-part hydro features to one row per plant, preferring `Y/S` powerhouse geometry); PostgreSQL automatically computes `location`, `h3_res7`, and `h3_centroid` on write.

### 2. Fetch Protected Zones from RAE GeoServer (`rae_protected_zones`)
```bash
scrapy crawl rae_protected_zones
```
Upserts protected/exclusion zones from `rae_status:V_ZONES_APOKLEISMOU_GEO` on `rae_id` in batches into `protected_zones`.

### 3. Fetch DEDDIE Substations & Transformers (`deddie_substations`)
```bash
scrapy crawl deddie_substations
```
Fetches HV/MV substations and their transformer margins from DEDDIE's WebAPE endpoint, upserting `substations` (on `name`) and `substation_transformers` (on `(substation_id, name)`). Run this before `deddie_registry` so foreign-key targets exist in PostgreSQL.

### 4. Link RES Plants to DEDDIE Substations & Transformers (`deddie_registry`)
```bash
# Match all RES plants with a license_reference against DEDDIE's spreadsheet
scrapy crawl deddie_registry

# Match only operational wind plants
scrapy crawl deddie_registry -a plant_type=WIND -a status_code=1.3

# Smoke test on 50 plants
scrapy crawl deddie_registry -a limit=50
```
Downloads the latest DEDDIE spreadsheet from `https://deddie.gr/el/ypiresies/ape-sithya/`, strips the title banner row in `pandas`, matches `res_plants.license_reference` against `Άδεια Παραγωγής (ΑΔ ΡΑΕ)`, and resolves `Υποσταθμός ΥΤ / ΜΤ` and `Μετασχηματιστής ΥΤ / ΜΤ` (using Greek-normalized and unit-guarded fuzzy matching) to batch-update `res_plants.substation_id` and `res_plants.transformer_id`.

#### `deddie_registry` Spider Arguments

| Argument | Default | Description |
|---|---|---|
| `plant_type` | *(all)* | Optional `res_plants.plant_type` filter (`PHOTOVOLTAIC`, `WIND`, `HYDRO`, `BIOMASS`) |
| `status_code` | *(all)* | Optional `res_plants.status_code` filter (e.g. `1.3`) |
| `limit` | *(none)* | Optional cap on number of `res_plants` rows loaded from PostgreSQL |

### 5. Fetch DEDDIE ADMIE-Ordered Curtailments (`deddie_curtailments`)
```bash
# Ingest all available curtailment workbooks (2024–present)
scrapy crawl deddie_curtailments

# Ingest specific year(s) only
scrapy crawl deddie_curtailments -a year=2025,2026

# Incremental run: skip report dates already present in transformer_curtailments
scrapy crawl deddie_curtailments -a skip_existing=true

# Smoke test on 1 workbook
scrapy crawl deddie_curtailments -a year=2026 -a limit=1
```

#### `deddie_curtailments` Spider Arguments

| Argument | Default | Description |
|---|---|---|
| `year` | *(all)* | Optional 4-digit year or comma-separated years to ingest (e.g. `2025,2026`) |
| `skip_existing` | `false` | Skip report dates already stored in `transformer_curtailments` |
| `limit` | *(none)* | Optional cap on number of Excel workbooks downloaded |

### 6. Fetch Hourly Time-Series from PVGIS 6 (`pvgis_power`)
```bash
# Default: all un-fetched plants for 2020–2025 (normalized 1 kWp, 86% system efficiency, optimal orientation & tilt)
scrapy crawl pvgis_power

# Smoke test on 5 plants
scrapy crawl pvgis_power -a limit=5

# Only operational plants (status_code = 1.3) over a custom year range (PVGIS 6 supports 2014–2025)
scrapy crawl pvgis_power -a status_code=1.3 -a startyear=2020 -a endyear=2025

# Force re-fetch even if already stored in pvgis_cells
scrapy crawl pvgis_power -a skip_existing=false
```

#### `pvgis_power` Spider Arguments

| Argument | Default | Description |
|---|---|---|
| `startyear` | `2020` | First year to request from PVGIS 6 (`2014`–`2025`) |
| `endyear` | `2025` | Last year to request from PVGIS 6 (`2014`–`2025`) |
| `irradiance_source` | `SARAH-3` | `SARAH-3` or `ERA5` |
| `photovoltaic_module` | `cSi:Free standing 2025` | PV module technology & mount type |
| `peakpower` | `1.0` | Nominal peak power in kWp |
| `system_efficiency` | `0.86` | Overall system efficiency `0–1` (`0.86` = 14% losses) |
| `optimisation_mode` | `Orientation & Tilt` | `Orientation & Tilt`, `Tilt`, `Orientation`, or `None` |
| `surface_tilt` | *(none)* | Fixed tilt in degrees (when `optimisation_mode=None`) |
| `surface_orientation` | *(none)* | Fixed azimuth in degrees, `180`=South (when `optimisation_mode=None`) |
| `status_code` | *(all)* | Optional `res_plants.status_code` filter (e.g. `1.3`) |
| `skip_existing` | `true` | Skip plants already covering `[startyear, endyear]` in `pvgis_cells` |
| `limit` | *(none)* | Optional cap on number of plants queued |

---

## Example Query

Estimate hourly regional PV generation (MW) for operational plants (`status_code = '1.3'`) by scaling PVGIS normalized output (`power_w` per 1 kWp → fraction of installed capacity via `power_w / 1000.0`):

```sql
SELECT
    time_bucket('1 hour', h.ts) AS hour_utc,
    p.region,
    SUM(p.power_mw * (h.power_w / 1000.0)) AS estimated_generation_mw
FROM res_plants p
JOIN pvgis_hourly h ON h.plant_id = p.id
WHERE p.plant_type = 'PHOTOVOLTAIC'
  AND p.status_code = '1.3'
  AND h.ts >= '2025-07-01T00:00:00Z'
  AND h.ts <  '2025-07-02T00:00:00Z'
GROUP BY 1, 2
ORDER BY 1, 2;
```
