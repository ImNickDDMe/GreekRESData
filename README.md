# GreekRESData

Scrapy + PostgreSQL (PostGIS, H3, TimescaleDB) data pipeline for collecting Greek photovoltaic (PV) plant registry data from RAE (Regulatory Authority for Energy), enriching plants with connected HV/MV substations from DEDDIE (HEDNO), and pairing them with hourly solar irradiance and normalized PV generation time-series from the EU JRC **PVGIS 6** Web API.

## Features

- **RAE GeoServer WFS Scraper (`rae_geoserver`)**: Paginates through RAE's `rae_status:V_SDI_R_PHOTOVOLTAICS_ALL` WFS 2.0.0 layer, cleans/normalizes fields and GeoJSON geometries into `MULTIPOLYGON` EWKT, and upserts in batches into PostGIS (preserving existing `substation` values via `COALESCE`).
- **DEDDIE Substation Registry Scraper (`deddie_registry`)**: Downloads DEDDIE's RES/CHP connection registry spreadsheet from `https://deddie.gr/el/ypiresies/ape-sithya/`, parses it with `pandas` (`openpyxl`) after dropping the title banner row, matches `PVPlant.license_reference` against `Άδεια Παραγωγής (ΑΔ ΡΑΕ)` (preferring non-cancelled, activated rows on duplicate licenses), and batch-updates `pv_plants.substation` with the connected HV/MV substation (`Υποσταθμός ΥΤ / ΜΤ`).
- **Automatic Spatial & H3 Indexing (`pv_plants`)**: Stored generated columns automatically compute each plant's representative point (`location`), **H3 resolution-7** cell (`h3_res7`), and that cell's centroid (`h3_centroid`) on every insert/update — no materialized views or refreshes needed.
- **PVGIS 6 Hourly Time-Series Scraper (`pvgis_power`)**: Queries `https://photovoltaic-geographic-information-system.ec.europa.eu/api/v6/power/broadband` (2014–2025 coverage, global land + 25 km offshore) for every distinct H3 resolution-7 cell centroid in `pv_plants` (grouping plants per cell to avoid redundant API calls), with resumable crawls (`skip_existing`), status filtering, optimal orientation & tilt, single-slot AutoThrottle, exponential `Retry-After` backoff on `429`s, and clean exit after 3 retries (`rate_limited_429`).
- **High-Throughput TimescaleDB Ingestion**: Persists weak-entity plant metadata in `pvgis_cells` and bulk-upserts hourly time-series into the `pvgis_hourly` TimescaleDB hypertable via PostgreSQL `COPY` into a transaction-scoped staging table.
- **Reproducible Database Stack & Migrations**: Custom `database.Dockerfile` built on `postgres:17` + `pglayers` (PostGIS, `h3-pg`, TimescaleDB) and Alembic migrations (`0001`–`0005`) with GeoAlchemy2 and custom `H3Index` reflection.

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
│       ├── 0001_create_pv_plants.py
│       ├── 0002_add_pv_plants_h3_columns.py
│       ├── 0003_enable_timescaledb.py
│       ├── 0004_create_pvgis_hourly.py
│       └── 0005_add_pv_plants_substation.py
└── GreekRESData/
    ├── items.py                       # PVPlant, PVPlantSubstation & PVGISSeries items/loaders
    ├── models.py                      # SQLAlchemy models (PVPlant, PVGISCell, PVGISHourly)
    ├── pipelines.py                   # PVPlant, PVPlantSubstation & PVGIS Postgres pipelines
    ├── settings.py                    # Scrapy & database settings
    └── spiders/
        ├── rae_geoserver.py           # RAE WFS PV plants spider
        ├── deddie_registry.py         # DEDDIE RES/CHP spreadsheet substation spider
        └── pvgis_power.py             # PVGIS 6 /api/v6/power/broadband spider
```

---

## Database Schema

### `pv_plants` (`PVPlant`)
Primary registry table sourced from RAE GeoServer WFS (`rae_status:V_SDI_R_PHOTOVOLTAICS_ALL`).

| Column(s) | Type / Notes |
|---|---|
| `id`, `rae_id`, `application_no` | Primary key + unique regulator identifiers |
| `company` | Operator / company name |
| `status_code`, `status_description`, `license_reference` | Licensing status (indexed on `status_code`) |
| `substation` | Connected HV/MV substation from DEDDIE (`Υποσταθμός ΥΤ / ΜΤ`, B-tree indexed) |
| `power_mw` | Installed/licensed capacity in MW |
| `region`, `regional_unit`, `municipality`, `municipal_unit`, `locality` | Kallikratis administrative divisions (indexed on `region`) |
| `geom` | `geometry(MULTIPOLYGON, 4326)` with GiST index |
| `location` | Generated stored `geometry(POINT, 4326)`: `ST_PointOnSurface(ST_MakeValid(geom))` with GiST index |
| `h3_res7` | Generated stored `h3index`: H3 resolution-7 cell of `ST_Centroid(ST_MakeValid(geom))` (B-tree indexed) |
| `h3_centroid` | Generated stored `geometry(POINT, 4326)`: center point of `h3_res7` (`h3_cell_to_lat_lng`) with GiST index |
| `application_date`, `license_issue_date`, `created_at`, `updated_at` | Licensing dates and record timestamps |

### `pvgis_cells` (`PVGISCell`)
Weak entity of `pv_plants` (`plant_id` PK + `FOREIGN KEY (plant_id) REFERENCES pv_plants(id) ON DELETE CASCADE`) storing PVGIS `seriescalc` metadata per plant: `plant_id`, `h3_res7` (indexed), `latitude`, `longitude`, `elevation_m`, `radiation_db`, `meteo_db`, `slope_deg`, `azimuth_deg`, `pv_tech`, `peak_power_kw`, `system_loss_pct`, `year_min`, `year_max`, `created_at`, `updated_at`. Used by `pvgis_seriescalc` to skip already-fetched plants.

### `pvgis_hourly` (`PVGISHourly`)
Weak entity of `pv_plants` and TimescaleDB hypertable partitioned by `ts` (`INTERVAL '3 months'`), composite PK `(plant_id, ts)` with `FOREIGN KEY (plant_id) REFERENCES pv_plants(id) ON DELETE CASCADE` plus index `ix_pvgis_hourly_ts`.

| Column | Type | Description |
|---|---|---|
| `plant_id` | `integer` | Identifying FK to `pv_plants.id` (`ON DELETE CASCADE`) |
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

Optional setting in `GreekRESData/settings.py`:
- `PV_DB_BATCH_SIZE` — Rows per batch in `PVPlantPostgresPipeline` and `PVPlantSubstationPostgresPipeline` (default: `500`).

### 4. Run Database Migrations
```bash
alembic upgrade head
```
This installs all required PostgreSQL extensions (`postgis`, `postgis_raster`, `h3`, `h3_postgis`, `timescaledb`) and creates `pv_plants` (with its stored H3 columns and DEDDIE `substation` column), `pvgis_cells`, and the `pvgis_hourly` hypertable.

---

## Running the Spiders

### 1. Fetch PV Plants from RAE GeoServer
```bash
scrapy crawl rae_geoserver
```
Upserts plants on `rae_id` in batches; PostgreSQL automatically computes `location`, `h3_res7`, and `h3_centroid` on write.

### 2. Enrich PV Plants with DEDDIE Substations (`deddie_registry`)
```bash
# Match all PV plants with a license_reference against DEDDIE's spreadsheet
scrapy crawl deddie_registry

# Match only operational plants (status_code = 1.3)
scrapy crawl deddie_registry -a status_code=1.3

# Smoke test on 50 plants
scrapy crawl deddie_registry -a limit=50
```
Downloads the latest DEDDIE spreadsheet from `https://deddie.gr/el/ypiresies/ape-sithya/`, strips the title banner row in `pandas`, matches `pv_plants.license_reference` against `Άδεια Παραγωγής (ΑΔ ΡΑΕ)`, and batch-updates `pv_plants.substation` with `Υποσταθμός ΥΤ / ΜΤ`.

#### `deddie_registry` Spider Arguments

| Argument | Default | Description |
|---|---|---|
| `status_code` | *(all)* | Optional `pv_plants.status_code` filter (e.g. `1.3`) |
| `limit` | *(none)* | Optional cap on number of `pv_plants` rows loaded from PostgreSQL |

### 3. Fetch Hourly Time-Series from PVGIS 6 (`power/broadband`)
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
| `status_code` | *(all)* | Optional `pv_plants.status_code` filter (e.g. `1.3`) |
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
FROM pv_plants p
JOIN pvgis_hourly h ON h.plant_id = p.id
WHERE p.status_code = '1.3'
  AND h.ts >= '2025-07-01T00:00:00Z'
  AND h.ts <  '2025-07-02T00:00:00Z'
GROUP BY 1, 2
ORDER BY 1, 2;
```
