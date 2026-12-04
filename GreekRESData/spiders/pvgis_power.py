import csv
import io
from collections import defaultdict
from urllib.parse import urlencode

import scrapy
from scrapy.exceptions import CloseSpider
from sqlalchemy import and_, create_engine, func, select

from GreekRESData.items import PVGISSeriesLoader
from GreekRESData.models import PVGISCell, PlantType, RESPlant
from GreekRESData.utils import to_float, to_pvgis_datetime


def _as_bool(value, default=False):
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


class PVGISPowerSpider(scrapy.Spider):
    """
    Fetches hourly solar radiation, weather, and normalized PV power output
    from the **PVGIS 6** ``/api/v6/power/broadband`` endpoint (2014–2025
    coverage) using the stored ``h3_res7`` and ``h3_centroid`` columns on
    photovoltaic rows in ``res_plants``.

    Plants sharing the same H3 resolution-7 cell are grouped so only one HTTP
    request is issued per H3 cell, while yielding a weak-entity
    ``PVGISSeriesItem`` per ``plant_id`` referencing ``res_plants.id``.

    Spider arguments (``-a key=value``):
        startyear           First year to fetch (default 2020; PVGIS 6 min is 2014)
        endyear             Last year to fetch (default 2025; PVGIS 6 max is 2025)
        irradiance_source   SARAH-3 (default) or ERA5
        photovoltaic_module Module technology/mount (default 'cSi:Free standing 2025')
        peakpower           Nominal peak power in kWp (default 1.0)
        system_efficiency   Overall system efficiency 0–1 (default 0.86, i.e. 14% loss)
        optimisation_mode   'Orientation & Tilt' (default), 'Tilt', 'Orientation', or 'None'
        surface_tilt        Fixed tilt in degrees (used when optimisation_mode='None')
        surface_orientation Fixed azimuth in degrees, 180=South (used when optimisation_mode='None')
        status_code         Optional RESPlant.status_code filter (e.g. 1.3)
        skip_existing       Skip plants already covering [startyear, endyear] (default true)
        limit               Optional max number of plants to fetch (useful for testing)
    """

    name = "pvgis_power"
    allowed_domains = ["photovoltaic-geographic-information-system.ec.europa.eu"]

    BASE_URL = "https://photovoltaic-geographic-information-system.ec.europa.eu/api/v6/power/broadband"

    # PVGIS 6 restricts concurrent heavy computations and returns HTTP 429 under
    # sustained load. Keep concurrency at 1, back off exponentially on 429s via
    # RateLimitBackoffRetryMiddleware, and exit cleanly after 3 retries.
    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.PVGISPostgresPipeline": 310,
        },
        "USER_AGENT": "GreekRESData/1.0",
        "CONCURRENT_REQUESTS": 1,
        "CONCURRENT_REQUESTS_PER_DOMAIN": 1,
        "DOWNLOAD_DELAY": 2.0,
        "DOWNLOAD_TIMEOUT": 120,
        "DOWNLOAD_WARNSIZE": 64 * 1024 * 1024,
        "AUTOTHROTTLE_ENABLED": True,
        "AUTOTHROTTLE_START_DELAY": 2.0,
        "AUTOTHROTTLE_MAX_DELAY": 60.0,
        "AUTOTHROTTLE_TARGET_CONCURRENCY": 1.0,
        "RETRY_TIMES": 3,
        "RETRY_PRIORITY_ADJUST": 1,
        "RETRY_429_BASE_DELAY": 10.0,
        "RETRY_429_MAX_DELAY": 120.0,
        "RETRY_HTTP_CODES": [429, 500, 502, 503, 504, 522, 524, 529],
        "DOWNLOADER_MIDDLEWARES": {
            "scrapy.downloadermiddlewares.retry.RetryMiddleware": None,
            "GreekRESData.middlewares.RateLimitBackoffRetryMiddleware": 550,
        },
    }
    handle_httpstatus_list = [400, 422, 429]

    def __init__(
        self,
        startyear=2020,
        endyear=2025,
        irradiance_source="SARAH-3",
        photovoltaic_module="cSi:Free standing 2025",
        peakpower=1.0,
        system_efficiency=0.86,
        optimisation_mode="Orientation & Tilt",
        surface_tilt=None,
        surface_orientation=None,
        status_code=None,
        skip_existing=True,
        limit=None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.startyear = int(startyear)
        self.endyear = int(endyear)
        self.irradiance_source = irradiance_source
        self.photovoltaic_module = photovoltaic_module
        self.peakpower = float(peakpower)
        self.system_efficiency = float(system_efficiency)
        self.optimisation_mode = optimisation_mode
        self.surface_tilt = float(surface_tilt) if surface_tilt is not None else None
        self.surface_orientation = float(surface_orientation) if surface_orientation is not None else None
        self.status_code = status_code
        self.skip_existing = _as_bool(skip_existing, default=True)
        self.limit = int(limit) if limit is not None else None

    def _fetch_target_groups(self):
        database_url = self.settings.get("DATABASE_URL")
        if not database_url:
            raise ValueError("DATABASE_URL setting is required to load coordinates from res_plants")

        stmt = (
            select(
                RESPlant.id,
                RESPlant.h3_res7,
                func.ST_Y(RESPlant.h3_centroid).label("lat"),
                func.ST_X(RESPlant.h3_centroid).label("lon"),
            )
            .where(
                RESPlant.plant_type == PlantType.PHOTOVOLTAIC,
                RESPlant.h3_res7.is_not(None),
                RESPlant.h3_centroid.is_not(None),
            )
            .order_by(RESPlant.h3_res7, RESPlant.id)
        )

        if self.status_code is not None:
            stmt = stmt.where(RESPlant.status_code == str(self.status_code))

        if self.skip_existing:
            existing_subq = (
                select(PVGISCell.plant_id)
                .where(
                    and_(
                        PVGISCell.plant_id == RESPlant.id,
                        PVGISCell.year_min <= self.startyear,
                        PVGISCell.year_max >= self.endyear,
                    )
                )
                .exists()
            )
            stmt = stmt.where(~existing_subq)

        if self.limit is not None:
            stmt = stmt.limit(self.limit)

        engine = create_engine(database_url, pool_pre_ping=True)
        try:
            with engine.connect() as conn:
                rows = conn.execute(stmt).all()
        finally:
            engine.dispose()

        # Group plant_ids by H3 cell so we only make one PVGIS HTTP request per cell.
        grouped = defaultdict(list)
        coords = {}
        for plant_id, h3_res7, lat, lon in rows:
            h3_key = str(h3_res7)
            grouped[h3_key].append(int(plant_id))
            coords[h3_key] = (float(lat), float(lon))

        return [(h3_key, coords[h3_key][0], coords[h3_key][1], plant_ids) for h3_key, plant_ids in grouped.items()]

    def _build_request(self, h3_res7, lat, lon, plant_ids):
        params = {
            "latitude": f"{lat:.6f}",
            "longitude": f"{lon:.6f}",
            "start_time": f"{self.startyear}-01-01 00:00:00",
            "end_time": f"{self.endyear}-12-31 23:59:59",
            "frequency": "Hourly",
            "timezone": "UTC",
            "irradiance_source": self.irradiance_source,
            "photovoltaic_module": self.photovoltaic_module,
            "peak-power": self.peakpower,
            "system_efficiency": self.system_efficiency,
            "angle_output_units": "Degrees",
            "csv": "pvgis.csv",
            "verbose": 10,
        }
        if self.optimisation_mode and self.optimisation_mode != "None":
            params["surface_position_optimisation_mode"] = self.optimisation_mode
        else:
            if self.surface_tilt is not None:
                params["surface_tilt"] = self.surface_tilt
            if self.surface_orientation is not None:
                params["surface_orientation"] = self.surface_orientation

        url = f"{self.BASE_URL}?{urlencode(params)}"
        return scrapy.Request(
            url=url,
            callback=self.parse,
            cb_kwargs={
                "h3_res7": h3_res7,
                "lat": lat,
                "lon": lon,
                "plant_ids": plant_ids,
            },
        )

    async def start(self):
        groups = self._fetch_target_groups()
        total_plants = sum(len(plant_ids) for _, _, _, plant_ids in groups)
        self.logger.info(
            "Queued %d H3 resolution-7 API requests covering %d plants for PVGIS 6 power/broadband (%s–%s)",
            len(groups),
            total_plants,
            self.startyear,
            self.endyear,
        )
        for h3_res7, lat, lon, plant_ids in groups:
            yield self._build_request(h3_res7, lat, lon, plant_ids)

    @staticmethod
    def _parse_csv_response(csv_text):
        """Parse PVGIS 6 verbose=10 CSV output into (meta_dict, hourly_records)."""
        reader = csv.reader(io.StringIO(csv_text))
        header = next(reader, None)
        if not header or "Time" not in header:
            return None, []

        idx = {name: i for i, name in enumerate(header)}
        i_time = idx["Time"]
        i_power = idx.get("Power")
        i_ghi_inc = idx.get("Global Inclined Irradiance")
        i_alt = idx.get("Altitude")
        i_temp = idx.get("Temperature")
        i_wind = idx.get("Wind Speed")
        i_lat = idx.get("Latitude")
        i_lon = idx.get("Longitude")
        i_tech = idx.get("Technology")
        i_peak = idx.get("Peak Power")
        i_syseff = idx.get("System Efficiency")

        records = []
        meta = {}
        min_year = None
        max_year = None

        for row in reader:
            if not row or len(row) <= i_time:
                continue
            ts = to_pvgis_datetime(row[i_time])
            if ts is None:
                continue

            if not meta:
                sys_eff = to_float(row[i_syseff]) if i_syseff is not None else None
                meta = {
                    "latitude": to_float(row[i_lat]) if i_lat is not None else None,
                    "longitude": to_float(row[i_lon]) if i_lon is not None else None,
                    "pv_tech": row[i_tech] if i_tech is not None else None,
                    "peak_power_kw": to_float(row[i_peak]) if i_peak is not None else None,
                    "system_loss_pct": round((1.0 - sys_eff) * 100.0, 4) if sys_eff is not None else None,
                }

            y = ts.year
            if min_year is None or y < min_year:
                min_year = y
            if max_year is None or y > max_year:
                max_year = y

            records.append(
                {
                    "ts": ts,
                    "power_w": to_float(row[i_power]) if i_power is not None else None,
                    "irradiance_wm2": to_float(row[i_ghi_inc]) if i_ghi_inc is not None else None,
                    "sun_height_deg": to_float(row[i_alt]) if i_alt is not None else None,
                    "temp_2m_c": to_float(row[i_temp]) if i_temp is not None else None,
                    "wind_speed_10m_ms": to_float(row[i_wind]) if i_wind is not None else None,
                    "is_reconstructed": None,
                }
            )

        meta["year_min"] = min_year
        meta["year_max"] = max_year
        return meta, records

    def parse(self, response, h3_res7, lat, lon, plant_ids):
        if response.status == 429:
            self.logger.error(
                "Rate limited (HTTP 429) on h3_res7=%s after exhausting retries; stopping spider. "
                "Re-run later to resume automatically (skip_existing=true).",
                h3_res7,
            )
            raise CloseSpider("rate_limited_429")

        if response.status != 200:
            self.logger.warning(
                "PVGIS 6 returned HTTP %s for h3_res7=%s (lat=%.6f, lon=%.6f): %s",
                response.status,
                h3_res7,
                lat,
                lon,
                response.text[:300],
            )
            return

        meta, hourly_records = self._parse_csv_response(response.text)
        if not hourly_records:
            self.logger.warning(
                "No hourly data returned for h3_res7=%s (lat=%.6f, lon=%.6f): %s",
                h3_res7,
                lat,
                lon,
                response.text[:200],
            )
            return

        for plant_id in plant_ids:
            loader = PVGISSeriesLoader()
            loader.add_value("plant_id", plant_id)
            loader.add_value("h3_res7", h3_res7)
            loader.add_value("latitude", meta.get("latitude") if meta.get("latitude") is not None else lat)
            loader.add_value("longitude", meta.get("longitude") if meta.get("longitude") is not None else lon)
            loader.add_value("radiation_db", self.irradiance_source)
            loader.add_value("meteo_db", "ERA5")
            if self.optimisation_mode == "None":
                loader.add_value("slope_deg", self.surface_tilt)
                loader.add_value("azimuth_deg", self.surface_orientation)
            loader.add_value("pv_tech", meta.get("pv_tech") or self.photovoltaic_module)
            loader.add_value("peak_power_kw", meta.get("peak_power_kw") if meta.get("peak_power_kw") is not None else self.peakpower)
            loader.add_value(
                "system_loss_pct",
                meta.get("system_loss_pct")
                if meta.get("system_loss_pct") is not None
                else round((1.0 - self.system_efficiency) * 100.0, 4),
            )
            loader.add_value("year_min", meta.get("year_min", self.startyear))
            loader.add_value("year_max", meta.get("year_max", self.endyear))
            loader.add_value("hourly", hourly_records)
            yield loader.load_item()
