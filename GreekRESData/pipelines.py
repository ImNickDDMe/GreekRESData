# Define your item pipelines here
#
# Don't forget to add your pipeline to the ITEM_PIPELINES setting
# See: https://docs.scrapy.org/en/latest/topics/item-pipeline.html

from geoalchemy2 import WKTElement
from itemadapter import ItemAdapter
from scrapy.exceptions import DropItem, NotConfigured
from sqlalchemy import bindparam, create_engine, func, update
from sqlalchemy.dialects.postgresql import insert

from GreekRESData.items import PVGISSeriesItem, PVPlantItem, PVPlantSubstationItem
from GreekRESData.models import PVGISCell, PVGISHourly, PVPlant


class PVPlantPostgresPipeline:
    """
    Upserts PVPlantItem objects into the pv_plants table (PostGIS), in batches.

    Conflicts are resolved on ``rae_id``: existing rows are updated with the
    latest values and their ``updated_at`` is refreshed. ``created_at`` and the
    generated ``location`` column are left to the database.

    Settings:
        DATABASE_URL        SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
        PV_DB_BATCH_SIZE    Rows per INSERT ... ON CONFLICT statement (default 500)
    """

    REQUIRED_FIELDS = ("rae_id", "application_no")
    # Columns written by the pipeline (everything except DB-managed ones).
    WRITE_COLUMNS = tuple(
        c.name
        for c in PVPlant.__table__.columns
        if c.name not in {"id", "created_at", "updated_at"} and c.computed is None
    )

    def __init__(self, database_url, batch_size=500, stats=None):
        self.database_url = database_url
        self.batch_size = batch_size
        self.stats = stats
        self.engine = None
        self._buffer = {}

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        return cls(
            database_url=database_url,
            batch_size=crawler.settings.getint("PV_DB_BATCH_SIZE", 500),
            stats=crawler.stats,
        )

    def open_spider(self):
        self.engine = create_engine(self.database_url, pool_pre_ping=True)

    def close_spider(self):
        try:
            self._flush()
        finally:
            if self.engine is not None:
                self.engine.dispose()

    def process_item(self, item):
        if not isinstance(item, PVPlantItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(f"Missing required field(s) {missing}: {adapter.asdict()!r}")

        row = {column: adapter.get(column) for column in self.WRITE_COLUMNS}
        if row["geom"] is not None:
            row["geom"] = WKTElement(row["geom"], extended=True)

        # Keyed on rae_id so a duplicate within one batch doesn't break ON CONFLICT.
        self._buffer[row["rae_id"]] = row
        if len(self._buffer) >= self.batch_size:
            self._flush()
        return item

    def _flush(self):
        if not self._buffer or self.engine is None:
            return
        rows = list(self._buffer.values())
        self._buffer.clear()

        stmt = insert(PVPlant).values(rows)
        stmt = stmt.on_conflict_do_update(
            index_elements=[PVPlant.rae_id],
            set_={
                **{
                    c: (
                        func.coalesce(stmt.excluded[c], PVPlant.substation)
                        if c == "substation"
                        else stmt.excluded[c]
                    )
                    for c in self.WRITE_COLUMNS
                    if c != "rae_id"
                },
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as connection:
            connection.execute(stmt)

        if self.stats is not None:
            self.stats.inc_value("pv_plants/upserted", len(rows))


class PVGISPostgresPipeline:
    """
    Persists PVGISSeriesItem objects into the ``pvgis_cells`` and
    ``pvgis_hourly`` weak-entity tables (FK ``plant_id -> pv_plants.id``).

    Uses PostgreSQL ``COPY`` into a transaction-scoped staging table followed
    by an ``INSERT ... ON CONFLICT (plant_id, ts) DO UPDATE`` so each plant's
    series (~26k hourly rows for 3 years) loads in a single fast transaction.
    """

    CELL_WRITE_COLUMNS = tuple(
        c.name
        for c in PVGISCell.__table__.columns
        if c.name not in {"created_at", "updated_at"}
    )
    HOURLY_COLUMNS = (
        "plant_id",
        "ts",
        "h3_res7",
        "power_w",
        "irradiance_wm2",
        "sun_height_deg",
        "temp_2m_c",
        "wind_speed_10m_ms",
        "is_reconstructed",
    )

    def __init__(self, database_url, stats=None):
        self.database_url = database_url
        self.stats = stats
        self.engine = None

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        return cls(database_url=database_url, stats=crawler.stats)

    def open_spider(self):
        self.engine = create_engine(self.database_url, pool_pre_ping=True)

    def close_spider(self):
        if self.engine is not None:
            self.engine.dispose()

    def process_item(self, item):
        if not isinstance(item, PVGISSeriesItem):
            return item

        adapter = ItemAdapter(item)
        plant_id = adapter.get("plant_id")
        h3_res7 = adapter.get("h3_res7")
        if plant_id is None or not h3_res7:
            raise DropItem(f"Missing plant_id or h3_res7 in PVGISSeriesItem: {adapter.asdict()!r}")

        cell_row = {col: adapter.get(col) for col in self.CELL_WRITE_COLUMNS}
        hourly_rows = adapter.get("hourly") or []

        cell_stmt = insert(PVGISCell).values(cell_row)
        cell_stmt = cell_stmt.on_conflict_do_update(
            index_elements=[PVGISCell.plant_id],
            set_={
                **{
                    c: cell_stmt.excluded[c]
                    for c in self.CELL_WRITE_COLUMNS
                    if c not in {"plant_id", "year_min", "year_max"}
                },
                "year_min": func.least(PVGISCell.year_min, cell_stmt.excluded.year_min),
                "year_max": func.greatest(PVGISCell.year_max, cell_stmt.excluded.year_max),
                "updated_at": func.now(),
            },
        )

        with self.engine.begin() as connection:
            connection.execute(cell_stmt)

            if hourly_rows:
                raw_conn = connection.connection.driver_connection
                with raw_conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TEMP TABLE IF NOT EXISTS _pvgis_hourly_stage (
                            LIKE pvgis_hourly INCLUDING DEFAULTS
                        ) ON COMMIT DELETE ROWS
                        """
                    )
                    cols = ", ".join(self.HOURLY_COLUMNS)
                    with cur.copy(f"COPY _pvgis_hourly_stage ({cols}) FROM STDIN") as copy:
                        for row in hourly_rows:
                            copy.write_row(
                                (
                                    plant_id,
                                    row["ts"],
                                    h3_res7,
                                    row.get("power_w"),
                                    row.get("irradiance_wm2"),
                                    row.get("sun_height_deg"),
                                    row.get("temp_2m_c"),
                                    row.get("wind_speed_10m_ms"),
                                    row.get("is_reconstructed"),
                                )
                            )
                    cur.execute(
                        """
                        INSERT INTO pvgis_hourly (
                            plant_id, ts, h3_res7, power_w, irradiance_wm2,
                            sun_height_deg, temp_2m_c, wind_speed_10m_ms, is_reconstructed
                        )
                        SELECT
                            plant_id, ts, h3_res7, power_w, irradiance_wm2,
                            sun_height_deg, temp_2m_c, wind_speed_10m_ms, is_reconstructed
                        FROM _pvgis_hourly_stage
                        ON CONFLICT (plant_id, ts) DO UPDATE SET
                            h3_res7 = EXCLUDED.h3_res7,
                            power_w = EXCLUDED.power_w,
                            irradiance_wm2 = EXCLUDED.irradiance_wm2,
                            sun_height_deg = EXCLUDED.sun_height_deg,
                            temp_2m_c = EXCLUDED.temp_2m_c,
                            wind_speed_10m_ms = EXCLUDED.wind_speed_10m_ms,
                            is_reconstructed = EXCLUDED.is_reconstructed
                        """
                    )

        if self.stats is not None:
            self.stats.inc_value("pvgis/plants_upserted", 1)
            self.stats.inc_value("pvgis/hourly_rows_upserted", len(hourly_rows))

        return item


class PVPlantSubstationPostgresPipeline:
    """
    Updates ``pv_plants.substation`` in batches from PVPlantSubstationItem
    objects yielded by the ``deddie_registry`` spider.
    """

    REQUIRED_FIELDS = ("plant_id",)

    def __init__(self, database_url, batch_size=500, stats=None):
        self.database_url = database_url
        self.batch_size = batch_size
        self.stats = stats
        self.engine = None
        self._buffer = {}

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        return cls(
            database_url=database_url,
            batch_size=crawler.settings.getint("PV_DB_BATCH_SIZE", 500),
            stats=crawler.stats,
        )

    def open_spider(self):
        self.engine = create_engine(self.database_url, pool_pre_ping=True)

    def close_spider(self):
        try:
            self._flush()
        finally:
            if self.engine is not None:
                self.engine.dispose()

    def process_item(self, item):
        if not isinstance(item, PVPlantSubstationItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(f"Missing required field(s) {missing}: {adapter.asdict()!r}")

        plant_id = adapter.get("plant_id")
        self._buffer[plant_id] = {
            "b_plant_id": plant_id,
            "b_substation": adapter.get("substation"),
        }
        if len(self._buffer) >= self.batch_size:
            self._flush()
        return item

    def _flush(self):
        if not self._buffer or self.engine is None:
            return
        rows = list(self._buffer.values())
        self._buffer.clear()

        stmt = (
            update(PVPlant)
            .where(PVPlant.id == bindparam("b_plant_id"))
            .values(substation=bindparam("b_substation"), updated_at=func.now())
        )
        with self.engine.begin() as connection:
            connection.execute(stmt, rows)

        if self.stats is not None:
            self.stats.inc_value("pv_plants/substation_updated", len(rows))
