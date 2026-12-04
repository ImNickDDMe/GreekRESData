# Define your item pipelines here
#
# Don't forget to add your pipeline to the ITEM_PIPELINES setting
# See: https://docs.scrapy.org/en/latest/topics/item-pipeline.html

import logging

from geoalchemy2 import WKTElement
from itemadapter import ItemAdapter
from scrapy.exceptions import DropItem, NotConfigured
from sqlalchemy import bindparam, create_engine, func, select, update
from sqlalchemy.dialects.postgresql import insert

from GreekRESData.items import (
    PVGISSeriesItem,
    ProtectedZoneItem,
    RESPlantItem,
    RESPlantTransformerItem,
    SubstationItem,
    SubstationTransformerItem,
)
from GreekRESData.models import (
    PVGISCell,
    PVGISHourly,
    PlantType,
    ProtectedZone,
    RESPlant,
    Substation,
    SubstationTransformer,
    TransformerStatus,
)
from GreekRESData.utils import (
    best_fuzzy_match,
    compact_name,
    extract_transformer_unit,
    normalize_greek_name,
)

logger = logging.getLogger(__name__)


class RESPlantPostgresPipeline:
    """
    Upserts RESPlantItem objects into the res_plants table (PostGIS), in batches.

    Conflicts are resolved on ``application_no``: existing rows are updated with
    the latest values and their ``updated_at`` is refreshed. ``created_at`` and
    the generated spatial/H3 columns (``location``, ``h3_res7``, ``h3_centroid``)
    are left to the database, and existing ``substation_id`` / ``transformer_id``
    links are preserved when the incoming item has ``None``.

    Settings:
        DATABASE_URL        SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
        RES_DB_BATCH_SIZE   Rows per INSERT ... ON CONFLICT statement (default 500; falls back to PV_DB_BATCH_SIZE)
    """

    REQUIRED_FIELDS = ("rae_id", "application_no", "plant_type")
    PRESERVE_ON_NULL_COLUMNS = {"substation_id", "transformer_id"}
    # Columns written by the pipeline (everything except DB-managed ones).
    WRITE_COLUMNS = tuple(
        c.name
        for c in RESPlant.__table__.columns
        if c.name not in {"id", "created_at", "updated_at"} and c.computed is None
    )

    @staticmethod
    def _parse_plant_type(value) -> PlantType | None:
        if value is None:
            return None
        if isinstance(value, PlantType):
            return value
        normalized = str(value).strip().upper()
        try:
            return PlantType[normalized]
        except KeyError:
            return None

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
        batch_size = crawler.settings.getint(
            "RES_DB_BATCH_SIZE",
            crawler.settings.getint("PV_DB_BATCH_SIZE", 500),
        )
        return cls(
            database_url=database_url,
            batch_size=batch_size,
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
        if not isinstance(item, RESPlantItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(f"Missing required field(s) {missing}: {adapter.asdict()!r}")

        plant_type = self._parse_plant_type(adapter.get("plant_type"))
        if plant_type is None:
            raise DropItem(
                f"Unrecognized plant_type {adapter.get('plant_type')!r}: {adapter.asdict()!r}"
            )

        row = {column: adapter.get(column) for column in self.WRITE_COLUMNS}
        row["plant_type"] = plant_type
        if row["geom"] is not None:
            row["geom"] = WKTElement(row["geom"], extended=True)

        # Keyed on application_no so duplicates within a batch don't break ON CONFLICT.
        self._buffer[row["application_no"]] = row
        if len(self._buffer) >= self.batch_size:
            self._flush()
        return item

    def _flush(self):
        if not self._buffer or self.engine is None:
            return
        rows = list(self._buffer.values())
        self._buffer.clear()

        stmt = insert(RESPlant).values(rows)
        stmt = stmt.on_conflict_do_update(
            index_elements=[RESPlant.application_no],
            set_={
                **{
                    c: (
                        func.coalesce(stmt.excluded[c], getattr(RESPlant, c))
                        if c in self.PRESERVE_ON_NULL_COLUMNS
                        else stmt.excluded[c]
                    )
                    for c in self.WRITE_COLUMNS
                    if c != "application_no"
                },
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as connection:
            connection.execute(stmt)

        if self.stats is not None:
            self.stats.inc_value("res_plants/upserted", len(rows))


class ProtectedZonePostgresPipeline:
    """
    Upserts ProtectedZoneItem objects into the protected_zones table (PostGIS), in batches.

    Conflicts are resolved on ``rae_id``: existing rows are updated with the
    latest values and their ``updated_at`` is refreshed. ``created_at``
    column is left to the database.

    Settings:
        DATABASE_URL        SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
        PV_DB_BATCH_SIZE    Rows per INSERT ... ON CONFLICT statement (default 500)
    """

    REQUIRED_FIELDS = ("rae_id", "name", "type")
    # Columns written by the pipeline (everything except DB-managed ones).
    WRITE_COLUMNS = tuple(
        c.name
        for c in ProtectedZone.__table__.columns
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
        if not isinstance(item, ProtectedZoneItem):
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

        stmt = insert(ProtectedZone).values(rows)
        stmt = stmt.on_conflict_do_update(
            index_elements=[ProtectedZone.rae_id],
            set_={
                **{
                    c: stmt.excluded[c]
                    for c in self.WRITE_COLUMNS
                    if c != "rae_id"
                },
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as connection:
            connection.execute(stmt)

        if self.stats is not None:
            self.stats.inc_value("protected_zones/upserted", len(rows))


class PVGISPostgresPipeline:
    """
    Persists PVGISSeriesItem objects into the ``pvgis_cells`` and
    ``pvgis_hourly`` weak-entity tables (FK ``plant_id -> res_plants.id``).

    Upserts plant metadata via ``PVGISCell`` and batch-upserts hourly
    time-series rows via ``PVGISHourly`` (``INSERT ... ON CONFLICT (plant_id,
    ts) DO UPDATE``) within a single transaction per plant.

    Settings:
        DATABASE_URL             SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
        PVGIS_HOURLY_BATCH_SIZE  Rows per PVGISHourly upsert batch (default 2000)
    """

    CELL_WRITE_COLUMNS = tuple(
        c.name
        for c in PVGISCell.__table__.columns
        if c.name not in {"created_at", "updated_at"}
    )
    HOURLY_UPDATE_COLUMNS = tuple(
        c.name
        for c in PVGISHourly.__table__.columns
        if c.name not in {"plant_id", "ts"}
    )

    def __init__(self, database_url, hourly_batch_size=2000, stats=None):
        self.database_url = database_url
        self.hourly_batch_size = hourly_batch_size
        self.stats = stats
        self.engine = None

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        return cls(
            database_url=database_url,
            hourly_batch_size=crawler.settings.getint("PVGIS_HOURLY_BATCH_SIZE", 2000),
            stats=crawler.stats,
        )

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

        # Keyed on ts so duplicate timestamps within a series don't break ON CONFLICT.
        deduped_hourly = list(
            {
                row["ts"]: {
                    "plant_id": plant_id,
                    "ts": row["ts"],
                    "h3_res7": h3_res7,
                    "power_w": row.get("power_w"),
                    "irradiance_wm2": row.get("irradiance_wm2"),
                    "sun_height_deg": row.get("sun_height_deg"),
                    "temp_2m_c": row.get("temp_2m_c"),
                    "wind_speed_10m_ms": row.get("wind_speed_10m_ms"),
                    "is_reconstructed": row.get("is_reconstructed"),
                }
                for row in hourly_rows
            }.values()
        )

        with self.engine.begin() as connection:
            connection.execute(cell_stmt)

            for start in range(0, len(deduped_hourly), self.hourly_batch_size):
                batch = deduped_hourly[start : start + self.hourly_batch_size]
                hourly_stmt = insert(PVGISHourly).values(batch)
                hourly_stmt = hourly_stmt.on_conflict_do_update(
                    index_elements=[PVGISHourly.plant_id, PVGISHourly.ts],
                    set_={
                        col: hourly_stmt.excluded[col]
                        for col in self.HOURLY_UPDATE_COLUMNS
                    },
                )
                connection.execute(hourly_stmt)

        if self.stats is not None:
            self.stats.inc_value("pvgis/plants_upserted", 1)
            self.stats.inc_value("pvgis/hourly_rows_upserted", len(deduped_hourly))

        return item


class RESPlantTransformerPostgresPipeline:
    """
    Updates ``res_plants.(substation_id, transformer_id)`` in batches from
    ``RESPlantTransformerItem`` objects yielded by the ``deddie_registry`` spider.

    Matches spreadsheet substation and transformer names against ``substations``
    and ``substation_transformers`` using Greek-aware normalization (stripping
    diacritics, case folding, Latin/Greek homoglyph unification, ``Μ/Σ``
    normalization) and unit-guarded fuzzy fallback so minor formatting
    differences between DEDDIE sources still resolve reliably.
    """

    REQUIRED_FIELDS = ("plant_id",)
    SUBSTATION_FUZZY_THRESHOLD = 0.85
    WITHIN_SUB_TRANSFORMER_FUZZY_THRESHOLD = 0.80
    GLOBAL_TRANSFORMER_FUZZY_THRESHOLD = 0.88

    def __init__(self, database_url, batch_size=500, stats=None):
        self.database_url = database_url
        self.batch_size = batch_size
        self.stats = stats
        self.engine = None
        self._buffer = {}
        self._lookup_loaded = False
        self._sub_by_norm = {}
        self._sub_by_compact = {}
        self._sub_candidates = []
        self._tf_by_pair = {}
        self._tf_by_compact_pair = {}
        self._tf_by_norm = {}
        self._tf_by_compact = {}
        self._tf_by_sub_and_unit = {}
        self._tf_by_sub = {}
        self._all_tf_candidates = []

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        batch_size = crawler.settings.getint(
            "RES_DB_BATCH_SIZE",
            crawler.settings.getint("PV_DB_BATCH_SIZE", 500),
        )
        return cls(
            database_url=database_url,
            batch_size=batch_size,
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
        if not isinstance(item, RESPlantTransformerItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(f"Missing required field(s) {missing}: {adapter.asdict()!r}")

        plant_id = adapter.get("plant_id")
        self._buffer[plant_id] = {
            "plant_id": plant_id,
            "substation_name": adapter.get("substation_name"),
            "transformer_name": adapter.get("transformer_name"),
        }
        if len(self._buffer) >= self.batch_size:
            self._flush()
        return item

    def _ensure_catalog_loaded(self, connection):
        if self._lookup_loaded:
            return

        sub_by_norm = {}
        sub_by_compact = {}
        sub_candidates = []
        sub_id_to_norm = {}

        for sub_id, sub_name in connection.execute(select(Substation.id, Substation.name)):
            sub_id = int(sub_id)
            norm = normalize_greek_name(sub_name)
            if not norm:
                continue
            compact = compact_name(norm)
            sub_id_to_norm[sub_id] = (norm, compact)
            sub_by_norm[norm] = sub_id
            sub_by_compact[compact] = sub_id
            sub_candidates.append((norm, sub_id))

        tf_by_pair = {}
        tf_by_compact_pair = {}
        tf_by_norm = {}
        tf_by_compact = {}
        ambiguous_norm = set()
        ambiguous_compact = set()
        tf_by_sub_and_unit = {}
        ambiguous_sub_unit = set()
        tf_by_sub = {}
        all_tf_candidates = []

        tf_stmt = select(
            SubstationTransformer.id,
            SubstationTransformer.substation_id,
            SubstationTransformer.name,
        )
        for tf_id, sub_id, tf_name in connection.execute(tf_stmt):
            tf_id = int(tf_id)
            sub_id = int(sub_id)
            norm_tf = normalize_greek_name(tf_name)
            if not norm_tf:
                continue
            compact_tf = compact_name(norm_tf)
            unit = extract_transformer_unit(norm_tf)
            target = (sub_id, tf_id)

            sub_keys = sub_id_to_norm.get(sub_id)
            if sub_keys is not None:
                norm_sub, compact_sub = sub_keys
                tf_by_pair[(norm_sub, norm_tf)] = target
                tf_by_compact_pair[(compact_sub, compact_tf)] = target

            if norm_tf not in ambiguous_norm:
                if norm_tf in tf_by_norm and tf_by_norm[norm_tf] != target:
                    del tf_by_norm[norm_tf]
                    ambiguous_norm.add(norm_tf)
                else:
                    tf_by_norm[norm_tf] = target

            if compact_tf not in ambiguous_compact:
                if compact_tf in tf_by_compact and tf_by_compact[compact_tf] != target:
                    del tf_by_compact[compact_tf]
                    ambiguous_compact.add(compact_tf)
                else:
                    tf_by_compact[compact_tf] = target

            if unit is not None:
                su_key = (sub_id, unit)
                if su_key not in ambiguous_sub_unit:
                    if su_key in tf_by_sub_and_unit and tf_by_sub_and_unit[su_key] != tf_id:
                        del tf_by_sub_and_unit[su_key]
                        ambiguous_sub_unit.add(su_key)
                    else:
                        tf_by_sub_and_unit[su_key] = tf_id

            tf_by_sub.setdefault(sub_id, []).append((norm_tf, compact_tf, unit, tf_id))
            all_tf_candidates.append((norm_tf, unit, target))

        self._sub_by_norm = sub_by_norm
        self._sub_by_compact = sub_by_compact
        self._sub_candidates = sub_candidates
        self._tf_by_pair = tf_by_pair
        self._tf_by_compact_pair = tf_by_compact_pair
        self._tf_by_norm = tf_by_norm
        self._tf_by_compact = tf_by_compact
        self._tf_by_sub_and_unit = tf_by_sub_and_unit
        self._tf_by_sub = tf_by_sub
        self._all_tf_candidates = all_tf_candidates
        self._lookup_loaded = True

    def _resolve_substation_id(self, norm_sub: str | None, compact_sub: str | None) -> int | None:
        if not norm_sub:
            return None
        sub_id = self._sub_by_norm.get(norm_sub)
        if sub_id is not None:
            return sub_id
        sub_id = self._sub_by_compact.get(compact_sub)
        if sub_id is not None:
            return sub_id
        return best_fuzzy_match(norm_sub, self._sub_candidates, self.SUBSTATION_FUZZY_THRESHOLD)

    def _resolve_transformer(
        self,
        substation_name: str | None,
        transformer_name: str | None,
    ) -> tuple[int | None, int | None, bool, bool]:
        """
        Resolve ``(substation_name, transformer_name)`` to
        ``(substation_id, transformer_id, should_update, transformer_unmatched)``.
        """
        norm_sub = normalize_greek_name(substation_name)
        compact_sub = compact_name(norm_sub)
        norm_tf = normalize_greek_name(transformer_name)
        compact_tf = compact_name(norm_tf)

        if not norm_sub and not norm_tf:
            return None, None, True, False

        # 1. Exact normalized (substation, transformer) pair match.
        if norm_sub and norm_tf:
            pair_hit = self._tf_by_pair.get((norm_sub, norm_tf))
            if pair_hit is None:
                pair_hit = self._tf_by_compact_pair.get((compact_sub, compact_tf))
            if pair_hit is not None:
                return pair_hit[0], pair_hit[1], True, False

        # 2. Resolve substation_id (normalized exact or fuzzy).
        sub_id = self._resolve_substation_id(norm_sub, compact_sub)

        if not norm_tf:
            if sub_id is not None:
                return sub_id, None, True, False
            return None, None, False, False

        tf_unit = extract_transformer_unit(norm_tf)

        # 3. Match transformer within the resolved substation.
        if sub_id is not None:
            sub_tfs = self._tf_by_sub.get(sub_id, ())
            for cand_norm, cand_compact, _cand_unit, tf_id in sub_tfs:
                if cand_norm == norm_tf or cand_compact == compact_tf:
                    return sub_id, tf_id, True, False

            if tf_unit is not None:
                unit_hit = self._tf_by_sub_and_unit.get((sub_id, tf_unit))
                if unit_hit is not None:
                    return sub_id, unit_hit, True, False

            eligible = [
                (cand_norm, tf_id)
                for cand_norm, _cand_compact, cand_unit, tf_id in sub_tfs
                if tf_unit is None or cand_unit is None or cand_unit == tf_unit
            ]
            fuzzy_tf_id = best_fuzzy_match(
                norm_tf, eligible, self.WITHIN_SUB_TRANSFORMER_FUZZY_THRESHOLD
            )
            if fuzzy_tf_id is not None:
                return sub_id, fuzzy_tf_id, True, False

        # 4. Unambiguous global normalized transformer match.
        global_hit = self._tf_by_norm.get(norm_tf)
        if global_hit is None:
            global_hit = self._tf_by_compact.get(compact_tf)
        if global_hit is not None:
            return global_hit[0], global_hit[1], True, False

        # 5. Strict unit-guarded global fuzzy transformer match.
        global_eligible = [
            (cand_norm, target)
            for cand_norm, cand_unit, target in self._all_tf_candidates
            if (tf_unit is None and cand_unit is None) or (tf_unit is not None and cand_unit == tf_unit)
        ]
        fuzzy_global = best_fuzzy_match(
            norm_tf, global_eligible, self.GLOBAL_TRANSFORMER_FUZZY_THRESHOLD
        )
        if fuzzy_global is not None:
            return fuzzy_global[0], fuzzy_global[1], True, False

        # 6. Substation matched, transformer did not: still persist substation_id.
        if sub_id is not None:
            return sub_id, None, True, True

        return None, None, False, True

    def _flush(self):
        if not self._buffer or self.engine is None:
            return
        entries = list(self._buffer.values())
        self._buffer.clear()

        update_rows = []
        unmatched_transformers = set()
        unmatched_tf_count = 0
        unmatched_sub_count = 0

        with self.engine.begin() as connection:
            self._ensure_catalog_loaded(connection)

            for entry in entries:
                sub_id, tf_id, should_update, tf_unmatched = self._resolve_transformer(
                    entry["substation_name"],
                    entry["transformer_name"],
                )
                if tf_unmatched and entry["transformer_name"] is not None:
                    unmatched_tf_count += 1
                    unmatched_transformers.add(entry["transformer_name"])
                if not should_update:
                    unmatched_sub_count += 1
                    continue
                update_rows.append(
                    {
                        "b_plant_id": entry["plant_id"],
                        "b_substation_id": sub_id,
                        "b_transformer_id": tf_id,
                    }
                )

            if update_rows:
                stmt = (
                    update(RESPlant)
                    .where(RESPlant.id == bindparam("b_plant_id"))
                    .values(
                        substation_id=bindparam("b_substation_id"),
                        transformer_id=bindparam("b_transformer_id"),
                        updated_at=func.now(),
                    )
                )
                connection.execute(stmt, update_rows)

        if unmatched_tf_count:
            logger.warning(
                "Could not match %d RES plant transformer(s) in substation_transformers (e.g. %s)",
                unmatched_tf_count,
                sorted(unmatched_transformers)[:10],
            )
            if self.stats is not None:
                self.stats.inc_value("res_plants/transformer_unmatched", unmatched_tf_count)

        if unmatched_sub_count and self.stats is not None:
            self.stats.inc_value("res_plants/substation_unmatched", unmatched_sub_count)

        if self.stats is not None and update_rows:
            self.stats.inc_value("res_plants/transformer_updated", len(update_rows))


class SubstationPostgresPipeline:
    """
    Upserts ``SubstationItem`` objects into the ``substations`` table (PostGIS).

    Writes each substation immediately in ``process_item`` so parent
    ``substations.id`` rows are committed before downstream
    ``SubstationTransformerPostgresPipeline`` flushes child transformers.

    Settings:
        DATABASE_URL        SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
    """

    REQUIRED_FIELDS = ("name",)

    def __init__(self, database_url, stats=None):
        self.database_url = database_url
        self.stats = stats
        self.engine = None

    @classmethod
    def from_crawler(cls, crawler):
        database_url = crawler.settings.get("DATABASE_URL")
        if not database_url:
            raise NotConfigured("DATABASE_URL is not set")
        return cls(
            database_url=database_url,
            stats=crawler.stats,
        )

    def open_spider(self):
        self.engine = create_engine(self.database_url, pool_pre_ping=True)

    def close_spider(self):
        if self.engine is not None:
            self.engine.dispose()

    def process_item(self, item):
        if not isinstance(item, SubstationItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(f"Missing required field(s) {missing} in SubstationItem: {adapter.asdict()!r}")

        geom = adapter.get("geom")
        row = {
            "name": adapter.get("name"),
            "geom": WKTElement(geom, extended=True) if geom is not None else None,
        }

        stmt = insert(Substation).values(row)
        stmt = stmt.on_conflict_do_update(
            index_elements=[Substation.name],
            set_={
                "geom": func.coalesce(stmt.excluded.geom, Substation.geom),
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as connection:
            connection.execute(stmt)

        if self.stats is not None:
            self.stats.inc_value("substations/upserted", 1)

        return item


class SubstationTransformerPostgresPipeline:
    """
    Upserts ``SubstationTransformerItem`` objects into the
    ``substation_transformers`` table in batches.

    Resolves each item's ``substation_name`` to ``substations.id`` (caching
    resolved IDs across batches) and upserts on ``(substation_id, name)``.

    Settings:
        DATABASE_URL        SQLAlchemy URL, e.g. postgresql+psycopg://user:pass@host:5432/db
        PV_DB_BATCH_SIZE    Rows per INSERT ... ON CONFLICT statement (default 500)
    """

    REQUIRED_FIELDS = ("substation_name", "name")
    VALUE_COLUMNS = (
        "nominal_power",
        "thermal_margin",
        "short_circuit_margin",
        "status",
    )

    @staticmethod
    def _parse_status(value) -> TransformerStatus | None:
        if value is None:
            return None
        if isinstance(value, TransformerStatus):
            return value
        normalized = str(value).strip().upper()
        try:
            return TransformerStatus[normalized]
        except KeyError:
            logger.warning("Unrecognized transformer status %r; storing NULL", value)
            return None

    def __init__(self, database_url, batch_size=500, stats=None):
        self.database_url = database_url
        self.batch_size = batch_size
        self.stats = stats
        self.engine = None
        self._buffer = {}
        self._substation_ids = {}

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
        if not isinstance(item, SubstationTransformerItem):
            return item

        adapter = ItemAdapter(item)
        missing = [f for f in self.REQUIRED_FIELDS if adapter.get(f) is None]
        if missing:
            raise DropItem(
                f"Missing required field(s) {missing} in SubstationTransformerItem: {adapter.asdict()!r}"
            )

        substation_name = adapter.get("substation_name")
        name = adapter.get("name")
        self._buffer[(substation_name, name)] = {
            "substation_name": substation_name,
            "name": name,
            "nominal_power": adapter.get("nominal_power"),
            "thermal_margin": adapter.get("thermal_margin"),
            "short_circuit_margin": adapter.get("short_circuit_margin"),
            "status": self._parse_status(adapter.get("status")),
        }
        if len(self._buffer) >= self.batch_size:
            self._flush()
        return item

    def _flush(self):
        if not self._buffer or self.engine is None:
            return
        rows = list(self._buffer.values())
        self._buffer.clear()

        resolved_ids = dict(self._substation_ids)
        resolved_rows = []
        orphaned_names = set()

        with self.engine.begin() as connection:
            missing_names = {
                row["substation_name"]
                for row in rows
                if row["substation_name"] not in resolved_ids
            }
            if missing_names:
                lookup_stmt = select(Substation.id, Substation.name).where(
                    Substation.name.in_(missing_names)
                )
                for sub_id, sub_name in connection.execute(lookup_stmt):
                    resolved_ids[sub_name] = sub_id

            for row in rows:
                sub_id = resolved_ids.get(row["substation_name"])
                if sub_id is None:
                    orphaned_names.add(row["substation_name"])
                    continue
                resolved_rows.append(
                    {
                        "substation_id": sub_id,
                        "name": row["name"],
                        **{col: row[col] for col in self.VALUE_COLUMNS},
                    }
                )

            if resolved_rows:
                stmt = insert(SubstationTransformer).values(resolved_rows)
                stmt = stmt.on_conflict_do_update(
                    index_elements=[
                        SubstationTransformer.substation_id,
                        SubstationTransformer.name,
                    ],
                    set_={
                        **{col: stmt.excluded[col] for col in self.VALUE_COLUMNS},
                        "updated_at": func.now(),
                    },
                )
                connection.execute(stmt)

        self._substation_ids = resolved_ids

        if orphaned_names:
            orphaned_count = len(rows) - len(resolved_rows)
            logger.warning(
                "Dropped %d transformer(s) whose parent substation(s) were not found: %s",
                orphaned_count,
                sorted(orphaned_names),
            )
            if self.stats is not None:
                self.stats.inc_value("substation_transformers/orphaned", orphaned_count)

        if self.stats is not None and resolved_rows:
            self.stats.inc_value("substation_transformers/upserted", len(resolved_rows))
