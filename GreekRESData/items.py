"""
Scrapy items and item loaders.

See documentation in:
https://docs.scrapy.org/en/latest/topics/items.html
https://docs.scrapy.org/en/latest/topics/loaders.html
"""

import re
from datetime import date, datetime, timezone

import scrapy
from itemloaders.processors import Identity, MapCompose, TakeFirst
from scrapy.loader import ItemLoader

# Values RAE uses as "no value" in free-text fields.
NULL_PLACEHOLDERS = {"", "-", "--", "none", "null", "n/a"}


# ---------------------------------------------------------------------------
# Input processor helpers. Returning None drops the value inside MapCompose.
# ---------------------------------------------------------------------------

def clean_text(value):
    """Strip, collapse internal whitespace and nullify placeholder strings."""
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return None if text.lower() in NULL_PLACEHOLDERS else text


def to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def to_float(value):
    if isinstance(value, str):
        value = value.replace(",", ".").strip()
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def to_date(value):
    """Parse ISO dates ('YYYY-MM-DD', optionally followed by a time / 'Z')."""
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value).strip()[:10])
    except (TypeError, ValueError):
        return None


def to_pvgis_datetime(value):
    """Parse PVGIS hourly timestamps (ISO-8601 or legacy 'YYYYMMDD:HHMM') into UTC datetimes."""
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if value is None:
        return None
    raw = str(value).strip()
    try:
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    try:
        return datetime.strptime(raw, "%Y%m%d:%H%M").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _ring_wkt(ring):
    return "(" + ", ".join(f"{pt[0]} {pt[1]}" for pt in ring) + ")"


def _polygon_wkt(polygon):
    return "(" + ", ".join(_ring_wkt(ring) for ring in polygon) + ")"


def geojson_to_ewkt(geometry, srid=4326):
    """
    Convert a GeoJSON Polygon/MultiPolygon to MULTIPOLYGON EWKT, matching the
    PostGIS column type ``geometry(MULTIPOLYGON, 4326)``. Polygons are promoted
    to single-part multipolygons. Only X/Y are kept.
    """
    if not isinstance(geometry, dict):
        return None
    geom_type = geometry.get("type")
    coords = geometry.get("coordinates")
    if not coords:
        return None
    if geom_type == "Polygon":
        polygons = [coords]
    elif geom_type == "MultiPolygon":
        polygons = coords
    else:
        return None
    return f"SRID={srid};MULTIPOLYGON(" + ", ".join(_polygon_wkt(p) for p in polygons) + ")"


# ---------------------------------------------------------------------------
# Item
# ---------------------------------------------------------------------------

def _text_field():
    return scrapy.Field(input_processor=MapCompose(clean_text), output_processor=TakeFirst())


class PVPlantItem(scrapy.Item):
    """A photovoltaic plant from RAE's V_SDI_R_PHOTOVOLTAICS_ALL layer. Mirrors models.PVPlant."""

    # Identifiers
    rae_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())   # id1
    application_no = _text_field()                                                            # aa

    # Operator
    company = _text_field()                                                                   # company

    # Status
    status_code = _text_field()                                                               # katastash_code
    status_description = _text_field()                                                        # katastash_descr
    license_reference = _text_field()                                                         # a_m
    substation = _text_field()                                                                # DEDDIE Υποσταθμός ΥΤ / ΜΤ

    # Power
    power_mw = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())  # power_mw

    # Location
    region = _text_field()                                                                    # kal_perifereia
    regional_unit = _text_field()                                                             # kal_perif_enothta
    municipality = _text_field()                                                              # kal_dhmos
    municipal_unit = _text_field()                                                            # kal_dhm_enothta
    locality = _text_field()                                                                  # thesh

    # Geometry as EWKT ("SRID=4326;MULTIPOLYGON(...)")
    geom = scrapy.Field(input_processor=MapCompose(geojson_to_ewkt), output_processor=TakeFirst())

    # Key dates
    application_date = scrapy.Field(input_processor=MapCompose(to_date), output_processor=TakeFirst())    # imerominia
    license_issue_date = scrapy.Field(input_processor=MapCompose(to_date), output_processor=TakeFirst())  # imerominia_ekdosis_adeias


class PVPlantLoader(ItemLoader):
    default_item_class = PVPlantItem
    default_output_processor = TakeFirst()


class PVGISSeriesItem(scrapy.Item):
    """
    A PVGIS ``seriescalc`` series for one PV plant.

    Holds plant/cell metadata (mirrors ``models.PVGISCell``) plus the list of
    parsed hourly records (mirrors ``models.PVGISHourly``) to avoid per-row
    Scrapy overhead.
    """

    plant_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    h3_res7 = _text_field()
    latitude = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    longitude = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    elevation_m = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    radiation_db = _text_field()
    meteo_db = _text_field()
    slope_deg = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    azimuth_deg = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    pv_tech = _text_field()
    peak_power_kw = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    system_loss_pct = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    year_min = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    year_max = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    hourly = scrapy.Field(output_processor=Identity())


class PVGISSeriesLoader(ItemLoader):
    default_item_class = PVGISSeriesItem
    default_output_processor = TakeFirst()


class PVPlantSubstationItem(scrapy.Item):
    """DEDDIE substation update matched to a PVPlant by license_reference."""

    plant_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    license_reference = _text_field()
    substation = _text_field()


class PVPlantSubstationLoader(ItemLoader):
    default_item_class = PVPlantSubstationItem
    default_output_processor = TakeFirst()
