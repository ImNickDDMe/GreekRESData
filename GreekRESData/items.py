"""
Scrapy items and item loaders.

See documentation in:
https://docs.scrapy.org/en/latest/topics/items.html
https://docs.scrapy.org/en/latest/topics/loaders.html
"""

import scrapy
from itemloaders.processors import Identity, MapCompose, TakeFirst
from scrapy.loader import ItemLoader

from GreekRESData.utils import (
    clean_text,
    geojson_geometry_to_ewkt,
    geojson_to_ewkt,
    point_to_ewkt,
    to_date,
    to_float,
    to_int,
)


# ---------------------------------------------------------------------------
# Item
# ---------------------------------------------------------------------------

def _text_field():
    return scrapy.Field(input_processor=MapCompose(clean_text), output_processor=TakeFirst())


class RESPlantItem(scrapy.Item):
    """A renewable energy plant from RAE's WFS layers. Mirrors models.RESPlant."""

    # Identifiers
    rae_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())   # id1
    application_no = _text_field()                                                            # aa
    plant_type = _text_field()                                                                # PHOTOVOLTAIC/WIND/HYDRO/BIOMASS

    # Operator
    company = _text_field()                                                                   # company

    # Status
    status_code = _text_field()                                                               # katastash_code
    status_description = _text_field()                                                        # katastash_descr
    license_reference = _text_field()                                                         # a_m
    substation_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    transformer_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())

    # Power
    power_mw = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())  # power / power_mw

    # Location
    region = _text_field()                                                                    # kal_perifereia
    regional_unit = _text_field()                                                             # kal_perif_enothta
    municipality = _text_field()                                                              # kal_dhmos
    municipal_unit = _text_field()                                                            # kal_dhm_enothta
    locality = _text_field()                                                                  # thesh

    # Geometry as EWKT ("SRID=4326;MULTIPOLYGON(...)" or "SRID=4326;MULTIPOINT(...)")
    geom = scrapy.Field(input_processor=MapCompose(geojson_geometry_to_ewkt), output_processor=TakeFirst())

    # Key dates
    application_date = scrapy.Field(input_processor=MapCompose(to_date), output_processor=TakeFirst())    # imerominia
    license_issue_date = scrapy.Field(input_processor=MapCompose(to_date), output_processor=TakeFirst())  # imerominia_ekdosis_adeias


class RESPlantLoader(ItemLoader):
    default_item_class = RESPlantItem
    default_output_processor = TakeFirst()


class ProtectedZoneItem(scrapy.Item):
    rae_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())

    name = _text_field()
    type = _text_field()

    region = _text_field()  # kal_perifereia
    regional_unit = _text_field()  # kal_perif_enothta
    municipality = _text_field()  # kal_dhmos
    municipal_unit = _text_field()

    # Geometry as EWKT ("SRID=4326;MULTIPOLYGON(...)")
    geom = scrapy.Field(input_processor=MapCompose(geojson_to_ewkt), output_processor=TakeFirst())


class ProtectedZoneLoader(ItemLoader):
    default_item_class = ProtectedZoneItem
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


class RESPlantTransformerItem(scrapy.Item):
    """DEDDIE transformer update matched to a RESPlant by license_reference."""

    plant_id = scrapy.Field(input_processor=MapCompose(to_int), output_processor=TakeFirst())
    license_reference = _text_field()
    substation_name = _text_field()
    transformer_name = _text_field()


class RESPlantTransformerLoader(ItemLoader):
    default_item_class = RESPlantTransformerItem
    default_output_processor = TakeFirst()

class SubstationItem(scrapy.Item):
    """An HV/MV substation from DEDDIE's margins service. Mirrors models.Substation."""

    name = _text_field()
    geom = scrapy.Field(input_processor=MapCompose(point_to_ewkt), output_processor=TakeFirst())


class SubstationLoader(ItemLoader):
    default_item_class = SubstationItem
    default_output_processor = TakeFirst()


class SubstationTransformerItem(scrapy.Item):
    """A transformer belonging to a DEDDIE substation. Mirrors models.SubstationTransformer."""

    substation_name = _text_field()
    name = _text_field()
    nominal_power = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    thermal_margin = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    short_circuit_margin = scrapy.Field(input_processor=MapCompose(to_float), output_processor=TakeFirst())
    status = _text_field()

class SubstationTransformerLoader(ItemLoader):
    default_item_class = SubstationTransformerItem
    default_output_processor = TakeFirst()


class TransformerCurtailmentDayItem(scrapy.Item):
    """
    Aggregated 15-minute RES curtailment totals for one report day from
    DEDDIE's ADMIE-ordered curtailment spreadsheets.

    Holds day metadata plus a list of per-(substation_name, transformer_name)
    entries so the pipeline can resolve transformers against
    ``substation_transformers``, sum any raw entries resolving to the same
    ``transformer_id``, and batch-upsert into ``transformer_curtailments`` in
    a single transaction per day.
    """

    report_date = scrapy.Field(input_processor=MapCompose(to_date), output_processor=TakeFirst())
    source_url = _text_field()
    sheet_name = _text_field()
    entries = scrapy.Field(output_processor=Identity())


class TransformerCurtailmentDayLoader(ItemLoader):
    default_item_class = TransformerCurtailmentDayItem
    default_output_processor = TakeFirst()