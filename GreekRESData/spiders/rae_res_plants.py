from urllib.parse import urlencode

import scrapy

from GreekRESData.items import RESPlantLoader
from GreekRESData.models import PlantType
from GreekRESData.utils import clean_text, normalize_greek_name, to_int


class RAERESPlantsSpider(scrapy.Spider):
    """
    Scrapes renewable energy plant registries from RAE's GeoServer WFS 2.0.0
    service across photovoltaics, wind, hydro, and biomass layers.

    For hydro (``V_SDI_R_HYDRO13``), RAE emits multiple ``MultiPoint`` features
    per plant (``Y/S`` powerhouse and ``Y/L`` water intake(s)) sharing the same
    ``aa`` (``application_no``). Those features are collapsed across pages to
    one item per plant, preferring the ``Y/S`` powerhouse geometry and falling
    back to ``Y/L`` when no powerhouse feature exists.

    Spider arguments (``-a key=value``):
        plant_types     Optional comma-separated subset of PlantType values
                        (e.g. ``wind,hydro``). Defaults to all four layers.
    """

    name = "rae_res_plants"
    allowed_domains = ["geo.rae.gr"]
    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.RESPlantPostgresPipeline": 300,
        }
    }

    BASE_WFS_URL = "https://geo.rae.gr/geoserver/ows"
    BATCH_SIZE = 100

    LAYER_CONFIGS = {
        PlantType.PHOTOVOLTAIC: {
            "layer": "rae_status:V_SDI_R_PHOTOVOLTAICS13",
            "power_fields": ("power", "power_mw"),
            "collapse_by_aa": False,
        },
        PlantType.WIND: {
            "layer": "rae_status:V_SDI_R_AIOLIKA13",
            "power_fields": ("power_mw", "power"),
            "collapse_by_aa": False,
        },
        PlantType.HYDRO: {
            "layer": "rae_status:V_SDI_R_HYDRO13",
            "power_fields": ("power_mw", "power"),
            "collapse_by_aa": True,
        },
        PlantType.BIOMASS: {
            "layer": "rae_status:V_SDI_R_BIOMAZA13",
            "power_fields": ("power_mw", "power"),
            "collapse_by_aa": False,
        },
    }

    # Item field -> RAE feature property (shared across all four layers)
    FIELD_MAP = {
        "rae_id": "id1",
        "application_no": "aa",
        "company": "company",
        "status_code": "katastash_code",
        "status_description": "katastash_descr",
        "license_reference": "a_m",
        "region": "kal_perifereia",
        "regional_unit": "kal_perif_enothta",
        "municipality": "kal_dhmos",
        "municipal_unit": "kal_dhm_enothta",
        "locality": "thesh",
        "application_date": "imerominia",
        "license_issue_date": "imerominia_ekdosis_adeias",
    }

    def __init__(self, plant_types=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if plant_types:
            selected = []
            for raw in str(plant_types).split(","):
                name = raw.strip().upper()
                if not name:
                    continue
                try:
                    pt = PlantType[name]
                except KeyError as exc:
                    valid = ", ".join(t.value for t in self.LAYER_CONFIGS)
                    raise ValueError(f"Unknown plant_type {raw!r}; expected one of: {valid}") from exc
                if pt not in selected:
                    selected.append(pt)
            self.target_plant_types = selected
        else:
            self.target_plant_types = list(self.LAYER_CONFIGS)

        # Buffers used for layers where multiple WFS features share one application_no (e.g. HYDRO).
        self._collapsed_features: dict[PlantType, dict[str, tuple[tuple[int, int, int], dict]]] = {}
        self._raw_feature_counts: dict[PlantType, int] = {}

    def _build_wfs_request(self, plant_type: PlantType, start_index: int = 0):
        layer = self.LAYER_CONFIGS[plant_type]["layer"]
        params = {
            "service": "WFS",
            "version": "2.0.0",
            "request": "GetFeature",
            "typeNames": layer,
            "outputFormat": "application/json",
            "srsName": "EPSG:4326",
            "count": self.BATCH_SIZE,
            "startIndex": start_index,
        }
        url = f"{self.BASE_WFS_URL}?{urlencode(params)}"
        return scrapy.Request(
            url=url,
            callback=self.parse,
            cb_kwargs={"plant_type": plant_type, "start_index": start_index},
        )

    @staticmethod
    def _feature_priority(feature: dict) -> tuple[int, int, int]:
        """
        Rank features sharing the same application_no (lower tuple wins):
          1. Non-empty geometry preferred over missing geometry.
          2. Hydro powerhouse (Y/S, Υ/S) preferred over intake (Y/L, Υ/L) and others.
          3. Lowest numeric id1 for deterministic tie-breaking.
        """
        properties = feature.get("properties") or {}
        has_geom_rank = 0 if feature.get("geometry") else 1

        norm_part = normalize_greek_name(properties.get("part"))
        if norm_part and norm_part.startswith("Υ S"):
            part_rank = 0
        elif norm_part and norm_part.startswith("Υ L"):
            part_rank = 1
        else:
            part_rank = 2

        rae_id = to_int(properties.get("id1"))
        id_rank = rae_id if rae_id is not None else 2**31 - 1
        return (has_geom_rank, part_rank, id_rank)

    def _load_plant(self, feature: dict, plant_type: PlantType):
        properties = feature.get("properties") or {}
        config = self.LAYER_CONFIGS[plant_type]

        loader = RESPlantLoader()
        loader.add_value("plant_type", plant_type.value)
        for field, source in self.FIELD_MAP.items():
            loader.add_value(field, properties.get(source))

        power_value = None
        for power_key in config["power_fields"]:
            candidate = properties.get(power_key)
            if candidate is not None:
                power_value = candidate
                break
        loader.add_value("power_mw", power_value)
        loader.add_value("geom", feature.get("geometry"))
        return loader.load_item()

    async def start(self):
        for plant_type in self.target_plant_types:
            config = self.LAYER_CONFIGS[plant_type]
            if config["collapse_by_aa"]:
                self._collapsed_features[plant_type] = {}
                self._raw_feature_counts[plant_type] = 0
            yield self._build_wfs_request(plant_type=plant_type, start_index=0)

    def parse(self, response, plant_type: PlantType, start_index: int):
        config = self.LAYER_CONFIGS[plant_type]
        layer = config["layer"]
        data = response.json()
        features = data.get("features", [])

        if config["collapse_by_aa"]:
            bucket = self._collapsed_features[plant_type]
            self._raw_feature_counts[plant_type] += len(features)
            for feature in features:
                properties = feature.get("properties") or {}
                aa = clean_text(properties.get("aa"))
                if aa is None:
                    # Still yield so the pipeline logs/drops the malformed item cleanly.
                    yield self._load_plant(feature, plant_type)
                    continue
                rank = self._feature_priority(feature)
                existing = bucket.get(aa)
                if existing is None or rank < existing[0]:
                    bucket[aa] = (rank, feature)
        else:
            for feature in features:
                yield self._load_plant(feature, plant_type)

        number_matched = data.get("numberMatched") or data.get("totalFeatures")
        number_returned = data.get("numberReturned", len(features))
        next_index = start_index + number_returned

        if number_matched and number_returned > 0 and next_index < number_matched:
            self.logger.info(
                "[%s] Fetching next batch: %d of %d (%s)",
                plant_type.value,
                next_index,
                number_matched,
                layer,
            )
            yield self._build_wfs_request(plant_type=plant_type, start_index=next_index)
        elif config["collapse_by_aa"]:
            bucket = self._collapsed_features.pop(plant_type, {})
            raw_count = self._raw_feature_counts.pop(plant_type, 0)
            self.logger.info(
                "[%s] Collapsed %d features into %d unique plants (%s)",
                plant_type.value,
                raw_count,
                len(bucket),
                layer,
            )
            for aa in sorted(bucket):
                _, winning_feature = bucket[aa]
                yield self._load_plant(winning_feature, plant_type)
