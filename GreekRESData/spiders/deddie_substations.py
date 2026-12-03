import json
import scrapy

from GreekRESData.items import (
    SubstationLoader,
    SubstationTransformerLoader,
)


class DEDDIESubstationsSpider(scrapy.Spider):
    """
    Scrapes HV/MV substations and their transformers from DEDDIE's WebAPE
    margins endpoint.

    Each JSON record represents a single transformer and repeats its parent
    substation metadata (``PERI_Y``, ``SYNP``, ``SYNM``). Records are grouped
    by substation so each unique ``SubstationItem`` is yielded once,
    immediately followed by one ``SubstationTransformerItem`` per transformer.
    """

    name = "deddie_substations"
    allowed_domains = ["deddie.gr"]
    start_urls = [
        "https://apps.deddie.gr/WebAPE/services/views/margins?klpe=-1&klno=-1&klot=-1&status=111"
    ]
    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.SubstationPostgresPipeline": 330,
            "GreekRESData.pipelines.SubstationTransformerPostgresPipeline": 340,
        },
        "DEFAULT_REQUEST_HEADERS": {
            "Accept-Language": "en-US,en;q=0.9,el;q=0.8,es;q=0.7"
        }
    }

    # Transformer item field -> DEDDIE JSON key
    TRANSFORMER_FIELD_MAP = {
        "name": "PERI_M",
        "nominal_power": "ISXY_TOT",
        "thermal_margin": "TTHP",
        "short_circuit_margin": "TPBK",
        "status": "MARGIN_ICON"
    }

    def _load_substation(self, record):
        loader = SubstationLoader()
        loader.add_value("name", record.get("PERI_Y"))
        loader.add_value(
            "geom",
            {
                "longitude": record.get("SYNM"),
                "latitude": record.get("SYNP"),
            },
        )
        return loader.load_item()

    def _load_transformer(self, record, substation_name):
        loader = SubstationTransformerLoader()
        loader.add_value("substation_name", substation_name)
        for field, source in self.TRANSFORMER_FIELD_MAP.items():
            loader.add_value(field, record.get(source))
        return loader.load_item()

    def parse(self, response):
        data = json.loads(response.text, strict=False)
        if not isinstance(data, list):
            self.logger.error(
                "Unexpected response payload type %s from %s",
                type(data).__name__,
                response.url,
            )
            return

        # Group records by cleaned substation name (preserving order) so each
        # SubstationItem is yielded once before its SubstationTransformerItems.
        substations = {}
        transformers_by_substation = {}

        for record in data:
            if not isinstance(record, dict):
                self.logger.warning("Skipping non-object record: %r", record)
                continue

            substation_item = self._load_substation(record)
            substation_name = substation_item.get("name")
            if not substation_name:
                self.logger.warning("Skipping record with missing substation name: %r", record)
                continue

            existing = substations.get(substation_name)
            if existing is None:
                substations[substation_name] = substation_item
                transformers_by_substation[substation_name] = []
            elif not existing.get("geom") and substation_item.get("geom"):
                existing["geom"] = substation_item["geom"]

            transformer_item = self._load_transformer(record, substation_name)
            if not transformer_item.get("name"):
                self.logger.warning(
                    "Skipping transformer with missing name for substation %r: %r",
                    substation_name,
                    record,
                )
                continue

            transformers_by_substation[substation_name].append(transformer_item)

        transformer_count = 0
        for substation_name, substation_item in substations.items():
            yield substation_item
            for transformer_item in transformers_by_substation[substation_name]:
                transformer_count += 1
                yield transformer_item

        self.logger.info(
            "Parsed %d records into %d substations and %d transformers",
            len(data),
            len(substations),
            transformer_count,
        )