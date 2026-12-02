from urllib.parse import urlencode
import scrapy

from GreekRESData.items import PVPlantLoader


class RAEGeoServerSpider(scrapy.Spider):
    name = "rae_geoserver"
    allowed_domains = ["geo.rae.gr"]
    custom_settings = {
        "ITEM_PIPELINES": {
            "GreekRESData.pipelines.PVPlantPostgresPipeline": 300,
        }
    }

    BASE_WFS_URL = "https://geo.rae.gr/geoserver/ows?service=WFS&version=2.0.0"
    TARGET_LAYER = "rae_status:V_SDI_R_PHOTOVOLTAICS_ALL"
    BATCH_SIZE = 100

    def _build_wfs_request(self, start_index = 0):
        params = {
            "service": "WFS",
            "version": "2.0.0",
            "request": "GetFeature",
            "typeNames": self.TARGET_LAYER,
            "outputFormat": "application/json",
            "srsName": "EPSG:4326",
            "count": self.BATCH_SIZE,
            "startIndex": start_index
        }

        url = f"{self.BASE_WFS_URL}&{urlencode(params)}"
        return scrapy.Request(url=url, callback=self.parse, cb_kwargs={"start_index": start_index})

    # Item field -> RAE feature property
    FIELD_MAP = {
        "rae_id": "id1",
        "application_no": "aa",
        "company": "company",
        "status_code": "katastash_code",
        "status_description": "katastash_descr",
        "license_reference": "a_m",
        "power_mw": "power_mw",
        "region": "kal_perifereia",
        "regional_unit": "kal_perif_enothta",
        "municipality": "kal_dhmos",
        "municipal_unit": "kal_dhm_enothta",
        "locality": "thesh",
        "application_date": "imerominia",
        "license_issue_date": "imerominia_ekdosis_adeias",
    }

    def _load_plant(self, feature):
        properties = feature.get("properties") or {}
        loader = PVPlantLoader()
        for field, source in self.FIELD_MAP.items():
            loader.add_value(field, properties.get(source))
        loader.add_value("geom", feature.get("geometry"))
        return loader.load_item()

    async def start(self):
        yield self._build_wfs_request(start_index=0)

    def parse(self, response, start_index):
        data = response.json()
        features = data.get("features", [])

        for feature in features:
            yield self._load_plant(feature)

        number_matched = data.get("numberMatched") or data.get("totalFeatures")
        number_returned = data.get("numberReturned", len(features))
        next_index = start_index + number_returned

        if number_matched and next_index < number_matched:
            self.logger.info(f"Fetching next batch: {next_index} of {number_matched}")
            yield self._build_wfs_request(start_index=next_index)