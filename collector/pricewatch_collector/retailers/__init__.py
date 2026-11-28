from .base import Collector
from .northmart import NorthMartCollector
from .maplebuy import MapleBuyCollector
from .pixelhub import PixelHubCollector
from .jsonld import JsonLdProductPageCollector

REGISTRY = {
    "northmart": NorthMartCollector,
    "maplebuy": MapleBuyCollector,
    "pixelhub": PixelHubCollector,
    "jsonld": JsonLdProductPageCollector,
}

__all__ = ["Collector", "REGISTRY"]
