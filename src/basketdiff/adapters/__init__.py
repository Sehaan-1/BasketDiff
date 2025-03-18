"""Partner feed adapters and their common streaming contract."""

from basketdiff.adapters.base import AdapterFeedError, BaseStoreAdapter, DeadLetterSink
from basketdiff.adapters.csv import SupermarketCSVAdapter
from basketdiff.adapters.menu_json import MenuJSONAdapter
from basketdiff.adapters.openfoodfacts import OpenFoodFactsAdapter

__all__ = [
    "AdapterFeedError",
    "BaseStoreAdapter",
    "DeadLetterSink",
    "MenuJSONAdapter",
    "OpenFoodFactsAdapter",
    "SupermarketCSVAdapter",
]
