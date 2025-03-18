"""Flatten nested restaurant menus into validated items and explicit variants."""

import base64
import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import TextIO
from uuid import UUID

from pydantic import BaseModel, ConfigDict, ValidationError

from basketdiff.adapters.base import AdapterFeedError, DeadLetterSink
from basketdiff.adapters.dead_letters import DeadLetterBuffer
from basketdiff.adapters.validation import menu_text, normalize_store_name, safe_field_name
from basketdiff.schemas import RawPartnerItem
from basketdiff.schemas.models import NonNegativeDecimal


class _RequiredMenuPrice(BaseModel):
    price: NonNegativeDecimal


class _MenuSection(BaseModel):
    model_config = ConfigDict(extra="allow")

    categories: list[dict[str, object]]


class _MenuEnvelope(BaseModel):
    model_config = ConfigDict(extra="allow")

    categories: list[dict[str, object]] | None = None
    menu: _MenuSection | None = None


class MenuJSONAdapter:
    """Traverse menu category trees and emit base items or explicit sellable variants."""

    def __init__(
        self,
        source: str | Path | TextIO | Mapping[str, object],
        *,
        store: str,
        sync_run_id: UUID,
        dead_letter_sink: DeadLetterSink,
        dlq_batch_size: int = 100,
    ) -> None:
        normalized_store = normalize_store_name(store)
        if not 1 <= dlq_batch_size <= 1000:
            raise ValueError("dlq_batch_size must be between 1 and 1000")
        self.source = source
        self.store = normalized_store
        self.sync_run_id = sync_run_id
        self.dead_letter_sink = dead_letter_sink
        self.dlq_batch_size = dlq_batch_size

    def fetch_stream(self) -> Iterator[RawPartnerItem]:
        buffer = DeadLetterBuffer(
            self.dead_letter_sink, self.sync_run_id, self.store, self.dlq_batch_size
        )
        try:
            payload = self._load_payload()
            try:
                envelope = _MenuEnvelope.model_validate(payload)
            except ValidationError as error:
                raw_payload = payload if isinstance(payload, dict) else {"response": payload}
                buffer.add_validation_errors(
                    sku=None, raw_payload=raw_payload, errors=error.errors()
                )
                raise AdapterFeedError("restaurant menu root document is invalid") from error

            categories = envelope.categories
            if categories is None and envelope.menu is not None:
                categories = envelope.menu.categories
            if categories is None:
                buffer.add_error(
                    sku=None,
                    raw_payload=payload if isinstance(payload, dict) else {"response": payload},
                    error_code="menu_categories_missing",
                    error_message="menu document has no categories array",
                )
                raise AdapterFeedError("restaurant menu has no categories array")

            stack: list[tuple[object, tuple[str, ...]]] = [
                (category, ()) for category in reversed(categories)
            ]
            while stack:
                category_value, parent_path = stack.pop()
                if not isinstance(category_value, Mapping):
                    buffer.add_error(
                        sku=None,
                        raw_payload={"category": category_value},
                        error_code="menu_category_type",
                        error_message="category entry must be an object",
                    )
                    continue

                category_name = menu_text(category_value.get("name")) or menu_text(
                    category_value.get("title")
                )
                category_path = parent_path + ((category_name,) if category_name else ())
                items = category_value.get("items", [])
                if not isinstance(items, list):
                    buffer.add_error(
                        sku=None,
                        raw_payload=dict(category_value),
                        error_code="menu_items_type",
                        error_message="category items must be an array",
                    )
                else:
                    for item_value in items:
                        if not isinstance(item_value, Mapping):
                            buffer.add_error(
                                sku=None,
                                raw_payload={"item": item_value},
                                error_code="menu_item_type",
                                error_message="menu item must be an object",
                            )
                            continue
                        yield from self._emit_item(item_value, category_path, buffer)

                children = category_value.get("categories")
                if children is None:
                    children = category_value.get("subcategories", [])
                if not isinstance(children, list):
                    buffer.add_error(
                        sku=None,
                        raw_payload=dict(category_value),
                        error_code="menu_categories_type",
                        error_message="nested categories must be an array",
                    )
                    continue
                stack.extend((child, category_path) for child in reversed(children))
        except json.JSONDecodeError as error:
            buffer.add_error(
                sku=None,
                raw_payload={
                    "line": error.lineno,
                    "column": error.colno,
                    "json_preview": error.doc[max(0, error.pos - 500) : error.pos + 500],
                    "truncated": len(error.doc) > 1000,
                },
                error_code="menu_invalid_json",
                error_message="restaurant menu contains malformed JSON",
            )
            raise AdapterFeedError("could not parse restaurant menu JSON") from error
        except UnicodeDecodeError as error:
            buffer.add_error(
                sku=None,
                raw_payload={
                    "invalid_utf8_base64": base64.b64encode(error.object).decode("ascii"),
                },
                error_code="menu_invalid_utf8",
                error_message="restaurant menu JSON is not valid UTF-8",
            )
            raise AdapterFeedError("restaurant menu JSON is not valid UTF-8") from error
        except OSError as error:
            raise AdapterFeedError("could not read restaurant menu JSON") from error
        finally:
            buffer.flush()

    def _load_payload(self) -> object:
        if isinstance(self.source, Mapping):
            return self.source
        if isinstance(self.source, (str, Path)):
            with Path(self.source).open("r", encoding="utf-8") as source:
                return json.load(source)
        return json.load(self.source)

    def _emit_item(
        self,
        item: Mapping[str, object],
        category_path: tuple[str, ...],
        buffer: DeadLetterBuffer,
    ) -> Iterator[RawPartnerItem]:
        parent_sku = safe_field_name(item.get("sku")) or safe_field_name(item.get("id"))
        parent_title = menu_text(item.get("title")) or menu_text(item.get("name"))
        variants_value = item.get("variants")
        if variants_value is None:
            variants: list[object] = []
        elif isinstance(variants_value, list):
            variants = variants_value
        else:
            buffer.add_error(
                sku=parent_sku,
                raw_payload=dict(item),
                error_code="menu_variants_type",
                error_message="item variants must be an array",
            )
            variants = []

        modifier_groups = item.get("modifiers", item.get("modifier_groups", []))
        flattened_modifiers = self._flatten_modifiers(modifier_groups, item, parent_sku, buffer)
        item_windows = self._flatten_windows(item.get("availability_windows"), "item")
        candidates: list[object | None] = variants if variants else [None]
        known_item_fields = {
            "sku",
            "id",
            "title",
            "name",
            "price",
            "quantity",
            "size",
            "gtin",
            "source_updated_at",
            "updated_at",
            "variants",
            "modifiers",
            "modifier_groups",
            "availability_windows",
            "availability",
            "items",
            "categories",
            "subcategories",
        }
        item_extras = {key: value for key, value in item.items() if key not in known_item_fields}

        for index, candidate in enumerate(candidates):
            if candidate is not None and not isinstance(candidate, Mapping):
                buffer.add_error(
                    sku=parent_sku,
                    raw_payload={"item": dict(item), "variant": candidate},
                    error_code="menu_variant_type",
                    error_message="variant entry must be an object",
                )
                continue
            variant = candidate if isinstance(candidate, Mapping) else {}
            variant_title = menu_text(variant.get("title")) or menu_text(variant.get("name"))
            title = parent_title
            if variant_title:
                title = f"{parent_title} — {variant_title}" if parent_title else variant_title
            sku: str | None
            variant_sku = safe_field_name(variant.get("sku"))
            variant_id = safe_field_name(variant.get("id"))
            if variant_sku:
                sku = variant_sku
            elif candidate is not None and parent_sku and variant_id:
                sku = f"{parent_sku}:{variant_id}"
            elif candidate is not None and parent_sku:
                sku = f"{parent_sku}:variant-{index + 1}"
            else:
                sku = variant_id or parent_sku
            variant_windows = self._flatten_windows(variant.get("availability_windows"), "variant")
            attributes = {
                **item_extras,
                **{
                    f"variant_{key}": value
                    for key, value in variant.items()
                    if key
                    not in {
                        "sku",
                        "id",
                        "title",
                        "name",
                        "price",
                        "quantity",
                        "size",
                        "gtin",
                        "source_updated_at",
                        "updated_at",
                        "availability_windows",
                    }
                },
                "category_path": " / ".join(category_path),
                "modifiers": flattened_modifiers,
                "availability": item.get("availability"),
                "variant_availability": variant.get("availability"),
                "availability_windows": item_windows + variant_windows,
            }
            raw_item = {
                "store": self.store,
                "sku": sku,
                "title": title,
                "price": self._with_parent_fallback(variant.get("price"), item.get("price")),
                "quantity_text": self._with_parent_fallback(
                    variant.get("quantity", variant.get("size")),
                    item.get("quantity", item.get("size")),
                ),
                "gtin": self._with_parent_fallback(variant.get("gtin"), item.get("gtin")),
                "source_updated_at": self._with_parent_fallback(
                    variant.get("source_updated_at", variant.get("updated_at")),
                    item.get("source_updated_at", item.get("updated_at")),
                ),
                "attributes": attributes,
            }
            try:
                _RequiredMenuPrice.model_validate({"price": raw_item.get("price")})
                yield RawPartnerItem.model_validate(raw_item)
            except ValidationError as error:
                source_payload: dict[str, object] = {"item": dict(item)}
                if candidate is not None:
                    source_payload["variant"] = dict(variant)
                buffer.add_validation_errors(
                    sku=safe_field_name(sku),
                    raw_payload=source_payload,
                    errors=error.errors(),
                )

    def _flatten_modifiers(
        self,
        value: object,
        item: Mapping[str, object],
        parent_sku: str | None,
        buffer: DeadLetterBuffer,
    ) -> list[dict[str, object]]:
        if value is None:
            return []
        if not isinstance(value, list):
            buffer.add_error(
                sku=parent_sku,
                raw_payload=dict(item),
                error_code="menu_modifiers_type",
                error_message="modifier groups must be an array",
            )
            return []
        flattened: list[dict[str, object]] = []
        for group_index, group in enumerate(value):
            if not isinstance(group, Mapping):
                buffer.add_error(
                    sku=parent_sku,
                    raw_payload={"modifier": group},
                    error_code="menu_modifier_type",
                    error_message="modifier group must be an object",
                )
                continue
            group_name = menu_text(group.get("name")) or f"Modifier {group_index + 1}"
            options = group.get("options", [])
            if not isinstance(options, list):
                buffer.add_error(
                    sku=parent_sku,
                    raw_payload=dict(group),
                    error_code="menu_modifier_options_type",
                    error_message="modifier options must be an array",
                )
                continue
            for option in options:
                if not isinstance(option, Mapping):
                    buffer.add_error(
                        sku=parent_sku,
                        raw_payload={"modifier_option": option},
                        error_code="menu_modifier_option_type",
                        error_message="modifier option must be an object",
                    )
                    continue
                flattened.append(
                    {
                        "group": group_name,
                        "name": menu_text(option.get("name")) or menu_text(option.get("title")),
                        "sku": safe_field_name(option.get("sku"))
                        or safe_field_name(option.get("id")),
                        "price": option.get("price"),
                    }
                )
        return flattened

    @staticmethod
    def _flatten_windows(value: object, scope: str) -> list[dict[str, object]]:
        if value is None:
            return []
        windows = value if isinstance(value, list) else [value]
        flattened: list[dict[str, object]] = []
        for window in windows:
            if isinstance(window, Mapping):
                flattened.append({"scope": scope, **dict(window)})
            else:
                flattened.append({"scope": scope, "value": window})
        return flattened

    @staticmethod
    def _with_parent_fallback(primary: object, fallback: object) -> object:
        return fallback if primary is None or primary == "" else primary
