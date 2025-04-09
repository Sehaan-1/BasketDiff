"""Paginated Open Food Facts adapter with bounded HTTP retries."""

from __future__ import annotations

import logging
import math
from collections.abc import Iterator
from uuid import UUID

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from tenacity import (
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
    wait_none,
)

from basketdiff.adapters.base import AdapterFeedError, DeadLetterSink
from basketdiff.adapters.dead_letters import DeadLetterBuffer
from basketdiff.adapters.validation import normalize_store_name, safe_field_name
from basketdiff.schemas import RawPartnerItem

logger = logging.getLogger(__name__)
_DEFAULT_URL = "https://world.openfoodfacts.org/api/v2/search"
_REQUEST_FIELDS = ",".join(
    (
        "code",
        "product_name",
        "product_name_en",
        "quantity",
        "brands",
        "categories_tags",
        "allergens_tags",
        "last_modified_t",
    )
)


class _RetryableStatus(RuntimeError):
    def __init__(self, status_code: int) -> None:
        super().__init__(f"retryable Open Food Facts response: HTTP {status_code}")
        self.status_code = status_code


class _InvalidJSONResponse(AdapterFeedError):
    def __init__(self, preview: str) -> None:
        super().__init__("Open Food Facts returned invalid JSON")
        self.preview = preview


class _OFFPage(BaseModel):
    model_config = ConfigDict(extra="allow")

    products: list[dict[str, object]]
    page_count: int = Field(ge=0)


class OpenFoodFactsAdapter:
    """Read products one page at a time and dead-letter invalid products independently."""

    def __init__(
        self,
        *,
        sync_run_id: UUID,
        dead_letter_sink: DeadLetterSink,
        store: str = "openfoodfacts",
        base_url: str = _DEFAULT_URL,
        page_size: int = 100,
        max_pages: int = 1000,
        max_attempts: int = 4,
        retry_max_wait_seconds: float = 5.0,
        timeout_seconds: float = 10.0,
        client: httpx.Client | None = None,
    ) -> None:
        normalized_store = normalize_store_name(store)
        if not 1 <= page_size <= 1000:
            raise ValueError("page_size must be between 1 and 1000")
        if not 1 <= max_pages <= 10_000 or not 1 <= max_attempts <= 10:
            raise ValueError("max_pages must be <= 10000 and max_attempts must be <= 10")
        if (
            not math.isfinite(retry_max_wait_seconds)
            or not 0 <= retry_max_wait_seconds <= 60
            or not math.isfinite(timeout_seconds)
            or not 0 < timeout_seconds <= 120
        ):
            raise ValueError("retry and request timeout values are invalid")
        self.sync_run_id = sync_run_id
        self.dead_letter_sink = dead_letter_sink
        self.store = normalized_store
        self.base_url = base_url
        self.page_size = page_size
        self.max_pages = max_pages
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(timeout_seconds, connect=min(5.0, timeout_seconds)),
            headers={"User-Agent": "BasketDiff/0.1 catalog adapter"},
        )
        self._retrying = Retrying(
            retry=retry_if_exception_type(
                (httpx.TimeoutException, httpx.NetworkError, _RetryableStatus)
            ),
            stop=stop_after_attempt(max_attempts),
            wait=(
                wait_none()
                if retry_max_wait_seconds == 0
                else wait_exponential_jitter(
                    initial=min(0.25, retry_max_wait_seconds),
                    max=retry_max_wait_seconds,
                    jitter=min(0.25, retry_max_wait_seconds),
                )
            ),
            reraise=True,
        )

    def __enter__(self) -> OpenFoodFactsAdapter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the HTTPX client only when this adapter created it."""
        if self._owns_client:
            self._client.close()

    def fetch_stream(self) -> Iterator[RawPartnerItem]:
        buffer = DeadLetterBuffer(
            self.dead_letter_sink,
            self.sync_run_id,
            self.store,
            max_buffered_bytes=256 * 1024,
        )
        try:
            declared_page_count = 1
            for page_number in range(1, self.max_pages + 1):
                try:
                    payload = self._request_page(page_number)
                except _InvalidJSONResponse as error:
                    buffer.add_error(
                        sku=None,
                        raw_payload={"response_preview": error.preview},
                        error_code="openfoodfacts_invalid_json",
                        error_message="Open Food Facts returned invalid JSON",
                    )
                    raise AdapterFeedError("Open Food Facts page was not valid JSON") from error
                try:
                    page = _OFFPage.model_validate(payload)
                except ValidationError as error:
                    raw_payload = payload if isinstance(payload, dict) else {"response": payload}
                    buffer.add_validation_errors(
                        sku=None,
                        raw_payload=raw_payload,
                        errors=error.errors(),
                    )
                    raise AdapterFeedError(
                        "Open Food Facts returned an invalid page envelope"
                    ) from error

                declared_page_count = max(declared_page_count, page.page_count)
                for product in page.products:
                    raw_item = self._map_product(product)
                    try:
                        item = RawPartnerItem.model_validate(raw_item)
                    except ValidationError as error:
                        buffer.add_validation_errors(
                            sku=safe_field_name(raw_item.get("sku")),
                            raw_payload=product,
                            errors=error.errors(),
                        )
                        continue
                    yield item

                if page_number >= declared_page_count:
                    return
            if declared_page_count > self.max_pages:
                raise AdapterFeedError(
                    "Open Food Facts page count "
                    f"{declared_page_count} exceeds limit {self.max_pages}"
                )
        finally:
            buffer.flush()

    def _request_page(self, page_number: int) -> dict[str, object]:
        return self._retrying(self._request_page_once, page_number)

    def _request_page_once(self, page_number: int) -> dict[str, object]:
        response = self._client.get(
            self.base_url,
            params={
                "page": page_number,
                "page_size": self.page_size,
                "fields": _REQUEST_FIELDS,
            },
        )
        if response.status_code == 429 or 500 <= response.status_code <= 599:
            logger.warning(
                "Retryable Open Food Facts response",
                extra={
                    "sync_run_id": str(self.sync_run_id),
                    "status_code": response.status_code,
                    "page": page_number,
                },
            )
            raise _RetryableStatus(response.status_code)
        response.raise_for_status()
        try:
            payload = response.json()
        except ValueError as error:
            raise _InvalidJSONResponse(response.text[:2000]) from error
        if not isinstance(payload, dict):
            return {"response": payload}  # Envelope validation will DLQ and stop safely.
        return payload

    def _map_product(self, product: dict[str, object]) -> dict[str, object]:
        code = product.get("code")
        sku = safe_field_name(code) or safe_field_name(product.get("_id"))
        title = safe_field_name(product.get("product_name")) or safe_field_name(
            product.get("product_name_en")
        )
        known_fields = {
            "code",
            "_id",
            "product_name",
            "product_name_en",
            "quantity",
            "last_modified_t",
            "brands",
            "categories_tags",
            "allergens_tags",
        }
        attributes = {key: value for key, value in product.items() if key not in known_fields}
        for partner_field in ("brands", "categories_tags", "allergens_tags"):
            if partner_field in product:
                attributes[partner_field] = product[partner_field]
        return {
            "store": self.store,
            "sku": sku,
            "title": title,
            "price": None,
            "quantity_text": product.get("quantity"),
            "gtin": safe_field_name(code),
            "source_updated_at": product.get("last_modified_t"),
            "attributes": attributes,
        }
