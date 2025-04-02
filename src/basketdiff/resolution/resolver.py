"""PostgreSQL-backed exact-GTIN and fuzzy entity resolution."""

import logging
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, cast

from psycopg import Connection
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict

from basketdiff.resolution.models import CandidateScore, ResolutionDecision, ResolutionResult
from basketdiff.resolution.scoring import extract_brand, score_candidate
from basketdiff.schemas import CanonicalProduct, NormalizedQuantity, RawPartnerItem, Unit
from basketdiff.units import QuantityParseError, normalize_quantity

logger = logging.getLogger(__name__)
AUTO_LINK_THRESHOLD = 0.85
REVIEW_THRESHOLD = 0.60
AMBIGUITY_MARGIN = 0.05


class _OverrideRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    store: str
    sku: str
    product_id: str
    reason: str = ""


@dataclass(frozen=True, slots=True)
class _CandidateRow:
    product_id: str
    name: str
    brand: str | None
    gtin: str | None
    base_quantity: Decimal | None
    base_unit: Unit | None
    trigram_similarity: float | None = None


class EntityResolver:
    """Resolve raw source SKUs with durable manual overrides and bounded fuzzy candidates.

    When ``staging_run_id`` is set, CREATE_NEW decisions stage their product for that sync
    run instead of writing ``canonical_products`` directly, and candidate lookup also sees
    products staged earlier in the same run. The staged products become canonical only
    when the run's snapshot is applied or approved, so failed or unapproved feeds cannot
    influence entity resolution.
    """

    def __init__(
        self,
        connection: Connection[tuple[Any, ...]],
        candidate_limit: int = 50,
        *,
        staging_run_id: uuid.UUID | None = None,
    ) -> None:
        if (
            isinstance(candidate_limit, bool)
            or not isinstance(candidate_limit, int)
            or not 1 <= candidate_limit <= 1000
        ):
            raise ValueError("candidate_limit must be an integer between 1 and 1000")
        if staging_run_id is not None and not isinstance(staging_run_id, uuid.UUID):
            raise ValueError("staging_run_id must be a UUID or None")
        self._connection = connection
        self._candidate_limit = candidate_limit
        self._staging_run_id = staging_run_id

    def resolve(self, item: RawPartnerItem) -> ResolutionResult:
        """Resolve one source item; exact overrides/GTINs precede fuzzy decisions."""
        self._require_idle_connection()
        return self._resolve(item)

    def resolve_in_transaction(self, item: RawPartnerItem) -> ResolutionResult:
        """Resolve an item as part of a caller-owned transaction."""
        if self._connection.info.transaction_status is not TransactionStatus.INTRANS:
            raise RuntimeError("entity resolution requires an active caller transaction")
        return self._resolve(item)

    def _resolve(self, item: RawPartnerItem) -> ResolutionResult:
        quantity, invalid_quantity = self._parse_quantity(item)
        brand = extract_brand(item)
        with self._connection.transaction():
            lock_keys = [self._source_lock_key(item.store, item.sku)]
            if item.gtin is not None:
                lock_keys.append(f"gtin:{item.gtin}")
            self._acquire_locks(lock_keys)

            override = self._find_override(item.store, item.sku)
            if override is not None:
                result = self._exact_result("OVERRIDE", override, "manual SKU override")
                self._log_result(item, result)
                return result

            if item.gtin is not None:
                exact_gtin = self._find_by_gtin(item.gtin)
                if exact_gtin is not None:
                    result = self._exact_result(
                        "EXACT_GTIN", exact_gtin, "validated GTIN matched exactly"
                    )
                    self._log_result(item, result)
                    return result

            if invalid_quantity:
                result = ResolutionResult(
                    decision="REVIEW",
                    product_id=None,
                    confidence=0.0,
                    reason="quantity text could not be safely normalized",
                )
                self._log_result(item, result)
                return result

            rows = self._find_fuzzy_candidates(item, brand, quantity)
            scored = self._score_rows(item, rows)
            ranked = tuple(candidate for candidate, _ in scored[:5])
            if not scored or scored[0][0].confidence < REVIEW_THRESHOLD:
                product_id = self._create_canonical(item, brand, quantity)
                result = ResolutionResult(
                    decision="CREATE_NEW",
                    product_id=product_id,
                    confidence=scored[0][0].confidence if scored else 0.0,
                    candidates=ranked,
                    reason="no candidate met the review threshold",
                )
                self._log_result(item, result)
                return result

            best = scored[0][0]
            second = scored[1][0] if len(scored) > 1 else None
            is_ambiguous = (
                second is not None and best.confidence - second.confidence < AMBIGUITY_MARGIN
            )
            if best.confidence >= AUTO_LINK_THRESHOLD and not is_ambiguous:
                result = ResolutionResult(
                    decision="AUTO_LINK",
                    product_id=best.product_id,
                    confidence=best.confidence,
                    candidates=ranked,
                    reason="top candidate clears the auto-link threshold",
                )
            else:
                reason = (
                    "top candidates are too close to distinguish"
                    if is_ambiguous
                    else "top candidate is in the review band"
                )
                result = ResolutionResult(
                    decision="REVIEW",
                    product_id=None,
                    confidence=best.confidence,
                    candidates=ranked,
                    reason=reason,
                )
            self._log_result(item, result)
            return result

    def set_override(self, store: str, sku: str, product_id: str, reason: str = "") -> None:
        """Create/update the manual decision that future resolutions must honor first."""
        self._require_idle_connection()
        request = _OverrideRequest.model_validate(
            {"store": store, "sku": sku, "product_id": product_id, "reason": reason}
        )
        if not request.store or not request.sku or not request.product_id:
            raise ValueError("store, sku, and product_id must not be empty")
        with self._connection.transaction():
            self._acquire_locks([self._source_lock_key(request.store, request.sku)])
            self._connection.execute(
                """
                INSERT INTO sku_match_overrides (store, sku, product_id, reason)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (store, sku) DO UPDATE
                SET product_id = EXCLUDED.product_id,
                    reason = EXCLUDED.reason,
                    updated_at = clock_timestamp()
                """,
                (request.store, request.sku, request.product_id, request.reason),
            )
        logger.info(
            "Updated source SKU match override",
            extra={"store": request.store, "sku": request.sku, "product_id": request.product_id},
        )

    def _require_idle_connection(self) -> None:
        if self._connection.info.transaction_status is not TransactionStatus.IDLE:
            raise RuntimeError("entity resolution requires an idle connection")

    @staticmethod
    def _source_lock_key(store: str, sku: str) -> str:
        return f"{len(store)}:{store}{sku}"

    def _acquire_locks(self, keys: list[str]) -> None:
        for key in sorted(set(keys)):
            self._connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (key,),
            )

    def _find_override(self, store: str, sku: str) -> _CandidateRow | None:
        row = self._connection.execute(
            """
            SELECT p.product_id, p.name, p.brand, p.gtin, p.base_qty, p.base_unit
            FROM sku_match_overrides AS override
            JOIN canonical_products AS p ON p.product_id = override.product_id
            WHERE override.store = %s AND override.sku = %s
            """,
            (store, sku),
        ).fetchone()
        return self._candidate_row(row) if row is not None else None

    def _find_by_gtin(self, gtin: str) -> _CandidateRow | None:
        row = self._connection.execute(
            """
            SELECT product_id, name, brand, gtin, base_qty, base_unit
            FROM canonical_products
            WHERE gtin = %s
            """,
            (gtin,),
        ).fetchone()
        if row is not None:
            return self._candidate_row(row)
        if self._staging_run_id is None:
            return None
        row = self._connection.execute(
            """
            SELECT product_id, name, brand, gtin, base_qty, base_unit
            FROM canonical_product_staging
            WHERE sync_run_id = %s AND gtin = %s
            """,
            (self._staging_run_id, gtin),
        ).fetchone()
        return self._candidate_row(row) if row is not None else None

    def _find_fuzzy_candidates(
        self,
        item: RawPartnerItem,
        brand: str | None,
        quantity: NormalizedQuantity | None,
    ) -> list[_CandidateRow]:
        rows = self._connection.execute(
            """
            WITH source AS (
                SELECT lower(%s::text) AS title,
                       lower(%s::text) AS brand,
                       %s::text AS base_unit
            ),
            products AS (
                SELECT product_id, name, brand, gtin, base_qty, base_unit
                FROM canonical_products
                UNION ALL
                SELECT product_id, name, brand, gtin, base_qty, base_unit
                FROM canonical_product_staging
                WHERE sync_run_id = %s
            )
            SELECT p.product_id, p.name, p.brand, p.gtin, p.base_qty, p.base_unit,
                   public.similarity(lower(p.name), source.title)::float8 AS trigram_similarity
            FROM products AS p
            CROSS JOIN source
            WHERE (
                lower(p.name) OPERATOR(public.%%) source.title
                OR (source.brand IS NOT NULL
                    AND lower(COALESCE(p.brand, '')) OPERATOR(public.%%) source.brand)
            )
            AND (source.base_unit IS NULL OR p.base_unit = source.base_unit)
            ORDER BY trigram_similarity DESC, p.product_id
            LIMIT %s
            """,
            (
                item.title,
                brand,
                quantity.unit if quantity is not None else None,
                self._staging_run_id,
                self._candidate_limit,
            ),
        ).fetchall()
        return [self._candidate_row(row) for row in rows]

    @staticmethod
    def _candidate_row(row: tuple[Any, ...]) -> _CandidateRow:
        return _CandidateRow(
            product_id=row[0],
            name=row[1],
            brand=row[2],
            gtin=row[3],
            base_quantity=row[4],
            base_unit=cast(Unit | None, row[5]),
            trigram_similarity=float(row[6]) if len(row) > 6 and row[6] is not None else None,
        )

    def _score_rows(
        self, item: RawPartnerItem, rows: list[_CandidateRow]
    ) -> list[tuple[CandidateScore, _CandidateRow]]:
        scored: list[tuple[CandidateScore, _CandidateRow]] = []
        for row in rows:
            quantity = None
            if row.base_quantity is not None and row.base_unit is not None:
                quantity = NormalizedQuantity(
                    amount=row.base_quantity,
                    unit=row.base_unit,
                    pack_count=1,
                )
            product = CanonicalProduct(
                product_id=row.product_id,
                name=row.name,
                brand=row.brand,
                gtin=row.gtin,
                quantity=quantity,
            )
            score = score_candidate(
                item,
                product,
                trigram_similarity=row.trigram_similarity,
            )
            if score is not None:
                scored.append((score, row))
        return sorted(
            scored,
            key=lambda pair: (
                -pair[0].confidence,
                -(pair[0].trigram_similarity or 0.0),
                pair[0].product_id,
            ),
        )

    def _exact_result(
        self, decision: ResolutionDecision, product: _CandidateRow, reason: str
    ) -> ResolutionResult:
        candidate = CandidateScore(
            product_id=product.product_id,
            product_name=product.name,
            confidence=1.0,
            trigram_similarity=product.trigram_similarity,
        )
        return ResolutionResult(
            decision=decision,
            product_id=product.product_id,
            confidence=1.0,
            candidates=(candidate,),
            reason=reason,
        )

    def _create_canonical(
        self,
        item: RawPartnerItem,
        brand: str | None,
        quantity: NormalizedQuantity | None,
    ) -> str:
        attributes = item.attributes
        product_id = str(uuid.uuid4())
        category = self._attribute_text(attributes.get("category"))
        if category is None:
            category = self._attribute_text(attributes.get("categories"))
        allergen_value = attributes.get("allergens", attributes.get("allergens_tags"))
        dietary_value = attributes.get("dietary_tags", attributes.get("labels_tags"))
        canonical = CanonicalProduct(
            product_id=product_id,
            name=item.title,
            brand=brand,
            category=category,
            allergens=self._attribute_set(allergen_value),
            dietary_tags=self._attribute_set(dietary_value),
            allergens_complete=self._tag_data_is_complete(allergen_value),
            dietary_tags_complete=self._tag_data_is_complete(dietary_value),
            gtin=item.gtin,
            quantity=quantity,
        )
        values = (
            canonical.product_id,
            canonical.name,
            canonical.brand,
            canonical.category,
            Jsonb(sorted(canonical.allergens)),
            Jsonb(sorted(canonical.dietary_tags)),
            canonical.allergens_complete,
            canonical.dietary_tags_complete,
            canonical.gtin,
            canonical.quantity.amount if canonical.quantity is not None else None,
            canonical.quantity.unit if canonical.quantity is not None else None,
        )
        if self._staging_run_id is not None:
            self._connection.execute(
                """
                INSERT INTO canonical_product_staging (
                    sync_run_id, product_id, name, brand, category, allergens, dietary_tags,
                    allergens_complete, dietary_tags_complete, gtin, base_qty, base_unit
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (self._staging_run_id, *values),
            )
        else:
            self._connection.execute(
                """
                INSERT INTO canonical_products (
                    product_id, name, brand, category, allergens, dietary_tags,
                    allergens_complete, dietary_tags_complete, gtin, base_qty, base_unit
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                values,
            )
        return canonical.product_id

    @staticmethod
    def _attribute_text(value: object) -> str | None:
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(value, list):
            values = [entry.strip() for entry in value if isinstance(entry, str) and entry.strip()]
            return ", ".join(values) if values else None
        return None

    @staticmethod
    def _tag_data_is_complete(value: object) -> bool:
        if isinstance(value, list):
            return all(isinstance(entry, str) and bool(entry.strip()) for entry in value)
        return isinstance(value, str) and bool(value.strip())

    @staticmethod
    def _attribute_set(value: object) -> frozenset[str]:
        if isinstance(value, str):
            values = value.split(",")
        elif isinstance(value, list):
            values = value
        else:
            return frozenset()
        return frozenset(
            entry.strip() for entry in values if isinstance(entry, str) and entry.strip()
        )

    @staticmethod
    def _parse_quantity(item: RawPartnerItem) -> tuple[NormalizedQuantity | None, bool]:
        if item.quantity_text is None or not item.quantity_text.strip():
            return None, False
        try:
            return normalize_quantity(item.quantity_text), False
        except QuantityParseError:
            return None, True

    @staticmethod
    def _log_result(item: RawPartnerItem, result: ResolutionResult) -> None:
        logger.info(
            "Resolved source SKU",
            extra={
                "store": item.store,
                "sku": item.sku,
                "decision": result.decision,
                "product_id": result.product_id,
                "confidence": result.confidence,
            },
        )
