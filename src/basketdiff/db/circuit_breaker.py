"""Pure policy and report models for full-snapshot quality gating."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True, slots=True)
class FeedQualityMetrics:
    """Snapshot counts and percentages, all measured before live offer writes."""

    prior_sku_count: int
    incoming_sku_count: int
    vanished_sku_count: int
    zero_price_count: int
    comparable_price_count: int
    price_spike_count: int
    vanished_pct: Decimal
    zero_price_pct: Decimal
    price_spike_pct: Decimal

    def __post_init__(self) -> None:
        counts = (
            self.prior_sku_count,
            self.incoming_sku_count,
            self.vanished_sku_count,
            self.zero_price_count,
            self.comparable_price_count,
            self.price_spike_count,
        )
        if any(
            not isinstance(count, int) or isinstance(count, bool) or count < 0 for count in counts
        ):
            raise ValueError("quality metric counts must be non-negative integers")
        if (
            self.vanished_sku_count > self.prior_sku_count
            or self.zero_price_count > self.incoming_sku_count
            or self.price_spike_count > self.comparable_price_count
            or self.comparable_price_count > min(self.prior_sku_count, self.incoming_sku_count)
        ):
            raise ValueError("quality metric counts are inconsistent with their denominators")
        if any(
            not isinstance(value, Decimal)
            or not value.is_finite()
            or not Decimal("0") <= value <= Decimal("100")
            for value in self.percentages
        ):
            raise ValueError("quality metric percentages must be between 0 and 100")
        expected = (
            _percentage(self.vanished_sku_count, self.prior_sku_count),
            _percentage(self.zero_price_count, self.incoming_sku_count),
            _percentage(self.price_spike_count, self.comparable_price_count),
        )
        if self.percentages != expected:
            raise ValueError("quality metric percentages do not match their counts")

    @property
    def percentages(self) -> tuple[Decimal, Decimal, Decimal]:
        return self.vanished_pct, self.zero_price_pct, self.price_spike_pct

    def to_report(self) -> dict[str, int | str]:
        """Serialize percentages as strings to preserve Decimal precision in JSONB."""
        return {
            "prior_sku_count": self.prior_sku_count,
            "incoming_sku_count": self.incoming_sku_count,
            "vanished_sku_count": self.vanished_sku_count,
            "zero_price_count": self.zero_price_count,
            "comparable_price_count": self.comparable_price_count,
            "price_spike_count": self.price_spike_count,
            "vanished_pct": str(self.vanished_pct),
            "zero_price_pct": str(self.zero_price_pct),
            "price_spike_pct": str(self.price_spike_pct),
        }

    @classmethod
    def from_report(cls, report: object) -> FeedQualityMetrics:
        """Rehydrate a report read from JSONB, rejecting malformed stored state."""
        if not isinstance(report, dict):
            raise ValueError("quality metrics report must be a JSON object")
        try:
            return cls(
                prior_sku_count=report["prior_sku_count"],
                incoming_sku_count=report["incoming_sku_count"],
                vanished_sku_count=report["vanished_sku_count"],
                zero_price_count=report["zero_price_count"],
                comparable_price_count=report["comparable_price_count"],
                price_spike_count=report["price_spike_count"],
                vanished_pct=Decimal(str(report["vanished_pct"])),
                zero_price_pct=Decimal(str(report["zero_price_pct"])),
                price_spike_pct=Decimal(str(report["price_spike_pct"])),
            )
        except (InvalidOperation, KeyError, TypeError, ValueError) as error:
            raise ValueError("quality metrics report is invalid") from error

    @classmethod
    def from_counts(
        cls,
        *,
        prior_sku_count: int,
        incoming_sku_count: int,
        vanished_sku_count: int,
        zero_price_count: int,
        comparable_price_count: int,
        price_spike_count: int,
    ) -> FeedQualityMetrics:
        """Build exact percentages, returning zero when a metric denominator is empty."""
        return cls(
            prior_sku_count=prior_sku_count,
            incoming_sku_count=incoming_sku_count,
            vanished_sku_count=vanished_sku_count,
            zero_price_count=zero_price_count,
            comparable_price_count=comparable_price_count,
            price_spike_count=price_spike_count,
            vanished_pct=_percentage(vanished_sku_count, prior_sku_count),
            zero_price_pct=_percentage(zero_price_count, incoming_sku_count),
            price_spike_pct=_percentage(price_spike_count, comparable_price_count),
        )


def _percentage(numerator: int, denominator: int) -> Decimal:
    if denominator == 0:
        return Decimal("0")
    return Decimal(numerator) * Decimal("100") / Decimal(denominator)


@dataclass(frozen=True, slots=True)
class CircuitBreakerPolicy:
    """Percentage limits; meeting any one limit quarantines the incoming snapshot."""

    vanished_pct: Decimal = Decimal("20")
    zero_price_pct: Decimal = Decimal("5")
    price_spike_pct: Decimal = Decimal("1")

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, Decimal)
            or not value.is_finite()
            or not Decimal("0") <= value <= Decimal("100")
            for value in self.thresholds
        ):
            raise ValueError("circuit breaker thresholds must be Decimal values from 0 to 100")

    @property
    def thresholds(self) -> tuple[Decimal, Decimal, Decimal]:
        return self.vanished_pct, self.zero_price_pct, self.price_spike_pct

    def quarantine_reasons(self, metrics: FeedQualityMetrics) -> tuple[str, ...]:
        """Return stable reason codes for every threshold met by this report."""
        reasons: list[str] = []
        if metrics.vanished_pct >= self.vanished_pct:
            reasons.append("vanished_skus")
        if metrics.zero_price_pct >= self.zero_price_pct:
            reasons.append("zero_price_offers")
        if metrics.price_spike_pct >= self.price_spike_pct:
            reasons.append("price_spikes_over_3x")
        return tuple(reasons)
