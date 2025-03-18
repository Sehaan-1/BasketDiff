from decimal import Decimal

import pytest

from basketdiff.db.circuit_breaker import CircuitBreakerPolicy, FeedQualityMetrics


def test_quality_metrics_use_explicit_denominators_and_decimal_percentages() -> None:
    metrics = FeedQualityMetrics.from_counts(
        prior_sku_count=10,
        incoming_sku_count=6,
        vanished_sku_count=4,
        zero_price_count=1,
        comparable_price_count=5,
        price_spike_count=1,
    )
    assert metrics.vanished_pct == Decimal("40")
    assert metrics.zero_price_pct == Decimal("16.66666666666666666666666667")
    assert metrics.price_spike_pct == Decimal("20")


def test_policy_reports_every_threshold_met() -> None:
    metrics = FeedQualityMetrics.from_counts(
        prior_sku_count=10,
        incoming_sku_count=10,
        vanished_sku_count=2,
        zero_price_count=1,
        comparable_price_count=10,
        price_spike_count=1,
    )
    assert CircuitBreakerPolicy().quarantine_reasons(metrics) == (
        "vanished_skus",
        "zero_price_offers",
        "price_spikes_over_3x",
    )


def test_quality_report_round_trips_decimal_precision() -> None:
    metrics = FeedQualityMetrics.from_counts(
        prior_sku_count=500,
        incoming_sku_count=425,
        vanished_sku_count=75,
        zero_price_count=0,
        comparable_price_count=425,
        price_spike_count=0,
    )
    restored = FeedQualityMetrics.from_report(metrics.to_report())
    assert restored == metrics


def test_empty_denominators_are_zero_and_do_not_trip_default_policy() -> None:
    metrics = FeedQualityMetrics.from_counts(
        prior_sku_count=0,
        incoming_sku_count=0,
        vanished_sku_count=0,
        zero_price_count=0,
        comparable_price_count=0,
        price_spike_count=0,
    )
    assert metrics.percentages == (Decimal("0"), Decimal("0"), Decimal("0"))
    assert CircuitBreakerPolicy().quarantine_reasons(metrics) == ()


def test_thresholds_reject_out_of_range_values() -> None:
    with pytest.raises(ValueError, match="thresholds"):
        CircuitBreakerPolicy(vanished_pct=Decimal("101"))
    with pytest.raises(ValueError, match="non-negative integers"):
        FeedQualityMetrics.from_counts(
            prior_sku_count=-1,
            incoming_sku_count=0,
            vanished_sku_count=0,
            zero_price_count=0,
            comparable_price_count=0,
            price_spike_count=0,
        )
