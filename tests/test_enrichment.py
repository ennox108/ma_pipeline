"""Unit tests for pure enrichment helpers. No Dagster context needed."""

import pandas as pd
import pytest

from ma_pipeline.utils.enrichment import pct_vs_benchmark, tier_deal_size


@pytest.mark.parametrize(
    "value,expected",
    [
        (50.0, "Small"),
        (99.99, "Small"),
        (100.0, "Mid-Market"),
        (999.9, "Mid-Market"),
        (1_000.0, "Large"),
        (9_999.9, "Large"),
        (10_000.0, "Mega"),
        (50_000.0, "Mega"),
    ],
)
def test_tier_deal_size_bucket_boundaries(value, expected):
    result = tier_deal_size(pd.Series([value]))
    assert result.iloc[0] == expected


def test_tier_deal_size_passes_through_null():
    result = tier_deal_size(pd.Series([pd.NA], dtype="Float64"))
    assert pd.isna(result.iloc[0])


def test_pct_vs_benchmark_basic():
    actual = pd.Series([110.0, 80.0])
    benchmark = pd.Series([100.0, 100.0])
    result = pct_vs_benchmark(actual, benchmark)
    assert result.iloc[0] == pytest.approx(10.0)
    assert result.iloc[1] == pytest.approx(-20.0)


def test_pct_vs_benchmark_zero_benchmark_is_na():
    result = pct_vs_benchmark(pd.Series([50.0]), pd.Series([0.0]))
    assert pd.isna(result.iloc[0])


def test_pct_vs_benchmark_preserves_nan():
    result = pct_vs_benchmark(pd.Series([float("nan")]), pd.Series([10.0]))
    assert pd.isna(result.iloc[0])
