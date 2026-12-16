import pytest
from custody.config import Settings

def test_zone_prefix_partitioning():
    s = Settings()
    assert s.zone_prefix("raw", "trades", "2026-12-15") == \
        "raw/trades/business_date=2026-12-15/year=2026/month=12/day=15/"
    with pytest.raises(ValueError):
        s.zone_prefix("archive", "trades", "2026-12-15")
