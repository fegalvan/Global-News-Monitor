from datetime import datetime, timedelta, timezone

from src.api.dashboard import comparison_end


def test_history_excludes_unelapsed_time_but_preserves_earlier_boundaries():
    midnight = datetime(2026, 12, 31, tzinfo=timezone.utc)
    before = midnight - timedelta(microseconds=1)
    assert comparison_end(midnight, before) == midnight - timedelta(hours=1)
    assert comparison_end(midnight, midnight) == midnight
    assert comparison_end(before, midnight) == midnight - timedelta(hours=1)
    assert comparison_end(midnight + timedelta(days=30), midnight) == midnight
