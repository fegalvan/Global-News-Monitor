from datetime import datetime, timedelta, timezone

from src.ingestion import history_queries as history


END = datetime(2026, 1, 1, 2, tzinfo=timezone.utc)


def windows(monkeypatch, *, gaps=(), edits=None, boundary=None, category="politics"):
    def fetch(connection, ranges, country, selected):
        assert (country, selected) == ("CH", category)
        assert len(ranges) == 28
        rows = []
        for i, (start, end) in enumerate(ranges):
            assert end - start == timedelta(hours=3)
            anchor = END - timedelta(days=(0, 1, *range(7, 85, 7))[i // 2])
            assert end == anchor - timedelta(hours=(i % 2) * 3)
            n = (edits or {}).get(i, 40)
            rows.append(dict(start=start, end=end, expected=12, completed=11 if i in gaps else 12,
                             observed=n, retained=n if i < 4 else 0))
        return rows

    monkeypatch.setattr(history, "fetch_periods", fetch)
    return history.short_windows(None, END, "CH", category, boundary)


def test_midnight_and_year_rollover_with_separate_day_and_week_comparisons(monkeypatch):
    three, six = windows(monkeypatch, edits={0: 80, 1: 0, 2: 100, 3: 20, 4: 4000})
    assert three["hours"] == 3 and six["hours"] == 6
    assert three["comparison"]["percent_change"] == -20
    assert three["anomaly"]["status"] == "elevated"
    assert three["anomaly"]["expected"] == 40
    assert three["anomaly"]["baseline_samples"] == 12
    assert six["anomaly"]["status"] == "within_threshold"
    assert six["anomaly"]["expected"] == 80
    assert six["comparison"]["absolute_change"] == -40
    current = six["comparison"]["current"]
    assert current["retained"] == current["observed"] == 80
    assert current["start"] == END - timedelta(hours=6)
    assert current["end"] == END
    assert six["comparison"]["previous"]["start"] == END - timedelta(hours=30)


def test_gap_in_earlier_block_only_suppresses_six_hours(monkeypatch):
    three, six = windows(monkeypatch, gaps=(1,), edits={0: 0, 2: 19})
    assert three["comparison"]["absolute_change"] == -19
    assert three["comparison"]["percent_change"] is None
    assert three["anomaly"]["observed"] == 0
    assert six["comparison"]["current"]["completed"] == 23
    assert six["comparison"]["absolute_change"] is None
    assert six["anomaly"]["status"] == "incomplete_observation"
    assert six["anomaly"]["observed"] is None


def test_missing_day_does_not_suppress_complete_weekly_comparison(monkeypatch):
    three, six = windows(monkeypatch, gaps=(2, 5, 7, 9, 11, 13))
    assert three["comparison"]["absolute_change"] is None
    assert three["anomaly"]["baseline_samples"] == 12
    assert three["anomaly"]["status"] == "within_threshold"
    assert six["anomaly"]["baseline_samples"] == 7
    assert six["anomaly"]["status"] == "insufficient_history"


def test_category_revision_filters_each_period_independently(monkeypatch):
    boundary = END - timedelta(weeks=8, hours=3)
    three, six = windows(monkeypatch, boundary=boundary)
    assert three["anomaly"]["baseline_samples"] == 8
    assert six["anomaly"]["baseline_samples"] == 7
    boundary = END - timedelta(hours=4)
    three, six = windows(monkeypatch, boundary=boundary)
    assert three["comparison"]["category_rules_changed"]
    assert three["comparison"]["absolute_change"] is None
    assert three["anomaly"]["status"] == "insufficient_history"
    assert six["anomaly"]["status"] == "category_rules_changed"
    assert six["anomaly"]["observed"] is None
    for row in windows(monkeypatch, boundary=boundary, category=None):
        assert row["comparison"]["absolute_change"] == 0
        assert row["anomaly"]["baseline_samples"] == 12
