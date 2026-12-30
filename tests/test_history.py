from src.ingestion.history_queries import compare_periods, country_shares, reporting_anomaly


def period(count, completed=96, expected=96):
    return {"observed": count, "completed": completed, "expected": expected}


def test_comparisons_distinguish_zero_and_missing():
    zero_baseline = compare_periods(period(10), period(0))
    assert zero_baseline["absolute_change"] == 10
    assert zero_baseline["percent_change"] is None
    assert compare_periods(period(10), period(0, 0))["absolute_change"] is None
    assert compare_periods(period(100), period(19))["percent_change"] is None
    assert compare_periods(period(0), period(20))["percent_change"] == -100
    assert compare_periods(period(120), period(80))["percent_change"] == 50


def test_anomaly_uses_only_complete_comparable_observations():
    baseline = [period(count) for count in (40, 40, 40, 40, 40, 40, 40)]
    assert reporting_anomaly(period(80), baseline + [period(0, 0)])["status"] == "insufficient_history"
    assert reporting_anomaly(period(80, 95), baseline)["status"] == "incomplete_observation"
    result = reporting_anomaly(period(80), baseline + [period(4000)])
    assert (result["status"], result["baseline_samples"], result["expected"]) == ("elevated", 8, 40)
    assert result["robust_scale"] == 40**0.5


def test_anomaly_suppresses_sparse_and_small_changes():
    low = reporting_anomaly(period(120), [period(2)] * 12)
    assert low["status"] == "low_baseline_volume"
    assert low["score"] is None
    assert reporting_anomaly(period(29), [period(20)] * 8)["status"] == "within_threshold"
    assert reporting_anomaly(period(145), [period(100)] * 8)["status"] == "within_threshold"
    assert reporting_anomaly(period(100), [period(n) for n in range(20, 100, 10)])["score"] < 3.5


def test_shares_rank_exact_differences_and_keep_unknowns_in_totals():
    rows = [
        {"country_code": code, "previous": previous, "current": current}
        for code, previous, current in [("US", 20, 30), ("CA", 10, 30), ("", 70, 140)]
    ]
    result = country_shares(rows, None)
    assert (result["previous_total"], result["current_total"]) == (100, 200)
    assert [(r["country_code"], r["change_points"]) for r in result["rows"]] == [("CA", 5), ("US", -5)]
    assert country_shares(rows, "US")["rows"] == result["rows"][1:]


def test_shares_guard_both_totals_and_allow_new_and_disappearing_countries():
    new = {"country_code": "US", "current": 20, "previous": 0}
    old = {"country_code": "CA", "current": 0, "previous": 20}
    for row in (new, old):
        assert country_shares([row], None)["rows"] == []
        assert country_shares([row, {"country_code": "", "current": 19, "previous": 19}], None)["rows"] == []
    assert [r["change_points"] for r in country_shares([new, old], None)["rows"]] == [-100, 100]
    small = {"country_code": "FR", "current": 19, "previous": 0}
    assert country_shares([new, old, small], "FR")["rows"] == []
    tied = [dict(new, country_code=code) for code in ("US", "CA", "FR", "UK", "MX", "VM")]
    assert len(country_shares(tied + [dict(old, country_code="")], None)["rows"]) == 5


def test_shares_resolve_guinea_and_slovakia_codes():
    rows = [
        {"country_code": "GV", "previous": 20, "current": 40},
        {"country_code": "EK", "previous": 20, "current": 20},
        {"country_code": "LO", "previous": 30, "current": 20},
        {"country_code": "EZ", "previous": 30, "current": 20},
    ]
    result = country_shares(rows, None)
    names = {row["country_code"]: row["country_name"] for row in result["rows"]}
    assert names == {
        "GV": "Guinea",
        "EK": "Equatorial Guinea",
        "LO": "Slovakia",
        "EZ": "Czech Republic",
    }
