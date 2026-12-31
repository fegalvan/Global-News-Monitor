from src.ingestion.shared_reporting import SAMPLE, summarize


def row(country, path="1", host="news.org"):
    return dict(country_code=country, host=host, url=f"https://{host}/{path}", event_time_utc=path)


def test_undirected_evidence_uses_distinct_urls_and_filters_after_grouping():
    rows = [row("US"), row("CH"), row("US"), row("US", "2"), row("CH", "2"),
            row("JA", "3"), row("CA", "3"), row(None), row("ZZ")]
    result = summarize(rows, "CH")
    assert len(result["pairs"]) == 1
    pair = result["pairs"][0]
    assert pair["codes"] == ("CH", "US")
    assert pair["urls"] == 2 and pair["hosts"] == 1
    assert len(pair["examples"]) == 2
    assert summarize(rows, None)["pairs"][1]["codes"] == ("CA", "JA")


def test_caps_and_unknowns():
    broad = [row(c) for c in ("CH", "US", "CA", "JA", "FR", "IN", "BR")]
    result = summarize(broad, None)
    assert result["broad_urls"] == 1 and not result["pairs"]
    capped = summarize([row("CH")] * SAMPLE + [row("US")], None)
    assert capped["truncated"] and not capped["pairs"]
    assert summarize([], None)["since"] is None
