from datetime import datetime, timezone
from io import BytesIO
from zipfile import BadZipFile, ZipFile

import pytest

from src.pipeline import article_enrichment as enrichment


def gkg_archive(*items, themes="", tone=""):
    spool = BytesIO()
    with ZipFile(spool, "w") as archive:
        rows = []
        for url, title in items:
            fields = [""] * 27
            fields[4] = url
            fields[8] = themes
            fields[15] = tone
            fields[25] = "srclc:spa;"
            fields[26] = f"<PAGE_TITLE>{title}</PAGE_TITLE>" if title else ""
            rows.append("\t".join(fields))
        archive.writestr("20261125031500.gkg.csv", "\n".join(rows))
    spool.seek(0)
    return spool


def test_match_exact_url_and_decode_title_as_plain_text():
    url = "https://example.org/report?edition=2"
    other = "https://example.org/report?edition=3"
    slot = datetime(2026, 11, 25, tzinfo=timezone.utc)
    with gkg_archive((url, None), (other, "Different edition"), (url, "R&iacute;o &amp; Sol"), (url, "Other title")) as archive:
        assert enrichment.read_matching_titles(archive, {url: slot}) == {url: ("Río & Sol", "spa", slot, None, None)}


def test_gkg_document_context_uses_offsets_and_correct_columns():
    from src.domain.gkg_context import theme_labels

    slot = datetime(2026, 12, 1, tzinfo=timezone.utc)
    url = "https://example.org/report"
    with gkg_archive((url, "Headline"), themes="ELECTION,75;NOT_ELECTION,17;ELECTION,1;SCIENCE,123;",
                     tone="-2.25,1.25,3.5,4.75,21.3,4.8,165") as archive:
        row = enrichment.read_matching_titles(archive, {url: slot})[url]
    assert row.tone == -2.25
    assert theme_labels(row.themes) == ["Elections", "Science"]


@pytest.mark.parametrize("tone", ["NaN", "1e1000", "-101", "101", "bad", "3" * 257, ""])
def test_bad_optional_context_does_not_cost_a_headline(tone):
    url = "https://example.org/report"
    slot = datetime(2026, 12, 1, tzinfo=timezone.utc)
    with gkg_archive((url, "Good"), themes="ELECTION,abc", tone=tone + ",0,0,0,0,0,0") as archive:
        row = enrichment.read_matching_titles(archive, {url: slot})[url]
    assert row.title == "Good" and row.tone is None and row.themes is None


def test_gkg_context_distinguishes_missing_from_zero_and_caps_display():
    from src.domain.gkg_context import document_tone, theme_labels, theme_mask

    assert document_tone(b"0,1,1,2,5,6,100") == 0
    assert document_tone(b"2.5") is None
    assert theme_labels(theme_mask(b"OTHER,9;")) == []
    assert theme_labels(theme_mask(b"NATURAL_DISASTER_ICE,45;")) == []
    assert theme_labels(theme_mask(b"NATURAL_DISASTER_FLOOD,32;NATURAL_DISASTER_FLOODS,54;")) == ["Natural disasters"]
    assert theme_mask(b"ELECTION,1;" * 7000) is None
    assert theme_labels(theme_mask(b"SCIENCE,1;ELECTION,2;EDUCATION,3;LEGISLATION,4;ARMEDCONFLICT,5")) == [
        "Armed conflict", "Elections", "Legislation", "Science",
    ]


def test_reject_unreadable_and_oversized_gkg(monkeypatch):
    with gkg_archive() as archive, pytest.raises(BadZipFile, match="no readable"):
        enrichment.read_matching_titles(archive, {})
    monkeypatch.setattr(enrichment, "MAX_CSV_BYTES", 16)
    with gkg_archive(("https://example.org/report", "Title")) as archive, pytest.raises(BadZipFile, match="bounded"):
        enrichment.read_matching_titles(archive, {})


def test_headlines_keep_script_text_and_remove_direction_overrides():
    url = "https://example.org/story"
    slot = datetime(2026, 11, 25, tzinfo=timezone.utc)
    with gkg_archive((url, "&#x202E;خبر&#x200F; &lt;em&gt;update&lt;/em&gt;")) as archive:
        assert enrichment.read_matching_titles(archive, {url: slot})[url][0] == "خبر <em>update</em>"
