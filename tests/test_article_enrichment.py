from datetime import datetime, timezone
from io import BytesIO
from zipfile import BadZipFile, ZipFile

import pytest

from src.pipeline import article_enrichment as enrichment


def gkg_archive(*items):
    spool = BytesIO()
    with ZipFile(spool, "w") as archive:
        rows = []
        for url, title in items:
            fields = [""] * 27
            fields[4] = url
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
        assert enrichment.read_matching_titles(archive, {url: slot}) == {url: ("Río & Sol", "spa", slot)}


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
