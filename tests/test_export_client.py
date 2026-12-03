from io import BytesIO

import pytest
import requests

from src.connectors.gdelt.export_client import (
    LAST_UPDATE_URL,
    _get_export_zip_url,
    _is_retryable_exception,
    _normalize_export_url,
    download_bounded,
)


def _http_error(status_code: int) -> requests.exceptions.HTTPError:
    response = requests.Response()
    response.status_code = status_code
    response.url = "https://example.com"
    return requests.exceptions.HTTPError(response=response)


def test_retry_classifier_only_retries_transient_failures():
    assert _is_retryable_exception(requests.exceptions.ConnectTimeout()) is True
    assert _is_retryable_exception(requests.exceptions.ReadTimeout()) is True
    assert _is_retryable_exception(requests.exceptions.ConnectionError()) is True
    assert _is_retryable_exception(_http_error(429)) is True
    assert _is_retryable_exception(_http_error(503)) is True
    assert _is_retryable_exception(_http_error(404)) is False
    assert _is_retryable_exception(ValueError("bad payload")) is False


def test_export_metadata_fetch_does_not_fallback_to_http():
    called_urls = []

    class FakeSession:
        def get(self, url, **kwargs):
            called_urls.append(url)
            raise requests.exceptions.SSLError("ssl failure")

    with pytest.raises(requests.exceptions.SSLError):
        _get_export_zip_url.__wrapped__(FakeSession())

    assert called_urls == [LAST_UPDATE_URL]


def test_export_url_is_normalized_to_storage_googleapis():
    raw = "http://data.gdeltproject.org/gdeltv2/20260327000000.export.CSV.zip"
    normalized = _normalize_export_url(raw)

    assert normalized == "https://storage.googleapis.com/data.gdeltproject.org/gdeltv2/20260327000000.export.CSV.zip"


@pytest.mark.parametrize("url", [
    "https://example.com/gdeltv2/20260327000000.export.CSV.zip",
    "https://storage.googleapis.com/data.gdeltproject.org.evil/gdeltv2/20260327000000.export.CSV.zip",
    "https://data.gdeltproject.org/gdeltv2/20260327000000.export.CSV.zip?redirect=1",
])
def test_export_url_is_restricted_to_official_objects(url):
    with pytest.raises(ValueError, match="Unexpected GDELT"):
        _normalize_export_url(url)

def test_bounded_download_rejects_redirects_and_oversized_bodies(monkeypatch):
    class Response(requests.Response):
        def iter_content(self, chunk_size):
            yield b"12"
            yield b"345"

    session = requests.Session()
    response = Response()
    response._content_consumed = True

    def get(url, **kwargs):
        assert kwargs["stream"] and not kwargs["allow_redirects"]
        return response

    monkeypatch.setattr(session, "get", get)
    target = BytesIO()
    response.status_code = 302
    with pytest.raises(ValueError, match="Unexpected"):
        download_bounded(session, LAST_UPDATE_URL, target, 4)
    assert target.getvalue() == b""
    response.status_code = 200
    with pytest.raises(ValueError, match="size limit"):
        download_bounded(session, LAST_UPDATE_URL, target, 4)
    assert target.getvalue() == b"12"
