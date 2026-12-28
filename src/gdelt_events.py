"""Legacy import names for the Events client and parser."""

from src.connectors.gdelt.export_client import (
    CSV_URL_PATTERN,
    DEFAULT_TIMEOUT,
    LAST_UPDATE_URL,
    USER_AGENT,
    _get_export_zip_url,
    download_export_zip,
    fetch_export_rows,
    fetch_latest_events,
    get_latest_export_metadata,
    iter_export_rows,
    parse_export_metadata,
)
from src.connectors.gdelt.export_parser import (
    FIELD_INDEXES,
    FIELDS_TO_KEEP,
    iter_zip_csv_rows as _iter_zip_csv_rows,
    read_zip_csv_rows as _read_zip_csv_rows,
)


__all__ = [
    "CSV_URL_PATTERN",
    "DEFAULT_TIMEOUT",
    "FIELD_INDEXES",
    "FIELDS_TO_KEEP",
    "LAST_UPDATE_URL",
    "USER_AGENT",
    "_iter_zip_csv_rows",
    "_read_zip_csv_rows",
    "_get_export_zip_url",
    "download_export_zip",
    "fetch_export_rows",
    "fetch_latest_events",
    "get_latest_export_metadata",
    "iter_export_rows",
    "parse_export_metadata",
]
