"""Event geography uses FIPS. Actor affiliations use the separate CAMEO lookup."""

from src.domain.events.reference import load_lookup

UNKNOWN_COUNTRY_NAME = "Unknown"
MISSING_COUNTRY_VALUES = {"", "UNKNOWN", "NULL", "NONE", "N/A", "-", "--"}
COUNTRY_NAME_BY_CODE = load_lookup("fips.tsv")
ACTOR_COUNTRY_NAMES = {
    code: name for code, name in load_lookup("actors.tsv").items() if len(code) == 3
}
# Keep common display names used by the dashboard and Natural Earth, and
# correct upstream GDELT FIPS labels without rewriting historical rows.
COUNTRY_NAME_BY_CODE.update({
    "CF": "Republic of the Congo",
    "GV": "Guinea",
    "LO": "Slovakia",
    "VM": "Vietnam",
})


def resolve_country_name(code: str | None, stored_name: str | None = None) -> str:
    """Resolve display name from event FIPS code, falling back to stored label."""
    normalized = str(code).strip().upper() if code is not None else ""
    canonical = COUNTRY_NAME_BY_CODE.get(normalized)
    if canonical is not None:
        return canonical
    fallback = str(stored_name).strip() if stored_name is not None else ""
    return fallback or UNKNOWN_COUNTRY_NAME


def country_identity(value: str | None) -> tuple[str | None, str, str]:
    code = str(value).strip().upper() if value is not None else ""
    if code in MISSING_COUNTRY_VALUES:
        return None, UNKNOWN_COUNTRY_NAME, "missing"
    name = COUNTRY_NAME_BY_CODE.get(code)
    return (code, name, "mapped") if name else (None, UNKNOWN_COUNTRY_NAME, "unmapped")


def map_country_code(code: str | None) -> str:
    return country_identity(code)[1]


def map_actor_country_code(code: str | None) -> str:
    return ACTOR_COUNTRY_NAMES.get((code or "").strip().upper(), UNKNOWN_COUNTRY_NAME)
