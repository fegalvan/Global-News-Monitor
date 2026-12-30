from src.utils.country_mapping import (
    COUNTRY_NAME_BY_CODE,
    country_identity,
    map_actor_country_code,
    map_country_code,
    resolve_country_name,
)


def test_map_country_code_maps_gdelt_compatible_codes():
    assert map_country_code("US") == "United States"
    assert map_actor_country_code("usa") == "United States"
    assert map_country_code("usa") == "Unknown"
    assert map_country_code("NI") == "Nigeria"


def test_map_country_code_returns_unknown_for_missing_or_invalid():
    assert map_country_code(None) == "Unknown"
    assert map_country_code("") == "Unknown"
    assert map_country_code("ZZZ") == "Unknown"


def test_fips_collisions_are_never_interpreted_as_iso_codes():
    assert map_country_code("GB") == "Gabon"
    assert map_country_code("UK") == "United Kingdom"
    assert map_country_code("ZA") == "Zambia"
    assert map_country_code("SF") == "South Africa"
    assert map_country_code("NZ") == "New Zealand"
    assert country_identity(" QX ") == (None, "Unknown", "unmapped")
    assert country_identity(None) == (None, "Unknown", "missing")


def test_guinea_and_slovakia_fips_labels_are_distinct():
    assert country_identity("GV") == ("GV", "Guinea", "mapped")
    assert country_identity("EK") == ("EK", "Equatorial Guinea", "mapped")
    assert country_identity("LO") == ("LO", "Slovakia", "mapped")
    assert country_identity("EZ") == ("EZ", "Czech Republic", "mapped")
    assert COUNTRY_NAME_BY_CODE["GV"] == "Guinea"
    assert COUNTRY_NAME_BY_CODE["EK"] == "Equatorial Guinea"
    assert COUNTRY_NAME_BY_CODE["LO"] == "Slovakia"
    assert COUNTRY_NAME_BY_CODE["EZ"] == "Czech Republic"
    assert map_actor_country_code("GIN") == "Guinea"
    assert map_actor_country_code("GNQ") == "Equatorial Guinea"
    assert map_actor_country_code("SVK") == "Slovakia"
    assert map_actor_country_code("CZE") == "Czech Republic"


def test_resolve_country_name_prefers_canonical_code_over_stale_label():
    assert resolve_country_name("GV", "Equatorial Guinea") == "Guinea"
    assert resolve_country_name(" gv ", "Guinea") == "Guinea"
    assert resolve_country_name("GV", "Unknown") == "Guinea"
    assert resolve_country_name("EK", "Equatorial Guinea") == "Equatorial Guinea"
    assert resolve_country_name("LO", "Czechoslovakia") == "Slovakia"
    assert resolve_country_name("LO", "Slovakia") == "Slovakia"
    assert resolve_country_name("EZ", "Czech Republic") == "Czech Republic"
    assert resolve_country_name("USA", "United States") == "United States"
    assert resolve_country_name(None, "Unknown") == "Unknown"
    assert resolve_country_name("", "") == "Unknown"
