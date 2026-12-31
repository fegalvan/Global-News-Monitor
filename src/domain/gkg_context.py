"""Compact document metadata for the first matching titled row of each exact URL."""

import re


# Stable bit positions in article_metadata.gkg_theme_mask. Append only. The
# order is a display choice, not a ranking by frequency or classifier score.
THEMES = (
    (b"NATURAL_DISASTER", "Natural disasters"),
    (b"ARMEDCONFLICT", "Armed conflict"),
    (b"ELECTION", "Elections"),
    (b"WB_635_PUBLIC_HEALTH", "Public health"),
    (b"WB_698_TRADE", "Trade"),
    (b"WB_135_TRANSPORT", "Transport"),
    (b"WB_2670_JOBS", "Jobs"),
    (b"LEGISLATION", "Legislation"),
    (b"SCIENCE", "Science"),
    (b"EDUCATION", "Education"),
    (b"EPU_ECONOMY", "Economy"),
    (b"GENERAL_HEALTH", "Health"),
)
_BITS = {name: 1 << i for i, (name, _) in enumerate(THEMES)}
# Enhanced themes often name the hazard directly, without the parent tag.
# A prefix match would also admit ambiguous strings like NATURAL_DISASTER_ICE.
for hazard in (b"EARTHQUAKE", b"FLOOD", b"FLOODS", b"FLOODING", b"HURRICANE",
               b"TORNADO", b"WILDFIRE", b"WILDFIRES", b"DROUGHT", b"TSUNAMI"):
    _BITS[b"NATURAL_DISASTER_" + hazard] = _BITS[b"NATURAL_DISASTER"]
_THEME = re.compile(rb"(?:^|;)([A-Z0-9_]{1,64}),[0-9]{1,10}(?=;|$)")


def theme_mask(field: bytes) -> int | None:
    # Column 9 carries repeated name,offset pairs. Avoid materializing a
    # potentially large list, and never mistake a partial scan for no matches.
    if not field or len(field) > 65_536:
        return None
    mask = None
    for match in _THEME.finditer(field):
        mask = (mask or 0) | _BITS.get(match[1], 0)
    return mask


def theme_labels(mask: int | None) -> list[str] | None:
    if mask is None:
        return None
    return [label for i, (_, label) in enumerate(THEMES) if mask & (1 << i)][:4]


def document_tone(field: bytes) -> float | None:
    # Only the first component of column 16 measures document tone.
    if len(field) > 256 or field.count(b",") != 6:
        return None
    try:
        value = float(field.partition(b",")[0])
    except ValueError:
        return None
    return value if -100 <= value <= 100 else None
