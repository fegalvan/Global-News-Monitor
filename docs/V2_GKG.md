# What an article adds to the map

Two GDELT datasets answer two different questions, and this project reads both every 15 minutes:

> **GDELT Events tells us *what happened and where*, while GKG (Global Knowledge Graph) tells us *what the news is talking about and how it's being reported*.**

Events coding supplies a record's actors, action, location and source link. GKG reads the article itself and describes the document: its title, the topics it touches, and the emotional balance of its writing. Through `v1.5.3` this project kept only the title and language out of GKG. The `v2.0.0` candidate adds two more of those document fields, chosen because the worker already unpacks the archive. Both answers are automated, and neither verifies an event.

One URL can appear in several GDELT Events records. For example, if two links produce three records and one more link produces a fourth, the reader sees four linked records, three URLs and 1.33 linked records per URL. The number of hostnames depends on where those links came from. Different sites can repeat the same wire story.

The [coverage query](../src/ingestion/coverage_queries.py) counts exact trimmed URLs from the newest 20,000 matching records. It excludes unusable links from both sides of the ratio. An empty denominator gives `null`. Hostnames are lowercased and include subdomains. The host count includes the long tail beyond the top eight in the source table. Both measures describe the inspected sample before headline search, domain selection, sorting or pagination.

## Two fields the worker already downloads

The title worker opens an English GKG archive for each eligible slot. The archives this pipeline reads carry the GKG 2.0 column layout; GDELT's [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf) is the reference that documents the enhanced themes and document tone fields. On a matching article, the [worker](../src/pipeline/article_enrichment.py) reads two more columns from the same row as the first usable title.

- **Document tone** uses the first component of column 16 (zero-based index 15). It measures the balance of positive and negative vocabulary across the document on a scale from −100 to +100. Zero may mean both kinds of language appeared. The value says little about the severity of a particular coded event.
- **Themes** come from column 9 (zero-based index 8). Each name comes with a character offset. Repeated mentions count once. The [mapping](../src/domain/gkg_context.py) keeps 12 topic flags in a two-byte integer. The API shows up to four in a fixed order. Their order carries no confidence or frequency information.

Matching only the parent tag `NATURAL_DISASTER` produced zero displayed hazard labels on the local sample. Inspecting the enhanced field showed specific tags like `NATURAL_DISASTER_FLOOD`. Accepting every tag with that prefix would also include `NATURAL_DISASTER_ICE`, which can be ambiguous. The revised mapping admits ten specific variants alongside the parent. Even a matching tag is only a clue to look at the article. A mention of a past flood is possible.

An oversized theme field (over 65,536 bytes), a missing field or a field with no readable pairs gives `null`. A valid list with no selected themes gives `[]`. A tone field above 256 bytes, the wrong component count or an invalid first score gives `null`. None of these removes an otherwise usable title. The existing bounds of 16 MiB compressed, 160 MiB uncompressed and 1 MiB per row remain in force.

## Local replay on December 31, 2026

I used the 14 paired Events and English GKG archives in the [earlier feed sample](V1.3_FEED_RESEARCH.md) from November 25 through December 3. Each pair supplied its own set of distinct trimmed source URLs. A URL seen in two slots counts twice in this check. The live worker also considers neighboring exports, so these numbers describe a stricter same-slot replay.

| Check | URL and slot pairs |
| --- | ---: |
| Distinct within each Events export | 3,005 |
| Same-slot title match | 2,995 |
| Usable document tone | 2,995 |
| Readable enhanced themes | 2,951 |
| At least one selected theme | 2,323 |
| More than four selected themes | 152 |
| Natural disasters shown after mapping specific variants | 107 |

The GKG archives totaled 61,672,809 compressed bytes. The new fields require no extra download. In three local passes, the 14 archives took 1.55, 1.33 and 1.57 seconds to parse with the two extractors replaced by no-ops, versus 1.64, 1.46 and 1.64 seconds with extraction enabled. The order alternated by file and pass. These are Windows wall times, including decompression and title matching. They exclude networking and database writes. They measure how often fields were available, not the accuracy of GDELT's classification.

For a limited replay with the original files, run the following from the repository root in the Python environment. It reads local archives only.

```python
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile
from src.domain.gkg_context import theme_labels
from src.pipeline.article_enrichment import read_matching_titles

sample = Path("downloads/v13-feed-sample")
counts = Counter()
for path in sorted(sample.glob("*.export.CSV.zip")):
    stamp = path.name[:14]
    slot = datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    with ZipFile(path) as archive, archive.open(archive.namelist()[0]) as rows:
        urls = {row.rstrip(b"\r\n").split(b"\t")[-1].decode("utf-8", "replace").strip(): slot
                for row in rows}
    matches = read_matching_titles(sample / f"{stamp}.gkg.csv.zip", urls)
    counts.update(eligible=len(urls), titled=len(matches))
    for row in matches.values():
        labels = theme_labels(row.themes)
        counts.update(tone=row.tone is not None, readable=labels is not None,
                      selected=bool(labels), capped=(row.themes or 0).bit_count() > 4,
                      hazards="Natural disasters" in (labels or []))
print(counts)
```

## Migration and recovery

[Revision 0017](../migrations/versions/0017_gkg_context.py) adds three nullable columns to `article_metadata`. It requires a short exclusive table lock. The range checks use `NOT VALID` to avoid scanning old rows and apply to new writes immediately. The original rows begin with unknown context. There is no bulk backfill, extra index or new role grant. The timestamp, single-precision tone and theme mask total 14 bytes of field values when present, before PostgreSQL alignment, row overhead, WAL and vacuum. At 435,000 fully populated rows that is about 5.8 MiB of field values, an estimate rather than measured disk growth.

The worker updates title and context together only for a newer GKG slot on the same exact URL. The API exposes `gkg_slot` as the source archive time. It can differ from both article publication and the latest linked Events record. Title retention also removes the extra fields. If an older worker resumes during rollback, it may update a title without updating its context. Comparing `gkg_slot` with `metadata_slot` hides that mismatch. Keep the additive migration in place for an application rollback. A schema downgrade drops these three derived fields and requires the v2 readers and writer to be stopped first.
