"""Original GDELT source links for a bounded slice of retained event records."""

from src.db import fetch_one
from src.domain.gkg_context import theme_labels
from src.ingestion.dashboard_queries import EventFilters, GEOGRAPHIC_PRECISION_SQL
from src.utils.country_mapping import resolve_country_name

RECORD_LIMIT = 20_000
CONTEXT_POOL = 72
PAGE_SIZE = 12
MAX_PAGE = CONTEXT_POOL // PAGE_SIZE
BRIEFING_LIMIT = 240
# Public HTTP(S) hostnames with ordinary URL paths. Keep the stored path, query,
# fragment, and scheme for grouping. Do not infer titles or follow redirects.
SOURCE_HOST = (
    r"(?i)^https?://([a-z0-9][a-z0-9.-]*\.[a-z][a-z0-9-]*)"
    r"(?::(?:80|443))?(?:[/?#]|$)"
)


def fetch_source_coverage(
    connection, filters: EventFilters, domain: str | None, *, order: str = "recent", search: str | None = None,
    page: int = 1, briefing: bool = False, include_geography: bool = False,
) -> dict:
    where, params = filters.where()
    varied = order == "varied" and domain is None and not briefing
    # A briefing limits titled URLs only. Counts still describe the whole slice.
    titled_only = "AND title IS NOT NULL" if briefing else ""
    title_search = "m.title_search" if search else "NULL::tsvector AS title_search"
    candidate_limit = BRIEFING_LIMIT if briefing else CONTEXT_POOL
    article_limit = BRIEFING_LIMIT if briefing else PAGE_SIZE
    article_offset = 0 if briefing else (page - 1) * PAGE_SIZE
    # Coverage stops at its last page. The briefing flags titles beyond its cap.
    probe_limit = candidate_limit + int(briefing)
    context_order = "date_trunc('hour', last_seen, 'UTC') DESC, detail DESC, last_seen DESC, latest_id DESC"
    display_order = f"(publisher_rank - 1) / 2, {context_order}" if varied else "last_seen DESC, latest_id DESC"
    # Only the varied sort needs editorial detail and per-host ranking.
    ranking = f""", detailed AS (
            SELECT *, (event_code IS NOT NULL)::int
                    + (actor1_name IS NOT NULL AND actor2_name IS NOT NULL AND actor1_name <> actor2_name)::int
                    + (geographic_precision IN ('locality', 'administrative_area', 'country'))::int AS detail
            FROM representatives
        ), ranked AS (
            SELECT *, row_number() OVER (PARTITION BY regexp_replace(domain, '^www\\.', '')
                                         ORDER BY {context_order}) AS publisher_rank
            FROM detailed
        )""" if varied else ""
    page_source = "ranked" if varied else "representatives"
    # OFFSET 0 keeps each raw URL lookup tied to the capped slice. PostgreSQL
    # otherwise chose to hash join by scanning the full raw table in Azure.
    result = fetch_one(connection, f"""
        WITH recent AS MATERIALIZED (
            SELECT event_id, raw_event_id, event_time_utc
            FROM normalized_events
            WHERE {where}
            ORDER BY event_time_utc DESC, event_id DESC LIMIT %s
        ), inspected AS (
            SELECT * FROM recent ORDER BY event_time_utc DESC, event_id DESC LIMIT %s
        ), links AS (
            SELECT i.*, raw_link.url
            FROM inspected i JOIN LATERAL (
                SELECT btrim(r.raw_payload ->> 'SOURCEURL') AS url
                FROM raw_events r WHERE r.id = i.raw_event_id OFFSET 0
            ) raw_link ON true
        ), grouped AS (
            SELECT url, count(*) AS records, max(event_time_utc) AS last_seen,
                   (array_agg(event_id ORDER BY event_time_utc DESC, event_id DESC))[1] AS latest_id
            FROM links WHERE url IS NOT NULL GROUP BY url
        ), linked AS MATERIALIZED (
            SELECT *, lower(substring(url from %s)) AS domain
            FROM grouped WHERE url !~ '[[:space:][:cntrl:]]' AND strpos(url, chr(92)) = 0
        ), articles AS MATERIALIZED (
            SELECT * FROM linked WHERE length(domain) <= 253
        ), host_totals AS MATERIALIZED (
            SELECT domain, count(*) AS articles, sum(records)::int AS records
            FROM articles GROUP BY domain
        ), domains AS (
            SELECT * FROM host_totals ORDER BY articles DESC, domain LIMIT 8
        ), source_scope AS MATERIALIZED (
            SELECT a.*, title, language, title_search, gkg_slot, gkg_tone, gkg_theme_mask
            FROM articles a LEFT JOIN LATERAL (
                -- An older worker can update titles during an application rollback.
                -- Hide context from an earlier GKG row in that case.
                SELECT m.title, m.language, {title_search},
                       CASE WHEN m.gkg_slot = m.metadata_slot THEN m.gkg_slot END AS gkg_slot,
                       CASE WHEN m.gkg_slot = m.metadata_slot THEN m.gkg_tone END AS gkg_tone,
                       CASE WHEN m.gkg_slot = m.metadata_slot THEN m.gkg_theme_mask END AS gkg_theme_mask
                FROM article_metadata m
                WHERE m.url_key = md5(a.url) AND m.url = a.url OFFSET 0
            ) metadata ON true
            WHERE (%s::text IS NULL OR a.domain = %s)
        ), matching AS (
            SELECT * FROM source_scope
            WHERE (%s::text IS NULL OR title_search @@ plainto_tsquery('simple', %s))
              {titled_only}
        ), candidate_links AS (
            SELECT * FROM matching
            ORDER BY last_seen DESC, latest_id DESC LIMIT %s
        ), representatives AS (
            SELECT p.*, n.primary_category AS category, n.event_code, n.actor1_name, n.actor2_name,
                   n.country_code, n.country_name, nullif(r.action_geo_full_name, '') AS location_name,
                   r.global_event_id::text AS gdelt_id, {GEOGRAPHIC_PRECISION_SQL} AS geographic_precision
            FROM candidate_links p JOIN normalized_events n ON n.event_id = p.latest_id
            JOIN raw_events r ON r.id = n.raw_event_id
            LEFT JOIN gdelt_event_context c ON c.raw_event_id = r.id
        ){ranking}, page AS (
            SELECT {page_source}.*, row_number() OVER (ORDER BY {display_order}) AS position
            FROM {page_source} ORDER BY position LIMIT %s OFFSET %s
        )
        SELECT (SELECT count(*) FROM inspected) AS inspected_records,
               (SELECT count(*) > %s FROM recent) AS truncated,
               (SELECT min(event_time_utc) FROM inspected) AS earliest_inspected,
               (SELECT coalesce(sum(records), 0)::int FROM articles) AS linked_records,
               (SELECT count(*) FROM articles) AS unique_urls,
               (SELECT count(*) FROM host_totals) AS distinct_hosts,
               (SELECT count(*) FROM source_scope) AS source_urls,
               (SELECT count(title) FROM source_scope) AS titled_urls,
               CASE WHEN %s::text IS NOT NULL THEN (SELECT count(*) FROM matching) END AS search_matches,
               (SELECT least(count(*), %s) > %s FROM matching) AS has_more,
               (SELECT coalesce(json_agg(domains ORDER BY articles DESC, domain), '[]') FROM domains) AS domains,
               (SELECT coalesce(json_agg(
                    json_build_object('url', page.url, 'domain', domain, 'record_count', records,
                        'latest_record_time', last_seen, 'category', category, 'event_code', event_code,
                        'actor1_name', actor1_name, 'actor2_name', actor2_name, 'country_code', country_code,
                        'country_name', country_name,
                        'location_name', location_name, 'geographic_precision', geographic_precision, 'gdelt_id', gdelt_id,
                        'gkg_slot', gkg_slot, 'gkg_tone', gkg_tone, 'gkg_theme_mask', gkg_theme_mask,
                        'title', title, 'language', language, 'title_source',
                            CASE WHEN title IS NOT NULL THEN 'gdelt_gkg' END)
                    ORDER BY position), '[]') FROM page) AS articles
        """, (*params, RECORD_LIMIT + 1, RECORD_LIMIT, SOURCE_HOST, domain, domain, search, search,
              candidate_limit, article_limit, article_offset, RECORD_LIMIT, search,
              probe_limit, article_offset + article_limit))
    if result:
        result["records_per_url"] = result["linked_records"] / result["unique_urls"] if result["unique_urls"] else None
        for article in result["articles"]:
            article["gkg_themes"] = theme_labels(article.pop("gkg_theme_mask"))
            code = article.get("country_code") if include_geography else article.pop("country_code", None)
            article["country_name"] = resolve_country_name(code, article.get("country_name"))
    return result
