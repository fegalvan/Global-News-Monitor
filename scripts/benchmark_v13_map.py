"""Compare point and cell map paths on the same local read-only snapshot."""

import argparse
from datetime import datetime, timedelta, timezone
from math import isclose
from statistics import median, quantiles
from time import perf_counter
from unittest.mock import patch

from psycopg import connect
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row

from src.db import read_snapshot
from src.ingestion import dashboard_queries as queries

WORLD = (-90, -180, 90, 180)


def measure(call, samples):
    rows = call()
    times = []
    for _ in range(samples):
        start = perf_counter()
        rows = call()
        times.append(1000 * (perf_counter() - start))
    return rows, [round(x, 2) for x in (median(times), quantiles(times, n=10, method="inclusive")[-1], max(times))]


def cell_map(rows):
    return {(r["grid_south"], r["grid_west"]): (r["count"], r["latitude"], r["longitude"]) for r in rows}


def check_cells(raw_rows, grouped_rows):
    raw, grouped = cell_map(raw_rows), cell_map(grouped_rows)
    assert raw.keys() == grouped.keys()
    for cell, (count, latitude, longitude) in raw.items():
        actual = grouped[cell]
        assert count == actual[0]
        assert isclose(latitude, actual[1], rel_tol=0, abs_tol=1e-9)
        assert isclose(longitude, actual[2], rel_tol=0, abs_tol=1e-9)


def explain(call):
    def plan(connection, sql, params):
        result = connection.execute("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) " + sql, params).fetchone()
        statement = result["QUERY PLAN"][0]
        root = statement["Plan"]
        return {
            "execution_ms": statement["Execution Time"],
            "hit_blocks": root["Shared Hit Blocks"],
            "read_blocks": root["Shared Read Blocks"],
            "temp_written": root["Temp Written Blocks"],
        }

    with patch.object(queries, "fetch_all", side_effect=plan):
        return call()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database_url")
    parser.add_argument("end", type=datetime.fromisoformat)
    parser.add_argument("--samples", type=int, default=7)
    args = parser.parse_args()
    target = conninfo_to_dict(args.database_url)
    if target.get("host") not in {"127.0.0.1", "localhost", "::1"} or not target.get("dbname", "").startswith("gnm_"):
        parser.error("use a dedicated GNM loopback database")
    if args.end.tzinfo is None or args.samples < 2:
        parser.error("use a timezone-aware end and at least two samples")
    end = args.end.astimezone(timezone.utc)
    with connect(args.database_url, autocommit=True, row_factory=dict_row) as connection, read_snapshot(connection):
        connection.execute("SET LOCAL statement_timeout='30s'")
        connection.execute("SET LOCAL work_mem='4MB'")
        connection.execute("SET LOCAL max_parallel_workers_per_gather=0")
        print(connection.execute("""
            SELECT count(*) AS rollup_rows, sum(event_count)::bigint AS points,
                pg_table_size('event_world_cells') AS heap_bytes,
                pg_indexes_size('event_world_cells') AS index_bytes
            FROM event_world_cells
        """).fetchone(), flush=True)
        for days in (1, 7, 17):
            filters = queries.EventFilters(end - timedelta(days=days), end, None, None)
            raw = lambda: queries.fetch_viewport_from_points(connection, filters, WORLD, 2)
            grouped = lambda: queries.fetch_viewport(connection, filters, WORLD, 2)
            old, before = measure(raw, args.samples)
            new, after = measure(grouped, args.samples)
            check_cells(old, new)
            assert queries.fetch_legacy_map_from_points(connection, filters) == queries.fetch_legacy_map(connection, filters)
            print(f"{days}d points={sum(r['count'] for r in old)} cells={len(old)} "
                  f"raw_median_p90_max_ms={before} rollup_median_p90_max_ms={after} "
                  f"raw_sql={explain(raw)} rollup_sql={explain(grouped)}", flush=True)
        varied = [
            (queries.EventFilters(end - timedelta(days=7, minutes=13), end - timedelta(minutes=11), None, None), WORLD, 2),
            (queries.EventFilters(end - timedelta(days=7), end, "US", "politics"), WORLD, 2),
            (queries.EventFilters(end - timedelta(days=7), end, None, None), (-30, 170, 30, -170), 0.5),
            (queries.EventFilters(end - timedelta(minutes=25), end - timedelta(minutes=3), None, None), WORLD, 2),
        ]
        for filters, bounds, resolution in varied:
            check_cells(
                queries.fetch_viewport_from_points(connection, filters, bounds, resolution),
                queries.fetch_viewport(connection, filters, bounds, resolution),
            )
        print("Count and cell parity passed, including partial edges, US Politics and a dateline viewport.")


if __name__ == "__main__":
    main()
