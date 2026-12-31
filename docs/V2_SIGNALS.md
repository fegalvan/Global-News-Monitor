# What changed in the last few hours?

The six hours ending December 30, 2026 at 20:00 UTC looked busier for China. GDELT coded 869 records there, up from 751 during the same hours a day earlier. But the number of distinct source hostnames **fell from 167 to 156**. Even a complete set of exports can tell different stories depending on what you count.

These results come from a local PostgreSQL restore checked December 31, 2026. The [Trends panel](../frontend/src/Intelligence.tsx) links the counts to retained coverage. The hostname check below was a separate experiment.

## Two comparisons with different purposes

For a quick comparison, select a country, a category or both. The [history query](../src/ingestion/history_queries.py) ends at the last elapsed UTC hour at or before the selected end. It compares the preceding three and six hours with the same UTC hours one day earlier. The start of the dashboard selection does not truncate those windows. All ranges include the start and exclude the end.

For a longer baseline, the same query looks back one through twelve weeks, holding the weekday, hour and duration fixed. It uses two adjacent three-hour blocks per date, or 28 blocks in one SQL call including the current and previous day. That reads 84 hours of summaries. There's no new collection task or persistent table. The extra three hours can be incomplete even if the most recent three hours are complete.

- The three-hour count requires 12 scheduled exports and the six-hour count requires 24. Missing exports suppress the affected comparisons. A complete zero counts. Percentage changes require at least 20 earlier records.
- Category comparisons exclude periods crossing or preceding the recorded rule change. Worldwide and country totals across all categories remain comparable. Only periods with complete exports and compatible rules count toward the weekly baseline.
- At least eight comparable weeks and a median of at least 20 records are required to score a window. The existing 24-hour method uses the median absolute deviation (MAD). The score is `(current − median) / max(1.4826 × MAD, √median)`. The square-root floor keeps a nearly constant baseline from turning a small change into a large score.
- An increase needs a score of at least 3.5, at least 20 additional records and a rise of at least 50% above the median. [NIST describes the modified Z-score](https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h.htm) that motivates the robust scale. The floor and count gates are GNM choices. This is a descriptive screen. The overlapping windows share observations and the score has no calibrated probability or known false alarm rate.

The restore had five matching weeks for both durations. The day comparison worked while the weekly score stayed unavailable. [Focused fixtures](../tests/test_short_windows.py) cover eight eligible weeks, one extreme baseline outlier, UTC year rollover, a missing earlier block, sparse records and category revisions. Real-world alert precision still needs a longer history and independently reviewed reporting surges.

## Local checks on 1,507,621 retained records

I compared the hourly summaries with direct counts from `normalized_events` for each of the 16 cells below. They all matched. Each three-hour block on both dates had all 12 export timestamps. The end was 20:00 UTC on December 29 and 30 respectively.

| Selection | Dec 29, 3h | Dec 30, 3h | Dec 29, 6h | Dec 30, 6h | Extra SQL median |
| --- | ---: | ---: | ---: | ---: | ---: |
| Worldwide | 14,009 | 14,148 | 27,898 | 28,779 | 4.601 ms |
| China | 382 | 380 | 751 | 869 | 0.222 ms |
| China, statements and diplomacy | 231 | 209 | 450 | 521 | 0.443 ms |
| United States, politics | 806 | 754 | 1,432 | 1,414 | 0.695 ms |

For example, run this on a local copy covering those dates. The active retention policy eventually removes older detail.

```sql
SELECT day_end, hours, count(*) AS records
FROM (VALUES ('2026-12-29 20:00+00'::timestamptz),
             ('2026-12-30 20:00+00'::timestamptz)) AS days(day_end)
CROSS JOIN (VALUES (3), (6)) AS sizes(hours)
JOIN normalized_events n ON n.event_time_utc >= day_end - hours * interval '1 hour'
                        AND n.event_time_utc < day_end
WHERE n.country_code = 'CH'
GROUP BY day_end, hours ORDER BY day_end, hours;
```

Repeating that query on `event_country_profile` with `count(DISTINCT source_host)` gave the hostname comparison above. Worldwide, six-hour records rose by 881 while hostnames fell from 1,676 to 1,659. A hostname can serve syndicated stories or share an owner with other sites. The 17 days of retained host detail support only two weekly lags. A future hostname anomaly check needs a longer deduplicated history. Summing hourly distinct counts would double-count sites that publish across hours.

## Which countries appear in the same links?

The [shared reporting query](../src/ingestion/shared_reporting.py) starts with the newest 5,000 records in a worldwide time and category selection. A single extra row tests truncation. For each eligible URL, take the set of mapped event-location codes. Skip URLs spanning more than six mapped codes in the sample. Each remaining URL contributes once to each unordered pair, even if several records repeat the same place. A country filter applies **after** forming pairs. Applying it before grouping would remove the other country. This measures shared article links. A coded location might be a passing reference, and the pair implies neither a route nor a relationship between governments.

I independently grouped distinct URL and country combinations in SQL, joined each eligible URL to itself with the first code sorting before the second, and counted distinct URLs and profile hostnames per pair. All eight leading rows matched in all five checks, including ties. The 24-hour worldwide sample excluded four broad URLs. The leading pair was Cuba and the United States with 59 links from 43 hostnames. China and the United States shared 18 links from 15 hostnames both before and after selecting China. These counts describe the sample. A boundary can separate records from the same article.

| Time and filters ending Dec 30 at 20:00 UTC | Records inspected | Truncated | SQL median |
| --- | ---: | --- | ---: |
| 24 hours worldwide | 5,000 | Yes | 38.108 ms |
| 24 hours, China selected | 5,000 | Yes | 35.645 ms |
| 7 days, US selected, politics | 5,000 | Yes | 39.496 ms |
| 24 hours, cyber | 418 | No | 4.059 ms |
| 1 hour worldwide | 4,750 | No | 28.913 ms |

Both timing tables use PostgreSQL execution time from `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`, one warm-up followed by ten runs per selection, with parallel gather workers disabled under the read-only API role. They exclude Python processing and network time. The plans used the hourly primary key or country/hour index and the coverage timestamp index for Trends. Shared reporting used the event time or category/time index and raw row primary key. No temporary blocks were written. These local results don't measure Azure latency. They didn't justify adding an index or maintaining another rollup for these queries.
