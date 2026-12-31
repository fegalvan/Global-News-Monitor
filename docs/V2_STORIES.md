# v2.0 Story Timeline, Boilerplate Guards, and Diversity Evidence

*Scope note (December 31, 2026): documents the local v2.0 changes to the **Latest Batch Feed** (`frontend/src/Briefing.tsx`, `frontend/src/storyAnalysis.ts`, `frontend/src/story-timeline.css`, and `frontend/tests/story-evidence.test.mjs`). No Phase 3 clustering (`pg_trgm`), no ML scoring, no ingestion/schema changes, and no production changes were made.*

---

## What Changed

Building on GNM's existing conservative `Across sites` matching (strict normalized headline key, numeric/sign/ratio guards, 240-link cap, 30-minute record-time window), this pass adds:

1. **Night Ops host-pickup timeline (`StoryGrowthTrack` + expandable chronological rail).**
   - Each cross-site group displays a compact inline SVG step track showing cumulative distinct hostnames arriving between `earliestRecordTime` and `latestRecordTime` (using latest GDELT record times, not article publication times).
   - Solid cyan markers denote a **first-seen hostname**; hollow amber markers denote an **additional URL from an already-seen hostname**, separating outlet breadth from same-site link duplication.
   - Simultaneous batches (`spanMinutes === 0`) are labeled `Same record time` / `Simultaneous batch` rather than implying a timed progression.
   - Expanding the card opens a chronological (`oldest -> newest`) timeline with UTC timestamp, `+Xm` offset from first seen, host badge (`host #1`, `host #2`, or `same host`), `record_count`, GDELT category label, and the original link.
   - Plain language throughout: wider pickup means *"more hosts reporting in this sample"*, never *"confirmed event"*.

2. **Repetitive single-host boilerplate guards (non-destructive).**
   - Before cross-site grouping, `analyzeStories()` groups valid candidates by `(normalized host, headlineKey)` within the supplied 240-link pool.
   - A `(host, headlineKey)` bucket is excluded from grouped evidence when that single host emits `>= 2` distinct trimmed URLs for the same key **and** either:
     - **`single_host_cross_category`**: the URLs span `>= 2` distinct non-empty GDELT categories (site description or boilerplate reused across unrelated categories), or
     - **`single_host_directory_template`**: the normalized key carries `>= 4` distinct generic section/directory words (`news`, `weather`, `traffic`, `sports`, `updates`, `headlines`, `videos`, `live`, `local`, `breaking`, `today`, `latest`, `politics`, `business`).
   - Only the offending `(host, key)` entries are excluded from grouped evidence; clean distinct hosts that legitimately share a headline remain eligible.
   - **All originals are preserved:** `latestHeadlines()` and `sourceMix()` continue to include every original article, and `Across sites` shows an expandable **Boilerplate guard** disclosure linking to excluded originals.
   - Hosts with repeated single-host titles that do not trigger boilerplate exclusion and have no second host remain ungrouped and are summarized separately (`singleHostRepeats`).

3. **Pre-filter pool vs. displayed titled sample diversity & records/URL ratios.**
   - A compact three-cell strip inside `Briefing` separates:
     - **Pool hosts** (`distinct_hosts` from the top-level `/briefing` response, pre-filter; displays `—` if absent)
     - **Records / URL** (`records_per_url` from the top-level `/briefing` response, `linked_records / unique_urls` pre-filter; displays `—` when null/absent)
     - **Effective hosts** (inverse concentration across distinct usable titled URLs, shown only when `n >= 20`, otherwise `<20`)
   - The `Source mix` tab displays both scopes side-by-side (`Inspected pool (pre-filter)` vs. `Displayed titled sample` with per-titled-link `recordsPerUrl`) and marks any hostname that had a single-host template excluded from `Across sites` with a quiet `template` badge while keeping its link count unchanged.

4. **Backward compatibility.**
   - `groupRelatedHeadlines()` preserves its exact `StoryGroup` return shape (`{ members, hostCount, earliestRecordTime, latestRecordTime }`) while delegating to `analyzeStories()`, so all existing tests in `frontend/tests/story-analysis.test.mjs` remain unchanged and passing.

---

## Validation Against the Independently Labeled v1.3 Holdout

Replayed against the frozen pairwise dataset in [`docs/V1.3_RELATED_FOLLOWUP_PAIRS.json`](V1.3_RELATED_FOLLOWUP_PAIRS.json) (no GSG preselection; 47 non-excluded development pairs, 45 non-excluded holdout pairs; 7 excluded Nvidia/prior-topic pairs). Export slots are used as proxies for `latest_record_time`, and each pair is evaluated in isolation with no `category` field.

| Split | Method | TP / FP / TN / FN | Precision (definite) | Recall | F1 | Uncertain matched | Precision if uncertain wrong | Boilerplate flagged |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Development (44 definite, 3 uncertain) | `analyzeStories` / `groupRelatedHeadlines` | 7 / 0 / 27 / 10 | 100.0% | 41.2% | 0.58 | 1 / 3 | 87.5% (7 / 8) | 0 |
| Holdout (41 definite, 4 uncertain) | `analyzeStories` / `groupRelatedHeadlines` | 6 / 0 / 22 / 13 | 100.0% | 31.6% | 0.48 | 1 / 4 | 85.7% (6 / 7) | 1 (`0e9bb34a774a`) |

For context alongside the frozen [v1.3 follow-up study](V1.3_RELATED_FOLLOWUP.md) (41 definite holdout pairs):
- Exact URL equality: `0 / 0 / 22 / 19` (recall `0%`, F1 `0.00`).
- Normalized title equality: `4 / 0 / 22 / 15` (precision `100%`, recall `21%`, F1 `0.35`, `2` uncertain matched).
- Token TF-IDF cosine (`0.80`): `11 / 0 / 22 / 8` (precision `100%`, recall `58%`, F1 `0.73`, `2` uncertain matched).

### Specific Boilerplate Observations

- **Holdout pair `0e9bb34a774a` (WHMI radio station description, `www.whmi.com` × 2 distinct URLs):** flagged as `single_host_directory_template` (`5` generic section words: `news`, `weather`, `traffic`, `sports`, `updates`). Even in a synthetic test where a second mirror host repeats that exact banner inside the 30-minute window, the guard strips `whmi.com`'s copies and produces `0` groups while keeping all `3` original links in `pool` and `latestHeadlines()`.
- **Remaining uncertain matches (not suppressed):**
  - Development `43a4a14d63b6` (`GauShubham Foundation`, two distinct hosts, single URL each, no category or directory-template signal).
  - Holdout `475875adf1a5` (`Alaska's thawing ground is becoming a multibillion-dollar problem`, two distinct hosts, single URL each, no template signal).

---

## Limitations

- **Pairwise holdout scope:** `docs/V1.3_RELATED_FOLLOWUP_PAIRS.json` stores pairs without GDELT categories or full 240-link pools, so `single_host_cross_category` could **not** be measured on the frozen holdout (0 triggers expected there). It is verified via targeted synthetic tests in [`frontend/tests/story-evidence.test.mjs`](../frontend/tests/story-evidence.test.mjs).
- **Single-occurrence boilerplate:** A site description that appears on only one URL on a host (without repeating within the 240-link sample) will not trigger either repetition-based guard.
- **Record time ≠ publication time:** All timelines plot each link's latest GDELT coded record timestamp within the inspected window (up to 30 minutes apart inside a group).
- **Coverage ≠ verification:** Distinct hostnames and `records_per_url` reflect observed reporting and possible wire syndication, not independently verified events.
- **Pre-filter pool metrics depend on API fields:** `Briefing.tsx` reads `distinct_hosts` and `records_per_url` directly from the top-level `/briefing` response and renders `—` when absent rather than substituting the titled subset.

---

## Reproduce Checks

From `frontend/` (no installs required):

```sh
node --experimental-strip-types --test tests/story-analysis.test.mjs tests/story-evidence.test.mjs tests/source-mix.test.mjs
npm run build
```
