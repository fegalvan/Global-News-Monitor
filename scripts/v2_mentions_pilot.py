"""Measure what GDELT Mentions actually adds across consecutive 15-minute slots.

Research-only pilot for the v2.0 roadmap. It reads public GDELT 2.0 export and
mentions archives and reports cross-slot coverage gains. It never touches the
database, the API, or any protected file.

Budget guards, in this order: a wire-byte cap, an expanded-member cap, a
per-line cap, a per-file wall-clock deadline, a global request cap, and a small
pause between requests. Group size is capped at three consecutive official
slots, which is the smallest window that can show both +15 and +30 minute
pickup.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile

import requests

GCS_PREFIX = "https://storage.googleapis.com/data.gdeltproject.org/gdeltv2"
LAST_UPDATE_URL = f"{GCS_PREFIX}/lastupdate.txt"
USER_AGENT = "Global-News-Monitor/1.0"
SLOT_FORMAT = "%Y%m%d%H%M%S"
SLOT_STEP = timedelta(minutes=15)

MAX_ARCHIVE_BYTES = 24 * 1024 * 1024
MAX_MEMBER_BYTES = 96 * 1024 * 1024
MAX_LINE_BYTES = 1024 * 1024
DOWNLOAD_DEADLINE_SECONDS = 90
PAUSE_SECONDS = 2.0
MAX_GROUPS = 4
MAX_SLOTS_PER_GROUP = 3

EVENT_COLUMNS = {
    "GLOBALEVENTID": 0,
    "SQLDATE": 1,
    "Actor1Name": 6,
    "Actor1CountryCode": 7,
    "Actor2Name": 16,
    "Actor2CountryCode": 17,
    "EventCode": 26,
    "QuadClass": 29,
    "GoldsteinScale": 30,
    "NumMentions": 31,
    "NumSources": 32,
    "NumArticles": 33,
    "AvgTone": 34,
    "ActionGeo_Type": 51,
    "ActionGeo_FullName": 52,
    "ActionGeo_CountryCode": 53,
    "DATEADDED": 59,
    "SOURCEURL": 60,
}
MENTION_COLUMNS = {
    "GLOBALEVENTID": 0,
    "EventTimeDate": 1,
    "MentionTimeDate": 2,
    "MentionType": 3,
    "MentionSourceName": 4,
    "MentionIdentifier": 5,
    "SentenceID": 6,
    "Actor1CharOffset": 7,
    "Actor2CharOffset": 8,
    "ActionCharOffset": 9,
    "InRawText": 10,
    "Confidence": 11,
    "MentionDocLen": 12,
    "MentionDocTone": 13,
    "MentionDocTranslationInfo": 14,
    "Extras": 15,
}
EXPORT_SUFFIX = "export.CSV.zip"
MENTIONS_SUFFIX = "mentions.CSV.zip"
URL_PATTERN = re.compile(r"https?://\S+?\.export\.CSV\.zip(?=\s|$)")
TRUSTED_EXPORT_PATH = re.compile(r"/gdeltv2/[0-9]{14}\.export\.CSV\.zip")


def slot_at(central: datetime, offset: int) -> datetime:
    return central + offset * SLOT_STEP


def host_of(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower()
    except ValueError:
        return ""


def trusted_url(slot: datetime, suffix: str) -> str:
    path = slot.strftime(SLOT_FORMAT)
    if suffix == EXPORT_SUFFIX:
        return f"{GCS_PREFIX}/{path}.{suffix}"
    # Mentions must come from the same official directory as the Events file.
    return f"{GCS_PREFIX}/{path}.{suffix}"


def fetch(session: requests.Session, url: str, destination, limit: int) -> dict:
    started = monotonic()
    size = 0
    status = None
    last_modified = None
    with session.get(
        url,
        headers={"User-Agent": USER_AGENT},
        timeout=(10, 45),
        stream=True,
        allow_redirects=False,
    ) as response:
        status = response.status_code
        last_modified = response.headers.get("Last-Modified")
        if status != 200:
            return {"status": status, "bytes": 0, "seconds": monotonic() - started}
        for chunk in response.iter_content(chunk_size=256 * 1024):
            if monotonic() - started > DOWNLOAD_DEADLINE_SECONDS:
                raise TimeoutError("download exceeded its time budget")
            size += len(chunk)
            if size > limit:
                raise ValueError("download exceeded the wire-byte cap")
            destination.write(chunk)
    destination.seek(0)
    return {"status": status, "bytes": size, "seconds": monotonic() - started, "last_modified": last_modified}


class Archive:
    """One downloaded ZIP with exactly one bounded delimited member."""

    def __init__(self, spool, expected_suffix: str):
        self.spool = spool
        self.expected_suffix = expected_suffix

    def __enter__(self):
        archive = ZipFile(self.spool)
        members = [info for info in archive.infolist() if not info.is_dir()]
        if len(members) != 1 or not members[0].filename.endswith(self.expected_suffix):
            raise BadZipFile("expected exactly one delimited member")
        if members[0].file_size > MAX_MEMBER_BYTES:
            raise BadZipFile("member exceeds the expanded-size cap")
        self._archive = archive
        self._stream = archive.open(members[0], "r")
        self.member_name = members[0].filename
        self.member_bytes = members[0].file_size
        return self

    def lines(self):
        rows = 0
        expanded = 0
        while True:
            line = self._stream.readline(MAX_LINE_BYTES + 1)
            if not line:
                break
            if len(line) > MAX_LINE_BYTES:
                raise BadZipFile("row exceeds the per-line cap")
            expanded += len(line)
            rows += 1
            yield line.decode("utf-8", errors="replace").rstrip("\r\n").split("\t")
        self.rows = rows
        self.expanded_bytes = expanded

    def __exit__(self, *exc):
        self._stream.close()
        self._archive.close()


def read_events(session: requests.Session, slot: datetime, suffix: str) -> tuple[list[dict], dict]:
    url = trusted_url(slot, suffix)
    with tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024) as spool:
        meta = fetch(session, url, spool, MAX_ARCHIVE_BYTES)
        meta["kind"] = "events"
        meta["url"] = url
        if meta["status"] != 200:
            return [], meta
        meta["member"] = None
        records = []
        with Archive(spool, ".CSV") as archive:
            for row in archive.lines():
                if len(row) < 61:
                    continue
                event = {name: row[index].strip() for name, index in EVENT_COLUMNS.items()}
                if not event["SOURCEURL"].startswith(("http://", "https://")):
                    continue
                records.append(event)
            meta["member"] = archive.member_name
            meta["member_bytes"] = archive.member_bytes
            meta["expanded_bytes"] = archive.expanded_bytes
            meta["archive_rows"] = archive.rows
            meta["kept_rows"] = len(records)
    meta["url"] = url
    return records, meta


def read_mentions(session: requests.Session, slot: datetime, suffix: str) -> tuple[list[dict], dict]:
    url = trusted_url(slot, suffix)
    with tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024) as spool:
        meta = fetch(session, url, spool, MAX_ARCHIVE_BYTES)
        meta["kind"] = "mentions"
        meta["url"] = url
        if meta["status"] != 200:
            return [], meta
        rows = []
        with Archive(spool, ".CSV") as archive:
            for row in archive.lines():
                if len(row) < 16:
                    continue
                mention = {name: row[index].strip() for name, index in MENTION_COLUMNS.items()}
                rows.append(mention)
            meta["member"] = archive.member_name
            meta["member_bytes"] = archive.member_bytes
            meta["expanded_bytes"] = archive.expanded_bytes
            meta["archive_rows"] = archive.rows
            meta["kept_rows"] = len(rows)
    meta["url"] = url
    return rows, meta


def as_int(value: str) -> int | None:
    try:
        return int(value)
    except ValueError:
        return None


def percentile(values: list[int], position: float) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * position)))
    return ordered[index]


def age_in_minutes(when_first_seen: str, when_mentioned: str) -> int | None:
    try:
        first = datetime.strptime(when_first_seen, SLOT_FORMAT)
        mentioned = datetime.strptime(when_mentioned, SLOT_FORMAT)
    except ValueError:
        return None
    return int((mentioned - first).total_seconds() // 60)


def vintage_bucket(age: int | None) -> str:
    if age is None:
        return "unreadable_time"
    if age < 0:
        return "negative_clock_skew"
    if age < 15:
        return "under_15_min"
    if age < 60:
        return "15_to_60_min"
    if age < 24 * 60:
        return "1_to_24_hours"
    if age < 17 * 24 * 60:
        return "24_hours_to_17_days"
    return "older_than_17_days"


def summarize_group(central: datetime, slots: list[datetime], events_by_slot, mentions_by_slot) -> dict:
    group: dict = {
        "central_slot": central.strftime(SLOT_FORMAT),
        "slots": [s.strftime(SLOT_FORMAT) for s in slots],
    }

    # --- Events stream shape for the whole three-slot window.
    all_rows = [row for slot in slots for row in events_by_slot[slot]]
    urls = {row["SOURCEURL"] for row in all_rows}
    event_urls = defaultdict(set)
    event_first_seen = {}
    for row in all_rows:
        event_urls[row["GLOBALEVENTID"]].add(row["SOURCEURL"])
        event_first_seen.setdefault(row["GLOBALEVENTID"], row["DATEADDED"] or row["SQLDATE"])
    group["events"] = {
        "rows": len(all_rows),
        "distinct_ids": len(event_urls),
        "distinct_urls": len(urls),
        "distinct_hosts": len({host_of(url) for url in urls}),
        "ids_with_more_than_one_source_url": sum(len(values) > 1 for values in event_urls.values()),
    }

    # --- Mentions stream shape per slot.
    per_slot = {}
    for slot in slots:
        mentions = mentions_by_slot[slot]
        web = [m for m in mentions if m["MentionType"] == "1"]
        slot_stamp = slot.strftime(SLOT_FORMAT)
        slot_urls = {row["SOURCEURL"] for row in events_by_slot[slot]}
        slot_hosts = {host_of(url) for url in slot_urls}
        mention_urls = {m["MentionIdentifier"] for m in web}
        mention_hosts = {host_of(m["MentionIdentifier"]) for m in web}
        vintage = Counter()
        for mention in mentions:
            age = age_in_minutes(mention["EventTimeDate"], mention["MentionTimeDate"] or slot_stamp)
            vintage[vintage_bucket(age)] += 1
        per_slot[slot_stamp] = {
            "rows": len(mentions),
            "web_rows": len(web),
            "distinct_ids": len({m["GLOBALEVENTID"] for m in mentions}),
            "distinct_urls": len(mention_urls),
            "distinct_hosts": len(mention_hosts),
            "distinct_source_names": len({m["MentionSourceName"] for m in mentions if m["MentionSourceName"]}),
            "urls_not_in_same_slot_events": len(mention_urls - slot_urls),
            "hosts_not_in_same_slot_events": len(mention_hosts - slot_hosts),
            "mention_type_counts": dict(Counter(m["MentionType"] for m in mentions)),
            "in_raw_text_counts": dict(Counter(m["InRawText"] for m in mentions)),
            "translated_rows": sum(1 for m in mentions if m["MentionDocTranslationInfo"]),
            "event_vintage_buckets": dict(vintage),
        }
    group["mentions_per_slot"] = per_slot

    # --- Mentions rows whose event never appears in this group's Events files.
    group_event_ids = {row["GLOBALEVENTID"] for slot in slots for row in events_by_slot[slot]}
    outside = {}
    for slot in slots:
        web = [m for m in mentions_by_slot[slot] if m["MentionType"] == "1"]
        unmatched = [m for m in web if m["GLOBALEVENTID"] not in group_event_ids]
        outside[slot.strftime(SLOT_FORMAT)] = {
            "web_rows": len(web),
            "rows_without_a_group_event_id": len(unmatched),
            "distinct_ids_without_a_group_event_id": len({m["GLOBALEVENTID"] for m in unmatched}),
            "distinct_urls_without_a_group_event_id": len({m["MentionIdentifier"] for m in unmatched}),
            "distinct_hosts_without_a_group_event_id": len({host_of(m["MentionIdentifier"]) for m in unmatched}),
        }
    group["mentions_without_group_event"] = outside

    # --- Same-slot join: does Mentions add anything Mentions-free Events already lacks?
    same_slot = {}
    for slot in slots:
        ids_in_events = {row["GLOBALEVENTID"] for row in events_by_slot[slot]}
        url_of_id = defaultdict(set)
        for row in events_by_slot[slot]:
            url_of_id[row["GLOBALEVENTID"]].add(row["SOURCEURL"])
        extra_urls = 0
        extra_hosts = 0
        ids_with_extra = set()
        joined_rows = 0
        for mention in mentions_by_slot[slot]:
            event_id = mention["GLOBALEVENTID"]
            if event_id not in ids_in_events or mention["MentionType"] != "1":
                continue
            joined_rows += 1
            source_urls = url_of_id[event_id]
            identifier = mention["MentionIdentifier"]
            if identifier in source_urls:
                continue
            extra_urls += 1
            ids_with_extra.add(event_id)
            if not any(host_of(identifier) == host_of(url) for url in source_urls):
                extra_hosts += 1
        same_slot[slot.strftime(SLOT_FORMAT)] = {
            "event_ids": len(ids_in_events),
            "joined_web_mention_rows": joined_rows,
            "ids_with_a_second_url": len(ids_with_extra),
            "second_url_rows": extra_urls,
            "different_host_rows": extra_hosts,
        }
    group["same_slot_join"] = same_slot

    # --- Cross-slot pickup: events first published in the first slot, re-mentioned later.
    first = slots[0]
    anchor_ids = {row["GLOBALEVENTID"] for row in events_by_slot[first]}
    anchor_urls = {row["SOURCEURL"] for row in events_by_slot[first]}
    anchor_hosts = {host_of(url) for url in anchor_urls}
    anchor_id_urls = defaultdict(set)
    for row in events_by_slot[first]:
        anchor_id_urls[row["GLOBALEVENTID"]].add(row["SOURCEURL"])

    pickup: dict[str, dict] = {}
    for later_index, slot in enumerate(slots[1:], start=1):
        mentions = mentions_by_slot[slot]
        total_rows = len(mentions)
        matching = [m for m in mentions if m["GLOBALEVENTID"] in anchor_ids]
        web_matching = [m for m in matching if m["MentionType"] == "1"]
        new_urls = {m["MentionIdentifier"] for m in web_matching if m["MentionIdentifier"] not in anchor_urls}
        new_hosts = {host_of(url) for url in new_urls} - anchor_hosts
        touched_ids = {m["GLOBALEVENTID"] for m in web_matching}
        ids_with_new_url = {
            m["GLOBALEVENTID"] for m in web_matching if m["MentionIdentifier"] not in anchor_id_urls[m["GLOBALEVENTID"]]
        }
        confidences = [value for value in (as_int(m["Confidence"]) for m in web_matching) if value is not None]
        in_raw = Counter(m["InRawText"] for m in web_matching)
        stale = sum(1 for m in web_matching if m["EventTimeDate"] and m["EventTimeDate"] != slot.strftime(SLOT_FORMAT))
        pickup[slot.strftime(SLOT_FORMAT)] = {
            "offset_minutes": 15 * later_index,
            "mentions_rows_total": total_rows,
            "rows_referencing_anchor_ids": len(matching),
            "web_rows_referencing_anchor_ids": len(web_matching),
            "anchor_ids_touched": len(touched_ids),
            "anchor_ids_with_a_new_url": len(ids_with_new_url),
            "new_urls": len(new_urls),
            "new_urls_at_new_hosts": len(new_hosts),
            "mentions_of_older_events": stale,
            "confidence_min": min(confidences, default=None),
            "confidence_median": percentile(confidences, 0.5),
            "confidence_max": max(confidences, default=None),
            "in_raw_text_counts": dict(in_raw),
        }
        hosts = Counter(host_of(url) for url in new_urls)
        pickup[slot.strftime(SLOT_FORMAT)]["new_host_counts"] = dict(hosts.most_common(10))
    group["cross_slot_pickup"] = pickup

    # --- Legacy event coverage columns versus the Mentions-derived truth they claim.
    legacy_mismatch = 0
    legacy_samples = []
    rows_checked = 0
    for slot in slots:
        per_event_urls: dict[str, set] = defaultdict(set)
        per_event_hosts: dict[str, set] = defaultdict(set)
        for mention in mentions_by_slot[slot]:
            if mention["MentionType"] != "1":
                continue
            per_event_urls[mention["GLOBALEVENTID"]].add(mention["MentionIdentifier"])
            per_event_hosts[mention["GLOBALEVENTID"]].add(host_of(mention["MentionIdentifier"]))
        for row in events_by_slot[slot]:
            claimed_articles = as_int(row["NumArticles"])
            claimed_sources = as_int(row["NumSources"])
            if claimed_articles is None or claimed_sources is None:
                continue
            rows_checked += 1
            observed_urls = len(per_event_urls.get(row["GLOBALEVENTID"], ()))
            observed_hosts = len(per_event_hosts.get(row["GLOBALEVENTID"], ()))
            if claimed_articles != observed_urls or claimed_sources != observed_hosts:
                legacy_mismatch += 1
                if len(legacy_samples) < 5:
                    legacy_samples.append(
                        {
                            "slot": slot.strftime(SLOT_FORMAT),
                            "event_id": row["GLOBALEVENTID"],
                            "num_articles": claimed_articles,
                            "observed_urls_same_slot": observed_urls,
                            "num_sources": claimed_sources,
                            "observed_hosts_same_slot": observed_hosts,
                        }
                    )
    group["legacy_coverage_columns"] = {
        "rows_checked": rows_checked,
        "rows_where_legacy_differs_from_same_slot_mentions": legacy_mismatch,
        "examples": legacy_samples,
    }

    # --- Actor-pair rollup candidate: how sparse is a directed country pair?
    pair_counts = Counter()
    pair_urls = defaultdict(set)
    for slot in slots:
        for row in events_by_slot[slot]:
            left, right = row["Actor1CountryCode"], row["Actor2CountryCode"]
            if not left or not right:
                continue
            key = (left, right, row["EventCode"][:1])
            pair_counts[key] += 1
            pair_urls[key].add(row["SOURCEURL"])
    single_actor_rows = sum(1 for row in all_rows if not row["Actor1CountryCode"] or not row["Actor2CountryCode"])
    pair_totals = Counter()
    for (left, right, _root), count in pair_counts.items():
        pair_totals[(left, right)] += count
    distinct_pairs = len({pair[:2] for pair in pair_counts})
    group["actor_pairs"] = {
        "rows_with_both_country_codes": len(all_rows) - single_actor_rows,
        "rows_missing_at_least_one_country_code": single_actor_rows,
        "distinct_directed_country_pairs": distinct_pairs,
        "distinct_pair_and_event_root_combinations": len(pair_counts),
        "pairs_reaching_count_20": sum(1 for value in pair_totals.values() if value >= 20),
        "pairs_reaching_count_5": sum(1 for value in pair_totals.values() if value >= 5),
        "top_pairs": [
            {
                "actor1": left,
                "actor2": right,
                "event_root": root,
                "rows": count,
                "distinct_urls": len(pair_urls.get((left, right, root), ())),
            }
            for (left, right, root), count in pair_counts.most_common(12)
        ],
    }
    return group


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slots", type=int, default=MAX_SLOTS_PER_GROUP, help="consecutive slots per group (2-3)")
    parser.add_argument("--groups", type=int, default=1, help="independent slot groups (1-4)")
    parser.add_argument("--start", help="first slot of the first group as YYYYmmddHHMMSS (UTC)")
    parser.add_argument("--output", type=Path, required=True, help="JSON result file inside an ignored directory")
    parser.add_argument("--dry-run", action="store_true", help="print the planned requests without downloading")
    args = parser.parse_args()

    if not 2 <= args.slots <= MAX_SLOTS_PER_GROUP:
        parser.error(f"--slots must be between 2 and {MAX_SLOTS_PER_GROUP}")
    if not 1 <= args.groups <= MAX_GROUPS:
        parser.error(f"--groups must be between 1 and {MAX_GROUPS}")
    if args.start and not re.fullmatch(r"[0-9]{14}", args.start):
        parser.error("--start must be YYYYmmddHHMMSS")

    if args.start:
        first_slot = datetime.strptime(args.start, SLOT_FORMAT)
    else:
        session = requests.Session()
        with tempfile.SpooledTemporaryFile(max_size=64 * 1024) as pointer:
            meta = fetch(session, LAST_UPDATE_URL, pointer, 16 * 1024)
            if meta["status"] != 200:
                print(json.dumps({"error": f"lastupdate.txt status {meta['status']}"}))
                return 1
            pointer.seek(0)
            text = pointer.read().decode("ascii", errors="replace")
        match = URL_PATTERN.search(text)
        if not match:
            print(json.dumps({"error": "no export URL in lastupdate.txt"}))
            return 1
        filename = match.group(0).rsplit("/", 1)[-1]
        newest = datetime.strptime(filename.split(".")[0], SLOT_FORMAT)
        # Walk backwards so the newest completed group is always included.
        first_slot = newest - (args.groups * args.slots - 1) * SLOT_STEP

    plan = [
        [slot_at(first_slot, group * args.slots + offset) for offset in range(args.slots)]
        for group in range(args.groups)
    ]
    if args.dry_run:
        for slots in plan:
            for slot in slots:
                print(trusted_url(slot, EXPORT_SUFFIX))
                print(trusted_url(slot, MENTIONS_SUFFIX))
        print(json.dumps({"planned_requests": 2 * sum(len(slots) for slots in plan)}))
        return 0

    output = {
        "ran_at_utc": datetime.now(timezone.utc).strftime(SLOT_FORMAT),
        "requested_slots_per_group": args.slots,
        "groups": [],
        "requests": [],
    }
    session = requests.Session()
    for slots in plan:
        events_by_slot: dict[datetime, list[dict]] = {}
        mentions_by_slot: dict[datetime, list[dict]] = {}
        for slot in slots:
            for suffix, reader in ((EXPORT_SUFFIX, read_events), (MENTIONS_SUFFIX, read_mentions)):
                records, meta = reader(session, slot, suffix)
                output["requests"].append({"slot": slot.strftime(SLOT_FORMAT), **meta})
                if suffix == EXPORT_SUFFIX:
                    events_by_slot[slot] = records
                else:
                    mentions_by_slot[slot] = records
                sleep(PAUSE_SECONDS)
            sleep(PAUSE_SECONDS)
        output["groups"].append(summarize_group(slots[0], slots, events_by_slot, mentions_by_slot))

    wire = sum(row.get("bytes", 0) for row in output["requests"])
    expanded = sum(row.get("expanded_bytes", 0) for row in output["requests"])
    output["budget"] = {
        "requests": len(output["requests"]),
        "wire_bytes": wire,
        "expanded_bytes": expanded,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"budget": output["budget"], "output": str(args.output)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
