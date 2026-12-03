"""Reproduce the v1.3 research sample from public, local GDELT archive files."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import gzip
from hashlib import sha256
from html import unescape
from itertools import combinations
import json
from math import log, sqrt
from pathlib import Path
import re
import unicodedata
from urllib.parse import urlsplit
from zipfile import ZipFile


WINDOWS = {
    "development": ("20261127130000", "20261129040000"),
    "holdout": ("20261201180000", "20261203061500"),
}
SEED = "gnm-v13-related-followup-v1"
SLOT_FORMAT = "%Y%m%d%H%M%S"
TITLE = re.compile(r"<PAGE_TITLE>([^<]*)</PAGE_TITLE>")
CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\u202a-\u202e\u2066-\u2069]")
STRATA = (
    ("equal_title", 4),
    ("token_neighbors", 4),
    ("trigram_neighbors", 4),
    ("moderate_token_overlap", 4),
    ("same_event_code_place_and_actor", 6),
    ("random", 4),
)
BASELINES = ("exact_url", "exact_title", "same_host_and_title")
SCORES = ("token_jaccard", "token_tfidf", "trigram_tfidf")
EARLIER_CUTOFFS = {"token_jaccard": 0.10, "token_tfidf": 0.30, "trigram_tfidf": 0.20}


def slots(center):
    timestamp = datetime.strptime(center, SLOT_FORMAT)
    return [(timestamp + timedelta(minutes=offset)).strftime(SLOT_FORMAT) for offset in (-15, 0, 15)]


def normalize(title):
    return " ".join(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", title).casefold()))


def trigrams(title):
    padded = f" {title} "
    return [padded[index:index + 3] for index in range(len(padded) - 2)]


def zip_lines(path):
    with ZipFile(path) as archive:
        (member,) = archive.infolist()
        if member.file_size > 160 * 1024 * 1024:
            raise ValueError(f"unexpectedly large archive member in {path}")
        with archive.open(member) as stream:
            for line in stream:
                yield line.decode("utf-8", errors="replace").rstrip("\r\n")


def read_window(root, center):
    articles = {}
    eligible = set()
    for slot in slots(center):
        codes = defaultdict(set)
        for line in zip_lines(root / f"{slot}.export.CSV.zip"):
            fields = line.split("\t")
            if len(fields) < 61:
                continue
            url = fields[60].strip()
            if not url.startswith(("http://", "https://")):
                continue
            eligible.add(url)
            codes_for_url = codes[url]
            # Add one key per named actor. Shared automated codes can retrieve
            # candidates, while the reviewer judges the headlines separately.
            event, place = fields[26], fields[52]
            if event and place and fields[51] in {"3", "4", "5"}:
                for actor in (fields[6], fields[16]):
                    if actor:
                        codes_for_url.add((event, place, actor))

        for line in zip_lines(root / f"{slot}.gkg.csv.zip"):
            fields = line.split("\t", 26)
            if len(fields) != 27:
                continue
            url = fields[4].strip()
            if url not in codes:
                continue
            if url in articles:
                articles[url]["codes"].update(codes[url])
                continue
            field = TITLE.search(fields[26])
            if field:
                title = " ".join(CONTROLS.sub("", unescape(field[1])).split())
                if 0 < len(title) <= 500 and normalize(title):
                    articles[url] = {"title": title, "slot": slot, "codes": codes[url].copy()}
    return articles, len(eligible)


def jaccard(left, right):
    return len(left & right) / len(left | right)


def rank_candidates(articles):
    candidates = defaultdict(list)
    titles = {url: normalize(article["title"]) for url, article in articles.items()}
    words = {url: set(title.split()) for url, title in titles.items()}
    grams = {url: set(trigrams(title)) for url, title in titles.items()}
    for left, right in combinations(sorted(articles), 2):
        pair = (left, right)
        key = sha256("|".join((SEED, *pair)).encode()).hexdigest()
        candidates["random"].append((0, key, pair))
        if titles[left] == titles[right]:
            candidates["equal_title"].append((0, key, pair))
            continue
        word_score = jaccard(words[left], words[right])
        gram_score = jaccard(grams[left], grams[right])
        if word_score >= 0.30:
            candidates["token_neighbors"].append((-word_score, key, pair))
        if gram_score >= 0.25:
            candidates["trigram_neighbors"].append((-gram_score, key, pair))
        if 0.10 <= word_score < 0.30:
            candidates["moderate_token_overlap"].append((0, key, pair))
        if articles[left]["codes"] & articles[right]["codes"]:
            candidates["same_event_code_place_and_actor"].append((0, key, pair))
    return candidates


def select_pairs(root):
    sample = []
    windows = {}
    development_urls = set()
    development_titles = set()
    for split, centers in WINDOWS.items():
        used = set()
        for center in centers:
            articles, eligible = read_window(root, center)
            if split == "development":
                development_urls.update(articles)
                development_titles.update(normalize(article["title"]) for article in articles.values())
            comparable = {
                url: article for url, article in articles.items()
                if split == "development"
                or (url not in development_urls and normalize(article["title"]) not in development_titles)
            }
            candidates = rank_candidates(comparable)
            windows[center] = {
                "split": split,
                "slots": slots(center),
                "event_urls": eligible,
                "titled_urls": len(articles),
                "eligible_titled_urls": len(comparable),
                "candidates_before_sampling": {name: len(candidates[name]) for name, _ in STRATA},
            }
            for stratum, quota in STRATA:
                accepted = 0
                for _, key, urls in sorted(candidates[stratum]):
                    if used.intersection(urls):
                        continue
                    used.update(urls)
                    sample.append({
                        "id": key[:12],
                        "split": split,
                        "window": center,
                        "stratum": stratum,
                        "urls": list(urls),
                        "titles": [articles[url]["title"] for url in urls],
                        "slots": [articles[url]["slot"] for url in urls],
                    })
                    accepted += 1
                    if accepted == quota:
                        break
    return sorted(sample, key=lambda row: (row["split"], row["id"])), windows, development_titles


def tfidf(corpus, read_terms):
    frequency = Counter(term for title in corpus for term in set(read_terms(title)))
    return {term: log((1 + len(corpus)) / (1 + count)) + 1 for term, count in frequency.items()}


def cosine(left, right, read_terms, idf):
    first, second = [
        {term: count * idf[term] for term, count in Counter(read_terms(title)).items() if term in idf}
        for title in (left, right)
    ]
    denominator = sqrt(sum(value ** 2 for value in first.values()) * sum(value ** 2 for value in second.values()))
    score = sum(value * second.get(term, 0) for term, value in first.items()) / denominator if denominator else 0.0
    return round(min(1.0, score), 6)


def measure(rows, method, threshold):
    counts = Counter()
    for row in rows:
        actual = row["label"]
        if actual not in {"same", "different"}:
            continue
        if row["scores"][method] >= threshold:
            counts["tp" if actual == "same" else "fp"] += 1
        else:
            counts["fn" if actual == "same" else "tn"] += 1
    tp, fp, tn, fn = (counts[name] for name in ("tp", "fp", "tn", "fn"))
    return {
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "precision": round(tp / (tp + fp), 4) if tp + fp else None,
        "recall": round(tp / (tp + fn), 4) if tp + fn else None,
        "f1": round(2 * tp / (2 * tp + fp + fn), 4) if 2 * tp + fp + fn else None,
    }


def score_sample(sample, corpus, labels):
    word_idf = tfidf(corpus, str.split)
    gram_idf = tfidf(corpus, trigrams)
    for row in sample:
        left, right = map(normalize, row["titles"])
        url_a, url_b = row["urls"]
        row.update(labels[row["id"]])
        row["scores"] = {
            "exact_url": int(url_a == url_b),
            "exact_title": int(left == right),
            "same_host_and_title": int(left == right and urlsplit(url_a).hostname == urlsplit(url_b).hostname),
            "token_jaccard": round(jaccard(set(left.split()), set(right.split())), 6),
            "token_tfidf": cosine(left, right, str.split, word_idf),
            "trigram_tfidf": cosine(left, right, trigrams, gram_idf),
        }
    development = [row for row in sample if row["split"] == "development"]
    holdout = [row for row in sample if row["split"] == "holdout"]
    develop_storylines = {story for row in development for story in row["storylines"]}
    holdout_storylines = {
        story for row in holdout if row["label"] != "excluded" for story in row["storylines"]
    }
    if develop_storylines & holdout_storylines:
        raise ValueError("development storylines must be excluded from held-out scoring")
    results = {}
    for method in (*BASELINES, *SCORES):
        threshold = 1.0
        if method in SCORES:
            qualifying = []
            for tenth in range(1, 11):
                cutoff = tenth / 10
                result = measure(development, method, cutoff)
                if result["tp"] + result["fp"] >= 3 and result["precision"] >= 0.90:
                    qualifying.append((result["recall"], -cutoff))
            threshold = -max(qualifying)[1] if qualifying else None
        results[method] = {"threshold": threshold}
        if threshold is not None:
            results[method]["development"] = measure(development, method, threshold)
            if holdout:
                results[method]["holdout"] = measure(holdout, method, threshold)
    return results


def inspect_gsg(sample, root):
    by_pair = {tuple(row["urls"]): row for row in sample}
    for row in sample:
        row["observed_gsg_score"] = None
    probes = {}
    for center in (center for centers in WINDOWS.values() for center in centers):
        timestamp = datetime.strptime(center, SLOT_FORMAT)
        for offset in (-14, -13, 1, 2, 16, 17, 31, 32):
            minute = (timestamp + timedelta(minutes=offset)).strftime(SLOT_FORMAT)
            path = root / f"{minute}.gsg.json.gz"
            probes[minute] = path.exists()
            if not probes[minute]:
                continue
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                for line in stream:
                    edge = json.loads(line)
                    urls = tuple(sorted((edge["fromUrl"].strip(), edge["toUrl"].strip())))
                    if urls not in by_pair:
                        continue
                    row = by_pair[urls]
                    score = edge["simScore"]
                    if row["observed_gsg_score"] is None or score > row["observed_gsg_score"]:
                        row["observed_gsg_score"] = score
    return probes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archives", type=Path, help="directory with Events and GKG ZIPs")
    parser.add_argument("--labels", type=Path, help="labeled sample JSON from the report")
    parser.add_argument("--review", choices=("development", "holdout"))
    parser.add_argument("--development-only", action="store_true")
    parser.add_argument("--gsg", action="store_true", help="overlay available archived GSG edges after sampling")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    sample, windows, corpus = select_pairs(args.archives)
    if args.development_only:
        sample = [row for row in sample if row["split"] == "development"]
    if args.review:
        output = [
            {"id": row["id"], "titles": row["titles"], "urls": row["urls"]}
            for row in sample if row["split"] == args.review
        ]
    else:
        output = {"seed": SEED, "windows": windows, "development_unique_titles": len(corpus)}
        if args.labels:
            labeled_rows = json.loads(args.labels.read_text(encoding="utf-8"))["pairs"]
            labels = {
                row["id"]: {key: row[key] for key in ("label", "evidence", "storylines")}
                for row in labeled_rows
            }
            if {row["id"] for row in sample} != set(labels):
                raise ValueError("selected pairs do not match labeled pairs")
            output["results"] = score_sample(sample, corpus, labels)
            output["earlier_cutoffs_applied_to_current_scores"] = {
                method: {
                    "threshold": cutoff,
                    **{
                        split: measure(
                            [row for row in sample if row["split"] == split], method, cutoff
                        )
                        for split in WINDOWS if any(row["split"] == split for row in sample)
                    },
                }
                for method, cutoff in EARLIER_CUTOFFS.items()
            }
        if args.gsg:
            output["gsg_files_available"] = inspect_gsg(sample, args.archives)
        output["pairs"] = sample
    args.output.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
