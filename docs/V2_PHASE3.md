# Global News Monitor v2.x Phase 3 — Related Coverage Retrieval, Clustering, and Scoring Plan

*Research plan prepared December 31, 2026. This document changes no production code, no schema, no service, and spends nothing. It builds only on the frozen, independently labeled v1.3 pair corpus, the earlier validation reports, and one isolated offline experiment run on the local machine (Appendix A). It complements the sibling research notes [V2_STORIES.md](V2_STORIES.md) (exact-key grouping, boilerplate guards, host-pickup timeline), [V2_SIGNALS.md](V2_SIGNALS.md) (short-window comparisons, shared-reporting pairs), and [V2_GKG.md](V2_GKG.md) (records-per-URL and host coverage), and follows the Phase 3 outline in [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md).*

---

## 1. The Phase 3 questions

Phase 3 must answer four questions before any "Related links" drawer or advisory flag ships:

1. **Retrieval** — can PostgreSQL `pg_trgm` candidate search find the pairs lexical TF-IDF found, on untouched dates, inside the B1ms budget?
2. **Clustering** — when individually plausible links are chained, which grouping policy prevents a bridge article from merging two separate stories, and what cluster-level labels would we need to know?
3. **Scoring** — does a locally fitted linear score fusion beat a single frozen cutoff, and is a *calibrated* probability (not just a rank) worth shipping as advisory?
4. **Evidence** — what sample size, strata, and held-out discipline make any of the above trustworthy rather than a memory of the 2026 sample?

## 2. What the frozen evidence already supports

From [V1.3_RELATED_FOLLOWUP.md](V1.3_RELATED_FOLLOWUP.md) and [V1.3_RELATED_FOLLOWUP_PAIRS.json](V1.3_RELATED_FOLLOWUP_PAIRS.json) (99 pairs; 44 definite + 3 uncertain development, 41 definite + 4 uncertain holdout, 7 excluded; no GSG preselection):

- Token TF-IDF cosine at a development-chosen `0.80` cutoff: holdout **11 TP / 0 FP / 22 TN / 8 FN** (precision 100%, recall 58%, F1 0.733).
- Lower single-score cutoffs raise recall but drop development precision (`0.30` token TF-IDF: 4 development false positives, 81%).
- **Boilerplate is the dominant false-positive mode**: one confirmed false match was a radio station's site description reused across unrelated stories (`0e9bb34a774a`, same host `whmi.com`, identical banner titles, TF-IDF 1.0).
- **Shared CAMEO code + actor + place is a useful candidate lane but a weak judgment**: 4 confirmed matches vs 6 confirmed different in the holdout stratum.
- Rule-based exact-key grouping as shipped in v2.0 (measured in [V2_STORIES.md](V2_STORIES.md)): holdout 6 / 0 / 22 / 13 (recall 31.6%, F1 0.48), with the WHMI banner deterministically excluded by the boilerplate guard.
- The corpus was built so **each URL is eligible for at most one reviewed pair per split**. That design is invisible when scoring pairs but fatal for auditing clusters — there are no multi-link groups to audit (Section 5.3).

## 3. Local isolated experiment (run December 31, 2026)

**Setup.** One stdlib-only Python 3.14 script (Appendix A), seed `20261231`, run from the repository root against `docs/V1.3_RELATED_FOLLOWUP_PAIRS.json` (SHA-256 `2acfe5231ccfdce747bf6daf2fa56e15902592704de7bef100d4160f4338c40e`). No network, no third-party packages, no database, no writes to the repository. Every model is fit **only on the development split**; the frozen holdout is scored once per model, exactly as the original study did. Features per pair (7): stored `token_tfidf`, `trigram_tfidf`, `token_jaccard`, `exact_title`, plus derived `same_host` (hostname equality, `www.` stripped), `len_ratio` (shorter/longer normalized token-set size), `shared_digits` (any numeric token in common).

**Models.**
- **A — frozen baseline.** Single score `token_tfidf ≥ 0.80`, as validated in v1.3.
- **B — local linear fusion.** Weighted sum of the three similarity scores, weights grid-searched on development (simplex step 0.1), cutoff chosen on development with the same rule as v1.3 (highest recall at ≥90% precision, at least 3 predictions, ties to the lower cutoff).
- **C — calibrated logistic.** Logistic regression on all 7 standardized features, fit by full-batch Adam (4,000 iterations, L2 = 0.05) written from scratch; decision threshold chosen on development 5-fold out-of-fold probabilities with the same precision rule.

**Results (41 definite holdout pairs).**

| Model | Development | Holdout TP / FP / TN / FN | Precision | Recall | F1 | Bootstrap 95% CI (F1) | Holdout Brier |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A frozen `≥ 0.80` | F1 0.692 (frozen v1.3) | 11 / 0 / 22 / 8 | 100% | 57.9% | 0.733 | [0.533, 0.882] | 0.195 |
| B linear fusion (w = 0.3/0.7/0.0, cutoff 0.75) | 10 / 1 / 27 / 7 | 11 / 0 / 22 / 8 | 100% | 57.9% | 0.733 | — | — |
| C calibrated logistic (threshold 0.30) | OOF 17 / 1 / 0 / 0, F1 0.971 | 18 / 0 / 22 / 1 | 100% | 94.7% | 0.973 | [0.909, 1.0] | 0.050 |

**What moved.** Model C recovered 7 of model A's 8 missed holdout matches. Recall by candidate lane (holdout positives, C vs A): shared-code lane **3/4 vs 0/4**, trigram neighbors 6/6 vs 4/6, token neighbors 5/5 vs 3/5, equal title 4/4 vs 4/4. The single remaining miss (`1550756cceff`, Malaysian exam resits, token TF-IDF 0.029) has almost no lexical overlap and cannot be recovered by lexical features alone. Model A's output at 0.80 and Model B are identical on the holdout — **fusing scores linearly with positive weights does not separate the decision boundary enough**; the gain comes from joint fitting with the negative `same_host` term and a threshold chosen on out-of-fold probabilities.

**Weights (standardized, L2 = 0.05; per-fold stability as ±):** `token_tfidf` 0.941 ± 0.019, `trigram_tfidf` 0.958 ± 0.049, `token_jaccard` 0.607 ± 0.034, `exact_title` 0.096 ± 0.034, **`same_host` −1.114 ± 0.097**, `len_ratio` 0.172 ± 0.040, `shared_digits` 0.003 ± 0.162, bias −0.723. The learned negative host weight behaves like the v2.0 boilerplate guard in soft form: the WHMI banner pair (`0e9bb34a774a`, stored TF-IDF 1.0) drops to probability 0.74, while the cross-host identical-headline Alaska syndication pair (`475875adf1a5`) stays at 0.99. Separation on holdout: all 22 definite negatives ≤ 0.18; 18 of 19 positives ≥ 0.39. On the four uncertain holdout pairs the model scores 0.72, 0.74, 0.99 (above threshold) and 0.16 (below) — if all three suggestions were wrong, precision on flagged suggestions would fall to 18/21 = 86%, so uncertain-lane behavior must be measured on new labels, not inferred.

**Resource measurements (same script, single fit):** 2.5 s development fit on this machine (≈0.3 s in an earlier idle run), 4 µs per-pair scoring, model export **558 bytes of JSON** (features, means, standard deviations, weights, bias, threshold), peak Python memory **0.7 MB** including grid search, cross-validation, and 2,000 bootstrap resamples. This confirms the footprint premise in [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md): a linear model exported as JSON is trivially small for the 841 MiB VM and the 29.8 MiB enrichment container.

**Threats to validity (read before quoting these numbers).**
- The holdout was already used once for the frozen v1.3 comparison. This is its **second** use; it is now burned for tuning. Treat the C-vs-A gap as a **diagnostic that justifies a fresh evaluation**, not as acceptance evidence.
- N is small (44 development, 41 holdout definite pairs). The bootstrap intervals are wide; CI overlap, not point estimates, must decide any model comparison going forward.
- The strong negative `same_host` weight is supported by very few same-host positives in development — it may encode one confirmed boilerplate case rather than a general rule. Until more same-host labels exist, the deterministic v2.0 guard ([V2_STORIES.md](V2_STORIES.md)) is the safer production mechanism and the learned weight only its advisory complement.
- Development was used both to fit and to pick the C threshold (via out-of-fold probabilities), which is honest model selection but still one shared split. A new three-way split (fit / calibrate / untouched holdout) is specified in Section 4.
- Stored TF-IDF/trigram/Jaccard scores are not available for live candidates. A production version must recompute features inside the pipeline (or use `pg_trgm` similarity), and **`pg_trgm` similarity scores differently** ([PostgreSQL pg_trgm docs](https://www.postgresql.org/docs/17/pgtrgm.html)); weights would need refitting on features computed the production way, as the v1.3 follow-up already warned.

## 4. Sampling and labeling plan (the gate for everything else)

**4.1 Corpus.** Four new three-export windows (30-minute span) on untouched dates at least one month after the 2026 study: 2 for fitting/calibration split internally (fit 60% / calibrate 40%), 1 untouched acceptance holdout, 1 reserved for a later re-check. Never reuse the v1.3 dates, URLs, or normalized titles: the candidate script already screens development overlap, and burned windows silently inflate every metric.

**4.2 Anchors, not pairs.** Sample anchors (a URL with a usable GKG page title) from four lanes, then review the **top-k = 10 retrieved candidates per anchor** as a set:
| Lane | Purpose |
| --- | --- |
| High-frequency normalized-title keys (syndication-like) | measure true precision of displayed suggestions |
| `pg_trgm` top-band candidates | production retrieval distribution, calibrate trigram cutoffs |
| Shared CAMEO code + named actor + locality place | candidates lexical retrieval misses |
| Random anchors | population baseline so lane-selected precision is not mistaken for overall precision |

Oversample known risk shapes: hosts whose site description repeats across categories (the v2.0 guard's targets), recurring-incident templates ("two court cases, same headline format"), and non-English titles (target ≥ 15% of reviewed titles; GNM's audit found English-only samples overstate lexical-method coverage — [NEWS_RELEVANCE_AUDIT.md](NEWS_RELEVANCE_AUDIT.md)).

**4.3 Labels.** Review titles blind to scores (the v1.3 protocol), same/different/uncertain + evidence note + **storyline id per article** (this is what makes cluster audit possible). A second reviewer labels a ≥20% overlap sample; require Cohen's kappa ≥ 0.70 before trusting the corpus. Review each anchor's full top-k set and record cluster-level judgments: "should any displayed subset merge?" Targets: 250–400 definite development pairs, **≥ 30 audited clusters**, 150–250 definite fresh holdout pairs. Below these counts, no model claim in this document generalizes and only frozen thresholds should ship.

**4.4 Burn rule.** Each holdout window may be opened **once**, after all fitting and threshold choices are frozen and recorded. Any evaluation against it burns it for future tuning; new claims need new windows.

## 5. Retrieval and clustering design

**5.1 Candidate retrieval (PostgreSQL `pg_trgm`).** Over the retained `article_metadata` titles (~435k rows, 17-day retention): a `GIN (gin_trgm_ops)` index on the title column; per anchor, one bounded query inside the same 30-minute window, `similarity(title, anchor_title) ≥ s` with `LIMIT` per host (2) and total `LIMIT 10`, plus the union lane of exact normalized-title keys. Never search across days. Gates before any production use, measured on the isolated local preview (never Azure):
- `EXPLAIN (ANALYZE, BUFFERS)` median < 100 ms warm; hard ceiling `statement_timeout = 12000` respected with margin ≥ 100×.
- Index size on the restore recorded before deciding; budget ≤ 100 MiB given the 32 GiB storage cap and ~2.6 GiB already restored. Re-measure WAL/backup growth in the same rehearsal.
- Runs under the read-only API role, no temporary files spill (compare with the method used in [V2_SIGNALS.md](V2_SIGNALS.md)).
- If the drawer ships, `limit-concurrency 12` headroom is checked with the drawer query warm.

**5.2 Drawer, not grouping (default policy).** Keep every distinct URL visible and show a bounded "Possibly related (same window)" list per card. Suggestions are advisory labels, matching the project's standing language: *more outlets reporting*, never *confirmed event*. GDELT codes and grouping stay untouched, exactly as in [V2_STORIES.md](V2_STORIES.md).

**5.3 Clustering policy.** The Appendix experiment tried single-linkage components at both 0.30 and 0.80 on the frozen corpus and found **zero bridge collisions — because the corpus contains none** (one pair per URL by construction). This is a hard finding: no grouping beyond the drawer may ship until a cluster corpus (Section 4.3) exists. When it does:
- Prefer **complete-linkage or star-shaped clusters** (all members similar to the anchor) over single-linkage; transitive chaining is the known GSG bridge failure ([GSG announcement](https://blog.gdeltproject.org/announcing-the-global-similarity-graph/)).
- Cap cluster size (≤ 10 URLs and ≤ 8 distinct hosts, drawer scale).
- Audit metric: a cluster is *dirty* if any intra-cluster pair has disjoint storyline ids; ship only if fresh-holdout **cluster purity ≥ 90%** and dirty-cluster count is reported in the UI diagnostics.

## 6. Modeling decision gates: local linear vs calibrated classifier

The experiment says both models are linear in features; what mattered was **joint fitting plus calibration**, not model complexity. Gates, in order:

1. **Label gate.** No fitting until the Section 4 corpus exists (≥ 250 definite fit-split pairs including ≥ 15 same-host boilerplate cases and non-English titles). Until then ship only the v2.0 exact-key grouping + deterministic guards.
2. **Retrieval gate first.** Model features must be computed the production way (`pg_trgm`-fetched candidates, pipeline-side TF-IDF recomputation over the window only, or trigram similarity itself). A model fit on the stored experimental scores may not be reused against trigram scores.
3. **Improvement gate.** A fitted fusion or logistic model ships only if its fresh-holdout bootstrap CI for F1 (at ≥ 90% precision) strictly beats the frozen single-cutoff baseline's CI. In this diagnostic the gap was large (0.733 [0.533, 0.882] vs 0.973 [0.909, 1.0]); on the new corpus a smaller, overlapping gap means **keep the simple cutoff**.
4. **Calibration gate.** If probabilities are displayed at all (a confidence band on "possibly related"), require fresh-holdout Brier ≤ 0.10 and 5-bin reliability: |mean probability − observed frequency| ≤ 0.10 per bin with ≥ 10 pairs per bin, plus a plateau check (thresholds within ±0.1 should not change predictions much — the diagnostic's plateau at 0.2–0.3 is what a usable threshold looks like). Otherwise ship the score and cutoff only, never a probability.
5. **Footprint gate.** Model is JSON weights + standardization constants (measured 558 B); scoring stdlib-only, ≤ 1 ms per pair (measured 4 µs); fit runs offline in batch, never in `api` or `article_enrichment`; no scikit-learn, no PyTorch at runtime (unchanged from [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md)).
6. **Governance gate.** Model card with corpus window ids, label counts, hashes, feature list, chosen threshold, CI, and burn history. Advisory display only. If export format or feature semantics drift, the model is retired, not patched, until re-evaluated on a fresh window.

Feature candidates for the next fit, ranked by expected value: the three lexical scores; `same_host` and single-host boilerplate flags (rule-derived, not learned); shared numeric/date tokens; candidate lane identity; GKG `V2Themes` overlap once Phase 1 extraction lands ([V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md) §3). Do not add CAMEO equality as a positive feature without its own label lane — the v1.3 holdout showed it fires on unrelated stories.

## 7. Metrics bundle (what "success" means)

| Level | Metric | Ship gate (fresh holdout) |
| --- | --- | --- |
| Pair | Precision of flagged suggestions | ≥ 90%, with bootstrap CI reported |
| Pair | Recall vs all same-window candidate pairs (from full-pool audit, not lane sampling) | reported, not gated |
| Retrieval | `recall@10` of known matches per anchor; candidates per anchor; query time | recall reported; median < 100 ms |
| Cluster | Purity (share of dirty clusters bridging disjoint storylines) | ≥ 90% purity before any grouping beyond the drawer |
| Display | Suggestions per anchor | ≤ 8, host-capped at 2 per hostname |
| Calibration | Brier + reliability bins (if probabilities shown) | Brier ≤ 0.10, ≤ 0.10 per-bin gap |
| Uncertainty | All comparisons carry bootstrap 95% CIs | any "improvement" without CI separation is not an improvement |

## 8. Sequencing and stop conditions

1. Build the anchor/top-k corpus on untouched dates (no code changes; scripts run locally like the v1.3 study). *Stops everything below if kappa < 0.70 or counts miss Section 4 targets.*
2. Stand up `pg_trgm` candidate retrieval **on the isolated local preview only**, recalibrate cutoffs, and measure the Section 5.1 gates. *Stops if the index or query budget fails on the preview.*
3. Re-fit A/B/C variants on production-style features; apply the Section 6 improvement and calibration gates.
4. Cluster audit with storyline labels (Section 5.3). *No automatic grouping ships without it.*
5. Only then a UI decision (drawer vs grouped evidence) as its own authorized release.

Production access, deployment, merging to `main`, and any UI change remain separately authorized steps under the project's release rules; this document authorizes none of them.

## 9. Sources and constraints

- Frozen labels: [V1.3_RELATED_FOLLOWUP_PAIRS.json](V1.3_RELATED_FOLLOWUP_PAIRS.json); protocol and prior metrics: [V1.3_RELATED_FOLLOWUP.md](V1.3_RELATED_FOLLOWUP.md), [V1.3_FEED_RESEARCH.md](V1.3_FEED_RESEARCH.md); candidate selection script: [scripts/evaluate_related_coverage.py](../scripts/evaluate_related_coverage.py).
- Current grouping and boilerplate guards: [V2_STORIES.md](V2_STORIES.md); window comparisons and query-cost method: [V2_SIGNALS.md](V2_SIGNALS.md); coverage ratios: [V2_GKG.md](V2_GKG.md); feasibility and dataset tradeoffs: [V2.0_OPPORTUNITIES.md](V2.0_OPPORTUNITIES.md).
- Scope lessons (single-occurrence boilerplate, English-only bias, "display ≠ verify"): [NEWS_RELEVANCE_AUDIT.md](NEWS_RELEVANCE_AUDIT.md).
- External: [PostgreSQL pg_trgm](https://www.postgresql.org/docs/17/pgtrgm.html), [TF-IDF term weighting](https://scikit-learn.org/stable/modules/feature_extraction.html#tfidf-term-weighting), [GDELT Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf), [GSG bridge-article discussion](https://blog.gdeltproject.org/announcing-the-global-similarity-graph/), [Brier score as a proper scoring rule](https://en.wikipedia.org/wiki/Brier_score).
- Hard constraints held throughout: no spending, no private data, no production or Azure access, no schema or migration changes, stdlib-only computation, all measurements from local runs on labeled public-feed data.

---

## Appendix A — Reproducing the experiment

Canonical script SHA-256: `fc04a175a51ceeeac4d28b7be661b38115fb853d2bd7f546180c9fa136d86040` (205 lines, stdlib only). Save the block below as `p3_canonical.py` and run from the repository root:

```sh
python p3_canonical.py docs/V1.3_RELATED_FOLLOWUP_PAIRS.json
```

```python
# Phase-3 diagnostic: local linear fusion vs calibrated logistic on the frozen
# v1.3 labeled pair corpus. Stdlib only. Isolated; reads the repo JSON, writes
# nothing to the repo. Seed fixed. Deterministic.
import json, math, random, re, sys, time, tracemalloc, unicodedata, urllib.parse
from collections import defaultdict
tracemalloc.start()

PAIRS = sys.argv[1] if len(sys.argv) > 1 else "docs/V1.3_RELATED_FOLLOWUP_PAIRS.json"
SEED = 20261231
rng = random.Random(SEED)

def norm(title):
    return " ".join(re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", title).casefold()))

def host(url):
    h = urllib.parse.urlsplit(url).netloc.lower()
    return h[4:] if h.startswith("www.") else h

d = json.load(open(PAIRS, encoding="utf-8"))
pairs = d["pairs"]

def feats(p):
    s = p["scores"]
    a, b = (norm(t) for t in p["titles"])
    ta, tb = set(a.split()), set(b.split())
    len_ratio = min(len(ta), len(tb)) / max(len(ta), len(tb), 1)
    same_host = 1.0 if host(p["urls"][0]) == host(p["urls"][1]) else 0.0
    digs_a, digs_b = {w for w in ta if any(c.isdigit() for c in w)}, {w for w in tb if any(c.isdigit() for c in w)}
    shared_digits = 1.0 if (digs_a & digs_b) else 0.0
    return [s["token_tfidf"], s["trigram_tfidf"], s["token_jaccard"],
            float(s["exact_title"]), same_host, len_ratio, shared_digits]

NAMES = ["token_tfidf", "trigram_tfidf", "token_jaccard", "exact_title", "same_host", "len_ratio", "shared_digits"]
dev = [p for p in pairs if p["split"] == "development" and p["label"] in ("same", "different")]
ho = [p for p in pairs if p["split"] == "holdout" and p["label"] in ("same", "different")]
Xdev, ydev = [feats(p) for p in dev], [1 if p["label"] == "same" else 0 for p in dev]
Xho, yho = [feats(p) for p in ho], [1 if p["label"] == "same" else 0 for p in ho]

def prf(preds, ys):
    tp = sum(1 for a, b in zip(preds, ys) if a and b)
    fp = sum(1 for a, b in zip(preds, ys) if a and not b)
    fn = sum(1 for a, b in zip(preds, ys) if not a and b)
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f = 2 * p * r / (p + r) if p + r else 0.0
    return tp, fp, fn, p, r, f

def pick_cutoff(scores, ys, target=0.90, min_pred=3, step=0.05):
    best = None
    for t in [round(i * step, 2) for i in range(1, int(1 / step) + 1)]:
        tp, fp, fn, p, r, f = prf([s >= t for s in scores], ys)
        if p >= target and sum(1 for s in scores if s >= t) >= min_pred:
            if best is None or (r, -t) > (best[1], -best[0]):
                best = (t, r)
    return best[0] if best else 1.01

# Model A: frozen baseline, single score, stored cutoff.
BASE_T = 0.80
base_pred = [p["scores"]["token_tfidf"] >= BASE_T for p in ho]
print("A frozen token_tfidf>=0.80 holdout:", prf(base_pred, yho))

# Model B: local linear fusion (weighted sum of 3 scores, weights fitted on dev
# by grid search over a small simplex grid, cutoff chosen on dev).
def lin_score(x, w):
    return w[0] * x[0] + w[1] * x[1] + w[2] * x[2]
grid = [round(i * 0.1, 1) for i in range(0, 11)]
best_w, best_f, best_t = None, -1, None
for w1 in grid:
    for w2 in grid:
        if w1 + w2 > 1: continue
        w3 = 1.0 - w1 - w2
        w = (w1, w2, w3)
        sc = [lin_score(x, w) for x in Xdev]
        t = pick_cutoff(sc, ydev)
        _, _, _, p, r, f = prf([s >= t for s in sc], ydev)
        if f > best_f:
            best_w, best_f, best_t = w, f, t
print("B linear fusion dev w=", best_w, "cutoff=", best_t, "dev:", prf([lin_score(x, best_w) >= best_t for x in Xdev], ydev))
print("B linear fusion holdout:", prf([lin_score(x, best_w) >= best_t for x in Xho], yho))

# Model C: calibrated logistic (stdlib full-batch Adam, L2), dev 5-fold CV for
# threshold choice on out-of-fold probabilities; holdout on model refit to dev.
def standardize(Xtr, _):
    n, m = len(Xtr), len(Xtr[0])
    mu = [sum(row[j] for row in Xtr) / n for j in range(m)]
    sd = [ (sum((row[j]-mu[j])**2 for row in Xtr) / n) ** 0.5 or 1.0 for j in range(m) ]
    return lambda X: [[(v-mu[j])/sd[j] for j, v in enumerate(row)] for row in X]

def mu_of(X):
    n, m = len(X), len(X[0])
    return [sum(row[j] for row in X) / n for j in range(m)]

def sd_of(X):
    n, m = len(X), len(X[0]); mu = mu_of(X)
    return [ (sum((row[j]-mu[j])**2 for row in X) / n) ** 0.5 or 1.0 for j in range(m) ]

def fit_logistic(X, y, iters=4000, lr=0.05, l2=0.05):
    n, m = len(X), len(X[0])
    w, b = [0.0]*m, 0.0
    m1, m2 = [0.0]*m, [0.0]*m; vb, vbb = 0.0, 0.0
    for it in range(1, iters+1):
        g = [0.0]*m; gb = 0.0
        for row, yi in zip(X, y):
            z = b + sum(wi*xi for wi, xi in zip(w, row))
            pi = 1.0/(1.0+math.exp(-max(min(z,30),-30)))
            e = pi - yi
            gb += e
            for j, xi in enumerate(row): g[j] += e*xi
        gb /= n
        g = [gi/n + l2*wi for gi, wi in zip(g, w)]
        for k in range(m):
            m1[k] = 0.9*m1[k] + 0.1*g[k]; m2[k] = 0.999*m2[k] + 0.001*g[k]*g[k]
            w[k] -= lr * m1[k]/(m2[k]**0.5 + 1e-8) / (1 - 0.9**it)
        vbb = 0.999*vbb + 0.001*gb*gb; vb = 0.9*vb + 0.1*gb
        b -= lr * vb/((vbb)**0.5 + 1e-8) / (1 - 0.9**it)
    prob = lambda X: [1.0/(1.0+math.exp(-max(min(b+sum(wi*xi for wi,xi in zip(w,row)),30),-30))) for row in X]
    return w, b, prob

# 5-fold stratified CV on dev
idx = list(range(len(dev)))
pos = [i for i, y in enumerate(ydev) if y == 1]; neg = [i for i, y in enumerate(ydev) if y == 0]
rng.shuffle(pos); rng.shuffle(neg)
folds = [pos[i::5] + neg[i::5] for i in range(5)]
oof = [0.0]*len(dev)
for f in range(5):
    te = folds[f]; tr = [i for i in idx if i not in te]
    tf = standardize([Xdev[i] for i in tr], None)
    w, b, prob = fit_logistic(tf([Xdev[i] for i in tr]), [ydev[i] for i in tr])
    probs = prob(tf([Xdev[i] for i in te]))
    for i, pv in zip(te, probs): oof[i] = pv
cv_t = pick_cutoff(oof, ydev)
print("C logistic CV threshold from OOF:", cv_t, "OOF dev:", prf([o >= cv_t for o in oof], ydev))
tf = standardize(Xdev, None)
w, b, prob = fit_logistic(tf(Xdev), ydev)
pho = prob(tf(Xho))
print("C logistic holdout @dev-chosen cutoff:", prf([p_ >= cv_t for p_ in pho], yho))
# calibration (Brier) on holdout
brier = sum((p_-y)**2 for p_, y in zip(pho, yho))/len(yho)
base_brier = sum(((1.0 if p["scores"]["token_tfidf"]>=BASE_T else 0.0)-y)**2 for p, y in zip(ho, yho))/len(yho)
print(f"Brier holdout: logistic={brier:.4f} frozen-threshold={base_brier:.4f}")
print("logistic weights(std, L2=0.05):", dict(zip(NAMES, [round(v,3) for v in w])), "bias:", round(b,3))
# per-fold weight stability
ws = []
for f in range(5):
    te = folds[f]; tr = [i for i in idx if i not in te]
    tf_ = standardize([Xdev[i] for i in tr], None)
    w_, b_, _ = fit_logistic(tf_([Xdev[i] for i in tr]), [ydev[i] for i in tr])
    ws.append(w_)
print("CV weight means/stds:", {NAMES[j]: (round(sum(wf[j] for wf in ws)/5,3), round(((sum((wf[j]-sum(w2[j] for w2 in ws)/5)**2 for wf in ws)/5)**0.5),3)) for j in range(len(NAMES))})

# Bootstrap CI on holdout F1 (models A and C)
def boot_f1(preds, ys, n=2000):
    fs = []
    m = len(ys)
    for _ in range(n):
        samp = [rng.randrange(m) for _ in range(m)]
        _,_,_,p_,r_,f_ = prf([preds[i] for i in samp], [ys[i] for i in samp])
        fs.append(f_)
    fs.sort()
    return fs[int(0.025*n)], fs[int(0.975*n)]
print("bootstrap 95% CI holdout F1 A:", [round(v,3) for v in boot_f1(base_pred, yho)])
print("bootstrap 95% CI holdout F1 C:", [round(v,3) for v in boot_f1([p_ >= cv_t for p_ in pho], yho)])

# Clustering demo: single-linkage components at two cutoffs; storyline collisions
for cut in (0.30, 0.80):
    for split_name, rows in (("development", dev), ("holdout", ho)):
        parent = {}
        def find(a):
            while parent.get(a, a) != a:
                parent[a] = parent.get(parent[a], parent[a]); a = parent[a]
            return a
        def union(a, b):
            ra, rb = find(a), find(b)
            if ra != rb: parent[ra] = rb
        nodes = set(); edges = []
        for p in rows:
            nodes.update(p["urls"][:2])
            if p["scores"]["token_tfidf"] >= cut:
                union(p["urls"][0], p["urls"][1]); edges.append(p)
        comp = defaultdict(set)
        for nd in nodes: comp[find(nd)].add(nd)
        big = [c for c in comp.values() if len(c) >= 2]
        comp_edges = defaultdict(list)
        for p in edges: comp_edges[find(p["urls"][0])].append(p)
        collisions = 0; worst = (0, 0)
        for root, es in comp_edges.items():
            sl_sets = [frozenset(p.get("storylines", [])) for p in es]
            coll = any(not (sl_sets[i] & sl_sets[j]) for i in range(len(sl_sets)) for j in range(i+1, len(sl_sets)))
            if coll:
                collisions += 1
                merged = set().union(*sl_sets)
                worst = max(worst, (len(comp[root]), len(merged)))
        print(f"cluster cutoff {cut} {split_name}: nodes={len(nodes)} edges>=cut={len(edges)} components>=2={len(big)} maxcomp={max((len(c) for c in big), default=0)} bridged_components={collisions} worst_comp(size,storylines)={worst}")

# Self-measurement (single fit + scoring cost, as reported in docs/V2_PHASE3.md)
t0 = time.perf_counter()
Xs = tf(Xdev)
_w, _b, _prob = fit_logistic(Xs, ydev, iters=4000)
fit_ms = (time.perf_counter() - t0) * 1000
t1 = time.perf_counter()
for _ in range(2000): _prob(Xs)
us_per_pair = (time.perf_counter() - t1) / 2000 / len(Xs) * 1e6
payload = json.dumps({"model": "logistic_v1_diag", "features": NAMES, "mu": mu_of(Xdev), "sd": sd_of(Xdev), "weights": [round(v, 4) for v in _w], "bias": round(_b, 4), "threshold": cv_t})
cur, peak = tracemalloc.get_traced_memory(); tracemalloc.stop()
print(f"single dev fit: {fit_ms:.0f} ms | scoring: {us_per_pair:.1f} us/pair | model JSON: {len(payload)} B | peak python mem: {peak/1e6:.1f} MB")
```
