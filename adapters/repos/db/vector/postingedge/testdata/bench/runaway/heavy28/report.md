# The 28 heaviest searches of the 10M count at ef 160: what they have in common

3 December 2026, untimed. Written by the analysis subagent. Its harness refused to write this file, so the main session saved it at 08:23 from the subagent's final report, condensed. The tables and raw outputs are next to this file: `analysis.out`, `trace.out`, `extra.out`, `extrap.out`, `cap.out`. The main session checked three claims:
- loads = 4 x rounds + 1, on a sample of 10 031 records;
- the share figures over all 10M rows: mean 0.6636; the 28 have median 0.726, and the median top fraction is 0.41 %;
- the comment at `postings.go:267`.

## Answer

All 28 combine two properties. Each is common alone, but together they are rare: 27 of the 28 have both, against 5 of a uniform sample of 1 000 rows.

1. **The 512-bit routing code underestimates their neighbours' distances.**
   - The bias is −0.0125 (median over ranks 160–999), about one routing σ (0.0123).
   - The 768-bit scan code is unbiased on the same vectors (−0.0004).
   - The cause is the code's truncation to 512 of the 768 rotated dimensions, scaled by 768/512, not its 1-bit quantization: the truncation-only bias matches the measured one with r = 0.97 and slope 1.00.
   - These queries carry an unusually large share of their centered, rotated energy in the kept dimensions: 0.726 against a mean of 0.6636 (sd 0.0240, what a random direction gives).
   - Over all 10M rows, every one of the 28 is in the top 9 % of that share (median: top 0.41 %).
2. **Their neighbourhood is flat** (high local intrinsic dimension: 39 against 21).
   - There is no close neighbour: the nearest other vector is at 0.149 (typical 0.110), and there are no duplicates at all.
   - The 1 000 nearest lie within 0.0099 of the 160th (typical 0.016), and 856 vectors fall within d160 + 0.01 (typical 347).

**Why that makes the search heavy.** The stop rule (`disk.go`, `fetchedSearch.run`) compares two estimates: the best routing-code estimate of an unloaded posting, and W, the ef-th best scan-code estimate among the loaded members.
- The flat band puts thousands of vectors within one code error of W, and the bias moves them all one σ lower.
- About 1 300 postings end up ranked under W, and the search loads 92 % of them. Over the 1 140 searches examined, loads ≈ 0.93 × that count (Spearman 0.994).
- 84 % of the heavy searches' loads put no member under W.

**What they are.** Arts and entertainment passages: comedians, bands, films, theatre, actor biographies.

**Rejected:**

| hypothesis | evidence against it |
|---|---|
| duplicates or near duplicates | none within 0.01; no shared result hash |
| recently split postings | posting-id percentile 0.47 against 0.45, p = 0.56; ordinary size |
| distance ties at the ef boundary | no exact ties; it is code error over a narrow band |
| far vectors | 1.05–1.36 × the median distance to the own centroid |
| clustering in insertion order | chi² 95 on 99 degrees of freedom |

**Is it the 1M runaway mechanism?** In part. It is the same inequality: code error wider than the band of distances at the ef radius. But the band is narrow here because the region is flat, not because the query is far from everything. And these searches stop by themselves.

## What the cap costs them at 10M (`cap.out`)

| limit of loads | recall@10 of the 28 |
|---|---|
| none | 0.954 |
| 1 000 | 0.950 |
| 600 | 0.946 |
| 300 | 0.932 |
| 150 | 0.879 |

## 100M (a model, not validated)

- The heavy searches would need about 3 300 loads, and up to about 5 400.
- The 1 720 cap would bind for about 1 in 10 000 normal ef-160 searches: those that load more than about 820 today.
- Each capped search would lose about 0.005–0.01 recall@10.
- At 10M the margin over the heaviest normal search is already only 1.006×.

## Options (to be decided by the user, not measured)

- Keep the cap.
- Remove each query's routing bias before comparing with W, estimated either from its share or from its entry posting. At 10M this would cut the tail about 3.7×, for about 0.02 recall@10 on these queries (a counterfactual).
- Lift the cap only for the searches of inserts.

## Escalated

`postings.go:267` says the capped estimates "stay unbiased". That is true only on average over queries. For a single query the truncation bias has sd 0.0057 and reaches −0.018. It is not a correctness bug (searches stop and find their results), but it is a load pathology plus a wrong comment. Nothing was changed.
