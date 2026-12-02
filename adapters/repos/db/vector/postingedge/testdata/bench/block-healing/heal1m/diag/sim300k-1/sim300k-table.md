## zero:votes16:w8:recent:brake32

- file: /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.json
- workers W = 8, brake B = 129 recent vectors (live postings 4107 / 32), 9 058 vectors a second arriving, 300 000 arriving in the run, cut by PE_TIME_MAX_ARRIVALS
- the vectors of the prototype's base (the first 10 000) are healed here as recent vectors; a column with − is from the checkpoint at 10 000 arrived on, per vector settled in between

| | a100 | a100 − a3 | settled | settled − a3 |
|---|---:|---:|---:|---:|
| arrived | 300 000 | 290 000 | 300 000 | 290 000 |
| settled (the divisor) | 299 999 | 290 000 | 300 000 | 290 001 |
| recent left | 1 | 1 | 0 | 0 |
| clock (s, healing CPU / W) | 33.12 | 32.02 | 33.12 | 32.02 |
| wall of the run so far (s, measures included) | 365.5 | 356.7 | 370.1 | 361.3 |
| **blocks per recent** | 4.63 | 4.58 | 4.63 | 4.58 |
| **postings per block** | 16.00 | 16.00 | 16.00 | 16.00 |
|   members per block (their codes) | 631.9 | 659.1 | 631.9 | 659.1 |
|   pairs of postings per block (seed + near; self apart) | 15.00 | 15.00 | 15.00 | 15.00 |
| **recents crossed per block** | 1.00 | 1.00 | 1.00 | 1.00 |
|   estimators built per vector (once a recent, kept) | 1.00 | 1.00 | 1.00 | 1.00 |
| **code comparisons** per vector | 2 846 | 2 936 | 2 846 | 2 936 |
|   of the blocks' crossing | 2 785 | 2 873 | 2 785 | 2 873 |
|   of the completions | 61 | 63 | 61 | 63 |
| **vote endpoints** per vector (recounts that planned a block) | 1 027 | 1 016 | 1 027 | 1 016 |
|   first hop | 74 | 73 | 74 | 73 |
|   second hop | 953 | 943 | 953 | 943 |
|   every recount, those that planned nothing too (not in the clock) | 1 029 | 1 018 | 1 029 | 1 018 |
|   recounts per vector, that planned a block | 4.63 | 4.58 | 4.63 | 4.58 |
|   recounts per vector, all | 4.64 | 4.59 | 4.64 | 4.59 |
| **exact distances** per vector | 45.53 | 46.00 | 45.53 | 46.00 |
|   in the blocks (offers to old lists) | 14.08 | 14.09 | 14.08 | 14.09 |
|   at settling (the deposits read) | 15.98 | 16.00 | 15.98 | 16.00 |
|   of the completions | 15.47 | 15.91 | 15.47 | 15.91 |
| **store reads** (RAM of the copy; count per vector, bytes per vector) |  |  |  |  |
|   member rows: postings loaded by the blocks | 74.2 | 73.3 | 74.2 | 73.3 |
|     their members' codes and ids, bytes ≈ | 609 085 B | 628 339 B | 609 086 B | 628 340 B |
|   member rows: postings loaded by the completions | 1.86 | 1.76 | 1.86 | 1.76 |
|   old lists looked at by code (offers to old vectors) | 139.19 | 138.33 | 139.19 | 138.33 |
|     bytes ≈ (16 entries of id and distance) | 17 816 B | 17 706 B | 17 816 B | 17 706 B |
|   exact vectors (one an exact distance, one an estimator) | 46.5 | 47.0 | 46.5 | 47.0 |
|     bytes ≈ (6144 B a vector) | 285 902 B | 288 772 B | 285 902 B | 288 772 B |
|   votes: first-hop old lists read (planned a block) | 73.8 | 73.3 | 73.8 | 73.3 |
|     bytes ≈ (16 ids) | 4 726 B | 4 690 B | 4 726 B | 4 690 B |
|   votes: edges rows of their postings, no cache | 39.33 | 38.29 | 39.33 | 38.29 |
|   votes: the same with the cache of a seed's pass | 14.09 | 13.78 | 14.09 | 13.78 |
|     of them, postings the block loads anyway | 6.56 | 6.60 | 6.56 | 6.60 |
| **bytes written** | 0 (nothing is written) | 0 (nothing is written) | 0 (nothing is written) | 0 (nothing is written) |
| **edges applied** (entries into lists) per vector | 30.85 | 30.87 | 30.85 | 30.87 |
|   into old lists in the blocks | 14.08 | 14.09 | 14.08 | 14.09 |
|   into the lists at settling (from the deposits) | 15.98 | 16.00 | 15.98 | 16.00 |
|   by the completions | 0.78 | 0.78 | 0.78 | 0.78 |
|   into deposits in the blocks (RAM, not lists) | 36.76 | 36.56 | 36.76 | 36.56 |
|   in the blocks, deposits and old lists (counted always) | 50.84 | 50.65 | 50.84 | 50.65 |
| **CPU per vector** (ms, the clock's healing CPU) | 0.340 | 0.338 | 0.340 | 0.338 |
|   the blocks' crossing | 0.181 | 0.185 | 0.181 | 0.185 |
|   the completions | 0.021 | 0.021 | 0.021 | 0.021 |
|   the deposits read at settling | 0.008 | 0.008 | 0.008 | 0.008 |
|   the votes, share of the recounts that planned a block | 0.085 | 0.078 | 0.085 | 0.078 |
|   the centroid graph (completions' nearest postings) | 0.046 | 0.046 | 0.046 | 0.046 |
|   own searches | 0.000 | 0.000 | 0.000 | 0.000 |
|   not in the clock: every vote recount | 0.086 | 0.080 | 0.086 | 0.080 |
|   not in the clock: the arrivals (provisional lists; the callers') | 0.073 | 0.074 | 0.073 | 0.074 |
|   not in the clock: planning, wall (ms) | 0.137 | 0.130 | 0.137 | 0.130 |
|   the crossing's wall (ms; W workers at once) | 0.172 | 0.176 | 0.172 | 0.176 |

- a100: the counters hold together
- a100 − a3: the counters hold together
- settled: the counters hold together
- settled − a3: the counters hold together

### the progress lines of /Users/abdel/Documents/Projects/hnsw+pq/pe-work/scratch/heal1m/diag/sim300k.log around 300 000 arrived

- 259 149 arrived, clock 28.6 s, 0 recent: 0.332 ms of healing CPU a vector arrived

