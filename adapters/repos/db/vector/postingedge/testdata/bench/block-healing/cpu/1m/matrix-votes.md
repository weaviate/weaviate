32 blocks (real, of 0:hoy:16:votes:complete=16/1:code16, step r1 in /Users/abdel/Documents/Projects/hnsw+pq/pe-work/crossbench/1m/blocks.json) from /Volumes/v40bench/sim1m/clonecrossmatrix/index (1536 dims, codes of 25 words, cosine-dot): 16.0 postings, 3943 members and 141.0 recent vectors a block, 107055 useful pairs a block, 759 candidates a ranking vector (the 1M chain: 832 in batch(i), 699 in votes(i)); one full product computes 554913 pairs a block.

FastScan runs; the layout of the codes of every block took 53.405ms; against the estimator of today its largest difference is 0.

Crossing a block, every form. The ns a pair are of the useful pairs, the time of one core, and split into preparing a ranking vector (the estimator, the table of FastScan), the distances and the selection where a form keeps them apart. The ms a vector arrived are those ns times the code distances a vector arrived at 1M, 31681 in batch(i) and 80808 in votes(i); with the estimators a vector, 38.1 and 115.6, the preparation is counted a ranking vector instead. The completions of batch(i) rank 58640 a vector with the same kernel, here without their preparation (a product would need the completed vectors of a posting crossed together). accelerate is cgo and not deployable: the server builds with CGO_ENABLED=0. VECLIB_MAXIMUM_THREADS="1"; GOMAXPROCS 10.

| form | threads | ns a pair | prepare | distances | select | µs a block | of hoy's 32 kept | of the 16 nearest kept | ms/v batch(i) | ms/v votes(i) | with the estimators a vector: batch(i) | votes(i) | completions of batch(i) | µs to prepare a ranking | pairs computed / useful |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| hoy | 1 | 52.9 | 19.3 | – | – | 5660 | 1.0000 | 0.9544 | 1.675 | 4.272 | 1.621 | 4.407 | 1.967 | 14.67 | – |
| hoy | all 10 | 66.6 | 23.3 | – | – | 7127 | 1.0000 | 0.9544 | 2.109 | 5.379 | 2.044 | 5.542 | 2.537 | 17.70 | – |
| cc | 1 | 19.5 | – | – | – | 2085 | 0.7038 | 0.8119 | 0.617 | 1.574 | 0.617 | 1.574 | 1.142 | – | – |
| cc | all 10 | 23.6 | – | – | – | 2522 | 0.7038 | 0.8119 | 0.746 | 1.904 | 0.746 | 1.904 | 1.381 | – | – |
| exact | 1 | 132.7 | – | – | – | 14208 | 0.7925 | 1.0000 | 4.205 | 10.724 | 4.205 | 10.724 | 7.782 | – | – |
| exact | all 10 | 312.1 | – | – | – | 33414 | 0.7925 | 1.0000 | 9.888 | 25.222 | 9.888 | 25.222 | 18.303 | – | – |
| dot-tiled | 1 | 116.4 | – | 109.9 | 6.5 | 12465 | 0.7925 | 1.0000 | 3.689 | 9.409 | 3.689 | 9.409 | 6.828 | – | – |
| dot-tiled | all 10 | 165.9 | – | 151.0 | 8.4 | 17763 | 0.7925 | 1.0000 | 5.257 | 13.408 | 5.257 | 13.408 | 9.730 | – | – |
| gemm-go-full | 1 | 771.4 | – | 764.4 | 7.0 | 82584 | 0.7925 | 1.0000 | 24.440 | 62.336 | 24.440 | 62.336 | 45.236 | – | 5.18 |
| gemm-go-full | all 10 | 974.5 | – | 956.1 | 7.9 | 104330 | 0.7925 | 1.0000 | 30.875 | 78.751 | 30.875 | 78.751 | 57.148 | – | 5.18 |
| gemm-go-pairs | 1 | 293.2 | – | 286.3 | 6.9 | 31391 | 0.7925 | 1.0000 | 9.290 | 23.695 | 9.290 | 23.695 | 17.195 | – | – |
| gemm-go-pairs | all 10 | 360.6 | – | 342.6 | 8.0 | 38608 | 0.7925 | 1.0000 | 11.426 | 29.142 | 11.426 | 29.142 | 21.148 | – | – |
| gemm-gonum-full | 1 | 6205.0 | – | 6197.8 | 7.2 | 664271 | 0.7925 | 1.0000 | 196.582 | 501.408 | 196.582 | 501.408 | 363.859 | – | 5.18 |
| gemm-gonum-full | all 10 | 7389.4 | – | 7277.7 | 8.6 | 791069 | 0.7925 | 1.0000 | 234.106 | 597.119 | 234.106 | 597.119 | 433.314 | – | 5.18 |
| gemm-gonum-pairs | 1 | 1316.1 | – | 1309.1 | 7.0 | 140899 | 0.7925 | 1.0000 | 41.697 | 106.354 | 41.697 | 106.354 | 77.179 | – | – |
| gemm-gonum-pairs | all 10 | 1573.0 | – | 1541.9 | 8.1 | 168395 | 0.7925 | 1.0000 | 49.834 | 127.109 | 49.834 | 127.109 | 92.240 | – | – |
| accelerate-full | 1 | 31.5 | – | 24.2 | 7.3 | 3370 | 0.7926 | 1.0000 | 0.997 | 2.544 | 0.997 | 2.544 | 1.846 | – | 5.18 |
| accelerate-full | all 10 | 111.6 | – | 97.0 | 9.6 | 11945 | 0.7926 | 1.0000 | 3.535 | 9.016 | 3.535 | 9.016 | 6.543 | – | 5.18 |
| accelerate-pairs | 1 | 37.8 | – | 30.5 | 7.3 | 4046 | 0.7926 | 1.0000 | 1.197 | 3.054 | 1.197 | 3.054 | 2.216 | – | – |
| accelerate-pairs | all 10 | 154.3 | – | 140.2 | 10.6 | 16516 | 0.7926 | 1.0000 | 4.888 | 12.467 | 4.888 | 12.467 | 9.047 | – | – |
| fastscan | 1 | 107.2 | 86.6 | – | – | 11476 | 1.0000 | 0.9544 | 3.396 | 8.662 | 3.156 | 9.266 | 1.209 | 65.74 | – |
| fastscan | all 10 | 130.6 | 103.8 | – | – | 13978 | 1.0000 | 0.9544 | 4.136 | 10.551 | 3.848 | 11.274 | 1.569 | 78.82 | – |
| select | 1 | 6.6 | – | – | 6.6 | 705 | 0.7925 | 1.0000 | 0.209 | 0.532 | 0.209 | 0.532 | 0.386 | – | – |
| select | all 10 | 8.1 | – | – | 7.6 | 864 | 0.7925 | 1.0000 | 0.256 | 0.652 | 0.256 | 0.652 | 0.473 | – | – |
