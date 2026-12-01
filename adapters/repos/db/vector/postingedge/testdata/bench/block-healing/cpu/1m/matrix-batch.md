32 blocks (real, of 0.5:hoy:16:batch=100:code16, step r1 in /Users/abdel/Documents/Projects/hnsw+pq/pe-work/crossbench/1m/blocks.json) from /Volumes/v40bench/sim1m/clonecrossmatrix/index (1536 dims, codes of 25 words, cosine-dot): 16.0 postings, 3913 members and 155.7 recent vectors a block, 142133 useful pairs a block, 913 candidates a ranking vector (the 1M chain: 832 in batch(i), 699 in votes(i)); one full product computes 611597 pairs a block.

FastScan runs; the layout of the codes of every block took 52.986ms; against the estimator of today its largest difference is 0.

Crossing a block, every form. The ns a pair are of the useful pairs, the time of one core, and split into preparing a ranking vector (the estimator, the table of FastScan), the distances and the selection where a form keeps them apart. The ms a vector arrived are those ns times the code distances a vector arrived at 1M, 31681 in batch(i) and 80808 in votes(i); with the estimators a vector, 38.1 and 115.6, the preparation is counted a ranking vector instead. The completions of batch(i) rank 58640 a vector with the same kernel, here without their preparation (a product would need the completed vectors of a posting crossed together). accelerate is cgo and not deployable: the server builds with CGO_ENABLED=0. VECLIB_MAXIMUM_THREADS="1"; GOMAXPROCS 10.

| form | threads | ns a pair | prepare | distances | select | µs a block | of hoy's 32 kept | of the 16 nearest kept | ms/v batch(i) | ms/v votes(i) | with the estimators a vector: batch(i) | votes(i) | completions of batch(i) | µs to prepare a ranking | pairs computed / useful |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| hoy | 1 | 48.6 | 16.1 | – | – | 6909 | 1.0000 | 0.9509 | 1.540 | 3.928 | 1.590 | 4.327 | 1.905 | 14.72 | – |
| hoy | all 10 | 62.1 | 19.1 | – | – | 8829 | 1.0000 | 0.9509 | 1.968 | 5.020 | 2.027 | 5.493 | 2.522 | 17.45 | – |
| cc | 1 | 17.8 | – | – | – | 2533 | 0.7144 | 0.8171 | 0.565 | 1.440 | 0.565 | 1.440 | 1.045 | – | – |
| cc | all 10 | 22.4 | – | – | – | 3178 | 0.7144 | 0.8171 | 0.708 | 1.807 | 0.708 | 1.807 | 1.311 | – | – |
| exact | 1 | 132.0 | – | – | – | 18768 | 0.7857 | 1.0000 | 4.183 | 10.670 | 4.183 | 10.670 | 7.743 | – | – |
| exact | all 10 | 332.2 | – | – | – | 47224 | 0.7857 | 1.0000 | 10.526 | 26.848 | 10.526 | 26.848 | 19.483 | – | – |
| dot-tiled | 1 | 114.9 | – | 109.2 | 5.8 | 16337 | 0.7857 | 1.0000 | 3.642 | 9.288 | 3.642 | 9.288 | 6.740 | – | – |
| dot-tiled | all 10 | 160.5 | – | 146.8 | 7.3 | 22810 | 0.7857 | 1.0000 | 5.084 | 12.968 | 5.084 | 12.968 | 9.411 | – | – |
| gemm-go-full | 1 | 637.9 | – | 631.5 | 6.4 | 90673 | 0.7857 | 1.0000 | 20.211 | 51.551 | 20.211 | 51.551 | 37.409 | – | 4.30 |
| gemm-go-full | all 10 | 798.3 | – | 775.5 | 7.2 | 113464 | 0.7857 | 1.0000 | 25.291 | 64.509 | 25.291 | 64.509 | 46.812 | – | 4.30 |
| gemm-go-pairs | 1 | 289.1 | – | 282.8 | 6.2 | 41085 | 0.7857 | 1.0000 | 9.158 | 23.358 | 9.158 | 23.358 | 16.951 | – | – |
| gemm-go-pairs | all 10 | 362.8 | – | 345.5 | 7.1 | 51561 | 0.7857 | 1.0000 | 11.493 | 29.314 | 11.493 | 29.314 | 21.273 | – | – |
| gemm-gonum-full | 1 | 5156.6 | – | 5150.2 | 6.4 | 732919 | 0.7857 | 1.0000 | 163.368 | 416.692 | 163.368 | 416.692 | 302.382 | – | 4.30 |
| gemm-gonum-full | all 10 | 6152.2 | – | 6061.9 | 7.9 | 874424 | 0.7857 | 1.0000 | 194.910 | 497.143 | 194.910 | 497.143 | 360.764 | – | 4.30 |
| gemm-gonum-pairs | 1 | 1310.7 | – | 1304.4 | 6.3 | 186290 | 0.7857 | 1.0000 | 41.524 | 105.913 | 41.524 | 105.913 | 76.858 | – | – |
| gemm-gonum-pairs | all 10 | 1560.1 | – | 1541.4 | 7.4 | 221742 | 0.7857 | 1.0000 | 49.426 | 126.069 | 49.426 | 126.069 | 91.485 | – | – |
| accelerate-full | 1 | 25.9 | – | 19.4 | 6.5 | 3682 | 0.7857 | 1.0000 | 0.821 | 2.094 | 0.821 | 2.094 | 1.519 | – | 4.30 |
| accelerate-full | all 10 | 91.0 | – | 74.0 | 9.3 | 12933 | 0.7857 | 1.0000 | 2.883 | 7.353 | 2.883 | 7.353 | 5.336 | – | 4.30 |
| accelerate-pairs | 1 | 39.2 | – | 32.7 | 6.5 | 5569 | 0.7857 | 1.0000 | 1.241 | 3.166 | 1.241 | 3.166 | 2.297 | – | – |
| accelerate-pairs | all 10 | 160.6 | – | 148.6 | 9.9 | 22820 | 0.7857 | 1.0000 | 5.087 | 12.974 | 5.087 | 12.974 | 9.415 | – | – |
| fastscan | 1 | 91.3 | 71.7 | – | – | 12980 | 1.0000 | 0.9509 | 2.893 | 7.380 | 3.114 | 9.156 | 1.149 | 65.50 | – |
| fastscan | all 10 | 112.1 | 86.2 | – | – | 15929 | 1.0000 | 0.9509 | 3.551 | 9.056 | 3.816 | 11.190 | 1.519 | 78.69 | – |
| select | 1 | 5.8 | – | – | 5.8 | 830 | 0.7857 | 1.0000 | 0.185 | 0.472 | 0.185 | 0.472 | 0.343 | – | – |
| select | all 10 | 7.0 | – | – | 6.7 | 999 | 0.7857 | 1.0000 | 0.223 | 0.568 | 0.223 | 0.568 | 0.412 | – | – |
