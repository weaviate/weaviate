8 blocks (drawn: 16 postings a block, the pairs of a seed's first block with every posting open, 5 % of a posting recent) from /Volumes/v40bench/sim1m/clonecrossmatrix/index (1536 dims, codes of 25 words, cosine-dot): 16.0 postings, 3967 members and 198.5 recent vectors a block, 531658 useful pairs a block, 2678 candidates a ranking vector (the 1M chain: 832 in batch(i), 699 in votes(i)); one full product computes 790776 pairs a block.

FastScan runs; the layout of the codes of every block took 13.721ms; against the estimator of today its largest difference is 0.

Crossing a block, every form. The ns a pair are of the useful pairs, the time of one core, and split into preparing a ranking vector (the estimator, the table of FastScan), the distances and the selection where a form keeps them apart. The ms a vector arrived are those ns times the code distances a vector arrived at 1M, 31681 in batch(i) and 80808 in votes(i); with the estimators a vector, 38.1 and 115.6, the preparation is counted a ranking vector instead. The completions of batch(i) rank 58640 a vector with the same kernel, here without their preparation (a product would need the completed vectors of a posting crossed together). accelerate is cgo and not deployable: the server builds with CGO_ENABLED=0. VECLIB_MAXIMUM_THREADS="1"; GOMAXPROCS 10.

| form | threads | ns a pair | prepare | distances | select | µs a block | of hoy's 32 kept | of the 16 nearest kept | ms/v batch(i) | ms/v votes(i) | with the estimators a vector: batch(i) | votes(i) | completions of batch(i) | µs to prepare a ranking | pairs computed / useful |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| hoy | 1 | 34.2 | 5.5 | – | – | 18194 | 1.0000 | 0.9617 | 1.084 | 2.765 | 1.474 | 4.034 | 1.682 | 14.85 | – |
| hoy | all 10 | 45.5 | 6.5 | – | – | 24204 | 1.0000 | 0.9617 | 1.442 | 3.679 | 1.898 | 5.161 | 2.290 | 17.35 | – |
| cc | 1 | 14.1 | – | – | – | 7472 | 0.7408 | 0.8604 | 0.445 | 1.136 | 0.445 | 1.136 | 0.824 | – | – |
| cc | all 10 | 17.7 | – | – | – | 9428 | 0.7408 | 0.8604 | 0.562 | 1.433 | 0.562 | 1.433 | 1.040 | – | – |
| exact | 1 | 131.2 | – | – | – | 69732 | 0.7971 | 1.0000 | 4.155 | 10.599 | 4.155 | 10.599 | 7.691 | – | – |
| exact | all 10 | 419.5 | – | – | – | 223054 | 0.7971 | 1.0000 | 13.292 | 33.902 | 13.292 | 33.902 | 24.602 | – | – |
| dot-tiled | 1 | 106.1 | – | 103.0 | 3.2 | 56417 | 0.7971 | 1.0000 | 3.362 | 8.575 | 3.362 | 8.575 | 6.223 | – | – |
| dot-tiled | all 10 | 144.2 | – | 135.2 | 3.8 | 76643 | 0.7971 | 1.0000 | 4.567 | 11.649 | 4.567 | 11.649 | 8.453 | – | – |
| gemm-go-full | 1 | 211.0 | – | 207.5 | 3.5 | 112201 | 0.7971 | 1.0000 | 6.686 | 17.054 | 6.686 | 17.054 | 12.375 | – | 1.49 |
| gemm-go-full | all 10 | 276.7 | – | 252.7 | 3.8 | 147084 | 0.7971 | 1.0000 | 8.765 | 22.356 | 8.765 | 22.356 | 16.223 | – | 1.49 |
| gemm-go-pairs | 1 | 280.9 | – | 277.4 | 3.5 | 149364 | 0.7971 | 1.0000 | 8.901 | 22.702 | 8.901 | 22.702 | 16.474 | – | – |
| gemm-go-pairs | all 10 | 354.9 | – | 343.3 | 3.9 | 188707 | 0.7971 | 1.0000 | 11.245 | 28.682 | 11.245 | 28.682 | 20.814 | – | – |
| gemm-gonum-full | 1 | 1783.7 | – | 1780.2 | 3.6 | 948341 | 0.7971 | 1.0000 | 56.512 | 144.140 | 56.512 | 144.140 | 104.599 | – | 1.49 |
| gemm-gonum-full | all 10 | 2125.8 | – | 2077.1 | 4.6 | 1130221 | 0.7971 | 1.0000 | 67.350 | 171.784 | 67.350 | 171.784 | 124.660 | – | 1.49 |
| gemm-gonum-pairs | 1 | 1316.2 | – | 1312.6 | 3.5 | 699747 | 0.7971 | 1.0000 | 41.698 | 106.356 | 41.698 | 106.356 | 77.180 | – | – |
| gemm-gonum-pairs | all 10 | 1557.6 | – | 1541.4 | 3.9 | 828106 | 0.7971 | 1.0000 | 49.347 | 125.865 | 49.347 | 125.865 | 91.337 | – | – |
| accelerate-full | 1 | 9.8 | – | 6.1 | 3.6 | 5210 | 0.7971 | 1.0000 | 0.310 | 0.792 | 0.310 | 0.792 | 0.575 | – | 1.49 |
| accelerate-full | all 10 | 27.6 | – | 21.2 | 4.8 | 14693 | 0.7971 | 1.0000 | 0.876 | 2.233 | 0.876 | 2.233 | 1.621 | – | 1.49 |
| accelerate-pairs | 1 | 40.9 | – | 37.2 | 3.7 | 21732 | 0.7971 | 1.0000 | 1.295 | 3.303 | 1.295 | 3.303 | 2.397 | – | – |
| accelerate-pairs | all 10 | 195.3 | – | 186.6 | 5.1 | 103843 | 0.7971 | 1.0000 | 6.188 | 15.783 | 6.188 | 15.783 | 11.454 | – | – |
| fastscan | 1 | 40.7 | 24.7 | – | – | 21637 | 1.0000 | 0.9617 | 1.289 | 3.289 | 3.024 | 8.935 | 0.940 | 66.09 | – |
| fastscan | all 10 | 50.1 | 29.0 | – | – | 26615 | 1.0000 | 0.9617 | 1.586 | 4.045 | 3.627 | 10.691 | 1.233 | 77.78 | – |
| select | 1 | 3.1 | – | – | 3.1 | 1671 | 0.7971 | 1.0000 | 0.100 | 0.254 | 0.100 | 0.254 | 0.184 | – | – |
| select | all 10 | 3.8 | – | – | 3.7 | 2028 | 0.7971 | 1.0000 | 0.121 | 0.308 | 0.121 | 0.308 | 0.224 | – | – |
