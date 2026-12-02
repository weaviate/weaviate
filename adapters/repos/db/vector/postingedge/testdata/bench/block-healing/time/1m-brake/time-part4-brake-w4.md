**1M: time-part4-brake-w4.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.

**desde cero: los votos, forma (i), W = 4, más recientes, con el freno de las llegadas (B = postings vivos / 32)** (`zero:votes16:w4:recent:brake32`): asentada; 12 medidas en 7.1 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados.
Con el freno: lo que llega espera en la cola mientras haya 129 recientes o más.
Entra el último vector (todo buscable) en el reloj 167.2 s, 167.2 s en la segunda lectura; asentado en 167.2 s, 167.2 s en la segunda.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a10 | 11.14 | 44.6 | 11.14 | 99 000 | 128 | 128 | 0.35 | 0.1 % | 29.05 | 103.08 | 0.9367 | 0.9907 | 70 | 0.9029 y 0.9886 | 0.8873 y 0.9859 | 0.42, 0.52, 0.57 | 0.448 | 84.73 | 24 001 | 49 s |
| a20 | 22.36 | 89.4 | 22.36 | 198 000 | 127 | 125 | 0.73 | 0.1 % | 25.82 | 92.94 | 0.9423 | 0.9906 | 31 | 0.9581 y 0.9968 | 1.0000 y 1.0000 | 0.32, 0.51, 0.56 | 0.451 | 79.24 | 39 018 | 83 s |
| a30 | 34.99 | 139.9 | 34.99 | 297 000 | 127 | 126 | 2.40 | 0.0 % | 23.61 | 96.58 | 0.9454 | 0.9893 | 19 | 0.9053 y 0.9579 | 0.8947 y 0.8947 | 0.44, 1.54, 2.14 | 0.471 | 76.22 | 53 134 | 117 s |
| a40 | 49.19 | 196.7 | 49.19 | 396 000 | 124 | 124 | 5.59 | 0.0 % | 22.21 | 93.43 | 0.9464 | 0.9885 | 20 | 0.9550 y 0.9950 | 0.9000 y 1.0000 | 0.55, 4.02, 5.33 | 0.496 | 74.22 | 66 746 | 2.6 min |
| a50 | 64.95 | 259.8 | 64.95 | 495 000 | 123 | 121 | 10.53 | 0.0 % | 20.93 | 90.36 | 0.9495 | 0.9886 | 8 | 0.9250 y 0.9875 | 0.6250 y 0.8750 | 1.18, 7.73, 10.04 | 0.524 | 72.75 | 80 037 | 3.2 min |
| a60 | 82.25 | 329.0 | 82.25 | 594 000 | 120 | 116 | 16.86 | 0.0 % | 20.77 | 87.00 | 0.9467 | 0.9890 | 13 | 0.8769 y 0.9462 | 0.7692 y 0.9231 | 2.22, 12.70, 16.26 | 0.554 | 71.58 | 93 071 | 3.9 min |
| a70 | 101.17 | 404.7 | 101.17 | 693 000 | 122 | 121 | 24.79 | 0.0 % | 20.21 | 81.07 | 0.9465 | 0.9893 | 8 | 0.9750 y 1.0000 | 1.0000 y 1.0000 | 3.69, 18.95, 24.06 | 0.584 | 70.62 | 105 936 | 4.5 min |
| a80 | 121.64 | 486.6 | 121.64 | 792 000 | 122 | 122 | 34.36 | 0.0 % | 19.34 | 80.11 | 0.9475 | 0.9882 | 7 | 0.9143 y 1.0000 | 0.8571 y 1.0000 | 5.48, 26.47, 33.39 | 0.614 | 69.81 | 118 630 | 5.3 min |
| t136:r12 | 136.00 | 544.0 | 136.00 | 857 174 | 129 | 127 | 41.52 | 0.0 % | 19.61 | 79.57 | 0.9468 | 0.9885 | 3 | 0.9667 y 1.0000 | 0.6667 y 1.0000 | 6.93, 32.13, 40.40 | 0.634 | 69.35 | 126 908 | 5.8 min |
| a90 | 143.72 | 574.9 | 143.72 | 891 000 | 127 | 127 | 45.54 | 0.0 % | 19.48 | 81.19 | 0.9463 | 0.9888 | 12 | 0.9583 y 1.0000 | 1.0000 y 1.0000 | 7.74, 35.28, 44.31 | 0.645 | 69.12 | 131 168 | 6.2 min |
| a100 | 167.20 | 668.8 | 167.20 | 990 000 | 129 | 129 | 58.07 | 0.0 % | 19.91 | 81.68 | 0.9461 | 0.9877 | 8 | 0.8625 y 0.9750 | 0.7500 y 0.8750 | 10.32, 45.37, 56.57 | 0.675 | 68.51 | 143 613 | 7.0 min |
| settled | 167.23 | 668.9 | 167.23 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 19.90 | 81.67 | 0.9461 | 0.9877 | 0 | – y – | – y – | 10.32, 45.38, 56.59 | 0.675 | 68.52 | 143 640 | 7.1 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | en la cola | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a10 | – | 11.1 y 11.1 | 99 000 | 1 940 | 128 (0.1 %) | 0.9367 y 0.9907 | 29.05 | 1.91 y 5.78 | 3.40 y 51.96 | 103.08 | 6.28 y 14.89 (extrapolada) | 15.21 y 182.11 |
| a20 | – | 22.4 y 22.4 | 198 000 | 4 527 | 127 (0.1 %) | 0.9423 y 0.9906 | 25.82 | 1.72 y 5.39 | 3.40 y 51.96 | 92.94 | 5.68 y 13.64 (extrapolada) | 15.21 y 182.11 |
| a30 | – | 35.0 y 35.0 | 297 000 | 19 900 | 127 (0.0 %) | 0.9454 y 0.9893 | 23.61 | 1.59 y 5.11 | 3.40 y 51.96 | 96.58 | 5.90 y 14.09 (extrapolada) | 15.21 y 182.11 |
| a40 | – | 49.2 y 49.2 | 396 000 | 49 522 | 124 (0.0 %) | 0.9464 y 0.9885 | 22.21 | 1.51 y 4.94 | 3.40 y 51.96 | 93.43 | 5.71 y 13.70 (extrapolada) | 15.21 y 182.11 |
| a50 | – | 64.9 y 64.9 | 495 000 | 93 292 | 123 (0.0 %) | 0.9495 y 0.9886 | 20.93 | 1.43 y 4.78 | 3.40 y 51.96 | 90.36 | 5.53 y 13.32 (extrapolada) | 15.21 y 182.11 |
| a60 | – | 82.3 y 82.3 | 594 000 | 151 062 | 120 (0.0 %) | 0.9467 y 0.9890 | 20.77 | 1.43 y 4.76 | 3.40 y 51.96 | 87.00 | 5.33 y 12.91 (extrapolada) | 15.21 y 182.11 |
| a70 | – | 101.2 y 101.2 | 693 000 | 223 415 | 122 (0.0 %) | 0.9465 y 0.9893 | 20.21 | 1.39 y 4.70 | 3.40 y 51.96 | 81.07 | 4.98 y 12.18 (extrapolada) | 15.21 y 182.11 |
| a80 | – | 121.6 y 121.6 | 792 000 | 198 000 | 122 (0.0 %) | 0.9475 y 0.9882 | 19.34 | 1.34 y 4.59 | 3.40 y 51.96 | 80.11 | 4.93 y 12.06 (extrapolada) | 15.21 y 182.11 |
| t136:r12 | 1,2 | 136.0 y 136.0 | 857 174 | 132 826 | 129 (0.0 %) | 0.9468 y 0.9885 | 19.61 | 1.36 y 4.62 | 3.40 y 51.96 | 79.57 | 4.89 y 12.00 (extrapolada) | 15.21 y 182.11 |
| a90 | – | 143.7 y 143.7 | 891 000 | 99 000 | 127 (0.0 %) | 0.9463 y 0.9888 | 19.48 | 1.35 y 4.61 | 3.40 y 51.96 | 81.19 | 4.99 y 12.20 (extrapolada) | 15.21 y 182.11 |
| a100 | – | 167.2 y 167.2 | 990 000 | 0 | 129 (0.0 %) | 0.9461 y 0.9877 | 19.91 (+7.5 % frente a hoy) | 1.37 y 4.66 | 3.40 y 51.96 | 81.68 (+17.4 % frente a hoy) | 5.02 y 12.26 (extrapolada) | 15.21 y 182.11 |
| settled | – | 167.2 y 167.2 | 990 000 | 0 | 0 (0.0 %) | 0.9461 y 0.9877 | 19.90 (+7.5 % frente a hoy) | 1.37 y 4.66 | 3.40 y 51.96 | 81.67 (+17.3 % frente a hoy) | 5.02 y 12.26 (extrapolada) | 15.21 y 182.11 |

El ritmo de sanado sostenido según crece el índice, por décimo de lo entrado (de una medida a la siguiente):

| hasta | reloj, s | entrados | asentados por segundo de reloj | ms de CPU de sanar por vector asentado | ocupación de W = 4 | fracción del reloj con el freno puesto |
| --- | --- | --- | --- | --- | --- | --- |
| a10 | 11.1 | 99 000 | 8 873 | 0.45 | 1.00 | 98.6 % |
| a20 | 22.4 | 198 000 | 8 827 | 0.45 | 1.00 | 100.0 % |
| a30 | 35.0 | 297 000 | 7 841 | 0.51 | 1.00 | 100.0 % |
| a40 | 49.2 | 396 000 | 6 972 | 0.57 | 1.00 | 100.0 % |
| a50 | 64.9 | 495 000 | 6 281 | 0.64 | 1.00 | 100.0 % |
| a60 | 82.3 | 594 000 | 5 720 | 0.70 | 1.00 | 100.0 % |
| a70 | 101.2 | 693 000 | 5 233 | 0.76 | 1.00 | 100.0 % |
| a80 | 121.6 | 792 000 | 4 837 | 0.83 | 1.00 | 100.0 % |
| a90 | 143.7 | 891 000 | 4 484 | 0.89 | 1.00 | 100.0 % |
| a100 | 167.2 | 990 000 | 4 215 | 0.95 | 1.00 | 100.0 % |
| settled | 167.2 | 990 000 | 5 077 | 0.79 | 1.00 | 0.0 % |

