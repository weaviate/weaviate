**1M: smoke1m-brake4.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.
- **Humo:** solo llegan 49 500 vectores; el conjunto no llega a ser el entero.

**desde cero: los votos, forma (i), W = 4, más recientes, con el freno de las llegadas (B = postings vivos / 32)** (`zero:votes16:w4:recent:brake32`): asentada; 11 medidas en 2.0 min de pared.
Llegan 49 500 vectores a 9 058.0 por segundo, en 5.5 simulados.
Con el freno: lo que llega espera en la cola mientras haya 129 recientes o más.
Entra el último vector (todo buscable) en el reloj 6.0 s, 6.0 s en la segunda lectura; asentado en 6.0 s, 6.0 s en la segunda.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a10 | 0.72 | 2.9 | 0.72 | 4 950 | 128 | 126 | 0.35 | 2.6 % | no llega | no llega | 0.5570 | 0.6065 | 1 194 | 0.5299 y 0.5862 | 0.5074 y 0.5884 | 0.08, 0.17, 0.22 | 0.544 | 102.32 | 6 636 | 5 s |
| a20 | 1.42 | 5.7 | 1.42 | 9 900 | 129 | 126 | 0.57 | 1.3 % | no llega | no llega | 0.7166 | 0.7792 | 579 | 0.7294 y 0.8021 | 0.6733 y 0.7997 | 0.19, 0.32, 0.37 | 0.557 | 101.38 | 7 975 | 11 s |
| a30 | 2.08 | 8.3 | 2.08 | 14 850 | 129 | 128 | 0.59 | 0.9 % | no llega | no llega | 0.8080 | 0.8748 | 397 | 0.8008 y 0.8892 | 0.7876 y 0.8878 | 0.28, 0.43, 0.48 | 0.547 | 99.58 | 9 158 | 19 s |
| a40 | 2.69 | 10.8 | 2.69 | 19 800 | 127 | 125 | 0.70 | 0.6 % | no llega | no llega | 0.8528 | 0.9172 | 311 | 0.7852 y 0.8740 | 0.7367 y 0.8840 | 0.35, 0.48, 0.53 | 0.534 | 97.73 | 10 269 | 27 s |
| a50 | 3.27 | 13.1 | 3.27 | 24 750 | 122 | 121 | 0.71 | 0.5 % | 147.98 | no llega | 0.8850 | 0.9506 | 292 | 0.8709 y 0.9455 | 0.8523 y 0.9329 | 0.41, 0.54, 0.59 | 0.521 | 96.15 | 11 313 | 37 s |
| a60 | 3.83 | 15.3 | 3.83 | 29 700 | 128 | 125 | 0.76 | 0.4 % | 67.60 | no llega | 0.8985 | 0.9638 | 213 | 0.9052 y 0.9826 | 0.9045 y 0.9773 | 0.45, 0.56, 0.61 | 0.510 | 94.66 | 12 301 | 49 s |
| a70 | 4.38 | 17.5 | 4.38 | 34 650 | 127 | 126 | 0.67 | 0.4 % | 47.69 | no llega | 0.9096 | 0.9776 | 199 | 0.9000 y 0.9824 | 0.8744 y 0.9758 | 0.48, 0.57, 0.62 | 0.501 | 93.50 | 13 255 | 61 s |
| a80 | 4.93 | 19.7 | 4.93 | 39 600 | 127 | 126 | 0.72 | 0.3 % | 42.71 | no llega | 0.9172 | 0.9822 | 163 | 0.8736 y 0.9620 | 0.8293 y 0.9634 | 0.52, 0.57, 0.63 | 0.493 | 92.46 | 14 191 | 75 s |
| a90 | 5.46 | 21.9 | 5.46 | 44 550 | 119 | 117 | 0.70 | 0.3 % | 39.93 | 360.90 | 0.9205 | 0.9850 | 164 | 0.9128 y 0.9890 | 0.8735 y 0.9759 | 0.54, 0.57, 0.63 | 0.486 | 91.47 | 15 104 | 91 s |
| a100 | 6.01 | 24.0 | 6.01 | 49 500 | 128 | 126 | 0.96 | 0.3 % | 39.64 | 295.74 | 0.9216 | 0.9844 | 133 | 0.8962 y 0.9722 | 0.8667 y 0.9630 | 0.54, 0.57, 0.63 | 0.482 | 90.57 | 15 991 | 107 s |
| settled | 6.01 | 24.1 | 6.01 | 49 500 | 0 | 0 | 0.00 | 0.0 % | 39.63 | 282.40 | 0.9217 | 0.9845 | 0 | – y – | – y – | 0.54, 0.57, 0.63 | 0.482 | 90.71 | 16 036 | 2.0 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | en la cola | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| a10 | – | 0.7 y 0.7 | 4 950 | 1 572 | 128 (2.6 %) | 0.5570 y 0.6065 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a20 | – | 1.4 y 1.4 | 9 900 | 3 005 | 129 (1.3 %) | 0.7166 y 0.7792 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a30 | – | 2.1 y 2.1 | 14 850 | 3 963 | 129 (0.9 %) | 0.8080 y 0.8748 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a40 | – | 2.7 y 2.7 | 19 800 | 4 578 | 127 (0.6 %) | 0.8528 y 0.9172 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a50 | – | 3.3 y 3.3 | 24 750 | 4 871 | 122 (0.5 %) | 0.8850 y 0.9506 | 147.98 | 8.93 y 20.41 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a60 | – | 3.8 y 3.8 | 29 700 | 4 991 | 128 (0.4 %) | 0.8985 y 0.9638 | 67.60 | 4.19 y 10.52 | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a70 | – | 4.4 y 4.4 | 34 650 | 5 048 | 127 (0.4 %) | 0.9096 y 0.9776 | 47.69 | 3.01 y 8.08 | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a80 | – | 4.9 y 4.9 | 39 600 | 5 022 | 127 (0.3 %) | 0.9172 y 0.9822 | 42.71 | 2.72 y 7.46 | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| a90 | – | 5.5 y 5.5 | 44 550 | 4 934 | 119 (0.3 %) | 0.9205 y 0.9850 | 39.93 | 2.56 y 7.12 | 3.40 y 51.96 | 360.90 | 21.49 y 46.60 (extrapolada) | 15.21 y 182.11 |
| a100 | – | 6.0 y 6.0 | 49 500 | 0 | 128 (0.3 %) | 0.9216 y 0.9844 | 39.64 | 2.54 y 7.09 | 3.40 y 51.96 | 295.74 | 17.65 y 38.59 (extrapolada) | 15.21 y 182.11 |
| settled | – | 6.0 y 6.0 | 49 500 | 0 | 0 (0.0 %) | 0.9217 y 0.9845 | 39.63 | 2.54 y 7.08 | 3.40 y 51.96 | 282.40 | 16.86 y 36.95 (extrapolada) | 15.21 y 182.11 |

El ritmo de sanado sostenido según crece el índice, por décimo de lo entrado (de una medida a la siguiente):

| hasta | reloj, s | entrados | asentados por segundo de reloj | ms de CPU de sanar por vector asentado | ocupación de W = 4 | fracción del reloj con el freno puesto |
| --- | --- | --- | --- | --- | --- | --- |
| a10 | 0.7 | 4 950 | 6 698 | 0.56 | 0.94 | 78.3 % |
| a20 | 1.4 | 9 900 | 7 023 | 0.57 | 1.00 | 100.0 % |
| a30 | 2.1 | 14 850 | 7 589 | 0.53 | 1.00 | 100.0 % |
| a40 | 2.7 | 19 800 | 8 060 | 0.50 | 1.00 | 100.0 % |
| a50 | 3.3 | 24 750 | 8 562 | 0.47 | 1.00 | 100.0 % |
| a60 | 3.8 | 29 700 | 8 833 | 0.45 | 1.00 | 100.0 % |
| a70 | 4.4 | 34 650 | 8 957 | 0.45 | 1.00 | 100.0 % |
| a80 | 4.9 | 39 600 | 9 106 | 0.44 | 1.00 | 100.0 % |
| a90 | 5.5 | 44 550 | 9 236 | 0.43 | 1.00 | 100.0 % |
| a100 | 6.0 | 49 500 | 9 111 | 0.44 | 1.00 | 100.0 % |
| settled | 6.0 | 49 500 | 13 530 | 0.30 | 1.00 | 0.0 % |

