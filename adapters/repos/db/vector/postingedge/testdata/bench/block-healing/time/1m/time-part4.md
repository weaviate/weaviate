**1M: time-part4.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.

**desde cero: la regla del lote, forma (i), W = 4, más recientes** (`zero:batch16:w4:recent`): acabados los instantes; 7 medidas en 9.5 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 112.89 | 451.6 | 112.89 | 990 000 | 976 543 | 4 107 | 112.42 | 98.6 % | 154.50 | no llega | 0.7219 | 0.8637 | 5 000 | 0.7141 y 0.8707 | 0.7127 y 0.8699 | 0.20, 24.95, 47.69 | 0.456 | 2.58 | 26 651 | 2.1 min |
| t136:r12 | 136.71 | 546.8 | 136.71 | 990 000 | 974 051 | 4 100 | 136.24 | 98.4 % | no llega | no llega | 0.6335 | 0.7972 | 4 999 | 0.6256 y 0.7987 | 0.6233 y 0.7969 | 1.95, 52.66, 111.40 | 0.552 | 2.60 | 26 660 | 2.5 min |
| t198:r12 | 198.78 | 795.1 | 198.78 | 990 000 | 961 689 | 4 065 | 198.31 | 97.1 % | 159.80 | no llega | 0.6361 | 0.8166 | 4 993 | 0.6273 y 0.8163 | 0.6213 y 0.8127 | 47.27, 154.70, 186.50 | 0.803 | 2.68 | 26 687 | 3.2 min |
| t272:r12 | 275.42 | 1 101.7 | 275.42 | 990 000 | 924 451 | 3 958 | 274.95 | 93.4 % | 96.66 | no llega | 0.7244 | 0.8874 | 4 969 | 0.7135 y 0.8847 | 0.7002 y 0.8783 | 151.60, 224.57, 260.46 | 1.113 | 2.88 | 26 712 | 4.1 min |
| t396:r12 | 397.86 | 1 591.4 | 397.86 | 990 000 | 856 171 | 3 754 | 397.39 | 86.5 % | 58.53 | 287.12 | 0.8221 | 0.9420 | 4 926 | 0.8178 y 0.9391 | 0.7987 y 0.9319 | 224.68, 328.41, 376.26 | 1.607 | 3.26 | 26 750 | 5.7 min |
| t544:r12 | 545.62 | 2 182.5 | 545.62 | 990 000 | 755 291 | 3 435 | 545.15 | 76.3 % | 37.28 | 186.55 | 0.8847 | 0.9669 | 4 842 | 0.8804 y 0.9662 | 0.8584 y 0.9585 | 315.77, 463.29, 520.87 | 2.204 | 3.85 | 26 788 | 7.3 min |
| t792:r12 | 793.36 | 3 173.4 | 793.36 | 990 000 | 561 906 | 2 761 | 792.89 | 56.8 % | 23.52 | 93.56 | 0.9298 | 0.9847 | 4 638 | 0.9285 y 0.9848 | 0.9107 y 0.9788 | 464.64, 690.56, 761.23 | 3.205 | 5.08 | 26 848 | 9.5 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 112.9 y 112.9 | 990 000 | 976 543 (98.6 %) | 0.7219 y 0.8637 | 154.50 (+734.5 % frente a hoy) | 9.32 y 21.21 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r12 | 1,2 | 136.7 y 136.7 | 990 000 | 974 051 (98.4 %) | 0.6335 y 0.7972 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r12 | 1,2 | 198.8 y 198.8 | 990 000 | 961 689 (97.1 %) | 0.6361 y 0.8166 | 159.80 (+763.1 % frente a hoy) | 9.63 y 21.87 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t272:r12 | 1,2 | 275.4 y 275.4 | 990 000 | 924 451 (93.4 %) | 0.7244 y 0.8874 | 96.66 (+422.1 % frente a hoy) | 5.90 y 14.10 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t396:r12 | 1,2 | 397.9 y 397.9 | 990 000 | 856 171 (86.5 %) | 0.8221 y 0.9420 | 58.53 (+216.1 % frente a hoy) | 3.65 y 9.41 | 3.40 y 51.96 | 287.12 (+312.5 % frente a hoy) | 17.14 y 37.53 (extrapolada) | 15.21 y 182.11 |
| t544:r12 | 1,2 | 545.6 y 545.6 | 990 000 | 755 291 (76.3 %) | 0.8847 y 0.9669 | 37.28 (+101.4 % frente a hoy) | 2.40 y 6.80 | 3.40 y 51.96 | 186.55 (+168.0 % frente a hoy) | 11.21 y 25.16 (extrapolada) | 15.21 y 182.11 |
| t792:r12 | 1,2 | 793.4 y 793.4 | 990 000 | 561 906 (56.8 %) | 0.9298 y 0.9847 | 23.52 (+27.0 % frente a hoy) | 1.59 y 5.10 | 3.40 y 51.96 | 93.56 (+34.4 % frente a hoy) | 5.72 y 13.72 (extrapolada) | 15.21 y 182.11 |

**desde cero: la regla del lote, forma (i), W = 8, más recientes** (`zero:batch16:w8:recent`): asentada; 12 medidas en 17.0 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 97.18 | 777.4 | 136.05 | 880 227 | 780 543 | 4 107 | 87.76 | 88.7 % | 59.50 | 315.39 | 0.8615 | 0.9463 | 5 000 | 0.8569 y 0.9452 | 0.8512 y 0.9418 | 0.00, 0.04, 8.93 | 0.855 | 34.49 | 413 221 | 3.8 min |
| arrived | 109.35 | 874.8 | 153.07 | 990 000 | 890 316 | 4 107 | 99.94 | 89.9 % | 59.52 | 331.14 | 0.8548 | 0.9438 | 5 000 | 0.8523 y 0.9422 | 0.8469 y 0.9391 | 0.00, 0.04, 8.93 | 0.859 | 30.67 | 413 225 | 5.0 min |
| t136:r1 | 136.89 | 1 095.1 | 180.60 | 990 000 | 888 524 | 4 101 | 127.47 | 89.7 % | 78.97 | no llega | 0.8262 | 0.9222 | 4 999 | 0.8131 y 0.9176 | 0.8067 y 0.9131 | 0.00, 0.08, 66.44 | 1.081 | 30.69 | 413 237 | 5.6 min |
| t198:r2 | 156.01 | 1 248.1 | 199.73 | 990 000 | 876 382 | 4 062 | 146.60 | 88.5 % | 74.03 | no llega | 0.8296 | 0.9259 | 4 990 | 0.8193 y 0.9233 | 0.8127 y 0.9189 | 0.00, 55.23, 127.17 | 1.236 | 30.77 | 413 245 | 6.1 min |
| t198:r1 | 200.09 | 1 600.7 | 243.81 | 990 000 | 833 109 | 3 914 | 190.67 | 84.2 % | 56.10 | 292.99 | 0.8539 | 0.9433 | 4 949 | 0.8458 y 0.9400 | 0.8349 y 0.9341 | 0.00, 134.59, 173.47 | 1.592 | 31.02 | 413 262 | 7.3 min |
| t272:r2 | 229.17 | 1 833.4 | 272.89 | 990 000 | 798 007 | 3 786 | 219.76 | 80.6 % | 47.46 | 251.16 | 0.8710 | 0.9539 | 4 899 | 0.8622 y 0.9480 | 0.8492 y 0.9413 | 0.59, 162.57, 201.24 | 1.827 | 31.23 | 413 273 | 8.2 min |
| t272:r1 | 272.16 | 2 177.3 | 315.88 | 990 000 | 739 244 | 3 566 | 262.75 | 74.7 % | 38.64 | 227.85 | 0.8901 | 0.9637 | 4 819 | 0.8849 y 0.9611 | 0.8692 y 0.9540 | 105.10, 201.73, 243.17 | 2.174 | 31.59 | 413 289 | 9.3 min |
| t396:r2 | 354.67 | 2 837.4 | 398.39 | 990 000 | 615 078 | 3 078 | 345.26 | 62.1 % | 27.41 | 148.00 | 0.9189 | 0.9771 | 4 604 | 0.9103 y 0.9751 | 0.8916 y 0.9675 | 164.84, 276.20, 323.63 | 2.841 | 32.40 | 413 321 | 10.9 min |
| t396:r1 | 396.61 | 3 172.9 | 440.33 | 990 000 | 545 103 | 2 789 | 387.19 | 55.1 % | 25.21 | 116.30 | 0.9250 | 0.9812 | 4 478 | 0.9207 y 0.9804 | 0.9031 y 0.9734 | 191.77, 314.48, 364.07 | 3.180 | 32.87 | 413 337 | 11.9 min |
| t544:r2 | 500.62 | 4 005.0 | 544.34 | 990 000 | 357 764 | 1 968 | 491.21 | 36.1 % | 20.66 | 79.62 | 0.9418 | 0.9879 | 3 932 | 0.9365 y 0.9877 | 0.9242 y 0.9817 | 257.66, 408.70, 465.13 | 4.020 | 34.23 | 413 381 | 13.8 min |
| t544:r1 | 544.13 | 4 353.0 | 587.85 | 990 000 | 274 400 | 1 576 | 534.71 | 27.7 % | 18.94 | 71.81 | 0.9484 | 0.9897 | 3 544 | 0.9381 y 0.9890 | 0.9283 y 0.9837 | 284.73, 448.10, 507.37 | 4.372 | 34.88 | 413 403 | 14.7 min |
| settled | 675.57 | 5 404.6 | 719.29 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 18.48 | 63.67 | 0.9510 | 0.9924 | 0 | – y – | – y – | 366.53, 570.00, 636.09 | 5.434 | 37.56 | 413 550 | 17.0 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 2 | 97.2 y 136.0 | 880 227 | 780 543 (88.7 %) | 0.8615 y 0.9463 | 59.50 | 3.71 y 9.53 | 3.40 y 51.96 | 315.39 | 18.81 y 41.00 (extrapolada) | 15.21 y 182.11 |
| arrived | – | 109.4 y 153.1 | 990 000 | 890 316 (89.9 %) | 0.8548 y 0.9438 | 59.52 (+221.5 % frente a hoy) | 3.71 y 9.53 | 3.40 y 51.96 | 331.14 (+375.7 % frente a hoy) | 19.74 y 42.94 (extrapolada) | 15.21 y 182.11 |
| t136:r1 | 1 | 136.9 y 180.6 | 990 000 | 888 524 (89.7 %) | 0.8262 y 0.9222 | 78.97 (+326.5 % frente a hoy) | 4.86 y 11.92 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r2 | 2 | 156.0 y 199.7 | 990 000 | 876 382 (88.5 %) | 0.8296 y 0.9259 | 74.03 (+299.8 % frente a hoy) | 4.57 y 11.32 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r1 | 1 | 200.1 y 243.8 | 990 000 | 833 109 (84.2 %) | 0.8539 y 0.9433 | 56.10 (+203.0 % frente a hoy) | 3.51 y 9.11 | 3.40 y 51.96 | 292.99 (+320.9 % frente a hoy) | 17.49 y 38.25 (extrapolada) | 15.21 y 182.11 |
| t272:r2 | 2 | 229.2 y 272.9 | 990 000 | 798 007 (80.6 %) | 0.8710 y 0.9539 | 47.46 (+156.3 % frente a hoy) | 3.00 y 8.05 | 3.40 y 51.96 | 251.16 (+260.8 % frente a hoy) | 15.02 y 33.10 (extrapolada) | 15.21 y 182.11 |
| t272:r1 | 1 | 272.2 y 315.9 | 990 000 | 739 244 (74.7 %) | 0.8901 y 0.9637 | 38.64 (+108.7 % frente a hoy) | 2.48 y 6.96 | 3.40 y 51.96 | 227.85 (+227.3 % frente a hoy) | 13.64 y 30.24 (extrapolada) | 15.21 y 182.11 |
| t396:r2 | 2 | 354.7 y 398.4 | 990 000 | 615 078 (62.1 %) | 0.9189 y 0.9771 | 27.41 (+48.0 % frente a hoy) | 1.82 y 5.58 | 3.40 y 51.96 | 148.00 (+112.6 % frente a hoy) | 8.93 y 20.41 (extrapolada) | 15.21 y 182.11 |
| t396:r1 | 1 | 396.6 y 440.3 | 990 000 | 545 103 (55.1 %) | 0.9250 y 0.9812 | 25.21 (+36.2 % frente a hoy) | 1.69 y 5.31 | 3.40 y 51.96 | 116.30 (+67.1 % frente a hoy) | 7.06 y 16.52 (extrapolada) | 15.21 y 182.11 |
| t544:r2 | 2 | 500.6 y 544.3 | 990 000 | 357 764 (36.1 %) | 0.9418 y 0.9879 | 20.66 (+11.6 % frente a hoy) | 1.42 y 4.75 | 3.40 y 51.96 | 79.62 (+14.4 % frente a hoy) | 4.90 y 12.00 (extrapolada) | 15.21 y 182.11 |
| t544:r1 | 1 | 544.1 y 587.8 | 990 000 | 274 400 (27.7 %) | 0.9484 y 0.9897 | 18.94 (+2.3 % frente a hoy) | 1.32 y 4.54 | 3.40 y 51.96 | 71.81 (+3.2 % frente a hoy) | 4.44 y 11.04 | 15.21 y 182.11 |
| settled | – | 675.6 y 719.3 | 990 000 | 0 (0.0 %) | 0.9510 y 0.9924 | 18.48 (−0.2 % frente a hoy) | 1.29 y 4.48 (extrapolada) | 3.40 y 51.96 | 63.67 (−8.5 % frente a hoy) | 3.96 y 10.04 | 15.21 y 182.11 |

**desde cero: los votos, forma (i), W = 4, más recientes** (`zero:votes16:w4:recent`): acabados los instantes; 7 medidas en 9.5 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 111.96 | 447.9 | 111.96 | 990 000 | 988 811 | 4 107 | 111.89 | 99.9 % | no llega | no llega | 0.4595 | 0.5056 | 5 000 | 0.4479 y 0.4978 | 0.4479 y 0.4978 | 0.00, 0.05, 0.45 | 0.452 | 0.36 | 3 392 | 97 s |
| t136:r12 | 136.90 | 547.6 | 136.90 | 990 000 | 988 811 | 4 107 | 136.82 | 99.9 % | no llega | no llega | 0.4346 | 0.4650 | 5 000 | 0.4267 y 0.4557 | 0.4267 y 0.4557 | 0.00, 0.05, 0.45 | 0.553 | 0.36 | 3 400 | 112 s |
| t198:r12 | 199.40 | 797.6 | 199.40 | 990 000 | 987 732 | 4 104 | 199.32 | 99.8 % | no llega | no llega | 0.4252 | 0.4453 | 5 000 | 0.4198 y 0.4390 | 0.4198 y 0.4391 | 0.10, 164.05, 186.58 | 0.806 | 0.38 | 3 430 | 2.5 min |
| t272:r12 | 272.76 | 1 091.0 | 272.76 | 990 000 | 982 711 | 4 090 | 272.68 | 99.3 % | no llega | no llega | 0.4247 | 0.4453 | 4 999 | 0.4196 y 0.4372 | 0.4199 y 0.4374 | 167.86, 229.48, 261.29 | 1.102 | 0.40 | 3 471 | 3.2 min |
| t396:r12 | 397.18 | 1 588.7 | 397.18 | 990 000 | 973 804 | 4 065 | 397.10 | 98.4 % | no llega | no llega | 0.4273 | 0.4592 | 4 990 | 0.4235 y 0.4530 | 0.4240 y 0.4534 | 239.66, 336.38, 375.01 | 1.605 | 0.44 | 3 544 | 4.6 min |
| t544:r12 | 544.14 | 2 176.5 | 544.14 | 990 000 | 956 835 | 4 017 | 544.06 | 96.7 % | no llega | no llega | 0.4400 | 0.5039 | 4 982 | 0.4348 y 0.4938 | 0.4352 y 0.4939 | 346.38, 465.47, 521.46 | 2.198 | 0.49 | 3 635 | 6.3 min |
| t792:r12 | 792.89 | 3 171.6 | 792.89 | 990 000 | 922 355 | 3 918 | 792.81 | 93.2 % | no llega | no llega | 0.4599 | 0.5735 | 4 961 | 0.4534 y 0.5586 | 0.4540 y 0.5595 | 498.36, 697.43, 761.85 | 3.203 | 0.57 | 3 795 | 9.5 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 112.0 y 112.0 | 990 000 | 988 811 (99.9 %) | 0.4595 y 0.5056 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r12 | 1,2 | 136.9 y 136.9 | 990 000 | 988 811 (99.9 %) | 0.4346 y 0.4650 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r12 | 1,2 | 199.4 y 199.4 | 990 000 | 987 732 (99.8 %) | 0.4252 y 0.4453 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t272:r12 | 1,2 | 272.8 y 272.8 | 990 000 | 982 711 (99.3 %) | 0.4247 y 0.4453 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t396:r12 | 1,2 | 397.2 y 397.2 | 990 000 | 973 804 (98.4 %) | 0.4273 y 0.4592 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t544:r12 | 1,2 | 544.1 y 544.1 | 990 000 | 956 835 (96.7 %) | 0.4400 y 0.5039 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t792:r12 | 1,2 | 792.9 y 792.9 | 990 000 | 922 355 (93.2 %) | 0.4599 y 0.5735 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |

**desde cero: los votos, forma (i), W = 8, más recientes** (`zero:votes16:w8:recent`): asentada; 10 medidas en 20.3 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 97.63 | 781.0 | 136.68 | 884 330 | 177 447 | 4 106 | 20.08 | 20.1 % | 22.94 | 120.16 | 0.9358 | 0.9840 | 4 510 | 0.9328 y 0.9828 | 0.9022 y 0.9696 | 0.00, 0.00, 0.00 | 0.554 | 56.57 | 3 601 077 | 8.0 min |
| arrived | 109.35 | 874.8 | 153.07 | 990 000 | 283 117 | 4 106 | 31.80 | 28.6 % | 24.34 | 133.80 | 0.9328 | 0.9812 | 4 847 | 0.9302 y 0.9810 | 0.9070 y 0.9692 | 0.00, 0.00, 0.00 | 0.590 | 50.54 | 3 601 090 | 8.7 min |
| t136:r1 | 136.46 | 1 091.7 | 180.18 | 990 000 | 282 711 | 4 103 | 58.91 | 28.6 % | 24.11 | 129.43 | 0.9320 | 0.9809 | 4 847 | 0.9294 y 0.9805 | 0.9113 y 0.9711 | 0.00, 0.00, 0.00 | 0.809 | 50.59 | 3 601 134 | 9.6 min |
| t198:r2 | 154.55 | 1 236.4 | 198.27 | 990 000 | 281 042 | 4 089 | 77.00 | 28.4 % | 23.45 | 119.09 | 0.9341 | 0.9814 | 4 833 | 0.9315 y 0.9813 | 0.9187 y 0.9744 | 0.00, 0.00, 0.00 | 0.955 | 50.63 | 3 601 171 | 10.3 min |
| t198:r1 | 198.38 | 1 587.0 | 242.09 | 990 000 | 271 741 | 4 005 | 120.82 | 27.4 % | 21.28 | 110.83 | 0.9380 | 0.9835 | 4 768 | 0.9338 y 0.9831 | 0.9286 y 0.9797 | 0.00, 0.00, 73.81 | 1.309 | 50.73 | 3 601 268 | 11.6 min |
| t272:r2 | 228.32 | 1 826.5 | 272.03 | 990 000 | 262 243 | 3 915 | 150.76 | 26.5 % | 21.41 | 98.69 | 0.9384 | 0.9849 | 4 704 | 0.9352 y 0.9843 | 0.9335 y 0.9822 | 0.00, 0.00, 112.51 | 1.551 | 50.80 | 3 601 338 | 12.5 min |
| t272:r1 | 272.14 | 2 177.1 | 315.85 | 990 000 | 246 581 | 3 757 | 194.58 | 24.9 % | 21.50 | 90.62 | 0.9389 | 0.9859 | 4 578 | 0.9361 y 0.9845 | 0.9385 y 0.9839 | 0.00, 0.00, 158.54 | 1.905 | 50.92 | 3 601 447 | 13.7 min |
| t396:r2 | 352.32 | 2 818.5 | 396.04 | 990 000 | 200 265 | 3 234 | 274.76 | 20.2 % | 21.10 | 85.12 | 0.9425 | 0.9872 | 4 136 | 0.9372 y 0.9861 | 0.9435 y 0.9870 | 0.00, 71.95, 248.63 | 2.553 | 51.15 | 3 601 677 | 16.1 min |
| t396:r1 | 396.01 | 3 168.1 | 439.73 | 990 000 | 163 517 | 2 775 | 318.45 | 16.5 % | 20.37 | 82.78 | 0.9428 | 0.9878 | 3 700 | 0.9376 y 0.9871 | 0.9456 y 0.9883 | 0.00, 178.50, 294.93 | 2.906 | 51.30 | 3 601 834 | 17.5 min |
| settled | 480.44 | 3 843.5 | 524.16 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 18.42 | 69.68 | 0.9505 | 0.9901 | 0 | – y – | – y – | 0.00, 352.47, 391.31 | 3.589 | 51.77 | 3 602 485 | 20.3 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 2 | 97.6 y 136.7 | 884 330 | 177 447 (20.1 %) | 0.9358 y 0.9840 | 22.94 | 1.55 y 5.03 | 3.40 y 51.96 | 120.16 | 7.29 y 16.99 (extrapolada) | 15.21 y 182.11 |
| arrived | – | 109.4 y 153.1 | 990 000 | 283 117 (28.6 %) | 0.9328 y 0.9812 | 24.34 (+31.5 % frente a hoy) | 1.64 y 5.20 | 3.40 y 51.96 | 133.80 (+92.2 % frente a hoy) | 8.09 y 18.67 (extrapolada) | 15.21 y 182.11 |
| t136:r1 | 1 | 136.5 y 180.2 | 990 000 | 282 711 (28.6 %) | 0.9320 y 0.9809 | 24.11 (+30.2 % frente a hoy) | 1.62 y 5.18 | 3.40 y 51.96 | 129.43 (+86.0 % frente a hoy) | 7.84 y 18.13 (extrapolada) | 15.21 y 182.11 |
| t198:r2 | 2 | 154.6 y 198.3 | 990 000 | 281 042 (28.4 %) | 0.9341 y 0.9814 | 23.45 (+26.7 % frente a hoy) | 1.58 y 5.09 | 3.40 y 51.96 | 119.09 (+71.1 % frente a hoy) | 7.23 y 16.86 (extrapolada) | 15.21 y 182.11 |
| t198:r1 | 1 | 198.4 y 242.1 | 990 000 | 271 741 (27.4 %) | 0.9380 y 0.9835 | 21.28 (+15.0 % frente a hoy) | 1.46 y 4.83 | 3.40 y 51.96 | 110.83 (+59.2 % frente a hoy) | 6.74 y 15.84 (extrapolada) | 15.21 y 182.11 |
| t272:r2 | 2 | 228.3 y 272.0 | 990 000 | 262 243 (26.5 %) | 0.9384 y 0.9849 | 21.41 (+15.6 % frente a hoy) | 1.46 y 4.84 | 3.40 y 51.96 | 98.69 (+41.8 % frente a hoy) | 6.02 y 14.35 (extrapolada) | 15.21 y 182.11 |
| t272:r1 | 1 | 272.1 y 315.9 | 990 000 | 246 581 (24.9 %) | 0.9389 y 0.9859 | 21.50 (+16.1 % frente a hoy) | 1.47 y 4.85 | 3.40 y 51.96 | 90.62 (+30.2 % frente a hoy) | 5.55 y 13.36 (extrapolada) | 15.21 y 182.11 |
| t396:r2 | 2 | 352.3 y 396.0 | 990 000 | 200 265 (20.2 %) | 0.9425 y 0.9872 | 21.10 (+14.0 % frente a hoy) | 1.44 y 4.81 | 3.40 y 51.96 | 85.12 (+22.3 % frente a hoy) | 5.22 y 12.68 (extrapolada) | 15.21 y 182.11 |
| t396:r1 | 1 | 396.0 y 439.7 | 990 000 | 163 517 (16.5 %) | 0.9428 y 0.9878 | 20.37 (+10.0 % frente a hoy) | 1.40 y 4.72 | 3.40 y 51.96 | 82.78 (+18.9 % frente a hoy) | 5.08 y 12.39 (extrapolada) | 15.21 y 182.11 |
| settled | – | 480.4 y 524.2 | 990 000 | 0 (0.0 %) | 0.9505 y 0.9901 | 18.42 (−0.5 % frente a hoy) | 1.29 y 4.48 (extrapolada) | 3.40 y 51.96 | 69.68 (+0.1 % frente a hoy) | 4.31 y 10.78 | 15.21 y 182.11 |

**desde cero: por demanda (`both:80`, con su arranque por centroide), W = 4** (`zero:demand:w4`): asentada; 7 medidas en 22.8 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | del reloj, en bloques de más de 1 000 postings | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 130.32 | 521.3 | 130.32 | 990 000 | 889 672 | 4 107 | 130.32 | 89.9 % | 125.84 | no llega | 0.8023 | 0.8988 | 4 987 | 0.7907 y 0.8933 | 0.7803 y 0.8869 | 61.78, 109.20, 128.22 | 0.365 | 0.07 | 915 647 | 0.0 % | 15.0 min |
| t136:r12 | 184.79 | 739.2 | 184.79 | 990 000 | 840 399 | 4 101 | 184.79 | 84.9 % | 136.98 | no llega | 0.8048 | 0.9005 | 4 944 | 0.7935 y 0.8934 | 0.7791 y 0.8841 | 81.52, 153.12, 181.52 | 0.575 | 0.07 | 915 648 | 0.0 % | 15.9 min |
| t198:r12 | 227.09 | 908.4 | 227.09 | 990 000 | 807 571 | 4 101 | 227.09 | 81.6 % | 137.85 | no llega | 0.8079 | 0.8994 | 4 924 | 0.7979 y 0.8978 | 0.7794 y 0.8859 | 95.22, 177.99, 221.37 | 0.745 | 0.07 | 915 649 | 0.0 % | 16.6 min |
| t272:r12 | 282.49 | 1 130.0 | 282.49 | 990 000 | 745 645 | 4 098 | 282.49 | 75.3 % | 148.06 | no llega | 0.8183 | 0.9024 | 4 850 | 0.8022 y 0.8989 | 0.7771 y 0.8823 | 126.35, 237.13, 277.90 | 0.969 | 0.07 | 915 650 | 0.0 % | 17.6 min |
| t396:r12 | 407.41 | 1 629.7 | 407.41 | 990 000 | 586 392 | 4 029 | 407.41 | 59.2 % | 117.29 | no llega | 0.8441 | 0.9206 | 4 492 | 0.8192 y 0.9071 | 0.7775 y 0.8788 | 213.45, 342.50, 397.18 | 1.474 | 0.08 | 915 654 | 0.0 % | 18.9 min |
| t544:r12 | 560.49 | 2 242.0 | 560.49 | 990 000 | 377 342 | 3 565 | 560.49 | 38.1 % | 80.73 | 400.31 | 0.8810 | 0.9419 | 3 793 | 0.8468 y 0.9325 | 0.7968 y 0.8996 | 300.35, 465.05, 535.74 | 2.093 | 0.09 | 915 662 | 0.0 % | 21.0 min |
| settled | 750.77 | 3 003.1 | 750.77 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 28.62 | 170.76 | 0.9270 | 0.9747 | 0 | – y – | – y – | 423.83, 659.88, 722.39 | 2.861 | 0.14 | 915 719 | 0.0 % | 22.8 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 130.3 y 130.3 | 990 000 | 889 672 (89.9 %) | 0.8023 y 0.8988 | 125.84 (+579.7 % frente a hoy) | 7.62 y 17.69 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r12 | 1,2 | 184.8 y 184.8 | 990 000 | 840 399 (84.9 %) | 0.8048 y 0.9005 | 136.98 (+639.9 % frente a hoy) | 8.28 y 19.06 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r12 | 1,2 | 227.1 y 227.1 | 990 000 | 807 571 (81.6 %) | 0.8079 y 0.8994 | 137.85 (+644.6 % frente a hoy) | 8.33 y 19.17 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t272:r12 | 1,2 | 282.5 y 282.5 | 990 000 | 745 645 (75.3 %) | 0.8183 y 0.9024 | 148.06 (+699.7 % frente a hoy) | 8.94 y 20.42 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t396:r12 | 1,2 | 407.4 y 407.4 | 990 000 | 586 392 (59.2 %) | 0.8441 y 0.9206 | 117.29 (+533.5 % frente a hoy) | 7.12 y 16.64 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t544:r12 | 1,2 | 560.5 y 560.5 | 990 000 | 377 342 (38.1 %) | 0.8810 y 0.9419 | 80.73 (+336.1 % frente a hoy) | 4.96 y 12.14 (extrapolada) | 3.40 y 51.96 | 400.31 (+475.1 % frente a hoy) | 23.82 y 51.45 (extrapolada) | 15.21 y 182.11 |
| settled | – | 750.8 y 750.8 | 990 000 | 0 (0.0 %) | 0.9270 y 0.9747 | 28.62 (+54.6 % frente a hoy) | 1.89 y 5.73 | 3.40 y 51.96 | 170.76 (+145.3 % frente a hoy) | 10.28 y 23.21 (extrapolada) | 15.21 y 182.11 |

**desde cero: por demanda (`both:80`, con su arranque por centroide), W = 8** (`zero:demand:w8`): asentada; 9 medidas en 12.0 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | del reloj, en bloques de más de 1 000 postings | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 122.43 | 979.4 | 166.15 | 990 000 | 798 675 | 4 107 | 122.43 | 80.7 % | 114.43 | no llega | 0.8276 | 0.9102 | 4 993 | 0.8203 y 0.9128 | 0.8012 y 0.9014 | 57.50, 98.41, 120.06 | 0.612 | 0.07 | 921 050 | 0.0 % | 3.2 min |
| t136:r2 | 122.43 | 979.4 | 166.15 | 990 000 | 798 675 | 4 107 | 122.43 | 80.7 % | 114.43 | no llega | 0.8276 | 0.9102 | 4 993 | 0.8203 y 0.9128 | 0.8012 y 0.9014 | 57.50, 98.41, 120.06 | 0.612 | 0.07 | 921 050 | 0.0 % | 3.7 min |
| t136:r1 | 169.54 | 1 356.3 | 213.25 | 990 000 | 711 388 | 4 098 | 169.54 | 71.9 % | 107.60 | no llega | 0.8332 | 0.9196 | 4 860 | 0.8260 y 0.9155 | 0.7987 y 0.8979 | 70.78, 132.10, 165.82 | 0.977 | 0.08 | 921 051 | 0.0 % | 4.8 min |
| t198:r2 | 169.54 | 1 356.3 | 213.25 | 990 000 | 711 388 | 4 098 | 169.54 | 71.9 % | 107.60 | no llega | 0.8332 | 0.9196 | 4 860 | 0.8260 y 0.9155 | 0.7987 y 0.8979 | 70.78, 132.10, 165.82 | 0.977 | 0.08 | 921 051 | 0.0 % | 5.3 min |
| t198:r1 | 199.26 | 1 594.1 | 242.98 | 990 000 | 638 772 | 4 093 | 199.26 | 64.5 % | 104.31 | no llega | 0.8404 | 0.9230 | 4 724 | 0.8328 y 0.9200 | 0.7997 y 0.9000 | 84.15, 156.33, 193.37 | 1.218 | 0.08 | 921 052 | 0.0 % | 6.2 min |
| t272:r2 | 237.07 | 1 896.6 | 280.79 | 990 000 | 522 089 | 4 062 | 237.07 | 52.7 % | 88.64 | 438.21 | 0.8548 | 0.9323 | 4 485 | 0.8423 y 0.9257 | 0.7975 y 0.8971 | 108.32, 186.93, 228.79 | 1.523 | 0.08 | 921 054 | 0.0 % | 7.9 min |
| t272:r1 | 279.90 | 2 239.2 | 323.62 | 990 000 | 414 324 | 3 898 | 279.90 | 41.9 % | 69.36 | 368.52 | 0.8739 | 0.9456 | 4 099 | 0.8543 y 0.9347 | 0.8077 y 0.9037 | 128.54, 214.74, 266.06 | 1.869 | 0.09 | 921 056 | 0.0 % | 9.5 min |
| t396:r2 | 356.88 | 2 855.0 | 400.59 | 990 000 | 169 042 | 2 591 | 356.87 | 17.1 % | 39.23 | 197.82 | 0.9120 | 0.9689 | 2 546 | 0.8800 y 0.9555 | 0.8474 y 0.9288 | 171.28, 284.09, 337.04 | 2.491 | 0.10 | 921 063 | 0.0 % | 11.2 min |
| settled | 391.86 | 3 134.9 | 435.58 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 26.60 | 167.19 | 0.9312 | 0.9774 | 0 | – y – | – y – | 199.23, 320.19, 370.04 | 2.774 | 0.15 | 921 085 | 0.0 % | 12.0 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 122.4 y 166.1 | 990 000 | 798 675 (80.7 %) | 0.8276 y 0.9102 | 114.43 (+518.1 % frente a hoy) | 6.95 y 16.29 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r2 | 2 | 122.4 y 166.1 | 990 000 | 798 675 (80.7 %) | 0.8276 y 0.9102 | 114.43 (+518.1 % frente a hoy) | 6.95 y 16.29 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r1 | 1 | 169.5 y 213.3 | 990 000 | 711 388 (71.9 %) | 0.8332 y 0.9196 | 107.60 (+481.2 % frente a hoy) | 6.55 y 15.45 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r2 | 2 | 169.5 y 213.3 | 990 000 | 711 388 (71.9 %) | 0.8332 y 0.9196 | 107.60 (+481.2 % frente a hoy) | 6.55 y 15.45 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r1 | 1 | 199.3 y 243.0 | 990 000 | 638 772 (64.5 %) | 0.8404 y 0.9230 | 104.31 (+463.4 % frente a hoy) | 6.35 y 15.04 (extrapolada) | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t272:r2 | 2 | 237.1 y 280.8 | 990 000 | 522 089 (52.7 %) | 0.8548 y 0.9323 | 88.64 (+378.8 % frente a hoy) | 5.43 y 13.11 (extrapolada) | 3.40 y 51.96 | 438.21 (+529.6 % frente a hoy) | 26.05 y 56.11 (extrapolada) | 15.21 y 182.11 |
| t272:r1 | 1 | 279.9 y 323.6 | 990 000 | 414 324 (41.9 %) | 0.8739 y 0.9456 | 69.36 (+274.6 % frente a hoy) | 4.29 y 10.74 | 3.40 y 51.96 | 368.52 (+429.4 % frente a hoy) | 21.94 y 47.54 (extrapolada) | 15.21 y 182.11 |
| t396:r2 | 2 | 356.9 y 400.6 | 990 000 | 169 042 (17.1 %) | 0.9120 y 0.9689 | 39.23 (+111.9 % frente a hoy) | 2.51 y 7.04 | 3.40 y 51.96 | 197.82 (+184.2 % frente a hoy) | 11.87 y 26.54 (extrapolada) | 15.21 y 182.11 |
| settled | – | 391.9 y 435.6 | 990 000 | 0 (0.0 %) | 0.9312 y 0.9774 | 26.60 (+43.7 % frente a hoy) | 1.77 y 5.48 | 3.40 y 51.96 | 167.19 (+140.2 % frente a hoy) | 10.06 y 22.77 (extrapolada) | 15.21 y 182.11 |

