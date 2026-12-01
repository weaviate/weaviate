**1M: time-part4-est-w4.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.

**desde cero: los votos, forma (i), W = 4, más recientes** (`zero:votes16:w4:recent`): acabados los instantes; 7 medidas en 12.0 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 109.31 | 437.2 | 109.31 | 990 000 | 986 609 | 4 107 | 109.20 | 99.7 % | no llega | no llega | 0.5233 | 0.6288 | 5 000 | 0.5207 y 0.6297 | 0.5205 y 0.6294 | 0.03, 0.42, 2.09 | 0.441 | 0.86 | 5 787 | 2.1 min |
| t136:r12 | 137.60 | 550.4 | 137.60 | 990 000 | 986 609 | 4 107 | 137.50 | 99.7 % | no llega | no llega | 0.4724 | 0.5625 | 5 000 | 0.4676 y 0.5589 | 0.4678 y 0.5589 | 0.03, 0.42, 2.09 | 0.556 | 0.86 | 5 800 | 2.4 min |
| t198:r12 | 199.22 | 796.9 | 199.22 | 990 000 | 984 811 | 4 102 | 199.11 | 99.5 % | no llega | no llega | 0.4531 | 0.5190 | 5 000 | 0.4457 y 0.5119 | 0.4460 y 0.5117 | 0.16, 145.60, 180.25 | 0.805 | 0.89 | 5 844 | 3.1 min |
| t272:r12 | 272.27 | 1 089.1 | 272.27 | 990 000 | 977 313 | 4 081 | 272.17 | 98.7 % | no llega | no llega | 0.4552 | 0.5320 | 4 999 | 0.4500 y 0.5259 | 0.4498 y 0.5251 | 150.21, 221.47, 253.48 | 1.100 | 0.92 | 5 905 | 4.0 min |
| t396:r12 | 396.82 | 1 587.3 | 396.82 | 990 000 | 958 218 | 4 027 | 396.72 | 96.8 % | no llega | no llega | 0.4669 | 0.5658 | 4 983 | 0.4602 y 0.5645 | 0.4601 y 0.5633 | 236.91, 330.67, 374.92 | 1.603 | 0.98 | 6 018 | 5.6 min |
| t544:r12 | 544.98 | 2 179.9 | 544.98 | 990 000 | 925 524 | 3 933 | 544.87 | 93.5 % | no llega | no llega | 0.4895 | 0.6370 | 4 964 | 0.4766 y 0.6258 | 0.4764 y 0.6247 | 346.57, 473.55, 520.55 | 2.202 | 1.06 | 6 160 | 7.9 min |
| t792:r12 | 792.26 | 3 169.0 | 792.26 | 990 000 | 880 602 | 3 801 | 792.15 | 88.9 % | no llega | no llega | 0.5133 | 0.7064 | 4 947 | 0.5101 y 0.7017 | 0.5128 y 0.7025 | 454.58, 683.21, 762.69 | 3.201 | 1.19 | 6 405 | 12.0 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.00 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 109.3 y 109.3 | 990 000 | 986 609 (99.7 %) | 0.5233 y 0.6288 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t136:r12 | 1,2 | 137.6 y 137.6 | 990 000 | 986 609 (99.7 %) | 0.4724 y 0.5625 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t198:r12 | 1,2 | 199.2 y 199.2 | 990 000 | 984 811 (99.5 %) | 0.4531 y 0.5190 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t272:r12 | 1,2 | 272.3 y 272.3 | 990 000 | 977 313 (98.7 %) | 0.4552 y 0.5320 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t396:r12 | 1,2 | 396.8 y 396.8 | 990 000 | 958 218 (96.8 %) | 0.4669 y 0.5658 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t544:r12 | 1,2 | 545.0 y 545.0 | 990 000 | 925 524 (93.5 %) | 0.4895 y 0.6370 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |
| t792:r12 | 1,2 | 792.3 y 792.3 | 990 000 | 880 602 (88.9 %) | 0.5133 y 0.7064 | no llega | – | 3.40 y 51.96 | no llega | – | 15.21 y 182.11 |

