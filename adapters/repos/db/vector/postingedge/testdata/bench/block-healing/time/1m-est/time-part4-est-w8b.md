**1M: time-part4-est-w8b.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.

**desde cero: los votos, forma (i), W = 8, más recientes** (`zero:votes16:w8:recent`): asentada; 4 medidas en 11.7 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 97.14 | 777.1 | 136.00 | 879 921 | 1 | 1 | 0.00 | 0.0 % | 19.59 | 85.02 | 0.9475 | 0.9882 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 0.472 | 69.20 | 4 406 263 | 8.9 min |
| arrived | 109.48 | 875.9 | 153.20 | 990 000 | 71 548 | 4 106 | 8.53 | 7.2 % | 20.87 | 100.73 | 0.9436 | 0.9863 | 2 632 | 0.9395 y 0.9854 | 0.9178 y 0.9740 | 0.00, 0.00, 0.00 | 0.513 | 64.14 | 4 539 672 | 9.9 min |
| t136:r1 | 136.04 | 1 088.3 | 179.76 | 990 000 | 46 683 | 3 072 | 35.09 | 4.7 % | 20.39 | 85.14 | 0.9445 | 0.9877 | 1 837 | 0.9402 y 0.9869 | 0.9464 y 0.9873 | 0.00, 0.00, 25.13 | 0.728 | 64.52 | 4 540 036 | 11.0 min |
| settled | 147.70 | 1 181.6 | 191.42 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 19.47 | 77.76 | 0.9473 | 0.9886 | 0 | – y – | – y – | 0.00, 0.00, 41.52 | 0.822 | 64.84 | 4 540 543 | 11.7 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 2 | 97.1 y 136.0 | 879 921 | 1 (0.0 %) | 0.9475 y 0.9882 | 19.59 | 1.36 y 4.62 | 3.40 y 51.96 | 85.02 | 5.22 y 12.67 (extrapolada) | 15.21 y 182.11 |
| arrived | – | 109.5 y 153.2 | 990 000 | 71 548 (7.2 %) | 0.9436 y 0.9863 | 20.87 (+12.7 % frente a hoy) | 1.43 y 4.78 | 3.40 y 51.96 | 100.73 (+44.7 % frente a hoy) | 6.14 y 14.60 (extrapolada) | 15.21 y 182.11 |
| t136:r1 | 1 | 136.0 y 179.8 | 990 000 | 46 683 (4.7 %) | 0.9445 y 0.9877 | 20.39 (+10.1 % frente a hoy) | 1.40 y 4.72 | 3.40 y 51.96 | 85.14 (+22.3 % frente a hoy) | 5.22 y 12.68 (extrapolada) | 15.21 y 182.11 |
| settled | – | 147.7 y 191.4 | 990 000 | 0 (0.0 %) | 0.9473 y 0.9886 | 19.47 (+5.2 % frente a hoy) | 1.35 y 4.60 | 3.40 y 51.96 | 77.76 (+11.7 % frente a hoy) | 4.79 y 11.77 (extrapolada) | 15.21 y 182.11 |

