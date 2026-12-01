**1M: time-part4-est.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.

**desde cero: los votos, forma (i), W = 8, más recientes** (`zero:votes16:w8:recent`): asentada; 4 medidas en 11.7 min de pared.
Llegan 990 000 vectores a 9 058.0 por segundo, en 109.3 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 97.14 | 777.1 | 136.00 | 879 921 | 1 | 1 | 0.00 | 0.0 % | 19.54 | 87.50 | 0.9463 | 0.9882 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 0.475 | 69.21 | 4 391 365 | 8.9 min |
| arrived | 109.41 | 875.3 | 153.13 | 990 000 | 72 880 | 4 106 | 8.57 | 7.4 % | 20.79 | 96.81 | 0.9431 | 0.9861 | 2 663 | 0.9386 y 0.9855 | 0.9171 y 0.9753 | 0.00, 0.00, 0.00 | 0.515 | 64.07 | 4 522 229 | 9.9 min |
| t136:r1 | 136.03 | 1 088.2 | 179.75 | 990 000 | 48 154 | 3 108 | 35.19 | 4.9 % | 20.46 | 85.11 | 0.9449 | 0.9877 | 1 901 | 0.9413 y 0.9872 | 0.9500 y 0.9867 | 0.00, 0.00, 24.99 | 0.730 | 64.44 | 4 522 591 | 11.0 min |
| settled | 148.47 | 1 187.8 | 192.19 | 990 000 | 0 | 0 | 0.00 | 0.0 % | 19.47 | 75.92 | 0.9473 | 0.9891 | 0 | – y – | – y – | 0.00, 0.00, 42.39 | 0.831 | 64.78 | 4 523 120 | 11.7 min |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| t136:r2 | 2 | 97.1 y 136.0 | 879 921 | 1 (0.0 %) | 0.9463 y 0.9882 | 19.54 | 1.35 y 4.61 | 3.40 y 51.96 | 87.50 | 5.36 y 12.97 (extrapolada) | 15.21 y 182.11 |
| arrived | – | 109.4 y 153.1 | 990 000 | 72 880 (7.4 %) | 0.9431 y 0.9861 | 20.79 (+12.3 % frente a hoy) | 1.43 y 4.77 | 3.40 y 51.96 | 96.81 (+39.1 % frente a hoy) | 5.91 y 14.12 (extrapolada) | 15.21 y 182.11 |
| t136:r1 | 1 | 136.0 y 179.7 | 990 000 | 48 154 (4.9 %) | 0.9449 y 0.9877 | 20.46 (+10.5 % frente a hoy) | 1.41 y 4.73 | 3.40 y 51.96 | 85.11 (+22.3 % frente a hoy) | 5.22 y 12.68 (extrapolada) | 15.21 y 182.11 |
| settled | – | 148.5 y 192.2 | 990 000 | 0 (0.0 %) | 0.9473 y 0.9891 | 19.47 (+5.2 % frente a hoy) | 1.35 y 4.60 | 3.40 y 51.96 | 75.92 (+9.1 % frente a hoy) | 4.68 y 11.55 (extrapolada) | 15.21 y 182.11 |

