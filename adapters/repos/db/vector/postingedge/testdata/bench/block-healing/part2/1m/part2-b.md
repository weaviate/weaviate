**1M: 990 000 vectores en 4 107 postings, 1000 queries. Parte de 495 000 vectores; 10 ráfagas de 49 500 y 20 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse | aguanta | sí | 5.470 ms y 61.30 | 21 | ninguna | ninguno | −0.0013 | −0.0006 | entero | no |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 50 % con la regla del lote, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.739 ms y 47.62 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.739 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 25 % con la regla del lote, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.196 ms y 35.48 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.196 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 16, m = 4), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.934 ms y 24.08 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.934 ms de CPU por vector llegado y el 86.1 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 32, m = 8), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.058 ms y 29.29 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.058 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r6) | no | 3.653 ms y 43.42 | 8 | b10, r2, r5, r6, r7 | r2 | +0.0065 | −0.0006 | cortado por deriva (tres medidas seguidas fuera), tras r7 y antes de r8, con 3.653 ms de CPU por vector llegado y el 98.3 % de las aristas por bloques | no |
| búsquedas propias, ef 20 (el de 0.95), regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.220 ms y 1.11 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.220 ms de CPU por vector llegado y el 84.6 % de las aristas por bloques | no |
| búsquedas propias, ef 80, regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 4.407 ms y 1.17 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 4.407 ms de CPU por vector llegado y el 85.2 % de las aristas por bloques | no |
| búsquedas propias, ef 160, regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 5.667 ms y 1.18 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.667 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques | no |
| búsquedas propias, ef 20 (el de 0.95), regla vieja (sanado al meter menos de 2 entradas) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 1.838 ms y 0.52 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 1.838 ms de CPU por vector llegado y el 77.9 % de las aristas por bloques | no |
| búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 7.235 ms y 2.08 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 7.235 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 8.571 ms y 2.06 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 8.571 ms de CPU por vector llegado y el 86.3 % de las aristas por bloques | no |
| búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 9.527 ms y 1.95 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 9.527 ms de CPU por vector llegado y el 86.3 % de las aristas por bloques | no |
| umbral 0.25, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.638 ms y 6.61 | 15 | b10, r1, r4, r9, r12, r13, r14 | r4, r9 | +0.0003 | −0.0023 | cortado por deriva (tres medidas seguidas fuera), tras r14 y antes de r15, con 3.638 ms de CPU por vector llegado y el 100.0 % de las aristas por bloques | no |
| umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | aguanta | sí | 6.605 ms y 11.64 | 21 | ninguna | ninguno | +0.0002 | −0.0002 | entero | no |
| umbral 0.50, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.752 ms y 4.34 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.752 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques | no |
| umbral 0.25, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.338 ms y 5.63 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.338 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques | no |

Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy (9.40 ms).
Entre las que completan, la que menos CPU gasta: umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse, con 5.470 ms y 61.30 postings cargados por vector llegado.

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=100`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.051 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.15 | −9.7 % | 90.38 | −27.2 % | 0.9440 | +0.0087 | 0.9884 | +0.0039 | +43.7 % | 42.1 % | 0.051 | 2.668 | 5.98 | 139 | 242 | 49 500 de 49 500 (100.0 %) | – | 1.600 | 1.600 | 57.55 | 57.5 | 4.2 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 95.68 | −0.5 % | 0.9418 | +0.0011 | 0.9879 | +0.0014 | +44.3 % | 36.1 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.06 | −6.5 % | 81.32 | −15.5 % | 0.9462 | +0.0055 | 0.9893 | +0.0028 | +37.1 % | 49.1 % | 0.060 | 1.774 | 3.93 | 100 | 177 | 49 500 de 49 500 (100.0 %) | – | 1.736 | 1.736 | 57.55 | 57.5 | 4.4 |
| b3 | llegada | hoy recortado | 21.39 | −3.2 % | 91.84 | −9.8 % | 0.9433 | +0.0018 | 0.9876 | +0.0006 | +37.6 % | 42.7 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.02 | −4.9 % | 77.13 | −24.2 % | 0.9460 | +0.0045 | 0.9898 | +0.0028 | +31.1 % | 54.9 % | 0.062 | 1.673 | 3.58 | 92 | 164 | 49 500 de 49 500 (100.0 %) | – | 1.865 | 1.865 | 57.54 | 57.5 | 4.1 |
| b4 | llegada | hoy recortado | 20.29 | −4.9 % | 73.80 | −20.8 % | 0.9483 | +0.0034 | 0.9905 | +0.0023 | +31.6 % | 48.3 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 19.65 | −7.9 % | 75.50 | −18.9 % | 0.9486 | +0.0037 | 0.9902 | +0.0020 | +25.8 % | 59.9 % | 0.062 | 1.656 | 3.41 | 88 | 155 | 49 500 de 49 500 (100.0 %) | – | 1.995 | 1.995 | 57.34 | 57.3 | 4.0 |
| b5 | llegada | hoy recortado | 20.05 | +0.3 % | 73.53 | −14.7 % | 0.9480 | +0.0015 | 0.9905 | +0.0018 | +26.1 % | 53.2 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 19.57 | −2.1 % | 73.72 | −14.5 % | 0.9497 | +0.0032 | 0.9904 | +0.0017 | +20.9 % | 64.1 % | 0.062 | 1.672 | 3.30 | 85 | 150 | 49 500 de 49 500 (100.0 %) | – | 2.126 | 2.126 | 57.39 | 57.4 | 3.9 |
| b6 | llegada | hoy recortado | 19.39 | −2.5 % | 75.70 | −4.6 % | 0.9474 | +0.0015 | 0.9897 | +0.0003 | +21.3 % | 57.4 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.34 | −2.8 % | 69.60 | −12.2 % | 0.9475 | +0.0016 | 0.9909 | +0.0015 | +16.5 % | 67.7 % | 0.065 | 1.712 | 3.29 | 86 | 152 | 49 500 de 49 500 (100.0 %) | – | 2.257 | 2.257 | 57.23 | 57.2 | 3.8 |
| b7 | llegada | hoy recortado | 20.37 | +3.6 % | 68.46 | −6.6 % | 0.9448 | −0.0010 | 0.9911 | +0.0012 | +16.9 % | 61.1 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 19.73 | +0.4 % | 67.13 | −8.4 % | 0.9470 | +0.0012 | 0.9915 | +0.0016 | +12.5 % | 70.9 % | 0.067 | 1.789 | 3.31 | 86 | 152 | 49 500 de 49 500 (100.0 %) | – | 2.391 | 2.391 | 57.31 | 57.3 | 3.7 |
| b8 | llegada | hoy recortado | 19.76 | +1.6 % | 71.07 | −4.9 % | 0.9474 | −0.0012 | 0.9904 | +0.0007 | +12.9 % | 64.3 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 19.12 | −1.7 % | 69.17 | −7.4 % | 0.9486 | +0.0000 | 0.9910 | +0.0013 | +8.9 % | 73.6 % | 0.066 | 1.806 | 3.26 | 84 | 152 | 49 500 de 49 500 (100.0 %) | – | 2.520 | 2.520 | 57.15 | 57.1 | 3.7 |
| b9 | llegada | hoy recortado | 19.63 | +3.5 % | 70.20 | −4.3 % | 0.9484 | −0.0007 | 0.9903 | +0.0006 | +9.2 % | 67.2 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 19.09 | +0.7 % | 68.34 | −6.8 % | 0.9491 | +0.0000 | 0.9903 | +0.0006 | +5.5 % | 76.0 % | 0.067 | 1.863 | 3.26 | 85 | 150 | 49 500 de 49 500 (100.0 %) | – | 2.650 | 2.650 | 57.25 | 57.2 | 3.7 |
| b10 | llegada | hoy | 19.47 | +5.2 % | 69.65 | +0.1 % | 0.9484 | −0.0019 | 0.9901 | +0.0000 | +5.9 % | 69.7 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 18.98 | +2.5 % | 65.58 | −5.8 % | 0.9497 | −0.0006 | 0.9910 | +0.0009 | +2.5 % | 78.1 % | 0.068 | 1.935 | 3.27 | 86 | 151 | 49 500 de 49 500 (100.0 %) | – | 2.782 | 2.782 | 57.33 | 57.3 | 3.7 |
| r1 | llegada | hoy | 18.89 | +2.0 % | 70.14 | +0.8 % | 0.9488 | −0.0015 | 0.9902 | +0.0001 | +1.2 % | 73.6 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.36 | −0.8 % | 63.73 | −8.4 % | 0.9500 | −0.0003 | 0.9913 | +0.0012 | +4.4 % | 82.9 % | 0.068 | 2.333 | 3.95 | 97 | 170 | 49 500 de 49 500 (100.0 %) | – | 2.776 | 2.776 | 57.03 | 57.0 | 4.9 |
| r2 | llegada | hoy | 18.87 | +1.9 % | 68.24 | −2.0 % | 0.9490 | −0.0013 | 0.9903 | +0.0002 | +3.1 % | 78.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 18.37 | −0.8 % | 61.94 | −11.0 % | 0.9501 | −0.0002 | 0.9916 | +0.0015 | +5.7 % | 86.8 % | 0.069 | 2.344 | 3.96 | 98 | 171 | 49 500 de 49 500 (100.0 %) | – | 2.778 | 2.778 | 57.56 | 57.6 | 3.9 |
| r3 | llegada | hoy | 19.46 | +5.1 % | 65.31 | −6.2 % | 0.9484 | −0.0019 | 0.9912 | +0.0011 | +4.4 % | 81.5 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 18.38 | −0.7 % | 61.56 | −11.6 % | 0.9501 | −0.0002 | 0.9916 | +0.0015 | +6.8 % | 90.1 % | 0.069 | 2.400 | 4.00 | 100 | 175 | 49 500 de 49 500 (100.0 %) | – | 2.775 | 2.775 | 57.71 | 57.7 | 3.6 |
| r4 | llegada | hoy | 19.45 | +5.1 % | 67.80 | −2.6 % | 0.9484 | −0.0019 | 0.9906 | +0.0005 | +5.4 % | 84.4 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r4 | sanada | hoy | 18.41 | −0.5 % | 61.88 | −11.1 % | 0.9500 | −0.0003 | 0.9918 | +0.0017 | +7.8 % | 92.9 % | 0.068 | 2.407 | 4.03 | 101 | 176 | 49 500 de 49 500 (100.0 %) | – | 2.779 | 2.779 | 57.67 | 57.7 | 3.5 |
| r5 | llegada | hoy | 19.07 | +3.0 % | 63.18 | −9.2 % | 0.9483 | −0.0020 | 0.9916 | +0.0015 | +6.3 % | 86.8 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r5 | sanada | hoy | 18.43 | −0.4 % | 62.53 | −10.2 % | 0.9504 | +0.0001 | 0.9918 | +0.0017 | +8.5 % | 95.1 % | 0.070 | 2.390 | 4.02 | 101 | 178 | 49 500 de 49 500 (100.0 %) | – | 2.740 | 2.740 | 57.62 | 57.6 | 3.5 |
| r6 | llegada | hoy | 18.48 | −0.2 % | 62.89 | −9.6 % | 0.9506 | +0.0003 | 0.9919 | +0.0018 | +7.0 % | 88.8 % | 0.073 | – | – | – | – | – | – | – | – | – | – | – |
| r6 | sanada | hoy | 18.93 | +2.3 % | 62.24 | −10.6 % | 0.9494 | −0.0009 | 0.9923 | +0.0022 | +9.2 % | 96.9 % | 0.073 | 2.417 | 4.02 | 101 | 177 | 49 500 de 49 500 (100.0 %) | – | 2.775 | 2.775 | 57.80 | 57.8 | 3.6 |
| r7 | llegada | hoy | 18.93 | +2.2 % | 65.86 | −5.4 % | 0.9479 | −0.0024 | 0.9910 | +0.0009 | +7.6 % | 90.2 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r7 | sanada | hoy | 18.41 | −0.6 % | 63.89 | −8.2 % | 0.9502 | −0.0001 | 0.9921 | +0.0020 | +9.7 % | 98.3 % | 0.070 | 2.410 | 4.01 | 100 | 177 | 49 500 de 49 500 (100.0 %) | – | 2.779 | 2.779 | 57.75 | 57.8 | 3.7 |
| r8 | llegada | hoy | 18.90 | +2.1 % | 66.07 | −5.1 % | 0.9493 | −0.0010 | 0.9910 | +0.0009 | +8.1 % | 91.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r8 | sanada | hoy | 18.42 | −0.5 % | 64.00 | −8.1 % | 0.9505 | +0.0002 | 0.9921 | +0.0020 | +10.2 % | 99.3 % | 0.069 | 2.401 | 4.00 | 100 | 176 | 49 500 de 49 500 (100.0 %) | – | 2.776 | 2.776 | 57.47 | 57.5 | 3.5 |
| r9 | llegada | hoy | 18.93 | +2.3 % | 65.36 | −6.1 % | 0.9494 | −0.0009 | 0.9908 | +0.0007 | +8.5 % | 91.8 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r9 | sanada | hoy | 18.52 | +0.0 % | 62.96 | −9.5 % | 0.9513 | +0.0010 | 0.9919 | +0.0018 | +10.6 % | 99.8 % | 0.070 | 2.352 | 3.96 | 99 | 171 | 49 500 de 49 500 (100.0 %) | – | 2.752 | 2.752 | 57.64 | 57.6 | 3.6 |
| r10 | llegada | hoy | 18.98 | +2.5 % | 62.91 | −9.6 % | 0.9477 | −0.0026 | 0.9911 | +0.0010 | +8.9 % | 92.0 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r10 | sanada | hoy | 18.02 | −2.7 % | 61.63 | −11.5 % | 0.9523 | +0.0020 | 0.9921 | +0.0020 | +10.9 % | 100.0 % | 0.068 | 2.361 | 3.99 | 100 | 177 | 49 500 de 49 500 (100.0 %) | – | 2.748 | 2.748 | 57.48 | 57.5 | 3.6 |
| r11 | llegada | hoy | 18.43 | −0.5 % | 63.94 | −8.1 % | 0.9502 | −0.0001 | 0.9912 | +0.0011 | +8.7 % | 92.0 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r11 | sanada | hoy | 17.98 | −2.9 % | 62.67 | −10.0 % | 0.9518 | +0.0015 | 0.9920 | +0.0019 | +10.7 % | 100.0 % | 0.070 | 2.388 | 3.98 | 100 | 175 | 49 500 de 49 500 (100.0 %) | – | 2.755 | 2.755 | 57.55 | 57.5 | 3.6 |
| r12 | llegada | hoy | 18.95 | +2.4 % | 63.97 | −8.1 % | 0.9496 | −0.0007 | 0.9913 | +0.0012 | +8.4 % | 92.0 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r12 | sanada | hoy | 18.46 | −0.3 % | 62.66 | −10.0 % | 0.9511 | +0.0008 | 0.9921 | +0.0020 | +10.4 % | 100.0 % | 0.070 | 2.362 | 3.96 | 100 | 174 | 49 500 de 49 500 (100.0 %) | – | 2.774 | 2.774 | 57.55 | 57.5 | 3.7 |
| r13 | llegada | hoy | 19.50 | +5.3 % | 68.58 | −1.5 % | 0.9475 | −0.0028 | 0.9907 | +0.0006 | +8.3 % | 92.0 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r13 | sanada | hoy | 18.89 | +2.0 % | 62.17 | −10.7 % | 0.9494 | −0.0009 | 0.9921 | +0.0020 | +10.2 % | 100.0 % | 0.068 | 2.375 | 3.96 | 100 | 176 | 49 500 de 49 500 (100.0 %) | – | 2.778 | 2.778 | 57.54 | 57.5 | 3.6 |
| r14 | llegada | hoy | 19.41 | +4.9 % | 68.52 | −1.6 % | 0.9475 | −0.0028 | 0.9908 | +0.0007 | +8.2 % | 92.0 % | 0.071 | – | – | – | – | – | – | – | – | – | – | – |
| r14 | sanada | hoy | 18.42 | −0.5 % | 61.43 | −11.7 % | 0.9508 | +0.0005 | 0.9920 | +0.0019 | +10.1 % | 100.0 % | 0.071 | 2.343 | 3.94 | 99 | 173 | 49 500 de 49 500 (100.0 %) | – | 2.780 | 2.780 | 57.34 | 57.3 | 3.7 |
| r15 | llegada | hoy | 18.48 | −0.2 % | 62.39 | −10.4 % | 0.9501 | −0.0002 | 0.9914 | +0.0013 | +8.0 % | 92.0 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r15 | sanada | hoy | 18.46 | −0.3 % | 61.37 | −11.8 % | 0.9508 | +0.0005 | 0.9921 | +0.0020 | +9.9 % | 100.0 % | 0.068 | 2.352 | 3.91 | 98 | 174 | 49 500 de 49 500 (100.0 %) | – | 2.778 | 2.778 | 57.39 | 57.4 | 3.6 |
| r16 | llegada | hoy | 18.97 | +2.5 % | 64.58 | −7.2 % | 0.9483 | −0.0020 | 0.9915 | +0.0014 | +8.0 % | 92.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r16 | sanada | hoy | 18.45 | −0.4 % | 61.29 | −11.9 % | 0.9502 | −0.0001 | 0.9922 | +0.0021 | +9.8 % | 100.0 % | 0.069 | 2.358 | 3.93 | 98 | 175 | 49 500 de 49 500 (100.0 %) | – | 2.778 | 2.778 | 57.23 | 57.2 | 3.6 |
| r17 | llegada | hoy | 19.00 | +2.6 % | 65.14 | −6.4 % | 0.9497 | −0.0006 | 0.9913 | +0.0012 | +7.9 % | 92.0 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r17 | sanada | hoy | 18.46 | −0.3 % | 61.35 | −11.9 % | 0.9513 | +0.0010 | 0.9921 | +0.0020 | +9.8 % | 100.0 % | 0.070 | 2.372 | 3.95 | 99 | 175 | 49 500 de 49 500 (100.0 %) | – | 2.781 | 2.781 | 57.31 | 57.3 | 3.6 |
| r18 | llegada | hoy | 18.98 | +2.5 % | 66.07 | −5.1 % | 0.9488 | −0.0015 | 0.9913 | +0.0012 | +7.9 % | 92.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r18 | sanada | hoy | 18.41 | −0.6 % | 62.02 | −10.9 % | 0.9512 | +0.0009 | 0.9920 | +0.0019 | +9.7 % | 100.0 % | 0.069 | 2.347 | 3.91 | 98 | 173 | 49 500 de 49 500 (100.0 %) | – | 2.784 | 2.784 | 57.15 | 57.1 | 3.7 |
| r19 | llegada | hoy | 18.46 | −0.3 % | 65.40 | −6.0 % | 0.9507 | +0.0004 | 0.9912 | +0.0011 | +7.9 % | 92.0 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r19 | sanada | hoy | 18.48 | −0.2 % | 61.03 | −12.3 % | 0.9509 | +0.0006 | 0.9923 | +0.0022 | +9.7 % | 100.0 % | 0.068 | 2.364 | 3.95 | 99 | 173 | 49 500 de 49 500 (100.0 %) | – | 2.778 | 2.778 | 57.25 | 57.2 | 3.6 |
| r20 | llegada | hoy | 18.90 | +2.1 % | 66.08 | −5.1 % | 0.9487 | −0.0016 | 0.9912 | +0.0011 | +7.9 % | 92.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r20 | sanada | hoy | 18.56 | +0.3 % | 61.31 | −11.9 % | 0.9515 | +0.0012 | 0.9923 | +0.0022 | +9.7 % | 100.0 % | 0.069 | 2.399 | 3.98 | 100 | 178 | 49 500 de 49 500 (100.0 %) | – | 2.777 | 2.777 | 57.33 | 57.3 | 3.6 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 708 021 | – | 2 727 096 | 1 980 925 | 0 | 278 | 139 | 29 019 |
| b2 | 5 210 334 | – | 2 653 820 | 2 556 514 | 0 | 55 | 30 | 30 444 |
| b3 | 5 706 767 | – | 2 572 349 | 3 134 418 | 0 | 29 | 16 | 31 920 |
| b4 | 6 198 881 | – | 2 487 460 | 3 711 421 | 0 | 24 | 15 | 33 450 |
| b5 | 6 689 495 | – | 2 401 555 | 4 287 940 | 0 | 15 | 9 | 34 974 |
| b6 | 7 175 252 | – | 2 316 002 | 4 859 250 | 0 | 11 | 7 | 36 598 |
| b7 | 7 658 223 | – | 2 231 166 | 5 427 057 | 0 | 10 | 7 | 38 229 |
| b8 | 8 138 767 | – | 2 147 532 | 5 991 235 | 0 | 10 | 7 | 39 946 |
| b9 | 8 615 990 | – | 2 065 779 | 6 550 211 | 0 | 9 | 6 | 41 752 |
| b10 | 9 092 293 | +2.5 % | 1 986 761 | 7 105 532 | 0 | 9 | 6 | 43 615 |
| r1 | 9 260 929 | +4.4 % | 1 583 120 | 7 677 809 | 0 | 1 060 | 707 | 41 476 |
| r2 | 9 382 081 | +5.7 % | 1 237 532 | 8 144 549 | 0 | 1 061 | 604 | 39 743 |
| r3 | 9 479 846 | +6.8 % | 938 810 | 8 541 036 | 0 | 954 | 495 | 38 549 |
| r4 | 9 562 742 | +7.8 % | 682 817 | 8 879 925 | 0 | 883 | 435 | 37 502 |
| r5 | 9 630 581 | +8.5 % | 469 729 | 9 160 852 | 0 | 815 | 363 | 36 813 |
| r6 | 9 688 655 | +9.2 % | 296 211 | 9 392 444 | 0 | 858 | 394 | 36 159 |
| r7 | 9 737 631 | +9.7 % | 164 715 | 9 572 916 | 0 | 788 | 348 | 35 641 |
| r8 | 9 778 453 | +10.2 % | 72 637 | 9 705 816 | 0 | 784 | 334 | 35 164 |
| r9 | 9 813 625 | +10.6 % | 17 920 | 9 795 705 | 0 | 810 | 354 | 34 818 |
| r10 | 9 844 235 | +10.9 % | 0 | 9 844 235 | 0 | 774 | 316 | 34 462 |
| r11 | 9 820 361 | +10.7 % | 0 | 9 820 361 | 0 | 691 | 290 | 34 912 |
| r12 | 9 800 277 | +10.4 % | 0 | 9 800 277 | 0 | 681 | 272 | 35 321 |
| r13 | 9 782 339 | +10.2 % | 0 | 9 782 339 | 0 | 698 | 283 | 35 618 |
| r14 | 9 768 091 | +10.1 % | 0 | 9 768 091 | 0 | 761 | 300 | 35 936 |
| r15 | 9 756 718 | +9.9 % | 0 | 9 756 718 | 0 | 698 | 279 | 36 176 |
| r16 | 9 747 865 | +9.8 % | 0 | 9 747 865 | 0 | 639 | 242 | 36 412 |
| r17 | 9 741 103 | +9.8 % | 0 | 9 741 103 | 0 | 616 | 236 | 36 543 |
| r18 | 9 736 417 | +9.7 % | 0 | 9 736 417 | 0 | 623 | 242 | 36 631 |
| r19 | 9 734 124 | +9.7 % | 0 | 9 734 124 | 0 | 661 | 266 | 36 685 |
| r20 | 9 734 161 | +9.7 % | 0 | 9 734 161 | 0 | 691 | 271 | 36 686 |

- **Al acabar (r20):** 5.470 ms de CPU y 61.30 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 734 161 aristas, el 100.0 % por bloques; 691 huecos; 36 686 vectores sin ninguna arista.
- **Completados con la regla del lote:** 1 485 000 de 1 485 000 recientes de los postings que se asentaron (100.0 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 5.238 | 0.000 | 0.281 | 63.52 | 127.05 | 127.05 | 0.00 | 0.00 | 3 710 | 3 710 | 0.00 | 0.0 | 97.1 % |
| b2 | 4.860 | 0.000 | 0.281 | 62.50 | 125.00 | 125.00 | 0.00 | 0.00 | 3 650 | 3 650 | 0.00 | 0.0 | 97.1 % |
| b3 | 4.743 | 0.000 | 0.282 | 62.04 | 124.08 | 124.08 | 0.00 | 0.00 | 3 623 | 3 623 | 0.00 | 0.0 | 97.1 % |
| b4 | 4.714 | 0.000 | 0.282 | 61.72 | 123.44 | 123.44 | 0.00 | 0.00 | 3 604 | 3 604 | 0.00 | 0.0 | 97.1 % |
| b5 | 4.724 | 0.000 | 0.282 | 61.51 | 123.03 | 123.03 | 0.00 | 0.00 | 3 592 | 3 592 | 0.00 | 0.0 | 97.1 % |
| b6 | 4.761 | 0.000 | 0.282 | 61.35 | 122.70 | 122.70 | 0.00 | 0.00 | 3 583 | 3 583 | 0.00 | 0.0 | 97.1 % |
| b7 | 4.817 | 0.000 | 0.283 | 61.24 | 122.49 | 122.49 | 0.00 | 0.00 | 3 577 | 3 577 | 0.00 | 0.0 | 97.1 % |
| b8 | 4.878 | 0.000 | 0.283 | 61.14 | 122.28 | 122.28 | 0.00 | 0.00 | 3 571 | 3 571 | 0.00 | 0.0 | 97.1 % |
| b9 | 4.946 | 0.000 | 0.283 | 61.07 | 122.14 | 122.14 | 0.00 | 0.00 | 3 566 | 3 566 | 0.00 | 0.0 | 97.1 % |
| b10 | 5.020 | 0.000 | 0.284 | 61.02 | 122.05 | 122.05 | 0.00 | 0.00 | 3 564 | 3 564 | 0.00 | 0.0 | 97.1 % |
| r1 | 5.118 | 0.000 | 0.285 | 61.02 | 122.04 | 122.04 | 0.00 | 0.00 | 3 563 | 3 563 | 0.00 | 0.0 | 97.1 % |
| r2 | 5.200 | 0.000 | 0.285 | 61.06 | 122.12 | 122.12 | 0.00 | 0.00 | 3 566 | 3 566 | 0.00 | 0.0 | 97.1 % |
| r3 | 5.273 | 0.000 | 0.285 | 61.11 | 122.22 | 122.22 | 0.00 | 0.00 | 3 569 | 3 569 | 0.00 | 0.0 | 97.1 % |
| r4 | 5.337 | 0.000 | 0.285 | 61.15 | 122.30 | 122.30 | 0.00 | 0.00 | 3 571 | 3 571 | 0.00 | 0.0 | 97.1 % |
| r5 | 5.388 | 0.000 | 0.286 | 61.18 | 122.37 | 122.37 | 0.00 | 0.00 | 3 573 | 3 573 | 0.00 | 0.0 | 97.1 % |
| r6 | 5.437 | 0.000 | 0.286 | 61.22 | 122.45 | 122.45 | 0.00 | 0.00 | 3 575 | 3 575 | 0.00 | 0.0 | 97.1 % |
| r7 | 5.480 | 0.000 | 0.286 | 61.26 | 122.51 | 122.51 | 0.00 | 0.00 | 3 577 | 3 577 | 0.00 | 0.0 | 97.1 % |
| r8 | 5.518 | 0.000 | 0.286 | 61.27 | 122.53 | 122.53 | 0.00 | 0.00 | 3 578 | 3 578 | 0.00 | 0.0 | 97.1 % |
| r9 | 5.547 | 0.000 | 0.286 | 61.29 | 122.57 | 122.57 | 0.00 | 0.00 | 3 579 | 3 579 | 0.00 | 0.0 | 97.1 % |
| r10 | 5.574 | 0.000 | 0.286 | 61.29 | 122.59 | 122.59 | 0.00 | 0.00 | 3 580 | 3 580 | 0.00 | 0.0 | 97.1 % |
| r11 | 5.600 | 0.000 | 0.286 | 61.31 | 122.61 | 122.61 | 0.00 | 0.00 | 3 580 | 3 580 | 0.00 | 0.0 | 97.1 % |
| r12 | 5.623 | 0.000 | 0.286 | 61.31 | 122.63 | 122.63 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r13 | 5.645 | 0.000 | 0.286 | 61.32 | 122.64 | 122.64 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r14 | 5.664 | 0.000 | 0.286 | 61.32 | 122.64 | 122.64 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r15 | 5.682 | 0.000 | 0.286 | 61.32 | 122.64 | 122.64 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r16 | 5.698 | 0.000 | 0.286 | 61.31 | 122.63 | 122.63 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r17 | 5.714 | 0.000 | 0.286 | 61.31 | 122.62 | 122.62 | 0.00 | 0.00 | 3 581 | 3 581 | 0.00 | 0.0 | 97.1 % |
| r18 | 5.729 | 0.000 | 0.286 | 61.30 | 122.60 | 122.60 | 0.00 | 0.00 | 3 580 | 3 580 | 0.00 | 0.0 | 97.1 % |
| r19 | 5.742 | 0.000 | 0.286 | 61.30 | 122.60 | 122.60 | 0.00 | 0.00 | 3 580 | 3 580 | 0.00 | 0.0 | 97.1 % |
| r20 | 5.756 | 0.000 | 0.286 | 61.30 | 122.60 | 122.60 | 0.00 | 0.00 | 3 580 | 3 580 | 0.00 | 0.0 | 97.1 % |
- **El 90 % de las aristas por bloques:** se alcanza en r3.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 216 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9510 con ef 20 (+0.0009) y 0.9912 con ef 160 (+0.0007); r5, 0.9520 con ef 20 (+0.0019) y 0.9915 con ef 160 (+0.0010); r10, 0.9523 con ef 20 (+0.0022) y 0.9916 con ef 160 (+0.0011); r15, 0.9521 con ef 20 (+0.0020) y 0.9917 con ef 160 (+0.0011); r20, 0.9523 con ef 20 (+0.0022) y 0.9918 con ef 160 (+0.0013).

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 50 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=50`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.739 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.15 | −9.7 % | 92.08 | −25.8 % | 0.9431 | +0.0078 | 0.9884 | +0.0039 | +43.5 % | 41.9 % | 0.052 | 2.688 | 6.07 | 140 | 245 | 24 633 de 49 500 (49.8 %) | – | 0.762 | 1.532 | 43.96 | 88.3 | 2.1 |
| b2 | llegada | hoy recortado | 22.00 | −2.3 % | 95.52 | −0.7 % | 0.9423 | +0.0016 | 0.9878 | +0.0013 | +44.2 % | 36.0 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.06 | −6.5 % | 82.24 | −14.5 % | 0.9455 | +0.0048 | 0.9895 | +0.0030 | +36.7 % | 48.8 % | 0.060 | 1.817 | 4.04 | 102 | 178 | 24 742 de 49 500 (50.0 %) | – | 0.828 | 1.657 | 43.91 | 87.8 | 2.2 |
| b3 | llegada | hoy recortado | 21.44 | −3.0 % | 91.60 | −10.0 % | 0.9431 | +0.0016 | 0.9875 | +0.0005 | +37.2 % | 42.4 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.01 | −4.9 % | 82.53 | −18.9 % | 0.9452 | +0.0037 | 0.9890 | +0.0020 | +30.5 % | 54.5 % | 0.061 | 1.689 | 3.62 | 93 | 163 | 24 569 de 49 500 (49.6 %) | – | 0.882 | 1.777 | 43.86 | 88.4 | 2.1 |
| b4 | llegada | hoy recortado | 20.71 | −2.9 % | 76.24 | −18.1 % | 0.9454 | +0.0005 | 0.9897 | +0.0015 | +31.1 % | 47.9 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.22 | −5.2 % | 78.44 | −15.8 % | 0.9473 | +0.0024 | 0.9897 | +0.0015 | +25.1 % | 59.3 % | 0.060 | 1.693 | 3.51 | 91 | 158 | 24 661 de 49 500 (49.8 %) | – | 0.948 | 1.903 | 43.76 | 87.8 | 2.1 |
| b5 | llegada | hoy recortado | 19.97 | −0.1 % | 74.69 | −13.4 % | 0.9460 | −0.0005 | 0.9902 | +0.0015 | +25.5 % | 52.6 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.04 | +0.3 % | 76.09 | −11.7 % | 0.9481 | +0.0016 | 0.9899 | +0.0012 | +20.1 % | 63.4 % | 0.062 | 1.710 | 3.38 | 87 | 155 | 24 544 de 49 500 (49.6 %) | – | 1.004 | 2.026 | 43.84 | 88.4 | 2.0 |
| b6 | llegada | hoy recortado | 20.00 | +0.5 % | 75.55 | −4.7 % | 0.9475 | +0.0016 | 0.9895 | +0.0001 | +20.5 % | 56.8 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.40 | −2.4 % | 75.47 | −4.8 % | 0.9473 | +0.0014 | 0.9894 | +0.0000 | +15.6 % | 67.0 % | 0.062 | 1.723 | 3.34 | 87 | 152 | 24 561 de 49 500 (49.6 %) | – | 1.062 | 2.140 | 43.70 | 88.1 | 2.0 |
| b7 | llegada | hoy recortado | 20.31 | +3.3 % | 77.28 | +5.4 % | 0.9454 | −0.0004 | 0.9897 | −0.0002 | +16.1 % | 60.4 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 19.67 | +0.0 % | 70.87 | −3.3 % | 0.9473 | +0.0015 | 0.9904 | +0.0005 | +11.5 % | 70.0 % | 0.066 | 1.792 | 3.35 | 86 | 153 | 24 746 de 49 500 (50.0 %) | – | 1.130 | 2.259 | 43.94 | 87.9 | 1.9 |
| b8 | llegada | hoy recortado | 19.58 | +0.7 % | 75.56 | +1.1 % | 0.9477 | −0.0009 | 0.9894 | −0.0003 | +12.0 % | 63.5 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 19.64 | +1.0 % | 77.78 | +4.1 % | 0.9473 | −0.0013 | 0.9894 | −0.0003 | +7.8 % | 72.7 % | 0.066 | 1.831 | 3.32 | 86 | 155 | 24 697 de 49 500 (49.9 %) | – | 1.192 | 2.389 | 43.79 | 87.8 | 2.0 |
| b9 | llegada | hoy recortado | 19.52 | +3.0 % | 80.43 | +9.7 % | 0.9463 | −0.0028 | 0.9884 | −0.0013 | +8.3 % | 66.3 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 19.65 | +3.6 % | 80.32 | +9.5 % | 0.9477 | −0.0014 | 0.9886 | −0.0011 | +4.4 % | 75.1 % | 0.069 | 1.891 | 3.32 | 85 | 153 | 24 743 de 49 500 (50.0 %) | – | 1.255 | 2.511 | 43.98 | 88.0 | 1.9 |
| b10 | llegada | hoy | 19.98 | +7.9 % | 80.28 | +15.3 % | 0.9464 | −0.0039 | 0.9883 | −0.0018 | +4.9 % | 68.8 % | 0.072 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.06 | +8.4 % | 77.86 | +11.9 % | 0.9467 | −0.0036 | 0.9887 | −0.0014 | +1.3 % | 77.2 % | 0.072 | 1.950 | 3.30 | 86 | 153 | 24 677 de 49 500 (49.9 %) | – | 1.308 | 2.624 | 43.90 | 88.1 | 1.9 |
| r1 | llegada | hoy | 20.00 | +8.0 % | 85.06 | +22.2 % | 0.9465 | −0.0038 | 0.9874 | −0.0027 | −0.0 % | 72.8 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 19.53 | +5.5 % | 81.43 | +17.0 % | 0.9476 | −0.0027 | 0.9885 | −0.0016 | +3.1 % | 82.2 % | 0.070 | 2.388 | 4.07 | 101 | 173 | 24 755 de 49 500 (50.0 %) | – | 1.324 | 2.648 | 43.36 | 86.7 | 2.5 |
| r2 | llegada | hoy | 19.58 | +5.8 % | 83.37 | +19.8 % | 0.9467 | −0.0036 | 0.9880 | −0.0021 | +1.9 % | 77.3 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.55 | +5.6 % | 77.28 | +11.0 % | 0.9475 | −0.0028 | 0.9890 | −0.0011 | +4.4 % | 86.2 % | 0.068 | 2.397 | 4.09 | 102 | 173 | 24 776 de 49 500 (50.1 %) | – | 1.325 | 2.647 | 43.98 | 87.9 | 2.0 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 702 068 | – | 2 729 732 | 1 972 336 | 0 | 325 | 157 | 29 063 |
| b2 | 5 195 809 | – | 2 661 696 | 2 534 113 | 0 | 61 | 29 | 30 540 |
| b3 | 5 682 480 | – | 2 586 900 | 3 095 580 | 0 | 37 | 20 | 32 073 |
| b4 | 6 164 593 | – | 2 509 019 | 3 655 574 | 0 | 27 | 16 | 33 686 |
| b5 | 6 644 771 | – | 2 430 337 | 4 214 434 | 0 | 17 | 10 | 35 280 |
| b6 | 7 119 711 | – | 2 351 808 | 4 767 903 | 0 | 15 | 9 | 36 969 |
| b7 | 7 591 708 | – | 2 273 998 | 5 317 710 | 0 | 13 | 9 | 38 694 |
| b8 | 8 060 814 | – | 2 197 324 | 5 863 490 | 0 | 11 | 8 | 40 526 |
| b9 | 8 527 314 | – | 2 122 287 | 6 405 027 | 0 | 9 | 6 | 42 428 |
| b10 | 8 992 224 | +1.3 % | 2 049 045 | 6 943 179 | 0 | 9 | 6 | 44 399 |
| r1 | 9 152 989 | +3.1 % | 1 631 647 | 7 521 342 | 0 | 1 444 | 935 | 42 351 |
| r2 | 9 266 823 | +4.4 % | 1 274 737 | 7 992 086 | 0 | 1 247 | 684 | 40 713 |

- **Al acabar (r2):** 3.739 ms de CPU y 47.62 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 266 823 aristas, el 86.2 % por bloques; 1 247 huecos; 40 713 vectores sin ninguna arista.
- **Completados con la regla del lote:** 296 104 de 594 000 recientes de los postings que se asentaron (49.8 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 4.283 | 0.000 | 0.143 | 50.04 | 100.08 | 100.08 | 0.00 | 0.00 | 2 922 | 2 922 | 0.00 | 0.0 | 97.1 % |
| b2 | 3.881 | 0.000 | 0.144 | 48.99 | 97.99 | 97.99 | 0.00 | 0.00 | 2 861 | 2 861 | 0.00 | 0.0 | 97.1 % |
| b3 | 3.723 | 0.000 | 0.144 | 48.49 | 96.97 | 96.97 | 0.00 | 0.00 | 2 832 | 2 832 | 0.00 | 0.0 | 97.1 % |
| b4 | 3.662 | 0.000 | 0.145 | 48.18 | 96.37 | 96.37 | 0.00 | 0.00 | 2 814 | 2 814 | 0.00 | 0.0 | 97.1 % |
| b5 | 3.639 | 0.000 | 0.145 | 47.99 | 95.98 | 95.98 | 0.00 | 0.00 | 2 803 | 2 803 | 0.00 | 0.0 | 97.1 % |
| b6 | 3.636 | 0.000 | 0.145 | 47.83 | 95.66 | 95.66 | 0.00 | 0.00 | 2 793 | 2 793 | 0.00 | 0.0 | 97.1 % |
| b7 | 3.654 | 0.000 | 0.145 | 47.75 | 95.51 | 95.51 | 0.00 | 0.00 | 2 789 | 2 789 | 0.00 | 0.0 | 97.1 % |
| b8 | 3.679 | 0.000 | 0.145 | 47.67 | 95.35 | 95.35 | 0.00 | 0.00 | 2 784 | 2 784 | 0.00 | 0.0 | 97.1 % |
| b9 | 3.713 | 0.000 | 0.146 | 47.63 | 95.27 | 95.27 | 0.00 | 0.00 | 2 782 | 2 782 | 0.00 | 0.0 | 97.1 % |
| b10 | 3.752 | 0.000 | 0.146 | 47.59 | 95.18 | 95.18 | 0.00 | 0.00 | 2 779 | 2 779 | 0.00 | 0.0 | 97.1 % |
| r1 | 3.824 | 0.000 | 0.147 | 47.58 | 95.15 | 95.15 | 0.00 | 0.00 | 2 778 | 2 778 | 0.00 | 0.0 | 97.1 % |
| r2 | 3.886 | 0.000 | 0.147 | 47.62 | 95.24 | 95.24 | 0.00 | 0.00 | 2 781 | 2 781 | 0.00 | 0.0 | 97.1 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 103 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9479 con ef 20 (−0.0022) y 0.9898 con ef 160 (−0.0007).

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 25 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=25`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.196 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 90.17 | −27.3 % | 0.9431 | +0.0078 | 0.9886 | +0.0041 | +43.4 % | 41.9 % | 0.052 | 2.725 | 6.14 | 143 | 247 | 12 182 de 49 500 (24.6 %) | – | 0.365 | 1.481 | 31.60 | 128.4 | 1.0 |
| b2 | llegada | hoy recortado | 21.98 | −2.4 % | 96.41 | +0.2 % | 0.9423 | +0.0016 | 0.9877 | +0.0012 | +44.1 % | 35.9 % | 0.059 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.03 | −6.6 % | 83.16 | −13.6 % | 0.9457 | +0.0050 | 0.9894 | +0.0029 | +36.5 % | 48.6 % | 0.059 | 1.832 | 4.10 | 103 | 180 | 12 267 de 49 500 (24.8 %) | – | 0.396 | 1.597 | 31.52 | 127.2 | 1.1 |
| b3 | llegada | hoy recortado | 21.47 | −2.9 % | 91.54 | −10.1 % | 0.9431 | +0.0016 | 0.9875 | +0.0005 | +37.1 % | 42.3 % | 0.059 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.97 | −5.1 % | 85.88 | −15.6 % | 0.9449 | +0.0034 | 0.9886 | +0.0016 | +30.2 % | 54.3 % | 0.059 | 1.720 | 3.70 | 95 | 169 | 12 254 de 49 500 (24.8 %) | – | 0.425 | 1.718 | 31.78 | 128.4 | 1.0 |
| b4 | llegada | hoy recortado | 20.66 | −3.1 % | 83.67 | −10.2 % | 0.9452 | +0.0003 | 0.9894 | +0.0012 | +30.9 % | 47.7 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.79 | −2.6 % | 81.14 | −12.9 % | 0.9458 | +0.0009 | 0.9890 | +0.0008 | +24.7 % | 59.0 % | 0.062 | 1.702 | 3.53 | 90 | 159 | 12 221 de 49 500 (24.7 %) | – | 0.453 | 1.835 | 31.52 | 127.7 | 1.1 |
| b5 | llegada | hoy recortado | 20.51 | +2.7 % | 76.40 | −11.4 % | 0.9452 | −0.0013 | 0.9896 | +0.0009 | +25.2 % | 52.4 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.05 | +0.4 % | 78.30 | −9.2 % | 0.9476 | +0.0011 | 0.9893 | +0.0006 | +19.7 % | 63.1 % | 0.062 | 1.719 | 3.40 | 88 | 156 | 12 389 de 49 500 (25.0 %) | – | 0.487 | 1.947 | 31.89 | 127.4 | 1.0 |
| b6 | llegada | hoy recortado | 19.41 | −2.4 % | 77.23 | −2.6 % | 0.9475 | +0.0016 | 0.9891 | −0.0003 | +20.2 % | 56.5 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.31 | −2.9 % | 77.60 | −2.2 % | 0.9472 | +0.0013 | 0.9889 | −0.0005 | +15.1 % | 66.6 % | 0.063 | 1.751 | 3.39 | 87 | 155 | 12 125 de 49 500 (24.5 %) | – | 0.507 | 2.071 | 31.38 | 128.1 | 1.0 |
| b7 | llegada | hoy recortado | 20.19 | +2.7 % | 81.55 | +11.3 % | 0.9446 | −0.0012 | 0.9891 | −0.0008 | +15.6 % | 60.0 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 19.70 | +0.2 % | 74.76 | +2.0 % | 0.9462 | +0.0004 | 0.9893 | −0.0006 | +11.0 % | 69.6 % | 0.067 | 1.811 | 3.38 | 87 | 154 | 12 358 de 49 500 (25.0 %) | – | 0.543 | 2.177 | 31.95 | 128.0 | 1.0 |
| b8 | llegada | hoy recortado | 19.56 | +0.6 % | 80.74 | +8.1 % | 0.9466 | −0.0020 | 0.9885 | −0.0012 | +11.5 % | 63.1 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.16 | +3.7 % | 79.66 | +6.6 % | 0.9450 | −0.0036 | 0.9881 | −0.0016 | +7.3 % | 72.3 % | 0.068 | 1.844 | 3.36 | 86 | 154 | 12 357 de 49 500 (25.0 %) | – | 0.572 | 2.291 | 31.64 | 126.8 | 1.0 |
| b9 | llegada | hoy recortado | 20.08 | +5.9 % | 86.15 | +17.5 % | 0.9447 | −0.0044 | 0.9878 | −0.0019 | +7.8 % | 65.9 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.03 | +5.7 % | 88.05 | +20.1 % | 0.9452 | −0.0039 | 0.9878 | −0.0019 | +3.9 % | 74.7 % | 0.066 | 1.913 | 3.37 | 87 | 155 | 12 388 de 49 500 (25.0 %) | – | 0.604 | 2.414 | 31.81 | 127.1 | 1.0 |
| b10 | llegada | hoy | 20.82 | +12.5 % | 88.68 | +27.4 % | 0.9439 | −0.0064 | 0.9874 | −0.0027 | +4.4 % | 68.4 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.46 | +10.5 % | 81.05 | +16.4 % | 0.9454 | −0.0049 | 0.9878 | −0.0023 | +0.8 % | 76.8 % | 0.068 | 1.974 | 3.35 | 87 | 155 | 12 342 de 49 500 (24.9 %) | – | 0.632 | 2.535 | 31.91 | 128.0 | 1.0 |
| r1 | llegada | hoy | 20.34 | +9.8 % | 84.48 | +21.4 % | 0.9445 | −0.0058 | 0.9868 | −0.0033 | −0.6 % | 72.4 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.39 | +10.1 % | 85.30 | +22.6 % | 0.9445 | −0.0058 | 0.9874 | −0.0027 | +2.5 % | 81.8 % | 0.068 | 2.402 | 4.12 | 101 | 172 | 12 351 de 49 500 (25.0 %) | – | 0.637 | 2.551 | 31.08 | 124.6 | 1.3 |
| r2 | llegada | hoy | 20.81 | +12.4 % | 84.56 | +21.5 % | 0.9437 | −0.0066 | 0.9868 | −0.0033 | +1.3 % | 77.0 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.89 | +7.5 % | 83.51 | +20.0 % | 0.9452 | −0.0051 | 0.9879 | −0.0022 | +3.8 % | 86.0 % | 0.070 | 2.430 | 4.16 | 103 | 177 | 12 272 de 49 500 (24.8 %) | – | 0.628 | 2.534 | 31.66 | 127.7 | 1.0 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 699 082 | – | 2 730 790 | 1 968 292 | 0 | 415 | 196 | 29 071 |
| b2 | 5 188 419 | – | 2 665 191 | 2 523 228 | 0 | 82 | 38 | 30 582 |
| b3 | 5 670 403 | – | 2 593 312 | 3 077 091 | 0 | 45 | 22 | 32 149 |
| b4 | 6 147 576 | – | 2 518 988 | 3 628 588 | 0 | 32 | 16 | 33 800 |
| b5 | 6 622 444 | – | 2 443 668 | 4 178 776 | 0 | 22 | 10 | 35 440 |
| b6 | 7 091 822 | – | 2 368 775 | 4 723 047 | 0 | 18 | 9 | 37 185 |
| b7 | 7 558 253 | – | 2 294 391 | 5 263 862 | 0 | 15 | 9 | 38 962 |
| b8 | 8 021 855 | – | 2 221 018 | 5 800 837 | 0 | 13 | 8 | 40 847 |
| b9 | 8 482 700 | – | 2 149 086 | 6 333 614 | 0 | 12 | 7 | 42 813 |
| b10 | 8 942 235 | +0.8 % | 2 078 717 | 6 863 518 | 0 | 12 | 7 | 44 822 |
| r1 | 9 099 324 | +2.5 % | 1 654 565 | 7 444 759 | 0 | 1 625 | 1 066 | 42 825 |
| r2 | 9 209 728 | +3.8 % | 1 292 137 | 7 917 591 | 0 | 1 301 | 707 | 41 236 |

- **Al acabar (r2):** 3.196 ms de CPU y 35.48 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 209 728 aristas, el 86.0 % por bloques; 1 301 huecos; 41 236 vectores sin ninguna arista.
- **Completados con la regla del lote:** 147 506 de 594 000 recientes de los postings que se asentaron (24.8 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.855 | 0.000 | 0.076 | 37.75 | 75.49 | 75.49 | 0.00 | 0.00 | 2 204 | 2 204 | 0.00 | 0.0 | 97.1 % |
| b2 | 3.425 | 0.000 | 0.076 | 36.68 | 73.36 | 73.36 | 0.00 | 0.00 | 2 142 | 2 142 | 0.00 | 0.0 | 97.1 % |
| b3 | 3.254 | 0.000 | 0.077 | 36.28 | 72.56 | 72.56 | 0.00 | 0.00 | 2 119 | 2 119 | 0.00 | 0.0 | 97.1 % |
| b4 | 3.171 | 0.000 | 0.077 | 35.97 | 71.94 | 71.94 | 0.00 | 0.00 | 2 101 | 2 101 | 0.00 | 0.0 | 97.1 % |
| b5 | 3.132 | 0.000 | 0.077 | 35.83 | 71.67 | 71.67 | 0.00 | 0.00 | 2 093 | 2 093 | 0.00 | 0.0 | 97.1 % |
| b6 | 3.114 | 0.000 | 0.077 | 35.66 | 71.31 | 71.31 | 0.00 | 0.00 | 2 082 | 2 082 | 0.00 | 0.0 | 97.1 % |
| b7 | 3.116 | 0.000 | 0.077 | 35.61 | 71.22 | 71.22 | 0.00 | 0.00 | 2 080 | 2 080 | 0.00 | 0.0 | 97.1 % |
| b8 | 3.124 | 0.000 | 0.077 | 35.53 | 71.07 | 71.07 | 0.00 | 0.00 | 2 075 | 2 075 | 0.00 | 0.0 | 97.1 % |
| b9 | 3.142 | 0.000 | 0.078 | 35.50 | 70.99 | 70.99 | 0.00 | 0.00 | 2 073 | 2 073 | 0.00 | 0.0 | 97.1 % |
| b10 | 3.165 | 0.000 | 0.078 | 35.47 | 70.94 | 70.94 | 0.00 | 0.00 | 2 072 | 2 072 | 0.00 | 0.0 | 97.1 % |
| r1 | 3.224 | 0.000 | 0.078 | 35.45 | 70.89 | 70.89 | 0.00 | 0.00 | 2 070 | 2 070 | 0.00 | 0.0 | 97.1 % |
| r2 | 3.274 | 0.000 | 0.078 | 35.48 | 70.96 | 70.96 | 0.00 | 0.00 | 2 072 | 2 072 | 0.00 | 0.0 | 97.1 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 110 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9456 con ef 20 (−0.0045) y 0.9887 con ef 160 (−0.0018).

**umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 16, m = 4), solo aristas al asentarse** (`0.5:hoy:16:batch=16/4`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.934 ms de CPU por vector llegado y el 86.1 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.051 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 96.69 | −22.1 % | 0.9428 | +0.0075 | 0.9877 | +0.0032 | +43.5 % | 41.9 % | 0.051 | 2.721 | 6.12 | 142 | 246 | 4 204 de 49 500 (8.5 %) | 4 204 | 0.127 | 1.500 | 14.92 | 175.6 | 1.6 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 97.62 | +1.5 % | 0.9419 | +0.0012 | 0.9873 | +0.0008 | +44.2 % | 36.0 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.01 | −6.7 % | 84.14 | −12.5 % | 0.9458 | +0.0051 | 0.9889 | +0.0024 | +36.6 % | 48.7 % | 0.061 | 1.814 | 4.05 | 103 | 180 | 5 913 de 49 500 (11.9 %) | 5 913 | 0.193 | 1.620 | 19.18 | 160.6 | 2.0 |
| b3 | llegada | hoy recortado | 21.50 | −2.8 % | 92.93 | −8.7 % | 0.9437 | +0.0022 | 0.9873 | +0.0003 | +37.2 % | 42.3 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 86.81 | −14.7 % | 0.9446 | +0.0031 | 0.9888 | +0.0018 | +30.4 % | 54.4 % | 0.061 | 1.693 | 3.66 | 94 | 166 | 6 425 de 49 500 (13.0 %) | 6 425 | 0.225 | 1.732 | 20.14 | 155.2 | 2.0 |
| b4 | llegada | hoy recortado | 20.82 | −2.4 % | 82.27 | −11.7 % | 0.9460 | +0.0011 | 0.9895 | +0.0013 | +31.0 % | 47.8 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.21 | −5.3 % | 82.49 | −11.4 % | 0.9462 | +0.0013 | 0.9893 | +0.0011 | +25.0 % | 59.2 % | 0.061 | 1.681 | 3.50 | 90 | 158 | 6 705 de 49 500 (13.5 %) | 6 705 | 0.251 | 1.855 | 20.90 | 154.3 | 2.0 |
| b5 | llegada | hoy recortado | 20.53 | +2.8 % | 76.98 | −10.7 % | 0.9469 | +0.0004 | 0.9898 | +0.0011 | +25.4 % | 52.5 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.06 | +0.4 % | 78.97 | −8.4 % | 0.9470 | +0.0005 | 0.9893 | +0.0006 | +20.0 % | 63.3 % | 0.062 | 1.666 | 3.40 | 87 | 156 | 6 796 de 49 500 (13.7 %) | 6 796 | 0.275 | 2.001 | 20.97 | 152.7 | 1.9 |
| b6 | llegada | hoy recortado | 19.93 | +0.2 % | 79.86 | +0.7 % | 0.9467 | +0.0008 | 0.9891 | −0.0003 | +20.5 % | 56.6 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.86 | −0.1 % | 76.98 | −2.9 % | 0.9461 | +0.0002 | 0.9894 | +0.0000 | +15.5 % | 66.8 % | 0.066 | 1.724 | 3.36 | 87 | 154 | 6 851 de 49 500 (13.8 %) | 6 851 | 0.289 | 2.091 | 21.07 | 152.2 | 1.9 |
| b7 | llegada | hoy recortado | 20.36 | +3.5 % | 78.10 | +6.5 % | 0.9448 | −0.0010 | 0.9895 | −0.0004 | +16.0 % | 60.2 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.22 | +2.8 % | 74.62 | +1.8 % | 0.9459 | +0.0001 | 0.9897 | −0.0002 | +11.5 % | 69.9 % | 0.066 | 1.798 | 3.37 | 88 | 154 | 6 875 de 49 500 (13.9 %) | 6 875 | 0.306 | 2.201 | 21.02 | 151.3 | 1.9 |
| b8 | llegada | hoy recortado | 20.25 | +4.2 % | 78.36 | +4.9 % | 0.9457 | −0.0029 | 0.9887 | −0.0010 | +11.9 % | 63.4 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.17 | +3.7 % | 78.44 | +5.0 % | 0.9450 | −0.0036 | 0.9886 | −0.0011 | +7.8 % | 72.6 % | 0.068 | 1.819 | 3.33 | 86 | 154 | 7 029 de 49 500 (14.2 %) | 7 029 | 0.331 | 2.331 | 21.26 | 149.7 | 1.9 |
| b9 | llegada | hoy recortado | 20.13 | +6.2 % | 83.06 | +13.3 % | 0.9445 | −0.0046 | 0.9880 | −0.0017 | +8.2 % | 66.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.14 | +6.2 % | 83.36 | +13.7 % | 0.9441 | −0.0050 | 0.9882 | −0.0015 | +4.4 % | 74.9 % | 0.069 | 1.878 | 3.34 | 87 | 155 | 6 807 de 49 500 (13.8 %) | 6 807 | 0.335 | 2.440 | 20.80 | 151.3 | 1.8 |
| b10 | llegada | hoy | 20.90 | +12.9 % | 80.34 | +15.4 % | 0.9432 | −0.0071 | 0.9877 | −0.0024 | +4.8 % | 68.7 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.92 | +7.6 % | 79.01 | +13.5 % | 0.9463 | −0.0040 | 0.9885 | −0.0016 | +1.3 % | 77.0 % | 0.070 | 1.932 | 3.33 | 86 | 154 | 6 876 de 49 500 (13.9 %) | 6 876 | 0.359 | 2.581 | 20.93 | 150.6 | 1.8 |
| r1 | llegada | hoy | 20.41 | +10.2 % | 82.27 | +18.2 % | 0.9453 | −0.0050 | 0.9880 | −0.0021 | −0.1 % | 72.6 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.38 | +10.1 % | 79.35 | +14.0 % | 0.9461 | −0.0042 | 0.9885 | −0.0016 | +3.1 % | 82.0 % | 0.068 | 2.374 | 4.08 | 100 | 174 | 7 882 de 49 500 (15.9 %) | 7 882 | 0.414 | 2.600 | 22.36 | 140.4 | 2.8 |
| r2 | llegada | hoy | 20.37 | +10.0 % | 81.73 | +17.4 % | 0.9444 | −0.0059 | 0.9879 | −0.0022 | +1.8 % | 77.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.93 | +7.7 % | 81.19 | +16.6 % | 0.9460 | −0.0043 | 0.9882 | −0.0019 | +4.3 % | 86.1 % | 0.068 | 2.413 | 4.14 | 103 | 175 | 6 060 de 49 500 (12.2 %) | 6 060 | 0.311 | 2.536 | 19.72 | 161.1 | 1.8 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 700 986 | – | 2 730 693 | 1 970 293 | 0 | 349 | 157 | 29 074 |
| b2 | 5 193 695 | – | 2 664 428 | 2 529 267 | 0 | 72 | 37 | 30 570 |
| b3 | 5 679 859 | – | 2 591 244 | 3 088 615 | 0 | 34 | 20 | 32 117 |
| b4 | 6 161 367 | – | 2 515 259 | 3 646 108 | 0 | 19 | 10 | 33 747 |
| b5 | 6 640 934 | – | 2 438 333 | 4 202 601 | 0 | 15 | 7 | 35 372 |
| b6 | 7 115 325 | – | 2 361 680 | 4 753 645 | 0 | 15 | 7 | 37 100 |
| b7 | 7 587 161 | – | 2 285 030 | 5 302 131 | 0 | 13 | 6 | 38 831 |
| b8 | 8 056 104 | – | 2 209 695 | 5 846 409 | 0 | 13 | 6 | 40 665 |
| b9 | 8 521 800 | – | 2 135 664 | 6 386 136 | 0 | 12 | 5 | 42 593 |
| b10 | 8 986 558 | +1.3 % | 2 063 134 | 6 923 424 | 0 | 12 | 5 | 44 593 |
| r1 | 9 146 755 | +3.1 % | 1 642 773 | 7 503 982 | 0 | 1 451 | 930 | 42 580 |
| r2 | 9 259 257 | +4.3 % | 1 283 332 | 7 975 925 | 0 | 1 307 | 714 | 40 987 |

- **Al acabar (r2):** 2.934 ms de CPU y 24.08 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 259 257 aristas, el 86.1 % por bloques; 1 307 huecos; 40 987 vectores sin ninguna arista.
- **Completados con la regla del lote:** 78 423 de 594 000 recientes de los postings que se asentaron (13.2 %), en todas las medidas, marcados mal cubiertos por la detección (N = 16, m = 4).

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.608 | 0.000 | 0.069 | 21.04 | 42.07 | 42.07 | 0.00 | 0.00 | 1 229 | 1 229 | 0.00 | 0.0 | 96.2 % |
| b2 | 3.192 | 0.000 | 0.074 | 22.14 | 44.27 | 44.27 | 0.00 | 0.00 | 1 293 | 1 293 | 0.00 | 0.0 | 96.3 % |
| b3 | 3.025 | 0.000 | 0.077 | 22.69 | 45.39 | 45.39 | 0.00 | 0.00 | 1 325 | 1 325 | 0.00 | 0.0 | 96.3 % |
| b4 | 2.945 | 0.000 | 0.079 | 23.12 | 46.24 | 46.24 | 0.00 | 0.00 | 1 350 | 1 350 | 0.00 | 0.0 | 96.3 % |
| b5 | 2.900 | 0.000 | 0.080 | 23.37 | 46.73 | 46.73 | 0.00 | 0.00 | 1 365 | 1 365 | 0.00 | 0.0 | 96.3 % |
| b6 | 2.881 | 0.000 | 0.081 | 23.54 | 47.09 | 47.09 | 0.00 | 0.00 | 1 375 | 1 375 | 0.00 | 0.0 | 96.3 % |
| b7 | 2.881 | 0.000 | 0.082 | 23.67 | 47.33 | 47.33 | 0.00 | 0.00 | 1 382 | 1 382 | 0.00 | 0.0 | 96.4 % |
| b8 | 2.887 | 0.000 | 0.083 | 23.78 | 47.56 | 47.56 | 0.00 | 0.00 | 1 389 | 1 389 | 0.00 | 0.0 | 96.4 % |
| b9 | 2.898 | 0.000 | 0.083 | 23.82 | 47.64 | 47.64 | 0.00 | 0.00 | 1 391 | 1 391 | 0.00 | 0.0 | 96.4 % |
| b10 | 2.916 | 0.000 | 0.084 | 23.86 | 47.73 | 47.73 | 0.00 | 0.00 | 1 394 | 1 394 | 0.00 | 0.0 | 96.4 % |
| r1 | 2.975 | 0.000 | 0.085 | 24.10 | 48.20 | 48.20 | 0.00 | 0.00 | 1 407 | 1 407 | 0.00 | 0.0 | 96.4 % |
| r2 | 3.019 | 0.000 | 0.084 | 24.08 | 48.16 | 48.16 | 0.00 | 0.00 | 1 406 | 1 406 | 0.00 | 0.0 | 96.4 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 103 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9469 con ef 20 (−0.0032) y 0.9893 con ef 160 (−0.0012).

**umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 32, m = 8), solo aristas al asentarse** (`0.5:hoy:16:batch=32/8`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.058 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.67 | −7.4 % | 96.75 | −22.0 % | 0.9428 | +0.0075 | 0.9877 | +0.0032 | +43.5 % | 41.9 % | 0.053 | 2.688 | 6.12 | 142 | 245 | 5 416 de 49 500 (10.9 %) | 5 416 | 0.163 | 1.493 | 18.19 | 166.3 | 1.7 |
| b2 | llegada | hoy recortado | 22.01 | −2.3 % | 97.68 | +1.5 % | 0.9414 | +0.0007 | 0.9873 | +0.0008 | +44.2 % | 36.0 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.09 | −6.3 % | 84.58 | −12.1 % | 0.9457 | +0.0050 | 0.9887 | +0.0022 | +36.7 % | 48.7 % | 0.060 | 1.814 | 4.05 | 102 | 179 | 8 338 de 49 500 (16.8 %) | 8 338 | 0.274 | 1.625 | 24.00 | 142.5 | 2.2 |
| b3 | llegada | hoy recortado | 21.50 | −2.7 % | 92.60 | −9.0 % | 0.9437 | +0.0022 | 0.9872 | +0.0002 | +37.2 % | 42.4 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 86.19 | −15.3 % | 0.9445 | +0.0030 | 0.9889 | +0.0019 | +30.5 % | 54.4 % | 0.061 | 1.692 | 3.65 | 94 | 165 | 9 408 de 49 500 (19.0 %) | 9 408 | 0.333 | 1.751 | 25.67 | 135.1 | 2.3 |
| b4 | llegada | hoy recortado | 20.84 | −2.3 % | 79.08 | −15.1 % | 0.9462 | +0.0013 | 0.9897 | +0.0015 | +31.1 % | 47.9 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.21 | −5.2 % | 83.01 | −10.9 % | 0.9461 | +0.0012 | 0.9891 | +0.0009 | +25.1 % | 59.3 % | 0.061 | 1.669 | 3.48 | 89 | 158 | 9 803 de 49 500 (19.8 %) | 9 803 | 0.373 | 1.884 | 26.49 | 133.7 | 2.3 |
| b5 | llegada | hoy recortado | 20.57 | +2.9 % | 79.91 | −7.3 % | 0.9461 | −0.0004 | 0.9895 | +0.0008 | +25.5 % | 52.6 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.10 | +0.6 % | 78.80 | −8.6 % | 0.9471 | +0.0006 | 0.9892 | +0.0005 | +20.1 % | 63.4 % | 0.064 | 1.697 | 3.37 | 87 | 154 | 9 902 de 49 500 (20.0 %) | 9 902 | 0.399 | 1.995 | 26.61 | 133.0 | 2.1 |
| b6 | llegada | hoy recortado | 19.41 | −2.4 % | 77.86 | −1.8 % | 0.9469 | +0.0010 | 0.9892 | −0.0002 | +20.6 % | 56.7 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.98 | +0.4 % | 75.46 | −4.9 % | 0.9464 | +0.0005 | 0.9896 | +0.0002 | +15.7 % | 66.9 % | 0.066 | 1.715 | 3.33 | 87 | 152 | 10 210 de 49 500 (20.6 %) | 10 210 | 0.437 | 2.120 | 27.03 | 131.0 | 2.2 |
| b7 | llegada | hoy recortado | 20.31 | +3.3 % | 75.06 | +2.4 % | 0.9440 | −0.0018 | 0.9898 | −0.0001 | +16.1 % | 60.3 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.25 | +3.0 % | 74.74 | +2.0 % | 0.9455 | −0.0003 | 0.9897 | −0.0002 | +11.6 % | 70.0 % | 0.066 | 1.803 | 3.37 | 87 | 156 | 10 031 de 49 500 (20.3 %) | 10 031 | 0.452 | 2.233 | 26.66 | 131.5 | 2.2 |
| b8 | llegada | hoy recortado | 20.20 | +3.9 % | 79.34 | +6.2 % | 0.9456 | −0.0030 | 0.9881 | −0.0016 | +12.1 % | 63.5 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.20 | +3.9 % | 80.02 | +7.1 % | 0.9443 | −0.0043 | 0.9885 | −0.0012 | +7.9 % | 72.7 % | 0.066 | 1.809 | 3.30 | 85 | 152 | 10 325 de 49 500 (20.9 %) | 10 325 | 0.493 | 2.364 | 26.93 | 129.1 | 2.2 |
| b9 | llegada | hoy recortado | 20.69 | +9.1 % | 82.22 | +12.1 % | 0.9444 | −0.0047 | 0.9879 | −0.0018 | +8.3 % | 66.3 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.13 | +6.2 % | 82.97 | +13.1 % | 0.9453 | −0.0038 | 0.9880 | −0.0017 | +4.5 % | 75.1 % | 0.069 | 1.885 | 3.32 | 86 | 154 | 10 109 de 49 500 (20.4 %) | 10 109 | 0.505 | 2.475 | 26.69 | 130.7 | 2.1 |
| b10 | llegada | hoy | 20.41 | +10.2 % | 81.74 | +17.4 % | 0.9443 | −0.0060 | 0.9874 | −0.0027 | +5.0 % | 68.8 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.99 | +8.0 % | 80.28 | +15.3 % | 0.9468 | −0.0035 | 0.9879 | −0.0022 | +1.5 % | 77.2 % | 0.068 | 1.940 | 3.32 | 87 | 154 | 10 186 de 49 500 (20.6 %) | 10 186 | 0.535 | 2.599 | 26.87 | 130.6 | 2.1 |
| r1 | llegada | hoy | 20.40 | +10.2 % | 81.84 | +17.6 % | 0.9460 | −0.0043 | 0.9875 | −0.0026 | +0.1 % | 72.8 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 19.95 | +7.8 % | 80.45 | +15.6 % | 0.9473 | −0.0030 | 0.9880 | −0.0021 | +3.3 % | 82.2 % | 0.070 | 2.378 | 4.08 | 101 | 173 | 9 872 de 49 500 (19.9 %) | 9 872 | 0.521 | 2.612 | 26.39 | 132.3 | 3.0 |
| r2 | llegada | hoy | 20.01 | +8.1 % | 85.84 | +23.3 % | 0.9458 | −0.0045 | 0.9873 | −0.0028 | +2.0 % | 77.3 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.94 | +7.7 % | 81.46 | +17.0 % | 0.9466 | −0.0037 | 0.9882 | −0.0019 | +4.5 % | 86.2 % | 0.070 | 2.414 | 4.13 | 103 | 175 | 8 264 de 49 500 (16.7 %) | 8 264 | 0.428 | 2.565 | 24.47 | 146.5 | 2.0 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 701 583 | – | 2 730 568 | 1 971 015 | 0 | 383 | 173 | 29 071 |
| b2 | 5 195 609 | – | 2 663 742 | 2 531 867 | 0 | 62 | 32 | 30 549 |
| b3 | 5 683 315 | – | 2 589 585 | 3 093 730 | 0 | 40 | 18 | 32 083 |
| b4 | 6 166 627 | – | 2 512 613 | 3 654 014 | 0 | 25 | 12 | 33 702 |
| b5 | 6 647 875 | – | 2 434 382 | 4 213 493 | 0 | 18 | 9 | 35 305 |
| b6 | 7 124 125 | – | 2 356 701 | 4 767 424 | 0 | 16 | 8 | 37 014 |
| b7 | 7 597 640 | – | 2 279 149 | 5 318 491 | 0 | 14 | 8 | 38 731 |
| b8 | 8 068 442 | – | 2 202 621 | 5 865 821 | 0 | 13 | 8 | 40 539 |
| b9 | 8 536 188 | – | 2 127 332 | 6 408 856 | 0 | 12 | 7 | 42 434 |
| b10 | 9 002 858 | +1.5 % | 2 053 978 | 6 948 880 | 0 | 12 | 7 | 44 393 |
| r1 | 9 164 008 | +3.3 % | 1 635 699 | 7 528 309 | 0 | 1 383 | 903 | 42 352 |
| r2 | 9 277 632 | +4.5 % | 1 277 970 | 7 999 662 | 0 | 1 291 | 734 | 40 728 |

- **Al acabar (r2):** 3.058 ms de CPU y 29.29 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 277 632 aristas, el 86.2 % por bloques; 1 291 huecos; 40 728 vectores sin ninguna arista.
- **Completados con la regla del lote:** 111 864 de 594 000 recientes de los postings que se asentaron (18.8 %), en todas las medidas, marcados mal cubiertos por la detección (N = 32, m = 8).

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.635 | 0.000 | 0.093 | 24.31 | 48.63 | 48.63 | 0.00 | 0.00 | 1 420 | 1 420 | 0.00 | 0.0 | 96.7 % |
| b2 | 3.262 | 0.000 | 0.103 | 26.18 | 52.36 | 52.36 | 0.00 | 0.00 | 1 529 | 1 529 | 0.00 | 0.0 | 96.7 % |
| b3 | 3.119 | 0.000 | 0.108 | 27.23 | 54.45 | 54.45 | 0.00 | 0.00 | 1 590 | 1 590 | 0.00 | 0.0 | 96.7 % |
| b4 | 3.052 | 0.000 | 0.110 | 27.91 | 55.82 | 55.82 | 0.00 | 0.00 | 1 630 | 1 630 | 0.00 | 0.0 | 96.7 % |
| b5 | 3.023 | 0.000 | 0.112 | 28.33 | 56.65 | 56.65 | 0.00 | 0.00 | 1 654 | 1 654 | 0.00 | 0.0 | 96.7 % |
| b6 | 3.013 | 0.000 | 0.114 | 28.66 | 57.33 | 57.33 | 0.00 | 0.00 | 1 674 | 1 674 | 0.00 | 0.0 | 96.7 % |
| b7 | 3.021 | 0.000 | 0.115 | 28.86 | 57.72 | 57.72 | 0.00 | 0.00 | 1 685 | 1 685 | 0.00 | 0.0 | 96.7 % |
| b8 | 3.033 | 0.000 | 0.116 | 29.03 | 58.06 | 58.06 | 0.00 | 0.00 | 1 695 | 1 695 | 0.00 | 0.0 | 96.7 % |
| b9 | 3.051 | 0.000 | 0.117 | 29.14 | 58.28 | 58.28 | 0.00 | 0.00 | 1 702 | 1 702 | 0.00 | 0.0 | 96.7 % |
| b10 | 3.075 | 0.000 | 0.117 | 29.24 | 58.49 | 58.49 | 0.00 | 0.00 | 1 708 | 1 708 | 0.00 | 0.0 | 96.7 % |
| r1 | 3.133 | 0.000 | 0.118 | 29.36 | 58.71 | 58.71 | 0.00 | 0.00 | 1 714 | 1 714 | 0.00 | 0.0 | 96.7 % |
| r2 | 3.175 | 0.000 | 0.117 | 29.29 | 58.58 | 58.58 | 0.00 | 0.00 | 1 711 | 1 711 | 0.00 | 0.0 | 96.7 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 105 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9474 con ef 20 (−0.0027) y 0.9895 con ef 160 (−0.0011).

**umbral 0.50, núcleo de hoy, G = 16, completa con la regla del lote a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0.5:hoy:16:batch=16/1`): deriva (dos medidas seguidas fuera, la segunda en r6); cortado por deriva (tres medidas seguidas fuera), tras r7 y antes de r8, con 3.653 ms de CPU por vector llegado y el 98.3 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.17 | −9.6 % | 92.51 | −25.5 % | 0.9434 | +0.0081 | 0.9878 | +0.0033 | +43.6 % | 42.0 % | 0.052 | 2.664 | 6.03 | 140 | 243 | 14 152 de 49 500 (28.6 %) | 14 152 | 0.437 | 1.527 | 34.63 | 121.1 | 2.8 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 97.10 | +0.9 % | 0.9419 | +0.0012 | 0.9876 | +0.0011 | +44.3 % | 36.0 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.11 | −6.2 % | 84.74 | −11.9 % | 0.9460 | +0.0053 | 0.9894 | +0.0029 | +36.9 % | 48.9 % | 0.060 | 1.793 | 3.98 | 101 | 178 | 18 032 de 49 500 (36.4 %) | 18 032 | 0.602 | 1.652 | 38.96 | 107.0 | 3.2 |
| b3 | llegada | hoy recortado | 21.46 | −2.9 % | 94.05 | −7.6 % | 0.9437 | +0.0022 | 0.9873 | +0.0003 | +37.4 % | 42.5 % | 0.059 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.94 | −5.3 % | 86.72 | −14.8 % | 0.9457 | +0.0042 | 0.9888 | +0.0018 | +30.8 % | 54.6 % | 0.059 | 1.678 | 3.61 | 94 | 165 | 18 999 de 49 500 (38.4 %) | 18 999 | 0.686 | 1.788 | 39.69 | 103.4 | 3.1 |
| b4 | llegada | hoy recortado | 20.27 | −5.0 % | 78.73 | −15.5 % | 0.9470 | +0.0021 | 0.9895 | +0.0013 | +31.4 % | 48.1 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.23 | −5.2 % | 80.72 | −13.3 % | 0.9473 | +0.0024 | 0.9893 | +0.0011 | +25.4 % | 59.5 % | 0.063 | 1.678 | 3.47 | 90 | 159 | 19 502 de 49 500 (39.4 %) | 19 502 | 0.753 | 1.912 | 40.36 | 102.4 | 3.1 |
| b5 | llegada | hoy recortado | 20.11 | +0.6 % | 78.20 | −9.3 % | 0.9472 | +0.0007 | 0.9894 | +0.0007 | +25.8 % | 52.8 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 19.60 | −1.9 % | 76.06 | −11.8 % | 0.9481 | +0.0016 | 0.9898 | +0.0011 | +20.5 % | 63.7 % | 0.064 | 1.674 | 3.34 | 86 | 154 | 19 832 de 49 500 (40.1 %) | 19 832 | 0.818 | 2.041 | 40.58 | 101.3 | 3.0 |
| b6 | llegada | hoy recortado | 20.07 | +0.9 % | 77.23 | −2.6 % | 0.9465 | +0.0006 | 0.9894 | +0.0000 | +20.9 % | 57.0 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.92 | +0.1 % | 71.59 | −9.7 % | 0.9472 | +0.0013 | 0.9905 | +0.0011 | +16.1 % | 67.3 % | 0.064 | 1.710 | 3.32 | 86 | 152 | 19 849 de 49 500 (40.1 %) | 19 849 | 0.867 | 2.162 | 40.36 | 100.7 | 3.0 |
| b7 | llegada | hoy recortado | 20.36 | +3.6 % | 70.56 | −3.7 % | 0.9445 | −0.0013 | 0.9907 | +0.0008 | +16.5 % | 60.6 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.25 | +3.0 % | 70.11 | −4.3 % | 0.9454 | −0.0004 | 0.9908 | +0.0009 | +12.1 % | 70.4 % | 0.067 | 1.783 | 3.34 | 86 | 153 | 19 872 de 49 500 (40.1 %) | 19 872 | 0.915 | 2.278 | 40.56 | 101.0 | 2.9 |
| b8 | llegada | hoy recortado | 20.23 | +4.0 % | 73.17 | −2.1 % | 0.9463 | −0.0023 | 0.9898 | +0.0001 | +12.5 % | 63.8 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 19.67 | +1.2 % | 71.48 | −4.3 % | 0.9477 | −0.0009 | 0.9904 | +0.0007 | +8.4 % | 73.1 % | 0.066 | 1.795 | 3.26 | 85 | 152 | 20 100 de 49 500 (40.6 %) | 20 100 | 0.978 | 2.407 | 40.46 | 99.6 | 3.0 |
| b9 | llegada | hoy recortado | 20.16 | +6.3 % | 73.99 | +0.9 % | 0.9473 | −0.0018 | 0.9894 | −0.0003 | +8.8 % | 66.7 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 19.71 | +4.0 % | 73.84 | +0.7 % | 0.9481 | −0.0010 | 0.9895 | −0.0002 | +5.0 % | 75.5 % | 0.067 | 1.851 | 3.27 | 85 | 150 | 19 935 de 49 500 (40.3 %) | 19 935 | 1.019 | 2.529 | 40.56 | 100.7 | 2.9 |
| b10 | llegada | hoy | 19.99 | +8.0 % | 76.14 | +9.4 % | 0.9463 | −0.0040 | 0.9891 | −0.0010 | +5.4 % | 69.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.48 | +5.2 % | 73.87 | +6.1 % | 0.9480 | −0.0023 | 0.9895 | −0.0006 | +2.0 % | 77.6 % | 0.068 | 1.940 | 3.31 | 86 | 154 | 19 952 de 49 500 (40.3 %) | 19 952 | 1.069 | 2.653 | 40.74 | 101.1 | 2.8 |
| r1 | llegada | hoy | 19.40 | +4.8 % | 75.51 | +8.5 % | 0.9473 | −0.0030 | 0.9893 | −0.0008 | +0.6 % | 73.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 19.42 | +4.9 % | 73.64 | +5.8 % | 0.9480 | −0.0023 | 0.9898 | −0.0003 | +3.8 % | 82.5 % | 0.068 | 2.361 | 4.02 | 99 | 172 | 20 062 de 49 500 (40.5 %) | 20 062 | 1.082 | 2.669 | 40.10 | 98.9 | 4.0 |
| r2 | llegada | hoy | 19.95 | +7.7 % | 74.78 | +7.4 % | 0.9468 | −0.0035 | 0.9890 | −0.0011 | +2.6 % | 77.6 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.44 | +5.0 % | 69.31 | −0.4 % | 0.9477 | −0.0026 | 0.9900 | −0.0001 | +5.1 % | 86.5 % | 0.068 | 2.370 | 4.04 | 101 | 171 | 18 480 de 49 500 (37.3 %) | 18 480 | 0.987 | 2.644 | 39.64 | 106.2 | 2.9 |
| r3 | llegada | hoy | 19.95 | +7.8 % | 73.75 | +6.0 % | 0.9461 | −0.0042 | 0.9896 | −0.0005 | +3.8 % | 81.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 19.44 | +5.0 % | 69.36 | −0.4 % | 0.9481 | −0.0022 | 0.9900 | −0.0001 | +6.2 % | 89.8 % | 0.068 | 2.428 | 4.09 | 102 | 178 | 17 966 de 49 500 (36.3 %) | 17 966 | 0.955 | 2.631 | 39.20 | 108.0 | 2.7 |
| r4 | llegada | hoy | 19.91 | +7.5 % | 78.43 | +12.7 % | 0.9471 | −0.0032 | 0.9884 | −0.0017 | +4.8 % | 84.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r4 | sanada | hoy | 18.86 | +1.9 % | 73.78 | +6.0 % | 0.9483 | −0.0020 | 0.9897 | −0.0004 | +7.1 % | 92.7 % | 0.068 | 2.427 | 4.11 | 103 | 178 | 17 790 de 49 500 (35.9 %) | 17 790 | 0.945 | 2.630 | 39.17 | 109.0 | 2.6 |
| r5 | llegada | hoy | 19.53 | +5.5 % | 74.74 | +7.4 % | 0.9467 | −0.0036 | 0.9895 | −0.0006 | +5.7 % | 86.7 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r5 | sanada | hoy | 20.02 | +8.1 % | 73.69 | +5.9 % | 0.9459 | −0.0044 | 0.9897 | −0.0004 | +7.8 % | 95.0 % | 0.070 | 2.408 | 4.08 | 101 | 179 | 17 920 de 49 500 (36.2 %) | 17 920 | 0.950 | 2.624 | 39.23 | 108.4 | 2.6 |
| r6 | llegada | hoy | 19.97 | +7.9 % | 74.43 | +6.9 % | 0.9458 | −0.0045 | 0.9895 | −0.0006 | +6.3 % | 88.6 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – |
| r6 | sanada | hoy | 19.98 | +7.9 % | 70.82 | +1.7 % | 0.9462 | −0.0041 | 0.9903 | +0.0002 | +8.4 % | 96.9 % | 0.068 | 2.430 | 4.09 | 103 | 178 | 17 886 de 49 500 (36.1 %) | 17 886 | 0.951 | 2.633 | 39.17 | 108.4 | 2.7 |
| r7 | llegada | hoy | 19.58 | +5.7 % | 76.86 | +10.4 % | 0.9473 | −0.0030 | 0.9889 | −0.0012 | +6.9 % | 90.1 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – |
| r7 | sanada | hoy | 19.50 | +5.3 % | 71.42 | +2.6 % | 0.9467 | −0.0036 | 0.9900 | −0.0001 | +8.9 % | 98.3 % | 0.070 | 2.422 | 4.08 | 102 | 178 | 17 847 de 49 500 (36.1 %) | 17 847 | 0.946 | 2.624 | 39.27 | 108.9 | 2.7 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 704 873 | – | 2 729 525 | 1 975 348 | 0 | 259 | 123 | 29 045 |
| b2 | 5 202 958 | – | 2 660 365 | 2 542 593 | 0 | 56 | 27 | 30 500 |
| b3 | 5 695 076 | – | 2 583 617 | 3 111 459 | 0 | 30 | 16 | 32 008 |
| b4 | 6 182 864 | – | 2 503 218 | 3 679 646 | 0 | 25 | 15 | 33 582 |
| b5 | 6 668 931 | – | 2 421 890 | 4 247 041 | 0 | 16 | 8 | 35 152 |
| b6 | 7 150 024 | – | 2 340 858 | 4 809 166 | 0 | 13 | 7 | 36 820 |
| b7 | 7 628 455 | – | 2 260 121 | 5 368 334 | 0 | 10 | 6 | 38 494 |
| b8 | 8 104 236 | – | 2 180 711 | 5 923 525 | 0 | 9 | 6 | 40 259 |
| b9 | 8 576 802 | – | 2 102 600 | 6 474 202 | 0 | 8 | 5 | 42 115 |
| b10 | 9 048 326 | +2.0 % | 2 026 573 | 7 021 753 | 0 | 8 | 5 | 44 027 |
| r1 | 9 213 282 | +3.8 % | 1 614 439 | 7 598 843 | 0 | 1 231 | 797 | 41 944 |
| r2 | 9 330 704 | +5.1 % | 1 261 830 | 8 068 874 | 0 | 1 168 | 655 | 40 271 |
| r3 | 9 424 304 | +6.2 % | 956 967 | 8 467 337 | 0 | 1 094 | 603 | 39 137 |
| r4 | 9 503 119 | +7.1 % | 696 041 | 8 807 078 | 0 | 1 015 | 505 | 38 140 |
| r5 | 9 566 941 | +7.8 % | 478 793 | 9 088 148 | 0 | 950 | 415 | 37 498 |
| r6 | 9 620 864 | +8.4 % | 301 912 | 9 318 952 | 0 | 974 | 438 | 36 911 |
| r7 | 9 665 630 | +8.9 % | 167 886 | 9 497 744 | 0 | 929 | 402 | 36 454 |

- **Al acabar (r7):** 3.653 ms de CPU y 43.42 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 665 630 aristas, el 98.3 % por bloques; 929 huecos; 36 454 vectores sin ninguna arista.
- **Completados con la regla del lote:** 318 176 de 841 500 recientes de los postings que se asentaron (37.8 %), en todas las medidas, marcados mal cubiertos por la detección (N = 16, m = 1).

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.918 | 0.000 | 0.128 | 40.66 | 81.32 | 81.32 | 0.00 | 0.00 | 2 375 | 2 375 | 0.00 | 0.0 | 96.6 % |
| b2 | 3.577 | 0.000 | 0.139 | 41.80 | 83.60 | 83.60 | 0.00 | 0.00 | 2 441 | 2 441 | 0.00 | 0.0 | 96.6 % |
| b3 | 3.455 | 0.000 | 0.145 | 42.30 | 84.60 | 84.60 | 0.00 | 0.00 | 2 470 | 2 470 | 0.00 | 0.0 | 96.7 % |
| b4 | 3.411 | 0.000 | 0.149 | 42.68 | 85.36 | 85.36 | 0.00 | 0.00 | 2 493 | 2 493 | 0.00 | 0.0 | 96.7 % |
| b5 | 3.398 | 0.000 | 0.151 | 42.93 | 85.86 | 85.86 | 0.00 | 0.00 | 2 507 | 2 507 | 0.00 | 0.0 | 96.7 % |
| b6 | 3.403 | 0.000 | 0.153 | 43.06 | 86.11 | 86.11 | 0.00 | 0.00 | 2 514 | 2 514 | 0.00 | 0.0 | 96.7 % |
| b7 | 3.424 | 0.000 | 0.154 | 43.18 | 86.35 | 86.35 | 0.00 | 0.00 | 2 522 | 2 522 | 0.00 | 0.0 | 96.7 % |
| b8 | 3.449 | 0.000 | 0.155 | 43.25 | 86.49 | 86.49 | 0.00 | 0.00 | 2 526 | 2 526 | 0.00 | 0.0 | 96.7 % |
| b9 | 3.479 | 0.000 | 0.156 | 43.31 | 86.62 | 86.62 | 0.00 | 0.00 | 2 529 | 2 529 | 0.00 | 0.0 | 96.7 % |
| b10 | 3.517 | 0.000 | 0.156 | 43.38 | 86.77 | 86.77 | 0.00 | 0.00 | 2 534 | 2 534 | 0.00 | 0.0 | 96.7 % |
| r1 | 3.588 | 0.000 | 0.157 | 43.45 | 86.90 | 86.90 | 0.00 | 0.00 | 2 538 | 2 538 | 0.00 | 0.0 | 96.7 % |
| r2 | 3.639 | 0.000 | 0.157 | 43.47 | 86.94 | 86.94 | 0.00 | 0.00 | 2 539 | 2 539 | 0.00 | 0.0 | 96.7 % |
| r3 | 3.685 | 0.000 | 0.157 | 43.46 | 86.91 | 86.91 | 0.00 | 0.00 | 2 538 | 2 538 | 0.00 | 0.0 | 96.7 % |
| r4 | 3.722 | 0.000 | 0.156 | 43.44 | 86.89 | 86.89 | 0.00 | 0.00 | 2 537 | 2 537 | 0.00 | 0.0 | 96.7 % |
| r5 | 3.754 | 0.000 | 0.156 | 43.43 | 86.87 | 86.87 | 0.00 | 0.00 | 2 537 | 2 537 | 0.00 | 0.0 | 96.7 % |
| r6 | 3.783 | 0.000 | 0.156 | 43.42 | 86.85 | 86.85 | 0.00 | 0.00 | 2 536 | 2 536 | 0.00 | 0.0 | 96.7 % |
| r7 | 3.808 | 0.000 | 0.155 | 43.42 | 86.84 | 86.84 | 0.00 | 0.00 | 2 536 | 2 536 | 0.00 | 0.0 | 96.7 % |
- **El 90 % de las aristas por bloques:** se alcanza en r4.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 131 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9489 con ef 20 (−0.0012) y 0.9904 con ef 160 (−0.0001); r5, 0.9492 con ef 20 (−0.0009) y 0.9902 con ef 160 (−0.0003).

**búsquedas propias, ef 20 (el de 0.95), regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques)** (`own:p95`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.220 ms de CPU por vector llegado y el 84.6 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.82 | −6.8 % | 94.10 | −24.2 % | 0.9448 | +0.0095 | 0.9879 | +0.0034 | +42.1 % | 42.9 % | 0.052 | 2.946 | 1.15 | 0 | 0 | 3 637 | 0.097 | 33 834 | 15 510 | 156 | 0 | 9.34 | 9.53 | 8.97 | 5.93 | 1 756 | 5.46 |
| b2 | llegada | hoy recortado | 21.62 | −4.0 % | 96.28 | +0.1 % | 0.9441 | +0.0034 | 0.9878 | +0.0013 | +43.0 % | 36.7 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.77 | −3.3 % | 96.44 | +0.3 % | 0.9433 | +0.0026 | 0.9879 | +0.0014 | +34.8 % | 49.0 % | 0.058 | 1.364 | 1.14 | 0 | 0 | 3 683 | 0.100 | 33 050 | 16 337 | 113 | 0 | 9.29 | 9.46 | 8.97 | 6.04 | 1 761 | 5.61 |
| b3 | llegada | hoy recortado | 23.12 | +4.6 % | 107.32 | +5.4 % | 0.9402 | −0.0013 | 0.9867 | −0.0003 | +35.6 % | 42.5 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.63 | −2.1 % | 99.68 | −2.1 % | 0.9432 | +0.0017 | 0.9874 | +0.0004 | +28.1 % | 54.0 % | 0.062 | 1.498 | 1.13 | 0 | 0 | 3 724 | 0.104 | 32 874 | 16 497 | 129 | 0 | 9.16 | 9.36 | 8.80 | 5.40 | 1 853 | 5.62 |
| b4 | llegada | hoy recortado | 21.41 | +0.4 % | 101.22 | +8.7 % | 0.9417 | −0.0032 | 0.9877 | −0.0005 | +29.0 % | 47.4 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 21.78 | +2.1 % | 101.11 | +8.5 % | 0.9416 | −0.0033 | 0.9869 | −0.0013 | +22.3 % | 58.3 % | 0.060 | 1.523 | 1.13 | 0 | 0 | 3 795 | 0.108 | 32 856 | 16 507 | 137 | 0 | 9.08 | 9.31 | 8.67 | 5.50 | 1 930 | 5.61 |
| b5 | llegada | hoy recortado | 22.10 | +10.6 % | 100.58 | +16.7 % | 0.9420 | −0.0045 | 0.9870 | −0.0017 | +23.0 % | 51.6 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 22.07 | +10.5 % | 101.26 | +17.4 % | 0.9420 | −0.0045 | 0.9867 | −0.0020 | +17.0 % | 62.0 % | 0.062 | 1.602 | 1.12 | 0 | 0 | 3 771 | 0.111 | 33 314 | 16 051 | 135 | 0 | 9.04 | 9.25 | 8.62 | 6.01 | 1 933 | 5.54 |
| b6 | llegada | hoy recortado | 21.55 | +8.4 % | 107.52 | +35.6 % | 0.9422 | −0.0037 | 0.9855 | −0.0039 | +17.8 % | 55.3 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 21.45 | +7.9 % | 109.98 | +38.7 % | 0.9405 | −0.0054 | 0.9856 | −0.0038 | +12.3 % | 65.2 % | 0.063 | 1.649 | 1.11 | 0 | 0 | 3 776 | 0.115 | 32 757 | 16 620 | 123 | 0 | 8.92 | 9.16 | 8.46 | 5.77 | 2 093 | 5.61 |
| b7 | llegada | hoy recortado | 22.22 | +13.0 % | 110.32 | +50.5 % | 0.9391 | −0.0067 | 0.9856 | −0.0043 | +13.1 % | 58.6 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 22.22 | +13.0 % | 108.52 | +48.1 % | 0.9376 | −0.0082 | 0.9858 | −0.0041 | +8.1 % | 68.0 % | 0.064 | 1.770 | 1.12 | 0 | 0 | 3 770 | 0.121 | 33 154 | 16 217 | 129 | 0 | 8.87 | 9.10 | 8.43 | 5.64 | 2 085 | 5.59 |
| b8 | llegada | hoy recortado | 21.98 | +13.1 % | 109.28 | +46.3 % | 0.9406 | −0.0080 | 0.9841 | −0.0056 | +8.8 % | 61.5 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 22.34 | +14.9 % | 104.12 | +39.4 % | 0.9382 | −0.0104 | 0.9845 | −0.0052 | +4.2 % | 70.4 % | 0.067 | 1.809 | 1.11 | 0 | 0 | 3 880 | 0.127 | 32 976 | 16 377 | 147 | 0 | 8.79 | 8.99 | 8.42 | 5.34 | 2 208 | 5.58 |
| b9 | llegada | hoy recortado | 21.94 | +15.7 % | 104.69 | +42.8 % | 0.9387 | −0.0104 | 0.9843 | −0.0054 | +5.0 % | 64.0 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 22.26 | +17.4 % | 107.51 | +46.6 % | 0.9382 | −0.0109 | 0.9840 | −0.0057 | +0.7 % | 72.6 % | 0.066 | 1.956 | 1.11 | 0 | 0 | 3 874 | 0.131 | 32 644 | 16 703 | 153 | 0 | 8.74 | 9.03 | 8.21 | 5.02 | 2 295 | 5.66 |
| b10 | llegada | hoy | 22.14 | +19.6 % | 107.47 | +54.4 % | 0.9377 | −0.0126 | 0.9828 | −0.0073 | +1.5 % | 66.3 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 22.58 | +22.0 % | 98.45 | +41.4 % | 0.9376 | −0.0127 | 0.9848 | −0.0053 | −2.4 % | 74.6 % | 0.070 | 7.353 | 1.02 | 0 | 0 | 3 416 | 0.119 | 37 823 | 11 550 | 127 | 0 | 8.88 | 9.10 | 8.21 | 5.63 | 2 291 | 5.09 |
| r1 | llegada | hoy | 23.79 | +28.5 % | 107.78 | +54.9 % | 0.9354 | −0.0149 | 0.9838 | −0.0063 | −4.0 % | 70.4 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 22.94 | +23.9 % | 109.33 | +57.1 % | 0.9380 | −0.0123 | 0.9841 | −0.0060 | −1.3 % | 80.1 % | 0.067 | 2.435 | 1.08 | 0 | 0 | 3 815 | 0.134 | 30 503 | 18 838 | 159 | 0 | 10.03 | 9.80 | 10.43 | 6.19 | 2 269 | 5.80 |
| r2 | llegada | hoy | 24.39 | +31.7 % | 110.23 | +58.4 % | 0.9358 | −0.0145 | 0.9833 | −0.0068 | −2.7 % | 75.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 23.51 | +27.0 % | 107.05 | +53.8 % | 0.9367 | −0.0136 | 0.9838 | −0.0063 | −0.5 % | 84.6 % | 0.069 | 3.053 | 1.12 | 0 | 0 | 3 583 | 0.133 | 33 576 | 15 851 | 73 | 0 | 9.51 | 9.50 | 9.56 | 5.15 | 2 298 | 5.63 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 656 341 | – | 2 660 036 | 1 996 305 | 0 | 10 472 | 6 620 | 29 487 |
| b2 | 5 123 481 | – | 2 613 331 | 2 510 150 | 0 | 3 160 | 2 122 | 31 183 |
| b3 | 5 578 865 | – | 2 563 506 | 3 015 359 | 0 | 1 442 | 982 | 33 020 |
| b4 | 6 029 160 | – | 2 512 819 | 3 516 341 | 0 | 820 | 565 | 34 944 |
| b5 | 6 476 947 | – | 2 460 815 | 4 016 132 | 0 | 473 | 342 | 36 869 |
| b6 | 6 918 440 | – | 2 408 759 | 4 509 681 | 0 | 320 | 235 | 38 962 |
| b7 | 7 357 514 | – | 2 356 588 | 5 000 926 | 0 | 234 | 169 | 41 046 |
| b8 | 7 792 725 | – | 2 304 513 | 5 488 212 | 0 | 181 | 130 | 43 252 |
| b9 | 8 225 318 | – | 2 252 689 | 5 972 629 | 0 | 136 | 100 | 45 545 |
| b10 | 8 664 899 | −2.4 % | 2 198 707 | 6 466 192 | 0 | 101 | 73 | 47 835 |
| r1 | 8 760 980 | −1.3 % | 1 744 046 | 7 016 934 | 0 | 34 821 | 27 497 | 46 565 |
| r2 | 8 832 895 | −0.5 % | 1 360 069 | 7 472 826 | 0 | 45 312 | 34 563 | 45 212 |

- **Al acabar (r2):** 3.220 ms de CPU y 1.11 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 8 832 895 aristas, el 84.6 % por bloques; 45 312 huecos; 45 212 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.817 | 0.000 | 0.085 | 1.15 | 2.31 | 2.31 | 0.00 | 0.00 | 67 | 67 | 0.00 | 0.0 | 95.8 % |
| b2 | 3.027 | 0.000 | 0.084 | 1.15 | 2.30 | 2.30 | 0.00 | 0.00 | 67 | 67 | 0.00 | 0.0 | 95.7 % |
| b3 | 2.810 | 0.000 | 0.084 | 1.14 | 2.28 | 2.28 | 0.00 | 0.00 | 67 | 67 | 0.00 | 0.0 | 95.8 % |
| b4 | 2.708 | 0.000 | 0.083 | 1.14 | 2.28 | 2.28 | 0.00 | 0.00 | 67 | 67 | 0.00 | 0.0 | 95.7 % |
| b5 | 2.664 | 0.000 | 0.084 | 1.14 | 2.27 | 2.27 | 0.00 | 0.00 | 66 | 66 | 0.00 | 0.0 | 95.7 % |
| b6 | 2.643 | 0.000 | 0.084 | 1.13 | 2.26 | 2.26 | 0.00 | 0.00 | 66 | 66 | 0.00 | 0.0 | 95.8 % |
| b7 | 2.647 | 0.000 | 0.085 | 1.13 | 2.26 | 2.26 | 0.00 | 0.00 | 66 | 66 | 0.00 | 0.0 | 95.8 % |
| b8 | 2.655 | 0.000 | 0.085 | 1.13 | 2.25 | 2.25 | 0.00 | 0.00 | 66 | 66 | 0.00 | 0.0 | 95.8 % |
| b9 | 2.678 | 0.000 | 0.085 | 1.13 | 2.25 | 2.25 | 0.00 | 0.00 | 66 | 66 | 0.00 | 0.0 | 95.8 % |
| b10 | 3.235 | 0.000 | 0.085 | 1.11 | 2.23 | 2.23 | 0.00 | 0.00 | 65 | 65 | 0.00 | 0.0 | 95.8 % |
| r1 | 3.245 | 0.000 | 0.085 | 1.11 | 2.22 | 2.22 | 0.00 | 0.00 | 65 | 65 | 0.00 | 0.0 | 95.8 % |
| r2 | 3.304 | 0.000 | 0.085 | 1.11 | 2.22 | 2.22 | 0.00 | 0.00 | 65 | 65 | 0.00 | 0.0 | 95.8 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9402 con ef 20 (−0.0099) y 0.9856 con ef 160 (−0.0049).

**búsquedas propias, ef 80, regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques)** (`own:80`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 4.407 ms de CPU por vector llegado y el 85.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.051 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 20.93 | −10.6 % | 92.18 | −25.7 % | 0.9461 | +0.0108 | 0.9885 | +0.0040 | +42.5 % | 43.5 % | 0.051 | 5.383 | 1.22 | 0 | 0 | 1 524 | 0.080 | 43 100 | 6 355 | 45 | 0 | 9.52 | 9.50 | 9.72 | 4.49 | 1 707 | 4.03 |
| b2 | llegada | hoy recortado | 21.27 | −5.5 % | 94.43 | −1.8 % | 0.9451 | +0.0044 | 0.9881 | +0.0016 | +43.3 % | 37.3 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 20.72 | −8.0 % | 92.66 | −3.7 % | 0.9453 | +0.0046 | 0.9884 | +0.0019 | +35.3 % | 49.7 % | 0.058 | 2.226 | 1.22 | 0 | 0 | 1 486 | 0.081 | 43 036 | 6 432 | 32 | 0 | 9.49 | 9.42 | 10.00 | 4.44 | 1 740 | 4.11 |
| b3 | llegada | hoy recortado | 21.55 | −2.5 % | 100.50 | −1.3 % | 0.9422 | +0.0007 | 0.9875 | +0.0005 | +36.0 % | 43.2 % | 0.059 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.11 | −4.5 % | 89.28 | −12.3 % | 0.9451 | +0.0036 | 0.9885 | +0.0015 | +28.8 % | 54.8 % | 0.059 | 2.614 | 1.19 | 0 | 0 | 1 535 | 0.084 | 43 399 | 6 066 | 35 | 0 | 9.37 | 9.33 | 9.66 | 5.74 | 1 812 | 4.08 |
| b4 | llegada | hoy recortado | 20.38 | −4.5 % | 83.08 | −10.8 % | 0.9455 | +0.0006 | 0.9889 | +0.0007 | +29.6 % | 48.1 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 21.46 | +0.6 % | 85.34 | −8.4 % | 0.9432 | −0.0017 | 0.9883 | +0.0001 | +23.1 % | 59.2 % | 0.060 | 2.502 | 1.18 | 0 | 0 | 1 544 | 0.089 | 42 857 | 6 601 | 42 | 0 | 9.30 | 9.26 | 9.61 | 3.26 | 1 876 | 4.11 |
| b5 | llegada | hoy recortado | 21.18 | +6.0 % | 88.68 | +2.9 % | 0.9450 | −0.0015 | 0.9880 | −0.0007 | +23.8 % | 52.4 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 21.07 | +5.4 % | 88.09 | +2.2 % | 0.9438 | −0.0027 | 0.9881 | −0.0006 | +17.9 % | 62.9 % | 0.065 | 2.688 | 1.20 | 0 | 0 | 1 586 | 0.093 | 42 973 | 6 493 | 34 | 0 | 9.24 | 9.20 | 9.50 | 4.50 | 1 856 | 4.17 |
| b6 | llegada | hoy recortado | 21.04 | +5.8 % | 90.68 | +14.3 % | 0.9424 | −0.0035 | 0.9877 | −0.0017 | +18.6 % | 56.2 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.43 | +2.7 % | 88.13 | +11.1 % | 0.9445 | −0.0014 | 0.9883 | −0.0011 | +13.3 % | 66.1 % | 0.062 | 2.875 | 1.17 | 0 | 0 | 1 627 | 0.099 | 42 827 | 6 632 | 41 | 0 | 9.13 | 9.11 | 9.32 | 3.93 | 2 001 | 4.14 |
| b7 | llegada | hoy recortado | 20.76 | +5.6 % | 87.17 | +18.9 % | 0.9424 | −0.0034 | 0.9885 | −0.0014 | +14.0 % | 59.5 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.64 | +5.0 % | 90.85 | +24.0 % | 0.9442 | −0.0016 | 0.9885 | −0.0014 | +9.1 % | 68.9 % | 0.064 | 2.952 | 1.16 | 0 | 0 | 1 587 | 0.101 | 42 772 | 6 673 | 55 | 0 | 9.08 | 9.06 | 9.25 | 4.11 | 2 034 | 4.08 |
| b8 | llegada | hoy recortado | 20.50 | +5.4 % | 90.08 | +20.6 % | 0.9438 | −0.0048 | 0.9870 | −0.0027 | +9.8 % | 62.4 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 21.49 | +10.5 % | 87.28 | +16.8 % | 0.9404 | −0.0082 | 0.9872 | −0.0025 | +5.3 % | 71.4 % | 0.065 | 3.142 | 1.16 | 0 | 0 | 1 573 | 0.108 | 42 769 | 6 681 | 50 | 0 | 9.02 | 8.99 | 9.26 | 4.78 | 2 097 | 4.18 |
| b9 | llegada | hoy recortado | 21.51 | +13.5 % | 91.00 | +24.1 % | 0.9399 | −0.0092 | 0.9860 | −0.0037 | +6.0 % | 65.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 21.86 | +15.3 % | 90.56 | +23.5 % | 0.9405 | −0.0086 | 0.9863 | −0.0034 | +1.9 % | 73.6 % | 0.069 | 3.363 | 1.19 | 0 | 0 | 1 667 | 0.116 | 42 571 | 6 883 | 46 | 0 | 8.95 | 8.95 | 9.00 | 4.02 | 2 266 | 4.24 |
| b10 | llegada | hoy | 22.20 | +19.9 % | 89.35 | +28.4 % | 0.9405 | −0.0098 | 0.9858 | −0.0043 | +2.5 % | 67.3 % | 0.071 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 21.87 | +18.1 % | 85.28 | +22.5 % | 0.9404 | −0.0099 | 0.9865 | −0.0036 | −1.2 % | 75.6 % | 0.071 | 6.984 | 1.02 | 0 | 0 | 1 414 | 0.103 | 44 788 | 4 661 | 51 | 0 | 8.99 | 8.97 | 9.31 | 2.45 | 2 249 | 3.90 |
| r1 | llegada | hoy | 22.30 | +20.4 % | 84.72 | +21.7 % | 0.9390 | −0.0113 | 0.9863 | −0.0038 | −2.9 % | 71.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 22.37 | +20.8 % | 85.36 | +22.6 % | 0.9398 | −0.0105 | 0.9868 | −0.0033 | −0.0 % | 80.8 % | 0.069 | 4.411 | 1.18 | 0 | 0 | 1 704 | 0.119 | 40 523 | 8 909 | 68 | 0 | 10.24 | 9.95 | 11.63 | 4.66 | 2 170 | 4.48 |
| r2 | llegada | hoy | 22.28 | +20.3 % | 91.07 | +30.8 % | 0.9398 | −0.0105 | 0.9862 | −0.0039 | −1.5 % | 75.9 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 22.33 | +20.6 % | 88.34 | +26.9 % | 0.9392 | −0.0111 | 0.9865 | −0.0036 | +0.9 % | 85.2 % | 0.067 | 4.268 | 1.16 | 0 | 0 | 1 670 | 0.119 | 42 411 | 7 045 | 44 | 0 | 9.68 | 9.57 | 10.43 | 3.18 | 2 279 | 4.22 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 668 121 | – | 2 638 096 | 2 030 025 | 0 | 7 644 | 5 273 | 29 372 |
| b2 | 5 143 147 | – | 2 587 484 | 2 555 663 | 0 | 2 347 | 1 704 | 31 088 |
| b3 | 5 608 218 | – | 2 533 005 | 3 075 213 | 0 | 1 032 | 777 | 32 895 |
| b4 | 6 069 114 | – | 2 477 927 | 3 591 187 | 0 | 547 | 436 | 34 768 |
| b5 | 6 526 568 | – | 2 422 020 | 4 104 548 | 0 | 305 | 242 | 36 622 |
| b6 | 6 978 695 | – | 2 365 365 | 4 613 330 | 0 | 191 | 152 | 38 622 |
| b7 | 7 428 375 | – | 2 309 724 | 5 118 651 | 0 | 142 | 112 | 40 656 |
| b8 | 7 874 790 | – | 2 253 051 | 5 621 739 | 0 | 102 | 79 | 42 753 |
| b9 | 8 317 895 | – | 2 197 164 | 6 120 731 | 0 | 69 | 54 | 45 019 |
| b10 | 8 763 095 | −1.2 % | 2 140 826 | 6 622 269 | 0 | 54 | 44 | 47 268 |
| r1 | 8 872 283 | −0.0 % | 1 700 233 | 7 172 050 | 0 | 32 381 | 25 954 | 45 772 |
| r2 | 8 951 095 | +0.9 % | 1 327 369 | 7 623 726 | 0 | 44 423 | 34 477 | 44 417 |

- **Al acabar (r2):** 4.407 ms de CPU y 1.17 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 8 951 095 aristas, el 85.2 % por bloques; 44 423 huecos; 44 417 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 6.241 | 0.000 | 0.088 | 1.22 | 2.45 | 2.45 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.8 % |
| b2 | 4.662 | 0.000 | 0.087 | 1.22 | 2.45 | 2.45 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.7 % |
| b3 | 4.266 | 0.000 | 0.086 | 1.21 | 2.43 | 2.43 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.8 % |
| b4 | 4.041 | 0.000 | 0.086 | 1.20 | 2.41 | 2.41 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.7 % |
| b5 | 3.944 | 0.000 | 0.086 | 1.20 | 2.41 | 2.41 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.7 % |
| b6 | 3.912 | 0.000 | 0.087 | 1.20 | 2.40 | 2.40 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b7 | 3.901 | 0.000 | 0.087 | 1.19 | 2.39 | 2.39 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b8 | 3.917 | 0.000 | 0.087 | 1.19 | 2.38 | 2.38 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b9 | 3.955 | 0.000 | 0.087 | 1.19 | 2.38 | 2.38 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b10 | 4.345 | 0.000 | 0.087 | 1.17 | 2.35 | 2.35 | 0.00 | 0.00 | 69 | 69 | 0.00 | 0.0 | 95.8 % |
| r1 | 4.433 | 0.000 | 0.087 | 1.17 | 2.35 | 2.35 | 0.00 | 0.00 | 69 | 69 | 0.00 | 0.0 | 95.8 % |
| r2 | 4.494 | 0.000 | 0.087 | 1.17 | 2.35 | 2.35 | 0.00 | 0.00 | 68 | 68 | 0.00 | 0.0 | 95.8 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9437 con ef 20 (−0.0063) y 0.9875 con ef 160 (−0.0030).

**búsquedas propias, ef 160, regla de cobertura estrecha (16 postings, 4 sin cruzar, 8 bloques)** (`own:160`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.667 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.054 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.42 | −8.5 % | 93.08 | −25.0 % | 0.9453 | +0.0100 | 0.9887 | +0.0042 | +42.6 % | 43.7 % | 0.054 | 7.980 | 1.23 | 0 | 0 | 854 | 0.072 | 45 961 | 3 528 | 11 | 0 | 9.61 | 9.53 | 10.62 | 2.36 | 1 707 | 3.47 |
| b2 | llegada | hoy recortado | 22.34 | −0.8 % | 89.17 | −7.3 % | 0.9436 | +0.0029 | 0.9888 | +0.0023 | +43.4 % | 37.5 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.03 | −6.6 % | 83.02 | −13.7 % | 0.9454 | +0.0047 | 0.9892 | +0.0027 | +35.5 % | 50.0 % | 0.058 | 3.102 | 1.21 | 0 | 0 | 835 | 0.075 | 45 964 | 3 532 | 4 | 0 | 9.57 | 9.48 | 10.78 | 9.00 | 1 759 | 3.51 |
| b3 | llegada | hoy recortado | 21.53 | −2.6 % | 94.50 | −7.1 % | 0.9432 | +0.0017 | 0.9878 | +0.0008 | +36.2 % | 43.4 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.10 | −4.6 % | 88.46 | −13.1 % | 0.9449 | +0.0034 | 0.9886 | +0.0016 | +29.1 % | 55.1 % | 0.065 | 3.653 | 1.21 | 0 | 0 | 852 | 0.079 | 46 196 | 3 297 | 7 | 0 | 9.46 | 9.40 | 10.41 | 4.57 | 1 779 | 3.38 |
| b4 | llegada | hoy recortado | 21.02 | −1.4 % | 84.23 | −9.6 % | 0.9442 | −0.0007 | 0.9891 | +0.0009 | +29.8 % | 48.4 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.80 | −2.5 % | 83.86 | −10.0 % | 0.9442 | −0.0007 | 0.9885 | +0.0003 | +23.5 % | 59.5 % | 0.066 | 3.531 | 1.21 | 0 | 0 | 909 | 0.087 | 45 548 | 3 945 | 7 | 0 | 9.37 | 9.28 | 10.40 | 1.29 | 1 878 | 3.59 |
| b5 | llegada | hoy recortado | 21.13 | +5.8 % | 83.03 | −3.7 % | 0.9454 | −0.0011 | 0.9887 | +0.0000 | +24.1 % | 52.8 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.41 | +2.2 % | 88.41 | +2.5 % | 0.9439 | −0.0026 | 0.9878 | −0.0009 | +18.3 % | 63.3 % | 0.068 | 3.562 | 1.18 | 0 | 0 | 928 | 0.088 | 45 532 | 3 955 | 13 | 0 | 9.32 | 9.27 | 9.97 | 7.15 | 1 810 | 3.59 |
| b6 | llegada | hoy recortado | 20.85 | +4.8 % | 91.26 | +15.1 % | 0.9423 | −0.0036 | 0.9877 | −0.0017 | +19.0 % | 56.5 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.31 | +2.1 % | 91.03 | +14.8 % | 0.9450 | −0.0009 | 0.9876 | −0.0018 | +13.7 % | 66.5 % | 0.063 | 3.931 | 1.19 | 0 | 0 | 917 | 0.090 | 45 596 | 3 891 | 13 | 0 | 9.22 | 9.14 | 10.19 | 3.15 | 1 967 | 3.53 |
| b7 | llegada | hoy recortado | 20.75 | +5.5 % | 93.26 | +27.2 % | 0.9416 | −0.0042 | 0.9880 | −0.0019 | +14.4 % | 59.8 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.68 | +5.2 % | 92.51 | +26.2 % | 0.9429 | −0.0029 | 0.9880 | −0.0019 | +9.6 % | 69.3 % | 0.064 | 3.990 | 1.21 | 0 | 0 | 939 | 0.101 | 45 739 | 3 750 | 11 | 0 | 9.18 | 9.12 | 9.90 | 6.18 | 1 977 | 3.45 |
| b8 | llegada | hoy recortado | 20.47 | +5.3 % | 92.08 | +23.3 % | 0.9427 | −0.0059 | 0.9872 | −0.0025 | +10.2 % | 62.7 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 21.11 | +8.6 % | 84.26 | +12.8 % | 0.9418 | −0.0068 | 0.9877 | −0.0020 | +5.8 % | 71.8 % | 0.065 | 4.339 | 1.20 | 0 | 0 | 960 | 0.103 | 45 548 | 3 931 | 21 | 0 | 9.10 | 9.05 | 9.82 | 2.14 | 2 110 | 3.60 |
| b9 | llegada | hoy recortado | 20.54 | +8.3 % | 85.91 | +17.2 % | 0.9421 | −0.0070 | 0.9873 | −0.0024 | +6.4 % | 65.4 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 21.03 | +10.9 % | 86.40 | +17.8 % | 0.9416 | −0.0075 | 0.9872 | −0.0025 | +2.3 % | 74.0 % | 0.066 | 4.583 | 1.15 | 0 | 0 | 878 | 0.105 | 45 633 | 3 863 | 4 | 0 | 9.04 | 8.98 | 9.69 | 5.25 | 2 194 | 3.64 |
| b10 | llegada | hoy | 21.00 | +13.4 % | 86.34 | +24.0 % | 0.9425 | −0.0078 | 0.9875 | −0.0026 | +2.9 % | 67.7 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.90 | +12.9 % | 77.93 | +12.0 % | 0.9423 | −0.0080 | 0.9881 | −0.0020 | −0.8 % | 76.0 % | 0.068 | 4.577 | 1.20 | 0 | 0 | 1 017 | 0.116 | 45 499 | 3 981 | 20 | 0 | 9.02 | 8.96 | 9.62 | 5.35 | 2 243 | 3.52 |
| r1 | llegada | hoy | 21.29 | +15.0 % | 84.51 | +21.4 % | 0.9409 | −0.0094 | 0.9872 | −0.0029 | −2.4 % | 71.5 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.45 | +10.5 % | 78.04 | +12.1 % | 0.9433 | −0.0070 | 0.9883 | −0.0018 | +0.5 % | 81.1 % | 0.070 | 9.267 | 0.99 | 0 | 0 | 782 | 0.095 | 44 861 | 4 636 | 3 | 0 | 10.34 | 10.13 | 12.42 | 2.33 | 2 109 | 3.78 |
| r2 | llegada | hoy | 21.40 | +15.6 % | 85.26 | +22.5 % | 0.9416 | −0.0087 | 0.9871 | −0.0030 | −1.0 % | 76.2 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 20.97 | +13.3 % | 75.43 | +8.4 % | 0.9434 | −0.0069 | 0.9883 | −0.0018 | +1.4 % | 85.4 % | 0.068 | 6.082 | 1.16 | 0 | 0 | 947 | 0.112 | 45 446 | 4 038 | 16 | 0 | 9.77 | 9.67 | 10.90 | 3.69 | 2 216 | 3.64 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 672 447 | – | 2 630 071 | 2 042 376 | 0 | 7 518 | 5 238 | 29 375 |
| b2 | 5 151 733 | – | 2 577 923 | 2 573 810 | 0 | 2 164 | 1 620 | 31 104 |
| b3 | 5 621 418 | – | 2 521 761 | 3 099 657 | 0 | 916 | 720 | 32 880 |
| b4 | 6 085 681 | – | 2 464 036 | 3 621 645 | 0 | 433 | 345 | 34 754 |
| b5 | 6 547 419 | – | 2 405 840 | 4 141 579 | 0 | 234 | 191 | 36 563 |
| b6 | 7 003 913 | – | 2 347 529 | 4 656 384 | 0 | 145 | 116 | 38 530 |
| b7 | 7 458 298 | – | 2 289 884 | 5 168 414 | 0 | 110 | 92 | 40 507 |
| b8 | 7 908 962 | – | 2 231 174 | 5 677 788 | 0 | 73 | 62 | 42 617 |
| b9 | 8 356 393 | – | 2 173 520 | 6 182 873 | 0 | 51 | 43 | 44 811 |
| b10 | 8 802 651 | −0.8 % | 2 116 578 | 6 686 073 | 0 | 36 | 31 | 47 054 |
| r1 | 8 915 272 | +0.5 % | 1 680 976 | 7 234 296 | 0 | 33 675 | 27 165 | 45 362 |
| r2 | 8 998 489 | +1.4 % | 1 312 812 | 7 685 677 | 0 | 45 430 | 35 428 | 43 979 |

- **Al acabar (r2):** 5.667 ms de CPU y 1.18 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 8 998 489 aristas, el 85.4 % por bloques; 45 430 huecos; 43 979 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 8.825 | 0.000 | 0.084 | 1.23 | 2.46 | 2.46 | 0.00 | 0.00 | 72 | 72 | 0.00 | 0.0 | 95.8 % |
| b2 | 6.388 | 0.000 | 0.084 | 1.22 | 2.43 | 2.43 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.7 % |
| b3 | 5.756 | 0.000 | 0.079 | 1.22 | 2.43 | 2.43 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.8 % |
| b4 | 5.415 | 0.000 | 0.081 | 1.21 | 2.43 | 2.43 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.7 % |
| b5 | 5.217 | 0.000 | 0.081 | 1.21 | 2.41 | 2.41 | 0.00 | 0.00 | 71 | 71 | 0.00 | 0.0 | 95.7 % |
| b6 | 5.146 | 0.000 | 0.081 | 1.20 | 2.41 | 2.41 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b7 | 5.107 | 0.000 | 0.082 | 1.20 | 2.41 | 2.41 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b8 | 5.121 | 0.000 | 0.083 | 1.20 | 2.41 | 2.41 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b9 | 5.159 | 0.000 | 0.083 | 1.20 | 2.40 | 2.40 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| b10 | 5.190 | 0.000 | 0.083 | 1.20 | 2.40 | 2.40 | 0.00 | 0.00 | 70 | 70 | 0.00 | 0.0 | 95.8 % |
| r1 | 5.640 | 0.000 | 0.084 | 1.18 | 2.36 | 2.36 | 0.00 | 0.00 | 69 | 69 | 0.00 | 0.0 | 95.8 % |
| r2 | 5.751 | 0.000 | 0.084 | 1.18 | 2.36 | 2.36 | 0.00 | 0.00 | 69 | 69 | 0.00 | 0.0 | 95.8 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9448 con ef 20 (−0.0053) y 0.9883 con ef 160 (−0.0022).

**búsquedas propias, ef 20 (el de 0.95), regla vieja (sanado al meter menos de 2 entradas)** (`own:p95:old`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 1.838 ms de CPU por vector llegado y el 77.9 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 24.03 | +2.6 % | 106.49 | −14.2 % | 0.9382 | +0.0029 | 0.9852 | +0.0007 | +36.4 % | 40.1 % | 0.052 | 2.032 | 0.56 | 0 | 0 | 1 735 | 0.047 | 0 | 0 | 0 | 49 500 | 6.25 | – | – | – | 7 827 | 2.09 |
| b2 | llegada | hoy recortado | 23.61 | +4.8 % | 110.22 | +14.6 % | 0.9396 | −0.0011 | 0.9844 | −0.0021 | +38.0 % | 34.2 % | 0.057 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 24.46 | +8.6 % | 111.43 | +15.8 % | 0.9369 | −0.0038 | 0.9843 | −0.0022 | +25.8 % | 44.4 % | 0.057 | 0.517 | 0.53 | 0 | 0 | 1 650 | 0.045 | 0 | 0 | 0 | 49 500 | 6.00 | – | – | – | 8 085 | 2.07 |
| b3 | llegada | hoy recortado | 25.72 | +16.4 % | 119.30 | +17.2 % | 0.9336 | −0.0079 | 0.9831 | −0.0039 | +27.7 % | 38.2 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 25.56 | +15.6 % | 128.67 | +26.4 % | 0.9332 | −0.0083 | 0.9823 | −0.0047 | +16.8 % | 48.1 % | 0.061 | 0.796 | 0.61 | 0 | 0 | 1 660 | 0.050 | 0 | 0 | 0 | 49 500 | 5.94 | – | – | – | 8 368 | 2.07 |
| b4 | llegada | hoy recortado | 24.90 | +16.7 % | 127.82 | +37.2 % | 0.9328 | −0.0121 | 0.9824 | −0.0058 | +18.9 % | 41.8 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 26.48 | +24.2 % | 137.17 | +47.3 % | 0.9287 | −0.0162 | 0.9808 | −0.0074 | +9.2 % | 51.4 % | 0.062 | 0.579 | 0.53 | 0 | 0 | 1 718 | 0.048 | 0 | 0 | 0 | 49 500 | 5.92 | – | – | – | 8 392 | 2.07 |
| b5 | llegada | hoy recortado | 25.60 | +28.1 % | 143.21 | +66.1 % | 0.9306 | −0.0159 | 0.9811 | −0.0076 | +11.3 % | 44.9 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 26.84 | +34.4 % | 142.47 | +65.2 % | 0.9264 | −0.0201 | 0.9798 | −0.0089 | +2.5 % | 54.2 % | 0.063 | 0.609 | 0.51 | 0 | 0 | 1 716 | 0.049 | 0 | 0 | 0 | 49 500 | 5.78 | – | – | – | 9 077 | 2.06 |
| b6 | llegada | hoy recortado | 25.74 | +29.4 % | 141.73 | +78.7 % | 0.9290 | −0.0169 | 0.9802 | −0.0092 | +4.7 % | 47.7 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 26.54 | +33.5 % | 151.92 | +91.5 % | 0.9284 | −0.0175 | 0.9797 | −0.0097 | −3.2 % | 56.8 % | 0.060 | 0.650 | 0.52 | 0 | 0 | 1 724 | 0.051 | 0 | 0 | 0 | 49 500 | 5.75 | – | – | – | 8 786 | 2.06 |
| b7 | llegada | hoy recortado | 26.30 | +33.8 % | 152.64 | +108.3 % | 0.9283 | −0.0175 | 0.9807 | −0.0092 | −1.0 % | 50.2 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 27.46 | +39.7 % | 160.72 | +119.3 % | 0.9257 | −0.0201 | 0.9790 | −0.0109 | −8.2 % | 59.1 % | 0.065 | 0.710 | 0.52 | 0 | 0 | 1 771 | 0.055 | 0 | 0 | 0 | 49 500 | 5.81 | – | – | – | 8 655 | 2.07 |
| b8 | llegada | hoy recortado | 26.00 | +33.7 % | 154.52 | +106.8 % | 0.9283 | −0.0203 | 0.9778 | −0.0119 | −6.0 % | 52.6 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 26.50 | +36.3 % | 163.16 | +118.4 % | 0.9245 | −0.0241 | 0.9774 | −0.0123 | −12.7 % | 61.2 % | 0.066 | 0.682 | 0.51 | 0 | 0 | 1 781 | 0.054 | 0 | 0 | 0 | 49 500 | 5.64 | – | – | – | 9 106 | 2.08 |
| b9 | llegada | hoy recortado | 26.93 | +42.0 % | 158.41 | +116.0 % | 0.9263 | −0.0228 | 0.9773 | −0.0124 | −10.5 % | 54.7 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 27.83 | +46.8 % | 162.39 | +121.5 % | 0.9228 | −0.0263 | 0.9747 | −0.0150 | −16.6 % | 63.1 % | 0.063 | 0.728 | 0.51 | 0 | 0 | 1 785 | 0.058 | 0 | 0 | 0 | 49 500 | 5.59 | – | – | – | 9 302 | 2.08 |
| b10 | llegada | hoy | 27.24 | +47.1 % | 158.16 | +127.2 % | 0.9239 | −0.0264 | 0.9746 | −0.0155 | −14.6 % | 56.6 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 27.84 | +50.4 % | 162.39 | +133.3 % | 0.9226 | −0.0277 | 0.9749 | −0.0152 | −20.0 % | 64.9 % | 0.064 | 3.351 | 0.50 | 0 | 0 | 1 496 | 0.054 | 0 | 0 | 0 | 49 500 | 5.80 | – | – | – | 8 931 | 2.07 |
| r1 | llegada | hoy | 30.82 | +66.5 % | 183.50 | +163.6 % | 0.9205 | −0.0298 | 0.9729 | −0.0172 | −21.5 % | 60.6 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 30.45 | +64.5 % | 176.63 | +153.8 % | 0.9197 | −0.0306 | 0.9740 | −0.0161 | −21.9 % | 71.8 % | 0.063 | 1.182 | 0.51 | 0 | 0 | 1 817 | 0.062 | 0 | 0 | 0 | 49 500 | 6.64 | – | – | – | 8 510 | 2.07 |
| r2 | llegada | hoy | 31.82 | +71.9 % | 182.96 | +162.9 % | 0.9142 | −0.0361 | 0.9722 | −0.0179 | −23.1 % | 66.5 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 31.10 | +68.0 % | 180.22 | +158.9 % | 0.9134 | −0.0369 | 0.9726 | −0.0175 | −22.8 % | 77.9 % | 0.063 | 1.302 | 0.49 | 0 | 0 | 1 754 | 0.059 | 0 | 0 | 0 | 49 500 | 6.40 | – | – | – | 8 438 | 2.08 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 469 631 | – | 2 676 997 | 1 792 634 | 0 | 43 937 | 24 375 | 36 194 |
| b2 | 4 784 072 | – | 2 658 257 | 2 125 815 | 0 | 26 621 | 15 259 | 43 982 |
| b3 | 5 086 736 | – | 2 638 244 | 2 448 492 | 0 | 18 221 | 10 673 | 52 182 |
| b4 | 5 384 692 | – | 2 617 875 | 2 766 817 | 0 | 13 443 | 8 030 | 60 508 |
| b5 | 5 673 692 | – | 2 597 599 | 3 076 093 | 0 | 10 444 | 6 269 | 69 543 |
| b6 | 5 960 258 | – | 2 576 998 | 3 383 260 | 0 | 8 530 | 5 110 | 78 301 |
| b7 | 6 249 365 | – | 2 555 902 | 3 693 463 | 0 | 7 076 | 4 277 | 86 917 |
| b8 | 6 529 960 | – | 2 534 786 | 3 995 174 | 0 | 5 838 | 3 563 | 95 987 |
| b9 | 6 807 400 | – | 2 514 157 | 4 293 243 | 0 | 5 068 | 3 102 | 105 281 |
| b10 | 7 095 295 | −20.0 % | 2 491 497 | 4 603 798 | 0 | 4 409 | 2 702 | 114 204 |
| r1 | 6 927 981 | −21.9 % | 1 956 515 | 4 971 466 | 0 | 134 603 | 99 336 | 119 516 |
| r2 | 6 852 242 | −22.8 % | 1 511 608 | 5 340 634 | 0 | 138 709 | 97 503 | 124 661 |

- **Al acabar (r2):** 1.838 ms de CPU y 0.52 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 6 852 242 aristas, el 77.9 % por bloques; 138 709 huecos; 124 661 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 2.769 | 0.000 | 0.000 | 0.56 | 1.12 | 1.12 | 0.00 | 0.00 | 33 | 33 | 0.00 | 0.0 | – |
| b2 | 2.010 | 0.000 | 0.000 | 0.54 | 1.08 | 1.08 | 0.00 | 0.00 | 32 | 32 | 0.00 | 0.0 | – |
| b3 | 1.852 | 0.000 | 0.000 | 0.57 | 1.13 | 1.13 | 0.00 | 0.00 | 33 | 33 | 0.00 | 0.0 | – |
| b4 | 1.719 | 0.000 | 0.000 | 0.56 | 1.11 | 1.11 | 0.00 | 0.00 | 33 | 33 | 0.00 | 0.0 | – |
| b5 | 1.645 | 0.000 | 0.000 | 0.55 | 1.09 | 1.09 | 0.00 | 0.00 | 32 | 32 | 0.00 | 0.0 | – |
| b6 | 1.602 | 0.000 | 0.000 | 0.54 | 1.08 | 1.08 | 0.00 | 0.00 | 32 | 32 | 0.00 | 0.0 | – |
| b7 | 1.581 | 0.000 | 0.000 | 0.54 | 1.08 | 1.08 | 0.00 | 0.00 | 32 | 32 | 0.00 | 0.0 | – |
| b8 | 1.562 | 0.000 | 0.000 | 0.54 | 1.07 | 1.07 | 0.00 | 0.00 | 31 | 31 | 0.00 | 0.0 | – |
| b9 | 1.552 | 0.000 | 0.000 | 0.53 | 1.06 | 1.06 | 0.00 | 0.00 | 31 | 31 | 0.00 | 0.0 | – |
| b10 | 1.807 | 0.000 | 0.000 | 0.53 | 1.06 | 1.06 | 0.00 | 0.00 | 31 | 31 | 0.00 | 0.0 | – |
| r1 | 1.818 | 0.000 | 0.000 | 0.53 | 1.06 | 1.06 | 0.00 | 0.00 | 31 | 31 | 0.00 | 0.0 | – |
| r2 | 1.838 | 0.000 | 0.000 | 0.52 | 1.05 | 1.05 | 0.00 | 0.00 | 31 | 31 | 0.00 | 0.0 | – |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9205 con ef 20 (−0.0296) y 0.9767 con ef 160 (−0.0139).

**búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques)** (`own:p95:wide`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 7.235 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.46 | −8.4 % | 94.67 | −23.7 % | 0.9461 | +0.0108 | 0.9877 | +0.0032 | +43.0 % | 43.4 % | 0.052 | 4.669 | 2.19 | 0 | 0 | 7 277 | 0.189 | 20 052 | 28 760 | 688 | 0 | 9.81 | 10.76 | 9.22 | 6.46 | 1 510 | 13.53 |
| b2 | llegada | hoy recortado | 21.66 | −3.8 % | 96.98 | +0.8 % | 0.9442 | +0.0035 | 0.9873 | +0.0008 | +43.7 % | 37.2 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.71 | −3.6 % | 93.15 | −3.2 % | 0.9436 | +0.0029 | 0.9884 | +0.0019 | +36.1 % | 50.0 % | 0.058 | 3.208 | 2.19 | 0 | 0 | 7 324 | 0.193 | 19 620 | 29 216 | 664 | 0 | 9.77 | 10.83 | 9.14 | 6.09 | 1 553 | 13.62 |
| b3 | llegada | hoy recortado | 22.08 | −0.1 % | 100.88 | −0.9 % | 0.9421 | +0.0006 | 0.9874 | +0.0004 | +36.7 % | 43.4 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.03 | −4.8 % | 88.49 | −13.1 % | 0.9443 | +0.0028 | 0.9886 | +0.0016 | +29.8 % | 55.4 % | 0.063 | 3.458 | 2.17 | 0 | 0 | 7 490 | 0.204 | 19 008 | 29 839 | 653 | 0 | 9.65 | 10.80 | 8.99 | 6.23 | 1 587 | 13.74 |
| b4 | llegada | hoy recortado | 20.89 | −2.1 % | 81.09 | −12.9 % | 0.9457 | +0.0008 | 0.9889 | +0.0007 | +30.5 % | 48.6 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 93.43 | +0.3 % | 0.9447 | −0.0002 | 0.9874 | −0.0008 | +24.2 % | 59.9 % | 0.060 | 3.580 | 2.17 | 0 | 0 | 7 522 | 0.213 | 19 214 | 29 607 | 679 | 0 | 9.56 | 10.72 | 8.90 | 5.77 | 1 658 | 13.73 |
| b5 | llegada | hoy recortado | 21.16 | +5.9 % | 88.70 | +2.9 % | 0.9443 | −0.0022 | 0.9876 | −0.0011 | +24.8 % | 53.1 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 21.10 | +5.6 % | 93.50 | +8.4 % | 0.9447 | −0.0018 | 0.9872 | −0.0015 | +19.2 % | 63.8 % | 0.063 | 3.779 | 2.15 | 0 | 0 | 7 565 | 0.221 | 19 751 | 29 121 | 628 | 0 | 9.52 | 10.66 | 8.81 | 6.67 | 1 659 | 13.63 |
| b6 | llegada | hoy recortado | 20.96 | +5.4 % | 99.22 | +25.1 % | 0.9438 | −0.0021 | 0.9865 | −0.0029 | +19.7 % | 57.0 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.88 | +5.0 % | 96.47 | +21.6 % | 0.9439 | −0.0020 | 0.9872 | −0.0022 | +14.7 % | 67.1 % | 0.067 | 3.996 | 2.12 | 0 | 0 | 7 544 | 0.224 | 19 287 | 29 542 | 671 | 0 | 9.42 | 10.57 | 8.75 | 6.06 | 1 769 | 13.70 |
| b7 | llegada | hoy recortado | 21.26 | +8.1 % | 94.04 | +28.3 % | 0.9422 | −0.0036 | 0.9872 | −0.0027 | +15.2 % | 60.4 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 21.16 | +7.7 % | 91.92 | +25.4 % | 0.9419 | −0.0039 | 0.9874 | −0.0025 | +10.6 % | 70.0 % | 0.064 | 4.206 | 2.13 | 0 | 0 | 7 562 | 0.237 | 19 183 | 29 670 | 647 | 0 | 9.36 | 10.63 | 8.59 | 6.62 | 1 766 | 13.64 |
| b8 | llegada | hoy recortado | 21.16 | +8.8 % | 95.20 | +27.4 % | 0.9424 | −0.0062 | 0.9861 | −0.0036 | +11.1 % | 63.4 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 21.14 | +8.7 % | 88.02 | +17.8 % | 0.9416 | −0.0070 | 0.9868 | −0.0029 | +6.8 % | 72.6 % | 0.065 | 4.383 | 2.11 | 0 | 0 | 7 616 | 0.243 | 18 636 | 30 201 | 663 | 0 | 9.29 | 10.52 | 8.62 | 5.68 | 1 876 | 13.75 |
| b9 | llegada | hoy recortado | 21.54 | +13.6 % | 89.89 | +22.6 % | 0.9410 | −0.0081 | 0.9864 | −0.0033 | +7.3 % | 66.1 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 21.85 | +15.3 % | 90.28 | +23.1 % | 0.9414 | −0.0077 | 0.9865 | −0.0032 | +3.4 % | 74.8 % | 0.066 | 4.573 | 2.11 | 0 | 0 | 7 731 | 0.256 | 19 033 | 29 800 | 667 | 0 | 9.24 | 10.54 | 8.50 | 5.46 | 1 983 | 13.78 |
| b10 | llegada | hoy | 21.73 | +17.3 % | 90.70 | +30.3 % | 0.9396 | −0.0107 | 0.9858 | −0.0043 | +3.9 % | 68.5 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.91 | +13.0 % | 81.33 | +16.8 % | 0.9429 | −0.0074 | 0.9873 | −0.0028 | +0.3 % | 76.8 % | 0.068 | 13.619 | 1.87 | 0 | 0 | 6 841 | 0.236 | 29 486 | 19 255 | 759 | 0 | 9.31 | 10.08 | 8.25 | 6.41 | 2 006 | 11.42 |
| r1 | llegada | hoy | 21.26 | +14.8 % | 86.69 | +24.5 % | 0.9409 | −0.0094 | 0.9865 | −0.0036 | −1.1 % | 72.4 % | 0.071 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.90 | +12.9 % | 78.38 | +12.6 % | 0.9425 | −0.0078 | 0.9879 | −0.0022 | +1.9 % | 81.9 % | 0.071 | 19.517 | 1.71 | 0 | 0 | 6 170 | 0.208 | 33 205 | 15 603 | 692 | 0 | 10.59 | 11.01 | 9.86 | 6.97 | 1 922 | 11.07 |
| r2 | llegada | hoy | 20.77 | +12.2 % | 78.86 | +13.3 % | 0.9412 | −0.0091 | 0.9876 | −0.0025 | +0.6 % | 76.9 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 20.93 | +13.1 % | 78.26 | +12.4 % | 0.9410 | −0.0093 | 0.9882 | −0.0019 | +3.1 % | 86.0 % | 0.069 | 6.865 | 2.00 | 0 | 0 | 7 050 | 0.259 | 21 650 | 27 199 | 651 | 0 | 9.97 | 10.51 | 9.61 | 6.58 | 1 968 | 13.60 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 685 676 | – | 2 650 161 | 2 035 515 | 0 | 4 209 | 2 769 | 29 182 |
| b2 | 5 172 732 | – | 2 588 289 | 2 584 443 | 0 | 944 | 673 | 30 700 |
| b3 | 5 650 902 | – | 2 522 772 | 3 128 130 | 0 | 361 | 262 | 32 283 |
| b4 | 6 124 463 | – | 2 456 467 | 3 667 996 | 0 | 205 | 147 | 33 940 |
| b5 | 6 595 944 | – | 2 389 435 | 4 206 509 | 0 | 118 | 86 | 35 598 |
| b6 | 7 062 282 | – | 2 323 002 | 4 739 280 | 0 | 75 | 54 | 37 367 |
| b7 | 7 525 422 | – | 2 256 851 | 5 268 571 | 0 | 57 | 40 | 39 133 |
| b8 | 7 985 514 | – | 2 191 309 | 5 794 205 | 0 | 50 | 35 | 41 009 |
| b9 | 8 443 054 | – | 2 127 230 | 6 315 824 | 0 | 40 | 29 | 42 992 |
| b10 | 8 903 872 | +0.3 % | 2 062 606 | 6 841 266 | 0 | 32 | 25 | 44 997 |
| r1 | 9 046 932 | +1.9 % | 1 641 159 | 7 405 773 | 0 | 15 596 | 12 490 | 43 160 |
| r2 | 9 148 559 | +3.1 % | 1 283 349 | 7 865 210 | 0 | 18 854 | 14 672 | 41 474 |

- **Al acabar (r2):** 7.235 ms de CPU y 2.08 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 148 559 aristas, el 86.0 % por bloques; 18 854 huecos; 41 474 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 5.756 | 0.000 | 0.209 | 2.19 | 4.37 | 4.37 | 0.00 | 0.00 | 128 | 128 | 0.00 | 0.0 | 97.2 % |
| b2 | 5.028 | 0.000 | 0.208 | 2.19 | 4.37 | 4.37 | 0.00 | 0.00 | 128 | 128 | 0.00 | 0.0 | 97.2 % |
| b3 | 4.872 | 0.000 | 0.208 | 2.18 | 4.36 | 4.36 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b4 | 4.825 | 0.000 | 0.207 | 2.18 | 4.36 | 4.36 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b5 | 4.839 | 0.000 | 0.207 | 2.17 | 4.35 | 4.35 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b6 | 4.886 | 0.000 | 0.207 | 2.17 | 4.33 | 4.33 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b7 | 4.951 | 0.000 | 0.207 | 2.16 | 4.32 | 4.32 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b8 | 5.022 | 0.000 | 0.207 | 2.15 | 4.31 | 4.31 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b9 | 5.100 | 0.000 | 0.207 | 2.15 | 4.30 | 4.30 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b10 | 6.066 | 0.000 | 0.207 | 2.12 | 4.24 | 4.24 | 0.00 | 0.00 | 124 | 124 | 0.00 | 0.0 | 97.2 % |
| r1 | 7.389 | 0.000 | 0.207 | 2.09 | 4.17 | 4.17 | 0.00 | 0.00 | 122 | 122 | 0.00 | 0.0 | 97.2 % |
| r2 | 7.441 | 0.000 | 0.207 | 2.08 | 4.16 | 4.16 | 0.00 | 0.00 | 121 | 121 | 0.00 | 0.0 | 97.2 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9447 con ef 20 (−0.0054) y 0.9880 con ef 160 (−0.0025).

**búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques)** (`own:80:wide`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 8.571 ms de CPU por vector llegado y el 86.3 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.38 | −8.7 % | 91.89 | −26.0 % | 0.9456 | +0.0103 | 0.9886 | +0.0041 | +43.2 % | 44.0 % | 0.052 | 7.590 | 2.17 | 0 | 0 | 3 061 | 0.141 | 41 236 | 7 971 | 293 | 0 | 9.90 | 10.03 | 9.39 | 5.67 | 1 469 | 8.91 |
| b2 | llegada | hoy recortado | 21.70 | −3.6 % | 95.10 | −1.1 % | 0.9435 | +0.0028 | 0.9881 | +0.0016 | +43.9 % | 37.7 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.17 | −6.0 % | 85.08 | −11.6 % | 0.9457 | +0.0050 | 0.9891 | +0.0026 | +36.3 % | 50.5 % | 0.058 | 4.587 | 2.24 | 0 | 0 | 3 171 | 0.147 | 40 029 | 9 218 | 253 | 0 | 9.86 | 10.02 | 9.29 | 6.34 | 1 530 | 9.26 |
| b3 | llegada | hoy recortado | 21.52 | −2.6 % | 95.32 | −6.3 % | 0.9428 | +0.0013 | 0.9875 | +0.0005 | +36.9 % | 43.9 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.07 | −4.7 % | 82.44 | −19.0 % | 0.9447 | +0.0032 | 0.9892 | +0.0022 | +30.1 % | 55.9 % | 0.063 | 5.129 | 2.15 | 0 | 0 | 3 178 | 0.154 | 40 844 | 8 391 | 265 | 0 | 9.74 | 9.88 | 9.23 | 5.42 | 1 566 | 9.03 |
| b4 | llegada | hoy recortado | 20.95 | −1.8 % | 73.92 | −20.6 % | 0.9455 | +0.0006 | 0.9901 | +0.0019 | +30.7 % | 49.1 % | 0.061 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.82 | −2.4 % | 85.06 | −8.7 % | 0.9444 | −0.0005 | 0.9888 | +0.0006 | +24.6 % | 60.5 % | 0.061 | 5.204 | 2.14 | 0 | 0 | 3 239 | 0.156 | 39 620 | 9 641 | 239 | 0 | 9.67 | 9.88 | 8.91 | 5.39 | 1 641 | 9.36 |
| b5 | llegada | hoy recortado | 21.20 | +6.1 % | 83.48 | −3.2 % | 0.9444 | −0.0021 | 0.9889 | +0.0002 | +25.1 % | 53.6 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.63 | +3.2 % | 86.92 | +0.8 % | 0.9443 | −0.0022 | 0.9887 | +0.0000 | +19.6 % | 64.3 % | 0.062 | 5.646 | 2.16 | 0 | 0 | 3 285 | 0.168 | 40 306 | 8 940 | 254 | 0 | 9.63 | 9.81 | 8.93 | 5.70 | 1 631 | 9.30 |
| b6 | llegada | hoy recortado | 21.06 | +5.9 % | 83.33 | +5.1 % | 0.9425 | −0.0034 | 0.9878 | −0.0016 | +20.1 % | 57.6 % | 0.063 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.40 | +2.6 % | 79.83 | +0.7 % | 0.9443 | −0.0016 | 0.9887 | −0.0007 | +15.1 % | 67.7 % | 0.063 | 5.948 | 2.15 | 0 | 0 | 3 306 | 0.175 | 39 903 | 9 347 | 250 | 0 | 9.52 | 9.70 | 8.86 | 5.04 | 1 748 | 9.25 |
| b7 | llegada | hoy recortado | 20.78 | +5.7 % | 81.53 | +11.2 % | 0.9414 | −0.0044 | 0.9889 | −0.0010 | +15.6 % | 61.0 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.80 | +5.8 % | 79.81 | +8.9 % | 0.9431 | −0.0027 | 0.9889 | −0.0010 | +11.1 % | 70.6 % | 0.064 | 6.218 | 2.12 | 0 | 0 | 3 307 | 0.182 | 39 175 | 10 036 | 289 | 0 | 9.46 | 9.70 | 8.65 | 4.85 | 1 741 | 9.31 |
| b8 | llegada | hoy recortado | 21.19 | +9.0 % | 83.53 | +11.8 % | 0.9424 | −0.0062 | 0.9877 | −0.0020 | +11.5 % | 64.0 % | 0.065 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.74 | +6.7 % | 81.72 | +9.4 % | 0.9429 | −0.0057 | 0.9885 | −0.0012 | +7.4 % | 73.1 % | 0.065 | 6.516 | 2.10 | 0 | 0 | 3 243 | 0.201 | 40 185 | 9 030 | 285 | 0 | 9.42 | 9.58 | 8.83 | 5.15 | 1 819 | 9.27 |
| b9 | llegada | hoy recortado | 20.67 | +9.0 % | 84.72 | +15.5 % | 0.9422 | −0.0069 | 0.9872 | −0.0025 | +7.8 % | 66.7 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 21.12 | +11.4 % | 84.01 | +14.6 % | 0.9424 | −0.0067 | 0.9870 | −0.0027 | +4.0 % | 75.4 % | 0.068 | 6.858 | 2.15 | 0 | 0 | 3 462 | 0.214 | 39 726 | 9 473 | 301 | 0 | 9.35 | 9.56 | 8.60 | 4.67 | 1 937 | 9.39 |
| b10 | llegada | hoy | 21.00 | +13.4 % | 86.36 | +24.1 % | 0.9427 | −0.0076 | 0.9874 | −0.0027 | +4.4 % | 69.0 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.43 | +10.4 % | 77.11 | +10.8 % | 0.9436 | −0.0067 | 0.9881 | −0.0020 | +0.9 % | 77.4 % | 0.067 | 13.822 | 1.75 | 0 | 0 | 2 841 | 0.181 | 43 862 | 5 369 | 269 | 0 | 9.35 | 9.50 | 8.31 | 5.95 | 1 993 | 8.10 |
| r1 | llegada | hoy | 20.92 | +13.0 % | 80.16 | +15.2 % | 0.9417 | −0.0086 | 0.9876 | −0.0025 | −0.6 % | 72.8 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.39 | +10.1 % | 76.43 | +9.8 % | 0.9436 | −0.0067 | 0.9883 | −0.0018 | +2.5 % | 82.3 % | 0.068 | 17.159 | 1.57 | 0 | 0 | 2 481 | 0.170 | 43 739 | 5 516 | 245 | 0 | 10.61 | 10.59 | 11.01 | 6.15 | 1 874 | 8.71 |
| r2 | llegada | hoy | 20.85 | +12.6 % | 78.50 | +12.8 % | 0.9431 | −0.0072 | 0.9877 | −0.0024 | +1.1 % | 77.3 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 20.44 | +10.4 % | 75.47 | +8.4 % | 0.9429 | −0.0074 | 0.9888 | −0.0013 | +3.7 % | 86.3 % | 0.069 | 7.778 | 2.09 | 0 | 0 | 3 378 | 0.224 | 39 001 | 10 241 | 258 | 0 | 10.04 | 10.23 | 9.47 | 4.72 | 1 949 | 9.53 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 690 872 | – | 2 628 964 | 2 061 908 | 0 | 3 676 | 2 602 | 29 122 |
| b2 | 5 181 920 | – | 2 565 433 | 2 616 487 | 0 | 851 | 640 | 30 637 |
| b3 | 5 664 822 | – | 2 497 735 | 3 167 087 | 0 | 304 | 236 | 32 197 |
| b4 | 6 143 556 | – | 2 429 314 | 3 714 242 | 0 | 144 | 116 | 33 837 |
| b5 | 6 620 417 | – | 2 360 350 | 4 260 067 | 0 | 82 | 63 | 35 467 |
| b6 | 7 091 658 | – | 2 291 884 | 4 799 774 | 0 | 60 | 47 | 37 215 |
| b7 | 7 559 976 | – | 2 224 572 | 5 335 404 | 0 | 49 | 38 | 38 956 |
| b8 | 8 026 096 | – | 2 157 197 | 5 868 899 | 0 | 37 | 29 | 40 775 |
| b9 | 8 488 705 | – | 2 090 502 | 6 398 203 | 0 | 30 | 24 | 42 712 |
| b10 | 8 951 728 | +0.9 % | 2 025 369 | 6 926 359 | 0 | 22 | 16 | 44 705 |
| r1 | 9 096 034 | +2.5 % | 1 613 629 | 7 482 405 | 0 | 15 446 | 12 582 | 42 732 |
| r2 | 9 198 760 | +3.7 % | 1 263 076 | 7 935 684 | 0 | 21 310 | 16 927 | 41 097 |

- **Al acabar (r2):** 8.571 ms de CPU y 2.06 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 198 760 aristas, el 86.3 % por bloques; 21 310 huecos; 41 097 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 8.630 | 0.000 | 0.209 | 2.17 | 4.34 | 4.34 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b2 | 7.130 | 0.000 | 0.208 | 2.20 | 4.40 | 4.40 | 0.00 | 0.00 | 129 | 129 | 0.00 | 0.0 | 97.2 % |
| b3 | 6.814 | 0.000 | 0.208 | 2.18 | 4.37 | 4.37 | 0.00 | 0.00 | 128 | 128 | 0.00 | 0.0 | 97.2 % |
| b4 | 6.675 | 0.000 | 0.208 | 2.17 | 4.35 | 4.35 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b5 | 6.683 | 0.000 | 0.208 | 2.17 | 4.34 | 4.34 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b6 | 6.740 | 0.000 | 0.209 | 2.17 | 4.33 | 4.33 | 0.00 | 0.00 | 127 | 127 | 0.00 | 0.0 | 97.2 % |
| b7 | 6.820 | 0.000 | 0.209 | 2.16 | 4.32 | 4.32 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b8 | 6.919 | 0.000 | 0.209 | 2.15 | 4.31 | 4.31 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b9 | 7.036 | 0.000 | 0.208 | 2.15 | 4.31 | 4.31 | 0.00 | 0.00 | 126 | 126 | 0.00 | 0.0 | 97.2 % |
| b10 | 7.822 | 0.000 | 0.208 | 2.11 | 4.22 | 4.22 | 0.00 | 0.00 | 123 | 123 | 0.00 | 0.0 | 97.2 % |
| r1 | 8.768 | 0.000 | 0.208 | 2.06 | 4.13 | 4.13 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| r2 | 8.778 | 0.000 | 0.208 | 2.06 | 4.13 | 4.13 | 0.00 | 0.00 | 121 | 121 | 0.00 | 0.0 | 97.2 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9471 con ef 20 (−0.0030) y 0.9893 con ef 160 (−0.0013).

**búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques)** (`own:160:wide`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 9.527 ms de CPU por vector llegado y el 86.3 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | búsquedas propias | su CPU, ms por vector | sanados: cubiertos | agotados | sin cubrir | por la regla vieja | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | sanados sin aristas | bloques cruzados por sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.46 | −8.3 % | 91.39 | −26.4 % | 0.9435 | +0.0082 | 0.9890 | +0.0045 | +43.2 % | 44.1 % | 0.052 | 10.162 | 2.06 | 0 | 0 | 1 683 | 0.122 | 46 503 | 2 870 | 127 | 0 | 9.91 | 9.95 | 9.60 | 5.01 | 1 499 | 6.62 |
| b2 | llegada | hoy recortado | 21.83 | −3.1 % | 91.41 | −5.0 % | 0.9433 | +0.0026 | 0.9886 | +0.0021 | +43.9 % | 37.8 % | 0.058 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.20 | −5.8 % | 82.53 | −14.2 % | 0.9457 | +0.0050 | 0.9894 | +0.0029 | +36.3 % | 50.6 % | 0.058 | 5.487 | 2.07 | 0 | 0 | 1 723 | 0.122 | 46 243 | 3 167 | 90 | 0 | 9.88 | 9.90 | 9.66 | 5.63 | 1 538 | 6.80 |
| b3 | llegada | hoy recortado | 21.51 | −2.7 % | 95.20 | −6.5 % | 0.9435 | +0.0020 | 0.9880 | +0.0010 | +36.9 % | 44.0 % | 0.060 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.45 | −7.5 % | 86.81 | −14.7 % | 0.9469 | +0.0054 | 0.9889 | +0.0019 | +30.1 % | 56.0 % | 0.060 | 6.313 | 2.03 | 0 | 0 | 1 804 | 0.130 | 46 625 | 2 713 | 162 | 0 | 9.75 | 9.80 | 9.27 | 5.36 | 1 578 | 6.44 |
| b4 | llegada | hoy recortado | 20.31 | −4.8 % | 82.62 | −11.3 % | 0.9470 | +0.0021 | 0.9892 | +0.0010 | +30.8 % | 49.2 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.25 | −5.1 % | 81.87 | −12.1 % | 0.9454 | +0.0005 | 0.9891 | +0.0009 | +24.7 % | 60.6 % | 0.064 | 6.329 | 2.03 | 0 | 0 | 1 834 | 0.141 | 46 031 | 3 345 | 124 | 0 | 9.68 | 9.71 | 9.51 | 5.67 | 1 638 | 6.97 |
| b5 | llegada | hoy recortado | 21.14 | +5.8 % | 81.61 | −5.3 % | 0.9435 | −0.0030 | 0.9893 | +0.0006 | +25.1 % | 53.7 % | 0.062 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 19.95 | −0.2 % | 78.75 | −8.7 % | 0.9453 | −0.0012 | 0.9893 | +0.0006 | +19.7 % | 64.4 % | 0.062 | 6.781 | 2.05 | 0 | 0 | 1 915 | 0.153 | 45 942 | 3 421 | 137 | 0 | 9.64 | 9.69 | 9.21 | 5.50 | 1 604 | 7.01 |
| b6 | llegada | hoy recortado | 20.84 | +4.8 % | 81.64 | +2.9 % | 0.9435 | −0.0024 | 0.9887 | −0.0007 | +20.2 % | 57.7 % | 0.067 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.30 | +2.1 % | 79.36 | +0.1 % | 0.9451 | −0.0008 | 0.9892 | −0.0002 | +15.2 % | 67.8 % | 0.067 | 7.235 | 2.05 | 0 | 0 | 1 877 | 0.156 | 46 140 | 3 226 | 134 | 0 | 9.53 | 9.57 | 9.14 | 4.56 | 1 772 | 6.79 |
| b7 | llegada | hoy recortado | 20.62 | +4.9 % | 83.15 | +13.4 % | 0.9427 | −0.0031 | 0.9891 | −0.0008 | +15.7 % | 61.1 % | 0.064 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.20 | +2.7 % | 79.64 | +8.7 % | 0.9445 | −0.0013 | 0.9893 | −0.0006 | +11.1 % | 70.7 % | 0.064 | 7.249 | 2.04 | 0 | 0 | 1 890 | 0.162 | 45 790 | 3 559 | 151 | 0 | 9.47 | 9.52 | 8.98 | 5.86 | 1 767 | 6.89 |
| b8 | llegada | hoy recortado | 20.07 | +3.2 % | 82.83 | +10.9 % | 0.9439 | −0.0047 | 0.9885 | −0.0012 | +11.6 % | 64.1 % | 0.066 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.14 | +3.6 % | 75.69 | +1.3 % | 0.9440 | −0.0046 | 0.9894 | −0.0003 | +7.4 % | 73.2 % | 0.066 | 7.984 | 2.03 | 0 | 0 | 1 912 | 0.173 | 46 140 | 3 218 | 142 | 0 | 9.43 | 9.47 | 9.09 | 4.14 | 1 834 | 7.01 |
| b9 | llegada | hoy recortado | 20.04 | +5.7 % | 77.45 | +5.6 % | 0.9435 | −0.0056 | 0.9891 | −0.0006 | +7.9 % | 66.7 % | 0.070 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.49 | +8.1 % | 75.07 | +2.4 % | 0.9449 | −0.0042 | 0.9894 | −0.0003 | +4.0 % | 75.5 % | 0.070 | 8.656 | 1.91 | 0 | 0 | 1 770 | 0.174 | 45 966 | 3 491 | 43 | 0 | 9.36 | 9.37 | 9.25 | 6.26 | 1 964 | 7.13 |
| b10 | llegada | hoy | 19.95 | +7.8 % | 76.05 | +9.3 % | 0.9449 | −0.0054 | 0.9887 | −0.0014 | +4.5 % | 69.1 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.85 | +7.2 % | 71.33 | +2.5 % | 0.9449 | −0.0054 | 0.9895 | −0.0006 | +0.9 % | 77.5 % | 0.068 | 12.759 | 1.61 | 0 | 0 | 1 552 | 0.162 | 47 439 | 1 919 | 142 | 0 | 9.36 | 9.40 | 8.82 | 4.30 | 1 981 | 6.47 |
| r1 | llegada | hoy | 20.46 | +10.5 % | 74.72 | +7.4 % | 0.9445 | −0.0058 | 0.9888 | −0.0013 | −0.6 % | 72.9 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 19.93 | +7.7 % | 71.12 | +2.2 % | 0.9463 | −0.0040 | 0.9895 | −0.0006 | +2.5 % | 82.3 % | 0.068 | 15.443 | 1.50 | 0 | 0 | 1 408 | 0.153 | 46 955 | 2 509 | 36 | 0 | 10.60 | 10.56 | 11.44 | 4.67 | 1 899 | 7.00 |
| r2 | llegada | hoy | 20.44 | +10.4 % | 75.45 | +8.4 % | 0.9435 | −0.0068 | 0.9883 | −0.0018 | +1.1 % | 77.3 % | 0.068 | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.90 | +7.5 % | 71.38 | +2.5 % | 0.9467 | −0.0036 | 0.9896 | −0.0005 | +3.7 % | 86.3 % | 0.068 | 9.810 | 2.01 | 0 | 0 | 1 977 | 0.191 | 45 384 | 3 977 | 139 | 0 | 10.05 | 10.06 | 10.05 | 4.16 | 1 974 | 7.22 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 691 065 | – | 2 622 496 | 2 068 569 | 0 | 4 029 | 2 892 | 29 158 |
| b2 | 5 182 948 | – | 2 559 558 | 2 623 390 | 0 | 965 | 743 | 30 673 |
| b3 | 5 666 417 | – | 2 492 594 | 3 173 823 | 0 | 360 | 291 | 32 248 |
| b4 | 6 145 871 | – | 2 423 601 | 3 722 270 | 0 | 157 | 135 | 33 884 |
| b5 | 6 623 158 | – | 2 354 583 | 4 268 575 | 0 | 85 | 77 | 35 487 |
| b6 | 7 094 923 | – | 2 286 255 | 4 808 668 | 0 | 49 | 44 | 37 259 |
| b7 | 7 563 868 | – | 2 218 961 | 5 344 907 | 0 | 34 | 32 | 39 026 |
| b8 | 8 030 448 | – | 2 151 220 | 5 879 228 | 0 | 22 | 21 | 40 860 |
| b9 | 8 493 740 | – | 2 084 627 | 6 409 113 | 0 | 14 | 13 | 42 824 |
| b10 | 8 957 014 | +0.9 % | 2 019 218 | 6 937 796 | 0 | 9 | 9 | 44 805 |
| r1 | 9 098 409 | +2.5 % | 1 608 448 | 7 489 961 | 0 | 17 797 | 14 546 | 42 848 |
| r2 | 9 198 935 | +3.7 % | 1 259 234 | 7 939 701 | 0 | 25 962 | 20 554 | 41 238 |

- **Al acabar (r2):** 9.527 ms de CPU y 1.95 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 198 935 aristas, el 86.3 % por bloques; 25 962 huecos; 41 238 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 11.178 | 0.000 | 0.205 | 2.06 | 4.12 | 4.12 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| b2 | 8.843 | 0.000 | 0.206 | 2.06 | 4.13 | 4.13 | 0.00 | 0.00 | 121 | 121 | 0.00 | 0.0 | 97.2 % |
| b3 | 8.343 | 0.000 | 0.207 | 2.05 | 4.10 | 4.10 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| b4 | 8.098 | 0.000 | 0.207 | 2.05 | 4.09 | 4.09 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| b5 | 8.045 | 0.000 | 0.207 | 2.05 | 4.09 | 4.09 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| b6 | 8.085 | 0.000 | 0.206 | 2.05 | 4.09 | 4.09 | 0.00 | 0.00 | 120 | 120 | 0.00 | 0.0 | 97.2 % |
| b7 | 8.117 | 0.000 | 0.207 | 2.04 | 4.09 | 4.09 | 0.00 | 0.00 | 119 | 119 | 0.00 | 0.0 | 97.2 % |
| b8 | 8.234 | 0.000 | 0.207 | 2.04 | 4.09 | 4.09 | 0.00 | 0.00 | 119 | 119 | 0.00 | 0.0 | 97.2 % |
| b9 | 8.400 | 0.000 | 0.207 | 2.03 | 4.06 | 4.06 | 0.00 | 0.00 | 118 | 118 | 0.00 | 0.0 | 97.2 % |
| b10 | 8.940 | 0.000 | 0.205 | 1.99 | 3.97 | 3.97 | 0.00 | 0.00 | 116 | 116 | 0.00 | 0.0 | 97.2 % |
| r1 | 9.626 | 0.000 | 0.205 | 1.94 | 3.88 | 3.88 | 0.00 | 0.00 | 113 | 113 | 0.00 | 0.0 | 97.2 % |
| r2 | 9.732 | 0.000 | 0.205 | 1.95 | 3.89 | 3.89 | 0.00 | 0.00 | 114 | 114 | 0.00 | 0.0 | 97.2 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 0; postings que agotaron los 320 vecinos que guarda la copia, 0 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9481 con ef 20 (−0.0020) y 0.9899 con ef 160 (−0.0007).

**umbral 0.25, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0.25:hoy:16:votes:complete=16/1`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r14 y antes de r15, con 3.638 ms de CPU por vector llegado y el 100.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.18 | −9.5 % | 92.51 | −25.5 % | 0.9436 | +0.0083 | 0.9880 | +0.0035 | +43.6 % | 42.1 % | 0.052 | 3.476 | 8.43 | 310 | 319 | 30.1 % | 0.019 | 0.58 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.74 | +0.6 % | 0.9413 | +0.0006 | 0.9879 | +0.0014 | +44.3 % | 36.1 % | 0.060 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.64 | −3.9 % | 81.49 | −15.3 % | 0.9444 | +0.0037 | 0.9896 | +0.0031 | +36.9 % | 49.0 % | 0.060 | 2.484 | 6.11 | 306 | 319 | 40.3 % | 0.028 | 0.82 |
| b3 | llegada | hoy recortado | 21.41 | −3.1 % | 92.52 | −9.1 % | 0.9427 | +0.0012 | 0.9876 | +0.0006 | +37.4 % | 42.6 % | 0.059 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.88 | −5.5 % | 80.16 | −21.2 % | 0.9439 | +0.0024 | 0.9893 | +0.0023 | +30.8 % | 54.8 % | 0.059 | 2.313 | 5.51 | 303 | 318 | 43.1 % | 0.030 | 0.89 |
| b4 | llegada | hoy recortado | 20.73 | −2.8 % | 76.07 | −18.3 % | 0.9459 | +0.0010 | 0.9899 | +0.0017 | +31.3 % | 48.2 % | 0.060 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.20 | −5.3 % | 77.56 | −16.7 % | 0.9473 | +0.0024 | 0.9896 | +0.0014 | +25.4 % | 59.7 % | 0.060 | 2.286 | 5.27 | 301 | 318 | 44.0 % | 0.032 | 0.93 |
| b5 | llegada | hoy recortado | 20.52 | +2.7 % | 74.66 | −13.4 % | 0.9462 | −0.0003 | 0.9902 | +0.0015 | +25.8 % | 53.0 % | 0.062 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.04 | +0.3 % | 74.85 | −13.2 % | 0.9472 | +0.0007 | 0.9900 | +0.0013 | +20.4 % | 63.8 % | 0.062 | 2.323 | 5.18 | 300 | 318 | 44.0 % | 0.033 | 0.93 |
| b6 | llegada | hoy recortado | 19.99 | +0.5 % | 77.23 | −2.6 % | 0.9448 | −0.0011 | 0.9892 | −0.0002 | +20.9 % | 57.1 % | 0.065 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.89 | −0.0 % | 76.32 | −3.8 % | 0.9463 | +0.0004 | 0.9894 | +0.0000 | +16.0 % | 67.4 % | 0.065 | 2.320 | 5.08 | 301 | 318 | 45.2 % | 0.035 | 0.95 |
| b7 | llegada | hoy recortado | 20.29 | +3.2 % | 81.40 | +11.1 % | 0.9435 | −0.0023 | 0.9895 | −0.0004 | +16.4 % | 60.8 % | 0.067 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.29 | +3.2 % | 79.89 | +9.0 % | 0.9446 | −0.0012 | 0.9892 | −0.0007 | +12.0 % | 70.5 % | 0.067 | 2.410 | 5.04 | 300 | 318 | 45.7 % | 0.036 | 0.96 |
| b8 | llegada | hoy recortado | 20.18 | +3.8 % | 82.52 | +10.5 % | 0.9457 | −0.0029 | 0.9884 | −0.0013 | +12.4 % | 64.0 % | 0.067 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.29 | +4.3 % | 78.41 | +5.0 % | 0.9457 | −0.0029 | 0.9892 | −0.0005 | +8.3 % | 73.2 % | 0.067 | 2.467 | 5.01 | 299 | 318 | 45.1 % | 0.037 | 0.94 |
| b9 | llegada | hoy recortado | 20.10 | +6.0 % | 83.88 | +14.4 % | 0.9456 | −0.0035 | 0.9881 | −0.0016 | +8.7 % | 66.8 % | 0.067 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.18 | +6.4 % | 81.18 | +10.7 % | 0.9451 | −0.0040 | 0.9881 | −0.0016 | +4.9 % | 75.6 % | 0.067 | 2.536 | 4.98 | 300 | 318 | 45.4 % | 0.037 | 0.94 |
| b10 | llegada | hoy | 19.92 | +7.6 % | 80.05 | +15.0 % | 0.9445 | −0.0058 | 0.9879 | −0.0022 | +5.3 % | 69.3 % | 0.068 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.88 | +7.4 % | 78.52 | +12.8 % | 0.9463 | −0.0040 | 0.9888 | −0.0013 | +1.8 % | 77.7 % | 0.068 | 2.619 | 4.97 | 299 | 318 | 44.8 % | 0.037 | 0.94 |
| r1 | llegada | hoy | 19.96 | +7.8 % | 81.49 | +17.1 % | 0.9455 | −0.0048 | 0.9880 | −0.0021 | +0.5 % | 73.2 % | 0.071 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 19.44 | +5.0 % | 76.25 | +9.5 % | 0.9477 | −0.0026 | 0.9890 | −0.0011 | +3.7 % | 82.6 % | 0.071 | 3.154 | 5.79 | 303 | 318 | 41.4 % | 0.034 | 0.89 |
| r2 | llegada | hoy | 19.88 | +7.4 % | 81.99 | +17.8 % | 0.9461 | −0.0042 | 0.9882 | −0.0019 | +2.5 % | 77.6 % | 0.070 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.35 | +4.5 % | 75.31 | +8.2 % | 0.9471 | −0.0032 | 0.9893 | −0.0008 | +5.0 % | 86.5 % | 0.070 | 3.221 | 5.98 | 304 | 318 | 38.8 % | 0.032 | 0.77 |
| r3 | llegada | hoy | 20.40 | +10.2 % | 78.24 | +12.4 % | 0.9444 | −0.0059 | 0.9889 | −0.0012 | +3.8 % | 81.2 % | 0.068 | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 19.34 | +4.5 % | 76.05 | +9.3 % | 0.9468 | −0.0035 | 0.9889 | −0.0012 | +6.1 % | 89.9 % | 0.068 | 3.252 | 6.02 | 304 | 319 | 38.2 % | 0.030 | 0.76 |
| r4 | llegada | hoy | 19.97 | +7.9 % | 83.49 | +19.9 % | 0.9452 | −0.0051 | 0.9880 | −0.0021 | +4.7 % | 84.2 % | 0.069 | – | – | – | – | – | – | – |
| r4 | sanada | hoy | 19.44 | +5.0 % | 75.31 | +8.2 % | 0.9474 | −0.0029 | 0.9893 | −0.0008 | +7.0 % | 92.7 % | 0.069 | 3.235 | 6.02 | 304 | 318 | 38.3 % | 0.031 | 0.75 |
| r5 | llegada | hoy | 19.50 | +5.3 % | 75.41 | +8.3 % | 0.9464 | −0.0039 | 0.9893 | −0.0008 | +5.6 % | 86.7 % | 0.068 | – | – | – | – | – | – | – |
| r5 | sanada | hoy | 18.83 | +1.7 % | 76.10 | +9.3 % | 0.9483 | −0.0020 | 0.9893 | −0.0008 | +7.7 % | 95.0 % | 0.068 | 3.209 | 5.97 | 304 | 318 | 38.7 % | 0.032 | 0.77 |
| r6 | llegada | hoy | 19.40 | +4.8 % | 75.24 | +8.1 % | 0.9480 | −0.0023 | 0.9892 | −0.0009 | +6.2 % | 88.6 % | 0.068 | – | – | – | – | – | – | – |
| r6 | sanada | hoy | 18.86 | +1.9 % | 75.96 | +9.1 % | 0.9486 | −0.0017 | 0.9894 | −0.0007 | +8.3 % | 96.9 % | 0.068 | 3.263 | 6.01 | 305 | 318 | 38.6 % | 0.031 | 0.77 |
| r7 | llegada | hoy | 19.50 | +5.3 % | 75.65 | +8.7 % | 0.9471 | −0.0032 | 0.9888 | −0.0013 | +6.8 % | 90.1 % | 0.071 | – | – | – | – | – | – | – |
| r7 | sanada | hoy | 18.94 | +2.3 % | 70.64 | +1.5 % | 0.9488 | −0.0015 | 0.9900 | −0.0001 | +8.8 % | 98.3 % | 0.071 | 3.200 | 5.96 | 304 | 318 | 39.2 % | 0.032 | 0.79 |
| r8 | llegada | hoy | 18.90 | +2.1 % | 75.76 | +8.8 % | 0.9481 | −0.0022 | 0.9892 | −0.0009 | +7.2 % | 91.1 % | 0.068 | – | – | – | – | – | – | – |
| r8 | sanada | hoy | 18.90 | +2.1 % | 70.49 | +1.3 % | 0.9474 | −0.0029 | 0.9901 | +0.0000 | +9.2 % | 99.2 % | 0.068 | 3.189 | 5.95 | 304 | 318 | 38.9 % | 0.032 | 0.78 |
| r9 | llegada | hoy | 20.01 | +8.1 % | 76.91 | +10.5 % | 0.9463 | −0.0040 | 0.9890 | −0.0011 | +7.6 % | 91.8 % | 0.068 | – | – | – | – | – | – | – |
| r9 | sanada | hoy | 19.57 | +5.7 % | 70.21 | +0.9 % | 0.9475 | −0.0028 | 0.9904 | +0.0003 | +9.6 % | 99.8 % | 0.068 | 3.195 | 5.94 | 303 | 318 | 39.4 % | 0.032 | 0.78 |
| r10 | llegada | hoy | 20.52 | +10.9 % | 70.30 | +1.0 % | 0.9443 | −0.0060 | 0.9900 | −0.0001 | +7.9 % | 92.0 % | 0.070 | – | – | – | – | – | – | – |
| r10 | sanada | hoy | 18.96 | +2.4 % | 67.15 | −3.5 % | 0.9475 | −0.0028 | 0.9907 | +0.0006 | +9.9 % | 100.0 % | 0.070 | 3.182 | 5.93 | 303 | 318 | 38.6 % | 0.031 | 0.78 |
| r11 | llegada | hoy | 19.45 | +5.1 % | 75.34 | +8.2 % | 0.9466 | −0.0037 | 0.9895 | −0.0006 | +7.7 % | 92.0 % | 0.071 | – | – | – | – | – | – | – |
| r11 | sanada | hoy | 18.93 | +2.3 % | 70.83 | +1.8 % | 0.9473 | −0.0030 | 0.9900 | −0.0001 | +9.6 % | 100.0 % | 0.071 | 3.170 | 5.89 | 303 | 318 | 39.2 % | 0.032 | 0.79 |
| r12 | llegada | hoy | 19.92 | +7.6 % | 72.88 | +4.7 % | 0.9454 | −0.0049 | 0.9894 | −0.0007 | +7.5 % | 92.0 % | 0.068 | – | – | – | – | – | – | – |
| r12 | sanada | hoy | 19.54 | +5.5 % | 71.74 | +3.1 % | 0.9478 | −0.0025 | 0.9899 | −0.0002 | +9.4 % | 100.0 % | 0.068 | 3.175 | 5.89 | 303 | 318 | 39.1 % | 0.032 | 0.81 |
| r13 | llegada | hoy | 20.41 | +10.2 % | 76.23 | +9.5 % | 0.9444 | −0.0059 | 0.9889 | −0.0012 | +7.3 % | 91.9 % | 0.068 | – | – | – | – | – | – | – |
| r13 | sanada | hoy | 19.55 | +5.6 % | 70.28 | +1.0 % | 0.9466 | −0.0037 | 0.9904 | +0.0003 | +9.2 % | 100.0 % | 0.068 | 3.170 | 5.88 | 304 | 318 | 39.5 % | 0.032 | 0.80 |
| r14 | llegada | hoy | 19.79 | +6.9 % | 76.18 | +9.4 % | 0.9445 | −0.0058 | 0.9891 | −0.0010 | +7.2 % | 91.9 % | 0.069 | – | – | – | – | – | – | – |
| r14 | sanada | hoy | 19.46 | +5.1 % | 69.06 | −0.8 % | 0.9477 | −0.0026 | 0.9903 | +0.0002 | +9.0 % | 100.0 % | 0.069 | 3.137 | 5.83 | 302 | 318 | 39.5 % | 0.032 | 0.81 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 705 506 | – | 2 725 517 | 1 979 989 | 0 | 50 | 26 | 29 021 |
| b2 | 5 202 687 | – | 2 652 730 | 2 549 957 | 0 | 14 | 9 | 30 479 |
| b3 | 5 693 621 | – | 2 574 073 | 3 119 548 | 0 | 12 | 8 | 31 997 |
| b4 | 6 179 981 | – | 2 492 754 | 3 687 227 | 0 | 12 | 8 | 33 558 |
| b5 | 6 664 961 | – | 2 410 894 | 4 254 067 | 0 | 11 | 7 | 35 112 |
| b6 | 7 144 726 | – | 2 329 342 | 4 815 384 | 0 | 11 | 7 | 36 767 |
| b7 | 7 621 528 | – | 2 248 748 | 5 372 780 | 0 | 11 | 7 | 38 449 |
| b8 | 8 096 120 | – | 2 169 255 | 5 926 865 | 0 | 11 | 7 | 40 195 |
| b9 | 8 567 417 | – | 2 090 929 | 6 476 488 | 0 | 11 | 7 | 42 022 |
| b10 | 9 037 775 | +1.8 % | 2 015 048 | 7 022 727 | 0 | 11 | 7 | 43 923 |
| r1 | 9 203 832 | +3.7 % | 1 605 572 | 7 598 260 | 0 | 323 | 174 | 41 803 |
| r2 | 9 321 438 | +5.0 % | 1 254 909 | 8 066 529 | 0 | 370 | 155 | 40 094 |
| r3 | 9 415 401 | +6.1 % | 951 945 | 8 463 456 | 0 | 375 | 138 | 38 908 |
| r4 | 9 494 163 | +7.0 % | 692 354 | 8 801 809 | 0 | 371 | 117 | 37 881 |
| r5 | 9 557 748 | +7.7 % | 476 340 | 9 081 408 | 0 | 422 | 118 | 37 224 |
| r6 | 9 611 933 | +8.3 % | 300 493 | 9 311 440 | 0 | 394 | 104 | 36 604 |
| r7 | 9 656 646 | +8.8 % | 167 049 | 9 489 597 | 0 | 381 | 107 | 36 100 |
| r8 | 9 693 388 | +9.2 % | 73 743 | 9 619 645 | 0 | 391 | 106 | 35 642 |
| r9 | 9 724 357 | +9.6 % | 18 211 | 9 706 146 | 0 | 402 | 119 | 35 321 |
| r10 | 9 750 750 | +9.9 % | 0 | 9 750 750 | 0 | 391 | 108 | 34 986 |
| r11 | 9 725 457 | +9.6 % | 0 | 9 725 457 | 0 | 383 | 105 | 35 453 |
| r12 | 9 705 825 | +9.4 % | 0 | 9 705 825 | 0 | 371 | 91 | 35 855 |
| r13 | 9 688 948 | +9.2 % | 0 | 9 688 948 | 0 | 400 | 98 | 36 145 |
| r14 | 9 676 228 | +9.0 % | 0 | 9 676 228 | 0 | 445 | 109 | 36 440 |

- **Al acabar (r14):** 3.638 ms de CPU y 6.61 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 676 228 aristas, el 100.0 % por bloques; 445 huecos; 36 440 vectores sin ninguna arista.
- **Mal cubiertos:** 482 691 de 1 188 000 vectores comprobados al asentarse su posting (40.6 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 4.364 | 0.110 | 0.069 | 9.01 | 41.48 | 22.10 | 23.46 | 4.08 | 747 | 565 | 0.53 | 113.1 | 95.8 % |
| b2 | 3.858 | 0.094 | 0.071 | 7.97 | 35.65 | 19.92 | 19.70 | 3.98 | 651 | 503 | 0.45 | 96.5 | 95.7 % |
| b3 | 3.631 | 0.086 | 0.072 | 7.45 | 32.74 | 18.81 | 17.84 | 3.91 | 603 | 472 | 0.42 | 88.4 | 95.8 % |
| b4 | 3.510 | 0.080 | 0.073 | 7.14 | 30.93 | 18.14 | 16.66 | 3.86 | 573 | 453 | 0.40 | 83.5 | 95.7 % |
| b5 | 3.444 | 0.076 | 0.073 | 6.93 | 29.75 | 17.70 | 15.89 | 3.83 | 554 | 441 | 0.38 | 80.4 | 95.7 % |
| b6 | 3.400 | 0.073 | 0.073 | 6.78 | 28.89 | 17.37 | 15.33 | 3.80 | 540 | 432 | 0.37 | 78.2 | 95.8 % |
| b7 | 3.381 | 0.071 | 0.074 | 6.67 | 28.24 | 17.12 | 14.90 | 3.78 | 530 | 425 | 0.36 | 76.5 | 95.8 % |
| b8 | 3.374 | 0.070 | 0.074 | 6.58 | 27.72 | 16.93 | 14.56 | 3.77 | 521 | 420 | 0.36 | 75.2 | 95.8 % |
| b9 | 3.377 | 0.068 | 0.074 | 6.51 | 27.30 | 16.77 | 14.28 | 3.75 | 514 | 415 | 0.35 | 74.2 | 95.8 % |
| b10 | 3.387 | 0.067 | 0.074 | 6.45 | 26.96 | 16.64 | 14.06 | 3.74 | 509 | 412 | 0.35 | 73.3 | 95.8 % |
| r1 | 3.446 | 0.068 | 0.074 | 6.47 | 27.25 | 16.69 | 14.31 | 3.75 | 512 | 413 | 0.35 | 75.0 | 95.8 % |
| r2 | 3.499 | 0.068 | 0.074 | 6.49 | 27.44 | 16.75 | 14.45 | 3.76 | 515 | 415 | 0.35 | 75.9 | 95.8 % |
| r3 | 3.547 | 0.068 | 0.074 | 6.51 | 27.61 | 16.79 | 14.58 | 3.76 | 517 | 416 | 0.35 | 76.6 | 95.8 % |
| r4 | 3.586 | 0.068 | 0.074 | 6.53 | 27.73 | 16.83 | 14.66 | 3.77 | 519 | 417 | 0.35 | 77.1 | 95.8 % |
| r5 | 3.618 | 0.068 | 0.074 | 6.55 | 27.81 | 16.86 | 14.72 | 3.77 | 521 | 418 | 0.36 | 77.5 | 95.8 % |
| r6 | 3.650 | 0.068 | 0.074 | 6.56 | 27.89 | 16.89 | 14.77 | 3.77 | 522 | 419 | 0.36 | 77.8 | 95.8 % |
| r7 | 3.674 | 0.068 | 0.074 | 6.57 | 27.96 | 16.92 | 14.82 | 3.77 | 523 | 419 | 0.36 | 78.0 | 95.8 % |
| r8 | 3.695 | 0.068 | 0.074 | 6.58 | 28.00 | 16.94 | 14.83 | 3.77 | 524 | 420 | 0.36 | 78.2 | 95.8 % |
| r9 | 3.714 | 0.068 | 0.074 | 6.59 | 28.04 | 16.95 | 14.86 | 3.78 | 524 | 420 | 0.36 | 78.4 | 95.8 % |
| r10 | 3.731 | 0.068 | 0.074 | 6.59 | 28.07 | 16.97 | 14.88 | 3.78 | 525 | 421 | 0.36 | 78.5 | 95.8 % |
| r11 | 3.745 | 0.067 | 0.074 | 6.60 | 28.09 | 16.97 | 14.89 | 3.78 | 525 | 421 | 0.36 | 78.6 | 95.8 % |
| r12 | 3.758 | 0.067 | 0.074 | 6.60 | 28.11 | 16.98 | 14.90 | 3.78 | 526 | 421 | 0.36 | 78.8 | 95.8 % |
| r13 | 3.770 | 0.067 | 0.074 | 6.61 | 28.13 | 16.99 | 14.92 | 3.78 | 526 | 421 | 0.36 | 78.9 | 95.8 % |
| r14 | 3.779 | 0.067 | 0.074 | 6.61 | 28.13 | 16.99 | 14.92 | 3.78 | 526 | 421 | 0.36 | 78.9 | 95.8 % |
- **El 90 % de las aristas por bloques:** se alcanza en r4.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 25 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9483 con ef 20 (−0.0018) y 0.9895 con ef 160 (−0.0011); r5, 0.9487 con ef 20 (−0.0014) y 0.9894 con ef 160 (−0.0011); r10, 0.9482 con ef 20 (−0.0019) y 0.9895 con ef 160 (−0.0010).

**umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0:hoy:16:votes:complete=16/1`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.054 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.16 | −9.6 % | 90.30 | −27.2 % | 0.9436 | +0.0083 | 0.9884 | +0.0039 | +43.7 % | 42.2 % | 0.054 | 6.344 | 15.67 | 315 | 320 | 14.5 % | 0.009 | 0.26 |
| b2 | llegada | hoy recortado | 22.02 | −2.2 % | 95.54 | −0.7 % | 0.9415 | +0.0008 | 0.9879 | +0.0014 | +44.3 % | 36.2 % | 0.061 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.67 | −3.8 % | 81.56 | −15.2 % | 0.9444 | +0.0037 | 0.9895 | +0.0030 | +37.0 % | 49.3 % | 0.061 | 5.127 | 12.12 | 313 | 320 | 21.1 % | 0.013 | 0.39 |
| b3 | llegada | hoy recortado | 21.47 | −2.9 % | 92.41 | −9.2 % | 0.9424 | +0.0009 | 0.9874 | +0.0004 | +37.6 % | 42.9 % | 0.059 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.93 | −5.3 % | 81.17 | −20.2 % | 0.9451 | +0.0036 | 0.9894 | +0.0024 | +31.0 % | 55.2 % | 0.059 | 4.760 | 10.88 | 312 | 320 | 23.7 % | 0.015 | 0.44 |
| b4 | llegada | hoy recortado | 20.85 | −2.3 % | 76.37 | −18.0 % | 0.9469 | +0.0020 | 0.9899 | +0.0017 | +31.6 % | 48.6 % | 0.060 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.23 | −5.2 % | 76.57 | −17.8 % | 0.9473 | +0.0024 | 0.9898 | +0.0016 | +25.7 % | 60.2 % | 0.060 | 4.660 | 10.34 | 312 | 320 | 25.0 % | 0.017 | 0.47 |
| b5 | llegada | hoy recortado | 20.12 | +0.7 % | 74.97 | −13.0 % | 0.9471 | +0.0006 | 0.9904 | +0.0017 | +26.1 % | 53.5 % | 0.062 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 19.55 | −2.2 % | 78.28 | −9.2 % | 0.9486 | +0.0021 | 0.9897 | +0.0010 | +20.8 % | 64.4 % | 0.062 | 4.707 | 10.05 | 312 | 320 | 25.8 % | 0.018 | 0.48 |
| b6 | llegada | hoy recortado | 20.05 | +0.8 % | 77.46 | −2.3 % | 0.9460 | +0.0001 | 0.9893 | −0.0001 | +21.2 % | 57.7 % | 0.063 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 20.02 | +0.7 % | 76.70 | −3.3 % | 0.9470 | +0.0011 | 0.9896 | +0.0002 | +16.4 % | 68.0 % | 0.063 | 4.753 | 9.85 | 311 | 320 | 25.8 % | 0.018 | 0.48 |
| b7 | llegada | hoy recortado | 20.38 | +3.6 % | 80.40 | +9.7 % | 0.9448 | −0.0010 | 0.9897 | −0.0002 | +16.8 % | 61.4 % | 0.069 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 19.70 | +0.2 % | 75.47 | +3.0 % | 0.9458 | +0.0000 | 0.9898 | −0.0001 | +12.4 % | 71.1 % | 0.069 | 4.829 | 9.72 | 311 | 320 | 26.3 % | 0.019 | 0.49 |
| b8 | llegada | hoy recortado | 19.66 | +1.1 % | 79.24 | +6.1 % | 0.9462 | −0.0024 | 0.9893 | −0.0004 | +12.8 % | 64.6 % | 0.066 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 19.68 | +1.2 % | 72.06 | −3.5 % | 0.9478 | −0.0008 | 0.9900 | +0.0003 | +8.8 % | 73.9 % | 0.066 | 4.929 | 9.68 | 311 | 320 | 26.1 % | 0.019 | 0.49 |
| b9 | llegada | hoy recortado | 19.53 | +3.0 % | 76.10 | +3.8 % | 0.9478 | −0.0013 | 0.9891 | −0.0006 | +9.1 % | 67.4 % | 0.070 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 19.61 | +3.4 % | 75.81 | +3.4 % | 0.9480 | −0.0011 | 0.9891 | −0.0006 | +5.4 % | 76.3 % | 0.070 | 5.027 | 9.64 | 311 | 319 | 26.3 % | 0.020 | 0.49 |
| b10 | llegada | hoy | 19.90 | +7.5 % | 77.45 | +11.3 % | 0.9471 | −0.0032 | 0.9888 | −0.0013 | +5.8 % | 69.9 % | 0.068 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 18.89 | +2.0 % | 74.16 | +6.5 % | 0.9484 | −0.0019 | 0.9897 | −0.0004 | +2.4 % | 78.4 % | 0.068 | 5.126 | 9.56 | 311 | 319 | 26.1 % | 0.020 | 0.50 |
| r1 | llegada | hoy | 18.92 | +2.2 % | 75.54 | +8.5 % | 0.9484 | −0.0019 | 0.9890 | −0.0011 | +1.1 % | 73.8 % | 0.068 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.93 | +2.2 % | 69.36 | −0.3 % | 0.9489 | −0.0014 | 0.9903 | +0.0002 | +4.3 % | 83.1 % | 0.068 | 6.546 | 11.36 | 311 | 320 | 22.3 % | 0.017 | 0.42 |
| r2 | llegada | hoy | 19.44 | +5.0 % | 74.14 | +6.5 % | 0.9477 | −0.0026 | 0.9896 | −0.0005 | +3.1 % | 78.1 % | 0.071 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 18.91 | +2.1 % | 66.61 | −4.3 % | 0.9496 | −0.0007 | 0.9907 | +0.0006 | +5.6 % | 86.9 % | 0.071 | 6.445 | 11.63 | 312 | 320 | 20.8 % | 0.015 | 0.37 |
| r3 | llegada | hoy | 19.46 | +5.1 % | 69.99 | +0.6 % | 0.9474 | −0.0029 | 0.9902 | +0.0001 | +4.4 % | 81.6 % | 0.069 | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 18.44 | −0.4 % | 66.94 | −3.8 % | 0.9502 | −0.0001 | 0.9904 | +0.0003 | +6.7 % | 90.2 % | 0.069 | 6.450 | 11.59 | 312 | 320 | 20.3 % | 0.015 | 0.36 |
| r4 | llegada | hoy | 18.93 | +2.2 % | 74.24 | +6.7 % | 0.9479 | −0.0024 | 0.9893 | −0.0008 | +5.4 % | 84.5 % | 0.068 | – | – | – | – | – | – | – |
| r4 | sanada | hoy | 18.91 | +2.1 % | 69.42 | −0.3 % | 0.9498 | −0.0005 | 0.9903 | +0.0002 | +7.6 % | 92.9 % | 0.068 | 6.460 | 11.72 | 312 | 320 | 20.4 % | 0.015 | 0.36 |
| r5 | llegada | hoy | 19.38 | +4.7 % | 70.88 | +1.8 % | 0.9474 | −0.0029 | 0.9900 | −0.0001 | +6.3 % | 86.9 % | 0.070 | – | – | – | – | – | – | – |
| r5 | sanada | hoy | 18.92 | +2.2 % | 67.28 | −3.3 % | 0.9496 | −0.0007 | 0.9905 | +0.0004 | +8.4 % | 95.2 % | 0.070 | 6.451 | 11.70 | 312 | 320 | 20.2 % | 0.015 | 0.36 |
| r6 | llegada | hoy | 18.95 | +2.4 % | 70.01 | +0.6 % | 0.9493 | −0.0010 | 0.9903 | +0.0002 | +6.9 % | 88.8 % | 0.071 | – | – | – | – | – | – | – |
| r6 | sanada | hoy | 18.92 | +2.2 % | 66.15 | −5.0 % | 0.9496 | −0.0007 | 0.9909 | +0.0008 | +9.1 % | 97.0 % | 0.071 | 6.492 | 11.71 | 312 | 320 | 20.5 % | 0.015 | 0.37 |
| r7 | llegada | hoy | 18.98 | +2.5 % | 72.44 | +4.1 % | 0.9496 | −0.0007 | 0.9898 | −0.0003 | +7.5 % | 90.2 % | 0.068 | – | – | – | – | – | – | – |
| r7 | sanada | hoy | 18.92 | +2.2 % | 66.64 | −4.3 % | 0.9497 | −0.0006 | 0.9910 | +0.0009 | +9.6 % | 98.3 % | 0.068 | 6.423 | 11.61 | 312 | 320 | 20.7 % | 0.015 | 0.38 |
| r8 | llegada | hoy | 18.93 | +2.3 % | 71.78 | +3.1 % | 0.9485 | −0.0018 | 0.9899 | −0.0002 | +8.0 % | 91.2 % | 0.071 | – | – | – | – | – | – | – |
| r8 | sanada | hoy | 18.88 | +2.0 % | 64.40 | −7.5 % | 0.9490 | −0.0013 | 0.9908 | +0.0007 | +10.1 % | 99.3 % | 0.071 | 6.347 | 11.54 | 312 | 320 | 20.6 % | 0.015 | 0.38 |
| r9 | llegada | hoy | 19.51 | +5.4 % | 70.11 | +0.7 % | 0.9475 | −0.0028 | 0.9900 | −0.0001 | +8.4 % | 91.8 % | 0.068 | – | – | – | – | – | – | – |
| r9 | sanada | hoy | 18.95 | +2.4 % | 66.61 | −4.3 % | 0.9487 | −0.0016 | 0.9907 | +0.0006 | +10.4 % | 99.8 % | 0.068 | 6.334 | 11.54 | 312 | 320 | 21.0 % | 0.016 | 0.38 |
| r10 | llegada | hoy | 19.42 | +4.9 % | 66.98 | −3.8 % | 0.9462 | −0.0041 | 0.9903 | +0.0002 | +8.7 % | 92.0 % | 0.068 | – | – | – | – | – | – | – |
| r10 | sanada | hoy | 18.98 | +2.5 % | 63.98 | −8.1 % | 0.9499 | −0.0004 | 0.9913 | +0.0012 | +10.8 % | 100.0 % | 0.068 | 6.331 | 11.52 | 312 | 320 | 20.9 % | 0.015 | 0.38 |
| r11 | llegada | hoy | 18.94 | +2.3 % | 67.06 | −3.6 % | 0.9483 | −0.0020 | 0.9903 | +0.0002 | +8.6 % | 92.0 % | 0.069 | – | – | – | – | – | – | – |
| r11 | sanada | hoy | 18.96 | +2.4 % | 66.73 | −4.1 % | 0.9498 | −0.0005 | 0.9909 | +0.0008 | +10.5 % | 100.0 % | 0.069 | 6.263 | 11.36 | 312 | 320 | 21.3 % | 0.016 | 0.39 |
| r12 | llegada | hoy | 18.89 | +2.0 % | 66.44 | −4.6 % | 0.9474 | −0.0029 | 0.9905 | +0.0004 | +8.3 % | 92.0 % | 0.070 | – | – | – | – | – | – | – |
| r12 | sanada | hoy | 18.98 | +2.5 % | 68.02 | −2.3 % | 0.9492 | −0.0011 | 0.9907 | +0.0006 | +10.3 % | 100.0 % | 0.070 | 6.253 | 11.47 | 312 | 320 | 21.3 % | 0.016 | 0.40 |
| r13 | llegada | hoy | 19.36 | +4.6 % | 75.12 | +7.9 % | 0.9464 | −0.0039 | 0.9898 | −0.0003 | +8.1 % | 92.0 % | 0.072 | – | – | – | – | – | – | – |
| r13 | sanada | hoy | 18.97 | +2.4 % | 67.76 | −2.7 % | 0.9489 | −0.0014 | 0.9908 | +0.0007 | +10.1 % | 100.0 % | 0.072 | 6.225 | 11.41 | 312 | 320 | 21.4 % | 0.016 | 0.39 |
| r14 | llegada | hoy | 19.38 | +4.7 % | 74.46 | +7.0 % | 0.9474 | −0.0029 | 0.9897 | −0.0004 | +8.0 % | 92.0 % | 0.070 | – | – | – | – | – | – | – |
| r14 | sanada | hoy | 18.98 | +2.5 % | 67.36 | −3.2 % | 0.9497 | −0.0006 | 0.9907 | +0.0006 | +9.9 % | 100.0 % | 0.070 | 6.265 | 11.38 | 312 | 320 | 21.4 % | 0.016 | 0.39 |
| r15 | llegada | hoy | 19.02 | +2.7 % | 67.04 | −3.7 % | 0.9489 | −0.0014 | 0.9906 | +0.0005 | +7.9 % | 92.0 % | 0.073 | – | – | – | – | – | – | – |
| r15 | sanada | hoy | 18.95 | +2.3 % | 69.57 | −0.0 % | 0.9492 | −0.0011 | 0.9906 | +0.0005 | +9.8 % | 100.0 % | 0.073 | 6.261 | 11.37 | 312 | 320 | 21.1 % | 0.016 | 0.39 |
| r16 | llegada | hoy | 19.40 | +4.8 % | 72.42 | +4.0 % | 0.9474 | −0.0029 | 0.9898 | −0.0003 | +7.9 % | 92.0 % | 0.068 | – | – | – | – | – | – | – |
| r16 | sanada | hoy | 19.04 | +2.8 % | 69.60 | −0.0 % | 0.9495 | −0.0008 | 0.9906 | +0.0005 | +9.7 % | 100.0 % | 0.068 | 6.263 | 11.35 | 312 | 320 | 21.1 % | 0.016 | 0.39 |
| r17 | llegada | hoy | 19.47 | +5.2 % | 70.40 | +1.1 % | 0.9481 | −0.0022 | 0.9902 | +0.0001 | +7.8 % | 92.0 % | 0.071 | – | – | – | – | – | – | – |
| r17 | sanada | hoy | 19.01 | +2.7 % | 69.58 | −0.0 % | 0.9495 | −0.0008 | 0.9906 | +0.0005 | +9.7 % | 100.0 % | 0.071 | 6.182 | 11.18 | 311 | 320 | 21.4 % | 0.016 | 0.39 |
| r18 | llegada | hoy | 19.41 | +4.8 % | 75.00 | +7.7 % | 0.9466 | −0.0037 | 0.9897 | −0.0004 | +7.8 % | 92.0 % | 0.070 | – | – | – | – | – | – | – |
| r18 | sanada | hoy | 19.04 | +2.8 % | 67.11 | −3.6 % | 0.9494 | −0.0009 | 0.9908 | +0.0007 | +9.6 % | 100.0 % | 0.070 | 6.207 | 11.26 | 311 | 320 | 21.5 % | 0.016 | 0.40 |
| r19 | llegada | hoy | 19.44 | +5.0 % | 70.54 | +1.3 % | 0.9480 | −0.0023 | 0.9901 | +0.0000 | +7.8 % | 92.0 % | 0.068 | – | – | – | – | – | – | – |
| r19 | sanada | hoy | 18.97 | +2.4 % | 67.50 | −3.0 % | 0.9490 | −0.0013 | 0.9907 | +0.0006 | +9.6 % | 100.0 % | 0.068 | 6.214 | 11.32 | 312 | 320 | 21.1 % | 0.016 | 0.39 |
| r20 | llegada | hoy | 18.80 | +1.6 % | 72.01 | +3.5 % | 0.9479 | −0.0024 | 0.9899 | −0.0002 | +7.8 % | 92.0 % | 0.067 | – | – | – | – | – | – | – |
| r20 | sanada | hoy | 19.03 | +2.8 % | 66.76 | −4.1 % | 0.9496 | −0.0007 | 0.9908 | +0.0007 | +9.6 % | 100.0 % | 0.067 | 6.283 | 11.40 | 312 | 320 | 21.1 % | 0.016 | 0.39 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 708 187 | – | 2 719 497 | 1 988 690 | 0 | 25 | 15 | 29 012 |
| b2 | 5 209 461 | – | 2 639 503 | 2 569 958 | 0 | 9 | 7 | 30 461 |
| b3 | 5 704 938 | – | 2 553 711 | 3 151 227 | 0 | 6 | 5 | 31 940 |
| b4 | 6 195 969 | – | 2 466 380 | 3 729 589 | 0 | 5 | 5 | 33 469 |
| b5 | 6 685 651 | – | 2 379 306 | 4 306 345 | 0 | 0 | 0 | 34 991 |
| b6 | 7 170 205 | – | 2 292 702 | 4 877 503 | 0 | 0 | 0 | 36 620 |
| b7 | 7 652 053 | – | 2 207 879 | 5 444 174 | 0 | 0 | 0 | 38 253 |
| b8 | 8 131 523 | – | 2 124 774 | 6 006 749 | 0 | 0 | 0 | 39 978 |
| b9 | 8 607 608 | – | 2 043 442 | 6 564 166 | 0 | 0 | 0 | 41 783 |
| b10 | 9 082 785 | +2.4 % | 1 964 899 | 7 117 886 | 0 | 0 | 0 | 43 637 |
| r1 | 9 251 989 | +4.3 % | 1 567 253 | 7 684 736 | 0 | 123 | 51 | 41 494 |
| r2 | 9 372 745 | +5.6 % | 1 226 052 | 8 146 693 | 0 | 205 | 57 | 39 747 |
| r3 | 9 470 027 | +6.7 % | 930 842 | 8 539 185 | 0 | 227 | 56 | 38 543 |
| r4 | 9 552 218 | +7.6 % | 677 317 | 8 874 901 | 0 | 273 | 63 | 37 500 |
| r5 | 9 619 587 | +8.4 % | 466 116 | 9 153 471 | 0 | 292 | 54 | 36 800 |
| r6 | 9 677 395 | +9.1 % | 294 076 | 9 383 319 | 0 | 279 | 56 | 36 149 |
| r7 | 9 725 821 | +9.6 % | 163 584 | 9 562 237 | 0 | 280 | 61 | 35 616 |
| r8 | 9 766 317 | +10.1 % | 72 206 | 9 694 111 | 0 | 286 | 58 | 35 133 |
| r9 | 9 801 144 | +10.4 % | 17 844 | 9 783 300 | 0 | 281 | 57 | 34 790 |
| r10 | 9 831 223 | +10.8 % | 0 | 9 831 223 | 0 | 281 | 59 | 34 428 |
| r11 | 9 806 986 | +10.5 % | 0 | 9 806 986 | 0 | 271 | 60 | 34 878 |
| r12 | 9 787 253 | +10.3 % | 0 | 9 787 253 | 0 | 272 | 57 | 35 257 |
| r13 | 9 769 837 | +10.1 % | 0 | 9 769 837 | 0 | 287 | 59 | 35 557 |
| r14 | 9 756 273 | +9.9 % | 0 | 9 756 273 | 0 | 314 | 64 | 35 866 |
| r15 | 9 745 392 | +9.8 % | 0 | 9 745 392 | 0 | 298 | 59 | 36 095 |
| r16 | 9 737 308 | +9.7 % | 0 | 9 737 308 | 0 | 295 | 54 | 36 316 |
| r17 | 9 731 196 | +9.7 % | 0 | 9 731 196 | 0 | 272 | 56 | 36 444 |
| r18 | 9 727 261 | +9.6 % | 0 | 9 727 261 | 0 | 272 | 60 | 36 520 |
| r19 | 9 725 682 | +9.6 % | 0 | 9 725 682 | 0 | 281 | 56 | 36 565 |
| r20 | 9 726 460 | +9.6 % | 0 | 9 726 460 | 0 | 311 | 59 | 36 568 |

- **Al acabar (r20):** 6.605 ms de CPU y 11.64 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 726 460 aristas, el 100.0 % por bloques; 311 huecos; 36 568 vectores sin ninguna arista.
- **Mal cubiertos:** 327 111 de 1 485 000 vectores comprobados al asentarse su posting (22.0 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 7.315 | 0.220 | 0.052 | 15.93 | 80.37 | 36.23 | 48.51 | 4.36 | 1 386 | 971 | 0.99 | 213.4 | 95.8 % |
| b2 | 6.691 | 0.200 | 0.054 | 14.22 | 71.39 | 32.77 | 42.95 | 4.32 | 1 234 | 871 | 0.87 | 189.8 | 95.7 % |
| b3 | 6.355 | 0.186 | 0.056 | 13.26 | 66.41 | 30.81 | 39.90 | 4.30 | 1 149 | 815 | 0.81 | 176.6 | 95.8 % |
| b4 | 6.160 | 0.176 | 0.057 | 12.65 | 63.10 | 29.56 | 37.81 | 4.27 | 1 094 | 779 | 0.77 | 168.1 | 95.7 % |
| b5 | 6.052 | 0.170 | 0.058 | 12.22 | 60.83 | 28.69 | 36.38 | 4.25 | 1 056 | 754 | 0.74 | 162.4 | 95.7 % |
| b6 | 5.987 | 0.165 | 0.059 | 11.91 | 59.15 | 28.05 | 35.33 | 4.23 | 1 028 | 735 | 0.72 | 158.1 | 95.8 % |
| b7 | 5.951 | 0.160 | 0.060 | 11.67 | 57.81 | 27.55 | 34.48 | 4.22 | 1 005 | 721 | 0.70 | 154.8 | 95.8 % |
| b8 | 5.937 | 0.157 | 0.060 | 11.48 | 56.77 | 27.16 | 33.81 | 4.21 | 988 | 710 | 0.69 | 152.3 | 95.8 % |
| b9 | 5.936 | 0.154 | 0.060 | 11.33 | 55.89 | 26.85 | 33.24 | 4.20 | 974 | 701 | 0.68 | 150.1 | 95.8 % |
| b10 | 5.945 | 0.152 | 0.061 | 11.20 | 55.15 | 26.59 | 32.74 | 4.19 | 962 | 694 | 0.67 | 148.2 | 95.8 % |
| r1 | 6.088 | 0.156 | 0.061 | 11.25 | 56.23 | 26.71 | 33.72 | 4.20 | 974 | 697 | 0.68 | 152.7 | 95.8 % |
| r2 | 6.196 | 0.157 | 0.061 | 11.32 | 56.72 | 26.83 | 34.09 | 4.20 | 981 | 700 | 0.68 | 154.7 | 95.8 % |
| r3 | 6.287 | 0.158 | 0.061 | 11.37 | 57.07 | 26.93 | 34.34 | 4.20 | 986 | 703 | 0.68 | 156.0 | 95.8 % |
| r4 | 6.366 | 0.159 | 0.061 | 11.42 | 57.33 | 27.03 | 34.50 | 4.20 | 991 | 706 | 0.69 | 157.1 | 95.8 % |
| r5 | 6.434 | 0.159 | 0.061 | 11.46 | 57.53 | 27.12 | 34.62 | 4.20 | 995 | 709 | 0.69 | 157.9 | 95.8 % |
| r6 | 6.495 | 0.159 | 0.060 | 11.50 | 57.70 | 27.19 | 34.71 | 4.20 | 998 | 711 | 0.69 | 158.6 | 95.8 % |
| r7 | 6.546 | 0.160 | 0.060 | 11.53 | 57.83 | 27.25 | 34.78 | 4.20 | 1 000 | 713 | 0.70 | 159.1 | 95.8 % |
| r8 | 6.586 | 0.160 | 0.060 | 11.55 | 57.87 | 27.29 | 34.78 | 4.20 | 1 001 | 714 | 0.70 | 159.4 | 95.8 % |
| r9 | 6.621 | 0.160 | 0.060 | 11.57 | 57.96 | 27.33 | 34.82 | 4.20 | 1 003 | 715 | 0.70 | 159.7 | 95.8 % |
| r10 | 6.653 | 0.160 | 0.060 | 11.58 | 58.02 | 27.37 | 34.85 | 4.20 | 1 004 | 716 | 0.70 | 160.0 | 95.8 % |
| r11 | 6.679 | 0.160 | 0.060 | 11.59 | 58.03 | 27.38 | 34.84 | 4.20 | 1 005 | 716 | 0.70 | 160.2 | 95.8 % |
| r12 | 6.701 | 0.160 | 0.060 | 11.60 | 58.06 | 27.41 | 34.85 | 4.20 | 1 005 | 717 | 0.70 | 160.4 | 95.8 % |
| r13 | 6.721 | 0.160 | 0.060 | 11.61 | 58.10 | 27.42 | 34.87 | 4.20 | 1 006 | 718 | 0.70 | 160.6 | 95.8 % |
| r14 | 6.740 | 0.159 | 0.060 | 11.62 | 58.10 | 27.43 | 34.86 | 4.19 | 1 006 | 718 | 0.70 | 160.7 | 95.8 % |
| r15 | 6.758 | 0.159 | 0.060 | 11.63 | 58.10 | 27.44 | 34.85 | 4.19 | 1 007 | 718 | 0.70 | 160.8 | 95.8 % |
| r16 | 6.774 | 0.159 | 0.060 | 11.63 | 58.12 | 27.45 | 34.86 | 4.19 | 1 007 | 719 | 0.70 | 160.9 | 95.8 % |
| r17 | 6.787 | 0.159 | 0.060 | 11.63 | 58.09 | 27.45 | 34.83 | 4.19 | 1 006 | 718 | 0.70 | 160.9 | 95.8 % |
| r18 | 6.799 | 0.159 | 0.060 | 11.63 | 58.06 | 27.45 | 34.80 | 4.19 | 1 006 | 719 | 0.70 | 160.9 | 95.8 % |
| r19 | 6.810 | 0.159 | 0.060 | 11.63 | 58.03 | 27.45 | 34.77 | 4.19 | 1 006 | 719 | 0.70 | 160.9 | 95.8 % |
| r20 | 6.823 | 0.158 | 0.060 | 11.64 | 58.03 | 27.46 | 34.76 | 4.19 | 1 006 | 719 | 0.70 | 160.8 | 95.8 % |
- **El 90 % de las aristas por bloques:** se alcanza en r3.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 2 682 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9498 con ef 20 (−0.0003) y 0.9905 con ef 160 (−0.0000); r5, 0.9508 con ef 20 (+0.0007) y 0.9909 con ef 160 (+0.0004); r10, 0.9512 con ef 20 (+0.0011) y 0.9912 con ef 160 (+0.0006); r15, 0.9507 con ef 20 (+0.0006) y 0.9912 con ef 160 (+0.0006); r20, 0.9504 con ef 20 (+0.0003) y 0.9909 con ef 160 (+0.0004).

**umbral 0.50, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse** (`0.5:hoy:16:votes`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.752 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.051 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 92.71 | −25.3 % | 0.9431 | +0.0078 | 0.9882 | +0.0037 | +43.6 % | 42.0 % | 0.051 | 2.705 | 6.51 | 306 | 319 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 95.66 | −0.6 % | 0.9412 | +0.0005 | 0.9880 | +0.0015 | +44.2 % | 36.0 % | 0.061 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.63 | −4.0 % | 83.22 | −13.5 % | 0.9442 | +0.0035 | 0.9895 | +0.0030 | +36.7 % | 48.8 % | 0.061 | 1.909 | 4.67 | 297 | 317 |
| b3 | llegada | hoy recortado | 21.92 | −0.8 % | 94.69 | −7.0 % | 0.9427 | +0.0012 | 0.9878 | +0.0008 | +37.3 % | 42.4 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 21.39 | −3.2 % | 88.79 | −12.8 % | 0.9434 | +0.0019 | 0.9889 | +0.0019 | +30.6 % | 54.5 % | 0.060 | 1.814 | 4.28 | 294 | 317 |
| b4 | llegada | hoy recortado | 21.25 | −0.4 % | 83.20 | −10.7 % | 0.9449 | +0.0000 | 0.9890 | +0.0008 | +31.2 % | 47.9 % | 0.061 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.72 | −2.9 % | 84.33 | −9.5 % | 0.9461 | +0.0012 | 0.9888 | +0.0006 | +25.2 % | 59.3 % | 0.061 | 1.786 | 4.08 | 291 | 316 |
| b5 | llegada | hoy recortado | 20.47 | +2.5 % | 79.04 | −8.3 % | 0.9451 | −0.0014 | 0.9891 | +0.0004 | +25.6 % | 52.6 % | 0.062 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.48 | +2.5 % | 83.54 | −3.1 % | 0.9461 | −0.0004 | 0.9887 | +0.0000 | +20.2 % | 63.4 % | 0.062 | 1.810 | 3.97 | 290 | 317 |
| b6 | llegada | hoy recortado | 20.56 | +3.4 % | 80.29 | +1.2 % | 0.9443 | −0.0016 | 0.9884 | −0.0010 | +20.7 % | 56.7 % | 0.063 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.32 | +2.2 % | 83.25 | +5.0 % | 0.9445 | −0.0014 | 0.9885 | −0.0009 | +15.7 % | 66.9 % | 0.063 | 1.846 | 3.91 | 289 | 317 |
| b7 | llegada | hoy recortado | 21.22 | +8.0 % | 87.10 | +18.8 % | 0.9425 | −0.0033 | 0.9886 | −0.0013 | +16.2 % | 60.3 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.16 | +2.5 % | 79.41 | +8.3 % | 0.9430 | −0.0028 | 0.9885 | −0.0014 | +11.7 % | 70.0 % | 0.065 | 1.893 | 3.89 | 290 | 317 |
| b8 | llegada | hoy recortado | 20.59 | +5.9 % | 82.67 | +10.7 % | 0.9438 | −0.0048 | 0.9879 | −0.0018 | +12.1 % | 63.5 % | 0.066 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.49 | +5.4 % | 80.56 | +7.8 % | 0.9438 | −0.0048 | 0.9881 | −0.0016 | +8.0 % | 72.7 % | 0.066 | 1.929 | 3.84 | 290 | 316 |
| b9 | llegada | hoy recortado | 20.53 | +8.3 % | 84.25 | +14.9 % | 0.9423 | −0.0068 | 0.9872 | −0.0025 | +8.4 % | 66.3 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.02 | +10.9 % | 84.96 | +15.9 % | 0.9423 | −0.0068 | 0.9875 | −0.0022 | +4.6 % | 75.0 % | 0.067 | 1.995 | 3.85 | 289 | 316 |
| b10 | llegada | hoy | 20.82 | +12.5 % | 85.98 | +23.5 % | 0.9429 | −0.0074 | 0.9875 | −0.0026 | +5.0 % | 68.8 % | 0.068 | – | – | – | – |
| b10 | sanada | hoy | 20.33 | +9.8 % | 83.52 | +20.0 % | 0.9439 | −0.0064 | 0.9879 | −0.0022 | +1.5 % | 77.1 % | 0.068 | 2.070 | 3.87 | 290 | 316 |
| r1 | llegada | hoy | 20.40 | +10.2 % | 83.46 | +19.9 % | 0.9431 | −0.0072 | 0.9874 | −0.0027 | +0.1 % | 72.7 % | 0.071 | – | – | – | – |
| r1 | sanada | hoy | 20.28 | +9.5 % | 85.62 | +23.0 % | 0.9436 | −0.0067 | 0.9881 | −0.0020 | +3.4 % | 82.1 % | 0.071 | 2.485 | 4.56 | 296 | 317 |
| r2 | llegada | hoy | 20.68 | +11.7 % | 85.67 | +23.1 % | 0.9425 | −0.0078 | 0.9873 | −0.0028 | +2.1 % | 77.3 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 20.28 | +9.5 % | 85.99 | +23.5 % | 0.9443 | −0.0060 | 0.9879 | −0.0022 | +4.7 % | 86.2 % | 0.071 | 2.502 | 4.60 | 296 | 317 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 703 730 | – | 2 729 404 | 1 974 326 | 0 | 112 | 51 | 29 031 |
| b2 | 5 198 469 | – | 2 662 376 | 2 536 093 | 0 | 27 | 13 | 30 502 |
| b3 | 5 686 694 | – | 2 588 751 | 3 097 943 | 0 | 19 | 11 | 32 031 |
| b4 | 6 170 254 | – | 2 512 989 | 3 657 265 | 0 | 15 | 9 | 33 616 |
| b5 | 6 651 784 | – | 2 436 360 | 4 215 424 | 0 | 14 | 8 | 35 208 |
| b6 | 7 128 120 | – | 2 359 699 | 4 768 421 | 0 | 12 | 7 | 36 936 |
| b7 | 7 601 989 | – | 2 283 571 | 5 318 418 | 0 | 12 | 7 | 38 612 |
| b8 | 8 073 264 | – | 2 207 959 | 5 865 305 | 0 | 12 | 7 | 40 391 |
| b9 | 8 541 103 | – | 2 133 397 | 6 407 706 | 0 | 12 | 7 | 42 293 |
| b10 | 9 008 320 | +1.5 % | 2 060 311 | 6 948 009 | 0 | 11 | 7 | 44 231 |
| r1 | 9 172 094 | +3.4 % | 1 639 866 | 7 532 228 | 0 | 708 | 453 | 42 137 |
| r2 | 9 287 591 | +4.7 % | 1 280 754 | 8 006 837 | 0 | 727 | 378 | 40 436 |

- **Al acabar (r2):** 2.752 ms de CPU y 4.34 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 287 591 aristas, el 86.2 % por bloques; 727 huecos; 40 436 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.476 | 0.081 | 0.000 | 6.51 | 29.99 | 16.91 | 16.98 | 3.90 | 540 | 417 | 0.41 | 86.8 | – |
| b2 | 3.066 | 0.069 | 0.000 | 5.59 | 25.23 | 14.92 | 14.05 | 3.74 | 458 | 362 | 0.35 | 73.7 | – |
| b3 | 2.895 | 0.062 | 0.000 | 5.15 | 22.98 | 13.97 | 12.68 | 3.67 | 420 | 335 | 0.32 | 67.7 | – |
| b4 | 2.801 | 0.058 | 0.000 | 4.88 | 21.57 | 13.37 | 11.80 | 3.60 | 396 | 319 | 0.31 | 64.1 | – |
| b5 | 2.750 | 0.055 | 0.000 | 4.70 | 20.60 | 12.96 | 11.20 | 3.56 | 380 | 308 | 0.29 | 61.6 | – |
| b6 | 2.721 | 0.053 | 0.000 | 4.57 | 19.91 | 12.67 | 10.77 | 3.53 | 368 | 300 | 0.29 | 59.9 | – |
| b7 | 2.707 | 0.051 | 0.000 | 4.47 | 19.39 | 12.45 | 10.45 | 3.50 | 359 | 294 | 0.28 | 58.6 | – |
| b8 | 2.701 | 0.049 | 0.000 | 4.39 | 18.97 | 12.27 | 10.19 | 3.48 | 352 | 289 | 0.27 | 57.6 | – |
| b9 | 2.703 | 0.048 | 0.000 | 4.33 | 18.65 | 12.13 | 9.98 | 3.46 | 347 | 286 | 0.27 | 56.8 | – |
| b10 | 2.713 | 0.047 | 0.000 | 4.29 | 18.41 | 12.03 | 9.83 | 3.45 | 343 | 283 | 0.27 | 56.2 | – |
| r1 | 2.760 | 0.048 | 0.000 | 4.31 | 18.63 | 12.09 | 10.01 | 3.47 | 346 | 284 | 0.27 | 57.6 | – |
| r2 | 2.800 | 0.048 | 0.000 | 4.34 | 18.79 | 12.15 | 10.11 | 3.47 | 348 | 286 | 0.27 | 58.2 | – |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 4 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9455 con ef 20 (−0.0046) y 0.9878 con ef 160 (−0.0028).

**umbral 0.25, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse** (`0.25:hoy:16:votes`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.338 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.16 | −9.6 % | 92.42 | −25.5 % | 0.9433 | +0.0080 | 0.9881 | +0.0036 | +43.6 % | 42.1 % | 0.052 | 3.517 | 8.53 | 310 | 319 |
| b2 | llegada | hoy recortado | 22.06 | −2.0 % | 95.34 | −0.9 % | 0.9418 | +0.0011 | 0.9879 | +0.0014 | +44.3 % | 36.1 % | 0.057 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.58 | −4.2 % | 83.36 | −13.3 % | 0.9443 | +0.0036 | 0.9895 | +0.0030 | +36.9 % | 49.0 % | 0.057 | 2.496 | 6.16 | 305 | 319 |
| b3 | llegada | hoy recortado | 22.02 | −0.4 % | 94.86 | −6.8 % | 0.9419 | +0.0004 | 0.9876 | +0.0006 | +37.4 % | 42.6 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 87.60 | −13.9 % | 0.9434 | +0.0019 | 0.9885 | +0.0015 | +30.8 % | 54.7 % | 0.060 | 2.250 | 5.55 | 303 | 318 |
| b4 | llegada | hoy recortado | 20.77 | −2.6 % | 80.27 | −13.8 % | 0.9453 | +0.0004 | 0.9893 | +0.0011 | +31.3 % | 48.1 % | 0.064 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.24 | −5.1 % | 82.82 | −11.1 % | 0.9466 | +0.0017 | 0.9892 | +0.0010 | +25.4 % | 59.6 % | 0.064 | 2.307 | 5.28 | 302 | 318 |
| b5 | llegada | hoy recortado | 20.56 | +2.9 % | 78.07 | −9.4 % | 0.9464 | −0.0001 | 0.9896 | +0.0009 | +25.8 % | 52.9 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.65 | +3.4 % | 78.92 | −8.5 % | 0.9469 | +0.0004 | 0.9893 | +0.0006 | +20.4 % | 63.7 % | 0.063 | 2.327 | 5.15 | 300 | 318 |
| b6 | llegada | hoy recortado | 20.00 | +0.5 % | 79.70 | +0.5 % | 0.9454 | −0.0005 | 0.9888 | −0.0006 | +20.9 % | 57.0 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 19.86 | −0.1 % | 81.23 | +2.4 % | 0.9452 | −0.0007 | 0.9886 | −0.0008 | +16.0 % | 67.3 % | 0.066 | 2.368 | 5.06 | 300 | 318 |
| b7 | llegada | hoy recortado | 20.76 | +5.6 % | 85.13 | +16.1 % | 0.9433 | −0.0025 | 0.9888 | −0.0011 | +16.4 % | 60.6 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.18 | +2.6 % | 81.04 | +10.6 % | 0.9445 | −0.0013 | 0.9887 | −0.0012 | +12.0 % | 70.3 % | 0.065 | 2.433 | 5.01 | 299 | 318 |
| b8 | llegada | hoy recortado | 20.18 | +3.8 % | 82.37 | +10.3 % | 0.9447 | −0.0039 | 0.9883 | −0.0014 | +12.4 % | 63.8 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.24 | +4.1 % | 79.25 | +6.1 % | 0.9449 | −0.0037 | 0.9894 | −0.0003 | +8.3 % | 73.0 % | 0.069 | 2.466 | 4.98 | 300 | 318 |
| b9 | llegada | hoy recortado | 20.04 | +5.7 % | 82.53 | +12.6 % | 0.9439 | −0.0052 | 0.9884 | −0.0013 | +8.7 % | 66.6 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.11 | +6.1 % | 83.27 | +13.6 % | 0.9452 | −0.0039 | 0.9885 | −0.0012 | +4.9 % | 75.4 % | 0.067 | 2.549 | 5.01 | 300 | 318 |
| b10 | llegada | hoy | 20.38 | +10.1 % | 80.79 | +16.1 % | 0.9444 | −0.0059 | 0.9879 | −0.0022 | +5.3 % | 69.1 % | 0.068 | – | – | – | – |
| b10 | sanada | hoy | 19.91 | +7.5 % | 80.14 | +15.1 % | 0.9457 | −0.0046 | 0.9886 | −0.0015 | +1.8 % | 77.5 % | 0.068 | 2.618 | 4.98 | 299 | 318 |
| r1 | llegada | hoy | 19.80 | +7.0 % | 80.37 | +15.5 % | 0.9452 | −0.0051 | 0.9881 | −0.0020 | +0.5 % | 73.1 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 19.28 | +4.1 % | 77.84 | +11.8 % | 0.9470 | −0.0033 | 0.9889 | −0.0012 | +3.7 % | 82.4 % | 0.069 | 3.197 | 5.87 | 304 | 318 |
| r2 | llegada | hoy | 19.80 | +6.9 % | 80.89 | +16.2 % | 0.9453 | −0.0050 | 0.9880 | −0.0021 | +2.5 % | 77.5 % | 0.068 | – | – | – | – |
| r2 | sanada | hoy | 19.86 | +7.3 % | 77.69 | +11.6 % | 0.9463 | −0.0040 | 0.9888 | −0.0013 | +5.0 % | 86.4 % | 0.068 | 3.249 | 6.01 | 304 | 318 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 705 536 | – | 2 726 274 | 1 979 262 | 0 | 53 | 31 | 29 026 |
| b2 | 5 202 664 | – | 2 655 285 | 2 547 379 | 0 | 22 | 14 | 30 482 |
| b3 | 5 693 649 | – | 2 578 166 | 3 115 483 | 0 | 14 | 10 | 31 991 |
| b4 | 6 180 030 | – | 2 498 967 | 3 681 063 | 0 | 13 | 9 | 33 562 |
| b5 | 6 664 747 | – | 2 418 804 | 4 245 943 | 0 | 11 | 7 | 35 113 |
| b6 | 7 144 172 | – | 2 338 778 | 4 805 394 | 0 | 11 | 7 | 36 802 |
| b7 | 7 620 623 | – | 2 259 952 | 5 360 671 | 0 | 11 | 7 | 38 501 |
| b8 | 8 094 828 | – | 2 181 702 | 5 913 126 | 0 | 11 | 7 | 40 269 |
| b9 | 8 565 884 | – | 2 104 708 | 6 461 176 | 0 | 11 | 7 | 42 120 |
| b10 | 9 036 178 | +1.8 % | 2 029 762 | 7 006 416 | 0 | 11 | 7 | 44 021 |
| r1 | 9 202 125 | +3.7 % | 1 616 735 | 7 585 390 | 0 | 414 | 219 | 41 910 |
| r2 | 9 319 741 | +5.0 % | 1 263 277 | 8 056 464 | 0 | 401 | 169 | 40 191 |

- **Al acabar (r2):** 3.338 ms de CPU y 5.63 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 319 741 aristas, el 86.4 % por bloques; 401 huecos; 40 191 vectores sin ninguna arista.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 4.318 | 0.111 | 0.000 | 8.53 | 40.72 | 21.14 | 23.66 | 4.09 | 721 | 537 | 0.53 | 114.1 | – |
| b2 | 3.791 | 0.094 | 0.000 | 7.35 | 34.54 | 18.66 | 19.85 | 3.97 | 616 | 466 | 0.46 | 97.2 | – |
| b3 | 3.529 | 0.085 | 0.000 | 6.75 | 31.48 | 17.41 | 17.98 | 3.91 | 563 | 431 | 0.42 | 89.1 | – |
| b4 | 3.412 | 0.079 | 0.000 | 6.38 | 29.53 | 16.62 | 16.76 | 3.86 | 530 | 409 | 0.40 | 84.1 | – |
| b5 | 3.345 | 0.075 | 0.000 | 6.13 | 28.23 | 16.09 | 15.96 | 3.83 | 508 | 394 | 0.38 | 80.8 | – |
| b6 | 3.307 | 0.073 | 0.000 | 5.95 | 27.29 | 15.71 | 15.38 | 3.80 | 492 | 383 | 0.37 | 78.5 | – |
| b7 | 3.289 | 0.070 | 0.000 | 5.82 | 26.57 | 15.42 | 14.93 | 3.78 | 480 | 375 | 0.36 | 76.7 | – |
| b8 | 3.279 | 0.068 | 0.000 | 5.72 | 26.01 | 15.19 | 14.58 | 3.76 | 471 | 369 | 0.36 | 75.4 | – |
| b9 | 3.281 | 0.067 | 0.000 | 5.64 | 25.57 | 15.02 | 14.29 | 3.75 | 464 | 364 | 0.35 | 74.3 | – |
| b10 | 3.289 | 0.066 | 0.000 | 5.57 | 25.22 | 14.88 | 14.08 | 3.74 | 458 | 360 | 0.35 | 73.4 | – |
| r1 | 3.350 | 0.067 | 0.000 | 5.60 | 25.53 | 14.95 | 14.34 | 3.75 | 462 | 362 | 0.35 | 75.2 | – |
| r2 | 3.405 | 0.067 | 0.000 | 5.63 | 25.75 | 15.02 | 14.49 | 3.76 | 465 | 364 | 0.35 | 76.1 | – |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 15 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9466 con ef 20 (−0.0034) y 0.9886 con ef 160 (−0.0020).

