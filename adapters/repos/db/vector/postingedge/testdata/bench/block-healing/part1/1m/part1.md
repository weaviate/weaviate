**1M: 990 000 vectores en 4 107 postings, 1000 queries. Parte de 495 000 vectores; 10 ráfagas de 49 500 y 20 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.679 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 32, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.122 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 8, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.410 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques | no |
| umbral 1.00, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.207 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques | no |
| umbral 0.25, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.280 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| umbral 0.50, prefiltro, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.205 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, 16 entradas, toda pérdida deja hueco | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.725 ms de CPU por vector llegado y el 86.6 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, 16 entradas, solo las aristas dejan hueco | deriva (dos medidas seguidas fuera, la segunda en r1) | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.695 ms de CPU por vector llegado y el 86.1 % de las aristas por bloques | no |

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.5:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.679 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.74 | −7.2 % | 92.31 | −25.6 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.3 % | 41.8 % | 0.053 | 2.713 | 6.17 | 144 | 249 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.98 | +0.8 % | 0.9419 | +0.0012 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.058 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.55 | −4.3 % | 87.18 | −9.4 % | 0.9445 | +0.0038 | 0.9887 | +0.0022 | +36.3 % | 48.5 % | 0.058 | 1.833 | 4.12 | 104 | 180 |
| b3 | llegada | hoy recortado | 21.47 | −2.9 % | 97.34 | −4.4 % | 0.9426 | +0.0011 | 0.9869 | −0.0001 | +36.9 % | 42.1 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.94 | −5.3 % | 91.84 | −9.8 % | 0.9444 | +0.0029 | 0.9881 | +0.0011 | +30.0 % | 54.1 % | 0.060 | 1.723 | 3.73 | 96 | 167 |
| b4 | llegada | hoy recortado | 20.80 | −2.5 % | 85.55 | −8.2 % | 0.9444 | −0.0005 | 0.9889 | +0.0007 | +30.6 % | 47.5 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 91.75 | −1.5 % | 0.9448 | −0.0001 | 0.9886 | +0.0004 | +24.4 % | 58.8 % | 0.062 | 1.723 | 3.59 | 92 | 162 |
| b5 | llegada | hoy recortado | 20.49 | +2.5 % | 83.64 | −3.0 % | 0.9454 | −0.0011 | 0.9887 | +0.0000 | +24.9 % | 52.1 % | 0.064 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.06 | +5.4 % | 91.57 | +6.2 % | 0.9449 | −0.0016 | 0.9887 | +0.0000 | +19.3 % | 62.8 % | 0.064 | 1.719 | 3.44 | 89 | 156 |
| b6 | llegada | hoy recortado | 20.51 | +3.1 % | 86.17 | +8.6 % | 0.9453 | −0.0006 | 0.9885 | −0.0009 | +19.8 % | 56.2 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.30 | +2.1 % | 85.00 | +7.2 % | 0.9449 | −0.0010 | 0.9883 | −0.0011 | +14.7 % | 66.2 % | 0.066 | 1.711 | 3.41 | 88 | 153 |
| b7 | llegada | hoy recortado | 20.74 | +5.5 % | 91.06 | +24.2 % | 0.9427 | −0.0031 | 0.9882 | −0.0017 | +15.3 % | 59.7 % | 0.066 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.22 | +7.9 % | 87.15 | +18.9 % | 0.9429 | −0.0029 | 0.9880 | −0.0019 | +10.6 % | 69.3 % | 0.066 | 1.826 | 3.43 | 88 | 156 |
| b8 | llegada | hoy recortado | 21.09 | +8.5 % | 99.06 | +32.6 % | 0.9438 | −0.0048 | 0.9870 | −0.0027 | +11.1 % | 62.8 % | 0.070 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.43 | +10.2 % | 94.11 | +26.0 % | 0.9412 | −0.0074 | 0.9861 | −0.0036 | +6.8 % | 71.9 % | 0.070 | 1.862 | 3.40 | 87 | 155 |
| b9 | llegada | hoy recortado | 21.97 | +15.9 % | 95.83 | +30.7 % | 0.9417 | −0.0074 | 0.9858 | −0.0039 | +7.3 % | 65.5 % | 0.070 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.96 | +10.6 % | 100.23 | +36.7 % | 0.9416 | −0.0075 | 0.9859 | −0.0038 | +3.4 % | 74.2 % | 0.070 | 1.914 | 3.38 | 87 | 157 |
| b10 | llegada | hoy | 21.73 | +17.4 % | 102.07 | +46.6 % | 0.9396 | −0.0107 | 0.9856 | −0.0045 | +3.9 % | 68.0 % | 0.071 | – | – | – | – |
| b10 | sanada | hoy | 21.35 | +15.3 % | 97.79 | +40.5 % | 0.9412 | −0.0091 | 0.9856 | −0.0045 | +0.2 % | 76.3 % | 0.071 | 1.985 | 3.38 | 87 | 156 |
| r1 | llegada | hoy | 22.24 | +20.1 % | 104.95 | +50.8 % | 0.9398 | −0.0105 | 0.9844 | −0.0057 | −1.2 % | 72.0 % | 0.070 | – | – | – | – |
| r1 | sanada | hoy | 21.80 | +17.7 % | 103.96 | +49.4 % | 0.9396 | −0.0107 | 0.9850 | −0.0051 | +1.9 % | 81.5 % | 0.070 | 2.428 | 4.22 | 103 | 177 |
| r2 | llegada | hoy | 22.17 | +19.7 % | 107.47 | +54.4 % | 0.9392 | −0.0111 | 0.9846 | −0.0055 | +0.7 % | 76.6 % | 0.070 | – | – | – | – |
| r2 | sanada | hoy | 21.81 | +17.8 % | 107.39 | +54.3 % | 0.9407 | −0.0096 | 0.9849 | −0.0052 | +3.1 % | 85.7 % | 0.070 | 2.437 | 4.21 | 104 | 179 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 174 | – | 2 732 044 | 1 964 130 | 0 | 439 | 189 | 29 100 |
| b2 | 5 181 357 | – | 2 668 685 | 2 512 672 | 0 | 104 | 44 | 30 632 |
| b3 | 5 658 725 | – | 2 599 694 | 3 059 031 | 0 | 54 | 26 | 32 229 |
| b4 | 6 131 144 | – | 2 528 284 | 3 602 860 | 0 | 36 | 19 | 33 920 |
| b5 | 6 600 675 | – | 2 456 370 | 4 144 305 | 0 | 24 | 11 | 35 613 |
| b6 | 7 064 713 | – | 2 384 726 | 4 679 987 | 0 | 22 | 10 | 37 422 |
| b7 | 7 526 023 | – | 2 313 418 | 5 212 605 | 0 | 19 | 10 | 39 247 |
| b8 | 7 984 086 | – | 2 243 161 | 5 740 925 | 0 | 19 | 10 | 41 186 |
| b9 | 8 439 167 | – | 2 174 343 | 6 264 824 | 0 | 16 | 7 | 43 213 |
| b10 | 8 893 056 | +0.2 % | 2 106 687 | 6 786 369 | 0 | 16 | 7 | 45 293 |
| r1 | 9 046 295 | +1.9 % | 1 676 025 | 7 370 270 | 0 | 1 996 | 1 295 | 43 363 |
| r2 | 9 153 115 | +3.1 % | 1 308 390 | 7 844 725 | 0 | 1 492 | 836 | 41 807 |

- **Al acabar (r2):** 2.679 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 153 115 aristas, el 85.7 % por bloques; 1 492 huecos; 41 807 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 113 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9424 con ef 20 (−0.0077) y 0.9868 con ef 160 (−0.0038).

**umbral 0.50, núcleo de hoy, G = 32, solo aristas al asentarse** (`0.5:hoy:32`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.122 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.72 | −7.2 % | 92.45 | −25.5 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.4 % | 41.8 % | 0.053 | 2.754 | 6.04 | 205 | 319 |
| b2 | llegada | hoy recortado | 22.08 | −1.9 % | 96.77 | +0.6 % | 0.9418 | +0.0011 | 0.9878 | +0.0013 | +44.1 % | 35.9 % | 0.058 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.64 | −3.9 % | 87.80 | −8.7 % | 0.9452 | +0.0045 | 0.9890 | +0.0025 | +36.5 % | 48.6 % | 0.058 | 2.148 | 4.59 | 161 | 287 |
| b3 | llegada | hoy recortado | 21.96 | −0.6 % | 94.65 | −7.0 % | 0.9416 | +0.0001 | 0.9872 | +0.0002 | +37.1 % | 42.2 % | 0.063 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 90.54 | −11.0 % | 0.9464 | +0.0049 | 0.9885 | +0.0015 | +30.3 % | 54.2 % | 0.063 | 2.109 | 4.33 | 152 | 276 |
| b4 | llegada | hoy recortado | 20.35 | −4.6 % | 84.32 | −9.5 % | 0.9462 | +0.0013 | 0.9890 | +0.0008 | +30.9 % | 47.7 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.30 | −4.8 % | 86.59 | −7.0 % | 0.9463 | +0.0014 | 0.9885 | +0.0003 | +24.8 % | 59.0 % | 0.062 | 2.141 | 4.26 | 149 | 272 |
| b5 | llegada | hoy recortado | 20.58 | +3.0 % | 83.24 | −3.5 % | 0.9451 | −0.0014 | 0.9891 | +0.0004 | +25.3 % | 52.3 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.67 | +3.5 % | 83.42 | −3.2 % | 0.9463 | −0.0002 | 0.9889 | +0.0002 | +19.8 % | 63.1 % | 0.063 | 2.198 | 4.17 | 148 | 269 |
| b6 | llegada | hoy recortado | 20.00 | +0.5 % | 81.01 | +2.1 % | 0.9454 | −0.0005 | 0.9884 | −0.0010 | +20.3 % | 56.4 % | 0.064 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.04 | +0.7 % | 82.39 | +3.9 % | 0.9456 | −0.0003 | 0.9885 | −0.0009 | +15.3 % | 66.6 % | 0.064 | 2.247 | 4.15 | 147 | 263 |
| b7 | llegada | hoy recortado | 20.27 | +3.1 % | 84.96 | +15.9 % | 0.9428 | −0.0030 | 0.9888 | −0.0011 | +15.8 % | 60.0 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.22 | +2.9 % | 84.51 | +15.3 % | 0.9459 | +0.0001 | 0.9884 | −0.0015 | +11.2 % | 69.6 % | 0.065 | 2.348 | 4.14 | 148 | 270 |
| b8 | llegada | hoy recortado | 20.30 | +4.4 % | 87.02 | +16.5 % | 0.9467 | −0.0019 | 0.9876 | −0.0021 | +11.6 % | 63.1 % | 0.068 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.20 | +3.9 % | 85.70 | +14.7 % | 0.9456 | −0.0030 | 0.9881 | −0.0016 | +7.4 % | 72.3 % | 0.068 | 2.424 | 4.13 | 145 | 266 |
| b9 | llegada | hoy recortado | 20.16 | +6.3 % | 89.37 | +21.9 % | 0.9446 | −0.0045 | 0.9871 | −0.0026 | +7.9 % | 65.9 % | 0.070 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.24 | +6.8 % | 89.24 | +21.7 % | 0.9448 | −0.0043 | 0.9874 | −0.0023 | +4.0 % | 74.7 % | 0.070 | 2.475 | 4.11 | 145 | 263 |
| b10 | llegada | hoy | 20.49 | +10.7 % | 89.92 | +29.2 % | 0.9440 | −0.0063 | 0.9875 | −0.0026 | +4.5 % | 68.4 % | 0.070 | – | – | – | – |
| b10 | sanada | hoy | 20.57 | +11.1 % | 88.74 | +27.5 % | 0.9441 | −0.0062 | 0.9876 | −0.0025 | +0.9 % | 76.8 % | 0.070 | 2.602 | 4.16 | 146 | 270 |
| r1 | llegada | hoy | 20.97 | +13.3 % | 89.70 | +28.9 % | 0.9444 | −0.0059 | 0.9869 | −0.0032 | −0.5 % | 72.4 % | 0.068 | – | – | – | – |
| r1 | sanada | hoy | 20.55 | +11.0 % | 90.25 | +29.7 % | 0.9444 | −0.0059 | 0.9875 | −0.0026 | +2.7 % | 81.8 % | 0.068 | 2.858 | 4.76 | 163 | 271 |
| r2 | llegada | hoy | 20.92 | +13.0 % | 91.11 | +30.9 % | 0.9441 | −0.0062 | 0.9869 | −0.0032 | +1.4 % | 77.0 % | 0.070 | – | – | – | – |
| r2 | sanada | hoy | 20.53 | +10.9 % | 91.46 | +31.4 % | 0.9446 | −0.0057 | 0.9875 | −0.0026 | +4.0 % | 86.0 % | 0.070 | 2.875 | 4.69 | 162 | 277 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 699 004 | – | 2 733 042 | 1 965 962 | 0 | 424 | 195 | 29 074 |
| b2 | 5 189 323 | – | 2 668 698 | 2 520 625 | 0 | 80 | 40 | 30 573 |
| b3 | 5 672 712 | – | 2 597 634 | 3 075 078 | 0 | 37 | 17 | 32 130 |
| b4 | 6 151 437 | – | 2 523 433 | 3 628 004 | 0 | 16 | 9 | 33 771 |
| b5 | 6 627 831 | – | 2 448 195 | 4 179 636 | 0 | 8 | 2 | 35 393 |
| b6 | 7 098 944 | – | 2 373 176 | 4 725 768 | 0 | 8 | 2 | 37 118 |
| b7 | 7 567 253 | – | 2 298 446 | 5 268 807 | 0 | 7 | 2 | 38 887 |
| b8 | 8 032 897 | – | 2 223 595 | 5 809 302 | 0 | 5 | 2 | 40 746 |
| b9 | 8 495 158 | – | 2 150 256 | 6 344 902 | 0 | 5 | 2 | 42 706 |
| b10 | 8 956 548 | +0.9 % | 2 079 075 | 6 877 473 | 0 | 5 | 2 | 44 697 |
| r1 | 9 115 008 | +2.7 % | 1 654 822 | 7 460 186 | 0 | 1 381 | 884 | 42 704 |
| r2 | 9 225 858 | +4.0 % | 1 292 414 | 7 933 444 | 0 | 1 163 | 656 | 41 104 |

- **Al acabar (r2):** 3.122 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 225 858 aristas, el 86.0 % por bloques; 1 163 huecos; 41 104 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 840 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9454 con ef 20 (−0.0047) y 0.9881 con ef 160 (−0.0025).

**umbral 0.50, núcleo de hoy, G = 8, solo aristas al asentarse** (`0.5:hoy:8`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.410 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.054 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.22 | −9.4 % | 96.36 | −22.4 % | 0.9430 | +0.0077 | 0.9882 | +0.0037 | +43.2 % | 41.8 % | 0.054 | 2.493 | 5.87 | 103 | 184 |
| b2 | llegada | hoy recortado | 22.06 | −2.1 % | 96.82 | +0.6 % | 0.9418 | +0.0011 | 0.9874 | +0.0009 | +43.9 % | 35.8 % | 0.061 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.55 | −4.3 % | 93.29 | −3.0 % | 0.9437 | +0.0030 | 0.9880 | +0.0015 | +36.0 % | 48.4 % | 0.061 | 1.600 | 3.80 | 71 | 125 |
| b3 | llegada | hoy recortado | 22.02 | −0.4 % | 97.72 | −4.0 % | 0.9414 | −0.0001 | 0.9868 | −0.0002 | +36.7 % | 42.1 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 21.37 | −3.3 % | 89.17 | −12.4 % | 0.9450 | +0.0035 | 0.9879 | +0.0009 | +29.6 % | 53.9 % | 0.060 | 1.490 | 3.40 | 65 | 114 |
| b4 | llegada | hoy recortado | 20.78 | −2.6 % | 87.04 | −6.6 % | 0.9451 | +0.0002 | 0.9885 | +0.0003 | +30.3 % | 47.4 % | 0.064 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.76 | −2.7 % | 90.16 | −3.2 % | 0.9446 | −0.0003 | 0.9878 | −0.0004 | +23.9 % | 58.6 % | 0.064 | 1.459 | 3.21 | 62 | 110 |
| b5 | llegada | hoy recortado | 20.53 | +2.7 % | 90.18 | +4.6 % | 0.9449 | −0.0016 | 0.9883 | −0.0004 | +24.5 % | 51.9 % | 0.065 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.51 | +2.7 % | 96.47 | +11.9 % | 0.9458 | −0.0007 | 0.9877 | −0.0010 | +18.7 % | 62.5 % | 0.065 | 1.452 | 3.10 | 59 | 105 |
| b6 | llegada | hoy recortado | 20.44 | +2.8 % | 93.97 | +18.5 % | 0.9449 | −0.0010 | 0.9878 | −0.0016 | +19.3 % | 55.9 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.84 | +4.8 % | 92.10 | +16.1 % | 0.9431 | −0.0028 | 0.9874 | −0.0020 | +14.1 % | 65.9 % | 0.066 | 1.486 | 3.06 | 59 | 106 |
| b7 | llegada | hoy recortado | 21.25 | +8.1 % | 95.46 | +30.2 % | 0.9416 | −0.0042 | 0.9876 | −0.0023 | +14.7 % | 59.3 % | 0.067 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.08 | +7.2 % | 96.32 | +31.4 % | 0.9427 | −0.0031 | 0.9870 | −0.0029 | +9.9 % | 68.9 % | 0.067 | 1.514 | 3.05 | 58 | 105 |
| b8 | llegada | hoy recortado | 21.02 | +8.1 % | 98.48 | +31.8 % | 0.9430 | −0.0056 | 0.9867 | −0.0030 | +10.5 % | 62.4 % | 0.066 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.42 | +10.2 % | 107.31 | +43.6 % | 0.9418 | −0.0068 | 0.9854 | −0.0043 | +6.1 % | 71.5 % | 0.066 | 1.570 | 3.02 | 58 | 105 |
| b9 | llegada | hoy recortado | 21.90 | +15.5 % | 106.79 | +45.6 % | 0.9406 | −0.0085 | 0.9848 | −0.0049 | +6.7 % | 65.1 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.45 | +13.2 % | 111.53 | +52.1 % | 0.9407 | −0.0084 | 0.9843 | −0.0054 | +2.6 % | 73.8 % | 0.067 | 1.598 | 2.99 | 58 | 105 |
| b10 | llegada | hoy | 21.62 | +16.8 % | 118.82 | +70.7 % | 0.9385 | −0.0118 | 0.9838 | −0.0063 | +3.2 % | 67.5 % | 0.068 | – | – | – | – |
| b10 | sanada | hoy | 21.58 | +16.6 % | 114.51 | +64.5 % | 0.9387 | −0.0116 | 0.9839 | −0.0062 | −0.6 % | 75.9 % | 0.068 | 1.648 | 2.99 | 57 | 105 |
| r1 | llegada | hoy | 22.66 | +22.4 % | 120.51 | +73.1 % | 0.9380 | −0.0123 | 0.9828 | −0.0073 | −1.9 % | 71.6 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 21.20 | +14.5 % | 115.06 | +65.3 % | 0.9384 | −0.0119 | 0.9837 | −0.0064 | +1.1 % | 81.1 % | 0.069 | 2.138 | 3.88 | 72 | 129 |
| r2 | llegada | hoy | 22.53 | +21.7 % | 117.60 | +69.0 % | 0.9368 | −0.0135 | 0.9832 | −0.0069 | −0.1 % | 76.3 % | 0.069 | – | – | – | – |
| r2 | sanada | hoy | 21.65 | +16.9 % | 119.37 | +71.5 % | 0.9381 | −0.0122 | 0.9830 | −0.0071 | +2.3 % | 85.4 % | 0.069 | 2.188 | 3.94 | 73 | 129 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 692 447 | – | 2 731 107 | 1 961 340 | 0 | 586 | 241 | 29 136 |
| b2 | 5 172 029 | – | 2 668 273 | 2 503 756 | 0 | 133 | 63 | 30 737 |
| b3 | 5 643 084 | – | 2 600 908 | 3 042 176 | 0 | 67 | 32 | 32 386 |
| b4 | 6 108 764 | – | 2 532 008 | 3 576 756 | 0 | 47 | 25 | 34 170 |
| b5 | 6 571 104 | – | 2 462 643 | 4 108 461 | 0 | 37 | 19 | 35 942 |
| b6 | 7 027 812 | – | 2 394 109 | 4 633 703 | 0 | 29 | 14 | 37 856 |
| b7 | 7 481 358 | – | 2 326 555 | 5 154 803 | 0 | 23 | 13 | 39 803 |
| b8 | 7 931 460 | – | 2 259 895 | 5 671 565 | 0 | 23 | 13 | 41 843 |
| b9 | 8 378 539 | – | 2 194 222 | 6 184 317 | 0 | 19 | 10 | 43 985 |
| b10 | 8 824 281 | −0.6 % | 2 130 134 | 6 694 147 | 0 | 19 | 10 | 46 162 |
| r1 | 8 972 615 | +1.1 % | 1 693 567 | 7 279 048 | 0 | 2 086 | 1 352 | 44 299 |
| r2 | 9 074 329 | +2.3 % | 1 321 624 | 7 752 705 | 0 | 1 927 | 1 075 | 42 836 |

- **Al acabar (r2):** 2.410 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 074 329 aristas, el 85.4 % por bloques; 1 927 huecos; 42 836 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 10 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9397 con ef 20 (−0.0104) y 0.9856 con ef 160 (−0.0049).

**umbral 1.00, núcleo de hoy, G = 16, solo aristas al asentarse** (`1.0:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.207 ms de CPU por vector llegado y el 85.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.054 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.14 | −9.7 % | 92.09 | −25.8 % | 0.9432 | +0.0079 | 0.9880 | +0.0035 | +43.2 % | 41.7 % | 0.054 | 2.052 | 4.57 | 112 | 191 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 97.44 | +1.3 % | 0.9418 | +0.0011 | 0.9876 | +0.0011 | +43.9 % | 35.8 % | 0.058 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.61 | −4.1 % | 93.15 | −3.2 % | 0.9437 | +0.0030 | 0.9885 | +0.0020 | +36.1 % | 48.3 % | 0.058 | 1.373 | 3.06 | 81 | 137 |
| b3 | llegada | hoy recortado | 22.52 | +1.9 % | 102.23 | +0.4 % | 0.9412 | −0.0003 | 0.9870 | +0.0000 | +36.7 % | 41.9 % | 0.061 | – | – | – | – |
| b3 | sanada | hoy recortado | 21.43 | −3.0 % | 91.77 | −9.8 % | 0.9446 | +0.0031 | 0.9881 | +0.0011 | +29.7 % | 53.8 % | 0.061 | 1.312 | 2.82 | 76 | 131 |
| b4 | llegada | hoy recortado | 21.30 | −0.1 % | 86.14 | −7.5 % | 0.9442 | −0.0007 | 0.9888 | +0.0006 | +30.4 % | 47.2 % | 0.065 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.67 | −3.1 % | 93.00 | −0.2 % | 0.9442 | −0.0007 | 0.9884 | +0.0002 | +24.0 % | 58.4 % | 0.065 | 1.315 | 2.73 | 73 | 124 |
| b5 | llegada | hoy recortado | 21.00 | +5.1 % | 88.14 | +2.2 % | 0.9447 | −0.0018 | 0.9888 | +0.0001 | +24.6 % | 51.8 % | 0.062 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.96 | +4.9 % | 97.25 | +12.8 % | 0.9447 | −0.0018 | 0.9877 | −0.0010 | +18.9 % | 62.4 % | 0.062 | 1.332 | 2.67 | 72 | 123 |
| b6 | llegada | hoy recortado | 20.94 | +5.3 % | 94.26 | +18.8 % | 0.9439 | −0.0020 | 0.9876 | −0.0018 | +19.5 % | 55.8 % | 0.063 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.84 | +4.8 % | 94.76 | +19.5 % | 0.9440 | −0.0019 | 0.9875 | −0.0019 | +14.3 % | 65.8 % | 0.063 | 1.356 | 2.65 | 72 | 122 |
| b7 | llegada | hoy recortado | 21.17 | +7.7 % | 97.35 | +32.8 % | 0.9424 | −0.0034 | 0.9875 | −0.0024 | +14.9 % | 59.2 % | 0.066 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.08 | +7.2 % | 93.98 | +28.2 % | 0.9423 | −0.0035 | 0.9876 | −0.0023 | +10.1 % | 68.8 % | 0.066 | 1.403 | 2.65 | 71 | 122 |
| b8 | llegada | hoy recortado | 21.03 | +8.1 % | 101.40 | +35.7 % | 0.9428 | −0.0058 | 0.9868 | −0.0029 | +10.7 % | 62.3 % | 0.065 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.12 | +8.6 % | 107.15 | +43.4 % | 0.9411 | −0.0075 | 0.9859 | −0.0038 | +6.3 % | 71.4 % | 0.065 | 1.430 | 2.62 | 71 | 122 |
| b9 | llegada | hoy recortado | 21.89 | +15.5 % | 109.57 | +49.4 % | 0.9398 | −0.0093 | 0.9848 | −0.0049 | +6.9 % | 65.1 % | 0.070 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.43 | +13.1 % | 110.47 | +50.6 % | 0.9409 | −0.0082 | 0.9848 | −0.0049 | +2.8 % | 73.7 % | 0.070 | 1.471 | 2.61 | 71 | 121 |
| b10 | llegada | hoy | 21.78 | +17.6 % | 109.87 | +57.8 % | 0.9391 | −0.0112 | 0.9843 | −0.0058 | +3.4 % | 67.5 % | 0.068 | – | – | – | – |
| b10 | sanada | hoy | 21.77 | +17.6 % | 109.42 | +57.2 % | 0.9392 | −0.0111 | 0.9841 | −0.0060 | −0.3 % | 75.8 % | 0.068 | 1.496 | 2.60 | 71 | 122 |
| r1 | llegada | hoy | 22.30 | +20.5 % | 116.96 | +68.0 % | 0.9378 | −0.0125 | 0.9829 | −0.0072 | −1.8 % | 71.5 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 21.81 | +17.8 % | 116.24 | +67.0 % | 0.9381 | −0.0122 | 0.9837 | −0.0064 | +1.3 % | 81.1 % | 0.069 | 1.831 | 3.20 | 83 | 136 |
| r2 | llegada | hoy | 22.15 | +19.6 % | 115.48 | +65.9 % | 0.9376 | −0.0127 | 0.9840 | −0.0061 | +0.0 % | 76.3 % | 0.069 | – | – | – | – |
| r2 | sanada | hoy | 21.72 | +17.3 % | 118.84 | +70.7 % | 0.9379 | −0.0124 | 0.9835 | −0.0066 | +2.5 % | 85.4 % | 0.069 | 1.832 | 3.17 | 82 | 135 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 692 211 | – | 2 735 275 | 1 956 936 | 0 | 982 | 421 | 29 121 |
| b2 | 5 173 004 | – | 2 675 877 | 2 497 127 | 0 | 231 | 110 | 30 689 |
| b3 | 5 645 747 | – | 2 610 940 | 3 034 807 | 0 | 98 | 46 | 32 310 |
| b4 | 6 113 339 | – | 2 543 157 | 3 570 182 | 0 | 62 | 31 | 34 050 |
| b5 | 6 578 147 | – | 2 474 302 | 4 103 845 | 0 | 39 | 21 | 35 775 |
| b6 | 7 037 427 | – | 2 406 043 | 4 631 384 | 0 | 33 | 17 | 37 608 |
| b7 | 7 493 502 | – | 2 337 827 | 5 155 675 | 0 | 28 | 15 | 39 499 |
| b8 | 7 946 406 | – | 2 270 621 | 5 675 785 | 0 | 25 | 13 | 41 478 |
| b9 | 8 396 466 | – | 2 204 329 | 6 192 137 | 0 | 21 | 11 | 43 561 |
| b10 | 8 845 232 | −0.3 % | 2 139 140 | 6 706 092 | 0 | 20 | 10 | 45 682 |
| r1 | 8 993 129 | +1.3 % | 1 700 654 | 7 292 475 | 0 | 3 426 | 2 267 | 43 811 |
| r2 | 9 095 809 | +2.5 % | 1 326 840 | 7 768 969 | 0 | 3 082 | 1 803 | 42 309 |

- **Al acabar (r2):** 2.207 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 095 809 aristas, el 85.4 % por bloques; 3 082 huecos; 42 309 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 17 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9407 con ef 20 (−0.0093) y 0.9857 con ef 160 (−0.0049).

**umbral 0.25, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.25:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.280 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 93.38 | −24.8 % | 0.9436 | +0.0083 | 0.9877 | +0.0032 | +43.4 % | 41.9 % | 0.052 | 3.442 | 8.08 | 182 | 315 |
| b2 | llegada | hoy recortado | 22.07 | −2.0 % | 96.92 | +0.7 % | 0.9420 | +0.0013 | 0.9875 | +0.0010 | +44.1 % | 35.9 % | 0.059 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.06 | −6.5 % | 89.25 | −7.2 % | 0.9456 | +0.0049 | 0.9889 | +0.0024 | +36.5 % | 48.7 % | 0.059 | 2.433 | 5.54 | 131 | 235 |
| b3 | llegada | hoy recortado | 21.37 | −3.3 % | 95.07 | −6.6 % | 0.9435 | +0.0020 | 0.9870 | +0.0000 | +37.1 % | 42.3 % | 0.061 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.98 | −5.1 % | 91.75 | −9.9 % | 0.9448 | +0.0033 | 0.9881 | +0.0011 | +30.2 % | 54.3 % | 0.061 | 2.280 | 4.95 | 121 | 217 |
| b4 | llegada | hoy recortado | 20.90 | −2.0 % | 84.88 | −8.9 % | 0.9460 | +0.0011 | 0.9890 | +0.0008 | +30.8 % | 47.7 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.78 | −2.6 % | 88.58 | −4.9 % | 0.9456 | +0.0007 | 0.9887 | +0.0005 | +24.7 % | 59.1 % | 0.062 | 2.243 | 4.71 | 115 | 206 |
| b5 | llegada | hoy recortado | 20.48 | +2.5 % | 81.49 | −5.5 % | 0.9454 | −0.0011 | 0.9891 | +0.0004 | +25.1 % | 52.4 % | 0.064 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.58 | +3.0 % | 81.95 | −4.9 % | 0.9460 | −0.0005 | 0.9887 | +0.0000 | +19.6 % | 63.1 % | 0.064 | 2.243 | 4.51 | 110 | 198 |
| b6 | llegada | hoy recortado | 19.97 | +0.4 % | 81.30 | +2.5 % | 0.9461 | +0.0002 | 0.9885 | −0.0009 | +20.1 % | 56.5 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 19.91 | +0.1 % | 85.30 | +7.6 % | 0.9467 | +0.0008 | 0.9882 | −0.0012 | +15.1 % | 66.6 % | 0.066 | 2.283 | 4.49 | 111 | 198 |
| b7 | llegada | hoy recortado | 20.79 | +5.7 % | 90.63 | +23.7 % | 0.9433 | −0.0025 | 0.9886 | −0.0013 | +15.6 % | 60.0 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.69 | +5.2 % | 87.38 | +19.2 % | 0.9443 | −0.0015 | 0.9882 | −0.0017 | +11.0 % | 69.7 % | 0.065 | 2.371 | 4.50 | 109 | 199 |
| b8 | llegada | hoy recortado | 20.62 | +6.1 % | 90.46 | +21.1 % | 0.9446 | −0.0040 | 0.9873 | −0.0024 | +11.5 % | 63.1 % | 0.068 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.21 | +9.1 % | 90.59 | +21.3 % | 0.9434 | −0.0052 | 0.9874 | −0.0023 | +7.2 % | 72.3 % | 0.068 | 2.423 | 4.45 | 109 | 200 |
| b9 | llegada | hoy recortado | 21.13 | +11.5 % | 88.33 | +20.5 % | 0.9428 | −0.0063 | 0.9866 | −0.0031 | +7.7 % | 65.9 % | 0.068 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.63 | +8.8 % | 92.85 | +26.6 % | 0.9434 | −0.0057 | 0.9866 | −0.0031 | +3.8 % | 74.7 % | 0.068 | 2.464 | 4.41 | 109 | 199 |
| b10 | llegada | hoy | 20.99 | +13.4 % | 94.34 | +35.5 % | 0.9420 | −0.0083 | 0.9861 | −0.0040 | +4.3 % | 68.4 % | 0.071 | – | – | – | – |
| b10 | sanada | hoy | 20.93 | +13.1 % | 90.48 | +30.0 % | 0.9427 | −0.0076 | 0.9862 | −0.0039 | +0.7 % | 76.7 % | 0.071 | 2.577 | 4.47 | 109 | 201 |
| r1 | llegada | hoy | 21.35 | +15.3 % | 96.25 | +38.3 % | 0.9429 | −0.0074 | 0.9847 | −0.0054 | −0.7 % | 72.3 % | 0.071 | – | – | – | – |
| r1 | sanada | hoy | 20.89 | +12.9 % | 90.49 | +30.0 % | 0.9424 | −0.0079 | 0.9864 | −0.0037 | +2.4 % | 81.8 % | 0.071 | 3.141 | 5.56 | 130 | 227 |
| r2 | llegada | hoy | 21.35 | +15.3 % | 95.64 | +37.4 % | 0.9420 | −0.0083 | 0.9858 | −0.0043 | +1.2 % | 76.9 % | 0.070 | – | – | – | – |
| r2 | sanada | hoy | 20.92 | +13.0 % | 96.08 | +38.0 % | 0.9429 | −0.0074 | 0.9859 | −0.0042 | +3.7 % | 86.0 % | 0.070 | 3.186 | 5.59 | 130 | 231 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 698 868 | – | 2 729 674 | 1 969 194 | 0 | 217 | 99 | 29 081 |
| b2 | 5 187 720 | – | 2 662 721 | 2 524 999 | 0 | 37 | 17 | 30 593 |
| b3 | 5 669 012 | – | 2 590 159 | 3 078 853 | 0 | 22 | 10 | 32 172 |
| b4 | 6 145 387 | – | 2 515 418 | 3 629 969 | 0 | 18 | 9 | 33 838 |
| b5 | 6 619 150 | – | 2 440 325 | 4 178 825 | 0 | 13 | 8 | 35 494 |
| b6 | 7 087 457 | – | 2 365 638 | 4 721 819 | 0 | 12 | 7 | 37 271 |
| b7 | 7 552 951 | – | 2 291 510 | 5 261 441 | 0 | 10 | 6 | 39 072 |
| b8 | 8 015 370 | – | 2 218 794 | 5 796 576 | 0 | 9 | 6 | 40 974 |
| b9 | 8 474 784 | – | 2 147 496 | 6 327 288 | 0 | 8 | 5 | 42 964 |
| b10 | 8 933 162 | +0.7 % | 2 077 911 | 6 855 251 | 0 | 8 | 5 | 44 998 |
| r1 | 9 090 726 | +2.4 % | 1 654 102 | 7 436 624 | 0 | 1 008 | 633 | 43 011 |
| r2 | 9 200 270 | +3.7 % | 1 292 006 | 7 908 264 | 0 | 847 | 438 | 41 427 |

- **Al acabar (r2):** 3.280 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 200 270 aristas, el 86.0 % por bloques; 847 huecos; 41 427 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 503 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9437 con ef 20 (−0.0064) y 0.9874 con ef 160 (−0.0031).

**umbral 0.50, prefiltro, G = 16, solo aristas al asentarse** (`0.5:cc:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.205 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.75 | −7.1 % | 92.44 | −25.5 % | 0.9427 | +0.0074 | 0.9879 | +0.0034 | +43.3 % | 42.0 % | 0.052 | 1.854 | 5.71 | 134 | 234 |
| b2 | llegada | hoy recortado | 22.01 | −2.3 % | 96.94 | +0.8 % | 0.9408 | +0.0001 | 0.9875 | +0.0010 | +44.0 % | 36.0 % | 0.057 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.57 | −4.2 % | 87.00 | −9.6 % | 0.9435 | +0.0028 | 0.9884 | +0.0019 | +36.3 % | 48.8 % | 0.057 | 1.355 | 4.05 | 102 | 179 |
| b3 | llegada | hoy recortado | 22.57 | +2.1 % | 97.46 | −4.2 % | 0.9413 | −0.0002 | 0.9872 | +0.0002 | +36.9 % | 42.4 % | 0.062 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.93 | −5.3 % | 93.44 | −8.2 % | 0.9442 | +0.0027 | 0.9881 | +0.0011 | +29.9 % | 54.5 % | 0.062 | 1.304 | 3.70 | 95 | 168 |
| b4 | llegada | hoy recortado | 20.79 | −2.5 % | 85.84 | −7.8 % | 0.9449 | +0.0000 | 0.9888 | +0.0006 | +30.6 % | 47.9 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.75 | −2.7 % | 94.20 | +1.1 % | 0.9446 | −0.0003 | 0.9882 | +0.0000 | +24.3 % | 59.2 % | 0.062 | 1.314 | 3.57 | 91 | 160 |
| b5 | llegada | hoy recortado | 20.48 | +2.5 % | 88.32 | +2.4 % | 0.9449 | −0.0016 | 0.9888 | +0.0001 | +24.8 % | 52.5 % | 0.066 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.12 | +5.7 % | 89.72 | +4.1 % | 0.9448 | −0.0017 | 0.9881 | −0.0006 | +19.2 % | 63.3 % | 0.066 | 1.337 | 3.45 | 89 | 156 |
| b6 | llegada | hoy recortado | 20.50 | +3.1 % | 88.59 | +11.7 % | 0.9449 | −0.0010 | 0.9878 | −0.0016 | +19.8 % | 56.6 % | 0.067 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.37 | +2.4 % | 89.05 | +12.3 % | 0.9448 | −0.0011 | 0.9876 | −0.0018 | +14.7 % | 66.8 % | 0.067 | 1.368 | 3.41 | 88 | 156 |
| b7 | llegada | hoy recortado | 20.78 | +5.7 % | 92.29 | +25.9 % | 0.9420 | −0.0038 | 0.9882 | −0.0017 | +15.2 % | 60.1 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.19 | +7.8 % | 92.49 | +26.2 % | 0.9427 | −0.0031 | 0.9874 | −0.0025 | +10.5 % | 69.8 % | 0.065 | 1.435 | 3.44 | 89 | 157 |
| b8 | llegada | hoy recortado | 21.09 | +8.5 % | 98.41 | +31.7 % | 0.9439 | −0.0047 | 0.9866 | −0.0031 | +11.1 % | 63.2 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.11 | +8.6 % | 92.36 | +23.6 % | 0.9421 | −0.0065 | 0.9858 | −0.0039 | +6.8 % | 72.4 % | 0.069 | 1.459 | 3.39 | 87 | 157 |
| b9 | llegada | hoy recortado | 21.53 | +13.6 % | 100.36 | +36.9 % | 0.9422 | −0.0069 | 0.9849 | −0.0048 | +7.3 % | 66.0 % | 0.070 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.99 | +10.7 % | 104.47 | +42.5 % | 0.9417 | −0.0074 | 0.9852 | −0.0045 | +3.3 % | 74.7 % | 0.070 | 1.521 | 3.41 | 89 | 155 |
| b10 | llegada | hoy | 21.78 | +17.6 % | 103.32 | +48.4 % | 0.9396 | −0.0107 | 0.9851 | −0.0050 | +3.8 % | 68.4 % | 0.069 | – | – | – | – |
| b10 | sanada | hoy | 21.47 | +15.9 % | 98.52 | +41.5 % | 0.9398 | −0.0105 | 0.9852 | −0.0049 | +0.2 % | 76.8 % | 0.069 | 1.577 | 3.40 | 88 | 156 |
| r1 | llegada | hoy | 21.86 | +18.1 % | 104.90 | +50.7 % | 0.9396 | −0.0107 | 0.9843 | −0.0058 | −1.1 % | 72.3 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 21.89 | +18.2 % | 111.39 | +60.0 % | 0.9394 | −0.0109 | 0.9848 | −0.0053 | +1.9 % | 81.8 % | 0.069 | 1.815 | 4.00 | 99 | 170 |
| r2 | llegada | hoy | 22.21 | +19.9 % | 112.49 | +61.6 % | 0.9399 | −0.0104 | 0.9845 | −0.0056 | +0.7 % | 76.9 % | 0.070 | – | – | – | – |
| r2 | sanada | hoy | 21.27 | +14.9 % | 110.30 | +58.5 % | 0.9406 | −0.0097 | 0.9845 | −0.0056 | +3.1 % | 86.0 % | 0.070 | 1.839 | 4.00 | 99 | 171 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 695 529 | – | 2 723 527 | 1 972 002 | 0 | 26 | 15 | 29 100 |
| b2 | 5 179 898 | – | 2 651 893 | 2 528 005 | 0 | 2 | 1 | 30 663 |
| b3 | 5 656 954 | – | 2 576 090 | 3 080 864 | 0 | 1 | 1 | 32 264 |
| b4 | 6 129 152 | – | 2 499 214 | 3 629 938 | 0 | 1 | 1 | 33 954 |
| b5 | 6 598 703 | – | 2 422 916 | 4 175 787 | 0 | 0 | 0 | 35 643 |
| b6 | 7 062 511 | – | 2 348 143 | 4 714 368 | 0 | 0 | 0 | 37 458 |
| b7 | 7 523 739 | – | 2 274 705 | 5 249 034 | 0 | 0 | 0 | 39 295 |
| b8 | 7 981 808 | – | 2 203 137 | 5 778 671 | 0 | 0 | 0 | 41 233 |
| b9 | 8 436 934 | – | 2 133 102 | 6 303 832 | 0 | 0 | 0 | 43 258 |
| b10 | 8 890 779 | +0.2 % | 2 064 792 | 6 825 987 | 0 | 0 | 0 | 45 347 |
| r1 | 9 044 926 | +1.9 % | 1 644 451 | 7 400 475 | 0 | 214 | 141 | 43 418 |
| r2 | 9 150 514 | +3.1 % | 1 284 817 | 7 865 697 | 0 | 87 | 47 | 41 891 |

- **Al acabar (r2):** 2.205 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 150 514 aristas, el 86.0 % por bloques; 87 huecos; 41 891 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 79 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9422 con ef 20 (−0.0079) y 0.9866 con ef 160 (−0.0039).

**umbral 0.50, núcleo de hoy, G = 16, 16 entradas, toda pérdida deja hueco** (`0.5:hoy:16:held16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.725 ms de CPU por vector llegado y el 86.6 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.74 | −7.2 % | 92.31 | −25.6 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.4 % | 41.8 % | 0.053 | 2.717 | 6.17 | 144 | 249 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.98 | +0.8 % | 0.9419 | +0.0012 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.061 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.54 | −4.4 % | 85.56 | −11.1 % | 0.9445 | +0.0038 | 0.9888 | +0.0023 | +36.5 % | 48.6 % | 0.061 | 1.838 | 4.12 | 104 | 180 |
| b3 | llegada | hoy recortado | 21.44 | −3.0 % | 97.07 | −4.6 % | 0.9426 | +0.0011 | 0.9870 | +0.0000 | +37.1 % | 42.2 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.93 | −5.3 % | 91.42 | −10.2 % | 0.9444 | +0.0029 | 0.9882 | +0.0012 | +30.5 % | 54.3 % | 0.060 | 1.703 | 3.75 | 96 | 168 |
| b4 | llegada | hoy recortado | 20.79 | −2.6 % | 85.54 | −8.2 % | 0.9447 | −0.0002 | 0.9888 | +0.0006 | +31.1 % | 47.7 % | 0.064 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 88.50 | −5.0 % | 0.9448 | −0.0001 | 0.9887 | +0.0005 | +25.3 % | 59.1 % | 0.064 | 1.722 | 3.58 | 91 | 160 |
| b5 | llegada | hoy recortado | 20.51 | +2.6 % | 83.81 | −2.8 % | 0.9451 | −0.0014 | 0.9888 | +0.0001 | +25.7 % | 52.4 % | 0.066 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.13 | +5.8 % | 90.48 | +4.9 % | 0.9451 | −0.0014 | 0.9885 | −0.0002 | +20.6 % | 63.2 % | 0.066 | 1.728 | 3.45 | 89 | 158 |
| b6 | llegada | hoy recortado | 20.52 | +3.2 % | 86.61 | +9.2 % | 0.9450 | −0.0009 | 0.9884 | −0.0010 | +21.0 % | 56.6 % | 0.067 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.32 | +2.2 % | 84.71 | +6.8 % | 0.9446 | −0.0013 | 0.9883 | −0.0011 | +16.4 % | 66.8 % | 0.067 | 1.776 | 3.44 | 90 | 159 |
| b7 | llegada | hoy recortado | 20.70 | +5.3 % | 91.31 | +24.6 % | 0.9422 | −0.0036 | 0.9885 | −0.0014 | +16.8 % | 60.2 % | 0.068 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.17 | +7.7 % | 80.75 | +10.2 % | 0.9429 | −0.0029 | 0.9884 | −0.0015 | +12.7 % | 69.8 % | 0.068 | 1.802 | 3.44 | 89 | 157 |
| b8 | llegada | hoy recortado | 21.08 | +8.4 % | 92.19 | +23.4 % | 0.9437 | −0.0049 | 0.9873 | −0.0024 | +13.0 % | 63.4 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.06 | +8.3 % | 94.87 | +27.0 % | 0.9420 | −0.0066 | 0.9867 | −0.0030 | +9.2 % | 72.5 % | 0.069 | 1.817 | 3.40 | 87 | 154 |
| b9 | llegada | hoy recortado | 20.93 | +10.4 % | 93.48 | +27.5 % | 0.9423 | −0.0068 | 0.9854 | −0.0043 | +9.5 % | 66.2 % | 0.069 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.08 | +11.2 % | 101.77 | +38.8 % | 0.9419 | −0.0072 | 0.9857 | −0.0040 | +6.1 % | 74.9 % | 0.069 | 1.926 | 3.41 | 88 | 157 |
| b10 | llegada | hoy | 21.50 | +16.1 % | 103.62 | +48.9 % | 0.9405 | −0.0098 | 0.9854 | −0.0047 | +6.4 % | 68.7 % | 0.070 | – | – | – | – |
| b10 | sanada | hoy | 20.89 | +12.9 % | 103.58 | +48.8 % | 0.9420 | −0.0083 | 0.9852 | −0.0049 | +3.3 % | 77.0 % | 0.070 | 1.989 | 3.40 | 88 | 156 |
| r1 | llegada | hoy | 21.94 | +18.5 % | 105.12 | +51.0 % | 0.9413 | −0.0090 | 0.9844 | −0.0057 | +1.7 % | 72.8 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 21.52 | +16.2 % | 103.63 | +48.9 % | 0.9415 | −0.0088 | 0.9852 | −0.0049 | +6.9 % | 82.3 % | 0.069 | 2.643 | 4.62 | 111 | 184 |
| r2 | llegada | hoy | 21.81 | +17.8 % | 104.21 | +49.7 % | 0.9413 | −0.0090 | 0.9850 | −0.0051 | +5.5 % | 77.6 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 20.86 | +12.7 % | 103.13 | +48.2 % | 0.9417 | −0.0086 | 0.9856 | −0.0045 | +10.3 % | 86.6 % | 0.071 | 2.758 | 4.76 | 114 | 189 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 284 | – | 2 732 044 | 1 964 240 | 299 634 | 439 | 189 | 29 100 |
| b2 | 5 189 906 | – | 2 668 672 | 2 521 234 | 598 347 | 104 | 45 | 30 557 |
| b3 | 5 683 179 | – | 2 599 561 | 3 083 618 | 897 125 | 53 | 24 | 32 035 |
| b4 | 6 177 548 | – | 2 528 239 | 3 649 309 | 1 194 769 | 40 | 20 | 33 579 |
| b5 | 6 674 591 | – | 2 456 116 | 4 218 475 | 1 489 740 | 26 | 12 | 35 015 |
| b6 | 7 170 717 | – | 2 384 247 | 4 786 470 | 1 785 617 | 23 | 10 | 36 627 |
| b7 | 7 668 025 | – | 2 312 969 | 5 355 056 | 2 080 315 | 17 | 9 | 38 184 |
| b8 | 8 165 294 | – | 2 242 842 | 5 922 452 | 2 375 046 | 17 | 9 | 39 835 |
| b9 | 8 663 235 | – | 2 173 835 | 6 489 400 | 2 669 107 | 15 | 7 | 41 543 |
| b10 | 9 162 416 | +3.3 % | 2 106 306 | 7 056 110 | 2 961 926 | 15 | 7 | 43 304 |
| r1 | 9 482 115 | +6.9 % | 1 675 622 | 7 806 493 | 3 066 485 | 2 151 | 1 423 | 31 464 |
| r2 | 9 786 805 | +10.3 % | 1 308 074 | 8 478 731 | 3 165 698 | 1 710 | 996 | 24 987 |

- **Al acabar (r2):** 2.725 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 786 805 aristas, el 86.6 % por bloques; 1 710 huecos; 24 987 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 134 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9432 con ef 20 (−0.0069) y 0.9870 con ef 160 (−0.0035).

**umbral 0.50, núcleo de hoy, G = 16, 16 entradas, solo las aristas dejan hueco** (`0.5:hoy:16:edgeholes`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.695 ms de CPU por vector llegado y el 86.1 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.054 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.74 | −7.2 % | 92.31 | −25.6 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.4 % | 41.8 % | 0.054 | 2.721 | 6.17 | 144 | 249 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.98 | +0.8 % | 0.9419 | +0.0012 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.059 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.54 | −4.4 % | 85.56 | −11.1 % | 0.9445 | +0.0038 | 0.9888 | +0.0023 | +36.5 % | 48.6 % | 0.059 | 1.843 | 4.12 | 104 | 180 |
| b3 | llegada | hoy recortado | 21.44 | −3.0 % | 97.07 | −4.6 % | 0.9426 | +0.0011 | 0.9870 | +0.0000 | +37.1 % | 42.2 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.93 | −5.3 % | 91.42 | −10.2 % | 0.9444 | +0.0029 | 0.9882 | +0.0012 | +30.5 % | 54.3 % | 0.060 | 1.735 | 3.75 | 96 | 168 |
| b4 | llegada | hoy recortado | 20.79 | −2.6 % | 85.54 | −8.2 % | 0.9447 | −0.0002 | 0.9888 | +0.0006 | +31.1 % | 47.7 % | 0.063 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 88.50 | −5.0 % | 0.9448 | −0.0001 | 0.9887 | +0.0005 | +25.3 % | 59.1 % | 0.063 | 1.723 | 3.58 | 91 | 160 |
| b5 | llegada | hoy recortado | 20.51 | +2.6 % | 83.81 | −2.8 % | 0.9451 | −0.0014 | 0.9888 | +0.0001 | +25.7 % | 52.4 % | 0.064 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.13 | +5.8 % | 90.48 | +4.9 % | 0.9451 | −0.0014 | 0.9885 | −0.0002 | +20.6 % | 63.2 % | 0.064 | 1.732 | 3.45 | 89 | 158 |
| b6 | llegada | hoy recortado | 20.52 | +3.2 % | 86.61 | +9.2 % | 0.9450 | −0.0009 | 0.9884 | −0.0010 | +21.0 % | 56.6 % | 0.067 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.32 | +2.2 % | 84.71 | +6.8 % | 0.9446 | −0.0013 | 0.9883 | −0.0011 | +16.4 % | 66.8 % | 0.067 | 1.777 | 3.44 | 90 | 159 |
| b7 | llegada | hoy recortado | 20.70 | +5.3 % | 91.31 | +24.6 % | 0.9422 | −0.0036 | 0.9885 | −0.0014 | +16.8 % | 60.2 % | 0.068 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.17 | +7.7 % | 80.75 | +10.2 % | 0.9429 | −0.0029 | 0.9884 | −0.0015 | +12.7 % | 69.8 % | 0.068 | 1.843 | 3.44 | 89 | 157 |
| b8 | llegada | hoy recortado | 21.08 | +8.4 % | 92.19 | +23.4 % | 0.9437 | −0.0049 | 0.9873 | −0.0024 | +13.0 % | 63.4 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.06 | +8.3 % | 94.87 | +27.0 % | 0.9420 | −0.0066 | 0.9867 | −0.0030 | +9.2 % | 72.5 % | 0.069 | 1.859 | 3.40 | 87 | 154 |
| b9 | llegada | hoy recortado | 20.93 | +10.4 % | 93.48 | +27.5 % | 0.9423 | −0.0068 | 0.9854 | −0.0043 | +9.5 % | 66.2 % | 0.070 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.08 | +11.2 % | 101.77 | +38.8 % | 0.9419 | −0.0072 | 0.9857 | −0.0040 | +6.1 % | 74.9 % | 0.070 | 1.930 | 3.41 | 88 | 157 |
| b10 | llegada | hoy | 21.50 | +16.1 % | 103.62 | +48.9 % | 0.9405 | −0.0098 | 0.9854 | −0.0047 | +6.4 % | 68.7 % | 0.070 | – | – | – | – |
| b10 | sanada | hoy | 20.89 | +12.9 % | 103.58 | +48.8 % | 0.9420 | −0.0083 | 0.9852 | −0.0049 | +3.3 % | 77.0 % | 0.070 | 1.995 | 3.40 | 88 | 156 |
| r1 | llegada | hoy | 21.94 | +18.5 % | 105.12 | +51.0 % | 0.9413 | −0.0090 | 0.9844 | −0.0057 | +1.7 % | 72.8 % | 0.068 | – | – | – | – |
| r1 | sanada | hoy | 21.49 | +16.1 % | 105.86 | +52.1 % | 0.9415 | −0.0088 | 0.9850 | −0.0051 | +5.0 % | 82.0 % | 0.068 | 2.448 | 4.26 | 104 | 178 |
| r2 | llegada | hoy | 22.23 | +20.0 % | 105.85 | +52.1 % | 0.9409 | −0.0094 | 0.9847 | −0.0054 | +3.6 % | 77.3 % | 0.070 | – | – | – | – |
| r2 | sanada | hoy | 21.38 | +15.5 % | 104.54 | +50.2 % | 0.9416 | −0.0087 | 0.9850 | −0.0051 | +6.2 % | 86.1 % | 0.070 | 2.448 | 4.24 | 104 | 180 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 284 | – | 2 732 044 | 1 964 240 | 299 634 | 439 | 189 | 29 100 |
| b2 | 5 189 906 | – | 2 668 672 | 2 521 234 | 598 347 | 104 | 45 | 30 557 |
| b3 | 5 683 179 | – | 2 599 561 | 3 083 618 | 897 125 | 53 | 24 | 32 035 |
| b4 | 6 177 548 | – | 2 528 239 | 3 649 309 | 1 194 769 | 40 | 20 | 33 579 |
| b5 | 6 674 591 | – | 2 456 116 | 4 218 475 | 1 489 740 | 26 | 12 | 35 015 |
| b6 | 7 170 717 | – | 2 384 247 | 4 786 470 | 1 785 617 | 23 | 10 | 36 627 |
| b7 | 7 668 025 | – | 2 312 969 | 5 355 056 | 2 080 315 | 17 | 9 | 38 184 |
| b8 | 8 165 294 | – | 2 242 842 | 5 922 452 | 2 375 046 | 17 | 9 | 39 835 |
| b9 | 8 663 235 | – | 2 173 835 | 6 489 400 | 2 669 107 | 15 | 7 | 41 543 |
| b10 | 9 162 416 | +3.3 % | 2 106 306 | 7 056 110 | 2 961 926 | 15 | 7 | 43 304 |
| r1 | 9 318 219 | +5.0 % | 1 675 658 | 7 642 561 | 3 067 234 | 1 852 | 1 190 | 41 296 |
| r2 | 9 427 117 | +6.2 % | 1 308 111 | 8 119 006 | 3 167 406 | 1 499 | 837 | 39 736 |

- **Al acabar (r2):** 2.695 ms de CPU por vector llegado, la llegada con los cruces, acumulado desde el principio; 9 427 117 aristas, el 86.1 % por bloques; 1 499 huecos; 39 736 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 119 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9432 con ef 20 (−0.0069) y 0.9870 con ef 160 (−0.0035).

