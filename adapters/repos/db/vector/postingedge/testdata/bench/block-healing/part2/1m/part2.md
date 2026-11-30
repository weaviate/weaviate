**1M: 990 000 vectores en 4 107 postings, 1000 queries. Parte de 495 000 vectores; 10 ráfagas de 49 500 y 20 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.683 ms y 3.87 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques | sí, 6 veces |
| umbral 0.10, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 4.152 ms y 7.00 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 4.152 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques | no |
| umbral 0.03, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 5.122 ms y 9.29 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.122 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques | no |
| umbral 0.00, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 5.383 ms y 9.68 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.383 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.737 ms y 4.34 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.737 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques | no |
| umbral 0.25, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 3.327 ms y 5.63 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.327 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 16, m = 4), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.678 ms y 4.59 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.678 ms de CPU por vector llegado y el 85.9 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.683 ms y 4.93 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques | no |
| umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 32, m = 8), solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.680 ms y 5.86 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.680 ms de CPU por vector llegado y el 85.9 % de las aristas por bloques | no |

Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy (9.40 ms).
Ninguna de estas completa la calidad.

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.5:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.057 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.74 | −7.2 % | 92.31 | −25.6 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.3 % | 41.8 % | 0.057 | 2.728 | 6.17 | 144 | 249 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.98 | +0.8 % | 0.9419 | +0.0012 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.062 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.55 | −4.3 % | 87.18 | −9.4 % | 0.9445 | +0.0038 | 0.9887 | +0.0022 | +36.3 % | 48.5 % | 0.062 | 1.851 | 4.12 | 104 | 180 |
| b3 | llegada | hoy recortado | 21.47 | −2.9 % | 97.34 | −4.4 % | 0.9426 | +0.0011 | 0.9869 | −0.0001 | +36.9 % | 42.1 % | 0.070 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.94 | −5.3 % | 91.84 | −9.8 % | 0.9444 | +0.0029 | 0.9881 | +0.0011 | +30.0 % | 54.1 % | 0.070 | 1.707 | 3.73 | 96 | 167 |
| b4 | llegada | hoy recortado | 20.80 | −2.5 % | 85.55 | −8.2 % | 0.9444 | −0.0005 | 0.9889 | +0.0007 | +30.6 % | 47.5 % | 0.064 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 91.75 | −1.5 % | 0.9448 | −0.0001 | 0.9886 | +0.0004 | +24.4 % | 58.8 % | 0.064 | 1.718 | 3.59 | 92 | 162 |
| b5 | llegada | hoy recortado | 20.49 | +2.5 % | 83.64 | −3.0 % | 0.9454 | −0.0011 | 0.9887 | +0.0000 | +24.9 % | 52.1 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.06 | +5.4 % | 91.57 | +6.2 % | 0.9449 | −0.0016 | 0.9887 | +0.0000 | +19.3 % | 62.8 % | 0.063 | 1.723 | 3.44 | 89 | 156 |
| b6 | llegada | hoy recortado | 20.51 | +3.1 % | 86.17 | +8.6 % | 0.9453 | −0.0006 | 0.9885 | −0.0009 | +19.8 % | 56.2 % | 0.065 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.30 | +2.1 % | 85.00 | +7.2 % | 0.9449 | −0.0010 | 0.9883 | −0.0011 | +14.7 % | 66.2 % | 0.065 | 1.749 | 3.41 | 88 | 153 |
| b7 | llegada | hoy recortado | 20.74 | +5.5 % | 91.06 | +24.2 % | 0.9427 | −0.0031 | 0.9882 | −0.0017 | +15.3 % | 59.7 % | 0.068 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.22 | +7.9 % | 87.15 | +18.9 % | 0.9429 | −0.0029 | 0.9880 | −0.0019 | +10.6 % | 69.3 % | 0.068 | 1.824 | 3.43 | 88 | 156 |
| b8 | llegada | hoy recortado | 21.09 | +8.5 % | 99.06 | +32.6 % | 0.9438 | −0.0048 | 0.9870 | −0.0027 | +11.1 % | 62.8 % | 0.068 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.43 | +10.2 % | 94.11 | +26.0 % | 0.9412 | −0.0074 | 0.9861 | −0.0036 | +6.8 % | 71.9 % | 0.068 | 1.856 | 3.40 | 87 | 155 |
| b9 | llegada | hoy recortado | 21.97 | +15.9 % | 95.83 | +30.7 % | 0.9417 | −0.0074 | 0.9858 | −0.0039 | +7.3 % | 65.5 % | 0.069 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.96 | +10.6 % | 100.23 | +36.7 % | 0.9416 | −0.0075 | 0.9859 | −0.0038 | +3.4 % | 74.2 % | 0.069 | 1.905 | 3.38 | 87 | 157 |
| b10 | llegada | hoy | 21.73 | +17.4 % | 102.07 | +46.6 % | 0.9396 | −0.0107 | 0.9856 | −0.0045 | +3.9 % | 68.0 % | 0.071 | – | – | – | – |
| b10 | sanada | hoy | 21.35 | +15.3 % | 97.79 | +40.5 % | 0.9412 | −0.0091 | 0.9856 | −0.0045 | +0.2 % | 76.3 % | 0.071 | 1.979 | 3.38 | 87 | 156 |
| r1 | llegada | hoy | 22.24 | +20.1 % | 104.95 | +50.8 % | 0.9398 | −0.0105 | 0.9844 | −0.0057 | −1.2 % | 72.0 % | 0.070 | – | – | – | – |
| r1 | sanada | hoy | 21.80 | +17.7 % | 103.96 | +49.4 % | 0.9396 | −0.0107 | 0.9850 | −0.0051 | +1.9 % | 81.5 % | 0.070 | 2.435 | 4.22 | 103 | 177 |
| r2 | llegada | hoy | 22.17 | +19.7 % | 107.47 | +54.4 % | 0.9392 | −0.0111 | 0.9846 | −0.0055 | +0.7 % | 76.6 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 21.81 | +17.8 % | 107.39 | +54.3 % | 0.9407 | −0.0096 | 0.9849 | −0.0052 | +3.1 % | 85.7 % | 0.071 | 2.442 | 4.21 | 104 | 179 |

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

- **Al acabar (r2):** 2.683 ms de CPU y 3.87 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 153 115 aristas, el 85.7 % por bloques; 1 492 huecos; 41 807 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 113 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9424 con ef 20 (−0.0077) y 0.9868 con ef 160 (−0.0038).
- **Tocado:** la máquina se usó entre el arranque del brazo y b0 partida (1 s de reposo en 6 s); entre b0 partida y b1 llegada (0 s de reposo en 11 s); entre b1 llegada y b1 sanada (0 s de reposo en 22 s); entre b1 sanada y b2 llegada (2 s de reposo en 12 s); entre b2 llegada y b2 sanada (0 s de reposo en 18 s); entre b2 sanada y b3 llegada (9 s de reposo en 12 s); sus costes hay que repetirlos.

**umbral 0.10, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.1:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 4.152 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.72 | −7.2 % | 93.42 | −24.7 % | 0.9437 | +0.0084 | 0.9877 | +0.0032 | +43.5 % | 42.0 % | 0.053 | 4.274 | 10.53 | 239 | 320 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 97.08 | +0.9 % | 0.9419 | +0.0012 | 0.9876 | +0.0011 | +44.2 % | 36.0 % | 0.059 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.65 | −3.9 % | 83.94 | −12.7 % | 0.9445 | +0.0038 | 0.9893 | +0.0028 | +36.6 % | 48.8 % | 0.059 | 3.321 | 7.73 | 177 | 310 |
| b3 | llegada | hoy recortado | 21.96 | −0.7 % | 92.77 | −8.9 % | 0.9424 | +0.0009 | 0.9874 | +0.0004 | +37.2 % | 42.5 % | 0.061 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 88.22 | −13.3 % | 0.9455 | +0.0040 | 0.9889 | +0.0019 | +30.4 % | 54.6 % | 0.061 | 3.105 | 6.90 | 159 | 288 |
| b4 | llegada | hoy recortado | 20.32 | −4.8 % | 84.36 | −9.4 % | 0.9470 | +0.0021 | 0.9893 | +0.0011 | +31.0 % | 48.0 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.75 | −2.7 % | 80.86 | −13.2 % | 0.9460 | +0.0011 | 0.9892 | +0.0010 | +24.9 % | 59.4 % | 0.062 | 3.055 | 6.51 | 150 | 278 |
| b5 | llegada | hoy recortado | 20.52 | +2.7 % | 78.38 | −9.1 % | 0.9454 | −0.0011 | 0.9892 | +0.0005 | +25.4 % | 52.7 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.16 | +0.9 % | 82.26 | −4.6 % | 0.9471 | +0.0006 | 0.9886 | −0.0001 | +19.9 % | 63.5 % | 0.063 | 3.072 | 6.28 | 146 | 269 |
| b6 | llegada | hoy recortado | 20.07 | +0.9 % | 80.51 | +1.5 % | 0.9462 | +0.0003 | 0.9886 | −0.0008 | +20.4 % | 56.8 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.01 | +0.6 % | 82.66 | +4.2 % | 0.9453 | −0.0006 | 0.9883 | −0.0011 | +15.4 % | 67.0 % | 0.066 | 3.102 | 6.26 | 145 | 266 |
| b7 | llegada | hoy recortado | 20.86 | +6.1 % | 86.30 | +17.7 % | 0.9429 | −0.0029 | 0.9884 | −0.0015 | +15.9 % | 60.4 % | 0.066 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.16 | +2.5 % | 84.86 | +15.8 % | 0.9446 | −0.0012 | 0.9883 | −0.0016 | +11.3 % | 70.1 % | 0.066 | 3.175 | 6.18 | 143 | 264 |
| b8 | llegada | hoy recortado | 20.65 | +6.2 % | 86.69 | +16.0 % | 0.9457 | −0.0029 | 0.9875 | −0.0022 | +11.8 % | 63.5 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.66 | +6.3 % | 85.05 | +13.8 % | 0.9437 | −0.0049 | 0.9882 | −0.0015 | +7.6 % | 72.7 % | 0.069 | 3.252 | 6.10 | 142 | 259 |
| b9 | llegada | hoy recortado | 20.66 | +9.0 % | 92.25 | +25.8 % | 0.9436 | −0.0055 | 0.9874 | −0.0023 | +8.1 % | 66.3 % | 0.069 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.11 | +6.1 % | 88.17 | +20.2 % | 0.9447 | −0.0044 | 0.9878 | −0.0019 | +4.2 % | 75.1 % | 0.069 | 3.339 | 6.09 | 143 | 261 |
| b10 | llegada | hoy | 20.48 | +10.6 % | 90.22 | +29.6 % | 0.9431 | −0.0072 | 0.9877 | −0.0024 | +4.7 % | 68.8 % | 0.069 | – | – | – | – |
| b10 | sanada | hoy | 20.06 | +8.3 % | 85.05 | +22.2 % | 0.9452 | −0.0051 | 0.9882 | −0.0019 | +1.1 % | 77.2 % | 0.069 | 3.506 | 6.17 | 144 | 267 |
| r1 | llegada | hoy | 20.88 | +12.8 % | 88.38 | +27.0 % | 0.9453 | −0.0050 | 0.9868 | −0.0033 | −0.2 % | 72.7 % | 0.070 | – | – | – | – |
| r1 | sanada | hoy | 20.45 | +10.4 % | 84.55 | +21.5 % | 0.9445 | −0.0058 | 0.9885 | −0.0016 | +2.9 % | 82.1 % | 0.070 | 4.118 | 7.59 | 169 | 307 |
| r2 | llegada | hoy | 20.94 | +13.1 % | 81.29 | +16.8 % | 0.9442 | −0.0061 | 0.9879 | −0.0022 | +1.7 % | 77.2 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 19.97 | +7.9 % | 78.46 | +12.7 % | 0.9454 | −0.0049 | 0.9887 | −0.0014 | +4.2 % | 86.2 % | 0.071 | 4.226 | 7.68 | 170 | 309 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 700 897 | – | 2 727 586 | 1 973 311 | 0 | 119 | 62 | 29 064 |
| b2 | 5 193 104 | – | 2 657 203 | 2 535 901 | 0 | 16 | 10 | 30 557 |
| b3 | 5 678 247 | – | 2 580 758 | 3 097 489 | 0 | 10 | 8 | 32 106 |
| b4 | 6 158 425 | – | 2 502 576 | 3 655 849 | 0 | 10 | 8 | 33 742 |
| b5 | 6 636 252 | – | 2 424 131 | 4 212 121 | 0 | 3 | 2 | 35 368 |
| b6 | 7 108 865 | – | 2 346 305 | 4 762 560 | 0 | 3 | 2 | 37 116 |
| b7 | 7 578 652 | – | 2 269 318 | 5 309 334 | 0 | 1 | 1 | 38 871 |
| b8 | 8 045 670 | – | 2 193 719 | 5 851 951 | 0 | 1 | 1 | 40 728 |
| b9 | 8 509 150 | – | 2 119 938 | 6 389 212 | 0 | 1 | 1 | 42 686 |
| b10 | 8 971 981 | +1.1 % | 2 048 251 | 6 923 730 | 0 | 1 | 1 | 44 688 |
| r1 | 9 132 721 | +2.9 % | 1 631 485 | 7 501 236 | 0 | 537 | 311 | 42 666 |
| r2 | 9 244 937 | +4.2 % | 1 275 136 | 7 969 801 | 0 | 472 | 209 | 41 045 |

- **Al acabar (r2):** 4.152 ms de CPU y 7.00 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 244 937 aristas, el 86.2 % por bloques; 472 huecos; 41 045 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 2 233 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9460 con ef 20 (−0.0040) y 0.9885 con ef 160 (−0.0020).

**umbral 0.03, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.03:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.122 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.055 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 92.62 | −25.4 % | 0.9433 | +0.0080 | 0.9878 | +0.0033 | +43.5 % | 42.0 % | 0.055 | 4.897 | 12.77 | 315 | 320 |
| b2 | llegada | hoy recortado | 22.08 | −1.9 % | 96.40 | +0.2 % | 0.9418 | +0.0011 | 0.9876 | +0.0011 | +44.2 % | 36.0 % | 0.059 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.67 | −3.8 % | 84.04 | −12.6 % | 0.9447 | +0.0040 | 0.9892 | +0.0027 | +36.7 % | 48.9 % | 0.059 | 4.228 | 10.23 | 235 | 320 |
| b3 | llegada | hoy recortado | 21.98 | −0.6 % | 92.85 | −8.8 % | 0.9424 | +0.0009 | 0.9871 | +0.0001 | +37.3 % | 42.6 % | 0.063 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 86.80 | −14.7 % | 0.9451 | +0.0036 | 0.9887 | +0.0017 | +30.5 % | 54.7 % | 0.063 | 4.026 | 9.22 | 208 | 320 |
| b4 | llegada | hoy recortado | 20.30 | −4.8 % | 84.47 | −9.3 % | 0.9467 | +0.0018 | 0.9892 | +0.0010 | +31.1 % | 48.1 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.29 | −4.9 % | 82.76 | −11.1 % | 0.9464 | +0.0015 | 0.9890 | +0.0008 | +25.1 % | 59.6 % | 0.062 | 4.007 | 8.87 | 202 | 320 |
| b5 | llegada | hoy recortado | 20.59 | +3.0 % | 81.05 | −6.0 % | 0.9461 | −0.0004 | 0.9894 | +0.0007 | +25.5 % | 52.9 % | 0.064 | – | – | – | – |
| b5 | sanada | hoy recortado | 19.59 | −2.0 % | 83.42 | −3.2 % | 0.9478 | +0.0013 | 0.9885 | −0.0002 | +20.1 % | 63.7 % | 0.064 | 4.066 | 8.56 | 195 | 319 |
| b6 | llegada | hoy recortado | 20.07 | +0.9 % | 81.94 | +3.3 % | 0.9455 | −0.0004 | 0.9884 | −0.0010 | +20.6 % | 57.0 % | 0.068 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.11 | +1.1 % | 82.85 | +4.5 % | 0.9458 | −0.0001 | 0.9884 | −0.0010 | +15.7 % | 67.3 % | 0.068 | 4.111 | 8.48 | 193 | 319 |
| b7 | llegada | hoy recortado | 20.38 | +3.6 % | 85.37 | +16.5 % | 0.9434 | −0.0024 | 0.9886 | −0.0013 | +16.1 % | 60.6 % | 0.066 | – | – | – | – |
| b7 | sanada | hoy recortado | 19.71 | +0.2 % | 85.23 | +16.3 % | 0.9455 | −0.0003 | 0.9876 | −0.0023 | +11.6 % | 70.3 % | 0.066 | 4.236 | 8.40 | 191 | 319 |
| b8 | llegada | hoy recortado | 20.23 | +4.0 % | 87.52 | +17.1 % | 0.9453 | −0.0033 | 0.9879 | −0.0018 | +12.0 % | 63.8 % | 0.069 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.18 | +3.8 % | 84.84 | +13.6 % | 0.9455 | −0.0031 | 0.9885 | −0.0012 | +7.9 % | 73.0 % | 0.069 | 4.302 | 8.34 | 187 | 319 |
| b9 | llegada | hoy recortado | 20.19 | +6.5 % | 92.56 | +26.2 % | 0.9459 | −0.0032 | 0.9876 | −0.0021 | +8.3 % | 66.6 % | 0.068 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.16 | +6.3 % | 88.12 | +20.2 % | 0.9463 | −0.0028 | 0.9883 | −0.0014 | +4.5 % | 75.4 % | 0.068 | 4.451 | 8.37 | 189 | 320 |
| b10 | llegada | hoy | 20.44 | +10.4 % | 90.48 | +30.0 % | 0.9448 | −0.0055 | 0.9878 | −0.0023 | +4.9 % | 69.1 % | 0.070 | – | – | – | – |
| b10 | sanada | hoy | 20.10 | +8.6 % | 89.31 | +28.3 % | 0.9452 | −0.0051 | 0.9876 | −0.0025 | +1.4 % | 77.5 % | 0.070 | 4.552 | 8.38 | 189 | 319 |
| r1 | llegada | hoy | 20.09 | +8.5 % | 89.43 | +28.5 % | 0.9458 | −0.0045 | 0.9864 | −0.0037 | +0.1 % | 73.0 % | 0.071 | – | – | – | – |
| r1 | sanada | hoy | 19.99 | +8.0 % | 85.65 | +23.1 % | 0.9457 | −0.0046 | 0.9874 | −0.0027 | +3.3 % | 82.4 % | 0.071 | 5.029 | 9.81 | 218 | 320 |
| r2 | llegada | hoy | 20.43 | +10.3 % | 83.69 | +20.2 % | 0.9452 | −0.0051 | 0.9867 | −0.0034 | +2.0 % | 77.5 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 19.98 | +7.9 % | 88.35 | +26.9 % | 0.9457 | −0.0046 | 0.9881 | −0.0020 | +4.5 % | 86.4 % | 0.071 | 5.276 | 10.02 | 224 | 320 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 702 027 | – | 2 726 366 | 1 975 661 | 0 | 89 | 47 | 29 059 |
| b2 | 5 196 549 | – | 2 653 387 | 2 543 162 | 0 | 16 | 10 | 30 536 |
| b3 | 5 684 183 | – | 2 574 156 | 3 110 027 | 0 | 9 | 6 | 32 071 |
| b4 | 6 167 163 | – | 2 493 267 | 3 673 896 | 0 | 7 | 5 | 33 682 |
| b5 | 6 648 047 | – | 2 412 189 | 4 235 858 | 0 | 3 | 1 | 35 282 |
| b6 | 7 123 758 | – | 2 331 818 | 4 791 940 | 0 | 2 | 1 | 36 992 |
| b7 | 7 596 628 | – | 2 252 908 | 5 343 720 | 0 | 1 | 1 | 38 730 |
| b8 | 8 066 970 | – | 2 175 479 | 5 891 491 | 0 | 0 | 0 | 40 555 |
| b9 | 8 533 963 | – | 2 099 474 | 6 434 489 | 0 | 0 | 0 | 42 463 |
| b10 | 8 999 999 | +1.4 % | 2 026 075 | 6 973 924 | 0 | 0 | 0 | 44 426 |
| r1 | 9 162 690 | +3.3 % | 1 614 579 | 7 548 111 | 0 | 389 | 225 | 42 364 |
| r2 | 9 276 830 | +4.5 % | 1 262 275 | 8 014 555 | 0 | 364 | 144 | 40 715 |

- **Al acabar (r2):** 5.122 ms de CPU y 9.29 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 276 830 aristas, el 86.4 % por bloques; 364 huecos; 40 715 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 6 649 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9467 con ef 20 (−0.0034) y 0.9889 con ef 160 (−0.0016).

**umbral 0.00, núcleo de hoy, G = 16, solo aristas al asentarse** (`0:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 5.383 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.71 | −7.3 % | 92.44 | −25.5 % | 0.9433 | +0.0080 | 0.9879 | +0.0034 | +43.5 % | 42.0 % | 0.052 | 4.981 | 12.96 | 318 | 320 |
| b2 | llegada | hoy recortado | 22.07 | −2.0 % | 96.41 | +0.2 % | 0.9417 | +0.0010 | 0.9876 | +0.0011 | +44.2 % | 36.0 % | 0.058 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.69 | −3.7 % | 84.12 | −12.6 % | 0.9447 | +0.0040 | 0.9893 | +0.0028 | +36.7 % | 49.0 % | 0.058 | 4.436 | 10.57 | 247 | 320 |
| b3 | llegada | hoy recortado | 22.47 | +1.6 % | 92.81 | −8.8 % | 0.9423 | +0.0008 | 0.9872 | +0.0002 | +37.3 % | 42.6 % | 0.061 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.96 | −5.2 % | 88.80 | −12.8 % | 0.9452 | +0.0037 | 0.9886 | +0.0016 | +30.6 % | 54.7 % | 0.061 | 4.282 | 9.66 | 220 | 320 |
| b4 | llegada | hoy recortado | 20.30 | −4.9 % | 85.12 | −8.6 % | 0.9466 | +0.0017 | 0.9890 | +0.0008 | +31.2 % | 48.1 % | 0.065 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.27 | −5.0 % | 84.63 | −9.1 % | 0.9464 | +0.0015 | 0.9889 | +0.0007 | +25.2 % | 59.6 % | 0.065 | 4.281 | 9.31 | 214 | 320 |
| b5 | llegada | hoy recortado | 20.56 | +2.9 % | 82.58 | −4.2 % | 0.9464 | −0.0001 | 0.9893 | +0.0006 | +25.6 % | 52.9 % | 0.066 | – | – | – | – |
| b5 | sanada | hoy recortado | 19.64 | −1.7 % | 86.94 | +0.8 % | 0.9479 | +0.0014 | 0.9884 | −0.0003 | +20.2 % | 63.8 % | 0.066 | 4.335 | 9.04 | 206 | 320 |
| b6 | llegada | hoy recortado | 20.09 | +1.0 % | 82.84 | +4.5 % | 0.9452 | −0.0007 | 0.9884 | −0.0010 | +20.6 % | 57.1 % | 0.066 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.13 | +1.2 % | 80.67 | +1.7 % | 0.9461 | +0.0002 | 0.9884 | −0.0010 | +15.7 % | 67.3 % | 0.066 | 4.388 | 8.92 | 203 | 320 |
| b7 | llegada | hoy recortado | 20.32 | +3.4 % | 83.98 | +14.6 % | 0.9435 | −0.0023 | 0.9887 | −0.0012 | +16.2 % | 60.7 % | 0.068 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.21 | +2.8 % | 82.93 | +13.1 % | 0.9454 | −0.0004 | 0.9879 | −0.0020 | +11.7 % | 70.4 % | 0.068 | 4.539 | 8.88 | 202 | 320 |
| b8 | llegada | hoy recortado | 20.23 | +4.0 % | 84.46 | +13.0 % | 0.9464 | −0.0022 | 0.9881 | −0.0016 | +12.1 % | 63.9 % | 0.067 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.23 | +4.0 % | 81.24 | +8.7 % | 0.9451 | −0.0035 | 0.9889 | −0.0008 | +8.0 % | 73.1 % | 0.067 | 4.663 | 8.84 | 202 | 320 |
| b9 | llegada | hoy recortado | 20.11 | +6.1 % | 90.85 | +23.9 % | 0.9449 | −0.0042 | 0.9878 | −0.0019 | +8.4 % | 66.7 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.12 | +6.2 % | 87.45 | +19.3 % | 0.9460 | −0.0031 | 0.9881 | −0.0016 | +4.6 % | 75.5 % | 0.067 | 4.755 | 8.81 | 201 | 320 |
| b10 | llegada | hoy | 20.48 | +10.6 % | 86.20 | +23.8 % | 0.9450 | −0.0053 | 0.9879 | −0.0022 | +5.0 % | 69.2 % | 0.071 | – | – | – | – |
| b10 | sanada | hoy | 19.51 | +5.4 % | 85.23 | +22.5 % | 0.9461 | −0.0042 | 0.9881 | −0.0020 | +1.5 % | 77.6 % | 0.071 | 4.880 | 8.78 | 198 | 320 |
| r1 | llegada | hoy | 19.45 | +5.1 % | 88.94 | +27.8 % | 0.9463 | −0.0040 | 0.9872 | −0.0029 | +0.2 % | 73.1 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 19.49 | +5.3 % | 81.77 | +17.5 % | 0.9469 | −0.0034 | 0.9878 | −0.0023 | +3.3 % | 82.4 % | 0.069 | 5.240 | 10.03 | 224 | 320 |
| r2 | llegada | hoy | 20.02 | +8.1 % | 90.11 | +29.5 % | 0.9459 | −0.0044 | 0.9869 | −0.0032 | +2.1 % | 77.5 % | 0.069 | – | – | – | – |
| r2 | sanada | hoy | 19.48 | +5.2 % | 84.62 | +21.6 % | 0.9464 | −0.0039 | 0.9884 | −0.0017 | +4.6 % | 86.4 % | 0.069 | 5.542 | 10.41 | 236 | 320 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 702 092 | – | 2 726 330 | 1 975 762 | 0 | 93 | 45 | 29 058 |
| b2 | 5 197 054 | – | 2 653 024 | 2 544 030 | 0 | 14 | 8 | 30 525 |
| b3 | 5 685 292 | – | 2 573 184 | 3 112 108 | 0 | 6 | 4 | 32 060 |
| b4 | 6 168 883 | – | 2 491 828 | 3 677 055 | 0 | 5 | 4 | 33 670 |
| b5 | 6 650 398 | – | 2 410 052 | 4 240 346 | 0 | 0 | 0 | 35 266 |
| b6 | 7 126 959 | – | 2 329 161 | 4 797 798 | 0 | 0 | 0 | 36 962 |
| b7 | 7 600 526 | – | 2 249 750 | 5 350 776 | 0 | 0 | 0 | 38 692 |
| b8 | 8 071 603 | – | 2 171 619 | 5 899 984 | 0 | 0 | 0 | 40 513 |
| b9 | 8 539 304 | – | 2 095 491 | 6 443 813 | 0 | 0 | 0 | 42 417 |
| b10 | 9 005 991 | +1.5 % | 2 021 669 | 6 984 322 | 0 | 0 | 0 | 44 378 |
| r1 | 9 168 913 | +3.3 % | 1 611 332 | 7 557 581 | 0 | 351 | 195 | 42 313 |
| r2 | 9 283 417 | +4.6 % | 1 259 914 | 8 023 503 | 0 | 328 | 129 | 40 654 |

- **Al acabar (r2):** 5.383 ms de CPU y 9.68 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 283 417 aristas, el 86.4 % por bloques; 328 huecos; 40 654 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 7 893 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9473 con ef 20 (−0.0028) y 0.9892 con ef 160 (−0.0013).

**umbral 0.50, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse** (`0.5:hoy:16:votes`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.737 ms de CPU por vector llegado y el 86.2 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 92.71 | −25.3 % | 0.9431 | +0.0078 | 0.9882 | +0.0037 | +43.6 % | 42.0 % | 0.052 | 2.677 | 6.51 | 306 | 319 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 95.66 | −0.6 % | 0.9412 | +0.0005 | 0.9880 | +0.0015 | +44.2 % | 36.0 % | 0.059 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.63 | −4.0 % | 83.22 | −13.5 % | 0.9442 | +0.0035 | 0.9895 | +0.0030 | +36.7 % | 48.8 % | 0.059 | 1.889 | 4.67 | 297 | 317 |
| b3 | llegada | hoy recortado | 21.92 | −0.8 % | 94.69 | −7.0 % | 0.9427 | +0.0012 | 0.9878 | +0.0008 | +37.3 % | 42.4 % | 0.062 | – | – | – | – |
| b3 | sanada | hoy recortado | 21.39 | −3.2 % | 88.79 | −12.8 % | 0.9434 | +0.0019 | 0.9889 | +0.0019 | +30.6 % | 54.5 % | 0.062 | 1.794 | 4.28 | 294 | 317 |
| b4 | llegada | hoy recortado | 21.25 | −0.4 % | 83.20 | −10.7 % | 0.9449 | +0.0000 | 0.9890 | +0.0008 | +31.2 % | 47.9 % | 0.061 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.72 | −2.9 % | 84.33 | −9.5 % | 0.9461 | +0.0012 | 0.9888 | +0.0006 | +25.2 % | 59.3 % | 0.061 | 1.770 | 4.08 | 291 | 316 |
| b5 | llegada | hoy recortado | 20.47 | +2.5 % | 79.04 | −8.3 % | 0.9451 | −0.0014 | 0.9891 | +0.0004 | +25.6 % | 52.6 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.48 | +2.5 % | 83.54 | −3.1 % | 0.9461 | −0.0004 | 0.9887 | +0.0000 | +20.2 % | 63.4 % | 0.063 | 1.799 | 3.97 | 290 | 317 |
| b6 | llegada | hoy recortado | 20.56 | +3.4 % | 80.29 | +1.2 % | 0.9443 | −0.0016 | 0.9884 | −0.0010 | +20.7 % | 56.7 % | 0.064 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.32 | +2.2 % | 83.25 | +5.0 % | 0.9445 | −0.0014 | 0.9885 | −0.0009 | +15.7 % | 66.9 % | 0.064 | 1.837 | 3.91 | 289 | 317 |
| b7 | llegada | hoy recortado | 21.22 | +8.0 % | 87.10 | +18.8 % | 0.9425 | −0.0033 | 0.9886 | −0.0013 | +16.2 % | 60.3 % | 0.066 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.16 | +2.5 % | 79.41 | +8.3 % | 0.9430 | −0.0028 | 0.9885 | −0.0014 | +11.7 % | 70.0 % | 0.066 | 1.879 | 3.89 | 290 | 317 |
| b8 | llegada | hoy recortado | 20.59 | +5.9 % | 82.67 | +10.7 % | 0.9438 | −0.0048 | 0.9879 | −0.0018 | +12.1 % | 63.5 % | 0.068 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.49 | +5.4 % | 80.56 | +7.8 % | 0.9438 | −0.0048 | 0.9881 | −0.0016 | +8.0 % | 72.7 % | 0.068 | 1.915 | 3.84 | 290 | 316 |
| b9 | llegada | hoy recortado | 20.53 | +8.3 % | 84.25 | +14.9 % | 0.9423 | −0.0068 | 0.9872 | −0.0025 | +8.4 % | 66.3 % | 0.069 | – | – | – | – |
| b9 | sanada | hoy recortado | 21.02 | +10.9 % | 84.96 | +15.9 % | 0.9423 | −0.0068 | 0.9875 | −0.0022 | +4.6 % | 75.0 % | 0.069 | 1.984 | 3.85 | 289 | 316 |
| b10 | llegada | hoy | 20.82 | +12.5 % | 85.98 | +23.5 % | 0.9429 | −0.0074 | 0.9875 | −0.0026 | +5.0 % | 68.8 % | 0.072 | – | – | – | – |
| b10 | sanada | hoy | 20.33 | +9.8 % | 83.52 | +20.0 % | 0.9439 | −0.0064 | 0.9879 | −0.0022 | +1.5 % | 77.1 % | 0.072 | 2.047 | 3.87 | 290 | 316 |
| r1 | llegada | hoy | 20.40 | +10.2 % | 83.46 | +19.9 % | 0.9431 | −0.0072 | 0.9874 | −0.0027 | +0.1 % | 72.7 % | 0.069 | – | – | – | – |
| r1 | sanada | hoy | 20.28 | +9.5 % | 85.62 | +23.0 % | 0.9436 | −0.0067 | 0.9881 | −0.0020 | +3.4 % | 82.1 % | 0.069 | 2.480 | 4.56 | 296 | 317 |
| r2 | llegada | hoy | 20.68 | +11.7 % | 85.67 | +23.1 % | 0.9425 | −0.0078 | 0.9873 | −0.0028 | +2.1 % | 77.3 % | 0.071 | – | – | – | – |
| r2 | sanada | hoy | 20.28 | +9.5 % | 85.99 | +23.5 % | 0.9443 | −0.0060 | 0.9879 | −0.0022 | +4.7 % | 86.2 % | 0.071 | 2.490 | 4.60 | 296 | 317 |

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

- **Al acabar (r2):** 2.737 ms de CPU y 4.34 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 287 591 aristas, el 86.2 % por bloques; 727 huecos; 40 436 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 4 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9455 con ef 20 (−0.0046) y 0.9878 con ef 160 (−0.0028).

**umbral 0.25, núcleo de hoy, G = 16, parejas por votos, solo aristas al asentarse** (`0.25:hoy:16:votes`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 3.327 ms de CPU por vector llegado y el 86.4 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.16 | −9.6 % | 92.42 | −25.5 % | 0.9433 | +0.0080 | 0.9881 | +0.0036 | +43.6 % | 42.1 % | 0.052 | 3.490 | 8.53 | 310 | 319 |
| b2 | llegada | hoy recortado | 22.06 | −2.0 % | 95.34 | −0.9 % | 0.9418 | +0.0011 | 0.9879 | +0.0014 | +44.3 % | 36.1 % | 0.061 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.58 | −4.2 % | 83.36 | −13.3 % | 0.9443 | +0.0036 | 0.9895 | +0.0030 | +36.9 % | 49.0 % | 0.061 | 2.487 | 6.16 | 305 | 319 |
| b3 | llegada | hoy recortado | 22.02 | −0.4 % | 94.86 | −6.8 % | 0.9419 | +0.0004 | 0.9876 | +0.0006 | +37.4 % | 42.6 % | 0.060 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.95 | −5.2 % | 87.60 | −13.9 % | 0.9434 | +0.0019 | 0.9885 | +0.0015 | +30.8 % | 54.7 % | 0.060 | 2.315 | 5.55 | 303 | 318 |
| b4 | llegada | hoy recortado | 20.77 | −2.6 % | 80.27 | −13.8 % | 0.9453 | +0.0004 | 0.9893 | +0.0011 | +31.3 % | 48.1 % | 0.062 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.24 | −5.1 % | 82.82 | −11.1 % | 0.9466 | +0.0017 | 0.9892 | +0.0010 | +25.4 % | 59.6 % | 0.062 | 2.291 | 5.28 | 302 | 318 |
| b5 | llegada | hoy recortado | 20.56 | +2.9 % | 78.07 | −9.4 % | 0.9464 | −0.0001 | 0.9896 | +0.0009 | +25.8 % | 52.9 % | 0.066 | – | – | – | – |
| b5 | sanada | hoy recortado | 20.65 | +3.4 % | 78.92 | −8.5 % | 0.9469 | +0.0004 | 0.9893 | +0.0006 | +20.4 % | 63.7 % | 0.066 | 2.305 | 5.15 | 300 | 318 |
| b6 | llegada | hoy recortado | 20.00 | +0.5 % | 79.70 | +0.5 % | 0.9454 | −0.0005 | 0.9888 | −0.0006 | +20.9 % | 57.0 % | 0.067 | – | – | – | – |
| b6 | sanada | hoy recortado | 19.86 | −0.1 % | 81.23 | +2.4 % | 0.9452 | −0.0007 | 0.9886 | −0.0008 | +16.0 % | 67.3 % | 0.067 | 2.350 | 5.06 | 300 | 318 |
| b7 | llegada | hoy recortado | 20.76 | +5.6 % | 85.13 | +16.1 % | 0.9433 | −0.0025 | 0.9888 | −0.0011 | +16.4 % | 60.6 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 20.18 | +2.6 % | 81.04 | +10.6 % | 0.9445 | −0.0013 | 0.9887 | −0.0012 | +12.0 % | 70.3 % | 0.065 | 2.415 | 5.01 | 299 | 318 |
| b8 | llegada | hoy recortado | 20.18 | +3.8 % | 82.37 | +10.3 % | 0.9447 | −0.0039 | 0.9883 | −0.0014 | +12.4 % | 63.8 % | 0.068 | – | – | – | – |
| b8 | sanada | hoy recortado | 20.24 | +4.1 % | 79.25 | +6.1 % | 0.9449 | −0.0037 | 0.9894 | −0.0003 | +8.3 % | 73.0 % | 0.068 | 2.455 | 4.98 | 300 | 318 |
| b9 | llegada | hoy recortado | 20.04 | +5.7 % | 82.53 | +12.6 % | 0.9439 | −0.0052 | 0.9884 | −0.0013 | +8.7 % | 66.6 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.11 | +6.1 % | 83.27 | +13.6 % | 0.9452 | −0.0039 | 0.9885 | −0.0012 | +4.9 % | 75.4 % | 0.067 | 2.535 | 5.01 | 300 | 318 |
| b10 | llegada | hoy | 20.38 | +10.1 % | 80.79 | +16.1 % | 0.9444 | −0.0059 | 0.9879 | −0.0022 | +5.3 % | 69.1 % | 0.070 | – | – | – | – |
| b10 | sanada | hoy | 19.91 | +7.5 % | 80.14 | +15.1 % | 0.9457 | −0.0046 | 0.9886 | −0.0015 | +1.8 % | 77.5 % | 0.070 | 2.603 | 4.98 | 299 | 318 |
| r1 | llegada | hoy | 19.80 | +7.0 % | 80.37 | +15.5 % | 0.9452 | −0.0051 | 0.9881 | −0.0020 | +0.5 % | 73.1 % | 0.070 | – | – | – | – |
| r1 | sanada | hoy | 19.28 | +4.1 % | 77.84 | +11.8 % | 0.9470 | −0.0033 | 0.9889 | −0.0012 | +3.7 % | 82.4 % | 0.070 | 3.176 | 5.87 | 304 | 318 |
| r2 | llegada | hoy | 19.80 | +6.9 % | 80.89 | +16.2 % | 0.9453 | −0.0050 | 0.9880 | −0.0021 | +2.5 % | 77.5 % | 0.069 | – | – | – | – |
| r2 | sanada | hoy | 19.86 | +7.3 % | 77.69 | +11.6 % | 0.9463 | −0.0040 | 0.9888 | −0.0013 | +5.0 % | 86.4 % | 0.069 | 3.225 | 6.01 | 304 | 318 |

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

- **Al acabar (r2):** 3.327 ms de CPU y 5.63 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 319 741 aristas, el 86.4 % por bloques; 401 huecos; 40 191 vectores sin ninguna arista.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 15 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9466 con ef 20 (−0.0034) y 0.9886 con ef 160 (−0.0020).

**umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 16, m = 4), solo aristas al asentarse** (`0.5:hoy:16:complete=16/4`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.678 ms de CPU por vector llegado y el 85.9 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.053 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.68 | −7.4 % | 92.47 | −25.5 % | 0.9428 | +0.0075 | 0.9879 | +0.0034 | +43.4 % | 41.8 % | 0.053 | 2.711 | 6.16 | 142 | 247 | 8.4 % | 0.008 | 0.50 |
| b2 | llegada | hoy recortado | 22.00 | −2.3 % | 97.03 | +0.9 % | 0.9418 | +0.0011 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.063 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.54 | −4.4 % | 84.77 | −11.9 % | 0.9452 | +0.0045 | 0.9891 | +0.0026 | +36.3 % | 48.6 % | 0.063 | 1.827 | 4.08 | 103 | 178 | 12.0 % | 0.012 | 0.71 |
| b3 | llegada | hoy recortado | 21.50 | −2.8 % | 95.02 | −6.6 % | 0.9429 | +0.0014 | 0.9873 | +0.0003 | +36.9 % | 42.2 % | 0.060 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.97 | −5.1 % | 93.48 | −8.2 % | 0.9439 | +0.0024 | 0.9881 | +0.0011 | +30.0 % | 54.2 % | 0.060 | 1.701 | 3.67 | 94 | 167 | 13.0 % | 0.013 | 0.77 |
| b4 | llegada | hoy recortado | 20.32 | −4.7 % | 84.96 | −8.8 % | 0.9454 | +0.0005 | 0.9890 | +0.0008 | +30.6 % | 47.6 % | 0.064 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.83 | −2.3 % | 85.82 | −7.9 % | 0.9454 | +0.0005 | 0.9890 | +0.0008 | +24.4 % | 58.9 % | 0.064 | 1.708 | 3.53 | 90 | 160 | 13.4 % | 0.014 | 0.80 |
| b5 | llegada | hoy recortado | 20.57 | +2.9 % | 81.18 | −5.8 % | 0.9454 | −0.0011 | 0.9892 | +0.0005 | +24.9 % | 52.3 % | 0.065 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.61 | +3.2 % | 86.72 | +0.6 % | 0.9460 | −0.0005 | 0.9887 | +0.0000 | +19.3 % | 63.0 % | 0.065 | 1.711 | 3.40 | 88 | 155 | 13.7 % | 0.015 | 0.80 |
| b6 | llegada | hoy recortado | 20.51 | +3.1 % | 82.03 | +3.4 % | 0.9452 | −0.0007 | 0.9886 | −0.0008 | +19.8 % | 56.3 % | 0.064 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.88 | −0.0 % | 81.07 | +2.2 % | 0.9462 | +0.0003 | 0.9887 | −0.0007 | +14.7 % | 66.5 % | 0.064 | 1.746 | 3.38 | 87 | 154 | 13.8 % | 0.016 | 0.81 |
| b7 | llegada | hoy recortado | 20.74 | +5.5 % | 81.70 | +11.5 % | 0.9431 | −0.0027 | 0.9888 | −0.0011 | +15.3 % | 59.9 % | 0.065 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.18 | +2.6 % | 78.72 | +7.4 % | 0.9438 | −0.0020 | 0.9888 | −0.0011 | +10.6 % | 69.5 % | 0.065 | 1.816 | 3.39 | 88 | 156 | 13.9 % | 0.016 | 0.82 |
| b8 | llegada | hoy recortado | 20.63 | +6.1 % | 81.83 | +9.5 % | 0.9435 | −0.0051 | 0.9876 | −0.0021 | +11.1 % | 63.0 % | 0.066 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.58 | +5.8 % | 81.72 | +9.4 % | 0.9433 | −0.0053 | 0.9880 | −0.0017 | +6.8 % | 72.2 % | 0.066 | 1.840 | 3.34 | 87 | 154 | 14.1 % | 0.017 | 0.83 |
| b9 | llegada | hoy recortado | 20.03 | +5.6 % | 88.48 | +20.7 % | 0.9428 | −0.0063 | 0.9873 | −0.0024 | +7.3 % | 65.8 % | 0.067 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.08 | +5.9 % | 87.89 | +19.9 % | 0.9433 | −0.0058 | 0.9874 | −0.0023 | +3.4 % | 74.5 % | 0.067 | 1.892 | 3.34 | 86 | 155 | 13.7 % | 0.017 | 0.80 |
| b10 | llegada | hoy | 20.85 | +12.6 % | 85.55 | +22.9 % | 0.9421 | −0.0082 | 0.9874 | −0.0027 | +3.9 % | 68.2 % | 0.068 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.97 | +13.3 % | 85.27 | +22.5 % | 0.9442 | −0.0061 | 0.9876 | −0.0025 | +0.2 % | 76.6 % | 0.068 | 1.951 | 3.33 | 86 | 155 | 13.8 % | 0.018 | 0.81 |
| r1 | llegada | hoy | 20.90 | +12.9 % | 88.16 | +26.7 % | 0.9437 | −0.0066 | 0.9870 | −0.0031 | −1.1 % | 72.2 % | 0.068 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.39 | +10.2 % | 85.23 | +22.4 % | 0.9446 | −0.0057 | 0.9877 | −0.0024 | +2.0 % | 81.7 % | 0.068 | 2.369 | 4.09 | 101 | 172 | 15.8 % | 0.021 | 0.95 |
| r2 | llegada | hoy | 20.81 | +12.4 % | 85.07 | +22.2 % | 0.9433 | −0.0070 | 0.9872 | −0.0029 | +0.7 % | 76.8 % | 0.070 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.89 | +7.4 % | 85.21 | +22.4 % | 0.9443 | −0.0060 | 0.9876 | −0.0025 | +3.2 % | 85.9 % | 0.070 | 2.407 | 4.13 | 102 | 176 | 12.3 % | 0.015 | 0.69 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 434 | – | 2 731 085 | 1 965 349 | 0 | 382 | 170 | 29 089 |
| b2 | 5 181 514 | – | 2 665 776 | 2 515 738 | 0 | 96 | 42 | 30 634 |
| b3 | 5 658 841 | – | 2 594 212 | 3 064 629 | 0 | 53 | 25 | 32 228 |
| b4 | 6 131 444 | – | 2 519 774 | 3 611 670 | 0 | 34 | 17 | 33 921 |
| b5 | 6 601 205 | – | 2 444 749 | 4 156 456 | 0 | 24 | 13 | 35 598 |
| b6 | 7 065 490 | – | 2 369 742 | 4 695 748 | 0 | 19 | 9 | 37 400 |
| b7 | 7 526 723 | – | 2 295 339 | 5 231 384 | 0 | 15 | 8 | 39 227 |
| b8 | 7 984 670 | – | 2 221 794 | 5 762 876 | 0 | 15 | 8 | 41 160 |
| b9 | 8 439 850 | – | 2 149 761 | 6 290 089 | 0 | 14 | 7 | 43 185 |
| b10 | 8 893 716 | +0.2 % | 2 079 270 | 6 814 446 | 0 | 14 | 7 | 45 259 |
| r1 | 9 047 316 | +2.0 % | 1 655 001 | 7 392 315 | 0 | 1 438 | 938 | 43 310 |
| r2 | 9 153 674 | +3.2 % | 1 292 483 | 7 861 191 | 0 | 1 281 | 718 | 41 780 |

- **Al acabar (r2):** 2.678 ms de CPU y 4.59 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 153 674 aristas, el 85.9 % por bloques; 1 281 huecos; 41 780 vectores sin ninguna arista.
- **Mal cubiertos:** 78 168 de 594 000 vectores comprobados al asentarse su posting (13.2 %), en todas las medidas.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 125 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9456 con ef 20 (−0.0045) y 0.9889 con ef 160 (−0.0016).

**umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0.5:hoy:16:complete=16/1`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 86.0 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.70 | −7.3 % | 92.81 | −25.2 % | 0.9430 | +0.0077 | 0.9877 | +0.0032 | +43.4 % | 41.9 % | 0.052 | 2.696 | 6.12 | 141 | 249 | 28.2 % | 0.020 | 0.80 |
| b2 | llegada | hoy recortado | 22.02 | −2.2 % | 96.98 | +0.8 % | 0.9413 | +0.0006 | 0.9875 | +0.0010 | +44.0 % | 35.9 % | 0.057 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.09 | −6.4 % | 87.86 | −8.7 % | 0.9457 | +0.0050 | 0.9890 | +0.0025 | +36.3 % | 48.6 % | 0.057 | 1.810 | 4.04 | 101 | 181 | 36.2 % | 0.027 | 1.07 |
| b3 | llegada | hoy recortado | 21.51 | −2.7 % | 95.15 | −6.5 % | 0.9432 | +0.0017 | 0.9871 | +0.0001 | +36.9 % | 42.2 % | 0.066 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 21.48 | −2.8 % | 93.44 | −8.2 % | 0.9439 | +0.0024 | 0.9881 | +0.0011 | +30.0 % | 54.2 % | 0.066 | 1.706 | 3.66 | 94 | 165 | 38.4 % | 0.030 | 1.13 |
| b4 | llegada | hoy recortado | 20.74 | −2.8 % | 83.79 | −10.0 % | 0.9459 | +0.0010 | 0.9891 | +0.0009 | +30.6 % | 47.7 % | 0.063 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.76 | −2.7 % | 83.69 | −10.2 % | 0.9458 | +0.0009 | 0.9894 | +0.0012 | +24.4 % | 59.0 % | 0.063 | 1.696 | 3.51 | 89 | 160 | 39.3 % | 0.032 | 1.18 |
| b5 | llegada | hoy recortado | 20.54 | +2.8 % | 78.27 | −9.2 % | 0.9457 | −0.0008 | 0.9892 | +0.0005 | +24.9 % | 52.3 % | 0.064 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.02 | +0.2 % | 82.52 | −4.3 % | 0.9457 | −0.0008 | 0.9892 | +0.0005 | +19.3 % | 63.1 % | 0.064 | 1.716 | 3.40 | 88 | 156 | 39.6 % | 0.033 | 1.18 |
| b6 | llegada | hoy recortado | 20.52 | +3.2 % | 79.60 | +0.4 % | 0.9450 | −0.0009 | 0.9891 | −0.0003 | +19.8 % | 56.4 % | 0.067 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.87 | −0.1 % | 76.94 | −3.0 % | 0.9458 | −0.0001 | 0.9890 | −0.0004 | +14.7 % | 66.6 % | 0.067 | 1.724 | 3.35 | 87 | 154 | 40.1 % | 0.035 | 1.20 |
| b7 | llegada | hoy recortado | 20.28 | +3.2 % | 80.10 | +9.3 % | 0.9429 | −0.0029 | 0.9891 | −0.0008 | +15.3 % | 60.0 % | 0.068 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.12 | +2.3 % | 77.18 | +5.3 % | 0.9438 | −0.0020 | 0.9891 | −0.0008 | +10.6 % | 69.6 % | 0.068 | 1.797 | 3.37 | 87 | 155 | 39.9 % | 0.035 | 1.19 |
| b8 | llegada | hoy recortado | 20.59 | +5.9 % | 81.12 | +8.6 % | 0.9436 | −0.0050 | 0.9880 | −0.0017 | +11.1 % | 63.1 % | 0.067 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.12 | +3.5 % | 79.92 | +7.0 % | 0.9440 | −0.0046 | 0.9886 | −0.0011 | +6.8 % | 72.3 % | 0.067 | 1.827 | 3.33 | 86 | 153 | 40.2 % | 0.036 | 1.20 |
| b9 | llegada | hoy recortado | 20.01 | +5.5 % | 82.97 | +13.2 % | 0.9435 | −0.0056 | 0.9878 | −0.0019 | +7.3 % | 65.9 % | 0.067 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.14 | +6.3 % | 88.06 | +20.1 % | 0.9442 | −0.0049 | 0.9876 | −0.0021 | +3.4 % | 74.7 % | 0.067 | 1.884 | 3.34 | 87 | 155 | 39.9 % | 0.036 | 1.17 |
| b10 | llegada | hoy | 20.98 | +13.3 % | 89.25 | +28.2 % | 0.9427 | −0.0076 | 0.9869 | −0.0032 | +3.9 % | 68.4 % | 0.068 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 20.48 | +10.6 % | 81.71 | +17.4 % | 0.9450 | −0.0053 | 0.9880 | −0.0021 | +0.2 % | 76.8 % | 0.068 | 1.946 | 3.32 | 86 | 155 | 40.2 % | 0.038 | 1.19 |
| r1 | llegada | hoy | 20.45 | +10.5 % | 85.92 | +23.4 % | 0.9442 | −0.0061 | 0.9879 | −0.0022 | −1.1 % | 72.4 % | 0.069 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.41 | +10.2 % | 81.75 | +17.5 % | 0.9451 | −0.0052 | 0.9881 | −0.0020 | +2.0 % | 81.8 % | 0.069 | 2.347 | 4.04 | 100 | 172 | 40.6 % | 0.039 | 1.30 |
| r2 | llegada | hoy | 20.41 | +10.2 % | 85.56 | +22.9 % | 0.9444 | −0.0059 | 0.9873 | −0.0028 | +0.8 % | 76.9 % | 0.070 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.93 | +7.6 % | 87.75 | +26.1 % | 0.9454 | −0.0049 | 0.9880 | −0.0021 | +3.2 % | 86.0 % | 0.070 | 2.371 | 4.04 | 101 | 173 | 37.3 % | 0.034 | 1.07 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 433 | – | 2 730 438 | 1 965 995 | 0 | 334 | 156 | 29 096 |
| b2 | 5 181 518 | – | 2 663 905 | 2 517 613 | 0 | 67 | 35 | 30 638 |
| b3 | 5 658 967 | – | 2 590 827 | 3 068 140 | 0 | 34 | 16 | 32 233 |
| b4 | 6 131 322 | – | 2 515 162 | 3 616 160 | 0 | 29 | 12 | 33 930 |
| b5 | 6 601 039 | – | 2 438 283 | 4 162 756 | 0 | 21 | 10 | 35 611 |
| b6 | 7 065 242 | – | 2 361 779 | 4 703 463 | 0 | 18 | 8 | 37 408 |
| b7 | 7 526 506 | – | 2 285 857 | 5 240 649 | 0 | 14 | 8 | 39 236 |
| b8 | 7 984 654 | – | 2 210 813 | 5 773 841 | 0 | 14 | 8 | 41 169 |
| b9 | 8 439 957 | – | 2 137 164 | 6 302 793 | 0 | 13 | 7 | 43 186 |
| b10 | 8 893 870 | +0.2 % | 2 065 412 | 6 828 458 | 0 | 13 | 7 | 45 254 |
| r1 | 9 047 616 | +2.0 % | 1 644 351 | 7 403 265 | 0 | 1 233 | 798 | 43 302 |
| r2 | 9 153 751 | +3.2 % | 1 284 562 | 7 869 189 | 0 | 1 120 | 624 | 41 784 |

- **Al acabar (r2):** 2.683 ms de CPU y 4.93 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 153 751 aristas, el 86.0 % por bloques; 1 120 huecos; 41 784 vectores sin ninguna arista.
- **Mal cubiertos:** 227 681 de 594 000 vectores comprobados al asentarse su posting (38.3 %), en todas las medidas.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 122 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9463 con ef 20 (−0.0038) y 0.9891 con ef 160 (−0.0015).

**umbral 0.50, núcleo de hoy, G = 16, completa a los mal cubiertos (N = 32, m = 8), solo aristas al asentarse** (`0.5:hoy:16:complete=32/8`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.680 ms de CPU por vector llegado y el 85.9 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 21.75 | −7.1 % | 92.75 | −25.3 % | 0.9426 | +0.0073 | 0.9878 | +0.0033 | +43.4 % | 41.8 % | 0.052 | 2.684 | 6.11 | 142 | 247 | 11.0 % | 0.015 | 1.24 |
| b2 | llegada | hoy recortado | 22.04 | −2.1 % | 97.02 | +0.9 % | 0.9418 | +0.0011 | 0.9873 | +0.0008 | +44.0 % | 35.9 % | 0.058 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 21.56 | −4.3 % | 83.14 | −13.6 % | 0.9450 | +0.0043 | 0.9892 | +0.0027 | +36.3 % | 48.6 % | 0.058 | 1.815 | 4.07 | 102 | 181 | 16.8 % | 0.024 | 1.86 |
| b3 | llegada | hoy recortado | 21.44 | −3.0 % | 92.18 | −9.4 % | 0.9434 | +0.0019 | 0.9874 | +0.0004 | +36.9 % | 42.2 % | 0.062 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 20.96 | −5.2 % | 88.41 | −13.1 % | 0.9447 | +0.0032 | 0.9886 | +0.0016 | +30.0 % | 54.2 % | 0.062 | 1.700 | 3.67 | 94 | 165 | 18.8 % | 0.028 | 2.05 |
| b4 | llegada | hoy recortado | 20.81 | −2.5 % | 79.03 | −15.2 % | 0.9461 | +0.0012 | 0.9896 | +0.0014 | +30.6 % | 47.6 % | 0.061 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 20.82 | −2.4 % | 79.08 | −15.1 % | 0.9454 | +0.0005 | 0.9895 | +0.0013 | +24.4 % | 59.0 % | 0.061 | 1.686 | 3.50 | 90 | 160 | 19.8 % | 0.031 | 2.16 |
| b5 | llegada | hoy recortado | 20.54 | +2.8 % | 75.06 | −12.9 % | 0.9455 | −0.0010 | 0.9899 | +0.0012 | +24.9 % | 52.3 % | 0.065 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 20.58 | +3.0 % | 78.88 | −8.5 % | 0.9462 | −0.0003 | 0.9892 | +0.0005 | +19.3 % | 63.0 % | 0.065 | 1.706 | 3.39 | 88 | 156 | 20.1 % | 0.032 | 2.17 |
| b6 | llegada | hoy recortado | 20.02 | +0.7 % | 77.95 | −1.7 % | 0.9451 | −0.0008 | 0.9893 | −0.0001 | +19.8 % | 56.4 % | 0.063 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 19.92 | +0.1 % | 76.84 | −3.1 % | 0.9461 | +0.0002 | 0.9893 | −0.0001 | +14.7 % | 66.5 % | 0.063 | 1.730 | 3.37 | 88 | 153 | 20.4 % | 0.035 | 2.21 |
| b7 | llegada | hoy recortado | 20.70 | +5.3 % | 77.78 | +6.1 % | 0.9433 | −0.0025 | 0.9895 | −0.0004 | +15.3 % | 59.9 % | 0.066 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 20.22 | +2.8 % | 75.66 | +3.2 % | 0.9436 | −0.0022 | 0.9896 | −0.0003 | +10.6 % | 69.6 % | 0.066 | 1.799 | 3.38 | 87 | 155 | 20.4 % | 0.036 | 2.21 |
| b8 | llegada | hoy recortado | 20.66 | +6.2 % | 78.47 | +5.0 % | 0.9443 | −0.0043 | 0.9884 | −0.0013 | +11.1 % | 63.1 % | 0.068 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 20.60 | +5.9 % | 79.87 | +6.9 % | 0.9442 | −0.0044 | 0.9886 | −0.0011 | +6.8 % | 72.3 % | 0.068 | 1.819 | 3.33 | 85 | 153 | 20.8 % | 0.038 | 2.24 |
| b9 | llegada | hoy recortado | 20.56 | +8.4 % | 83.03 | +13.2 % | 0.9435 | −0.0056 | 0.9876 | −0.0021 | +7.3 % | 65.9 % | 0.067 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 20.08 | +5.9 % | 83.22 | +13.5 % | 0.9446 | −0.0045 | 0.9879 | −0.0018 | +3.4 % | 74.6 % | 0.067 | 1.868 | 3.34 | 87 | 153 | 20.4 % | 0.039 | 2.20 |
| b10 | llegada | hoy | 20.93 | +13.0 % | 80.98 | +16.3 % | 0.9433 | −0.0070 | 0.9874 | −0.0027 | +3.9 % | 68.3 % | 0.070 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 19.96 | +7.8 % | 82.58 | +18.6 % | 0.9453 | −0.0050 | 0.9878 | −0.0023 | +0.2 % | 76.7 % | 0.070 | 1.943 | 3.32 | 86 | 155 | 20.6 % | 0.040 | 2.22 |
| r1 | llegada | hoy | 20.88 | +12.8 % | 85.97 | +23.5 % | 0.9452 | −0.0051 | 0.9875 | −0.0026 | −1.1 % | 72.3 % | 0.070 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 20.36 | +10.0 % | 84.86 | +21.9 % | 0.9453 | −0.0050 | 0.9876 | −0.0025 | +1.9 % | 81.8 % | 0.070 | 2.355 | 4.07 | 101 | 173 | 20.1 % | 0.039 | 2.22 |
| r2 | llegada | hoy | 20.36 | +10.0 % | 84.44 | +21.3 % | 0.9445 | −0.0058 | 0.9870 | −0.0031 | +0.7 % | 76.9 % | 0.070 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 19.94 | +7.7 % | 85.31 | +22.6 % | 0.9451 | −0.0052 | 0.9876 | −0.0025 | +3.1 % | 85.9 % | 0.070 | 2.393 | 4.12 | 102 | 174 | 16.7 % | 0.031 | 1.81 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 2 783 576 | – | 2 783 576 | 0 | 0 | 1 420 781 | 413 539 | 50 668 |
| b1 | 4 696 321 | – | 2 730 917 | 1 965 404 | 0 | 385 | 172 | 29 091 |
| b2 | 5 181 374 | – | 2 664 891 | 2 516 483 | 0 | 94 | 44 | 30 634 |
| b3 | 5 658 690 | – | 2 592 115 | 3 066 575 | 0 | 47 | 24 | 32 229 |
| b4 | 6 131 014 | – | 2 516 603 | 3 614 411 | 0 | 30 | 15 | 33 928 |
| b5 | 6 600 772 | – | 2 440 263 | 4 160 509 | 0 | 20 | 10 | 35 606 |
| b6 | 7 064 913 | – | 2 364 058 | 4 700 855 | 0 | 19 | 9 | 37 406 |
| b7 | 7 526 275 | – | 2 288 443 | 5 237 832 | 0 | 17 | 9 | 39 231 |
| b8 | 7 984 345 | – | 2 213 890 | 5 770 455 | 0 | 16 | 9 | 41 165 |
| b9 | 8 439 478 | – | 2 140 719 | 6 298 759 | 0 | 14 | 7 | 43 182 |
| b10 | 8 893 213 | +0.2 % | 2 069 216 | 6 823 997 | 0 | 14 | 7 | 45 263 |
| r1 | 9 046 879 | +1.9 % | 1 647 274 | 7 399 605 | 0 | 1 370 | 892 | 43 316 |
| r2 | 9 153 262 | +3.1 % | 1 286 686 | 7 866 576 | 0 | 1 162 | 659 | 41 787 |

- **Al acabar (r2):** 2.680 ms de CPU y 5.86 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 153 262 aristas, el 85.9 % por bloques; 1 162 huecos; 41 787 vectores sin ninguna arista.
- **Mal cubiertos:** 111 857 de 594 000 vectores comprobados al asentarse su posting (18.8 %), en todas las medidas.
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 100 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b10, 0.9463 con ef 20 (−0.0038) y 0.9891 con ef 160 (−0.0014).

