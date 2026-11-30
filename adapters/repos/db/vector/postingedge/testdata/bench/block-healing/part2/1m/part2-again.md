**1M: 990 000 vectores en 4 107 postings, 1000 queries. Parte de 495 000 vectores; 10 ráfagas de 49 500 y 20 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse | deriva (dos medidas seguidas fuera, la segunda en r1) | no | 2.683 ms y 3.87 | 3 | b10, r1, r2 | ninguno | menos de 3 rondas | menos de 3 rondas | cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques | no |

Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy (9.40 ms).
Ninguna de estas completa la calidad.

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, solo aristas al asentarse** (`0.5:hoy:16`): deriva (dos medidas seguidas fuera, la segunda en r1); cortado por deriva (tres medidas seguidas fuera), tras r2 y antes de r3, con 2.683 ms de CPU por vector llegado y el 85.7 % de las aristas por bloques.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 25.52 | +0.0 % | 115.86 | +0.0 % | 0.9327 | +0.0000 | 0.9848 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – |
| b1 | llegada | hoy recortado | 24.92 | +6.4 % | 115.33 | −7.1 % | 0.9346 | −0.0007 | 0.9863 | +0.0018 | +8.4 % | 0.0 % | 0.052 | – | – | – | – |
| b1 | sanada | hoy recortado | 21.74 | −7.2 % | 92.31 | −25.6 % | 0.9432 | +0.0079 | 0.9878 | +0.0033 | +43.3 % | 41.8 % | 0.052 | 2.719 | 6.17 | 144 | 249 |
| b2 | llegada | hoy recortado | 22.03 | −2.2 % | 96.98 | +0.8 % | 0.9419 | +0.0012 | 0.9874 | +0.0009 | +44.0 % | 35.9 % | 0.057 | – | – | – | – |
| b2 | sanada | hoy recortado | 21.55 | −4.3 % | 87.18 | −9.4 % | 0.9445 | +0.0038 | 0.9887 | +0.0022 | +36.3 % | 48.5 % | 0.057 | 1.837 | 4.12 | 104 | 180 |
| b3 | llegada | hoy recortado | 21.47 | −2.9 % | 97.34 | −4.4 % | 0.9426 | +0.0011 | 0.9869 | −0.0001 | +36.9 % | 42.1 % | 0.062 | – | – | – | – |
| b3 | sanada | hoy recortado | 20.94 | −5.3 % | 91.84 | −9.8 % | 0.9444 | +0.0029 | 0.9881 | +0.0011 | +30.0 % | 54.1 % | 0.062 | 1.729 | 3.73 | 96 | 167 |
| b4 | llegada | hoy recortado | 20.80 | −2.5 % | 85.55 | −8.2 % | 0.9444 | −0.0005 | 0.9889 | +0.0007 | +30.6 % | 47.5 % | 0.061 | – | – | – | – |
| b4 | sanada | hoy recortado | 20.77 | −2.6 % | 91.75 | −1.5 % | 0.9448 | −0.0001 | 0.9886 | +0.0004 | +24.4 % | 58.8 % | 0.061 | 1.719 | 3.59 | 92 | 162 |
| b5 | llegada | hoy recortado | 20.49 | +2.5 % | 83.64 | −3.0 % | 0.9454 | −0.0011 | 0.9887 | +0.0000 | +24.9 % | 52.1 % | 0.063 | – | – | – | – |
| b5 | sanada | hoy recortado | 21.06 | +5.4 % | 91.57 | +6.2 % | 0.9449 | −0.0016 | 0.9887 | +0.0000 | +19.3 % | 62.8 % | 0.063 | 1.721 | 3.44 | 89 | 156 |
| b6 | llegada | hoy recortado | 20.51 | +3.1 % | 86.17 | +8.6 % | 0.9453 | −0.0006 | 0.9885 | −0.0009 | +19.8 % | 56.2 % | 0.064 | – | – | – | – |
| b6 | sanada | hoy recortado | 20.30 | +2.1 % | 85.00 | +7.2 % | 0.9449 | −0.0010 | 0.9883 | −0.0011 | +14.7 % | 66.2 % | 0.064 | 1.752 | 3.41 | 88 | 153 |
| b7 | llegada | hoy recortado | 20.74 | +5.5 % | 91.06 | +24.2 % | 0.9427 | −0.0031 | 0.9882 | −0.0017 | +15.3 % | 59.7 % | 0.065 | – | – | – | – |
| b7 | sanada | hoy recortado | 21.22 | +7.9 % | 87.15 | +18.9 % | 0.9429 | −0.0029 | 0.9880 | −0.0019 | +10.6 % | 69.3 % | 0.065 | 1.824 | 3.43 | 88 | 156 |
| b8 | llegada | hoy recortado | 21.09 | +8.5 % | 99.06 | +32.6 % | 0.9438 | −0.0048 | 0.9870 | −0.0027 | +11.1 % | 62.8 % | 0.065 | – | – | – | – |
| b8 | sanada | hoy recortado | 21.43 | +10.2 % | 94.11 | +26.0 % | 0.9412 | −0.0074 | 0.9861 | −0.0036 | +6.8 % | 71.9 % | 0.065 | 1.856 | 3.40 | 87 | 155 |
| b9 | llegada | hoy recortado | 21.97 | +15.9 % | 95.83 | +30.7 % | 0.9417 | −0.0074 | 0.9858 | −0.0039 | +7.3 % | 65.5 % | 0.067 | – | – | – | – |
| b9 | sanada | hoy recortado | 20.96 | +10.6 % | 100.23 | +36.7 % | 0.9416 | −0.0075 | 0.9859 | −0.0038 | +3.4 % | 74.2 % | 0.067 | 1.906 | 3.38 | 87 | 157 |
| b10 | llegada | hoy | 21.73 | +17.4 % | 102.07 | +46.6 % | 0.9396 | −0.0107 | 0.9856 | −0.0045 | +3.9 % | 68.0 % | 0.069 | – | – | – | – |
| b10 | sanada | hoy | 21.35 | +15.3 % | 97.79 | +40.5 % | 0.9412 | −0.0091 | 0.9856 | −0.0045 | +0.2 % | 76.3 % | 0.069 | 1.979 | 3.38 | 87 | 156 |
| r1 | llegada | hoy | 22.24 | +20.1 % | 104.95 | +50.8 % | 0.9398 | −0.0105 | 0.9844 | −0.0057 | −1.2 % | 72.0 % | 0.071 | – | – | – | – |
| r1 | sanada | hoy | 21.80 | +17.7 % | 103.96 | +49.4 % | 0.9396 | −0.0107 | 0.9850 | −0.0051 | +1.9 % | 81.5 % | 0.071 | 2.435 | 4.22 | 103 | 177 |
| r2 | llegada | hoy | 22.17 | +19.7 % | 107.47 | +54.4 % | 0.9392 | −0.0111 | 0.9846 | −0.0055 | +0.7 % | 76.6 % | 0.068 | – | – | – | – |
| r2 | sanada | hoy | 21.81 | +17.8 % | 107.39 | +54.3 % | 0.9407 | −0.0096 | 0.9849 | −0.0052 | +3.1 % | 85.7 % | 0.068 | 2.437 | 4.21 | 104 | 179 |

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

