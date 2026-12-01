**100k: 100 000 vectores en 411 postings, 300 queries. Parte de 50 000 vectores; 10 ráfagas de 5 000 y 3 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 11.95 cargas a 0.95 (ef 17) y 23.88 a 0.99 (ef 59); recall 0.9597 con ef 20 y 0.9973 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse | aguanta | sí | 3.779 ms y 33.60 | 4 | ninguna | ninguno | −0.0133 | +0.0000 | entero | no |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse | aguanta | sí | 3.633 ms y 33.20 | 4 | ninguna | ninguno | −0.0133 | +0.0000 | entero | no |
| umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | aguanta con tendencia | sí | 3.161 ms y 7.83 | 4 | ninguna | ninguno | −0.0033 | +0.0033 | entero | no |
| umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | aguanta con tendencia | sí | 3.065 ms y 7.68 | 4 | ninguna | ninguno | +0.0067 | −0.0033 | entero | no |

Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy (9.40 ms).
Entre las que completan, la que menos CPU gasta: umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse, con 3.065 ms y 7.68 postings cargados por vector llegado.

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=100:code32`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 16.81 | +0.0 % | 35.76 | +0.0 % | 0.9370 | +0.0000 | 0.9957 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 14.65 | −0.7 % | 33.41 | +4.0 % | 0.9513 | +0.0030 | 0.9953 | −0.0007 | +11.1 % | 0.0 % | 0.029 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 13.28 | −10.0 % | 29.67 | −7.6 % | 0.9577 | +0.0093 | 0.9967 | +0.0007 | +49.3 % | 44.5 % | 0.029 | 1.591 | 5.94 | 190 | 303 | 5 000 de 5 000 (100.0 %) | – | 1.255 | 1.255 | 29.75 | 29.8 | 5.5 |
| b2 | llegada | hoy recortado | 13.32 | −7.7 % | 29.45 | −9.8 % | 0.9543 | +0.0060 | 0.9960 | +0.0007 | +51.5 % | 37.6 % | 0.032 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 12.73 | −11.7 % | 26.52 | −18.8 % | 0.9610 | +0.0127 | 0.9953 | +0.0000 | +41.4 % | 50.8 % | 0.032 | 1.149 | 4.24 | 137 | 232 | 5 000 de 5 000 (100.0 %) | – | 1.374 | 1.374 | 29.74 | 29.7 | 5.1 |
| b3 | llegada | hoy recortado | 12.25 | −8.3 % | 26.08 | −15.1 % | 0.9630 | +0.0100 | 0.9957 | +0.0007 | +43.6 % | 43.7 % | 0.032 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 12.03 | −10.0 % | 28.25 | −8.0 % | 0.9630 | +0.0100 | 0.9957 | +0.0007 | +34.5 % | 56.1 % | 0.032 | 1.061 | 3.81 | 122 | 212 | 5 000 de 5 000 (100.0 %) | – | 1.480 | 1.480 | 29.82 | 29.8 | 4.9 |
| b4 | llegada | hoy recortado | 12.09 | −8.8 % | 28.04 | −9.3 % | 0.9637 | +0.0090 | 0.9960 | +0.0010 | +36.5 % | 48.8 % | 0.034 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 12.47 | −5.9 % | 28.51 | −7.8 % | 0.9603 | +0.0057 | 0.9957 | +0.0007 | +28.2 % | 60.6 % | 0.034 | 1.036 | 3.63 | 115 | 199 | 5 000 de 5 000 (100.0 %) | – | 1.586 | 1.586 | 29.76 | 29.8 | 4.4 |
| b5 | llegada | hoy recortado | 12.28 | −9.0 % | 28.47 | −3.9 % | 0.9560 | +0.0037 | 0.9953 | +0.0003 | +30.1 % | 53.2 % | 0.034 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 12.60 | −6.6 % | 27.19 | −8.2 % | 0.9553 | +0.0030 | 0.9960 | +0.0010 | +22.7 % | 64.5 % | 0.034 | 1.059 | 3.56 | 116 | 199 | 5 000 de 5 000 (100.0 %) | – | 1.692 | 1.692 | 29.77 | 29.8 | 4.3 |
| b6 | llegada | hoy recortado | 11.97 | −8.3 % | 26.24 | +1.4 % | 0.9577 | +0.0020 | 0.9947 | −0.0003 | +24.5 % | 57.1 % | 0.037 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 11.84 | −9.3 % | 25.12 | −2.9 % | 0.9587 | +0.0030 | 0.9950 | +0.0000 | +17.8 % | 67.8 % | 0.037 | 1.093 | 3.53 | 114 | 195 | 5 000 de 5 000 (100.0 %) | – | 1.801 | 1.801 | 29.77 | 29.8 | 4.1 |
| b7 | llegada | hoy recortado | 11.64 | −6.7 % | 26.16 | +7.8 % | 0.9603 | +0.0060 | 0.9953 | −0.0007 | +19.6 % | 60.5 % | 0.038 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 11.39 | −8.8 % | 24.52 | +1.0 % | 0.9610 | +0.0067 | 0.9967 | +0.0007 | +13.4 % | 70.7 % | 0.038 | 1.113 | 3.47 | 112 | 197 | 5 000 de 5 000 (100.0 %) | – | 1.904 | 1.904 | 29.81 | 29.8 | 3.8 |
| b8 | llegada | hoy recortado | 11.75 | −6.2 % | 24.41 | −0.1 % | 0.9607 | +0.0047 | 0.9970 | +0.0007 | +15.1 % | 63.5 % | 0.034 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 11.68 | −6.7 % | 24.32 | −0.5 % | 0.9607 | +0.0047 | 0.9970 | +0.0007 | +9.4 % | 73.3 % | 0.034 | 1.150 | 3.49 | 109 | 197 | 5 000 de 5 000 (100.0 %) | – | 2.029 | 2.029 | 29.85 | 29.9 | 3.7 |
| b9 | llegada | hoy recortado | 11.48 | −5.3 % | 27.25 | +10.1 % | 0.9620 | +0.0030 | 0.9970 | +0.0000 | +11.0 % | 66.2 % | 0.035 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 11.41 | −5.8 % | 23.75 | −4.0 % | 0.9617 | +0.0027 | 0.9977 | +0.0007 | +5.8 % | 75.6 % | 0.035 | 1.171 | 3.45 | 109 | 200 | 5 000 de 5 000 (100.0 %) | – | 2.122 | 2.122 | 29.82 | 29.8 | 3.7 |
| b10 | llegada | hoy | 11.89 | −0.4 % | 24.05 | +0.7 % | 0.9620 | +0.0023 | 0.9973 | +0.0000 | +7.3 % | 68.6 % | 0.038 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 11.76 | −1.6 % | 24.83 | +4.0 % | 0.9613 | +0.0017 | 0.9970 | −0.0003 | +2.4 % | 77.7 % | 0.038 | 1.225 | 3.38 | 109 | 198 | 5 000 de 5 000 (100.0 %) | – | 2.244 | 2.244 | 29.86 | 29.9 | 3.5 |
| r1 | llegada | hoy | 11.48 | −3.9 % | 23.35 | −2.2 % | 0.9620 | +0.0023 | 0.9973 | +0.0000 | +2.4 % | 72.3 % | 0.038 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 11.53 | −3.5 % | 23.57 | −1.3 % | 0.9623 | +0.0027 | 0.9970 | −0.0003 | +3.5 % | 82.4 % | 0.038 | 1.345 | 3.75 | 115 | 202 | 5 000 de 5 000 (100.0 %) | – | 2.246 | 2.246 | 29.47 | 29.5 | 3.7 |
| r2 | llegada | hoy | 11.69 | −2.1 % | 24.13 | +1.1 % | 0.9607 | +0.0010 | 0.9973 | +0.0000 | +3.3 % | 76.6 % | 0.035 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 11.64 | −2.6 % | 23.32 | −2.3 % | 0.9620 | +0.0023 | 0.9970 | −0.0003 | +4.6 % | 86.5 % | 0.035 | 1.401 | 3.84 | 120 | 202 | 5 000 de 5 000 (100.0 %) | – | 2.248 | 2.248 | 29.67 | 29.7 | 3.7 |
| r3 | llegada | hoy | 11.77 | −1.5 % | 23.23 | −2.7 % | 0.9627 | +0.0030 | 0.9970 | −0.0003 | +4.3 % | 80.4 % | 0.036 | – | – | – | – | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 11.48 | −3.9 % | 23.63 | −1.1 % | 0.9637 | +0.0040 | 0.9970 | −0.0003 | +5.6 % | 90.0 % | 0.036 | 1.384 | 3.87 | 121 | 199 | 5 000 de 5 000 (100.0 %) | – | 2.248 | 2.248 | 29.78 | 29.8 | 3.8 |

Las listas tras sanar cada medida. Las aristas de hoy son 793 267, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 246 915 | – | 246 915 | 0 | 0 | 143 654 | 40 865 | 5 551 |
| b1 | 435 762 | – | 242 008 | 193 754 | 0 | 7 | 4 | 3 067 |
| b2 | 480 158 | – | 236 039 | 244 119 | 0 | 3 | 1 | 3 262 |
| b3 | 523 526 | – | 229 603 | 293 923 | 0 | 0 | 0 | 3 443 |
| b4 | 566 247 | – | 222 875 | 343 372 | 0 | 0 | 0 | 3 686 |
| b5 | 608 744 | – | 216 139 | 392 605 | 0 | 0 | 0 | 3 923 |
| b6 | 650 574 | – | 209 269 | 441 305 | 0 | 0 | 0 | 4 168 |
| b7 | 691 648 | – | 202 349 | 489 299 | 0 | 0 | 0 | 4 431 |
| b8 | 732 386 | – | 195 443 | 536 943 | 0 | 0 | 0 | 4 672 |
| b9 | 772 785 | – | 188 460 | 584 325 | 0 | 0 | 0 | 4 914 |
| b10 | 812 639 | +2.4 % | 181 571 | 631 068 | 0 | 0 | 0 | 5 194 |
| r1 | 821 309 | +3.5 % | 144 820 | 676 489 | 0 | 11 | 9 | 5 110 |
| r2 | 829 565 | +4.6 % | 112 031 | 717 534 | 0 | 16 | 13 | 5 037 |
| r3 | 837 436 | +5.6 % | 83 876 | 753 560 | 0 | 11 | 9 | 4 970 |

- **Al acabar (r3):** 3.779 ms de CPU y 33.60 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 837 436 aristas, el 90.0 % por bloques; 11 huecos; 4 970 vectores sin ninguna arista.
- **Completados con la regla del lote:** 65 000 de 65 000 recientes de los postings que se asentaron (100.0 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.768 | 0.000 | 0.221 | 35.69 | 71.38 | 71.38 | 0.00 | 0.00 | 2 084 | 2 084 | 0.00 | 0.0 | 98.6 % |
| b2 | 3.608 | 0.000 | 0.222 | 34.83 | 69.66 | 69.66 | 0.00 | 0.00 | 2 034 | 2 034 | 0.00 | 0.0 | 98.6 % |
| b3 | 3.562 | 0.000 | 0.224 | 34.43 | 68.86 | 68.86 | 0.00 | 0.00 | 2 011 | 2 011 | 0.00 | 0.0 | 98.6 % |
| b4 | 3.559 | 0.000 | 0.224 | 34.17 | 68.34 | 68.34 | 0.00 | 0.00 | 1 996 | 1 996 | 0.00 | 0.0 | 98.6 % |
| b5 | 3.582 | 0.000 | 0.224 | 34.00 | 68.01 | 68.01 | 0.00 | 0.00 | 1 986 | 1 986 | 0.00 | 0.0 | 98.6 % |
| b6 | 3.623 | 0.000 | 0.225 | 33.89 | 67.77 | 67.77 | 0.00 | 0.00 | 1 979 | 1 979 | 0.00 | 0.0 | 98.6 % |
| b7 | 3.668 | 0.000 | 0.224 | 33.80 | 67.60 | 67.60 | 0.00 | 0.00 | 1 974 | 1 974 | 0.00 | 0.0 | 98.6 % |
| b8 | 3.721 | 0.000 | 0.223 | 33.74 | 67.49 | 67.49 | 0.00 | 0.00 | 1 971 | 1 971 | 0.00 | 0.0 | 98.6 % |
| b9 | 3.776 | 0.000 | 0.223 | 33.69 | 67.38 | 67.38 | 0.00 | 0.00 | 1 968 | 1 968 | 0.00 | 0.0 | 98.6 % |
| b10 | 3.837 | 0.000 | 0.222 | 33.65 | 67.29 | 67.29 | 0.00 | 0.00 | 1 965 | 1 965 | 0.00 | 0.0 | 98.6 % |
| r1 | 3.900 | 0.000 | 0.223 | 33.61 | 67.22 | 67.22 | 0.00 | 0.00 | 1 963 | 1 963 | 0.00 | 0.0 | 98.6 % |
| r2 | 3.956 | 0.000 | 0.223 | 33.60 | 67.20 | 67.20 | 0.00 | 0.00 | 1 962 | 1 962 | 0.00 | 0.0 | 98.6 % |
| r3 | 4.003 | 0.000 | 0.224 | 33.60 | 67.21 | 67.21 | 0.00 | 0.00 | 1 962 | 1 962 | 0.00 | 0.0 | 98.6 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 20 en todas las medidas.
- **Con las 1 000 queries del dataset** (hoy: 0.9567 con ef 20 y 0.9969 con ef 160), tras sanar y frente a hoy: b10, 0.9596 con ef 20 (+0.0029) y 0.9965 con ef 160 (−0.0004).

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=100:code16`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 16.81 | +0.0 % | 35.76 | +0.0 % | 0.9370 | +0.0000 | 0.9957 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 14.65 | −0.7 % | 33.41 | +4.0 % | 0.9513 | +0.0030 | 0.9953 | −0.0007 | +11.1 % | 0.0 % | 0.029 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 13.27 | −10.1 % | 29.71 | −7.5 % | 0.9570 | +0.0087 | 0.9967 | +0.0007 | +49.3 % | 44.5 % | 0.029 | 1.511 | 5.80 | 187 | 292 | 5 000 de 5 000 (100.0 %) | – | 1.266 | 1.266 | 29.75 | 29.8 | 11.0 |
| b2 | llegada | hoy recortado | 13.29 | −7.9 % | 29.59 | −9.4 % | 0.9533 | +0.0050 | 0.9960 | +0.0007 | +51.5 % | 37.6 % | 0.032 | – | – | – | – | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 12.37 | −14.2 % | 26.49 | −18.9 % | 0.9617 | +0.0133 | 0.9953 | +0.0000 | +41.4 % | 50.8 % | 0.032 | 1.026 | 3.92 | 127 | 221 | 5 000 de 5 000 (100.0 %) | – | 1.369 | 1.369 | 29.74 | 29.7 | 10.7 |
| b3 | llegada | hoy recortado | 12.17 | −8.9 % | 26.00 | −15.3 % | 0.9637 | +0.0107 | 0.9960 | +0.0010 | +43.6 % | 43.6 % | 0.036 | – | – | – | – | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 11.96 | −10.5 % | 28.24 | −8.0 % | 0.9633 | +0.0103 | 0.9957 | +0.0007 | +34.5 % | 56.1 % | 0.036 | 0.911 | 3.39 | 107 | 194 | 5 000 de 5 000 (100.0 %) | – | 1.484 | 1.484 | 29.82 | 29.8 | 10.5 |
| b4 | llegada | hoy recortado | 12.01 | −9.4 % | 27.57 | −10.8 % | 0.9637 | +0.0090 | 0.9960 | +0.0010 | +36.5 % | 48.8 % | 0.034 | – | – | – | – | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 12.11 | −8.7 % | 27.84 | −9.9 % | 0.9610 | +0.0063 | 0.9957 | +0.0007 | +28.2 % | 60.6 % | 0.034 | 0.904 | 3.23 | 102 | 184 | 5 000 de 5 000 (100.0 %) | – | 1.587 | 1.587 | 29.76 | 29.8 | 10.1 |
| b5 | llegada | hoy recortado | 12.32 | −8.7 % | 26.69 | −9.9 % | 0.9577 | +0.0053 | 0.9953 | +0.0003 | +30.1 % | 53.2 % | 0.034 | – | – | – | – | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 12.56 | −6.9 % | 27.17 | −8.2 % | 0.9550 | +0.0027 | 0.9960 | +0.0010 | +22.7 % | 64.5 % | 0.034 | 0.911 | 3.15 | 99 | 178 | 5 000 de 5 000 (100.0 %) | – | 1.707 | 1.707 | 29.77 | 29.8 | 10.0 |
| b6 | llegada | hoy recortado | 11.92 | −8.7 % | 26.41 | +2.1 % | 0.9573 | +0.0017 | 0.9947 | −0.0003 | +24.5 % | 57.1 % | 0.037 | – | – | – | – | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 11.88 | −9.0 % | 25.31 | −2.2 % | 0.9583 | +0.0027 | 0.9953 | +0.0003 | +17.8 % | 67.8 % | 0.037 | 0.916 | 3.08 | 98 | 176 | 5 000 de 5 000 (100.0 %) | – | 1.836 | 1.836 | 29.77 | 29.8 | 9.8 |
| b7 | llegada | hoy recortado | 11.72 | −6.1 % | 27.00 | +11.3 % | 0.9600 | +0.0057 | 0.9957 | −0.0003 | +19.6 % | 60.5 % | 0.037 | – | – | – | – | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 11.37 | −8.9 % | 25.87 | +6.6 % | 0.9610 | +0.0067 | 0.9967 | +0.0007 | +13.4 % | 70.7 % | 0.037 | 0.959 | 2.99 | 95 | 176 | 5 000 de 5 000 (100.0 %) | – | 1.912 | 1.912 | 29.81 | 29.8 | 9.6 |
| b8 | llegada | hoy recortado | 11.72 | −6.4 % | 24.40 | −0.2 % | 0.9603 | +0.0043 | 0.9970 | +0.0007 | +15.1 % | 63.5 % | 0.038 | – | – | – | – | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 11.63 | −7.1 % | 24.33 | −0.4 % | 0.9600 | +0.0040 | 0.9970 | +0.0007 | +9.4 % | 73.3 % | 0.038 | 0.957 | 2.96 | 93 | 173 | 5 000 de 5 000 (100.0 %) | – | 2.038 | 2.038 | 29.85 | 29.9 | 9.3 |
| b9 | llegada | hoy recortado | 11.43 | −5.7 % | 26.97 | +9.0 % | 0.9610 | +0.0020 | 0.9970 | +0.0000 | +11.0 % | 66.2 % | 0.035 | – | – | – | – | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 11.36 | −6.3 % | 23.79 | −3.9 % | 0.9613 | +0.0023 | 0.9977 | +0.0007 | +5.8 % | 75.6 % | 0.035 | 1.000 | 2.96 | 92 | 170 | 5 000 de 5 000 (100.0 %) | – | 2.136 | 2.136 | 29.82 | 29.8 | 9.4 |
| b10 | llegada | hoy | 11.88 | −0.6 % | 24.07 | +0.8 % | 0.9620 | +0.0023 | 0.9973 | +0.0000 | +7.3 % | 68.6 % | 0.039 | – | – | – | – | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 11.77 | −1.5 % | 24.85 | +4.1 % | 0.9620 | +0.0023 | 0.9970 | −0.0003 | +2.4 % | 77.6 % | 0.039 | 1.013 | 2.92 | 94 | 173 | 5 000 de 5 000 (100.0 %) | – | 2.252 | 2.252 | 29.86 | 29.9 | 9.3 |
| r1 | llegada | hoy | 11.47 | −4.0 % | 23.32 | −2.3 % | 0.9620 | +0.0023 | 0.9970 | −0.0003 | +2.4 % | 72.3 % | 0.036 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 11.47 | −4.0 % | 23.61 | −1.1 % | 0.9620 | +0.0023 | 0.9970 | −0.0003 | +3.5 % | 82.3 % | 0.036 | 1.197 | 3.35 | 106 | 182 | 5 000 de 5 000 (100.0 %) | – | 2.254 | 2.254 | 29.47 | 29.5 | 9.4 |
| r2 | llegada | hoy | 11.99 | +0.3 % | 24.53 | +2.7 % | 0.9587 | −0.0010 | 0.9973 | +0.0000 | +3.3 % | 76.6 % | 0.035 | – | – | – | – | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 11.61 | −2.8 % | 23.41 | −2.0 % | 0.9620 | +0.0023 | 0.9970 | −0.0003 | +4.6 % | 86.5 % | 0.035 | 1.255 | 3.48 | 111 | 188 | 5 000 de 5 000 (100.0 %) | – | 2.247 | 2.247 | 29.67 | 29.7 | 9.3 |
| r3 | llegada | hoy | 11.76 | −1.6 % | 23.93 | +0.2 % | 0.9627 | +0.0030 | 0.9970 | −0.0003 | +4.3 % | 80.3 % | 0.036 | – | – | – | – | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 11.45 | −4.1 % | 23.31 | −2.4 % | 0.9633 | +0.0037 | 0.9970 | −0.0003 | +5.6 % | 90.0 % | 0.036 | 1.261 | 3.55 | 112 | 189 | 5 000 de 5 000 (100.0 %) | – | 2.268 | 2.268 | 29.78 | 29.8 | 9.4 |

Las listas tras sanar cada medida. Las aristas de hoy son 793 267, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 246 915 | – | 246 915 | 0 | 0 | 143 654 | 40 865 | 5 551 |
| b1 | 435 761 | – | 242 011 | 193 750 | 0 | 5 | 4 | 3 067 |
| b2 | 480 154 | – | 236 096 | 244 058 | 0 | 1 | 1 | 3 262 |
| b3 | 523 519 | – | 229 669 | 293 850 | 0 | 0 | 0 | 3 443 |
| b4 | 566 237 | – | 223 002 | 343 235 | 0 | 0 | 0 | 3 686 |
| b5 | 608 735 | – | 216 236 | 392 499 | 0 | 0 | 0 | 3 923 |
| b6 | 650 565 | – | 209 380 | 441 185 | 0 | 0 | 0 | 4 168 |
| b7 | 691 639 | – | 202 448 | 489 191 | 0 | 0 | 0 | 4 431 |
| b8 | 732 378 | – | 195 576 | 536 802 | 0 | 0 | 0 | 4 672 |
| b9 | 772 775 | – | 188 629 | 584 146 | 0 | 0 | 0 | 4 914 |
| b10 | 812 628 | +2.4 % | 181 731 | 630 897 | 0 | 0 | 0 | 5 194 |
| r1 | 821 289 | +3.5 % | 144 986 | 676 303 | 0 | 22 | 17 | 5 110 |
| r2 | 829 550 | +4.6 % | 112 167 | 717 383 | 0 | 23 | 21 | 5 037 |
| r3 | 837 418 | +5.6 % | 83 959 | 753 459 | 0 | 19 | 18 | 4 970 |

- **Al acabar (r3):** 3.633 ms de CPU y 33.20 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 837 418 aristas, el 90.0 % por bloques; 19 huecos; 4 970 vectores sin ninguna arista.
- **Completados con la regla del lote:** 65 000 de 65 000 recientes de los postings que se asentaron (100.0 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.694 | 0.000 | 0.220 | 35.55 | 71.10 | 71.10 | 0.00 | 0.00 | 2 076 | 2 076 | 0.00 | 0.0 | 98.6 % |
| b2 | 3.505 | 0.000 | 0.222 | 34.60 | 69.20 | 69.20 | 0.00 | 0.00 | 2 021 | 2 021 | 0.00 | 0.0 | 98.6 % |
| b3 | 3.442 | 0.000 | 0.223 | 34.14 | 68.27 | 68.27 | 0.00 | 0.00 | 1 994 | 1 994 | 0.00 | 0.0 | 98.6 % |
| b4 | 3.434 | 0.000 | 0.223 | 33.85 | 67.70 | 67.70 | 0.00 | 0.00 | 1 977 | 1 977 | 0.00 | 0.0 | 98.6 % |
| b5 | 3.454 | 0.000 | 0.222 | 33.66 | 67.33 | 67.33 | 0.00 | 0.00 | 1 966 | 1 966 | 0.00 | 0.0 | 98.6 % |
| b6 | 3.490 | 0.000 | 0.223 | 33.53 | 67.05 | 67.05 | 0.00 | 0.00 | 1 958 | 1 958 | 0.00 | 0.0 | 98.6 % |
| b7 | 3.533 | 0.000 | 0.223 | 33.42 | 66.85 | 66.85 | 0.00 | 0.00 | 1 952 | 1 952 | 0.00 | 0.0 | 98.6 % |
| b8 | 3.581 | 0.000 | 0.223 | 33.35 | 66.69 | 66.69 | 0.00 | 0.00 | 1 947 | 1 947 | 0.00 | 0.0 | 98.6 % |
| b9 | 3.634 | 0.000 | 0.223 | 33.28 | 66.57 | 66.57 | 0.00 | 0.00 | 1 944 | 1 944 | 0.00 | 0.0 | 98.6 % |
| b10 | 3.690 | 0.000 | 0.224 | 33.23 | 66.47 | 66.47 | 0.00 | 0.00 | 1 941 | 1 941 | 0.00 | 0.0 | 98.6 % |
| r1 | 3.752 | 0.000 | 0.224 | 33.20 | 66.39 | 66.39 | 0.00 | 0.00 | 1 939 | 1 939 | 0.00 | 0.0 | 98.6 % |
| r2 | 3.808 | 0.000 | 0.225 | 33.19 | 66.39 | 66.39 | 0.00 | 0.00 | 1 939 | 1 939 | 0.00 | 0.0 | 98.6 % |
| r3 | 3.858 | 0.000 | 0.225 | 33.20 | 66.41 | 66.41 | 0.00 | 0.00 | 1 939 | 1 939 | 0.00 | 0.0 | 98.6 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 14 en todas las medidas.
- **Con las 1 000 queries del dataset** (hoy: 0.9567 con ef 20 y 0.9969 con ef 160), tras sanar y frente a hoy: b10, 0.9602 con ef 20 (+0.0035) y 0.9966 con ef 160 (−0.0003).

**umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0:hoy:16:votes:complete=16/1:code32`): aguanta con tendencia; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 16.81 | +0.0 % | 35.76 | +0.0 % | 0.9370 | +0.0000 | 0.9957 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 14.65 | −0.7 % | 33.41 | +4.0 % | 0.9513 | +0.0030 | 0.9953 | −0.0007 | +11.1 % | 0.0 % | 0.029 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 13.39 | −9.3 % | 29.83 | −7.1 % | 0.9577 | +0.0093 | 0.9970 | +0.0010 | +49.3 % | 44.5 % | 0.029 | 2.539 | 9.88 | 319 | 320 | 0.1 % | 0.000 | 0.00 |
| b2 | llegada | hoy recortado | 13.43 | −6.9 % | 29.23 | −10.5 % | 0.9543 | +0.0060 | 0.9963 | +0.0010 | +51.5 % | 37.7 % | 0.032 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 13.12 | −9.1 % | 26.89 | −17.7 % | 0.9597 | +0.0113 | 0.9953 | +0.0000 | +41.4 % | 50.8 % | 0.032 | 2.349 | 8.54 | 314 | 320 | 0.6 % | 0.000 | 0.01 |
| b3 | llegada | hoy recortado | 12.57 | −5.9 % | 25.47 | −17.1 % | 0.9617 | +0.0087 | 0.9957 | +0.0007 | +43.6 % | 43.6 % | 0.037 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 11.95 | −10.6 % | 28.12 | −8.4 % | 0.9627 | +0.0097 | 0.9953 | +0.0003 | +34.5 % | 56.1 % | 0.037 | 2.274 | 8.14 | 311 | 320 | 1.2 % | 0.001 | 0.01 |
| b4 | llegada | hoy recortado | 12.31 | −7.1 % | 27.36 | −11.5 % | 0.9627 | +0.0080 | 0.9957 | +0.0007 | +36.5 % | 48.7 % | 0.033 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 12.12 | −8.6 % | 27.36 | −11.5 % | 0.9620 | +0.0073 | 0.9957 | +0.0007 | +28.3 % | 60.5 % | 0.033 | 2.238 | 7.75 | 309 | 320 | 2.1 % | 0.001 | 0.02 |
| b5 | llegada | hoy recortado | 12.65 | −6.2 % | 29.11 | −1.7 % | 0.9560 | +0.0037 | 0.9953 | +0.0003 | +30.1 % | 53.1 % | 0.033 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 12.55 | −7.0 % | 27.04 | −8.7 % | 0.9573 | +0.0050 | 0.9957 | +0.0007 | +22.8 % | 64.4 % | 0.033 | 2.240 | 7.46 | 309 | 320 | 2.2 % | 0.001 | 0.03 |
| b6 | llegada | hoy recortado | 11.59 | −11.2 % | 26.35 | +1.8 % | 0.9583 | +0.0027 | 0.9950 | +0.0000 | +24.5 % | 57.0 % | 0.034 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 12.35 | −5.4 % | 25.57 | −1.2 % | 0.9600 | +0.0043 | 0.9953 | +0.0003 | +17.8 % | 67.6 % | 0.034 | 2.279 | 7.27 | 308 | 320 | 2.5 % | 0.001 | 0.03 |
| b7 | llegada | hoy recortado | 11.51 | −7.8 % | 26.23 | +8.1 % | 0.9613 | +0.0070 | 0.9957 | −0.0003 | +19.6 % | 60.3 % | 0.034 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 11.61 | −6.9 % | 24.77 | +2.1 % | 0.9637 | +0.0093 | 0.9963 | +0.0003 | +13.4 % | 70.5 % | 0.034 | 2.347 | 7.26 | 307 | 320 | 2.1 % | 0.001 | 0.03 |
| b8 | llegada | hoy recortado | 11.97 | −4.4 % | 25.93 | +6.1 % | 0.9603 | +0.0043 | 0.9967 | +0.0003 | +15.2 % | 63.3 % | 0.034 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 11.60 | −7.3 % | 24.61 | +0.7 % | 0.9613 | +0.0053 | 0.9970 | +0.0007 | +9.5 % | 73.0 % | 0.034 | 2.380 | 7.24 | 304 | 320 | 2.4 % | 0.001 | 0.03 |
| b9 | llegada | hoy recortado | 11.65 | −3.9 % | 26.97 | +9.0 % | 0.9627 | +0.0037 | 0.9967 | −0.0003 | +11.1 % | 65.9 % | 0.035 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 11.41 | −5.8 % | 24.53 | −0.9 % | 0.9620 | +0.0030 | 0.9973 | +0.0003 | +5.8 % | 75.3 % | 0.035 | 2.430 | 7.09 | 305 | 320 | 2.8 % | 0.001 | 0.03 |
| b10 | llegada | hoy | 11.84 | −0.9 % | 23.73 | −0.6 % | 0.9630 | +0.0033 | 0.9973 | +0.0000 | +7.4 % | 68.3 % | 0.035 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 11.63 | −2.7 % | 24.61 | +3.1 % | 0.9633 | +0.0037 | 0.9967 | −0.0007 | +2.5 % | 77.3 % | 0.035 | 2.484 | 7.17 | 306 | 320 | 2.7 % | 0.001 | 0.04 |
| r1 | llegada | hoy | 11.71 | −2.0 % | 24.60 | +3.0 % | 0.9637 | +0.0040 | 0.9967 | −0.0007 | +2.4 % | 72.0 % | 0.035 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 11.76 | −1.6 % | 23.52 | −1.5 % | 0.9630 | +0.0033 | 0.9967 | −0.0007 | +3.6 % | 82.1 % | 0.035 | 2.769 | 7.87 | 309 | 320 | 1.1 % | 0.001 | 0.02 |
| r2 | llegada | hoy | 11.67 | −2.3 % | 23.31 | −2.4 % | 0.9617 | +0.0020 | 0.9967 | −0.0007 | +3.3 % | 76.4 % | 0.039 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 11.65 | −2.5 % | 23.39 | −2.1 % | 0.9643 | +0.0047 | 0.9963 | −0.0010 | +4.6 % | 86.3 % | 0.039 | 2.791 | 7.86 | 304 | 320 | 1.1 % | 0.001 | 0.01 |
| r3 | llegada | hoy | 11.41 | −4.5 % | 23.45 | −1.8 % | 0.9637 | +0.0040 | 0.9963 | −0.0010 | +4.3 % | 80.2 % | 0.039 | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 11.37 | −4.8 % | 24.28 | +1.7 % | 0.9633 | +0.0037 | 0.9963 | −0.0010 | +5.6 % | 89.8 % | 0.039 | 2.852 | 8.04 | 311 | 320 | 1.2 % | 0.001 | 0.01 |

Las listas tras sanar cada medida. Las aristas de hoy son 793 267, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 246 915 | – | 246 915 | 0 | 0 | 143 654 | 40 865 | 5 551 |
| b1 | 435 811 | – | 241 978 | 193 833 | 0 | 1 | 1 | 3 064 |
| b2 | 480 227 | – | 236 183 | 244 044 | 0 | 0 | 0 | 3 260 |
| b3 | 523 715 | – | 229 964 | 293 751 | 0 | 0 | 0 | 3 439 |
| b4 | 566 496 | – | 223 556 | 342 940 | 0 | 0 | 0 | 3 679 |
| b5 | 609 029 | – | 217 067 | 391 962 | 0 | 0 | 0 | 3 915 |
| b6 | 650 927 | – | 210 640 | 440 287 | 0 | 0 | 0 | 4 166 |
| b7 | 691 997 | – | 204 056 | 487 941 | 0 | 0 | 0 | 4 430 |
| b8 | 732 733 | – | 197 492 | 535 241 | 0 | 0 | 0 | 4 669 |
| b9 | 773 139 | – | 190 923 | 582 216 | 0 | 0 | 0 | 4 906 |
| b10 | 813 084 | +2.5 % | 184 292 | 628 792 | 0 | 0 | 0 | 5 181 |
| r1 | 821 782 | +3.6 % | 146 996 | 674 786 | 0 | 7 | 6 | 5 099 |
| r2 | 830 057 | +4.6 % | 113 766 | 716 291 | 0 | 3 | 3 | 5 023 |
| r3 | 837 947 | +5.6 % | 85 241 | 752 706 | 0 | 2 | 2 | 4 953 |

- **Al acabar (r3):** 3.161 ms de CPU y 7.83 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 837 947 aristas, el 89.8 % por bloques; 2 huecos; 4 953 vectores sin ninguna arista.
- **Mal cubiertos:** 1 109 de 65 000 vectores comprobados al asentarse su posting (1.7 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.315 | 0.037 | 0.038 | 9.88 | 50.05 | 24.28 | 30.30 | 4.52 | 862 | 619 | 0.64 | 284.4 | 97.5 % |
| b2 | 3.217 | 0.034 | 0.038 | 9.21 | 47.14 | 22.91 | 28.71 | 4.48 | 808 | 580 | 0.59 | 267.4 | 97.5 % |
| b3 | 3.158 | 0.032 | 0.037 | 8.86 | 45.26 | 22.15 | 27.54 | 4.43 | 776 | 559 | 0.57 | 256.6 | 97.5 % |
| b4 | 3.119 | 0.031 | 0.037 | 8.59 | 43.78 | 21.57 | 26.61 | 4.39 | 752 | 543 | 0.55 | 248.5 | 97.5 % |
| b5 | 3.096 | 0.030 | 0.037 | 8.37 | 42.52 | 21.09 | 25.79 | 4.35 | 731 | 530 | 0.53 | 242.0 | 97.5 % |
| b6 | 3.088 | 0.029 | 0.037 | 8.19 | 41.54 | 20.71 | 25.16 | 4.33 | 715 | 519 | 0.52 | 237.0 | 97.5 % |
| b7 | 3.091 | 0.028 | 0.037 | 8.06 | 40.70 | 20.42 | 24.58 | 4.29 | 702 | 511 | 0.51 | 233.1 | 97.5 % |
| b8 | 3.097 | 0.027 | 0.037 | 7.96 | 40.15 | 20.20 | 24.22 | 4.27 | 693 | 505 | 0.51 | 229.7 | 97.5 % |
| b9 | 3.108 | 0.027 | 0.037 | 7.87 | 39.53 | 19.98 | 23.79 | 4.24 | 683 | 499 | 0.50 | 226.9 | 97.5 % |
| b10 | 3.122 | 0.026 | 0.037 | 7.80 | 39.01 | 19.82 | 23.40 | 4.22 | 676 | 495 | 0.49 | 224.4 | 97.5 % |
| r1 | 3.159 | 0.026 | 0.037 | 7.81 | 39.14 | 19.82 | 23.52 | 4.20 | 677 | 496 | 0.49 | 225.9 | 97.5 % |
| r2 | 3.192 | 0.026 | 0.037 | 7.81 | 39.23 | 19.82 | 23.60 | 4.19 | 678 | 496 | 0.50 | 226.8 | 97.5 % |
| r3 | 3.225 | 0.027 | 0.037 | 7.83 | 39.33 | 19.85 | 23.66 | 4.19 | 680 | 497 | 0.50 | 228.1 | 97.5 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 635 en todas las medidas.
- **Con las 1 000 queries del dataset** (hoy: 0.9567 con ef 20 y 0.9969 con ef 160), tras sanar y frente a hoy: b10, 0.9610 con ef 20 (+0.0043) y 0.9966 con ef 160 (−0.0003).

**umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0:hoy:16:votes:complete=16/1:code16`): aguanta con tendencia; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 16.81 | +0.0 % | 35.76 | +0.0 % | 0.9370 | +0.0000 | 0.9957 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy recortado | 14.65 | −0.7 % | 33.41 | +4.0 % | 0.9513 | +0.0030 | 0.9953 | −0.0007 | +11.1 % | 0.0 % | 0.029 | – | – | – | – | – | – | – |
| b1 | sanada | hoy recortado | 13.35 | −9.6 % | 29.48 | −8.2 % | 0.9550 | +0.0067 | 0.9973 | +0.0013 | +49.6 % | 44.6 % | 0.029 | 2.423 | 9.89 | 318 | 320 | 0.2 % | 0.000 | 0.00 |
| b2 | llegada | hoy recortado | 13.48 | −6.6 % | 27.59 | −15.6 % | 0.9567 | +0.0083 | 0.9957 | +0.0003 | +51.7 % | 37.7 % | 0.032 | – | – | – | – | – | – | – |
| b2 | sanada | hoy recortado | 13.15 | −8.9 % | 25.87 | −20.8 % | 0.9603 | +0.0120 | 0.9973 | +0.0020 | +41.7 % | 50.9 % | 0.032 | 2.235 | 8.50 | 312 | 320 | 0.7 % | 0.000 | 0.01 |
| b3 | llegada | hoy recortado | 11.99 | −10.3 % | 24.12 | −21.5 % | 0.9627 | +0.0097 | 0.9973 | +0.0023 | +44.0 % | 43.8 % | 0.032 | – | – | – | – | – | – | – |
| b3 | sanada | hoy recortado | 11.97 | −10.4 % | 25.05 | −18.4 % | 0.9653 | +0.0123 | 0.9967 | +0.0017 | +35.0 % | 56.2 % | 0.032 | 2.183 | 7.95 | 304 | 320 | 1.1 % | 0.001 | 0.01 |
| b4 | llegada | hoy recortado | 12.27 | −7.4 % | 25.69 | −16.9 % | 0.9643 | +0.0097 | 0.9960 | +0.0010 | +36.9 % | 48.9 % | 0.034 | – | – | – | – | – | – | – |
| b4 | sanada | hoy recortado | 12.00 | −9.5 % | 26.39 | −14.6 % | 0.9630 | +0.0083 | 0.9963 | +0.0013 | +28.9 % | 60.7 % | 0.034 | 2.116 | 7.45 | 302 | 320 | 2.4 % | 0.001 | 0.03 |
| b5 | llegada | hoy recortado | 12.80 | −5.1 % | 26.75 | −9.7 % | 0.9597 | +0.0073 | 0.9957 | +0.0007 | +30.6 % | 53.3 % | 0.034 | – | – | – | – | – | – | – |
| b5 | sanada | hoy recortado | 12.53 | −7.1 % | 27.19 | −8.2 % | 0.9567 | +0.0043 | 0.9957 | +0.0007 | +23.4 % | 64.5 % | 0.034 | 2.126 | 7.19 | 297 | 320 | 2.2 % | 0.001 | 0.03 |
| b6 | llegada | hoy recortado | 11.91 | −8.8 % | 25.95 | +0.3 % | 0.9600 | +0.0043 | 0.9950 | +0.0000 | +25.1 % | 57.1 % | 0.037 | – | – | – | – | – | – | – |
| b6 | sanada | hoy recortado | 11.56 | −11.4 % | 26.39 | +2.0 % | 0.9620 | +0.0063 | 0.9957 | +0.0007 | +18.5 % | 67.8 % | 0.037 | 2.208 | 7.21 | 300 | 320 | 2.7 % | 0.001 | 0.04 |
| b7 | llegada | hoy recortado | 11.48 | −8.0 % | 26.44 | +9.0 % | 0.9627 | +0.0083 | 0.9957 | −0.0003 | +20.2 % | 60.5 % | 0.034 | – | – | – | – | – | – | – |
| b7 | sanada | hoy recortado | 11.52 | −7.7 % | 24.75 | +2.0 % | 0.9610 | +0.0067 | 0.9953 | −0.0007 | +14.1 % | 70.7 % | 0.034 | 2.205 | 6.96 | 291 | 320 | 2.9 % | 0.001 | 0.04 |
| b8 | llegada | hoy recortado | 11.89 | −5.0 % | 26.05 | +6.6 % | 0.9613 | +0.0053 | 0.9963 | +0.0000 | +15.8 % | 63.5 % | 0.034 | – | – | – | – | – | – | – |
| b8 | sanada | hoy recortado | 11.56 | −7.7 % | 26.96 | +10.3 % | 0.9640 | +0.0080 | 0.9967 | +0.0003 | +10.2 % | 73.2 % | 0.034 | 2.249 | 6.91 | 294 | 319 | 3.0 % | 0.001 | 0.04 |
| b9 | llegada | hoy recortado | 11.52 | −5.0 % | 25.25 | +2.0 % | 0.9620 | +0.0030 | 0.9970 | +0.0000 | +11.7 % | 66.1 % | 0.036 | – | – | – | – | – | – | – |
| b9 | sanada | hoy recortado | 11.75 | −3.1 % | 26.01 | +5.1 % | 0.9620 | +0.0030 | 0.9970 | +0.0000 | +6.5 % | 75.5 % | 0.036 | 2.340 | 6.96 | 294 | 320 | 3.3 % | 0.002 | 0.04 |
| b10 | llegada | hoy | 12.03 | +0.7 % | 24.91 | +4.3 % | 0.9610 | +0.0013 | 0.9963 | −0.0010 | +8.0 % | 68.5 % | 0.036 | – | – | – | – | – | – | – |
| b10 | sanada | hoy | 12.15 | +1.7 % | 24.99 | +4.6 % | 0.9613 | +0.0017 | 0.9963 | −0.0010 | +3.2 % | 77.5 % | 0.036 | 2.410 | 6.91 | 292 | 319 | 2.8 % | 0.002 | 0.04 |
| r1 | llegada | hoy | 12.09 | +1.2 % | 24.99 | +4.6 % | 0.9613 | +0.0017 | 0.9960 | −0.0013 | +3.2 % | 72.2 % | 0.039 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 11.73 | −1.8 % | 24.29 | +1.7 % | 0.9637 | +0.0040 | 0.9963 | −0.0010 | +4.3 % | 82.2 % | 0.039 | 2.694 | 7.72 | 298 | 320 | 1.6 % | 0.001 | 0.02 |
| r2 | llegada | hoy | 11.77 | −1.5 % | 24.17 | +1.2 % | 0.9643 | +0.0047 | 0.9963 | −0.0010 | +4.2 % | 76.6 % | 0.042 | – | – | – | – | – | – | – |
| r2 | sanada | hoy | 11.67 | −2.3 % | 23.91 | +0.1 % | 0.9637 | +0.0040 | 0.9967 | −0.0007 | +5.4 % | 86.4 % | 0.042 | 2.783 | 7.92 | 298 | 320 | 0.8 % | 0.000 | 0.01 |
| r3 | llegada | hoy | 11.87 | −0.7 % | 24.71 | +3.5 % | 0.9647 | +0.0050 | 0.9967 | −0.0007 | +5.3 % | 80.3 % | 0.039 | – | – | – | – | – | – | – |
| r3 | sanada | hoy | 11.75 | −1.7 % | 24.08 | +0.8 % | 0.9630 | +0.0033 | 0.9967 | −0.0007 | +6.5 % | 89.9 % | 0.039 | 2.806 | 8.00 | 305 | 320 | 1.0 % | 0.001 | 0.01 |

Las listas tras sanar cada medida. Las aristas de hoy son 793 267, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 246 915 | – | 246 915 | 0 | 0 | 143 654 | 40 865 | 5 551 |
| b1 | 436 453 | – | 241 981 | 194 472 | 0 | 0 | 0 | 3 041 |
| b2 | 481 472 | – | 236 176 | 245 296 | 0 | 0 | 0 | 3 205 |
| b3 | 525 436 | – | 229 983 | 295 453 | 0 | 0 | 0 | 3 345 |
| b4 | 568 930 | – | 223 605 | 345 325 | 0 | 0 | 0 | 3 544 |
| b5 | 612 108 | – | 217 230 | 394 878 | 0 | 0 | 0 | 3 752 |
| b6 | 654 510 | – | 210 796 | 443 714 | 0 | 0 | 0 | 3 970 |
| b7 | 696 157 | – | 204 241 | 491 916 | 0 | 0 | 0 | 4 204 |
| b8 | 737 224 | – | 197 704 | 539 520 | 0 | 0 | 0 | 4 434 |
| b9 | 778 228 | – | 191 045 | 587 183 | 0 | 0 | 0 | 4 657 |
| b10 | 818 649 | +3.2 % | 184 437 | 634 212 | 0 | 0 | 0 | 4 903 |
| r1 | 827 661 | +4.3 % | 147 132 | 680 529 | 0 | 5 | 3 | 4 786 |
| r2 | 836 443 | +5.4 % | 113 894 | 722 549 | 0 | 3 | 2 | 4 683 |
| r3 | 844 863 | +6.5 % | 85 336 | 759 527 | 0 | 2 | 2 | 4 580 |

- **Al acabar (r3):** 3.065 ms de CPU y 7.68 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 844 863 aristas, el 89.9 % por bloques; 2 huecos; 4 580 vectores sin ninguna arista.
- **Mal cubiertos:** 1 235 de 65 000 vectores comprobados al asentarse su posting (1.9 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 3.179 | 0.023 | 0.037 | 9.89 | 39.72 | 22.83 | 19.94 | 3.04 | 765 | 606 | 0.64 | 142.7 | 97.5 % |
| b2 | 3.083 | 0.021 | 0.037 | 9.20 | 37.36 | 21.44 | 18.96 | 3.05 | 715 | 566 | 0.59 | 133.4 | 97.5 % |
| b3 | 3.033 | 0.019 | 0.037 | 8.79 | 35.78 | 20.60 | 18.21 | 3.02 | 684 | 542 | 0.56 | 127.9 | 97.5 % |
| b4 | 2.991 | 0.019 | 0.037 | 8.46 | 34.45 | 19.92 | 17.53 | 3.00 | 659 | 522 | 0.54 | 123.0 | 97.5 % |
| b5 | 2.968 | 0.018 | 0.037 | 8.21 | 33.38 | 19.40 | 16.95 | 2.97 | 639 | 508 | 0.52 | 119.2 | 97.5 % |
| b6 | 2.966 | 0.017 | 0.037 | 8.05 | 32.69 | 19.06 | 16.59 | 2.95 | 626 | 498 | 0.51 | 116.9 | 97.5 % |
| b7 | 2.965 | 0.017 | 0.037 | 7.90 | 31.94 | 18.74 | 16.13 | 2.93 | 613 | 489 | 0.50 | 114.5 | 97.5 % |
| b8 | 2.969 | 0.016 | 0.037 | 7.78 | 31.42 | 18.49 | 15.86 | 2.92 | 604 | 482 | 0.49 | 112.5 | 97.5 % |
| b9 | 2.982 | 0.016 | 0.037 | 7.70 | 30.98 | 18.30 | 15.59 | 2.91 | 596 | 477 | 0.49 | 111.2 | 97.5 % |
| b10 | 3.000 | 0.016 | 0.037 | 7.62 | 30.55 | 18.13 | 15.31 | 2.89 | 589 | 472 | 0.48 | 109.8 | 97.5 % |
| r1 | 3.040 | 0.016 | 0.037 | 7.63 | 30.67 | 18.15 | 15.41 | 2.88 | 591 | 473 | 0.48 | 110.6 | 97.5 % |
| r2 | 3.082 | 0.016 | 0.038 | 7.66 | 30.85 | 18.19 | 15.54 | 2.88 | 593 | 474 | 0.49 | 111.4 | 97.5 % |
| r3 | 3.118 | 0.016 | 0.038 | 7.68 | 30.98 | 18.24 | 15.61 | 2.87 | 595 | 476 | 0.49 | 112.3 | 97.5 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 690 en todas las medidas.
- **Con las 1 000 queries del dataset** (hoy: 0.9567 con ef 20 y 0.9969 con ef 160), tras sanar y frente a hoy: b10, 0.9587 con ef 20 (+0.0020) y 0.9965 con ef 160 (−0.0004).

