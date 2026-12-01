**1M: 990 000 vectores en 4 107 postings, 1000 queries. Parte de 940 500 vectores; 1 ráfagas de 49 500 y 1 rondas de recambio.**

- **El índice de hoy, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **Las referencias:** de la última ráfaga en adelante, el índice de hoy; antes, el índice de hoy recortado a los mismos vectores, con sus huecos, que es peor que un índice de verdad de ese tamaño: favorece al mecanismo y no decide nada.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU por vector llegado.
- **La llegada cuenta 0.69 ms de CPU por vector en el coste acumulado:** es la medida en las tandas anteriores, buscar el centroide y la lista provisional. La simulación no busca el centroide; lo que sí ejecuta de la llegada, la lista provisional y los avisos, va medido en su columna.

| brazo | veredicto | completa la calidad | CPU y postings cargados por vector llegado, al acabar | medidas con el conjunto entero | fuera | saltos de ef | pérdida de recall en un recambio completo, ef 20 | ef 160 | acabó | tocado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse | aguanta | sí | 5.989 ms y 62.18 | 2 | ninguna | ninguno | menos de 3 rondas | menos de 3 rondas | entero | no |
| umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse | aguanta | sí | 5.664 ms y 61.55 | 2 | ninguna | ninguno | menos de 3 rondas | menos de 3 rondas | entero | no |
| umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | aguanta | sí | 7.821 ms y 15.20 | 2 | ninguna | ninguno | menos de 3 rondas | menos de 3 rondas | entero | no |
| umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse | aguanta | sí | 6.869 ms y 13.58 | 2 | ninguna | ninguno | menos de 3 rondas | menos de 3 rondas | entero | no |

Una forma completa la calidad si de la última ráfaga en adelante no quedan dos medidas seguidas fuera, durante todas las rondas, con una CPU acumulada por vector llegado por debajo de la de un insert de hoy (9.40 ms).
Entre las que completan, la que menos CPU gasta: umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse, con 5.664 ms y 61.55 postings cargados por vector llegado.

La pérdida es la pendiente por mínimos cuadrados del recall sobre las medidas sanadas de las rondas, por las 20 rondas de un recambio completo, con el signo cambiado: positiva es recall que se pierde. Los límites de la tendencia son 0.0030 con ef 20 y 0.0015 con ef 160.

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=100:code32`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 18.96 | +0.0 % | 73.33 | +0.0 % | 0.9491 | +0.0000 | 0.9897 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | +0.8 % | 0.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy | 18.42 | −0.5 % | 63.66 | −8.5 % | 0.9502 | −0.0001 | 0.9909 | +0.0008 | +0.0 % | 11.6 % | 0.069 | 2.324 | 4.56 | 111 | 210 | 49 500 de 49 500 (100.0 %) | – | 2.746 | 2.746 | 57.33 | 57.3 | 5.1 |
| r1 | llegada | hoy | 18.93 | +2.3 % | 73.67 | +5.8 % | 0.9491 | −0.0012 | 0.9893 | −0.0008 | −2.7 % | 11.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.40 | −0.6 % | 62.92 | −9.6 % | 0.9516 | +0.0013 | 0.9910 | +0.0009 | +1.9 % | 24.6 % | 0.069 | 2.734 | 5.45 | 129 | 230 | 49 500 de 49 500 (100.0 %) | – | 2.750 | 2.750 | 57.03 | 57.0 | 6.2 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 8 165 371 | – | 8 165 371 | 0 | 0 | 232 506 | 198 243 | 47 477 |
| b1 | 8 874 280 | +0.0 % | 7 843 637 | 1 030 643 | 0 | 11 | 10 | 47 423 |
| r1 | 9 043 237 | +1.9 % | 6 819 941 | 2 223 296 | 0 | 878 | 501 | 45 286 |

- **Al acabar (r1):** 5.989 ms de CPU y 62.18 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 043 237 aristas, el 24.6 % por bloques; 878 huecos; 45 286 vectores sin ninguna arista.
- **Completados con la regla del lote:** 99 000 de 99 000 recientes de los postings que se asentaron (100.0 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 6.063 | 0.000 | 0.282 | 61.89 | 123.79 | 123.79 | 0.00 | 0.00 | 3 615 | 3 615 | 0.00 | 0.0 | 97.1 % |
| r1 | 6.275 | 0.000 | 0.287 | 62.18 | 124.37 | 124.37 | 0.00 | 0.00 | 3 632 | 3 632 | 0.00 | 0.0 | 97.1 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 73 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b1, 0.9503 con ef 20 (+0.0002) y 0.9909 con ef 160 (+0.0004).

**umbral 0.50, núcleo de hoy, G = 16, completa al azar el 100 % con la regla del lote, solo aristas al asentarse** (`0.5:hoy:16:batch=100:code16`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | completados con la regla del lote | de ellos, mal cubiertos | CPU de completar, ms por vector llegado | por vector completado | postings distintos cargados, por vector llegado | por vector completado | entradas por vector llegado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 18.96 | +0.0 % | 73.33 | +0.0 % | 0.9491 | +0.0000 | 0.9897 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | +0.8 % | 0.0 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| b1 | sanada | hoy | 18.43 | −0.4 % | 63.67 | −8.5 % | 0.9502 | −0.0001 | 0.9909 | +0.0008 | +0.0 % | 11.6 % | 0.069 | 1.971 | 3.88 | 97 | 181 | 49 500 de 49 500 (100.0 %) | – | 2.753 | 2.753 | 57.33 | 57.3 | 10.3 |
| r1 | llegada | hoy | 18.95 | +2.3 % | 73.88 | +6.1 % | 0.9493 | −0.0010 | 0.9893 | −0.0008 | −2.7 % | 11.2 % | 0.069 | – | – | – | – | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.42 | −0.5 % | 62.93 | −9.6 % | 0.9517 | +0.0014 | 0.9910 | +0.0009 | +1.9 % | 24.5 % | 0.069 | 2.437 | 4.86 | 117 | 206 | 49 500 de 49 500 (100.0 %) | – | 2.761 | 2.761 | 57.03 | 57.0 | 11.3 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 8 165 371 | – | 8 165 371 | 0 | 0 | 232 506 | 198 243 | 47 477 |
| b1 | 8 874 206 | +0.0 % | 7 848 286 | 1 025 920 | 0 | 17 | 16 | 47 424 |
| r1 | 9 042 760 | +1.9 % | 6 824 050 | 2 218 710 | 0 | 1 235 | 696 | 45 288 |

- **Al acabar (r1):** 5.664 ms de CPU y 61.55 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 042 760 aristas, el 24.5 % por bloques; 1 235 huecos; 45 288 vectores sin ninguna arista.
- **Completados con la regla del lote:** 99 000 de 99 000 recientes de los postings que se asentaron (100.0 %), en todas las medidas, elegidos al azar por un hash de su id.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 5.713 | 0.000 | 0.286 | 61.21 | 122.42 | 122.42 | 0.00 | 0.00 | 3 575 | 3 575 | 0.00 | 0.0 | 97.1 % |
| r1 | 5.955 | 0.000 | 0.291 | 61.55 | 123.10 | 123.10 | 0.00 | 0.00 | 3 595 | 3 595 | 0.00 | 0.0 | 97.1 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 37 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b1, 0.9503 con ef 20 (+0.0002) y 0.9909 con ef 160 (+0.0004).

**umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0:hoy:16:votes:complete=16/1:code32`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 18.96 | +0.0 % | 73.33 | +0.0 % | 0.9491 | +0.0000 | 0.9897 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | +0.8 % | 0.0 % | 0.070 | – | – | – | – | – | – | – |
| b1 | sanada | hoy | 18.85 | +1.8 % | 65.63 | −5.7 % | 0.9493 | −0.0010 | 0.9905 | +0.0004 | +0.0 % | 11.8 % | 0.070 | 6.364 | 13.81 | 315 | 320 | 17.5 % | 0.013 | 0.29 |
| r1 | llegada | hoy | 18.91 | +2.1 % | 74.33 | +6.8 % | 0.9490 | −0.0013 | 0.9891 | −0.0010 | −2.6 % | 11.4 % | 0.068 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.34 | −0.9 % | 62.70 | −9.9 % | 0.9500 | −0.0003 | 0.9910 | +0.0009 | +1.9 % | 24.8 % | 0.068 | 7.829 | 16.05 | 315 | 320 | 14.3 % | 0.010 | 0.24 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 8 165 371 | – | 8 165 371 | 0 | 0 | 232 506 | 198 243 | 47 477 |
| b1 | 8 874 594 | +0.0 % | 7 826 255 | 1 048 339 | 0 | 0 | 0 | 47 410 |
| r1 | 9 044 811 | +1.9 % | 6 803 002 | 2 241 809 | 0 | 121 | 44 | 45 267 |

- **Al acabar (r1):** 7.821 ms de CPU y 15.20 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 044 811 aristas, el 24.8 % por bloques; 121 huecos; 45 267 vectores sin ninguna arista.
- **Mal cubiertos:** 15 737 de 99 000 vectores comprobados al asentarse su posting (15.9 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 7.537 | 0.392 | 0.056 | 14.10 | 93.22 | 34.45 | 65.02 | 6.24 | 1 435 | 882 | 0.86 | 379.9 | 95.7 % |
| r1 | 8.362 | 0.485 | 0.056 | 15.20 | 109.79 | 36.73 | 79.40 | 6.34 | 1 634 | 947 | 0.93 | 466.5 | 95.7 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 189 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b1, 0.9502 con ef 20 (+0.0001) y 0.9908 con ef 160 (+0.0003).

**umbral 0.00, núcleo de hoy, G = 16, parejas por votos, completa a los mal cubiertos (N = 16, m = 1), solo aristas al asentarse** (`0:hoy:16:votes:complete=16/1:code16`): aguanta; entero.

| medida | estado | referencia | 0.95: cargas | frente a la referencia | 0.99: cargas | frente a la referencia | recall con ef 20 | frente a la referencia | con ef 160 | frente a la referencia | aristas frente a la referencia | aristas por bloques | CPU de la llegada medida aquí, ms por vector | CPU de los cruces, ms | postings cargados por vector | alcance: mediana | p90 | mal cubiertos | CPU de completarlos, ms por vector | postings que cargan, por vector |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | partida | hoy recortado | 18.96 | +0.0 % | 73.33 | +0.0 % | 0.9491 | +0.0000 | 0.9897 | +0.0000 | +0.0 % | 0.0 % | – | – | – | – | – | – | – | – |
| b1 | llegada | hoy | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | +0.8 % | 0.0 % | 0.067 | – | – | – | – | – | – | – |
| b1 | sanada | hoy | 18.85 | +1.8 % | 66.84 | −4.0 % | 0.9497 | −0.0006 | 0.9907 | +0.0006 | +0.0 % | 11.8 % | 0.067 | 5.411 | 11.97 | 313 | 320 | 21.0 % | 0.016 | 0.39 |
| r1 | llegada | hoy | 19.42 | +4.9 % | 74.36 | +6.8 % | 0.9484 | −0.0019 | 0.9891 | −0.0010 | −2.6 % | 11.3 % | 0.067 | – | – | – | – | – | – | – |
| r1 | sanada | hoy | 18.47 | −0.2 % | 63.73 | −8.4 % | 0.9508 | +0.0005 | 0.9907 | +0.0006 | +2.0 % | 24.8 % | 0.067 | 6.893 | 14.50 | 314 | 320 | 17.5 % | 0.013 | 0.32 |

Las listas tras sanar cada medida. Las aristas de hoy son 8 873 952, y solo se comparan con ellas las medidas con el conjunto entero.

| medida | aristas | frente a las de hoy | heredadas | por bloques | entradas del propio posting | huecos | listas con hueco | vectores sin ninguna arista |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b0 | 8 165 371 | – | 8 165 371 | 0 | 0 | 232 506 | 198 243 | 47 477 |
| b1 | 8 876 776 | +0.0 % | 7 830 880 | 1 045 896 | 0 | 0 | 0 | 47 353 |
| r1 | 9 048 867 | +2.0 % | 6 807 360 | 2 241 507 | 0 | 133 | 52 | 45 132 |

- **Al acabar (r1):** 6.869 ms de CPU y 13.58 postings cargados por vector llegado, acumulados desde el principio (la CPU, con la llegada, los cruces, las completaciones y las búsquedas propias); 9 048 867 aristas, el 24.8 % por bloques; 133 huecos; 45 132 vectores sin ninguna arista.
- **Mal cubiertos:** 19 091 de 99 000 vectores comprobados al asentarse su posting (19.3 %), en todas las medidas.

**Coste completo** (contadores: no cambian ninguna decisión). Acumulado desde el principio, por vector llegado. La CPU: la llegada contada, los cruces, las completaciones y las búsquedas propias (la del coste de arriba), más los votos que planificaron un bloque (su parte de la CPU de contarlos, en proporción a las listas que leyeron) y las búsquedas en el grafo de centroides. Las filas: dos por posting cargado (miembros y aristas), más las de aristas que leen los votos de postings que su bloque no carga; sin caché, y guardando las de la pasada de una semilla. Los bytes, con 49.0 KB una fila de miembros y 9.4 KB una de aristas.

| medida | CPU completa, ms | de ella, votos usados | búsquedas en el grafo de centroides | postings cargados | filas, sin caché | con caché de la semilla | de ellas, de aristas de los votos: sin caché | con caché | KB leídos, sin caché | con caché | recuentos usados | listas antiguas leídas en el primer salto | el grafo encuentra de los de fuerza bruta |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b1 | 6.368 | 0.181 | 0.058 | 12.35 | 61.17 | 28.94 | 36.46 | 4.23 | 1 064 | 761 | 0.75 | 164.5 | 95.7 % |
| r1 | 7.154 | 0.228 | 0.057 | 13.58 | 72.98 | 31.49 | 45.81 | 4.32 | 1 224 | 834 | 0.83 | 204.9 | 95.7 % |
- **El 90 % de las aristas por bloques:** no se alcanza.
- **El alcance** es hasta qué vecino llegó de semilla cada posting antes de asentarse, sobre los postings que tenían recientes; el mayor de todas las medidas, 320; postings que agotaron los 320 vecinos que guarda la copia, 441 en todas las medidas.
- **Con las 10 000 queries del dataset** (hoy: 0.9501 con ef 20 y 0.9905 con ef 160), tras sanar y frente a hoy: b1, 0.9503 con ef 20 (+0.0002) y 0.9908 con ef 160 (+0.0002).

