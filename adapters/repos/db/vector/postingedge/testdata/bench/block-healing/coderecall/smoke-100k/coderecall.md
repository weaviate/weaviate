**100k: 100 000 vectores vivos en 411 postings; muestra de 500, código de 13 palabras (832 bits con su cabecera), 768 dimensiones. 4 s de CPU, 1 s en todo.**

| candidatos | vectores | por vector | K = 16 | K = 24 | K = 32 | K = 48 | K = 64 | K = 96 | K = 128 | K = 192 | K = 256 | K que llega a 0.94 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sus cuatro primeros bloques (su posting y los 60 más cercanos): decide | 500 | 15310 | 0.7859 (0.62) | 0.9089 (0.75) | 0.9527 (0.88) | 0.9829 (0.94) | 0.9919 (0.94) | 0.9978 (1.00) | 0.9991 (1.00) | 0.9999 (1.00) | 0.9999 (1.00) | 29 |
| el bloque de su semilla (16 postings), todos los candidatos | 500 | 3990 | 0.7786 (0.62) | 0.9054 (0.75) | 0.9521 (0.88) | 0.9825 (0.94) | 0.9926 (1.00) | 0.9978 (1.00) | 0.9990 (1.00) | 0.9998 (1.00) | 1.0000 (1.00) | 30 |
| el mismo bloque, sin los de su posting | 500 | 3734 | 0.7439 (0.56) | 0.8680 (0.75) | 0.9220 (0.81) | 0.9683 (0.88) | 0.9849 (0.94) | 0.9949 (1.00) | 0.9982 (1.00) | 0.9998 (1.00) | 1.0000 (1.00) | 37 |

Cada celda: la media sobre la muestra de la fracción de sus 16 más cercanos por distancia exacta que cae entre los K primeros por código, y entre paréntesis el percentil 10 por vector. La última columna, el menor K, de uno en uno, con el que la media llega a 0.94, del histograma de puestos.

**La alternativa intermedia:** guardar los K primeros por código de cada uno de los cuatro bloques y leerlos exactos al asentarse. De los 16 más cercanos por distancia exacta de los cuatro bloques, cuántos caen entre los K primeros por código de su propio bloque.

| K por bloque | lecturas por reciente al asentarse | recall | percentil 10 |
| --- | --- | --- | --- |
| 16 | 64 | 0.8456 | 0.69 |
| 24 | 96 | 0.9410 | 0.81 |
| 32 | 128 | 0.9732 | 0.94 |
| 48 | 192 | 0.9909 | 0.94 |
| 64 | 256 | 0.9965 | 1.00 |
| 96 | 384 | 0.9992 | 1.00 |
| 128 | 512 | 0.9998 | 1.00 |
| 192 | 768 | 0.9999 | 1.00 |
| 256 | 1024 | 1.0000 | 1.00 |

El menor K por bloque, de uno en uno, con el que la media llega a 0.94: 24, 96 lecturas por reciente.

**Por la regla del usuario, enmendada: con K = 32 sobre los cuatro bloques se recupera 0.9527 de media, 0.94 o más: corren los cuatro brazos.**
