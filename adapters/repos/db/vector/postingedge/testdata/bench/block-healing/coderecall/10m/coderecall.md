**10M: 10 000 000 vectores vivos en 40 284 postings; muestra de 10 000, código de 13 palabras (832 bits con su cabecera), 768 dimensiones. 138 s de CPU, 137 s en todo.**

| candidatos | vectores | por vector | K = 16 | K = 24 | K = 32 | K = 48 | K = 64 | K = 96 | K = 128 | K = 192 | K = 256 | K que llega a 0.94 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sus cuatro primeros bloques (su posting y los 60 más cercanos): decide | 10 000 | 15 593 | 0.6717 (0.50) | 0.7889 (0.62) | 0.8521 (0.69) | 0.9169 (0.75) | 0.9470 (0.81) | 0.9738 (0.94) | 0.9850 (0.94) | 0.9935 (1.00) | 0.9969 (1.00) | 60 |
| el bloque de su semilla (16 postings), todos los candidatos | 10 000 | 4 104 | 0.6691 (0.50) | 0.7899 (0.62) | 0.8554 (0.69) | 0.9221 (0.81) | 0.9524 (0.88) | 0.9792 (0.94) | 0.9893 (0.94) | 0.9964 (1.00) | 0.9985 (1.00) | 57 |
| el mismo bloque, sin los de su posting | 10 000 | 3 842 | 0.6391 (0.50) | 0.7610 (0.56) | 0.8313 (0.69) | 0.9056 (0.75) | 0.9416 (0.81) | 0.9743 (0.94) | 0.9871 (0.94) | 0.9958 (1.00) | 0.9984 (1.00) | 64 |

Cada celda: la media sobre la muestra de la fracción de sus 16 más cercanos por distancia exacta que cae entre los K primeros por código, y entre paréntesis el percentil 10 por vector. La última columna, el menor K, de uno en uno, con el que la media llega a 0.94, del histograma de puestos.

**La alternativa intermedia:** guardar los K primeros por código de cada uno de los cuatro bloques y leerlos exactos al asentarse. De los 16 más cercanos por distancia exacta de los cuatro bloques, cuántos caen entre los K primeros por código de su propio bloque.

| K por bloque | lecturas por reciente al asentarse | recall | percentil 10 |
| --- | --- | --- | --- |
| 16 | 64 | 0.8155 | 0.62 |
| 24 | 96 | 0.8958 | 0.75 |
| 32 | 128 | 0.9344 | 0.81 |
| 48 | 192 | 0.9692 | 0.88 |
| 64 | 256 | 0.9829 | 0.94 |
| 96 | 384 | 0.9936 | 1.00 |
| 128 | 512 | 0.9970 | 1.00 |
| 192 | 768 | 0.9991 | 1.00 |
| 256 | 1 024 | 0.9997 | 1.00 |

El menor K por bloque, de uno en uno, con el que la media llega a 0.94: 34, 136 lecturas por reciente.
