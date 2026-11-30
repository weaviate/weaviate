**1M: 990 000 vectores vivos en 4 107 postings; muestra de 10 000, código de 25 palabras (1600 bits con su cabecera), 1536 dimensiones. 146 s de CPU, 22 s en todo.**

| candidatos | vectores | por vector | K = 16 | K = 24 | K = 32 | K = 48 | K = 64 | K = 96 | K = 128 | K = 192 | K = 256 | K que llega a 0.94 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sus cuatro primeros bloques (su posting y los 60 más cercanos): decide | 10 000 | 15 160 | 0.8100 (0.69) | 0.9293 (0.81) | 0.9691 (0.88) | 0.9923 (0.94) | 0.9972 (1.00) | 0.9996 (1.00) | 0.9998 (1.00) | 1.0000 (1.00) | 1.0000 (1.00) | 26 |
| el bloque de su semilla (16 postings), todos los candidatos | 10 000 | 4 001 | 0.8105 (0.69) | 0.9294 (0.81) | 0.9695 (0.88) | 0.9923 (0.94) | 0.9974 (1.00) | 0.9996 (1.00) | 0.9999 (1.00) | 1.0000 (1.00) | 1.0000 (1.00) | 26 |
| el mismo bloque, sin los de su posting | 10 000 | 3 743 | 0.7865 (0.69) | 0.9121 (0.81) | 0.9591 (0.88) | 0.9885 (0.94) | 0.9959 (1.00) | 0.9993 (1.00) | 0.9998 (1.00) | 1.0000 (1.00) | 1.0000 (1.00) | 28 |

Cada celda: la media sobre la muestra de la fracción de sus 16 más cercanos por distancia exacta que cae entre los K primeros por código, y entre paréntesis el percentil 10 por vector. La última columna, el menor K, de uno en uno, con el que la media llega a 0.94, del histograma de puestos.

**La alternativa intermedia:** guardar los K primeros por código de cada uno de los cuatro bloques y leerlos exactos al asentarse. De los 16 más cercanos por distancia exacta de los cuatro bloques, cuántos caen entre los K primeros por código de su propio bloque.

| K por bloque | lecturas por reciente al asentarse | recall | percentil 10 |
| --- | --- | --- | --- |
| 16 | 64 | 0.8853 | 0.75 |
| 24 | 96 | 0.9622 | 0.88 |
| 32 | 128 | 0.9851 | 0.94 |
| 48 | 192 | 0.9968 | 1.00 |
| 64 | 256 | 0.9991 | 1.00 |
| 96 | 384 | 0.9999 | 1.00 |
| 128 | 512 | 1.0000 | 1.00 |
| 192 | 768 | 1.0000 | 1.00 |
| 256 | 1 024 | 1.0000 | 1.00 |

El menor K por bloque, de uno en uno, con el que la media llega a 0.94: 21, 84 lecturas por reciente.

**Por la regla del usuario, enmendada: con K = 32 sobre los cuatro bloques se recupera 0.9691 de media, 0.94 o más: corren los cuatro brazos.**
