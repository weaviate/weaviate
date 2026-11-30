##### el punto cero (1 000 queries; nada se sana)

| estado | aristas | avisos | 0.95 | 0.99 | recall con ef 10, 20, 40, 80, 160 y 320 | recall más alto | latencia estimada en caliente, a 0.95 y a 0.99 | en frío |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| el índice de hoy | 8 873 952 | 0 | ef 20, 18.51 cargas | ef 154, 69.60 cargas | 0.9185, 0.9503, 0.9711, 0.9812, 0.9901, 0.9941 | 0.9989, con ef 2048 y 447.12 cargas | 1.29 ms y 4.31 ms; al recall más alto, 26.58 ms | 4.49 ms y 10.77 ms; al recall más alto, 57.21 ms |
| sin ninguna arista ni aviso | 0 | 0 | no llega | no llega | 0.4122, 0.4122, 0.4122, 0.4122, 0.4122, 0.4122 | 0.4122, con ef 10 y 1.00 cargas | no llega y no llega; al recall más alto, 0.26 ms | no llega y no llega; al recall más alto, 2.33 ms |
| el 5 % reciente solo con lista provisional y avisos | 8 940 575 | 775 204 | ef 22, 19.16 cargas | ef 154, 69.53 cargas | 0.9191, 0.9479, 0.9704, 0.9806, 0.9901, 0.9942 | 0.9993, con ef 2048 y 447.12 cargas | 1.33 ms y 4.30 ms; al recall más alto, 26.58 ms | 4.57 ms y 10.76 ms; al recall más alto, 57.21 ms |
| el 5 % reciente sin lista ni avisos | 8 165 371 | 0 | ef 24, 20.09 cargas | ef 234, 90.19 cargas | 0.9127, 0.9440, 0.9661, 0.9776, 0.9872, 0.9919 | 0.9989, con ef 2048 y 436.80 cargas | 1.39 ms y 5.52 ms; al recall más alto, 25.97 ms | 4.68 ms y 13.30 ms; al recall más alto, 55.94 ms |
| el 10 % reciente solo con lista provisional y avisos | 9 028 756 | 1 552 714 | ef 22, 19.30 cargas | ef 168, 73.71 cargas | 0.9176, 0.9474, 0.9701, 0.9802, 0.9899, 0.9939 | 0.9993, con ef 2048 y 446.80 cargas | 1.34 ms y 4.55 ms; al recall más alto, 26.56 ms | 4.58 ms y 11.28 ms; al recall más alto, 57.17 ms |
| el 10 % reciente sin lista ni avisos | 7 476 042 | 0 | ef 29, 21.92 cargas | ef 308, 106.65 cargas | 0.9034, 0.9364, 0.9604, 0.9731, 0.9843, 0.9903 | 0.9987, con ef 2048 y 425.99 cargas | 1.49 ms y 6.49 ms; al recall más alto, 25.33 ms | 4.91 ms y 15.33 ms; al recall más alto, 54.61 ms |

La latencia estimada es una recta por dos puntos medidos del índice crecido: en caliente, 0.20 ms más 0.059; en frío, 2.21 ms más 0.123 por carga. Fuera del tramo de cargas de esos dos puntos es una extrapolación.

