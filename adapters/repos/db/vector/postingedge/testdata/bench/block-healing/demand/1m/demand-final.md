**1M: 990 000 vectores en 4 107 postings. Miden 1 000 queries y sanan 9 000; el juego sintético tiene 20 000 y el concentrado 476.**

- **El índice de hoy, con las mismas queries de medir, en la misma corrida:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160; 8 873 952 aristas.
- **El ef de 0.95,** el de las queries que sanan y el de las búsquedas propias que lo llevan: 20.
- **Las regiones:** 10 semillas, 21 postings cada una y 208 en total; de las queries de medir, 57 caen dentro y 943 fuera.
- **Las paradas:** calidad fuera por encima de +5.0 % a 0.95 o de +10.0 % a 0.99; coste, 9.40 ms de CPU de sanar por reciente.
- **La CPU de sanar** es la de los cruces más la de las búsquedas propias, por vector reciente del punto de partida. La búsqueda de una query real no cuenta.

##### 1M: desde el 5 % más reciente con lista provisional y avisos (49 500 vectores recientes)

| corrida | acabó | medidas | sanados al acabar | de ellos: por cobertura, agotados, sin cubrir | aristas frente a hoy al acabar | CPU de sanar al acabar, ms por reciente | tocada |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A. bloques por centroide, G = 16 (`r5:centroid:16`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | – | −0.2 % | 2.195 | no |
| A. bloques por centroide, G = 32 (`r5:centroid:32`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | – | −0.2 % | 2.779 | no |
| B. búsquedas propias, ef 20 (el de 0.95) (`r5:own:p95`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 37 611, 11 758 y 131 | −0.5 % | 9.844 | no |
| B. búsquedas propias, ef 80 (`r5:own:80`) | entera: no queda ningún reciente por sanar | 10 | 100.0 % | 44 522, 4 929 y 49 | −0.5 % | 8.453 | no |
| B. búsquedas propias, ef 160 (`r5:own:160`) | entera: no queda ningún reciente por sanar | 10 | 100.0 % | 46 402, 3 075 y 23 | −0.4 % | 8.475 | no |
| B. búsquedas propias, ef 20 (el de 0.95), con la regla vieja (sanado al meter menos de 2 entradas) (`r5:own:p95:old`) | entera: no queda ningún reciente por sanar | 5 | 100.0 % | 49 500 por la regla vieja | −3.1 % | 1.219 | no |
| B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r5:own:80:cover`) | entera: no queda ningún reciente por sanar | 6 | 100.0 % | 48 038, 0 y 1 462 | −0.3 % | 12.019 | no |
| B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:p95:wide`) | entera: no queda ningún reciente por sanar | 8 | 100.0 % | 29 657, 19 033 y 810 | −0.2 % | 15.335 | no |
| B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:80:wide`) | cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.520 ms de CPU de sanar por reciente | 3 | 0.1 % | 74, 0 y 0 | −0.1 % | 0.520 | no |
| B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:160:wide`) | cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.585 ms de CPU de sanar por reciente | 3 | 0.5 % | 255, 0 y 0 | +0.1 % | 0.585 | no |
| C. las queries reales (`r5:queries`) | entera: hasta el último punto de su juego de queries | 10 | 99.8 % | 35 206, 14 206 y 0 | −0.6 % | 6.439 | no |
| C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:queries:wide`) | entera: hasta el último punto de su juego de queries | 10 | 99.4 % | 35 387, 13 806 y 0 | −0.2 % | 18.999 | no |
| D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r5:both:p95`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 35 247, 14 237 y 16 | −0.6 % | 6.395 | no |
| D. las queries reales y después búsquedas propias, ef 80 (`r5:both:80`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 35 273, 14 213 y 14 | −0.6 % | 6.338 | no |
| D. las queries reales y después búsquedas propias, ef 160 (`r5:both:160`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 35 377, 14 118 y 5 | −0.6 % | 6.358 | no |
| E. queries concentradas en diez regiones (`r5:concentrated`) | entera: hasta el último punto de su juego de queries | 10 | 61.4 % | 7 012, 23 379 y 0 | −0.9 % | 2.714 | no |
| F. el juego sintético (`r5:synthetic`) | entera: hasta el último punto de su juego de queries | 7 | 99.9 % | 32 622, 16 813 y 0 | −0.7 % | 2.953 | no |

**Calidad contra CPU de sanar** (A, B y D). Cada fila es una medida: al pasar la CPU de sanar por reciente de la marca, y al acabar.

A. bloques por centroide, G = 16 (`r5:centroid:16`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.262 | 0.000 | 19.95 | +7.8 % | 74.47 | +7.0 % | 0.9462 | −0.0041 | 0.9896 | −0.0005 | 0.1 % | 2 668 | 48 762 | +2.3 % | no |
| 0.5 ms | 0.501 | 0.000 | 19.28 | +4.1 % | 69.26 | −0.5 % | 0.9472 | −0.0031 | 0.9904 | +0.0003 | 2.7 % | 656 | 47 040 | +2.2 % | sí |
| 1 ms | 1.004 | 0.000 | 19.32 | +4.3 % | 69.37 | −0.3 % | 0.9472 | −0.0031 | 0.9904 | +0.0003 | 14.9 % | 189 | 46 527 | +1.5 % | sí |
| 1.5 ms | 1.504 | 0.000 | 19.33 | +4.4 % | 69.12 | −0.7 % | 0.9474 | −0.0029 | 0.9903 | +0.0002 | 34.3 % | 65 | 46 787 | +1.0 % | sí |
| 2 ms | 2.000 | 0.000 | 18.85 | +1.8 % | 67.27 | −3.4 % | 0.9485 | −0.0018 | 0.9904 | +0.0003 | 68.1 % | 0 | 47 207 | +0.3 % | sí |
| end | 2.195 | 0.000 | 18.82 | +1.6 % | 66.62 | −4.3 % | 0.9493 | −0.0010 | 0.9906 | +0.0005 | 100.0 % | 0 | 47 628 | −0.2 % | sí |

A. bloques por centroide, G = 32 (`r5:centroid:32`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.260 | 0.000 | 19.34 | +4.4 % | 74.11 | +6.5 % | 0.9480 | −0.0023 | 0.9897 | −0.0004 | 0.0 % | 8 013 | 51 476 | +2.5 % | sí |
| 0.5 ms | 0.500 | 0.000 | 18.89 | +2.1 % | 70.37 | +1.1 % | 0.9490 | −0.0013 | 0.9901 | +0.0000 | 0.9 % | 1 427 | 47 562 | +2.8 % | sí |
| 1 ms | 1.006 | 0.000 | 18.80 | +1.5 % | 70.04 | +0.6 % | 0.9488 | −0.0015 | 0.9903 | +0.0002 | 8.1 % | 383 | 46 530 | +2.5 % | sí |
| 1.5 ms | 1.501 | 0.000 | 18.86 | +1.9 % | 69.47 | −0.2 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 19.5 % | 139 | 46 461 | +2.0 % | sí |
| 2 ms | 2.005 | 0.000 | 18.87 | +1.9 % | 65.87 | −5.4 % | 0.9491 | −0.0012 | 0.9906 | +0.0005 | 37.6 % | 32 | 46 572 | +1.5 % | sí |
| end | 2.779 | 0.000 | 18.86 | +1.9 % | 64.40 | −7.5 % | 0.9499 | −0.0004 | 0.9907 | +0.0006 | 100.0 % | 0 | 47 554 | −0.2 % | sí |

B. búsquedas propias, ef 20 (el de 0.95) (`r5:own:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.257 | 0.005 | 19.18 | +3.6 % | 69.26 | −0.5 % | 0.9466 | −0.0037 | 0.9904 | +0.0003 | 2.5 % | 33 529 | 52 120 | −0.3 % | sí |
| 0.5 ms | 0.500 | 0.009 | 19.29 | +4.2 % | 70.09 | +0.7 % | 0.9470 | −0.0033 | 0.9901 | +0.0000 | 5.7 % | 24 710 | 43 422 | −0.9 % | sí |
| 1 ms | 1.011 | 0.019 | 19.86 | +7.3 % | 76.05 | +9.3 % | 0.9467 | −0.0036 | 0.9894 | −0.0007 | 16.2 % | 11 440 | 26 551 | −1.4 % | no |
| 1.5 ms | 1.501 | 0.035 | 19.85 | +7.2 % | 74.02 | +6.3 % | 0.9471 | −0.0032 | 0.9896 | −0.0005 | 29.4 % | 3 715 | 14 249 | −1.4 % | no |
| 9.4 ms | 9.476 | 0.059 | 18.82 | +1.7 % | 72.70 | +4.4 % | 0.9487 | −0.0016 | 0.9898 | −0.0003 | 68.1 % | 544 | 4 138 | −0.7 % | sí |
| end | 9.844 | 0.130 | 18.84 | +1.8 % | 68.44 | −1.7 % | 0.9492 | −0.0011 | 0.9902 | +0.0001 | 100.0 % | 0 | 313 | −0.5 % | sí |

B. búsquedas propias, ef 80 (`r5:own:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.250 | 0.002 | 19.84 | +7.2 % | 69.08 | −0.8 % | 0.9477 | −0.0026 | 0.9902 | +0.0001 | 2.5 % | 41 837 | 60 636 | +0.3 % | no |
| 0.5 ms | 0.512 | 0.004 | 19.84 | +7.2 % | 69.28 | −0.5 % | 0.9471 | −0.0032 | 0.9901 | +0.0000 | 4.3 % | 34 875 | 55 526 | −0.1 % | no |
| 1 ms | 1.006 | 0.008 | 19.88 | +7.4 % | 69.88 | +0.4 % | 0.9469 | −0.0034 | 0.9901 | +0.0000 | 10.9 % | 25 106 | 45 572 | −0.6 % | no |
| 1.5 ms | 1.510 | 0.013 | 19.28 | +4.2 % | 70.24 | +0.9 % | 0.9476 | −0.0027 | 0.9903 | +0.0002 | 17.8 % | 15 988 | 34 871 | −1.0 % | sí |
| 2 ms | 2.154 | 0.020 | 19.25 | +4.0 % | 70.20 | +0.9 % | 0.9482 | −0.0021 | 0.9901 | +0.0000 | 28.7 % | 9 383 | 26 132 | −1.0 % | sí |
| 3 ms | 3.001 | 0.033 | 19.36 | +4.6 % | 70.30 | +1.0 % | 0.9480 | −0.0023 | 0.9903 | +0.0002 | 49.8 % | 3 443 | 13 829 | −0.9 % | sí |
| 4 ms | 4.003 | 0.060 | 18.86 | +1.9 % | 69.13 | −0.7 % | 0.9493 | −0.0010 | 0.9905 | +0.0004 | 77.8 % | 494 | 4 166 | −0.6 % | sí |
| 8 ms | 8.296 | 0.069 | 18.87 | +1.9 % | 69.14 | −0.7 % | 0.9496 | −0.0007 | 0.9904 | +0.0003 | 91.6 % | 176 | 2 179 | −0.5 % | sí |
| end | 8.453 | 0.106 | 18.89 | +2.0 % | 69.17 | −0.6 % | 0.9495 | −0.0008 | 0.9904 | +0.0003 | 100.0 % | 0 | 161 | −0.5 % | sí |

B. búsquedas propias, ef 160 (`r5:own:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.499 | 0.003 | 19.86 | +7.2 % | 70.14 | +0.8 % | 0.9477 | −0.0026 | 0.9902 | +0.0001 | 4.6 % | 38 605 | 57 637 | +0.2 % | no |
| 0.5 ms | 0.592 | 0.003 | 19.86 | +7.3 % | 69.04 | −0.8 % | 0.9473 | −0.0030 | 0.9904 | +0.0003 | 5.0 % | 37 398 | 56 179 | +0.1 % | no |
| 1 ms | 1.050 | 0.006 | 19.27 | +4.1 % | 70.02 | +0.6 % | 0.9474 | −0.0029 | 0.9901 | +0.0000 | 8.5 % | 29 479 | 50 715 | −0.3 % | sí |
| 1.5 ms | 1.583 | 0.009 | 19.25 | +4.0 % | 69.18 | −0.6 % | 0.9480 | −0.0023 | 0.9902 | +0.0001 | 12.1 % | 24 475 | 45 960 | −0.5 % | sí |
| 2 ms | 2.001 | 0.011 | 19.23 | +3.9 % | 71.72 | +3.0 % | 0.9483 | −0.0020 | 0.9899 | −0.0002 | 18.8 % | 18 530 | 37 850 | −0.7 % | sí |
| 3 ms | 3.034 | 0.020 | 19.39 | +4.7 % | 69.29 | −0.5 % | 0.9488 | −0.0015 | 0.9906 | +0.0005 | 32.3 % | 9 260 | 24 427 | −1.0 % | sí |
| 4 ms | 4.002 | 0.028 | 19.34 | +4.5 % | 70.05 | +0.6 % | 0.9486 | −0.0017 | 0.9903 | +0.0002 | 49.6 % | 4 034 | 15 965 | −0.9 % | sí |
| 8 ms | 8.373 | 0.070 | 18.86 | +1.9 % | 69.44 | −0.2 % | 0.9490 | −0.0013 | 0.9905 | +0.0004 | 96.4 % | 95 | 1 002 | −0.4 % | sí |
| end | 8.475 | 0.098 | 18.86 | +1.9 % | 69.44 | −0.2 % | 0.9491 | −0.0012 | 0.9905 | +0.0004 | 100.0 % | 0 | 106 | −0.4 % | sí |

B. búsquedas propias, ef 20 (el de 0.95), con la regla vieja (sanado al meter menos de 2 entradas) (`r5:own:p95:old`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.251 | 0.005 | 19.86 | +7.3 % | 69.34 | −0.4 % | 0.9471 | −0.0032 | 0.9902 | +0.0001 | 20.9 % | 38 189 | 57 953 | −0.1 % | no |
| 0.5 ms | 0.504 | 0.012 | 19.25 | +4.0 % | 72.57 | +4.3 % | 0.9472 | −0.0031 | 0.9899 | −0.0002 | 39.9 % | 28 430 | 49 404 | −0.8 % | sí |
| 1 ms | 1.000 | 0.033 | 19.83 | +7.1 % | 77.46 | +11.3 % | 0.9468 | −0.0035 | 0.9890 | −0.0011 | 81.5 % | 8 066 | 22 190 | −2.5 % | no |
| end | 1.219 | 0.063 | 19.79 | +6.9 % | 78.26 | +12.4 % | 0.9469 | −0.0034 | 0.9889 | −0.0012 | 100.0 % | 0 | 2 212 | −3.1 % | no |

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r5:own:80:cover`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.254 | 0.004 | 19.18 | +3.6 % | 69.15 | −0.7 % | 0.9482 | −0.0021 | 0.9902 | +0.0001 | 4.3 % | 47 351 | 52 754 | +1.0 % | sí |
| 0.5 ms | 0.505 | 0.009 | 19.20 | +3.7 % | 69.88 | +0.4 % | 0.9482 | −0.0021 | 0.9901 | +0.0000 | 10.4 % | 44 368 | 40 070 | +1.2 % | sí |
| 1 ms | 1.001 | 0.030 | 19.25 | +4.0 % | 71.10 | +2.1 % | 0.9479 | −0.0024 | 0.9900 | −0.0001 | 27.6 % | 35 846 | 16 094 | +1.2 % | sí |
| 9.4 ms | 10.040 | 0.100 | 19.35 | +4.5 % | 72.91 | +4.7 % | 0.9476 | −0.0027 | 0.9898 | −0.0003 | 73.5 % | 13 119 | 1 273 | +0.4 % | sí |
| end | 12.019 | 0.472 | 19.36 | +4.6 % | 73.19 | +5.2 % | 0.9484 | −0.0019 | 0.9895 | −0.0006 | 100.0 % | 0 | 115 | −0.3 % | sí |

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:p95:wide`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.250 | 0.005 | 19.88 | +7.4 % | 69.26 | −0.5 % | 0.9466 | −0.0037 | 0.9904 | +0.0003 | 0.0 % | 34 073 | 52 375 | −0.3 % | no |
| 0.5 ms | 0.500 | 0.009 | 19.25 | +4.0 % | 70.38 | +1.1 % | 0.9469 | −0.0034 | 0.9901 | +0.0000 | 0.6 % | 25 468 | 43 846 | −0.8 % | sí |
| 1 ms | 1.004 | 0.018 | 19.86 | +7.3 % | 74.32 | +6.8 % | 0.9462 | −0.0041 | 0.9896 | −0.0005 | 1.8 % | 14 032 | 30 043 | −1.3 % | no |
| 1.5 ms | 1.501 | 0.029 | 19.17 | +3.6 % | 74.30 | +6.7 % | 0.9469 | −0.0034 | 0.9895 | −0.0006 | 4.6 % | 6 581 | 18 642 | −1.4 % | sí |
| 2 ms | 2.007 | 0.044 | 19.20 | +3.7 % | 73.12 | +5.1 % | 0.9474 | −0.0029 | 0.9897 | −0.0004 | 7.1 % | 2 998 | 11 800 | −1.2 % | sí |
| 9.4 ms | 13.837 | 0.076 | 18.86 | +1.9 % | 70.35 | +1.1 % | 0.9488 | −0.0015 | 0.9900 | −0.0001 | 44.7 % | 467 | 3 930 | −0.5 % | sí |
| end | 15.335 | 0.242 | 18.87 | +1.9 % | 69.06 | −0.8 % | 0.9493 | −0.0010 | 0.9905 | +0.0004 | 100.0 % | 0 | 404 | −0.2 % | sí |

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:80:wide`): cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.520 ms de CPU de sanar por reciente.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.282 | 0.002 | 19.84 | +7.2 % | 69.10 | −0.7 % | 0.9474 | −0.0029 | 0.9902 | +0.0001 | 0.0 % | 41 057 | 59 598 | +0.2 % | no |
| 0.5 ms | 0.520 | 0.004 | 19.84 | +7.2 % | 69.25 | −0.5 % | 0.9471 | −0.0032 | 0.9901 | +0.0000 | 0.1 % | 34 754 | 55 347 | −0.1 % | no |

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:160:wide`): cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.585 ms de CPU de sanar por reciente.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.492 | 0.003 | 19.86 | +7.2 % | 70.14 | +0.8 % | 0.9477 | −0.0026 | 0.9902 | +0.0001 | 0.5 % | 38 605 | 57 596 | +0.2 % | no |
| 0.5 ms | 0.585 | 0.003 | 19.86 | +7.3 % | 69.04 | −0.8 % | 0.9473 | −0.0030 | 0.9904 | +0.0003 | 0.5 % | 37 398 | 56 133 | +0.1 % | no |

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r5:both:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.254 | 0.000 | 19.86 | +7.2 % | 71.28 | +2.4 % | 0.9478 | −0.0025 | 0.9900 | −0.0001 | 1.6 % | 35 702 | 53 763 | −0.3 % | no |
| 0.5 ms | 0.501 | 0.000 | 19.88 | +7.4 % | 73.10 | +5.0 % | 0.9478 | −0.0025 | 0.9895 | −0.0006 | 3.5 % | 22 956 | 41 257 | −1.0 % | no |
| 1 ms | 1.000 | 0.000 | 19.92 | +7.6 % | 72.85 | +4.7 % | 0.9470 | −0.0033 | 0.9897 | −0.0004 | 14.2 % | 10 523 | 25 723 | −1.4 % | no |
| 1.5 ms | 1.501 | 0.000 | 19.94 | +7.7 % | 74.03 | +6.4 % | 0.9467 | −0.0036 | 0.9894 | −0.0007 | 29.1 % | 4 183 | 13 802 | −1.3 % | no |
| 2 ms | 2.001 | 0.000 | 19.34 | +4.4 % | 72.75 | +4.5 % | 0.9475 | −0.0028 | 0.9899 | −0.0002 | 49.0 % | 1 544 | 7 728 | −1.1 % | sí |
| 6 ms | 6.331 | 0.000 | 19.35 | +4.5 % | 70.31 | +1.0 % | 0.9483 | −0.0020 | 0.9900 | −0.0001 | 93.4 % | 139 | 2 258 | −0.7 % | sí |
| lap | 6.389 | 0.000 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.1 % | 4 | 25 | −0.6 % | sí |
| end | 6.395 | 0.002 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 100.0 % | 0 | 118 | −0.6 % | sí |

D. las queries reales y después búsquedas propias, ef 80 (`r5:both:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.253 | 0.000 | 19.86 | +7.2 % | 71.28 | +2.4 % | 0.9478 | −0.0025 | 0.9900 | −0.0001 | 1.6 % | 35 702 | 53 763 | −0.3 % | no |
| 0.5 ms | 0.502 | 0.000 | 19.88 | +7.4 % | 73.10 | +5.0 % | 0.9478 | −0.0025 | 0.9895 | −0.0006 | 3.5 % | 22 956 | 41 257 | −1.0 % | no |
| 1 ms | 1.001 | 0.000 | 19.92 | +7.6 % | 72.85 | +4.7 % | 0.9470 | −0.0033 | 0.9897 | −0.0004 | 14.2 % | 10 531 | 25 726 | −1.4 % | no |
| 1.5 ms | 1.500 | 0.000 | 19.94 | +7.7 % | 74.03 | +6.4 % | 0.9467 | −0.0036 | 0.9894 | −0.0007 | 29.1 % | 4 183 | 13 802 | −1.3 % | no |
| 2 ms | 2.000 | 0.000 | 19.33 | +4.4 % | 72.75 | +4.5 % | 0.9475 | −0.0028 | 0.9899 | −0.0002 | 49.2 % | 1 532 | 7 726 | −1.1 % | sí |
| 6 ms | 6.273 | 0.000 | 19.35 | +4.5 % | 70.31 | +1.0 % | 0.9483 | −0.0020 | 0.9900 | −0.0001 | 93.4 % | 139 | 2 258 | −0.7 % | sí |
| lap | 6.331 | 0.000 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.1 % | 4 | 25 | −0.6 % | sí |
| end | 6.338 | 0.003 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 100.0 % | 0 | 100 | −0.6 % | sí |

D. las queries reales y después búsquedas propias, ef 160 (`r5:both:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | +0.8 % | sí |
| 0.25 ms | 0.253 | 0.000 | 19.86 | +7.2 % | 71.28 | +2.4 % | 0.9478 | −0.0025 | 0.9900 | −0.0001 | 1.6 % | 35 702 | 53 763 | −0.3 % | no |
| 0.5 ms | 0.501 | 0.000 | 19.88 | +7.4 % | 73.10 | +5.0 % | 0.9478 | −0.0025 | 0.9895 | −0.0006 | 3.5 % | 22 956 | 41 257 | −1.0 % | no |
| 1 ms | 1.000 | 0.000 | 19.92 | +7.6 % | 72.85 | +4.7 % | 0.9470 | −0.0033 | 0.9897 | −0.0004 | 14.2 % | 10 523 | 25 723 | −1.4 % | no |
| 1.5 ms | 1.502 | 0.000 | 19.94 | +7.7 % | 74.03 | +6.4 % | 0.9467 | −0.0036 | 0.9894 | −0.0007 | 29.1 % | 4 183 | 13 802 | −1.3 % | no |
| 2 ms | 2.000 | 0.000 | 19.34 | +4.4 % | 72.75 | +4.5 % | 0.9475 | −0.0028 | 0.9899 | −0.0002 | 48.9 % | 1 544 | 7 729 | −1.1 % | sí |
| 6 ms | 6.287 | 0.000 | 19.35 | +4.5 % | 70.31 | +1.0 % | 0.9483 | −0.0020 | 0.9900 | −0.0001 | 93.4 % | 139 | 2 258 | −0.7 % | sí |
| lap | 6.345 | 0.000 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.1 % | 4 | 25 | −0.6 % | sí |
| end | 6.358 | 0.005 | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 100.0 % | 0 | 82 | −0.6 % | sí |

**Automejora** (C, E y F). Cada fila es una medida tras ese número de queries; «repetidas» marca las que ya han dado la vuelta a su juego.

C. las queries reales (`r5:queries`), 9 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | 0.000 | +0.8 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.22 | +3.8 % | 72.36 | +4.0 % | 0.9478 | −0.0025 | 0.9899 | −0.0002 | 2.0 % | 32 354 | 50 830 | 0.304 | −0.5 % | sí |
| 200 | no | 100 de 100 (100 %) | 19.90 | +7.5 % | 73.08 | +5.0 % | 0.9477 | −0.0026 | 0.9896 | −0.0005 | 3.8 % | 21 411 | 38 587 | 0.545 | −1.1 % | no |
| 500 | no | 300 de 300 (100 %) | 19.94 | +7.7 % | 73.99 | +6.3 % | 0.9468 | −0.0035 | 0.9895 | −0.0006 | 18.9 % | 7 840 | 21 345 | 1.176 | −1.5 % | no |
| 1 000 | no | 500 de 500 (100 %) | 19.28 | +4.1 % | 71.06 | +2.1 % | 0.9472 | −0.0031 | 0.9900 | −0.0001 | 41.0 % | 2 176 | 8 937 | 1.807 | −1.2 % | sí |
| 2 000 | no | 967 de 1 000 (97 %) | 19.34 | +4.5 % | 72.73 | +4.5 % | 0.9484 | −0.0019 | 0.9899 | −0.0002 | 71.9 % | 414 | 3 320 | 2.370 | −0.8 % | sí |
| 5 000 | no | 1 387 de 3 000 (46 %) | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 97.7 % | 54 | 895 | 6.401 | −0.6 % | sí |
| 9 000 | no | 359 de 4 000 (9 %) | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.1 % | 4 | 25 | 6.416 | −0.6 % | sí |
| 18 000 | sí | 127 de 9 000 (1 %) | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.8 % | 4 | 19 | 6.438 | −0.6 % | sí |
| 27 000 | sí | 30 de 9 000 (0 %) | 19.36 | +4.6 % | 69.92 | +0.5 % | 0.9485 | −0.0018 | 0.9901 | +0.0000 | 99.8 % | 4 | 1 | 6.439 | −0.6 % | sí |

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:queries:wide`), 9 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | 0.000 | +0.8 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.22 | +3.8 % | 72.36 | +4.0 % | 0.9478 | −0.0025 | 0.9899 | −0.0002 | 0.2 % | 32 354 | 50 794 | 0.304 | −0.5 % | sí |
| 200 | no | 100 de 100 (100 %) | 19.90 | +7.5 % | 73.08 | +5.0 % | 0.9477 | −0.0026 | 0.9896 | −0.0005 | 0.3 % | 21 411 | 38 533 | 0.548 | −1.1 % | no |
| 500 | no | 300 de 300 (100 %) | 19.94 | +7.7 % | 73.99 | +6.3 % | 0.9467 | −0.0036 | 0.9895 | −0.0006 | 3.4 % | 7 840 | 21 242 | 1.270 | −1.4 % | no |
| 1 000 | no | 500 de 500 (100 %) | 19.29 | +4.2 % | 71.03 | +2.0 % | 0.9475 | −0.0028 | 0.9900 | −0.0001 | 9.3 % | 2 176 | 8 796 | 2.171 | −1.1 % | sí |
| 2 000 | no | 1 000 de 1 000 (100 %) | 19.35 | +4.5 % | 68.94 | −1.0 % | 0.9488 | −0.0015 | 0.9902 | +0.0001 | 26.6 % | 414 | 3 150 | 3.572 | −0.6 % | sí |
| 5 000 | no | 2 446 de 3 000 (82 %) | 18.86 | +1.9 % | 68.62 | −1.4 % | 0.9492 | −0.0011 | 0.9906 | +0.0005 | 87.6 % | 63 | 896 | 18.741 | −0.2 % | sí |
| 9 000 | no | 1 588 de 4 000 (40 %) | 18.87 | +1.9 % | 68.63 | −1.4 % | 0.9491 | −0.0012 | 0.9906 | +0.0005 | 96.2 % | 4 | 23 | 18.881 | −0.2 % | sí |
| 18 000 | sí | 806 de 9 000 (9 %) | 18.87 | +1.9 % | 68.63 | −1.4 % | 0.9491 | −0.0012 | 0.9906 | +0.0005 | 98.9 % | 4 | 27 | 18.979 | −0.2 % | sí |
| 27 000 | sí | 196 de 9 000 (2 %) | 18.87 | +1.9 % | 68.63 | −1.4 % | 0.9491 | −0.0012 | 0.9906 | +0.0005 | 99.4 % | 4 | 1 | 18.999 | −0.2 % | sí |

E. queries concentradas en diez regiones (`r5:concentrated`), 476 queries antes de repetirse: entera: hasta el último punto de su juego de queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | 0.000 | +0.8 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.89 | +7.5 % | 72.89 | +4.7 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 4.0 % | 32 716 | 55 385 | 0.467 | −0.3 % | no |
| 200 | no | 100 de 100 (100 %) | 19.30 | +4.2 % | 72.70 | +4.4 % | 0.9475 | −0.0028 | 0.9899 | −0.0002 | 8.8 % | 26 523 | 50 488 | 0.755 | −0.6 % | sí |
| 500 | sí | 286 de 300 (95 %) | 19.31 | +4.3 % | 72.51 | +4.2 % | 0.9476 | −0.0027 | 0.9898 | −0.0003 | 17.4 % | 18 808 | 43 690 | 1.267 | −0.9 % | sí |
| 1 000 | sí | 427 de 500 (85 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 26.4 % | 18 667 | 43 596 | 1.795 | −0.9 % | sí |
| 2 000 | sí | 686 de 1 000 (69 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 43.2 % | 18 667 | 43 978 | 2.290 | −0.9 % | sí |
| 5 000 | sí | 1 002 de 3 000 (33 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 61.4 % | 18 667 | 43 520 | 2.714 | −0.9 % | sí |
| 9 000 | sí | 0 de 4 000 (0 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 61.4 % | 18 667 | 43 520 | 2.714 | −0.9 % | sí |
| 18 000 | sí | 0 de 9 000 (0 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 61.4 % | 18 667 | 43 520 | 2.714 | −0.9 % | sí |
| 27 000 | sí | 0 de 9 000 (0 %) | 19.31 | +4.3 % | 72.10 | +3.6 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 61.4 % | 18 667 | 43 520 | 2.714 | −0.9 % | sí |

Dentro y fuera de las regiones, la misma corrida:

| queries | recientes dentro | sanados dentro | sobre avisos dentro | recientes fuera | sanados fuera | sobre avisos fuera | queries de medir dentro | su recall con ef 20 | con ef 160 | queries de medir fuera | su recall con ef 20 | con ef 160 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 2 562 | 0.0 % | 2 562 | 46 938 | 0.0 % | 46 938 | 57 | 0.9509 | 0.9912 | 943 | 0.9477 | 0.9900 |
| 100 | 2 562 | 35.9 % | 169 | 46 938 | 2.3 % | 32 547 | 57 | 0.9474 | 0.9895 | 943 | 0.9474 | 0.9899 |
| 200 | 2 562 | 57.9 % | 21 | 46 938 | 6.1 % | 26 502 | 57 | 0.9491 | 0.9930 | 943 | 0.9474 | 0.9897 |
| 500 | 2 562 | 92.0 % | 0 | 46 938 | 13.3 % | 18 808 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9895 |
| 1 000 | 2 562 | 96.9 % | 0 | 46 938 | 22.6 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |
| 2 000 | 2 562 | 100.0 % | 0 | 46 938 | 40.1 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |
| 5 000 | 2 562 | 100.0 % | 0 | 46 938 | 59.3 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |
| 9 000 | 2 562 | 100.0 % | 0 | 46 938 | 59.3 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |
| 18 000 | 2 562 | 100.0 % | 0 | 46 938 | 59.3 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |
| 27 000 | 2 562 | 100.0 % | 0 | 46 938 | 59.3 % | 18 667 | 57 | 0.9526 | 0.9947 | 943 | 0.9473 | 0.9896 |

F. el juego sintético (`r5:synthetic`), 20 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries. Sus queries son vectores del índice, no la distribución de las queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.16 | +3.5 % | 69.53 | −0.1 % | 0.9479 | −0.0024 | 0.9901 | +0.0000 | 0.0 % | 49 500 | 66 257 | 0.000 | +0.8 % | sí |
| 500 | no | 500 de 500 (100 %) | 19.94 | +7.7 % | 74.35 | +6.8 % | 0.9456 | −0.0047 | 0.9896 | −0.0005 | 18.5 % | 8 265 | 20 213 | 1.266 | −1.5 % | no |
| 1 000 | no | 499 de 500 (100 %) | 19.31 | +4.3 % | 70.97 | +2.0 % | 0.9465 | −0.0038 | 0.9900 | −0.0001 | 41.5 % | 2 476 | 10 389 | 1.891 | −1.2 % | sí |
| 2 000 | no | 972 de 1 000 (97 %) | 19.32 | +4.3 % | 68.83 | −1.1 % | 0.9468 | −0.0035 | 0.9904 | +0.0003 | 72.5 % | 517 | 3 822 | 2.437 | −0.8 % | sí |
| 5 000 | no | 1 785 de 3 000 (60 %) | 19.32 | +4.4 % | 69.92 | +0.4 % | 0.9468 | −0.0035 | 0.9904 | +0.0003 | 95.5 % | 49 | 676 | 2.682 | −0.7 % | sí |
| 10 000 | no | 630 de 5 000 (13 %) | 19.32 | +4.4 % | 69.92 | +0.5 % | 0.9468 | −0.0035 | 0.9904 | +0.0003 | 98.9 % | 8 | 129 | 2.713 | −0.7 % | sí |
| 20 000 | no | 144 de 10 000 (1 %) | 19.32 | +4.4 % | 69.92 | +0.5 % | 0.9468 | −0.0035 | 0.9904 | +0.0003 | 99.9 % | 0 | 1 | 2.953 | −0.7 % | sí |

**Coste y disparos.** Los bloques son los cruzados desde la medida anterior; las CPU por reciente y por sanado, las acumuladas.

A. bloques por centroide, G = 16 (`r5:centroid:16`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 698 | 16.0, 16, 16 | 197, 197, 220 | 18.59 | 0 | – | – | 332.652 | 4 536 y 89 | 5 757 138 y 112 546 |
| 0.5 ms | 845 | 16.0, 16, 16 | 195, 194, 219 | 14.00 | 0 | – | – | 18.763 | 7 939 y 195 | 297 275 y 7 307 |
| 1 ms | 2 010 | 16.0, 16, 16 | 187, 187, 211 | 12.38 | 0 | – | – | 6.728 | 14 527 y 438 | 97 372 y 2 939 |
| 1.5 ms | 2 289 | 16.0, 16, 16 | 171, 173, 197 | 10.81 | 0 | – | – | 4.383 | 20 878 y 691 | 60 860 y 2 014 |
| 2 ms | 3 013 | 16.0, 16, 16 | 133, 135, 171 | 8.16 | 0 | – | – | 2.936 | 27 086 y 949 | 39 762 y 1 394 |
| end | 2 548 | 16.0, 16, 16 | 56, 53, 103 | 3.79 | 0 | – | – | 2.195 | 29 812 y 1 042 | 29 812 y 1 042 |

A. bloques por centroide, G = 32 (`r5:centroid:32`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 213 | 32.0, 32, 32 | 391, 391, 427 | 60.43 | 0 | – | – | 559.656 | 5 674 y 54 | 12 211 153 y 115 807 |
| 0.5 ms | 296 | 31.6, 32, 32 | 385, 388, 426 | 40.16 | 0 | – | – | 57.985 | 10 097 y 128 | 1 170 521 y 14 786 |
| 1 ms | 750 | 31.9, 32, 32 | 379, 379, 415 | 33.37 | 0 | – | – | 12.364 | 18 474 y 311 | 227 080 y 3 824 |
| 1.5 ms | 845 | 32.0, 32, 32 | 357, 359, 394 | 28.99 | 0 | – | – | 7.677 | 26 288 y 506 | 134 469 y 2 589 |
| 2 ms | 1 057 | 31.9, 32, 32 | 315, 318, 364 | 23.63 | 0 | – | – | 5.330 | 34 016 y 721 | 90 409 y 1 917 |
| end | 3 618 | 31.1, 32, 32 | 143, 137, 272 | 10.58 | 0 | – | – | 2.779 | 46 147 y 1 055 | 46 147 y 1 055 |

B. búsquedas propias, ef 20 (el de 0.95) (`r5:own:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 87 | 17.8, 13, 37 | 388, 333, 755 | 143.59 | 87 | 2.58 | – | 10.149 | 4 294 y 44 | 169 623 y 1 722 |
| 0.5 ms | 72 | 18.8, 13, 37 | 350, 272, 675 | 164.21 | 72 | 2.97 | – | 8.738 | 8 484 y 76 | 148 239 y 1 331 |
| 1 ms | 206 | 18.6, 13, 33 | 290, 236, 562 | 120.39 | 206 | 2.47 | – | 6.231 | 17 237 y 153 | 106 202 y 945 |
| 1.5 ms | 351 | 16.0, 13, 33 | 194, 154, 369 | 66.69 | 351 | 2.29 | – | 5.109 | 25 239 y 241 | 85 940 y 821 |
| 9.4 ms | 473 | 20.6, 13, 33 | 167, 112, 275 | 832.18 | 473 | 2.49 | – | 13.920 | 179 208 y 343 | 263 244 y 504 |
| end | 2 266 | 12.6, 9, 25 | 26, 15, 62 | 6.49 | 2 266 | 1.55 | – | 9.844 | 183 992 y 420 | 183 992 y 420 |

B. búsquedas propias, ef 80 (`r5:own:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 19 | 33.2, 21, 69 | 714, 605, 1 070 | 646.50 | 19 | 4.95 | – | 9.974 | 4 691 y 18 | 187 123 y 700 |
| 0.5 ms | 14 | 55.6, 61, 85 | 1 050, 991, 1 635 | 917.66 | 14 | 7.47 | – | 11.897 | 9 653 y 37 | 224 428 y 850 |
| 1 ms | 26 | 53.8, 45, 125 | 1 005, 916, 1 890 | 933.61 | 26 | 7.11 | – | 9.193 | 19 184 y 70 | 175 333 y 643 |
| 1.5 ms | 48 | 39.1, 25, 97 | 646, 505, 1 343 | 514.78 | 48 | 5.17 | – | 8.492 | 28 803 y 110 | 161 980 y 621 |
| 2 ms | 59 | 43.4, 33, 77 | 581, 477, 1 089 | 534.40 | 59 | 5.85 | – | 7.501 | 41 111 y 155 | 143 169 y 539 |
| 3 ms | 142 | 39.8, 29, 89 | 389, 340, 829 | 290.74 | 142 | 4.69 | – | 6.023 | 57 071 y 226 | 114 517 y 454 |
| 4 ms | 281 | 41.1, 29, 89 | 215, 155, 468 | 171.69 | 281 | 4.76 | – | 5.143 | 75 936 y 304 | 97 551 y 391 |
| 8 ms | 76 | 70.8, 29, 73 | 183, 87, 197 | 2 790.56 | 76 | 5.78 | – | 9.057 | 161 034 y 322 | 175 797 y 352 |
| end | 781 | 27.8, 17, 65 | 19, 11, 43 | 7.56 | 781 | 2.33 | – | 8.453 | 163 204 y 341 | 163 204 y 341 |

B. búsquedas propias, ef 160 (`r5:own:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 19 | 49.6, 37, 117 | 1 069, 876, 1 796 | 1 291.90 | 19 | 7.31 | – | 10.733 | 9 508 y 26 | 204 624 y 565 |
| 0.5 ms | 1 | 117.0, 117, 117 | 2 867, 2 867, 2 867 | 4 624.72 | 1 | 10.19 | – | 11.751 | 11 264 y 30 | 223 481 y 595 |
| 1 ms | 11 | 86.1, 81, 165 | 1 534, 1 403, 2 560 | 2 047.11 | 11 | 11.58 | – | 12.385 | 20 337 y 52 | 239 916 y 611 |
| 1.5 ms | 9 | 107.2, 125, 217 | 1 638, 1 994, 2 790 | 2 914.14 | 9 | 16.71 | – | 13.040 | 30 897 y 71 | 254 562 y 584 |
| 2 ms | 13 | 77.6, 69, 141 | 1 474, 1 330, 1 898 | 1 581.99 | 13 | 10.67 | – | 10.663 | 38 989 y 96 | 207 770 y 510 |
| 3 ms | 46 | 66.4, 45, 145 | 897, 794, 1 731 | 1 103.10 | 46 | 8.83 | – | 9.384 | 59 164 y 149 | 182 981 y 461 |
| 4 ms | 53 | 66.3, 57, 125 | 709, 584, 1 301 | 895.74 | 53 | 7.94 | – | 8.066 | 78 145 y 198 | 157 499 y 398 |
| 8 ms | 298 | 74.4, 49, 133 | 270, 172, 586 | 719.07 | 298 | 6.98 | – | 8.687 | 165 421 y 301 | 171 634 y 313 |
| end | 348 | 48.9, 29, 121 | 17, 10, 37 | 10.63 | 348 | 3.89 | – | 8.475 | 166 904 y 309 | 166 904 y 309 |

B. búsquedas propias, ef 20 (el de 0.95), con la regla vieja (sanado al meter menos de 2 entradas) (`r5:own:p95:old`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 107 | 17.8, 13, 33 | 301, 252, 653 | 113.63 | 107 | 2.54 | – | 1.203 | 4 192 y 42 | 20 078 y 199 |
| 0.5 ms | 130 | 16.9, 13, 33 | 228, 170, 501 | 93.75 | 130 | 2.44 | – | 1.263 | 8 523 y 80 | 21 377 y 201 |
| 1 ms | 538 | 15.1, 13, 29 | 136, 96, 306 | 43.71 | 538 | 1.96 | – | 1.228 | 16 619 y 175 | 20 402 y 215 |
| end | 876 | 13.7, 9, 29 | 46, 26, 110 | 10.65 | 876 | 1.69 | – | 1.219 | 19 636 y 227 | 19 636 y 227 |

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r5:own:80:cover`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 39 | 45.3, 33, 85 | 402, 332, 838 | 317.31 | 39 | 5.51 | – | 5.859 | 4 774 y 20 | 109 960 y 467 |
| 0.5 ms | 45 | 45.7, 29, 117 | 349, 242, 672 | 270.26 | 45 | 5.24 | – | 4.869 | 9 446 y 41 | 91 108 y 392 |
| 1 ms | 211 | 42.2, 33, 81 | 155, 100, 402 | 111.43 | 211 | 4.89 | – | 3.628 | 18 605 y 83 | 67 448 y 301 |
| 9.4 ms | 767 | 46.9, 33, 93 | 50, 6, 90 | 578.85 | 767 | 4.52 | – | 13.660 | 194 774 y 133 | 265 010 y 181 |
| end | 5 746 | 36.8, 29, 77 | 2, 0, 5 | 13.84 | 5 746 | 3.21 | – | 12.019 | 227 631 y 150 | 227 631 y 150 |

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:p95:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 86 | 17.4, 13, 37 | 384, 331, 755 | 141.40 | 86 | 2.62 | – | – | 4 124 y 43 | – |
| 0.5 ms | 74 | 18.8, 13, 37 | 352, 296, 670 | 164.49 | 74 | 2.76 | – | 88.122 | 8 468 y 76 | 1 491 763 y 13 451 |
| 1 ms | 161 | 19.8, 17, 37 | 329, 273, 609 | 152.03 | 161 | 2.78 | – | 54.964 | 17 316 y 145 | 948 173 y 7 936 |
| 1.5 ms | 235 | 18.0, 13, 37 | 264, 221, 521 | 102.31 | 235 | 2.44 | – | 32.476 | 25 781 y 225 | 557 757 y 4 873 |
| 2 ms | 323 | 16.0, 13, 33 | 207, 166, 382 | 75.24 | 323 | 2.27 | – | 28.463 | 34 164 y 312 | 484 555 y 4 420 |
| 9.4 ms | 651 | 19.9, 13, 33 | 222, 152, 369 | 897.13 | 651 | 2.41 | – | 30.977 | 271 413 y 499 | 607 613 y 1 116 |
| end | 5 338 | 11.9, 9, 25 | 47, 27, 111 | 12.35 | 5 338 | 1.54 | – | 15.335 | 293 378 y 821 | 293 378 y 821 |

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:80:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 20 | 35.0, 25, 69 | 775, 630, 1 870 | 694.22 | 20 | 4.29 | – | 4 656.739 | 5 403 y 20 | 89 145 592 y 330 688 |
| 0.5 ms | 14 | 52.4, 61, 85 | 977, 996, 1 641 | 834.65 | 14 | 7.15 | – | 348.045 | 9 909 y 38 | 6 628 629 y 25 238 |

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:160:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 19 | 49.6, 37, 117 | 1 077, 878, 1 796 | 1 274.42 | 19 | 7.30 | – | 95.877 | 9 638 y 26 | 1 878 300 y 5 154 |
| 0.5 ms | 1 | 117.0, 117, 117 | 2 905, 2 905, 2 905 | 4 617.31 | 1 | 10.43 | – | 113.649 | 11 418 y 30 | 2 216 436 y 5 863 |

C. las queries reales (`r5:queries`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 17.7, 13, 37 | 372, 304, 715 | 150.48 | 0 | – | 150.48 | 15.418 | 5 220 y 48 | 264 745 y 2 442 |
| q200 | 100 | 17.3, 13, 33 | 333, 286, 715 | 119.18 | 0 | – | 134.83 | 14.343 | 9 247 y 91 | 243 475 y 2 400 |
| q500 | 300 | 18.6, 13, 37 | 253, 211, 495 | 104.19 | 0 | – | 116.44 | 6.222 | 20 269 y 189 | 107 213 y 1 001 |
| q1000 | 500 | 18.2, 13, 33 | 164, 132, 323 | 62.49 | 0 | – | 89.46 | 4.406 | 31 157 y 295 | 75 960 y 719 |
| q2000 | 967 | 19.1, 13, 37 | 76, 58, 156 | 28.78 | 0 | – | 59.63 | 3.295 | 40 994 y 390 | 57 006 y 542 |
| q5000 | 1 387 | 21.1, 13, 37 | 26, 11, 55 | 143.87 | 0 | – | 94.47 | 6.552 | 119 000 y 436 | 121 810 y 446 |
| q9000 | 359 | 15.7, 13, 37 | 10, 5, 18 | 2.14 | 0 | – | 85.54 | 6.472 | 119 237 y 441 | 120 262 y 444 |
| q18000 | 127 | 37.1, 9, 33 | 9, 6, 24 | 8.42 | 0 | – | 82.99 | 6.452 | 119 705 y 442 | 119 964 y 443 |
| q27000 | 30 | 13.8, 5, 33 | 7, 3, 24 | 1.66 | 0 | – | 82.36 | 6.451 | 119 720 y 442 | 119 934 y 443 |

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:queries:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 17.7, 13, 37 | 374, 306, 715 | 150.33 | 0 | – | 150.33 | 144.548 | 5 254 y 48 | 2 500 471 y 23 033 |
| q200 | 100 | 17.3, 13, 33 | 338, 298, 717 | 121.00 | 0 | – | 135.66 | 169.580 | 9 378 y 92 | 2 901 235 y 28 502 |
| q500 | 300 | 18.6, 13, 37 | 284, 232, 557 | 119.11 | 0 | – | 125.73 | 37.577 | 22 073 y 202 | 653 087 y 5 984 |
| q1000 | 500 | 18.2, 13, 33 | 229, 188, 421 | 89.16 | 0 | – | 107.44 | 23.266 | 37 825 y 350 | 405 441 y 3 754 |
| q2000 | 1 000 | 18.9, 13, 37 | 169, 142, 309 | 69.36 | 0 | – | 88.40 | 13.438 | 62 461 y 568 | 234 993 y 2 139 |
| q5000 | 2 446 | 20.2, 13, 37 | 66, 33, 141 | 306.98 | 0 | – | 208.66 | 21.390 | 358 401 y 777 | 409 058 y 887 |
| q9000 | 1 588 | 17.6, 13, 37 | 17, 12, 39 | 4.37 | 0 | – | 154.89 | 19.630 | 360 709 y 812 | 375 020 y 844 |
| q18000 | 806 | 20.1, 13, 33 | 10, 8, 19 | 5.99 | 0 | – | 137.35 | 19.183 | 362 503 y 823 | 366 411 y 832 |
| q27000 | 196 | 28.6, 9, 33 | 10, 8, 23 | 5.14 | 0 | – | 133.66 | 19.118 | 362 947 y 825 | 365 212 y 830 |

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r5:both:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 69 | 19.6, 13, 41 | 424, 330, 847 | 182.11 | 0 | – | 182.11 | 15.906 | 4 415 y 38 | 276 615 y 2 368 |
| 0.5 ms | 115 | 16.0, 13, 33 | 303, 239, 556 | 106.25 | 0 | – | 134.70 | 14.252 | 8 584 y 83 | 244 341 y 2 360 |
| 1 ms | 217 | 19.2, 17, 37 | 282, 233, 552 | 113.90 | 0 | – | 123.44 | 7.052 | 17 277 y 162 | 121 845 y 1 142 |
| 1.5 ms | 334 | 17.3, 13, 33 | 191, 146, 401 | 74.30 | 0 | – | 101.11 | 5.161 | 25 962 y 245 | 89 250 y 841 |
| 2 ms | 462 | 19.6, 17, 37 | 131, 100, 260 | 53.49 | 0 | – | 82.73 | 4.083 | 34 688 y 323 | 70 798 y 659 |
| 6 ms | 1 454 | 21.1, 13, 37 | 55, 35, 117 | 147.42 | 0 | – | 118.21 | 6.780 | 118 298 y 425 | 126 688 y 455 |
| lap | 1 062 | 17.6, 13, 37 | 11, 7, 22 | 2.74 | 0 | – | 85.18 | 6.444 | 119 237 y 441 | 120 262 y 444 |
| end | 135 | 4.9, 5, 9 | 11, 9, 24 | 1.09 | 135 | 0.77 | 85.22 | 6.395 | 119 266 y 442 | 119 266 y 442 |

D. las queries reales y después búsquedas propias, ef 80 (`r5:both:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 69 | 19.6, 13, 41 | 424, 330, 847 | 181.52 | 0 | – | 181.52 | 15.854 | 4 415 y 38 | 276 615 y 2 368 |
| 0.5 ms | 115 | 16.0, 13, 33 | 303, 239, 556 | 107.08 | 0 | – | 134.99 | 14.283 | 8 584 y 83 | 244 341 y 2 360 |
| 1 ms | 216 | 19.2, 17, 37 | 283, 233, 552 | 114.37 | 0 | – | 123.85 | 7.068 | 17 276 y 162 | 122 007 y 1 143 |
| 1.5 ms | 335 | 17.3, 13, 33 | 191, 146, 401 | 73.80 | 0 | – | 101.04 | 5.158 | 25 962 y 245 | 89 250 y 841 |
| 2 ms | 466 | 19.6, 17, 37 | 131, 100, 260 | 53.08 | 0 | – | 82.43 | 4.061 | 34 730 y 323 | 70 527 y 656 |
| 6 ms | 1 450 | 21.1, 13, 37 | 54, 35, 117 | 145.86 | 0 | – | 117.12 | 6.717 | 118 298 y 425 | 126 688 y 455 |
| lap | 1 062 | 17.6, 13, 37 | 11, 7, 22 | 2.71 | 0 | – | 84.40 | 6.385 | 119 237 y 441 | 120 262 y 444 |
| end | 117 | 10.6, 5, 25 | 12, 9, 25 | 1.72 | 117 | 1.12 | 84.45 | 6.338 | 119 289 y 442 | 119 289 y 442 |

D. las queries reales y después búsquedas propias, ef 160 (`r5:both:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 69 | 19.6, 13, 41 | 424, 330, 847 | 181.44 | 0 | – | 181.44 | 15.847 | 4 415 y 38 | 276 615 y 2 368 |
| 0.5 ms | 115 | 16.0, 13, 33 | 303, 239, 556 | 106.98 | 0 | – | 134.91 | 14.274 | 8 584 y 83 | 244 341 y 2 360 |
| 1 ms | 217 | 19.2, 17, 37 | 282, 233, 552 | 113.73 | 0 | – | 123.44 | 7.052 | 17 277 y 162 | 121 845 y 1 142 |
| 1.5 ms | 334 | 17.3, 13, 33 | 191, 146, 401 | 74.35 | 0 | – | 101.13 | 5.162 | 25 962 y 245 | 89 250 y 841 |
| 2 ms | 461 | 19.5, 17, 37 | 131, 100, 260 | 53.53 | 0 | – | 82.79 | 4.088 | 34 667 y 323 | 70 842 y 659 |
| 6 ms | 1 455 | 21.1, 13, 37 | 55, 35, 117 | 145.84 | 0 | – | 117.39 | 6.733 | 118 298 y 425 | 126 688 y 455 |
| lap | 1 062 | 17.6, 13, 37 | 11, 7, 22 | 2.72 | 0 | – | 84.59 | 6.400 | 119 237 y 441 | 120 262 y 444 |
| end | 90 | 20.9, 9, 53 | 14, 9, 28 | 4.36 | 90 | 2.54 | 84.70 | 6.358 | 119 318 y 442 | 119 318 y 442 |

E. queries concentradas en diez regiones (`r5:concentrated`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 25.4, 21, 45 | 401, 310, 817 | 231.02 | 0 | – | 231.02 | 11.632 | 8 580 y 52 | 213 864 y 1 291 |
| q200 | 100 | 24.4, 21, 49 | 262, 190, 595 | 142.62 | 0 | – | 186.82 | 8.585 | 13 760 y 86 | 156 503 y 974 |
| q500 | 286 | 23.0, 21, 45 | 171, 105, 411 | 88.61 | 0 | – | 129.02 | 7.299 | 23 056 y 149 | 132 846 y 858 |
| q1000 | 427 | 25.7, 21, 49 | 104, 59, 256 | 61.26 | 0 | – | 97.33 | 6.800 | 32 878 y 207 | 124 537 y 783 |
| q2000 | 686 | 26.9, 21, 49 | 64, 34, 151 | 35.72 | 0 | – | 70.90 | 5.303 | 42 135 y 264 | 97 563 y 610 |
| q5000 | 1 002 | 30.7, 25, 61 | 37, 21, 81 | 20.94 | 0 | – | 51.65 | 4.420 | 50 255 y 312 | 81 853 y 507 |
| q9000 | 0 | – | – | – | 0 | – | 51.65 | 4.420 | 50 255 y 312 | 81 853 y 507 |
| q18000 | 0 | – | – | – | 0 | – | 51.65 | 4.420 | 50 255 y 312 | 81 853 y 507 |
| q27000 | 0 | – | – | – | 0 | – | 51.65 | 4.420 | 50 255 y 312 | 81 853 y 507 |

F. el juego sintético (`r5:synthetic`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q500 | 500 | 18.9, 13, 37 | 297, 250, 567 | 125.37 | 0 | – | 125.37 | 6.831 | 22 473 y 192 | 121 228 y 1 035 |
| q1000 | 499 | 18.4, 13, 37 | 157, 123, 326 | 61.99 | 0 | – | 93.71 | 4.558 | 33 343 y 293 | 80 367 y 706 |
| q2000 | 972 | 17.7, 13, 37 | 79, 56, 176 | 27.78 | 0 | – | 61.20 | 3.359 | 42 692 y 392 | 58 852 y 541 |
| q5000 | 1 785 | 17.4, 13, 37 | 23, 14, 50 | 6.80 | 0 | – | 35.35 | 2.809 | 46 877 y 445 | 49 102 y 466 |
| q10000 | 630 | 16.8, 13, 37 | 10, 7, 19 | 2.42 | 0 | – | 30.62 | 2.743 | 47 372 y 453 | 47 903 y 458 |
| q20000 | 144 | 31.7, 9, 33 | 9, 6, 13 | 82.43 | 0 | – | 32.26 | 2.957 | 52 222 y 455 | 52 291 y 456 |

**Cómo quedan sanados** (corridas por búsqueda). Sanado por cobertura: de sus 16 postings más cercanos por centroide, a lo sumo 4 no han estado en un bloque en el que cruzó (con la regla ancha, de sus 64, a lo sumo 16); agotado: 8 bloques sin quedar cubierto (16 con la ancha); sin cubrir: quedaba reciente cuando todos los recientes habían sido query de una búsqueda propia. Las aristas son las que tienen en esa medida.

B. búsquedas propias, ef 20 (el de 0.95) (`r5:own:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 253 | 1 253 | 0 | 0 | 0 | 0 | −0.3 % | 10.72 | 10.72 | – | – | – | 4 | 1.43 | 19 560 | 0 | 224.8, 470 | 0.0, 0 |
| 0.5 ms | 2 833 | 2 833 | 0 | 0 | 0 | 0 | −0.9 % | 10.73 | 10.73 | – | – | – | 27 | 1.84 | 36 006 | 0 | 228.4, 462 | 0.0, 0 |
| 1 ms | 8 034 | 8 000 | 34 | 0 | 0 | 0 | −1.4 % | 10.21 | 10.21 | 9.94 | – | – | 145 | 2.45 | 78 745 | 0 | 207.5, 385 | 0.0, 0 |
| 1.5 ms | 14 537 | 14 025 | 512 | 0 | 0 | 0 | −1.4 % | 9.87 | 9.84 | 10.81 | – | – | 328 | 3.19 | 134 190 | 0 | 158.0, 296 | 0.0, 0 |
| 9.4 ms | 33 698 | 30 138 | 3 560 | 0 | 0 | 0 | −0.7 % | 9.43 | 9.38 | 9.78 | – | – | 931 | 4.38 | 202 515 | 0 | 144.5, 241 | 0.0, 0 |
| end | 49 500 | 37 611 | 11 758 | 131 | 0 | 0 | −0.5 % | 8.88 | 9.14 | 8.10 | 5.56 | – | 2 246 | 5.19 | 256 952 | 0 | 24.0, 58 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 37 611 por cobertura y 11 889 agotados o sin cubrir; el índice tiene −0.5 % aristas frente a hoy y 2 246 sanados sin ninguna arista.

Buscar los postings más cercanos de los recientes, fuerza bruta sobre los centroides y fuera de toda CPU: 9.4 s en la corrida (se guardan para la invocación: solo la primera corrida de un punto de partida los busca).

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0843 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80 (`r5:own:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 241 | 1 241 | 0 | 0 | 0 | 0 | +0.3 % | 10.22 | 10.22 | – | – | – | 23 | 1.03 | 7 922 | 0 | 416.9, 930 | 0.0, 0 |
| 0.5 ms | 2 129 | 2 129 | 0 | 0 | 0 | 0 | −0.1 % | 10.04 | 10.04 | – | – | – | 35 | 1.29 | 17 493 | 0 | 683.6, 1 101 | 0.0, 0 |
| 1 ms | 5 416 | 5 416 | 0 | 0 | 0 | 0 | −0.6 % | 10.71 | 10.71 | – | – | – | 73 | 1.55 | 33 620 | 0 | 620.3, 1 385 | 0.0, 0 |
| 1.5 ms | 8 802 | 8 801 | 1 | 0 | 0 | 0 | −1.0 % | 10.24 | 10.24 | 15.00 | – | – | 145 | 1.78 | 53 836 | 0 | 421.2, 1 147 | 0.0, 0 |
| 2 ms | 14 214 | 14 204 | 10 | 0 | 0 | 0 | −1.0 % | 9.92 | 9.92 | 12.10 | – | – | 301 | 2.12 | 79 217 | 0 | 430.2, 721 | 0.0, 0 |
| 3 ms | 24 669 | 24 307 | 362 | 0 | 0 | 0 | −0.9 % | 9.59 | 9.57 | 10.90 | – | – | 702 | 2.64 | 121 798 | 0 | 299.9, 594 | 0.0, 0 |
| 4 ms | 38 532 | 35 703 | 2 829 | 0 | 0 | 0 | −0.6 % | 9.27 | 9.20 | 10.15 | – | – | 1 309 | 3.46 | 172 003 | 0 | 178.7, 389 | 0.0, 0 |
| 8 ms | 45 343 | 41 988 | 3 355 | 0 | 0 | 0 | −0.5 % | 9.16 | 9.08 | 10.13 | – | – | 1 762 | 3.72 | 183 439 | 0 | 150.5, 139 | 0.0, 0 |
| end | 49 500 | 44 522 | 4 929 | 49 | 0 | 0 | −0.5 % | 8.98 | 8.97 | 9.10 | 2.90 | – | 2 266 | 3.95 | 195 687 | 0 | 15.7, 38 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 44 522 por cobertura y 4 978 agotados o sin cubrir; el índice tiene −0.5 % aristas frente a hoy y 2 266 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0839 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 160 (`r5:own:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 2 300 | 2 300 | 0 | 0 | 0 | 0 | +0.2 % | 10.54 | 10.54 | – | – | – | 43 | 1.09 | 11 644 | 0 | 612.8, 1 512 | 0.0, 0 |
| 0.5 ms | 2 495 | 2 495 | 0 | 0 | 0 | 0 | +0.1 % | 10.31 | 10.31 | – | – | – | 52 | 1.11 | 13 042 | 0 | 1 398.0, 1 398 | 0.0, 0 |
| 1 ms | 4 196 | 4 196 | 0 | 0 | 0 | 0 | −0.3 % | 9.98 | 9.98 | – | – | – | 89 | 1.28 | 24 413 | 0 | 1 033.7, 1 904 | 0.0, 0 |
| 1.5 ms | 6 008 | 6 008 | 0 | 0 | 0 | 0 | −0.5 % | 10.11 | 10.11 | – | – | – | 115 | 1.53 | 34 371 | 0 | 1 106.4, 1 970 | 0.0, 0 |
| 2 ms | 9 289 | 9 289 | 0 | 0 | 0 | 0 | −0.7 % | 10.20 | 10.20 | – | – | – | 202 | 1.59 | 45 342 | 0 | 843.9, 1 217 | 0.0, 0 |
| 3 ms | 16 005 | 16 001 | 4 | 0 | 0 | 0 | −1.0 % | 9.89 | 9.89 | 13.25 | – | – | 392 | 1.88 | 72 967 | 0 | 600.5, 1 415 | 0.0, 0 |
| 4 ms | 24 560 | 24 464 | 96 | 0 | 0 | 0 | −0.9 % | 9.63 | 9.61 | 13.12 | – | – | 663 | 2.24 | 101 814 | 0 | 544.3, 1 052 | 0.0, 0 |
| 8 ms | 47 708 | 45 105 | 2 603 | 0 | 0 | 0 | −0.4 % | 9.12 | 9.04 | 10.45 | – | – | 1 953 | 3.35 | 165 932 | 0 | 215.2, 452 | 0.0, 0 |
| end | 49 500 | 46 402 | 3 075 | 23 | 0 | 0 | −0.4 % | 9.04 | 8.99 | 9.86 | 3.65 | – | 2 205 | 3.45 | 170 535 | 0 | 13.2, 31 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 46 402 por cobertura y 3 098 agotados o sin cubrir; el índice tiene −0.4 % aristas frente a hoy y 2 205 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0846 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 20 (el de 0.95), con la regla vieja (sanado al meter menos de 2 entradas) (`r5:own:p95:old`), regla vieja.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 10 336 | 0 | 0 | 0 | 0 | 10 336 | −0.1 % | 5.98 | – | – | – | 5.98 | 2 014 | 2.02 | 21 872 | 0 | 204.4, 375 | 0.0, 0 |
| 0.5 ms | 19 735 | 0 | 0 | 0 | 0 | 19 735 | −0.8 % | 5.80 | – | – | – | 5.80 | 3 829 | 2.02 | 41 204 | 0 | 148.7, 267 | 0.0, 0 |
| 1 ms | 40 322 | 0 | 0 | 0 | 0 | 40 322 | −2.5 % | 5.51 | – | – | – | 5.51 | 8 115 | 2.03 | 83 086 | 0 | 77.8, 146 | 0.0, 0 |
| end | 49 500 | 0 | 0 | 0 | 0 | 49 500 | −3.1 % | 5.47 | – | – | – | 5.47 | 10 209 | 2.04 | 101 172 | 0 | 20.6, 45 | 0.0, 0 |

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r5:own:80:cover`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 2 149 | 2 149 | 0 | 0 | 0 | 0 | +1.0 % | 10.12 | 10.12 | – | – | – | 32 | 1.00 | 2 149 | 19 668 | 55.1, 180 | 504.3, 1 093 |
| 0.5 ms | 5 132 | 5 132 | 0 | 0 | 0 | 0 | +1.2 % | 10.44 | 10.44 | – | – | – | 86 | 1.00 | 5 132 | 40 418 | 66.3, 221 | 461.1, 1 233 |
| 1 ms | 13 654 | 13 654 | 0 | 0 | 0 | 0 | +1.2 % | 9.77 | 9.77 | – | – | – | 379 | 1.00 | 13 654 | 122 127 | 40.4, 134 | 387.2, 771 |
| 9.4 ms | 36 381 | 36 381 | 0 | 0 | 0 | 0 | +0.4 % | 9.38 | 9.38 | – | – | – | 1 353 | 1.00 | 36 381 | 368 903 | 29.6, 46 | 321.7, 665 |
| end | 49 500 | 48 038 | 0 | 1 462 | 1 462 | 0 | −0.3 % | 9.28 | 9.17 | – | 13.05 | – | 2 085 | 0.97 | 48 038 | 859 115 | 2.0, 4 | 85.3, 183 |

En la última medida (end), de 49 500 sanados: 48 038 por cobertura y 1 462 agotados o sin cubrir; el índice tiene −0.3 % aristas frente a hoy y 2 085 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0845 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:p95:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 0 | 0 | 0 | 0 | 0 | 0 | −0.3 % | 0.00 | – | – | – | – | 0 | 0.00 | 19 082 | 0 | 221.9, 465 | 0.0, 0 |
| 0.5 ms | 281 | 281 | 0 | 0 | 0 | 0 | −0.8 % | 13.07 | 13.07 | – | – | – | 0 | 2.68 | 36 618 | 0 | 237.0, 470 | 0.0, 0 |
| 1 ms | 904 | 904 | 0 | 0 | 0 | 0 | −1.3 % | 12.73 | 12.73 | – | – | – | 0 | 3.86 | 75 847 | 0 | 243.7, 436 | 0.0, 0 |
| 1.5 ms | 2 288 | 2 288 | 0 | 0 | 0 | 0 | −1.4 % | 12.45 | 12.45 | – | – | – | 4 | 4.79 | 126 529 | 0 | 215.7, 426 | 0.0, 0 |
| 2 ms | 3 490 | 3 487 | 3 | 0 | 0 | 0 | −1.2 % | 12.27 | 12.26 | 15.00 | – | – | 11 | 5.51 | 186 516 | 0 | 185.7, 349 | 0.0, 0 |
| 9.4 ms | 22 111 | 21 769 | 342 | 0 | 0 | 0 | −0.5 % | 10.40 | 10.38 | 11.76 | – | – | 400 | 7.72 | 322 940 | 0 | 209.6, 357 | 0.0, 0 |
| end | 49 500 | 29 657 | 19 033 | 810 | 0 | 0 | −0.2 % | 9.32 | 10.11 | 8.21 | 6.22 | – | 1 975 | 11.45 | 566 755 | 0 | 45.7, 109 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 29 657 por cobertura y 19 843 agotados o sin cubrir; el índice tiene −0.2 % aristas frente a hoy y 1 975 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.2041 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:80:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 3 | 3 | 0 | 0 | 0 | 0 | +0.2 % | 14.00 | 14.00 | – | – | – | 0 | 1.00 | 8 835 | 0 | 441.8, 930 | 0.0, 0 |
| 0.5 ms | 74 | 74 | 0 | 0 | 0 | 0 | −0.1 % | 12.38 | 12.38 | – | – | – | 0 | 2.54 | 18 257 | 0 | 673.0, 1 154 | 0.0, 0 |

En la última medida (0.5 ms), de 74 sanados: 74 por cobertura y 0 agotados o sin cubrir; el índice tiene −0.1 % aristas frente a hoy y 0 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.2067 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:own:160:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 254 | 254 | 0 | 0 | 0 | 0 | +0.2 % | 13.06 | 13.06 | – | – | – | 0 | 1.28 | 11 788 | 0 | 620.4, 1 512 | 0.0, 0 |
| 0.5 ms | 255 | 255 | 0 | 0 | 0 | 0 | +0.1 % | 13.07 | 13.07 | – | – | – | 0 | 1.28 | 13 228 | 0 | 1 440.0, 1 440 | 0.0, 0 |

En la última medida (0.5 ms), de 255 sanados: 255 por cobertura y 0 agotados o sin cubrir; el índice tiene +0.1 % aristas frente a hoy y 0 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.2049 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

C. las queries reales (`r5:queries`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 976 | 976 | 0 | 0 | 0 | 0 | −0.5 % | 10.11 | 10.11 | – | – | – | 40 | 1.68 | 21 766 | 0 | 217.7, 433 | 0.0, 0 |
| 200 | 1 880 | 1 880 | 0 | 0 | 0 | 0 | −1.1 % | 9.78 | 9.78 | – | – | – | 72 | 1.90 | 42 743 | 0 | 209.8, 400 | 0.0, 0 |
| 500 | 9 358 | 9 216 | 142 | 0 | 0 | 0 | −1.5 % | 10.13 | 10.10 | 12.17 | – | – | 209 | 2.97 | 101 254 | 0 | 195.0, 393 | 0.0, 0 |
| 1 000 | 20 304 | 18 178 | 2 126 | 0 | 0 | 0 | −1.2 % | 9.79 | 9.72 | 10.33 | – | – | 433 | 4.01 | 170 427 | 0 | 138.3, 261 | 0.0, 0 |
| 2 000 | 35 596 | 27 039 | 8 557 | 0 | 0 | 0 | −0.8 % | 9.33 | 9.29 | 9.44 | – | – | 940 | 5.07 | 237 656 | 0 | 69.5, 142 | 0.0, 0 |
| 5 000 | 48 358 | 34 946 | 13 412 | 0 | 0 | 0 | −0.6 % | 8.81 | 8.81 | 8.82 | – | – | 2 028 | 5.48 | 269 638 | 0 | 23.1, 50 | 0.0, 0 |
| 9 000 | 49 078 | 35 200 | 13 878 | 0 | 0 | 0 | −0.6 % | 8.74 | 8.77 | 8.67 | – | – | 2 220 | 5.51 | 272 232 | 0 | 7.2, 16 | 0.0, 0 |
| 18 000 | 49 393 | 35 206 | 14 187 | 0 | 0 | 0 | −0.6 % | 8.71 | 8.77 | 8.55 | – | – | 2 326 | 5.52 | 273 285 | 0 | 8.3, 23 | 0.0, 0 |
| 27 000 | 49 412 | 35 206 | 14 206 | 0 | 0 | 0 | −0.6 % | 8.70 | 8.77 | 8.54 | – | – | 2 328 | 5.53 | 273 487 | 0 | 6.7, 24 | 0.0, 0 |

En la última medida (q27000), de 49 412 sanados: 35 206 por cobertura y 14 206 agotados o sin cubrir; el índice tiene −0.6 % aristas frente a hoy y 2 328 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0819 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r5:queries:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 104 | 104 | 0 | 0 | 0 | 0 | −0.5 % | 12.13 | 12.13 | – | – | – | 2 | 1.89 | 21 951 | 0 | 219.5, 434 | 0.0, 0 |
| 200 | 160 | 160 | 0 | 0 | 0 | 0 | −1.1 % | 12.03 | 12.03 | – | – | – | 3 | 2.14 | 43 501 | 0 | 215.5, 409 | 0.0, 0 |
| 500 | 1 673 | 1 673 | 0 | 0 | 0 | 0 | −1.4 % | 12.71 | 12.71 | – | – | – | 9 | 4.98 | 111 362 | 0 | 226.2, 477 | 0.0, 0 |
| 1 000 | 4 618 | 4 605 | 13 | 0 | 0 | 0 | −1.1 % | 11.86 | 11.86 | 12.62 | – | – | 30 | 6.43 | 213 301 | 0 | 203.9, 375 | 0.0, 0 |
| 2 000 | 13 157 | 11 460 | 1 697 | 0 | 0 | 0 | −0.6 % | 11.32 | 11.32 | 11.28 | – | – | 76 | 9.42 | 376 427 | 0 | 163.1, 304 | 0.0, 0 |
| 5 000 | 43 370 | 34 676 | 8 694 | 0 | 0 | 0 | −0.2 % | 9.76 | 9.74 | 9.84 | – | – | 1 135 | 10.97 | 534 329 | 0 | 64.6, 139 | 0.0, 0 |
| 9 000 | 47 611 | 35 374 | 12 237 | 0 | 0 | 0 | −0.2 % | 9.52 | 9.68 | 9.07 | – | – | 1 506 | 11.37 | 560 208 | 0 | 16.3, 38 | 0.0, 0 |
| 18 000 | 48 972 | 35 387 | 13 585 | 0 | 0 | 0 | −0.2 % | 9.39 | 9.68 | 8.64 | – | – | 1 797 | 11.50 | 568 205 | 0 | 9.9, 19 | 0.0, 0 |
| 27 000 | 49 193 | 35 387 | 13 806 | 0 | 0 | 0 | −0.2 % | 9.36 | 9.68 | 8.54 | – | – | 1 891 | 11.52 | 570 077 | 0 | 9.6, 20 | 0.0, 0 |

En la última medida (q27000), de 49 193 sanados: 35 387 por cobertura y 13 806 agotados o sin cubrir; el índice tiene −0.2 % aristas frente a hoy y 1 891 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.2040 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r5:both:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 790 | 790 | 0 | 0 | 0 | 0 | −0.3 % | 10.06 | 10.06 | – | – | – | 35 | 1.61 | 16 684 | 0 | 241.8, 517 | 0.0, 0 |
| 0.5 ms | 1 739 | 1 739 | 0 | 0 | 0 | 0 | −1.0 % | 9.86 | 9.86 | – | – | – | 67 | 1.84 | 39 030 | 0 | 194.3, 400 | 0.0, 0 |
| 1 ms | 7 019 | 6 992 | 27 | 0 | 0 | 0 | −1.4 % | 10.08 | 10.07 | 13.11 | – | – | 173 | 2.69 | 84 506 | 0 | 209.6, 400 | 0.0, 0 |
| 1.5 ms | 14 399 | 13 615 | 784 | 0 | 0 | 0 | −1.3 % | 9.94 | 9.89 | 10.95 | – | – | 304 | 3.45 | 136 304 | 0 | 155.1, 317 | 0.0, 0 |
| 2 ms | 24 253 | 20 744 | 3 509 | 0 | 0 | 0 | −1.1 % | 9.66 | 9.62 | 9.90 | – | – | 545 | 4.37 | 190 527 | 0 | 117.4, 242 | 0.0, 0 |
| 6 ms | 46 222 | 33 968 | 12 254 | 0 | 0 | 0 | −0.7 % | 8.93 | 8.90 | 9.01 | – | – | 1 721 | 5.41 | 263 186 | 0 | 50.0, 105 | 0.0, 0 |
| lap | 49 078 | 35 200 | 13 878 | 0 | 0 | 0 | −0.6 % | 8.74 | 8.77 | 8.67 | – | – | 2 220 | 5.51 | 272 232 | 0 | 8.5, 19 | 0.0, 0 |
| end | 49 500 | 35 247 | 14 237 | 16 | 0 | 0 | −0.6 % | 8.69 | 8.77 | 8.52 | 4.19 | – | 2 377 | 5.53 | 273 615 | 0 | 10.2, 24 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 35 247 por cobertura y 14 253 agotados o sin cubrir; el índice tiene −0.6 % aristas frente a hoy y 2 377 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0858 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 80 (`r5:both:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 790 | 790 | 0 | 0 | 0 | 0 | −0.3 % | 10.06 | 10.06 | – | – | – | 35 | 1.61 | 16 684 | 0 | 241.8, 517 | 0.0, 0 |
| 0.5 ms | 1 739 | 1 739 | 0 | 0 | 0 | 0 | −1.0 % | 9.86 | 9.86 | – | – | – | 67 | 1.84 | 39 030 | 0 | 194.3, 400 | 0.0, 0 |
| 1 ms | 7 009 | 6 982 | 27 | 0 | 0 | 0 | −1.4 % | 10.09 | 10.08 | 13.11 | – | – | 172 | 2.69 | 84 452 | 0 | 210.3, 400 | 0.0, 0 |
| 1.5 ms | 14 399 | 13 615 | 784 | 0 | 0 | 0 | −1.3 % | 9.94 | 9.89 | 10.95 | – | – | 304 | 3.45 | 136 304 | 0 | 154.8, 317 | 0.0, 0 |
| 2 ms | 24 376 | 20 791 | 3 585 | 0 | 0 | 0 | −1.1 % | 9.66 | 9.62 | 9.90 | – | – | 545 | 4.38 | 190 883 | 0 | 117.1, 242 | 0.0, 0 |
| 6 ms | 46 222 | 33 968 | 12 254 | 0 | 0 | 0 | −0.7 % | 8.93 | 8.90 | 9.01 | – | – | 1 721 | 5.41 | 263 186 | 0 | 49.9, 105 | 0.0, 0 |
| lap | 49 078 | 35 200 | 13 878 | 0 | 0 | 0 | −0.6 % | 8.74 | 8.77 | 8.67 | – | – | 2 220 | 5.51 | 272 232 | 0 | 8.5, 19 | 0.0, 0 |
| end | 49 500 | 35 273 | 14 213 | 14 | 0 | 0 | −0.6 % | 8.69 | 8.76 | 8.53 | 3.43 | – | 2 376 | 5.53 | 273 564 | 0 | 11.4, 25 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 35 273 por cobertura y 14 227 agotados o sin cubrir; el índice tiene −0.6 % aristas frente a hoy y 2 376 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0858 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 160 (`r5:both:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 790 | 790 | 0 | 0 | 0 | 0 | −0.3 % | 10.06 | 10.06 | – | – | – | 35 | 1.61 | 16 684 | 0 | 241.8, 517 | 0.0, 0 |
| 0.5 ms | 1 739 | 1 739 | 0 | 0 | 0 | 0 | −1.0 % | 9.86 | 9.86 | – | – | – | 67 | 1.84 | 39 030 | 0 | 194.3, 400 | 0.0, 0 |
| 1 ms | 7 019 | 6 992 | 27 | 0 | 0 | 0 | −1.4 % | 10.08 | 10.07 | 13.11 | – | – | 173 | 2.69 | 84 506 | 0 | 209.6, 400 | 0.0, 0 |
| 1.5 ms | 14 399 | 13 615 | 784 | 0 | 0 | 0 | −1.3 % | 9.94 | 9.89 | 10.95 | – | – | 304 | 3.45 | 136 304 | 0 | 155.1, 317 | 0.0, 0 |
| 2 ms | 24 223 | 20 732 | 3 491 | 0 | 0 | 0 | −1.1 % | 9.66 | 9.62 | 9.90 | – | – | 545 | 4.36 | 190 443 | 0 | 117.4, 242 | 0.0, 0 |
| 6 ms | 46 222 | 33 968 | 12 254 | 0 | 0 | 0 | −0.7 % | 8.93 | 8.90 | 9.01 | – | – | 1 721 | 5.41 | 263 186 | 0 | 50.0, 105 | 0.0, 0 |
| lap | 49 078 | 35 200 | 13 878 | 0 | 0 | 0 | −0.6 % | 8.74 | 8.77 | 8.67 | – | – | 2 220 | 5.51 | 272 232 | 0 | 8.5, 19 | 0.0, 0 |
| end | 49 500 | 35 377 | 14 118 | 5 | 0 | 0 | −0.6 % | 8.69 | 8.75 | 8.56 | 4.20 | – | 2 373 | 5.52 | 273 381 | 0 | 12.8, 28 | 0.0, 0 |

En la última medida (end), de 49 500 sanados: 35 377 por cobertura y 14 123 agotados o sin cubrir; el índice tiene −0.6 % aristas frente a hoy y 2 373 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0823 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

E. queries concentradas en diez regiones (`r5:concentrated`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 1 986 | 1 957 | 29 | 0 | 0 | 0 | −0.3 % | 10.98 | 11.02 | 8.28 | – | – | 15 | 2.81 | 29 135 | 0 | 291.4, 479 | 0.0, 0 |
| 200 | 4 352 | 4 125 | 227 | 0 | 0 | 0 | −0.6 % | 10.59 | 10.58 | 10.69 | – | – | 50 | 3.36 | 50 393 | 0 | 212.6, 443 | 0.0, 0 |
| 500 | 8 591 | 6 946 | 1 645 | 0 | 0 | 0 | −0.9 % | 10.33 | 10.43 | 9.87 | – | – | 129 | 4.53 | 92 458 | 0 | 147.1, 339 | 0.0, 0 |
| 1 000 | 13 068 | 7 012 | 6 056 | 0 | 0 | 0 | −0.9 % | 9.71 | 10.43 | 8.88 | – | – | 370 | 5.71 | 136 730 | 0 | 103.7, 256 | 0.0, 0 |
| 2 000 | 21 378 | 7 012 | 14 366 | 0 | 0 | 0 | −0.9 % | 8.38 | 10.43 | 7.39 | – | – | 1 429 | 6.60 | 180 127 | 0 | 63.3, 149 | 0.0, 0 |
| 5 000 | 30 391 | 7 012 | 23 379 | 0 | 0 | 0 | −0.9 % | 7.00 | 10.43 | 5.97 | – | – | 4 493 | 7.02 | 213 689 | 0 | 33.5, 81 | 0.0, 0 |
| 9 000 | 30 391 | 7 012 | 23 379 | 0 | 0 | 0 | −0.9 % | 7.00 | 10.43 | 5.97 | – | – | 4 493 | 7.02 | 213 689 | 0 | – | – |
| 18 000 | 30 391 | 7 012 | 23 379 | 0 | 0 | 0 | −0.9 % | 7.00 | 10.43 | 5.97 | – | – | 4 493 | 7.02 | 213 689 | 0 | – | – |
| 27 000 | 30 391 | 7 012 | 23 379 | 0 | 0 | 0 | −0.9 % | 7.00 | 10.43 | 5.97 | – | – | 4 493 | 7.02 | 213 689 | 0 | – | – |

En la última medida (q27000), de 30 391 sanados: 7 012 por cobertura y 23 379 agotados o sin cubrir; el índice tiene −0.9 % aristas frente a hoy y 4 493 sanados sin ninguna arista. **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (8 bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0841 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

F. el juego sintético (`r5:synthetic`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +0.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 500 | 9 176 | 8 919 | 257 | 0 | 0 | 0 | −1.5 % | 9.96 | 9.91 | 11.51 | – | – | 158 | 3.11 | 102 129 | 0 | 204.3, 398 | 0.0, 0 |
| 1 000 | 20 537 | 18 251 | 2 286 | 0 | 0 | 0 | −1.2 % | 9.84 | 9.78 | 10.36 | – | – | 401 | 4.20 | 170 253 | 0 | 136.5, 281 | 0.0, 0 |
| 2 000 | 35 908 | 27 340 | 8 568 | 0 | 0 | 0 | −0.8 % | 9.32 | 9.29 | 9.41 | – | – | 970 | 5.14 | 239 868 | 0 | 71.6, 161 | 0.0, 0 |
| 5 000 | 47 257 | 31 866 | 15 391 | 0 | 0 | 0 | −0.7 % | 8.83 | 8.96 | 8.55 | – | – | 1 864 | 5.64 | 276 769 | 0 | 20.7, 47 | 0.0, 0 |
| 10 000 | 48 951 | 32 326 | 16 625 | 0 | 0 | 0 | −0.7 % | 8.68 | 8.90 | 8.27 | – | – | 2 266 | 5.71 | 282 072 | 0 | 8.4, 18 | 0.0, 0 |
| 20 000 | 49 435 | 32 622 | 16 813 | 0 | 0 | 0 | −0.7 % | 8.63 | 8.84 | 8.22 | – | – | 2 441 | 5.72 | 283 131 | 0 | 7.4, 12 | 0.0, 0 |

En la última medida (q20000), de 49 435 sanados: 32 622 por cobertura y 16 813 agotados o sin cubrir; el índice tiene −0.7 % aristas frente a hoy y 2 441 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 49 500 búsquedas, 0.0855 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

**La regla estrecha y la ancha, lado a lado.** Cada fila es la misma medida de las dos corridas (la misma marca de CPU, o el mismo número de queries); a la izquierda la estrecha (16 postings, 4 sin cruzar, 8 bloques), a la derecha la ancha (64, 16, 16).

`r5:own:p95` y `r5:own:p95:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 |
| 0.25 ms | 0.257 | +3.6 % | −0.5 % | −0.3 % | 1 253 | 0 | 0 | 0.250 | +7.4 % | −0.5 % | −0.3 % | 0 | 0 | 0 |
| 0.5 ms | 0.500 | +4.2 % | +0.7 % | −0.9 % | 2 833 | 0 | 0 | 0.500 | +4.0 % | +1.1 % | −0.8 % | 281 | 0 | 0 |
| 1 ms | 1.011 | +7.3 % | +9.3 % | −1.4 % | 8 000 | 34 | 0 | 1.004 | +7.3 % | +6.8 % | −1.3 % | 904 | 0 | 0 |
| 1.5 ms | 1.501 | +7.2 % | +6.3 % | −1.4 % | 14 025 | 512 | 0 | 1.501 | +3.6 % | +6.7 % | −1.4 % | 2 288 | 0 | 0 |
| 2 ms | – | – | – | – | – | – | – | 2.007 | +3.7 % | +5.1 % | −1.2 % | 3 487 | 3 | 0 |
| 9.4 ms | 9.476 | +1.7 % | +4.4 % | −0.7 % | 30 138 | 3 560 | 0 | 13.837 | +1.9 % | +1.1 % | −0.5 % | 21 769 | 342 | 0 |
| end | 9.844 | +1.8 % | −1.7 % | −0.5 % | 37 611 | 11 758 | 131 | 15.335 | +1.9 % | −0.8 % | −0.2 % | 29 657 | 19 033 | 810 |

`r5:own:80` y `r5:own:80:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 |
| 0.25 ms | 0.250 | +7.2 % | −0.8 % | +0.3 % | 1 241 | 0 | 0 | 0.282 | +7.2 % | −0.7 % | +0.2 % | 3 | 0 | 0 |
| 0.5 ms | 0.512 | +7.2 % | −0.5 % | −0.1 % | 2 129 | 0 | 0 | 0.520 | +7.2 % | −0.5 % | −0.1 % | 74 | 0 | 0 |
| 1 ms | 1.006 | +7.4 % | +0.4 % | −0.6 % | 5 416 | 0 | 0 | – | – | – | – | – | – | – |
| 1.5 ms | 1.510 | +4.2 % | +0.9 % | −1.0 % | 8 801 | 1 | 0 | – | – | – | – | – | – | – |
| 2 ms | 2.154 | +4.0 % | +0.9 % | −1.0 % | 14 204 | 10 | 0 | – | – | – | – | – | – | – |
| 3 ms | 3.001 | +4.6 % | +1.0 % | −0.9 % | 24 307 | 362 | 0 | – | – | – | – | – | – | – |
| 4 ms | 4.003 | +1.9 % | −0.7 % | −0.6 % | 35 703 | 2 829 | 0 | – | – | – | – | – | – | – |
| 8 ms | 8.296 | +1.9 % | −0.7 % | −0.5 % | 41 988 | 3 355 | 0 | – | – | – | – | – | – | – |
| end | 8.453 | +2.0 % | −0.6 % | −0.5 % | 44 522 | 4 929 | 49 | – | – | – | – | – | – | – |

`r5:own:160` y `r5:own:160:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 |
| 0.25 ms | 0.499 | +7.2 % | +0.8 % | +0.2 % | 2 300 | 0 | 0 | 0.492 | +7.2 % | +0.8 % | +0.2 % | 254 | 0 | 0 |
| 0.5 ms | 0.592 | +7.3 % | −0.8 % | +0.1 % | 2 495 | 0 | 0 | 0.585 | +7.3 % | −0.8 % | +0.1 % | 255 | 0 | 0 |
| 1 ms | 1.050 | +4.1 % | +0.6 % | −0.3 % | 4 196 | 0 | 0 | – | – | – | – | – | – | – |
| 1.5 ms | 1.583 | +4.0 % | −0.6 % | −0.5 % | 6 008 | 0 | 0 | – | – | – | – | – | – | – |
| 2 ms | 2.001 | +3.9 % | +3.0 % | −0.7 % | 9 289 | 0 | 0 | – | – | – | – | – | – | – |
| 3 ms | 3.034 | +4.7 % | −0.5 % | −1.0 % | 16 001 | 4 | 0 | – | – | – | – | – | – | – |
| 4 ms | 4.002 | +4.5 % | +0.6 % | −0.9 % | 24 464 | 96 | 0 | – | – | – | – | – | – | – |
| 8 ms | 8.373 | +1.9 % | −0.2 % | −0.4 % | 45 105 | 2 603 | 0 | – | – | – | – | – | – | – |
| end | 8.475 | +1.9 % | −0.2 % | −0.4 % | 46 402 | 3 075 | 23 | – | – | – | – | – | – | – |

`r5:queries` y `r5:queries:wide`.

| queries | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 | 0.000 | +3.5 % | −0.1 % | +0.8 % | 0 | 0 | 0 |
| 100 | 0.304 | +3.8 % | +4.0 % | −0.5 % | 976 | 0 | 0 | 0.304 | +3.8 % | +4.0 % | −0.5 % | 104 | 0 | 0 |
| 200 | 0.545 | +7.5 % | +5.0 % | −1.1 % | 1 880 | 0 | 0 | 0.548 | +7.5 % | +5.0 % | −1.1 % | 160 | 0 | 0 |
| 500 | 1.176 | +7.7 % | +6.3 % | −1.5 % | 9 216 | 142 | 0 | 1.270 | +7.7 % | +6.3 % | −1.4 % | 1 673 | 0 | 0 |
| 1 000 | 1.807 | +4.1 % | +2.1 % | −1.2 % | 18 178 | 2 126 | 0 | 2.171 | +4.2 % | +2.0 % | −1.1 % | 4 605 | 13 | 0 |
| 2 000 | 2.370 | +4.5 % | +4.5 % | −0.8 % | 27 039 | 8 557 | 0 | 3.572 | +4.5 % | −1.0 % | −0.6 % | 11 460 | 1 697 | 0 |
| 5 000 | 6.401 | +4.6 % | +0.5 % | −0.6 % | 34 946 | 13 412 | 0 | 18.741 | +1.9 % | −1.4 % | −0.2 % | 34 676 | 8 694 | 0 |
| 9 000 | 6.416 | +4.6 % | +0.5 % | −0.6 % | 35 200 | 13 878 | 0 | 18.881 | +1.9 % | −1.4 % | −0.2 % | 35 374 | 12 237 | 0 |
| 18 000 | 6.438 | +4.6 % | +0.5 % | −0.6 % | 35 206 | 14 187 | 0 | 18.979 | +1.9 % | −1.4 % | −0.2 % | 35 387 | 13 585 | 0 |
| 27 000 | 6.439 | +4.6 % | +0.5 % | −0.6 % | 35 206 | 14 206 | 0 | 18.999 | +1.9 % | −1.4 % | −0.2 % | 35 387 | 13 806 | 0 |

**Cómo se lee.**
- **El punto de partida ya está dentro de la puerta** (+3.5 % a 0.95 y −0.1 % a 0.99 frente a hoy): no hay a dónde llegar, y nadie gana por milisegundo. Al acabar, de A, B y D:
  - A. bloques por centroide, G = 16: +1.6 % a 0.95 y −4.3 % a 0.99, con 2.195 ms de CPU de sanar por reciente.
  - A. bloques por centroide, G = 32: +1.9 % a 0.95 y −7.5 % a 0.99, con 2.779 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 20 (el de 0.95): +1.8 % a 0.95 y −1.7 % a 0.99, con 9.844 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80: +2.0 % a 0.95 y −0.6 % a 0.99, con 8.453 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 160: +1.9 % a 0.95 y −0.2 % a 0.99, con 8.475 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 20 (el de 0.95), con la regla vieja (sanado al meter menos de 2 entradas): +6.9 % a 0.95 y +12.4 % a 0.99, con 1.219 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre: +4.6 % a 0.95 y +5.2 % a 0.99, con 12.019 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +1.9 % a 0.95 y −0.8 % a 0.99, con 15.335 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +7.2 % a 0.95 y −0.5 % a 0.99, con 0.520 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +7.3 % a 0.95 y −0.8 % a 0.99, con 0.585 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 20 (el de 0.95): +4.6 % a 0.95 y +0.5 % a 0.99, con 6.395 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 80: +4.6 % a 0.95 y +0.5 % a 0.99, con 6.338 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 160: +4.6 % a 0.95 y +0.5 % a 0.99, con 6.358 ms de CPU de sanar por reciente.
- **La automejora como mecanismo único:** tras 9 000 queries de 9 000 de una vuelta, las queries reales dejan sanado el 99.1 % de los recientes: vale.
- **La automejora como mecanismo único:** tras 9 000 queries de 9 000 de una vuelta, las queries reales dejan sanado el 96.2 % de los recientes: vale.
- **Cómo quedan sanados en la última medida:** `r5:own:p95`, 37 611 cubiertos, 11 758 agotados y 131 sin cubrir, con 8.88 aristas por sanado y 2 246 sanados sin ninguna; `r5:own:80`, 44 522 cubiertos, 4 929 agotados y 49 sin cubrir, con 8.98 aristas por sanado y 2 266 sanados sin ninguna; `r5:own:160`, 46 402 cubiertos, 3 075 agotados y 23 sin cubrir, con 9.04 aristas por sanado y 2 205 sanados sin ninguna; `r5:own:p95:old`, 0 cubiertos, 0 agotados y 0 sin cubrir, 49 500 por la regla vieja, con 5.47 aristas por sanado y 10 209 sanados sin ninguna; `r5:own:80:cover`, 48 038 cubiertos, 0 agotados y 1 462 sin cubrir, con 9.28 aristas por sanado y 2 085 sanados sin ninguna; `r5:own:p95:wide`, 29 657 cubiertos, 19 033 agotados y 810 sin cubrir, con 9.32 aristas por sanado y 1 975 sanados sin ninguna; `r5:own:80:wide`, 74 cubiertos, 0 agotados y 0 sin cubrir, con 12.38 aristas por sanado y 0 sanados sin ninguna; `r5:own:160:wide`, 255 cubiertos, 0 agotados y 0 sin cubrir, con 13.07 aristas por sanado y 0 sanados sin ninguna; `r5:queries`, 35 206 cubiertos, 14 206 agotados y 0 sin cubrir, con 8.70 aristas por sanado y 2 328 sanados sin ninguna; `r5:queries:wide`, 35 387 cubiertos, 13 806 agotados y 0 sin cubrir, con 9.36 aristas por sanado y 1 891 sanados sin ninguna; `r5:both:p95`, 35 247 cubiertos, 14 237 agotados y 16 sin cubrir, con 8.69 aristas por sanado y 2 377 sanados sin ninguna; `r5:both:80`, 35 273 cubiertos, 14 213 agotados y 14 sin cubrir, con 8.69 aristas por sanado y 2 376 sanados sin ninguna; `r5:both:160`, 35 377 cubiertos, 14 118 agotados y 5 sin cubrir, con 8.69 aristas por sanado y 2 373 sanados sin ninguna; `r5:concentrated`, 7 012 cubiertos, 23 379 agotados y 0 sin cubrir, con 7.00 aristas por sanado y 4 493 sanados sin ninguna; `r5:synthetic`, 32 622 cubiertos, 16 813 agotados y 0 sin cubrir, con 8.63 aristas por sanado y 2 441 sanados sin ninguna.
- **Cortadas:** B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.520 ms de CPU de sanar por reciente; B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.585 ms de CPU de sanar por reciente.

##### 1M: desde el 10 % más reciente con lista provisional y avisos (99 000 vectores recientes)

| corrida | acabó | medidas | sanados al acabar | de ellos: por cobertura, agotados, sin cubrir | aristas frente a hoy al acabar | CPU de sanar al acabar, ms por reciente | tocada |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A. bloques por centroide, G = 16 (`r10:centroid:16`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | – | −0.4 % | 2.166 | no |
| A. bloques por centroide, G = 32 (`r10:centroid:32`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | – | −0.3 % | 2.718 | no |
| B. búsquedas propias, ef 20 (el de 0.95) (`r10:own:p95`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 63 138, 35 813 y 49 | −1.1 % | 2.501 | no |
| B. búsquedas propias, ef 80 (`r10:own:80`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 84 356, 14 615 y 29 | −0.9 % | 4.368 | no |
| B. búsquedas propias, ef 160 (`r10:own:160`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 91 414, 7 583 y 3 | −0.7 % | 5.934 | no |
| B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r10:own:80:cover`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 97 082, 0 y 1 918 | −0.7 % | 7.249 | no |
| B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:p95:wide`) | cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.505 ms de CPU de sanar por reciente | 3 | 0.0 % | 7, 0 y 0 | −2.0 % | 0.505 | no |
| B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:80:wide`) | entera: no queda ningún reciente por sanar | 11 | 100.0 % | 78 852, 19 956 y 192 | −0.3 % | 8.062 | no |
| B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:160:wide`) | cortada por estancamiento, con la calidad fuera, en 1 ms, con 1.100 ms de CPU de sanar por reciente | 4 | 0.9 % | 918, 0 y 0 | −0.4 % | 1.100 | no |
| C. las queries reales (`r10:queries`) | entera: hasta el último punto de su juego de queries | 10 | 99.8 % | 70 906, 27 897 y 0 | −1.1 % | 6.076 | no |
| C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:queries:wide`) | cortada por estancamiento, con la calidad fuera, en q200, con 0.534 ms de CPU de sanar por reciente | 3 | 0.4 % | 349, 0 y 0 | −1.8 % | 0.534 | no |
| D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r10:both:p95`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 70 951, 28 038 y 11 | −1.1 % | 6.228 | no |
| D. las queries reales y después búsquedas propias, ef 80 (`r10:both:80`) | entera: no queda ningún reciente por sanar | 9 | 100.0 % | 71 010, 27 980 y 10 | −1.1 % | 6.121 | no |
| D. las queries reales y después búsquedas propias, ef 160 (`r10:both:160`) | entera: no queda ningún reciente por sanar | 10 | 100.0 % | 71 089, 27 907 y 4 | −1.1 % | 6.062 | no |
| E. queries concentradas en diez regiones (`r10:concentrated`) | cortada por estancamiento, con la calidad fuera, en q18000, con 2.633 ms de CPU de sanar por reciente | 9 | 60.6 % | 14 052, 45 972 y 0 | −1.5 % | 2.633 | no |
| F. el juego sintético (`r10:synthetic`) | entera: hasta el último punto de su juego de queries | 7 | 99.9 % | 65 370, 33 512 y 0 | −1.2 % | 2.815 | no |

**Calidad contra CPU de sanar** (A, B y D). Cada fila es una medida: al pasar la CPU de sanar por reciente de la marca, y al acabar.

A. bloques por centroide, G = 16 (`r10:centroid:16`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.258 | 0.000 | 19.88 | +7.4 % | 78.65 | +13.0 % | 0.9459 | −0.0044 | 0.9888 | −0.0013 | 0.0 % | 5 298 | 49 467 | +5.1 % | no |
| 0.5 ms | 0.509 | 0.000 | 19.86 | +7.2 % | 76.79 | +10.3 % | 0.9456 | −0.0047 | 0.9886 | −0.0015 | 2.6 % | 1 315 | 45 681 | +4.5 % | no |
| 1 ms | 1.006 | 0.000 | 19.26 | +4.0 % | 75.05 | +7.8 % | 0.9462 | −0.0041 | 0.9894 | −0.0007 | 14.1 % | 331 | 45 205 | +3.1 % | sí |
| 1.5 ms | 1.502 | 0.000 | 19.36 | +4.5 % | 73.59 | +5.7 % | 0.9464 | −0.0039 | 0.9897 | −0.0004 | 33.2 % | 101 | 45 824 | +2.0 % | sí |
| 2 ms | 2.001 | 0.000 | 19.42 | +4.9 % | 70.29 | +1.0 % | 0.9476 | −0.0027 | 0.9901 | +0.0000 | 69.9 % | 11 | 46 886 | +0.6 % | sí |
| end | 2.166 | 0.000 | 19.40 | +4.8 % | 70.17 | +0.8 % | 0.9471 | −0.0032 | 0.9902 | +0.0001 | 100.0 % | 0 | 47 756 | −0.4 % | sí |

A. bloques por centroide, G = 32 (`r10:centroid:32`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.262 | 0.000 | 19.96 | +7.8 % | 76.51 | +9.9 % | 0.9461 | −0.0042 | 0.9887 | −0.0014 | 0.0 % | 15 557 | 55 234 | +5.4 % | no |
| 0.5 ms | 0.507 | 0.000 | 19.31 | +4.3 % | 76.78 | +10.3 % | 0.9471 | −0.0032 | 0.9889 | −0.0012 | 1.1 % | 3 637 | 47 261 | +5.7 % | no |
| 1 ms | 1.009 | 0.000 | 19.41 | +4.8 % | 73.56 | +5.7 % | 0.9474 | −0.0029 | 0.9897 | −0.0004 | 7.9 % | 820 | 45 055 | +5.1 % | sí |
| 1.5 ms | 1.507 | 0.000 | 19.41 | +4.8 % | 69.65 | +0.1 % | 0.9484 | −0.0019 | 0.9905 | +0.0004 | 19.7 % | 296 | 45 130 | +4.1 % | sí |
| 2 ms | 2.005 | 0.000 | 19.41 | +4.8 % | 69.39 | −0.3 % | 0.9482 | −0.0021 | 0.9905 | +0.0004 | 37.4 % | 79 | 45 550 | +3.0 % | sí |
| end | 2.718 | 0.000 | 18.83 | +1.7 % | 69.34 | −0.4 % | 0.9485 | −0.0018 | 0.9905 | +0.0004 | 100.0 % | 0 | 47 621 | −0.3 % | sí |

B. búsquedas propias, ef 20 (el de 0.95) (`r10:own:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.251 | 0.003 | 19.75 | +6.7 % | 77.27 | +11.0 % | 0.9456 | −0.0047 | 0.9889 | −0.0012 | 1.5 % | 62 424 | 67 193 | −0.9 % | no |
| 0.5 ms | 0.503 | 0.005 | 19.78 | +6.9 % | 80.62 | +15.8 % | 0.9469 | −0.0034 | 0.9886 | −0.0015 | 4.5 % | 43 081 | 51 320 | −2.0 % | no |
| 1 ms | 1.000 | 0.012 | 19.83 | +7.1 % | 79.00 | +13.5 % | 0.9445 | −0.0058 | 0.9881 | −0.0020 | 13.3 % | 17 661 | 27 857 | −2.7 % | no |
| 1.5 ms | 1.501 | 0.020 | 19.84 | +7.2 % | 77.05 | +10.7 % | 0.9458 | −0.0045 | 0.9888 | −0.0013 | 28.6 % | 6 963 | 15 143 | −2.4 % | no |
| 2 ms | 2.000 | 0.034 | 19.23 | +3.8 % | 74.09 | +6.4 % | 0.9467 | −0.0036 | 0.9895 | −0.0006 | 54.6 % | 1 426 | 4 287 | −1.7 % | sí |
| end | 2.501 | 0.076 | 19.26 | +4.0 % | 74.37 | +6.8 % | 0.9470 | −0.0033 | 0.9897 | −0.0004 | 100.0 % | 0 | 698 | −1.1 % | sí |

B. búsquedas propias, ef 80 (`r10:own:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.333 | 0.002 | 19.29 | +4.2 % | 73.41 | +5.5 % | 0.9480 | −0.0023 | 0.9899 | −0.0002 | 1.9 % | 77 710 | 79 460 | +0.4 % | sí |
| 0.5 ms | 0.511 | 0.002 | 19.33 | +4.4 % | 73.30 | +5.3 % | 0.9479 | −0.0024 | 0.9897 | −0.0004 | 3.9 % | 67 438 | 71 270 | −0.3 % | sí |
| 1 ms | 1.004 | 0.006 | 19.83 | +7.1 % | 75.77 | +8.9 % | 0.9469 | −0.0034 | 0.9892 | −0.0009 | 10.1 % | 40 799 | 50 392 | −1.6 % | no |
| 1.5 ms | 1.511 | 0.008 | 19.84 | +7.2 % | 78.28 | +12.5 % | 0.9458 | −0.0045 | 0.9887 | −0.0014 | 16.6 % | 27 770 | 39 381 | −1.9 % | no |
| 2 ms | 2.021 | 0.012 | 19.79 | +6.9 % | 81.34 | +16.9 % | 0.9452 | −0.0051 | 0.9887 | −0.0014 | 27.4 % | 16 293 | 28 256 | −2.0 % | no |
| 3 ms | 3.005 | 0.020 | 19.87 | +7.3 % | 74.24 | +6.7 % | 0.9462 | −0.0041 | 0.9895 | −0.0006 | 47.9 % | 5 382 | 14 379 | −1.7 % | no |
| 4 ms | 4.007 | 0.036 | 19.29 | +4.2 % | 72.00 | +3.4 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 81.2 % | 745 | 4 072 | −1.0 % | sí |
| end | 4.368 | 0.071 | 19.26 | +4.0 % | 69.86 | +0.4 % | 0.9475 | −0.0028 | 0.9900 | −0.0001 | 100.0 % | 0 | 191 | −0.9 % | sí |

B. búsquedas propias, ef 160 (`r10:own:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.259 | 0.001 | 19.30 | +4.2 % | 74.46 | +7.0 % | 0.9478 | −0.0025 | 0.9896 | −0.0005 | 1.8 % | 86 098 | 87 604 | +1.0 % | sí |
| 0.5 ms | 0.511 | 0.002 | 19.27 | +4.1 % | 74.39 | +6.9 % | 0.9475 | −0.0028 | 0.9896 | −0.0005 | 3.0 % | 72 965 | 75 694 | +0.0 % | sí |
| 1 ms | 1.059 | 0.004 | 19.82 | +7.0 % | 73.26 | +5.3 % | 0.9460 | −0.0043 | 0.9896 | −0.0005 | 7.3 % | 56 000 | 62 635 | −0.7 % | no |
| 1.5 ms | 1.534 | 0.006 | 19.76 | +6.7 % | 74.02 | +6.3 % | 0.9457 | −0.0046 | 0.9894 | −0.0007 | 12.8 % | 39 683 | 47 573 | −1.6 % | no |
| 2 ms | 2.030 | 0.008 | 19.83 | +7.1 % | 75.79 | +8.9 % | 0.9460 | −0.0043 | 0.9894 | −0.0007 | 19.5 % | 27 040 | 38 582 | −1.7 % | no |
| 3 ms | 3.052 | 0.014 | 19.33 | +4.4 % | 74.42 | +6.9 % | 0.9473 | −0.0030 | 0.9893 | −0.0008 | 37.5 % | 11 344 | 22 085 | −1.8 % | sí |
| 4 ms | 4.013 | 0.021 | 19.34 | +4.5 % | 71.00 | +2.0 % | 0.9478 | −0.0025 | 0.9900 | −0.0001 | 58.9 % | 4 311 | 13 064 | −1.3 % | sí |
| end | 5.934 | 0.062 | 18.80 | +1.5 % | 69.96 | +0.5 % | 0.9495 | −0.0008 | 0.9901 | +0.0000 | 100.0 % | 0 | 120 | −0.7 % | sí |

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r10:own:80:cover`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.253 | 0.003 | 19.36 | +4.6 % | 73.71 | +5.9 % | 0.9476 | −0.0027 | 0.9899 | −0.0002 | 3.9 % | 95 098 | 67 313 | +2.6 % | sí |
| 0.5 ms | 0.519 | 0.008 | 19.40 | +4.8 % | 71.08 | +2.1 % | 0.9476 | −0.0027 | 0.9900 | −0.0001 | 10.1 % | 89 013 | 40 357 | +3.3 % | sí |
| 1 ms | 1.000 | 0.027 | 19.43 | +4.9 % | 70.92 | +1.9 % | 0.9480 | −0.0023 | 0.9901 | +0.0000 | 33.3 % | 66 059 | 9 330 | +3.1 % | sí |
| 1.5 ms | 1.500 | 0.122 | 19.35 | +4.5 % | 75.64 | +8.7 % | 0.9473 | −0.0030 | 0.9892 | −0.0009 | 66.6 % | 33 070 | 297 | +1.2 % | sí |
| 6 ms | 7.073 | 0.267 | 19.34 | +4.4 % | 72.67 | +4.4 % | 0.9479 | −0.0024 | 0.9898 | −0.0003 | 94.2 % | 5 714 | 1 000 | −0.4 % | sí |
| end | 7.249 | 0.395 | 18.84 | +1.7 % | 72.67 | +4.4 % | 0.9482 | −0.0021 | 0.9899 | −0.0002 | 100.0 % | 0 | 142 | −0.7 % | sí |

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:p95:wide`): cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.505 ms de CPU de sanar por reciente.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.252 | 0.003 | 19.75 | +6.7 % | 77.27 | +11.0 % | 0.9456 | −0.0047 | 0.9889 | −0.0012 | 0.0 % | 62 424 | 67 168 | −0.9 % | no |
| 0.5 ms | 0.505 | 0.006 | 19.79 | +6.9 % | 80.90 | +16.2 % | 0.9465 | −0.0038 | 0.9886 | −0.0015 | 0.0 % | 43 471 | 51 252 | −2.0 % | no |

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:80:wide`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.251 | 0.001 | 19.82 | +7.0 % | 73.78 | +6.0 % | 0.9476 | −0.0027 | 0.9897 | −0.0004 | 0.0 % | 81 190 | 81 686 | +0.4 % | no |
| 0.5 ms | 0.504 | 0.003 | 19.36 | +4.5 % | 73.70 | +5.9 % | 0.9479 | −0.0024 | 0.9895 | −0.0006 | 0.1 % | 69 348 | 73 016 | −0.0 % | sí |
| 1 ms | 1.007 | 0.006 | 19.28 | +4.2 % | 74.07 | +6.4 % | 0.9475 | −0.0028 | 0.9894 | −0.0007 | 0.4 % | 43 362 | 52 876 | −1.3 % | sí |
| 1.5 ms | 1.595 | 0.008 | 19.81 | +7.0 % | 78.59 | +12.9 % | 0.9465 | −0.0038 | 0.9887 | −0.0014 | 2.2 % | 28 951 | 40 468 | −1.9 % | no |
| 2 ms | 2.008 | 0.012 | 19.84 | +7.2 % | 79.47 | +14.2 % | 0.9458 | −0.0045 | 0.9887 | −0.0014 | 4.1 % | 18 890 | 30 119 | −2.0 % | no |
| 3 ms | 3.120 | 0.017 | 19.83 | +7.1 % | 76.55 | +10.0 % | 0.9464 | −0.0039 | 0.9892 | −0.0009 | 15.9 % | 9 547 | 20 933 | −1.7 % | no |
| 4 ms | 4.004 | 0.024 | 19.25 | +4.0 % | 73.37 | +5.4 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 24.1 % | 3 882 | 11 555 | −1.4 % | sí |
| 6 ms | 6.007 | 0.044 | 19.34 | +4.5 % | 69.97 | +0.5 % | 0.9482 | −0.0021 | 0.9900 | −0.0001 | 49.4 % | 1 020 | 4 684 | −0.7 % | sí |
| 8 ms | 8.000 | 0.107 | 18.82 | +1.7 % | 69.34 | −0.4 % | 0.9490 | −0.0013 | 0.9904 | +0.0003 | 96.6 % | 0 | 269 | −0.4 % | sí |
| end | 8.062 | 0.123 | 18.82 | +1.6 % | 69.36 | −0.3 % | 0.9490 | −0.0013 | 0.9904 | +0.0003 | 100.0 % | 0 | 228 | −0.3 % | sí |

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:160:wide`): cortada por estancamiento, con la calidad fuera, en 1 ms, con 1.100 ms de CPU de sanar por reciente.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.269 | 0.001 | 19.29 | +4.2 % | 74.44 | +7.0 % | 0.9478 | −0.0025 | 0.9896 | −0.0005 | 0.0 % | 85 863 | 87 308 | +0.9 % | sí |
| 0.5 ms | 0.508 | 0.002 | 19.85 | +7.2 % | 73.33 | +5.4 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.2 % | 74 715 | 77 390 | +0.1 % | no |
| 1 ms | 1.100 | 0.003 | 19.85 | +7.2 % | 74.27 | +6.7 % | 0.9462 | −0.0041 | 0.9893 | −0.0008 | 0.9 % | 59 884 | 65 529 | −0.4 % | no |

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r10:both:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.251 | 0.000 | 19.80 | +6.9 % | 76.63 | +10.1 % | 0.9461 | −0.0042 | 0.9887 | −0.0014 | 1.8 % | 70 581 | 73 949 | −0.2 % | no |
| 0.5 ms | 0.502 | 0.000 | 20.24 | +9.3 % | 78.42 | +12.7 % | 0.9454 | −0.0049 | 0.9884 | −0.0017 | 3.9 % | 45 291 | 54 161 | −1.7 % | no |
| 1 ms | 1.000 | 0.000 | 19.82 | +7.1 % | 73.85 | +6.1 % | 0.9454 | −0.0049 | 0.9893 | −0.0008 | 14.7 % | 20 535 | 30 914 | −2.5 % | no |
| 1.5 ms | 1.501 | 0.000 | 19.89 | +7.4 % | 73.87 | +6.1 % | 0.9450 | −0.0053 | 0.9893 | −0.0008 | 30.2 % | 7 072 | 14 439 | −2.4 % | no |
| 2 ms | 2.000 | 0.000 | 19.36 | +4.6 % | 73.78 | +6.0 % | 0.9479 | −0.0024 | 0.9894 | −0.0007 | 51.7 % | 2 657 | 7 663 | −1.8 % | sí |
| 6 ms | 6.167 | 0.000 | 19.36 | +4.6 % | 73.43 | +5.5 % | 0.9470 | −0.0033 | 0.9896 | −0.0005 | 93.3 % | 258 | 2 647 | −1.1 % | sí |
| lap | 6.224 | 0.000 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.2 % | 9 | 61 | −1.1 % | sí |
| end | 6.228 | 0.001 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 100.0 % | 0 | 226 | −1.1 % | sí |

D. las queries reales y después búsquedas propias, ef 80 (`r10:both:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.251 | 0.000 | 19.81 | +7.0 % | 76.62 | +10.1 % | 0.9462 | −0.0041 | 0.9887 | −0.0014 | 1.8 % | 70 221 | 73 607 | −0.3 % | no |
| 0.5 ms | 0.500 | 0.000 | 20.25 | +9.4 % | 78.42 | +12.7 % | 0.9456 | −0.0047 | 0.9883 | −0.0018 | 3.9 % | 44 615 | 53 917 | −1.7 % | no |
| 1 ms | 1.013 | 0.000 | 20.36 | +10.0 % | 75.04 | +7.8 % | 0.9454 | −0.0049 | 0.9892 | −0.0009 | 15.5 % | 19 483 | 30 011 | −2.5 % | no |
| 1.5 ms | 1.500 | 0.000 | 19.87 | +7.3 % | 73.88 | +6.1 % | 0.9452 | −0.0051 | 0.9893 | −0.0008 | 31.0 % | 6 549 | 13 390 | −2.4 % | no |
| 2 ms | 2.000 | 0.000 | 19.37 | +4.6 % | 74.10 | +6.5 % | 0.9475 | −0.0028 | 0.9894 | −0.0007 | 53.5 % | 2 476 | 6 986 | −1.8 % | sí |
| 6 ms | 6.058 | 0.000 | 19.36 | +4.6 % | 73.43 | +5.5 % | 0.9470 | −0.0033 | 0.9896 | −0.0005 | 93.3 % | 258 | 2 647 | −1.1 % | sí |
| lap | 6.114 | 0.000 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.2 % | 9 | 61 | −1.1 % | sí |
| end | 6.121 | 0.002 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 100.0 % | 0 | 163 | −1.1 % | sí |

D. las queries reales y después búsquedas propias, ef 160 (`r10:both:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | +1.7 % | sí |
| 0.25 ms | 0.251 | 0.000 | 19.81 | +7.0 % | 76.62 | +10.1 % | 0.9462 | −0.0041 | 0.9887 | −0.0014 | 1.8 % | 70 221 | 73 607 | −0.3 % | no |
| 0.5 ms | 0.500 | 0.000 | 20.25 | +9.4 % | 78.42 | +12.7 % | 0.9456 | −0.0047 | 0.9883 | −0.0018 | 3.9 % | 44 615 | 53 917 | −1.7 % | no |
| 1 ms | 1.006 | 0.000 | 20.36 | +10.0 % | 75.04 | +7.8 % | 0.9454 | −0.0049 | 0.9892 | −0.0009 | 15.5 % | 19 483 | 30 011 | −2.5 % | no |
| 1.5 ms | 1.500 | 0.000 | 19.87 | +7.3 % | 73.87 | +6.1 % | 0.9452 | −0.0051 | 0.9893 | −0.0008 | 31.5 % | 6 361 | 13 288 | −2.4 % | no |
| 2 ms | 2.000 | 0.000 | 19.37 | +4.6 % | 74.11 | +6.5 % | 0.9476 | −0.0027 | 0.9894 | −0.0007 | 54.2 % | 2 393 | 6 883 | −1.8 % | sí |
| 4 ms | 5.997 | 0.000 | 19.36 | +4.6 % | 73.43 | +5.5 % | 0.9470 | −0.0033 | 0.9896 | −0.0005 | 93.3 % | 258 | 2 647 | −1.1 % | sí |
| 6 ms | 6.000 | 0.000 | 19.36 | +4.6 % | 73.44 | +5.5 % | 0.9470 | −0.0033 | 0.9896 | −0.0005 | 93.6 % | 247 | 2 520 | −1.1 % | sí |
| lap | 6.055 | 0.000 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.2 % | 9 | 61 | −1.1 % | sí |
| end | 6.062 | 0.002 | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 100.0 % | 0 | 106 | −1.1 % | sí |

**Automejora** (C, E y F). Cada fila es una medida tras ese número de queries; «repetidas» marca las que ya han dado la vuelta a su juego.

C. las queries reales (`r10:queries`), 9 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | 0.000 | +1.7 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.76 | +6.7 % | 76.33 | +9.7 % | 0.9455 | −0.0048 | 0.9888 | −0.0013 | 2.1 % | 64 154 | 69 257 | 0.296 | −0.6 % | no |
| 200 | no | 100 de 100 (100 %) | 20.29 | +9.6 % | 78.40 | +12.6 % | 0.9454 | −0.0049 | 0.9884 | −0.0017 | 4.4 % | 42 095 | 50 499 | 0.533 | −1.8 % | no |
| 500 | no | 300 de 300 (100 %) | 20.32 | +9.7 % | 75.64 | +8.7 % | 0.9452 | −0.0051 | 0.9889 | −0.0012 | 19.4 % | 15 081 | 24 922 | 1.137 | −2.6 % | no |
| 1 000 | no | 500 de 500 (100 %) | 19.32 | +4.4 % | 74.02 | +6.3 % | 0.9465 | −0.0038 | 0.9893 | −0.0008 | 41.0 % | 4 163 | 9 787 | 1.725 | −2.1 % | sí |
| 2 000 | no | 973 de 1 000 (97 %) | 19.40 | +4.8 % | 73.93 | +6.2 % | 0.9475 | −0.0028 | 0.9895 | −0.0006 | 72.0 % | 824 | 3 499 | 2.267 | −1.5 % | sí |
| 5 000 | no | 1 458 de 3 000 (49 %) | 19.36 | +4.6 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 97.6 % | 121 | 1 008 | 6.038 | −1.1 % | sí |
| 9 000 | no | 399 de 4 000 (10 %) | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.2 % | 9 | 61 | 6.052 | −1.1 % | sí |
| 18 000 | sí | 129 de 9 000 (1 %) | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.8 % | 9 | 26 | 6.074 | −1.1 % | sí |
| 27 000 | sí | 32 de 9 000 (0 %) | 19.35 | +4.5 % | 72.83 | +4.6 % | 0.9472 | −0.0031 | 0.9897 | −0.0004 | 99.8 % | 9 | 1 | 6.076 | −1.1 % | sí |

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:queries:wide`), 9 000 queries antes de repetirse: cortada por estancamiento, con la calidad fuera, en q200, con 0.534 ms de CPU de sanar por reciente.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | 0.000 | +1.7 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.76 | +6.7 % | 76.33 | +9.7 % | 0.9455 | −0.0048 | 0.9888 | −0.0013 | 0.2 % | 64 154 | 69 181 | 0.294 | −0.6 % | no |
| 200 | no | 100 de 100 (100 %) | 20.27 | +9.5 % | 78.37 | +12.6 % | 0.9454 | −0.0049 | 0.9884 | −0.0017 | 0.4 % | 42 095 | 50 376 | 0.534 | −1.8 % | no |

E. queries concentradas en diez regiones (`r10:concentrated`), 476 queries antes de repetirse: cortada por estancamiento, con la calidad fuera, en q18000, con 2.633 ms de CPU de sanar por reciente.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | 0.000 | +1.7 % | sí |
| 100 | no | 100 de 100 (100 %) | 19.87 | +7.3 % | 74.09 | +6.4 % | 0.9467 | −0.0036 | 0.9892 | −0.0009 | 3.9 % | 65 600 | 75 665 | 0.450 | −0.2 % | no |
| 200 | no | 100 de 100 (100 %) | 19.84 | +7.2 % | 75.43 | +8.4 % | 0.9469 | −0.0034 | 0.9891 | −0.0010 | 8.4 % | 53 581 | 67 765 | 0.718 | −0.8 % | no |
| 500 | sí | 288 de 300 (96 %) | 19.88 | +7.4 % | 75.64 | +8.7 % | 0.9466 | −0.0037 | 0.9888 | −0.0013 | 16.8 % | 38 382 | 56 232 | 1.194 | −1.5 % | no |
| 1 000 | sí | 429 de 500 (86 %) | 19.86 | +7.3 % | 75.69 | +8.7 % | 0.9467 | −0.0036 | 0.9888 | −0.0013 | 26.4 % | 37 459 | 55 526 | 1.733 | −1.5 % | no |
| 2 000 | sí | 690 de 1 000 (69 %) | 19.86 | +7.3 % | 75.69 | +8.7 % | 0.9467 | −0.0036 | 0.9888 | −0.0013 | 42.4 % | 37 459 | 56 291 | 2.220 | −1.5 % | no |
| 5 000 | sí | 1 021 de 3 000 (34 %) | 19.86 | +7.3 % | 75.69 | +8.7 % | 0.9467 | −0.0036 | 0.9888 | −0.0013 | 60.6 % | 37 459 | 55 394 | 2.633 | −1.5 % | no |
| 9 000 | sí | 0 de 4 000 (0 %) | 19.86 | +7.3 % | 75.69 | +8.7 % | 0.9467 | −0.0036 | 0.9888 | −0.0013 | 60.6 % | 37 459 | 55 394 | 2.633 | −1.5 % | no |
| 18 000 | sí | 0 de 9 000 (0 %) | 19.86 | +7.3 % | 75.69 | +8.7 % | 0.9467 | −0.0036 | 0.9888 | −0.0013 | 60.6 % | 37 459 | 55 394 | 2.633 | −1.5 % | no |

Dentro y fuera de las regiones, la misma corrida:

| queries | recientes dentro | sanados dentro | sobre avisos dentro | recientes fuera | sanados fuera | sobre avisos fuera | queries de medir dentro | su recall con ef 20 | con ef 160 | queries de medir fuera | su recall con ef 20 | con ef 160 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 5 059 | 0.0 % | 5 059 | 93 941 | 0.0 % | 93 941 | 57 | 0.9491 | 0.9877 | 943 | 0.9473 | 0.9900 |
| 100 | 5 059 | 34.8 % | 272 | 93 941 | 2.2 % | 65 328 | 57 | 0.9421 | 0.9842 | 943 | 0.9470 | 0.9895 |
| 200 | 5 059 | 56.4 % | 47 | 93 941 | 5.8 % | 53 534 | 57 | 0.9421 | 0.9877 | 943 | 0.9472 | 0.9892 |
| 500 | 5 059 | 91.5 % | 0 | 93 941 | 12.7 % | 38 382 | 57 | 0.9474 | 0.9912 | 943 | 0.9466 | 0.9887 |
| 1 000 | 5 059 | 96.8 % | 0 | 93 941 | 22.6 % | 37 459 | 57 | 0.9474 | 0.9912 | 943 | 0.9467 | 0.9887 |
| 2 000 | 5 059 | 100.0 % | 0 | 93 941 | 39.3 % | 37 459 | 57 | 0.9474 | 0.9912 | 943 | 0.9467 | 0.9887 |
| 5 000 | 5 059 | 100.0 % | 0 | 93 941 | 58.5 % | 37 459 | 57 | 0.9474 | 0.9912 | 943 | 0.9467 | 0.9887 |
| 9 000 | 5 059 | 100.0 % | 0 | 93 941 | 58.5 % | 37 459 | 57 | 0.9474 | 0.9912 | 943 | 0.9467 | 0.9887 |
| 18 000 | 5 059 | 100.0 % | 0 | 93 941 | 58.5 % | 37 459 | 57 | 0.9474 | 0.9912 | 943 | 0.9467 | 0.9887 |

F. el juego sintético (`r10:synthetic`), 20 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries. Sus queries son vectores del índice, no la distribución de las queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | 19.30 | +4.3 % | 73.71 | +5.9 % | 0.9474 | −0.0029 | 0.9899 | −0.0002 | 0.0 % | 99 000 | 95 767 | 0.000 | +1.7 % | sí |
| 500 | no | 500 de 500 (100 %) | 19.86 | +7.3 % | 74.70 | +7.3 % | 0.9453 | −0.0050 | 0.9893 | −0.0008 | 18.9 % | 16 285 | 24 408 | 1.217 | −2.6 % | no |
| 1 000 | no | 499 de 500 (100 %) | 19.81 | +7.0 % | 73.75 | +6.0 % | 0.9455 | −0.0048 | 0.9897 | −0.0004 | 41.1 % | 4 690 | 11 146 | 1.805 | −2.2 % | no |
| 2 000 | no | 984 de 1 000 (98 %) | 19.37 | +4.6 % | 70.06 | +0.7 % | 0.9463 | −0.0040 | 0.9901 | +0.0000 | 72.5 % | 910 | 3 757 | 2.358 | −1.5 % | sí |
| 5 000 | no | 1 823 de 3 000 (61 %) | 19.32 | +4.3 % | 72.52 | +4.2 % | 0.9466 | −0.0037 | 0.9899 | −0.0002 | 95.4 % | 86 | 800 | 2.595 | −1.2 % | sí |
| 10 000 | no | 680 de 5 000 (14 %) | 19.32 | +4.4 % | 72.53 | +4.2 % | 0.9465 | −0.0038 | 0.9899 | −0.0002 | 98.9 % | 15 | 153 | 2.624 | −1.2 % | sí |
| 20 000 | no | 157 de 10 000 (2 %) | 19.31 | +4.3 % | 70.07 | +0.7 % | 0.9467 | −0.0036 | 0.9900 | −0.0001 | 99.9 % | 0 | 2 | 2.815 | −1.2 % | sí |

**Coste y disparos.** Los bloques son los cruzados desde la medida anterior; las CPU por reciente y por sanado, las acumuladas.

A. bloques por centroide, G = 16 (`r10:centroid:16`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 700 | 16.0, 16, 16 | 392, 390, 433 | 36.55 | 0 | – | – | 1 162.995 | 4 501 y 89 | 20 253 531 y 399 097 |
| 0.5 ms | 899 | 16.0, 16, 16 | 388, 388, 430 | 27.63 | 0 | – | – | 19.606 | 8 086 y 202 | 311 236 y 7 757 |
| 1 ms | 2 026 | 16.0, 16, 16 | 376, 377, 420 | 24.29 | 0 | – | – | 7.155 | 14 732 y 448 | 104 731 y 3 185 |
| 1.5 ms | 2 335 | 16.0, 16, 16 | 344, 349, 390 | 21.00 | 0 | – | – | 4.527 | 21 095 y 708 | 63 587 y 2 134 |
| 2 ms | 3 137 | 16.0, 16, 16 | 267, 274, 343 | 15.76 | 0 | – | – | 2.861 | 27 527 y 978 | 39 359 y 1 399 |
| end | 2 279 | 16.0, 16, 16 | 110, 103, 205 | 7.14 | 0 | – | – | 2.166 | 29 936 y 1 059 | 29 936 y 1 059 |

A. bloques por centroide, G = 32 (`r10:centroid:32`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 219 | 32.0, 32, 32 | 780, 777, 841 | 118.55 | 0 | – | – | – | 5 897 y 55 | – |
| 0.5 ms | 314 | 31.8, 32, 32 | 772, 773, 837 | 77.18 | 0 | – | – | 45.182 | 10 474 y 134 | 933 353 y 11 904 |
| 1 ms | 760 | 32.0, 32, 32 | 761, 763, 823 | 65.45 | 0 | – | – | 12.718 | 18 981 y 320 | 239 135 y 4 038 |
| 1.5 ms | 888 | 32.0, 32, 32 | 717, 720, 783 | 55.48 | 0 | – | – | 7.632 | 27 017 y 526 | 136 813 y 2 665 |
| 2 ms | 1 087 | 31.9, 32, 32 | 634, 640, 720 | 45.36 | 0 | – | – | 5.358 | 34 805 y 749 | 92 999 y 2 002 |
| end | 3 481 | 31.1, 32, 32 | 283, 269, 537 | 20.28 | 0 | – | – | 2.718 | 46 362 y 1 067 | 46 362 y 1 067 |

B. búsquedas propias, ef 20 (el de 0.95) (`r10:own:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 120 | 15.6, 13, 33 | 624, 544, 1 221 | 204.94 | 120 | 2.39 | – | 16.455 | 4 122 y 48 | 269 885 y 3 171 |
| 0.5 ms | 86 | 18.3, 13, 33 | 634, 560, 1 071 | 286.40 | 86 | 2.87 | – | 11.288 | 8 536 y 84 | 191 716 y 1 880 |
| 1 ms | 231 | 18.1, 13, 37 | 512, 405, 971 | 210.39 | 231 | 2.80 | – | 7.516 | 17 134 y 160 | 128 768 y 1 204 |
| 1.5 ms | 325 | 17.4, 13, 37 | 375, 300, 715 | 149.92 | 325 | 2.60 | – | 5.246 | 25 761 y 239 | 90 045 y 835 |
| 2 ms | 623 | 15.3, 13, 29 | 235, 197, 464 | 77.31 | 623 | 2.10 | – | 3.667 | 33 989 y 333 | 62 299 y 611 |
| end | 2 744 | 12.8, 9, 29 | 58, 32, 140 | 16.53 | 2 744 | 1.54 | – | 2.501 | 41 672 y 436 | 41 672 y 436 |

B. búsquedas propias, ef 80 (`r10:own:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 26 | 38.5, 25, 81 | 1 572, 1 198, 3 156 | 1 261.88 | 26 | 6.06 | – | 17.305 | 6 334 y 26 | 329 183 y 1 374 |
| 0.5 ms | 14 | 41.0, 37, 85 | 1 562, 1 475, 3 217 | 1 250.87 | 14 | 5.69 | – | 13.135 | 9 648 y 41 | 248 164 y 1 043 |
| 1 ms | 50 | 38.3, 33, 81 | 1 331, 1 135, 2 598 | 970.20 | 50 | 6.54 | – | 9.904 | 18 920 y 84 | 186 640 y 825 |
| 1.5 ms | 38 | 46.9, 41, 81 | 1 313, 1 128, 2 161 | 1 315.29 | 38 | 5.95 | – | 9.093 | 28 652 y 116 | 172 412 y 697 |
| 2 ms | 66 | 40.3, 33, 73 | 956, 858, 1 637 | 758.66 | 66 | 5.70 | – | 7.374 | 38 268 y 157 | 139 649 y 572 |
| 3 ms | 138 | 43.5, 37, 89 | 779, 626, 1 469 | 700.16 | 138 | 6.00 | – | 6.270 | 57 136 y 226 | 119 213 y 472 |
| 4 ms | 337 | 38.2, 29, 85 | 357, 268, 762 | 289.70 | 337 | 4.64 | – | 4.938 | 76 248 y 304 | 93 957 y 375 |
| end | 1 158 | 31.2, 21, 73 | 50, 27, 122 | 27.87 | 1 158 | 2.97 | – | 4.368 | 82 517 y 341 | 82 517 y 341 |

B. búsquedas propias, ef 160 (`r10:own:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 7 | 74.1, 45, 161 | 3 073, 2 285, 6 023 | 3 644.67 | 7 | 13.17 | – | 14.288 | 5 191 y 14 | 286 765 y 768 |
| 0.5 ms | 15 | 43.9, 29, 109 | 1 872, 1 448, 4 216 | 1 657.41 | 15 | 7.34 | – | 17.273 | 10 136 y 32 | 342 715 y 1 084 |
| 1 ms | 14 | 76.1, 65, 177 | 2 735, 2 282, 5 940 | 3 861.73 | 14 | 12.19 | – | 14.545 | 21 251 y 57 | 291 964 y 780 |
| 1.5 ms | 20 | 62.2, 53, 133 | 2 239, 1 838, 4 211 | 2 340.58 | 20 | 10.45 | – | 12.019 | 30 613 y 86 | 239 905 y 672 |
| 2 ms | 22 | 66.6, 49, 129 | 1 867, 1 521, 3 394 | 2 223.46 | 22 | 10.23 | – | 10.415 | 40 336 y 112 | 206 938 y 576 |
| 3 ms | 66 | 60.6, 57, 117 | 1 364, 1 151, 2 376 | 1 523.82 | 66 | 8.72 | – | 8.138 | 60 414 y 170 | 161 107 y 455 |
| 4 ms | 78 | 64.4, 57, 141 | 992, 841, 1 823 | 1 211.41 | 78 | 8.42 | – | 6.816 | 79 621 y 221 | 135 238 y 375 |
| end | 721 | 63.8, 37, 145 | 171, 57, 471 | 258.13 | 721 | 5.70 | – | 5.934 | 117 600 y 300 | 117 600 y 300 |

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r10:own:80:cover`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 46 | 39.9, 25, 85 | 707, 602, 1 533 | 538.49 | 46 | 6.29 | – | 6.422 | 4 818 y 21 | 122 241 y 533 |
| 0.5 ms | 75 | 43.8, 37, 85 | 444, 374, 850 | 344.84 | 75 | 6.27 | – | 5.146 | 9 845 y 43 | 97 596 y 422 |
| 1 ms | 357 | 43.9, 33, 97 | 154, 92, 355 | 128.12 | 357 | 5.24 | – | 3.005 | 18 842 y 78 | 56 629 y 234 |
| 1.5 ms | 2 258 | 43.4, 33, 89 | 19, 2, 53 | 17.74 | 2 258 | 4.19 | – | 2.253 | 27 045 y 106 | 40 611 y 159 |
| 6 ms | 3 712 | 43.6, 33, 89 | 8, 1, 10 | 144.77 | 3 712 | 3.86 | – | 7.506 | 137 539 y 124 | 145 964 y 132 |
| end | 3 503 | 41.6, 29, 89 | 1, 0, 3 | 1.35 | 3 503 | 3.63 | – | 7.249 | 138 449 y 128 | 138 449 y 128 |

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:p95:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 120 | 15.6, 13, 33 | 627, 552, 1 221 | 205.09 | 120 | 2.65 | – | – | 4 137 y 49 | – |
| 0.5 ms | 88 | 18.0, 13, 29 | 629, 572, 1 064 | 282.23 | 88 | 2.59 | – | 7 141.892 | 8 543 y 84 | 120 819 016 y 1 193 463 |

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:80:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 23 | 36.1, 21, 81 | 1 515, 1 198, 3 141 | 1 075.36 | 23 | 6.04 | – | 565.276 | 4 686 y 23 | 10 544 110 y 50 698 |
| 0.5 ms | 15 | 47.7, 37, 113 | 1 734, 1 523, 3 919 | 1 660.88 | 15 | 7.48 | – | 756.025 | 9 551 y 39 | 14 326 698 y 59 024 |
| 1 ms | 47 | 39.1, 29, 85 | 1 412, 1 135, 2 743 | 1 052.53 | 47 | 6.61 | – | 286.430 | 19 120 y 82 | 5 439 220 y 23 400 |
| 1.5 ms | 40 | 45.8, 37, 81 | 1 440, 1 293, 2 559 | 1 449.99 | 40 | 6.89 | – | 73.398 | 30 453 y 120 | 1 400 937 y 5 497 |
| 2 ms | 64 | 34.5, 29, 61 | 1 000, 917, 1 733 | 632.39 | 64 | 5.05 | – | 48.965 | 38 130 y 161 | 930 005 y 3 923 |
| 3 ms | 88 | 49.3, 37, 109 | 1 186, 877, 2 753 | 1 245.22 | 88 | 6.40 | – | 19.640 | 59 713 y 228 | 375 864 y 1 437 |
| 4 ms | 119 | 42.4, 37, 85 | 885, 724, 1 776 | 729.60 | 119 | 5.72 | – | 16.603 | 76 553 y 296 | 317 435 y 1 229 |
| 6 ms | 416 | 37.0, 25, 81 | 591, 449, 1 191 | 471.92 | 416 | 4.76 | – | 12.167 | 114 708 y 455 | 232 336 y 923 |
| 8 ms | 2 141 | 28.6, 17, 65 | 149, 90, 343 | 89.27 | 2 141 | 2.90 | – | 8.283 | 151 254 y 662 | 156 599 y 685 |
| end | 832 | 26.3, 17, 61 | 16, 11, 33 | 5.45 | 832 | 1.92 | – | 8.062 | 152 107 y 670 | 152 107 y 670 |

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:160:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 8 | 68.0, 45, 161 | 2 792, 2 283, 6 023 | 3 318.08 | 8 | 9.85 | – | 831.981 | 5 249 y 14 | 16 238 207 y 44 668 |
| 0.5 ms | 12 | 48.7, 33, 109 | 2 017, 1 619, 4 239 | 1 968.50 | 12 | 6.74 | – | 312.586 | 9 811 y 30 | 6 032 862 y 18 498 |
| 1 ms | 13 | 82.5, 77, 177 | 2 963, 2 481, 5 890 | 4 494.41 | 13 | 10.96 | – | 118.623 | 21 498 y 55 | 2 318 460 y 5 930 |

C. las queries reales (`r10:queries`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 17.8, 13, 37 | 711, 589, 1 435 | 292.77 | 0 | – | 292.77 | 13.955 | 5 182 y 46 | 244 517 y 2 168 |
| q200 | 100 | 17.8, 13, 33 | 620, 503, 1 135 | 235.28 | 0 | – | 264.02 | 12.187 | 9 237 y 86 | 211 047 y 1 966 |
| q500 | 300 | 18.7, 13, 37 | 477, 382, 929 | 199.33 | 0 | – | 225.21 | 5.849 | 19 963 y 178 | 102 662 y 918 |
| q1000 | 500 | 18.1, 13, 33 | 304, 258, 595 | 116.44 | 0 | – | 170.82 | 4.204 | 30 162 y 277 | 73 491 y 674 |
| q2000 | 973 | 18.9, 13, 37 | 145, 113, 299 | 55.06 | 0 | – | 113.74 | 3.147 | 39 590 y 368 | 54 960 y 511 |
| q5000 | 1 458 | 20.9, 13, 37 | 47, 21, 99 | 256.06 | 0 | – | 174.22 | 6.183 | 115 322 y 413 | 118 104 y 422 |
| q9000 | 399 | 15.8, 13, 33 | 16, 10, 33 | 3.55 | 0 | – | 156.44 | 6.101 | 115 545 y 417 | 116 473 y 420 |
| q18000 | 129 | 36.5, 9, 37 | 17, 11, 40 | 17.20 | 0 | – | 151.90 | 6.087 | 115 999 y 418 | 116 245 y 419 |
| q27000 | 32 | 104.3, 5, 37 | 13, 6, 37 | 3.86 | 0 | – | 150.71 | 6.088 | 116 020 y 418 | 116 251 y 419 |

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:queries:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 17.8, 13, 37 | 714, 605, 1 435 | 291.10 | 0 | – | 291.10 | 133.533 | 5 217 y 46 | 2 369 018 y 20 964 |
| q200 | 100 | 17.8, 13, 33 | 633, 535, 1 164 | 237.15 | 0 | – | 264.13 | 151.362 | 9 402 y 87 | 2 666 927 y 24 709 |

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r10:both:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 71 | 19.4, 13, 37 | 796, 631, 1 435 | 350.62 | 0 | – | 350.62 | 14.144 | 4 379 y 37 | 246 333 y 2 056 |
| 0.5 ms | 113 | 16.4, 13, 33 | 574, 448, 1 088 | 219.65 | 0 | – | 270.19 | 12.896 | 8 553 y 78 | 219 660 y 2 015 |
| 1 ms | 219 | 19.2, 17, 37 | 526, 444, 973 | 225.24 | 0 | – | 245.76 | 6.816 | 17 028 y 153 | 116 014 y 1 042 |
| 1.5 ms | 356 | 17.4, 13, 33 | 355, 289, 674 | 139.31 | 0 | – | 195.83 | 4.970 | 25 666 y 235 | 84 964 y 777 |
| 2 ms | 503 | 19.7, 17, 37 | 235, 183, 495 | 98.19 | 0 | – | 156.91 | 3.865 | 34 452 y 311 | 66 578 y 602 |
| 6 ms | 1 405 | 20.8, 13, 37 | 100, 67, 214 | 293.60 | 0 | – | 228.92 | 6.606 | 114 613 y 402 | 122 779 y 431 |
| lap | 1 163 | 17.8, 13, 33 | 19, 12, 39 | 4.82 | 0 | – | 160.87 | 6.274 | 115 545 y 417 | 116 473 y 420 |
| end | 149 | 4.8, 5, 9 | 19, 14, 45 | 1.88 | 149 | 0.80 | 160.95 | 6.228 | 115 575 y 419 | 115 575 y 419 |

D. las queries reales y después búsquedas propias, ef 80 (`r10:both:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 73 | 19.2, 13, 37 | 786, 630, 1 435 | 340.02 | 0 | – | 340.02 | 14.103 | 4 404 y 37 | 247 734 y 2 088 |
| 0.5 ms | 115 | 16.5, 13, 33 | 574, 449, 1 088 | 215.02 | 0 | – | 263.56 | 12.672 | 8 673 y 80 | 219 590 y 2 020 |
| 1 ms | 226 | 19.5, 13, 37 | 528, 443, 978 | 224.70 | 0 | – | 242.35 | 6.527 | 17 628 y 157 | 113 536 y 1 011 |
| 1.5 ms | 361 | 17.3, 13, 33 | 350, 298, 659 | 133.51 | 0 | – | 191.65 | 4.835 | 26 020 y 239 | 83 858 y 769 |
| 2 ms | 538 | 19.3, 17, 37 | 225, 176, 466 | 92.00 | 0 | – | 150.82 | 3.735 | 34 881 y 317 | 65 140 y 592 |
| 6 ms | 1 354 | 21.0, 13, 37 | 98, 65, 209 | 296.68 | 0 | – | 224.87 | 6.490 | 114 613 y 402 | 122 779 y 431 |
| lap | 1 163 | 17.8, 13, 33 | 19, 12, 39 | 4.74 | 0 | – | 158.03 | 6.163 | 115 545 y 417 | 116 473 y 420 |
| end | 133 | 10.7, 5, 25 | 21, 14, 48 | 3.72 | 133 | 1.56 | 158.16 | 6.121 | 115 600 y 419 | 115 600 y 419 |

D. las queries reales y después búsquedas propias, ef 160 (`r10:both:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 73 | 19.2, 13, 37 | 786, 630, 1 435 | 340.60 | 0 | – | 340.60 | 14.127 | 4 404 y 37 | 247 734 y 2 088 |
| 0.5 ms | 115 | 16.5, 13, 33 | 574, 449, 1 088 | 214.24 | 0 | – | 263.31 | 12.660 | 8 673 y 80 | 219 590 y 2 020 |
| 1 ms | 226 | 19.5, 13, 37 | 528, 443, 978 | 221.52 | 0 | – | 240.49 | 6.477 | 17 628 y 157 | 113 536 y 1 011 |
| 1.5 ms | 374 | 17.2, 13, 33 | 347, 298, 656 | 130.90 | 0 | – | 188.48 | 4.770 | 26 213 y 241 | 83 337 y 766 |
| 2 ms | 553 | 19.2, 17, 37 | 219, 173, 445 | 89.50 | 0 | – | 147.67 | 3.689 | 35 053 y 319 | 64 656 y 589 |
| 4 ms | 1 326 | 21.1, 13, 37 | 97, 64, 208 | 298.41 | 0 | – | 222.61 | 6.424 | 114 613 y 402 | 122 779 y 431 |
| 6 ms | 34 | 16.2, 13, 29 | 27, 21, 70 | 8.58 | 0 | – | 219.92 | 6.411 | 114 658 y 403 | 122 515 y 431 |
| lap | 1 129 | 17.8, 13, 37 | 19, 12, 39 | 4.79 | 0 | – | 156.50 | 6.103 | 115 545 y 417 | 116 473 y 420 |
| end | 106 | 21.9, 9, 65 | 26, 19, 51 | 5.10 | 106 | 1.74 | 156.65 | 6.062 | 115 630 y 419 | 115 630 y 419 |

E. queries concentradas en diez regiones (`r10:concentrated`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 25.2, 21, 45 | 778, 597, 1 504 | 445.88 | 0 | – | 445.88 | 11.518 | 8 237 y 50 | 210 656 y 1 286 |
| q200 | 100 | 24.0, 21, 49 | 501, 376, 1 302 | 265.38 | 0 | – | 355.63 | 8.547 | 13 062 y 83 | 155 390 y 984 |
| q500 | 288 | 22.7, 17, 45 | 327, 211, 754 | 163.64 | 0 | – | 242.32 | 7.126 | 21 668 y 144 | 129 262 y 856 |
| q1000 | 429 | 25.6, 21, 49 | 210, 118, 480 | 124.31 | 0 | – | 187.12 | 6.565 | 31 715 y 202 | 120 132 y 764 |
| q2000 | 690 | 26.7, 21, 53 | 126, 70, 322 | 69.82 | 0 | – | 136.75 | 5.239 | 40 755 y 258 | 96 183 y 609 |
| q5000 | 1 021 | 29.9, 25, 57 | 72, 41, 152 | 40.06 | 0 | – | 99.19 | 4.343 | 48 572 y 305 | 80 112 y 503 |
| q9000 | 0 | – | – | – | 0 | – | 99.19 | 4.343 | 48 572 y 305 | 80 112 y 503 |
| q18000 | 0 | – | – | – | 0 | – | 99.19 | 4.343 | 48 572 y 305 | 80 112 y 503 |

F. el juego sintético (`r10:synthetic`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q500 | 500 | 18.9, 13, 37 | 549, 460, 1 050 | 241.03 | 0 | – | 241.03 | 6.451 | 21 775 y 177 | 115 402 y 940 |
| q1000 | 499 | 18.3, 13, 37 | 296, 237, 605 | 116.68 | 0 | – | 178.91 | 4.392 | 32 064 y 273 | 78 006 y 664 |
| q2000 | 984 | 17.8, 13, 37 | 153, 111, 340 | 55.59 | 0 | – | 117.72 | 3.250 | 41 593 y 370 | 57 333 y 510 |
| q5000 | 1 823 | 17.3, 13, 37 | 43, 28, 99 | 12.89 | 0 | – | 67.51 | 2.719 | 45 642 y 421 | 47 824 y 441 |
| q10000 | 680 | 16.4, 13, 33 | 18, 13, 35 | 4.17 | 0 | – | 57.91 | 2.652 | 46 114 y 429 | 46 605 y 433 |
| q20000 | 157 | 31.6, 13, 37 | 16, 11, 21 | 120.78 | 0 | – | 60.03 | 2.819 | 50 072 y 430 | 50 132 y 431 |

**Cómo quedan sanados** (corridas por búsqueda). Sanado por cobertura: de sus 16 postings más cercanos por centroide, a lo sumo 4 no han estado en un bloque en el que cruzó (con la regla ancha, de sus 64, a lo sumo 16); agotado: 8 bloques sin quedar cubierto (16 con la ancha); sin cubrir: quedaba reciente cuando todos los recientes habían sido query de una búsqueda propia. Las aristas son las que tienen en esa medida.

B. búsquedas propias, ef 20 (el de 0.95) (`r10:own:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 512 | 1 512 | 0 | 0 | 0 | 0 | −0.9 % | 10.02 | 10.02 | – | – | – | 29 | 1.52 | 46 233 | 0 | 385.3, 818 | 0.0, 0 |
| 0.5 ms | 4 408 | 4 388 | 20 | 0 | 0 | 0 | −2.0 % | 9.75 | 9.75 | 9.50 | – | – | 84 | 2.01 | 84 789 | 0 | 448.3, 760 | 0.0, 0 |
| 1 ms | 13 173 | 13 013 | 160 | 0 | 0 | 0 | −2.7 % | 9.91 | 9.89 | 11.41 | – | – | 307 | 2.80 | 179 351 | 0 | 409.4, 813 | 0.0, 0 |
| 1.5 ms | 28 323 | 26 516 | 1 807 | 0 | 0 | 0 | −2.4 % | 9.76 | 9.72 | 10.49 | – | – | 653 | 3.68 | 288 208 | 0 | 334.9, 652 | 0.0, 0 |
| 2 ms | 54 013 | 43 961 | 10 052 | 0 | 0 | 0 | −1.7 % | 9.34 | 9.33 | 9.42 | – | – | 1 494 | 4.70 | 422 658 | 0 | 215.8, 436 | 0.0, 0 |
| end | 99 000 | 63 138 | 35 813 | 49 | 0 | 0 | −1.1 % | 8.66 | 8.93 | 8.17 | 7.06 | – | 4 795 | 5.80 | 574 277 | 0 | 55.3, 135 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 63 138 por cobertura y 35 862 agotados o sin cubrir; el índice tiene −1.1 % aristas frente a hoy y 4 795 sanados sin ninguna arista.

Buscar los postings más cercanos de los recientes, fuerza bruta sobre los centroides y fuera de toda CPU: 18.9 s en la corrida (se guardan para la invocación: solo la primera corrida de un punto de partida los busca).

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0839 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80 (`r10:own:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 905 | 1 905 | 0 | 0 | 0 | 0 | +0.4 % | 9.19 | 9.19 | – | – | – | 76 | 1.34 | 24 470 | 0 | 941.2, 1 899 | 0.0, 0 |
| 0.5 ms | 3 849 | 3 849 | 0 | 0 | 0 | 0 | −0.3 % | 9.37 | 9.37 | – | – | – | 125 | 1.33 | 38 079 | 0 | 972.1, 2 216 | 0.0, 0 |
| 1 ms | 10 036 | 10 036 | 0 | 0 | 0 | 0 | −1.6 % | 9.52 | 9.52 | – | – | – | 285 | 1.59 | 83 531 | 0 | 909.0, 1 805 | 0.0, 0 |
| 1.5 ms | 16 452 | 16 444 | 8 | 0 | 0 | 0 | −1.9 % | 9.48 | 9.48 | 8.75 | – | – | 422 | 1.96 | 122 251 | 0 | 1 018.9, 1 811 | 0.0, 0 |
| 2 ms | 27 129 | 27 065 | 64 | 0 | 0 | 0 | −2.0 % | 9.56 | 9.56 | 10.02 | – | – | 700 | 2.26 | 173 954 | 0 | 783.4, 1 468 | 0.0, 0 |
| 3 ms | 47 448 | 46 375 | 1 073 | 0 | 0 | 0 | −1.7 % | 9.50 | 9.49 | 10.00 | – | – | 1 340 | 2.89 | 266 931 | 0 | 673.7, 1 331 | 0.0, 0 |
| 4 ms | 80 341 | 73 045 | 7 296 | 0 | 0 | 0 | −1.0 % | 9.20 | 9.11 | 10.04 | – | – | 2 836 | 3.82 | 375 443 | 0 | 322.0, 670 | 0.0, 0 |
| end | 99 000 | 84 356 | 14 615 | 29 | 0 | 0 | −0.9 % | 8.89 | 8.90 | 8.89 | 4.03 | – | 4 626 | 4.32 | 427 309 | 0 | 44.8, 108 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 84 356 por cobertura y 14 644 agotados o sin cubrir; el índice tiene −0.9 % aristas frente a hoy y 4 626 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0855 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 160 (`r10:own:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 792 | 1 792 | 0 | 0 | 0 | 0 | +1.0 % | 8.85 | 8.85 | – | – | – | 77 | 1.03 | 13 249 | 0 | 1 892.7, 4 105 | 0.0, 0 |
| 0.5 ms | 2 928 | 2 928 | 0 | 0 | 0 | 0 | +0.0 % | 8.52 | 8.52 | – | – | – | 154 | 1.12 | 29 318 | 0 | 1 071.3, 2 679 | 0.0, 0 |
| 1 ms | 7 206 | 7 206 | 0 | 0 | 0 | 0 | −0.7 % | 9.27 | 9.27 | – | – | – | 267 | 1.33 | 54 421 | 0 | 1 793.1, 3 993 | 0.0, 0 |
| 1.5 ms | 12 633 | 12 633 | 0 | 0 | 0 | 0 | −1.6 % | 9.03 | 9.03 | – | – | – | 491 | 1.50 | 83 872 | 0 | 1 472.5, 3 252 | 0.0, 0 |
| 2 ms | 19 297 | 19 297 | 0 | 0 | 0 | 0 | −1.7 % | 9.57 | 9.57 | – | – | – | 644 | 1.72 | 115 785 | 0 | 1 450.6, 2 998 | 0.0, 0 |
| 3 ms | 37 124 | 37 053 | 71 | 0 | 0 | 0 | −1.8 % | 9.36 | 9.36 | 8.94 | – | – | 1 136 | 2.20 | 188 762 | 0 | 1 105.7, 2 123 | 0.0, 0 |
| 4 ms | 58 286 | 57 488 | 798 | 0 | 0 | 0 | −1.3 % | 9.35 | 9.33 | 10.70 | – | – | 1 754 | 2.67 | 256 502 | 0 | 868.5, 1 627 | 0.0, 0 |
| end | 99 000 | 91 414 | 7 583 | 3 | 0 | 0 | −0.7 % | 9.00 | 8.92 | 9.92 | 10.67 | – | 4 571 | 3.68 | 364 376 | 0 | 149.6, 398 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 91 414 por cobertura y 7 586 agotados o sin cubrir; el índice tiene −0.7 % aristas frente a hoy y 4 571 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0835 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre (`r10:own:80:cover`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 3 902 | 3 902 | 0 | 0 | 0 | 0 | +2.6 % | 9.58 | 9.58 | – | – | – | 111 | 1.00 | 3 902 | 40 372 | 84.8, 270 | 877.7, 1 874 |
| 0.5 ms | 9 987 | 9 987 | 0 | 0 | 0 | 0 | +3.3 % | 9.47 | 9.47 | – | – | – | 268 | 1.00 | 9 987 | 111 298 | 81.1, 208 | 945.7, 1 714 |
| 1 ms | 32 941 | 32 941 | 0 | 0 | 0 | 0 | +3.1 % | 9.59 | 9.59 | – | – | – | 1 036 | 1.00 | 32 941 | 393 170 | 64.3, 202 | 789.6, 1 649 |
| 1.5 ms | 65 930 | 65 930 | 0 | 0 | 0 | 0 | +1.2 % | 9.12 | 9.12 | – | – | – | 2 570 | 1.00 | 65 930 | 1 576 472 | 14.6, 42 | 524.0, 1 052 |
| 6 ms | 93 286 | 93 286 | 0 | 0 | 0 | 0 | −0.4 % | 8.99 | 8.99 | – | – | – | 4 336 | 1.00 | 93 286 | 2 762 438 | 7.4, 9 | 319.5, 638 |
| end | 99 000 | 97 082 | 0 | 1 918 | 1 918 | 0 | −0.7 % | 9.13 | 9.00 | – | 15.37 | – | 4 547 | 0.98 | 97 082 | 2 962 949 | 1.1, 3 | 57.2, 115 |

En la última medida (end), de 99 000 sanados: 97 082 por cobertura y 1 918 agotados o sin cubrir; el índice tiene −0.7 % aristas frente a hoy y 4 547 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0818 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:p95:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 0 | 0 | 0 | 0 | 0 | 0 | −0.9 % | 0.00 | – | – | – | – | 0 | 0.00 | 46 506 | 0 | 387.6, 818 | 0.0, 0 |
| 0.5 ms | 7 | 7 | 0 | 0 | 0 | 0 | −2.0 % | 12.71 | 12.71 | – | – | – | 0 | 3.29 | 85 883 | 0 | 447.5, 766 | 0.0, 0 |

En la última medida (0.5 ms), de 7 sanados: 7 por cobertura y 0 agotados o sin cubrir; el índice tiene −2.0 % aristas frente a hoy y 0 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.2016 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:80:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 44 | 44 | 0 | 0 | 0 | 0 | +0.4 % | 11.18 | 11.18 | – | – | – | 0 | 2.07 | 20 743 | 0 | 901.9, 1 908 | 0.0, 0 |
| 0.5 ms | 66 | 66 | 0 | 0 | 0 | 0 | −0.0 % | 11.50 | 11.50 | – | – | – | 0 | 2.06 | 38 070 | 0 | 1 155.1, 2 656 | 0.0, 0 |
| 1 ms | 348 | 348 | 0 | 0 | 0 | 0 | −1.3 % | 11.88 | 11.88 | – | – | – | 0 | 2.90 | 84 244 | 0 | 982.4, 2 222 | 0.0, 0 |
| 1.5 ms | 2 152 | 2 152 | 0 | 0 | 0 | 0 | −1.9 % | 11.11 | 11.11 | – | – | – | 14 | 3.18 | 129 399 | 0 | 1 128.9, 2 020 | 0.0, 0 |
| 2 ms | 4 059 | 4 059 | 0 | 0 | 0 | 0 | −2.0 % | 10.97 | 10.97 | – | – | – | 41 | 3.60 | 182 982 | 0 | 837.2, 1 554 | 0.0, 0 |
| 3 ms | 15 728 | 15 728 | 0 | 0 | 0 | 0 | −1.7 % | 11.11 | 11.11 | – | – | – | 157 | 4.23 | 278 051 | 0 | 1 080.3, 2 483 | 0.0, 0 |
| 4 ms | 23 875 | 23 874 | 1 | 0 | 0 | 0 | −1.4 % | 10.91 | 10.91 | 13.00 | – | – | 255 | 4.70 | 373 917 | 0 | 805.6, 1 632 | 0.0, 0 |
| 6 ms | 48 878 | 47 939 | 939 | 0 | 0 | 0 | −0.7 % | 10.30 | 10.28 | 11.13 | – | – | 724 | 6.25 | 612 575 | 0 | 573.7, 1 161 | 0.0, 0 |
| 8 ms | 95 621 | 78 080 | 17 541 | 0 | 0 | 0 | −0.4 % | 9.42 | 9.53 | 8.91 | – | – | 3 404 | 9.26 | 924 550 | 0 | 145.7, 337 | 0.0, 0 |
| end | 99 000 | 78 852 | 19 956 | 192 | 0 | 0 | −0.3 % | 9.30 | 9.52 | 8.48 | 5.54 | – | 3 977 | 9.46 | 936 851 | 0 | 14.8, 31 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 78 852 por cobertura y 20 148 agotados o sin cubrir; el índice tiene −0.3 % aristas frente a hoy y 3 977 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.2014 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:own:160:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 32 | 32 | 0 | 0 | 0 | 0 | +0.9 % | 9.19 | 9.19 | – | – | – | 0 | 1.59 | 13 853 | 0 | 1 731.6, 4 105 | 0.0, 0 |
| 0.5 ms | 161 | 161 | 0 | 0 | 0 | 0 | +0.1 % | 10.24 | 10.24 | – | – | – | 7 | 2.06 | 28 111 | 0 | 1 188.2, 2 708 | 0.0, 0 |
| 1 ms | 918 | 918 | 0 | 0 | 0 | 0 | −0.4 % | 10.90 | 10.90 | – | – | – | 19 | 2.32 | 54 747 | 0 | 2 048.9, 4 241 | 0.0, 0 |

En la última medida (1 ms), de 918 sanados: 918 por cobertura y 0 agotados o sin cubrir; el índice tiene −0.4 % aristas frente a hoy y 19 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.2048 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

C. las queries reales (`r10:queries`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 2 098 | 2 098 | 0 | 0 | 0 | 0 | −0.6 % | 10.08 | 10.08 | – | – | – | 82 | 1.65 | 44 410 | 0 | 444.1, 897 | 0.0, 0 |
| 200 | 4 333 | 4 333 | 0 | 0 | 0 | 0 | −1.8 % | 9.81 | 9.81 | – | – | – | 152 | 1.95 | 87 539 | 0 | 431.3, 778 | 0.0, 0 |
| 500 | 19 251 | 18 915 | 336 | 0 | 0 | 0 | −2.6 % | 10.10 | 10.08 | 11.44 | – | – | 437 | 2.98 | 204 583 | 0 | 390.1, 828 | 0.0, 0 |
| 1 000 | 40 632 | 36 488 | 4 144 | 0 | 0 | 0 | −2.1 % | 9.79 | 9.73 | 10.29 | – | – | 893 | 4.01 | 340 696 | 0 | 272.2, 518 | 0.0, 0 |
| 2 000 | 71 314 | 54 313 | 17 001 | 0 | 0 | 0 | −1.5 % | 9.31 | 9.29 | 9.35 | – | – | 1 958 | 5.06 | 474 761 | 0 | 137.8, 282 | 0.0, 0 |
| 5 000 | 96 668 | 70 385 | 26 283 | 0 | 0 | 0 | −1.1 % | 8.80 | 8.82 | 8.73 | – | – | 4 131 | 5.47 | 538 924 | 0 | 44.0, 94 | 0.0, 0 |
| 9 000 | 98 211 | 70 902 | 27 309 | 0 | 0 | 0 | −1.1 % | 8.73 | 8.79 | 8.59 | – | – | 4 480 | 5.51 | 544 209 | 0 | 13.2, 29 | 0.0, 0 |
| 18 000 | 98 790 | 70 906 | 27 884 | 0 | 0 | 0 | −1.1 % | 8.70 | 8.79 | 8.47 | – | – | 4 691 | 5.52 | 546 153 | 0 | 15.1, 38 | 0.0, 0 |
| 27 000 | 98 803 | 70 906 | 27 897 | 0 | 0 | 0 | −1.1 % | 8.70 | 8.79 | 8.46 | – | – | 4 697 | 5.52 | 546 547 | 0 | 12.3, 37 | 0.0, 0 |

En la última medida (q27000), de 98 803 sanados: 70 906 por cobertura y 27 897 agotados o sin cubrir; el índice tiene −1.1 % aristas frente a hoy y 4 697 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0843 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`r10:queries:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 218 | 218 | 0 | 0 | 0 | 0 | −0.6 % | 12.38 | 12.38 | – | – | – | 2 | 1.87 | 44 742 | 0 | 447.4, 897 | 0.0, 0 |
| 200 | 349 | 349 | 0 | 0 | 0 | 0 | −1.8 % | 12.10 | 12.10 | – | – | – | 3 | 2.36 | 89 215 | 0 | 444.7, 815 | 0.0, 0 |

En la última medida (q200), de 349 sanados: 349 por cobertura y 0 agotados o sin cubrir; el índice tiene −1.8 % aristas frente a hoy y 3 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.2028 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 20 (el de 0.95) (`r10:both:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 760 | 1 760 | 0 | 0 | 0 | 0 | −0.2 % | 10.05 | 10.05 | – | – | – | 74 | 1.62 | 34 577 | 0 | 487.0, 897 | 0.0, 0 |
| 0.5 ms | 3 855 | 3 855 | 0 | 0 | 0 | 0 | −1.7 % | 9.87 | 9.87 | – | – | – | 140 | 1.91 | 79 491 | 0 | 397.5, 772 | 0.0, 0 |
| 1 ms | 14 531 | 14 445 | 86 | 0 | 0 | 0 | −2.5 % | 10.03 | 10.02 | 12.27 | – | – | 351 | 2.68 | 171 178 | 0 | 418.7, 819 | 0.0, 0 |
| 1.5 ms | 29 906 | 28 199 | 1 707 | 0 | 0 | 0 | −2.4 % | 9.96 | 9.91 | 10.77 | – | – | 612 | 3.51 | 280 925 | 0 | 308.3, 606 | 0.0, 0 |
| 2 ms | 51 229 | 43 158 | 8 071 | 0 | 0 | 0 | −1.8 % | 9.60 | 9.57 | 9.75 | – | – | 1 205 | 4.46 | 391 993 | 0 | 220.8, 458 | 0.0, 0 |
| 6 ms | 92 415 | 68 368 | 24 047 | 0 | 0 | 0 | −1.1 % | 8.92 | 8.91 | 8.93 | – | – | 3 495 | 5.40 | 525 692 | 0 | 95.2, 202 | 0.0, 0 |
| lap | 98 211 | 70 902 | 27 309 | 0 | 0 | 0 | −1.1 % | 8.73 | 8.79 | 8.59 | – | – | 4 480 | 5.51 | 544 209 | 0 | 15.9, 36 | 0.0, 0 |
| end | 99 000 | 70 951 | 28 038 | 11 | 0 | 0 | −1.1 % | 8.68 | 8.78 | 8.43 | 3.27 | – | 4 780 | 5.52 | 546 964 | 0 | 18.5, 38 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 70 951 por cobertura y 28 049 agotados o sin cubrir; el índice tiene −1.1 % aristas frente a hoy y 4 780 sanados sin ninguna arista.

Buscar los postings más cercanos de los recientes, fuerza bruta sobre los centroides y fuera de toda CPU: 18.5 s en la corrida (se guardan para la invocación: solo la primera corrida de un punto de partida los busca).

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0847 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 80 (`r10:both:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 760 | 1 760 | 0 | 0 | 0 | 0 | −0.3 % | 10.05 | 10.05 | – | – | – | 74 | 1.62 | 35 103 | 0 | 480.9, 897 | 0.0, 0 |
| 0.5 ms | 3 910 | 3 910 | 0 | 0 | 0 | 0 | −1.7 % | 9.86 | 9.86 | – | – | – | 143 | 1.92 | 81 323 | 0 | 401.9, 772 | 0.0, 0 |
| 1 ms | 15 371 | 15 285 | 86 | 0 | 0 | 0 | −2.5 % | 10.05 | 10.04 | 12.27 | – | – | 370 | 2.74 | 176 371 | 0 | 420.6, 828 | 0.0, 0 |
| 1.5 ms | 30 719 | 28 895 | 1 824 | 0 | 0 | 0 | −2.4 % | 9.93 | 9.89 | 10.65 | – | – | 638 | 3.55 | 285 849 | 0 | 303.3, 590 | 0.0, 0 |
| 2 ms | 53 012 | 44 345 | 8 667 | 0 | 0 | 0 | −1.8 % | 9.58 | 9.56 | 9.70 | – | – | 1 246 | 4.52 | 399 680 | 0 | 211.6, 444 | 0.0, 0 |
| 6 ms | 92 415 | 68 368 | 24 047 | 0 | 0 | 0 | −1.1 % | 8.92 | 8.91 | 8.93 | – | – | 3 495 | 5.40 | 525 692 | 0 | 93.1, 197 | 0.0, 0 |
| lap | 98 211 | 70 902 | 27 309 | 0 | 0 | 0 | −1.1 % | 8.73 | 8.79 | 8.59 | – | – | 4 480 | 5.51 | 544 209 | 0 | 15.9, 36 | 0.0, 0 |
| end | 99 000 | 71 010 | 27 980 | 10 | 0 | 0 | −1.1 % | 8.68 | 8.78 | 8.44 | 2.40 | – | 4 776 | 5.52 | 546 846 | 0 | 19.8, 48 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 71 010 por cobertura y 27 990 agotados o sin cubrir; el índice tiene −1.1 % aristas frente a hoy y 4 776 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0833 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

D. las queries reales y después búsquedas propias, ef 160 (`r10:both:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 1 760 | 1 760 | 0 | 0 | 0 | 0 | −0.3 % | 10.05 | 10.05 | – | – | – | 74 | 1.62 | 35 103 | 0 | 480.9, 897 | 0.0, 0 |
| 0.5 ms | 3 910 | 3 910 | 0 | 0 | 0 | 0 | −1.7 % | 9.86 | 9.86 | – | – | – | 143 | 1.92 | 81 323 | 0 | 401.9, 772 | 0.0, 0 |
| 1 ms | 15 371 | 15 285 | 86 | 0 | 0 | 0 | −2.5 % | 10.05 | 10.04 | 12.27 | – | – | 370 | 2.74 | 176 371 | 0 | 420.6, 828 | 0.0, 0 |
| 1.5 ms | 31 140 | 29 262 | 1 878 | 0 | 0 | 0 | −2.4 % | 9.93 | 9.89 | 10.62 | – | – | 640 | 3.57 | 289 261 | 0 | 301.8, 577 | 0.0, 0 |
| 2 ms | 53 673 | 44 782 | 8 891 | 0 | 0 | 0 | −1.8 % | 9.58 | 9.55 | 9.71 | – | – | 1 262 | 4.54 | 403 345 | 0 | 206.3, 412 | 0.0, 0 |
| 4 ms | 92 415 | 68 368 | 24 047 | 0 | 0 | 0 | −1.1 % | 8.92 | 8.91 | 8.93 | – | – | 3 495 | 5.40 | 525 692 | 0 | 92.3, 195 | 0.0, 0 |
| 6 ms | 92 651 | 68 509 | 24 142 | 0 | 0 | 0 | −1.1 % | 8.91 | 8.91 | 8.93 | – | – | 3 529 | 5.41 | 526 465 | 0 | 22.7, 62 | 0.0, 0 |
| lap | 98 211 | 70 902 | 27 309 | 0 | 0 | 0 | −1.1 % | 8.73 | 8.79 | 8.59 | – | – | 4 480 | 5.51 | 544 209 | 0 | 15.7, 36 | 0.0, 0 |
| end | 99 000 | 71 089 | 27 907 | 4 | 0 | 0 | −1.1 % | 8.68 | 8.78 | 8.45 | 8.00 | – | 4 782 | 5.52 | 546 699 | 0 | 23.5, 51 | 0.0, 0 |

En la última medida (end), de 99 000 sanados: 71 089 por cobertura y 27 911 agotados o sin cubrir; el índice tiene −1.1 % aristas frente a hoy y 4 782 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0838 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

E. queries concentradas en diez regiones (`r10:concentrated`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 3 871 | 3 830 | 41 | 0 | 0 | 0 | −0.2 % | 10.72 | 10.75 | 7.17 | – | – | 47 | 2.75 | 57 563 | 0 | 575.6, 971 | 0.0, 0 |
| 200 | 8 322 | 7 834 | 488 | 0 | 0 | 0 | −0.8 % | 10.46 | 10.45 | 10.70 | – | – | 116 | 3.42 | 99 659 | 0 | 421.0, 1 113 | 0.0, 0 |
| 500 | 16 595 | 13 327 | 3 268 | 0 | 0 | 0 | −1.5 % | 10.25 | 10.34 | 9.87 | – | – | 281 | 4.58 | 182 060 | 0 | 286.1, 703 | 0.0, 0 |
| 1 000 | 26 136 | 14 052 | 12 084 | 0 | 0 | 0 | −1.5 % | 9.65 | 10.27 | 8.92 | – | – | 747 | 5.74 | 270 768 | 0 | 206.8, 479 | 0.0, 0 |
| 2 000 | 41 949 | 14 052 | 27 897 | 0 | 0 | 0 | −1.5 % | 8.39 | 10.27 | 7.44 | – | – | 2 808 | 6.59 | 356 373 | 0 | 124.1, 315 | 0.0, 0 |
| 5 000 | 60 024 | 14 052 | 45 972 | 0 | 0 | 0 | −1.5 % | 7.02 | 10.27 | 6.02 | – | – | 8 752 | 7.02 | 422 641 | 0 | 64.9, 149 | 0.0, 0 |
| 9 000 | 60 024 | 14 052 | 45 972 | 0 | 0 | 0 | −1.5 % | 7.02 | 10.27 | 6.02 | – | – | 8 752 | 7.02 | 422 641 | 0 | – | – |
| 18 000 | 60 024 | 14 052 | 45 972 | 0 | 0 | 0 | −1.5 % | 7.02 | 10.27 | 6.02 | – | – | 8 752 | 7.02 | 422 641 | 0 | – | – |

En la última medida (q18000), de 60 024 sanados: 14 052 por cobertura y 45 972 agotados o sin cubrir; el índice tiene −1.5 % aristas frente a hoy y 8 752 sanados sin ninguna arista. **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (8 bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0824 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

F. el juego sintético (`r10:synthetic`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | +1.7 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 500 | 18 680 | 18 161 | 519 | 0 | 0 | 0 | −2.6 % | 9.96 | 9.92 | 11.56 | – | – | 341 | 3.05 | 202 358 | 0 | 404.7, 782 | 0.0, 0 |
| 1 000 | 40 694 | 36 381 | 4 313 | 0 | 0 | 0 | −2.2 % | 9.85 | 9.78 | 10.39 | – | – | 845 | 4.12 | 336 214 | 0 | 268.2, 552 | 0.0, 0 |
| 2 000 | 71 821 | 54 714 | 17 107 | 0 | 0 | 0 | −1.5 % | 9.31 | 9.29 | 9.37 | – | – | 1 998 | 5.12 | 478 045 | 0 | 144.1, 312 | 0.0, 0 |
| 5 000 | 94 483 | 63 806 | 30 677 | 0 | 0 | 0 | −1.2 % | 8.81 | 8.95 | 8.52 | – | – | 3 801 | 5.63 | 551 898 | 0 | 40.5, 92 | 0.0, 0 |
| 10 000 | 97 958 | 64 799 | 33 159 | 0 | 0 | 0 | −1.2 % | 8.67 | 8.88 | 8.25 | – | – | 4 590 | 5.69 | 562 604 | 0 | 15.7, 33 | 0.0, 0 |
| 20 000 | 98 882 | 65 370 | 33 512 | 0 | 0 | 0 | −1.2 % | 8.62 | 8.83 | 8.20 | – | – | 4 890 | 5.70 | 564 654 | 0 | 13.1, 21 | 0.0, 0 |

En la última medida (q20000), de 98 882 sanados: 65 370 por cobertura y 33 512 agotados o sin cubrir; el índice tiene −1.2 % aristas frente a hoy y 4 890 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 99 000 búsquedas, 0.0833 ms de CPU cada una, y encuentra el 95.7 % de los de la fuerza bruta, que es la que decide.

**La regla estrecha y la ancha, lado a lado.** Cada fila es la misma medida de las dos corridas (la misma marca de CPU, o el mismo número de queries); a la izquierda la estrecha (16 postings, 4 sin cruzar, 8 bloques), a la derecha la ancha (64, 16, 16).

`r10:own:p95` y `r10:own:p95:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 |
| 0.25 ms | 0.251 | +6.7 % | +11.0 % | −0.9 % | 1 512 | 0 | 0 | 0.252 | +6.7 % | +11.0 % | −0.9 % | 0 | 0 | 0 |
| 0.5 ms | 0.503 | +6.9 % | +15.8 % | −2.0 % | 4 388 | 20 | 0 | 0.505 | +6.9 % | +16.2 % | −2.0 % | 7 | 0 | 0 |
| 1 ms | 1.000 | +7.1 % | +13.5 % | −2.7 % | 13 013 | 160 | 0 | – | – | – | – | – | – | – |
| 1.5 ms | 1.501 | +7.2 % | +10.7 % | −2.4 % | 26 516 | 1 807 | 0 | – | – | – | – | – | – | – |
| 2 ms | 2.000 | +3.8 % | +6.4 % | −1.7 % | 43 961 | 10 052 | 0 | – | – | – | – | – | – | – |
| end | 2.501 | +4.0 % | +6.8 % | −1.1 % | 63 138 | 35 813 | 49 | – | – | – | – | – | – | – |

`r10:own:80` y `r10:own:80:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 |
| 0.25 ms | 0.333 | +4.2 % | +5.5 % | +0.4 % | 1 905 | 0 | 0 | 0.251 | +7.0 % | +6.0 % | +0.4 % | 44 | 0 | 0 |
| 0.5 ms | 0.511 | +4.4 % | +5.3 % | −0.3 % | 3 849 | 0 | 0 | 0.504 | +4.5 % | +5.9 % | −0.0 % | 66 | 0 | 0 |
| 1 ms | 1.004 | +7.1 % | +8.9 % | −1.6 % | 10 036 | 0 | 0 | 1.007 | +4.2 % | +6.4 % | −1.3 % | 348 | 0 | 0 |
| 1.5 ms | 1.511 | +7.2 % | +12.5 % | −1.9 % | 16 444 | 8 | 0 | 1.595 | +7.0 % | +12.9 % | −1.9 % | 2 152 | 0 | 0 |
| 2 ms | 2.021 | +6.9 % | +16.9 % | −2.0 % | 27 065 | 64 | 0 | 2.008 | +7.2 % | +14.2 % | −2.0 % | 4 059 | 0 | 0 |
| 3 ms | 3.005 | +7.3 % | +6.7 % | −1.7 % | 46 375 | 1 073 | 0 | 3.120 | +7.1 % | +10.0 % | −1.7 % | 15 728 | 0 | 0 |
| 4 ms | 4.007 | +4.2 % | +3.4 % | −1.0 % | 73 045 | 7 296 | 0 | 4.004 | +4.0 % | +5.4 % | −1.4 % | 23 874 | 1 | 0 |
| 6 ms | – | – | – | – | – | – | – | 6.007 | +4.5 % | +0.5 % | −0.7 % | 47 939 | 939 | 0 |
| 8 ms | – | – | – | – | – | – | – | 8.000 | +1.7 % | −0.4 % | −0.4 % | 78 080 | 17 541 | 0 |
| end | 4.368 | +4.0 % | +0.4 % | −0.9 % | 84 356 | 14 615 | 29 | 8.062 | +1.6 % | −0.3 % | −0.3 % | 78 852 | 19 956 | 192 |

`r10:own:160` y `r10:own:160:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 |
| 0.25 ms | 0.259 | +4.2 % | +7.0 % | +1.0 % | 1 792 | 0 | 0 | 0.269 | +4.2 % | +7.0 % | +0.9 % | 32 | 0 | 0 |
| 0.5 ms | 0.511 | +4.1 % | +6.9 % | +0.0 % | 2 928 | 0 | 0 | 0.508 | +7.2 % | +5.4 % | +0.1 % | 161 | 0 | 0 |
| 1 ms | 1.059 | +7.0 % | +5.3 % | −0.7 % | 7 206 | 0 | 0 | 1.100 | +7.2 % | +6.7 % | −0.4 % | 918 | 0 | 0 |
| 1.5 ms | 1.534 | +6.7 % | +6.3 % | −1.6 % | 12 633 | 0 | 0 | – | – | – | – | – | – | – |
| 2 ms | 2.030 | +7.1 % | +8.9 % | −1.7 % | 19 297 | 0 | 0 | – | – | – | – | – | – | – |
| 3 ms | 3.052 | +4.4 % | +6.9 % | −1.8 % | 37 053 | 71 | 0 | – | – | – | – | – | – | – |
| 4 ms | 4.013 | +4.5 % | +2.0 % | −1.3 % | 57 488 | 798 | 0 | – | – | – | – | – | – | – |
| end | 5.934 | +1.5 % | +0.5 % | −0.7 % | 91 414 | 7 583 | 3 | – | – | – | – | – | – | – |

`r10:queries` y `r10:queries:wide`.

| queries | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 | 0.000 | +4.3 % | +5.9 % | +1.7 % | 0 | 0 | 0 |
| 100 | 0.296 | +6.7 % | +9.7 % | −0.6 % | 2 098 | 0 | 0 | 0.294 | +6.7 % | +9.7 % | −0.6 % | 218 | 0 | 0 |
| 200 | 0.533 | +9.6 % | +12.6 % | −1.8 % | 4 333 | 0 | 0 | 0.534 | +9.5 % | +12.6 % | −1.8 % | 349 | 0 | 0 |
| 500 | 1.137 | +9.7 % | +8.7 % | −2.6 % | 18 915 | 336 | 0 | – | – | – | – | – | – | – |
| 1 000 | 1.725 | +4.4 % | +6.3 % | −2.1 % | 36 488 | 4 144 | 0 | – | – | – | – | – | – | – |
| 2 000 | 2.267 | +4.8 % | +6.2 % | −1.5 % | 54 313 | 17 001 | 0 | – | – | – | – | – | – | – |
| 5 000 | 6.038 | +4.6 % | +4.6 % | −1.1 % | 70 385 | 26 283 | 0 | – | – | – | – | – | – | – |
| 9 000 | 6.052 | +4.5 % | +4.6 % | −1.1 % | 70 902 | 27 309 | 0 | – | – | – | – | – | – | – |
| 18 000 | 6.074 | +4.5 % | +4.6 % | −1.1 % | 70 906 | 27 884 | 0 | – | – | – | – | – | – | – |
| 27 000 | 6.076 | +4.5 % | +4.6 % | −1.1 % | 70 906 | 27 897 | 0 | – | – | – | – | – | – | – |

**Cómo se lee.**
- **El punto de partida ya está dentro de la puerta** (+4.3 % a 0.95 y +5.9 % a 0.99 frente a hoy): no hay a dónde llegar, y nadie gana por milisegundo. Al acabar, de A, B y D:
  - A. bloques por centroide, G = 16: +4.8 % a 0.95 y +0.8 % a 0.99, con 2.166 ms de CPU de sanar por reciente.
  - A. bloques por centroide, G = 32: +1.7 % a 0.95 y −0.4 % a 0.99, con 2.718 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 20 (el de 0.95): +4.0 % a 0.95 y +6.8 % a 0.99, con 2.501 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80: +4.0 % a 0.95 y +0.4 % a 0.99, con 4.368 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 160: +1.5 % a 0.95 y +0.5 % a 0.99, con 5.934 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80, solo cruzan los recientes que el bloque cubre: +1.7 % a 0.95 y +4.4 % a 0.99, con 7.249 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +6.9 % a 0.95 y +16.2 % a 0.99, con 0.505 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +1.6 % a 0.95 y −0.3 % a 0.99, con 8.062 ms de CPU de sanar por reciente.
  - B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +7.2 % a 0.95 y +6.7 % a 0.99, con 1.100 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 20 (el de 0.95): +4.5 % a 0.95 y +4.6 % a 0.99, con 6.228 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 80: +4.5 % a 0.95 y +4.6 % a 0.99, con 6.121 ms de CPU de sanar por reciente.
  - D. las queries reales y después búsquedas propias, ef 160: +4.5 % a 0.95 y +4.6 % a 0.99, con 6.062 ms de CPU de sanar por reciente.
- **La automejora como mecanismo único:** tras 9 000 queries de 9 000 de una vuelta, las queries reales dejan sanado el 99.2 % de los recientes: vale.
- **La automejora como mecanismo único:** tras 200 queries de 9 000 de una vuelta, las queries reales dejan sanado el 0.4 % de los recientes: no vale sola, hace falta el segundo disparador o los bloques por centroide.
- **Cómo quedan sanados en la última medida:** `r10:own:p95`, 63 138 cubiertos, 35 813 agotados y 49 sin cubrir, con 8.66 aristas por sanado y 4 795 sanados sin ninguna; `r10:own:80`, 84 356 cubiertos, 14 615 agotados y 29 sin cubrir, con 8.89 aristas por sanado y 4 626 sanados sin ninguna; `r10:own:160`, 91 414 cubiertos, 7 583 agotados y 3 sin cubrir, con 9.00 aristas por sanado y 4 571 sanados sin ninguna; `r10:own:80:cover`, 97 082 cubiertos, 0 agotados y 1 918 sin cubrir, con 9.13 aristas por sanado y 4 547 sanados sin ninguna; `r10:own:p95:wide`, 7 cubiertos, 0 agotados y 0 sin cubrir, con 12.71 aristas por sanado y 0 sanados sin ninguna; `r10:own:80:wide`, 78 852 cubiertos, 19 956 agotados y 192 sin cubrir, con 9.30 aristas por sanado y 3 977 sanados sin ninguna; `r10:own:160:wide`, 918 cubiertos, 0 agotados y 0 sin cubrir, con 10.90 aristas por sanado y 19 sanados sin ninguna; `r10:queries`, 70 906 cubiertos, 27 897 agotados y 0 sin cubrir, con 8.70 aristas por sanado y 4 697 sanados sin ninguna; `r10:queries:wide`, 349 cubiertos, 0 agotados y 0 sin cubrir, con 12.10 aristas por sanado y 3 sanados sin ninguna; `r10:both:p95`, 70 951 cubiertos, 28 038 agotados y 11 sin cubrir, con 8.68 aristas por sanado y 4 780 sanados sin ninguna; `r10:both:80`, 71 010 cubiertos, 27 980 agotados y 10 sin cubrir, con 8.68 aristas por sanado y 4 776 sanados sin ninguna; `r10:both:160`, 71 089 cubiertos, 27 907 agotados y 4 sin cubrir, con 8.68 aristas por sanado y 4 782 sanados sin ninguna; `r10:concentrated`, 14 052 cubiertos, 45 972 agotados y 0 sin cubrir, con 7.02 aristas por sanado y 8 752 sanados sin ninguna; `r10:synthetic`, 65 370 cubiertos, 33 512 agotados y 0 sin cubrir, con 8.62 aristas por sanado y 4 890 sanados sin ninguna.
- **Cortadas:** B. búsquedas propias, ef 20 (el de 0.95), regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por estancamiento, con la calidad fuera, en 0.5 ms, con 0.505 ms de CPU de sanar por reciente; B. búsquedas propias, ef 160, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por estancamiento, con la calidad fuera, en 1 ms, con 1.100 ms de CPU de sanar por reciente; C. las queries reales, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por estancamiento, con la calidad fuera, en q200, con 0.534 ms de CPU de sanar por reciente; E. queries concentradas en diez regiones, cortada por estancamiento, con la calidad fuera, en q18000, con 2.633 ms de CPU de sanar por reciente.

##### 1M: desde cero (990 000 vectores recientes)

| corrida | acabó | medidas | sanados al acabar | de ellos: por cobertura, agotados, sin cubrir | aristas frente a hoy al acabar | CPU de sanar al acabar, ms por reciente | tocada |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A. bloques por centroide, G = 16 (`z:centroid:16`) | entera: no queda ningún reciente por sanar | 6 | 100.0 % | – | +4.7 % | 1.747 | no |
| A. bloques por centroide, G = 32 (`z:centroid:32`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | – | +6.4 % | 2.343 | no |
| B. búsquedas propias, ef 20 (el de 0.95) (`z:own:p95`) | entera: no queda ningún reciente por sanar | 5 | 100.0 % | 47 937, 942 063 y 0 | −43.2 % | 1.139 | no |
| B. búsquedas propias, ef 80 (`z:own:80`) | entera: no queda ningún reciente por sanar | 6 | 100.0 % | 99 323, 890 677 y 0 | −38.8 % | 1.851 | no |
| B. búsquedas propias, ef 160 (`z:own:160`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 109 019, 880 980 y 1 | −39.7 % | 2.418 | no |
| C. las queries reales (`z:queries`) | cortada por estancamiento, con la calidad fuera, en q200, con 0.003 ms de CPU de sanar por reciente | 3 | 0.0 % | 0, 0 y 0 | −100.0 % | 0.003 | no |
| B. un arranque por centroide y después búsquedas propias, ef 20 (el de 0.95) (`z:boot+own:p95`) | entera: no queda ningún reciente por sanar | 5 | 100.0 % | 666 339, 323 652 y 9 | +4.4 % | 2.941 | no |
| B. un arranque por centroide y después búsquedas propias, ef 80 (`z:boot+own:80`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 847 542, 142 453 y 5 | +5.7 % | 4.254 | no |
| B. un arranque por centroide y después búsquedas propias, ef 160 (`z:boot+own:160`) | entera: no queda ningún reciente por sanar | 7 | 100.0 % | 905 930, 84 065 y 5 | +6.4 % | 5.483 | no |
| B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`z:boot+own:80:wide`) | cortada por coste, con la calidad fuera, en 9.4 ms, con 17.427 ms de CPU de sanar por reciente | 8 | 88.0 % | 840 434, 30 753 y 0 | +7.8 % | 17.427 | no |
| C. un arranque por centroide y después las queries reales (`z:boot+queries`) | entera: hasta el último punto de su juego de queries | 10 | 99.9 % | 745 103, 243 784 y 0 | +5.1 % | 6.285 | no |

**Calidad contra CPU de sanar** (A, B y D). Cada fila es una medida: al pasar la CPU de sanar por reciente de la marca, y al acabar.

A. bloques por centroide, G = 16 (`z:centroid:16`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| 0.25 ms | 0.259 | 0.000 | no llega | – | no llega | – | 0.7806 | −0.1697 | 0.8646 | −0.1255 | 0.2 % | 0 | 253 | +56.7 % | no |
| 0.5 ms | 0.514 | 0.000 | 77.87 | +320.6 % | no llega | – | 0.8640 | −0.0863 | 0.9412 | −0.0489 | 3.4 % | 0 | 4 040 | +53.6 % | no |
| 1 ms | 1.000 | 0.000 | 35.59 | +92.2 % | 252.51 | +262.8 % | 0.9076 | −0.0427 | 0.9692 | −0.0209 | 19.7 % | 0 | 16 196 | +38.6 % | no |
| 1.5 ms | 1.500 | 0.000 | 26.71 | +44.3 % | 146.74 | +110.8 % | 0.9265 | −0.0238 | 0.9767 | −0.0134 | 55.7 % | 0 | 29 954 | +21.6 % | no |
| end | 1.747 | 0.000 | 23.21 | +25.4 % | 149.19 | +114.3 % | 0.9336 | −0.0167 | 0.9799 | −0.0102 | 100.0 % | 0 | 41 507 | +4.7 % | no |

A. bloques por centroide, G = 32 (`z:centroid:32`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| 0.25 ms | 0.266 | 0.000 | no llega | – | no llega | – | 0.7436 | −0.2067 | 0.8090 | −0.1811 | 0.0 % | 0 | 19 | +48.7 % | no |
| 0.5 ms | 0.511 | 0.000 | 120.14 | +548.9 % | no llega | – | 0.8625 | −0.0878 | 0.9282 | −0.0619 | 1.3 % | 0 | 1 311 | +63.9 % | no |
| 1 ms | 1.005 | 0.000 | 34.05 | +83.9 % | 299.66 | +330.5 % | 0.9176 | −0.0327 | 0.9704 | −0.0197 | 9.6 % | 0 | 7 467 | +58.2 % | no |
| 1.5 ms | 1.502 | 0.000 | 27.32 | +47.5 % | 163.31 | +134.6 % | 0.9297 | −0.0206 | 0.9791 | −0.0110 | 26.4 % | 0 | 15 427 | +47.3 % | no |
| 2 ms | 2.001 | 0.000 | 23.32 | +26.0 % | 115.20 | +65.5 % | 0.9347 | −0.0156 | 0.9823 | −0.0078 | 55.7 % | 0 | 26 150 | +31.0 % | no |
| end | 2.343 | 0.000 | 21.87 | +18.1 % | 102.17 | +46.8 % | 0.9371 | −0.0132 | 0.9855 | −0.0046 | 100.0 % | 0 | 39 828 | +6.4 % | no |

B. búsquedas propias, ef 20 (el de 0.95) (`z:own:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| 0.25 ms | 0.251 | 0.004 | no llega | – | no llega | – | 0.4502 | −0.5001 | 0.4572 | −0.5329 | 6.4 % | 0 | 3 457 | −82.3 % | no |
| 0.5 ms | 0.500 | 0.007 | no llega | – | no llega | – | 0.4936 | −0.4567 | 0.5182 | −0.4719 | 25.6 % | 0 | 14 868 | −70.5 % | no |
| 1 ms | 1.000 | 0.012 | no llega | – | no llega | – | 0.6590 | −0.2913 | 0.7318 | −0.2583 | 75.1 % | 0 | 48 637 | −49.6 % | no |
| end | 1.139 | 0.016 | no llega | – | no llega | – | 0.7350 | −0.2153 | 0.8197 | −0.1704 | 100.0 % | 0 | 104 077 | −43.2 % | no |

B. búsquedas propias, ef 80 (`z:own:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| 0.25 ms | 0.251 | 0.003 | no llega | – | no llega | – | 0.4450 | −0.5053 | 0.4478 | −0.5423 | 6.2 % | 0 | 4 061 | −84.3 % | no |
| 0.5 ms | 0.507 | 0.005 | no llega | – | no llega | – | 0.4711 | −0.4792 | 0.4814 | −0.5087 | 19.9 % | 0 | 10 351 | −75.9 % | no |
| 1 ms | 1.000 | 0.008 | no llega | – | no llega | – | 0.5567 | −0.3936 | 0.5872 | −0.4029 | 41.6 % | 0 | 11 471 | −63.9 % | no |
| 1.5 ms | 1.500 | 0.012 | no llega | – | no llega | – | 0.6705 | −0.2798 | 0.7134 | −0.2767 | 67.8 % | 0 | 19 139 | −50.5 % | no |
| end | 1.851 | 0.019 | no llega | – | no llega | – | 0.7912 | −0.1591 | 0.8475 | −0.1426 | 100.0 % | 0 | 87 379 | −38.8 % | no |

B. búsquedas propias, ef 160 (`z:own:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| 0.25 ms | 0.250 | 0.004 | no llega | – | no llega | – | 0.4408 | −0.5095 | 0.4420 | −0.5481 | 6.3 % | 0 | 6 112 | −85.2 % | no |
| 0.5 ms | 0.500 | 0.005 | no llega | – | no llega | – | 0.4577 | −0.4926 | 0.4613 | −0.5288 | 17.6 % | 0 | 9 019 | −79.6 % | no |
| 1 ms | 1.004 | 0.007 | no llega | – | no llega | – | 0.5205 | −0.4298 | 0.5335 | −0.4566 | 35.3 % | 0 | 10 992 | −69.3 % | no |
| 1.5 ms | 1.500 | 0.010 | no llega | – | no llega | – | 0.5904 | −0.3599 | 0.6195 | −0.3706 | 51.9 % | 0 | 11 531 | −60.4 % | no |
| 2 ms | 2.000 | 0.014 | no llega | – | no llega | – | 0.6741 | −0.2762 | 0.7144 | −0.2757 | 70.8 % | 0 | 15 897 | −50.7 % | no |
| end | 2.418 | 0.021 | no llega | – | no llega | – | 0.7867 | −0.1636 | 0.8444 | −0.1457 | 100.0 % | 0 | 85 996 | −39.7 % | no |

B. un arranque por centroide y después búsquedas propias, ef 20 (el de 0.95) (`z:boot+own:p95`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| arranque | 1.034 | 0.000 | 33.16 | +79.1 % | 199.44 | +186.5 % | 0.9135 | −0.0368 | 0.9727 | −0.0174 | 0.0 % | 0 | 0 | +1.8 % | no |
| 1.5 ms | 1.504 | 0.001 | 31.98 | +72.7 % | 184.58 | +165.2 % | 0.9180 | −0.0323 | 0.9744 | −0.0157 | 9.4 % | 0 | 532 | +2.4 % | no |
| 2 ms | 2.001 | 0.002 | 28.59 | +54.4 % | 158.26 | +127.4 % | 0.9233 | −0.0270 | 0.9758 | −0.0143 | 27.1 % | 0 | 2 450 | +3.1 % | no |
| end | 2.941 | 0.008 | 26.14 | +41.2 % | 129.05 | +85.4 % | 0.9310 | −0.0193 | 0.9794 | −0.0107 | 100.0 % | 0 | 4 591 | +4.4 % | no |

B. un arranque por centroide y después búsquedas propias, ef 80 (`z:boot+own:80`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| arranque | 1.033 | 0.000 | 33.16 | +79.1 % | 199.44 | +186.5 % | 0.9135 | −0.0368 | 0.9727 | −0.0174 | 0.0 % | 0 | 0 | +1.8 % | no |
| 1.5 ms | 1.501 | 0.000 | 31.54 | +70.3 % | 200.70 | +188.3 % | 0.9162 | −0.0341 | 0.9739 | −0.0162 | 7.7 % | 0 | 910 | +2.4 % | no |
| 2 ms | 2.024 | 0.000 | 29.41 | +58.9 % | 168.74 | +142.4 % | 0.9198 | −0.0305 | 0.9762 | −0.0139 | 18.3 % | 0 | 2 392 | +3.1 % | no |
| 3 ms | 3.007 | 0.001 | 25.85 | +39.6 % | 137.29 | +97.2 % | 0.9296 | −0.0207 | 0.9792 | −0.0109 | 45.5 % | 0 | 5 651 | +4.1 % | no |
| 4 ms | 4.000 | 0.004 | 22.70 | +22.6 % | 102.70 | +47.5 % | 0.9371 | −0.0132 | 0.9831 | −0.0070 | 84.7 % | 0 | 4 899 | +5.4 % | no |
| end | 4.254 | 0.008 | 21.34 | +15.3 % | 96.12 | +38.1 % | 0.9394 | −0.0109 | 0.9854 | −0.0047 | 100.0 % | 0 | 897 | +5.7 % | no |

B. un arranque por centroide y después búsquedas propias, ef 160 (`z:boot+own:160`): entera: no queda ningún reciente por sanar.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| arranque | 1.034 | 0.000 | 33.16 | +79.1 % | 199.44 | +186.5 % | 0.9135 | −0.0368 | 0.9727 | −0.0174 | 0.0 % | 0 | 0 | +1.8 % | no |
| 1.5 ms | 1.505 | 0.000 | 31.93 | +72.5 % | 175.24 | +151.8 % | 0.9165 | −0.0338 | 0.9742 | −0.0159 | 4.5 % | 0 | 546 | +2.2 % | no |
| 2 ms | 2.000 | 0.000 | 30.91 | +67.0 % | 158.40 | +127.6 % | 0.9188 | −0.0315 | 0.9760 | −0.0141 | 14.0 % | 0 | 1 642 | +2.8 % | no |
| 3 ms | 3.003 | 0.001 | 27.90 | +50.7 % | 138.46 | +98.9 % | 0.9236 | −0.0267 | 0.9780 | −0.0121 | 30.7 % | 0 | 4 082 | +3.8 % | no |
| 4 ms | 4.004 | 0.001 | 25.71 | +38.9 % | 129.66 | +86.3 % | 0.9290 | −0.0213 | 0.9806 | −0.0095 | 52.6 % | 0 | 5 477 | +4.8 % | no |
| end | 5.483 | 0.007 | 21.85 | +18.0 % | 96.93 | +39.3 % | 0.9381 | −0.0122 | 0.9861 | −0.0040 | 100.0 % | 0 | 538 | +6.4 % | no |

B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`z:boot+own:80:wide`): cortada por coste, con la calidad fuera, en 9.4 ms, con 17.427 ms de CPU de sanar por reciente.

| medida | CPU de sanar, ms por reciente | de ella, búsquedas propias | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | 0.000 | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | −100.0 % | no |
| arranque | 1.036 | 0.000 | 33.16 | +79.1 % | 199.44 | +186.5 % | 0.9135 | −0.0368 | 0.9727 | −0.0174 | 0.0 % | 0 | 0 | +1.8 % | no |
| 1.5 ms | 1.506 | 0.000 | 33.39 | +80.4 % | 192.97 | +177.2 % | 0.9162 | −0.0341 | 0.9740 | −0.0161 | 0.8 % | 0 | 13 | +2.4 % | no |
| 2 ms | 2.015 | 0.001 | 29.81 | +61.0 % | 168.84 | +142.6 % | 0.9189 | −0.0314 | 0.9757 | −0.0144 | 2.5 % | 0 | 85 | +2.9 % | no |
| 3 ms | 3.023 | 0.001 | 27.82 | +50.2 % | 157.96 | +126.9 % | 0.9251 | −0.0252 | 0.9777 | −0.0124 | 12.0 % | 0 | 370 | +3.9 % | no |
| 4 ms | 4.001 | 0.002 | 25.09 | +35.5 % | 124.45 | +78.8 % | 0.9336 | −0.0167 | 0.9807 | −0.0094 | 25.0 % | 0 | 979 | +4.8 % | no |
| 6 ms | 6.001 | 0.004 | 23.02 | +24.4 % | 99.56 | +43.0 % | 0.9387 | −0.0116 | 0.9841 | −0.0060 | 50.9 % | 0 | 1 618 | +6.2 % | no |
| 9.4 ms | 17.427 | 0.005 | 19.91 | +7.6 % | 75.63 | +8.7 % | 0.9445 | −0.0058 | 0.9896 | −0.0005 | 88.0 % | 0 | 15 831 | +7.8 % | no |

**Automejora** (C, E y F). Cada fila es una medida tras ese número de queries; «repetidas» marca las que ya han dado la vuelta a su juego.

C. las queries reales (`z:queries`), 9 000 queries antes de repetirse: cortada por estancamiento, con la calidad fuera, en q200, con 0.003 ms de CPU de sanar por reciente.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | no | – | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | 0.000 | −100.0 % | no |
| 100 | no | 100 de 100 (100 %) | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | 0.002 | −100.0 % | no |
| 200 | no | 100 de 100 (100 %) | no llega | – | no llega | – | 0.4122 | −0.5381 | 0.4122 | −0.5779 | 0.0 % | 0 | 0 | 0.003 | −100.0 % | no |

C. un arranque por centroide y después las queries reales (`z:boot+queries`), 9 000 queries antes de repetirse: entera: hasta el último punto de su juego de queries.

| queries | repetidas | disparan, desde la medida anterior | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | recall con ef 20 | frente a hoy | con ef 160 | frente a hoy | sanados | sobre avisos | mal conectados | CPU de sanar, ms por reciente | aristas frente a hoy | dentro |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0, tras el arranque | no | – | 33.16 | +79.1 % | 199.44 | +186.5 % | 0.9135 | −0.0368 | 0.9727 | −0.0174 | 0.0 % | 0 | 0 | 1.035 | +1.8 % | no |
| 100 | no | 100 de 100 (100 %) | 31.74 | +71.4 % | 199.00 | +185.9 % | 0.9164 | −0.0339 | 0.9733 | −0.0168 | 2.6 % | 0 | 477 | 1.242 | +2.1 % | no |
| 200 | no | 100 de 100 (100 %) | 32.12 | +73.5 % | 193.85 | +178.5 % | 0.9186 | −0.0317 | 0.9735 | −0.0166 | 5.2 % | 0 | 1 017 | 1.389 | +2.3 % | no |
| 500 | no | 300 de 300 (100 %) | 30.46 | +64.5 % | 177.73 | +155.3 % | 0.9227 | −0.0276 | 0.9752 | −0.0149 | 21.1 % | 0 | 2 015 | 1.870 | +2.9 % | no |
| 1 000 | no | 500 de 500 (100 %) | 28.54 | +54.2 % | 174.96 | +151.4 % | 0.9261 | −0.0242 | 0.9764 | −0.0137 | 44.0 % | 0 | 2 784 | 2.353 | +3.5 % | no |
| 2 000 | no | 983 de 1 000 (98 %) | 26.70 | +44.2 % | 161.85 | +132.5 % | 0.9287 | −0.0216 | 0.9782 | −0.0119 | 74.3 % | 0 | 3 511 | 2.827 | +4.1 % | no |
| 5 000 | no | 1 710 de 3 000 (57 %) | 23.01 | +24.3 % | 104.40 | +50.0 % | 0.9364 | −0.0139 | 0.9834 | −0.0067 | 97.9 % | 0 | 1 822 | 6.236 | +5.0 % | no |
| 9 000 | no | 498 de 4 000 (12 %) | 22.61 | +22.1 % | 104.47 | +50.1 % | 0.9367 | −0.0136 | 0.9834 | −0.0067 | 99.2 % | 0 | 382 | 6.247 | +5.1 % | no |
| 18 000 | sí | 155 de 9 000 (2 %) | 22.61 | +22.1 % | 104.47 | +50.1 % | 0.9367 | −0.0136 | 0.9834 | −0.0067 | 99.8 % | 0 | 264 | 6.272 | +5.1 % | no |
| 27 000 | sí | 34 de 9 000 (0 %) | 22.61 | +22.1 % | 104.47 | +50.1 % | 0.9367 | −0.0136 | 0.9834 | −0.0067 | 99.9 % | 0 | 0 | 6.285 | +5.1 % | no |

**Coste y disparos.** Los bloques son los cruzados desde la medida anterior; las CPU por reciente y por sanado, las acumuladas.

A. bloques por centroide, G = 16 (`z:centroid:16`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 720 | 16.0, 16, 16 | 3 970, 3 968, 4 312 | 355.46 | 0 | – | – | 147.256 | 4 548 y 92 | 2 590 365 y 52 622 |
| 0.5 ms | 961 | 16.0, 16, 16 | 3 932, 3 930, 4 281 | 263.64 | 0 | – | – | 14.924 | 8 317 y 215 | 241 281 y 6 224 |
| 1 ms | 2 075 | 16.0, 16, 16 | 3 777, 3 812, 4 172 | 231.81 | 0 | – | – | 5.082 | 15 045 y 468 | 76 439 y 2 377 |
| 1.5 ms | 2 758 | 16.0, 16, 16 | 3 093, 3 191, 3 807 | 179.53 | 0 | – | – | 2.696 | 21 757 y 744 | 39 095 y 1 336 |
| end | 2 944 | 16.0, 16, 16 | 1 364, 1 292, 2 595 | 82.91 | 0 | – | – | 1.747 | 25 454 y 873 | 25 454 y 873 |

A. bloques por centroide, G = 32 (`z:centroid:32`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 222 | 32.0, 32, 32 | 7 925, 7 906, 8 382 | 1 186.27 | 0 | – | – | 746.037 | 5 979 y 57 | 16 767 833 y 159 496 |
| 0.5 ms | 325 | 31.7, 32, 32 | 7 805, 7 862, 8 335 | 746.28 | 0 | – | – | 39.784 | 10 696 y 139 | 832 764 y 10 811 |
| 1 ms | 773 | 32.0, 32, 32 | 7 734, 7 754, 8 261 | 632.11 | 0 | – | – | 10.484 | 19 477 y 332 | 203 261 y 3 466 |
| 1.5 ms | 960 | 32.0, 32, 32 | 7 066, 7 155, 7 815 | 512.71 | 0 | – | – | 5.698 | 27 760 y 551 | 105 332 y 2 092 |
| 2 ms | 1 350 | 31.8, 32, 32 | 5 441, 5 475, 6 778 | 366.48 | 0 | – | – | 3.595 | 35 870 y 789 | 64 424 y 1 417 |
| end | 2 333 | 31.5, 32, 32 | 2 019, 1 844, 3 993 | 144.79 | 0 | – | – | 2.343 | 42 074 y 941 | 42 074 y 941 |

B. búsquedas propias, ef 20 (el de 0.95) (`z:own:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 5 042 | 2.0, 2, 4 | 499, 368, 882 | 48.47 | 5 042 | 0.74 | – | 3.942 | 2 428 y 163 | 38 200 y 2 560 |
| 0.5 ms | 2 981 | 3.4, 2, 6 | 609, 427, 1 249 | 81.95 | 2 981 | 0.91 | – | 1.950 | 5 560 y 280 | 21 677 y 1 092 |
| 1 ms | 5 818 | 5.0, 2, 13 | 477, 324, 943 | 84.08 | 5 818 | 0.99 | – | 1.331 | 12 839 y 459 | 17 093 y 612 |
| end | 3 566 | 6.3, 1, 18 | 249, 208, 435 | 37.50 | 3 566 | 1.02 | – | 1.139 | 14 748 y 517 | 14 748 y 517 |

B. búsquedas propias, ef 80 (`z:own:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 4 317 | 2.2, 2, 4 | 539, 411, 1 002 | 56.82 | 4 317 | 0.78 | – | 4.071 | 2 613 y 150 | 42 359 y 2 439 |
| 0.5 ms | 1 718 | 4.4, 2, 10 | 755, 491, 1 668 | 146.13 | 1 718 | 1.01 | – | 2.547 | 6 426 y 234 | 32 309 y 1 178 |
| 1 ms | 1 854 | 8.1, 2, 22 | 766, 475, 1 698 | 262.29 | 1 854 | 1.37 | – | 2.407 | 15 070 y 326 | 36 264 y 785 |
| 1.5 ms | 2 788 | 9.8, 2, 33 | 540, 344, 1 107 | 175.98 | 2 788 | 1.49 | – | 2.211 | 23 822 y 423 | 35 118 y 624 |
| end | 4 430 | 11.8, 1, 37 | 296, 237, 540 | 76.82 | 4 430 | 1.52 | – | 1.851 | 29 770 y 508 | 29 770 y 508 |

B. búsquedas propias, ef 160 (`z:own:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| 0.25 ms | 4 045 | 2.3, 2, 4 | 559, 421, 1 076 | 60.42 | 4 045 | 0.86 | – | 3.958 | 2 685 y 146 | 42 446 y 2 309 |
| 0.5 ms | 1 157 | 5.6, 2, 13 | 854, 513, 2 005 | 212.40 | 1 157 | 1.19 | – | 2.841 | 6 716 y 210 | 38 152 y 1 193 |
| 1 ms | 1 557 | 8.5, 2, 22 | 828, 497, 1 860 | 319.22 | 1 557 | 1.43 | – | 2.846 | 15 718 y 293 | 44 545 y 831 |
| 1.5 ms | 1 566 | 12.3, 2, 42 | 678, 445, 1 536 | 311.62 | 1 566 | 1.74 | – | 2.892 | 24 811 y 362 | 47 833 y 698 |
| 2 ms | 2 004 | 14.0, 2, 49 | 527, 343, 1 102 | 245.21 | 2 004 | 1.86 | – | 2.826 | 34 071 y 430 | 48 146 y 608 |
| end | 4 000 | 16.3, 1, 58 | 294, 239, 531 | 101.73 | 4 000 | 1.77 | – | 2.418 | 41 521 y 506 | 41 521 y 506 |

C. las queries reales (`z:queries`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q0 | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| q100 | 100 | 1.0, 1, 1 | 257, 257, 342 | 15.67 | 0 | – | 15.67 | – | 7 y 2 | – |
| q200 | 100 | 1.0, 1, 1 | 261, 263, 343 | 15.91 | 0 | – | 15.79 | – | 14 y 3 | – |

B. un arranque por centroide y después búsquedas propias, ef 20 (el de 0.95) (`z:boot+own:p95`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| arranque | 4 107 | 16.0, 16, 16 | 3 938, 3 937, 4 273 | 249.17 | 0 | – | – | – | 15 274 y 523 | – |
| 1.5 ms | 263 | 18.0, 13, 41 | 4 342, 3 314, 8 761 | 1 768.54 | 263 | 2.99 | – | 16.016 | 23 619 y 597 | 251 461 y 6 352 |
| 2 ms | 434 | 15.5, 13, 29 | 3 198, 2 770, 6 204 | 1 129.81 | 434 | 2.47 | – | 7.387 | 32 207 y 686 | 118 911 y 2 534 |
| end | 3 618 | 13.6, 9, 29 | 822, 387, 2 128 | 255.62 | 3 618 | 1.79 | – | 2.941 | 48 132 y 878 | 48 132 y 878 |

El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: 4 107 bloques en 132 rondas, 1.034 ms de CPU de cruces por vector, 0.07 postings cargados por vector, 118 s. Su CPU está en la de sanar; sus bloques, en la primera fila.

B. un arranque por centroide y después búsquedas propias, ef 80 (`z:boot+own:80`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| arranque | 4 107 | 16.0, 16, 16 | 3 938, 3 937, 4 273 | 248.92 | 0 | – | – | – | 15 274 y 523 | – |
| 1.5 ms | 51 | 44.3, 37, 85 | 10 741, 8 892, 21 326 | 9 085.51 | 51 | 4.43 | – | 19.503 | 24 238 y 558 | 314 947 y 7 253 |
| 2 ms | 62 | 42.2, 33, 93 | 9 414, 7 907, 19 406 | 8 348.92 | 62 | 4.31 | – | 11.075 | 34 233 y 596 | 187 310 y 3 261 |
| 3 ms | 177 | 39.5, 29, 90 | 6 674, 5 283, 13 729 | 5 495.14 | 177 | 4.68 | – | 6.612 | 53 011 y 672 | 116 552 y 1 478 |
| 4 ms | 460 | 36.5, 29, 77 | 2 981, 2 215, 6 024 | 2 132.48 | 460 | 4.71 | – | 4.720 | 71 814 y 761 | 84 739 y 898 |
| end | 1 308 | 33.2, 25, 73 | 339, 164, 935 | 189.26 | 1 308 | 3.05 | – | 4.254 | 76 548 y 790 | 76 548 y 790 |

El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: 4 107 bloques en 132 rondas, 1.033 ms de CPU de cruces por vector, 0.07 postings cargados por vector, 118 s. Su CPU está en la de sanar; sus bloques, en la primera fila.

B. un arranque por centroide y después búsquedas propias, ef 160 (`z:boot+own:160`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| arranque | 4 107 | 16.0, 16, 16 | 3 938, 3 937, 4 273 | 249.15 | 0 | – | – | – | 15 274 y 523 | – |
| 1.5 ms | 9 | 111.2, 101, 209 | 26 550, 20 887, 51 080 | 51 806.35 | 9 | 9.28 | – | 33.411 | 24 564 y 538 | 545 452 y 11 951 |
| 2 ms | 28 | 64.4, 53, 125 | 14 410, 12 697, 27 193 | 17 525.14 | 28 | 5.14 | – | 14.252 | 34 213 y 564 | 243 740 y 4 020 |
| 3 ms | 59 | 64.8, 49, 133 | 13 088, 10 301, 25 404 | 16 812.10 | 59 | 6.16 | – | 9.775 | 53 821 y 614 | 175 200 y 1 999 |
| 4 ms | 78 | 69.6, 53, 141 | 9 647, 8 680, 19 839 | 12 707.31 | 78 | 6.83 | – | 7.611 | 73 404 y 663 | 139 518 y 1 260 |
| end | 1 117 | 59.7, 49, 133 | 1 228, 328, 3 610 | 1 304.91 | 1 117 | 5.33 | – | 5.483 | 102 145 y 752 | 102 145 y 752 |

El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: 4 107 bloques en 132 rondas, 1.034 ms de CPU de cruces por vector, 0.07 postings cargados por vector, 117 s. Su CPU está en la de sanar; sus bloques, en la primera fila.

B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`z:boot+own:80:wide`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | – | – | – | 0 | – | – | – | 0 y 0 | – |
| arranque | 4 107 | 16.0, 16, 16 | 3 938, 3 937, 4 273 | 249.65 | 0 | – | – | – | 15 274 y 523 | – |
| 1.5 ms | 47 | 44.9, 37, 85 | 11 317, 8 688, 21 437 | 9 892.55 | 47 | 4.78 | – | 178.075 | 24 207 y 557 | 2 863 217 y 65 899 |
| 2 ms | 61 | 40.1, 33, 93 | 9 935, 7 929, 22 726 | 8 260.09 | 61 | 4.60 | – | 79.952 | 34 212 y 596 | 1 357 635 y 23 664 |
| 3 ms | 99 | 45.4, 33, 101 | 10 598, 8 706, 22 451 | 10 074.01 | 99 | 4.70 | – | 25.273 | 53 686 y 664 | 448 870 y 5 553 |
| 4 ms | 163 | 39.5, 33, 81 | 7 624, 6 318, 15 023 | 5 936.85 | 163 | 4.42 | – | 16.015 | 72 314 y 744 | 289 469 y 2 980 |
| 6 ms | 519 | 34.7, 25, 73 | 5 388, 4 213, 10 708 | 3 810.96 | 519 | 4.32 | – | 11.784 | 110 378 y 925 | 216 752 y 1 817 |
| 9.4 ms | 222 | 48.9, 21, 73 | 4 931, 2 761, 7 637 | 50 948.70 | 222 | 4.63 | – | 19.804 | 334 385 y 996 | 379 988 y 1 132 |

El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: 4 107 bloques en 132 rondas, 1.036 ms de CPU de cruces por vector, 0.07 postings cargados por vector, 118 s. Su CPU está en la de sanar; sus bloques, en la primera fila.

C. un arranque por centroide y después las queries reales (`z:boot+queries`).

| medida | bloques | postings por bloque: media, mediana, p90 | vectores que cruzan por bloque: media, mediana, p90 | CPU de un cruce, ms | búsquedas propias | CPU de una, ms | CPU del cruce por query que dispara, ms | CPU de sanar por vector sanado, ms | distancias por código y exactas, por reciente | por vector sanado |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arranque | 4 107 | 16.0, 16, 16 | 3 938, 3 937, 4 273 | 249.55 | 0 | – | – | – | 15 274 y 523 | – |
| q100 | 100 | 18.4, 17, 45 | 4 596, 3 737, 10 781 | 2 043.44 | 0 | – | 12 292.44 | 48.662 | 18 987 y 552 | 744 104 y 21 652 |
| q200 | 100 | 16.4, 13, 29 | 4 059, 3 321, 7 642 | 1 455.27 | 0 | – | 6 873.86 | 26.946 | 21 553 y 579 | 418 223 y 11 230 |
| q500 | 300 | 18.3, 13, 41 | 3 754, 2 924, 7 882 | 1 587.77 | 0 | – | 3 702.20 | 8.861 | 30 138 y 652 | 142 826 y 3 088 |
| q1000 | 500 | 17.4, 13, 33 | 2 545, 2 079, 4 969 | 956.66 | 0 | – | 2 329.43 | 5.345 | 38 696 y 734 | 87 895 y 1 667 |
| q2000 | 983 | 18.7, 13, 37 | 1 285, 950, 2 706 | 477.39 | 0 | – | 1 411.35 | 3.806 | 47 140 y 815 | 63 469 y 1 098 |
| q5000 | 1 710 | 20.0, 13, 37 | 358, 147, 857 | 1 973.43 | 0 | – | 1 671.62 | 6.370 | 114 388 y 855 | 116 854 y 873 |
| q9000 | 498 | 16.6, 13, 33 | 104, 69, 250 | 22.50 | 0 | – | 1 475.66 | 6.294 | 114 573 y 858 | 115 441 y 865 |
| q18000 | 155 | 33.9, 13, 37 | 129, 71, 329 | 158.83 | 0 | – | 1 428.69 | 6.286 | 115 060 y 860 | 115 317 y 862 |
| q27000 | 34 | 96.1, 9, 33 | 130, 89, 349 | 379.67 | 0 | – | 1 420.55 | 6.292 | 115 326 y 860 | 115 456 y 861 |

El arranque, una pasada de bloques por centroide en la que cada posting es semilla de un bloque: 4 107 bloques en 132 rondas, 1.035 ms de CPU de cruces por vector, 0.07 postings cargados por vector, 118 s. Su CPU está en la de sanar; sus bloques, en la primera fila.

**Cómo quedan sanados** (corridas por búsqueda). Sanado por cobertura: de sus 16 postings más cercanos por centroide, a lo sumo 4 no han estado en un bloque en el que cruzó (con la regla ancha, de sus 64, a lo sumo 16); agotado: 8 bloques sin quedar cubierto (16 con la ancha); sin cubrir: quedaba reciente cuando todos los recientes habían sido query de una búsqueda propia. Las aristas son las que tienen en esa medida.

B. búsquedas propias, ef 20 (el de 0.95) (`z:own:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 62 930 | 62 | 62 868 | 0 | 0 | 0 | −82.3 % | 5.93 | 10.03 | 5.93 | – | – | 8 842 | 8.00 | 2 511 394 | 0 | 498.1, 879 | 0.0, 0 |
| 0.5 ms | 253 916 | 493 | 253 423 | 0 | 0 | 0 | −70.5 % | 5.58 | 10.94 | 5.57 | – | – | 43 539 | 8.00 | 4 303 409 | 0 | 601.1, 1 232 | 0.0, 0 |
| 1 ms | 743 598 | 27 391 | 716 207 | 0 | 0 | 0 | −49.6 % | 5.43 | 10.71 | 5.22 | – | – | 158 161 | 7.93 | 6 996 281 | 0 | 462.9, 921 | 0.0, 0 |
| end | 990 000 | 47 937 | 942 063 | 0 | 0 | 0 | −43.2 % | 5.09 | 10.29 | 4.83 | – | – | 260 258 | 7.92 | 7 838 591 | 0 | 236.2, 396 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 47 937 por cobertura y 942 063 agotados o sin cubrir; el índice tiene −43.2 % aristas frente a hoy y 260 258 sanados sin ninguna arista. **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (8 bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían.

Buscar los postings más cercanos de los recientes, fuerza bruta sobre los centroides y fuera de toda CPU: 189.3 s en la corrida (se guardan para la invocación: solo la primera corrida de un punto de partida los busca).

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0832 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 80 (`z:own:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 61 079 | 2 | 61 077 | 0 | 0 | 0 | −84.3 % | 5.40 | 10.50 | 5.40 | – | – | 10 716 | 8.00 | 2 320 750 | 0 | 537.6, 996 | 0.0, 0 |
| 0.5 ms | 196 901 | 130 | 196 771 | 0 | 0 | 0 | −75.9 % | 5.39 | 10.57 | 5.39 | – | – | 35 215 | 8.00 | 3 598 922 | 0 | 744.0, 1 640 | 0.0, 0 |
| 1 ms | 411 410 | 4 967 | 406 443 | 0 | 0 | 0 | −63.9 % | 5.75 | 10.26 | 5.70 | – | – | 68 643 | 7.98 | 4 987 613 | 0 | 749.0, 1 665 | 0.0, 0 |
| 1.5 ms | 671 562 | 36 869 | 634 693 | 0 | 0 | 0 | −50.5 % | 5.90 | 9.94 | 5.66 | – | – | 115 440 | 7.89 | 6 453 931 | 0 | 525.9, 1 085 | 0.0, 0 |
| end | 990 000 | 99 323 | 890 677 | 0 | 0 | 0 | −38.8 % | 5.49 | 9.42 | 5.05 | – | – | 236 094 | 7.79 | 7 713 933 | 0 | 284.4, 508 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 99 323 por cobertura y 890 677 agotados o sin cubrir; el índice tiene −38.8 % aristas frente a hoy y 236 094 sanados sin ninguna arista. **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (8 bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0841 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. búsquedas propias, ef 160 (`z:own:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 0.25 ms | 62 633 | 0 | 62 633 | 0 | 0 | 0 | −85.2 % | 4.88 | – | 4.88 | – | – | 13 467 | 8.00 | 2 252 460 | 0 | 556.9, 1 058 | 0.0, 0 |
| 0.5 ms | 174 266 | 94 | 174 172 | 0 | 0 | 0 | −79.6 % | 4.98 | 9.52 | 4.98 | – | – | 34 727 | 8.00 | 3 222 364 | 0 | 838.3, 1 940 | 0.0, 0 |
| 1 ms | 349 332 | 3 224 | 346 108 | 0 | 0 | 0 | −69.3 % | 5.34 | 9.68 | 5.30 | – | – | 65 207 | 7.98 | 4 482 429 | 0 | 809.3, 1 798 | 0.0, 0 |
| 1.5 ms | 513 518 | 11 940 | 501 578 | 0 | 0 | 0 | −60.4 % | 5.65 | 9.75 | 5.55 | – | – | 90 632 | 7.95 | 5 519 428 | 0 | 662.2, 1 499 | 0.0, 0 |
| 2 ms | 700 579 | 42 228 | 658 351 | 0 | 0 | 0 | −50.7 % | 5.77 | 9.59 | 5.52 | – | – | 127 082 | 7.87 | 6 544 297 | 0 | 511.4, 1 067 | 0.0, 0 |
| end | 990 000 | 109 019 | 880 980 | 1 | 0 | 0 | −39.7 % | 5.41 | 9.18 | 4.94 | 16.00 | – | 242 925 | 7.75 | 7 674 976 | 0 | 282.7, 507 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 109 019 por cobertura y 880 981 agotados o sin cubrir; el índice tiene −39.7 % aristas frente a hoy y 242 925 sanados sin ninguna arista. **Aquí «sanado» no quiere decir bien:** la mayoría acabaron agotados (8 bloques sin quedar cubiertos) o sin cubrir, y se asentaron con las aristas que tenían.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0831 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

C. las queries reales (`z:queries`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| 100 | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 25 686 | 0 | 256.9, 342 | 0.0, 0 |
| 200 | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 51 821 | 0 | 261.4, 343 | 0.0, 0 |

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0832 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. un arranque por centroide y después búsquedas propias, ef 20 (el de 0.95) (`z:boot+own:p95`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| arranque | 0 | 0 | 0 | 0 | 0 | 0 | +1.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | 0.0, 0 | 0.0, 0 |
| 1.5 ms | 92 987 | 92 695 | 292 | 0 | 0 | 0 | +2.4 % | 11.10 | 11.09 | 14.62 | – | – | 668 | 2.36 | 1 141 760 | 0 | 4 341.3, 8 757 | 0.0, 0 |
| 2 ms | 268 139 | 256 881 | 11 258 | 0 | 0 | 0 | +3.1 % | 10.44 | 10.35 | 12.35 | – | – | 4 302 | 3.27 | 2 527 908 | 0 | 3 193.9, 6 204 | 0.0, 0 |
| end | 990 000 | 666 339 | 323 652 | 9 | 0 | 0 | +4.4 % | 9.36 | 9.39 | 9.30 | 10.11 | – | 42 483 | 5.52 | 5 464 593 | 0 | 811.7, 2 117 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 666 339 por cobertura y 323 661 agotados o sin cubrir; el índice tiene +4.4 % aristas frente a hoy y 42 483 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0837 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. un arranque por centroide y después búsquedas propias, ef 80 (`z:boot+own:80`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| arranque | 0 | 0 | 0 | 0 | 0 | 0 | +1.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | 0.0, 0 | 0.0, 0 |
| 1.5 ms | 76 190 | 76 190 | 0 | 0 | 0 | 0 | +2.4 % | 10.68 | 10.68 | – | – | – | 1 038 | 1.48 | 547 677 | 0 | 10 738.8, 21 326 | 0.0, 0 |
| 2 ms | 180 936 | 180 936 | 0 | 0 | 0 | 0 | +3.1 % | 10.75 | 10.75 | – | – | – | 2 842 | 1.84 | 1 131 045 | 0 | 9 409.2, 19 377 | 0.0, 0 |
| 3 ms | 450 278 | 444 455 | 5 823 | 0 | 0 | 0 | +4.1 % | 10.16 | 10.13 | 12.34 | – | – | 10 249 | 2.63 | 2 308 132 | 0 | 6 650.2, 13 690 | 0.0, 0 |
| 4 ms | 838 999 | 761 242 | 77 757 | 0 | 0 | 0 | +5.4 % | 9.75 | 9.59 | 11.24 | – | – | 26 105 | 3.69 | 3 662 611 | 0 | 2 944.5, 5 981 | 0.0, 0 |
| end | 990 000 | 847 542 | 142 453 | 5 | 0 | 0 | +5.7 % | 9.48 | 9.39 | 10.02 | 6.00 | – | 40 966 | 4.13 | 4 086 699 | 0 | 324.2, 913 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 847 542 por cobertura y 142 458 agotados o sin cubrir; el índice tiene +5.7 % aristas frente a hoy y 40 966 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0838 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. un arranque por centroide y después búsquedas propias, ef 160 (`z:boot+own:160`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| arranque | 0 | 0 | 0 | 0 | 0 | 0 | +1.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | 0.0, 0 | 0.0, 0 |
| 1.5 ms | 44 584 | 44 584 | 0 | 0 | 0 | 0 | +2.2 % | 11.10 | 11.10 | – | – | – | 614 | 1.22 | 238 881 | 0 | 26 542.3, 51 080 | 0.0, 0 |
| 2 ms | 138 961 | 138 961 | 0 | 0 | 0 | 0 | +2.8 % | 10.93 | 10.93 | – | – | – | 1 900 | 1.49 | 642 181 | 0 | 14 403.6, 27 193 | 0.0, 0 |
| 3 ms | 304 124 | 303 860 | 264 | 0 | 0 | 0 | +3.8 % | 10.41 | 10.41 | 13.75 | – | – | 5 553 | 1.91 | 1 413 148 | 0 | 13 067.2, 25 365 | 0.0, 0 |
| 4 ms | 520 868 | 516 154 | 4 714 | 0 | 0 | 0 | +4.8 % | 10.21 | 10.18 | 12.67 | – | – | 11 452 | 2.41 | 2 161 131 | 0 | 9 589.5, 19 818 | 0.0, 0 |
| end | 990 000 | 905 930 | 84 065 | 5 | 0 | 0 | +6.4 % | 9.53 | 9.44 | 10.53 | 5.80 | – | 40 630 | 3.53 | 3 498 454 | 0 | 1 197.2, 3 472 | 0.0, 0 |

En la última medida (end), de 990 000 sanados: 905 930 por cobertura y 84 070 agotados o sin cubrir; el índice tiene +6.4 % aristas frente a hoy y 40 630 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0843 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques) (`z:boot+own:80:wide`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0 | 0 | 0 | 0 | 0 | 0 | −100.0 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | – | – |
| arranque | 0 | 0 | 0 | 0 | 0 | 0 | +1.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | 0.0, 0 | 0.0, 0 |
| 1.5 ms | 8 370 | 8 370 | 0 | 0 | 0 | 0 | +2.4 % | 11.94 | 11.94 | – | – | – | 13 | 2.54 | 531 920 | 0 | 11 317.4, 21 437 | 0.0, 0 |
| 2 ms | 24 948 | 24 948 | 0 | 0 | 0 | 0 | +2.9 % | 12.01 | 12.01 | – | – | – | 100 | 3.05 | 1 137 969 | 0 | 9 935.2, 22 726 | 0.0, 0 |
| 3 ms | 118 406 | 118 406 | 0 | 0 | 0 | 0 | +3.9 % | 11.68 | 11.68 | – | – | – | 572 | 3.90 | 2 186 962 | 0 | 10 595.9, 22 451 | 0.0, 0 |
| 4 ms | 247 319 | 247 219 | 100 | 0 | 0 | 0 | +4.8 % | 11.36 | 11.35 | 15.27 | – | – | 2 025 | 4.54 | 3 428 875 | 0 | 7 619.1, 15 022 | 0.0, 0 |
| 6 ms | 504 145 | 492 161 | 11 984 | 0 | 0 | 0 | +6.2 % | 10.58 | 10.54 | 12.40 | – | – | 7 478 | 6.20 | 6 220 319 | 0 | 5 378.5, 10 694 | 0.0, 0 |
| 9.4 ms | 871 187 | 840 434 | 30 753 | 0 | 0 | 0 | +7.8 % | 9.96 | 9.89 | 11.97 | – | – | 25 670 | 7.48 | 7 310 996 | 0 | 4 913.0, 7 603 | 0.0, 0 |

En la última medida (9.4 ms), de 871 187 sanados: 840 434 por cobertura y 30 753 agotados o sin cubrir; el índice tiene +7.8 % aristas frente a hoy y 25 670 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.2057 ms de CPU cada una, y encuentra el 97.2 % de los de la fuerza bruta, que es la que decide.

C. un arranque por centroide y después las queries reales (`z:boot+queries`), regla de cobertura.

| medida | sanados | cubiertos | agotados | sin cubrir | de ellos, sobre su lista provisional | por la regla vieja | aristas del índice frente a hoy | aristas por sanado | de los cubiertos | de los agotados | de los sin cubrir | de los de la regla vieja | sanados sin aristas | bloques cruzados por sanado | recientes que cruzan, acumulados | que esperan | por bloque desde la medida anterior: cruzan, media y p90 | esperan, media y p90 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0, tras el arranque | 0 | 0 | 0 | 0 | 0 | 0 | +1.8 % | 0.00 | – | – | – | – | 0 | 0.00 | 0 | 0 | 0.0, 0 | 0.0, 0 |
| 100 | 25 261 | 25 261 | 0 | 0 | 0 | 0 | +2.1 % | 10.65 | 10.65 | – | – | – | 508 | 1.69 | 459 539 | 0 | 4 595.4, 10 781 | 0.0, 0 |
| 200 | 51 019 | 51 019 | 0 | 0 | 0 | 0 | +2.3 % | 10.32 | 10.32 | – | – | – | 1 219 | 1.94 | 865 290 | 0 | 4 057.5, 7 642 | 0.0, 0 |
| 500 | 208 905 | 205 762 | 3 143 | 0 | 0 | 0 | +2.9 % | 10.66 | 10.63 | 12.78 | – | – | 3 642 | 2.92 | 1 990 059 | 0 | 3 749.2, 7 882 | 0.0, 0 |
| 1 000 | 435 851 | 398 198 | 37 653 | 0 | 0 | 0 | +3.5 % | 10.38 | 10.24 | 11.83 | – | – | 7 836 | 3.84 | 3 259 150 | 0 | 2 538.2, 4 967 | 0.0, 0 |
| 2 000 | 735 300 | 589 794 | 145 506 | 0 | 0 | 0 | +4.1 % | 10.00 | 9.78 | 10.92 | – | – | 17 696 | 4.77 | 4 513 018 | 0 | 1 275.6, 2 689 | 0.0, 0 |
| 5 000 | 969 109 | 740 011 | 229 098 | 0 | 0 | 0 | +5.0 % | 9.53 | 9.33 | 10.15 | – | – | 35 219 | 5.18 | 5 105 477 | 0 | 346.5, 835 | 0.0, 0 |
| 9 000 | 982 555 | 744 903 | 237 652 | 0 | 0 | 0 | +5.1 % | 9.47 | 9.30 | 10.00 | – | – | 38 267 | 5.21 | 5 152 651 | 0 | 94.7, 225 | 0.0, 0 |
| 18 000 | 987 796 | 745 103 | 242 693 | 0 | 0 | 0 | +5.1 % | 9.43 | 9.30 | 9.85 | – | – | 40 041 | 5.22 | 5 170 775 | 0 | 116.9, 314 | 0.0, 0 |
| 27 000 | 988 887 | 745 103 | 243 784 | 0 | 0 | 0 | +5.1 % | 9.43 | 9.30 | 9.82 | – | – | 40 489 | 5.23 | 5 174 497 | 0 | 109.5, 349 | 0.0, 0 |

En la última medida (q27000), de 988 887 sanados: 745 103 por cobertura y 243 784 agotados o sin cubrir; el índice tiene +5.1 % aristas frente a hoy y 40 489 sanados sin ninguna arista.

Los mismos postings buscados en el grafo de centroides del índice (ef 8, límite el de la regla), solo contadores: 990 000 búsquedas, 0.0830 ms de CPU cada una, y encuentra el 95.8 % de los de la fuerza bruta, que es la que decide.

**La regla estrecha y la ancha, lado a lado.** Cada fila es la misma medida de las dos corridas (la misma marca de CPU, o el mismo número de queries); a la izquierda la estrecha (16 postings, 4 sin cruzar, 8 bloques), a la derecha la ancha (64, 16, 16).

`z:boot+own:80` y `z:boot+own:80:wide`.

| medida | estrecha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir | ancha: CPU de sanar, ms por reciente | 0.95 frente a hoy | 0.99 frente a hoy | aristas frente a hoy | cubiertos | agotados | sin cubrir |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.000 | – | – | −100.0 % | 0 | 0 | 0 | 0.000 | – | – | −100.0 % | 0 | 0 | 0 |
| arranque | 1.033 | +79.1 % | +186.5 % | +1.8 % | 0 | 0 | 0 | 1.036 | +79.1 % | +186.5 % | +1.8 % | 0 | 0 | 0 |
| 1.5 ms | 1.501 | +70.3 % | +188.3 % | +2.4 % | 76 190 | 0 | 0 | 1.506 | +80.4 % | +177.2 % | +2.4 % | 8 370 | 0 | 0 |
| 2 ms | 2.024 | +58.9 % | +142.4 % | +3.1 % | 180 936 | 0 | 0 | 2.015 | +61.0 % | +142.6 % | +2.9 % | 24 948 | 0 | 0 |
| 3 ms | 3.007 | +39.6 % | +97.2 % | +4.1 % | 444 455 | 5 823 | 0 | 3.023 | +50.2 % | +126.9 % | +3.9 % | 118 406 | 0 | 0 |
| 4 ms | 4.000 | +22.6 % | +47.5 % | +5.4 % | 761 242 | 77 757 | 0 | 4.001 | +35.5 % | +78.8 % | +4.8 % | 247 219 | 100 | 0 |
| 6 ms | – | – | – | – | – | – | – | 6.001 | +24.4 % | +43.0 % | +6.2 % | 492 161 | 11 984 | 0 |
| 9.4 ms | – | – | – | – | – | – | – | 17.427 | +7.6 % | +8.7 % | +7.8 % | 840 434 | 30 753 | 0 |
| end | 4.254 | +15.3 % | +38.1 % | +5.7 % | 847 542 | 142 453 | 5 | – | – | – | – | – | – | – |

**Cómo se lee.**
- **Ninguna de A, B y D entra en la puerta.** A igual CPU, a 2 y a 4 ms por reciente (la primera medida con esa CPU o más):
  - a 2 ms, A. bloques por centroide, G = 32: +26.0 % a 0.95 y +65.5 % a 0.99, con 2.001 ms.
  - a 2 ms, B. un arranque por centroide y después búsquedas propias, ef 20 (el de 0.95): +54.4 % a 0.95 y +127.4 % a 0.99, con 2.001 ms.
  - a 2 ms, B. un arranque por centroide y después búsquedas propias, ef 160: +67.0 % a 0.95 y +127.6 % a 0.99, con 2.000 ms.
  - a 2 ms, B. un arranque por centroide y después búsquedas propias, ef 80: +58.9 % a 0.95 y +142.4 % a 0.99, con 2.024 ms.
  - a 2 ms, B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +61.0 % a 0.95 y +142.6 % a 0.99, con 2.015 ms.
  - a 4 ms, B. un arranque por centroide y después búsquedas propias, ef 80: +22.6 % a 0.95 y +47.5 % a 0.99, con 4.000 ms.
  - a 4 ms, B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques): +35.5 % a 0.95 y +78.8 % a 0.99, con 4.001 ms.
  - a 4 ms, B. un arranque por centroide y después búsquedas propias, ef 160: +38.9 % a 0.95 y +86.3 % a 0.99, con 4.004 ms.
  La más cercana es la primera de cada lista: la de menor exceso sobre el 5 % y el 10 %, el mayor de los dos.
- **La automejora como mecanismo único:** tras 200 queries de 9 000 de una vuelta, las queries reales dejan sanado el 0.0 % de los recientes: no vale sola, hace falta el segundo disparador o los bloques por centroide.
- **La automejora como mecanismo único:** tras 9 000 queries de 9 000 de una vuelta, las queries reales dejan sanado el 99.2 % de los recientes: vale.
- **Cómo quedan sanados en la última medida:** `z:own:p95`, 47 937 cubiertos, 942 063 agotados y 0 sin cubrir, con 5.09 aristas por sanado y 260 258 sanados sin ninguna; `z:own:80`, 99 323 cubiertos, 890 677 agotados y 0 sin cubrir, con 5.49 aristas por sanado y 236 094 sanados sin ninguna; `z:own:160`, 109 019 cubiertos, 880 980 agotados y 1 sin cubrir, con 5.41 aristas por sanado y 242 925 sanados sin ninguna; `z:queries`, 0 cubiertos, 0 agotados y 0 sin cubrir, con 0.00 aristas por sanado y 0 sanados sin ninguna; `z:boot+own:p95`, 666 339 cubiertos, 323 652 agotados y 9 sin cubrir, con 9.36 aristas por sanado y 42 483 sanados sin ninguna; `z:boot+own:80`, 847 542 cubiertos, 142 453 agotados y 5 sin cubrir, con 9.48 aristas por sanado y 40 966 sanados sin ninguna; `z:boot+own:160`, 905 930 cubiertos, 84 065 agotados y 5 sin cubrir, con 9.53 aristas por sanado y 40 630 sanados sin ninguna; `z:boot+own:80:wide`, 840 434 cubiertos, 30 753 agotados y 0 sin cubrir, con 9.96 aristas por sanado y 25 670 sanados sin ninguna; `z:boot+queries`, 745 103 cubiertos, 243 784 agotados y 0 sin cubrir, con 9.43 aristas por sanado y 40 489 sanados sin ninguna.
- **Cortadas:** C. las queries reales, cortada por estancamiento, con la calidad fuera, en q200, con 0.003 ms de CPU de sanar por reciente; B. un arranque por centroide y después búsquedas propias, ef 80, regla de cobertura ancha (64 postings, 16 sin cruzar, 16 bloques), cortada por coste, con la calidad fuera, en 9.4 ms, con 17.427 ms de CPU de sanar por reciente.

##### 1M: el punto cero (1 000 queries; nada se sana)

| estado | aristas | avisos | 0.95 | 0.99 | recall con ef 10, 20, 40, 80, 160 y 320 | recall más alto | latencia estimada en caliente, a 0.95 y a 0.99 | en frío |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| el índice de hoy | 8 873 952 | 0 | ef 20, 18.51 cargas | ef 154, 69.60 cargas | 0.9185, 0.9503, 0.9711, 0.9812, 0.9901, 0.9941 | 0.9989, con ef 2048 y 447.12 cargas | 1.29 ms y 4.31 ms; al recall más alto, 26.58 ms | 4.49 ms y 10.77 ms; al recall más alto, 57.21 ms |
| sin ninguna arista ni aviso | 0 | 0 | no llega | no llega | 0.4122, 0.4122, 0.4122, 0.4122, 0.4122, 0.4122 | 0.4122, con ef 10 y 1.00 cargas | no llega y no llega; al recall más alto, 0.26 ms | no llega y no llega; al recall más alto, 2.33 ms |
| el 5 % reciente solo con lista provisional y avisos | 8 940 575 | 775 204 | ef 22, 19.16 cargas | ef 154, 69.53 cargas | 0.9191, 0.9479, 0.9704, 0.9806, 0.9901, 0.9942 | 0.9993, con ef 2048 y 447.12 cargas | 1.33 ms y 4.30 ms; al recall más alto, 26.58 ms | 4.57 ms y 10.76 ms; al recall más alto, 57.21 ms |
| el 5 % reciente sin lista ni avisos | 8 165 371 | 0 | ef 24, 20.09 cargas | ef 234, 90.19 cargas | 0.9127, 0.9440, 0.9661, 0.9776, 0.9872, 0.9919 | 0.9989, con ef 2048 y 436.80 cargas | 1.39 ms y 5.52 ms; al recall más alto, 25.97 ms | 4.68 ms y 13.30 ms; al recall más alto, 55.94 ms |
| el 10 % reciente solo con lista provisional y avisos | 9 028 756 | 1 552 714 | ef 22, 19.30 cargas | ef 168, 73.71 cargas | 0.9176, 0.9474, 0.9701, 0.9802, 0.9899, 0.9939 | 0.9993, con ef 2048 y 446.80 cargas | 1.34 ms y 4.55 ms; al recall más alto, 26.56 ms | 4.58 ms y 11.28 ms; al recall más alto, 57.17 ms |
| el 10 % reciente sin lista ni avisos | 7 476 042 | 0 | ef 29, 21.92 cargas | ef 308, 106.65 cargas | 0.9034, 0.9364, 0.9604, 0.9731, 0.9843, 0.9903 | 0.9987, con ef 2048 y 425.99 cargas | 1.49 ms y 6.49 ms; al recall más alto, 25.33 ms | 4.91 ms y 15.33 ms; al recall más alto, 54.61 ms |

La latencia estimada es una recta por dos puntos medidos del índice crecido: en caliente, 0.20 ms más 0.059; en frío, 2.21 ms más 0.123 por carga. Fuera del tramo de cargas de esos dos puntos es una extrapolación.

