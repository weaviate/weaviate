**10M: 10 000 000 vectores, 40 284 postings, 1000 queries. El índice de hoy, en la misma corrida: 19.53 cargas a 0.95 y 62.90 a 0.99.**

##### 10M: las curvas, punto a punto

K* es un punto parcial, medido donde la corrida se cortó dentro de la etapa. La CPU es la de los cruces, acumulada desde el principio, por vector por conectar.

**desde cero, solo cercanas, prefiltro, G = 8**: 10 000 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.250 | 1.380 | 0.03 | 199.75 | +922.9 % | no llega | – | 6 % | 0 % | – | 4.3 min |
| 32 | 0.532 | 1.662 | 0.08 | 102.12 | +423.0 % | no llega | – | 12 % | 56 % | – | 9.2 min |
| 64 | 1.091 | 2.221 | 0.17 | 60.14 | +208.0 % | 551.07 | +776.2 % | 24 % | 81 % | – | 18.9 min |
| 128 | 2.211 | 3.341 | 0.34 | 37.51 | +92.1 % | 404.58 | +543.3 % | 49 % | 94 % | – | 38.3 min |
| 256 | 4.476 | 5.606 | 0.69 | 26.76 | +37.0 % | 179.54 | +185.4 % | 100 % | 100 % | – | 77.5 min |

**el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8**: 500 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.323 | 1.453 | 0.65 | 20.43 | +4.6 % | 76.14 | +21.1 % | 5 % | – | 0 % | 17 s |
| 32 | 0.698 | 1.828 | 1.54 | 19.96 | +2.2 % | 69.73 | +10.9 % | 12 % | – | 57 % | 37 s |
| 64 | 1.444 | 2.574 | 3.28 | 19.97 | +2.3 % | 67.65 | +7.6 % | 24 % | – | 76 % | 78 s |
| 128 | 2.924 | 4.054 | 6.77 | 19.99 | +2.4 % | 65.31 | +3.8 % | 49 % | – | 97 % | 2.6 min |
| 256 | 5.908 | 7.038 | 13.79 | 20.42 | +4.6 % | 64.98 | +3.3 % | 100 % | – | 100 % | 5.3 min |

**el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8**: 1 000 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.312 | 1.442 | 0.33 | 22.13 | +13.3 % | 101.11 | +60.8 % | 6 % | 0 % | 0 % | 33 s |
| 32 | 0.670 | 1.800 | 0.77 | 21.44 | +9.8 % | 90.86 | +44.5 % | 12 % | 31 % | 31 % | 70 s |
| 64 | 1.378 | 2.508 | 1.64 | 20.44 | +4.7 % | 74.96 | +19.2 % | 24 % | 77 % | 78 % | 2.4 min |
| 128 | 2.797 | 3.927 | 3.38 | 20.50 | +5.0 % | 68.50 | +8.9 % | 49 % | 74 % | 97 % | 5.0 min |
| 256 | 5.666 | 6.796 | 6.90 | 19.93 | +2.1 % | 67.63 | +7.5 % | 100 % | 100 % | 100 % | 10.0 min |

**desde cero, solo cercanas, núcleo de hoy, G = 8**: 10 000 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 256, con 2 405 416 de sus 3 568 425 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.305 | 1.435 | 0.03 | 207.39 | +962.0 % | no llega | – | 7 % | 0 % | – | 5.2 min |
| 32 | 0.651 | 1.781 | 0.08 | 105.02 | +437.8 % | no llega | – | 14 % | 57 % | – | 11.2 min |
| 64 | 1.338 | 2.468 | 0.17 | 60.41 | +209.4 % | 546.09 | +768.2 % | 29 % | 82 % | – | 23.1 min |
| 128 | 2.720 | 3.850 | 0.34 | 37.52 | +92.1 % | 398.86 | +534.2 % | 59 % | 95 % | – | 47.0 min |
| 256* | 4.645 | 5.775 | 0.57 | 28.38 | +45.3 % | 236.88 | +276.6 % | 100 % | 100 % | – | 80.2 min |

**desde cero, solo cercanas, prefiltro, G = 16**: 10 000 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.219 | 1.349 | 0.03 | 201.71 | +932.9 % | no llega | – | 6 % | 0 % | – | 3.8 min |
| 32 | 0.475 | 1.605 | 0.07 | 102.67 | +425.8 % | no llega | – | 12 % | 57 % | – | 8.3 min |
| 64 | 0.974 | 2.104 | 0.14 | 61.38 | +214.3 % | 543.54 | +764.2 % | 25 % | 80 % | – | 17.0 min |
| 128 | 1.966 | 3.096 | 0.29 | 37.52 | +92.2 % | 404.79 | +543.6 % | 50 % | 94 % | – | 34.3 min |
| 256 | 3.956 | 5.086 | 0.58 | 26.76 | +37.0 % | 179.51 | +185.4 % | 100 % | 100 % | – | 69.3 min |

**el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16**: 500 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.287 | 1.417 | 0.52 | 20.42 | +4.6 % | 76.52 | +21.7 % | 6 % | – | 0 % | 15 s |
| 32 | 0.626 | 1.756 | 1.30 | 20.45 | +4.7 % | 69.72 | +10.8 % | 12 % | – | 59 % | 33 s |
| 64 | 1.282 | 2.412 | 2.77 | 20.53 | +5.1 % | 67.65 | +7.6 % | 25 % | – | 76 % | 69 s |
| 128 | 2.574 | 3.704 | 5.65 | 20.02 | +2.5 % | 65.76 | +4.5 % | 50 % | – | 93 % | 2.4 min |
| 256 | 5.182 | 6.312 | 11.42 | 20.45 | +4.7 % | 64.92 | +3.2 % | 100 % | – | 100 % | 4.8 min |

**el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16**: 1 000 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 256, con 2 993 864 de sus 3 568 425 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.276 | 1.406 | 0.26 | 21.48 | +10.0 % | 103.00 | +63.8 % | 6 % | 0 % | 0 % | 29 s |
| 32 | 0.605 | 1.735 | 0.65 | 21.44 | +9.8 % | 90.90 | +44.5 % | 13 % | 5 % | 35 % | 64 s |
| 64 | 1.240 | 2.370 | 1.38 | 20.49 | +4.9 % | 75.46 | +20.0 % | 27 % | 106 % | 80 % | 2.2 min |
| 128 | 2.500 | 3.630 | 2.83 | 20.51 | +5.0 % | 68.88 | +9.5 % | 54 % | 104 % | 99 % | 4.4 min |
| 256* | 4.643 | 5.773 | 5.12 | 20.55 | +5.2 % | 68.58 | +9.0 % | 100 % | 100 % | 100 % | 8.2 min |

**el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8**: 500 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.287 | 1.417 | 0.65 | 20.41 | +4.5 % | 76.14 | +21.1 % | 6 % | – | 0 % | 15 s |
| 32 | 0.616 | 1.746 | 1.54 | 20.42 | +4.6 % | 68.72 | +9.3 % | 12 % | – | 66 % | 33 s |
| 64 | 1.264 | 2.394 | 3.28 | 20.53 | +5.1 % | 67.52 | +7.4 % | 24 % | – | 77 % | 67 s |
| 128 | 2.555 | 3.685 | 6.77 | 19.95 | +2.2 % | 65.29 | +3.8 % | 50 % | – | 97 % | 2.3 min |
| 256 | 5.160 | 6.290 | 13.79 | 20.44 | +4.7 % | 64.94 | +3.3 % | 100 % | – | 100 % | 4.6 min |

**el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8**: 1 000 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.266 | 1.396 | 0.33 | 21.49 | +10.1 % | 105.54 | +67.8 % | 6 % | 0 % | 0 % | 28 s |
| 32 | 0.569 | 1.699 | 0.77 | 22.08 | +13.0 % | 93.49 | +48.6 % | 12 % | −58 % | 30 % | 60 s |
| 64 | 1.170 | 2.300 | 1.64 | 20.46 | +4.8 % | 81.78 | +30.0 % | 24 % | 104 % | 59 % | 2.1 min |
| 128 | 2.367 | 3.497 | 3.38 | 20.48 | +4.9 % | 68.84 | +9.4 % | 49 % | 101 % | 91 % | 4.2 min |
| 256 | 4.789 | 5.919 | 6.90 | 20.49 | +4.9 % | 65.14 | +3.6 % | 100 % | 100 % | 100 % | 8.5 min |

**desde cero, bloque entero, prefiltro, G = 4, hasta K = 64**: 10 000 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.343 | 1.473 | 0.05 | 177.15 | +807.2 % | no llega | – | 24 % | 0 % | – | 5.9 min |
| 32 | 0.693 | 1.823 | 0.10 | 96.12 | +392.2 % | no llega | – | 50 % | 66 % | – | 12.0 min |
| 64 | 1.400 | 2.530 | 0.20 | 54.16 | +177.4 % | 501.68 | +697.6 % | 100 % | 100 % | – | 24.2 min |

**desde cero, bloque entero, prefiltro, G = 8, hasta K = 64**: 10 000 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.317 | 1.447 | 0.03 | 175.98 | +801.2 % | no llega | – | 23 % | 0 % | – | 5.5 min |
| 32 | 0.659 | 1.789 | 0.07 | 80.69 | +313.2 % | 674.22 | +972.0 % | 49 % | 73 % | – | 11.5 min |
| 64 | 1.357 | 2.487 | 0.14 | 44.97 | +130.3 % | 429.94 | +583.6 % | 100 % | 100 % | – | 23.7 min |

**desde cero, bloque entero, prefiltro, G = 16, hasta K = 64**: 10 000 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.299 | 1.429 | 0.03 | 156.51 | +701.5 % | no llega | – | 21 % | 0 % | – | 5.2 min |
| 32 | 0.648 | 1.778 | 0.06 | 78.76 | +303.3 % | 629.91 | +901.5 % | 46 % | 68 % | – | 11.4 min |
| 64 | 1.406 | 2.536 | 0.12 | 42.84 | +119.4 % | 373.24 | +493.4 % | 100 % | 100 % | – | 24.7 min |

**desde cero, bloque entero, prefiltro, G = 32, hasta K = 64**: 10 000 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.299 | 1.429 | 0.03 | 161.32 | +726.1 % | no llega | – | 20 % | 0 % | – | 5.2 min |
| 32 | 0.648 | 1.778 | 0.06 | 81.19 | +315.8 % | 622.31 | +889.4 % | 43 % | 67 % | – | 11.4 min |
| 64 | 1.515 | 2.645 | 0.11 | 41.52 | +112.6 % | 372.03 | +491.5 % | 100 % | 100 % | – | 27.0 min |

##### 10M: tiempo estimado en esta máquina

La inserción va con 8 llamadores a 5 244 inserts por segundo (la llegada, 1.13 ms de CPU, por 1.35). Cada tiempo de los cruces lleva delante la inserción. «a → b» es del punto medido anterior al primero que cumple; «<» es que ya cumple el primer punto medido; «>» es que la corrida acabó sin cumplirlo.

| configuración | insertado | a un 20 % de hoy: K | 1 trabajador | 4 | 8 | a un 10 %: K | 1 | 4 | 8 | asentado (K = 256): 1 | 4 | 8 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, prefiltro, G = 8 | 31.8 min | no llega (hasta K = 256) | > 13.0 h | > 3.6 h | > 2.1 h | no llega (hasta K = 256) | > 13.0 h | > 3.6 h | > 2.1 h | 13.0 h | 3.6 h | 2.1 h |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 95 s | 16 → 32 | 4.3 min → 7.4 min | 2.3 min → 3.1 min | 116 s → 2.3 min | 32 → 64 | 7.4 min → 13.7 min | 3.1 min → 4.6 min | 2.3 min → 3.1 min | 51.0 min | 14.0 min | 7.9 min |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 3.2 min | 32 → 64 | 14.4 min → 26.2 min | 6.0 min → 8.9 min | 4.6 min → 6.1 min | 64 → 128 | 26.2 min → 49.8 min | 8.9 min → 14.9 min | 6.1 min → 9.1 min | 97.8 min | 26.9 min | 15.1 min |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 31.8 min | no llega (hasta K = 256*) | > 13.4 h | > 3.8 h | > 2.1 h | no llega (hasta K = 256*) | > 13.4 h | > 3.8 h | > 2.1 h | > 13.4 h (K = 256*) | > 3.8 h (K = 256*) | > 2.1 h (K = 256*) |
| desde cero, solo cercanas, prefiltro, G = 16 | 31.8 min | no llega (hasta K = 256) | > 11.5 h | > 3.3 h | > 114.4 min | no llega (hasta K = 256) | > 11.5 h | > 3.3 h | > 114.4 min | 11.5 h | 3.3 h | 114.4 min |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 95 s | 16 → 32 | 4.0 min → 6.8 min | 2.2 min → 2.9 min | 114 s → 2.3 min | 32 → 64 | 6.8 min → 12.3 min | 2.9 min → 4.3 min | 2.3 min → 3.0 min | 44.9 min | 12.6 min | 7.2 min |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 3.2 min | 32 → 64 | 13.3 min → 23.9 min | 5.7 min → 8.4 min | 4.5 min → 5.8 min | 64 → 128 | 23.9 min → 44.9 min | 8.4 min → 13.7 min | 5.8 min → 8.5 min | > 80.7 min (K = 256*) | > 22.7 min (K = 256*) | > 13.0 min (K = 256*) |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 95 s | 16 → 32 | 4.0 min → 6.7 min | 2.2 min → 2.9 min | 114 s → 2.2 min | 16 → 32 | 4.0 min → 6.7 min | 2.2 min → 2.9 min | 114 s → 2.2 min | 44.7 min | 12.5 min | 7.1 min |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 3.2 min | 64 → 128 | 22.7 min → 42.7 min | 8.1 min → 13.1 min | 5.6 min → 8.2 min | 64 → 128 | 22.7 min → 42.7 min | 8.1 min → 13.1 min | 5.6 min → 8.2 min | 83.1 min | 23.3 min | 13.3 min |
| desde cero, bloque entero, prefiltro, G = 4, hasta K = 64 | 31.8 min | no llega (hasta K = 64) | > 4.4 h | > 90.1 min | > 61.0 min | no llega (hasta K = 64) | > 4.4 h | > 90.1 min | > 61.0 min | > 4.4 h (K = 64) | > 90.1 min (K = 64) | > 61.0 min (K = 64) |
| desde cero, bloque entero, prefiltro, G = 8, hasta K = 64 | 31.8 min | no llega (hasta K = 64) | > 4.3 h | > 88.4 min | > 60.1 min | no llega (hasta K = 64) | > 4.3 h | > 88.4 min | > 60.1 min | > 4.3 h (K = 64) | > 88.4 min (K = 64) | > 60.1 min (K = 64) |
| desde cero, bloque entero, prefiltro, G = 16, hasta K = 64 | 31.8 min | no llega (hasta K = 64) | > 4.4 h | > 90.4 min | > 61.1 min | no llega (hasta K = 64) | > 4.4 h | > 90.4 min | > 61.1 min | > 4.4 h (K = 64) | > 90.4 min (K = 64) | > 61.1 min (K = 64) |
| desde cero, bloque entero, prefiltro, G = 32, hasta K = 64 | 31.8 min | no llega (hasta K = 64) | > 4.7 h | > 94.9 min | > 63.4 min | no llega (hasta K = 64) | > 4.7 h | > 94.9 min | > 63.4 min | > 4.7 h (K = 64) | > 94.9 min (K = 64) | > 63.4 min (K = 64) |

| al lado | vectores | HFresh, hasta el último insert | HFresh, hasta vaciar sus colas | el insert de hoy, 8 llamadores |
| --- | --- | --- | --- | --- |
| desde cero | 10 000 000 | 37.5 min | 54.9 min | 8.2 h |
| ráfaga | 1 000 000 | 3.7 min | 5.5 min | 62.1 min |
| ráfaga | 500 000 | 112 s | 2.7 min | 31.0 min |

##### 10M: qué compra el primer cuarto y la primera mitad del trabajo

Leído sobre la recta entre los dos puntos medidos que encierran esa fracción de la CPU de los cruces. La mejora es la bajada de las cargas del primer punto medido (K = 16) al último.

| configuración | trabajo total, ms por vector | cargas a 0.95: primer punto → último | con el 25 % | con el 50 % | cargas a 0.99: primer punto → último | con el 25 % | con el 50 % |
| --- | --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, prefiltro, G = 8 | 4.476 | 199.75 → 26.76 (−86.6 %) | 59.57 cargas: el 81 % de la mejora | 37.38 cargas: el 94 % de la mejora | algún extremo no llega | – | – |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 5.908 | 20.43 → 20.42 (−0.1 %) | sin mejora que repartir | sin mejora que repartir | 76.14 → 64.98 (−14.6 %) | 67.60 cargas: el 77 % de la mejora | 65.31 cargas: el 97 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 5.666 | 22.13 → 19.93 (−9.9 %) | 20.45 cargas: el 77 % de la mejora | 20.50 cargas: el 74 % de la mejora | 101.11 → 67.63 (−33.1 %) | 74.79 cargas: el 79 % de la mejora | 68.49 cargas: el 97 % de la mejora |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 4.645 | 207.39 → 28.38 (−86.3 %) | 71.90 cargas: el 76 % de la mejora | 44.11 cargas: el 91 % de la mejora | algún extremo no llega | – | – |
| desde cero, solo cercanas, prefiltro, G = 16 | 3.956 | 201.71 → 26.76 (−86.7 %) | 61.01 cargas: el 80 % de la mejora | 37.46 cargas: el 94 % de la mejora | algún extremo no llega | – | – |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 5.182 | 20.42 → 20.45 (+0.1 %) | sin mejora que repartir | sin mejora que repartir | 76.52 → 64.92 (−15.2 %) | 67.63 cargas: el 77 % de la mejora | 65.75 cargas: el 93 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 4.643 | 21.48 → 20.55 (−4.3 %) | 20.61 cargas: el 94 % de la mejora | 20.51 cargas: el 104 % de la mejora | 103.00 → 68.58 (−33.4 %) | 77.38 cargas: el 74 % de la mejora | 69.81 cargas: el 96 % de la mejora |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 5.160 | 20.41 → 20.44 (+0.2 %) | sin mejora que repartir | sin mejora que repartir | 76.14 → 64.94 (−14.7 %) | 67.47 cargas: el 77 % de la mejora | 65.28 cargas: el 97 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 4.789 | 21.49 → 20.49 (−4.7 %) | 20.46 cargas: el 104 % de la mejora | 20.48 cargas: el 101 % de la mejora | 105.54 → 65.14 (−38.3 %) | 81.49 cargas: el 60 % de la mejora | 68.79 cargas: el 91 % de la mejora |
| desde cero, bloque entero, prefiltro, G = 4, hasta K = 64 | 1.400 | 177.15 → 54.16 (−69.4 %) | 175.53 cargas: el 1 % de la mejora | 95.73 cargas: el 66 % de la mejora | algún extremo no llega | – | – |
| desde cero, bloque entero, prefiltro, G = 8, hasta K = 64 | 1.357 | 175.98 → 44.97 (−74.4 %) | 169.82 cargas: el 5 % de la mejora | 79.67 cargas: el 74 % de la mejora | algún extremo no llega | – | – |
| desde cero, bloque entero, prefiltro, G = 16, hasta K = 64 | 1.406 | 156.51 → 42.84 (−72.6 %) | 144.74 cargas: el 10 % de la mejora | 76.13 cargas: el 71 % de la mejora | algún extremo no llega | – | – |
| desde cero, bloque entero, prefiltro, G = 32, hasta K = 64 | 1.515 | 161.32 → 41.52 (−74.3 %) | 143.04 cargas: el 15 % de la mejora | 76.20 cargas: el 71 % de la mejora | algún extremo no llega | – | – |

##### 10M: aristas que cambia cada etapa, por cada cien vectores de las parejas cruzadas

Las parejas cuyo vecino cae en la banda de la etapa (del 17 al 32 en K = 32, y así), las de la semilla y las cercanas juntas; entre paréntesis, la parte de esos cruces que cambia alguna arista. Las parejas lejanas del bloque entero van aparte, en el barrido de G.

| configuración | K = 16 | 32 | 64 | 128 | 256 | primera etapa por debajo de 1 |
| --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, prefiltro, G = 8 | 170.53 (100 %) | 15.51 (99 %) | 6.19 (96 %) | 2.36 (87 %) | 0.87 (66 %) | K = 256 |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 6.70 (97 %) | 1.12 (83 %) | 0.48 (61 %) | 0.20 (37 %) | 0.08 (19 %) | K = 64 |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 13.40 (99 %) | 2.17 (92 %) | 0.93 (77 %) | 0.38 (53 %) | 0.15 (29 %) | K = 64 |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 132.54 (100 %) | 15.19 (99 %) | 6.10 (96 %) | 2.34 (87 %) | 0.94 (70 %)* | K = 256 |
| desde cero, solo cercanas, prefiltro, G = 16 | 173.18 (100 %) | 15.74 (99 %) | 6.24 (97 %) | 2.38 (87 %) | 0.87 (66 %) | K = 256 |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 6.52 (97 %) | 1.12 (83 %) | 0.48 (61 %) | 0.20 (37 %) | 0.08 (19 %) | K = 64 |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 13.09 (99 %) | 2.18 (92 %) | 0.93 (77 %) | 0.38 (53 %) | 0.15 (31 %)* | K = 64 |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 8.88 (97 %) | 1.13 (83 %) | 0.49 (61 %) | 0.20 (37 %) | 0.08 (19 %) | K = 64 |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 17.73 (99 %) | 2.19 (92 %) | 0.93 (77 %) | 0.38 (53 %) | 0.15 (29 %) | K = 64 |
| desde cero, bloque entero, prefiltro, G = 4, hasta K = 64 | 166.43 (100 %) | 14.48 (99 %) | 5.82 (96 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, prefiltro, G = 8, hasta K = 64 | 162.96 (100 %) | 14.03 (99 %) | 5.61 (96 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, prefiltro, G = 16, hasta K = 64 | 159.88 (100 %) | 14.01 (99 %) | 5.48 (95 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, prefiltro, G = 32, hasta K = 64 | 157.37 (100 %) | 14.02 (99 %) | 5.41 (95 %) | – | – | ninguna de las medidas |

