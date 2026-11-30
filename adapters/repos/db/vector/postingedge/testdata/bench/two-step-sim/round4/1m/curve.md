**1M: 990 000 vectores, 4 107 postings, 1000 queries. El índice de hoy, en la misma corrida: 18.51 cargas a 0.95 y 69.60 a 0.99.**

##### 1M: las curvas, punto a punto

K* es un punto parcial, medido donde la corrida se cortó dentro de la etapa. La CPU es la de los cruces, acumulada desde el principio, por vector por conectar.

**desde cero, solo cercanas, núcleo de hoy, G = 8**: 990 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 128, con 175 329 de sus 191 437 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.460 | 1.150 | 0.03 | 67.15 | +262.7 % | 352.26 | +406.1 % | 11 % | 0 % | 0 % | 50 s |
| 32 | 0.981 | 1.671 | 0.08 | 40.72 | +119.9 % | 259.09 | +272.2 % | 24 % | 59 % | 39 % | 107 s |
| 64 | 2.039 | 2.729 | 0.18 | 26.86 | +45.1 % | 162.17 | +133.0 % | 51 % | 90 % | 80 % | 3.7 min |
| 128* | 4.007 | 4.697 | 0.34 | 22.33 | +20.6 % | 115.44 | +65.8 % | 100 % | 100 % | 100 % | 7.2 min |

**desde cero, solo cercanas, núcleo de hoy, G = 16**: 990 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 256, con 39 178 de sus 382 957 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.384 | 1.074 | 0.03 | 67.19 | +262.9 % | 352.09 | +405.8 % | 10 % | 0 % | 0 % | 43 s |
| 32 | 0.859 | 1.549 | 0.07 | 40.73 | +120.0 % | 258.47 | +271.3 % | 21 % | 58 % | 38 % | 98 s |
| 64 | 1.805 | 2.495 | 0.15 | 26.88 | +45.2 % | 162.17 | +133.0 % | 45 % | 89 % | 76 % | 3.5 min |
| 128 | 3.680 | 4.370 | 0.30 | 21.84 | +18.0 % | 114.21 | +64.1 % | 92 % | 100 % | 95 % | 7.0 min |
| 256* | 4.012 | 4.702 | 0.32 | 21.84 | +18.0 % | 102.85 | +47.8 % | 100 % | 100 % | 100 % | 7.6 min |

**desde cero, solo cercanas, prefiltro, G = 8**: 990 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 256, con 117 744 de sus 382 957 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.326 | 1.016 | 0.03 | 67.99 | +267.2 % | 349.46 | +402.1 % | 8 % | 0 % | 0 % | 35 s |
| 32 | 0.698 | 1.388 | 0.08 | 40.77 | +120.2 % | 259.65 | +273.0 % | 17 % | 59 % | 36 % | 76 s |
| 64 | 1.460 | 2.150 | 0.18 | 26.88 | +45.2 % | 162.15 | +133.0 % | 36 % | 89 % | 74 % | 2.6 min |
| 128 | 3.009 | 3.699 | 0.36 | 21.87 | +18.1 % | 114.23 | +64.1 % | 75 % | 99 % | 93 % | 5.4 min |
| 256* | 4.006 | 4.696 | 0.46 | 21.54 | +16.3 % | 96.62 | +38.8 % | 100 % | 100 % | 100 % | 7.1 min |

**el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8**: 49 500 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.460 | 1.150 | 0.69 | 19.90 | +7.5 % | 75.70 | +8.8 % | 5 % | 0 % | 0 % | 3 s |
| 32 | 1.007 | 1.697 | 1.61 | 19.31 | +4.3 % | 71.64 | +2.9 % | 11 % | 57 % | 49 % | 6 s |
| 64 | 2.117 | 2.807 | 3.49 | 19.33 | +4.4 % | 70.77 | +1.7 % | 24 % | 55 % | 59 % | 12 s |
| 128 | 4.356 | 5.046 | 7.24 | 18.80 | +1.6 % | 70.28 | +1.0 % | 50 % | 105 % | 65 % | 24 s |
| 256 | 8.778 | 9.468 | 14.59 | 18.86 | +1.9 % | 67.35 | −3.2 % | 100 % | 100 % | 100 % | 48 s |

**el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8**: 99 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.450 | 1.140 | 0.34 | 19.77 | +6.8 % | 85.42 | +22.7 % | 5 % | – | 0 % | 5 s |
| 32 | 0.977 | 1.667 | 0.81 | 19.80 | +6.9 % | 77.83 | +11.8 % | 11 % | – | 41 % | 11 s |
| 64 | 2.051 | 2.741 | 1.75 | 19.28 | +4.2 % | 75.40 | +8.3 % | 24 % | – | 55 % | 22 s |
| 128 | 4.223 | 4.913 | 3.62 | 19.35 | +4.5 % | 70.05 | +0.6 % | 50 % | – | 84 % | 46 s |
| 256 | 8.528 | 9.218 | 7.29 | 19.40 | +4.8 % | 67.05 | −3.7 % | 100 % | – | 100 % | 92 s |

**el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16**: 49 500 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.394 | 1.084 | 0.53 | 19.88 | +7.4 % | 74.12 | +6.5 % | 5 % | 0 % | 0 % | 2 s |
| 32 | 0.885 | 1.575 | 1.34 | 19.32 | +4.3 % | 70.08 | +0.7 % | 12 % | 55 % | 59 % | 5 s |
| 64 | 1.862 | 2.552 | 2.93 | 19.33 | +4.4 % | 70.19 | +0.8 % | 24 % | 54 % | 57 % | 11 s |
| 128 | 3.819 | 4.509 | 6.02 | 18.82 | +1.6 % | 69.32 | −0.4 % | 50 % | 105 % | 70 % | 22 s |
| 256 | 7.631 | 8.321 | 11.96 | 18.86 | +1.9 % | 67.29 | −3.3 % | 100 % | 100 % | 100 % | 44 s |

**el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16**: 99 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.386 | 1.076 | 0.27 | 19.69 | +6.4 % | 84.34 | +21.2 % | 5 % | – | 0 % | 4 s |
| 32 | 0.863 | 1.553 | 0.67 | 19.78 | +6.8 % | 76.82 | +10.4 % | 12 % | – | 43 % | 10 s |
| 64 | 1.813 | 2.503 | 1.46 | 19.29 | +4.2 % | 75.20 | +8.0 % | 25 % | – | 53 % | 21 s |
| 128 | 3.707 | 4.397 | 3.01 | 19.36 | +4.6 % | 69.44 | −0.2 % | 50 % | – | 86 % | 43 s |
| 256 | 7.387 | 8.077 | 5.98 | 19.36 | +4.6 % | 67.04 | −3.7 % | 100 % | – | 100 % | 86 s |

**el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8**: 49 500 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.354 | 1.044 | 0.69 | 19.90 | +7.5 % | 75.67 | +8.7 % | 5 % | 0 % | 0 % | 2 s |
| 32 | 0.764 | 1.454 | 1.61 | 19.30 | +4.2 % | 71.64 | +2.9 % | 11 % | 58 % | 48 % | 4 s |
| 64 | 1.590 | 2.280 | 3.49 | 19.32 | +4.3 % | 70.77 | +1.7 % | 24 % | 56 % | 59 % | 9 s |
| 128 | 3.318 | 4.008 | 7.24 | 18.80 | +1.6 % | 70.25 | +0.9 % | 49 % | 105 % | 65 % | 19 s |
| 256 | 6.743 | 7.433 | 14.59 | 18.86 | +1.8 % | 67.34 | −3.2 % | 100 % | 100 % | 100 % | 38 s |

**el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8**: 99 000 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.348 | 1.038 | 0.34 | 20.21 | +9.1 % | 85.40 | +22.7 % | 5 % | 0 % | 0 % | 4 s |
| 32 | 0.743 | 1.433 | 0.81 | 19.77 | +6.8 % | 77.85 | +11.8 % | 12 % | 51 % | 41 % | 8 s |
| 64 | 1.547 | 2.237 | 1.75 | 19.28 | +4.1 % | 75.42 | +8.4 % | 24 % | 108 % | 54 % | 17 s |
| 128 | 3.173 | 3.863 | 3.62 | 19.31 | +4.3 % | 70.02 | +0.6 % | 50 % | 104 % | 84 % | 35 s |
| 256 | 6.405 | 7.095 | 7.29 | 19.35 | +4.5 % | 67.05 | −3.7 % | 100 % | 100 % | 100 % | 70 s |

**el 5 % reciente, todos contra todos, solo cercanas, núcleo de hoy, G = 8** (referencia, fuera de la puerta): 49 500 vectores por conectar; completa hasta K = 256.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 8.784 | 9.474 | 0.69 | 19.94 | +7.7 % | 79.25 | +13.9 % | 5 % | 0 % | 0 % | 47 s |
| 32 | 19.199 | 19.889 | 1.61 | 19.88 | +7.4 % | 75.27 | +8.1 % | 11 % | 10 % | 39 % | 104 s |
| 64 | 40.357 | 41.047 | 3.49 | 19.42 | +4.9 % | 73.18 | +5.1 % | 24 % | 94 % | 59 % | 3.6 min |
| 128 | 83.012 | 83.702 | 7.24 | 18.82 | +1.7 % | 70.78 | +1.7 % | 50 % | 204 % | 82 % | 7.5 min |
| 256 | 167.339 | 168.029 | 14.59 | 19.39 | +4.7 % | 68.94 | −1.0 % | 100 % | 100 % | 100 % | 15.0 min |

**desde cero, bloque entero, núcleo de hoy, G = 4, hasta K = 64**: 990 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.600 | 1.290 | 0.05 | 61.91 | +234.4 % | 318.38 | +357.4 % | 24 % | 0 % | 0 % | 64 s |
| 32 | 1.227 | 1.917 | 0.10 | 38.62 | +108.6 % | 239.90 | +244.7 % | 48 % | 64 % | 49 % | 2.2 min |
| 64 | 2.539 | 3.229 | 0.21 | 25.23 | +36.3 % | 157.79 | +126.7 % | 100 % | 100 % | 100 % | 4.5 min |

**desde cero, bloque entero, núcleo de hoy, G = 8, hasta K = 64**: 990 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.543 | 1.233 | 0.03 | 55.81 | +201.4 % | 312.92 | +349.6 % | 22 % | 0 % | 0 % | 59 s |
| 32 | 1.146 | 1.836 | 0.07 | 35.65 | +92.5 % | 211.82 | +204.3 % | 47 % | 65 % | 61 % | 2.1 min |
| 64 | 2.412 | 3.102 | 0.16 | 24.85 | +34.2 % | 146.30 | +110.2 % | 100 % | 100 % | 100 % | 4.4 min |

**desde cero, bloque entero, núcleo de hoy, G = 16, hasta K = 64**: 990 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.506 | 1.196 | 0.03 | 54.92 | +196.7 % | 316.96 | +355.4 % | 21 % | 0 % | 0 % | 59 s |
| 32 | 1.124 | 1.814 | 0.06 | 33.39 | +80.3 % | 194.92 | +180.0 % | 46 % | 68 % | 66 % | 2.3 min |
| 64 | 2.461 | 3.151 | 0.13 | 23.05 | +24.5 % | 131.05 | +88.3 % | 100 % | 100 % | 100 % | 5.0 min |

**desde cero, bloque entero, núcleo de hoy, G = 32, hasta K = 64**: 990 000 vectores por conectar; completa hasta K = 64.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.510 | 1.200 | 0.03 | 53.46 | +188.8 % | 311.53 | +347.6 % | 20 % | 0 % | 0 % | 58 s |
| 32 | 1.122 | 1.812 | 0.06 | 32.94 | +77.9 % | 194.19 | +179.0 % | 43 % | 68 % | 63 % | 2.2 min |
| 64 | 2.605 | 3.295 | 0.12 | 23.11 | +24.8 % | 125.19 | +79.9 % | 100 % | 100 % | 100 % | 5.8 min |

**desde cero, bloque entero, núcleo de hoy, G = 8**: 990 000 vectores por conectar; cortada por coste, la CPU, dentro de la etapa K = 128, con 97 355 de sus 154 557 parejas cruzadas.

| K | CPU de los cruces, ms | con la llegada | postings cargados | 0.95: cargas | frente a hoy | 0.99: cargas | frente a hoy | del trabajo | de la mejora a 0.95 | a 0.99 | reloj con 10 hilos |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | 0.549 | 1.239 | 0.03 | 55.81 | +201.4 % | 312.92 | +349.6 % | 14 % | 0 % | 0 % | 59 s |
| 32 | 1.152 | 1.842 | 0.07 | 35.65 | +92.5 % | 211.82 | +204.3 % | 29 % | 60 % | 50 % | 2.1 min |
| 64 | 2.413 | 3.103 | 0.16 | 24.85 | +34.2 % | 146.30 | +110.2 % | 60 % | 91 % | 82 % | 4.4 min |
| 128* | 4.007 | 4.697 | 0.25 | 21.95 | +18.6 % | 110.89 | +59.3 % | 100 % | 100 % | 100 % | 7.2 min |

##### 1M: tiempo estimado en esta máquina

La inserción va con 8 llamadores a 9 058 inserts por segundo (la llegada, 0.69 ms de CPU, por 1.28). Cada tiempo de los cruces lleva delante la inserción. «a → b» es del punto medido anterior al primero que cumple; «<» es que ya cumple el primer punto medido; «>» es que la corrida acabó sin cumplirlo.

| configuración | insertado | a un 20 % de hoy: K | 1 trabajador | 4 | 8 | a un 10 %: K | 1 | 4 | 8 | asentado (K = 256): 1 | 4 | 8 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 109 s | no llega (hasta K = 128*) | > 67.9 min | > 18.4 min | > 10.1 min | no llega (hasta K = 128*) | > 67.9 min | > 18.4 min | > 10.1 min | > 67.9 min (K = 128*) | > 18.4 min (K = 128*) | > 10.1 min (K = 128*) |
| desde cero, solo cercanas, núcleo de hoy, G = 16 | 109 s | no llega (hasta K = 256*) | > 68.0 min | > 18.4 min | > 10.1 min | no llega (hasta K = 256*) | > 68.0 min | > 18.4 min | > 10.1 min | > 68.0 min (K = 256*) | > 18.4 min (K = 256*) | > 10.1 min (K = 256*) |
| desde cero, solo cercanas, prefiltro, G = 8 | 109 s | no llega (hasta K = 256*) | > 67.9 min | > 18.4 min | > 10.1 min | no llega (hasta K = 256*) | > 67.9 min | > 18.4 min | > 10.1 min | > 67.9 min (K = 256*) | > 18.4 min (K = 256*) | > 10.1 min (K = 256*) |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 5 s | 16 | < 28 s | < 11 s | < 8 s | 16 | < 28 s | < 11 s | < 8 s | 7.3 min | 115 s | 61 s |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 11 s | 16 → 32 | 55 s → 108 s | 22 s → 35 s | 17 s → 23 s | 32 → 64 | 108 s → 3.6 min | 35 s → 62 s | 23 s → 36 s | 14.3 min | 3.7 min | 117 s |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 5 s | 16 | < 25 s | < 10 s | < 8 s | 16 | < 25 s | < 10 s | < 8 s | 6.4 min | 101 s | 54 s |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 11 s | 16 → 32 | 49 s → 96 s | 21 s → 32 s | 16 s → 22 s | 32 → 64 | 96 s → 3.2 min | 32 s → 56 s | 22 s → 34 s | 12.4 min | 3.2 min | 103 s |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 5 s | 16 | < 23 s | < 10 s | < 8 s | 16 | < 23 s | < 10 s | < 8 s | 5.7 min | 90 s | 48 s |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 11 s | 16 → 32 | 45 s → 85 s | 20 s → 29 s | 15 s → 20 s | 32 → 64 | 85 s → 2.7 min | 29 s → 49 s | 20 s → 30 s | 10.8 min | 2.8 min | 91 s |
| el 5 % reciente, todos contra todos, solo cercanas, núcleo de hoy, G = 8 (referencia) | 5 s | 16 | < 7.3 min | < 114 s | < 60 s | 16 → 32 | 7.3 min → 15.9 min | 114 s → 4.1 min | 60 s → 2.1 min | 2.3 h | 34.6 min | 17.4 min |
| desde cero, bloque entero, núcleo de hoy, G = 4, hasta K = 64 | 109 s | no llega (hasta K = 64) | > 43.7 min | > 12.3 min | > 7.1 min | no llega (hasta K = 64) | > 43.7 min | > 12.3 min | > 7.1 min | > 43.7 min (K = 64) | > 12.3 min (K = 64) | > 7.1 min (K = 64) |
| desde cero, bloque entero, núcleo de hoy, G = 8, hasta K = 64 | 109 s | no llega (hasta K = 64) | > 41.6 min | > 11.8 min | > 6.8 min | no llega (hasta K = 64) | > 41.6 min | > 11.8 min | > 6.8 min | > 41.6 min (K = 64) | > 11.8 min (K = 64) | > 6.8 min (K = 64) |
| desde cero, bloque entero, núcleo de hoy, G = 16, hasta K = 64 | 109 s | no llega (hasta K = 64) | > 42.4 min | > 12.0 min | > 6.9 min | no llega (hasta K = 64) | > 42.4 min | > 12.0 min | > 6.9 min | > 42.4 min (K = 64) | > 12.0 min (K = 64) | > 6.9 min (K = 64) |
| desde cero, bloque entero, núcleo de hoy, G = 32, hasta K = 64 | 109 s | no llega (hasta K = 64) | > 44.8 min | > 12.6 min | > 7.2 min | no llega (hasta K = 64) | > 44.8 min | > 12.6 min | > 7.2 min | > 44.8 min (K = 64) | > 12.6 min (K = 64) | > 7.2 min (K = 64) |
| desde cero, bloque entero, núcleo de hoy, G = 8 | 109 s | no llega (hasta K = 128*) | > 67.9 min | > 18.4 min | > 10.1 min | no llega (hasta K = 128*) | > 67.9 min | > 18.4 min | > 10.1 min | > 67.9 min (K = 128*) | > 18.4 min (K = 128*) | > 10.1 min (K = 128*) |

| al lado | vectores | HFresh, hasta el último insert | HFresh, hasta vaciar sus colas | el insert de hoy, 8 llamadores |
| --- | --- | --- | --- | --- |
| desde cero | 990 000 | 2.3 min | 3.3 min | 24.9 min |
| ráfaga | 99 000 | 14 s | 20 s | 2.5 min |
| ráfaga | 49 500 | 7 s | 10 s | 75 s |

##### 1M: qué compra el primer cuarto y la primera mitad del trabajo

Leído sobre la recta entre los dos puntos medidos que encierran esa fracción de la CPU de los cruces. La mejora es la bajada de las cargas del primer punto medido (K = 16) al último.

| configuración | trabajo total, ms por vector | cargas a 0.95: primer punto → último | con el 25 % | con el 50 % | cargas a 0.99: primer punto → último | con el 25 % | con el 50 % |
| --- | --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 4.007 | 67.15 → 22.33 (−66.7 %) | 40.45 cargas: el 60 % de la mejora | 27.33 cargas: el 89 % de la mejora | 352.26 → 115.44 (−67.2 %) | 257.19 cargas: el 40 % de la mejora | 165.44 cargas: el 79 % de la mejora |
| desde cero, solo cercanas, núcleo de hoy, G = 16 | 4.012 | 67.19 → 21.84 (−67.5 %) | 38.62 cargas: el 63 % de la mejora | 26.34 cargas: el 90 % de la mejora | 352.09 → 102.85 (−70.8 %) | 243.81 cargas: el 43 % de la mejora | 157.03 cargas: el 78 % de la mejora |
| desde cero, solo cercanas, prefiltro, G = 8 | 4.006 | 67.99 → 21.54 (−68.3 %) | 35.24 cargas: el 71 % de la mejora | 25.12 cargas: el 92 % de la mejora | 349.46 → 96.62 (−72.4 %) | 220.84 cargas: el 51 % de la mejora | 145.36 cargas: el 81 % de la mejora |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 8.778 | 19.90 → 18.86 (−5.2 %) | 19.31 cargas: el 57 % de la mejora | 18.80 cargas: el 105 % de la mejora | 75.70 → 67.35 (−11.0 %) | 70.76 cargas: el 59 % de la mejora | 70.26 cargas: el 65 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 8.528 | 19.77 → 19.40 (−1.9 %) | sin mejora que repartir | sin mejora que repartir | 85.42 → 67.05 (−21.5 %) | 75.20 cargas: el 56 % de la mejora | 70.02 cargas: el 84 % de la mejora |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 7.631 | 19.88 → 18.86 (−5.1 %) | 19.32 cargas: el 55 % de la mejora | 18.82 cargas: el 105 % de la mejora | 74.12 → 67.29 (−9.2 %) | 70.17 cargas: el 58 % de la mejora | 69.32 cargas: el 70 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 7.387 | 19.69 → 19.36 (−1.7 %) | sin mejora que repartir | sin mejora que repartir | 84.34 → 67.04 (−20.5 %) | 75.10 cargas: el 53 % de la mejora | 69.48 cargas: el 86 % de la mejora |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 6.743 | 19.90 → 18.86 (−5.2 %) | 19.29 cargas: el 59 % de la mejora | 18.80 cargas: el 105 % de la mejora | 75.67 → 67.34 (−11.0 %) | 70.74 cargas: el 59 % de la mejora | 70.20 cargas: el 66 % de la mejora |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 6.405 | 20.21 → 19.35 (−4.2 %) | 19.28 cargas: el 108 % de la mejora | 19.31 cargas: el 104 % de la mejora | 85.40 → 67.05 (−21.5 %) | 75.23 cargas: el 55 % de la mejora | 70.00 cargas: el 84 % de la mejora |
| el 5 % reciente, todos contra todos, solo cercanas, núcleo de hoy, G = 8 (referencia) | 167.339 | 19.94 → 19.39 (−2.7 %) | 19.40 cargas: el 98 % de la mejora | 18.83 cargas: el 203 % de la mejora | 79.25 → 68.94 (−13.0 %) | 73.10 cargas: el 60 % de la mejora | 70.76 cargas: el 82 % de la mejora |
| desde cero, bloque entero, núcleo de hoy, G = 4, hasta K = 64 | 2.539 | 61.91 → 25.23 (−59.3 %) | 60.61 cargas: el 4 % de la mejora | 38.18 cargas: el 65 % de la mejora | 318.38 → 157.79 (−50.4 %) | 313.98 cargas: el 3 % de la mejora | 237.21 cargas: el 51 % de la mejora |
| desde cero, bloque entero, núcleo de hoy, G = 8, hasta K = 64 | 2.412 | 55.81 → 24.85 (−55.5 %) | 53.79 cargas: el 7 % de la mejora | 35.13 cargas: el 67 % de la mejora | 312.92 → 146.30 (−53.2 %) | 302.79 cargas: el 6 % de la mejora | 208.70 cargas: el 63 % de la mejora |
| desde cero, bloque entero, núcleo de hoy, G = 16, hasta K = 64 | 2.461 | 54.92 → 23.05 (−58.0 %) | 51.10 cargas: el 12 % de la mejora | 32.56 cargas: el 70 % de la mejora | 316.96 → 131.05 (−58.7 %) | 295.31 cargas: el 12 % de la mejora | 189.81 cargas: el 68 % de la mejora |
| desde cero, bloque entero, núcleo de hoy, G = 32, hasta K = 64 | 2.605 | 53.46 → 23.11 (−56.8 %) | 48.72 cargas: el 16 % de la mejora | 31.74 cargas: el 72 % de la mejora | 311.53 → 125.19 (−59.8 %) | 284.41 cargas: el 15 % de la mejora | 185.78 cargas: el 67 % de la mejora |
| desde cero, bloque entero, núcleo de hoy, G = 8 | 4.007 | 55.81 → 21.95 (−60.7 %) | 40.67 cargas: el 45 % de la mejora | 28.35 cargas: el 81 % de la mejora | 312.92 → 110.89 (−64.6 %) | 237.01 cargas: el 38 % de la mejora | 167.56 cargas: el 72 % de la mejora |

##### 1M: aristas que cambia cada etapa, por cada cien vectores de las parejas cruzadas

Las parejas cuyo vecino cae en la banda de la etapa (del 17 al 32 en K = 32, y así), las de la semilla y las cercanas juntas; entre paréntesis, la parte de esos cruces que cambia alguna arista. Las parejas lejanas del bloque entero van aparte, en el barrido de G.

| configuración | K = 16 | 32 | 64 | 128 | 256 | primera etapa por debajo de 1 |
| --- | --- | --- | --- | --- | --- | --- |
| desde cero, solo cercanas, núcleo de hoy, G = 8 | 108.85 (99 %) | 8.72 (96 %) | 3.33 (87 %) | 1.23 (71 %)* | – | ninguna de las medidas |
| desde cero, solo cercanas, núcleo de hoy, G = 16 | 108.87 (99 %) | 8.74 (96 %) | 3.34 (87 %) | 1.19 (69 %) | 0.55 (57 %)* | K = 256 |
| desde cero, solo cercanas, prefiltro, G = 8 | 144.42 (99 %) | 8.73 (96 %) | 3.33 (87 %) | 1.19 (69 %) | 0.53 (55 %)* | K = 256 |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 5.46 (92 %) | 0.71 (67 %) | 0.30 (44 %) | 0.12 (24 %) | 0.04 (10 %) | K = 32 |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 8 | 10.89 (96 %) | 1.38 (80 %) | 0.57 (59 %) | 0.22 (35 %) | 0.08 (17 %) | K = 64 |
| el 5 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 5.33 (92 %) | 0.71 (67 %) | 0.30 (44 %) | 0.12 (24 %) | 0.04 (10 %) | K = 32 |
| el 10 % reciente, recientes contra todos, solo cercanas, núcleo de hoy, G = 16 | 10.64 (96 %) | 1.38 (80 %) | 0.57 (59 %) | 0.22 (35 %) | 0.08 (17 %) | K = 64 |
| el 5 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 7.52 (93 %) | 0.72 (67 %) | 0.30 (44 %) | 0.12 (24 %) | 0.04 (10 %) | K = 32 |
| el 10 % reciente, recientes contra todos, solo cercanas, prefiltro, G = 8 | 15.00 (96 %) | 1.38 (80 %) | 0.57 (59 %) | 0.22 (35 %) | 0.08 (17 %) | K = 64 |
| el 5 % reciente, todos contra todos, solo cercanas, núcleo de hoy, G = 8 (referencia) | 15.57 (98 %) | 1.60 (85 %) | 0.67 (67 %) | 0.26 (43 %) | 0.10 (23 %) | K = 64 |
| desde cero, bloque entero, núcleo de hoy, G = 4, hasta K = 64 | 106.94 (99 %) | 8.26 (95 %) | 3.17 (85 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, núcleo de hoy, G = 8, hasta K = 64 | 106.01 (99 %) | 7.93 (95 %) | 3.04 (84 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, núcleo de hoy, G = 16, hasta K = 64 | 104.46 (99 %) | 7.86 (95 %) | 2.94 (84 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, núcleo de hoy, G = 32, hasta K = 64 | 103.28 (99 %) | 7.86 (95 %) | 2.93 (84 %) | – | – | ninguna de las medidas |
| desde cero, bloque entero, núcleo de hoy, G = 8 | 106.01 (99 %) | 7.93 (95 %) | 3.04 (84 %) | 1.27 (72 %)* | – | ninguna de las medidas |

