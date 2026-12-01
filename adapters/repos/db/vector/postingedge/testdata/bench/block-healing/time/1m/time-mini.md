**1M: time-mini.json, 990 000 vectores en 4 107 postings; parte de 495 000 vectores y llegan 495 000. Queries: globales 0 a 999, vecinos recientes 1000 a 5999, tráfico 6000 a 9999.**

- **El índice de hoy, en la misma invocación:** 18.51 cargas a 0.95 (ef 20) y 69.60 a 0.99 (ef 154); recall 0.9503 con ef 20 y 0.9901 con ef 160.
- **El reloj:** un paso cruza hasta 8 × W bloques; avanza la CPU de sanar del paso entre W. El ritmo 1 es 241 vectores por segundo y trabajador; desde cero llegan 9 058 por segundo. Tráfico: 16 queries por paso lleno, con ef 20; búsquedas propias de por demanda con ef 80. El vaciado se corta a 4 veces lo que duran las llegadas.
- **Humo:** solo llegan 49 500 vectores; el conjunto no llega a ser el entero.

**la regla del lote, forma (i), W = 8, ritmo 1, más recientes** (`batch16:w8:r1:recent`): asentada; 21 medidas en 3.6 min de pared.
Llegan 49 500 vectores a 1 928.0 por segundo, en 25.7 simulados.

| medida | reloj, s | reloj × W | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.00 | 0.0 | 0 | 0 | 0 | 0.00 | 0.0 % | 25.52 | 115.86 | 0.9327 | 0.9848 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | – | – | 0 | 6 s |
| a10 | 2.57 | 20.5 | 4 950 | 2 286 | 1 888 | 2.36 | 0.5 % | 25.02 | 115.59 | 0.9360 | 0.9854 | 224 | 0.9393 y 0.9893 | 0.9515 y 0.9912 | 0.13, 0.71, 1.48 | 4.149 | 301.75 | 2 172 | 19 s |
| a20 | 5.14 | 41.1 | 9 900 | 5 694 | 3 148 | 4.92 | 1.1 % | 24.95 | 114.70 | 0.9364 | 0.9856 | 513 | 0.9370 y 0.9881 | 0.9522 y 0.9890 | 0.26, 1.55, 3.24 | 4.150 | 211.19 | 2 631 | 30 s |
| a30 | 7.70 | 61.6 | 14 850 | 9 296 | 3 619 | 7.49 | 1.8 % | 25.41 | 114.03 | 0.9348 | 0.9854 | 833 | 0.9333 y 0.9878 | 0.9412 y 0.9867 | 0.42, 2.55, 5.03 | 4.150 | 165.43 | 2 869 | 41 s |
| a40 | 10.27 | 82.2 | 19 800 | 12 950 | 3 809 | 10.06 | 2.5 % | 25.02 | 112.51 | 0.9369 | 0.9863 | 1 121 | 0.9339 y 0.9861 | 0.9435 y 0.9905 | 0.61, 3.66, 6.92 | 4.151 | 137.97 | 3 031 | 52 s |
| a50 | 12.84 | 102.7 | 24 750 | 16 372 | 3 885 | 12.63 | 3.1 % | 23.93 | 108.24 | 0.9385 | 0.9872 | 1 365 | 0.9373 y 0.9876 | 0.9471 y 0.9936 | 0.86, 4.92, 9.08 | 4.151 | 120.19 | 3 150 | 64 s |
| a60 | 15.42 | 123.4 | 29 700 | 20 060 | 3 955 | 15.21 | 3.8 % | 24.00 | 102.55 | 0.9371 | 0.9873 | 1 589 | 0.9372 y 0.9884 | 0.9478 y 0.9925 | 1.07, 6.02, 10.83 | 4.154 | 106.27 | 3 238 | 75 s |
| a70 | 17.98 | 143.8 | 34 650 | 23 813 | 4 001 | 17.75 | 4.5 % | 23.93 | 102.29 | 0.9354 | 0.9872 | 1 830 | 0.9351 y 0.9886 | 0.9449 y 0.9910 | 1.29, 7.06, 12.53 | 4.150 | 95.41 | 3 309 | 86 s |
| a80 | 20.56 | 164.5 | 39 600 | 27 769 | 4 033 | 20.34 | 5.2 % | 23.27 | 99.77 | 0.9363 | 0.9867 | 2 039 | 0.9358 y 0.9886 | 0.9448 y 0.9898 | 1.50, 7.97, 14.78 | 4.155 | 86.56 | 3 370 | 97 s |
| a90 | 23.15 | 185.2 | 44 550 | 31 593 | 4 038 | 22.93 | 5.9 % | 23.22 | 101.08 | 0.9372 | 0.9867 | 2 254 | 0.9344 y 0.9882 | 0.9426 y 0.9869 | 1.74, 9.12, 16.37 | 4.158 | 79.54 | 3 422 | 109 s |
| a100 | 25.71 | 205.7 | 49 500 | 35 352 | 4 045 | 25.49 | 6.5 % | 22.64 | 98.24 | 0.9377 | 0.9869 | 2 415 | 0.9339 y 0.9884 | 0.9399 y 0.9859 | 2.02, 10.42, 18.54 | 4.156 | 73.81 | 3 469 | 2.0 min |
| d10 | 28.66 | 229.3 | 49 500 | 31 808 | 3 746 | 28.44 | 5.8 % | 22.15 | 94.85 | 0.9381 | 0.9866 | 2 183 | 0.9327 y 0.9885 | 0.9409 y 0.9884 | 3.17, 14.50, 23.27 | 4.631 | 78.77 | 3 520 | 2.2 min |
| d20 | 30.89 | 247.2 | 49 500 | 28 240 | 3 440 | 30.67 | 5.2 % | 22.23 | 95.17 | 0.9397 | 0.9871 | 1 952 | 0.9329 y 0.9887 | 0.9426 y 0.9888 | 4.64, 17.88, 25.98 | 4.993 | 83.60 | 3 565 | 2.4 min |
| d30 | 32.84 | 262.7 | 49 500 | 24 745 | 3 125 | 32.61 | 4.5 % | 21.71 | 92.92 | 0.9403 | 0.9875 | 1 743 | 0.9321 y 0.9888 | 0.9442 y 0.9887 | 6.23, 20.26, 27.92 | 5.307 | 88.49 | 3 607 | 2.6 min |
| d40 | 34.51 | 276.0 | 49 500 | 21 182 | 2 783 | 34.28 | 3.9 % | 21.74 | 91.91 | 0.9412 | 0.9876 | 1 508 | 0.9308 y 0.9899 | 0.9436 y 0.9903 | 7.91, 22.29, 29.81 | 5.577 | 93.42 | 3 644 | 2.7 min |
| d50 | 36.05 | 288.4 | 49 500 | 17 629 | 2 425 | 35.82 | 3.2 % | 21.85 | 91.71 | 0.9420 | 0.9878 | 1 282 | 0.9307 y 0.9898 | 0.9477 y 0.9910 | 9.55, 23.93, 31.42 | 5.826 | 98.56 | 3 681 | 2.9 min |
| d60 | 37.49 | 299.9 | 49 500 | 14 083 | 2 040 | 37.27 | 2.6 % | 21.23 | 90.51 | 0.9433 | 0.9876 | 1 055 | 0.9313 y 0.9899 | 0.9521 y 0.9912 | 11.06, 25.37, 32.90 | 6.059 | 104.07 | 3 722 | 3.1 min |
| d70 | 38.77 | 310.2 | 49 500 | 10 587 | 1 631 | 38.55 | 1.9 % | 21.20 | 92.17 | 0.9438 | 0.9877 | 814 | 0.9345 y 0.9907 | 0.9532 y 0.9947 | 12.46, 26.81, 34.21 | 6.267 | 109.58 | 3 761 | 3.2 min |
| d80 | 39.96 | 319.7 | 49 500 | 7 049 | 1 172 | 39.74 | 1.3 % | 21.19 | 91.73 | 0.9434 | 0.9878 | 568 | 0.9345 y 0.9900 | 0.9545 y 0.9937 | 13.77, 28.02, 35.52 | 6.458 | 115.55 | 3 802 | 3.3 min |
| d90 | 41.02 | 328.2 | 49 500 | 3 459 | 659 | 40.80 | 0.6 % | 21.16 | 92.16 | 0.9430 | 0.9877 | 280 | 0.9386 y 0.9918 | 0.9769 y 0.9967 | 14.95, 29.15, 36.65 | 6.630 | 121.90 | 3 852 | 3.5 min |
| settled | 41.95 | 335.6 | 49 500 | 0 | 0 | 0.00 | 0.0 % | 21.16 | 90.70 | 0.9432 | 0.9877 | 0 | – y – | – y – | 15.93, 30.06, 37.65 | 6.779 | 129.25 | 3 973 | 3.6 min |

- **Al acabar las llegadas** (a100): el conjunto no es el entero; atraso 35 352 recientes en 4 045 postings, 6.5 % del índice; recall de recientes 0.9399 con ef 20 y 0.9859 con ef 160.
- **Tiempo hasta bueno** (desde el fin de las llegadas, frente al índice asentado de la corrida): al 20 %, 0.0 s (a100); al 10 %, 0.0 s (a100). **Hasta asentado:** 16.2 s.
- **La espera por vector asentado:** p50 15.93 s, p90 30.06 s, p99 37.65 s, sobre 49 500.

**los votos, forma (i), W = 8, ritmo 1, los que tocan las queries** (`votes16:w8:r1:touched`): asentada; 12 medidas en 5.2 min de pared.
Llegan 49 500 vectores a 1 928.0 por segundo, en 25.7 simulados.

| medida | reloj, s | reloj × W | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.00 | 0.0 | 0 | 0 | 0 | 0.00 | 0.0 % | 25.52 | 115.86 | 0.9327 | 0.9848 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | – | – | 0 | 6 s |
| a10 | 2.57 | 20.5 | 4 950 | 2 | 2 | 0.00 | 0.0 % | 24.42 | 115.30 | 0.9386 | 0.9854 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 3.129 | 351.77 | 117 936 | 52 s |
| a20 | 5.13 | 41.1 | 9 900 | 1 | 1 | 0.00 | 0.0 % | 24.87 | 111.71 | 0.9378 | 0.9857 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.970 | 339.34 | 227 335 | 97 s |
| a30 | 7.70 | 61.6 | 14 850 | 1 | 1 | 0.00 | 0.0 % | 24.41 | 109.95 | 0.9375 | 0.9857 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.717 | 312.72 | 313 386 | 2.2 min |
| a40 | 10.27 | 82.2 | 19 800 | 1 | 1 | 0.00 | 0.0 % | 24.05 | 113.18 | 0.9388 | 0.9864 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.486 | 287.04 | 383 691 | 2.7 min |
| a50 | 12.84 | 102.7 | 24 750 | 1 | 1 | 0.00 | 0.0 % | 23.01 | 102.10 | 0.9407 | 0.9871 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.302 | 265.43 | 443 914 | 3.2 min |
| a60 | 15.40 | 123.2 | 29 700 | 1 | 1 | 0.00 | 0.0 % | 22.86 | 102.82 | 0.9412 | 0.9873 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.143 | 246.84 | 496 315 | 3.6 min |
| a70 | 17.97 | 143.8 | 34 650 | 1 | 1 | 0.00 | 0.0 % | 22.21 | 97.04 | 0.9408 | 0.9875 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 2.015 | 231.68 | 544 616 | 4.0 min |
| a80 | 20.54 | 164.3 | 39 600 | 1 | 1 | 0.00 | 0.0 % | 21.70 | 101.01 | 0.9413 | 0.9873 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 1.907 | 218.81 | 589 131 | 4.4 min |
| a90 | 23.11 | 184.9 | 44 550 | 1 | 1 | 0.00 | 0.0 % | 21.71 | 92.68 | 0.9426 | 0.9881 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 1.815 | 207.78 | 630 795 | 4.7 min |
| a100 | 25.67 | 205.4 | 49 500 | 1 | 1 | 0.00 | 0.0 % | 21.25 | 92.59 | 0.9421 | 0.9886 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 1.737 | 198.18 | 670 012 | 5.1 min |
| settled | 25.67 | 205.4 | 49 500 | 0 | 0 | 0.00 | 0.0 % | 21.25 | 92.59 | 0.9421 | 0.9886 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | 1.737 | 198.19 | 670 019 | 5.2 min |

- **Al acabar las llegadas** (a100): el conjunto no es el entero; atraso 1 recientes en 1 postings, 0.0 % del índice; recall de recientes – con ef 20 y – con ef 160.
- **Tiempo hasta bueno** (desde el fin de las llegadas, frente al índice asentado de la corrida): al 20 %, 0.0 s (a100); al 10 %, 0.0 s (a100). **Hasta asentado:** 0.0 s.
- **La espera por vector asentado:** p50 0.00 s, p90 0.00 s, p99 0.00 s, sobre 49 500.

**por demanda (`both:80`), W = 8, ritmo 1** (`demand:w8:r1`): asentada; 21 medidas en 3.5 min de pared.
Llegan 49 500 vectores a 1 928.0 por segundo, en 25.7 simulados.

| medida | reloj, s | reloj × W | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | del reloj, en bloques de más de 1 000 postings | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| start | 0.00 | 0.0 | 0 | 0 | 0 | 0.00 | 0.0 % | 25.52 | 115.86 | 0.9327 | 0.9848 | 0 | – y – | – y – | 0.00, 0.00, 0.00 | – | – | 0 | – | 6 s |
| a10 | 11.31 | 90.5 | 4 950 | 4 633 | 2 728 | 11.31 | 0.9 % | 22.80 | 99.74 | 0.9390 | 0.9870 | 459 | 0.9370 y 0.9863 | 0.9258 y 0.9831 | 10.84, 11.29, 11.31 | 18.328 | 0.69 | 2 | 0.0 % | 24 s |
| a20 | 11.31 | 90.5 | 9 900 | 9 583 | 3 619 | 11.31 | 1.9 % | 23.85 | 100.82 | 0.9393 | 0.9867 | 857 | 0.9370 y 0.9880 | 0.9248 y 0.9873 | 10.84, 11.29, 11.31 | 9.206 | 0.34 | 2 | 0.0 % | 32 s |
| a30 | 11.31 | 90.5 | 14 850 | 14 533 | 3 908 | 11.31 | 2.9 % | 23.78 | 102.13 | 0.9374 | 0.9864 | 1 242 | 0.9350 y 0.9878 | 0.9292 y 0.9851 | 10.84, 11.29, 11.31 | 6.163 | 0.23 | 2 | 0.0 % | 42 s |
| a40 | 11.31 | 90.5 | 19 800 | 19 483 | 4 030 | 11.31 | 3.8 % | 24.29 | 105.48 | 0.9377 | 0.9866 | 1 587 | 0.9331 y 0.9861 | 0.9299 y 0.9857 | 10.84, 11.29, 11.31 | 4.644 | 0.17 | 2 | 0.0 % | 51 s |
| a50 | 15.40 | 123.2 | 24 750 | 22 652 | 4 023 | 15.40 | 4.4 % | 22.03 | 99.89 | 0.9404 | 0.9875 | 1 800 | 0.9359 y 0.9872 | 0.9199 y 0.9821 | 10.49, 14.43, 15.36 | 4.989 | 0.24 | 3 | 0.0 % | 64 s |
| a60 | 18.03 | 144.2 | 29 700 | 24 863 | 3 917 | 18.03 | 4.7 % | 22.02 | 101.77 | 0.9398 | 0.9874 | 1 854 | 0.9368 y 0.9866 | 0.9121 y 0.9770 | 10.63, 15.70, 17.92 | 4.856 | 0.28 | 4 | 0.0 % | 77 s |
| a70 | 18.03 | 144.2 | 34 650 | 29 813 | 4 028 | 18.03 | 5.6 % | 22.67 | 100.82 | 0.9397 | 0.9874 | 2 137 | 0.9366 y 0.9873 | 0.9170 y 0.9797 | 10.63, 15.70, 17.92 | 4.174 | 0.24 | 4 | 0.0 % | 87 s |
| a80 | 22.29 | 178.3 | 39 600 | 29 146 | 3 965 | 22.28 | 5.5 % | 22.58 | 98.33 | 0.9407 | 0.9875 | 2 022 | 0.9351 y 0.9873 | 0.9063 y 0.9762 | 11.20, 18.00, 21.66 | 4.502 | 0.33 | 6 | 0.0 % | 101 s |
| a90 | 24.05 | 192.4 | 44 550 | 30 383 | 3 990 | 24.04 | 5.6 % | 21.93 | 92.88 | 0.9415 | 0.9879 | 2 081 | 0.9353 y 0.9877 | 0.9079 y 0.9772 | 11.57, 19.31, 23.02 | 4.321 | 0.35 | 7 | 0.0 % | 112 s |
| a100 | 26.66 | 213.2 | 49 500 | 27 901 | 3 892 | 26.64 | 5.1 % | 21.89 | 91.26 | 0.9434 | 0.9886 | 1 904 | 0.9347 y 0.9883 | 0.9050 y 0.9768 | 12.19, 21.03, 25.30 | 4.308 | 0.41 | 9 | 0.0 % | 2.1 min |
| d10 | 27.87 | 223.0 | 49 500 | 23 931 | 3 698 | 27.86 | 4.4 % | 21.91 | 89.72 | 0.9431 | 0.9888 | 1 691 | 0.9354 y 0.9884 | 0.9084 y 0.9760 | 12.32, 21.62, 26.16 | 4.505 | 0.46 | 10 | 0.0 % | 2.2 min |
| d20 | 28.96 | 231.7 | 49 500 | 20 246 | 3 492 | 28.94 | 3.7 % | 21.86 | 91.51 | 0.9435 | 0.9890 | 1 466 | 0.9343 y 0.9883 | 0.9057 y 0.9752 | 12.48, 22.16, 27.07 | 4.680 | 0.51 | 11 | 0.0 % | 2.4 min |
| d30 | 29.85 | 238.8 | 49 500 | 16 954 | 3 227 | 29.83 | 3.1 % | 21.86 | 90.23 | 0.9431 | 0.9890 | 1 258 | 0.9350 y 0.9892 | 0.9162 y 0.9789 | 12.64, 22.69, 27.79 | 4.824 | 0.56 | 12 | 0.0 % | 2.5 min |
| d40 | 30.32 | 242.5 | 49 500 | 14 672 | 2 991 | 30.30 | 2.7 % | 21.90 | 90.29 | 0.9436 | 0.9891 | 1 089 | 0.9376 y 0.9893 | 0.9236 y 0.9792 | 12.71, 22.95, 28.21 | 4.900 | 0.60 | 13 | 0.0 % | 2.7 min |
| d50 | 30.92 | 247.3 | 49 500 | 12 252 | 2 686 | 30.90 | 2.3 % | 21.91 | 90.31 | 0.9436 | 0.9891 | 933 | 0.9403 y 0.9896 | 0.9260 y 0.9817 | 12.83, 23.27, 28.59 | 4.996 | 0.65 | 14 | 0.0 % | 2.8 min |
| d60 | 31.29 | 250.3 | 49 500 | 10 327 | 2 418 | 31.27 | 1.9 % | 21.94 | 90.33 | 0.9436 | 0.9891 | 814 | 0.9409 y 0.9900 | 0.9340 y 0.9840 | 12.90, 23.51, 28.89 | 5.057 | 0.70 | 15 | 0.0 % | 2.9 min |
| d70 | 31.91 | 255.3 | 49 500 | 7 113 | 1 864 | 31.89 | 1.3 % | 21.24 | 90.96 | 0.9440 | 0.9890 | 579 | 0.9420 y 0.9905 | 0.9419 y 0.9832 | 12.98, 23.80, 29.32 | 5.157 | 0.79 | 17 | 0.0 % | 3.1 min |
| d80 | 32.19 | 257.5 | 49 500 | 5 178 | 1 523 | 32.18 | 1.0 % | 21.26 | 90.98 | 0.9441 | 0.9891 | 433 | 0.9441 y 0.9905 | 0.9499 y 0.9875 | 13.08, 24.04, 29.59 | 5.203 | 0.86 | 19 | 0.0 % | 3.2 min |
| d90 | 32.56 | 260.5 | 49 500 | 2 721 | 946 | 32.52 | 0.5 % | 21.27 | 91.72 | 0.9442 | 0.9891 | 243 | 0.9436 y 0.9893 | 0.9559 y 0.9890 | 13.18, 24.26, 29.74 | 5.262 | 1.00 | 22 | 0.0 % | 3.3 min |
| settled | 32.98 | 263.8 | 49 500 | 0 | 0 | 0.00 | 0.0 % | 21.30 | 91.72 | 0.9443 | 0.9890 | 0 | – y – | – y – | 13.22, 24.41, 29.87 | 5.330 | 1.47 | 33 | 0.0 % | 3.5 min |

- **Al acabar las llegadas** (a100): el conjunto no es el entero; atraso 27 901 recientes en 3 892 postings, 5.1 % del índice; recall de recientes 0.9050 con ef 20 y 0.9768 con ef 160.
- **Tiempo hasta bueno** (desde el fin de las llegadas, frente al índice asentado de la corrida): al 20 %, 0.0 s (a100); al 10 %, 0.0 s (a100). **Hasta asentado:** 6.3 s.
- **La espera por vector asentado:** p50 13.22 s, p90 24.41 s, p99 29.87 s, sobre 49 500.

**desde cero: por demanda (`both:80`, con su arranque por centroide), W = 8** (`zero:demand:w8`): asentada; 2 medidas en 118 s de pared.
Llegan 49 500 vectores a 9 058.0 por segundo, en 5.5 simulados; segunda lectura del reloj 1.40 veces más lenta mientras llegan.

| medida | reloj, s | reloj × W | segunda lectura, s | llegados | recientes | postings abiertos | espera del más viejo, s | pendiente, del índice | cargas a 0.95 | a 0.99 | recall ef 20 | ef 160 | queries de vecinos recientes | su recall, ef 20 y 160 | recall de recientes, ef 20 y 160 | espera p50, p90, p99, s | CPU de sanar, ms por vector llegado | postings cargados por vector llegado | pasos | del reloj, en bloques de más de 1 000 postings | pared |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | 5.46 | 43.7 | 7.65 | 49 500 | 49 500 | 4 084 | 5.46 | 100.0 % | 135.51 | 733.31 | 0.8192 | 0.9430 | 5 000 | 0.8096 y 0.9400 | 0.8096 y 0.9400 | 0.00, 0.00, 0.00 | 0.119 | 1.32 | 96 770 | 0.0 % | 99 s |
| settled | 8.74 | 69.9 | 10.92 | 49 500 | 0 | 0 | 0.00 | 0.0 % | 40.55 | 228.88 | 0.9195 | 0.9852 | 0 | – y – | – y – | 4.89, 7.20, 8.19 | 0.648 | 2.96 | 96 787 | 0.0 % | 118 s |

La parte 4 en los instantes de HFresh (primera lectura: procesadores propios; segunda: los 10 núcleos repartidos, todo 1.40 veces más lento mientras llegan), con la latencia estimada por la recta del índice crecido y, al lado, la medida de HFresh al mismo recall:

| medida | lecturas | reloj, s (primera y segunda lectura) | presentes | pendientes, del índice | recall ef 20 y 160 | 0.95: cargas | latencia estimada, caliente y frío, ms | HFresh | 0.99: cargas | latencia estimada | HFresh |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrived | – | 5.5 y 7.7 | 49 500 | 49 500 (100.0 %) | 0.8192 y 0.9430 | 135.51 | 8.19 y 18.88 (extrapolada) | 3.40 y 51.96 | 733.31 | 43.47 y 92.41 (extrapolada) | 15.21 y 182.11 |
| settled | – | 8.7 y 10.9 | 49 500 | 0 (0.0 %) | 0.9195 y 0.9852 | 40.55 | 2.59 y 7.20 | 3.40 y 51.96 | 228.88 | 13.70 y 30.36 (extrapolada) | 15.21 y 182.11 |

**El ritmo máximo que aguanta, por mecanismo, W y política** (al acabar las llegadas, frente al índice de hoy: dentro del +5 % a 0.95 y del +10 % a 0.99; sin interpolar):

| mecanismo | W | política | ritmos que aguantan | el máximo, entre | pendiente del índice al acabar las llegadas, por ritmo |
| --- | --- | --- | --- | --- | --- |
| la regla del lote (i) | 8 | más recientes | ninguno | sin medida con el conjunto entero | 1.0: 6.5 % |
| los votos (i) | 8 | los que tocan las queries | ninguno | sin medida con el conjunto entero | 1.0: 0.0 % |
| por demanda | 8 | – | ninguno | sin medida con el conjunto entero | 1.0: 5.1 % |

**W solo escala el reloj** (por mecanismo, ritmo y política: las curvas de cada W contra reloj × W, el recall con ef 20 a menos de 0.002 y la fracción pendiente a menos de 1 %):

| mecanismo | ritmo | política | W | mayor separación del recall con ef 20 | de la fracción pendiente | solo escala |
| --- | --- | --- | --- | --- | --- | --- |

**Qué política gana** (al acabar las llegadas: mejor recall de recientes con ef 20 y menos atraso, por más de lo que se mueve una repetición):

| mecanismo | W | ritmo | por política: recall de recientes con ef 20, atraso | gana |
| --- | --- | --- | --- | --- |
| la regla del lote (i) | 8 | 1.0 | más recientes: 0.9399, 35 352 | – |
| los votos (i) | 8 | 1.0 | los que tocan las queries: –, 1 | – |

