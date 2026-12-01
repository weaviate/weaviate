**profile.json:** 990 000 vectores en 4 107 postings, GOMAXPROCS 10; llegada contada en el coste: 0.69 ms por vector.

## 0.5:hoy:16:batch=100:code16

El perfil cubre r1, r2, r3 (148 500 vectores llegados); 241.4 s de reloj; CPU del proceso en su ventana 1 153.3 s, del perfil 749.6 s (cobertura 65.0 %, periodo 10.0 ms). La retirada, las medidas y el grafo de centroides van aparte (fuera).

**Las cinco partes, ms de CPU por vector llegado.** Dentro: en las regiones que cuenta el coste (los cruces, completar, leer el depósito), escaladas a sus contadores: el perfil da el reparto dentro de cada región, el contador su total, y su suma es el coste. Fuera: lo demás del sanado, que el coste no cuenta (los votos escalados a su contador; lo que no tiene contador, tal cual). La última columna, el perfil sin escalar.

| parte | dentro del coste | fuera del coste | en total | perfil crudo |  |
| --- | --- | --- | --- | --- | --- |
| cruce | 2.061 | 0.000 | 2.061 | 1.484 |  |
| votos | 0.000 | 0.000 | 0.000 | 0.000 |  |
| asentar | 2.684 | 0.284 | 2.968 | 1.357 |  |
| inversas | 0.058 | 0.000 | 0.058 | 0.042 |  |
| contabilidad | 0.163 | 0.002 | 0.165 | 0.106 | sin la llegada simulada, 0.070 (el coste cuenta 0.69 en su lugar) |
| **las cinco** | **4.966** | **0.286** | **5.252** | 2.989 |  |
| el coste de los contadores, sin la llegada | 4.966 |  |  |  | con la llegada contada: 5.656 |

Factores de escala (contador / perfil) por región: los cruces (crossAll) 1.39, completar (rank, exactas, ofertas) 2.50, leer el depósito al asentarse 1.18, la llegada simulada (lista provisional, avisos) 1.05, el grafo de centroides (solo contadores) 1.38.

**Por trozo:**

| trozo | ms por vector, escalado | crudo | % del perfil | región de los contadores |
| --- | --- | --- | --- | --- |
| asentar/cercanos | 0.284 | 0.284 | 5.6 | ninguna |
| asentar/deposito | 0.000 | 0.000 | 0.0 | leer el depósito al asentarse |
| asentar/lote-exactas | 0.388 | 0.155 | 3.1 | completar (rank, exactas, ofertas) |
| asentar/lote-rank | 2.296 | 0.918 | 18.2 | completar (rank, exactas, ofertas) |
| contabilidad/bloque | 0.043 | 0.031 | 0.6 | los cruces (crossAll) |
| contabilidad/completar | 0.048 | 0.019 | 0.4 | completar (rank, exactas, ofertas) |
| contabilidad/deposito | 0.013 | 0.011 | 0.2 | leer el depósito al asentarse |
| contabilidad/llegada | 0.070 | 0.067 | 1.3 | la llegada simulada (lista provisional, avisos) |
| contabilidad/oferta | 0.059 | 0.042 | 0.8 | los cruces (crossAll) |
| contabilidad/plan | 0.001 | 0.001 | 0.0 | ninguna |
| contabilidad/provisional | 0.001 | 0.001 | 0.0 | ninguna |
| contabilidad/settle | 0.001 | 0.001 | 0.0 | ninguna |
| cruce/rank | 2.061 | 1.484 | 29.4 | los cruces (crossAll) |
| inversas/inversas | 0.058 | 0.042 | 0.8 | los cruces (crossAll) |
| fuera/grafo | 0.293 | 0.211 | 4.2 | el grafo de centroides (solo contadores) |
| fuera/medida | 0.669 | 0.669 | 13.3 | ninguna |
| fuera/retirada | 0.005 | 0.005 | 0.1 | ninguna |
| (sin etiqueta) | 1.106 | 1.106 | 21.9 | (GC y runtime) |

**Frente a los contadores de los mismos pasos,** ms por vector llegado (los contadores leen el uso de recursos del proceso alrededor de cada región: llevan el GC de fondo que cayó en ella, que el perfil deja sin etiqueta):

| región | contador | perfil | perfil / contador |
| --- | --- | --- | --- |
| los cruces (crossAll) | 2.221 | 1.600 | 0.720 |
| completar (rank, exactas, ofertas) | 2.732 | 1.092 | 0.400 |
| leer el depósito al asentarse | 0.013 | 0.011 | 0.846 |
| la llegada simulada (lista provisional, avisos) | 0.070 | 0.067 | 0.953 |
| el grafo de centroides (solo contadores) | 0.293 | 0.211 | 0.722 |
| buscar los postings más cercanos (reloj, en ninguna CPU) | 74.0 s de reloj | 0.284 |  |

Por vector llegado en la ventana: 35 748 distancias por código en los cruces, 39.1 estimadores, 63 283 en completar; 31.2 lecturas inversas, 16.0 del depósito, 64.0 exactas de completar.

**Paso a paso,** ms por vector llegado del paso, escalados a los contadores del paso, sin la llegada:

| paso | cruce | votos | asentar | inversas | contabilidad | coste de los contadores | votos (contador) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 2.043 | 0.000 | 2.988 | 0.055 | 0.163 | 4.945 | 0.000 |
| r2 | 2.020 | 0.000 | 2.944 | 0.067 | 0.167 | 4.925 | 0.000 |
| r3 | 2.119 | 0.000 | 2.973 | 0.052 | 0.165 | 5.027 | 0.000 |

**Los contadores frente a codearms-1m.json** (otra sesión: la diferencia es la del perfil y la de la máquina):

| paso | cruces, aquí | allí | completar, aquí | allí | votos, aquí | allí | distancias por código, aquí | allí |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 2.195 | 2.186 | 2.738 | 2.757 | 0.000 | 0.000 | 35 675 | 35 675 |
| r2 | 2.193 | 2.203 | 2.719 | 2.761 | 0.000 | 0.000 | 35 461 | 35 461 |
| r3 | 2.275 | 2.262 | 2.739 | 2.756 | 0.000 | 0.000 | 36 109 | 36 109 |

**Las funciones que más se llevan,** propias (la hoja de la pila) y acumuladas, ms por vector llegado:

*cruce*

| función | propia | acumulada |
| --- | --- | --- |
| compressionhelpers.weightedHammingAsm | 0.327 | 0.327 |
| runtime.(*spanInlineMarkBits).init | 0.317 | 0.317 |
| compressionhelpers.maxAbs | 0.151 | 0.157 |
| postingedge.(*simHeal).crossBlock | 0.131 | 1.482 |
| compressionhelpers.weightedHammingNEON | 0.089 | 0.416 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).encodeRotatedQuery | 0.083 | 0.586 |
| postingedge.(*topK).siftDown | 0.072 | 0.076 |
| runtime.memclrNoHeapPointers | 0.059 | 0.059 |
| compression.(*FastRotation).RotateInto | 0.049 | 0.095 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.041 | 0.492 |
| compression.fwht256NEON | 0.040 | 0.040 |
| compressionhelpers.(*RQMultiBitCode).weightedHamming | 0.023 | 0.439 |

*asentar*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.usleep | 0.387 | 0.387 |
| runtime.pthread_cond_signal | 0.359 | 0.359 |
| runtime.pthread_cond_wait | 0.161 | 0.161 |
| compressionhelpers.weightedHammingAsm | 0.115 | 0.115 |
| asm.dot_neon | 0.095 | 0.095 |
| postingedge.(*simHeal).completeBatch.func5.1 | 0.041 | 0.388 |
| compressionhelpers.weightedHammingNEON | 0.040 | 0.155 |
| runtime.mallocgcSmallScanNoHeaderSC2 | 0.035 | 0.158 |
| runtime.memclrNoHeapPointers | 0.032 | 0.032 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.014 | 0.188 |
| runtime.newArenaMayUnlock | 0.012 | 0.012 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).header | 0.009 | 0.011 |

*inversas*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).accepts | 0.024 | 0.024 |
| asm.dot_neon | 0.005 | 0.005 |
| postingedge.(*simHeal).offerAt | 0.005 | 0.006 |
| postingedge.(*simHeal).crossByCode | 0.002 | 0.042 |
| runtime.memmove | 0.001 | 0.001 |
| postingedge.(*simIndex).vec | 0.001 | 0.001 |
| pprof.SetGoroutineLabels | 0.001 | 0.003 |
| postingedge.(*simHeal).tagWorker | 0.001 | 0.004 |
| context.(*valueCtx).Value | 0.001 | 0.002 |
| runtime.efaceeq | 0.001 | 0.001 |
| pprof.runtime_setProfLabel | 0.000 | 0.000 |
| runtime.memequal0 | 0.000 | 0.000 |

*contabilidad*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.memclrNoHeapPointers | 0.045 | 0.045 |
| postingedge.(*simHeal).poolOffer | 0.035 | 0.035 |
| syscall.Syscall6 | 0.034 | 0.034 |
| runtime.pthread_cond_signal | 0.017 | 0.017 |
| runtime.(*spanInlineMarkBits).init | 0.016 | 0.016 |
| postingedge.(*simHeal).crossBlock | 0.008 | 0.051 |
| postingedge.(*simHeal).crossByCode | 0.003 | 0.042 |
| postingedge.(*simHeal).completeBatch | 0.001 | 0.019 |
| postingedge.(*simIndex).provisional.func1 | 0.001 | 0.065 |
| pprof.SetGoroutineLabels | 0.001 | 0.004 |
| runtime.efaceeq | 0.001 | 0.001 |
| pprof.runtime_setProfLabel | 0.001 | 0.001 |

*fuera*

| función | propia | acumulada |
| --- | --- | --- |
| syscall.rawsyscalln | 0.257 | 0.257 |
| runtime.pthread_cond_signal | 0.241 | 0.241 |
| syscall.Syscall6 | 0.076 | 0.076 |
| runtime.memclrNoHeapPointers | 0.040 | 0.040 |
| postingedge.(*searchScratch).collectEndpoints | 0.039 | 0.063 |
| visited.(*SparseSet).CheckAndVisit | 0.028 | 0.028 |
| runtime.memmove | 0.018 | 0.018 |
| postingedge.(*posting).key | 0.014 | 0.014 |
| asm.hamming_bitwise | 0.013 | 0.013 |
| maps.(*groupReference).key | 0.013 | 0.013 |
| compressionhelpers.weightedHammingAsm | 0.012 | 0.012 |
| asm.dotByteUDOTAsm | 0.010 | 0.010 |

*(sin etiqueta)*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.pthread_cond_wait | 0.717 | 0.717 |
| runtime.usleep | 0.305 | 0.305 |
| runtime.pthread_cond_signal | 0.038 | 0.038 |
| runtime.(*sweepLocked).sweep | 0.006 | 0.035 |
| runtime.lock2 | 0.005 | 0.131 |
| runtime.pthread_kill | 0.004 | 0.004 |
| runtime.tryDeferToSpanScan | 0.003 | 0.003 |
| runtime.(*pallocBits).summarize | 0.002 | 0.002 |
| runtime.lock | 0.002 | 0.133 |
| runtime.(*mspan).countAlloc | 0.002 | 0.002 |
| runtime.newArenaMayUnlock | 0.002 | 0.002 |
| runtime.(*sysMemStat).add | 0.001 | 0.001 |

## 0:hoy:16:votes:complete=16/1:code16

El perfil cubre r1, r2, r3 (148 500 vectores llegados); 314.8 s de reloj; CPU del proceso en su ventana 2 358.6 s, del perfil 1 777.0 s (cobertura 75.3 %, periodo 10.0 ms). La retirada, las medidas y el grafo de centroides van aparte (fuera).

**Las cinco partes, ms de CPU por vector llegado.** Dentro: en las regiones que cuenta el coste (los cruces, completar, leer el depósito), escaladas a sus contadores: el perfil da el reparto dentro de cada región, el contador su total, y su suma es el coste. Fuera: lo demás del sanado, que el coste no cuenta (los votos escalados a su contador; lo que no tiene contador, tal cual). La última columna, el perfil sin escalar.

| parte | dentro del coste | fuera del coste | en total | perfil crudo |  |
| --- | --- | --- | --- | --- | --- |
| cruce | 5.800 | 0.000 | 5.800 | 4.313 |  |
| votos | 0.000 | 7.013 | 7.013 | 5.020 | de él, recontar los votos: 6.991; los recuentos que planean un bloque, 0.277 por tiempo y 0.211 por listas |
| asentar | 0.010 | 0.971 | 0.981 | 0.973 |  |
| inversas | 0.145 | 0.000 | 0.145 | 0.108 |  |
| contabilidad | 0.317 | 0.003 | 0.320 | 0.238 | sin la llegada simulada, 0.071 (el coste cuenta 0.69 en su lugar) |
| **las cinco** | **6.273** | **7.986** | **14.259** | 10.652 |  |
| el coste de los contadores, sin la llegada | 6.273 |  |  |  | con la llegada contada: 6.963 |

Factores de escala (contador / perfil) por región: los cruces (crossAll) 1.34, completar (rank, exactas, ofertas) 5.38, leer el depósito al asentarse 1.16, contar los votos (vote) 1.40, la llegada simulada (lista provisional, avisos) 1.05, el grafo de centroides (solo contadores) 3.32.

**Por trozo:**

| trozo | ms por vector, escalado | crudo | % del perfil | región de los contadores |
| --- | --- | --- | --- | --- |
| asentar/cercanos | 0.971 | 0.971 | 8.1 | ninguna |
| asentar/deposito | 0.000 | 0.000 | 0.0 | leer el depósito al asentarse |
| asentar/mal-exactas | 0.008 | 0.001 | 0.0 | completar (rank, exactas, ofertas) |
| asentar/mal-rank | 0.002 | 0.000 | 0.0 | completar (rank, exactas, ofertas) |
| contabilidad/bloque | 0.109 | 0.081 | 0.7 | los cruces (crossAll) |
| contabilidad/completar | 0.004 | 0.001 | 0.0 | completar (rank, exactas, ofertas) |
| contabilidad/contadores | 0.001 | 0.001 | 0.0 | ninguna |
| contabilidad/deposito | 0.012 | 0.011 | 0.1 | leer el depósito al asentarse |
| contabilidad/llegada | 0.071 | 0.068 | 0.6 | la llegada simulada (lista provisional, avisos) |
| contabilidad/oferta | 0.193 | 0.143 | 1.2 | los cruces (crossAll) |
| contabilidad/provisional | 0.000 | 0.000 | 0.0 | ninguna |
| contabilidad/settle | 0.001 | 0.001 | 0.0 | ninguna |
| cruce/rank | 5.800 | 4.313 | 36.0 | los cruces (crossAll) |
| inversas/inversas | 0.145 | 0.108 | 0.9 | los cruces (crossAll) |
| votos/plan | 0.022 | 0.022 | 0.2 | ninguna |
| votos/recuento | 6.991 | 4.998 | 41.8 | contar los votos (vote) |
| fuera/grafo | 0.059 | 0.018 | 0.1 | el grafo de centroides (solo contadores) |
| fuera/medida | 0.685 | 0.685 | 5.7 | ninguna |
| fuera/retirada | 0.006 | 0.006 | 0.0 | ninguna |
| (sin etiqueta) | 0.538 | 0.538 | 4.5 | (GC y runtime) |

**Frente a los contadores de los mismos pasos,** ms por vector llegado (los contadores leen el uso de recursos del proceso alrededor de cada región: llevan el GC de fondo que cayó en ella, que el perfil deja sin etiqueta):

| región | contador | perfil | perfil / contador |
| --- | --- | --- | --- |
| los cruces (crossAll) | 6.247 | 4.645 | 0.744 |
| completar (rank, exactas, ofertas) | 0.013 | 0.002 | 0.186 |
| leer el depósito al asentarse | 0.013 | 0.011 | 0.859 |
| contar los votos (vote) | 6.991 | 4.998 | 0.715 |
| la llegada simulada (lista provisional, avisos) | 0.071 | 0.068 | 0.956 |
| el grafo de centroides (solo contadores) | 0.059 | 0.018 | 0.301 |
| buscar los postings más cercanos (reloj, en ninguna CPU) | 54.3 s de reloj | 0.971 |  |

Por vector llegado en la ventana: 93 877 distancias por código en los cruces, 121.0 estimadores, 81 en completar; 36.5 lecturas inversas, 16.0 del depósito, 5.8 exactas de completar.

**Paso a paso,** ms por vector llegado del paso, escalados a los contadores del paso, sin la llegada:

| paso | cruce | votos | asentar | inversas | contabilidad | coste de los contadores | votos (contador) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 5.797 | 6.716 | 0.953 | 0.144 | 0.349 | 6.297 | 6.698 |
| r2 | 5.775 | 7.058 | 0.956 | 0.136 | 0.308 | 6.228 | 7.040 |
| r3 | 5.828 | 7.265 | 1.033 | 0.155 | 0.304 | 6.293 | 7.233 |

**Los contadores frente a codearms-1m.json** (otra sesión: la diferencia es la del perfil y la de la máquina):

| paso | cruces, aquí | allí | completar, aquí | allí | votos, aquí | allí | distancias por código, aquí | allí |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 6.270 | 6.257 | 0.014 | 0.014 | 6.698 | 6.765 | 96 359 | 96 359 |
| r2 | 6.202 | 6.151 | 0.013 | 0.013 | 7.040 | 7.091 | 92 439 | 92 439 |
| r3 | 6.268 | 6.214 | 0.013 | 0.013 | 7.233 | 7.257 | 92 834 | 92 834 |

**Las funciones que más se llevan,** propias (la hoja de la pila) y acumuladas, ms por vector llegado:

*cruce*

| función | propia | acumulada |
| --- | --- | --- |
| compressionhelpers.weightedHammingAsm | 0.987 | 0.987 |
| runtime.(*spanInlineMarkBits).init | 0.697 | 0.697 |
| compressionhelpers.maxAbs | 0.519 | 0.535 |
| postingedge.(*simHeal).crossBlock | 0.403 | 4.302 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).encodeRotatedQuery | 0.291 | 1.573 |
| compressionhelpers.weightedHammingNEON | 0.280 | 1.267 |
| postingedge.(*topK).siftDown | 0.224 | 0.237 |
| compression.(*FastRotation).RotateInto | 0.171 | 0.332 |
| compression.fwht256NEON | 0.146 | 0.146 |
| runtime.memclrNoHeapPointers | 0.128 | 0.128 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.126 | 1.499 |
| compressionhelpers.(*RQMultiBitCode).weightedHamming | 0.071 | 1.338 |

*votos*

| función | propia | acumulada |
| --- | --- | --- |
| asm.dot_neon | 3.071 | 3.071 |
| postingedge.(*simHeal).vote.func1 | 0.958 | 4.961 |
| slices.BinarySearch[go.shape.[]uint64,go.shape.uint64] | 0.236 | 0.237 |
| postingedge.(*simHeal).vote.func1.1 | 0.230 | 3.518 |
| slices.partitionCmpFunc[go.shape.struct { postingedge.p uint32; postingedge.votes uint32; postingedge.rank int32 }] | 0.065 | 2.160 |
| distancer.CosineDistanceProvider.SingleDist | 0.059 | 3.165 |
| runtime.asyncPreempt | 0.056 | 0.056 |
| cmp.Compare[go.shape.uint32] | 0.046 | 0.046 |
| cmp.Compare[go.shape.float32] | 0.041 | 0.041 |
| slices.insertionSortCmpFunc[go.shape.struct { postingedge.p uint32; postingedge.votes uint32; postingedge.rank int32 }] | 0.039 | 1.132 |
| asm.Dot_Neon | 0.035 | 3.106 |
| runtime.pthread_cond_signal | 0.034 | 0.034 |

*asentar*

| función | propia | acumulada |
| --- | --- | --- |
| asm.dot_neon | 0.907 | 0.907 |
| runtime.pthread_cond_signal | 0.023 | 0.023 |
| postingedge.(*simHeal).complete.func1 | 0.015 | 0.948 |
| asm.Dot_Neon | 0.009 | 0.916 |
| distancer.CosineDistanceProvider.SingleDist | 0.009 | 0.929 |
| postingedge.(*topK).worst | 0.002 | 0.002 |
| runtime.newstack | 0.001 | 0.005 |
| postingedge.(*topK).siftDown | 0.001 | 0.001 |
| runtime.casgstatus | 0.001 | 0.002 |
| atomic.(*Uint32).CompareAndSwap | 0.001 | 0.001 |
| runtime.nanotime1 | 0.001 | 0.001 |
| slices.BinarySearch[go.shape.[]uint64,go.shape.uint64] | 0.001 | 0.001 |

*inversas*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).accepts | 0.077 | 0.078 |
| postingedge.(*simHeal).offerAt | 0.006 | 0.007 |
| postingedge.(*simHeal).crossByCode | 0.005 | 0.108 |
| pprof.SetGoroutineLabels | 0.005 | 0.012 |
| asm.dot_neon | 0.005 | 0.005 |
| context.(*valueCtx).Value | 0.002 | 0.005 |
| pprof.runtime_setProfLabel | 0.002 | 0.002 |
| runtime.efaceeq | 0.002 | 0.003 |
| postingedge.(*simHeal).tagWorker | 0.001 | 0.013 |
| runtime.memmove | 0.001 | 0.001 |
| runtime.memequal0 | 0.001 | 0.001 |
| abi.(*Type).IsDirectIface | 0.001 | 0.001 |

*contabilidad*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).poolOffer | 0.116 | 0.117 |
| runtime.memclrNoHeapPointers | 0.046 | 0.046 |
| syscall.Syscall6 | 0.036 | 0.036 |
| runtime.pthread_cond_signal | 0.031 | 0.031 |
| postingedge.(*simHeal).crossBlock | 0.026 | 0.169 |
| runtime.(*spanInlineMarkBits).init | 0.016 | 0.016 |
| postingedge.(*simHeal).crossByCode | 0.010 | 0.140 |
| pprof.SetGoroutineLabels | 0.004 | 0.013 |
| context.(*valueCtx).Value | 0.003 | 0.007 |
| pprof.runtime_setProfLabel | 0.002 | 0.002 |
| runtime.efaceeq | 0.002 | 0.004 |
| runtime.asyncPreempt | 0.002 | 0.002 |

*fuera*

| función | propia | acumulada |
| --- | --- | --- |
| syscall.rawsyscalln | 0.272 | 0.272 |
| runtime.pthread_cond_signal | 0.124 | 0.124 |
| postingedge.(*searchScratch).collectEndpoints | 0.050 | 0.079 |
| runtime.memclrNoHeapPointers | 0.031 | 0.031 |
| visited.(*SparseSet).CheckAndVisit | 0.026 | 0.026 |
| runtime.memmove | 0.021 | 0.021 |
| postingedge.(*posting).key | 0.017 | 0.017 |
| compressionhelpers.weightedHammingAsm | 0.015 | 0.015 |
| asm.hamming_bitwise | 0.015 | 0.015 |
| maps.(*groupReference).key | 0.015 | 0.015 |
| postingedge.(*postingSearch).visit | 0.011 | 0.176 |
| postingedge.(*simIndex).fetch | 0.009 | 0.068 |

*(sin etiqueta)*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.pthread_cond_wait | 0.352 | 0.352 |
| runtime.pthread_cond_signal | 0.080 | 0.080 |
| runtime.usleep | 0.061 | 0.061 |
| runtime.findRunnable | 0.005 | 0.429 |
| runtime.nanotime1 | 0.002 | 0.002 |
| runtime.unlock2 | 0.002 | 0.003 |
| runtime.pthread_mutex_lock | 0.002 | 0.002 |
| runtime.execute | 0.002 | 0.002 |
| runtime.(*timers).check | 0.002 | 0.006 |
| runtime.(*sysMemStat).add | 0.002 | 0.002 |
| runtime.lock2 | 0.002 | 0.040 |
| runtime.(*gcControllerState).releaseNextGCMarkWorker | 0.002 | 0.002 |

