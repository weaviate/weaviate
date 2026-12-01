**profile.json:** 990 000 vectores en 4 107 postings, GOMAXPROCS 10; llegada contada en el coste: 0.69 ms por vector.

## 0.5:hoy:16:batch=100:code16

El perfil cubre r1, r2, r3 (148 500 vectores llegados); 228.2 s de reloj; CPU del proceso en su ventana 1 064.8 s, del perfil 680.5 s (cobertura 63.9 %, periodo 10.0 ms). La retirada, las medidas y el grafo de centroides van aparte (fuera).

**Las cinco partes, ms de CPU por vector llegado.** Dentro: en las regiones que cuenta el coste (los cruces, completar, leer el depósito), escaladas a sus contadores: el perfil da el reparto dentro de cada región, el contador su total, y su suma es el coste. Fuera: lo demás del sanado, que el coste no cuenta (los votos escalados a su contador; lo que no tiene contador, tal cual). La última columna, el perfil sin escalar.

| parte | dentro del coste | fuera del coste | en total | perfil crudo |  |
| --- | --- | --- | --- | --- | --- |
| cruce | 1.407 | 0.000 | 1.407 | 0.938 |  |
| votos | 0.000 | 0.000 | 0.000 | 0.000 |  |
| asentar | 2.716 | 0.293 | 3.009 | 1.447 |  |
| inversas | 0.070 | 0.000 | 0.070 | 0.047 |  |
| contabilidad | 0.183 | 0.002 | 0.185 | 0.115 | sin la llegada simulada, 0.068 (el coste cuenta 0.69 en su lugar) |
| **las cinco** | **4.377** | **0.295** | **4.671** | 2.547 |  |
| el coste de los contadores, sin la llegada | 4.377 |  |  |  | con la llegada contada: 5.067 |

Factores de escala (contador / perfil) por región: los cruces (crossAll) 1.50, completar (rank, exactas, ofertas) 2.35, leer el depósito al asentarse 1.18, la llegada simulada (lista provisional, avisos) 1.06, el grafo de centroides (solo contadores) 1.32.

**Por trozo:**

| trozo | ms por vector, escalado | crudo | % del perfil | región de los contadores |
| --- | --- | --- | --- | --- |
| asentar/cercanos | 0.293 | 0.293 | 6.4 | ninguna |
| asentar/deposito | 0.000 | 0.000 | 0.0 | leer el depósito al asentarse |
| asentar/lote-exactas | 0.361 | 0.153 | 3.3 | completar (rank, exactas, ofertas) |
| asentar/lote-rank | 2.355 | 1.000 | 21.8 | completar (rank, exactas, ofertas) |
| contabilidad/bloque | 0.046 | 0.031 | 0.7 | los cruces (crossAll) |
| contabilidad/completar | 0.045 | 0.019 | 0.4 | completar (rank, exactas, ofertas) |
| contabilidad/deposito | 0.013 | 0.011 | 0.2 | leer el depósito al asentarse |
| contabilidad/llegada | 0.068 | 0.065 | 1.4 | la llegada simulada (lista provisional, avisos) |
| contabilidad/oferta | 0.079 | 0.053 | 1.1 | los cruces (crossAll) |
| contabilidad/plan | 0.000 | 0.000 | 0.0 | ninguna |
| contabilidad/provisional | 0.001 | 0.001 | 0.0 | ninguna |
| contabilidad/settle | 0.000 | 0.000 | 0.0 | ninguna |
| cruce/rank | 1.407 | 0.938 | 20.5 | los cruces (crossAll) |
| inversas/inversas | 0.070 | 0.047 | 1.0 | los cruces (crossAll) |
| fuera/grafo | 0.290 | 0.219 | 4.8 | el grafo de centroides (solo contadores) |
| fuera/medida | 0.675 | 0.675 | 14.7 | ninguna |
| fuera/retirada | 0.006 | 0.006 | 0.1 | ninguna |
| (sin etiqueta) | 1.070 | 1.070 | 23.4 | (GC y runtime) |

**Frente a los contadores de los mismos pasos,** ms por vector llegado (los contadores leen el uso de recursos del proceso alrededor de cada región: llevan el GC de fondo que cayó en ella, que el perfil deja sin etiqueta):

| región | contador | perfil | perfil / contador |
| --- | --- | --- | --- |
| los cruces (crossAll) | 1.602 | 1.069 | 0.667 |
| completar (rank, exactas, ofertas) | 2.761 | 1.173 | 0.425 |
| leer el depósito al asentarse | 0.013 | 0.011 | 0.845 |
| la llegada simulada (lista provisional, avisos) | 0.068 | 0.065 | 0.945 |
| el grafo de centroides (solo contadores) | 0.290 | 0.219 | 0.756 |
| buscar los postings más cercanos (reloj, en ninguna CPU) | 73.1 s de reloj | 0.293 |  |

Por vector llegado en la ventana: 35 748 distancias por código en los cruces, 1.0 estimadores, 63 283 en completar; 31.2 lecturas inversas, 16.0 del depósito, 64.0 exactas de completar.

**Paso a paso,** ms por vector llegado del paso, escalados a los contadores del paso, sin la llegada:

| paso | cruce | votos | asentar | inversas | contabilidad | coste de los contadores | votos (contador) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 1.404 | 0.000 | 3.000 | 0.067 | 0.182 | 4.362 | 0.000 |
| r2 | 1.386 | 0.000 | 3.014 | 0.074 | 0.192 | 4.369 | 0.000 |
| r3 | 1.431 | 0.000 | 3.015 | 0.071 | 0.179 | 4.399 | 0.000 |

**Los contadores frente a codearms-1m.json** (otra sesión: la diferencia es la del perfil y la de la máquina):

| paso | cruces, aquí | allí | completar, aquí | allí | votos, aquí | allí | distancias por código, aquí | allí |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 1.588 | 2.186 | 2.761 | 2.757 | 0.000 | 0.000 | 35 675 | 35 675 |
| r2 | 1.595 | 2.203 | 2.761 | 2.761 | 0.000 | 0.000 | 35 461 | 35 461 |
| r3 | 1.624 | 2.262 | 2.762 | 2.756 | 0.000 | 0.000 | 36 109 | 36 109 |

**Las funciones que más se llevan,** propias (la hoja de la pila) y acumuladas, ms por vector llegado:

*cruce*

| función | propia | acumulada |
| --- | --- | --- |
| compressionhelpers.weightedHammingAsm | 0.378 | 0.378 |
| postingedge.(*simHeal).crossBlock | 0.150 | 0.938 |
| compressionhelpers.weightedHammingNEON | 0.105 | 0.484 |
| postingedge.(*topK).siftDown | 0.081 | 0.085 |
| runtime.(*spanInlineMarkBits).init | 0.066 | 0.066 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.049 | 0.572 |
| compressionhelpers.(*RQMultiBitCode).weightedHamming | 0.025 | 0.509 |
| runtime.(*mspan).init | 0.022 | 0.022 |
| postingedge.(*topK).push | 0.015 | 0.111 |
| runtime.memclrNoHeapPointers | 0.011 | 0.011 |
| postingedge.(*topK).siftUp | 0.009 | 0.010 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).header | 0.008 | 0.014 |

*asentar*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.usleep | 0.429 | 0.429 |
| runtime.pthread_cond_signal | 0.356 | 0.356 |
| runtime.pthread_cond_wait | 0.155 | 0.155 |
| compressionhelpers.weightedHammingAsm | 0.128 | 0.128 |
| asm.dot_neon | 0.105 | 0.105 |
| postingedge.(*simHeal).completeBatch.func5.1 | 0.047 | 0.456 |
| runtime.memclrNoHeapPointers | 0.046 | 0.046 |
| compressionhelpers.weightedHammingNEON | 0.042 | 0.171 |
| runtime.mallocgcSmallScanNoHeaderSC2 | 0.039 | 0.197 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.019 | 0.210 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).header | 0.013 | 0.014 |
| runtime.newArenaMayUnlock | 0.011 | 0.011 |

*inversas*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).accepts | 0.024 | 0.024 |
| asm.dot_neon | 0.009 | 0.009 |
| postingedge.(*simHeal).offerAt | 0.005 | 0.006 |
| postingedge.(*simHeal).crossByCode | 0.002 | 0.047 |
| pprof.SetGoroutineLabels | 0.001 | 0.004 |
| context.(*valueCtx).Value | 0.001 | 0.002 |
| runtime.memmove | 0.001 | 0.001 |
| postingedge.(*simIndex).vec | 0.001 | 0.001 |
| pprof.runtime_setProfLabel | 0.001 | 0.001 |
| runtime.efaceeq | 0.000 | 0.001 |
| runtime.memequal0 | 0.000 | 0.000 |
| abi.(*Type).IsDirectIface | 0.000 | 0.000 |

*contabilidad*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).poolOffer | 0.044 | 0.044 |
| syscall.Syscall6 | 0.034 | 0.034 |
| runtime.memclrNoHeapPointers | 0.033 | 0.033 |
| runtime.pthread_cond_signal | 0.017 | 0.017 |
| runtime.(*spanInlineMarkBits).init | 0.010 | 0.010 |
| postingedge.(*simHeal).crossBlock | 0.008 | 0.061 |
| postingedge.(*simIndex).provisional.func1 | 0.004 | 0.063 |
| postingedge.(*simHeal).crossByCode | 0.004 | 0.052 |
| compressionhelpers.maxAbs | 0.003 | 0.003 |
| postingedge.(*simHeal).completeBatch | 0.002 | 0.019 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).encodeRotatedQuery | 0.002 | 0.014 |
| compressionhelpers.weightedHammingAsm | 0.002 | 0.002 |

*fuera*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.pthread_cond_signal | 0.259 | 0.259 |
| syscall.rawsyscalln | 0.257 | 0.257 |
| syscall.Syscall6 | 0.089 | 0.089 |
| postingedge.(*searchScratch).collectEndpoints | 0.036 | 0.058 |
| runtime.memclrNoHeapPointers | 0.033 | 0.033 |
| visited.(*SparseSet).CheckAndVisit | 0.025 | 0.025 |
| runtime.memmove | 0.017 | 0.017 |
| postingedge.(*posting).key | 0.016 | 0.016 |
| compressionhelpers.weightedHammingAsm | 0.012 | 0.012 |
| asm.hamming_bitwise | 0.012 | 0.012 |
| maps.(*groupReference).key | 0.011 | 0.011 |
| asm.dotByteUDOTAsm | 0.008 | 0.008 |

*(sin etiqueta)*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.pthread_cond_wait | 0.712 | 0.712 |
| runtime.usleep | 0.278 | 0.278 |
| runtime.pthread_cond_signal | 0.038 | 0.038 |
| runtime.(*sweepLocked).sweep | 0.006 | 0.033 |
| runtime.lock2 | 0.004 | 0.136 |
| runtime.pthread_kill | 0.004 | 0.004 |
| runtime.lock | 0.002 | 0.139 |
| runtime.(*spanInlineMarkBits).init | 0.002 | 0.002 |
| runtime.tryDeferToSpanScan | 0.002 | 0.002 |
| runtime.newArenaMayUnlock | 0.002 | 0.002 |
| runtime.(*sysMemStat).add | 0.001 | 0.001 |
| runtime.(*mspan).moveInlineMarks | 0.001 | 0.003 |

## 0:hoy:16:votes:complete=16/1:code16

El perfil cubre r1, r2, r3 (148 500 vectores llegados); 273.3 s de reloj; CPU del proceso en su ventana 2 075.6 s, del perfil 1 536.8 s (cobertura 74.0 %, periodo 10.0 ms). La retirada, las medidas y el grafo de centroides van aparte (fuera).

**Las cinco partes, ms de CPU por vector llegado.** Dentro: en las regiones que cuenta el coste (los cruces, completar, leer el depósito), escaladas a sus contadores: el perfil da el reparto dentro de cada región, el contador su total, y su suma es el coste. Fuera: lo demás del sanado, que el coste no cuenta (los votos escalados a su contador; lo que no tiene contador, tal cual). La última columna, el perfil sin escalar.

| parte | dentro del coste | fuera del coste | en total | perfil crudo |  |
| --- | --- | --- | --- | --- | --- |
| cruce | 3.769 | 0.000 | 3.769 | 2.635 |  |
| votos | 0.000 | 7.106 | 7.106 | 5.192 | de él, recontar los votos: 7.084; los recuentos que planean un bloque, 0.279 por tiempo y 0.214 por listas |
| asentar | 0.013 | 0.927 | 0.940 | 0.934 |  |
| inversas | 0.165 | 0.000 | 0.165 | 0.115 |  |
| contabilidad | 0.368 | 0.008 | 0.376 | 0.264 | sin la llegada simulada, 0.069 (el coste cuenta 0.69 en su lugar) |
| **las cinco** | **4.315** | **8.041** | **12.356** | 9.141 |  |
| el coste de los contadores, sin la llegada | 4.315 |  |  |  | con la llegada contada: 5.005 |

Factores de escala (contador / perfil) por región: los cruces (crossAll) 1.43, completar (rank, exactas, ofertas) 1.90, leer el depósito al asentarse 1.49, contar los votos (vote) 1.37, la llegada simulada (lista provisional, avisos) 1.05, el grafo de centroides (solo contadores) 1.55.

**Por trozo:**

| trozo | ms por vector, escalado | crudo | % del perfil | región de los contadores |
| --- | --- | --- | --- | --- |
| asentar/cercanos | 0.927 | 0.927 | 9.0 | ninguna |
| asentar/deposito | 0.002 | 0.001 | 0.0 | leer el depósito al asentarse |
| asentar/mal-exactas | 0.003 | 0.001 | 0.0 | completar (rank, exactas, ofertas) |
| asentar/mal-rank | 0.008 | 0.004 | 0.0 | completar (rank, exactas, ofertas) |
| contabilidad/bloque | 0.111 | 0.078 | 0.8 | los cruces (crossAll) |
| contabilidad/completar | 0.003 | 0.001 | 0.0 | completar (rank, exactas, ofertas) |
| contabilidad/contadores | 0.005 | 0.005 | 0.0 | ninguna |
| contabilidad/deposito | 0.012 | 0.008 | 0.1 | leer el depósito al asentarse |
| contabilidad/llegada | 0.069 | 0.066 | 0.6 | la llegada simulada (lista provisional, avisos) |
| contabilidad/oferta | 0.242 | 0.169 | 1.6 | los cruces (crossAll) |
| contabilidad/provisional | 0.001 | 0.001 | 0.0 | ninguna |
| contabilidad/settle | 0.002 | 0.002 | 0.0 | ninguna |
| cruce/rank | 3.769 | 2.635 | 25.5 | los cruces (crossAll) |
| inversas/inversas | 0.165 | 0.115 | 1.1 | los cruces (crossAll) |
| votos/plan | 0.022 | 0.022 | 0.2 | ninguna |
| votos/recuento | 7.084 | 5.171 | 50.0 | contar los votos (vote) |
| fuera/grafo | 0.059 | 0.038 | 0.4 | el grafo de centroides (solo contadores) |
| fuera/medida | 0.689 | 0.689 | 6.7 | ninguna |
| fuera/retirada | 0.006 | 0.006 | 0.1 | ninguna |
| (sin etiqueta) | 0.408 | 0.408 | 3.9 | (GC y runtime) |

**Frente a los contadores de los mismos pasos,** ms por vector llegado (los contadores leen el uso de recursos del proceso alrededor de cada región: llevan el GC de fondo que cayó en ella, que el perfil deja sin etiqueta):

| región | contador | perfil | perfil / contador |
| --- | --- | --- | --- |
| los cruces (crossAll) | 4.288 | 2.998 | 0.699 |
| completar (rank, exactas, ofertas) | 0.014 | 0.007 | 0.526 |
| leer el depósito al asentarse | 0.013 | 0.009 | 0.670 |
| contar los votos (vote) | 7.084 | 5.171 | 0.730 |
| la llegada simulada (lista provisional, avisos) | 0.069 | 0.066 | 0.951 |
| el grafo de centroides (solo contadores) | 0.059 | 0.038 | 0.644 |
| buscar los postings más cercanos (reloj, en ninguna CPU) | 52.0 s de reloj | 0.927 |  |

Por vector llegado en la ventana: 93 877 distancias por código en los cruces, 1.0 estimadores, 81 en completar; 36.5 lecturas inversas, 16.0 del depósito, 5.8 exactas de completar.

**Paso a paso,** ms por vector llegado del paso, escalados a los contadores del paso, sin la llegada:

| paso | cruce | votos | asentar | inversas | contabilidad | coste de los contadores | votos (contador) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 3.846 | 6.822 | 0.951 | 0.162 | 0.372 | 4.387 | 6.802 |
| r2 | 3.717 | 7.163 | 0.939 | 0.164 | 0.380 | 4.263 | 7.141 |
| r3 | 3.746 | 7.333 | 0.931 | 0.169 | 0.375 | 4.294 | 7.310 |

**Los contadores frente a codearms-1m.json** (otra sesión: la diferencia es la del perfil y la de la máquina):

| paso | cruces, aquí | allí | completar, aquí | allí | votos, aquí | allí | distancias por código, aquí | allí |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1 | 4.359 | 6.257 | 0.015 | 0.014 | 6.802 | 6.765 | 96 359 | 96 359 |
| r2 | 4.236 | 6.151 | 0.014 | 0.013 | 7.141 | 7.091 | 92 439 | 92 439 |
| r3 | 4.268 | 6.214 | 0.013 | 0.013 | 7.310 | 7.257 | 92 834 | 92 834 |

**Las funciones que más se llevan,** propias (la hoja de la pila) y acumuladas, ms por vector llegado:

*cruce*

| función | propia | acumulada |
| --- | --- | --- |
| compressionhelpers.weightedHammingAsm | 1.127 | 1.127 |
| postingedge.(*simHeal).crossBlock | 0.458 | 2.635 |
| compressionhelpers.weightedHammingNEON | 0.310 | 1.438 |
| postingedge.(*topK).siftDown | 0.265 | 0.278 |
| compressionhelpers.(*CenteredBinaryRQDistancer).Distance | 0.145 | 1.705 |
| compressionhelpers.(*RQMultiBitCode).weightedHamming | 0.078 | 1.516 |
| runtime.(*spanInlineMarkBits).init | 0.065 | 0.065 |
| postingedge.(*topK).push | 0.049 | 0.361 |
| postingedge.(*topK).siftUp | 0.031 | 0.032 |
| compressionhelpers.(*CenteredBinaryRotationalQuantizer).header | 0.024 | 0.044 |
| runtime.(*mspan).init | 0.022 | 0.022 |
| math.Float32frombits | 0.016 | 0.016 |

*votos*

| función | propia | acumulada |
| --- | --- | --- |
| asm.dot_neon | 3.196 | 3.196 |
| postingedge.(*simHeal).vote.func1 | 0.988 | 5.134 |
| slices.BinarySearch[go.shape.[]uint64,go.shape.uint64] | 0.242 | 0.243 |
| postingedge.(*simHeal).vote.func1.1 | 0.237 | 3.655 |
| slices.partitionCmpFunc[go.shape.struct { postingedge.p uint32; postingedge.votes uint32; postingedge.rank int32 }] | 0.067 | 2.248 |
| distancer.CosineDistanceProvider.SingleDist | 0.065 | 3.296 |
| runtime.asyncPreempt | 0.055 | 0.055 |
| cmp.Compare[go.shape.uint32] | 0.051 | 0.051 |
| cmp.Compare[go.shape.float32] | 0.041 | 0.041 |
| slices.insertionSortCmpFunc[go.shape.struct { postingedge.p uint32; postingedge.votes uint32; postingedge.rank int32 }] | 0.040 | 1.172 |
| runtime.pthread_cond_signal | 0.035 | 0.035 |
| asm.Dot_Neon | 0.035 | 3.231 |

*asentar*

| función | propia | acumulada |
| --- | --- | --- |
| asm.dot_neon | 0.869 | 0.869 |
| runtime.pthread_cond_signal | 0.022 | 0.022 |
| postingedge.(*simHeal).complete.func1 | 0.013 | 0.904 |
| asm.Dot_Neon | 0.008 | 0.877 |
| distancer.CosineDistanceProvider.SingleDist | 0.007 | 0.887 |
| runtime.memclrNoHeapPointers | 0.004 | 0.004 |
| postingedge.(*topK).siftDown | 0.002 | 0.002 |
| postingedge.(*topK).worst | 0.001 | 0.001 |
| runtime.nanotime1 | 0.001 | 0.001 |
| runtime.newstack | 0.001 | 0.004 |
| atomic.(*Uint32).CompareAndSwap | 0.001 | 0.001 |
| runtime.casgstatus | 0.001 | 0.003 |

*inversas*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).accepts | 0.078 | 0.078 |
| asm.dot_neon | 0.011 | 0.011 |
| postingedge.(*simHeal).crossByCode | 0.006 | 0.115 |
| postingedge.(*simHeal).offerAt | 0.005 | 0.007 |
| pprof.SetGoroutineLabels | 0.004 | 0.011 |
| context.(*valueCtx).Value | 0.002 | 0.005 |
| runtime.efaceeq | 0.002 | 0.003 |
| postingedge.(*simHeal).tagWorker | 0.002 | 0.013 |
| pprof.runtime_setProfLabel | 0.002 | 0.002 |
| runtime.memmove | 0.001 | 0.001 |
| postingedge.(*simIndex).vec | 0.001 | 0.001 |
| runtime.memequal0 | 0.001 | 0.001 |

*contabilidad*

| función | propia | acumulada |
| --- | --- | --- |
| postingedge.(*simHeal).poolOffer | 0.140 | 0.140 |
| runtime.memclrNoHeapPointers | 0.047 | 0.047 |
| runtime.pthread_cond_signal | 0.032 | 0.032 |
| syscall.Syscall6 | 0.029 | 0.029 |
| postingedge.(*simHeal).crossBlock | 0.025 | 0.194 |
| runtime.(*spanInlineMarkBits).init | 0.015 | 0.015 |
| postingedge.(*simHeal).crossByCode | 0.013 | 0.166 |
| runtime.memmove | 0.005 | 0.005 |
| pprof.SetGoroutineLabels | 0.003 | 0.012 |
| runtime.efaceeq | 0.002 | 0.004 |
| context.(*valueCtx).Value | 0.002 | 0.007 |
| pprof.runtime_setProfLabel | 0.002 | 0.002 |

*fuera*

| función | propia | acumulada |
| --- | --- | --- |
| syscall.rawsyscalln | 0.253 | 0.253 |
| runtime.pthread_cond_signal | 0.167 | 0.167 |
| runtime.memclrNoHeapPointers | 0.065 | 0.065 |
| postingedge.(*searchScratch).collectEndpoints | 0.039 | 0.064 |
| visited.(*SparseSet).CheckAndVisit | 0.024 | 0.024 |
| runtime.memmove | 0.020 | 0.020 |
| compressionhelpers.weightedHammingAsm | 0.015 | 0.015 |
| postingedge.(*posting).key | 0.015 | 0.015 |
| asm.hamming_bitwise | 0.014 | 0.014 |
| maps.(*groupReference).key | 0.013 | 0.013 |
| syscall.Syscall6 | 0.009 | 0.009 |
| maps.probeSeq.next | 0.007 | 0.007 |

*(sin etiqueta)*

| función | propia | acumulada |
| --- | --- | --- |
| runtime.pthread_cond_wait | 0.241 | 0.241 |
| runtime.pthread_cond_signal | 0.079 | 0.079 |
| runtime.usleep | 0.064 | 0.064 |
| runtime.kevent | 0.003 | 0.003 |
| runtime.findRunnable | 0.003 | 0.297 |
| runtime.globrunqgetbatch | 0.001 | 0.002 |
| runtime.lock2 | 0.001 | 0.035 |
| runtime.wakep | 0.001 | 0.082 |
| runtime.schedule | 0.001 | 0.303 |
| runtime.(*spanInlineMarkBits).init | 0.001 | 0.001 |
| runtime.unlock2 | 0.001 | 0.002 |
| runtime.runqget | 0.001 | 0.001 |

