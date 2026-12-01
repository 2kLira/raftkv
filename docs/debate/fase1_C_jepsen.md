# Fase 1, rol C: el tester estilo Jepsen

Mi posición es simple: un Raft sin historias verificadas es una afirmación, no un sistema. El README que le importa a un reclutador técnico no dice "implementé Raft"; dice "esta semilla rompía la linealizabilidad, este es el bug, este el commit que lo arregla".

## Lenguaje: Rust, con núcleo sin IO

Rust, y no por velocidad. En Go el no determinismo se cuela por todas partes: el scheduler de goroutines, `select` que elige al azar entre canales listos, la iteración de mapas aleatoria por diseño, `time.Now()` llamado desde cualquier rincón. En Rust el núcleo de Raft se escribe como una máquina de estados pura: recibe un evento (mensaje, tick, resultado de disco) y devuelve una lista de efectos (enviar, persistir, responder al cliente). Nada de tokio dentro del núcleo, nada de `HashMap` con `RandomState` (se usa `BTreeMap`), nada de hilos. Tokio solo aparece en el binario real para los benchmarks.

## Qué tiene que ser inyectable

Cuatro cosas, sin excepciones. El tiempo: el núcleo nunca lee un reloj, recibe ticks; cada nodo tiene su propio reloj virtual con deriva y desfase configurables. La red: un trait de transporte cuya implementación simulada es una cola de prioridad ordenada por (tiempo de entrega, número de secuencia), capaz de perder, retrasar, duplicar y reordenar. El disco: un almacenamiento simulado que distingue bytes escritos de bytes durables; un crash descarta todo lo que no pasó por fsync, y puede truncar a medias la última entrada. La aleatoriedad: un único ChaCha8 sembrado del que se derivan, por separado, los timeouts de elección de cada nodo, el nemesis y la carga de clientes, para que cambiar la carga no altere el calendario de fallas.

## Hitos y lo que queda fuera

El hito cero va antes que Raft: simulador, generador de carga y checker funcionando contra un KV de un solo nodo, más una versión deliberadamente rota (lee de una réplica atrasada) que el checker tiene que reprobar. Después elección de líder; luego replicación del log con sesiones de cliente (id de cliente más número de secuencia, para que un reintento no aplique dos veces); luego persistencia y crashes; luego snapshots con InstallSnapshot; al final el binario TCP y los benchmarks con 3 y 5 nodos. Membresía solo como cambio de un servidor a la vez, y solo si sobra tiempo. Fuera: joint consensus, lecturas por lease, sharding, transacciones. Las lecturas van por ReadIndex o por el log.

## Cómo se prueba

El checker es estilo Porcupine/Knossos: algoritmo WGL sobre un modelo de registro con read, write y compare-and-set, particionado por llave. Cada write lleva un valor único. Las operaciones que expiran se registran como indeterminadas: pudieron ocurrir o no, y su ventana se extiende hasta el final de la historia.

Además corre una segunda carga, list-append estilo Elle, porque detecta pérdidas de forma directa. Una escritura confirmada perdida es exactamente esto: un append al que el cliente recibió ok, y una lectura cuya invocación empezó después de ese ok devuelve una lista que no lo contiene, o al final, tras sanar la red y esperar convergencia, la lectura final de algún nodo no lo incluye.

El catálogo de nemesis: particiones mayoría y minoría, puente (un nodo ve a ambos lados), aislar al líder justo después de que acepta una escritura; kill y restart con pérdida de lo no sincronizado; pausa de proceso; desfase de reloj (la prueba demuestra que no importa porque no hay leases); duplicar, reordenar y retrasar mensajes; y un modo de fsync mentiroso que debe producir fallas detectables. Para validar el propio harness hay bugs sembrados a propósito: no persistir votedFor, comprometer entradas de términos anteriores contando réplicas (la figura 8 del paper), servir lecturas desde un seguidor. Cada uno debe tener su semilla que lo exhibe.

`repro --seed N` reproduce una historia idéntica byte a byte. CI corre cada semilla dos veces y compara el hash de la traza; si difieren, el simulador tiene una fuga de no determinismo y eso se trata como bug crítico. Cuando una semilla falla se guarda en un corpus de regresión y se minimiza el calendario del nemesis quitando fallas mientras el checker siga reprobando.

Benchmarks: dos núcleos y loopback miden más al sistema operativo que a Raft. Se reportan con p50, p99 y configuración exacta, pero el resultado que vale es el número de semillas ejecutadas sin una sola violación.
