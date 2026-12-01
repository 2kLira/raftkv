# Fase 1, rol A: el purista del paper

La Figura 2 de Ongaro y Ousterhout no es una sugerencia, es un contrato. Cada atajo que veo en implementaciones de estudiante (commitear por conteo una entrada de un término viejo, responder un RPC antes de persistir `currentTerm`, leer del líder sin confirmar que sigue siéndolo) es uno de los bugs que el paper ya documentó. Este proyecto tiene que demostrar que el autor leyó el contrato, y que lo puede probar.

## Lenguaje: Rust

Rust. El requisito que más pesa es el simulador determinista con semilla, y Go juega en contra: el scheduler de goroutines no es reproducible, `select` elige ramas al azar y la iteración de mapas está aleatorizada a propósito. Se puede disciplinar, pero cada `go` olvidado cuesta horas. En Rust el núcleo de Raft se escribe como una máquina de estado sin I/O, sin runtime async y sin hilos, y el compilador impide que alguien meta un `tokio::spawn` ahí dentro. Además los `enum` con `match` exhaustivo hacen que los mensajes de la Figura 2 (RequestVote, AppendEntries, InstallSnapshot y sus respuestas) no puedan quedar sin manejar en algún estado.

## Arquitectura

Cuatro crates. `raft-core` es puro: recibe entradas (tick lógico, mensaje entrante, propuesta, petición de lectura) y devuelve un lote de salidas en orden estricto: estado duro a persistir, entradas a persistir, mensajes a enviar, entradas commiteadas para aplicar. La regla de la Figura 2 queda codificada en el tipo: los mensajes de un lote solo se entregan después de que su almacenamiento confirmó la escritura. El temporizador de elección aleatorio (sección 5.2) sale de un RNG que el host le inyecta, nunca de `rand::thread_rng`.

`raft-kv` es la máquina de estado del KV con sesiones de cliente (`clientId`, número de secuencia) para semántica exactly-once, como pide la sección 8 y el capítulo 6.3 de la tesis. Sin esto, un reintento de `PUT` tras timeout rompe la linealizabilidad y el checker lo va a encontrar.

`raft-sim` es un simulador de eventos discretos, de un solo hilo, con reloj virtual y un `ChaCha8Rng` sembrado. Modela pérdida, retraso, reordenamiento, duplicación, particiones y caídas donde se pierde todo lo no sincronizado a disco. Misma semilla, misma traza, byte por byte.

`raft-node` es el host real: TCP con tokio, WAL con `fsync`, y nada de lógica de consenso. Si hay un `if term >` fuera de `raft-core`, está mal.

## Hitos

Primero elección de líder junto con el simulador, porque nada se escribe sin poder reproducirlo. Segundo, replicación con la restricción de elección (5.4.1) y la regla de commit de 5.4.2: el líder solo cuenta réplicas de entradas de su propio término; las anteriores se commitean de forma indirecta. El escenario de la Figura 8 entra como test de regresión con nombre propio. Tercero, el KV con sesiones y lecturas por ReadIndex (tesis 6.4), que exige que el líder haya commiteado su entrada no-op del término antes de servir lecturas (sección 8). Cuarto, snapshots según la sección 7, con `lastIncludedIndex`, `lastIncludedTerm` y la configuración incluida en el snapshot; InstallSnapshot en un solo chunk está bien. Quinto, si da el tiempo, membresía de un servidor a la vez (tesis 4.1), con la configuración vigente desde que se agrega al log y no desde que se commitea, y con el parche que Ongaro publicó en 2015: el líder no propone un cambio hasta haber commiteado una entrada de su término. Sexto, transporte real y benchmarks.

Fuera, sin culpa: joint consensus (sección 6 del paper), lecturas por lease (dependen de cotas de reloj que no vamos a justificar), PreVote, transferencia de liderazgo, pipelining y batching agresivo.

## Pruebas

Después de cada evento del simulador se verifican las cinco propiedades de la Figura 3: Election Safety, Leader Append-Only, Log Matching, Leader Completeness y State Machine Safety. Un fallo imprime la semilla y la traza. CI barre miles de semillas por corrida y cualquier semilla fallida se vuelve test permanente.

El checker de linealizabilidad lo escribimos nosotros con el algoritmo de Wing y Gong con la poda de Lowe (el mismo de Porcupine), particionando el historial por llave. Las operaciones que terminaron en timeout se registran como pendientes, nunca como fallidas, porque pudieron haberse aplicado.

Los benchmarks corren en `raft-node` real con 3 y 5 nodos en localhost, `fsync` activado, reportando throughput y latencia p50, p99 y p999 con carga cerrada y abierta. Con 2 núcleos lo honesto es reportar la comparación 3 contra 5 y el costo del `fsync`, no números absolutos.
