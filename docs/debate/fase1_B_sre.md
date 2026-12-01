# Fase 1, propuesta B: la mirada del SRE de guardia

Mi criterio es uno solo. Si a las 3 de la mañana un nodo no arranca, tengo que saber por qué con una línea de log y un comando. Todo lo demás es secundario.

## Lenguaje: Go

Go, sin mucho drama. Compila rápido en 2 núcleos (Rust con tokio y serde en esta máquina va a convertir cada iteración en una pausa para café), trae `log/slog` con salida JSON, `net/http/pprof`, `runtime/trace` y race detector de serie. El reclutador lee Go sin glosario. El argumento de seguridad de memoria de Rust pesa poco aquí: los bugs que importan en Raft son de lógica (términos, índices, persistir antes de responder), no de punteros. Y porcupine existe en el proxy de Go para validar nuestro checker contra uno conocido.

## Arquitectura

La decisión central: el núcleo de Raft es una máquina de estados pura, sin goroutines, sin reloj, sin red, sin disco. Recibe mensajes y ticks, devuelve un lote con mensajes a enviar, entradas a persistir y entradas comprometidas. No es elegancia: es lo que hace posible el simulador determinista.

Módulos: `raft` (núcleo puro), `wal` (segmentos append-only con CRC32 por registro y fsync antes de responder cualquier voto o append), `snap` (escritura a archivo temporal, fsync, rename atómico, fsync del directorio), `transport` (una conexión TCP persistente por par, frames con longitud y gob, reconexión con backoff exponencial con tope), `kv` (mapa en memoria más tabla de deduplicación por cliente y número de secuencia), `server` (API HTTP para clientes), `sim`, `checker`, y dos binarios: `raftkv` y `raftctl`.

Observabilidad desde el día uno, no al final. Cada línea de log en JSON lleva siempre `node`, `term`, `role`, `commit`, `applied` y un campo `event` con vocabulario cerrado (`became_leader`, `vote_granted`, `step_down`, `wal_truncated`, `snapshot_installed`...). Cada cambio de rol registra la razón. En `/metrics`, formato Prometheus: término actual, rol, commit y applied index, `leader_changes_total`, histograma de fsync del WAL, histograma de latencia de propuesta, último contacto por par en segundos, mensajes descartados, duración de snapshot. `/status` devuelve JSON con la vista del nodo, y `raftctl status` consulta a todos y pinta una tabla: quién es líder, quién va atrasado y por cuántas entradas.

Arranque y recuperación: cargar el último snapshot válido, reproducir el WAL encima, iniciar como seguidor. Si el último registro tiene CRC inválido es una escritura rota por crash: se trunca y se registra `wal_truncated` con el offset. Si la corrupción está a mitad de archivo, el nodo se niega a arrancar con un error que dice archivo y offset. Nunca borrar datos en automático. Pre-vote y check-quorum entran en el alcance, porque un nodo que vuelve de una partición no debe tumbar al líder con un término inflado; eso es precisamente la recuperación sola que quiero. Disco lento: se mide y se alerta en log por encima de 100 ms de fsync, sin heurísticas ingeniosas que degraden al líder.

## Hitos

H0, esqueleto, logging estructurado y simulador vacío. H1, elección de líder con pre-vote, probada solo en el simulador. H2, replicación, WAL, KV con deduplicación y checker de linealizabilidad corriendo sobre historias simuladas. H3, binario real sobre TCP, `raftctl`, métricas y prueba de kill -9. H4, snapshots e InstallSnapshot. H5, benchmarks. H6, si sobra tiempo, cambios de membresía de un servidor a la vez.

Fuera: joint consensus, leases de líder, multi-raft, TLS y autenticación, descubrimiento dinámico, compresión. Las lecturas pasan por el log; ReadIndex solo si H5 sale holgado.

## Cómo se prueba

El simulador controla reloj, red y disco con un único PRNG sembrado: particiones, pérdida, retraso, reordenamiento, duplicados, crash que pierde lo no sincronizado y fsync lento. En cada paso verifica los invariantes del paper (un líder por término, log matching, leader completeness, state machine safety). Cuando algo falla imprime la semilla y el comando exacto para reproducirlo, y vuelca la traza en JSON lines legible con `jq`. Se corren miles de semillas cortas y se guardan las que rompen.

El checker propio (Wing y Gong particionado por llave) se valida contra porcupine con historias conocidas buenas y malas. Además, un script levanta 3 procesos reales, hace kill -9 al azar durante carga y pasa la historia al checker.

Benchmarks con 3 y 5 nodos, fsync activado, reportando p50, p99 y p999 junto a throughput, más la máquina y la advertencia honesta de que 5 nodos en 2 núcleos sobre loopback miden contención de CPU tanto como Raft. Un número sin contexto no le sirve a nadie de guardia.
