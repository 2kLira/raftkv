# Decisiones de diseño

Este documento registra cómo se decidió la arquitectura de raftkv. Tres revisores con prioridades opuestas propusieron por separado sin verse entre sí (A, purista del paper de Raft; B, SRE de guardia; C, tester estilo Jepsen), después cada uno atacó las propuestas de los otros dos con escenarios concretos, y al final yo arbitré. Las propuestas y los ataques completos están en `docs/debate/`.

La regla del arbitraje fue simple: gana el escenario concreto, no el argumento de autoridad. Si alguien mostraba una secuencia de eventos que terminaba en una escritura confirmada perdida, una lectura vieja o un clúster sin progreso, su posición entraba aunque costara alcance.

Ningún desacuerdo importante sobrevivió al ataque. El último en pie (PreVote) se cerró con una réplica explícita de A, que está al final de `fase2_A_ataque.md`.

## 1. Lenguaje: Rust

A y C propusieron Rust desde el inicio, B propuso Go por tiempo de compilación, `slog` y porque el reclutador lo lee sin glosario.

El ataque que decidió esto fue doble y vino de A y C por separado: en Go la iteración de mapas está aleatorizada a propósito, así que un `for id := range peers` en el envío de heartbeats cambia el orden de los mensajes entre corridas y una semilla que falla en CI pasa en local. El bug se archiva como flaky. B lo concedió en su ataque y cambió su voto.

Tenían razón A y C. Lo que se descartó de B fue el lenguaje, no el argumento de fondo: el tiempo de compilación en 2 núcleos sí importa, y por eso tomé dos decisiones propias como árbitro. El núcleo no tiene dependencias externas, ni siquiera `rand`: el PRNG es un xoshiro256\*\* de 40 líneas, sembrado con splitmix64, auditado contra los vectores de referencia. Y el binario real usa `std::net` con hilos en lugar de tokio, porque con 3 a 5 nodos y una conexión por par un runtime async no compra nada y sí cuesta minutos de compilación y una superficie de no determinismo más. Esto contradice a A, que quería tokio en el nodo, y coincide con C, que lo quería lejos del núcleo.

## 2. PreVote y CheckQuorum: dentro

A los dejó fuera porque "no cambian la seguridad". B y C los querían.

El escenario de B fue el que pesó: 3 nodos, se cae solo el enlace n1–n3, n2 ve a ambos. Sin PreVote ni CheckQuorum, n3 y n1 se turnan inflando el término y tumbándose mutuamente para siempre, que es el patrón del incidente de Cloudflare con etcd en 2020. Y lo peor: el checker de linealizabilidad aprueba esa historia, porque todo expira como indeterminado y una historia donde nada responde es trivialmente linealizable.

A concedió en su réplica y fijó las condiciones que adopto tal cual. El pre-voto viaja con `term+1`, `lastLogIndex` y `lastLogTerm` pero no modifica `currentTerm` ni `votedFor` y no se persiste. Un nodo lo concede solo si el log del candidato está al día (5.4.1) y si no ha oído a un líder válido dentro del election timeout mínimo. El líder renuncia si en un election timeout no oye a una mayoría. El puente entra como test con nombre propio y con una aserción de vivacidad.

Tenía razón B. Se descartó la postura original de A.

## 3. Lecturas: ReadIndex con la no-op del término

B proponía lecturas por el log (correcto pero perezoso), C dejaba abierto "ReadIndex o el log", A exigía ReadIndex con la no-op commiteada.

El ataque número 1 de A lo cerró. Con 5 nodos, S1 commitea `x=2` en el índice 5, responde ok y se cae antes de propagar el nuevo commitIndex. S2 gana el término 3 con su commitIndex en 4, toma readIndex 4, confirma liderazgo con un heartbeat a la mayoría y devuelve `x=1`. Lectura vieja, posterior al ok. Un líder recién electo no conoce su commitIndex real hasta commitear una entrada de su propio término (sección 8 del paper, 6.4 de la tesis).

Tenía razón A. B lo concedió. Se descartaron las lecturas por el log y las lecturas por lease (estas últimas por unanimidad: dependen de cotas de reloj que no vamos a justificar).

## 4. Qué verifica el harness: invariantes internos más historias de clientes

C proponía verificar solo historias de clientes con un checker, A proponía además verificar las propiedades de la Figura 3 en cada paso.

A mostró que con el bug de la Figura 8 sembrado, una escritura confirmada se pierde y si lo siguiente que pasa con esa llave es otra escritura, la historia es linealizable y el checker da verde. Un chequeo de State Machine Safety sobre lo que aplica cada nodo lo atrapa en el paso exacto.

Tenía razón A. Se verifican las dos cosas: Election Safety, Log Matching, Leader Completeness y State Machine Safety en el simulador después de cada evento, y linealizabilidad sobre la historia de clientes al final de cada semilla.

## 5. Modelo del checker: list-append, no registro

A y B proponían un modelo de registro con read, write y compare-and-set, C proponía además list-append estilo Elle.

El ataque número 2 de C fue el más fino del debate. Si la tabla de sesiones de deduplicación no viaja en el snapshot, un nodo que se puso al día por InstallSnapshot y luego gana una elección aplica dos veces un reintento. Con el modelo de registro el write original quedó indeterminado, así que el checker lo puede linealizar en la posición que le convenga y aprueba la historia. Con list-append la lectura devuelve `[..., x, y, x]`, que es imposible, y el checker la reprueba.

Tenía razón C. El modelo principal es list-append: cada append lleva un valor único, una lectura devuelve la lista entera. El checker es Wing y Gong con memoización de estados (la poda de Lowe), particionado por llave, con las operaciones que expiran tratadas como indeterminadas. Encima corre un detector directo de escrituras confirmadas perdidas. Se descartó el modelo de registro y con él compare-and-set, que no añade nada al argumento.

## 6. La tabla de sesiones viaja en el snapshot

Consecuencia directa del punto anterior. Nadie se opuso una vez que C mostró el escenario. Un snapshot contiene el mapa de datos, la tabla de sesiones (último seq y su respuesta por cliente), `lastIncludedIndex`, `lastIncludedTerm` y la configuración.

## 7. Disco: el código real de recuperación corre dentro del simulador

Este fue el desacuerdo más importante sobre pruebas. A y C simulaban un disco que pierde lo no sincronizado, pero sobre un disco de juguete; B especificaba bien el WAL real (CRC por registro, truncar solo la cola rota, negarse a arrancar si la corrupción está a mitad del archivo, snapshot con archivo temporal, rename y fsync del directorio) pero lo probaba con kill -9. C atacó a B con precisión: kill -9 no pierde el page cache, así que nunca ejercita la pérdida de fsync. B atacó a A y C con la misma precisión: el WAL real de ellos ni siquiera estaba especificado y un registro roto al final lo iba a dejar en crash loop.

Los dos tenían razón sobre el otro. Mi decisión como árbitro: el formato del WAL, su codificación con CRC y su lógica de recuperación son un solo módulo que escribe sobre un trait de archivo. En producción ese trait es un archivo real con `sync_data`. En el simulador es un archivo que distingue bytes escritos de bytes durables, y un crash descarta lo no sincronizado y puede dejar la última escritura cortada a la mitad. Así el código que se ejecuta al arrancar tras un corte de luz es el mismo que el nemesis tortura miles de veces por semilla.

Lo que no cubre: el fsync del directorio al crear archivos y el rename atómico solo se ejercitan en el binario real. Para acotarlo el WAL es un solo archivo por nodo que se crea una vez (con fsync del directorio en ese momento) y el snapshot sigue la receta de B. Se descartó probar pérdida de energía real con lazyfs: no hay FUSE en este entorno.

## 8. Determinismo verificado, no afirmado

C propuso correr cada semilla dos veces y comparar el hash de la traza. A y B lo adoptaron en sus ataques. Se implementa como test: si dos corridas de la misma semilla difieren en un solo byte de la traza, falla. Además el núcleo no usa `HashMap` en ningún lado que afecte orden de mensajes.

## 9. El harness se valida rompiendo el código a propósito

Propuesto por C. Hay bugs sembrados que se activan por bandera de configuración y cada uno tiene que ser detectado por alguna semilla: no persistir `votedFor`, commitear entradas de términos anteriores contando réplicas (Figura 8), servir lecturas sin ReadIndex, olvidar la tabla de sesiones en el snapshot. Si algún día una de estas banderas deja de ser detectada, el harness se volvió ciego y el build falla.

## 10. Orden de los hitos: el checker primero

A empezaba por la elección de líder, C por el checker probado contra un KV de un nodo y una versión rota a propósito. A concedió. Tenía razón C: un checker que nunca reprobó nada no demuestra nada.

## 11. Observabilidad en el nodo real, antes de los benchmarks

El ataque número 3 de B: sin contador de cambios de líder ni histograma de fsync, un p999 de 2 segundos en 5 nodos se publica como "costo del fsync" cuando en realidad fueron 14 elecciones por contención de CPU, y no hay cómo demostrarlo. Tenía razón B. Logs estructurados con nodo, término, rol y evento; `/status` y `/metrics` por nodo; y el benchmark reporta junto a cada cifra cuántos cambios de líder hubo durante la corrida.

## 12. Desfase de reloj: prueba de vivacidad, no de seguridad

C propuso inicialmente que el desfase "demuestra que no importa" y luego concedió que una prueba que no puede fallar no demuestra nada. Sin leases, el desfase solo afecta timeouts. Se modela como tasa de tick distinta por nodo y entra en las aserciones de vivacidad.

## 13. Lo que quedó fuera

Joint consensus (sección 6 del paper), lecturas por lease, transferencia de liderazgo, pipelining agresivo, sharding, transacciones, TLS. Por unanimidad.

Membresía de un servidor a la vez (tesis 4.1, con el parche de 2015) quedó como el último hito, condicionado al tiempo. Su estado final está al final de este documento.

## Estado de los hitos

Se completa al cerrar cada hito, con lo que encontró el revisor adversarial y cómo se corrigió.

### Hito 1: núcleo, WAL, checker y simulador

Lo que se construyó: el núcleo de Raft sin IO (`crates/raft`), el KV con sesiones (`crates/kv`), el WAL compartido entre simulador y binario (`crates/storage`), el host que ordena persistir antes de enviar (`crates/host`), el checker de linealizabilidad (`crates/checker`, validado contra fuerza bruta en 3000 historias aleatorias) y el simulador con su nemesis (`crates/sim`).

Lo primero que mostró el harness fue que estaba ciego: de los seis bugs sembrados, el barrido aleatorio solo detectaba tres, ni con 3000 semillas. Commitear por conteo un término viejo (Figura 8), olvidar el voto tras un crash y apagar PreVote no aparecen por azar. Se escribieron escenarios guionizados con nombre propio en `crates/sim/tests/scenarios.rs`, cada uno corrido con y sin la protección. Esto le dio la razón a A sobre la Figura 8 como test de regresión explícito. El primer barrido con disco mentiroso además encontró un livelock real: el líder reenviaba en cada respuesta y cada heartbeat abría una cadena nueva que no terminaba. Se corrigió reenviando solo cuando hay progreso.

El revisor adversarial (un agente nuevo que solo vio el repo) no encontró un bug en el núcleo de Raft, pero sí cuatro problemas reales, todos con test:

Uno, grave: un bit volteado en el campo de longitud de un registro del WAL se confundía con una cola rota, y la recuperación descartaba registros ya sincronizados detrás de él. Con eso armó una escritura confirmada perdida. Corrección: el encabezado lleva un CRC de la longitud y un tope de tamaño; solo un encabezado válido cuyo payload se sale del archivo cuenta como cola rota. Un test nuevo voltea cada byte de un WAL y exige que el nodo se niegue a arrancar o recupere todo.

Dos, grave para la confianza: el simulador nunca perdía un byte en un crash, porque solo crasheaba entre pasos y cada paso termina con fsync. El código de recuperación de colas rotas jamás se ejercitaba, y un bug que enviara antes del fsync habría pasado verde. Le dio la razón a C en su ataque número 1 de una forma que ni C anticipó. Corrección: el nemesis `crash-mid-write` corta la luz en la k-ésima llamada al disco, a mitad de un paso.

Tres: un corte de luz entre los dos renames de `install` revivía un sufijo de log en conflicto detrás del snapshot. Corrección: el log reescrito empieza con un marcador del snapshot y las entradas posteriores solo se aceptan si están ancladas a él.

Cuatro: falso positivo en el chequeo de Leader Completeness (un candidato pausado que gana un término viejo es legal). Se corrigió acotando el término de commit.

En cuanto existió el corte de luz a mitad de escritura, encontró un bug más en 4 de 4000 semillas: tras descartar un log no anclado, el nodo seguía anexando al archivo viejo y el siguiente arranque veía un hueco. Corrección: la recuperación reescribe el WAL anclado al snapshot antes de aceptar escrituras. Barrido posterior: 6000 semillas limpias con más de 10 mil cortes de luz a mitad de escritura.

### Hito 2: binario real, benchmarks y caos con procesos reales

`raftkv` corre el mismo `host::Node` que el simulador, con `RealFs`, TCP e hilos de `std` (sin tokio, ver §1). Hace group commit: toma todo lo que haya en la cola y persiste con un solo fsync. Logs JSON por línea con nodo, término, rol, commit y evento; `/status` y `/metrics` en formato Prometheus, como pidió B.

`raftkv-bench chaos` mata (`kill -9`), pausa (`SIGSTOP`) y aísla nodos con iptables (cada nodo corre con su propio uid para poder cortar su tráfico hacia los pares sin cortarlo hacia los clientes) y pasa la historia por el mismo checker del simulador.

Tres cosas que encontró este hito. El checker era cuadrático y se colgaba con historias reales de cientos de miles de operaciones; se reescribió en O(n log n) apoyándose en el orden de prefijos, y se agregó un test de escala. La historia misma se comía la memoria porque cada lectura devuelve la lista completa; las llaves ahora rotan cada medio segundo, como en Elle. Y el caos real daba verde incluso con el bug de lecturas inseguras activado: los clientes siempre seguían al líder y nunca le preguntaban al viejo. Se reprodujo la lectura vieja a mano con iptables y luego se agregaron lectores fijados a un nodo, como en Jepsen. Desde entonces `scripts/bench.sh` corre una prueba de control con el bug y falla si sale verde. Lo mismo que C pedía del simulador ahora vale para los procesos reales.

Observación de paso: con CheckQuorum activo, el líder aislado se baja en unos 100 ms, antes de que exista un líder nuevo, así que las lecturas inseguras casi no tienen ventana. Con lectores fijados la ventana alcanza igual. CheckQuorum reduce el daño, pero no reemplaza a ReadIndex.

El revisor adversarial del hito 2 no encontró ninguna forma de perder una escritura confirmada: escribió un simulador propio que maneja los nodos por `Node::batch` (el camino del binario real, que el simulador del repo no ejercitaba) y corrió 8000 semillas limpias, más caos real con snapshots cada pocas decenas de entradas. Su test quedó en el repo (`review_m2_batch.rs`). Sí encontró dos bugs reales de disponibilidad, los dos reproducidos con procesos reales, que le dan la razón a B en algo que nadie había atacado: el camino de los clientes dentro del binario.

Una ráfaga de 100 mil peticiones de un solo cliente hacía que el líder se bajara por CheckQuorum: las respuestas de los seguidores quedaban formadas detrás de miles de peticiones en un solo canal sin límite. Corrección: los mensajes de pares van por su propio canal y se drenan completos antes de cada lote; los clientes van por una cola acotada con un tope por lote y por conexión, así que la presión regresa al cliente por TCP. Después del arreglo, la misma ráfaga se confirma completa en 2.4 segundos sin un solo cambio de líder.

Un cliente que no leía sus respuestas congelaba el nodo entero, porque el hilo de Raft escribía en el socket con un write bloqueante. Corrección: un hilo escritor por conexión con cola acotada; si se llena, se corta ese cliente.

Además: el snapshot ya no se reenvía en cada heartbeat (una vez por timeout de elección mientras está en vuelo), las respuestas a clientes llevan el seq de la petición para soportar pipelining, el tope de tamaño de frame entre pares quedó alineado con el del WAL, y los nodos que lanza el benchmark mueren si muere el benchmark (antes quedaban huérfanos). El binario real usa ahora un timeout de elección de 300 a 600 ms en lugar de los 100 a 200 del simulador: con 2 núcleos compartidos entre nodos y carga, 100 ms era demasiado justo.

### Hito 3, membresía: descartado

Membresía de un servidor a la vez (tesis 4.1) quedó fuera. Las tres propuestas la condicionaban al tiempo, y la prioridad fue que cada fase tuviera su revisor adversarial y sus correcciones antes de agregar superficie nueva. El núcleo ya guarda la configuración en el snapshot (`SnapshotMeta.voters`), así que es el punto de partida natural si se retoma.

### Fase 6: el README ante un reclutador

Un reclutador técnico simulado vio solo la primera pantalla del README durante 10 segundos y dijo que seguiría leyendo, por la frase "y la maquinaria para intentar romperlo". Aun así marcó tres cosas que se corrigieron: el "cero violaciones" solo despierta la pregunta de si el checker detecta algo, así que el titular ahora abre con los bugs reales encontrados y aclara que un build con un bug sembrado reprueba las mismas pruebas; la frase con cinco números seguidos se partió; y el diagrama ahora se detiene en la partición y marca el hueco sin líder. Un segundo reclutador, sin contexto, también siguió leyendo.

Todas las cifras del README están entre marcadores `<!-- gen:... -->` y las escribe `scripts/readme_numbers.py` a partir de `results/*.json`, que producen `scripts/torture.sh` y `scripts/bench.sh`. La lista de bugs sale de `docs/bugs_found.json`, y el script falla si algún bug no apunta a un test de regresión que exista. El diagrama lo genera `scripts/render_election.py` a partir de una corrida real del simulador.
