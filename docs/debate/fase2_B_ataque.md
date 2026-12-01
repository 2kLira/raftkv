# Fase 2, rol B: el SRE de guardia ataca

Las dos propuestas prueban safety muy bien dentro del simulador. Las dos se quedan cortas en lo que pasa con un proceso real, sobre un disco real, cuando alguien tiene que operarlo. Estas son las tres fallas, de la más grave a la menos grave.

## 1. Sin PreVote ni CheckQuorum, una partición parcial deja el clúster sin servicio indefinidamente (A explícitamente, C por omisión)

A pone PreVote en "fuera, sin culpa". C lo omite, aunque su nemesis incluye el puente, y ninguno de los dos menciona CheckQuorum.

Escenario con 3 nodos. A las 03:00:00 se cae el enlace entre n1 (líder, término 5) y n3, mientras n2 sigue viendo a ambos. A las 03:00:00.3 n3 se va a término 6, n2 le vota y n1 renuncia al ver ese término por medio de n2. Como n3 no llega a n1, a los 300 ms n1 se va a término 7 y n3 renuncia. Esto se repite hasta que alguien arregle el enlace, y puede durar horas. Es el patrón del incidente de Cloudflare con etcd en 2020. Los writes expiran antes de commitear.

Lo peor es que el checker de C aprueba esta historia, porque los timeouts son indeterminados y una historia en la que nada responde es trivialmente linealizable. Nada en el harness mide liveness, y sin métricas tampoco hay un contador de elecciones que alguien vea subir.

## 2. El WAL y el snapshot reales no están especificados, así que recuperar un nodo exige intervención manual o directamente se pierden datos (A y C)

El disco que pierde lo no sincronizado es simulado. Del formato real del archivo ninguno dice nada: ni CRC por registro, ni qué se hace con un registro incompleto al final, ni rename atómico con fsync del directorio, ni en qué orden se persiste el snapshot y se trunca el log.

A las 03:12 un kill -9 corta a n2 a la mitad de una escritura. Al reiniciar, el decoder lee una longitud basura e intenta reservar gigabytes, o entra en panic por EOF. El supervisor lo reinicia cada segundo y se queda en crash loop. El operador ve `panicked at src/wal.rs:88`, sin nodo, archivo ni offset. Mientras tanto el clúster no tolera ninguna falla más. Son 40 minutos con hexdump.

La variante con pérdida de datos: el nodo escribe `snap-000900` sin fsync y borra el WAL hasta el índice 900. Hay un corte de energía, el snapshot queda vacío y el log ya no existe. Si los pares también compactaron, esos datos no están en ningún lado.

## 3. El binario real no tiene observabilidad (A y C)

Ninguna de las dos propuestas pone logs, métricas ni un estado consultable en el nodo real. Toda la depuración pasa por `repro --seed N`, y una semilla no reproduce lo que hacen tokio, el kernel y un fsync lento en 2 núcleos.

El benchmark de 5 nodos da un p999 de 2.1 s, el autor lo atribuye al fsync y lo publica así. En realidad los 5 procesos y la carga compitieron por 2 núcleos, los heartbeats se atrasaron y hubo 14 elecciones en un minuto. Sin contador de cambios de líder, sin histograma de fsync y sin un log con el término y la razón de cada elección, nadie puede demostrarlo. El reclutador pregunta "¿por qué ese p999?" y no hay respuesta, y ese era el momento que el proyecto tenía que ganar.

## Lo que concedo

En el lenguaje me equivoqué. Daba el determinismo por resuelto con un núcleo sin goroutines y me olvidé de la iteración aleatoria de mapas en Go, que se cuela al recorrer los peers y rompe la reproducibilidad sin avisar. En Rust, un `raft-core` sin dependencia de tokio y con `BTreeMap` lo garantiza el compilador y no la disciplina. Lo del tiempo de compilación se paga una sola vez, y `tracing` en JSON cubre lo que yo pedía de `slog`.

Adopto de C correr cada semilla dos veces y comparar el hash de la traza, los bugs sembrados y los timeouts como indeterminados. De A, el test de la Figura 8 y ReadIndex con la no-op commiteada. Lo mío de "lecturas por el log" era la salida perezosa.

Postura final: Rust, con la condición de que logs estructurados, `/metrics`, `/status`, PreVote y CheckQuorum entren antes de los benchmarks.
