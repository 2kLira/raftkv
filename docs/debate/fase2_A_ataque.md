# Fase 2, rol A: ataque del purista

Ordené las tres fallas por gravedad.

## 1. ReadIndex sin la entrada no-op del término (afecta a B y a C)

C dice "las lecturas van por ReadIndex o por el log" y B deja ReadIndex para H5. Ninguno de los dos exige lo que piden la sección 8 y la tesis 6.4: un líder recién electo no conoce su commitIndex real hasta commitear una entrada de su propio término.

Escenario con 5 nodos. S1 es líder en el término 2 y replica `x=2` (antes valía 1) en el índice 5 hacia S2 y S3. Cuenta mayoría, avanza commitIndex a 5, aplica y responde ok al cliente. S1 se cae antes del siguiente heartbeat, así que S2 y S3 siguen con commitIndex 4. S2 gana el término 3 con votos de S3 y S4, porque su log está al día. Un cliente lee `x`. S2 toma readIndex = 4, confirma su liderazgo con heartbeats a la mayoría, espera applied ≥ 4 y devuelve `x=1`. Esa lectura empezó después del ok de la escritura, así que es una lectura vieja. El arreglo: ninguna lectura antes de commitear la no-op del término.

## 2. C solo mira a los clientes, no a los invariantes internos (afecta a C)

C no verifica las propiedades de la Figura 3 en cada paso. Confía en que alguna operación de cliente deje ver la violación. Con el modelo de registro esa apuesta pierde en el bug que C dice sembrar (sección 5.4.2, Figura 8).

Escenario con el bug sembrado, donde se commitea contando réplicas de un término anterior. S1 es líder en el término 2 y escribe `k=A` en el índice 2. Solo llega a S2 antes de que S1 se caiga. S5 gana el término 3 con S3 y S4, agrega el índice 2 con término 3 solo en su log y se cae. S1 vuelve, gana el término 4 y replica el índice 2 (término 2) a S3. El código con bug ve tres réplicas, commitea y el cliente recibe ok para `k=A`. S1 se cae otra vez. S5 gana el término 5 con S2, S3 y S4, porque su último término es 3 y le gana a 2, y sobrescribe el índice 2 en todos.

Se perdió una escritura confirmada. Si lo siguiente que pasa con `k` es otra escritura `k=B` antes de cualquier lectura, el historial es linealizable y WGL da verde. Un chequeo de State Machine Safety sobre las entradas aplicadas por cada nodo (mismo índice, misma entrada) lo atrapa en el paso exacto, se lea o no se lea.

## 3. Núcleo en Go sin disciplina de determinismo verificable (afecta a B)

B quita goroutines y reloj del núcleo, pero no dice nada de la iteración de mapas ni de comprobar que la reproducción sea real. Un `for id := range peers` para mandar heartbeats o recalcular `matchIndex` cambia el orden de los mensajes en cada corrida.

Escenario. En CI la semilla 4127 parte la red justo cuando sale el segundo AppendEntries de S1 y produce una violación de Log Matching. El desarrollador corre `repro --seed 4127` en su máquina. El mapa itera en otro orden, el mensaje que se pierde ahora es otro y la corrida pasa. La semilla queda marcada como flaky y el bug se publica. Esto lo resuelve la idea de C: correr cada semilla dos veces y comparar el hash de la traza.

## Lo que concedo

C ordenó mejor los hitos que yo. Lo correcto es poner el checker primero, probarlo contra un KV de un nodo y hacer que repruebe una versión rota a propósito. Yo empecé por la elección de líder. También adopto sus flujos de RNG separados para nemesis, carga y timeouts, y su chequeo de hash doble.

Mi simulador de disco era pobre. Decía "se pierde lo no sincronizado", pero no modelaba escrituras rotas a medias. B tiene razón con el CRC por registro, truncar solo la cola, negarse a arrancar si la corrupción está a mitad del archivo, y escribir el snapshot con archivo temporal, rename y fsync del directorio. Sin eso, el "almacenamiento estable" de la Figura 2 no existe.

PreVote sigue fuera porque no cambia la seguridad. Admito que sin él un nodo que vuelve de una partición tumba al líder, y eso le va a costar ruido a los benchmarks bajo nemesis.

**Lenguaje: Rust.** El determinismo del núcleo se garantiza por construcción, no por disciplina, y es el requisito que más pesa.

## Réplica sobre PreVote

Concedo. No encuentro ningún escenario donde PreVote o CheckQuorum rompan la seguridad, porque ninguno de los dos toca la regla de votación de 5.4.1 ni la de commit de 5.4.2. Usé la seguridad como excusa para dejar fuera un bug de vivacidad. El caso del puente con n1, n2 y n3 es real. Cloudflare tenía PreVote sin CheckQuorum, así que hacen falta los dos.

Pongo cinco condiciones para que sea fiel a la tesis 9.6 y 4.2.3. El pre-voto viaja con `currentTerm+1`, `lastLogIndex` y `lastLogTerm`, pero no modifica `currentTerm` ni `votedFor`, no se persiste y no cuenta como voto. Un nodo concede el pre-voto solo si el log del candidato está al día según 5.4.1 y si no ha oído a un líder válido dentro del election timeout mínimo. El candidato sube de término solo cuando junta mayoría de pre-votos. El líder renuncia si en un election timeout no recibe respuesta de una mayoría, contándose a sí mismo. Y el puente n1–n3 entra como test con nombre propio, con una aserción de vivacidad: después de estabilizar, tiene que haber un commit nuevo en menos de N ticks. Un historial donde todo expiró no puede dar verde.
