# Fase 2, rol C: ataque

## 1. El WAL real nunca se prueba contra pérdida de fsync (afecta a B de lleno, a A por omisión)

Los dos simuladores pierden lo no sincronizado, pero lo hacen sobre un disco simulado. El WAL real de ambos es otro código. La única prueba de B sobre ese código es kill -9, y kill -9 no pierde el page cache del kernel. B solo menciona el fsync del directorio para snapshots, no para segmentos nuevos del WAL.

Calendario, 5 nodos reales: n1 es líder en el término 3; en t=4.0 s el WAL de n1, n2 y n3 rota a un segmento nuevo y escribe ahí el índice 1001 = append(k, 7), con fsync del archivo pero sin fsync del directorio. n4 y n5 van atrasados en el 1000. En t=4.1 s el cliente recibe ok. En t=4.2 s se corta la energía de n1, n2 y n3 (simulado con lazyfs o tirando el cache, nunca con kill -9). Al reiniciar el directorio no tiene el segmento: los tres logs terminan en 1000. Gana n4 en el término 4 y commitea append(k, 8) en el 1001.

```
c1  invoke append(k,7)   t=4.0   ok   t=4.1
c2  invoke append(k,8)   t=6.0   ok   t=6.3
c3  invoke read(k)       t=7.0   ok [..., 8]   escritura confirmada perdida
```

El simulador nunca ejecutó ese código y kill -9 da verde.

## 2. La tabla de sesiones fuera del snapshot y un modelo de registro que no puede verlo (afecta a ambos)

A y B deduplican por cliente y número de secuencia, pero ninguno dice que la tabla viaja en el snapshot. A solo pone ahí la configuración.

Calendario: n1 es líder. En t=1 s c1 manda write(k, x) con seq 7, se commitea en el índice 50 y la respuesta se pierde en una partición {c1} | resto. n5 está aislado de t=0 a t=3 s. n1 compacta hasta el 60. En t=3 s n5 vuelve y recibe InstallSnapshot. En t=3.5 s c2 escribe y, que se replica a n2, n3 y n5, y recibe ok. En t=4 s se mata a n1 y n5 gana con los votos de n2 y n4. En t=4.5 s c1 reintenta seq 7 contra n5, que no la reconoce y aplica x otra vez. En t=5 s c3 lee x.

Aquí está el falso verde: con el modelo de registro de ambos, el write de c1 sigue pendiente (indeterminado, ventana abierta), así que el checker puede linealizarlo después de y y aprueba la historia. Con list-append el resultado sería [..., x, y, x], que es imposible, y el checker lo reprobaría.

## 3. "Misma semilla, misma traza" sin que nadie lo verifique (afecta a B sobre todo, y también a A)

Los dos lo afirman y ninguno lo comprueba. En Go con gob, cualquier `range` sobre un mapa de pares o de sesiones cambia el orden de los mensajes y los bytes del snapshot entre una corrida y otra. Escenario: en CI la semilla 9137 produce dos líderes en el término 6. Localmente el desarrollador la corre, el mapa de pares itera en otro orden, n3 manda su voto antes y la falla no aparece. La semilla entra al corpus como "arreglada" y el corpus pasa para siempre con el bug vivo. Hace falta correr cada semilla dos veces y comparar el hash de la traza, y que una diferencia rompa el build.

## Lo que concedo

Dije que el desfase de reloj "demuestra que no importa". Una prueba que no puede fallar no demuestra nada. Sin leases, el desfase solo valida que los timeouts estén bien calibrados, así que lo bajo a prueba de vivacidad.

Me faltó la no-op del término antes de ReadIndex y el parche de 2015 para membresía que trae A; sin ellos mi propuesta de leer por ReadIndex tenía un hueco. También me faltó la regla de B para el WAL: si la cola está rota se trunca, si la corrupción está a mitad del archivo el nodo se niega a arrancar. Pre-vote y check-quorum no son de seguridad, pero sin ellos mi nemesis "aislar al líder" iba a producir tormentas de términos.

El argumento contra Go se achica: si el núcleo es puro, como proponen los tres, el no determinismo queda en el simulador y se puede atrapar con la verificación de hash. Compilar Rust en 2 núcleos es un costo real.

Postura final: Rust, con núcleo sin dependencias pesadas y sin tokio fuera del binario real.
