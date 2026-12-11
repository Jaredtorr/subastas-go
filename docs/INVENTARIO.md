# Inventario de concurrencia

Ámbito: todo el código de producción de `cmd/` e `internal/` (sin archivos
`_test.go`). Las líneas corresponden al estado actual del repositorio. Cuando el
código no documenta la intención, se marca `REVISAR` en lugar de suponerla.

## a) Goroutines

| Goroutine (archivo:función) | Quién la crea | Condición de terminación | Cómo se espera su fin |
|---|---|---|---|
| `cmd/auction/main.go:77` (goroutine anónima que ejecuta `httpServer.Serve`) | `main` | `Serve` retorna al cerrar el listener o el servidor (`Close`/`Shutdown`) | No hay `WaitGroup`; `main` llama `Close` y `Shutdown` (main.go:97-102), pero no hace join explícito |
| `internal/web/server.go` manejadores HTTP (incluido `/events`) | `net/http` del servidor creado en `cmd/auction/main.go:72` | El handler retorna; en `/events`, `r.Context().Done()` o cierre del canal `events` (server.go:280-302) | `net/http`; `main` llama `Shutdown` con un contexto de 5 s (main.go:94-102) |
| `internal/app/manager.go:123` `(*AuctionManager).run` | `(*AuctionManager).Start` | `Run` entrega el resultado, los postores terminan (`wg.Wait`), el auditor termina, se guarda el estado y se encola la liquidación | `m.runWG.Wait()` en `(*AuctionManager).Close` (manager.go:200) |
| `internal/app/manager.go:134` `Bidder` (una por postor) | `(*AuctionManager).run` | `ctx.Done()` o `a.Bid` devuelve `domain.ErrClosed` (bidder.go:15-22) | `wg.Wait()` local en `run` (manager.go:151) |
| `internal/app/audit.go:13` `Audit` (goroutine anónima) | `Audit`, llamada desde `(*AuctionManager).run` (manager.go:147) | `ctx.Done()` (recibe `stopAudit()` en manager.go:152) o la primera violación detectada | `<-audit` en `run` (manager.go:154) |
| `internal/app/run.go:12` `Run` (goroutine anónima) | `Run`, llamada desde `(*AuctionManager).run` (manager.go:149) | `tctx.Done()`: vence `d` o se cancela el contexto padre | `<-Run(...)` en `run` (manager.go:149); la goroutine cierra `out` con `defer` (run.go:13) |
| `internal/strategy/actor.go:36` `(*ActorAuction).loop` | `NewActor` | Recibe `opClose` (actor.go:55-58) y retorna; cierra `done` con `defer` (actor.go:41) | No hay join; `Close` espera la respuesta de `opClose` (actor.go:81-87), pero no espera a la goroutine |
| `internal/pubsub/pubsub.go:48` `(*Broker).loop` | `NewBroker` | Se cierra `quit`, drena `pub` y retorna (pubsub.go:99-107) | `Close` espera `<-b.done` (pubsub.go:152) |
| `internal/workpool/pool.go:38` `(*Pool).worker` (una por trabajador) | `workpool.New` | Termina el `range p.jobs` cuando `Close` cierra `jobs` y se drenan las tareas (pool.go:45) | `p.wg.Wait()` en `(*Pool).Close` (pool.go:83) |
| `internal/fanout/fanout.go:34` goroutine de trabajo por elemento (`group.Go`) | `fanout.Start` | Tras ejecutar `fn` y enviar a `out`, o si `sem.Acquire` falla por cancelación | `group.Wait()` en la goroutine de cierre (fanout.go:55) |
| `internal/fanout/fanout.go:54` goroutine de cierre/fan-in | `fanout.Start` | Tras `group.Wait()`: cierra el semáforo y ejecuta `close(out)` | No hay `WaitGroup`; el consumidor observa el cierre de `out` |
| `internal/pipeline/pipeline.go:15` `stageInput` | `pipeline.Run` | `ctx.Done()` o cierre del canal de entrada (`sub.C`) | No hay `WaitGroup`; cierra `input` (pipeline.go:23) y propaga el cierre a la siguiente etapa |
| `internal/pipeline/pipeline.go:16` `stageProcess` | `pipeline.Run` | `ctx.Done()` o cierre de `input` | Cierra `processed` (pipeline.go:44); propagación por canales |
| `internal/pipeline/pipeline.go:17` `stageOutput` | `pipeline.Run` | `ctx.Done()` o cierre de `processed` | Cierra `out` (pipeline.go:95); el manejador SSE termina al ver `events` cerrado o `r.Context().Done()` |

## b) Canales

| Canal (archivo:línea) | Tipo | Capacidad | Quién envía | Quién recibe | Quién lo cierra |
|---|---|---|---|---|---|
| `internal/app/run.go:11` | `chan domain.Result` | 1 | goroutine de `Run` (run.go:17) | `(*AuctionManager).run` (manager.go:149) | la goroutine de `Run` con `defer close(out)` (run.go:13) |
| `internal/app/audit.go:12` | `chan error` | 1 | goroutine de `Audit` (audit.go:34,38) | `(*AuctionManager).run` (manager.go:154) | la goroutine de `Audit` con `defer close(out)` (audit.go:14) |
| `internal/strategy/actor.go:33` `reqs` | `chan request` | 0 | `Bid`, `Close` y `Highest` a través de `call` (actor.go:66) | `(*ActorAuction).loop` (actor.go:44) | nadie: hay varios emisores y cerrarlo provocaría `panic`; el fin se señala con `done` |
| `internal/strategy/actor.go:34` `done` | `chan struct{}` | 0 | nadie (solo se cierra) | `call`, en su `select` (actor.go:68) | `(*ActorAuction).loop` con `defer close(a.done)` (actor.go:41) |
| `internal/strategy/actor.go:64` `reply` (uno por petición) | `chan response` | 1 | `(*ActorAuction).loop` (actor.go:48,52,54,57) | el llamador en `call` (actor.go:67) | nadie: es un canal por petición, queda para el GC; no se cierra para no competir con el emisor |
| `internal/pubsub/pubsub.go:41` `pub` | `chan Event` | 256 | `Publish` (pubsub.go:142), usado por `Notifying.Bid`/`Close` | `(*Broker).loop` (pubsub.go:96,102) | nadie: varios emisores; el cierre se coordina con `quit`/`done` |
| `internal/pubsub/pubsub.go:42` `sub` | `chan *Subscription` | 0 | `Subscribe` (pubsub.go:121) | `(*Broker).loop` (pubsub.go:87) | nadie: varios emisores potenciales; el cierre se coordina con `done` |
| `internal/pubsub/pubsub.go:43` `unsub` | `chan *Subscription` | 0 | `Unsubscribe` (pubsub.go:135) | `(*Broker).loop` (pubsub.go:90) | nadie: varios emisores potenciales; el cierre se coordina con `done` |
| `internal/pubsub/pubsub.go:44` `quit` | `chan struct{}` | 0 | nadie (solo se cierra) | `(*Broker).loop` (pubsub.go:99) | `Close` bajo `sync.Once` (pubsub.go:148-153) |
| `internal/pubsub/pubsub.go:45` `done` | `chan struct{}` | 0 | nadie (solo se cierra) | `Subscribe` (pubsub.go:122), `Unsubscribe` (pubsub.go:136), `Publish` (pubsub.go:144) y `Close` (pubsub.go:152) | `(*Broker).loop` con `defer close(b.done)` (pubsub.go:59) |
| `internal/pubsub/pubsub.go:117` cola de suscriptor (`s.c` / `sub.C`) | `chan Event` | `buf` (mínimo 1; SSE usa 1024 en server.go:225) | `(*Broker).loop` en `deliver` (pubsub.go:65,76) | el suscriptor (`pipeline.stageInput` a través de `sub.C`) | normalmente `(*Broker).loop` al desuscribir (pubsub.go:93) o al cerrar (pubsub.go:57); excepción: `Subscribe` la cierra si el Broker ya terminó (pubsub.go:123), porque `loop` nunca la conoció |
| `internal/workpool/pool.go:34` `jobs` | `chan task` | `size` | `Submit` (pool.go:66) | `(*Pool).worker` (pool.go:45) | `(*Pool).Close` bajo mutex (pool.go:74-81) |
| `internal/fanout/fanout.go:26` `out` | `chan Result[R]` | `len(items)` | una vez por goroutine de trabajo (fanout.go:43) | `fanout.Run` o el llamador | goroutine de cierre tras `group.Wait()` (fanout.go:57) |
| `internal/semaphore/semaphore.go:20` `permits` | `chan struct{}` | `limit` | `Acquire` (semaphore.go:27) y `TryAcquire` (semaphore.go:37) | `Release` (semaphore.go:47) | nadie: cerrarlo rompería adquisiciones y liberaciones; `Close` solo ajusta métricas (semaphore.go:54-58) |
| `internal/pipeline/pipeline.go:11` `input` | `chan pubsub.Event` | 0 | `stageInput` (pipeline.go:35) | `stageProcess` (pipeline.go:52) | `stageInput` con `defer close(out)` (pipeline.go:23) |
| `internal/pipeline/pipeline.go:12` `processed` | `chan pubsub.Event` | 0 | `stageProcess` (pipeline.go:61) | `stageOutput` (pipeline.go:101) | `stageProcess` con `defer close(out)` (pipeline.go:44) |
| `internal/pipeline/pipeline.go:13` `out` | `chan pubsub.Event` | 0 | `stageOutput` (pipeline.go:106) | manejador SSE `/events` (server.go:300) | `stageOutput` con `defer close(out)` (pipeline.go:95) |

## c) Candados y atómicos

| Elemento (archivo:línea) | Tipo | Qué protege / para qué |
|---|---|---|
| `internal/app/manager.go:23` | `sync.RWMutex` | Protege el mapa `auctions` y los campos mutables `result` y `closed` de cada `managedAuction`; `Get` copia la entrada bajo `RLock` y llama `Highest()` después de soltar el candado |
| `internal/app/manager.go:32` | `sync.WaitGroup` | No es candado; sincroniza `Close` con todas las goroutines `run` |
| `internal/app/manager.go:33` | `sync.Once` | Garantiza que el cuerpo de `AuctionManager.Close` se ejecute una sola vez |
| `internal/pubsub/pubsub.go:36` | `sync.Once` | Garantiza que `quit` se cierre una sola vez |
| `internal/pubsub/pubsub.go:160` | `sync.Once` | Garantiza que `Notifying.Close` publique un solo `EventClosed` |
| `internal/strategy/mutex.go:10` | `sync.Mutex` | Protege `closed`, `bidder` y `amount` de `MutexAuction` |
| `internal/workpool/pool.go:23` | `sync.Mutex` | Protege `closed` y serializa el envío de `Submit` con el `close(jobs)` de `Close` |
| `internal/workpool/pool.go:25` | `sync.WaitGroup` | No es candado; espera a que los `worker` terminen tras cerrar `jobs` |
| `internal/semaphore/semaphore.go:13` | `sync.Once` | Garantiza que `Semaphore.Close` ajuste las métricas una sola vez |
| `internal/strategy/cas.go:16` | `atomic.Pointer[state]` | Protege el estado completo de `CASAuction` (`bidder`, `amount`, `closed`) como una instantánea inmutable; `Bid`/`Close` usan CAS y `Highest` usa `Load` |
| `internal/metrics/metrics.go:9` | `atomic.Int64` | `activeBidders`: postores activos |
| `internal/metrics/metrics.go:11` | `atomic.Int64` | `poolWorkers`: trabajadores configurados del pool |
| `internal/metrics/metrics.go:12` | `atomic.Int64` | `poolActive`: trabajos actualmente en ejecución |
| `internal/metrics/metrics.go:13` | `atomic.Int64` | `poolPending`: trabajos encolados sin empezar |
| `internal/metrics/metrics.go:14` | `atomic.Int64` | `poolCompleted`: trabajos completados |
| `internal/metrics/metrics.go:16` | `atomic.Int64` | `fanoutStarted`: elementos de fan-out iniciados |
| `internal/metrics/metrics.go:17` | `atomic.Int64` | `fanoutCompleted`: elementos de fan-out completados |
| `internal/metrics/metrics.go:19` | `atomic.Int64` | `semaphoreCapacity`: capacidad total actual de los semáforos |
| `internal/metrics/metrics.go:20` | `atomic.Int64` | `semaphoreMaxCapacity`: capacidad máxima observada (actualizada con CAS en metrics.go:175) |
| `internal/metrics/metrics.go:21` | `atomic.Int64` | `semaphoreOccupied`: permisos adquiridos |
| `internal/metrics/metrics.go:23` | `atomic.Int64` | `errgroupCompleted`: tareas de errgroup completadas |
| `internal/metrics/metrics.go:24` | `atomic.Int64` | `errgroupErrors`: errores de validación contabilizados |
| `internal/metrics/metrics.go:26` | `atomic.Int64` | `pipelineReceived`: eventos recibidos por la entrada del pipeline |
| `internal/metrics/metrics.go:27` | `atomic.Int64` | `pipelineProcessed`: eventos aceptados y procesados |
| `internal/metrics/metrics.go:28` | `atomic.Int64` | `pipelineSent`: eventos enviados hacia SSE |
| `internal/metrics/metrics.go:30` | `atomic.Int64` | `pubsubPublished`: eventos publicados |
| `internal/metrics/metrics.go:31` | `atomic.Int64` | `pubsubDelivered`: eventos entregados |
| `internal/metrics/metrics.go:34` | `*Metrics` global | `Default` es una instancia compartida; sus campos son atómicos, por lo que no requiere candado |

No hay candados explícitos en `fanout`, `pipeline`, `settlement`, `web` ni
`metrics`: `fanout` coordina con `errgroup` y canales, `pipeline` con canales y
contexto, `settlement` es funcional sobre datos de entrada, `web` usa estado
local por petición y `metrics` usa atómicos.

## d) Hallazgos de riesgo

### Posible envío a canal cerrado

**Ninguno encontrado.** Se revisaron todos los cierres:

- `run.go:13` y `audit.go:14` cierran su propio canal después del último envío.
- `pipeline.go:23,44,95` cierran la salida de cada etapa; el productor de cada
  canal es el único que lo cierra.
- `fanout.go:57` cierra `out` solo después de `group.Wait()`, cuando ya no quedan
  emisores.
- `pool.go:78` cierra `jobs` bajo el mismo mutex que usa `Submit` para enviar
  (`pool.go:57-71`).
- `pubsub.go:57,93,123`: los cierres de `s.c` ocurren en `loop` (único emisor) o
  en la rama `<-b.done` de `Subscribe`, donde `loop` ya terminó y nunca conoció
  esa suscripción.
- `pubsub.go:150` cierra `quit` bajo `sync.Once`; `pubsub.go:59` cierra `done`
  una sola vez desde `loop`.
- `actor.go:41` cierra `done` una sola vez desde `loop`.

Nota: después de `Broker.Close`, `Publish` (pubsub.go:140-146) puede elegir
`b.pub <- ev` o `<-b.done`. Si elige el envío, el evento queda en el buffer sin
consumidor y se pierde, pero no hay `panic` porque `pub` nunca se cierra.

### Doble cierre

**Ninguno encontrado.** Los cierres idempotentes están protegidos así:

- `quit` con `sync.Once` (pubsub.go:148-153).
- `Notifying` con `sync.Once` (pubsub.go:199-210).
- `jobs` con el flag `closed` bajo mutex (pool.go:74-81).
- `s.c` se cierra solo si la suscripción sigue en el mapa (pubsub.go:90-94) o
  desde el `defer` de `loop` (pubsub.go:55-60); `Subscribe` cierra `c` solo
  cuando tomó la rama `<-b.done` y no la registró (pubsub.go:120-124).
- `done` del actor, `out` de `run`/`audit`, y las salidas del pipeline y del
  fan-out se cierran una sola vez con `defer` o en la goroutine de cierre.
- `Semaphore.Close` usa `sync.Once` y no cierra `permits`, así que no puede
  provocar doble cierre de ese canal.

### Goroutine sin condición de terminación

- `internal/strategy/actor.go:36-60`: `loop` solo termina al recibir `opClose`;
  no observa contexto ni una señal de cierre distinta. Si nadie llama a
  `Close`, la goroutine queda bloqueada en `<-a.reqs` (actor.go:44).
- `internal/pubsub/pubsub.go:48-110`: `loop` solo termina cuando se cierra
  `quit`; no tiene contexto. Si no se llama a `Broker.Close`, queda vivo.
- `internal/workpool/pool.go:38-54`: cada `worker` solo termina cuando se cierra
  `jobs`; no tiene contexto propio. Si no se llama a `Pool.Close`, quedan vivos.
- `internal/fanout/fanout.go:34-51,54-58`: las goroutines de trabajo dependen de
  que `fn` retorne; no hay timeout propio. Si `fn` ignora `groupCtx` y se bloquea
  para siempre, `group.Wait()` nunca retorna y la goroutine de cierre tampoco
  termina.
- `internal/app/manager.go:123-171`: `run` puede no terminar si
  `enqueueSettlement` se queda bloqueado en `Submit` (ver el hallazgo de envío
  bloqueante).

Las demás tienen condición explícita: `Bidder` (`ctx.Done` o `ErrClosed`),
`Audit` (`ctx.Done` o violación), `Run` (`tctx.Done`), las etapas del pipeline
(`ctx.Done` o cierre de entrada), los `worker` del fan-out (fin de `fn`) y los
handlers HTTP (fin del handler o apagado del servidor).

### Envío o recepción bloqueante fuera de un `select` con `ctx.Done()`

- `internal/app/manager.go:174`: `m.pool.Submit(context.Background(), ...)` usa
  `context.Background()`. Dentro de `Submit`, el `select` de
  `internal/workpool/pool.go:65-71` solo puede desbloquearse por espacio en
  `jobs`; no hay contexto cancelable. Si la cola está llena, `Submit` se bloquea.
  Como `run` llama a `enqueueSettlement` antes de terminar y `Close` espera
  `runWG` antes de cerrar el pool (manager.go:200-201), una cola llena con
  trabajos que no terminan puede impedir el apagado.
- `internal/app/manager.go:149` (`<-Run(...)`) y `manager.go:154` (`<-audit`)
  son recepciones bloqueantes sin `select`, pero se consideran seguras: `Run`
  siempre envía al vencer `tctx` o cancelarse el contexto (run.go:16-17) y
  `Audit` siempre envía al cancelarse `ctx` (audit.go:33-35).
- `internal/strategy/actor.go:44` (`<-a.reqs`) y `actor.go:67` (`<-r.reply`)
  son bloqueantes y no observan contexto. Es el diseño del actor: `loop` solo
  sale por `opClose` después de responder, así que `call` recibe siempre una
  respuesta para cada petición aceptada.
- `internal/fanout/fanout.go:43` envía a `out` fuera de un `select` con
  `ctx.Done()`, pero `out` tiene capacidad `len(items)` y cada goroutine envía
  una sola vez; no puede bloquearse.
- `internal/web/server.go:242` (`fmt.Fprintf` al cliente SSE), `server.go:289` y
  `server.go:323` (`flusher.Flush`) son escrituras de red fuera de un `select`
  con `ctx.Done()`. Pueden bloquearse con un cliente lento; el servidor creado
  en `cmd/auction/main.go:72-75` no configura `WriteTimeout`.
- Las etapas del pipeline envían dentro de un `select` con `ctx.Done()`
  (pipeline.go:34-38,60-64,105-110). `workpool.worker` recibe con `range`
  bloqueante, pero termina al cerrarse `jobs`. `main.go:92` espera
  `<-ctx.Done()` de forma intencional y `Shutdown` está acotado por un contexto
  de 5 s (main.go:94-102).

### Candados sin `defer`

- `internal/app/manager.go:103-120` (`Start`): `Lock`/`Unlock` manuales, con dos
  salidas (una temprana en la línea 106 y la normal en la 120).
- `internal/app/manager.go:162-165` (`run`): `Lock`/`Unlock` manuales alrededor
  de `result` y `closed`.
- `internal/app/manager.go:206-222` (`Get`): `RLock`/`RUnlock` manuales, con
  salida temprana en la línea 209 y normal en la 222.
- `internal/workpool/pool.go:75-81` (`Close`): `Lock`/`Unlock` manuales.

En los caminos normales revisados no hay retornos que dejen el candado tomado;
el riesgo es de mantenimiento si se agrega un `return` o se produce un `panic`
entre `Lock` y `Unlock`. `MutexAuction` (mutex.go:20-44) y `Pool.Submit`
(pool.go:56-58) sí usan `defer`.

### Política de cola llena del SSE

**Descarta y resume; no desconecta por cola llena.** El detalle es:

- El Broker entrega de forma no bloqueante en `pubsub.go:62-83`. Si la cola del
  suscriptor está llena, un `EventNewBid` se descarta. Para `EventClosed`, el
  `loop` intenta hacer espacio recibiendo un evento de `s.c` (pubsub.go:69-73) y
  reintenta el envío (pubsub.go:75-79); como `loop` es el único emisor, el
  cierre queda encolado. No se cierra la suscripción ni se desconecta al
  cliente por este motivo.
- El manejador SSE usa una cola de 1024 (`broker.Subscribe(1024)` en
  `server.go:225`) y acumula pujas por producto en `pending` (server.go:232).
  Cada 100 ms (`sseFlushEvery`, server.go:97) ordena las pujas por monto, se
  queda con las 5 más altas (`sseMaxBidsPerFlush`, server.go:98,259-261) y
  omite las que no superan el máximo ya enviado (`sentMax`, server.go:263-270).
  Es decir, resume y descarta pujas intermedias o duplicadas.
- Al recibir `EventClosed` (server.go:314-326), vacía lo pendiente del producto,
  actualiza `sentMax` y envía el cierre con `write`; el cierre no se descarta en
  el manejador.
- El pipeline usa canales sin buffer entre etapas y respeta `ctx.Done()` en cada
  envío (pipeline.go:34-38,60-64,105-110), así que un consumidor lento aplica
  contrapresión al pipeline, no al camino de aceptación de pujas del Broker.
- La conexión solo termina si el cliente cierra (`r.Context().Done()`,
  server.go:280), si `events` se cierra (server.go:301-303) o si una escritura
  falla (server.go:242-246,268-270,285-287,315-322). No es una reacción a la
  cola llena.

## e) Goroutines o canales sin comentario de dueño/terminación

En el código de producción no hay ningún comentario que documente dueño,
cierre o terminación de goroutines/canales. El único comentario es
`//go:embed index.html styles.css app.js` en `internal/web/server.go:20`. Por
tanto, quedan sin ese comentario:

- Goroutines: `cmd/auction/main.go:77`; `internal/app/manager.go:123,134`;
  `internal/app/audit.go:13`; `internal/app/run.go:12`;
  `internal/strategy/actor.go:36`; `internal/pubsub/pubsub.go:48`;
  `internal/workpool/pool.go:38`; `internal/fanout/fanout.go:34,54`;
  `internal/pipeline/pipeline.go:15,16,17`. Los handlers HTTP no las crea el
  proyecto (las crea `net/http`), pero tampoco tienen comentario propio.
- Canales: `internal/app/run.go:11`; `internal/app/audit.go:12`;
  `internal/strategy/actor.go:33,34,64`; `internal/pubsub/pubsub.go:41,42,43,44,45,117`;
  `internal/workpool/pool.go:34`; `internal/fanout/fanout.go:26`;
  `internal/semaphore/semaphore.go:20`; `internal/pipeline/pipeline.go:11,12,13`.

## Puntos `REVISAR`

- `internal/app/manager.go:160`: `entry.cancel()` se llama después de que los
  postores y el auditor ya terminaron. No hay comentario que explique si es una
  cancelación defensiva o si se esperaba algún trabajo pendiente.
- `internal/app/manager.go:174`: no está documentado por qué la liquidación se
  envía con `context.Background()` en lugar del contexto de la subasta. La
  consecuencia está descrita en los hallazgos de bloqueo.
- `cmd/auction/main.go:97-102`: se llama `httpServer.Close()` y luego
  `httpServer.Shutdown(...)`; no hay comentario que indique si el orden es
  intencional.
- `internal/semaphore/semaphore.go:54-58`: `Close` solo ajusta métricas; no
  cierra `permits` ni impide futuras llamadas a `Acquire`/`Release`. No hay
  comentario que confirme si ese comportamiento es intencional.
