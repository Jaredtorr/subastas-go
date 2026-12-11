# subastas-go

Subasta concurrente en Go con tres estrategias de sincronización intercambiables
(**Mutex**, **CAS** con `atomic` y **actor por canal**), cierre por plazo con
`context`, auditor de invariantes, Pub/Sub con cola acotada por suscriptor,
pipeline de eventos, worker pool, fan-out/fan-in con `errgroup`, semáforo y una
interfaz web con eventos **SSE**.

Proyecto integrador de Programación Concurrente: **Aplicación concurrente Go**.

Autor: Jared Torres Morga (233310).

---

## Índice

1. [¿Qué es este proyecto?](#qué-es-este-proyecto)
2. [Requisitos](#requisitos)
3. [Ejecutar en menos de 5 minutos](#ejecutar-en-menos-de-5-minutos)
4. [Flags de línea de comandos](#flags-de-línea-de-comandos)
5. [Cómo funciona (flujo completo)](#cómo-funciona-flujo-completo)
6. [Estrategias de sincronización](#estrategias-de-sincronización)
7. [Interfaz web y API](#interfaz-web-y-api)
8. [Patrones concurrentes](#patrones-concurrentes)
9. [Arquitectura](#arquitectura)
10. [Estructura del repositorio](#estructura-del-repositorio)
11. [Descripción archivo por archivo](#descripción-archivo-por-archivo)
12. [Manejo de la concurrencia](#manejo-de-la-concurrencia)
13. [Apagado ordenado](#apagado-ordenado)
14. [Pruebas](#pruebas)
15. [Benchmarks](#benchmarks)
16. [Limitaciones](#limitaciones)
17. [Documentación adicional](#documentación-adicional)

---

## ¿Qué es este proyecto?

`subastas-go` simula un sistema de subastas donde **varios postores (goroutines)
compiten por el mismo producto al mismo tiempo**. Cada puja debe validarse de
forma segura: nadie puede "pisar" una puja mayor, el monto nunca puede bajar y
la subasta debe cerrarse en un plazo fijo aunque haya decenas de goroutines
escribiendo.

El proyecto resuelve el mismo problema de tres formas distintas para poder
compararlas:

| Estrategia | Mecanismo | Idea central |
|---|---|---|
| **Mutex** (`A`) | `sync.Mutex` | Exclusión mutua: un postor a la vez dentro de la sección crítica |
| **CAS** (`B`) | `sync/atomic` + `atomic.Pointer` | Estado inmutable reemplazado con *compare-and-swap* sin candados |
| **Actor** (`C`) | Canales | Un único dueño del estado; los postores piden cambios por mensajes |

Alrededor de esas estrategias se construyó una aplicación completa:

- Un **`AuctionManager`** que administra varias subastas (una por producto).
- Un **Broker Pub/Sub** que emite eventos de puja y cierre.
- Un **pipeline** que filtra y valida esos eventos antes de enviarlos al navegador.
- Un **worker pool** que ejecuta la liquidación de subastas cerradas.
- **Fan-out/fan-in + semáforo + errgroup** para validar el cierre en paralelo.
- Un **auditor** que comprueba invariantes mientras la subasta corre.
- Una **interfaz web** con catálogo, panel de actividad, resultado y monitor de
  concurrencia en vivo.

Todo el código de producción está en `cmd/` e `internal/`; los detalles finos de
goroutines, canales, candados y riesgos están en
[`docs/INVENTARIO.md`](docs/INVENTARIO.md), y los patrones en
[`docs/PATRONES_CONCURRENTES.md`](docs/PATRONES_CONCURRENTES.md).

---

## Requisitos

- **Go 1.27.3** (versión declarada en `go.mod`; con Go 1.21 o superior el
  toolchain correcto se descarga solo).
- Dependencias:
  - `go.uber.org/goleak` — detección de fugas de goroutines en pruebas.
  - `golang.org/x/sync` — `errgroup`.

---

## Ejecutar en menos de 5 minutos

```bash
git clone https://github.com/Jaredtorr/subastas-go.git
cd subastas-go
go run ./cmd/auction -strategy=cas -bidders=32 -timeout=2s
```

El programa levanta el servidor web en `http://localhost:8080` (flag `-http`).
Abre esa dirección, elige un producto del catálogo y la subasta corre durante
`-timeout`. Al terminar verás en consola la auditoría, la liquidación y el
ganador.

Con **Ctrl+C** se cierran las subastas activas, el servidor, el pool y el Broker.

- Si el puerto está ocupado usa otro: `-http=:9000`.
- Con `-http=""` se desactiva el servidor web. Como la web es la única entrada
  para iniciar subastas, el programa termina sin ejecutar ninguna.

---

## Flags de línea de comandos

| Flag | Descripción | Por defecto |
|---|---|---|
| `-strategy` | `mutex`, `cas` o `actor` | `cas` |
| `-bidders` | número de postores (goroutines) por subasta | `16` |
| `-timeout` | duración de cada subasta | `30s` |
| `-start` | precio base | `0` |
| `-workers` | trabajadores del pool de liquidación y límite de comprobaciones concurrentes | `4` |
| `-http` | dirección del servidor web; vacío para desactivarlo | `:8080` |

`bidders` y `workers` deben ser `>= 1`; si no, el programa termina con código 2.
La estrategia se valida al crear el manager y se rechaza cualquier valor distinto
de `mutex`, `cas` o `actor`.

---

## Cómo funciona (flujo completo)

El siguiente recorrido describe qué pasa desde que se abre la web hasta que se
liquida una subasta.

### 1. Arranque

1. `main` parsea los flags y crea un contexto que se cancela con `Ctrl+C`
   (`SIGINT`) o `SIGTERM`.
2. Crea el **Broker** (`pubsub.NewBroker`) y el **`AuctionManager`**
   (`app.NewAuctionManager`), que a su vez crea el **worker pool**.
3. Abre el listener TCP y levanta `http.Server` con el handler de `internal/web`.
4. Espera `ctx.Done()` para iniciar el apagado.

### 2. Inicio de una subasta

1. El navegador pide `GET /catalog` y pinta el catálogo.
2. Al pulsar **Iniciar**, el front hace `POST /auction/start` con `{"lotId":...}`.
3. El handler busca el producto en el catálogo y llama a
   `manager.Start(ctx, lot)`.
4. `Start` toma el candado del manager:
   - si el producto ya tiene una subasta activa, devuelve `ErrAlreadyRunning`;
   - si no, crea un contexto hijo cancelable, la estrategia elegida y un
     decorador `pubsub.Notifying` que publicará eventos.
5. Registra la subasta en el mapa y lanza la goroutine `run` (`runWG`).

### 3. Durante la subasta

Dentro de `AuctionManager.run` corren en paralelo:

- **N postores** (`Bidder`): cada uno puja en bucle con montos crecientes.
  Terminan cuando el contexto se cancela o cuando `Bid` devuelve `ErrClosed`.
- **Un auditor** (`Audit`): cada 10 ms lee el estado con `Highest()` y comprueba
  que el monto nunca baje y que un monto mayor al precio base tenga ganador.
- **Un temporizador** (`Run`): espera a que venza el plazo o se cancele el
  contexto y entonces llama a `Close()` para obtener el resultado.

Cada puja aceptada pasa por `Notifying.Bid`, que publica un `EventNewBid` en el
Broker. El cierre publica un único `EventClosed`.

### 4. Eventos hacia la web (SSE)

1. El navegador mantiene abierta una conexión `GET /events` (Server-Sent Events).
2. El handler se suscribe al Broker con una cola de 1024 eventos.
3. Los eventos pasan por el **pipeline** de tres etapas:
   entrada → validación/filtrado → salida.
4. El handler **agrupa las pujas cada 100 ms** por producto, se queda con las 5
   más altas de cada lote y descarta las que no superan el máximo ya enviado.
5. El evento de cierre se conserva y se envía siempre, tras vaciar lo pendiente.

### 5. Cierre y liquidación

1. Al vencer el plazo, `Run` llama a `Close()` y entrega el `Result`.
2. `run` espera a los postores, detiene al auditor y guarda el resultado.
3. Encola la **liquidación** en el worker pool.
4. La liquidación ejecuta `settlement.Validate`, que lanza 4 comprobaciones
   independientes con fan-out/fan-in (limitadas por semáforo y coordinadas por
   errgroup):
   - `precio-base`: el monto final no es menor que el precio base.
   - `ganador`: hay ganador si y solo si hubo pujas por encima del precio base.
   - `estado-final`: `Close()` coincide con `Highest()`.
   - `producto`: lote con ID, nombre y duración válidos.
5. El resultado se imprime en consola y la web lo recibe por SSE (`EventClosed`).

---

## Estrategias de sincronización

Las tres implementan la misma interfaz `domain.Auction`:

```go
type Auction interface {
    Bid(bidder string, amount int64) error
    Close() Result
    Highest() Result
}
```

### Mutex (`internal/strategy/mutex.go`)

- Un `sync.Mutex` protege `closed`, `bidder` y `amount`.
- `Bid` toma el candado, rechaza si está cerrada o si el monto no supera al
  actual, y si no actualiza.
- `Close` toma el candado, marca `closed` y devuelve el resultado.
- `Highest` toma el candado y devuelve una copia.
- **Ventaja**: simple y sin asignaciones. **Costo**: serializa todas las pujas.

### CAS (`internal/strategy/cas.go`)

- El estado completo (`bidder`, `amount`, `closed`) vive en una estructura
  inmutable apuntada por un `atomic.Pointer[state]`.
- `Bid` carga el estado; si es válido, intenta `CompareAndSwap` con un estado
  nuevo. Si falla, reintenta.
- `Close` hace CAS para marcar `closed`. `Highest` solo hace `Load`.
- **Ventaja**: lecturas y rechazos son atómicos sin candado.
  **Costo**: cada intento aceptado asigna un `state` nuevo y puede reintentar.

### Actor (`internal/strategy/actor.go`)

- Una goroutine `loop` es la **única dueña** del estado.
- Los postores envían `request` por `reqs` (sin buffer) y esperan respuesta por
  un canal `reply` propio (buffer 1).
- `call` usa `select` entre enviar la petición y `done`.
- `loop` solo termina al recibir `opClose`; `done` se cierra con `defer`.
- **Ventaja**: estado con un solo dueño, sin memoria compartida.
  **Costo**: viaje de ida y vuelta por canal en cada operación.

---

## Interfaz web y API

El front está embebido en `internal/web` (`index.html`, `styles.css` y `app.js`)
y se sirve en la raíz `/`.

### Endpoints

| Ruta | Método | Uso |
|---|---|---|
| `/` | GET | front de la subasta (assets embebidos) |
| `/catalog` | GET | catálogo de productos en JSON |
| `/config` | GET | estrategia activa |
| `/metrics` | GET | instantánea de métricas (`metrics.Default.Snapshot`) |
| `/auction/start` | POST | inicia una subasta; cuerpo `{"lotId":"..."}` |
| `/auction/status` | GET | estado de una subasta; parámetro `lotId` |
| `/events` | GET | flujo SSE de eventos de subasta |

### Comportamiento del front

- `app.js` abre un `EventSource("/events")` y mantiene una conexión SSE.
- Carga `/config` (estrategia), `/catalog` (productos) y `/metrics` (monitor).
- Guarda estado por producto en un `Map` local: activo, cerrado, máximo, postor,
  ganador, resultado y últimos eventos.
- Agrupa los renders con `requestAnimationFrame` para no redibujar de más.
- Refresca el monitor de concurrencia cada segundo (`setInterval(loadMetrics, 1000)`).
- Al iniciar una subasta hace `POST /auction/start`; si el servidor responde con
  error, muestra el mensaje y reactiva el botón.
- Las imágenes del catálogo apuntan a `/images/...`; si no existen, el front
  las oculta y muestra "Imagen no disponible" (`onerror`).

### Monitor de concurrencia

El panel de la web muestra, en vivo, las métricas de todos los patrones:

- goroutines activas (`runtime.NumGoroutine`),
- postores activos,
- worker pool: trabajadores, activos, pendientes y completados,
- fan-out: iniciados, completados y pendientes,
- semáforo: capacidad, capacidad máxima, ocupados y disponibles,
- errgroup: completadas y errores,
- pipeline: recibidos, procesados y enviados,
- Pub/Sub: publicados y entregados.

---

## Patrones concurrentes

El proyecto incluye cinco patrones, **integrados en el flujo real** y no solo
como ejemplos aislados. La explicación completa (archivos, goroutines, canales,
propiedad, cierre, cancelación y pruebas) está en
[`docs/PATRONES_CONCURRENTES.md`](docs/PATRONES_CONCURRENTES.md).

| Patrón | Paquete | Dónde se usa |
|---|---|---|
| **Pipeline** | `internal/pipeline` | Eventos del Broker hacia SSE (`/events`) |
| **Worker Pool** | `internal/workpool` | Liquidación de subastas cerradas |
| **Fan-out/Fan-in** | `internal/fanout` | Validación de cierre con comprobaciones independientes |
| **Semáforo** | `internal/semaphore` | Limita comprobaciones simultáneas del fan-out |
| **Errgroup** | `golang.org/x/sync/errgroup` | Coordina el fan-out y cancela al primer error |

Ninguno de estos patrones se ejecuta dentro de la sección crítica de `Bid`, por
lo que la comparación de rendimiento entre estrategias sigue midiendo lo mismo.

---

## Arquitectura

Dependencias internas según `go list -f '{{.ImportPath}} -> {{join .Imports " "}}' ./...`
(solo se muestran los paquetes del módulo):

```mermaid
flowchart LR
  cmd[cmd/auction] --> app
  cmd --> pubsub
  cmd --> web
  app --> domain
  app --> metrics
  app --> pubsub
  app --> settlement
  app --> strategy
  app --> workpool
  fanout --> metrics
  fanout --> semaphore
  pipeline --> metrics
  pipeline --> pubsub
  pubsub --> domain
  pubsub --> metrics
  semaphore --> metrics
  settlement --> domain
  settlement --> fanout
  strategy --> domain
  web --> app
  web --> domain
  web --> metrics
  web --> pipeline
  web --> pubsub
  workpool --> metrics
```

Dependencias externas:

- `fanout` usa `golang.org/x/sync/errgroup`.
- `metrics` usa `runtime` y `sync/atomic`.
- `domain` solo usa `errors`.

Principios que sigue el diseño:

- **`domain` no depende de nadie**: define contratos y tipos base.
- **`strategy` solo depende de `domain`**: las tres estrategias son
  intercambiables.
- **`app` orquesta** pero no conoce HTTP ni SSE.
- **`web` es la capa de entrada/salida** y no implementa lógica de subasta.
- **`metrics` es transversal**: todos los patrones registran contadores atómicos.

---

## Estructura del repositorio

```text
subastas-go/
├── cmd/
│   └── auction/
│       └── main.go              # flags, señales, arranque y apagado
├── internal/
│   ├── app/
│   │   ├── manager.go           # AuctionManager, Start/run/Get/Close
│   │   ├── bidder.go            # goroutine de cada postor
│   │   ├── run.go               # cierre por plazo
│   │   ├── audit.go             # auditor de invariantes
│   │   ├── manager_test.go
│   │   ├── run_test.go
│   │   ├── audit_test.go
│   │   └── bench_test.go        # BenchmarkBid / BenchmarkBidRising
│   ├── domain/
│   │   └── auction.go           # Auction, Result, Lot y errores
│   ├── strategy/
│   │   ├── mutex.go             # estrategia A
│   │   ├── cas.go               # estrategia B
│   │   ├── actor.go             # estrategia C
│   │   ├── auction_test.go
│   │   └── mutex_test.go
│   ├── pubsub/
│   │   ├── pubsub.go            # Broker, Subscription, Event, Notifying
│   │   └── pubsub_test.go
│   ├── pipeline/
│   │   ├── pipeline.go          # 3 etapas: entrada, proceso, salida
│   │   └── pipeline_test.go
│   ├── workpool/
│   │   ├── pool.go              # pool acotado de trabajadores
│   │   └── pool_test.go
│   ├── fanout/
│   │   ├── fanout.go            # fan-out/fan-in con errgroup
│   │   └── fanout_test.go
│   ├── semaphore/
│   │   ├── semaphore.go         # semáforo de conteo por canal
│   │   └── semaphore_test.go
│   ├── settlement/
│   │   ├── settlement.go        # validaciones de cierre
│   │   └── settlement_test.go
│   ├── metrics/
│   │   ├── metrics.go           # contadores atómicos y Snapshot
│   │   └── metrics_test.go
│   └── web/
│       ├── server.go            # rutas HTTP, catálogo, SSE
│       ├── index.html           # estructura del front
│       ├── styles.css           # estilos
│       └── app.js               # lógica del front y monitor
├── docs/
│   ├── INVENTARIO.md            # goroutines, canales, candados y riesgos
│   └── PATRONES_CONCURRENTES.md # explicación de los 5 patrones
├── results/
│   ├── bench.txt                # salida cruda de benchmarks
│   ├── benchstat.txt            # resumen con intervalos
│   ├── pprof-mutex.txt
│   ├── pprof-cpu.txt
│   └── pprof-cpu-cas.txt
├── go.mod
├── go.sum
└── README.md
```

---

## Descripción archivo por archivo

### `cmd/auction/main.go`

Punto de entrada del programa.

- Declara los flags (`-strategy`, `-bidders`, `-timeout`, `-start`, `-workers`,
  `-http`) y valida `bidders >= 1` y `workers >= 1`.
- Crea un contexto cancelable con `signal.NotifyContext` (SIGINT/SIGTERM).
- Construye el `Broker` y el `AuctionManager`; si la estrategia es inválida,
  termina con error.
- Si `-http=""`, imprime un aviso y sale (los `defer` cierran Broker y manager).
- Abre el listener TCP y sirve con `http.Server` en una goroutine. Si `Serve`
  falla por algo distinto de `ErrServerClosed`, llama a `stop()`.
- Imprime la configuración activa y espera `ctx.Done()`.
- Apaga el servidor con `Close` y `Shutdown` (límite de 5 s), luego cierra el
  manager (espera subastas y cierra el pool) y el Broker.

### `internal/domain/auction.go`

Contratos y tipos base, sin dependencias del proyecto.

- `Auction`: interfaz con `Bid`, `Close` y `Highest`.
- `Result`: ganador y monto final.
- `Lot`: producto del catálogo con etiquetas JSON (`id`, `name`, `category`,
  `description`, `image`).
- Errores `ErrBidTooLow` y `ErrClosed`.

### `internal/strategy/mutex.go`

Estrategia **A**. Un `sync.Mutex` serializa el acceso a `closed`, `bidder` y
`amount`. `Bid` rechaza subastas cerradas y montos no mayores; `Close` marca
cerrada; `Highest` devuelve una copia.

### `internal/strategy/cas.go`

Estrategia **B**. El estado es inmutable y se reemplaza con
`atomic.Pointer[state].CompareAndSwap`. Los rechazos se resuelven solo leyendo;
las pujas aceptadas crean un `state` nuevo y pueden reintentar si otro postor
ganó la carrera.

### `internal/strategy/actor.go`

Estrategia **C**. Una goroutine `loop` posee el estado. Cada operación es un
`request` con un canal `reply` de buffer 1. `call` selecciona entre enviar y
observar `done`. `Close` termina la goroutine; después de eso, `Bid` devuelve
`ErrClosed` y `Close`/`Highest` devuelven el resultado final guardado.

### `internal/app/manager.go`

Corazón de la aplicación.

- `AuctionManager` guarda el mapa de subastas, la configuración, el pool y un
  `RWMutex`.
- `NewAuctionManager` valida broker, postores, duración, workers y estrategia.
- `Start` evita subastas duplicadas activas, crea el contexto hijo, la estrategia
  y el decorador `Notifying`, registra la entrada y lanza `run`.
- `run` lanza los postores, el auditor y el temporizador; al terminar espera a
  los postores, detiene al auditor, guarda el resultado y encola la liquidación.
- `enqueueSettlement` envía al pool un trabajo con timeout de 5 s que llama a
  `settlement.Validate`.
- `Get` copia la entrada bajo `RLock` y consulta `Highest()` fuera del candado.
- `Close` espera todas las subastas y cierra el pool una sola vez.

### `internal/app/bidder.go`

Goroutine de un postor. Registra métricas de inicio/fin y puja en bucle con
`id + n*total`, de modo que los montos crecen. Termina si el contexto se cancela
o si `Bid` devuelve `ErrClosed`. Los rechazos por monto bajo no la detienen.

### `internal/app/run.go`

Cierre por plazo. Devuelve un canal con buffer 1. La goroutine crea un contexto
con timeout, espera su vencimiento (o la cancelación del padre) y envía
`a.Close()`. El canal se cierra con `defer`.

### `internal/app/audit.go`

Auditor de invariantes. Cada 10 ms lee `Highest()` y verifica que el monto no
haya bajado y que un monto mayor al precio base tenga ganador. Si detecta una
violación, la envía y termina; si el contexto se cancela, hace una última
comprobación antes de salir.

### `internal/pubsub/pubsub.go`

Broker Pub/Sub y decorador de subasta.

- `Event` tiene tipo (`EventNewBid`/`EventClosed`), postor, monto, lote y nombre.
- `Broker` usa cinco canales: `pub` (buffer 256), `sub`, `unsub`, `quit` y `done`.
- `loop` es el único dueño del mapa de suscripciones. La entrega es **no
  bloqueante**: si la cola de un suscriptor está llena, descarta la puja; para
  `EventClosed` hace espacio quitando un evento y reintenta, de modo que el
  cierre no se pierde.
- `Close` cierra `quit` una sola vez, drena `pub`, cierra las colas de los
  suscriptores y espera `done`.
- `Notifying` envuelve una `Auction`: publica un `EventNewBid` cuando la puja se
  acepta y un único `EventClosed` al cerrar.

### `internal/workpool/pool.go`

Worker pool acotado.

- `New(size)` crea `size` goroutines que consumen de `jobs` (buffer `size`).
- `Submit` toma un candado, rechaza si el pool está cerrado y espera espacio o
  la cancelación de su contexto.
- Cada trabajador ejecuta el trabajo solo si su contexto sigue vivo y registra
  errores con `log.Printf`.
- `Close` cierra `jobs` una sola vez y espera con `WaitGroup`.

### `internal/fanout/fanout.go`

Fan-out/fan-in con `errgroup`.

- `Start` crea un canal de resultados con buffer `len(items)` y un semáforo.
- Lanza una goroutine por elemento; cada una adquiere permiso, ejecuta `fn`,
  envía su resultado y libera el permiso.
- Una goroutine final espera a `group.Wait()`, cierra el semáforo y cierra el
  canal de resultados.
- `Run` reúne resultados por índice, prioriza el primer error real sobre
  `context.Canceled` y verifica que no falte ninguno.

### `internal/semaphore/semaphore.go`

Semáforo de conteo implementado con un canal de capacidad `limit`.

- `Acquire(ctx)` espera un permiso o devuelve `ctx.Err()`.
- `TryAcquire()` no bloquea.
- `Release()` devuelve un permiso; si no había ninguno, hace `panic` (detecta
  errores de uso).
- `Close()` solo ajusta métricas, no cierra `permits`.

### `internal/pipeline/pipeline.go`

Pipeline de eventos en tres etapas con canales sin buffer.

- `stageInput`: recibe de la suscripción y cuenta eventos recibidos.
- `stageProcess`: descarta eventos sin `LotID`, pujas con monto `<= 0` y
  repeticiones exactas consecutivas; conserva siempre el cierre.
- `stageOutput`: entrega al handler SSE y cuenta eventos enviados.
- Cada etapa cierra su propio canal de salida y respeta `ctx.Done()` en cada
  envío.

### `internal/settlement/settlement.go`

Validación del cierre. Define `Input` y cuatro comprobaciones (`precio-base`,
`ganador`, `estado-final`, `producto`) y las ejecuta en paralelo con
`fanout.Run`, limitadas por el número de workers.

### `internal/metrics/metrics.go`

Contadores atómicos compartidos por todos los patrones.

- `Default` es la instancia global.
- `Snapshot` agrupa las métricas por patrón y añade `runtime.NumGoroutine()`.
- Calcula derivados (`pending`, `available`) y los acota a cero con
  `nonNegative`.
- Expone métodos `Add...`/`...Started`/`...Finished` que usan atómicos, por lo
  que no necesitan candado.

### `internal/web/server.go`

Capa HTTP y SSE.

- Embebe `index.html`, `styles.css` y `app.js` con `//go:embed`.
- Define el catálogo de 10 productos (vehículos y joyería).
- Registra las rutas `/`, `/config`, `/metrics`, `/catalog`, `/auction/start`,
  `/auction/status` y `/events`.
- `/events` se suscribe al Broker con buffer 1024, ejecuta el pipeline y agrupa
  pujas cada 100 ms: ordena por monto, envía como máximo 5 por lote y evita
  reenviar montos ya superados. El cierre vacía lo pendiente, se envía siempre y
  se registra en el log.
- Cada 10 ticks registra un resumen de eventos recibidos, enviados y cola máxima.

### `internal/web/index.html`

Estructura del front: barra superior con estado de conexión, catálogo, ficha del
producto, estadísticas, panel de actividad, panel de resultado, monitor de
concurrencia y panel técnico.

### `internal/web/app.js`

Lógica del front.

- Carga configuración, catálogo y métricas; refresca métricas cada segundo.
- Mantiene estado por producto y lo renderiza con `requestAnimationFrame`.
- Escucha SSE y distingue pujas (`Kind === 0`) de cierres (`Kind === 1`).
- Inicia subastas con `POST /auction/start` y actualiza la UI según el estado.
- Formatea montos en `es-MX` y maneja imágenes faltantes.

### `internal/web/styles.css`

Estilos visuales del front (layout, tarjetas, paneles, estados y monitor).

### Archivos de pruebas

| Archivo | Qué cubre |
|---|---|
| `internal/strategy/auction_test.go` | concurrencia de las tres estrategias, carreras con `Close`, rechazos |
| `internal/strategy/mutex_test.go` | concurrencia y rechazos de Mutex |
| `internal/app/manager_test.go` | inicio, cierre, resultado y liquidación completos |
| `internal/app/run_test.go` | cierre por plazo y por cancelación |
| `internal/app/audit_test.go` | auditoría limpia y detección de violación |
| `internal/app/bench_test.go` | `BenchmarkBid` (mixta) y `BenchmarkBidRising` (creciente) |
| `internal/pubsub/pubsub_test.go` | suscriptor lento, `Notifying`, publicar/cerrar concurrente, desuscripción |
| `internal/pipeline/pipeline_test.go` | filtrado, conservación del cierre, cierre y cancelación |
| `internal/workpool/pool_test.go` | límite de workers, cierre, cancelación |
| `internal/fanout/fanout_test.go` | resultados, límite, cancelación, propagación de error |
| `internal/semaphore/semaphore_test.go` | límite, `TryAcquire`, cancelación, concurrencia |
| `internal/settlement/settlement_test.go` | validaciones reales y cancelación |
| `internal/metrics/metrics_test.go` | cálculo de derivados y acotado a cero |

---

## Manejo de la concurrencia

### Goroutines principales

- `main`: servidor HTTP y espera de señal.
- Por subasta: `run`, N `Bidder`, `Audit` y `Run`.
- Worker pool: `workers` goroutines fijas.
- Fan-out: una goroutine por comprobación más una de cierre.
- Por conexión SSE: las tres etapas del pipeline.

El inventario completo —dueño, condición de terminación, quién cierra cada canal
y hallazgos de riesgo— está en [`docs/INVENTARIO.md`](docs/INVENTARIO.md).

### Canales y propiedad

Regla general del proyecto: **cada goroutine es dueña de su canal de salida y
solo ella lo cierra**.

- `run` y `audit` cierran sus canales con `defer`.
- Cada etapa del pipeline cierra su salida.
- El fan-out cierra `out` solo tras `group.Wait()`.
- El pool cierra `jobs` bajo el mismo mutex que usa `Submit`.
- Los canales de peticiones del Actor y del Broker **no se cierran** porque
  tienen varios emisores; el fin se coordina con `done`/`quit`.

### Sincronización

- **Mutex**: `sync.Mutex` en `MutexAuction`, `sync.RWMutex` en el manager,
  `sync.Mutex` en el pool.
- **Atómicos**: `atomic.Pointer[state]` en CAS y `atomic.Int64` en métricas.
- **`sync.Once`**: cierre idempotente del Broker, `Notifying`, semáforo y manager.
- **`sync.WaitGroup`**: postores, workers y subastas activas.
- **Contexto**: plazo de subasta, cancelación de auditor, `Submit` del pool y
  conexión SSE.

### Política de cola llena del SSE

El Broker **no bloquea** al publicador. Si la cola de un suscriptor está llena:

- una puja se descarta;
- el cierre se conserva (se hace espacio y se reintenta);
- la conexión **no se corta** por este motivo.

El handler SSE resume: envía como máximo las 5 pujas más altas de cada producto
cada 100 ms y omite montos que no superan el máximo ya enviado. El detalle está
en [`docs/INVENTARIO.md`](docs/INVENTARIO.md).

---

## Apagado ordenado

1. `main` espera `ctx.Done()` (Ctrl+C/SIGTERM); un error del servidor HTTP
   también llama a `stop()`.
2. `main` cierra el servidor HTTP con `Close` y `Shutdown` (límite de 5 s).
3. `manager.Close` espera todas las goroutines de subasta con `runWG` y luego
   cierra el pool de liquidación.
4. `broker.Close` cierra `quit`, el `loop` drena `pub`, cierra las colas de los
   suscriptores y termina.

Dentro de cada subasta, `Run` cierra la subasta al vencer el plazo o al
cancelarse el contexto; los postores terminan, el auditor entrega su última
comprobación, se guarda el resultado y se encola la liquidación.

---

## Pruebas

```bash
gofmt -l .                       # no debe imprimir nada
go vet ./...
go test -race -count=3 ./...     # carreras, invariantes, cancelación y fugas (goleak)
go test -cover ./...             # cobertura de la lógica central
```

Para ejecutar solo un paquete: `go test ./internal/pipeline`, o por patrón:
`go test ./internal/app -run TestManagerRunsAuctionAndSettlement`.

Cobertura medida con `go test -cover ./...`: `app` 86.4 %, `fanout` 95.3 %,
`metrics` 88.9 %, `pipeline` 91.8 %, `pubsub` 88.5 %, `semaphore` 80.0 %,
`settlement` 80.0 %, `strategy` 94.1 %, `workpool` 93.5 % (`cmd`, `domain` y
`web` sin pruebas propias).

---

## Benchmarks

Hay dos cargas, ambas con 1, 4, 16 y 64 postores y las tres estrategias:

- `BenchmarkBid` (carga **mixta**): cada postor puja por su cuenta, sin
  coordinarse. Con varios postores la mayoría de las pujas se rechazan, así que
  mide sobre todo el camino de rechazo.
- `BenchmarkBidRising` (carga **creciente**): los montos salen de un contador
  compartido, así que casi todas las pujas se aceptan y se mide el camino de
  aceptación bajo contención.

Ambas reportan `aceptadas/op` (fracción de pujas aceptadas). `ns/op` es tiempo de
pared dividido entre pujas totales: es el inverso del rendimiento, no la latencia
de una puja.

Corrida completa (unos 6 minutos; conviene conectar la laptop a corriente y
cerrar otras aplicaciones):

```bash
mkdir -p results
go test ./internal/app -run='^$' -bench=. -benchmem -count=10 | tee results/bench.txt
go install golang.org/x/perf/cmd/benchstat@latest
~/go/bin/benchstat -col /strategy results/bench.txt | tee results/benchstat.txt
```

Versión rápida para comprobar que funciona (segundos):

```bash
go test ./internal/app -run='^$' -bench=. -benchtime=100x
```

### Resultados

Equipo: MacBook Pro Apple M5 (10 núcleos), macOS, Go 1.27.3. 10 repeticiones
por configuración; la variabilidad entre repeticiones es de ±0 % a ±6 %
(intervalos en `results/benchstat.txt`). Mediana de `sec/op`, menos es mejor:

| Carga | Postores | Mutex | CAS | Actor |
|---|---|---|---|---|
| Mixta | 1 | 4.7 ns | 9.9 ns | 313 ns |
| Mixta | 4 | 97.8 ns | 16.3 ns | 643 ns |
| Mixta | 16 | 66.5 ns | 18.1 ns | 1.05 µs |
| Mixta | 64 | 65.6 ns | 4.5 ns | 1.08 µs |
| Creciente | 1 | 5.3 ns | 10.5 ns | 312 ns |
| Creciente | 4 | 152.9 ns | 66.9 ns | 643 ns |
| Creciente | 16 | 68.6 ns | 90.5 ns | 1.07 µs |
| Creciente | 64 | 61.3 ns | 90.5 ns | 1.11 µs |

Lectura:

- **No hay una estrategia ganadora**: depende de qué fracción de pujas se acepta.
- **CAS gana cuando casi todo se rechaza**: rechazar es una lectura atómica sin
  escritura, y en paralelo no se estorban. Mutex toma el candado también para
  rechazar.
- **Mutex gana cuando casi todo se acepta y hay mucha contención** (16 y 64
  postores): CAS asigna un estado nuevo (1 alloc) y reintenta en cada intento,
  y mutex no asigna nada.
- **Mutex se satura**: con 16 y 64 postores cuesta lo mismo, porque el candado ya
  está ocupado todo el tiempo.
- **Actor es el más lento siempre**, incluso con 1 postor (sin contención): el
  costo es el viaje de ida y vuelta por canal (2 allocs, 160 B por puja). Se
  satura en torno a 1.1 µs, lo que procesa su goroutine dueña. Su ventaja es de
  diseño (estado con un único dueño, sin memoria compartida), no de velocidad.

### Perfiles pprof

```bash
go test ./internal/app -run='^$' -bench='BenchmarkBid/strategy=mutex/bidders=64$' -cpuprofile=cpu.prof -mutexprofile=mutex.prof
go tool pprof -top -nodecount=15 mutex.prof
go tool pprof -top -nodecount=15 cpu.prof
```

Interpretación de los perfiles guardados (mutex con 64 postores y CAS):

- **Mutex**: cerca del 98 % de la espera está en `MutexAuction.Bid` y solo
  alrededor del 1 % del CPU es lógica de la puja; el resto es dormir y despertar
  goroutines. El cuello de botella es la serialización (ley de Amdahl).
- **CAS**: no hay espera por candado y el uso de CPU sube (691 % frente a 418 %),
  pero cerca del 31 % se gasta en reintentos de CAS, más asignación (`&state{}` en
  cada intento) y GC. El cuello pasa a la disputa de la línea de caché.

### Archivos en `results/`

| Archivo | Contenido |
|---|---|
| `bench.txt` | salida cruda de los benchmarks (10 repeticiones) |
| `benchstat.txt` | resumen con intervalos de confianza, por estrategia |
| `pprof-mutex.txt` | perfil de mutex (estrategia mutex, 64 postores) |
| `pprof-cpu.txt` | perfil de CPU (estrategia mutex, 64 postores) |
| `pprof-cpu-cas.txt` | perfil de CPU (estrategia CAS) |

Nota: los perfiles se guardaron antes de renombrar los sub-benchmarks a
`strategy=.../bidders=...`; los comandos de arriba ya usan los nombres nuevos.

---

## Limitaciones

- Los benchmarks miden el costo de procesar una puja (aceptada o rechazada) bajo
  contención. La carga mixta es la comparación más limpia entre estrategias; en la
  creciente la tasa de aceptación difiere entre estrategias (por ejemplo, con 16 y
  64 postores CAS acepta cerca del 38 % y mutex cerca del 97 %).
- El contador compartido de `BenchmarkBidRising` también está contendido y suma un
  costo que no se midió por separado.
- Mutex con 4 postores es más lento que con 16 y 64 (98 y 153 ns frente a ~66 ns);
  no se verificó la causa.
- `Notifying` publica después de `Bid`, no de forma atómica con él: dos eventos de
  pujas simultáneas pueden llegar en distinto orden, así que los suscriptores deben
  quedarse con el monto máximo, no con el último.
- Actor y Broker solo terminan con `Close()`; en el programa, `Run` siempre cierra
  la subasta y `main` cierra el Broker.
- La prueba de `Notifying` usa un `testAuction` local para que `pubsub` no dependa
  de `strategy`.
- La web es la única forma de iniciar subastas: con `-http=""` no hay modo CLI
  alternativo.
- La cola SSE descarta pujas cuando está llena y el manejador resume enviando
  solo las más altas; el evento de cierre se conserva.
- Las imágenes del catálogo (`/images/*.jpg`) no están embebidas; el front las
  oculta si no existen.
- El servidor HTTP no configura `WriteTimeout`: un cliente SSE muy lento puede
  bloquear una escritura hasta que se cierre la conexión.

---

## Documentación adicional

- [`docs/INVENTARIO.md`](docs/INVENTARIO.md): inventario de goroutines, canales,
  candados, atómicos, hallazgos de riesgo y puntos `REVISAR`, verificado contra
  el código.
- [`docs/PATRONES_CONCURRENTES.md`](docs/PATRONES_CONCURRENTES.md): explicación
  detallada de Pipeline, Worker Pool, Fan-out/Fan-in, Semáforos y Errgroup, con
  su integración, canales, cancelación y pruebas.
- [`results/`](results/): salidas crudas de benchmarks y perfiles pprof.
