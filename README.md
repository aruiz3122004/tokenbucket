# Token Bucket en Go para Endpoints de `/login`

Librería reutilizable de **Token Bucket** en Go, **cero dependencias externas** (solo biblioteca estándar), diseñada para proteger endpoints de autenticación con foco en:

- **Diseño de API desacoplado**: el motor (`tokenbucket`) no depende de `net/http`; el transporte vive en `httpmiddleware`.
- **Concurrencia sin contención global**: `MemoryStore` shardeado (por defecto 64 shards potencia de 2, hash `hash/maphash` con semilla aleatoria por instancia y `0 allocs/op`) con operaciones atómicas por clave bajo el lock del shard.
- **Aritmética entera de punto fijo**: microtokens (`int64`, escala `1_000_000`) con multiplicación/división de 128 bits (`math/bits`), preservando el reloj monotónico de Go (`now.Sub(lastRefill)`), evitando redondeos acumulados de `float64`, overflow ante saltos grandes y fallos cuando el reloj retrocede (NTP skew).
- **Prevención de memory leaks y cache thrashing**: TTL de inactividad, cota `MaxEntries` por shard con muestreo acotado `O(1)` que protege entradas activamente bloqueadas (fail-closed bajo saturación), normalización/hashing SHA-256 de claves y ciclo de vida explícito con `Close()` (sin fugas de goroutines).
- **Criterio de seguridad real**: extracción segura de IP sin confiar en `X-Forwarded-For` por defecto (y usando `r.Header.Values` en orden inverso con agrupación IPv6 `/64`), clave compuesta IP + identificador normalizado, penalización `Penalize` post-credenciales, políticas `FailClosed`/`FailOpen`, timeouts en stores externos, errores tipados/centinela y respuestas `401`/`429` con `Cache-Control: no-store` que no filtran existencia de cuentas.

---

## Índice interactivo

- [Arquitectura](#arquitectura)
- [Guía mínima de integración](#guía-mínima-de-integración)
  - [1. Importar el módulo](#1-importar-el-módulo)
  - [2. Integración en 2 pasos (motor + middleware)](#2-integración-en-2-pasos-motor--middleware)
  - [3. Uso directo del motor](#3-uso-directo-del-motor)
- [Pruebas de funcionamiento](#pruebas-de-funcionamiento)
  - [Pruebas automáticas locales](#pruebas-automáticas-locales)
  - [Prueba manual en vivo contra `/login`](#prueba-manual-en-vivo-contra-login)
  - [Validación con `-race` en GitHub Actions](#validación-con--race-en-github-actions)
- [Criterios de seguridad aplicados a `/login`](#criterios-de-seguridad-aplicados-a-login)
- [Limitación importante: despliegues multi-instancia](#limitación-importante-despliegues-multi-instancia)
- [Licencia](#licencia)

---

## Arquitectura

```text
.
├── tokenbucket/        # Motor puro (sin net/http): reloj, métricas, claves, store y limiter
├── httpmiddleware/     # Middleware estándar func(http.Handler) http.Handler e IPExtractor seguro
├── examples/
│   └── loginserver/    # Ejemplo ejecutable de protección en doble capa para /login
├── .github/workflows/  # CI con go vet, -race -count=1, -race -count=50 y benchmarks
└── LICENSE.md          # Licencia MIT
```

La librería separa **mecanismo** (algoritmo token bucket, evicción, métricas, headers HTTP) de **política** (`Rate`, `Period`, `Burst`, `TTL`, `KeyFunc`, `FailureMode`).

[↑ Volver al índice](#índice-interactivo)

---

## Guía mínima de integración

### 1. Importar el módulo (Go 1.22+)

```bash
go get github.com/aruiz3122004/tokenbucket
```

### 2. Integración en 2 pasos (motor + middleware)

```go
package main

import (
	"log"
	"net/http"
	"time"

	"github.com/aruiz3122004/tokenbucket/httpmiddleware"
	"github.com/aruiz3122004/tokenbucket/tokenbucket"
)

func main() {
	// 1. Crear el limiter (siempre llamar Close() al apagar)
	cfg := tokenbucket.DefaultConfig()
	cfg.Rate = 20
	cfg.Period = time.Minute
	cfg.Burst = 20

	limiter, err := tokenbucket.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer limiter.Close()

	// 2. Envolver tu handler HTTP con el middleware
	ipExtractor, err := httpmiddleware.NewIPExtractor() // Sin proxies confiables: ignora X-Forwarded-For
	if err != nil {
		log.Fatal(err)
	}

	mw, err := httpmiddleware.New(httpmiddleware.Options{
		Limiter: limiter,
		KeyFunc: func(r *http.Request) (string, error) {
			return ipExtractor.Extract(r), nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/login", mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Tu lógica de autenticación
		w.WriteHeader(http.StatusOK)
	})))

	log.Fatal(http.ListenAndServe(":8080", mux))
}
```

<details>
<summary><b>Ver ejemplo avanzado: clave compuesta y penalización tras fallo de contraseña</b></summary>

```go
key := tokenbucket.CompositeKey(ipExtractor.Extract(r), req.Email)
decision, err := loginLimiter.Reserve(r.Context(), key)
if err != nil && !decision.Allowed {
    http.Error(w, `{"error":"too many requests, please try again later"}`, http.StatusTooManyRequests)
    return
}
if !decision.Allowed {
    // Responder 429 con Retry-After redondeado hacia arriba
    http.Error(w, `{"error":"too many requests, please try again later"}`, http.StatusTooManyRequests)
    return
}

// Solo si fallan las credenciales, penalizar drenando hasta 0 sin afectar métricas de admisión
if !credencialesValidas {
    _ = loginLimiter.Penalize(r.Context(), key, 2)
    http.Error(w, `{"error":"invalid credentials"}`, http.StatusUnauthorized)
    return
}
```

</details>

### 3. Uso directo del motor

<details>
<summary><b>Ver uso de <code>tokenbucket</code> sin <code>net/http</code></b></summary>

```go
cfg := tokenbucket.DefaultConfig()
cfg.Rate = 5
cfg.Period = time.Minute
cfg.Burst = 5

limiter, err := tokenbucket.New(cfg)
if err != nil {
    log.Fatal(err)
}
defer limiter.Close()

key := tokenbucket.CompositeKey(clientIP, email)
decision, err := limiter.Reserve(ctx, key)
if err != nil {
    // Manejar errors.Is(err, tokenbucket.ErrStoreFailure), ErrClosed, etc.
}
if !decision.Allowed {
    // Responder 429 con decision.RetryAfter
}
```

</details>

[↑ Volver al índice](#índice-interactivo)

---

## Pruebas de funcionamiento

### Pruebas automáticas locales

Ejecuta estos comandos desde la raíz del proyecto:

```powershell
# Verifica errores comunes y compila todos los paquetes
go vet ./...
go build ./...

# Ejecuta todos los tests mostrando el detalle
go test -v -count=1 ./...

# Repite los tests del motor 50 veces para detectar inestabilidad
go test -count=50 ./tokenbucket

# Mide rendimiento y allocaciones en paralelo (debe dar 0 allocs/op)
go test -run=^$ -bench=BenchmarkAllowParallel -benchmem ./tokenbucket
```

<details>
<summary><b>Qué valida la suite de tests</b></summary>

- Ráfaga exacta igual a `Burst`, agotamiento a `0`, `RetryAfter` exacto y recarga parcial.
- Reloj retrocediendo (NTP/clock skew) y saltos grandes hacia adelante sin overflow de `int64`.
- Sondeos rápidos por debajo del intervalo de 1 token (sin pérdida fraccional).
- `ReserveN` y `Penalize` (penalización con costo `> 1`, drenado hasta `0` sin afectar contadores `Allowed`/`Denied` y rechazo de costos inválidos).
- Validación de `Config` y de `NewMemoryStore` con `errors.Is(err, ErrInvalidConfig)` y `errors.As(err, &cfgErr)`.
- Normalización y hashing de claves (`CompositeKey` / `HashKey`) y límites de longitud.
- Evicción por TTL, cota `MaxEntries` y protección anti-*cache thrashing* para claves activamente bloqueadas.
- Respeto de `context.Context` cancelado (sin descontar tokens) y manejo de `ErrClosed` envuelto bajo `FailOpen`.
- Cierre con `Close()` sin fuga de goroutines y retorno de `ErrClosed` tras el cierre.
- Modos `FailClosed` / `FailOpen` y cumplimiento de `StoreTimeout` ante un store lento o caído.
- Prevención de spoofing de `X-Forwarded-For` (incluyendo cabeceras HTTP repetidas), agrupación IPv6 `/64`, `Cache-Control: no-store` en `429`, separación `OnKeyError`/`OnStoreError` y cabeceras `RateLimit-*` / `Retry-After`.

</details>

---

### Prueba manual en vivo contra `/login`

**Terminal 1 — Levanta el servidor de ejemplo:**

```powershell
go run ./examples/loginserver
```

Verás: `servidor de ejemplo escuchando en http://localhost:8080/login`.

> **¿Por qué el navegador muestra `HTTP ERROR 405`?**  
> Al abrir `http://localhost:8080/login` en Chrome/Edge, el navegador envía una petición **`GET`**. El endpoint `/login` es una API que **solo acepta `POST` con JSON**, por lo que devolver `405 Method Not Allowed` confirma que el servidor está corriendo correctamente.

**Terminal 2 — Envía peticiones `POST` (PowerShell):**

<details>
<summary><b>1. Probar login correcto (esperado: <code>200 OK</code>)</b></summary>

```powershell
curl.exe -i -X POST http://localhost:8080/login -H "Content-Type: application/json" -d '{\"email\":\"demo@ejemplo.com\",\"password\":\"secreto-seguro\"}'
```

</details>

<details>
<summary><b>2. Simular fuerza bruta (esperado: <code>401</code> → <code>429 Too Many Requests</code>)</b></summary>

```powershell
1..5 | ForEach-Object {
  Write-Host "--- Intento $_ ---"
  curl.exe -i -s -X POST http://localhost:8080/login -H "Content-Type: application/json" -d '{\"email\":\"demo@ejemplo.com\",\"password\":\"mal\"}'
  Write-Host ""
}
```

Qué debes verificar en la salida:
- Primeros intentos: **`401 Unauthorized`** con `{"error":"invalid credentials"}` (el mismo mensaje exista o no la cuenta).
- Al agotarse el bucket (por la penalización adicional de `Penalize(..., 2)` ante fallo): **`429 Too Many Requests`** con `Retry-After: <segundos>`, `Cache-Control: no-store` y `{"error":"too many requests, please try again later"}`.
- Cabeceras **`RateLimit-Limit`**, **`RateLimit-Remaining`** y **`RateLimit-Reset`** en las respuestas.

</details>

---

### Validación con `-race` en GitHub Actions

En Windows sin `gcc` (`CGO_ENABLED=0`), el detector de carreras (`-race`) se ejecuta en Linux mediante [ci.yml](.github/workflows/ci.yml):

<details>
<summary><b>Ver pasos para ejecutar el CI en tu GitHub</b></summary>

```bash
go test -race -count=1 ./...
go test -race -count=50 ./tokenbucket
go test -run=^$ -bench=BenchmarkAllowParallel -benchmem ./tokenbucket
```

1. Sube el proyecto a tu repositorio en GitHub (por ejemplo `https://github.com/aruiz3122004/tokenbucket`).
2. Abre la pestaña **Actions** y verifica que el job `test` termine en verde.

</details>

[↑ Volver al índice](#índice-interactivo)

---

## Criterios de seguridad aplicados a `/login`

<details>
<summary><b>Ver lista de controles de seguridad implementados</b></summary>

1. **Doble capa y clave compuesta (`CompositeKey`)**
   - Limitar solo por IP perjudica usuarios legítimos detrás de **NAT/CGNAT**.
   - Limitar solo por email permite ataques distribuidos de fuerza bruta o bloqueo de cuentas (DoS).
   - Capa suave en el middleware por IP confiable + capa estricta en el handler auth por `tokenbucket.CompositeKey(ip, email)` (normalizado con `TrimSpace` + `ToLower` y hasheado con SHA-256 con prefijos de longitud).

2. **Separar intento de login de fallo de credenciales**
   - En lugar de bloquear agresivamente cada `POST /login`, aplica un límite suave en el middleware y usa `Penalize(ctx, key, 2)` únicamente cuando fallen las credenciales (drena tokens hasta `0` sin perder el último token residual ni contaminar métricas `Allowed`/`Denied`).

3. **Prevención de spoofing en `X-Forwarded-For` y rotación IPv6**
   - Por defecto, `IPExtractor` **ignora** `X-Forwarded-For` y usa exclusivamente `r.RemoteAddr`.
   - Solo si configuras CIDRs de proxies confiables (Nginx, Cloudflare, ALB), recorre **todas** las cabeceras `X-Forwarded-For` (`r.Header.Values`) de derecha a izquierda y toma la primera IP no confiable.
   - Las direcciones IPv6 se agrupan automáticamente por prefijo `/64` (configurable con `WithIPv6PrefixBits`) y se limpian sufijos de zona (`%eth0`).

4. **Protección anti-*cache thrashing* y hash con semilla aleatoria**
   - `MemoryStore` usa `hash/maphash` con semilla aleatoria por instancia para impedir colisiones dirigidas contra un solo shard.
   - Cuando un shard alcanza `MaxEntries`, se muestrea un número acotado (`O(1)`) de entradas priorizando expiradas o no bloqueadas; si todas están activamente bloqueadas, las claves nuevas se rechazan (`fail-closed`) para no resetear bloqueos vigentes.

5. **Fail-closed vs Fail-open y timeouts**
   - `FailClosed` (por defecto): rechaza ante fallo del store (prioriza contención en autenticación).
   - `FailOpen`: permite el paso con `Decision.Degraded = true` (prioriza disponibilidad).
   - En stores externos, `StoreTimeout` (por defecto `50ms`) evita que un backend lento bloquee todo el pool de `/login`.

6. **No enumeración de usuarios y `Cache-Control: no-store`**
   - Mantén el mismo mensaje y código de estado (`401` y `429`) exista o no la cuenta, y `Cache-Control: no-store` en `429` para evitar que proxies cacheen el bloqueo.

7. **Validación conservadora y errores tipados**
   - `Config.Validate()` y `NewMemoryStore(...)` rechazan valores inseguros (`Rate > MaxRate`, `Burst > MaxBurst`, `Shards` no potencia de 2, etc.) devolviendo `*ConfigError` que envuelve `ErrInvalidConfig` (compatible con `errors.Is` y `errors.As`).
   - El middleware separa `OnKeyError` (errores de entrada/clave) de `OnStoreError` (fallos de infraestructura).

</details>

[↑ Volver al índice](#índice-interactivo)

---

## Limitación importante: despliegues multi-instancia

> **`MemoryStore` es local por instancia.**  
> Si ejecutas 3 réplicas detrás de un balanceador usando el store en memoria, un atacante efectivamente multiplica su cuota por 3.

Para límites globales estrictos entre múltiples nodos, implementa la interfaz `tokenbucket.Store` (por ejemplo, con **Redis + script Lua atómico** que ejecute lectura, recarga, descuento y escritura en una sola operación) e inyéctala en `Config.Store`.

---

## Licencia

Distribuido bajo la licencia [MIT](LICENSE.md).
