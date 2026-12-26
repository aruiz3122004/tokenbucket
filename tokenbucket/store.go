package tokenbucket

import (
	"context"
	"time"
)

// Decision contiene el resultado de evaluar una solicitud contra el token bucket.
type Decision struct {
	// Allowed indica si la solicitud fue permitida.
	Allowed bool
	// Limit es la capacidad máxima de ráfaga (burst) en tokens enteros.
	Limit int64
	// Remaining es la cantidad de tokens enteros disponibles tras esta operación (>= 0).
	Remaining int64
	// RetryAfter indica cuánto esperar antes de reintentar cuando Allowed es false.
	// Se redondea hacia arriba en resolución de nanosegundos para no reintentar antes de tiempo.
	RetryAfter time.Duration
	// ResetAfter indica el tiempo aproximado hasta que el bucket vuelva a llenarse.
	ResetAfter time.Duration
	// Degraded es true cuando el store falló y la política FailOpen permitió el paso.
	Degraded bool
}

// BucketPolicy define la política de recarga y ráfaga aplicada por el Store.
type BucketPolicy struct {
	Rate   int64
	Period time.Duration
	Burst  int64
}

// Store abstrae el almacenamiento atómico de buckets.
// Las implementaciones distribuidas (p. ej. Redis con script Lua) deben realizar
// lectura, recarga, descuento y escritura de forma atómica y respetar ctx.
type Store interface {
	Take(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) (Decision, error)
	Close() error
}

// Penalizer es una interfaz opcional que pueden implementar los stores para descontar
// tokens de penalización (p. ej. tras credenciales inválidas) hasta un mínimo de 0,
// sin exigir que existan cost tokens disponibles ni afectar métricas de admisión.
type Penalizer interface {
	Penalize(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) error
}
