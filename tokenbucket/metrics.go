package tokenbucket

import "sync/atomic"

// Metrics expone contadores mínimos para observabilidad del limiter.
type Metrics interface {
	IncAllowed()
	IncDenied()
	IncEvicted(n int64)
	IncStoreError()
}

// MetricsSnapshot es una fotografía inmutable de los contadores de métricas.
type MetricsSnapshot struct {
	Allowed     int64
	Denied      int64
	Evicted     int64
	StoreErrors int64
}

// AtomicMetrics implementa Metrics sin locks mediante operaciones atómicas.
type AtomicMetrics struct {
	allowed     atomic.Int64
	denied      atomic.Int64
	evicted     atomic.Int64
	storeErrors atomic.Int64
}

// IncAllowed incrementa el contador de solicitudes permitidas.
func (m *AtomicMetrics) IncAllowed() {
	m.allowed.Add(1)
}

// IncDenied incrementa el contador de solicitudes denegadas.
func (m *AtomicMetrics) IncDenied() {
	m.denied.Add(1)
}

// IncEvicted suma n entradas desalojadas por TTL o presión de memoria.
func (m *AtomicMetrics) IncEvicted(n int64) {
	if n > 0 {
		m.evicted.Add(n)
	}
}

// IncStoreError incrementa el contador de fallos del store.
func (m *AtomicMetrics) IncStoreError() {
	m.storeErrors.Add(1)
}

// Snapshot devuelve el estado actual de todos los contadores.
func (m *AtomicMetrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Allowed:     m.allowed.Load(),
		Denied:      m.denied.Load(),
		Evicted:     m.evicted.Load(),
		StoreErrors: m.storeErrors.Load(),
	}
}
