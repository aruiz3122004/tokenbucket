package tokenbucket

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// FailureMode define el comportamiento del limiter ante un fallo del Store externo.
type FailureMode int

const (
	// FailClosed (por defecto) rechaza solicitudes cuando el store falla, priorizando contención.
	FailClosed FailureMode = iota
	// FailOpen permite solicitudes cuando el store falla (Decision.Degraded=true), priorizando disponibilidad.
	FailOpen
)

// Límites conservadores por defecto para evitar errores de configuración en producción.
const (
	MaxBurst            int64         = 1000
	MaxRate             int64         = 10_000
	MinPeriod           time.Duration = time.Millisecond
	MaxPeriod           time.Duration = 24 * time.Hour
	MinTTL              time.Duration = time.Second
	DefaultMaxKeyLength int           = 256
	MaxAllowedKeyLength int           = 1024
)

// Config separa la política (rate, burst, TTL, modo de fallo) del mecanismo del token bucket.
type Config struct {
	Rate            int64
	Period          time.Duration
	Burst           int64
	TTL             time.Duration
	CleanupInterval time.Duration
	Shards          int
	MaxEntries      int
	MaxKeyLength    int
	StoreTimeout    time.Duration
	FailureMode     FailureMode
	Clock           Clock
	Store           Store
	Metrics         Metrics
}

// DefaultConfig devuelve una configuración conservadora pensada para endpoints de autenticación.
func DefaultConfig() Config {
	return Config{
		Rate:            5,
		Period:          time.Minute,
		Burst:           5,
		TTL:             15 * time.Minute,
		CleanupInterval: time.Minute,
		Shards:          64,
		MaxEntries:      100_000,
		MaxKeyLength:    DefaultMaxKeyLength,
		StoreTimeout:    50 * time.Millisecond,
		FailureMode:     FailClosed,
	}
}

// Validate verifica que todos los campos de Config sean válidos y seguros.
func (c Config) Validate() error {
	if c.Rate <= 0 {
		return &ConfigError{Field: "Rate", Reason: "must be greater than 0"}
	}
	if c.Rate > MaxRate {
		return &ConfigError{Field: "Rate", Reason: fmt.Sprintf("exceeds conservative maximum %d", MaxRate)}
	}
	if c.Period < MinPeriod || c.Period > MaxPeriod {
		return &ConfigError{Field: "Period", Reason: fmt.Sprintf("must be between %s and %s", MinPeriod, MaxPeriod)}
	}
	if c.Burst <= 0 {
		return &ConfigError{Field: "Burst", Reason: "must be greater than 0"}
	}
	if c.Burst > MaxBurst {
		return &ConfigError{Field: "Burst", Reason: fmt.Sprintf("exceeds conservative maximum %d", MaxBurst)}
	}
	if c.MaxKeyLength <= 0 || c.MaxKeyLength > MaxAllowedKeyLength {
		return &ConfigError{Field: "MaxKeyLength", Reason: fmt.Sprintf("must be between 1 and %d", MaxAllowedKeyLength)}
	}
	if c.StoreTimeout < 0 {
		return &ConfigError{Field: "StoreTimeout", Reason: "must not be negative"}
	}
	if c.FailureMode != FailClosed && c.FailureMode != FailOpen {
		return &ConfigError{Field: "FailureMode", Reason: "must be FailClosed or FailOpen"}
	}

	if c.Store == nil {
		if c.Shards <= 0 || (c.Shards&(c.Shards-1)) != 0 {
			return &ConfigError{Field: "Shards", Reason: "must be a positive power of 2"}
		}
		if c.TTL < MinTTL {
			return &ConfigError{Field: "TTL", Reason: fmt.Sprintf("must be at least %s", MinTTL)}
		}
		if c.CleanupInterval <= 0 {
			return &ConfigError{Field: "CleanupInterval", Reason: "must be greater than 0"}
		}
		if c.MaxEntries <= 0 {
			return &ConfigError{Field: "MaxEntries", Reason: "must be greater than 0"}
		}
	}
	return nil
}

// Limiter coordina reloj, validación, métricas, timeouts de store y políticas de fallo.
type Limiter struct {
	policy       BucketPolicy
	maxKeyLength int
	storeTimeout time.Duration
	failureMode  FailureMode
	clock        Clock
	store        Store
	isLocalStore bool
	metrics      Metrics
	atomic       *AtomicMetrics

	closeOnce sync.Once
	closeErr  error
	mu        sync.RWMutex
	closed    bool
}

// New construye un Limiter validando explícitamente su configuración.
func New(cfg Config) (*Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	clock := cfg.Clock
	if clock == nil {
		clock = RealClock{}
	}

	var atomicM *AtomicMetrics
	metrics := cfg.Metrics
	if metrics == nil {
		atomicM = &AtomicMetrics{}
		metrics = atomicM
	} else if am, ok := metrics.(*AtomicMetrics); ok {
		atomicM = am
	}

	store := cfg.Store
	if store == nil {
		var err error
		store, err = NewMemoryStore(cfg.Shards, cfg.TTL, cfg.CleanupInterval, cfg.MaxEntries, clock, metrics)
		if err != nil {
			return nil, err
		}
	}
	_, isLocal := store.(*MemoryStore)

	return &Limiter{
		policy: BucketPolicy{
			Rate:   cfg.Rate,
			Period: cfg.Period,
			Burst:  cfg.Burst,
		},
		maxKeyLength: cfg.MaxKeyLength,
		storeTimeout: cfg.StoreTimeout,
		failureMode:  cfg.FailureMode,
		clock:        clock,
		store:        store,
		isLocalStore: isLocal,
		metrics:      metrics,
		atomic:       atomicM,
	}, nil
}

// Allow consume 1 token para la clave indicada y devuelve true si está permitida.
func (l *Limiter) Allow(ctx context.Context, key string) (bool, error) {
	d, err := l.ReserveN(ctx, key, 1)
	return d.Allowed, err
}

// Reserve consume 1 token y devuelve la Decision completa (incluyendo RetryAfter y Remaining).
func (l *Limiter) Reserve(ctx context.Context, key string) (Decision, error) {
	return l.ReserveN(ctx, key, 1)
}

// ReserveN consume cost tokens de forma atómica. Útil para penalizar fallos de credenciales
// con un costo mayor sin afectar las solicitudes válidas.
func (l *Limiter) ReserveN(ctx context.Context, key string, cost int64) (Decision, error) {
	if key == "" {
		return Decision{}, ErrEmptyKey
	}
	if len(key) > l.maxKeyLength {
		return Decision{}, ErrKeyTooLong
	}
	if cost <= 0 || cost > l.policy.Burst {
		return Decision{}, ErrInvalidCost
	}

	l.mu.RLock()
	closed := l.closed
	l.mu.RUnlock()
	if closed {
		return Decision{}, ErrClosed
	}

	now := l.clock.Now()

	var (
		d   Decision
		err error
	)
	if l.isLocalStore {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return Decision{}, err
			}
		}
		// Evita allocar context.WithTimeout en el hot path en memoria.
		d, err = l.store.Take(ctx, key, cost, now, l.policy)
	} else {
		callCtx := ctx
		if callCtx == nil {
			callCtx = context.Background()
		}
		var cancel context.CancelFunc
		if l.storeTimeout > 0 {
			callCtx, cancel = context.WithTimeout(callCtx, l.storeTimeout)
			defer cancel()
		}
		d, err = l.store.Take(callCtx, key, cost, now, l.policy)
	}

	if err != nil {
		if errors.Is(err, ErrClosed) {
			return Decision{}, ErrClosed
		}
		l.metrics.IncStoreError()
		wrapped := fmt.Errorf("%w: %v", ErrStoreFailure, err)
		if l.failureMode == FailOpen {
			l.metrics.IncAllowed()
			return Decision{
				Allowed:  true,
				Limit:    l.policy.Burst,
				Degraded: true,
			}, wrapped
		}
		l.metrics.IncDenied()
		return Decision{
			Allowed:    false,
			Limit:      l.policy.Burst,
			Remaining:  0,
			RetryAfter: time.Second,
		}, wrapped
	}

	if d.Allowed {
		l.metrics.IncAllowed()
	} else {
		l.metrics.IncDenied()
	}
	return d, nil
}

// Penalize descuenta cost tokens hasta un mínimo de 0 sin exigir tokens >= cost
// ni alterar los contadores de admisión (Allowed/Denied). Está pensado para
// penalizar intentos tras credenciales inválidas.
func (l *Limiter) Penalize(ctx context.Context, key string, cost int64) error {
	if key == "" {
		return ErrEmptyKey
	}
	if len(key) > l.maxKeyLength {
		return ErrKeyTooLong
	}
	if cost <= 0 || cost > l.policy.Burst {
		return ErrInvalidCost
	}

	l.mu.RLock()
	closed := l.closed
	l.mu.RUnlock()
	if closed {
		return ErrClosed
	}

	now := l.clock.Now()

	var err error
	if l.isLocalStore {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
		}
		if p, ok := l.store.(Penalizer); ok {
			err = p.Penalize(ctx, key, cost, now, l.policy)
		} else {
			_, err = l.store.Take(ctx, key, cost, now, l.policy)
		}
	} else {
		callCtx := ctx
		if callCtx == nil {
			callCtx = context.Background()
		}
		var cancel context.CancelFunc
		if l.storeTimeout > 0 {
			callCtx, cancel = context.WithTimeout(callCtx, l.storeTimeout)
			defer cancel()
		}
		if p, ok := l.store.(Penalizer); ok {
			err = p.Penalize(callCtx, key, cost, now, l.policy)
		} else {
			_, err = l.store.Take(callCtx, key, cost, now, l.policy)
		}
	}

	if err != nil {
		if errors.Is(err, ErrClosed) {
			return ErrClosed
		}
		l.metrics.IncStoreError()
		return fmt.Errorf("%w: %v", ErrStoreFailure, err)
	}
	return nil
}

// Close libera recursos y detiene las goroutines de limpieza del store.
func (l *Limiter) Close() error {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		l.mu.Unlock()
		l.closeErr = l.store.Close()
	})
	return l.closeErr
}

// MetricsSnapshot devuelve una fotografía de los contadores si se utiliza AtomicMetrics.
func (l *Limiter) MetricsSnapshot() MetricsSnapshot {
	if l.atomic == nil {
		return MetricsSnapshot{}
	}
	return l.atomic.Snapshot()
}
