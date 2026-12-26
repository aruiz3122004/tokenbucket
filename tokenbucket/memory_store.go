package tokenbucket

import (
	"context"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"sync"
	"time"
)

// tokenScale representa 1 token como 1,000,000 de microtokens en aritmética entera
// de punto fijo, evitando acumulaciones de redondeo de float64.
const tokenScale int64 = 1_000_000

// maxEvictSample acota el número de entradas inspeccionadas por inserción cuando un shard
// alcanza su capacidad máxima, evitando escaneos O(N) bajo el mutex.
const maxEvictSample = 16

type bucketEntry struct {
	tokens     int64
	lastRefill time.Time
	lastSeen   time.Time
}

type shard struct {
	mu      sync.Mutex
	entries map[string]*bucketEntry
	_       [40]byte // padding aproximado para reducir false sharing entre shards
}

// MemoryStore es un store en memoria shardeado por instancia.
// NO comparte estado entre múltiples réplicas; para límites globales estrictos
// entre nodos debe usarse un Store distribuido (ej. Redis con script Lua atómico).
type MemoryStore struct {
	shards             []shard
	shardMask          uint64
	seed               maphash.Seed
	ttl                time.Duration
	maxEntriesPerShard int
	metrics            Metrics
	clock              Clock

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    bool
	closedMu  sync.RWMutex
}

// NewMemoryStore valida sus parámetros, crea un MemoryStore con N shards (potencia de 2)
// con semilla aleatoria por instancia e inicia la goroutine de limpieza por TTL.
func NewMemoryStore(shards int, ttl, cleanupInterval time.Duration, maxEntries int, clock Clock, metrics Metrics) (*MemoryStore, error) {
	if shards <= 0 || (shards&(shards-1)) != 0 {
		return nil, &ConfigError{Field: "Shards", Reason: "must be a positive power of 2"}
	}
	if ttl < MinTTL {
		return nil, &ConfigError{Field: "TTL", Reason: fmt.Sprintf("must be at least %s", MinTTL)}
	}
	if cleanupInterval <= 0 {
		return nil, &ConfigError{Field: "CleanupInterval", Reason: "must be greater than 0"}
	}
	if maxEntries <= 0 {
		return nil, &ConfigError{Field: "MaxEntries", Reason: "must be greater than 0"}
	}
	if clock == nil {
		clock = RealClock{}
	}

	ctx, cancel := context.WithCancel(context.Background())
	perShard := maxEntries / shards
	if maxEntries%shards != 0 {
		perShard++
	}
	if perShard < 1 {
		perShard = 1
	}

	ms := &MemoryStore{
		shards:             make([]shard, shards),
		shardMask:          uint64(shards - 1),
		seed:               maphash.MakeSeed(),
		ttl:                ttl,
		maxEntriesPerShard: perShard,
		metrics:            metrics,
		clock:              clock,
		ctx:                ctx,
		cancel:             cancel,
	}
	for i := range ms.shards {
		ms.shards[i].entries = make(map[string]*bucketEntry)
	}

	ms.wg.Add(1)
	go ms.cleanupLoop(cleanupInterval)
	return ms, nil
}

// Take ejecuta atómicamente bajo el lock del shard:
// obtener/crear bucket -> recargar tokens -> verificar/descontar -> calcular decisión.
func (s *MemoryStore) Take(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) (Decision, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Decision{}, err
		}
	}

	sh := &s.shards[maphash.String(s.seed, key)&s.shardMask]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if s.isClosed() {
		return Decision{}, ErrClosed
	}

	capacity := policy.Burst * tokenScale
	costMicro := cost * tokenScale

	entry, exists := sh.entries[key]
	if !exists {
		if len(sh.entries) >= s.maxEntriesPerShard {
			if !s.evictOnInsertLocked(sh, now) {
				// Protege entradas activamente bloqueadas ante cache thrashing:
				// bajo saturación del shard, rechaza claves nuevas (fail-closed).
				return Decision{
					Allowed:    false,
					Limit:      policy.Burst,
					Remaining:  0,
					RetryAfter: time.Second,
				}, nil
			}
		}
		entry = &bucketEntry{
			tokens:     capacity,
			lastRefill: now,
			lastSeen:   now,
		}
		sh.entries[key] = entry
	} else {
		refillEntry(entry, now, capacity, policy)
		entry.lastSeen = now
	}

	var decision Decision
	decision.Limit = policy.Burst

	if entry.tokens >= costMicro {
		entry.tokens -= costMicro
		decision.Allowed = true
		decision.Remaining = entry.tokens / tokenScale
		decision.RetryAfter = 0
	} else {
		decision.Allowed = false
		decision.Remaining = entry.tokens / tokenScale
		deficit := costMicro - entry.tokens
		decision.RetryAfter = ceilDuration(deficit, policy.Period, policy.Rate)
	}

	if entry.tokens < capacity {
		decision.ResetAfter = ceilDuration(capacity-entry.tokens, policy.Period, policy.Rate)
	}

	return decision, nil
}

// Penalize descuenta cost tokens dejando un mínimo de 0 (clamping) de forma atómica,
// útil para aplicar penalizaciones tras credenciales inválidas sin perder el último token.
func (s *MemoryStore) Penalize(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	sh := &s.shards[maphash.String(s.seed, key)&s.shardMask]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if s.isClosed() {
		return ErrClosed
	}

	capacity := policy.Burst * tokenScale
	costMicro := cost * tokenScale

	entry, exists := sh.entries[key]
	if !exists {
		if len(sh.entries) >= s.maxEntriesPerShard {
			if !s.evictOnInsertLocked(sh, now) {
				return nil
			}
		}
		tokens := capacity - costMicro
		if tokens < 0 {
			tokens = 0
		}
		sh.entries[key] = &bucketEntry{
			tokens:     tokens,
			lastRefill: now,
			lastSeen:   now,
		}
		return nil
	}

	refillEntry(entry, now, capacity, policy)
	entry.lastSeen = now
	entry.tokens -= costMicro
	if entry.tokens < 0 {
		entry.tokens = 0
	}
	return nil
}

// Close detiene la goroutine de limpieza y espera a que finalice (sin leaks).
func (s *MemoryStore) Close() error {
	s.closeOnce.Do(func() {
		s.closedMu.Lock()
		s.closed = true
		s.closedMu.Unlock()
		s.cancel()
		s.wg.Wait()
	})
	return nil
}

func (s *MemoryStore) isClosed() bool {
	s.closedMu.RLock()
	closed := s.closed
	s.closedMu.RUnlock()
	return closed
}

func (s *MemoryStore) cleanupLoop(interval time.Duration) {
	defer s.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			now := s.clock.Now()
			for i := range s.shards {
				if s.ctx.Err() != nil {
					return
				}
				sh := &s.shards[i]
				sh.mu.Lock()
				s.evictExpiredShardLocked(sh, now)
				sh.mu.Unlock()
			}
		}
	}
}

// evictExpiredShardLocked elimina todas las entradas cuyo TTL haya expirado en background.
func (s *MemoryStore) evictExpiredShardLocked(sh *shard, now time.Time) {
	var evicted int64
	for k, e := range sh.entries {
		if now.Sub(e.lastSeen) >= s.ttl {
			delete(sh.entries, k)
			evicted++
		}
	}
	if evicted > 0 && s.metrics != nil {
		s.metrics.IncEvicted(evicted)
	}
}

// evictOnInsertLocked aplica muestreo acotado O(1) cuando un shard alcanza maxEntriesPerShard:
//  1. Elimina entradas expiradas encontradas en la muestra.
//  2. Si aún no hay espacio, desaloja la entrada NO bloqueada (tokens >= tokenScale) más antigua.
//  3. Si todas las entradas muestreadas están activamente bloqueadas, devuelve false para
//     no borrar bloqueos vigentes (evita cache thrashing bypass).
func (s *MemoryStore) evictOnInsertLocked(sh *shard, now time.Time) bool {
	var (
		evicted       int64
		candidateKey  string
		candidateTime time.Time
		hasCandidate  bool
		sampled       int
	)

	for k, e := range sh.entries {
		if now.Sub(e.lastSeen) >= s.ttl {
			delete(sh.entries, k)
			evicted++
		} else if e.tokens >= tokenScale {
			if !hasCandidate || e.lastSeen.Before(candidateTime) {
				candidateKey = k
				candidateTime = e.lastSeen
				hasCandidate = true
			}
		}
		sampled++
		if sampled >= maxEvictSample {
			break
		}
	}

	freed := len(sh.entries) < s.maxEntriesPerShard
	if !freed && hasCandidate {
		delete(sh.entries, candidateKey)
		evicted++
		freed = true
	}

	if evicted > 0 && s.metrics != nil {
		s.metrics.IncEvicted(evicted)
	}
	return freed
}

// refillEntry recarga el bucket usando aritmética entera de 128 bits (bits.Mul64/Div64),
// preservando el reloj monotónico y evitando overflow ante elapsed muy grandes o relojes
// que retroceden (NTP/clock skew).
func refillEntry(entry *bucketEntry, now time.Time, capacity int64, policy BucketPolicy) {
	elapsed := now.Sub(entry.lastRefill)
	if elapsed <= 0 {
		// Reloj retrocedió o no avanzó: no restar tokens ni romper monotonicidad.
		return
	}

	missing := capacity - entry.tokens
	if missing <= 0 {
		entry.lastRefill = now
		return
	}

	num := uint64(policy.Rate) * uint64(tokenScale)
	p := uint64(policy.Period)

	hi, lo := bits.Mul64(uint64(elapsed), num)
	if hi >= p {
		// El tiempo transcurrido supera ampliamente lo representable o llena el bucket.
		entry.tokens = capacity
		entry.lastRefill = now
		return
	}

	added, _ := bits.Div64(hi, lo, p)
	if added >= uint64(missing) {
		entry.tokens = capacity
		entry.lastRefill = now
		return
	}

	if added > 0 {
		entry.tokens += int64(added)
		// Avanzar lastRefill solo por el tiempo efectivamente convertido en microtokens
		// para evitar pérdida fraccional bajo sondeos muy frecuentes.
		cHi, cLo := bits.Mul64(added, p)
		consumedNs, _ := bits.Div64(cHi, cLo, num)
		entry.lastRefill = entry.lastRefill.Add(time.Duration(consumedNs))
	}
}

// ceilDuration calcula ceil(deficitMicro * period / (rate * tokenScale)) sin overflow.
func ceilDuration(deficitMicro int64, period time.Duration, rate int64) time.Duration {
	if deficitMicro <= 0 {
		return 0
	}
	num := uint64(rate) * uint64(tokenScale)
	hi, lo := bits.Mul64(uint64(deficitMicro), uint64(period))
	if hi >= num {
		return time.Duration(math.MaxInt64)
	}
	q, r := bits.Div64(hi, lo, num)
	if r > 0 {
		q++
	}
	if q > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(q)
}
