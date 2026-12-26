package tokenbucket

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBurstExhaustionAndPartialRefill(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Rate = 1
	cfg.Period = 2 * time.Second // 1 token cada 2s
	cfg.Burst = 3
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	key := "user:1"

	// Ráfaga exacta igual a burst (3 tokens).
	for i := int64(1); i <= 3; i++ {
		d, err := lim.Reserve(ctx, key)
		if err != nil {
			t.Fatalf("Reserve %d error = %v", i, err)
		}
		if !d.Allowed {
			t.Fatalf("Reserve %d expected Allowed=true", i)
		}
		wantRem := cfg.Burst - i
		if d.Remaining != wantRem {
			t.Fatalf("Reserve %d Remaining=%d, want %d", i, d.Remaining, wantRem)
		}
	}

	// 4ta solicitud debe ser denegada con RetryAfter exacto de 2s.
	d, err := lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve 4 error = %v", err)
	}
	if d.Allowed {
		t.Fatal("Reserve 4 expected Allowed=false")
	}
	if d.Remaining != 0 {
		t.Fatalf("Reserve 4 Remaining=%d, want 0", d.Remaining)
	}
	if d.RetryAfter != 2*time.Second {
		t.Fatalf("Reserve 4 RetryAfter=%s, want 2s", d.RetryAfter)
	}

	// Recarga parcial (1.2s): aún no alcanza 1 token entero; faltan 800ms.
	clk.Advance(1200 * time.Millisecond)
	d, err = lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve after 1.2s error = %v", err)
	}
	if d.Allowed {
		t.Fatal("expected Allowed=false after partial refill")
	}
	if d.RetryAfter != 800*time.Millisecond {
		t.Fatalf("RetryAfter=%s, want 800ms", d.RetryAfter)
	}

	// Completar los 800ms restantes: ahora sí debe permitir 1 token.
	clk.Advance(800 * time.Millisecond)
	d, err = lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve after 2s error = %v", err)
	}
	if !d.Allowed || d.Remaining != 0 {
		t.Fatalf("expected Allowed=true Remaining=0, got %+v", d)
	}

	snap := lim.MetricsSnapshot()
	if snap.Allowed != 4 || snap.Denied != 2 {
		t.Fatalf("unexpected metrics snapshot: %+v", snap)
	}
}

func TestClockSkewAndHugeForwardJump(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Rate = 1
	cfg.Period = time.Second
	cfg.Burst = 5
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	key := "skew-key"

	// Agotar 5 tokens.
	for i := 0; i < 5; i++ {
		if ok, err := lim.Allow(ctx, key); err != nil || !ok {
			t.Fatalf("Allow %d got ok=%v err=%v", i, ok, err)
		}
	}

	// Reloj retrocede 5 minutos (NTP skew): no debe permitir ni entrar en pánico ni restar más.
	clk.Advance(-5 * time.Minute)
	d, err := lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve after backward skew error = %v", err)
	}
	if d.Allowed {
		t.Fatal("expected Allowed=false after backward clock jump")
	}

	// Salto gigante hacia adelante (+10 años): no debe desbordar int64 y debe capear en Burst.
	clk.Advance(10 * 365 * 24 * time.Hour)
	d, err = lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve after huge forward jump error = %v", err)
	}
	if !d.Allowed || d.Remaining != cfg.Burst-1 {
		t.Fatalf("expected Allowed=true Remaining=%d, got %+v", cfg.Burst-1, d)
	}
}

func TestRapidPollingNoRefillStarvation(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Rate = 1
	cfg.Period = time.Second
	cfg.Burst = 1
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	key := "poll-key"

	// Consumir el único token.
	if ok, err := lim.Allow(ctx, key); err != nil || !ok {
		t.Fatalf("initial Allow failed: ok=%v err=%v", ok, err)
	}

	// 10 sondeos cada 100ms deben acumular exactamente 1 token al completar 1s.
	for i := 0; i < 9; i++ {
		clk.Advance(100 * time.Millisecond)
		if ok, err := lim.Allow(ctx, key); err != nil || ok {
			t.Fatalf("poll %d expected denied, got ok=%v err=%v", i, ok, err)
		}
	}
	clk.Advance(100 * time.Millisecond)
	if ok, err := lim.Allow(ctx, key); err != nil || !ok {
		t.Fatalf("final poll expected allowed, got ok=%v err=%v", ok, err)
	}
}

func TestReserveNPenalty(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Rate = 1
	cfg.Period = time.Minute
	cfg.Burst = 5
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	d, err := lim.ReserveN(ctx, "acct", 3)
	if err != nil || !d.Allowed || d.Remaining != 2 {
		t.Fatalf("ReserveN(3) got %+v err=%v", d, err)
	}
	d, err = lim.ReserveN(ctx, "acct", 3)
	if err != nil || d.Allowed {
		t.Fatalf("second ReserveN(3) expected denied, got %+v err=%v", d, err)
	}
	if _, err := lim.ReserveN(ctx, "acct", 0); !errors.Is(err, ErrInvalidCost) {
		t.Fatalf("expected ErrInvalidCost for cost=0, got %v", err)
	}
	if _, err := lim.ReserveN(ctx, "acct", 6); !errors.Is(err, ErrInvalidCost) {
		t.Fatalf("expected ErrInvalidCost for cost>burst, got %v", err)
	}
}

func TestConfigValidationErrors(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		field  string
	}{
		{"zero rate", func(c *Config) { c.Rate = 0 }, "Rate"},
		{"excessive burst", func(c *Config) { c.Burst = MaxBurst + 1 }, "Burst"},
		{"non power of two shards", func(c *Config) { c.Shards = 12 }, "Shards"},
		{"too small ttl", func(c *Config) { c.TTL = 100 * time.Millisecond }, "TTL"},
		{"negative timeout", func(c *Config) { c.StoreTimeout = -time.Second }, "StoreTimeout"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			_, err := New(cfg)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected errors.Is(ErrInvalidConfig), got %v", err)
			}
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) {
				t.Fatalf("expected errors.As(*ConfigError), got %T", err)
			}
			if cfgErr.Field != tc.field {
				t.Fatalf("ConfigError.Field=%q, want %q", cfgErr.Field, tc.field)
			}
		})
	}
}

func TestKeyValidationAndCanonicalization(t *testing.T) {
	k1 := CompositeKey("192.0.2.10", "  Alice@Example.COM ")
	k2 := CompositeKey("192.0.2.10", "alice@example.com")
	if k1 != k2 {
		t.Fatalf("expected normalized keys to match: %s vs %s", k1, k2)
	}
	if len(k1) != 64 {
		t.Fatalf("expected SHA-256 hex length 64, got %d", len(k1))
	}

	// Evita colisión por delimitadores.
	if HashKey("a:b", "c") == HashKey("a", "b:c") {
		t.Fatal("length-prefixed HashKey must not collide on delimiter variations")
	}

	cfg := DefaultConfig()
	cfg.MaxKeyLength = 16
	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	if _, err := lim.Allow(context.Background(), ""); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if _, err := lim.Allow(context.Background(), strings.Repeat("a", 17)); !errors.Is(err, ErrKeyTooLong) {
		t.Fatalf("expected ErrKeyTooLong, got %v", err)
	}
}

func TestTTLEvictionAndMaxEntriesBound(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Shards = 4
	cfg.TTL = time.Second
	cfg.CleanupInterval = 20 * time.Millisecond
	cfg.MaxEntries = 8
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	// Insertar más claves que MaxEntries para forzar evicción por capacidad.
	for i := 0; i < 40; i++ {
		if _, err := lim.Allow(ctx, fmt.Sprintf("flood-key-%d", i)); err != nil {
			t.Fatalf("Allow error = %v", err)
		}
	}

	// Avanzar reloj más allá del TTL y esperar un ciclo de limpieza en background.
	clk.Advance(2 * time.Second)
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if lim.MetricsSnapshot().Evicted >= 40 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	snap := lim.MetricsSnapshot()
	if snap.Evicted < 40 {
		t.Fatalf("expected at least 40 evicted entries, got %d", snap.Evicted)
	}
}

func TestClosePreventsGoroutineLeakAndRejectsCalls(t *testing.T) {
	before := runtime.NumGoroutine()

	cfg := DefaultConfig()
	cfg.CleanupInterval = 10 * time.Millisecond
	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if err := lim.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if _, err := lim.Allow(context.Background(), "after-close"); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close(), got %v", err)
	}

	// Permitir que el scheduler recoja la goroutine recién terminada.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutine leak detected: before=%d after=%d", before, after)
	}
}

type stubStore struct {
	takeFn func(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) (Decision, error)
}

func (s *stubStore) Take(ctx context.Context, key string, cost int64, now time.Time, policy BucketPolicy) (Decision, error) {
	return s.takeFn(ctx, key, cost, now, policy)
}

func (s *stubStore) Close() error { return nil }

func TestStoreFailureModesAndTimeout(t *testing.T) {
	t.Run("FailClosed", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.FailureMode = FailClosed
		cfg.Store = &stubStore{
			takeFn: func(context.Context, string, int64, time.Time, BucketPolicy) (Decision, error) {
				return Decision{}, errors.New("redis unavailable")
			},
		}
		lim, err := New(cfg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		defer lim.Close()

		d, err := lim.Reserve(context.Background(), "k")
		if !errors.Is(err, ErrStoreFailure) {
			t.Fatalf("expected ErrStoreFailure, got %v", err)
		}
		if d.Allowed {
			t.Fatal("FailClosed must deny on store error")
		}
		if lim.MetricsSnapshot().StoreErrors != 1 {
			t.Fatalf("expected StoreErrors=1, got %d", lim.MetricsSnapshot().StoreErrors)
		}
	})

	t.Run("FailOpenAndTimeout", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.FailureMode = FailOpen
		cfg.StoreTimeout = 20 * time.Millisecond
		cfg.Store = &stubStore{
			takeFn: func(ctx context.Context, _ string, _ int64, _ time.Time, _ BucketPolicy) (Decision, error) {
				select {
				case <-ctx.Done():
					return Decision{}, ctx.Err()
				case <-time.After(time.Second):
					return Decision{Allowed: true}, nil
				}
			},
		}
		lim, err := New(cfg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		defer lim.Close()

		start := time.Now()
		d, err := lim.Reserve(context.Background(), "k")
		elapsed := time.Since(start)
		if elapsed > 300*time.Millisecond {
			t.Fatalf("StoreTimeout not enforced, took %s", elapsed)
		}
		if !errors.Is(err, ErrStoreFailure) {
			t.Fatalf("expected ErrStoreFailure, got %v", err)
		}
		if !d.Allowed || !d.Degraded {
			t.Fatalf("FailOpen must return Allowed=true and Degraded=true, got %+v", d)
		}
	})
}

func TestConcurrentHotAndColdKeys(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Rate = 500
	cfg.Period = time.Second
	cfg.Burst = 500
	cfg.Shards = 32
	cfg.TTL = time.Second
	cfg.CleanupInterval = 10 * time.Millisecond
	cfg.MaxEntries = 2000

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	var wg sync.WaitGroup
	ctx := context.Background()
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				var key string
				if i%2 == 0 {
					key = "hot-key"
				} else {
					key = fmt.Sprintf("cold-%d-%d", id, i)
				}
				if _, err := lim.Allow(ctx, key); err != nil {
					t.Errorf("Allow error: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestCacheThrashingDoesNotEvictBlockedKey(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Shards = 1
	cfg.MaxEntries = 4
	cfg.Rate = 1
	cfg.Period = time.Minute
	cfg.Burst = 2
	cfg.TTL = 10 * time.Minute
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	victim := "victim-key"
	// Agotar el bucket de la víctima hasta tokens == 0.
	for i := 0; i < 2; i++ {
		if ok, err := lim.Allow(ctx, victim); err != nil || !ok {
			t.Fatalf("victim Allow %d failed: ok=%v err=%v", i, ok, err)
		}
	}
	if ok, err := lim.Allow(ctx, victim); err != nil || ok {
		t.Fatalf("expected victim to be blocked, got ok=%v err=%v", ok, err)
	}

	// Llenar las 3 ranuras restantes y también bloquearlas.
	for i := 0; i < 3; i++ {
		k := fmt.Sprintf("blocker-%d", i)
		_, _ = lim.Allow(ctx, k)
		_, _ = lim.Allow(ctx, k)
	}

	// Intentar provocar cache thrashing con claves nuevas.
	for i := 0; i < 50; i++ {
		d, err := lim.Reserve(ctx, fmt.Sprintf("flood-%d", i))
		if err != nil {
			t.Fatalf("flood Reserve error = %v", err)
		}
		if d.Allowed {
			t.Fatalf("expected flood key %d to be rejected under saturation", i)
		}
	}

	// La víctima debe seguir bloqueada (no reseteada a burst completo).
	if ok, err := lim.Allow(ctx, victim); err != nil || ok {
		t.Fatalf("victim block was bypassed via cache thrashing: ok=%v err=%v", ok, err)
	}
}

func TestPenalizeDrainsRemainingAndPreservesMetrics(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := DefaultConfig()
	cfg.Rate = 1
	cfg.Period = time.Minute
	cfg.Burst = 3
	cfg.Clock = clk

	lim, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	ctx := context.Background()
	key := "login:acct"

	// Consumir 2 tokens: queda Remaining = 1.
	for i := 0; i < 2; i++ {
		d, err := lim.Reserve(ctx, key)
		if err != nil || !d.Allowed {
			t.Fatalf("Reserve %d failed: %+v err=%v", i, d, err)
		}
	}

	// Penalizar con costo 2 cuando solo queda 1: debe drenar hasta 0 y NO incrementar Denied.
	if err := lim.Penalize(ctx, key, 2); err != nil {
		t.Fatalf("Penalize() error = %v", err)
	}
	snap := lim.MetricsSnapshot()
	if snap.Allowed != 2 || snap.Denied != 0 {
		t.Fatalf("Penalize must not affect Allowed/Denied counters, got %+v", snap)
	}

	// El siguiente intento debe ser denegado (no quedó el token residual).
	d, err := lim.Reserve(ctx, key)
	if err != nil {
		t.Fatalf("Reserve after Penalize error = %v", err)
	}
	if d.Allowed || d.Remaining != 0 {
		t.Fatalf("expected denied with Remaining=0 after Penalize, got %+v", d)
	}
}

func TestNewMemoryStoreValidation(t *testing.T) {
	cases := []struct {
		name            string
		shards          int
		ttl             time.Duration
		cleanupInterval time.Duration
		maxEntries      int
		field           string
	}{
		{"zero shards", 0, time.Second, time.Second, 10, "Shards"},
		{"non power of two shards", 10, time.Second, time.Second, 10, "Shards"},
		{"too small ttl", 4, 0, time.Second, 10, "TTL"},
		{"zero cleanup", 4, time.Second, 0, 10, "CleanupInterval"},
		{"zero maxEntries", 4, time.Second, time.Second, 0, "MaxEntries"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ms, err := NewMemoryStore(tc.shards, tc.ttl, tc.cleanupInterval, tc.maxEntries, nil, nil)
			if ms != nil {
				_ = ms.Close()
				t.Fatalf("expected nil store for %s", tc.name)
			}
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) || cfgErr.Field != tc.field {
				t.Fatalf("expected ConfigError on field %q, got %v", tc.field, err)
			}
		})
	}
}

func TestWrappedErrClosedAndCanceledContext(t *testing.T) {
	t.Run("WrappedErrClosedUnderFailOpen", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.FailureMode = FailOpen
		cfg.Store = &stubStore{
			takeFn: func(context.Context, string, int64, time.Time, BucketPolicy) (Decision, error) {
				return Decision{}, fmt.Errorf("backend shut down: %w", ErrClosed)
			},
		}
		lim, err := New(cfg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		defer lim.Close()

		d, err := lim.Reserve(context.Background(), "k")
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed, got %v", err)
		}
		if d.Allowed {
			t.Fatal("wrapped ErrClosed must not fail open")
		}
	})

	t.Run("CanceledContextDoesNotConsumeToken", func(t *testing.T) {
		clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		cfg := DefaultConfig()
		cfg.Burst = 1
		cfg.Rate = 1
		cfg.Period = time.Minute
		cfg.Clock = clk

		lim, err := New(cfg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		defer lim.Close()

		canceled, cancel := context.WithCancel(context.Background())
		cancel()

		if _, err := lim.Reserve(canceled, "ctx-key"); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		// El único token debe seguir disponible para una petición válida.
		d, err := lim.Reserve(context.Background(), "ctx-key")
		if err != nil || !d.Allowed {
			t.Fatalf("expected token to remain unconsumed, got %+v err=%v", d, err)
		}
	})
}

func BenchmarkAllowParallel(b *testing.B) {
	cfg := DefaultConfig()
	cfg.Rate = 10_000
	cfg.Period = time.Second
	cfg.Burst = 1000
	cfg.Shards = 64

	lim, err := New(cfg)
	if err != nil {
		b.Fatalf("New() error = %v", err)
	}
	defer lim.Close()

	keys := make([]string, 256)
	for i := range keys {
		keys[i] = fmt.Sprintf("client-key-%d", i)
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = lim.Allow(ctx, keys[i&255])
			i++
		}
	})
}
