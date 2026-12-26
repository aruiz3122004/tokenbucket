package httpmiddleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aruiz3122004/tokenbucket/tokenbucket"
)

type mockLimiter struct {
	fn func(ctx context.Context, key string) (tokenbucket.Decision, error)
}

func (m *mockLimiter) Reserve(ctx context.Context, key string) (tokenbucket.Decision, error) {
	return m.fn(ctx, key)
}

func TestMiddlewareAllowedAndDeniedHeaders(t *testing.T) {
	allowed := true
	retry := 200 * time.Millisecond
	mw, err := New(Options{
		Limiter: &mockLimiter{
			fn: func(context.Context, string) (tokenbucket.Decision, error) {
				if allowed {
					return tokenbucket.Decision{
						Allowed:    true,
						Limit:      5,
						Remaining:  4,
						ResetAfter: 1200 * time.Millisecond,
					}, nil
				}
				return tokenbucket.Decision{
					Allowed:    false,
					Limit:      5,
					Remaining:  0,
					RetryAfter: retry,
					ResetAfter: 2500 * time.Millisecond,
				}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Solicitud permitida.
	req := httptest.NewRequest(http.MethodPost, "/login", nil)
	req.RemoteAddr = "198.51.100.10:12345"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Header().Get("RateLimit-Limit") != "5" || rec.Header().Get("RateLimit-Remaining") != "4" {
		t.Fatalf("unexpected headers: %v", rec.Header())
	}
	if rec.Header().Get("RateLimit-Reset") != "2" {
		t.Fatalf("expected RateLimit-Reset=2 (ceil 1.2s), got %q", rec.Header().Get("RateLimit-Reset"))
	}

	// Solicitud denegada con Retry-After = 200ms -> ceil a "1".
	allowed = false
	retry = 200 * time.Millisecond
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("expected Retry-After=1, got %q", rec.Header().Get("Retry-After"))
	}
	if strings.Contains(strings.ToLower(rec.Body.String()), "user") || strings.Contains(strings.ToLower(rec.Body.String()), "account") {
		t.Fatalf("429 body must not leak account info: %s", rec.Body.String())
	}

	// Retry-After = 1.2s -> ceil a "2".
	retry = 1200 * time.Millisecond
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("expected Retry-After=2, got %q", rec.Header().Get("Retry-After"))
	}
}

func TestIPExtractorSpoofingPrevention(t *testing.T) {
	// Sin proxies confiables: debe ignorar X-Forwarded-For.
	untrusted, err := NewIPExtractor()
	if err != nil {
		t.Fatalf("NewIPExtractor error = %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/login", nil)
	req.RemoteAddr = "203.0.113.5:54321"
	req.Header.Set("X-Forwarded-For", "198.51.100.99")
	if got := untrusted.Extract(req); got != "203.0.113.5" {
		t.Fatalf("expected RemoteAddr 203.0.113.5, got %q", got)
	}

	// Con proxy confiable 10.0.0.0/8: lee de derecha a izquierda saltando proxies confiables.
	trusted, err := NewIPExtractor("10.0.0.0/8", "127.0.0.1/32")
	if err != nil {
		t.Fatalf("NewIPExtractor error = %v", err)
	}
	req2 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req2.RemoteAddr = "10.0.0.2:443"
	req2.Header.Set("X-Forwarded-For", "1.2.3.4, 198.51.100.42, 10.0.0.1")
	if got := trusted.Extract(req2); got != "198.51.100.42" {
		t.Fatalf("expected first untrusted IP from right 198.51.100.42, got %q", got)
	}

	// Si el peer directo NO está en la lista de proxies confiables, ignora X-Forwarded-For.
	req3 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req3.RemoteAddr = "203.0.113.7:8080"
	req3.Header.Set("X-Forwarded-For", "198.51.100.42")
	if got := trusted.Extract(req3); got != "203.0.113.7" {
		t.Fatalf("expected RemoteAddr 203.0.113.7, got %q", got)
	}
}

func TestMiddlewareStoreErrorFailOpenAndClosed(t *testing.T) {
	var errSeen bool
	failOpenMW, err := New(Options{
		Limiter: &mockLimiter{
			fn: func(context.Context, string) (tokenbucket.Decision, error) {
				return tokenbucket.Decision{Allowed: true, Degraded: true}, errors.New("timeout")
			},
		},
		OnStoreError: func(*http.Request, error) { errSeen = true },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	rec := httptest.NewRecorder()
	failOpenMW(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/login", nil))
	if rec.Code != http.StatusOK || !errSeen {
		t.Fatalf("FailOpen expected 200 and callback invoked, got code=%d errSeen=%v", rec.Code, errSeen)
	}

	failClosedMW, err := New(Options{
		Limiter: &mockLimiter{
			fn: func(context.Context, string) (tokenbucket.Decision, error) {
				return tokenbucket.Decision{Allowed: false, Limit: 5, RetryAfter: time.Second}, errors.New("timeout")
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	rec = httptest.NewRecorder()
	failClosedMW(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/login", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("FailClosed expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("expected Retry-After=1, got %q", rec.Header().Get("Retry-After"))
	}
}

func TestIPExtractorMultipleXFFHeaders(t *testing.T) {
	trusted, err := NewIPExtractor("10.0.0.0/8")
	if err != nil {
		t.Fatalf("NewIPExtractor error = %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/login", nil)
	req.RemoteAddr = "10.0.0.5:443"
	// Cliente inyecta cabecera falsa; reverse proxy añade segunda cabecera real.
	req.Header.Add("X-Forwarded-For", "198.51.100.1")
	req.Header.Add("X-Forwarded-For", "203.0.113.42")

	if got := trusted.Extract(req); got != "203.0.113.42" {
		t.Fatalf("expected 203.0.113.42 from rightmost X-Forwarded-For header, got %q", got)
	}
}

func TestIPExtractorIPv6PrefixAndZone(t *testing.T) {
	ext, err := NewIPExtractor()
	if err != nil {
		t.Fatalf("NewIPExtractor error = %v", err)
	}

	req1 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req1.RemoteAddr = "[2001:db8:1:2::1]:1234"
	req2 := httptest.NewRequest(http.MethodPost, "/login", nil)
	req2.RemoteAddr = "[2001:db8:1:2::9999]:5678"

	k1 := ext.Extract(req1)
	k2 := ext.Extract(req2)
	if k1 != "2001:db8:1:2::/64" || k1 != k2 {
		t.Fatalf("expected both IPv6 addresses to collapse to 2001:db8:1:2::/64, got %q and %q", k1, k2)
	}

	reqZone := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqZone.RemoteAddr = "[fe80::1%eth0]:1234"
	if got := ext.Extract(reqZone); got != "fe80::/64" {
		t.Fatalf("expected fe80::/64 after stripping zone, got %q", got)
	}
}

func TestMiddlewareCacheControlAndKeyErrorIsolation(t *testing.T) {
	var storeErrCalled, keyErrCalled bool
	mw, err := New(Options{
		Limiter: &mockLimiter{
			fn: func(context.Context, string) (tokenbucket.Decision, error) {
				return tokenbucket.Decision{}, tokenbucket.ErrKeyTooLong
			},
		},
		OnStoreError: func(*http.Request, error) { storeErrCalled = true },
		OnKeyError:   func(*http.Request, error) { keyErrCalled = true },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	rec := httptest.NewRecorder()
	mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/login", nil))

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected Cache-Control: no-store on 429, got %q", rec.Header().Get("Cache-Control"))
	}
	if !keyErrCalled {
		t.Fatal("expected OnKeyError to be called for ErrKeyTooLong")
	}
	if storeErrCalled {
		t.Fatal("OnStoreError must not be called for key validation errors")
	}

	// También verificar error retornado por KeyFunc.
	storeErrCalled, keyErrCalled = false, false
	mw2, err := New(Options{
		Limiter: &mockLimiter{
			fn: func(context.Context, string) (tokenbucket.Decision, error) {
				return tokenbucket.Decision{Allowed: true}, nil
			},
		},
		KeyFunc:      func(*http.Request) (string, error) { return "", errors.New("bad key") },
		OnStoreError: func(*http.Request, error) { storeErrCalled = true },
		OnKeyError:   func(*http.Request, error) { keyErrCalled = true },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	rec = httptest.NewRecorder()
	mw2(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/login", nil))
	if !keyErrCalled || storeErrCalled {
		t.Fatalf("KeyFunc error must trigger OnKeyError only (key=%v store=%v)", keyErrCalled, storeErrCalled)
	}
}
