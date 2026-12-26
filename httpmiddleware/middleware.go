package httpmiddleware

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/aruiz3122004/tokenbucket/tokenbucket"
)

const genericDeniedBody = `{"error":"too many requests, please try again later"}`

// RateLimiter es la interfaz mínima que consume el middleware HTTP.
type RateLimiter interface {
	Reserve(ctx context.Context, key string) (tokenbucket.Decision, error)
}

// KeyFunc extrae la clave de rate limiting a partir de la petición HTTP.
type KeyFunc func(r *http.Request) (string, error)

// Options configura el middleware de rate limiting HTTP.
type Options struct {
	// Limiter es obligatorio.
	Limiter RateLimiter
	// KeyFunc define cómo derivar la clave (por defecto usa RemoteAddr sin confiar en X-Forwarded-For).
	KeyFunc KeyFunc
	// OnDenied permite personalizar la respuesta 429; por defecto devuelve JSON genérico sin filtrar cuentas.
	OnDenied http.HandlerFunc
	// OnStoreError permite registrar errores del store sin inundar la respuesta HTTP.
	OnStoreError func(r *http.Request, err error)
	// OnKeyError permite registrar errores de extracción o validación de clave
	// (ErrEmptyKey, ErrKeyTooLong) sin contaminar las alertas de infraestructura del store.
	OnKeyError func(r *http.Request, err error)
}

// New valida opciones y devuelve un middleware estándar func(http.Handler) http.Handler.
func New(opts Options) (func(http.Handler) http.Handler, error) {
	if opts.Limiter == nil {
		return nil, errors.New("httpmiddleware: Limiter must not be nil")
	}

	keyFn := opts.KeyFunc
	if keyFn == nil {
		defaultExtractor, _ := NewIPExtractor()
		keyFn = func(r *http.Request) (string, error) {
			return defaultExtractor.Extract(r), nil
		}
	}

	onDenied := opts.OnDenied
	if onDenied == nil {
		onDenied = defaultDeniedHandler
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key, err := keyFn(r)
			if err != nil {
				if opts.OnKeyError != nil {
					opts.OnKeyError(r, err)
				}
				onDenied(w, r)
				return
			}

			decision, err := opts.Limiter.Reserve(r.Context(), key)
			if err != nil {
				if errors.Is(err, tokenbucket.ErrEmptyKey) || errors.Is(err, tokenbucket.ErrKeyTooLong) {
					if opts.OnKeyError != nil {
						opts.OnKeyError(r, err)
					}
					onDenied(w, r)
					return
				}
				if opts.OnStoreError != nil {
					opts.OnStoreError(r, err)
				}
				if decision.Allowed {
					// Política FailOpen: prioriza disponibilidad con estado degradado.
					next.ServeHTTP(w, r)
					return
				}
				// Política FailClosed: prioriza contención sin filtrar detalles internos.
				setRateLimitHeaders(w.Header(), decision)
				onDenied(w, r)
				return
			}

			setRateLimitHeaders(w.Header(), decision)
			if !decision.Allowed {
				onDenied(w, r)
				return
			}

			next.ServeHTTP(w, r)
		})
	}, nil
}

func defaultDeniedHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(genericDeniedBody))
}

func setRateLimitHeaders(h http.Header, d tokenbucket.Decision) {
	if d.Limit > 0 {
		h.Set("RateLimit-Limit", strconv.FormatInt(d.Limit, 10))
	}
	remaining := d.Remaining
	if remaining < 0 {
		remaining = 0
	}
	h.Set("RateLimit-Remaining", strconv.FormatInt(remaining, 10))
	if d.ResetAfter > 0 {
		h.Set("RateLimit-Reset", strconv.FormatInt(ceilSeconds(d.ResetAfter), 10))
	}
	if !d.Allowed && d.RetryAfter > 0 {
		h.Set("Retry-After", strconv.FormatInt(ceilSeconds(d.RetryAfter), 10))
	}
}

// ceilSeconds redondea una duración hacia arriba a segundos enteros (mínimo 1 si d > 0)
// para evitar que el cliente reintente antes de tiempo y vuelva a recibir 429.
func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	secs := (d + time.Second - 1) / time.Second
	if secs < 1 {
		return 1
	}
	return int64(secs)
}
