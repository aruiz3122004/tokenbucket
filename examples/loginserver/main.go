package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/aruiz3122004/tokenbucket/httpmiddleware"
	"github.com/aruiz3122004/tokenbucket/tokenbucket"
)

type loginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

func main() {
	// Capa 1 (suave): middleware HTTP por IP confiable para evitar saturación.
	ipCfg := tokenbucket.DefaultConfig()
	ipCfg.Rate = 20
	ipCfg.Period = time.Minute
	ipCfg.Burst = 20
	ipLimiter, err := tokenbucket.New(ipCfg)
	if err != nil {
		log.Fatalf("error inicializando ip limiter: %v", err)
	}
	defer func() {
		if err := ipLimiter.Close(); err != nil {
			log.Printf("error cerrando ip limiter: %v", err)
		}
	}()

	// Capa 2 (estricta): por clave compuesta IP + email normalizado (SHA-256).
	loginCfg := tokenbucket.DefaultConfig()
	loginCfg.Rate = 5
	loginCfg.Period = time.Minute
	loginCfg.Burst = 5
	loginLimiter, err := tokenbucket.New(loginCfg)
	if err != nil {
		log.Fatalf("error inicializando login limiter: %v", err)
	}
	defer func() {
		if err := loginLimiter.Close(); err != nil {
			log.Printf("error cerrando login limiter: %v", err)
		}
	}()

	// Sin proxies confiables por defecto: ignora X-Forwarded-For salvo que configures tus CIDRs.
	ipExtractor, err := httpmiddleware.NewIPExtractor()
	if err != nil {
		log.Fatalf("error inicializando IP extractor: %v", err)
	}

	mw, err := httpmiddleware.New(httpmiddleware.Options{
		Limiter: ipLimiter,
		KeyFunc: func(r *http.Request) (string, error) {
			return ipExtractor.Extract(r), nil
		},
		OnStoreError: func(r *http.Request, err error) {
			log.Printf("rate limiter store error en %s: %v", r.URL.Path, err)
		},
	})
	if err != nil {
		log.Fatalf("error inicializando middleware: %v", err)
	}

	// Usuarios ficticios solo para demostración.
	users := map[string]string{
		"demo@ejemplo.com": "secreto-seguro",
	}

	mux := http.NewServeMux()
	mux.Handle("/login", mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		var req loginRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
			return
		}

		ip := ipExtractor.Extract(r)
		key := tokenbucket.CompositeKey(ip, req.Email)

		decision, err := loginLimiter.Reserve(r.Context(), key)
		if err != nil && !decision.Allowed {
			log.Printf("login limiter error: %v", err)
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many requests, please try again later"})
			return
		}
		if !decision.Allowed {
			secs := int64((decision.RetryAfter + time.Second - 1) / time.Second)
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many requests, please try again later"})
			return
		}

		// Verificación de credenciales.
		expectedPass, ok := users[tokenbucket.NormalizeIdentifier(req.Email)]
		if !ok || expectedPass != req.Password {
			// Penalización adicional solo tras fallo de credenciales (drena hasta 0 sin afectar métricas de admisión).
			_ = loginLimiter.Penalize(r.Context(), key, 2)
			// Mismo mensaje 401 exista o no la cuenta (evita enumeración de usuarios).
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid credentials"})
			return
		}

		writeJSON(w, http.StatusOK, map[string]string{"status": "authenticated"})
	})))

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("servidor de ejemplo escuchando en http://localhost%s/login", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("error en servidor HTTP: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
