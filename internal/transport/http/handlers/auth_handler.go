package handlers

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/transport/http/auth"
	"golang.org/x/time/rate"
)



const cookieName = "magnetar_session"

type AuthConfig struct {
	Hash          string        // from ResolveAdminHash
	IdleTimeout   time.Duration // default 30m
	MaxLifetime   time.Duration // default 12h
	SecureCookies bool          // false only for plain-http local development

	// ClientIPHeader, e.g. "X-Forwarded-For", is read ONLY when set; set it
	// only behind a reverse proxy you control. The rightmost entry is used.
	ClientIPHeader string
}

type AuthHandler struct {
	cfg      AuthConfig
	log      *slog.Logger
	sessions *auth.Store
	loginSem chan struct{} // argon2 uses ~64 MiB per verification: bound concurrency

	mu       sync.Mutex
	limiters map[string]*ipLimiter
}

type ipLimiter struct {
	l    *rate.Limiter
	seen time.Time
}


func NewAuthHandler(cfg AuthConfig, log *slog.Logger) (*AuthHandler, error) {
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 30 * time.Minute
	}
	if cfg.MaxLifetime <= 0 {
		cfg.MaxLifetime = 12 * time.Hour
	}
	if log == nil {
		log = slog.Default()
	}
	return &AuthHandler{
		cfg:      cfg,
		log:      log,
		sessions: auth.NewStore(cfg.IdleTimeout, cfg.MaxLifetime),
		loginSem: make(chan struct{}, 2),
		limiters: map[string]*ipLimiter{},
	}, nil
}

// Run reaps expired sessions and idle limiter entries until ctx ends.
func (h *AuthHandler) Run(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.sessions.Reap()
			h.mu.Lock()
			for ip, l := range h.limiters {
				if time.Since(l.seen) > 10*time.Minute {
					delete(h.limiters, ip)
				}
			}
			h.mu.Unlock()
		}
	}
}

func (h *AuthHandler) allow(ip string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	l, ok := h.limiters[ip]
	if !ok {
		l = &ipLimiter{l: rate.NewLimiter(rate.Every(2*time.Second), 5)} // burst of 5, then 1 per 2s
		h.limiters[ip] = l
	}
	l.seen = time.Now()
	return l.l.Allow()
}

func (h *AuthHandler) clientIP(r *http.Request) string {
	if hdr := h.cfg.ClientIPHeader; hdr != "" {
		if v := r.Header.Get(hdr); v != "" {
			parts := strings.Split(v, ",")
			return strings.TrimSpace(parts[len(parts)-1])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (h *AuthHandler) setCookie(w http.ResponseWriter, token string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: cookieName, Value: token, Path: "/", MaxAge: maxAge,
		HttpOnly: true, Secure: h.cfg.SecureCookies, SameSite: http.SameSiteLaxMode,
	})
}

func (h *AuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	ip := h.clientIP(r)
	if !h.allow(ip) {
		w.Header().Set("Retry-After", "2")
		writeJSON(w, http.StatusTooManyRequests,  errBody("too many attempts"))
		return
	}
	select {
	case h.loginSem <- struct{}{}:
		defer func() { <-h.loginSem }()
	default:
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errBody("server busy, retry shortly"))
		return
	}

	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil || len(body.Password) > 1024 {
		writeJSON(w, http.StatusBadRequest, errBody("invalid request"))
		return
	}
	if !auth.VerifyPassword(h.cfg.Hash, body.Password) {
		h.log.Warn("login failed", "remote", ip) // never log the password
		writeJSON(w, http.StatusUnauthorized, errBody("invalid credentials"))
		return
	}

	if c, err := r.Cookie(cookieName); err == nil { // always issue a fresh token
		h.sessions.Delete(c.Value)
	}

	token, sess, err := h.sessions.Create()
	if err != nil {
		h.log.Error("create session", "error", err)
		writeJSON(w, http.StatusInternalServerError, errBody("internal error"))
		return
	}
	h.setCookie(w, token, int(h.cfg.MaxLifetime.Seconds()))
	w.Header().Set("Cache-Control", "no-store")
	h.log.Info("login succeeded", "remote", ip)
	writeJSON(w, http.StatusOK, map[string]any{
		"csrf_token": sess.CSRF,
		"expires_at": sess.Created.Add(h.cfg.MaxLifetime),
	})
}

func (h *AuthHandler) Logout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(cookieName); err == nil {
		h.sessions.Delete(c.Value)
	}
	h.setCookie(w, "", -1)
	w.WriteHeader(http.StatusNoContent)
}

// Me returns the current session's CSRF token, so a reloaded UI can recover it.
func (h *AuthHandler) Me(w http.ResponseWriter, r *http.Request) {
	sess, ok := SessionFrom(r.Context())
	if !ok {
		writeJSON(w, http.StatusUnauthorized, errBody("unauthorized"))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"csrf_token": sess.CSRF,
		"expires_at": sess.Created.Add(h.cfg.MaxLifetime),
	})
}

type sessionKey struct{}

func SessionFrom(ctx context.Context) (auth.Session, bool) {
	s, ok := ctx.Value(sessionKey{}).(auth.Session)
	return s, ok
}

// Require admits only requests with a valid session; unsafe methods also need the CSRF header.
func (h *AuthHandler) Require(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie(cookieName)
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, errBody("unauthorized"))
			return
		}
		sess, ok := h.sessions.Get(c.Value)
		if !ok {
			h.setCookie(w, "", -1)
			writeJSON(w, http.StatusUnauthorized, errBody("unauthorized"))
			return
		}
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
		default:
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-CSRF-Token")), []byte(sess.CSRF)) != 1 {
				writeJSON(w, http.StatusForbidden, errBody("invalid csrf token"))
				return
			}
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, sess)))
	})
}

func errBody(msg string) map[string]string { return map[string]string{"error": msg} }
