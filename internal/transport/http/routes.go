package http

import "net/http"



type Router struct {
	mux     *http.ServeMux
	require func(http.Handler) http.Handler
}

func NewRouter(require func(http.Handler) http.Handler) *Router {
	r := &Router{mux: http.NewServeMux(), require: require}

	// Unknown paths need a session too, so unauthenticated callers cannot probe which routes exist.
	r.mux.Handle("/", require(http.NotFoundHandler()))
	return r
}

// Handle registers a route that requires a session.
func (r *Router) Handle(pattern string, h http.Handler)          { r.mux.Handle(pattern, r.require(h)) }
func (r *Router) HandleFunc(pattern string, f http.HandlerFunc)  { r.Handle(pattern, f) }

// HandlePublic is the explicit opt-out: login, health, static login page.
func (r *Router) HandlePublic(pattern string, h http.Handler) { r.mux.Handle(pattern, h) }

func (r *Router) Handler() http.Handler { return r.mux }

