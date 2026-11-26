package httptransport

// import "net/http"

// func NewRouter(documentHandler *DocumentHandler) http.Handler {
// 	mux := http.NewServeMux()

// 	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
// 		w.WriteHeader(http.StatusOK)
// 		w.Write([]byte(`{"status":"ok"}`))
// 	})

// 	mux.HandleFunc("POST /v1/documents", documentHandler.Create)
// 	mux.HandleFunc("GET /v1/documents/{id}", documentHandler.Get)

// 	return mux
// }

