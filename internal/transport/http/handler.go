package httptransport

// import (
// 	"encoding/json"
// 	"errors"
// 	"net/http"

// 	"github.com/ashrixlabs/magnetar/internal/document"
// )

// type DocumentHandler struct {
// 	service *document.Service
// }

// func NewDocumentHandler(service *document.Service) *DocumentHandler {
// 	return &DocumentHandler{
// 		service: service,
// 	}
// }


// type createDocumentRequest struct {
// 	Filename string `json:"filename"`
// 	ContentType string `json:"content_type"`
// 	Size int64 `json:"size"`
// }


// func (h *DocumentHandler) Create(w http.ResponseWriter, r *http.Request) {
// 	var req createDocumentRequest
// 	decoder := json.NewDecoder(r.Body)
// 	decoder.DisallowUnknownFields()

// 	if err := decoder.Decode(&req); err != nil {
// 		http.Error(w, "invalid request", http.StatusBadRequest)
// 		return
// 	}
// 	doc := document.Document{
// 		Filename: req.Filename,
// 		ContentType: req.ContentType,
// 		Size: req.Size,
// 	}
// 	if err := h.service.Register(r.Context(), doc); err != nil {
// 		if errors.Is(err, document.ErrInvalidDocument){
// 			http.Error(w, "invalid document", http.StatusUnprocessableEntity)
// 			return
// 		}
// 		http.Error(w, "internal server error", http.StatusInternalServerError)
// 		return
// 	}

// 	w.WriteHeader(http.StatusCreated)
// }


// func (h *DocumentHandler) Get(w http.ResponseWriter, r *http.Request) {
// 	id := r.PathValue("id")
// 	doc, err := h.service.Get(r.Context(), id)
// 	if err != nil {
// 		if errors.Is(err, document.ErrNotFound){
// 			http.Error(w, "document not found", http.StatusNotFound)
// 			return
// 		}
// 		http.Error(w, "internal server error", http.StatusInternalServerError)
// 		return
// 	}
// 	w.Header().Set("Content-Type", "application/json")
// 	if err := json.NewEncoder(w).Encode(doc); err != nil {
// 		// Log the failure, do not attempt another HTTP response
// 		return
// 	}
// }
