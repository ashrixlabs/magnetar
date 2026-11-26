package httptransport

// import (
// 	"context"
// 	"net/http/httptest"
// 	"testing"
// 	"time"

// 	"github.com/ashrixlabs/magnetar/internal/document"
// )
// func TestHandler(t *testing.T){
// 	// Repo And Service
// 	repo := document.FakeRepository{
// 		Documents: map[string]document.Document{
// 			"doc-1": {
// 				ID: "doc-1",
// 				Filename: "doc-1",
// 			},
// 		},
// 	}
// 	service := document.NewService(&repo)
// 	handler := NewDocumentHandler(service)
// 	router := NewRouter(handler)

// 	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(5*time.Second))
// 	time.Sleep(5*time.Second)
// 	defer cancel()

// 	request := httptest.NewRequestWithContext(ctx, "GET", "/v1/documents/doc-1", nil)

// 	// response
// 	response := httptest.NewRecorder()
// 	router.ServeHTTP(response, request)

// 	if response.Code == 200 {
// 		t.Fatalf("Expected %d; got: %d", 500, response.Code)
// 	}
// }