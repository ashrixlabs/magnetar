package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	// "github.com/ashrixlabs/magnetar/internal/document"
	// httptransport "github.com/ashrixlabs/magnetar/internal/transport/http"
)

func main() {
	// Initialize infrastructure deps
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Construct the repository
	// repo := document.FakeRepository{
	// 	Documents: map[string]document.Document{},
	// }

	// // Construct the application service
	// service := document.NewService(&repo)

	// // Construct http handlers
	// documentHandler := httptransport.NewDocumentHandler(service)

	// // Construct the router
	// router := httptransport.NewRouter(documentHandler)

	// Wrap the router with middleware

	// handler := httptransport.Chain(
	// 	router,
	// 	httptransport.RecoveryMiddleware,
	// 	httptransport.RequestIDMiddleware,
	// 	httptransport.LoggingMiddleware,
	// )
	// Start the http server

	server := &http.Server{
		Addr: ":8080",
		// Handler: handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)

	go func() {
		log.Println("HTTP server listening on :8080")
		serverErrors <- server.ListenAndServe()
	}()

	signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM, syscall.SIGKILL)

	defer stop()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-signalCtx.Done():
		log.Println("Shutdown signal received")

		shutdownCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("Graceful shutdown failed: %v", err)
			if closeErr := server.Close(); closeErr != nil {
				log.Printf("forced close failed:%v", closeErr)
			}
		}
	}

}
