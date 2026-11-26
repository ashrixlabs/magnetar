package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"time"
)

type UploadResult struct {
	Size int64 `json:"size"`
	Checksum string `json:"checksum"`
}

func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	const maxUploadSize = 150 << 20

	io.Pipe()

	r.Body = http.MaxBytesReader(
		w,
		r.Body,
		maxUploadSize,
	)
	file, err := os.CreateTemp("", "magnetar-*")
	if err != nil {
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}
	defer os.Remove(file.Name())
	defer file.Close()

	hash := sha256.New()

	written, err := io.Copy(
		// file,
		io.MultiWriter(file, hash),
		r.Body,
	)
	if err != nil {
		var maxBytesErr *http.MaxBytesError

		if errors.As(err, &maxBytesErr){
			http.Error(w, "upload too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "upload failed", http.StatusBadRequest)
		return
	}
	// data, _ := os.ReadFile(file.Name())
	// sum := sha256.Sum256(data)
	// checksum := hex.EncodeToString(sum[:])
	result := UploadResult{
		Size: written,
		// Checksum: checksum,
		Checksum: hex.EncodeToString(hash.Sum(nil)),
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		return
	}
}

func printMem(label string) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	fmt.Printf("[%s] Alloc = %.2fMB | Sys = %.2fMB | NumGC=%d\n", label, float64(m.Alloc)/1024/1024, float64(m.Sys)/1024/1024, m.NumGC)
}

func main() {
	go func() {
		for {
			printMem("server")
			time.Sleep(2 * time.Second)
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /upload", uploadHandler)

	server := &http.Server{
		Addr: ":8080",
		Handler: mux,
		ReadHeaderTimeout: 5 * 1e9,
	}

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		panic(err)
	}
}
