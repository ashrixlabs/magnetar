package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	// "sync"
	"time"
)

type APIClient struct {
	httpClient *http.Client
}

func NewAPIClient() *APIClient {
	transport := http.DefaultTransport.(*http.Transport).Clone()

	transport.MaxIdleConns = 100
	transport.MaxIdleConnsPerHost = 10
	transport.MaxConnsPerHost = 20
	transport.IdleConnTimeout = 80 * time.Second

	client := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}
	return &APIClient{httpClient: client}
}

func (c *APIClient) Upload(ctx context.Context, url, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	info, _ := file.Stat()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, file)
	if err != nil {
		return err
	}

	req.ContentLength = info.Size()
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	log.Println(string(body))
	// io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("upload failed: %d", resp.StatusCode)
	}
	return nil
}

func main() {
	// client := NewAPIClient()

	// ctx, cancel := context.WithTimeout(
	// 	context.Background(),
	// 	10*time.Second,
	// )
	// defer cancel()

	// start := time.Now()

	// var wg sync.WaitGroup

	// errCh := make(chan error, 5)

	// for i := 0; i < 5; i++ {
	// 	wg.Add(1)
	// 	go func(n int) {
	// 		defer wg.Done()
	// 		if err := client.Upload(ctx, "http://localhost:8080/upload", "cmd/streaming-client/testdata/large-file.bin"); err != nil {
	// 			log.Fatal(err)
	// 			errCh <- err
	// 			return
	// 		}
	// 	}(i)
	// }
	// wg.Wait()
	// close(errCh)

	// fmt.Printf("5 uploads in %v\n", time.Since(start))
	// for err := range errCh {
	// 	log.Println("error:", err)
	// }
	TestInterruptedUpload()
}
