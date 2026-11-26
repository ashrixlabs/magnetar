package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

type slowReader struct {
	r     io.Reader
	delay time.Duration
}

func (s *slowReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if n > 0 {
		time.Sleep(s.delay)
	}
	return n, err
}

func TestInterruptedUpload() {
	client := NewAPIClient()

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)

	go func() {
		file, _ := os.Open("cmd/streaming-client/testdata/large-file.bin")
		defer file.Close()

		info, _ := file.Stat()

		slow := &slowReader{r: file, delay: 50 * time.Millisecond}

		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost:8080/upload", slow)

		req.ContentLength = info.Size()
		req.Header.Set("Content-Type", "application/octet-stream")

		resp, err := client.httpClient.Do(req)
		if err != nil {
			errCh <- err
			return
		}
		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return
		}
		log.Println(string(body))
		// io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != http.StatusCreated {
			errCh <- fmt.Errorf("upload failed: %d", resp.StatusCode)
			return
		}
		errCh <- nil

	}()

	time.Sleep(500 * time.Millisecond)
	fmt.Println(">>>Cancelling mid-upload")
	cancel()

	err := <-errCh

	fmt.Printf("Uploaded ended with error: %v\n", err)

	if err == nil {
		log.Fatalf("FAIL: expected upload to fail but suceeded")
	}

	if !errors.Is(err, context.Canceled) {
		fmt.Printf("Got error (also OK): %v\n", err)
		fmt.Println("This still means cancel worked client saw the disconnect")
	} else {
		fmt.Println("Pass: client correctly saw context canceled")
	}
}
