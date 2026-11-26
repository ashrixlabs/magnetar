// package main

// import (
// 	"bytes"
// 	"fmt"
// 	"io"
// 	"os"
// 	"time"
// )

// const (
// 	filePath = "output_100mb.bin"
// 	totalSize = 100 * 1024 * 1024
// 	chunkSize = 1 * 1024 * 1024
// )

// func main(){
// 	file, err := os.Create(filePath)

// 	if err != nil {
// 		fmt.Fprintf(os.Stderr, "failed to create file: %v\n", err)
// 		os.Exit(1)
// 	}

// 	chunk := bytes.Repeat([]byte("A"), chunkSize)

// 	writeStart := time.Now()
// 	written, writeErr := io.CopyBuffer(file, io.LimitReader(&infiniteReader{pattern: chunk}, totalSize), make([]byte, chunkSize))
// 	writeDuration := time.Since(writeStart)
// 	if writeErr != nil {
// 		_ = file.Close()
// 		fmt.Fprintf(os.Stderr, "failed to write data after %d bytes: %v\n", written, writeErr)
// 		os.Exit(1)
// 	}
// 	syncStart := time.Now()
// 	syncErr := file.Sync()
// 	syncDuration := time.Since(syncStart)
// 	if syncErr != nil {
// 		_ = file.Close()
// 		fmt.Fprintf(os.Stderr, "failed to sync file: %v\n", syncErr)
// 		os.Exit(1)
// 	}

// 	if closeErr := file.Close(); closeErr != nil {
// 		fmt.Fprintf(os.Stderr, "failed to close file: %v\n", closeErr)
// 		os.Exit(1)
// 	}
// 	fmt.Printf("Wrote %d bytes in %v\n", written, writeDuration)
// 	fmt.Printf("Sync completed in %v\n", syncDuration)
// }


// type infiniteReader struct {
// 	pattern []byte
// 	offset int
// }

// func (r *infiniteReader) Read(p []byte) (int, error) {
// 	if len(r.pattern) == 0 {
// 		return 0, io.EOF
// 	}
// 	n := copy(p, r.pattern[r.offset:])
// 	r.offset = (r.offset + n) % len(r.pattern)
// 	return n, nil
// }




package main

import (
	"fmt"
	"os"
	"time"
)

func main() {
	const (
		fileName = "benchmark.dat"
		fileSize = 100 * 1024 * 1024 // 100 MiB
		chunkSize = 1024 * 1024      // 1 MiB
	)

	file, err := os.Create(fileName)
	if err != nil {
		panic(err)
	}

	data := make([]byte, chunkSize)

	// Measure write duration.
	writeStart := time.Now()

	var written int64

	for written < fileSize {
		n, err := file.Write(data)
		if err != nil {
			panic(err)
		}
		written += int64(n)
	}

	writeDuration := time.Since(writeStart)

	// Measure synchronization duration.
	syncStart := time.Now()

	if err := file.Sync(); err != nil {
		panic(err)
	}

	syncDuration := time.Since(syncStart)

	// Close the file and check the error.
	if err := file.Close(); err != nil {
		panic(err)
	}

	// Record measurements.
	fmt.Printf("File: %s\n", fileName)
	fmt.Printf("Bytes written: %d\n", written)
	fmt.Printf("Write duration: %s\n", writeDuration)
	fmt.Printf("Sync duration: %s\n", syncDuration)
	fmt.Printf("Total duration: %s\n",
		writeDuration+syncDuration)
}
