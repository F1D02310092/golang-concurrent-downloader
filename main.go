package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func DownloadFile(url, destDir string) error {
	filename := filepath.Base(url)
	downloadedPath := filepath.Join(destDir, filename)

	fmt.Println("Downloading: ", url)
	startTime := time.Now()

	// GET request
	response, err := http.Get(url)
	if err != nil {

		return fmt.Errorf("Error 2: %s\n", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {

		return fmt.Errorf("Bad Status %s\n", response.Status)
	}

	// Create File
	output, err := os.Create(downloadedPath)
	if err != nil {
		return fmt.Errorf("Error 1: %s\n", err)
	}
	defer output.Close()

	// Isi file
	_, err = io.Copy(output, response.Body)
	if err != nil {
		return fmt.Errorf("Error 3: %s\n", err)
	}

	fmt.Printf("Time downloading: %s %s\n", filename, time.Since(startTime))

	return nil
}

func SequentialDownload(urls []string, destDir string) error {
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("Error 1: %s", err)
	}

	startTime := time.Now()

	for _, url := range urls {
		if err := DownloadFile(url, destDir); err != nil {
			fmt.Printf("Error downloading: %s\n%s", url, err)
			continue
		}
	}

	fmt.Printf("Time downloading: %s\n", time.Since(startTime))
	return nil
}

type Result struct {
	URL      string
	Filename string
	Size     int64
	Duration time.Duration
	Error    error
}

func ConcurrentDownload(urls []string, destDir string, maxConcurrent int) error {
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("Error 1: %s", err)
	}

	result := make(chan Result)
	var wg = sync.WaitGroup{}
	limiter := make(chan struct{}, maxConcurrent)

	for _, url := range urls {
		wg.Add(1)

		go func(url string) {
			defer wg.Done()

			limiter <- struct{}{}
			defer func() {
				<-limiter
			}()

			filename := filepath.Base(url)
			downloadedPath := filepath.Join(destDir, filename)

			fmt.Println("Downloading: ", url)
			startTime := time.Now()

			// GET request
			response, err := http.Get(url)
			if err != nil {
				result <- Result{URL: url, Error: err}
				return
			}
			defer response.Body.Close()

			if response.StatusCode != http.StatusOK {
				result <- Result{URL: url, Error: fmt.Errorf("bad status: %s", response.Status)}
				return
			}

			// Create File
			output, err := os.Create(downloadedPath)
			if err != nil {
				result <- Result{URL: url, Error: err}
				return
			}
			defer output.Close()

			// Isi file
			size, err := io.Copy(output, response.Body)
			if err != nil {
				result <- Result{URL: url, Error: err}
				return
			}

			fmt.Printf("Time downloading: %s %s\n", filename, time.Since(startTime))
			result <- Result{URL: url, Filename: filename, Size: size, Duration: time.Since(startTime), Error: nil}

		}(url)
	}

	go func() {
		wg.Wait()
		close(result)
	}()

	var errors []error

	// result tadi adalah channel
	// jadi harus di-receive di sini, agar tidak deadlock
	for result := range result {
		if result.Error != nil {
			fmt.Println("Error: ", result.Error.Error())
			errors = append(errors, result.Error)
		} else {
			fmt.Println("Downloading", result.URL)
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("%s", errors)
	}

	return nil
}

func main() {
	// url := "https://www.w3.org/WAI/ER/tests/xhtml/testfiles/resources/pdf/dummy.pdf"
	urls := []string{
		"https://speed.hetzner.de/1MB.bin",
		"https://proof.ovh.net/files/1Mb.dat",
		"https://samplelib.com/lib/preview/png/sample-boat-400x300.png",
	}

	// Single Download
	// err := DownloadFile(url, "./")
	// if err != nil {
	// 	fmt.Println(err)
	// } else {
	// 	fmt.Println("Done downloading")
	// }

	// Sequential Downlaod

	// err := SequentialDownload(urls, "./")
	// if err != nil {
	// 	fmt.Println("ERROR")
	// }

	// Concurrent Download
	err := ConcurrentDownload(urls, "./", 3)
	if err != nil {
		fmt.Println("Error", err)
	}
}
