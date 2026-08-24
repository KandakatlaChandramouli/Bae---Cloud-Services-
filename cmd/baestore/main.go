package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: baestore <node-id> <port>")
		os.Exit(1)
	}

	nodeID := os.Args[1]
	port, _ := strconv.Atoi(os.Args[2])
	dataDir := filepath.Join("data/distributed_storage", nodeID)
	_ = os.MkdirAll(dataDir, 0755)

	http.HandleFunc("/v1/storage/", func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/storage/"), "/")
		if len(parts) < 2 {
			http.Error(w, "Invalid path", 400)
			return
		}
		bucket := parts[0]
		key := strings.Join(parts[1:], "/")
		targetPath := filepath.Join(dataDir, bucket, key)

		switch r.Method {
		case http.MethodPut:
			_ = os.MkdirAll(filepath.Dir(targetPath), 0755)
			f, err := os.Create(targetPath)
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			defer f.Close()
			_, _ = io.Copy(f, r.Body)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			f, err := os.Open(targetPath)
			if err != nil {
				http.Error(w, "Not found", 404)
				return
			}
			defer f.Close()
			_, _ = io.Copy(w, f)

		default:
			http.Error(w, "Method not allowed", 405)
		}
	})

	fmt.Printf("[%s] baestore peer running on :%d\n", nodeID, port)
	if err := http.ListenAndServe(fmt.Sprintf("0.0.0.0:%d", port), nil); err != nil {
		fmt.Printf("Storage error: %v\n", err)
	}
}
