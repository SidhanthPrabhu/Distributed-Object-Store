package main

import (
	"net/http"
	"os"
	"time"

	"course-distributed-object-store/internal/common"
)

func main() {
	client := &http.Client{
		Timeout:       2 * time.Second,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: common.NoRedirect,
	}
	resp, err := client.Get("http://127.0.0.1:8000/health/live")
	if err != nil {
		os.Exit(1)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		os.Exit(1)
	}
}
