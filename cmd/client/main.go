package main

import (
	"os"

	"course-distributed-object-store/internal/client"
)

func main() {
	os.Exit(client.Run(os.Args[1:], nil, os.Stdout, os.Stderr))
}
