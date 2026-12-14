package main

import (
	"os"

	"course-distributed-object-store/internal/common"
)

func main() {
	os.Exit(common.RunLogsCLI(os.Args[1:], os.Stdout, os.Stderr))
}
