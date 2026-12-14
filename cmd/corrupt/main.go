package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/google/uuid"

	"course-distributed-object-store/internal/worker"
)

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("corrupt", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: corrupt [--help] object_id chunk_id")
		fmt.Fprintln(stderr, "Flip a byte in one chunk of a disposable local worker for the course demo.")
	}
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return 2
	}
	objectID, err := uuid.Parse(fs.Arg(0))
	if err != nil {
		fmt.Fprintf(stderr, "corrupt: invalid object_id: %v\n", err)
		return 2
	}
	chunkID, err := uuid.Parse(fs.Arg(1))
	if err != nil {
		fmt.Fprintf(stderr, "corrupt: invalid chunk_id: %v\n", err)
		return 2
	}
	if os.Getenv("OBJECT_STORE_ALLOW_FAULT_INJECTION") != "1" {
		fmt.Fprintln(stderr, "corrupt: Set OBJECT_STORE_ALLOW_FAULT_INJECTION=1 for a disposable worker")
		return 2
	}
	cfg, err := worker.WorkerConfigFromEnv()
	if err != nil {
		fmt.Fprintf(stderr, "corrupt: %v\n", err)
		return 2
	}
	result, err := worker.CorruptChunk(cfg, objectID, chunkID)
	if err != nil {
		fmt.Fprintf(stderr, "corrupt: %v\n", err)
		return 2
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		fmt.Fprintf(stderr, "corrupt: %v\n", err)
		return 2
	}
	fmt.Fprintln(stdout, string(encoded))
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
