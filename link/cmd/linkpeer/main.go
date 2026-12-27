package main

import (
	"context"
	"os"

	"github.com/the-protobuf-project/runtime-go/link/internal/peer"
)

func main() {
	os.Exit(peer.Run(context.Background(), os.Args[1:], os.Stdin, os.Stdout))
}
