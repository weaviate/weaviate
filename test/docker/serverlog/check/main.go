//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

// Command check reads a Weaviate node's log on stdin and fails if it holds a
// panic or a data race. Its argument is the node's name. test/run.sh pipes the
// logs of its docker compose servers into it.
package main

import (
	"bufio"
	"fmt"
	"io"
	"os"

	"github.com/weaviate/weaviate/test/docker/serverlog"
)

func main() {
	if err := check(os.Stdin); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func check(r io.Reader) error {
	log := bufio.NewReader(r)
	// docker compose prints nothing and exits with 0 for a missing container.
	if _, err := log.Peek(1); err != nil {
		return fmt.Errorf("cannot read log: %w", err)
	}
	return serverlog.Check(log)
}
