// Command minicall is the smallest useful ubusio client: connect, call one
// method, print the reply. It exists to measure what the library adds to
// a Go program (docs/size.md).
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/ddffcczz/ubusio"
)

func main() {
	ctx := context.Background()
	c, err := ubusio.Dial(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()
	t, err := c.Call(ctx, "system", "board", nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(t)
}
