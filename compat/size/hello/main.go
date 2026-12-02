// Command hello is the floor: the Go runtime and os only.
package main

import "os"

func main() { os.Stdout.WriteString("hello\n") }
