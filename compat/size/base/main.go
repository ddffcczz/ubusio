// Command base stands for an existing Go daemon: net, encoding/json, fmt and
// context without ubusio. compat/size compares it with the program "full".
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

func main() {
	var mu sync.Mutex
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", os.Args[0])
	mu.Lock()
	defer mu.Unlock()
	if err != nil {
		b, _ := json.Marshal(map[string]any{"error": strings.ToUpper(err.Error())})
		fmt.Println(string(b))
		return
	}
	c.Close()
}
