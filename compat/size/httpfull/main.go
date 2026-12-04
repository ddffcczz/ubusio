// Command httpfull is httpbase plus a ubusio connection and one call.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/ddffcczz/ubusio"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

func main() {
	var mu sync.Mutex
	if len(os.Args) > 5 {
		_ = http.ListenAndServe(os.Args[1], nil)
	}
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
	uc, err := ubusio.Dial(ctx)
	if err == nil {
		t, _ := uc.Call(ctx, "system", "board", nil)
		fmt.Println(t)
		uc.Close()
	}
}
