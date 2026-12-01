package ubusio_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ddffcczz/ubusio"
	"github.com/ddffcczz/ubusio/blobmsg"
)

func Example_call() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := ubusio.Dial(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	info, err := conn.Call(ctx, "system", "board", nil)
	if err != nil {
		log.Fatal(err)
	}
	model, _ := info.String("model")
	fmt.Println("model:", model)

	// Decoding into a struct: strict (duplicate keys are errors) and with
	// explicit integer widths.
	var board struct {
		Model   string `blobmsg:"model"`
		Release struct {
			Version string `blobmsg:"version"`
		} `blobmsg:"release"`
	}
	if err := blobmsg.Decode(info, &board, blobmsg.MapOptions{}); err != nil {
		log.Fatal(err)
	}
	fmt.Println(board.Release.Version)
}

func Example_objects() {
	ctx := context.Background()
	conn, err := ubusio.Dial(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	objs, err := conn.Objects(ctx, "network.interface.*")
	if err != nil {
		log.Fatal(err)
	}
	for _, o := range objs {
		fmt.Printf("%s @%08x\n", o.Path, o.ID)
		for _, m := range o.Signature {
			fmt.Println("  ", m.Name, m.Args)
		}
	}
}

func Example_server() {
	ctx := context.Background()
	conn, err := ubusio.Dial(ctx, ubusio.WithReconnect(nil))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	_, err = conn.AddObject(ctx, "demo", []ubusio.Method{
		{
			Name: "hello",
			Args: []ubusio.ArgSignature{{Name: "name", Type: blobmsg.TypeString}},
			Handler: func(ctx context.Context, req *ubusio.Request) error {
				name, ok := req.Args.String("name")
				if !ok {
					return ubusio.StatusInvalidArgument
				}
				return req.Reply(map[string]any{"message": "hello " + name})
			},
		},
		{
			// A deferred reply, completed from another goroutine.
			Name: "slow",
			Handler: func(ctx context.Context, req *ubusio.Request) error {
				req.Defer()
				go func() {
					time.Sleep(time.Second)
					req.Reply(map[string]any{"done": true})
					req.Complete(nil)
				}()
				return nil
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	select {} // serve until killed; try: ubus call demo hello '{"name":"x"}'
}

func Example_events() {
	ctx := context.Background()
	conn, err := ubusio.Dial(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	l, err := conn.Listen(ctx, func(ev ubusio.Event) {
		m, err := ev.Data.Map()
		fmt.Println(ev.Type, m, err)
	}, "network.interface", "demo.*")
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()

	if err := conn.Send(ctx, "demo.started", map[string]any{"pid": 1}); err != nil {
		log.Fatal(err)
	}
}

func Example_subscribe() {
	ctx := context.Background()
	conn, err := ubusio.Dial(ctx, ubusio.WithReconnect(nil))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	sub, err := conn.NewSubscriber(ctx, func(ctx context.Context, n *ubusio.Request) error {
		fmt.Println("notification", n.Method, n.Args.MapLastWins())
		return nil
	}, ubusio.OnTargetRemoved(func(id uint32, path string) {
		fmt.Println("gone:", path)
	}))
	if err != nil {
		log.Fatal(err)
	}
	// Watch does not require the object to exist yet and follows it
	// across restarts of its owner and reconnects.
	if err := sub.Watch(ctx, "hostapd.wlan0"); err != nil {
		log.Fatal(err)
	}
}

func Example_notify() {
	ctx := context.Background()
	conn, err := ubusio.Dial(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	obj, err := conn.AddObject(ctx, "demo.notifier", nil, ubusio.OnSubscribers(func(active bool) {
		fmt.Println("subscribers present:", active)
	}))
	if err != nil {
		log.Fatal(err)
	}
	if obj.HasSubscribers() {
		obj.Notify(ctx, "changed", map[string]any{"value": 42})
	}
}
