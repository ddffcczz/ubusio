//go:build compat

// Compatibility tests against a real ubusd, the ubus command line tool
// and a C peer built on libubus. They are driven by compat/run.sh, which
// provides the binaries through environment variables:
//
//	UBUSIO_UBUSD  path to ubusd
//	UBUSIO_UBUS   path to the ubus CLI
//	UBUSIO_PEER   path to the compat/peer.c binary
//	UBUSIO_ACL_USER  optional: unprivileged user for the ACL test
//	                 (requires running as root)
package ubusio_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio"
	"github.com/ddffcczz/ubusio/blobmsg"
)

type bench struct {
	t      *testing.T
	dir    string
	sock   string
	aclDir string
	ubusd  *exec.Cmd
	peer   *exec.Cmd
}

func newBench(t *testing.T, acl string) *bench {
	t.Helper()
	if os.Getenv("UBUSIO_SOCKET") == "" && os.Getenv("UBUSIO_UBUSD") == "" {
		t.Skip("neither UBUSIO_UBUSD nor UBUSIO_SOCKET set (see compat/README.md)")
	}
	if os.Getenv("UBUSIO_UBUS") == "" {
		t.Skip("UBUSIO_UBUS not set (see compat/README.md)")
	}
	dir, err := os.MkdirTemp("", "ubusio-compat")
	if err != nil {
		t.Fatal(err)
	}
	os.Chmod(dir, 0o755)
	b := &bench{t: t, dir: dir, sock: filepath.Join(dir, "ubus.sock")}
	if acl != "" {
		b.aclDir = filepath.Join(dir, "acl.d")
		os.Mkdir(b.aclDir, 0o755)
		if err := os.WriteFile(filepath.Join(b.aclDir, "test.json"), []byte(acl), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(b.stop)
	if sock := os.Getenv("UBUSIO_SOCKET"); sock != "" {
		// An already running private ubusd (never the system one).
		if acl != "" {
			t.Skip("needs a private ubusd started by the test (UBUSIO_UBUSD)")
		}
		b.sock = sock
	} else {
		b.startUbusd()
	}
	b.startPeer()
	return b
}

// needPeer skips tests that need the libubus peer when none is given.
func (b *bench) needPeer() {
	b.t.Helper()
	if os.Getenv("UBUSIO_PEER") == "" {
		b.t.Skip("SKIP: needs the libubus peer (UBUSIO_PEER, built from compat/peer.c)")
	}
}

func (b *bench) startUbusd() {
	b.t.Helper()
	args := []string{"-s", b.sock}
	if b.aclDir != "" {
		args = append(args, "-A", b.aclDir)
	}
	b.ubusd = exec.Command(os.Getenv("UBUSIO_UBUSD"), args...)
	b.ubusd.Stderr = os.Stderr
	if err := b.ubusd.Start(); err != nil {
		b.t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if c, err := net.Dial("unix", b.sock); err == nil {
			c.Close()
			break
		}
		if time.Now().After(deadline) {
			b.t.Fatal("ubusd did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	os.Chmod(b.sock, 0o666)
}

func (b *bench) startPeer() {
	b.t.Helper()
	if os.Getenv("UBUSIO_PEER") == "" {
		return
	}
	b.peer = exec.Command(os.Getenv("UBUSIO_PEER"), b.sock)
	out, err := b.peer.StdoutPipe()
	if err != nil {
		b.t.Fatal(err)
	}
	b.peer.Stderr = os.Stderr
	if err := b.peer.Start(); err != nil {
		b.t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		b.t.Fatalf("peer not ready: %q %v", line, err)
	}
}

// killUbusd kills ubusd with SIGKILL (and the peer, which does not
// reconnect by itself).
func (b *bench) killUbusd() {
	if b.ubusd == nil {
		b.t.Skip("needs a private ubusd started by the test (UBUSIO_UBUSD)")
	}
	b.ubusd.Process.Signal(syscall.SIGKILL)
	b.ubusd.Wait()
	if b.peer != nil {
		b.peer.Process.Kill()
		b.peer.Wait()
		b.peer = nil
	}
	os.Remove(b.sock)
}

func (b *bench) stop() {
	if b.peer != nil {
		b.peer.Process.Kill()
		b.peer.Wait()
	}
	if b.ubusd != nil {
		b.ubusd.Process.Kill()
		b.ubusd.Wait()
	}
	os.RemoveAll(b.dir)
}

func (b *bench) dial(opts ...ubusio.Option) *ubusio.Conn {
	b.t.Helper()
	c, err := ubusio.Dial(ctx(b.t), append([]ubusio.Option{ubusio.WithSocketPath(b.sock)}, opts...)...)
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { c.Close() })
	return c
}

// cli runs the ubus command line tool and returns its stdout.
func (b *bench) cli(args ...string) (string, error) {
	full := append([]string{"-s", b.sock, "-t", "5"}, args...)
	out, err := exec.Command(os.Getenv("UBUSIO_UBUS"), full...).Output()
	return string(out), err
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestCompatCallC(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)

	args := blobmsg.Table{
		{Name: "s", Value: "text"},
		{Name: "i8", Value: int8(-5)},
		{Name: "i16", Value: int16(-300)},
		{Name: "i32", Value: int32(math.MinInt32)},
		{Name: "i64", Value: int64(math.MaxInt64)},
		{Name: "d", Value: 2.5},
		{Name: "t", Value: blobmsg.Table{{Name: "x", Value: blobmsg.Array{int32(1), "two", blobmsg.Table{}}}}},
		{Name: "empty", Value: ""},
		{Name: "u", Value: nil},
	}
	r, err := c.Call(cx, "compat.c", "echo", args)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r, args) {
		t.Fatalf("echo mismatch:\n got %#v\nwant %#v", r, args)
	}

	var got []int64
	err = c.CallEach(cx, "compat.c", "multi", nil, func(tb blobmsg.Table) error {
		v, _ := tb.Int("i")
		got = append(got, v)
		return nil
	})
	if err != nil || !reflect.DeepEqual(got, []int64{0, 1, 2}) {
		t.Fatalf("multi: %v %v", got, err)
	}

	if _, err := c.Call(cx, "compat.c", "multi", nil); !errors.Is(err, ubusio.ErrMultipleReplies) {
		t.Fatalf("Call on multi: %v", err)
	}
	if many, err := c.CallMany(cx, "compat.c", "multi", nil); err != nil || len(many) != 3 {
		t.Fatalf("CallMany: %v %v", many, err)
	}
	for code := 1; code <= 10; code++ {
		_, err := c.Call(cx, "compat.c", "status", map[string]any{"code": code})
		if !errors.Is(err, ubusio.Status(code)) {
			t.Fatalf("status %d: %v", code, err)
		}
	}
	if _, err := c.Call(cx, "compat.c", "nope", nil); !errors.Is(err, ubusio.StatusMethodNotFound) {
		t.Fatalf("unknown method: %v", err)
	}
	if _, err := c.Call(cx, "compat.missing", "echo", nil); !errors.Is(err, ubusio.StatusNotFound) {
		t.Fatalf("unknown object: %v", err)
	}
}

func TestCompatLargeMessages(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)

	// Replies close to the 1 MiB limit.
	n := ubusio.DefaultMaxMessageSize - 1024
	r, err := c.Call(cx, "compat.c", "big", map[string]any{"size": n})
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := r.String("s"); len(s) != n {
		t.Fatalf("big reply: %d bytes", len(s))
	}
	// Requests close to the limit pass through ubusd and the peer.
	payload := strings.Repeat("p", ubusio.DefaultMaxMessageSize-1024)
	r, err = c.Call(cx, "compat.c", "echo", map[string]any{"p": payload})
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := r.String("p"); s != payload {
		t.Fatal("large echo mismatch")
	}
	// Oversized requests are refused locally and the connection survives.
	big := strings.Repeat("p", ubusio.DefaultMaxMessageSize)
	if _, err := c.Call(cx, "compat.c", "echo", map[string]any{"p": big}); !errors.Is(err, ubusio.ErrMessageTooLarge) {
		t.Fatalf("oversized request: %v", err)
	}
	if _, err := c.CallMany(cx, "compat.c", "multi", nil); err != nil {
		t.Fatal(err)
	}

	// A reply too big for libubus never arrives (observed: the C peer
	// drops off the bus). The caller must end with an error, not hang.
	short, cancel := context.WithTimeout(cx, 3*time.Second)
	defer cancel()
	if _, err := c.Call(short, "compat.c", "big", map[string]any{"size": ubusio.DefaultMaxMessageSize + 16}); err == nil {
		t.Fatal("oversized reply succeeded")
	}
	// The Go connection is unaffected.
	if _, err := c.Objects(cx, ""); err != nil {
		t.Fatal(err)
	}
}

// TestCompatOversizeDropsClient documents the daemon behaviour the size
// check protects against: ubusd disconnects a client that sends a
// message above its limit.
func TestCompatOversizeDropsClient(t *testing.T) {
	b := newBench(t, "")
	nc, err := net.Dial("unix", b.sock)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	hello := make([]byte, 12)
	if _, err := nc.Read(hello); err != nil {
		t.Fatal(err)
	}
	n := ubusio.DefaultMaxMessageSize + 64
	frame := make([]byte, 12, 12+n)
	frame[1] = 3 // ping
	binary.BigEndian.PutUint32(frame[8:], uint32(4+n))
	frame = append(frame, make([]byte, n)...)
	nc.Write(frame)
	nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	_, err = nc.Read(buf)
	if err == nil {
		t.Fatal("ubusd kept the connection")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("ubusd neither replied nor closed")
	}
}

func TestCompatObjectsAndCLI(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)
	_, err := c.AddObject(cx, "compat.go", []ubusio.Method{{
		Name: "hello",
		Args: []ubusio.ArgSignature{{Name: "name", Type: blobmsg.TypeString}, {Name: "n", Type: blobmsg.TypeInt32}},
		Handler: func(ctx context.Context, r *ubusio.Request) error {
			name, _ := r.Args.String("name")
			return r.Reply(map[string]any{"greeting": "hello " + name, "ok": true})
		},
	}})
	if err != nil {
		t.Fatal(err)
	}

	out, err := b.cli("call", "compat.go", "hello", `{"name":"cli"}`)
	if err != nil {
		t.Fatalf("ubus call: %v", err)
	}
	var reply map[string]any
	if err := json.Unmarshal([]byte(out), &reply); err != nil {
		t.Fatalf("cli output %q: %v", out, err)
	}
	if reply["greeting"] != "hello cli" || reply["ok"] != true {
		t.Fatalf("cli reply %v", reply)
	}

	out, err = b.cli("-v", "list", "compat.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, `"hello":{"name":"String","n":"Integer"}`) {
		t.Fatalf("signature not shown: %q", out)
	}

	objs, err := c.Objects(cx, "compat.*")
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, o := range objs {
		paths = append(paths, o.Path)
	}
	if !reflect.DeepEqual(paths, []string{"compat.c", "compat.go"}) {
		t.Fatalf("objects %v", paths)
	}
	all, err := c.Objects(cx, "")
	if err != nil || len(all) < 2 {
		t.Fatalf("all objects: %v %v", all, err)
	}
	for _, o := range objs {
		if o.Path == "compat.c" {
			found := false
			for _, m := range o.Signature {
				if m.Name == "big" && len(m.Args) == 1 && m.Args[0] == (ubusio.ArgSignature{Name: "size", Type: blobmsg.TypeInt32}) {
					found = true
				}
			}
			if !found {
				t.Fatalf("C signature %+v", o.Signature)
			}
		}
	}
}

func TestCompatEvents(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)

	// CLI -> Go.
	got := make(chan ubusio.Event, 4)
	if _, err := c.Listen(cx, func(ev ubusio.Event) { got <- ev }, "compat.cli.*"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.cli("send", "compat.cli.x", `{"a":1}`); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-got:
		if v, _ := ev.Data.Int("a"); ev.Type != "compat.cli.x" || v != 1 {
			t.Fatalf("event %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("event from CLI not received")
	}

	// C peer -> Go.
	if _, err := c.Call(cx, "compat.c", "send", map[string]any{"type": "compat.cli.c"}); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-got:
		if from, _ := ev.Data.String("from"); from != "c" {
			t.Fatalf("event %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("event from C peer not received")
	}

	// Go -> C peer.
	if err := c.Send(cx, "compat.ev.go", map[string]any{"k": "v"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, err := c.Call(cx, "compat.c", "last", nil)
		typ, _ := r.String("event_type")
		return err == nil && typ == "compat.ev.go"
	})

	// Go -> ubus listen.
	cmd := exec.Command(os.Getenv("UBUSIO_UBUS"), "-s", b.sock, "-t", "3", "listen", "compat.go.ev")
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Wait()
	time.Sleep(300 * time.Millisecond) // let the listener register
	if err := c.Send(cx, "compat.go.ev", map[string]any{"n": 7}); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(out).ReadString('\n')
	if !strings.Contains(line, `"compat.go.ev"`) || !strings.Contains(line, `"n":7`) {
		t.Fatalf("ubus listen output %q", line)
	}
}

func TestCompatSubscriptions(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)

	// Go subscribes to the C object.
	notes := make(chan *ubusio.Request, 4)
	sub, err := c.NewSubscriber(cx, func(ctx context.Context, r *ubusio.Request) error {
		notes <- r
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(cx, "compat.c"); err != nil {
		t.Fatal(err)
	}
	for _, wait := range []bool{false, true} {
		if _, err := c.Call(cx, "compat.c", "notify", map[string]any{"wait": wait}); err != nil {
			t.Fatalf("notify wait=%v: %v", wait, err)
		}
		select {
		case r := <-notes:
			if from, _ := r.Args.String("from"); r.Method != "c.note" || from != "c" || r.NoReply == wait {
				t.Fatalf("notification %+v", r)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("notification wait=%v not received", wait)
		}
	}

	// The C peer subscribes to a Go object.
	active := make(chan bool, 4)
	obj, err := c.AddObject(cx, "compat.go.pub", nil, ubusio.OnSubscribers(func(a bool) { active <- a }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(cx, "compat.c", "subscribe", map[string]any{"path": "compat.go.pub"}); err != nil {
		t.Fatal(err)
	}
	select {
	case a := <-active:
		if !a {
			t.Fatal("inactive")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("subscription not signalled")
	}
	res, err := obj.NotifyWait(cx, "go.note", map[string]any{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || !res[0].Done || res[0].Status != ubusio.StatusOK || len(res[0].Data) != 1 {
		t.Fatalf("notify results %+v", res)
	}
	if ack, _ := res[0].Data[0].String("ack"); ack != "c" {
		t.Fatalf("ack %v", res[0].Data)
	}
	if err := obj.Notify(cx, "go.note2", nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, _ := c.Call(cx, "compat.c", "last", nil)
		m, _ := r.String("note_method")
		return m == "go.note2"
	})

	// Removing the Go object ends the C subscription.
	if err := obj.Remove(cx); err != nil {
		t.Fatal(err)
	}
}

func TestCompatReconnect(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	var reconnects atomic.Int32
	c := b.dial(ubusio.WithReconnect(ubusio.ExponentialBackoff(20*time.Millisecond, 200*time.Millisecond)),
		ubusio.OnReconnect(func(*ubusio.Conn, error) { reconnects.Add(1) }))
	cx := ctx(t)
	_, err := c.AddObject(cx, "compat.go.rc", []ubusio.Method{{Name: "ping", Handler: func(ctx context.Context, r *ubusio.Request) error {
		return r.Reply(map[string]any{"pong": 1})
	}}})
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan string, 4)
	if _, err := c.Listen(cx, func(ev ubusio.Event) { events <- ev.Type }, "compat.rc.*"); err != nil {
		t.Fatal(err)
	}
	notes := make(chan string, 4)
	sub, err := c.NewSubscriber(cx, func(ctx context.Context, r *ubusio.Request) error { notes <- r.Method; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(cx, "compat.c"); err != nil {
		t.Fatal(err)
	}

	b.killUbusd()
	b.startUbusd()
	eventually(t, func() bool { return reconnects.Load() == 1 })
	b.startPeer() // publishes compat.c again: the path subscription follows

	out, err := b.cli("call", "compat.go.rc", "ping")
	if err != nil || !strings.Contains(out, `"pong": 1`) && !strings.Contains(out, `"pong":1`) {
		t.Fatalf("call after reconnect: %q %v", out, err)
	}
	if _, err := b.cli("send", "compat.rc.x", "{}"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("listener not restored")
	}
	eventually(t, func() bool {
		_, err := c.Call(cx, "compat.c", "notify", map[string]any{"wait": false})
		if err != nil {
			return false
		}
		select {
		case <-notes:
			return true
		case <-time.After(200 * time.Millisecond):
			return false
		}
	})
}

// TestCompatEventFlood checks that a slow listener never stalls the
// connection: excess events are dropped locally, not by ubusd.
func TestCompatEventFlood(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	rx := b.dial(ubusio.WithHandlerWorkers(1, 8))
	tx := b.dial()
	cx := ctx(t)
	var handled atomic.Int64
	release := make(chan struct{})
	l, err := rx.Listen(cx, func(ubusio.Event) { <-release; handled.Add(1) }, "flood")
	if err != nil {
		t.Fatal(err)
	}
	const n = 2000
	payload := map[string]any{"pad": strings.Repeat("x", 512)}
	for i := 0; i < n; i++ {
		if err := tx.Send(cx, "flood", payload); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	eventually(t, func() bool { return handled.Load()+int64(l.Dropped()) == n })
	if _, err := rx.Objects(cx, "compat.c"); err != nil {
		t.Fatalf("connection stalled: %v", err)
	}
}

const aclTemplate = `{
	"user": %q,
	"access": {
		"compat.c": { "methods": [ "echo", "multi" ] }
	},
	"listen": [ "compat.acl.*" ],
	"send": [ "compat.acl.*" ]
}`

func TestCompatACL(t *testing.T) {
	if os.Getenv("UBUSIO_ACL_CHILD") == "1" {
		aclChild(t)
		return
	}
	name := os.Getenv("UBUSIO_ACL_USER")
	if name == "" || os.Geteuid() != 0 {
		t.Skip("needs root and UBUSIO_ACL_USER")
	}
	u, err := user.Lookup(name)
	if err != nil {
		t.Fatal(err)
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	b := newBench(t, fmt.Sprintf(aclTemplate, name))
	b.needPeer()

	cmd := exec.Command(os.Args[0], "-test.run", "^TestCompatACL$", "-test.v")
	cmd.Env = append(os.Environ(), "UBUSIO_ACL_CHILD=1", "UBUSIO_ACL_SOCK="+b.sock)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "ACL-CHILD-OK") {
		t.Fatalf("child: %v\n%s", err, out)
	}
}

func aclChild(t *testing.T) {
	cx := ctx(t)
	c, err := ubusio.Dial(cx, ubusio.WithSocketPath(os.Getenv("UBUSIO_ACL_SOCK")))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Call(cx, "compat.c", "echo", map[string]any{"a": 1}); err != nil {
		t.Fatalf("allowed method: %v", err)
	}
	if _, err := c.Call(cx, "compat.c", "big", map[string]any{"size": 1}); !errors.Is(err, ubusio.StatusPermissionDenied) {
		t.Fatalf("denied method: %v", err)
	}
	objs, err := c.Objects(cx, "compat.c")
	if err != nil || len(objs) != 1 {
		t.Fatalf("list: %v %v", objs, err)
	}
	var names []string
	for _, m := range objs[0].Signature {
		names = append(names, m.Name)
	}
	if strings.Join(names, ",") != "echo,multi" {
		t.Fatalf("visible methods %v", names)
	}
	if _, err := c.Listen(cx, func(ubusio.Event) {}, "compat.other"); !errors.Is(err, ubusio.StatusPermissionDenied) {
		t.Fatalf("listen outside ACL: %v", err)
	}
	if _, err := c.Listen(cx, func(ubusio.Event) {}, "compat.acl.x"); err != nil {
		t.Fatalf("listen inside ACL: %v", err)
	}
	if err := c.Send(cx, "compat.other", nil); !errors.Is(err, ubusio.StatusPermissionDenied) {
		t.Fatalf("send outside ACL: %v", err)
	}
	if _, err := c.AddObject(cx, "compat.acl.obj", nil); err == nil {
		t.Fatal("publish without ACL succeeded")
	}
	fmt.Println("ACL-CHILD-OK")
}

// TestCompatReconnectDuringNotify notifies continuously while ubusd is
// killed and restarted: every NotifyWait either fails with a connection
// error or reaches the C subscriber under the object's new id (never
// NOT_FOUND from a stale id).
func TestCompatReconnectDuringNotify(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial(ubusio.WithReconnect(ubusio.ExponentialBackoff(20*time.Millisecond, 200*time.Millisecond)))
	cx := ctx(t)
	obj, err := c.AddObject(cx, "compat.go.notify", nil)
	if err != nil {
		t.Fatal(err)
	}
	subscribe := func() {
		eventually(t, func() bool {
			_, err := c.Call(cx, "compat.c", "subscribe", map[string]any{"path": "compat.go.notify"})
			return err == nil && obj.HasSubscribers()
		})
	}
	subscribe()

	stop := make(chan struct{})
	errs := make(chan error, 1)
	var delivered atomic.Int32
	go func() {
		defer close(errs)
		for {
			select {
			case <-stop:
				return
			default:
			}
			short, cancel := context.WithTimeout(cx, time.Second)
			res, err := obj.NotifyWait(short, "tick", nil)
			cancel()
			switch {
			case err == nil:
				for _, r := range res {
					if r.Done {
						delivered.Add(1)
					}
				}
			case errors.Is(err, ubusio.StatusNotFound):
				errs <- err
				return
			}
		}
	}()
	eventually(t, func() bool { return delivered.Load() > 0 })
	b.killUbusd()
	b.startUbusd()
	b.startPeer()
	subscribe()
	before := delivered.Load()
	eventually(t, func() bool { return delivered.Load() > before })
	close(stop)
	if err := <-errs; err != nil {
		t.Fatalf("notify used a stale object id: %v", err)
	}
}

// TestCompatPartialRestore lets another client take a path while ubusd
// restarts: the restore fails, is reported, and succeeds on retry once
// the path is free.
func TestCompatPartialRestore(t *testing.T) {
	b := newBench(t, "")
	reconnected := make(chan error, 2)
	c := b.dial(ubusio.WithReconnect(func(int) time.Duration { return 300 * time.Millisecond }),
		ubusio.WithRestoreRetry(100, func(int) time.Duration { return 50 * time.Millisecond }),
		ubusio.OnReconnect(func(_ *ubusio.Conn, err error) { reconnected <- err }))
	cx := ctx(t)
	obj, err := c.AddObject(cx, "compat.go.contested", []ubusio.Method{{Name: "m", Handler: func(context.Context, *ubusio.Request) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	b.killUbusd()
	b.startUbusd()
	squatter, err := ubusio.Dial(cx, ubusio.WithSocketPath(b.sock))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := squatter.AddObject(cx, "compat.go.contested", nil); err != nil {
		t.Fatal(err)
	}
	if err := <-reconnected; err == nil {
		t.Fatal("restore conflict not reported")
	}
	if st := c.RestoreStatus(); len(st) != 1 || st[0].Name != "compat.go.contested" {
		t.Fatalf("status %+v", st)
	}
	squatter.Close()
	eventually(t, func() bool { return len(c.RestoreStatus()) == 0 })
	if obj.ID() == 0 {
		t.Fatal("not restored")
	}
	if _, err := b.cli("call", "compat.go.contested", "m"); err != nil {
		t.Fatalf("call restored object: %v", err)
	}
}

// TestCompatCloseWithFullQueues closes a connection whose listener has a
// blocked handler and a backlog: nothing from the backlog runs after
// Close.
func TestCompatCloseWithFullQueues(t *testing.T) {
	b := newBench(t, "")
	rx := b.dial(ubusio.WithHandlerWorkers(1, 256))
	cx := ctx(t)
	release := make(chan struct{})
	var calls atomic.Int32
	if _, err := rx.Listen(cx, func(ubusio.Event) {
		if calls.Add(1) == 1 {
			<-release
		}
	}, "compat.q"); err != nil {
		t.Fatal(err)
	}
	tx := b.dial()
	for i := 0; i < 100; i++ {
		if err := tx.Send(cx, "compat.q", map[string]any{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return calls.Load() == 1 })
	time.Sleep(200 * time.Millisecond)
	rx.Close()
	close(release)
	time.Sleep(200 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Fatalf("%d handler calls after Close", n)
	}
}

// TestCompatCancelDuringStream cancels while the C peer streams replies.
func TestCompatCancelDuringStream(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cctx, cancel := context.WithCancel(ctx(t))
	n := 0
	err := c.CallEach(cctx, "compat.c", "stream", map[string]any{"n": 2000, "size": 16}, func(blobmsg.Table) error {
		n++
		if n == 1 {
			time.Sleep(200 * time.Millisecond) // let replies pile up
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Fatalf("got %v after %d replies", err, n)
	}
	// The connection is usable and the abandoned replies are released.
	if _, err := c.CallMany(ctx(t), "compat.c", "multi", nil); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return c.Stats().BufferedBytes == 0 })
}

// TestCompatMemoryBudget streams more than the connection budget to a
// stalled consumer.
func TestCompatMemoryBudget(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial(ubusio.WithMemoryBudget(1)) // raised to one max message
	cx := ctx(t)
	n := 0
	err := c.CallEach(cx, "compat.c", "stream", map[string]any{"n": 16, "size": 200 << 10}, func(blobmsg.Table) error {
		n++
		if n == 1 {
			time.Sleep(500 * time.Millisecond)
		}
		return nil
	})
	if !errors.Is(err, ubusio.ErrMemoryBudget) {
		t.Fatalf("got %v after %d replies", err, n)
	}
	if c.Stats().BudgetExceeded == 0 {
		t.Fatal("not counted")
	}
	eventually(t, func() bool { return c.Stats().BufferedBytes == 0 })
	if _, err := c.CallMany(cx, "compat.c", "multi", nil); err != nil {
		t.Fatal(err)
	}
	// Reply limits for accumulating calls.
	lim := b.dial(ubusio.WithReplyLimits(10, 0))
	if _, err := lim.CallMany(cx, "compat.c", "stream", map[string]any{"n": 11}); !errors.Is(err, ubusio.ErrTooManyReplies) {
		t.Fatalf("reply limit: %v", err)
	}
}

// TestCompatMonitor checks the monitor interface against the real
// daemon: reports of the traffic of the CLI and of the C peer, and
// restoration after ubusd restarts. The bench runs as root, which ubusd
// requires for monitoring.
func TestCompatMonitor(t *testing.T) {
	b := newBench(t, "")
	c := b.dial(ubusio.WithReconnect(ubusio.ExponentialBackoff(20*time.Millisecond, 200*time.Millisecond)))
	cx := ctx(t)
	got := make(chan ubusio.MonitorEvent, 1024)
	mon, err := c.Monitor(cx, func(ev ubusio.MonitorEvent) { got <- ev }, ubusio.MonitorExcludeSelf())
	if err != nil {
		t.Fatal(err)
	}
	wait := func(match func(ubusio.MonitorEvent) bool) ubusio.MonitorEvent {
		t.Helper()
		timeout := time.After(5 * time.Second)
		for {
			select {
			case ev := <-got:
				if match(ev) {
					return ev
				}
			case <-timeout:
				t.Fatal("monitor event not received")
			}
		}
	}
	// The CLI sends an event: ubusd receives an invoke of the event
	// object with the event type in the data.
	if _, err := b.cli("send", "compat.mon.x", `{"a":1}`); err != nil {
		t.Fatal(err)
	}
	ev := wait(func(ev ubusio.MonitorEvent) bool {
		id, _ := ev.Data.String("id")
		return ev.Type == ubusio.MessageInvoke && !ev.ToClient && ev.Method == "send" && id == "compat.mon.x"
	})
	if ev.Err != nil || ev.ObjectID != 1 {
		t.Fatalf("event %+v", ev)
	}
	// A call to an object of another connection: invoke forwarded, data
	// reply.
	owner := b.dial()
	if _, err := owner.AddObject(cx, "compat.mon.obj", []ubusio.Method{{Name: "echo", Handler: func(_ context.Context, r *ubusio.Request) error {
		return r.Reply(r.Args)
	}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(cx, "compat.mon.obj", "echo", map[string]any{"s": "mon"}); err != nil {
		t.Fatal(err)
	}
	wait(func(ev ubusio.MonitorEvent) bool {
		return ev.Type == ubusio.MessageInvoke && ev.ToClient && ev.Method == "echo"
	})
	if mon.Missed() != 0 {
		t.Fatalf("missed %d", mon.Missed())
	}

	// After ubusd restarts the monitor is registered again.
	b.killUbusd()
	b.startUbusd()
	eventually(t, func() bool { return c.ID() != 0 && len(c.RestoreStatus()) == 0 })
	eventually(t, func() bool {
		_, err := b.cli("send", "compat.mon.again", `{}`)
		if err != nil {
			return false
		}
		select {
		case ev := <-got:
			return ev.Method == "send"
		case <-time.After(200 * time.Millisecond):
			return false
		}
	})
	mon.Close()
}

// TestCompatFD passes descriptors in both directions with the C peer
// (ubus_request_get_caller_fd / ubus_request_set_fd).
func TestCompatFD(t *testing.T) {
	b := newBench(t, "")
	b.needPeer()
	c := b.dial()
	cx := ctx(t)

	// Go -> C: the peer writes to the pipe we pass.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, fd, err := c.CallFD(cx, "compat.c", "fdwrite", nil, w); err != nil || fd != nil {
		t.Fatal(err, fd)
	}
	w.Close()
	buf := make([]byte, 6)
	r.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(r, buf); err != nil || string(buf) != "c-peer" {
		t.Fatalf("%q %v", buf, err)
	}

	// C -> Go: the peer sends the read end of a pipe with the status.
	_, fd, err := c.CallFD(cx, "compat.c", "fdpipe", nil, nil)
	if err != nil || fd == nil {
		t.Fatal(err, fd)
	}
	defer fd.Close()
	fd.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(fd, buf); err != nil || string(buf) != "c-pipe" {
		t.Fatalf("%q %v", buf, err)
	}

	// The peer ignores a descriptor sent to a method that does not take
	// it, and the call still succeeds.
	r2, w2, _ := os.Pipe()
	defer r2.Close()
	if _, _, err := c.CallFD(cx, "compat.c", "echo", nil, w2); err != nil {
		t.Fatal(err)
	}
	w2.Close()
	r2.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := r2.Read(buf); err != io.EOF {
		t.Fatalf("descriptor kept open by the peer: %d %v", n, err)
	}
}
