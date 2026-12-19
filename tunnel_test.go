package inspect_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// console is a fake console: it serves Console in memory, and keeps each
// node's latest stream by the name its Hello gives. While refusing, it
// ends each stream once it has its Hello; while unreachable, a dial to it
// never completes. While it hears nodes out, it ends a stream whose node
// closed its side only once told that the node leaves, or the stream is cut:
// one that ends it first may never be told, as the Leave is then moot. It
// counts the dials to it.
type console struct {
	inspectv1.UnimplementedConsoleServer
	mu          sync.Mutex
	ln          *bufconn.Listener
	srv         *grpc.Server
	streams     map[string]*nodeStream
	refusing    bool
	unreachable bool
	hearsOut    bool
	dials       int
	left        []*inspectv1.Hello // of each Leave
}

// nodeStream is a node's stream, as the console holds it.
type nodeStream struct {
	hello  *inspectv1.Hello
	at     time.Time // when its Hello came
	s      grpc.BidiStreamingServer[inspectv1.FromNode, inspectv1.ToNode]
	ended  chan struct{}
	hungUp bool          // the node closed its side, once ended
	left   chan struct{} // closed at its first Leave
	leave  func()        // closes left
	mu     sync.Mutex
	asked  map[uint64]chan *inspectv1.FromNode // each request's frames, by ID
	stray  []*inspectv1.FromNode               // frames of no request asked
	ids    uint64
}

func newConsole(t *testing.T) *console {
	c := &console{streams: map[string]*nodeStream{}}
	c.start()
	t.Cleanup(c.stop)
	return c
}

func (c *console) start() {
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 30 * time.Second, PermitWithoutStream: true}))
	inspectv1.RegisterConsoleServer(srv, c)
	c.mu.Lock()
	c.ln, c.srv = ln, srv
	c.mu.Unlock()
	go func() { _ = srv.Serve(ln) }()
}

// stop ends every node's stream, and takes no more.
func (c *console) stop() {
	c.mu.Lock()
	srv := c.srv
	c.mu.Unlock()
	srv.Stop()
}

func (c *console) restart() {
	c.stop()
	c.start()
}

func (c *console) refuse(refusing bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refusing = refusing
}

func (c *console) Connect(s grpc.BidiStreamingServer[inspectv1.FromNode, inspectv1.ToNode]) error {
	f, err := s.Recv()
	if err != nil {
		return err
	}
	ns := &nodeStream{hello: f.GetHello(), at: time.Now(), s: s, ended: make(chan struct{}), left: make(chan struct{}), asked: map[uint64]chan *inspectv1.FromNode{}}
	ns.leave = sync.OnceFunc(func() { close(ns.left) })
	defer close(ns.ended)
	c.mu.Lock()
	refusing, hearsOut := c.refusing, c.hearsOut
	if !refusing {
		c.streams[ns.hello.GetNode().GetName()] = ns
	}
	c.mu.Unlock()
	if refusing {
		return status.Error(codes.Unavailable, "refused")
	}
	for {
		f, err := s.Recv()
		if errors.Is(err, io.EOF) { // the node closed its side
			ns.hungUp = true
			if hearsOut {
				select {
				case <-ns.left:
				case <-s.Context().Done():
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
		ns.mu.Lock()
		if ch, ok := ns.asked[f.GetId()]; ok {
			ch <- f
		} else {
			ns.stray = append(ns.stray, f)
		}
		ns.mu.Unlock()
	}
}

func (c *console) Leave(_ context.Context, r *inspectv1.LeaveRequest) (*inspectv1.LeaveResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.left = append(c.left, r.GetHello())
	if ns := c.streams[r.GetHello().GetNode().GetName()]; ns != nil && ns.hello.GetStream() == r.GetHello().GetStream() {
		ns.leave()
	}
	return &inspectv1.LeaveResponse{}, nil
}

// leaves is the Hello of each Leave the console was told of.
func (c *console) leaves() []*inspectv1.Hello {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.left)
}

// leftOnce checks that the console, which hears nodes out, was told once that
// the node of ns leaves.
func (c *console) leftOnce(t *testing.T, ns *nodeStream) {
	t.Helper()
	if left := c.leaves(); len(left) != 1 || !proto.Equal(left[0], ns.hello) || !ns.hello.GetLeaves() {
		t.Fatalf("the node said %v, and left with %v", ns.hello, left)
	}
}

// to is how a node of the cluster named reaches the console, wherever it
// listens.
func (c *console) to(cluster string) inspect.Console {
	return inspect.Console{Target: "passthrough:///console", Cluster: cluster, DialOptions: []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			c.mu.Lock()
			ln, unreachable := c.ln, c.unreachable
			c.dials++
			c.mu.Unlock()
			if unreachable {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return ln.DialContext(ctx)
		}),
	}}
}

// node is the latest stream of the node named, once all that runs waits.
func (c *console) node(t *testing.T, name string) *nodeStream {
	t.Helper()
	synctest.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	ns := c.streams[name]
	if ns == nil {
		t.Fatalf("%s has not connected", name)
	}
	return ns
}

// ask sends f with the next ID, and returns the channel of its frames
// once all that runs waits.
func (ns *nodeStream) ask(t *testing.T, f *inspectv1.ToNode) <-chan *inspectv1.FromNode {
	t.Helper()
	ns.mu.Lock()
	ns.ids++
	f.Id = ns.ids
	ch := make(chan *inspectv1.FromNode, 8192)
	ns.asked[f.Id] = ch
	ns.mu.Unlock()
	if err := ns.s.Send(f); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return ch
}

// answer asks f, and returns its one frame.
func (ns *nodeStream) answer(t *testing.T, f *inspectv1.ToNode) *inspectv1.FromNode {
	t.Helper()
	return next(t, ns.ask(t, f))
}

// connected starts nodes whose Inspectors connect to the console con, and
// are served nowhere else: each with the options opts gives for its name,
// a new one each time the node starts.
func connected(t *testing.T, con *console, opts func(name string) []inspect.Option, names ...string) *proctest.Cluster {
	t.Helper()
	inspectors := map[string]*inspect.Inspector{}
	return proctest.NewWith(t, []proctest.Option{
		proctest.WithConfig(func(name string, cfg *proc.Config) {
			o := []inspect.Option{inspect.WithLogger(quiet)}
			if opts != nil {
				o = append(o, opts(name)...)
			}
			inspectors[name] = inspect.New(o...)
			cfg.Hooks = slices.Insert(cfg.Hooks, 0, inspectors[name].Hooks())
		}),
		proctest.WithServices(func(n *proc.Node, _ *grpc.Server) {
			in := inspectors[n.ID().Name]
			go func() { _ = in.ConnectTo(t.Context(), n, con.to("test")) }()
		}),
	}, names...)
}

func getNode() *inspectv1.ToNode {
	return &inspectv1.ToNode{Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}}
}

func watchFrom(p *inspectv1.Position, kinds ...inspectv1.EventKind) *inspectv1.ToNode {
	return &inspectv1.ToNode{Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{From: p, Kinds: kinds}}}
}

func cancelOf(id uint64) *inspectv1.ToNode {
	return &inspectv1.ToNode{Id: id, Request: &inspectv1.ToNode_Cancel{Cancel: &inspectv1.Cancel{}}}
}

// ended checks that g ends its request with code, saying says.
func ended(t *testing.T, g *inspectv1.FromNode, code codes.Code, says string) {
	t.Helper()
	if e := g.GetEnd(); e == nil || codes.Code(e.GetCode()) != code || !strings.Contains(e.GetMessage(), says) {
		t.Fatalf("want an End %v saying %q, got %v", code, says, g)
	}
}

// closed waits, an hour at most, for the console's stream to end.
func (ns *nodeStream) closed(t *testing.T) {
	t.Helper()
	select {
	case <-ns.ended:
	case <-time.After(time.Hour):
		t.Fatal("the stream goes on")
	}
}

// watched reads n frames of a watch, as take does.
func watched(t *testing.T, got <-chan *inspectv1.FromNode, n int) []string {
	t.Helper()
	var out []string
	for range n {
		g := next(t, got)
		if g.GetWatch() == nil {
			t.Fatalf("the watch ended after %v: %v", out, g)
		}
		out = append(out, describe(g.GetWatch()))
	}
	return out
}

// A console reaches each node of a cluster through the stream the node
// opened, which says which node it is, and reads it there.
// Guards I15.
func TestConsoleReadsEachNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		names := []string{"a", "b", "c"}
		c := connected(t, con, nil, names...)
		for _, name := range names {
			n := c.Node(name)
			w, err := n.Spawn(waiting, proc.WithLabel("w"))
			if err != nil {
				t.Fatal(err)
			}
			ns := con.node(t, name)
			if h := ns.hello; h.GetNode().GetName() != name || h.GetNode().GetIncarnation() != n.ID().Incarnation || h.GetCluster() != "test" || h.GetServer().GetEventsKept() == 0 || h.GetServer().GetActions() {
				t.Fatalf("%s's hello: %v", name, h)
			}
			if g := ns.answer(t, getNode()).GetGetNode(); g.GetNode().GetId().GetName() != name || g.GetServer().GetMaxWatches() == 0 {
				t.Fatalf("%s: %v", name, g)
			}
			lists := ns.ask(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_ListProcesses{ListProcesses: &inspectv1.ListProcessesRequest{Label: "w"}}})
			if ps := next(t, lists).GetListProcesses().GetProcesses(); len(ps) != 1 || proc.PIDFromProto(ps[0].GetPid()) != w.PID() {
				t.Fatalf("%s lists %v", name, ps)
			}
			ended(t, next(t, lists), codes.OK, "")
			p := ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_GetProcess{GetProcess: &inspectv1.GetProcessRequest{Target: byPID(w.PID())}}}).GetGetProcess()
			if proc.PIDFromProto(p.GetProcess().GetPid()) != w.PID() {
				t.Fatalf("%s: %v", name, p)
			}
			if len(ns.stray) != 0 {
				t.Fatalf("%s sent frames of no request: %v", name, ns.stray)
			}
		}
		_, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		code(t, err, codes.Unimplemented) // served on no port
	})
}

// A console that loses a node's stream, and watches again from the last
// event it saw once the node has connected again, misses nothing.
// Guards I01, I15.
func TestConsoleWatchResumesAcrossReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		c := connected(t, con, nil, "a", "b", "c")
		b := c.Node("b")
		first := con.node(t, "b")
		got := first.ask(t, watchFrom(&inspectv1.Position{Incarnation: b.ID().Incarnation}))
		spawn(t, b, 2)
		seen := watched(t, got, 2)
		con.restart()
		spawn(t, b, 3) // while no stream is open
		time.Sleep(time.Minute)
		got = con.node(t, "b").ask(t, watchFrom(&inspectv1.Position{Incarnation: b.ID().Incarnation, Sequence: 2}))
		spawn(t, b, 1)
		if seen = append(seen, watched(t, got, 4)...); !slices.Equal(seen, []string{"#1", "#2", "#3", "#4", "#5", "#6"}) {
			t.Fatalf("%v", seen)
		}
		if left := con.leaves(); len(left) != 0 {
			t.Fatalf("streams that broke left with %v", left)
		}
		if again := con.node(t, "b").hello; again.GetStream() == first.hello.GetStream() {
			t.Fatalf("two streams of a node are both %d", again.GetStream())
		}
	})
}

// A console's actions are refused until the node's owner allows them; then
// each is in that node's log and events, under the caller the console
// names, and in no other node's.
// Guards I08, I09, I15.
func TestConsoleActionsAllowedPerNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		allow := map[string]bool{}
		logs := map[string]*records{}
		c := connected(t, con, func(name string) []inspect.Option {
			logs[name] = &records{}
			opts := []inspect.Option{inspect.WithLogger(slog.New(logs[name]))}
			if allow[name] {
				opts = append(opts, inspect.AllowActions())
			}
			return opts
		}, "a", "b", "c")
		exitB := func(caller string) *inspectv1.FromNode {
			t.Helper()
			w, err := c.Node("b").Spawn(waiting, proc.WithName("w"))
			if err != nil {
				t.Fatal(err)
			}
			return con.node(t, "b").answer(t, &inspectv1.ToNode{Caller: caller, Request: &inspectv1.ToNode_Exit{Exit: &inspectv1.ExitRequest{Target: byPID(w.PID())}}})
		}
		ended(t, exitB("alice"), codes.PermissionDenied, "AllowActions")

		allow["b"] = true
		c.Stop("b")
		c.Restart("b")
		if g := exitB("alice"); g.GetExit() == nil {
			t.Fatalf("%v", g)
		}
		if g := exitB(""); g.GetExit() == nil {
			t.Fatalf("%v", g)
		}
		for _, n := range []string{"a", "c"} {
			if l := logs[n].lines(); len(l) != 0 {
				t.Fatalf("%s logged %v", n, l)
			}
		}
		l := logs["b"].lines()
		if len(l) != 2 || !strings.Contains(l[0], "method=exit caller=alice") || !strings.Contains(l[1], "caller=passthrough:///console") {
			t.Fatalf("b logged %v", l)
		}
		got := con.node(t, "b").ask(t, watchFrom(&inspectv1.Position{Incarnation: c.Node("b").ID().Incarnation}, inspectv1.EventKind_EVENT_KIND_ACTION))
		if a := next(t, got).GetWatch().GetEvent().GetAction(); a.GetMethod() != "exit" || a.GetCaller() != "alice" {
			t.Fatalf("%v", a)
		}
	})
}

// Nodes whose streams end together, as when their console restarts,
// connect again at moments apart, each within the first ceiling.
// Guards I19.
func TestNodesReconnectSpreadOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		names := []string{"a", "b", "c", "d", "e"}
		connected(t, con, nil, names...)
		for _, n := range names {
			con.node(t, n)
		}
		restarted := time.Now()
		con.restart()
		time.Sleep(time.Minute)
		var after []time.Duration
		for _, n := range names {
			after = append(after, con.node(t, n).at.Sub(restarted))
		}
		slices.Sort(after)
		if len(slices.Compact(slices.Clone(after))) != len(names) || after[len(after)-1] >= 2*time.Second {
			t.Fatalf("connected again after %v", after)
		}
	})
}

// Each wait before connecting again is drawn below a ceiling that doubles
// with each stream that ends, up to two minutes, and starts again after a
// stream that lasted two minutes. Whatever ends the stream, a console that
// refuses or one that is down, the node connects again.
// Guards I19.
func TestReconnectBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		draw := *inspect.Jitter
		*inspect.Jitter = func(ceiling time.Duration) time.Duration { return ceiling * 999 / 1000 }
		t.Cleanup(func() { *inspect.Jitter = draw })
		con := newConsole(t)
		con.refuse(true)
		logs := &records{}
		c := connected(t, con, func(string) []inspect.Option { return []inspect.Option{inspect.WithLogger(slog.New(logs))} }, "a")
		time.Sleep(10 * time.Minute)
		con.refuse(false)
		con.stop() // and down
		time.Sleep(10 * time.Minute)
		con.start()
		var up time.Time // when a connected, to the second at most
		for i := 0; up.IsZero() && i < 600; i++ {
			time.Sleep(time.Second)
			con.mu.Lock()
			if ns := con.streams["a"]; ns != nil {
				up = ns.at
			}
			con.mu.Unlock()
		}
		time.Sleep(time.Until(up.Add(2 * time.Minute)))
		con.restart() // the stream lasted two minutes
		time.Sleep(time.Minute)
		con.node(t, "a")

		var waits []string
		for _, l := range logs.lines() {
			if !strings.HasPrefix(l, "inspect: console stream ended") || !strings.Contains(l, "console=passthrough:///console") {
				t.Fatalf("logged %q", l)
			}
			waits = append(waits, l[strings.LastIndex(l, "retry=")+len("retry="):])
		}
		want := []string{"1.998s", "3.996s", "7.992s", "15.984s", "31.968s", "1m3.936s", "1m59.88s", "1m59.88s", "1m59.88s"}
		if len(waits) < len(want)+2 || !slices.Equal(waits[:len(want)], want) || waits[len(waits)-1] != "1.998s" {
			t.Fatalf("waited %v", waits)
		}
		if c.Node("a") == nil {
			t.Fatal("no node")
		}
	})
}

// ConnectTo returns at once a Console grpc.NewClient refuses, and nil once
// its ctx is done or its node has stopped, whether connected, dialing or
// waiting to connect again; a stream it ends so is not logged as one that
// failed. A node that has stopped opens no stream.
// Guards I19.
func TestConnectToReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		c := proctest.New(t, "a", "b")
		in := inspect.New(inspect.WithLogger(quiet))
		if err := in.ConnectTo(t.Context(), c.Node("a"), inspect.Console{Target: "console"}); err == nil || !strings.Contains(err.Error(), "credentials") {
			t.Fatalf("%v", err)
		}
		logs := &records{}
		run := func(ctx context.Context, n *proc.Node) chan error {
			done := make(chan error, 1)
			go func() { done <- inspect.New(inspect.WithLogger(slog.New(logs))).ConnectTo(ctx, n, con.to("test")) }()
			synctest.Wait()
			return done
		}
		returned := func(done chan error) {
			t.Helper()
			synctest.Wait()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("ConnectTo runs on")
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := run(ctx, c.Node("a"))
		cancel() // connected
		returned(done)
		if l := logs.lines(); len(l) != 0 {
			t.Fatalf("logged %v", l)
		}

		con.refuse(true)
		ctx, cancel = context.WithCancel(t.Context())
		done = run(ctx, c.Node("a"))
		cancel() // waiting
		returned(done)

		done = run(t.Context(), c.Node("b"))
		c.Stop("b") // waiting
		returned(done)

		con.refuse(false)
		c.Restart("b")
		b := c.Node("b")
		done = run(t.Context(), b)
		// A line for each refusal, and no more once b stops.
		refused := len(logs.lines())
		c.Stop("b") // connected
		returned(done)
		if l := logs.lines(); len(l) != refused {
			t.Fatalf("logged %v", l[refused:])
		}

		con.mu.Lock()
		dials := con.dials
		con.mu.Unlock()
		done = run(t.Context(), b) // stopped
		returned(done)
		con.mu.Lock()
		dialed := con.dials != dials
		con.mu.Unlock()
		if dialed {
			t.Fatal("a dial for a node that has stopped")
		}
		ctx, cancel = context.WithCancel(t.Context())
		cancel()
		done = run(ctx, c.Node("a")) // done
		returned(done)
		con.mu.Lock()
		dialed = con.dials != dials
		con.mu.Unlock()
		if dialed {
			t.Fatal("a dial for a ctx that is done")
		}

		con.mu.Lock()
		con.unreachable = true
		con.mu.Unlock()
		c.Restart("b")
		ctx, cancel = context.WithCancel(t.Context())
		done = run(ctx, c.Node("b"))
		cancel() // dialing
		returned(done)
		done = run(t.Context(), c.Node("b"))
		c.Stop("b") // dialing
		returned(done)
	})
}

// Each request ends with one last frame: its answer, or an End that says,
// as valid text, why it failed, was cancelled, or is one the node does not
// know. A cancel of no request running changes nothing; an ID is free once
// its request's last frame is sent.
// Guards I14, I16.
func TestConsoleRequestsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		c := connected(t, con, func(string) []inspect.Option { return []inspect.Option{inspect.AllowActions()} }, "a")
		ns := con.node(t, "a")
		ended(t, ns.answer(t, &inspectv1.ToNode{}), codes.Unimplemented, "does not know")
		ended(t, ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_GetProcess{GetProcess: &inspectv1.GetProcessRequest{Target: byName("nobody")}}}), codes.NotFound, "nobody")
		if _, err := c.Node("a").Spawn(answering, proc.WithName("answers")); err != nil {
			t.Fatal(err)
		}
		body, err := anypb.New(ping(3))
		if err != nil {
			t.Fatal(err)
		}
		ended(t, ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_Call{Call: &inspectv1.CallRequest{Target: byName("answers"), Body: body}}}), codes.Unknown, "�")
		pong, err := anypb.New(ping(1))
		if err != nil {
			t.Fatal(err)
		}
		if g := ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_Call{Call: &inspectv1.CallRequest{Target: byName("answers"), Body: pong}}}); g.GetCall().GetBody() == nil {
			t.Fatalf("%v", g)
		}
		if g := ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_Send{Send: &inspectv1.SendRequest{Target: byName("answers"), Body: pong}}}); g.GetSend() == nil {
			t.Fatalf("%v", g)
		}

		got := ns.ask(t, watchFrom(nil))
		spawn(t, c.Node("a"), 1)
		watched(t, got, 1)
		if err := ns.s.Send(cancelOf(99)); err != nil {
			t.Fatal(err)
		}
		if err := ns.s.Send(cancelOf(6)); err != nil {
			t.Fatal(err)
		}
		ended(t, next(t, got), codes.Canceled, "")

		ns.mu.Lock()
		ns.ids = 5 // the watch's ID again
		ns.mu.Unlock()
		w, err := c.Node("a").Spawn(waiting)
		if err != nil {
			t.Fatal(err)
		}
		if g := ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_Exit{Exit: &inspectv1.ExitRequest{Target: byPID(w.PID())}}}); g.GetId() != 6 || g.GetExit() == nil {
			t.Fatalf("%v", g)
		}
		if len(ns.stray) != 0 {
			t.Fatalf("frames of no request: %v", ns.stray)
		}
	})
}

// A stream runs 64 requests at once, and refuses more until one ends.
// Guards I16, I17.
func TestConsoleRequestsCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		connected(t, con, func(string) []inspect.Option { return []inspect.Option{inspect.MaxWatches(100)} }, "a")
		ns := con.node(t, "a")
		for range 64 {
			ns.ask(t, watchFrom(nil))
		}
		ended(t, ns.answer(t, getNode()), codes.ResourceExhausted, "64 requests run already")
		if err := ns.s.Send(cancelOf(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if g := ns.answer(t, getNode()); g.GetGetNode() == nil {
			t.Fatalf("%v", g)
		}
	})
}

// A console that sends a request with the ID of one running has its
// stream ended, which the node logs; the node connects again.
// Guards I16.
func TestConsoleDuplicateIDEndsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		logs := &records{}
		connected(t, con, func(string) []inspect.Option { return []inspect.Option{inspect.WithLogger(slog.New(logs))} }, "a")
		ns := con.node(t, "a")
		ns.ask(t, watchFrom(nil))
		f := getNode()
		f.Id = 1
		if err := ns.s.Send(f); err != nil {
			t.Fatal(err)
		}
		ns.closed(t)
		time.Sleep(time.Minute)
		if con.node(t, "a") == ns {
			t.Fatal("not connected again")
		}
		if l := logs.lines(); len(l) != 1 || !strings.Contains(l[0], "request 1 while one of that ID runs") {
			t.Fatalf("logged %v", l)
		}
	})
}

// A frame over what a console takes is not sent: an answer's request ends
// with ResourceExhausted in its place, and so does a watch, or a list.
// Guards I17, I20.
func TestConsoleFramesTooLarge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		c := connected(t, con, nil, "a")
		big := strings.Repeat("x", 5<<20)
		p, err := c.Node("a").Spawn(waiting, proc.WithInspect(func() map[string]string { return map[string]string{"big": big} }))
		if err != nil {
			t.Fatal(err)
		}
		ns := con.node(t, "a")
		ended(t, ns.answer(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_GetProcess{GetProcess: &inspectv1.GetProcessRequest{Target: byPID(p.PID()), Inspect: true}}}), codes.ResourceExhausted, "a frame over")

		got := ns.ask(t, watchFrom(nil))
		if _, err := c.Node("a").Spawn(waiting, proc.WithLabel(big)); err != nil {
			t.Fatal(err)
		}
		ended(t, next(t, got), codes.ResourceExhausted, "a frame over")
		spawn(t, c.Node("a"), 1)
		if g := ns.answer(t, getNode()); g.GetGetNode() == nil {
			t.Fatalf("the stream did not go on: %v", g)
		}
		if len(got) != 0 {
			t.Fatalf("the watch sent after its End: %v", <-got)
		}

		lists := ns.ask(t, &inspectv1.ToNode{Request: &inspectv1.ToNode_ListProcesses{ListProcesses: &inspectv1.ListProcessesRequest{}}})
		if ps := next(t, lists).GetListProcesses().GetProcesses(); len(ps) != 1 {
			t.Fatalf("%d processes before the large one, want 1", len(ps))
		}
		ended(t, next(t, lists), codes.ResourceExhausted, "a frame over")
	})
}

// A node whose ConnectTo's ctx is done cancels each request of its
// console's, then closes its side of the stream, which the console sees end
// so, not cut, and ConnectTo returns once the console has ended it.
// Guards I18.
func TestConsoleStreamClosedOnQuit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		con.hearsOut = true
		ctx, quit := context.WithCancel(t.Context())
		in := inspect.New(inspect.WithLogger(quiet))
		done := make(chan error, 1)
		c := proctest.NewWith(t, []proctest.Option{
			proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Hooks = slices.Insert(cfg.Hooks, 0, in.Hooks()) }),
			proctest.WithServices(func(n *proc.Node, _ *grpc.Server) {
				go func() { done <- in.ConnectTo(ctx, n, con.to("test")) }()
			}),
		}, "a")
		a := c.Node("a")
		ns := con.node(t, "a")
		got := ns.ask(t, watchFrom(&inspectv1.Position{Incarnation: a.ID().Incarnation}, inspectv1.EventKind_EVENT_KIND_EXITED))
		quit()
		ended(t, next(t, got), codes.Canceled, "")
		ns.closed(t)
		if !ns.hungUp {
			t.Fatal("the stream was cut, not closed")
		}
		synctest.Wait()
		con.leftOnce(t, ns)
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("ConnectTo runs on")
		}
	})
}

// A node that stops ends each watch of its console's after its last
// events, then its stream.
// Guards I18.
func TestConsoleStreamEndsWithNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		con.hearsOut = true
		c := connected(t, con, nil, "a")
		a := c.Node("a")
		ns := con.node(t, "a")
		got := ns.ask(t, watchFrom(&inspectv1.Position{Incarnation: a.ID().Incarnation}, inspectv1.EventKind_EVENT_KIND_EXITED))
		spawn(t, a, 2)
		c.Stop("a")
		if seen := watched(t, got, 2); fmt.Sprint(seen) != "[#3 #4]" && fmt.Sprint(seen) != "[#4 #3]" {
			t.Fatalf("%v", seen)
		}
		ended(t, next(t, got), codes.Unavailable, "node stopped")
		ns.closed(t)
		synctest.Wait()
		con.leftOnce(t, ns)
	})
}
