package inspect_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// query asks the process target names m through ic, waiting for d.
func query(t *testing.T, ic inspectv1.InspectorClient, target *inspectv1.Target, m proto.Message, d time.Duration) (*anypb.Any, error) {
	t.Helper()
	resp, err := ic.Query(t.Context(), &inspectv1.QueryRequest{Target: target, Body: anyOf(t, m), Timeout: durationpb.New(d)})
	return resp.GetBody(), err
}

// events is how many events node has had.
func events(t *testing.T, c *proctest.Cluster, node string) uint64 {
	t.Helper()
	resp, err := client(c, node).GetNode(t.Context(), &inspectv1.GetNodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetPosition().GetSequence()
}

// AllowCalls allows a Call of the processes with its label, with its
// messages, and nothing else: no other message or process, no Send, Exit or
// Query. What it allows is an action, logged and an event, and what it does not
// leaves no trace.
// Guards I08, I09.
func TestAllowCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &records{}
		c := cluster(t, []inspect.Option{inspect.WithLogger(slog.New(log)), inspect.AllowCalls("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		for name, label := range map[string]string{"s": "set", "other": "sets"} {
			if _, err := n.Spawn(answering, proc.WithName(name), proc.WithLabel(label)); err != nil {
				t.Fatal(err)
			}
		}
		before := events(t, c, "a")
		call := func(name string, m proto.Message) error {
			_, err := ic.Call(t.Context(), &inspectv1.CallRequest{Target: byName(name), Body: anyOf(t, m)})
			return err
		}
		says(t, call("other", ping(1)), codes.PermissionDenied, `no call "google.protobuf.Int64Value" of a process labelled "sets" (AllowCalls`)
		says(t, call("s", wrapperspb.String("")), codes.PermissionDenied, `"google.protobuf.StringValue"`)
		_, err := ic.Call(t.Context(), &inspectv1.CallRequest{Target: byName("s")})
		code(t, err, codes.PermissionDenied)
		_, err = query(t, ic, byName("s"), ping(1), 0)
		code(t, err, codes.PermissionDenied)
		_, err = ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("s"), Body: anyOf(t, ping(1))})
		says(t, err, codes.PermissionDenied, "AllowActions")
		_, err = ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byName("s")})
		says(t, err, codes.PermissionDenied, "AllowActions")
		code(t, call("nobody", ping(1)), codes.NotFound)
		if l, now := log.lines(), events(t, c, "a"); len(l) != 0 || now != before {
			t.Fatalf("refused, and logged %v, with %d events", l, now-before)
		}

		if err := call("s", ping(1)); err != nil {
			t.Fatal(err)
		}
		if l, now := log.lines(), events(t, c, "a"); len(l) != 1 || !strings.Contains(l[0], "method=call caller=bufconn") || now != before+1 {
			t.Fatalf("allowed, and logged %v, with %d events", l, now-before)
		}
	})
}

// A client is told what it may call and query, each once and in order.
// Guards I08.
func TestAllowedSaid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		str, i64, b := wrapperspb.String(""), ping(0), wrapperspb.Bool(false)
		c := cluster(t, []inspect.Option{
			inspect.AllowQueries("b", str), inspect.AllowQueries("a", str, i64), inspect.AllowQueries("b", b, str), inspect.AllowCalls("\xff", i64),
		}, nil, "a")
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		said := func(as []*inspectv1.Allowed) string {
			var out []string
			for _, a := range as {
				out = append(out, a.GetLabel()+" "+strings.TrimPrefix(a.GetType(), "google.protobuf."))
			}
			return strings.Join(out, ", ")
		}
		s := resp.GetServer()
		if got := said(s.GetQueries()); got != "a Int64Value, a StringValue, b BoolValue, b StringValue" {
			t.Errorf("queries: %s", got)
		}
		if got := said(s.GetCalls()); got != "� Int64Value" || s.GetActions() {
			t.Errorf("calls: %s, actions %v", got, s.GetActions())
		}
	})
}

// A query is answered as a call is, and is no action: it is not logged, and
// is no event. AllowActions allows none.
// Guards I13, I21.
func TestQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &records{}
		c := cluster(t, []inspect.Option{inspect.WithLogger(slog.New(log)), inspect.AllowActions(), inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		for name, label := range map[string]string{"s": "set", "other": "sets"} {
			if _, err := n.Spawn(answering, proc.WithName(name), proc.WithLabel(label)); err != nil {
				t.Fatal(err)
			}
		}
		before := events(t, c, "a")
		ask := func(name string, m proto.Message) error {
			_, err := query(t, ic, byName(name), m, 0)
			return err
		}
		got, err := query(t, ic, byName("s"), ping(1), 0)
		var answer wrapperspb.StringValue
		if err != nil || got.UnmarshalTo(&answer) != nil || answer.GetValue() != "pong" {
			t.Fatal(got, err)
		}
		err = ask("s", ping(2))
		code(t, err, codes.Unknown)
		if msg := status.Convert(err).Message(); msg != "refused" {
			t.Errorf("message %q", msg)
		}
		code(t, ask("s", ping(4)), codes.Internal)
		says(t, ask("other", ping(1)), codes.PermissionDenied, `no query "google.protobuf.Int64Value" of a process labelled "sets" (AllowQueries)`)
		says(t, ask("s", wrapperspb.String("")), codes.PermissionDenied, `"google.protobuf.StringValue"`)
		code(t, ask("nobody", ping(1)), codes.NotFound)
		_, err = ic.Query(t.Context(), &inspectv1.QueryRequest{Target: byName("s"), Body: &anypb.Any{TypeUrl: "type.googleapis.com/google.protobuf.Int64Value", Value: []byte{0xff}}})
		says(t, err, codes.InvalidArgument, "body")
		if l, now := log.lines(), events(t, c, "a"); len(l) != 0 || now != before {
			t.Fatalf("logged %v, with %d events", l, now-before)
		}
	})
}

// A query waits as long as its client says, 1s if it does not and 10s at
// most. One whose client gave up is in the process's mailbox still, so the
// process is sent no other until it has answered: however many ask, a process
// that is stuck holds one.
// Guards I12, I21.
func TestQueriesOfAStuckProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		release := make(chan struct{})
		s, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			select {
			case <-release:
			case <-p.Context().Done():
			}
			return answering(p)
		}, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			asked, want time.Duration
			says        string
		}{
			{30 * time.Millisecond, 30 * time.Millisecond, "has not answered: "},
			{time.Hour, 10 * time.Second, "has not answered the query before"},
			{0, time.Second, "has not answered the query before"},
			{-time.Second, time.Second, "has not answered the query before"},
		} {
			start := time.Now()
			_, err := query(t, ic, byPID(s.PID()), ping(1), tc.asked)
			says(t, err, codes.DeadlineExceeded, tc.says)
			if waited := time.Since(start); waited != tc.want {
				t.Errorf("timeout %v: waited %v, want %v", tc.asked, waited, tc.want)
			}
		}
		got := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := query(t, ic, byPID(s.PID()), ping(1), 5*time.Second)
				got <- err
			}()
		}
		synctest.Wait()
		if p, _ := n.Process(s.PID()); p.Mailbox.Depth != 1 {
			t.Fatalf("%d queries in the mailbox", p.Mailbox.Depth)
		}
		close(release)
		for range 2 {
			if err := <-got; err != nil {
				t.Fatal(err)
			}
		}
		if p, _ := n.Process(s.PID()); p.Received != 3 {
			t.Fatalf("%d queries received", p.Received)
		}
	})
}

// A process that takes a query and answers none is sent no more. Its exit
// ends the query.
// Guards I21.
func TestQueryNeverAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		s, err := n.Spawn(waiting, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			_, err := query(t, ic, byPID(s.PID()), ping(1), time.Second)
			code(t, err, codes.DeadlineExceeded)
		}
		if p, _ := n.Process(s.PID()); p.Received != 1 || p.Unanswered != 1 {
			t.Fatalf("%d queries received, %d not answered", p.Received, p.Unanswered)
		}
		got := make(chan error, 1)
		go func() { _, err := query(t, ic, byPID(s.PID()), ping(1), 10*time.Second); got <- err }()
		synctest.Wait()
		if err := n.Exit(t.Context(), s.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		code(t, <-got, codes.NotFound)
	})
}

// Queries count among MaxInspects, each for as long as its client waits for its
// process: those that wait for their turn do not, so a process that is stuck
// takes one, however many ask it. As many may wait for their turn, and one more
// is refused.
// Guards I12.
func TestQueriesCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.MaxInspects(2), inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		s, _ := n.Spawn(answering, proc.WithLabel("set"))
		ctx, cancel := context.WithCancel(t.Context())
		gave := make(chan error, 4)
		var stuck proc.PID
		stick := func(clients int) {
			p, _ := n.Spawn(waiting, proc.WithLabel("set"))
			stuck = p.PID()
			for range clients {
				go func() {
					_, err := ic.Query(ctx, &inspectv1.QueryRequest{Target: byPID(p.PID()), Body: anyOf(t, ping(1))})
					gave <- err
				}()
			}
			synctest.Wait()
		}
		ask := func() error { _, err := query(t, ic, byPID(s.PID()), ping(1), 0); return err }
		stick(3)
		if err := ask(); err != nil {
			t.Fatalf("with one process stuck: %v", err)
		}
		_, err := query(t, ic, byPID(stuck), ping(1), 0)
		says(t, err, codes.ResourceExhausted, "2 queries wait for their process to answer another already")
		stick(1)
		says(t, ask(), codes.ResourceExhausted, "2 inspect calls run already")
		_, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(s.PID()), Inspect: true})
		code(t, err, codes.ResourceExhausted)
		cancel()
		for range cap(gave) {
			code(t, <-gave, codes.Canceled)
		}
		synctest.Wait()
		if err := ask(); err != nil {
			t.Fatalf("with the others given up: %v", err)
		}
		_, err = query(t, ic, byPID(stuck), ping(1), 0)
		says(t, err, codes.DeadlineExceeded, "the query before")
	})
}

// A heldAnswer waits for release when the Inspector encodes it.
type heldAnswer struct {
	proto.Message
	release <-chan struct{}
}

func (a heldAnswer) ProtoReflect() protoreflect.Message {
	<-a.release
	return a.Message.ProtoReflect()
}

// A query gives up its slot before the next takes its turn, even while the
// first answer is being encoded.
// Guards I12, I21.
func TestQueryHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.MaxInspects(1), inspect.AllowQueries("set", ping(0)))
		reply, release := make(chan struct{}), make(chan struct{})
		p, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			<-reply
			_ = m.Reply(heldAnswer{m.Body, release}, nil)
			return answering(p)
		}, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ask := func() <-chan error {
			done := make(chan error, 1)
			req := &inspectv1.QueryRequest{Target: byPID(p.PID()), Body: anyOf(t, ping(1))}
			go func() { _, err := in.Query(t.Context(), req); done <- err }()
			synctest.Wait()
			return done
		}
		first, second := ask(), ask()
		close(reply)
		synctest.Wait()
		if len(first) != 0 || len(second) != 1 {
			t.Error("the second query should finish while the first answer is held")
		}
		close(release)
		if err := <-second; err != nil {
			t.Fatalf("next in line: %v", err)
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
	})
}

// A process is asked the queries that wait for it in the order they came, but
// those whose clients have given up.
// Guards I21.
func TestQueriesInLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		got := make(chan int64, 5)
		s, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m.Body.GetValue()
				time.Sleep(time.Second)
				_ = m.Reply(m.Body, nil)
			}
		}, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ended := make(chan error, 5)
		for i, wait := range []time.Duration{10 * time.Second, 10 * time.Second, 1500 * time.Millisecond, 10 * time.Second, 10 * time.Second} {
			go func() { _, err := query(t, ic, byPID(s.PID()), ping(int64(i)), wait); ended <- err }()
			synctest.Wait()
		}
		for _, want := range []int64{0, 1, 3, 4} {
			if v := next(t, got); v != want {
				t.Fatalf("asked %d, want %d", v, want)
			}
		}
		failed := 0
		for range 5 {
			if err := next(t, ended); err != nil {
				code(t, err, codes.DeadlineExceeded)
				failed++
			}
		}
		if failed != 1 {
			t.Fatalf("%d queries not answered", failed)
		}
	})
}

// A process is not asked for a client that has given up already.
// Guards I21.
func TestQueryCancelledIsNotAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, n := alone(t)
		s, err := n.Spawn(answering, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for range 20 { // its turn has come too, and either may be seen first
			_, err = in.Query(ctx, &inspectv1.QueryRequest{Target: byPID(s.PID()), Body: anyOf(t, ping(1))})
			code(t, err, codes.Canceled)
		}
		synctest.Wait()
		if p, _ := n.Process(s.PID()); p.Received != 0 {
			t.Fatal("asked")
		}
		if _, err = in.Query(t.Context(), &inspectv1.QueryRequest{Target: byPID(s.PID()), Body: anyOf(t, ping(1))}); err != nil {
			t.Fatal(err)
		}
	})
}

// alone is a node and its Inspector, which allows a ping as a query of the
// processes labelled set, for a test to call by itself.
func alone(t *testing.T) (*inspect.Inspector, *proc.Node) {
	t.Helper()
	in := inspect.New(inspect.WithLogger(quiet), inspect.AllowQueries("set", ping(0)))
	n, err := proc.NewNode(proc.Config{Name: "a", Admit: proc.AdmitAll, Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{in.Hooks()}})
	if err != nil {
		t.Fatal(err)
	}
	in.Register(grpc.NewServer(), n)
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return in, n
}

// A query waits no longer than its node runs, nor does what it leaves behind,
// though its process outlives the node.
// Guards I21.
func TestQueryOnceNodeStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, n := alone(t)
		release := make(chan struct{})
		s, err := n.Spawn(func(*proc.Process[*wrapperspb.Int64Value]) error { <-release; return nil }, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ask := func() error {
			_, err := in.Query(t.Context(), &inspectv1.QueryRequest{Target: byPID(s.PID()), Body: anyOf(t, ping(1)), Timeout: durationpb.New(10 * time.Second)})
			return err
		}
		before := make(chan error, 1)
		go func() { before <- ask() }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := n.Stop(ctx); err == nil {
			t.Fatal("the process did not outlive its node")
		}
		code(t, next(t, before), codes.Unavailable)
		start := time.Now()
		for range 2 {
			code(t, ask(), codes.Unavailable)
		}
		if d := time.Since(start); d != 0 {
			t.Fatalf("waited %v", d)
		}
		close(release)
	})
}

// However many processes are asked, and however soon their clients give up, 64
// have a query to answer at once. One that ends makes room for another.
// Guards I12.
func TestQueriesUnansweredCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		ask := func() (proc.PID, error) {
			p, err := n.Spawn(waiting, proc.WithLabel("set"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = query(t, ic, byPID(p.PID()), ping(1), 1)
			return p.PID(), err
		}
		var last proc.PID
		for range 64 {
			p, err := ask()
			code(t, err, codes.DeadlineExceeded)
			last = p
		}
		_, err := ask()
		says(t, err, codes.ResourceExhausted, "64 processes have a query to answer already")
		_, err = query(t, ic, byPID(last), ping(1), 1)
		code(t, err, codes.DeadlineExceeded)
		if err := n.Exit(t.Context(), last, "done"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_, err = ask()
		code(t, err, codes.DeadlineExceeded)
	})
}

// A process is told the query's deadline, not of an earlier cancellation.
// Guards I21.
func TestQueryDeadlineTold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0))}, nil, "a")
		waited := make(chan time.Duration, 1)
		s, err := c.Node("a").Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				start := time.Now()
				ctx, cancel := m.Context(p.Context())
				<-ctx.Done()
				cancel()
				waited <- time.Since(start)
				time.Sleep(time.Second) // its client gives up first
				_ = m.Reply(m.Body, nil)
			}
		}, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		req := &inspectv1.QueryRequest{Target: byPID(s.PID()), Body: anyOf(t, ping(1)), Timeout: durationpb.New(3 * time.Second)}
		done := make(chan error, 1)
		go func() { _, err := client(c, "a").Query(ctx, req); done <- err }()
		synctest.Wait()
		cancel()
		code(t, <-done, codes.Canceled)
		if d := next(t, waited); d != 3*time.Second {
			t.Fatalf("the handler waited %v", d)
		}
	})
}

// A query that its process cannot take is told to its client, and is no event.
// What else the process cannot take is one, with a query of it unanswered or
// not.
// Guards I21.
func TestRefusedQueryIsNoEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowQueries("set", ping(0), wrapperspb.String(""))}, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		full, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			<-p.Context().Done()
			return nil
		}, proc.WithLabel("set"), proc.WithMailboxLimit(1))
		if err != nil {
			t.Fatal(err)
		}
		before := events(t, c, "a")
		_, err = query(t, ic, byPID(full.PID()), wrapperspb.String(""), 0)
		code(t, err, codes.InvalidArgument) // a type it does not take
		_, err = query(t, ic, byPID(full.PID()), ping(1), 0)
		code(t, err, codes.DeadlineExceeded) // in its mailbox
		if now := events(t, c, "a"); now != before {
			t.Fatalf("%d events", now-before)
		}
		_ = full.Send(t.Context(), n, ping(1))
		if now := events(t, c, "a"); now != before+1 {
			t.Fatalf("%d events of a message that is no query", now-before)
		}

		other, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			<-p.Context().Done()
			return nil
		}, proc.WithLabel("set"), proc.WithMailboxLimit(1))
		if err != nil {
			t.Fatal(err)
		}
		_ = other.Send(t.Context(), n, ping(1))
		before = events(t, c, "a")
		for range 3 {
			_, err = query(t, ic, byPID(other.PID()), ping(1), 0)
			code(t, err, codes.ResourceExhausted)
		}
		if now := events(t, c, "a"); now != before {
			t.Fatalf("%d events of a full mailbox", now-before)
		}
	})
}

// A panic in what the application gave, WithCaller's func or a hook of the
// node's, is the query's own, as it is a call's: who recovers it can query the
// process again.
// Guards I21.
func TestQueryPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var caller, hook bool
		in := inspect.New(inspect.WithLogger(quiet), inspect.AllowQueries("set", ping(0)), inspect.WithCaller(func(context.Context) string {
			if caller {
				panic("no caller")
			}
			return ""
		}))
		c := proctest.NewWith(t, []proctest.Option{
			proctest.WithConfig(func(_ string, cfg *proc.Config) {
				cfg.Hooks = append(cfg.Hooks, in.Hooks(), proc.Hooks{OnSend: func(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
					if hook {
						panic("no hook")
					}
					return md, nil
				}})
			}),
			proctest.WithServices(func(n *proc.Node, s *grpc.Server) { in.Register(s, n) }),
		}, "a")
		s, err := c.Node("a").Spawn(answering, proc.WithLabel("set"))
		if err != nil {
			t.Fatal(err)
		}
		ask := func() (recovered any, err error) {
			defer func() { recovered = recover() }()
			_, err = in.Query(t.Context(), &inspectv1.QueryRequest{Target: byPID(s.PID()), Body: anyOf(t, ping(1))})
			return nil, err
		}
		for _, tc := range []struct {
			caller, hook bool
			want         string
		}{{true, false, "no caller"}, {false, true, "no hook"}, {false, false, "<nil>"}} {
			caller, hook = tc.caller, tc.hook
			r, err := ask()
			if err != nil || !strings.HasPrefix(fmt.Sprint(r), tc.want) {
				t.Errorf("want a panic %s, got %v and %v", tc.want, r, err)
			}
		}
	})
}

// told is a process that answers each message with the caller its metadata
// names, and keeps it in got.
func told(got chan<- string) func(*proc.Process[*wrapperspb.Int64Value]) error {
	return func(p *proc.Process[*wrapperspb.Int64Value]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m.Metadata[inspect.CallerKey]
			_ = m.Reply(m.Body, nil)
		}
	}
}

// A process is told who asked, by the name that an action is logged with: as
// WithCaller reads it on the port, and as the console names it on its stream.
// Guards I22.
func TestCallerTold(t *testing.T) {
	user := func(ctx context.Context) string {
		md, _ := metadata.FromIncomingContext(ctx)
		return strings.Join(md.Get("user"), ",")
	}
	opts := []inspect.Option{inspect.AllowActions(), inspect.AllowQueries("set", ping(0)), inspect.WithCaller(user)}
	target, body := byName("s"), anyOf(t, ping(1))
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, opts, nil, "a")
		ic, got := client(c, "a"), make(chan string, 1)
		if _, err := c.Node("a").Spawn(told(got), proc.WithName("s"), proc.WithLabel("set")); err != nil {
			t.Fatal(err)
		}
		for name, want := range map[string]string{"ann": "ann", "": "", strings.Repeat("x", 2000): strings.Repeat("x", 1024)} {
			ctx := metadata.AppendToOutgoingContext(t.Context(), "user", name)
			for method, do := range map[string]func() error{
				"send":  func() error { _, err := ic.Send(ctx, &inspectv1.SendRequest{Target: target, Body: body}); return err },
				"call":  func() error { _, err := ic.Call(ctx, &inspectv1.CallRequest{Target: target, Body: body}); return err },
				"query": func() error { _, err := ic.Query(ctx, &inspectv1.QueryRequest{Target: target, Body: body}); return err },
			} {
				if err := do(); err != nil {
					t.Fatal(method, err)
				}
				if who := next(t, got); who != want {
					t.Errorf("%s by %q: the process is told %q", method, name, who)
				}
			}
		}
	})
	synctest.Test(t, func(t *testing.T) {
		con := newConsole(t)
		c := connected(t, con, func(string) []inspect.Option { return opts }, "a")
		got := make(chan string, 1)
		if _, err := c.Node("a").Spawn(told(got), proc.WithName("s"), proc.WithLabel("set")); err != nil {
			t.Fatal(err)
		}
		for name, want := range map[string]string{"ann": "ann", "": "passthrough:///console"} {
			g := con.node(t, "a").answer(t, &inspectv1.ToNode{Caller: name, Request: &inspectv1.ToNode_Query{Query: &inspectv1.QueryRequest{Target: target, Body: body}}})
			if g.GetQuery().GetBody() == nil {
				t.Fatal(g)
			}
			if who := next(t, got); who != want {
				t.Errorf("by %q: the process is told %q", name, who)
			}
		}
	})
}
