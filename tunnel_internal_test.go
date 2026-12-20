package inspect

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// served starts a node with in's hooks, stopped as the test ends, and
// serves its tunnel on a consoleStream: serve's result comes on done.
func served(t *testing.T, in *Inspector) (n *proc.Node, s *consoleStream, done chan error) {
	t.Helper()
	return servedUntil(t, in, t.Context())
}

// started is a node that in inspects, started, stopped at the end of t.
func started(t *testing.T, in *Inspector) *proc.Node {
	t.Helper()
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{in.Hooks()}})
	if err != nil {
		t.Fatal(err)
	}
	in.bind(n)
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// servedUntil is served, with quit as ConnectTo's ctx.
func servedUntil(t *testing.T, in *Inspector, quit context.Context) (n *proc.Node, s *consoleStream, done chan error) {
	t.Helper()
	n = started(t, in)
	ctx, cancel := context.WithCancelCause(t.Context())
	s = &consoleStream{ctx: ctx, push: make(chan *inspectv1.ToNode), release: make(chan struct{})}
	done = make(chan error, 1)
	go func() { done <- in.serve(quit, ctx, cancel, n, s, Console{Target: "console"}) }()
	synctest.Wait()
	return n, s, done
}

// A stream that does not take the Hello ends before any request, with the
// status it ended with, where gRPC's Send says only io.EOF.
// Guards I15.
func TestTunnelHelloNotTaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{in.Hooks()}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &consoleStream{ctx: ctx, closed: true}
		err = in.serve(t.Context(), ctx, cancel, n, s, Console{})
		if log := s.entries(); err == nil || len(log) != 1 || log[0].sent.GetHello() == nil { // the Hello alone, refused
			t.Fatalf("%v, %v", err, s.entries())
		}
		ctx, cancel = context.WithCancelCause(t.Context())
		defer cancel(nil)
		denied := status.Error(codes.Unauthenticated, "no token")
		held := []*inspectv1.ToNode{{Id: 1, Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}}}
		if err := in.serve(t.Context(), ctx, cancel, n, &endedStream{held: held, err: denied}, Console{}); err != denied {
			t.Fatalf("%v", err)
		}
	})
}

// The Hello has the same size limit and shutdown timeout as other frames.
// Guards I17, I18.
func TestTunnelHelloBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New()
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		s := &consoleStream{ctx: ctx, closed: true}
		if err := in.serve(t.Context(), ctx, cancel, n, s, Console{Cluster: strings.Repeat("x", maxFrame)}); err != errFrameTooLarge || len(s.entries()) != 0 {
			t.Errorf("oversized Hello: %v, sent %d frames", err, len(s.entries()))
		}

		ctx, cancel = context.WithCancelCause(t.Context())
		defer cancel(nil)
		s = &consoleStream{ctx: ctx}
		s.holding.Store(true)
		done := make(chan error, 1)
		go func() { done <- in.serve(t.Context(), ctx, cancel, n, s, Console{}) }()
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(s.entries()) > 0 {
			t.Fatal("closed, or left, while sending the Hello")
		}
		time.Sleep(closeWait)
		synctest.Wait()
		select {
		case err := <-done:
			if err != errNodeStopped {
				t.Fatalf("blocked Hello: %v", err)
			}
		default:
			t.Fatal("still sending the Hello after closeWait")
		}
	})
}

// A node that stops runs no request it reads from then on, whatever its
// ID: it ends those it runs, then closes its side, and ends the stream
// itself if it has not ended closeWait after the node stopped.
// Guards I18.
func TestTunnelOnceNodeStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		n, s, done := served(t, in)
		if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { _, err := p.Receive(); return err }); err != nil {
			t.Fatal(err)
		}
		s.holding.Store(true)
		push := func(f *inspectv1.ToNode) {
			s.push <- f
			synctest.Wait()
		}
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}}})
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the watch sends its first event, held
		push(&inspectv1.ToNode{Id: 2, Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}})
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}}) // the watch's ID
		s.holding.Store(false)
		close(s.release)
		synctest.Wait()

		var got []string
		for _, e := range s.entries() {
			switch {
			case closing(e):
				got = append(got, "closed")
			case e.sent.GetWatch() != nil:
				got = append(got, fmt.Sprintf("#%d", e.sent.GetWatch().GetEvent().GetSequence()))
			case e.sent.GetEnd() != nil:
				got = append(got, codes.Code(e.sent.GetEnd().GetCode()).String())
			case e.sent != nil && e.sent.GetHello() == nil:
				got = append(got, "answer to 2")
			}
		}
		if want := []string{"#1", "#2", "Unavailable", "closed"}; !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		select {
		case err := <-done:
			t.Fatalf("ended before closeWait: %v", err)
		default:
		}
		time.Sleep(closeWait)
		synctest.Wait()
		if err := <-done; err != errNodeStopped {
			t.Fatalf("%v", err)
		}
	})
}

// A node whose ConnectTo's ctx is done runs no request it reads from then
// on, whatever its ID: it says that it leaves while one still runs, cancels
// those it runs, then closes its side, and ends the stream itself if it has not
// ended closeWait after.
// Guards I18.
func TestTunnelOnceQuit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		ctx, quit := context.WithCancelCause(t.Context())
		n, s, done := servedUntil(t, in, ctx)
		for range 2 {
			if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { _, err := p.Receive(); return err }); err != nil {
				t.Fatal(err)
			}
		}
		s.holding.Store(true)
		push := func(f *inspectv1.ToNode) {
			s.push <- f
			synctest.Wait()
		}
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}}})
		left := errors.New("left")
		quit(left)
		synctest.Wait()
		if !slices.ContainsFunc(s.entries(), func(e entry) bool { return e.left != nil }) {
			t.Fatal("no Leave while the watch is stuck sending")
		}
		push(&inspectv1.ToNode{Id: 2, Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}})
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{}}}) // the watch's ID
		s.holding.Store(false)
		close(s.release)
		synctest.Wait()

		var got []string
		for _, e := range s.entries() {
			switch {
			case closing(e):
				got = append(got, "closed")
			case e.sent.GetWatch() != nil:
				got = append(got, fmt.Sprintf("#%d", e.sent.GetWatch().GetEvent().GetSequence()))
			case e.sent.GetEnd() != nil:
				got = append(got, codes.Code(e.sent.GetEnd().GetCode()).String())
			case e.sent != nil && e.sent.GetHello() == nil:
				got = append(got, "answer")
			}
		}
		if want := []string{"#1", "Canceled", "closed"}; !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		select {
		case err := <-done:
			t.Fatalf("ended before closeWait: %v", err)
		default:
		}
		time.Sleep(closeWait)
		synctest.Wait()
		if err := <-done; err != left {
			t.Fatalf("%v", err)
		}
	})
}

// A node that stops tells its console it leaves, with the Hello of its
// stream, closeWait before it may cut the stream, and waits closeWait at
// most for the answer: it logs a console that did not hear it, but one that
// does not know Leave.
// Guards I18.
func TestTunnelLeaves(t *testing.T) {
	for _, tt := range []struct {
		name   string
		leave  func(context.Context) error
		logged bool
	}{
		{"heard", func(context.Context) error { return nil }, false},
		{"not known", func(context.Context) error { return status.Error(codes.Unimplemented, "no Leave") }, false},
		{"not heard", func(context.Context) error { return status.Error(codes.Unavailable, "down") }, true},
		{"unanswered", func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs strings.Builder
				in := New(WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
				n, s, done := served(t, in)
				s.leave = tt.leave
				if err := n.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				var sent *inspectv1.Hello
				var left []*inspectv1.Hello
				for _, e := range s.entries() {
					if h := e.sent.GetHello(); h != nil {
						sent = h
					}
					if e.left != nil {
						left = append(left, e.left)
					}
				}
				if len(left) != 1 || !proto.Equal(left[0], sent) || !sent.GetLeaves() {
					t.Fatalf("the node sent %v, and left with %v", sent, left)
				}
				time.Sleep(closeWait)
				synctest.Wait()
				select {
				case err := <-done:
					if err != errNodeStopped {
						t.Fatalf("%v", err)
					}
				default:
					t.Fatal("the stream goes on")
				}
				if got := strings.Contains(logs.String(), "the console was not told the node leaves"); got != tt.logged {
					t.Errorf("logged %v: %s", got, logs.String())
				}
			})
		})
	}
}

// A node whose stream was cut as it stopped, or as its Hello went out once
// it had stopped, tells the console nothing, for the console to read the cut
// as a stop.
// Guards I18.
func TestTunnelCutNotLeft(t *testing.T) {
	left := func(e entry) bool { return e.left != nil }
	t.Run("as it stops", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			for range 20 { // the drain sees both at once, and takes either
				in := New(WithLogger(slog.New(slog.DiscardHandler)))
				n := started(t, in)
				if err := n.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancelCause(t.Context())
				cancel(errors.New("cut"))
				s := &consoleStream{ctx: ctx, push: make(chan *inspectv1.ToNode), release: make(chan struct{})}
				_ = in.serve(t.Context(), ctx, cancel, n, s, Console{Target: "console"})
				if slices.ContainsFunc(s.entries(), left) {
					t.Fatal("told the console that a node whose stream was cut leaves")
				}
			}
		})
	})
	t.Run("as its Hello goes out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			in := New(WithLogger(slog.New(slog.DiscardHandler)))
			n := started(t, in)
			ctx, cancel := context.WithCancelCause(t.Context())
			s := &consoleStream{ctx: ctx, push: make(chan *inspectv1.ToNode), release: make(chan struct{})}
			s.holding.Store(true)
			errCut := errors.New("cut")
			done := make(chan error, 1)
			go func() {
				done <- in.serve(t.Context(), ctx, cancel, n, cutOnSend{s, func() { cancel(errCut) }}, Console{Target: "console"})
			}()
			synctest.Wait()
			if err := n.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			close(s.release)
			if err := <-done; err != errCut {
				t.Fatalf("%v", err)
			}
			if slices.ContainsFunc(s.entries(), left) {
				t.Fatal("told the console that a node whose stream was cut leaves")
			}
		})
	})
}

// cutOnSend is a stream cut as soon as a frame is sent on it.
type cutOnSend struct {
	*consoleStream
	cut func()
}

func (s cutOnSend) Send(f *inspectv1.FromNode) error {
	defer s.cut()
	return s.consoleStream.Send(f)
}

// A Leave that the console has yet to answer once it has closed the stream
// is moot: the node returns without waiting for it, and logs nothing. One
// whose stream was cut is not: the console may still hear it, and the node
// waits for it as long as it would have.
// Guards I18.
func TestTunnelLeaveMoot(t *testing.T) {
	errCut := errors.New("cut")
	for name, c := range map[string]struct {
		end  func(s *consoleStream, cut context.CancelCauseFunc)
		want error
		moot bool
	}{
		"closed": {func(s *consoleStream, _ context.CancelCauseFunc) { close(s.push) }, io.EOF, true},
		"cut":    {func(_ *consoleStream, cut context.CancelCauseFunc) { cut(errCut) }, errCut, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs strings.Builder
				in := New(WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
				n := started(t, in)
				ctx, cancel := context.WithCancelCause(t.Context())
				s := &consoleStream{ctx: ctx, push: make(chan *inspectv1.ToNode), release: make(chan struct{}), leave: func(ctx context.Context) error {
					<-ctx.Done()
					return ctx.Err()
				}}
				done := make(chan error, 1)
				go func() { done <- in.serve(t.Context(), ctx, cancel, n, s, Console{Target: "console"}) }()
				synctest.Wait()
				if err := n.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				began := time.Now()
				c.end(s, cancel)
				if err := <-done; err != c.want {
					t.Fatalf("%v", err)
				}
				if waited := time.Since(began); (waited == 0) != c.moot {
					t.Fatalf("returned %v after the stream ended", waited)
				}
				if logged := logs.String(); c.moot && logged != "" || !c.moot && !strings.Contains(logged, "was not told") {
					t.Errorf("logged %q", logged)
				}
			})
		})
	}
}

// endedStream is a stream that ended with err before the Hello: gRPC's
// Send says io.EOF, and Recv the status, after the frames held.
type endedStream struct {
	held []*inspectv1.ToNode
	err  error
}

func (*endedStream) Send(*inspectv1.FromNode) error { return io.EOF }
func (*endedStream) CloseSend() error               { return nil }
func (*endedStream) Leave(context.Context, *inspectv1.LeaveRequest) error {
	return nil
}
func (s *endedStream) Recv() (*inspectv1.ToNode, error) {
	if len(s.held) > 0 {
		f := s.held[0]
		s.held = s.held[1:]
		return f, nil
	}
	return nil, s.err
}

// A node that stops ends its stream closeWait later, though a request is
// stuck sending to a console that reads nothing.
// Guards I18.
func TestTunnelEndsOnceNodeStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		n, s, done := served(t, in)
		if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { _, err := p.Receive(); return err }); err != nil {
			t.Fatal(err)
		}
		s.holding.Store(true) // and never released
		s.push <- &inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}}}
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(closeWait)
		synctest.Wait()
		select {
		case err := <-done:
			if err != errNodeStopped {
				t.Fatalf("%v", err)
			}
		default:
			t.Fatal("the stream goes on")
		}
	})
}

// A cancelled watch sends no frame more than the one it was sending,
// however far behind the node's events it is, then its End.
// Guards I16.
func TestTunnelCancelStopsWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		n, s, _ := served(t, in)
		for range 100 {
			if _, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { _, err := p.Receive(); return err }); err != nil {
				t.Fatal(err)
			}
		}
		s.holding.Store(true)
		push := func(f *inspectv1.ToNode) {
			s.push <- f
			synctest.Wait()
		}
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}}})
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Cancel{Cancel: &inspectv1.Cancel{}}})
		s.holding.Store(false)
		close(s.release)
		synctest.Wait()
		var got []string
		for _, e := range s.entries()[1:] { // after the Hello
			switch {
			case e.sent.GetWatch() != nil:
				got = append(got, fmt.Sprintf("#%d", e.sent.GetWatch().GetEvent().GetSequence()))
			case e.sent.GetEnd() != nil:
				got = append(got, codes.Code(e.sent.GetEnd().GetCode()).String())
			}
		}
		if want := []string{"#1", "Canceled"}; !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// A cancelled list sends no frame more than the one it was sending, and does
// not end as a whole one.
// Guards I16, I20.
func TestTunnelCancelStopsList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		n, s, _ := served(t, in)
		for range 2*chunkProcesses + 1 {
			if _, err := n.Spawn(silent); err != nil {
				t.Fatal(err)
			}
		}
		s.holding.Store(true)
		push := func(f *inspectv1.ToNode) {
			s.push <- f
			synctest.Wait()
		}
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_ListProcesses{ListProcesses: &inspectv1.ListProcessesRequest{}}})
		push(&inspectv1.ToNode{Id: 1, Request: &inspectv1.ToNode_Cancel{Cancel: &inspectv1.Cancel{}}})
		s.holding.Store(false)
		close(s.release)
		synctest.Wait()
		log := s.entries()
		last := log[len(log)-1].sent.GetEnd()
		if len(log) != 5 || len(log[3].sent.GetListProcesses().GetProcesses()) != chunkProcesses || codes.Code(last.GetCode()) != codes.Canceled {
			t.Fatalf("after a cancel, %d entries in the log, the last %v", len(log), last)
		}
	})
}

// A cancelled stream still reports the error the RPC returned.
func TestStreamKeepsRPCError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rpc := func(context.Context, int, func(int) error) error {
		cancel()
		return errFrameTooLarge
	}
	f := streamed(nil, 1, rpc, 0, nil)(ctx)
	if got := codes.Code(f.GetEnd().GetCode()); got != codes.ResourceExhausted {
		t.Fatalf("stream ended with %v", got)
	}
}

// A request that ended lets go of its context, which the stream's would
// hold for as long as it runs.
// Guards I17.
func TestFinishedRequestLetGo(t *testing.T) {
	s := &consoleStream{ctx: t.Context()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tn := &tunnel{s: s, running: map[uint64]context.CancelFunc{7: cancel}}
	tn.finish(7, end(nil))
	if ctx.Err() == nil || len(tn.running) != 0 {
		t.Fatalf("a request that ended: its context %v, %d running", ctx.Err(), len(tn.running))
	}
	if log := s.entries(); len(log) != 1 || log[0].sent.GetId() != 7 {
		t.Fatalf("sent %v", log)
	}
}

// A frame of maxFrame bytes is sent as it is, and one a byte longer is
// sent as ResourceExhausted, gRPC taking no message over maxFrame.
// Guards I17.
func TestTunnelFrameLimit(t *testing.T) {
	s := &consoleStream{ctx: t.Context()}
	tn := &tunnel{s: s}
	frame := func(n int) *inspectv1.FromNode {
		return &inspectv1.FromNode{Id: 7, Answer: &inspectv1.FromNode_End{End: &inspectv1.End{Message: strings.Repeat("x", n)}}}
	}
	n := maxFrame - (proto.Size(frame(maxFrame)) - maxFrame)
	if proto.Size(frame(n)) != maxFrame || proto.Size(frame(n+1)) != maxFrame+1 {
		t.Fatalf("frames of %d and %d bytes", proto.Size(frame(n)), proto.Size(frame(n+1)))
	}
	if err := tn.sendLocked(7, frame(n)); err != nil {
		t.Fatal(err)
	}
	if err := tn.sendLocked(7, frame(n+1)); err != nil {
		t.Fatal(err)
	}
	// A list, unlike a last frame, must fail the send so the RPC
	// ends with one error, not an error followed by another frame.
	list := &inspectv1.ListProcessesResponse{Processes: []*inspectv1.ProcessInfo{{Label: strings.Repeat("x", maxFrame)}}}
	if err := tn.sendLocked(7, &inspectv1.FromNode{Answer: &inspectv1.FromNode_ListProcesses{ListProcesses: list}}); err != errFrameTooLarge {
		t.Fatalf("oversized list frame: %v", err)
	}
	log := s.entries()
	if len(log) != 2 || len(log[0].sent.GetEnd().GetMessage()) != n || codes.Code(log[1].sent.GetEnd().GetCode()) != codes.ResourceExhausted || log[1].sent.GetId() != 7 {
		t.Fatalf("sent %v", log)
	}
}
