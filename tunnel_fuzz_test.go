package inspect

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// consoleStream is a console's stream that a test drives: Recv hands the
// node each frame pushed, and io.EOF once push is closed; Send keeps each
// frame the node sends, failing one that does not encode, as gRPC would,
// and one sent after CloseSend, which it keeps too. What the node reads
// and what it sends go in one log, in order, with each Leave of the node's,
// which then returns what leave does, if set.
type consoleStream struct {
	ctx    context.Context
	push   chan *inspectv1.ToNode
	mu     sync.Mutex
	log    []entry
	closed bool
	// While holding, each Send waits for release, or for ctx to end.
	holding atomic.Bool
	release chan struct{}
	leave   func(context.Context) error
}

// entry is a frame the node read, or one it sent, or the test about to
// stop the node, or the Hello of the node's Leave, or else the node closing
// its side.
type entry struct {
	read *inspectv1.ToNode
	sent *inspectv1.FromNode
	stop bool
	left *inspectv1.Hello
}

func (s *consoleStream) Recv() (*inspectv1.ToNode, error) {
	select {
	case f, ok := <-s.push:
		if !ok {
			return nil, io.EOF
		}
		s.add(entry{read: f})
		return f, nil
	case <-s.ctx.Done():
		return nil, context.Cause(s.ctx)
	}
}

func (s *consoleStream) Send(f *inspectv1.FromNode) error {
	if s.holding.Load() {
		select {
		case <-s.release:
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		}
	}
	if _, err := proto.Marshal(f); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, entry{sent: f})
	if s.closed {
		return errors.New("Send after CloseSend")
	}
	return nil
}

func (s *consoleStream) CloseSend() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.log = append(s.log, entry{})
	return nil
}

func (s *consoleStream) Leave(ctx context.Context, r *inspectv1.LeaveRequest) error {
	s.add(entry{left: r.GetHello()})
	if s.leave != nil {
		return s.leave(ctx)
	}
	return nil
}

func (s *consoleStream) add(e entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, e)
}

func (s *consoleStream) entries() []entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.log
}

// echo answers each call with what it was called with.
func echo(p *proc.Process[*wrapperspb.Int64Value]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		_ = m.Reply(m.Body, nil)
	}
}

// silent takes every message, and answers none.
func silent(p *proc.Process[*wrapperspb.Int64Value]) error {
	for {
		if _, err := p.Receive(); err != nil {
			return err
		}
	}
}

// FuzzTunnel reads bytes as frames a console sends a node on its stream:
// each of the Inspector's requests, of any target, with IDs that repeat,
// cancels, requests the node does not know, and bursts of watches past
// the requests a stream runs at once; between them, processes spawned and
// exiting, time passing, and the node stopped. The console then ends the
// stream. It checks what the node sent against the promises of the
// tunnel, and fails with the promises broken, as a quoted list of
// "Name: how".
// Guards I15, I16, I17, I18, I20.
func FuzzTunnel(f *testing.F) {
	f.Add([]byte{0, 0, 1, 0, 0, 6, 4, 1})
	f.Add([]byte{0, 0, 1, 0, 0, 6, 0, 6, 1, 0, 0, 6, 3, 1, 1, 0, 0, 1, 4, 1, 0, 1, 0, 6, 4, 1})
	f.Add([]byte{1, 5, 70, 0, 2, 0, 0, 0, 7, 9, 2, 3, 0, 0, 0, 4, 0, 1, 0})
	f.Add([]byte{0, 0, 1, 1, 4, 1, 0, 4, 2, 0, 3, 0, 1, 7, 40, 4, 1, 0, 2, 1, 5, 2, 1, 0, 7})
	f.Add([]byte{1, 0, 0, 2, 6, 1, 6, 0, 0, 3, 0, 7, 0, 7, 16, 1, 1, 0, 0})
	f.Add([]byte{0, 3, 2, 0, 8, 0, 0, 1, 7, 5, 0, 0, 2, 2, 2, 1, 2, 3, 0, 2, 5, 3, 2, 0})
	f.Add([]byte{0, 0, 1, 0, 0, 6, 7, 7, 0, 1, 0, 0, 0})
	f.Add([]byte{0, 7, 7}) // the node stopped first
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { tunnelScenario(t, ops(data)) })
	})
}

func tunnelScenario(t *testing.T, o ops) {
	opts := []Option{MaxWatches(2 * maxRequests), WithLogger(slog.New(slog.DiscardHandler)), AllowQueries("p", wrapperspb.Int64(0))}
	if o.next()%2 == 0 {
		opts = append(opts, AllowActions())
	}
	in := New(opts...)
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "fuzz", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{in.Hooks()}})
	if err != nil {
		t.Fatal(err)
	}
	in.bind(n)
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Stop(context.Background()) }() // a failed check too
	var targets []*inspectv1.Target
	for _, fn := range []func(*proc.Process[*wrapperspb.Int64Value]) error{echo, silent} {
		p, err := n.Spawn(fn, proc.WithName(fmt.Sprintf("p%d", len(targets))), proc.WithLabel("p"))
		if err != nil {
			t.Fatal(err)
		}
		targets = append(targets, &inspectv1.Target{Kind: &inspectv1.Target_Pid{Pid: p.PID().Proto()}})
	}
	targets = append(targets,
		&inspectv1.Target{Kind: &inspectv1.Target_Name{Name: "p0"}},
		&inspectv1.Target{Kind: &inspectv1.Target_Name{Name: "\xff"}},
		&inspectv1.Target{Kind: &inspectv1.Target_Pid{Pid: proc.PID{Node: "fuzz", ID: 999}.Proto()}},
		&inspectv1.Target{Kind: &inspectv1.Target_Pid{Pid: proc.PID{Node: "elsewhere", ID: 1}.Proto()}},
		nil,
	)

	ctx, cancel := context.WithCancelCause(t.Context())
	s := &consoleStream{ctx: ctx, push: make(chan *inspectv1.ToNode)}
	done := make(chan error, 1)
	go func() { done <- in.serve(t.Context(), ctx, cancel, n, s, Console{Target: "console", Cluster: "c"}) }()
	synctest.Wait() // the Hello is the log's first entry
	var served error
	ended := false
	push := func(f *inspectv1.ToNode) {
		if ended {
			return
		}
		select {
		case s.push <- f:
			synctest.Wait()
		case served = <-done:
			ended = true
		}
	}
	// over says whether serve has returned, as it does on a duplicate ID.
	over := func() bool {
		if !ended {
			select {
			case served = <-done:
				ended = true
			default:
			}
		}
		return ended
	}
	burst := uint64(100) // the IDs of bursts, apart from the others'
	for len(o) > 0 {
		switch op := o.next() % 8; {
		case op <= 3:
			push(fuzzRequest(&o, uint64(o.next()%4), targets))
		case op == 4:
			push(&inspectv1.ToNode{Id: uint64(o.next() % 4), Request: &inspectv1.ToNode_Cancel{Cancel: &inspectv1.Cancel{}}})
		case op == 5:
			for range o.next() % 72 {
				push(&inspectv1.ToNode{Id: burst, Request: &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{}}})
				burst++
			}
		case op == 6: // a process that spawns and exits
			if _, err := n.Spawn(func(*proc.Process[*wrapperspb.Int64Value]) error { return nil }); err == nil {
				synctest.Wait()
			}
		default:
			if b := o.next(); b == 7 {
				s.add(entry{stop: true})
				_ = n.Stop(t.Context())
				synctest.Wait()
				if log := s.entries(); !over() && !slices.ContainsFunc(log, closing) {
					t.Fatalf("%q", []string{fmt.Sprintf("Closed: the node stopped, and its side is open after %d frames", len(log))})
				}
			} else {
				time.Sleep(time.Duration(b) * time.Second)
			}
			synctest.Wait()
		}
	}
	var broken []string
	if !over() {
		_, open := checkTunnel(s.entries(), nil, false)
		for _, id := range open {
			broken = append(broken, fmt.Sprintf("Cancelled: request %s, cancelled, has not ended", id))
		}
		close(s.push)
		served = <-done
	}
	final, _ := checkTunnel(s.entries(), served, true)
	broken = append(broken, final...)
	if len(in.watches)+len(in.inspects)+len(in.lists) > 0 {
		broken = append(broken, fmt.Sprintf("Released: %d watches, %d inspect calls and %d lists still held", len(in.watches), len(in.inspects), len(in.lists)))
	}
	if len(broken) > 0 {
		t.Fatalf("%d frames: %q", len(s.entries()), broken)
	}
}

// fuzzRequest is a request of ID id, its kind and fields read from o.
func fuzzRequest(o *ops, id uint64, targets []*inspectv1.Target) *inspectv1.ToNode {
	f := &inspectv1.ToNode{Id: id, Caller: []string{"", "alice", "\xff"}[o.next()%3]}
	target := targets[int(o.next())%len(targets)]
	body, _ := anypb.New(wrapperspb.Int64(1))
	switch o.next() % 9 {
	case 0:
		f.Request = &inspectv1.ToNode_GetNode{GetNode: &inspectv1.GetNodeRequest{IncludeMailboxes: true}}
	case 1:
		b := o.next()
		f.Request = &inspectv1.ToNode_ListProcesses{ListProcesses: &inspectv1.ListProcessesRequest{Limit: uint32(b % 3), Order: inspectv1.Order(b / 3 % 6)}}
		if pid := target.GetPid(); b/18%2 == 1 && pid != nil {
			f.GetListProcesses().Pids = []*procv1.PID{pid}
		}
	case 2:
		f.Request = &inspectv1.ToNode_GetProcess{GetProcess: &inspectv1.GetProcessRequest{Target: target, Inspect: o.next()%2 == 0}}
	case 3:
		f.Request = &inspectv1.ToNode_Send{Send: &inspectv1.SendRequest{Target: target, Body: body}}
	case 4: // by its ID, so that the corpus reads as it did
		if id%2 == 1 {
			f.Request = &inspectv1.ToNode_Query{Query: &inspectv1.QueryRequest{Target: target, Body: body}}
		} else {
			f.Request = &inspectv1.ToNode_Call{Call: &inspectv1.CallRequest{Target: target, Body: body}}
		}
	case 5:
		f.Request = &inspectv1.ToNode_Exit{Exit: &inspectv1.ExitRequest{Target: target, Reason: []string{"", "bye", "normal"}[o.next()%3]}}
	case 6:
		f.Request = &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{}}
	case 7:
		f.Request = &inspectv1.ToNode_Watch{Watch: &inspectv1.WatchRequest{Kinds: []inspectv1.EventKind{inspectv1.EventKind(1 + o.next()%8)}}}
	} // and 8, a request the node does not know
	return f
}

// fuzzRequestOf is a request in the log, and how it went.
type fuzzRequestOf struct {
	f         *inspectv1.ToNode
	full      bool // read with maxRequests running
	cancelled bool
	frames    int
}

// closing is the node closing its side of the stream.
func closing(e entry) bool { return e.read == nil && e.sent == nil && !e.stop && e.left == nil }

// checkTunnel is what the node read and sent, against the promises of the
// tunnel, given the error serve returned once it has, which final says. It
// returns the promises broken, and the IDs of the requests cancelled and
// not ended.
func checkTunnel(log []entry, served error, final bool) (broken, cancelledOpen []string) {
	open := map[uint64]*fuzzRequestOf{}
	hello, duplicate, closed, stopped := false, false, false, false
	var sent *inspectv1.Hello
	left := 0
	for i, e := range log {
		if e.stop {
			stopped = true
			continue
		}
		if e.left != nil {
			if !stopped || !proto.Equal(e.left, sent) {
				broken = append(broken, fmt.Sprintf("Left: frame %d, the node left, stopped %v, with %v", i, stopped, e.left))
			}
			left++
			continue
		}
		if closing(e) {
			if !stopped {
				broken = append(broken, fmt.Sprintf("Closed: frame %d, the node's side closed, the node running", i))
			}
			closed = true
			continue
		}
		if f := e.read; f != nil {
			if closed { // the node answers nothing more
				continue
			}
			r, running := open[f.GetId()]
			switch {
			case f.GetCancel() != nil:
				if running {
					r.cancelled = true
				}
			case running:
				duplicate = true
				if i != lastRead(log) {
					broken = append(broken, fmt.Sprintf("Duplicate: read on after request %d, whose ID one running has", f.GetId()))
				}
			default:
				open[f.GetId()] = &fuzzRequestOf{f: f, full: len(open) == maxRequests}
			}
			continue
		}
		g := e.sent
		if closed {
			broken = append(broken, fmt.Sprintf("Closed: frame %d sent after the node's side closed", i))
			continue
		}
		if h := g.GetHello(); h != nil {
			if i != 0 || h.GetNode().GetName() != "fuzz" || h.GetCluster() != "c" || h.GetServer().GetEventsKept() == 0 || !h.GetLeaves() {
				broken = append(broken, fmt.Sprintf("Hello: frame %d: %v", i, h))
			}
			hello, sent = true, h
			continue
		}
		r := open[g.GetId()]
		if r == nil {
			broken = append(broken, fmt.Sprintf("Answered: frame %d, of ID %d, which no request running has", i, g.GetId()))
			continue
		}
		if !answers(r.f, g) {
			broken = append(broken, fmt.Sprintf("Answered: frame %d, a %T, to request %d, %T", i, g.GetAnswer(), g.GetId(), r.f.GetRequest()))
		}
		if g.GetWatch() != nil || g.GetListProcesses() != nil {
			if l := g.GetListProcesses(); l != nil && (l.GetPosition() != nil) != (r.frames == 0) {
				broken = append(broken, fmt.Sprintf("Listed: response %d of list %d, at %v", r.frames, g.GetId(), l.GetPosition()))
			}
			r.frames++
			continue
		}
		delete(open, g.GetId())
		end := g.GetEnd()
		if r.f.GetListProcesses() != nil && codes.Code(end.GetCode()) == codes.OK && r.frames == 0 {
			broken = append(broken, fmt.Sprintf("Listed: list %d ended OK with no response", g.GetId()))
		}
		refused := r.frames == 0 && end != nil && (codes.Code(end.GetCode()) == codes.ResourceExhausted || codes.Code(end.GetCode()) == codes.Unimplemented)
		if forCap := strings.Contains(end.GetMessage(), "requests run already"); r.full && !refused || !r.full && forCap {
			broken = append(broken, fmt.Sprintf("Bounded: request %d, read with %d running (full %v), ended %v", g.GetId(), maxRequests, r.full, end))
		}
	}
	if !hello {
		broken = append(broken, "Hello: none")
	}
	for id, r := range open {
		if final {
			broken = append(broken, fmt.Sprintf("Ended: request %d, a %T, never ended", id, r.f.GetRequest()))
		} else if r.cancelled {
			cancelledOpen = append(cancelledOpen, fmt.Sprint(id))
		}
	}
	if final && closed != (left == 1) {
		broken = append(broken, fmt.Sprintf("Left: the node's side closed %v, and it left %d times", closed, left))
	}
	if final && duplicate != (codes.Code(codeOf(served)) == codes.InvalidArgument) {
		broken = append(broken, fmt.Sprintf("Duplicate: a duplicate %v, the stream ended with %v", duplicate, served))
	}
	return broken, cancelledOpen
}

func lastRead(log []entry) int {
	for i := len(log) - 1; i >= 0; i-- {
		if log[i].read != nil {
			return i
		}
	}
	return -1
}

func codeOf(err error) uint32 { return end(err).GetEnd().GetCode() }

// answers says whether g is a frame that answers a request such as f.
func answers(f *inspectv1.ToNode, g *inspectv1.FromNode) bool {
	switch g.GetAnswer().(type) {
	case *inspectv1.FromNode_End:
		return true
	case *inspectv1.FromNode_GetNode:
		return f.GetGetNode() != nil
	case *inspectv1.FromNode_ListProcesses:
		return f.GetListProcesses() != nil
	case *inspectv1.FromNode_GetProcess:
		return f.GetGetProcess() != nil
	case *inspectv1.FromNode_Query:
		return f.GetQuery() != nil
	case *inspectv1.FromNode_Send:
		return f.GetSend() != nil
	case *inspectv1.FromNode_Call:
		return f.GetCall() != nil
	case *inspectv1.FromNode_Exit:
		return f.GetExit() != nil
	case *inspectv1.FromNode_Watch:
		return f.GetWatch() != nil
	}
	return false
}
