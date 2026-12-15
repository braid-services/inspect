package inspect_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// solo is a node of its own with an Inspector the test calls directly, not
// over gRPC.
func solo(t *testing.T, opts ...inspect.Option) (*proc.Node, *inspect.Inspector) {
	t.Helper()
	in := inspect.New(opts...)
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "solo", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{in.Hooks()}})
	if err != nil {
		t.Fatal(err)
	}
	in.Register(grpc.NewServer(), n)
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n, in
}

// stream is the server's stream of a Watch or a list: Send passes each
// response to sent, or fails with err.
type stream[R any] struct {
	grpc.ServerStream
	ctx  context.Context
	sent chan R
	err  error
}

func (s *stream[R]) Context() context.Context { return s.ctx }
func (s *stream[R]) Send(r R) error {
	if s.err != nil {
		return s.err
	}
	select {
	case s.sent <- r:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// watchDirect runs in's Watch on a stream that buffers n responses, and
// returns the stream and the channel Watch's error comes on.
func watchDirect(ctx context.Context, in *inspect.Inspector, req *inspectv1.WatchRequest, n int) (*stream[*inspectv1.WatchResponse], <-chan error) {
	s, done := &stream[*inspectv1.WatchResponse]{ctx: ctx, sent: make(chan *inspectv1.WatchResponse, n)}, make(chan error, 1)
	go func() { done <- in.Watch(req, s) }()
	return s, done
}

// listDirect is watchDirect for a list.
func listDirect(ctx context.Context, in *inspect.Inspector, req *inspectv1.ListProcessesRequest, n int) (*stream[*inspectv1.ListProcessesResponse], <-chan error) {
	s, done := &stream[*inspectv1.ListProcessesResponse]{ctx: ctx, sent: make(chan *inspectv1.ListProcessesResponse, n)}, make(chan error, 1)
	go func() { done <- in.ListProcesses(req, s) }()
	return s, done
}

// spawn spawns n processes that exit when the node stops.
func spawn(t *testing.T, node *proc.Node, n int) {
	t.Helper()
	for range n {
		if _, err := node.Spawn(waiting); err != nil {
			t.Fatal(err)
		}
	}
}

// describe is a response as "#seq" for an event and "gap→inc:seq" for a gap.
func describe(r *inspectv1.WatchResponse) string {
	if g := r.GetGap(); g != nil {
		return fmt.Sprintf("gap→%d:%d", g.GetNext().GetIncarnation(), g.GetNext().GetSequence())
	}
	return fmt.Sprintf("#%d", r.GetEvent().GetSequence())
}

// take reads n responses.
func take(t *testing.T, got <-chan *inspectv1.WatchResponse, n int) []string {
	t.Helper()
	var out []string
	for range n {
		out = append(out, describe(next(t, got)))
	}
	return out
}

// A watch follows on from the client's position, from what the node still
// holds, and says when it skips what the node no longer does.
// Guards I01, I02, I03.
func TestWatchFrom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.KeepEvents(4))
		inc := n.ID().Incarnation
		spawn(t, n, 3) // events 1-3
		from := func(inc, seq uint64) *inspectv1.WatchRequest {
			return &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: inc, Sequence: seq}}
		}
		check := func(req *inspectv1.WatchRequest, want ...string) {
			t.Helper()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s, done := watchDirect(ctx, in, req, 16)
			if got := take(t, s.sent, len(want)); !slices.Equal(got, want) {
				t.Fatalf("from %v: got %v, want %v", req.GetFrom(), got, want)
			}
			synctest.Wait()
			if len(s.sent) != 0 {
				t.Fatalf("from %v: more: %v", req.GetFrom(), describe(<-s.sent))
			}
			if len(done) != 0 {
				t.Fatalf("from %v: ended: %v", req.GetFrom(), <-done)
			}
		}
		check(from(inc, 0), "#1", "#2", "#3")
		check(from(inc, 2), "#3")
		check(from(inc, 3)) // the last event: nothing yet, and no error
		// Another incarnation's, the ring one short of full.
		check(from(inc-1, 2), fmt.Sprintf("gap→%d:1", inc), "#1", "#2", "#3")
		spawn(t, n, 3) // events 4-6; the node holds 3-6
		check(from(inc, 2), "#3", "#4", "#5", "#6")
		check(from(inc, 1), fmt.Sprintf("gap→%d:3", inc), "#3", "#4", "#5", "#6")
		check(from(inc, 0), fmt.Sprintf("gap→%d:3", inc), "#3", "#4", "#5", "#6")
		// Another incarnation's position: everything it knew is gone.
		check(from(inc-1, 5), fmt.Sprintf("gap→%d:3", inc), "#3", "#4", "#5", "#6")

		err := in.Watch(from(inc, 7), &stream[*inspectv1.WatchResponse]{ctx: t.Context()})
		code(t, err, codes.InvalidArgument)

		// No position: from the next event.
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{}, 16)
		synctest.Wait()
		spawn(t, n, 1)
		if got := take(t, s.sent, 1); got[0] != "#7" {
			t.Fatalf("got %v", got)
		}
	})
}

// A watcher that falls behind is told of the events it skipped, and goes on
// from the oldest the node holds.
func TestWatchOvertaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.KeepEvents(4))
		inc := n.ID().Incarnation
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{}, 0) // every Send waits for the test
		synctest.Wait()
		spawn(t, n, 1) // event 1: the watch sends it, and waits
		synctest.Wait()
		spawn(t, n, 8) // events 2-9: the node holds 6-9
		want := []string{"#1", fmt.Sprintf("gap→%d:6", inc), "#6", "#7", "#8", "#9"}
		if got := take(t, s.sent, len(want)); !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// A hook never waits for a watcher: a watch that sends nothing for as long
// as the node runs holds up no spawn or exit.
// Guards I06.
func TestHooksDoNotWaitForWatchers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.KeepEvents(4))
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{}, 0) // nothing taken
		synctest.Wait()
		for range 100 {
			w, err := n.Spawn(waiting)
			if err != nil {
				t.Fatal(err)
			}
			reason := exited(t, n, w.PID())
			_ = n.Exit(t.Context(), w.PID(), "done")
			reason()
		}
		if len(s.sent) != 0 {
			t.Fatal("taken")
		}
	})
}

// A watch sends what the ring holds in batches, one after another, with no
// new event to wake it.
func TestWatchBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.KeepEvents(600))
		spawn(t, n, 300)
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}, 400)
		synctest.Wait()
		if len(s.sent) != 300 {
			t.Fatalf("sent %d of 300", len(s.sent))
		}
	})
}

// A watch sends only the kinds asked for, and counts the others as seen.
// Guards I04.
func TestWatchKinds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t)
		w, _ := n.Spawn(waiting)
		reason := exited(t, n, w.PID())
		_ = n.Exit(t.Context(), w.PID(), "drained")
		reason()
		spawn(t, n, 1)
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{
			From:  &inspectv1.Position{Incarnation: n.ID().Incarnation},
			Kinds: []inspectv1.EventKind{inspectv1.EventKind_EVENT_KIND_EXITED},
		}, 16)
		r := <-s.sent
		if r.GetEvent().GetSequence() != 2 || r.GetEvent().GetExited().GetReason() != "drained" {
			t.Fatalf("%v", r)
		}
		synctest.Wait()
		if len(s.sent) != 0 {
			t.Fatalf("more: %v", <-s.sent)
		}
	})
}

// feed is a Membership whose events the test sends.
type feed chan proc.MemberEvent

func (f feed) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	out := make(chan proc.MemberEvent)
	go func() {
		defer close(out)
		for {
			select {
			case ev := <-f:
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Every kind of event, as the node reports it.
// Guards I14.
func TestWatchEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		members := feed(make(chan proc.MemberEvent))
		c := cluster(t, nil, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Membership = members
			}
		})}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		got, _ := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: a.ID().Incarnation}})

		members <- proc.MemberEvent{Member: proc.Member{Name: "z", Metadata: map[string]string{"zone": "eu"}}, Up: true}
		synctest.Wait()
		w, _ := a.Spawn(waiting, proc.WithName("w"), proc.WithLabel("l\xff"))
		reason := exited(t, a, w.PID())
		_ = a.Exit(t.Context(), w.PID(), "bad \xff")
		reason()
		nobody := proc.PID{Node: "a", Incarnation: a.ID().Incarnation, ID: 999}
		_ = proc.AddrOf[*inspectv1.Event](nobody).Send(t.Context(), a, &inspectv1.Event{})
		r, _ := b.Spawn(waiting)
		_ = r.Send(t.Context(), a, ping(1))
		synctest.Wait()
		c.Kill("b")
		members <- proc.MemberEvent{Member: proc.Member{Name: "z"}}

		var lines []string
		for len(lines) < 7 {
			ev := next(t, got).GetEvent()
			if ev.GetTime() == nil {
				t.Fatalf("no time: %v", ev)
			}
			var line string
			switch k := ev.GetKind().(type) {
			case *inspectv1.Event_MemberUp:
				line = fmt.Sprintf("member up %s %v", k.MemberUp.GetId().GetName(), k.MemberUp.GetMetadata())
			case *inspectv1.Event_Spawned:
				line = fmt.Sprintf("spawned %d %q %s", k.Spawned.GetPid().GetId(), k.Spawned.GetName(), k.Spawned.GetLabel())
			case *inspectv1.Event_Exited:
				line = fmt.Sprintf("exited %d %q", k.Exited.GetProcess().GetPid().GetId(), k.Exited.GetReason())
			case *inspectv1.Event_DeadLetter:
				d := k.DeadLetter
				line = fmt.Sprintf("dead letter %d→%d %s %s", d.GetFrom().GetId(), d.GetTo().GetId(), d.GetType(), d.GetReason())
			case *inspectv1.Event_LinkUp:
				line = "link up " + k.LinkUp.GetName()
			case *inspectv1.Event_LinkDown:
				line = "link down " + k.LinkDown.GetPeer().GetName()
			case *inspectv1.Event_MemberDown:
				line = "member down " + k.MemberDown.GetId().GetName()
			default:
				t.Fatalf("event %v", ev)
			}
			lines = append(lines, line)
		}
		want := []string{
			"member up z map[zone:eu]",
			fmt.Sprintf("spawned %d \"w\" l\uFFFD", w.PID().ID),
			fmt.Sprintf("exited %d \"bad \uFFFD\"", w.PID().ID),
			"dead letter 0→999 braid.inspect.v1.Event noproc",
			"link up b",
			"link down b",
			"member down z",
		}
		if strings.Join(lines, "\n") != strings.Join(want, "\n") {
			t.Fatalf("events\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
		}
	})
}

// Watches run up to MaxWatches at once; one more is refused, until one ends.
// Guards I12.
func TestWatchesCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.MaxWatches(1)}, nil, "a")
		ctx, cancel := context.WithCancel(t.Context())
		_, end := watch(t, ctx, c, "a", &inspectv1.WatchRequest{})
		synctest.Wait()
		_, refused := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{})
		synctest.Wait()
		code(t, *refused, codes.ResourceExhausted)
		cancel()
		synctest.Wait()
		code(t, *end, codes.Canceled)
		got, _ := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{})
		synctest.Wait()
		spawn(t, c.Node("a"), 1)
		if r := next(t, got); r.GetEvent().GetSpawned() == nil {
			t.Fatalf("%v", r)
		}
	})
}

// A watch ends once the node has stopped, after the last of its events:
// the exits of its processes as it stopped too.
// Guards I07.
func TestWatchEndsWhenNodeStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t)
		spawn(t, n, 3)
		s, done := watchDirect(t.Context(), in, &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}, 1024)
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		err := <-done
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "inspect: node stopped" {
			t.Fatalf("got %v", err)
		}
		var reasons []string
		for range 6 {
			ev := (<-s.sent).GetEvent()
			if x := ev.GetExited(); x != nil {
				reasons = append(reasons, x.GetReason())
			}
		}
		if !slices.Equal(reasons, []string{"shutdown", "shutdown", "shutdown"}) || len(s.sent) != 0 {
			t.Fatalf("exits %v, %d more", reasons, len(s.sent))
		}
	})
}

// A call that has reached proc owes an event even if the node stops while
// the Inspector encodes the answer.
// Guards I07, I09.
func TestWatchDrainsActions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.AllowActions(), inspect.WithLogger(quiet))
		release := make(chan struct{})
		p, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(heldAnswer{m.Body, release}, nil)
			return waiting(p)
		})
		if err != nil {
			t.Fatal(err)
		}
		s, done := watchDirect(t.Context(), in, &inspectv1.WatchRequest{Kinds: []inspectv1.EventKind{inspectv1.EventKind_EVENT_KIND_ACTION}}, 1)
		req := &inspectv1.CallRequest{Target: byPID(p.PID()), Body: anyOf(t, ping(1))}
		called := make(chan error, 1)
		go func() { _, err := in.Call(t.Context(), req); called <- err }()
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		close(release)
		if err := <-called; err != nil {
			t.Fatal(err)
		}
		code(t, <-done, codes.Unavailable)
		if len(s.sent) != 1 || (<-s.sent).GetEvent().GetAction().GetMethod() != "call" {
			t.Fatal("watch ended without the call")
		}
	})
}

// An action still looking up its caller when the node stops never starts.
// Guards I07.
func TestActionAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		n, in := solo(t, inspect.AllowActions(), inspect.WithLogger(quiet), inspect.WithCaller(func(context.Context) string {
			<-release
			return "ann"
		}))
		p, err := n.Spawn(waiting)
		if err != nil {
			t.Fatal(err)
		}
		req := &inspectv1.SendRequest{Target: byPID(p.PID()), Body: anyOf(t, ping(1))}
		done := make(chan error, 1)
		go func() { _, err := in.Send(t.Context(), req); done <- err }()
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		close(release)
		code(t, <-done, codes.Unavailable)
	})
}

// Over gRPC, the client sees the node stop as Unavailable.
func TestWatchOverGRPCEndsWhenNodeStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		got, end := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{})
		synctest.Wait()
		c.Stop("a")
		for range got {
		}
		code(t, *end, codes.Unavailable)
	})
}

func TestWatchEndsWhenClientCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, in := solo(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := in.Watch(&inspectv1.WatchRequest{}, &stream[*inspectv1.WatchResponse]{ctx: ctx}); err != nil {
			t.Fatalf("got %v", err)
		}
	})
}

// A response that cannot be sent ends the watch with Send's error.
func TestWatchSendFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t)
		gone := errors.New("client gone")
		watch := func(from *inspectv1.Position) {
			t.Helper()
			if err := in.Watch(&inspectv1.WatchRequest{From: from}, &stream[*inspectv1.WatchResponse]{ctx: t.Context(), err: gone}); !errors.Is(err, gone) {
				t.Fatalf("from %v: %v", from, err)
			}
		}
		watch(&inspectv1.Position{Incarnation: n.ID().Incarnation + 1}) // a gap, and no event
		spawn(t, n, 1)
		watch(&inspectv1.Position{Incarnation: n.ID().Incarnation}) // an event
	})
}

// A watch from a position before a restart hears that it missed what the
// node did meanwhile, and follows the new incarnation from its first event.
func TestWatchAcrossRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		spawn(t, c.Node("a"), 2)
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		c.Stop("a")
		a := c.Restart("a")
		spawn(t, a, 1)
		got, _ := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{From: resp.GetPosition()})
		want := []string{fmt.Sprintf("gap→%d:1", a.ID().Incarnation), "#1"}
		if got := take(t, got, 2); !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// A snapshot's position is read before it: a watch from it hears of every
// process the snapshot does not show, however the two interleave.
// Guards I05.
func TestSnapshotPosition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.KeepEvents(1<<16))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		spawned := make(chan struct{})
		go func() {
			defer close(spawned)
			for ctx.Err() == nil {
				if _, err := n.Spawn(waiting); err != nil {
					return
				}
				time.Sleep(time.Microsecond)
			}
		}()
		var lists []*inspectv1.ListProcessesResponse
		for range 200 {
			s, done := listDirect(t.Context(), in, &inspectv1.ListProcessesRequest{}, 1)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			lists = append(lists, <-s.sent)
			time.Sleep(time.Microsecond)
		}
		cancel()
		<-spawned
		// The spawn event of each process, by PID id.
		s, _ := watchDirect(t.Context(), in, &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: n.ID().Incarnation}}, 1<<16)
		synctest.Wait()
		spawnedAt := map[uint64]uint64{}
		for len(s.sent) > 0 {
			ev := (<-s.sent).GetEvent()
			spawnedAt[ev.GetSpawned().GetPid().GetId()] = ev.GetSequence()
		}
		for _, l := range lists {
			listed := map[uint64]bool{}
			for _, p := range l.GetProcesses() {
				listed[p.GetPid().GetId()] = true
			}
			for id, seq := range spawnedAt {
				if !listed[id] && seq <= l.GetPosition().GetSequence() {
					t.Fatalf("process %d, spawned at #%d, is in neither the snapshot nor the events after #%d", id, seq, l.GetPosition().GetSequence())
				}
			}
		}
	})
}
