package inspect

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"runtime/debug"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// The ring returns at most n events, and the oldest it holds. In a bubble,
// so that an add that waits is a deadlock, not a hang.
// Guards I06.
func TestRingAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRing(4)
		for range 3 {
			r.add(inspectv1.EventKind_EVENT_KIND_SPAWNED, &inspectv1.Event{})
		}
		if evs, oldest, _, _ := r.after(0, 2); len(evs) != 2 || oldest != 1 {
			t.Fatalf("one short of full: %d events, oldest %d", len(evs), oldest)
		}
		for range 3 {
			r.add(inspectv1.EventKind_EVENT_KIND_SPAWNED, &inspectv1.Event{})
		}
		if evs, oldest, _, _ := r.after(0, 9); len(evs) != 4 || oldest != 3 || evs[0].ev.GetSequence() != 3 {
			t.Fatalf("overwritten: %d events, oldest %d", len(evs), oldest)
		}
	})
}

// Once the node stops, a watcher waiting on an empty ring wakes when
// the last action ends, even if it added no event.
func TestLastActionWakesWatchersAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New()
		n, _, _ := served(t, in)
		r := in.events
		check := func(wake bool) {
			t.Helper()
			_, _, grown, _ := r.after(0, 1)
			r.endAction(n)
			select {
			case <-grown:
				if !wake {
					t.Fatal("woke a watcher with no change")
				}
			default:
				if wake {
					t.Fatal("a watcher missed the last action ending")
				}
			}
		}
		r.beginAction(n)
		check(false)
		r.beginAction(n)
		r.beginAction(n)
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		check(false)
		check(true)
	})
}

func TestBuildVersions(t *testing.T) {
	if v := buildVersions(nil, false); v != (moduleVersions{}) {
		t.Fatalf("no build information: %+v", v)
	}
	bi := &debug.BuildInfo{
		Main: debug.Module{Path: "example.com/app", Version: "v1.0.0"},
		Deps: []*debug.Module{{Path: "braid.services/proc", Version: "v0.1.2"}, {Path: "braid.services/inspect", Version: "v0.1.0"}},
	}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "v0.1.0", proc: "v0.1.2"}) {
		t.Fatalf("%+v", v)
	}
	bi = &debug.BuildInfo{Main: debug.Module{Path: "braid.services/inspect", Version: "(devel)"}}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "(devel)"}) {
		t.Fatalf("%+v", v)
	}
	// A replace: what it names is what was built.
	bi = &debug.BuildInfo{Deps: []*debug.Module{
		{Path: "braid.services/proc", Version: "v0.1.2", Replace: &debug.Module{Path: "../proc"}},
		{Path: "braid.services/inspect", Version: "v0.1.0", Replace: &debug.Module{Path: "example.com/fork", Version: "v0.1.1"}},
	}}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "v0.1.1", proc: "(devel)"}) {
		t.Fatalf("replaced: %+v", v)
	}
}

// How each error an action may end with reads over gRPC.
// Guards I13.
func TestActionStatus(t *testing.T) {
	for err, want := range map[error]codes.Code{
		proc.ErrNoProc:                        codes.NotFound,
		fmt.Errorf("x: %w", proc.ErrType):     codes.InvalidArgument,
		proc.ErrMailboxFull:                   codes.ResourceExhausted,
		context.DeadlineExceeded:              codes.DeadlineExceeded,
		&answerError{errors.New("x")}:         codes.Internal,
		context.Canceled:                      codes.Canceled,
		proc.ErrNodeStopped:                   codes.Unavailable,
		&proc.LinkError{Err: errors.New("x")}: codes.Unavailable,
		// A handler's error whose text is a sentinel's is still the handler's.
		&proc.RemoteError{Msg: proc.ErrNoProc.Error()}: codes.Unknown,
	} {
		st := status.Convert(actionStatus(err))
		if st.Code() != want {
			t.Errorf("%v: %v, want %v", err, st.Code(), want)
		}
		// Every error is inspect's, but a handler's own.
		if _, handler := err.(*proc.RemoteError); handler == strings.HasPrefix(st.Message(), "inspect: ") {
			t.Errorf("%v: message %q", err, st.Message())
		}
	}
}

// What of a client's goes into an event is cut to maxText, as text.
// Guards I12.
func TestClip(t *testing.T) {
	if got := clip("short"); got != "short" {
		t.Fatalf("%q", got)
	}
	fits := strings.Repeat("a", maxText)
	if got := clip(fits); got != fits || unsafe.StringData(got) != unsafe.StringData(fits) {
		t.Fatal("a name that fits exactly was changed or copied")
	}
	long := strings.Repeat("a", 1<<20)
	if got := clip(long); got != long[:maxText] || unsafe.StringData(got) == unsafe.StringData(long) {
		t.Fatal("a clipped name kept its backing string or lost its prefix")
	}
	for s, want := range map[string]string{
		strings.Repeat("€", maxText):            strings.Repeat("€", maxText/3),
		strings.Repeat("a", maxText-1) + "\xff": strings.Repeat("a", maxText-1),
		"\xff" + strings.Repeat("a", maxText):   "�" + strings.Repeat("a", maxText-3),
	} {
		if got := clip(s); got != want || !utf8.ValidString(got) {
			t.Errorf("clip: %d bytes: %q, want %q", len(got), got, want)
		}
	}
}

// Cancellation stops a watch between batches even if it sends nothing else.
// Guards I04, I12.
func TestWatchCancelsBetweenBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New()
		n, _, _ := served(t, in)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		from := &inspectv1.Position{Incarnation: n.ID().Incarnation}
		in.events.add(inspectv1.EventKind_EVENT_KIND_EXITED, &inspectv1.Event{})
		for range watchBatch {
			in.events.add(inspectv1.EventKind_EVENT_KIND_SPAWNED, &inspectv1.Event{})
		}
		in.events.add(inspectv1.EventKind_EVENT_KIND_EXITED, &inspectv1.Event{})
		kinds := []inspectv1.EventKind{-1, 1000000, inspectv1.EventKind_EVENT_KIND_EXITED}
		sent := 0
		err := in.watch(ctx, &inspectv1.WatchRequest{From: from, Kinds: kinds}, func(*inspectv1.WatchResponse) error {
			sent++
			cancel()
			return nil
		})
		if err != nil || sent != 1 {
			t.Fatalf("cancelled watch sent %d: %v", sent, err)
		}
	})
}

func TestQueryReleasesBeforePassingTheTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _, _ := served(t, New())
		pid := proc.PID{Node: n.ID().Name, Incarnation: n.ID().Incarnation, ID: 1}
		qs := questions{of: make(map[proc.PID][]*question)}
		first := &question{turn: make(chan struct{}), body: &inspectv1.Event{}}
		next := &question{turn: make(chan struct{})}
		for _, q := range []*question{first, next} {
			if err := qs.join(pid, q, 1); err != nil {
				t.Fatal(err)
			}
		}
		// Even a call to a missing process must give the slot back first.
		_, err := qs.call(t.Context(), n, pid, first, func() {
			select {
			case <-next.turn:
				t.Error("the next query took its turn before the slot was free")
			default:
			}
		})
		if !errors.Is(err, proc.ErrNoProc) || qs.waiting != 0 {
			t.Fatalf("call: %v, %d still waiting", err, qs.waiting)
		}
	})
}

func TestListChunkExactFit(t *testing.T) {
	c := chunks{next: &inspectv1.ListProcessesResponse{}}
	p := proc.Info{Label: "worker"}
	if !c.tryPut(p) {
		t.Fatal("the first process must fit")
	}
	// Leave exactly enough room for one more process of the same size.
	c.size = chunkBytes - chunkOverhead - c.size
	if !c.tryPut(p) || c.tryPut(p) {
		t.Fatal("the last process did not fill the chunk exactly")
	}
}

func TestListsAcrossAChunkBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New()
		n, _, _ := served(t, in)
		drain := make(chan struct{})
		pids := make([]proc.PID, 0, 2)
		for range 2 {
			w, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
				select {
				case <-drain:
					_, _ = p.Receive()
				case <-p.Context().Done():
				}
				<-p.Context().Done()
				return nil
			}, proc.WithLabel(strings.Repeat("x", chunkBytes/2)))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, w.PID())
			if err := w.Send(t.Context(), n, &inspectv1.Event{}); err != nil {
				t.Fatal(err)
			}
		}
		// An explicit PID list must stop as soon as its reader does.
		for range processes(n, pids) {
			break
		}
		sorted := &inspectv1.ListProcessesRequest{Order: inspectv1.Order_ORDER_MAILBOX_DEPTH, Limit: 2}
		sent := 0
		err := in.list(t.Context(), sorted, func(*inspectv1.ListProcessesResponse) error {
			sent++
			return context.Canceled
		})
		if !errors.Is(err, context.Canceled) || sent != 1 {
			t.Fatalf("sent %d chunks after a failed send: %v", sent, err)
		}
		// The second process no longer matches by the time the first
		// chunk has been sent. It must not appear in the next one.
		listed := 0
		err = in.list(t.Context(), &inspectv1.ListProcessesRequest{MinMailbox: 1}, func(r *inspectv1.ListProcessesResponse) error {
			if listed == 0 {
				close(drain)
				synctest.Wait()
			}
			listed += len(r.GetProcesses())
			return nil
		})
		if err != nil || listed != 1 {
			t.Fatalf("listed %d processes: %v", listed, err)
		}
	})
}

// Calls that begin one after another are sorted so whenever the node reads
// each: by when they began, which the list shows, and not by how long ago.
// Guards I20.
func TestCallAgeAsShown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		much := orders[inspectv1.Order_ORDER_CALL_AGE]
		early := proc.Info{Calls: []proc.CallInfo{{Since: time.Now()}, {Since: time.Now().Add(time.Hour)}}}
		late := proc.Info{Calls: []proc.CallInfo{{Since: time.Now().Add(1)}}}
		first := much(early)
		time.Sleep(time.Second)
		if second := much(late); first <= second || second <= 0 || much(proc.Info{}) != 0 {
			t.Fatalf("%d, then %d", first, second)
		}
	})
}

// The node looks at its mailboxes for one client at a time, however many ask:
// another waits for its turn, until its own request ends, and one that does
// not ask for them waits for nobody.
// Guards I12.
func TestOneLookAtMailboxes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in := New(WithLogger(slog.New(slog.DiscardHandler)))
		_, _, _ = served(t, in)
		in.looks <- struct{}{} // a look that takes its time
		if r, err := in.GetNode(t.Context(), &inspectv1.GetNodeRequest{}); err != nil || r.GetNode().GetMailboxes() != nil {
			t.Fatal(r, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		gave, got := make(chan error, 1), make(chan error, 1)
		go func() { _, err := in.GetNode(ctx, &inspectv1.GetNodeRequest{IncludeMailboxes: true}); gave <- err }()
		go func() {
			_, err := in.GetNode(t.Context(), &inspectv1.GetNodeRequest{IncludeMailboxes: true})
			got <- err
		}()
		synctest.Wait()
		if len(gave)+len(got) != 0 {
			t.Fatal("two looks at once")
		}
		cancel()
		if err := <-gave; status.Code(err) != codes.Canceled {
			t.Fatal(err)
		}
		<-in.looks
		if err := <-got; err != nil || len(in.looks) != 0 {
			t.Fatal(err, len(in.looks))
		}
	})
}

// Whom a process calls is whatever the application gave, the node and the
// name: each is text, and no longer than other such, and a process that calls
// one that is not can be sent.
// Guards I14.
func TestCallNames(t *testing.T) {
	long := strings.Repeat("x", 2*maxText)
	info := processInfoTo(proc.Info{Calls: []proc.CallInfo{
		{To: proc.PID{Node: "b\xff"}, Name: "x\xff"}, {To: proc.PID{Node: long}, Name: long},
	}})
	if _, err := proto.Marshal(info); err != nil {
		t.Fatal(err)
	}
	if to, name := info.GetCalls()[0].GetTo().GetNode(), info.GetCalls()[0].GetName(); to != "b\uFFFD" || name != "x\uFFFD" {
		t.Fatalf("%q on %q", name, to)
	}
	if to, name := info.GetCalls()[1].GetTo().GetNode(), info.GetCalls()[1].GetName(); len(to) != maxText || len(name) != maxText {
		t.Fatalf("a name of %d bytes on a node of %d", len(name), len(to))
	}
}

// Guards I14.
func TestErrText(t *testing.T) {
	if got := errText(nil); got != "" {
		t.Fatalf("nil: %q", got)
	}
	if got := errText(errors.New("cut \xff")); got != "cut \uFFFD" {
		t.Fatalf("%q", got)
	}
}

// Guards I14.
func TestTextMap(t *testing.T) {
	valid := map[string]string{"k": "v"}
	if got := textMap(valid); !maps.Equal(got, valid) || reflect.ValueOf(got).UnsafePointer() != reflect.ValueOf(valid).UnsafePointer() {
		t.Fatalf("a valid map is not passed as it is: %v", got)
	}
	for _, tc := range []struct{ m, want map[string]string }{
		{map[string]string{"k\xff": "v"}, map[string]string{"k�": "v"}},
		{map[string]string{"k": "v\xff"}, map[string]string{"k": "v�"}},
		{map[string]string{"k\xff": "v", "k": "v\xff"}, map[string]string{"k�": "v", "k": "v�"}},
	} {
		if got := textMap(tc.m); !maps.Equal(got, tc.want) {
			t.Fatalf("%q: %q, want %q", tc.m, got, tc.want)
		}
	}
}

// A request that came by no connection has no peer to name.
func TestPeerAddr(t *testing.T) {
	if got := peerAddr(context.Background()); got != "" {
		t.Fatalf("%q", got)
	}
}
