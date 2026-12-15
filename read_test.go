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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

func TestGetNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a", "b")
		a := c.Node("a")
		// A link each way.
		wb, _ := c.Node("b").Spawn(waiting)
		wa, _ := a.Spawn(waiting)
		if err := wb.Send(t.Context(), a, ping(1)); err != nil {
			t.Fatal(err)
		}
		if err := wa.Send(t.Context(), c.Node("b"), ping(1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		n := resp.GetNode()
		if n.GetId().GetName() != "a" || n.GetId().GetIncarnation() != a.ID().Incarnation || n.GetStartedAt() == nil {
			t.Fatalf("%v", n)
		}
		links := n.GetLinks()
		if len(links) != 2 || links[0].GetPeer().GetName() != "b" || !links[0].GetOutbound() || links[1].GetOutbound() ||
			links[0].GetState() != inspectv1.LinkState_LINK_STATE_UP || links[0].GetEstablishedAt() == nil || links[0].GetMessages() == 0 ||
			links[0].GetRetryAt() != nil {
			t.Fatalf("links %v", links)
		}
		s := resp.GetServer()
		if s.GetActions() || s.GetEventsKept() != 4096 || s.GetMaxWatches() != 16 || s.GetMaxInspects() != 8 || s.GetMaxLists() != 4 || s.GetVersion() == "" || s.GetProcVersion() == "" {
			t.Fatalf("server %v", s)
		}
		// a's events so far: wa's spawn, b's link coming up.
		if p := resp.GetPosition(); p.GetIncarnation() != a.ID().Incarnation || p.GetSequence() != 2 || resp.GetTime() == nil {
			t.Fatalf("position %v at %v", p, resp.GetTime())
		}

		resp, err = client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{ExcludeLinks: true, ExcludeMembers: true})
		if err != nil || resp.GetNode().GetLinks() != nil || resp.GetNode().GetMembers() != nil {
			t.Fatalf("%v %v", resp, err)
		}
	})
}

func TestServerOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := []inspect.Option{inspect.AllowActions(), inspect.KeepEvents(3), inspect.MaxWatches(2), inspect.MaxInspects(1), inspect.MaxLists(3),
			inspect.KeepEvents(0), inspect.MaxWatches(0), inspect.MaxInspects(0), inspect.MaxLists(0),
			inspect.KeepEvents(-1), inspect.MaxWatches(-1), inspect.MaxInspects(-1), inspect.MaxLists(-1),
			inspect.WithCaller(nil), inspect.WithLogger(nil)} // ignored
		c := cluster(t, opts, nil, "a")
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if s := resp.GetServer(); err != nil || !s.GetActions() || s.GetEventsKept() != 3 || s.GetMaxWatches() != 2 || s.GetMaxInspects() != 1 || s.GetMaxLists() != 3 {
			t.Fatalf("%v %v", s, err)
		}
	})
}

// GetNode lists the members the node's Membership reports, with their
// metadata, linked or not.
func TestGetNodeMembers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ms := members{{Name: "a"}, {Name: "z", Incarnation: 3, Metadata: map[string]string{inspect.MetadataKey: "z:9000", "zone": "eu-1"}}}
		c := cluster(t, nil, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Membership = ms })}, "a")
		synctest.Wait()
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, m := range resp.GetNode().GetMembers() {
			got = append(got, fmt.Sprintf("%s#%d %v", m.GetId().GetName(), m.GetId().GetIncarnation(), m.GetMetadata()))
		}
		if want := "a#0 map[], z#3 map[braid.inspect.addr:z:9000 zone:eu-1]"; strings.Join(got, ", ") != want {
			t.Fatalf("members %q, want %q", got, want)
		}
	})
}

// The mailboxes of a node are as proc has them, for a client that asks.
func TestGetNodeMailboxes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		n := c.Node("a")
		get := func(include bool) *inspectv1.Mailboxes {
			t.Helper()
			r, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{IncludeMailboxes: include})
			if err != nil {
				t.Fatal(err)
			}
			return r.GetNode().GetMailboxes()
		}
		if m := get(true); !proto.Equal(m, &inspectv1.Mailboxes{}) || m == nil {
			t.Fatalf("of a node with no mail: %v", m)
		}
		var pids []proc.PID
		for i, items := range []int{1, 9, 30} { // the oldest, the fullest and the deepest
			w, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { <-p.Context().Done(); return nil }, proc.WithMailboxLimit([]int{0, 10, 100}[i]))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, w.PID())
			for range items {
				if err := w.Send(t.Context(), n, ping(0)); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Second)
			}
		}
		m := get(true)
		if m.GetHolding() != 3 || m.GetQueued() != 40 {
			t.Fatalf("%v", m)
		}
		for i, got := range []*inspectv1.ProcessInfo{m.GetOldest(), m.GetFullest(), m.GetDeepest()} {
			want, err := client(c, "a").GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(pids[i])})
			if err != nil || !proto.Equal(got, want.GetProcess()) {
				t.Errorf("%d: %v, want %v (%v)", i, got, want.GetProcess(), err)
			}
		}
		if m := get(false); m != nil {
			t.Fatalf("not asked for: %v", m)
		}
		// However long its label, a process does not make its node unreadable.
		w, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { <-p.Context().Done(); return nil }, proc.WithLabel(strings.Repeat("l", 2<<20)), proc.WithName(strings.Repeat("n", 2<<10)), proc.WithMailboxLimit(31))
		if err != nil {
			t.Fatal(err)
		}
		for range 31 {
			if err := w.Send(t.Context(), n, ping(0)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		m = get(true)
		for _, p := range []*inspectv1.ProcessInfo{m.GetDeepest(), m.GetFullest()} {
			if p.GetPid().GetId() != w.PID().ID || p.GetLabel() != strings.Repeat("l", 1<<10) || p.GetName() != strings.Repeat("n", 1<<10) {
				t.Errorf("%v, with a label of %d bytes and a name of %d", p.GetPid(), len(p.GetLabel()), len(p.GetName()))
			}
		}
	})
}

func TestListProcessesFilters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		n := c.Node("a")
		release := make(chan struct{})
		defer close(release)
		fn, insp := worker(release)
		busy, _ := n.Spawn(fn, proc.WithName("orders-busy"), proc.WithLabel("order"), proc.WithMailboxLimit(8), insp)
		fn2, insp2 := worker(release)
		_, _ = n.Spawn(fn2, proc.WithName("orders-idle"), proc.WithLabel("order"), insp2)
		fn3, insp3 := worker(release)
		_, _ = n.Spawn(fn3, proc.WithName("billing"), proc.WithLabel("bill"), insp3)
		fn4, _ := worker(release)
		_, _ = n.Spawn(fn4, proc.WithLabel("misc")) // no name: matches only an empty name filter
		_ = busy.Send(t.Context(), n, ping(7))
		_ = busy.Send(t.Context(), n, ping(1))
		_ = busy.Send(t.Context(), n, ping(1))
		time.Sleep(30 * time.Millisecond)

		a := client(c, "a")
		cases := []struct {
			name string
			req  *inspectv1.ListProcessesRequest
			want int
		}{
			{"all", &inspectv1.ListProcessesRequest{}, 4},
			{"label", &inspectv1.ListProcessesRequest{Label: "order"}, 2},
			{"name substring", &inspectv1.ListProcessesRequest{Name: "orders"}, 2},
			{"no name match", &inspectv1.ListProcessesRequest{Name: "zzz"}, 0},
			{"state", &inspectv1.ListProcessesRequest{State: inspectv1.ProcessState_PROCESS_STATE_RUNNING}, 1},
			{"idle", &inspectv1.ListProcessesRequest{State: inspectv1.ProcessState_PROCESS_STATE_IDLE}, 3},
			{"backlog", &inspectv1.ListProcessesRequest{MinMailbox: 2}, 1},
			{"combined", &inspectv1.ListProcessesRequest{Label: "bill", MinMailbox: 1}, 0},
		}
		for _, tc := range cases {
			if got, in := list(t, a, tc.req); len(got) != tc.want || len(in) != 1 || in[0].GetMore() {
				t.Errorf("%s: got %d, want %d, in %v", tc.name, len(got), tc.want, in)
			}
		}
		ps, in := list(t, a, &inspectv1.ListProcessesRequest{MinMailbox: 2})
		p, resp := ps[0], in[0]
		if proc.PIDFromProto(p.GetPid()) != busy.PID() || p.GetMailbox().GetDepth() != 2 || p.GetMailbox().GetLimit() != 8 ||
			p.GetMailbox().GetOldestAge().AsDuration() <= 0 || p.GetState() != inspectv1.ProcessState_PROCESS_STATE_RUNNING ||
			p.GetLabel() != "order" || p.GetName() != "orders-busy" || p.GetType() == "" || p.GetReceived() != 1 ||
			p.GetStartedAt() == nil || p.GetParent() != nil || p.GetBusyFor().AsDuration() <= 0 {
			t.Fatalf("%v", p)
		}
		if resp.GetPosition().GetSequence() == 0 || resp.GetTime() == nil {
			t.Fatalf("%v", resp)
		}
	})
}

// A list has every process that matches, in PID order, in responses of at
// most 1000, the first with the position, and stops at the limit.
// Guards I12, I20.
func TestListProcessesChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		n := c.Node("a")
		var pids []uint64
		for range 2001 {
			w, err := n.Spawn(waiting, proc.WithLabel("w"))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, w.PID().ID)
		}
		for _, tc := range []struct {
			limit uint32
			sizes []int
			more  bool
		}{
			{0, []int{1000, 1000, 1}, false},
			{2, []int{2}, true},
			{1000, []int{1000}, true},
			{1500, []int{1000, 500}, true},
			{2001, []int{1000, 1000, 1}, false},
			{5000, []int{1000, 1000, 1}, false},
		} {
			ps, in := list(t, client(c, "a"), &inspectv1.ListProcessesRequest{Label: "w", Limit: tc.limit})
			var got []uint64
			for _, p := range ps {
				got = append(got, p.GetPid().GetId())
			}
			var sizes []int
			for i, r := range in {
				sizes = append(sizes, len(r.GetProcesses()))
				if (r.GetPosition() != nil) != (i == 0) || r.GetTime() == nil || r.GetMore() != (tc.more && i == len(in)-1) {
					t.Fatalf("limit %d: response %d of %d at %v, %v, more %v", tc.limit, i, len(in), r.GetPosition(), r.GetTime(), r.GetMore())
				}
			}
			if !slices.Equal(got, pids[:len(got)]) || !slices.Equal(sizes, tc.sizes) {
				t.Fatalf("limit %d: %d processes in responses of %v, want %v", tc.limit, len(got), sizes, tc.sizes)
			}
		}
	})
}

// A response takes at most 256 KiB, unless one process alone takes more.
// Guards I12.
func TestListProcessesChunkBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		for _, size := range []int{100 << 10, 100 << 10, 100 << 10, 300 << 10, 300 << 10, 1 << 10, 1 << 10} {
			if _, err := c.Node("a").Spawn(waiting, proc.WithLabel(strings.Repeat("w", size))); err != nil {
				t.Fatal(err)
			}
		}
		ps, in := list(t, client(c, "a"), &inspectv1.ListProcessesRequest{})
		var sizes []int
		for _, r := range in {
			sizes = append(sizes, len(r.GetProcesses()))
		}
		if want := []int{2, 1, 1, 1, 2}; len(ps) != 7 || !slices.Equal(sizes, want) {
			t.Fatalf("%d processes in responses of %v, want %v", len(ps), sizes, want)
		}
	})
}

// The entries fit by themselves, but not with the response's other fields.
// Guards I12.
func TestListProcessesWireSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 256 << 10
		c := cluster(t, nil, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		add := func(size int) {
			t.Helper()
			p, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
				<-p.Context().Done()
				return nil
			}, proc.WithLabel(strings.Repeat("w", size)))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.Send(t.Context(), n, ping(1)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		const limit = 32
		for range limit - 2 {
			add(1)
		}
		add(budget / 2)
		ps, _ := list(t, ic, &inspectv1.ListProcessesRequest{})
		// All IDs take one byte. Size the last label so the entries alone
		// take exactly the budget, tags and lengths included.
		entries := &inspectv1.ListProcessesResponse{Processes: append(ps, ps[len(ps)-1])}
		add(budget/2 - (proto.Size(entries) - budget))
		add(1)
		for _, order := range []inspectv1.Order{inspectv1.Order_ORDER_UNSPECIFIED, inspectv1.Order_ORDER_MAILBOX_DEPTH} {
			ps, chunks := list(t, ic, &inspectv1.ListProcessesRequest{Order: order, Limit: limit})
			if len(ps) != limit || !chunks[len(chunks)-1].GetMore() {
				t.Fatalf("%v: got %d processes, want %d and more", order, len(ps), limit)
			}
			for _, r := range chunks {
				if size := proto.Size(r); size > budget {
					t.Errorf("%v: %d processes took %d bytes", order, len(r.GetProcesses()), size)
				}
			}
		}
	})
}

// A list reads a process as its turn comes: one that exits before is left
// out, and one spawned meanwhile is in the events alone, whose position the
// list gives. A client that has not read it holds one of the lists that may
// run at once, until it has, or has gone.
// Guards I05, I12, I20.
func TestListsWhileTheNodeRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t, inspect.MaxLists(2))
		var ws []proc.Addr[*wrapperspb.Int64Value]
		for range 1500 {
			w, err := n.Spawn(waiting)
			if err != nil {
				t.Fatal(err)
			}
			ws = append(ws, w)
		}
		slow, done := listDirect(t.Context(), in, &inspectv1.ListProcessesRequest{}, 0)
		ctx, cancel := context.WithCancel(t.Context())
		_, gone := listDirect(ctx, in, &inspectv1.ListProcessesRequest{}, 0)
		synctest.Wait()
		refused := func() error {
			_, done := listDirect(t.Context(), in, &inspectv1.ListProcessesRequest{Limit: 1}, 1)
			return <-done
		}
		says(t, refused(), codes.ResourceExhausted, "2 lists run already")
		cancel()
		if err := <-gone; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := refused(); err != nil {
			t.Fatalf("with one list gone: %v", err)
		}

		// The first response is read, and waits to be sent.
		for _, i := range []int{10, 1000, 1200} { // 1000 is the next response's first
			if err := n.Exit(t.Context(), ws[i].PID(), "done"); err != nil {
				t.Fatal(err)
			}
		}
		spawn(t, n, 1)
		_ = ws[1300].Send(t.Context(), n, ping(1))
		synctest.Wait()
		first, second := <-slow.sent, <-slow.sent
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if first.GetPosition().GetSequence() != 1500 || len(first.GetProcesses()) != 1000 || len(second.GetProcesses()) != 498 {
			t.Fatalf("%d and %d processes, from %v", len(first.GetProcesses()), len(second.GetProcesses()), first.GetPosition())
		}
		for _, p := range second.GetProcesses() {
			switch id := p.GetPid().GetId(); {
			case id == ws[1000].PID().ID, id == ws[1200].PID().ID:
				t.Fatal("a process that has exited before its turn is listed")
			case id == ws[1300].PID().ID && p.GetReceived() != 1:
				t.Fatalf("a process was read before its turn: %v", p)
			case id > ws[1499].PID().ID:
				t.Fatal("a process spawned since the list began is listed")
			}
		}
	})
}

// The Inspector reports an inspect function that panicked, which ended its
// process, as the process's inspect error.
func TestGetProcessWhoseInspectPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		w, err := c.Node("a").Spawn(waiting, proc.WithInspect(func() map[string]string { panic("inspect") }))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client(c, "a").GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true})
		if err != nil || !strings.Contains(resp.GetInspectError(), "inspect function panicked") || resp.GetInspect() != nil {
			t.Fatalf("%v %v", resp, err)
		}
	})
}

// Guards I12.
func TestGetProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a", "b")
		a := c.Node("a")
		release := make(chan struct{})
		fn, insp := worker(release)
		spawned := make(chan proc.Addr[*wrapperspb.Int64Value], 1)
		parent, _ := a.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			w, err := p.Spawn(fn, proc.WithName("w"), insp)
			if err != nil {
				return err
			}
			spawned <- w
			return waiting(p)
		})
		w := <-spawned
		_ = w.Send(t.Context(), a, ping(1))
		synctest.Wait()

		ic := client(c, "a")
		// By name, with what it says of itself.
		resp, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byName("w"), Inspect: true})
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetInspect()["handled"] != "1" || resp.GetInspectError() != "" || proc.PIDFromProto(resp.GetProcess().GetParent()) != parent.PID() {
			t.Fatalf("%v", resp)
		}
		// One the node spawned has no parent.
		resp, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(parent.PID())})
		if err != nil || resp.GetProcess().GetParent() != nil {
			t.Fatalf("%v %v", resp, err)
		}
		// By PID, without.
		resp, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID())})
		if err != nil || resp.GetInspect() != nil || resp.GetProcess().GetName() != "w" {
			t.Fatalf("%v %v", resp, err)
		}
		// Busy: the snapshot still comes, with why inspect is empty.
		_ = w.Send(t.Context(), a, ping(7))
		synctest.Wait()
		start := time.Now()
		resp, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true, InspectTimeout: durationpb.New(30 * time.Millisecond)})
		if err != nil || !strings.Contains(resp.GetInspectError(), "busy") || resp.GetProcess() == nil || time.Since(start) != 30*time.Millisecond {
			t.Fatalf("%v %v after %v", resp, err, time.Since(start))
		}
		// The wait is capped, and 0 or less is a second.
		for timeout, want := range map[time.Duration]time.Duration{time.Hour: 10 * time.Second, 0: time.Second, -time.Second: time.Second} {
			start := time.Now()
			_, _ = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true, InspectTimeout: durationpb.New(timeout)})
			if waited := time.Since(start); waited != want {
				t.Errorf("timeout %v: waited %v, want %v", timeout, waited, want)
			}
		}
		close(release)

		_, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byName("nope")})
		code(t, err, codes.NotFound)
		_, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(proc.PID{Node: "a", Incarnation: a.ID().Incarnation, ID: 999})})
		code(t, err, codes.NotFound)
		_, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{})
		code(t, err, codes.InvalidArgument)
	})
}

// A process of another node is that node's Inspector's to answer for: the
// error names it, and nothing is forwarded.
// Guards I10.
func TestRemoteTargetRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.AllowActions(), inspect.AllowQueries("w", ping(0))}, nil, "a", "b")
		w, err := c.Node("b").Spawn(waiting, proc.WithName("w"), proc.WithLabel("w"))
		if err != nil {
			t.Fatal(err)
		}
		ic := client(c, "a")
		body := anyOf(t, ping(1))
		for name, call := range map[string]func() error{
			"get": func() error {
				_, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID())})
				return err
			},
			"query": func() error {
				_, err := ic.Query(t.Context(), &inspectv1.QueryRequest{Target: byPID(w.PID()), Body: body})
				return err
			},
			"send": func() error {
				_, err := ic.Send(t.Context(), &inspectv1.SendRequest{Target: byPID(w.PID()), Body: body})
				return err
			},
			"call": func() error {
				_, err := ic.Call(t.Context(), &inspectv1.CallRequest{Target: byPID(w.PID()), Body: body})
				return err
			},
			"exit": func() error {
				_, err := ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byPID(w.PID())})
				return err
			},
		} {
			err := call()
			code(t, err, codes.InvalidArgument)
			if !strings.Contains(err.Error(), `of node "b", not of "a"`) {
				t.Errorf("%s: %v", name, err)
			}
		}
		// By name, a's own registry is asked, which b's process is not in.
		_, err = ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byName("w")})
		code(t, err, codes.NotFound)
	})
}

// A process may be asked what it says of itself by MaxInspects requests at
// once, as each takes a turn on its goroutine; one more is refused.
// Guards I12.
func TestInspectsCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, []inspect.Option{inspect.MaxInspects(1)}, nil, "a")
		release := make(chan struct{})
		fn, insp := worker(release)
		w, _ := c.Node("a").Spawn(fn, insp)
		_ = w.Send(t.Context(), c.Node("a"), ping(7))
		synctest.Wait()
		ic := client(c, "a")
		first := make(chan error, 1)
		go func() {
			_, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true, InspectTimeout: durationpb.New(time.Second)})
			first <- err
		}()
		synctest.Wait()
		_, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true})
		code(t, err, codes.ResourceExhausted)
		// A snapshot alone takes no turn.
		if _, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID())}); err != nil {
			t.Fatal(err)
		}
		close(release)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		resp, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(w.PID()), Inspect: true})
		if err != nil || resp.GetInspect()["handled"] != "1" {
			t.Fatalf("after the first: %v %v", resp, err)
		}
	})
}

// An Inspector serves the node it was registered for, and no other.
func TestRegisterServesOneNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		in := inspect.New()
		in.Register(grpc.NewServer(), c.Node("a"))
		in.Register(grpc.NewServer(), c.Node("a")) // the same node again
		for node, want := range map[*proc.Node]string{c.Node("b"): "inspect: an Inspector serves one node", nil: "inspect: an Inspector needs a node"} {
			func() {
				defer func() {
					if r := recover(); r != want {
						t.Errorf("recovered %v, want %q", r, want)
					}
				}()
				in.Register(grpc.NewServer(), node)
			}()
		}
	})
}
