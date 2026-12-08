package inspect_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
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
		if s.GetActions() || s.GetEventsKept() != 4096 || s.GetMaxWatches() != 16 || s.GetMaxInspects() != 8 || s.GetVersion() == "" || s.GetProcVersion() == "" {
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
		opts := []inspect.Option{inspect.AllowActions(), inspect.KeepEvents(3), inspect.MaxWatches(2), inspect.MaxInspects(1),
			inspect.KeepEvents(0), inspect.MaxWatches(0), inspect.MaxInspects(0), inspect.KeepEvents(-1), inspect.MaxWatches(-1), inspect.MaxInspects(-1),
			inspect.WithCaller(nil), inspect.WithLogger(nil)} // ignored
		c := cluster(t, opts, nil, "a")
		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{})
		if s := resp.GetServer(); err != nil || !s.GetActions() || s.GetEventsKept() != 3 || s.GetMaxWatches() != 2 || s.GetMaxInspects() != 1 {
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
			resp, err := a.ListProcesses(t.Context(), tc.req)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(resp.GetProcesses()); got != tc.want || resp.GetMore() {
				t.Errorf("%s: got %d (more %v), want %d", tc.name, got, resp.GetMore(), tc.want)
			}
		}
		resp, _ := a.ListProcesses(t.Context(), &inspectv1.ListProcessesRequest{MinMailbox: 2})
		p := resp.GetProcesses()[0]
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

// ListProcesses answers a page at a time, in PID order, from after the last
// of the page before; no page holds more than 1000.
// Guards I12.
func TestListProcessesPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		n := c.Node("a")
		var pids []uint64
		for range 1001 {
			w, err := n.Spawn(waiting, proc.WithLabel("w"))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, w.PID().ID)
		}
		a := client(c, "a")
		page := func(after uint64, limit uint32) ([]uint64, bool) {
			t.Helper()
			resp, err := a.ListProcesses(t.Context(), &inspectv1.ListProcessesRequest{Label: "w", After: after, Limit: limit})
			if err != nil {
				t.Fatal(err)
			}
			var got []uint64
			for _, p := range resp.GetProcesses() {
				got = append(got, p.GetPid().GetId())
			}
			return got, resp.GetMore()
		}
		got, more := page(0, 2)
		if !slices.Equal(got, pids[:2]) || !more {
			t.Fatalf("first page %v %v", got, more)
		}
		got, more = page(pids[1], 2)
		if !slices.Equal(got, pids[2:4]) || !more {
			t.Fatalf("second page %v %v", got, more)
		}
		got, more = page(pids[998], 2)
		if !slices.Equal(got, pids[999:]) || more {
			t.Fatalf("last page %v %v", got, more)
		}
		for _, limit := range []uint32{0, 1000, 5000} {
			if got, more := page(0, limit); !slices.Equal(got, pids[:1000]) || !more {
				t.Fatalf("limit %d: %d, more %v", limit, len(got), more)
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
		c := cluster(t, []inspect.Option{inspect.AllowActions()}, nil, "a", "b")
		w, err := c.Node("b").Spawn(waiting, proc.WithName("w"))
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
