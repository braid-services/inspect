package inspect_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/wrapperspb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// keyed are what each order sorts by, as the node's own snapshot has it.
var keyed = map[inspectv1.Order]func(proc.Info) time.Duration{
	inspectv1.Order_ORDER_MAILBOX_DEPTH: func(p proc.Info) time.Duration { return time.Duration(p.Mailbox.Depth) },
	inspectv1.Order_ORDER_MESSAGE_AGE:   func(p proc.Info) time.Duration { return p.Mailbox.OldestAge },
	inspectv1.Order_ORDER_BUSY_FOR:      func(p proc.Info) time.Duration { return p.BusyFor },
	inspectv1.Order_ORDER_CALL_AGE: func(p proc.Info) time.Duration {
		if len(p.Calls) == 0 {
			return 0
		}
		return time.Since(p.Calls[0].Since)
	},
}

// A sorted list has the first of the processes that match, those with the
// most of what it is sorted by, as many as its limit, and none with none of
// it.
// Guards I12, I20.
func TestSortedLists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		n := c.Node("a")
		silent, err := n.Spawn(waiting)
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		defer close(release)
		// What a process does with a message: 0 is nothing, 1 blocks, and 2
		// calls a process that does not answer.
		act := func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				switch m.Body.GetValue() {
				case 1:
					<-release
				case 2:
					ctx, cancel := context.WithCancel(p.Context())
					go func() { <-release; cancel() }()
					_, _ = silent.Call[*wrapperspb.Int64Value](ctx, p, ping(0))
				}
			}
		}
		const many = 24
		var ws []proc.Addr[*wrapperspb.Int64Value]
		for i := range many {
			w, err := n.Spawn(act, proc.WithLabel([]string{"even", "odd"}[i%2]))
			if err != nil {
				t.Fatal(err)
			}
			ws = append(ws, w)
		}
		send := func(i int, v int64) {
			if err := ws[i].Send(t.Context(), n, ping(v)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond)
		}
		// In another order than their PIDs', with as many messages each as
		// some others, and one in three idle.
		for j := range many {
			i := j * 7 % many
			send(i, int64(i%3))
		}
		for j := range many {
			i := j * 5 % many
			for range i / 3 % 4 {
				if i%3 != 0 {
					send(i, 0)
				}
			}
		}
		synctest.Wait()

		for order, key := range keyed {
			for _, label := range []string{"", "odd"} {
				ps := slices.DeleteFunc(n.Processes(), func(p proc.Info) bool { return key(p) == 0 || label != "" && p.Label != label })
				slices.SortStableFunc(ps, func(a, b proc.Info) int { return cmp.Compare(key(b), key(a)) })
				if len(ps) < 4 {
					t.Fatalf("%v: only %d processes to sort", order, len(ps))
				}
				for _, limit := range []int{1, 3, len(ps) - 1, len(ps), 1000} {
					got, in := list(t, client(c, "a"), &inspectv1.ListProcessesRequest{Label: label, Order: order, Limit: uint32(limit)})
					var gotIDs, want []uint64
					for _, p := range got {
						gotIDs = append(gotIDs, p.GetPid().GetId())
					}
					for _, p := range ps[:min(limit, len(ps))] {
						want = append(want, p.PID.ID)
					}
					if !slices.Equal(gotIDs, want) || len(in) != 1 || in[0].GetMore() != (limit < len(ps)) || in[0].GetPosition() == nil || in[0].GetTime() == nil {
						t.Fatalf("%v of %q, limit %d: %v (more: %v) in %d responses, want %v of %d", order, label, limit, gotIDs, in[0].GetMore(), len(in), want, len(ps))
					}
				}
			}
		}
	})
}

// A sorted list is bounded as any other: it has a limit, of 1000 at most, and
// comes in responses of 256 KiB, of which one that cannot be sent ends it.
// Guards I12, I20.
func TestSortedListsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, in := solo(t)
		for i := range 5 {
			w, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error { <-p.Context().Done(); return nil }, proc.WithLabel(strings.Repeat("w", 100<<10)))
			if err != nil {
				t.Fatal(err)
			}
			for range i + 1 {
				_ = w.Send(t.Context(), n, ping(0))
			}
		}
		depth := inspectv1.Order_ORDER_MAILBOX_DEPTH
		for _, tc := range []struct {
			req  *inspectv1.ListProcessesRequest
			says string
		}{
			{&inspectv1.ListProcessesRequest{Order: depth}, "a limit from 1 to 1000, not 0"},
			{&inspectv1.ListProcessesRequest{Order: depth, Limit: 1001}, "a limit from 1 to 1000, not 1001"},
			{&inspectv1.ListProcessesRequest{Order: 99, Limit: 1}, "sorted by 99"},
		} {
			_, done := listDirect(t.Context(), in, tc.req, 8)
			says(t, <-done, codes.InvalidArgument, tc.says)
		}
		s, done := listDirect(t.Context(), in, &inspectv1.ListProcessesRequest{Order: depth, Limit: 1000}, 8)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var sizes, depths []string
		for len(s.sent) > 0 {
			r := <-s.sent
			sizes = append(sizes, fmt.Sprint(len(r.GetProcesses())))
			for _, p := range r.GetProcesses() {
				depths = append(depths, fmt.Sprint(p.GetMailbox().GetDepth()))
			}
		}
		if strings.Join(sizes, " ") != "2 2 1" || strings.Join(depths, " ") != "5 4 3 2 1" {
			t.Fatalf("responses of %v processes, of depths %v", sizes, depths)
		}
		ctx, cancel := context.WithCancel(t.Context())
		_, done = listDirect(ctx, in, &inspectv1.ListProcessesRequest{Order: depth, Limit: 1000}, 0)
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("a sorted list that could not be sent ended with %v", err)
		}
	})
}

// A process shows whom it waits on, the 16 oldest of its calls, and how many
// calls it has not answered.
func TestCallsShown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a", "b")
		silent, err := c.Node("b").Spawn(waiting, proc.WithName("silent"))
		if err != nil {
			t.Fatal(err)
		}
		caller, err := c.Node("a").Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for i := range 18 {
				to := silent
				if i == 1 {
					to = proc.Named[*wrapperspb.Int64Value]("b", "silent")
				}
				go func() { _, _ = to.Call[*wrapperspb.Int64Value](p.Context(), p, ping(int64(i))) }()
				time.Sleep(time.Second)
			}
			return waiting(p)
		})
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		time.Sleep(time.Minute)
		get := func(node string, pid proc.PID) *inspectv1.ProcessInfo {
			t.Helper()
			r, err := client(c, node).GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byPID(pid)})
			if err != nil {
				t.Fatal(err)
			}
			return r.GetProcess()
		}
		p := get("a", caller.PID())
		if calls := p.GetCalls(); len(calls) != 16 || p.GetCallsInFlight() != 18 || p.GetUnanswered() != 0 {
			t.Fatalf("%v", p)
		}
		for i, call := range p.GetCalls() {
			to, name := silent.PID(), ""
			if i == 1 {
				to, name = proc.PID{Node: "b"}, "silent"
			}
			if proc.PIDFromProto(call.GetTo()) != to || call.GetName() != name || call.GetType() != "google.protobuf.Int64Value" ||
				!call.GetSince().AsTime().Equal(began.Add(time.Duration(i)*time.Second)) {
				t.Fatalf("call %d: %v", i, call)
			}
		}
		if p := get("b", silent.PID()); p.GetUnanswered() != 18 || len(p.GetCalls()) != 0 {
			t.Fatalf("%v", p)
		}
	})
}
