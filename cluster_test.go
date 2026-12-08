package inspect_test

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// A client that reaches one node's Inspector finds every node's through the
// members it lists, and each answers for its own node alone.
// Guards I04.
func TestEveryNodeFoundFromOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := []string{"a", "b", "c"}
		var ms members
		for _, n := range names {
			// The address under MetadataKey: here the name proctest serves it by.
			ms = append(ms, proc.Member{Name: n, Metadata: map[string]string{inspect.MetadataKey: n}})
		}
		c := cluster(t, nil, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Membership = ms })}, names...)
		spawned := map[string]proc.PID{}
		for _, n := range names {
			w, err := c.Node(n).Spawn(waiting, proc.WithLabel("w"))
			if err != nil {
				t.Fatal(err)
			}
			spawned[n] = w.PID()
		}
		synctest.Wait()

		resp, err := client(c, "a").GetNode(t.Context(), &inspectv1.GetNodeRequest{ExcludeLinks: true})
		if err != nil {
			t.Fatal(err)
		}
		found := map[string]string{}
		for _, m := range resp.GetNode().GetMembers() {
			found[m.GetId().GetName()] = m.GetMetadata()[inspect.MetadataKey]
		}
		if got := slices.Sorted(maps.Keys(found)); !slices.Equal(got, names) {
			t.Fatalf("members %v", got)
		}
		for name, addr := range found {
			ic := client(c, addr)
			node, err := ic.GetNode(t.Context(), &inspectv1.GetNodeRequest{})
			if err != nil || node.GetNode().GetId().GetName() != name {
				t.Fatalf("%s at %s: %v %v", name, addr, node, err)
			}
			list, err := ic.ListProcesses(t.Context(), &inspectv1.ListProcessesRequest{Label: "w"})
			if err != nil || len(list.GetProcesses()) != 1 || proc.PIDFromProto(list.GetProcesses()[0].GetPid()) != spawned[name] {
				t.Fatalf("%s lists %v %v", name, list, err)
			}
			got, _ := watch(t, t.Context(), c, addr, &inspectv1.WatchRequest{
				From:  &inspectv1.Position{Incarnation: c.Node(name).ID().Incarnation},
				Kinds: []inspectv1.EventKind{inspectv1.EventKind_EVENT_KIND_SPAWNED},
			})
			if ev := next(t, got).GetEvent(); proc.PIDFromProto(ev.GetSpawned().GetPid()) != spawned[name] {
				t.Fatalf("%s's first spawn: %v", name, ev)
			}
		}
	})
}

// A client that stops watching a node, and comes back with the position of
// the last event it saw, misses nothing the node did meanwhile.
// Guards I01.
func TestWatchResumesWithoutGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a", "b", "c")
		b := c.Node("b")
		spawn(t, b, 2)
		ctx, cancel := context.WithCancel(t.Context())
		got, _ := watch(t, ctx, c, "b", &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: b.ID().Incarnation}})
		var last *inspectv1.Event
		for range 2 {
			last = next(t, got).GetEvent()
		}
		cancel()
		spawn(t, b, 3) // while no one watches
		got, _ = watch(t, t.Context(), c, "b", &inspectv1.WatchRequest{From: &inspectv1.Position{Incarnation: b.ID().Incarnation, Sequence: last.GetSequence()}})
		spawn(t, b, 1)
		if seen := take(t, got, 4); !slices.Equal(seen, []string{"#3", "#4", "#5", "#6"}) {
			t.Fatalf("after #%d: %v", last.GetSequence(), seen)
		}
	})
}

// A node's actions are refused until its owner allows them; then each is
// in that node's log and events, and in no other node's.
// Guards I04, I08, I09.
func TestActionsAllowedPerNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		allow := map[string]bool{}
		logs := map[string]*records{}
		inspectors := map[string]*inspect.Inspector{}
		c := proctest.NewWith(t, []proctest.Option{
			proctest.WithConfig(func(name string, cfg *proc.Config) {
				logs[name] = &records{}
				opts := []inspect.Option{inspect.WithLogger(slog.New(logs[name]))}
				if allow[name] {
					opts = append(opts, inspect.AllowActions())
				}
				inspectors[name] = inspect.New(opts...)
				cfg.Hooks = slices.Insert(cfg.Hooks, 0, inspectors[name].Hooks())
			}),
			proctest.WithServices(func(n *proc.Node, s *grpc.Server) { inspectors[n.ID().Name].Register(s, n) }),
		}, "a", "b", "c")
		exitB := func() error {
			t.Helper()
			w, err := c.Node("b").Spawn(waiting, proc.WithName("w"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = client(c, "b").Exit(t.Context(), &inspectv1.ExitRequest{Target: byPID(w.PID())})
			return err
		}
		code(t, exitB(), codes.PermissionDenied)

		allow["b"] = true
		c.Stop("b")
		c.Restart("b")
		synctest.Wait() // the client hears its old connection end, or its call may go on it
		if err := exitB(); err != nil {
			t.Fatal(err)
		}
		for _, n := range []string{"a", "c"} {
			if l := logs[n].lines(); len(l) != 0 {
				t.Fatalf("%s logged %v", n, l)
			}
		}
		if l := logs["b"].lines(); len(l) != 1 || !strings.Contains(l[0], "method=exit") {
			t.Fatalf("b logged %v", l)
		}
		got, _ := watch(t, t.Context(), c, "b", &inspectv1.WatchRequest{
			From:  &inspectv1.Position{Incarnation: c.Node("b").ID().Incarnation},
			Kinds: []inspectv1.EventKind{inspectv1.EventKind_EVENT_KIND_ACTION},
		})
		if a := next(t, got).GetEvent().GetAction(); a.GetMethod() != "exit" || a.GetReason() != "killed" {
			t.Fatalf("%v", a)
		}
	})
}
