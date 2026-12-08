package inspect_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/inspect"
	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

func anyOf(t *testing.T, m proto.Message) *anypb.Any {
	t.Helper()
	a, err := anypb.New(m)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

var allowed = []inspect.Option{inspect.AllowActions()}

// exited watches pid, and returns a func that waits for it to exit and
// returns its reason.
func exited(t *testing.T, n *proc.Node, pid proc.PID) func() string {
	t.Helper()
	reason := make(chan string, 1)
	go func() {
		r, err := n.Wait(t.Context(), pid)
		if err != nil {
			r = err.Error()
		}
		reason <- r
	}()
	synctest.Wait()
	return func() string { return <-reason }
}

// Guards I06.
func TestSendAndExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, allowed, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		got := make(chan int64, 1)
		target, _ := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m.Body.GetValue()
			}
		}, proc.WithName("t"))

		body := anyOf(t, ping(5))
		if _, err := ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("t"), Body: body}); err != nil {
			t.Fatal(err)
		}
		if v := next(t, got); v != 5 {
			t.Fatalf("got %d", v)
		}
		_, err := ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("t")})
		says(t, err, codes.InvalidArgument, "body")
		_, err = ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("t"), Body: &anypb.Any{TypeUrl: "type.googleapis.com/no.Such"}})
		code(t, err, codes.InvalidArgument)
		_, err = ic.Send(t.Context(), &inspectv1.SendRequest{Body: body})
		code(t, err, codes.InvalidArgument)
		_, err = ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("nobody"), Body: body})
		says(t, err, codes.NotFound, `"nobody"`)
		_, err = ic.Send(t.Context(), &inspectv1.SendRequest{Target: byPID(proc.PID{Node: "a", Incarnation: n.ID().Incarnation, ID: 999}), Body: body})
		code(t, err, codes.NotFound)

		// Exit by name, killed by default.
		reason := exited(t, n, target.PID())
		if _, err := ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byName("t")}); err != nil {
			t.Fatal(err)
		}
		if r := reason(); r != "killed" {
			t.Fatalf("reason %q", r)
		}
		// Gone: no process to act on.
		_, err = ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byPID(target.PID())})
		code(t, err, codes.NotFound)
		_, err = ic.Exit(t.Context(), &inspectv1.ExitRequest{})
		code(t, err, codes.InvalidArgument)
	})
}

// An Exit gives a reason of the client's, never one of proc's own: a
// supervisor would not restart a transient child that exits normal or
// shutdown, and the others say what the node, not a client, decided.
// Guards I11, I12.
func TestExitReasons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, allowed, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		w, _ := n.Spawn(waiting)
		for _, r := range []string{proc.ReasonNormal, proc.ReasonShutdown, proc.ReasonNoConnection, proc.ReasonNoProc, proc.ReasonGoexit,
			proc.ReasonType, proc.ReasonDenied, proc.ReasonMailboxFull, strings.Repeat("x", 1025)} {
			_, err := ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byPID(w.PID()), Reason: r})
			code(t, err, codes.InvalidArgument)
		}
		if _, ok := n.Process(w.PID()); !ok {
			t.Fatal("a refused exit ended the process")
		}
		reason := exited(t, n, w.PID())
		long := strings.Repeat("x", 1024)
		if _, err := ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byPID(w.PID()), Reason: long}); err != nil {
			t.Fatal(err)
		}
		if r := reason(); r != long {
			t.Fatalf("reason %q", r)
		}
	})
}

// answering answers a ping by its value: with a string, an error, one that
// is not valid text, an answer that cannot be encoded, a nil of the
// answer's type, nil, no answer, or by exiting.
func answering(p *proc.Process[*wrapperspb.Int64Value]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		switch m.Body.GetValue() {
		case 1:
			_ = m.Reply(wrapperspb.String("pong"), nil)
		case 2:
			_ = m.Reply(nil, errors.New("refused"))
		case 3:
			_ = m.Reply(nil, errors.New("\xff"))
		case 4:
			_ = m.Reply(wrapperspb.String("\xff"), nil)
		case 6:
			_ = m.Reply((*wrapperspb.StringValue)(nil), nil)
		case 8:
			_ = m.Reply(nil, nil)
		case 9:
			return nil
		}
	}
}

// Guards I12, I13.
func TestCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, allowed, nil, "a")
		n, ic := c.Node("a"), client(c, "a")
		if _, err := n.Spawn(answering, proc.WithName("answers")); err != nil {
			t.Fatal(err)
		}
		call := func(ctx context.Context, target *inspectv1.Target, body proto.Message) (*inspectv1.CallResponse, error) {
			t.Helper()
			var b *anypb.Any
			if body != nil {
				b = anyOf(t, body)
			}
			return ic.Call(ctx, &inspectv1.CallRequest{Target: target, Body: b})
		}

		resp, err := call(t.Context(), byName("answers"), ping(1))
		if err != nil {
			t.Fatal(err)
		}
		var answer wrapperspb.StringValue
		if err := resp.GetBody().UnmarshalTo(&answer); err != nil || answer.GetValue() != "pong" {
			t.Fatalf("%v %v", &answer, err)
		}
		// A nil of the answer's type is that type, empty.
		resp, err = call(t.Context(), byName("answers"), ping(6))
		if err != nil || !resp.GetBody().MessageIs(&wrapperspb.StringValue{}) || len(resp.GetBody().GetValue()) != 0 {
			t.Fatalf("%v %v", resp, err)
		}
		// An answer that is an error keeps its text, as Unknown.
		_, err = call(t.Context(), byName("answers"), ping(2))
		code(t, err, codes.Unknown)
		if msg := status.Convert(err).Message(); msg != "refused" {
			t.Errorf("message %q", msg)
		}
		_, err = call(t.Context(), byName("answers"), ping(4))
		code(t, err, codes.Internal)
		// nil is no type: proc's ErrType, as for a request of a type the
		// process does not take.
		_, err = call(t.Context(), byName("answers"), ping(8))
		code(t, err, codes.InvalidArgument)
		_, err = call(t.Context(), byName("answers"), wrapperspb.String("ping"))
		code(t, err, codes.InvalidArgument)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err = call(ctx, byName("answers"), ping(5))
		code(t, err, codes.DeadlineExceeded)
		// With no deadline of its own, a call waits 30s at most.
		start, body, result := time.Now(), anyOf(t, ping(5)), make(chan error, 1)
		go func() {
			_, err := ic.Call(t.Context(), &inspectv1.CallRequest{Target: byName("answers"), Body: body})
			result <- err
		}()
		select {
		case err := <-result:
			code(t, err, codes.DeadlineExceeded)
			if waited := time.Since(start); waited != 30*time.Second {
				t.Errorf("waited %v", waited)
			}
		case <-time.After(time.Minute):
			t.Fatal("a call with no deadline still waits after a minute")
		}

		_, err = call(t.Context(), byName("nobody"), ping(1))
		code(t, err, codes.NotFound)
		_, err = call(t.Context(), byName("answers"), nil)
		says(t, err, codes.InvalidArgument, "body")
		_, err = ic.Call(t.Context(), &inspectv1.CallRequest{Target: byName("answers"), Body: &anypb.Any{TypeUrl: "type.googleapis.com/no.Such"}})
		code(t, err, codes.InvalidArgument)
		_, err = call(t.Context(), nil, ping(1))
		code(t, err, codes.InvalidArgument)

		// A full mailbox is overload, not absence.
		full, err := n.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
			<-p.Context().Done()
			return nil
		}, proc.WithName("full"), proc.WithMailboxLimit(1))
		if err != nil {
			t.Fatal(err)
		}
		_ = full.Send(t.Context(), n, ping(1))
		_, err = call(t.Context(), byName("full"), ping(1))
		code(t, err, codes.ResourceExhausted)

		// A callee that exits before answering is gone.
		_, err = call(t.Context(), byName("answers"), ping(9))
		code(t, err, codes.NotFound)
	})
}

// Guards I08.
func TestActionsNotAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := cluster(t, nil, nil, "a")
		w, _ := c.Node("a").Spawn(waiting, proc.WithName("w"))
		ic, body := client(c, "a"), anyOf(t, ping(1))
		_, err := ic.Send(t.Context(), &inspectv1.SendRequest{Target: byName("w"), Body: body})
		code(t, err, codes.PermissionDenied)
		_, err = ic.Call(t.Context(), &inspectv1.CallRequest{Target: byName("w"), Body: body})
		code(t, err, codes.PermissionDenied)
		_, err = ic.Exit(t.Context(), &inspectv1.ExitRequest{Target: byName("w")})
		code(t, err, codes.PermissionDenied)
		if _, ok := c.Node("a").Process(w.PID()); !ok {
			t.Fatal("exited")
		}
		if _, err := ic.GetProcess(t.Context(), &inspectv1.GetProcessRequest{Target: byName("w")}); err != nil {
			t.Fatal("reads stay allowed:", err)
		}
	})
}

// records is a slog.Handler that keeps its records.
type records struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (*records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, rec)
	return nil
}
func (r *records) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *records) WithGroup(string) slog.Handler      { return r }

// lines are the records as "msg key=value ...".
func (r *records) lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, rec := range r.recs {
		line := rec.Message
		rec.Attrs(func(a slog.Attr) bool {
			line += " " + a.String()
			return true
		})
		out = append(out, line)
	}
	return out
}

// Each action is logged on its node, and is an event, with who asked, what,
// of which process, and how it ended.
// Guards I04, I09.
func TestActionsAudited(t *testing.T) {
	user := func(ctx context.Context) string {
		md, _ := metadata.FromIncomingContext(ctx)
		return strings.Join(md.Get("user"), ",")
	}
	for _, tc := range []struct {
		name   string
		opts   []inspect.Option
		caller string
	}{
		{"peer", nil, "bufconn"},
		{"WithCaller", []inspect.Option{inspect.WithCaller(user)}, "ops@example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := &records{}
				c := cluster(t, append([]inspect.Option{inspect.AllowActions(), inspect.WithLogger(slog.New(log))}, tc.opts...), nil, "a")
				n := c.Node("a")
				answers, _ := n.Spawn(answering, proc.WithName("answers"))
				events, _ := watch(t, t.Context(), c, "a", &inspectv1.WatchRequest{
					From:  &inspectv1.Position{Incarnation: n.ID().Incarnation},
					Kinds: []inspectv1.EventKind{inspectv1.EventKind_EVENT_KIND_ACTION},
				})

				reason := exited(t, n, answers.PID())
				ctx := metadata.AppendToOutgoingContext(t.Context(), "user", "ops@example")
				ic := client(c, "a")
				_, _ = ic.Send(ctx, &inspectv1.SendRequest{Target: byName("answers"), Body: anyOf(t, ping(0))})
				_, _ = ic.Call(ctx, &inspectv1.CallRequest{Target: byName("answers"), Body: anyOf(t, ping(2))})
				_, _ = ic.Exit(ctx, &inspectv1.ExitRequest{Target: byName("answers"), Reason: "drained"})
				_, _ = ic.Exit(ctx, &inspectv1.ExitRequest{Target: byName("answers"), Reason: "normal"}) // refused before it is an action
				reason()

				pid := answers.PID().String()
				want := []string{
					"inspect: action method=send caller=" + tc.caller + " target=" + pid + " type=google.protobuf.Int64Value reason= error=",
					"inspect: action method=call caller=" + tc.caller + " target=" + pid + " type=google.protobuf.Int64Value reason= error=refused",
					"inspect: action method=exit caller=" + tc.caller + " target=" + pid + " type= reason=drained error=",
				}
				if got := log.lines(); strings.Join(got, "\n") != strings.Join(want, "\n") {
					t.Fatalf("logged\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
				for i, method := range []string{"send", "call", "exit"} {
					a := next(t, events).GetEvent().GetAction()
					if a.GetMethod() != method || a.GetCaller() != tc.caller || proc.PIDFromProto(a.GetTarget()) != answers.PID() {
						t.Fatalf("event %d: %v", i, a)
					}
				}
			})
		})
	}
}
