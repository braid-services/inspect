package inspect_test

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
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

// cluster starts nodes that each serve an Inspector made with opts, a new
// one each time a node starts, as an application makes one per node.
func cluster(t *testing.T, opts []inspect.Option, more []proctest.Option, names ...string) *proctest.Cluster {
	t.Helper()
	inspectors := map[string]*inspect.Inspector{}
	return proctest.NewWith(t, append([]proctest.Option{
		proctest.WithConfig(func(name string, cfg *proc.Config) {
			in := inspect.New(append([]inspect.Option{inspect.WithLogger(quiet)}, opts...)...)
			inspectors[name] = in
			cfg.Hooks = slices.Insert(cfg.Hooks, 0, in.Hooks())
		}),
		proctest.WithServices(func(n *proc.Node, s *grpc.Server) { inspectors[n.ID().Name].Register(s, n) }),
	}, more...), names...)
}

// quiet is where the tests' actions are logged, unless a test looks.
var quiet = slog.New(slog.DiscardHandler)

func client(c *proctest.Cluster, node string) inspectv1.InspectorClient {
	return inspectv1.NewInspectorClient(c.Conn(node))
}

func byPID(p proc.PID) *inspectv1.Target {
	return &inspectv1.Target{Kind: &inspectv1.Target_Pid{Pid: p.Proto()}}
}

func byName(n string) *inspectv1.Target {
	return &inspectv1.Target{Kind: &inspectv1.Target_Name{Name: n}}
}

func code(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("want %v, got %v", want, err)
	}
}

// says checks err's code, and that its message names what failed.
func says(t *testing.T, err error, want codes.Code, names string) {
	t.Helper()
	if code(t, err, want); !strings.Contains(status.Convert(err).Message(), names) {
		t.Fatalf("%v does not say %s", err, names)
	}
}

// list is what ic lists for req: every process, and the responses they
// came in.
func list(t *testing.T, ic inspectv1.InspectorClient, req *inspectv1.ListProcessesRequest) ([]*inspectv1.ProcessInfo, []*inspectv1.ListProcessesResponse) {
	t.Helper()
	stream, err := ic.ListProcesses(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	var all []*inspectv1.ProcessInfo
	var responses []*inspectv1.ListProcessesResponse
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return all, responses
		}
		if err != nil {
			t.Fatal(err)
		}
		all, responses = append(all, resp.GetProcesses()...), append(responses, resp)
	}
}

// ping is the message the tests' processes take.
func ping(n int64) *wrapperspb.Int64Value { return wrapperspb.Int64(n) }

// waiting is a process that only waits to be told to exit.
func waiting(p *proc.Process[*wrapperspb.Int64Value]) error {
	for {
		if _, err := p.Receive(); err != nil {
			return err
		}
	}
}

// worker counts handled pings, says how many in its inspect map, and blocks
// on 7 until release is closed.
func worker(release <-chan struct{}) (func(*proc.Process[*wrapperspb.Int64Value]) error, proc.SpawnOption) {
	handled := 0
	fn := func(p *proc.Process[*wrapperspb.Int64Value]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			handled++
			if m.Body.GetValue() == 7 {
				<-release
			}
		}
	}
	return fn, proc.WithInspect(func() map[string]string { return map[string]string{"handled": string(rune('0' + handled))} })
}

// members is a Membership that reports its members up, and nothing more
// until its watch ends.
type members []proc.Member

func (ms members) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	ch := make(chan proc.MemberEvent, len(ms))
	for _, m := range ms {
		ch <- proc.MemberEvent{Member: m, Up: true}
	}
	context.AfterFunc(ctx, func() { close(ch) })
	return ch, nil
}

// watch opens a watch of node's events, and returns what it receives, on a
// channel closed with the error that ended it.
func watch(t *testing.T, ctx context.Context, c *proctest.Cluster, node string, req *inspectv1.WatchRequest) (<-chan *inspectv1.WatchResponse, *error) {
	t.Helper()
	stream, err := client(c, node).Watch(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	got, end := make(chan *inspectv1.WatchResponse, 1024), new(error)
	go func() {
		defer close(got)
		for {
			resp, err := stream.Recv()
			if err != nil {
				*end = err
				return
			}
			got <- resp
		}
	}()
	return got, end
}

// next is the next value on got; it fails the test once got closes, or
// after an hour of a synctest bubble's fake time with none.
func next[T any](t *testing.T, got <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-got:
		if !ok {
			t.Fatal("the stream ended")
		}
		return v
	case <-time.After(time.Hour):
		t.Fatal("nothing within an hour")
		var zero T
		return zero
	}
}
