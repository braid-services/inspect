package inspect

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

const (
	// A stream that ends is opened again after a wait drawn at random below
	// a ceiling, which starts at minBackoff and doubles each time up to
	// maxBackoff, and starts again after a stream that lasted maxBackoff.
	minBackoff = 2 * time.Second
	maxBackoff = 2 * time.Minute
	// An idle connection is pinged each keepaliveTime, and dropped if the
	// console does not answer within keepaliveTimeout.
	keepaliveTime    = time.Minute
	keepaliveTimeout = 20 * time.Second
	// closeWait is how long after it stopped a node waits for its stream to
	// end, before it ends it.
	closeWait = 10 * time.Second
	// maxRequests is how many requests a stream runs at once.
	maxRequests = 64
	// maxFrame is the largest frame a console takes: gRPC's default limit
	// on a message received.
	maxFrame = 4 << 20
)

// Console is a console a node connects out to (ConnectTo), for one that its
// network does not let in.
type Console struct {
	// Target is the console's address, as grpc.NewClient takes it: through
	// the proxy that HTTPS_PROXY names, if any.
	Target string
	// Cluster is the cluster the node says, in its Hello, it is of.
	Cluster string
	// DialOptions are the connection's, its credentials among them, which
	// grpc.NewClient requires. They follow inspect's keepalive, a ping each
	// minute the connection is idle, and may replace it. A gRPC server takes
	// those pings once its keepalive.EnforcementPolicy's MinTime is less
	// than a minute.
	DialOptions []grpc.DialOption
}

// ConnectTo serves the Inspector for node to the console c, on a stream
// node opens (Console.Connect), until ctx is done or node has stopped. It
// then ends the requests it runs, closes its side of the stream, and
// returns nil once the console has ended it, or closeWait later. Whenever
// the stream ends otherwise, it logs why, and opens another after a
// randomized backoff. It returns at once only the
// error grpc.NewClient returns for c. node is the one Register takes, if
// both are called, which it panics otherwise, and its Config.Hooks hold
// in's.
func (in *Inspector) ConnectTo(ctx context.Context, node *proc.Node, c Console) error {
	in.bind(node)
	opts := append([]grpc.DialOption{grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveTime, Timeout: keepaliveTimeout})}, c.DialOptions...)
	conn, err := grpc.NewClient(c.Target, opts...)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	console := inspectv1.NewConsoleClient(conn)
	ceiling := minBackoff
	for {
		start := time.Now()
		err := in.connect(ctx, node, console, c)
		if ctx.Err() != nil || stopped(node) {
			return nil
		}
		if time.Since(start) >= maxBackoff {
			ceiling = minBackoff
		}
		wait := jitter(ceiling)
		ceiling = min(2*ceiling, maxBackoff)
		in.log.LogAttrs(ctx, slog.LevelWarn, "inspect: console stream ended",
			slog.String("console", c.Target), slog.String("error", err.Error()), slog.Duration("retry", wait))
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil
		case <-node.Stopped():
			return nil
		}
	}
}

// jitter draws a wait below ceiling.
var jitter = rand.N[time.Duration]

// stopped says whether n has stopped.
func stopped(n *proc.Node) bool {
	select {
	case <-n.Stopped():
		return true
	default:
		return false
	}
}

// connect serves one stream of the console's, until it ends: none for a
// node that has stopped or a ctx done, and the node's stop or ctx ends the
// dial. The stream outlives ctx, which ends it as the node's stop does
// (serve).
func (in *Inspector) connect(ctx context.Context, n *proc.Node, console inspectv1.ConsoleClient, c Console) error {
	if stopped(n) {
		return errNodeStopped
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	sctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancel(nil)
	opened := make(chan struct{})
	var opening sync.WaitGroup
	opening.Go(func() { // a node that stops, or ctx, ends the dial
		select {
		case <-n.Stopped():
			cancel(errNodeStopped)
		case <-ctx.Done():
			cancel(context.Cause(ctx))
		case <-opened:
		}
	})
	stream, err := console.Connect(sctx)
	close(opened)
	opening.Wait()
	if err != nil {
		return err
	}
	return in.serve(ctx, sctx, cancel, n, leaving{stream, console}, c)
}

// frames is a console's stream, as the node sees it, and the console's
// Leave of it.
type frames interface {
	Send(*inspectv1.FromNode) error
	CloseSend() error
	Recv() (*inspectv1.ToNode, error)
	Leave(context.Context, *inspectv1.LeaveRequest) error
}

// leaving is a console's stream, with its console's Leave.
type leaving struct {
	grpc.BidiStreamingClient[inspectv1.FromNode, inspectv1.ToNode]
	console inspectv1.ConsoleClient
}

func (l leaving) Leave(ctx context.Context, r *inspectv1.LeaveRequest) error {
	_, err := l.console.Leave(ctx, r)
	return err
}

// consoleCaller is the context key of the caller a console names.
type consoleCaller struct{}

// errNodeStopped ends watches, actions and console streams on node shutdown.
var errNodeStopped = status.Error(codes.Unavailable, "inspect: node stopped")

// tunnel is a console's stream that a node serves.
type tunnel struct {
	in     *Inspector
	s      frames
	ctx    context.Context // the stream's, each request's under it
	caller string          // an action's, when the console names none
	// send is held for each Send, and from a request's end to its last
	// frame sent: an ID that runs no more has had its last frame.
	send    sync.Mutex
	mu      sync.Mutex
	running map[uint64]context.CancelFunc
	node    *proc.Node      // once it has stopped, no more requests run
	quit    context.Context // nor once it is done: ConnectTo's
	wg      sync.WaitGroup  // the Hello, requests running and refusals being sent
}

// serve sends the Hello, then runs each request s brings, until s fails or
// a request's ID is one running, which cancel then ends s with; once the
// node has stopped, or quit is done, it drops each request it reads, and
// quit cancels those running. It then tells the console that the node
// leaves, if the Hello was sent, and once every request has ended, it
// closes its side of s, which gRPC does after the frames it holds; it
// cancels s once closeWait has passed since the node stopped or quit was
// done, whatever the console and the requests do. It returns once each
// request has ended, and the console has answered the Leave, closed s with
// OK, or closeWait has passed, with the reason s ended.
func (in *Inspector) serve(quit, ctx context.Context, cancel context.CancelCauseFunc, n *proc.Node, s frames, c Console) error {
	t := &tunnel{in: in, s: s, ctx: ctx, caller: c.Target, running: map[uint64]context.CancelFunc{}, node: n, quit: quit}
	hello := &inspectv1.Hello{Node: nodeIDTo(n.ID()), Cluster: text(c.Cluster), Server: in.server(), Leaves: true, Stream: rand.Uint64()}
	t.wg.Add(1)                   // CloseSend waits for the Hello too
	greeted := make(chan bool, 1) // whether the Hello was sent
	var drain sync.WaitGroup
	defer drain.Wait()
	drain.Go(func() {
		cause, quitting := errNodeStopped, false
		select {
		case <-n.Stopped():
		case <-quit.Done():
			cause, quitting = context.Cause(quit), true
		case <-ctx.Done():
			return
		}
		lctx, stop := context.WithTimeout(context.WithoutCancel(quit), closeWait)
		drain.Go(func() {
			defer stop()
			if !<-greeted || ctx.Err() != nil { // one the console knows nothing of, or a cut it would read as a stop
				return
			}
			err := s.Leave(lctx, &inspectv1.LeaveRequest{Hello: hello})
			if err != nil && status.Code(err) != codes.Unimplemented && !errors.Is(lctx.Err(), context.Canceled) {
				in.log.LogAttrs(lctx, slog.LevelWarn, "inspect: the console was not told the node leaves",
					slog.String("console", c.Target), slog.String("error", err.Error()))
			}
		})
		late := time.AfterFunc(closeWait, func() { cancel(cause) })
		// take, which counts each request under mu, sees the stop or quit
		// from here on, and counts none more.
		t.mu.Lock()
		if quitting { // a node's stop ends its requests itself
			for _, cancel := range t.running {
				cancel()
			}
		}
		t.mu.Unlock()
		t.wg.Wait()
		t.send.Lock()
		_ = s.CloseSend()
		t.send.Unlock()
		<-ctx.Done()
		if late.Stop() && errors.Is(context.Cause(ctx), io.EOF) {
			stop() // the console closed the stream: the Leave is moot
		}
	})
	err := t.sendFrame(0, &inspectv1.FromNode{Answer: &inspectv1.FromNode_Hello{Hello: hello}})
	greeted <- err == nil
	t.wg.Done()
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = ended(s)
		}
		cancel(err)
		return err
	}
	for {
		f, err := s.Recv()
		if err == nil {
			err = t.take(f)
		}
		if err != nil {
			cancel(err)
			t.wg.Wait()
			return err
		}
	}
}

// ended is why s ended, which its Send said only as io.EOF: what Recv
// returns after the frames it holds.
func ended(s frames) error {
	for {
		if _, err := s.Recv(); err != nil {
			return err
		}
	}
}

// take runs the request f, or refuses it with its End, or cancels the one
// it names. A request read once the node has stopped, or quit is done, is
// dropped, as the stream's end, which follows, ends it; otherwise one whose ID one running
// has is an error. A refusal is sent from the loop that reads: a console
// that does not read stops the node reading.
func (t *tunnel) take(f *inspectv1.ToNode) error {
	id := f.GetId()
	t.mu.Lock()
	cancel, running := t.running[id]
	if f.GetCancel() != nil {
		if running {
			cancel()
		}
		t.mu.Unlock()
		return nil
	}
	if stopped(t.node) || t.quit.Err() != nil {
		t.mu.Unlock()
		return nil
	}
	if running {
		t.mu.Unlock()
		return status.Errorf(codes.InvalidArgument, "inspect: the console sent request %d while one of that ID runs", id)
	}
	run := t.handler(id, f)
	var refused error
	switch {
	case run == nil:
		refused = status.Error(codes.Unimplemented, "inspect: a request this node does not know")
	case len(t.running) == maxRequests:
		refused = status.Errorf(codes.ResourceExhausted, "inspect: %d requests run already", maxRequests)
	}
	if refused != nil {
		t.wg.Add(1) // under mu: the drain waits for the End
		t.mu.Unlock()
		_ = t.sendFrame(id, end(refused))
		t.wg.Done()
		return nil
	}
	ctx, cancel := context.WithCancel(context.WithValue(t.ctx, consoleCaller{}, cmp.Or(f.GetCaller(), t.caller)))
	t.running[id] = cancel
	t.wg.Go(func() { t.finish(id, run(ctx)) })
	t.mu.Unlock()
	return nil
}

// handler is what answers the request f of ID id with its last frame, or
// nil for one the node does not know.
func (t *tunnel) handler(id uint64, f *inspectv1.ToNode) func(context.Context) *inspectv1.FromNode {
	in := t.in
	switch r := f.GetRequest().(type) {
	case *inspectv1.ToNode_GetNode:
		return unary(in.GetNode, r.GetNode, func(a *inspectv1.GetNodeResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_GetNode{GetNode: a}}
		})
	case *inspectv1.ToNode_ListProcesses:
		return streamed(t, id, in.list, r.ListProcesses, func(a *inspectv1.ListProcessesResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_ListProcesses{ListProcesses: a}}
		})
	case *inspectv1.ToNode_GetProcess:
		return unary(in.GetProcess, r.GetProcess, func(a *inspectv1.GetProcessResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_GetProcess{GetProcess: a}}
		})
	case *inspectv1.ToNode_Query:
		return unary(in.Query, r.Query, func(a *inspectv1.QueryResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_Query{Query: a}}
		})
	case *inspectv1.ToNode_Send:
		return unary(in.Send, r.Send, func(a *inspectv1.SendResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_Send{Send: a}}
		})
	case *inspectv1.ToNode_Call:
		return unary(in.Call, r.Call, func(a *inspectv1.CallResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_Call{Call: a}}
		})
	case *inspectv1.ToNode_Exit:
		return unary(in.Exit, r.Exit, func(a *inspectv1.ExitResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_Exit{Exit: a}}
		})
	case *inspectv1.ToNode_Watch:
		return streamed(t, id, in.watch, r.Watch, func(a *inspectv1.WatchResponse) *inspectv1.FromNode {
			return &inspectv1.FromNode{Answer: &inspectv1.FromNode_Watch{Watch: a}}
		})
	}
	return nil
}

// unary is what answers a request of a unary RPC: its answer, or its End.
func unary[Req, Resp any](rpc func(context.Context, Req) (Resp, error), req Req, answer func(Resp) *inspectv1.FromNode) func(context.Context) *inspectv1.FromNode {
	return func(ctx context.Context) *inspectv1.FromNode {
		resp, err := rpc(ctx, req)
		if err != nil {
			return end(err)
		}
		return answer(resp)
	}
}

// streamed is what answers a request of a streaming RPC, of ID id: it sends a
// frame of each response, and returns the End.
func streamed[Req, Resp any](t *tunnel, id uint64, rpc func(context.Context, Req, func(Resp) error) error, req Req, answer func(Resp) *inspectv1.FromNode) func(context.Context) *inspectv1.FromNode {
	return func(ctx context.Context) *inspectv1.FromNode {
		err := rpc(ctx, req, func(resp Resp) error {
			t.send.Lock()
			defer t.send.Unlock()
			if err := ctx.Err(); err != nil { // cancelled, however far behind
				return status.FromContextError(err).Err()
			}
			return t.sendLocked(id, answer(resp))
		})
		if err == nil && ctx.Err() != nil { // a watch whose request was cancelled, or whose stream ended
			err = status.FromContextError(ctx.Err()).Err()
		}
		return end(err)
	}
}

// end is the End of a request that err ended, OK for none.
func end(err error) *inspectv1.FromNode {
	s := status.Convert(err)
	return &inspectv1.FromNode{Answer: &inspectv1.FromNode_End{End: &inspectv1.End{Code: uint32(s.Code()), Message: text(s.Message())}}}
}

// finish sends the last frame of the request id, once it runs no more.
func (t *tunnel) finish(id uint64, last *inspectv1.FromNode) {
	t.send.Lock()
	defer t.send.Unlock()
	t.mu.Lock()
	t.running[id]()
	delete(t.running, id)
	t.mu.Unlock()
	_ = t.sendLocked(id, last)
}

func (t *tunnel) sendFrame(id uint64, f *inspectv1.FromNode) error {
	t.send.Lock()
	defer t.send.Unlock()
	return t.sendLocked(id, f)
}

// errFrameTooLarge is a frame over maxFrame, which a list or a watch ends
// with, and which a request's last frame is sent as in its place.
var errFrameTooLarge = status.Errorf(codes.ResourceExhausted, "inspect: a frame over %d bytes", maxFrame)

// sendLocked sends f as a frame of the request id, unless it is too large.
func (t *tunnel) sendLocked(id uint64, f *inspectv1.FromNode) error {
	f.Id = id
	if proto.Size(f) > maxFrame {
		if f.GetHello() != nil || f.GetWatch() != nil || f.GetListProcesses() != nil {
			return errFrameTooLarge
		}
		f = end(errFrameTooLarge)
		f.Id = id
	}
	return t.s.Send(f)
}
