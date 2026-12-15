package inspect

import (
	"cmp"
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// grant is a message that each process of a label may be asked.
type grant struct {
	label   string
	message protoreflect.FullName
}

// grants are what an option allows.
type grants map[grant]bool

func (gs grants) add(label string, messages []proto.Message) {
	for _, m := range messages {
		gs[grant{label, proto.MessageName(m)}] = true
	}
}

// allow says whether p may be asked what body carries, by its type alone.
func (gs grants) allow(p proc.Info, body *anypb.Any) bool {
	return gs[grant{p.Label, body.MessageName()}]
}

// allowedTo is gs as a client is told of them.
func allowedTo(gs grants) []*inspectv1.Allowed {
	var as []*inspectv1.Allowed
	for g := range gs {
		as = append(as, &inspectv1.Allowed{Label: text(g.label), Type: string(g.message)})
	}
	slices.SortFunc(as, func(a, b *inspectv1.Allowed) int {
		return cmp.Or(cmp.Compare(a.GetLabel(), b.GetLabel()), cmp.Compare(a.GetType(), b.GetType()))
	})
	return as
}

// question is a query that a process has yet to answer.
type question struct {
	body proto.Message
	turn chan struct{} // closed once its process has answered those before
}

// questions are the node's. A process is sent one at a time, the first of its
// line, which stays there though its client gives up, as it is in the process's
// mailbox still.
type questions struct {
	mu      sync.Mutex
	of      map[proc.PID][]*question // maxQuestions lines at most, none empty
	waiting int                      // those that are not the first of their line
}

// put puts q in pid's line, and waits for its turn, for as long as ctx lasts.
// No more than most wait at once.
func (qs *questions) put(ctx context.Context, pid proc.PID, q *question, most int) error {
	if err := qs.join(pid, q, most); err != nil {
		return err
	}
	select {
	case <-q.turn:
		if ctx.Err() == nil {
			return nil
		}
	case <-ctx.Done():
	}
	qs.end(pid, q)
	return actionStatus(fmt.Errorf("%s has not answered the query before: %w", pid, ctx.Err()))
}

func (qs *questions) join(pid proc.PID, q *question, most int) error {
	qs.mu.Lock()
	defer qs.mu.Unlock()
	line := qs.of[pid]
	switch {
	case len(line) == 0 && len(qs.of) == maxQuestions:
		return status.Errorf(codes.ResourceExhausted, "inspect: %d processes have a query to answer already", maxQuestions)
	case len(line) == 0:
		close(q.turn)
	case qs.waiting == most:
		return status.Errorf(codes.ResourceExhausted, "inspect: %d queries wait for their process to answer another already", most)
	default:
		qs.waiting++
	}
	qs.of[pid] = append(line, q)
	return nil
}

// end takes q out of pid's line. If it was the first, it is the next one's turn.
func (qs *questions) end(pid proc.PID, q *question) {
	qs.mu.Lock()
	defer qs.mu.Unlock()
	i := slices.Index(qs.of[pid], q)
	line := slices.Delete(qs.of[pid], i, i+1)
	if len(line) == 0 {
		delete(qs.of, pid)
		return
	}
	qs.of[pid] = line
	qs.waiting--
	if i == 0 {
		close(line[0].turn)
	}
}

// sent says whether body is that of the query pid has been sent.
func (qs *questions) sent(pid proc.PID, body proto.Message) bool {
	qs.mu.Lock()
	defer qs.mu.Unlock()
	line := qs.of[pid]
	return len(line) > 0 && line[0].body == body
}

// patient passes on the query's deadline, but waits for an answer until
// the node stops, even if the client cancels.
type patient struct {
	context.Context
	node *proc.Node
}

func (p patient) Done() <-chan struct{} { return p.node.Stopped() }

func (p patient) Err() error {
	if stopped(p.node) {
		return proc.ErrNodeStopped
	}
	return nil
}

// Query asks a process of the node what one of its messages answers, if
// AllowQueries allows it. A process has one query at a time to answer, and
// the others wait in line, as many as MaxInspects at once. One counts among
// MaxInspects from when it is sent until its client waits no more.
func (in *Inspector) Query(ctx context.Context, req *inspectv1.QueryRequest) (*inspectv1.QueryResponse, error) {
	n := in.node.Load()
	p, err := find(n, req.GetTarget())
	if err != nil {
		return nil, err
	}
	if !in.queries.allow(p, req.GetBody()) {
		return nil, status.Errorf(codes.PermissionDenied, "inspect: this node allows no query %q of a process labelled %q (AllowQueries)", req.GetBody().MessageName(), p.Label)
	}
	b, err := body(req.GetBody())
	if err != nil {
		return nil, err
	}
	ctx, _ = in.told(ctx)
	ctx, cancel := context.WithTimeout(ctx, inspectWait(req.GetTimeout()))
	defer cancel()
	q := &question{body: b, turn: make(chan struct{})}
	if err := in.asked.put(ctx, p.PID, q, cap(in.inspects)); err != nil {
		return nil, err
	}
	done, err := in.inspecting()
	if err != nil {
		in.asked.end(p.PID, q)
		return nil, err
	}
	a, err := encoded(in.asked.call(ctx, n, p.PID, q, done))
	if err != nil {
		return nil, actionStatus(err)
	}
	return &inspectv1.QueryResponse{Body: a}, nil
}

// call holds q's turn until proc returns. Either the answer or the client
// leaving releases the inspect slot, whichever comes first.
func (qs *questions) call(ctx context.Context, n *proc.Node, pid proc.PID, q *question, done func()) (proto.Message, error) {
	release := sync.OnceFunc(done)
	defer release()

	type result struct {
		body          proto.Message
		err, panicked error
	}
	answered := make(chan result, 1) // the client may have left
	go func() {
		var a result
		defer func() {
			if r := recover(); r != nil {
				a.panicked = fmt.Errorf("%v\n\n%s", r, debug.Stack())
			}
			release()
			qs.end(pid, q)
			answered <- a
		}()
		a.body, a.err = proc.AddrOf[proto.Message](pid).Call[proto.Message](patient{ctx, n}, n, q.body)
	}()
	select {
	case a := <-answered:
		if a.panicked != nil {
			panic(a.panicked)
		}
		return a.body, a.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%s has not answered: %w", pid, ctx.Err())
	}
}

// inspecting takes one of MaxInspects, which done gives back.
func (in *Inspector) inspecting() (done func(), err error) {
	select {
	case in.inspects <- struct{}{}:
		return func() { <-in.inspects }, nil
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "inspect: %d inspect calls run already", cap(in.inspects))
	}
}

// inspectWait is how long to wait for what a client asks of a process.
func inspectWait(asked *durationpb.Duration) time.Duration {
	return min(cmp.Or(max(asked.AsDuration(), 0), defaultInspectWait), maxInspectWait)
}
