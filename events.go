package inspect

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// event is an event as the ring keeps it, with its kind for Watch's filter.
type event struct {
	kind inspectv1.EventKind
	ev   *inspectv1.Event
}

// ring keeps a node's latest events, numbered from 1 as they come. Adding
// one takes constant time, whoever watches: a watcher keeps its own place,
// and one the ring overtakes is told of its gap.
type ring struct {
	mu      sync.Mutex
	buf     []event
	next    uint64        // the number the next event gets
	grown   chan struct{} // closed on an event or the last action ending after stop
	pending int           // actions that may still add an event
}

func newRing(n int) *ring {
	return &ring{buf: make([]event, n), next: 1, grown: make(chan struct{})}
}

func (r *ring) add(kind inspectv1.EventKind, ev *inspectv1.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ev.Sequence, ev.Time = r.next, timestamppb.Now() // in order of sequence
	r.buf[(r.next-1)%uint64(len(r.buf))] = event{kind, ev}
	r.next++
	r.wake()
}

func (r *ring) wake() {
	close(r.grown)
	r.grown = make(chan struct{})
}

// An action admitted before the node stopped may publish after its last hook.
func (r *ring) beginAction(n *proc.Node) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stopped(n) {
		return false
	}
	r.pending++
	return true
}

func (r *ring) endAction(n *proc.Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pending--
	if r.pending == 0 && stopped(n) {
		r.wake()
	}
}

// last is the number of the latest event, 0 before the first.
func (r *ring) last() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.next - 1
}

// after returns at most n of the events numbered after seq that the ring
// holds, oldest first; the number of the oldest it holds, or the next if it
// holds none; when to look again; and whether an action is still running.
func (r *ring) after(seq uint64, n int) (evs []event, oldest uint64, grown <-chan struct{}, pending bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	oldest = 1
	if size := uint64(len(r.buf)); r.next > size {
		oldest = r.next - size
	}
	for s := max(seq+1, oldest); s < r.next && len(evs) < n; s++ {
		evs = append(evs, r.buf[(s-1)%uint64(len(r.buf))])
	}
	return evs, oldest, r.grown, r.pending != 0
}

// hooks turn what the node reports into events.
type hooks struct {
	events *ring
	asked  *questions
}

func (h hooks) onSpawn(info proc.Info) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_SPAWNED, &inspectv1.Event{
		Kind: &inspectv1.Event_Spawned{Spawned: processInfoTo(info)},
	})
}

func (h hooks) onExit(info proc.Info, reason string) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_EXITED, &inspectv1.Event{
		Kind: &inspectv1.Event_Exited{Exited: &inspectv1.Exited{Process: processInfoTo(info), Reason: text(reason)}},
	})
}

func (h hooks) onDeadLetter(from, to proc.PID, body proto.Message, reason string) {
	if h.asked.sent(to, body) {
		return // a query, whose client is told, is no event
	}
	h.events.add(inspectv1.EventKind_EVENT_KIND_DEAD_LETTER, &inspectv1.Event{
		Kind: &inspectv1.Event_DeadLetter{DeadLetter: &inspectv1.DeadLetter{
			From: from.Proto(), To: to.Proto(), Type: string(proto.MessageName(body)), Reason: text(reason),
		}},
	})
}

func (h hooks) onLinkUp(peer proc.NodeID) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_LINK_UP, &inspectv1.Event{
		Kind: &inspectv1.Event_LinkUp{LinkUp: nodeIDTo(peer)},
	})
}

func (h hooks) onLinkDown(peer proc.NodeID, err error) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_LINK_DOWN, &inspectv1.Event{
		Kind: &inspectv1.Event_LinkDown{LinkDown: &inspectv1.LinkDown{Peer: nodeIDTo(peer), Error: errText(err)}},
	})
}

func (h hooks) onMemberUp(m proc.Member) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_MEMBER_UP, &inspectv1.Event{
		Kind: &inspectv1.Event_MemberUp{MemberUp: memberTo(m)},
	})
}

func (h hooks) onMemberDown(m proc.Member) {
	h.events.add(inspectv1.EventKind_EVENT_KIND_MEMBER_DOWN, &inspectv1.Event{
		Kind: &inspectv1.Event_MemberDown{MemberDown: memberTo(m)},
	})
}

// position is the node's latest event, read before a snapshot: proc runs
// each hook once its snapshots show the change (proc's I39), so a watch
// from it misses nothing the snapshot does not show.
func (in *Inspector) position(n *proc.Node) *inspectv1.Position {
	return &inspectv1.Position{Incarnation: n.ID().Incarnation, Sequence: in.events.last()}
}

// Watch streams the node's events from the client's position, telling it
// of any it skips, until the client cancels or the node has stopped, after
// the last of its events (proc's I40).
func (in *Inspector) Watch(req *inspectv1.WatchRequest, stream grpc.ServerStreamingServer[inspectv1.WatchResponse]) error {
	return in.watch(stream.Context(), req, stream.Send)
}

// watch is Watch, sending each response with send until ctx is done.
func (in *Inspector) watch(ctx context.Context, req *inspectv1.WatchRequest, send func(*inspectv1.WatchResponse) error) error {
	select {
	case in.watches <- struct{}{}:
		defer func() { <-in.watches }()
	default:
		return status.Errorf(codes.ResourceExhausted, "inspect: %d watches run already", cap(in.watches))
	}
	n := in.node.Load()
	inc := n.ID().Incarnation
	pos, gap := in.events.last(), false
	if from := req.GetFrom(); from != nil {
		switch {
		case from.GetIncarnation() != inc:
			pos, gap = 0, true // the node restarted: all the client knows is gone
		case from.GetSequence() > pos:
			return status.Errorf(codes.InvalidArgument, "inspect: from %d is past the node's last event, %d", from.GetSequence(), pos)
		default:
			pos = from.GetSequence()
		}
	}
	kinds := map[inspectv1.EventKind]bool{}
	for _, k := range req.GetKinds() {
		if _, known := inspectv1.EventKind_name[int32(k)]; known {
			kinds[k] = true
		}
	}
	stop := n.Stopped()
	for {
		if ctx.Err() != nil {
			return nil
		}
		evs, oldest, grown, pending := in.events.after(pos, watchBatch)
		if gap || pos+1 < oldest {
			pos, gap = max(pos, oldest-1), false
			next := &inspectv1.Position{Incarnation: inc, Sequence: pos + 1}
			if err := send(&inspectv1.WatchResponse{Kind: &inspectv1.WatchResponse_Gap{Gap: &inspectv1.Gap{Next: next}}}); err != nil {
				return err
			}
		}
		for _, e := range evs {
			pos = e.ev.GetSequence()
			if len(req.GetKinds()) > 0 && !kinds[e.kind] {
				continue
			}
			if err := send(&inspectv1.WatchResponse{Kind: &inspectv1.WatchResponse_Event{Event: e.ev}}); err != nil {
				return err
			}
		}
		if len(evs) > 0 {
			continue
		}
		if stop == nil && !pending {
			return errNodeStopped
		}
		select {
		case <-grown:
		case <-ctx.Done():
			return nil
		case <-stop:
			stop = nil // drain the ring and any actions still running
		}
	}
}
