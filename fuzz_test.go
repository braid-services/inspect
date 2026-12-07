package inspect

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// ops reads a fuzz input a byte at a time, then zeros.
type ops []byte

func (o *ops) next() byte {
	if len(*o) == 0 {
		return 0
	}
	b := (*o)[0]
	*o = (*o)[1:]
	return b
}

// fuzzStream is a Watch's server stream that hands each response to the
// fuzzer, which takes them when it reads, a few at a time or none.
type fuzzStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent chan *inspectv1.WatchResponse
}

func (s *fuzzStream) Context() context.Context { return s.ctx }
func (s *fuzzStream) Send(r *inspectv1.WatchResponse) error {
	select {
	case s.sent <- r:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// watcher is a watch the fuzzer opened, and what it read of it.
type watcher struct {
	s         *fuzzStream
	cancel    context.CancelFunc
	done      chan error
	after     uint64 // the position it follows on from, in this incarnation
	restarted bool   // its position was another incarnation's
	kinds     []inspectv1.EventKind
	got       []*inspectv1.WatchResponse
	cancelled bool
}

// read takes up to n of what w sent, once every watch waits.
func (w *watcher) read(n int) int {
	synctest.Wait()
	for i := range n {
		select {
		case r := <-w.s.sent:
			w.got = append(w.got, r)
		default:
			return i
		}
	}
	return n
}

// FuzzWatch reads bytes as operations on one node's events and its
// watches: events added, watches opened from any position, of this
// incarnation or another, with any kinds, read a few responses at a time or
// not at all, cancelled, and the node stopped. Once each watch left has
// read all it can, it checks what Watch promises of each, and fails with
// the promises broken, as a quoted list of "Name: how".
// Guards I01, I02, I03, I04, I07.
func FuzzWatch(f *testing.F) {
	f.Add([]byte{3, 0, 1, 0, 2, 2, 0, 0, 0, 1, 0, 3, 0, 7, 2, 1, 1, 0})
	f.Add([]byte{0, 2, 0, 0, 0, 0, 1, 0, 1, 0, 1, 0, 1, 0, 3, 0, 1, 0, 3, 0, 7})
	f.Add([]byte{1, 0, 1, 0, 1, 2, 2, 5, 3, 3, 0, 4, 1, 0, 1, 0, 1, 0, 1, 0, 3, 1, 2})
	f.Add([]byte{2, 0, 3, 1, 0, 3, 0, 1, 0, 2, 1, 1, 0, 5, 0, 0, 6, 16, 3, 0, 9})
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) { watchScenario(t, ops(data)) })
	})
}

func watchScenario(t *testing.T, o ops) {
	keep := 1 + int(o.next()%8)
	in := New(KeepEvents(keep), MaxWatches(64))
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "fuzz", Resolver: proc.StaticResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	in.Register(grpc.NewServer(), n)
	if err := n.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	inc := n.ID().Incarnation
	var (
		added    []inspectv1.EventKind // by sequence, from 1
		watchers []*watcher
		stopped  bool
	)
	for len(o) > 0 {
		switch op := o.next() % 6; {
		case op <= 1: // an event
			kind := inspectv1.EventKind(1 + o.next()%8)
			if !stopped {
				in.events.add(kind, &inspectv1.Event{})
				added = append(added, kind)
			}
		case op == 2: // a watch
			req, w := &inspectv1.WatchRequest{}, &watcher{after: uint64(len(added))}
			switch o.next() % 3 {
			case 1:
				w.after = uint64(o.next()) % uint64(len(added)+2) // one past the last is refused
				req.From = &inspectv1.Position{Incarnation: inc, Sequence: w.after}
			case 2:
				w.after, w.restarted = 0, true
				req.From = &inspectv1.Position{Incarnation: inc + 1 + uint64(o.next()%2), Sequence: uint64(o.next())}
			}
			mask := o.next()
			for k := range 8 {
				if mask&(1<<k) != 0 {
					req.Kinds = append(req.Kinds, inspectv1.EventKind(k+1))
				}
			}
			w.kinds = req.Kinds
			if len(watchers) == 32 {
				continue
			}
			ctx, cancel := context.WithCancel(t.Context())
			w.s, w.cancel, w.done = &fuzzStream{ctx: ctx, sent: make(chan *inspectv1.WatchResponse)}, cancel, make(chan error, 1)
			go func() { w.done <- in.Watch(req, w.s) }()
			synctest.Wait() // it has read the node's last event
			if w.after > uint64(len(added)) {
				if err := <-w.done; status.Code(err) != codes.InvalidArgument {
					t.Fatalf("%q", []string{fmt.Sprintf("PastLast: from %d, after %d events: %v", w.after, len(added), err)})
				}
				cancel()
				continue
			}
			watchers = append(watchers, w)
		case op == 3: // a few responses read
			if len(watchers) > 0 {
				w := watchers[int(o.next())%len(watchers)]
				w.read(int(o.next() % 8))
			}
		case op == 4: // a watch cancelled
			if len(watchers) > 0 {
				w := watchers[int(o.next())%len(watchers)]
				w.cancel()
				w.cancelled = true
			}
		default: // the node stopped, rarely
			if o.next()%16 == 0 && !stopped {
				_ = n.Stop(t.Context())
				stopped = true
			}
		}
	}
	for _, w := range watchers {
		if !w.cancelled {
			for w.read(64) > 0 {
			}
		}
	}
	oldest := max(1, len(added)-keep+1) // the oldest event the node holds
	for i, w := range watchers {
		if broken := w.check(inc, added, oldest, stopped); len(broken) > 0 {
			t.Fatalf("watch %d from %d (restarted %v), kinds %v, of %d events, %d kept: %q", i, w.after, w.restarted, w.kinds, len(added), keep, broken)
		}
	}
	_ = n.Stop(t.Context())
	for _, w := range watchers {
		w.cancel()
	}
}

// check is what w read, against the promises of Watch, given the node's
// events and the oldest it holds; a watch that was not cancelled has read
// all it can.
func (w *watcher) check(inc uint64, added []inspectv1.EventKind, oldest int, stopped bool) []string {
	var broken []string
	wanted := func(k inspectv1.EventKind) bool { return len(w.kinds) == 0 || slices.Contains(w.kinds, k) }
	next := w.after + 1 // the event it should hear of next
	for i, r := range w.got {
		if g := r.GetGap(); g != nil {
			at := g.GetNext()
			switch {
			case at.GetIncarnation() != inc:
				broken = append(broken, fmt.Sprintf("GapHonest: response %d: a gap to incarnation %d, not %d", i, at.GetIncarnation(), inc))
			case at.GetSequence() > uint64(oldest):
				broken = append(broken, fmt.Sprintf("GapHonest: response %d: a gap to #%d, which the node still holds", i, at.GetSequence()))
			case at.GetSequence() < next || (at.GetSequence() == next && (!w.restarted || i > 0)):
				broken = append(broken, fmt.Sprintf("GapHonest: response %d: a gap to #%d skips nothing after #%d", i, at.GetSequence(), next-1))
			}
			next = max(next, at.GetSequence())
			continue
		}
		if w.restarted && i == 0 {
			broken = append(broken, "GapFirst: from another incarnation, an event before the gap")
		}
		seq := r.GetEvent().GetSequence()
		switch {
		case seq < next:
			broken = append(broken, fmt.Sprintf("InOrder: response %d: #%d after #%d", i, seq, next-1))
		case !wanted(added[seq-1]):
			broken = append(broken, fmt.Sprintf("Kinds: response %d: #%d is a %v", i, seq, added[seq-1]))
		}
		for s := next; s < seq; s++ {
			if wanted(added[s-1]) {
				broken = append(broken, fmt.Sprintf("NoneMissed: #%d skipped, no gap said so", s))
			}
		}
		next = max(next, seq+1)
	}
	if w.cancelled {
		return broken
	}
	if w.restarted && len(w.got) == 0 {
		broken = append(broken, "GapFirst: from another incarnation, no gap")
	}
	for s := next; s <= uint64(len(added)); s++ {
		if wanted(added[s-1]) {
			broken = append(broken, fmt.Sprintf("NoneMissed: #%d never sent", s))
		}
	}
	select {
	case err := <-w.done:
		if !stopped || status.Code(err) != codes.Unavailable {
			broken = append(broken, fmt.Sprintf("EndsWithNode: ended with %v, the node stopped %v", err, stopped))
		}
	default:
		if stopped {
			broken = append(broken, "EndsWithNode: still watching a stopped node")
		}
	}
	return broken
}
