package inspect

import (
	"cmp"
	"container/heap"
	"iter"
	"math"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// orders are what a list may be sorted by: how much of it a process has, from
// what the list shows of the process alone, so that the list is in order by
// what a client reads in it.
var orders = map[inspectv1.Order]func(proc.Info) int64{
	inspectv1.Order_ORDER_MAILBOX_DEPTH: func(p proc.Info) int64 { return int64(p.Mailbox.Depth) },
	inspectv1.Order_ORDER_MESSAGE_AGE:   func(p proc.Info) int64 { return int64(p.Mailbox.OldestAge) },
	inspectv1.Order_ORDER_BUSY_FOR:      func(p proc.Info) int64 { return int64(p.BusyFor) },
	inspectv1.Order_ORDER_CALL_AGE: func(p proc.Info) int64 {
		if len(p.Calls) == 0 {
			return 0
		}
		return math.MaxInt64 - p.Calls[0].Since.UnixNano() // the earlier it began, the more
	},
}

// ranked is a process, and how much it has of what a list is sorted by.
type ranked struct {
	much int64
	info proc.Info
}

// top reads all of ps, and returns the first of those that match req, as many
// as its limit, in the list's order, and whether others follow. It holds no
// more than it returns.
func top(ps iter.Seq[proc.Info], req *inspectv1.ListProcessesRequest, by func(proc.Info) int64) (most []*ranked, more bool) {
	var held last
	for p := range ps {
		much := by(p)
		switch {
		case much <= 0 || !matches(p, req):
		case len(held) < int(req.GetLimit()):
			heap.Push(&held, &ranked{much, p})
		default:
			more = true
			if much > held[0].much { // of two with as much, the first came first
				*held[0] = ranked{much, p}
				heap.Fix(&held, 0)
			}
		}
	}
	most = make([]*ranked, len(held))
	for i := len(held) - 1; i >= 0; i-- {
		most[i] = heap.Pop(&held).(*ranked)
	}
	return most, more
}

// last is a heap whose root is the last of its processes in a list's order:
// the most first, and those with as much by PID.
type last []*ranked

func (h last) Len() int { return len(h) }
func (h last) Less(i, j int) bool {
	return cmp.Or(cmp.Compare(h[i].much, h[j].much), cmp.Compare(h[j].info.PID.ID, h[i].info.PID.ID)) < 0 //nomutant:conditionals-boundary the heap compares distinct entries, one per local process ID
}
func (h last) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *last) Push(x any)   { *h = append(*h, x.(*ranked)) }
func (h *last) Pop() any {
	end := len(*h) - 1
	r := (*h)[end]
	*h = (*h)[:end]
	return r
}
