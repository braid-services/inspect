package inspect

import (
	"cmp"
	"context"
	"iter"
	"math"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// GetNode is the node's snapshot, with what the Inspector serves and the
// position of the last event before it. The mailboxes are looked at for one
// client at a time.
func (in *Inspector) GetNode(ctx context.Context, req *inspectv1.GetNodeRequest) (*inspectv1.GetNodeResponse, error) {
	n := in.node.Load()
	resp := &inspectv1.GetNodeResponse{Position: in.position(n), Server: in.server()}
	info := n.Info()
	if req.GetExcludeLinks() {
		info.Links = nil
	}
	resp.Node = nodeInfoTo(info)
	if !req.GetExcludeMembers() {
		resp.Node.Members = membersTo(n.Members())
	}
	if req.GetIncludeMailboxes() {
		select {
		case in.looks <- struct{}{}:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		mailboxes := n.Mailboxes()
		<-in.looks
		resp.Node.Mailboxes = mailboxesTo(mailboxes)
	}
	resp.Time = timestamppb.Now()
	return resp, nil
}

// ListProcesses streams the processes the request's filters match, in PID
// order, a chunk at a time. It holds the IDs of those that run as it begins,
// or of those the request names, and reads each as its turn comes, as fast as
// the client reads the chunks. Sorted, it reads them all first, and holds as
// many as the limit.
func (in *Inspector) ListProcesses(req *inspectv1.ListProcessesRequest, stream grpc.ServerStreamingServer[inspectv1.ListProcessesResponse]) error {
	return in.list(stream.Context(), req, stream.Send)
}

// list is ListProcesses, sending each chunk with send.
func (in *Inspector) list(_ context.Context, req *inspectv1.ListProcessesRequest, send func(*inspectv1.ListProcessesResponse) error) error {
	by, sorted := orders[req.GetOrder()]
	switch limit := req.GetLimit(); {
	case !sorted && req.GetOrder() != inspectv1.Order_ORDER_UNSPECIFIED:
		return status.Errorf(codes.InvalidArgument, "inspect: no list is sorted by %v", req.GetOrder())
	case sorted && (limit == 0 || limit > maxSorted):
		return status.Errorf(codes.InvalidArgument, "inspect: a sorted list needs a limit from 1 to %d, not %d", maxSorted, limit)
	}
	n := in.node.Load()
	pids, err := localPIDs(n, req.GetPids())
	if err != nil {
		return err
	}
	select {
	case in.lists <- struct{}{}:
		defer func() { <-in.lists }()
	default:
		return status.Errorf(codes.ResourceExhausted, "inspect: %d lists run already", cap(in.lists))
	}
	c := &chunks{send: send, next: &inspectv1.ListProcessesResponse{Position: in.position(n)}}
	ps := processes(n, pids)
	if sorted {
		most, more := top(ps, req, by)
		for _, r := range most {
			info := processInfoTo(r.info)
			bytes := processBytes(info)
			if c.full(bytes) {
				if err := c.flush(); err != nil {
					return err
				}
			}
			c.put(info, bytes)
		}
		c.next.More = more
		return c.flush()
	}
	listed := uint32(0)
	for p := range ps {
		if !matches(p, req) {
			continue
		}
		if listed == req.GetLimit() && listed > 0 {
			c.next.More = true
			break
		}
		info := processInfoTo(p)
		bytes := processBytes(info)
		if c.full(bytes) {
			if err := c.flush(); err != nil {
				return err
			}
			// Read again: it may have exited, or changed, as the chunk was sent.
			p, runs := n.Process(p.PID)
			if !runs || !matches(p, req) {
				continue
			}
			info = processInfoTo(p)
			bytes = processBytes(info)
		}
		c.put(info, bytes)
		listed++
	}
	return c.flush()
}

// processes ranges over those of pids that run, or over every process of n if
// there are none, in PID order, each read as its turn comes.
func processes(n *proc.Node, pids []proc.PID) iter.Seq[proc.Info] {
	if len(pids) == 0 {
		return n.All()
	}
	return func(yield func(proc.Info) bool) {
		for _, pid := range pids {
			if p, runs := n.Process(pid); runs && !yield(p) {
				return
			}
		}
	}
}

// Reserve the largest position, timestamp and More before the list is read.
var chunkOverhead = proto.Size(&inspectv1.ListProcessesResponse{
	Position: &inspectv1.Position{Incarnation: math.MaxUint64, Sequence: math.MaxUint64},
	Time:     &timestamppb.Timestamp{Seconds: -1, Nanos: 999_999_999},
	More:     true,
})

// processBytes includes the tag and length of a processes entry.
func processBytes(info *inspectv1.ProcessInfo) int {
	return protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(info))
}

// chunks sends a list in responses of at most chunkProcesses, and chunkBytes
// unless one process alone takes more.
type chunks struct {
	send func(*inspectv1.ListProcessesResponse) error
	next *inspectv1.ListProcessesResponse
	size int // of next's processes
}

// full says whether next has no room for a process of so many bytes.
func (c *chunks) full(bytes int) bool {
	return len(c.next.Processes) == chunkProcesses || c.size > 0 && c.size+bytes > chunkBytes-chunkOverhead
}

func (c *chunks) put(info *inspectv1.ProcessInfo, bytes int) {
	c.next.Processes = append(c.next.Processes, info)
	c.size += bytes
}

// flush sends next, and begins another.
func (c *chunks) flush() error {
	c.next.Time = timestamppb.Now()
	full := c.next
	c.next, c.size = &inspectv1.ListProcessesResponse{}, 0
	return c.send(full)
}

func matches(p proc.Info, req *inspectv1.ListProcessesRequest) bool {
	switch {
	case req.GetLabel() != "" && p.Label != req.GetLabel():
		return false
	case req.GetState() != inspectv1.ProcessState_PROCESS_STATE_UNSPECIFIED && processStates[p.State] != req.GetState():
		return false
	case p.Mailbox.Depth < int(req.GetMinMailbox()):
		return false
	case !strings.Contains(p.Name, req.GetName()):
		return false
	}
	return true
}

// GetProcess is a process's snapshot and, if asked, what it says of itself.
// An inspect call takes a turn on the process's goroutine, so at most
// MaxInspects run at once.
func (in *Inspector) GetProcess(ctx context.Context, req *inspectv1.GetProcessRequest) (*inspectv1.GetProcessResponse, error) {
	n := in.node.Load()
	info, err := find(n, req.GetTarget())
	if err != nil {
		return nil, err
	}
	resp := &inspectv1.GetProcessResponse{Process: processInfoTo(info)}
	if !req.GetInspect() {
		return resp, nil
	}
	done, err := in.inspecting()
	if err != nil {
		return nil, err
	}
	defer done()
	ctx, cancel := context.WithTimeout(ctx, inspectWait(req.GetInspectTimeout()))
	defer cancel()
	m, err := n.Inspect(ctx, info.PID)
	resp.Inspect, resp.InspectError = textMap(m), errText(err)
	return resp, nil
}

// find is the process of this node that t names.
func find(n *proc.Node, t *inspectv1.Target) (proc.Info, error) {
	pid, err := local(n, t)
	if err != nil {
		return proc.Info{}, err
	}
	info, ok := n.Process(pid)
	if !ok {
		return proc.Info{}, status.Errorf(codes.NotFound, "inspect: no process %s", pid)
	}
	return info, nil
}

// localPID is the PID p, of a process of this node. One of another node is
// InvalidArgument: that node's Inspector answers for it.
func localPID(n *proc.Node, p *procv1.PID) (proc.PID, error) {
	pid := proc.PIDFromProto(p)
	if pid.Node != n.ID().Name {
		return proc.PID{}, status.Errorf(codes.InvalidArgument, "inspect: %s is a process of node %q, not of %q: ask its Inspector", pid, pid.Node, n.ID().Name)
	}
	return pid, nil
}

// localPIDs are the PIDs that a list names, in order and each once.
func localPIDs(n *proc.Node, ps []*procv1.PID) ([]proc.PID, error) {
	if len(ps) > maxPIDs {
		return nil, status.Errorf(codes.InvalidArgument, "inspect: a list of %d PIDs, over %d", len(ps), maxPIDs)
	}
	pids := make([]proc.PID, 0, len(ps))
	for _, p := range ps {
		pid, err := localPID(n, p)
		if err != nil {
			return nil, err
		}
		pids = append(pids, pid)
	}
	slices.SortFunc(pids, func(a, b proc.PID) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Incarnation, b.Incarnation))
	})
	return slices.Compact(pids), nil
}

// local is the PID of a process of this node that t names.
func local(n *proc.Node, t *inspectv1.Target) (proc.PID, error) {
	switch k := t.GetKind().(type) {
	case *inspectv1.Target_Pid:
		return localPID(n, k.Pid)
	case *inspectv1.Target_Name:
		pid, ok := n.Whereis(k.Name)
		if !ok {
			return proc.PID{}, status.Errorf(codes.NotFound, "inspect: no process named %q", k.Name)
		}
		return pid, nil
	default:
		return proc.PID{}, status.Error(codes.InvalidArgument, "inspect: target is required")
	}
}
