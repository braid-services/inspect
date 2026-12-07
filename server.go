package inspect

import (
	"cmp"
	"context"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// GetNode is the node's snapshot, with what the Inspector serves and the
// position of the last event before it.
func (in *Inspector) GetNode(_ context.Context, req *inspectv1.GetNodeRequest) (*inspectv1.GetNodeResponse, error) {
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
	resp.Time = timestamppb.Now()
	return resp, nil
}

// ListProcesses lists the processes the request's filters match, in PID
// order, from after its PID id, a page at a time. The page bounds the
// answer, not the work: each call takes proc's snapshot of every process.
func (in *Inspector) ListProcesses(_ context.Context, req *inspectv1.ListProcessesRequest) (*inspectv1.ListProcessesResponse, error) {
	n := in.node.Load()
	resp := &inspectv1.ListProcessesResponse{Position: in.position(n)}
	limit := int(min(cmp.Or(req.GetLimit(), maxPage), maxPage))
	for _, p := range n.Processes() {
		if p.PID.ID <= req.GetAfter() || !matches(p, req) {
			continue
		}
		if len(resp.Processes) == limit {
			resp.More = true
			break
		}
		resp.Processes = append(resp.Processes, processInfoTo(p))
	}
	resp.Time = timestamppb.Now()
	return resp, nil
}

func matches(p proc.Info, req *inspectv1.ListProcessesRequest) bool {
	switch {
	case req.GetLabel() != "" && p.Label != req.GetLabel():
		return false
	case req.GetState() != inspectv1.ProcessState_PROCESS_STATE_UNSPECIFIED && processStates[p.State] != req.GetState():
		return false
	case p.Mailbox.Depth < int(req.GetMinMailbox()):
		return false
	case req.GetName() != "" && !strings.Contains(p.Name, req.GetName()):
		return false
	}
	return true
}

// GetProcess is a process's snapshot and, if asked, what it says of itself.
// An inspect call takes a turn on the process's goroutine, so at most
// MaxInspects run at once.
func (in *Inspector) GetProcess(ctx context.Context, req *inspectv1.GetProcessRequest) (*inspectv1.GetProcessResponse, error) {
	n := in.node.Load()
	pid, err := local(n, req.GetTarget())
	if err != nil {
		return nil, err
	}
	info, ok := n.Process(pid)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "inspect: no process %s", pid)
	}
	resp := &inspectv1.GetProcessResponse{Process: processInfoTo(info)}
	if !req.GetInspect() {
		return resp, nil
	}
	select {
	case in.inspects <- struct{}{}:
		defer func() { <-in.inspects }()
	default:
		return nil, status.Errorf(codes.ResourceExhausted, "inspect: %d inspect calls run already", cap(in.inspects))
	}
	wait := min(cmp.Or(max(req.GetInspectTimeout().AsDuration(), 0), defaultInspectWait), maxInspectWait)
	ictx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	m, err := n.Inspect(ictx, pid)
	resp.Inspect, resp.InspectError = textMap(m), errText(err)
	return resp, nil
}

// local is the PID of a process of this node that t names. A PID of
// another node is InvalidArgument: that node's Inspector answers for it.
func local(n *proc.Node, t *inspectv1.Target) (proc.PID, error) {
	switch k := t.GetKind().(type) {
	case *inspectv1.Target_Pid:
		pid := proc.PIDFromProto(k.Pid)
		if pid.Node != n.ID().Name {
			return proc.PID{}, status.Errorf(codes.InvalidArgument, "inspect: %s is a process of node %q, not of %q: ask its Inspector", pid, pid.Node, n.ID().Name)
		}
		return pid, nil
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
