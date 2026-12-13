package inspect

import (
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// text is s as valid UTF-8, which a proto string must be: a label, an exit
// reason or an error's text may be any bytes, and one that cannot be encoded
// would fail every watch that reaches its event. What proc keeps valid
// already (node names, process names, members' metadata) goes as it is.
func text(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

// textMap is m with its keys and values as text: m itself when they are
// already, which is Inspect's copy, the caller's own (proc's I41).
func textMap(m map[string]string) map[string]string {
	for k, v := range m {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			out := make(map[string]string, len(m))
			for k, v := range m {
				out[text(k)] = text(v)
			}
			return out
		}
	}
	return m
}

func nodeIDTo(n proc.NodeID) *inspectv1.NodeID {
	return &inspectv1.NodeID{Name: n.Name, Incarnation: n.Incarnation}
}

// timeTo carries a zero time as an absent timestamp, not the Unix epoch.
func timeTo(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// errText is an error's text, empty for none.
func errText(err error) string {
	if err == nil {
		return ""
	}
	return text(err.Error())
}

// The enums convert by table: a state the table lacks is unspecified.
var (
	processStates = map[proc.State]inspectv1.ProcessState{
		proc.StateIdle:         inspectv1.ProcessState_PROCESS_STATE_IDLE,
		proc.StateRunning:      inspectv1.ProcessState_PROCESS_STATE_RUNNING,
		proc.StateWaitingReply: inspectv1.ProcessState_PROCESS_STATE_WAITING_REPLY,
		proc.StateExiting:      inspectv1.ProcessState_PROCESS_STATE_EXITING,
	}
	linkStates = map[proc.LinkState]inspectv1.LinkState{
		proc.LinkUp:   inspectv1.LinkState_LINK_STATE_UP,
		proc.LinkDown: inspectv1.LinkState_LINK_STATE_DOWN,
	}
)

func nodeInfoTo(n proc.NodeInfo) *inspectv1.NodeInfo {
	out := &inspectv1.NodeInfo{
		Id:          nodeIDTo(n.ID),
		StartedAt:   timeTo(n.StartedAt),
		Processes:   uint32(n.Processes),
		Spawned:     n.Spawned,
		Exited:      n.Exited,
		DeadLetters: n.DeadLetters,
	}
	for _, l := range n.Links {
		out.Links = append(out.Links, &inspectv1.Link{
			Peer:          nodeIDTo(l.Peer),
			Outbound:      l.Outbound,
			State:         linkStates[l.State],
			EstablishedAt: timeTo(l.EstablishedAt),
			Reconnects:    l.Reconnects,
			Messages:      l.Messages,
			Bytes:         l.Bytes,
			LastError:     text(l.LastError),
			RetryAt:       timeTo(l.RetryAt),
			Queued:        uint32(l.Queued),
			QueuedBytes:   uint64(l.QueuedBytes),
			Sessions:      l.Sessions,
		})
	}
	return out
}

// mailboxesTo cuts what an application names a process by: a node that has no
// use for its mailboxes must not be unreadable for them.
func mailboxesTo(m proc.MailboxesInfo) *inspectv1.Mailboxes {
	some := func(p proc.Info) *inspectv1.ProcessInfo {
		if p.PID == (proc.PID{}) {
			return nil // no process is so
		}
		p.Name, p.Label, p.Type = clip(p.Name), clip(p.Label), clip(p.Type)
		return processInfoTo(p)
	}
	return &inspectv1.Mailboxes{
		Holding: uint32(m.Holding), Queued: uint64(m.Queued),
		Deepest: some(m.Deepest), Fullest: some(m.Fullest), Oldest: some(m.Oldest),
	}
}

func memberTo(m proc.Member) *inspectv1.Member {
	return &inspectv1.Member{
		Id:       nodeIDTo(proc.NodeID{Name: m.Name, Incarnation: m.Incarnation}),
		Metadata: m.Metadata,
	}
}

func membersTo(ms []proc.Member) []*inspectv1.Member {
	out := make([]*inspectv1.Member, 0, len(ms))
	for _, m := range ms {
		out = append(out, memberTo(m))
	}
	return out
}

// callsTo is the calls of a process. Whom it calls is as the application gave
// it, and proc shows a call before it refuses the name of its node.
func callsTo(cs []proc.CallInfo) []*inspectv1.Call {
	var out []*inspectv1.Call
	for _, c := range cs {
		c.To.Node = clip(c.To.Node)
		out = append(out, &inspectv1.Call{To: c.To.Proto(), Name: clip(c.Name), Type: c.Type, Since: timeTo(c.Since)})
	}
	return out
}

func processInfoTo(p proc.Info) *inspectv1.ProcessInfo {
	return &inspectv1.ProcessInfo{
		Pid:       p.PID.Proto(),
		Name:      p.Name,
		Label:     text(p.Label),
		Type:      p.Type,
		Parent:    p.Parent.Proto(), // absent for the zero PID
		State:     processStates[p.State],
		StartedAt: timeTo(p.StartedAt),
		Mailbox: &inspectv1.Mailbox{
			Depth:     uint32(p.Mailbox.Depth),
			Peak:      uint32(p.Mailbox.Peak),
			OldestAge: durationpb.New(p.Mailbox.OldestAge),
			Limit:     uint32(p.Mailbox.Limit),
		},
		Received:      p.Received,
		Sent:          p.Sent,
		CallsInFlight: p.CallsInFlight,
		Calls:         callsTo(p.Calls),
		Unanswered:    uint32(p.Unanswered),
		LastMessage:   p.LastMessage,
		Monitors:      uint32(p.Monitors),
		Links:         uint32(p.Links),
		Watchers:      uint32(p.Watchers),
		TrapExit:      p.TrapExit,
		Busy:          durationpb.New(p.Busy),
		BusyFor:       durationpb.New(p.BusyFor),
	}
}
