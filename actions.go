package inspect

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// reasonKilled is an Exit's reason when the request gives none.
const reasonKilled = "killed"

// reserved are proc's own reasons, which an Exit may not give: proc's Exit
// is never trapped and ends the process with the reason given, a
// supervisor restarts no transient child that ends normal or shutdown, and
// each of the others says what proc, not a client, saw.
var reserved = []string{
	proc.ReasonNormal, proc.ReasonShutdown, proc.ReasonNoConnection, proc.ReasonNoProc, proc.ReasonGoexit,
	proc.ReasonType, proc.ReasonDenied, proc.ReasonMailboxFull,
}

// CallerKey is the metadata that tells a process who asked: the message of a
// client's Query, Send or Call carries it (proc.MetadataFrom), with the caller
// that an action is logged with, which may be empty. As all metadata, it goes
// on with what the process sends as it handles the message.
const CallerKey = "braid.inspect.caller"

// maxText bounds what of a client's goes into an event: an Exit's reason,
// and the caller's name, or an error's text, cut to it.
const maxText = 1024

// Send sends a message to a process of the node. As proc's Send, it
// returns once the message is queued: one the process does not take is a
// dead letter, an event.
func (in *Inspector) Send(ctx context.Context, req *inspectv1.SendRequest) (*inspectv1.SendResponse, error) {
	n, pid, err := in.target(req.GetTarget())
	if err != nil {
		return nil, err
	}
	b, err := body(req.GetBody())
	if err != nil {
		return nil, err
	}
	a := &inspectv1.Action{Method: "send", Target: pid.Proto(), Type: string(proto.MessageName(b))}
	return &inspectv1.SendResponse{}, in.act(ctx, a, func(ctx context.Context) error { return proc.AddrOf[proto.Message](pid).Send(ctx, n, b) })
}

// Call calls a process of the node, for at most maxCallWait, if AllowActions
// or AllowCalls allows it.
func (in *Inspector) Call(ctx context.Context, req *inspectv1.CallRequest) (*inspectv1.CallResponse, error) {
	n := in.node.Load()
	p, err := find(n, req.GetTarget())
	if err != nil {
		return nil, err
	}
	if !in.actions && !in.calls.allow(p, req.GetBody()) {
		return nil, status.Errorf(codes.PermissionDenied, "inspect: this node allows no call %q of a process labelled %q (AllowCalls, AllowActions)", req.GetBody().MessageName(), p.Label)
	}
	b, err := body(req.GetBody())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, maxCallWait)
	defer cancel()
	var answer *anypb.Any
	a := &inspectv1.Action{Method: "call", Target: p.PID.Proto(), Type: string(proto.MessageName(b))}
	err = in.act(ctx, a, func(ctx context.Context) (err error) {
		answer, err = encoded(proc.AddrOf[proto.Message](p.PID).Call[proto.Message](ctx, n, b))
		return err
	})
	return &inspectv1.CallResponse{Body: answer}, err
}

// encoded is what a call returned, its answer encoded.
func encoded(resp proto.Message, err error) (*anypb.Any, error) {
	if err != nil {
		return nil, err
	}
	answer, err := anypb.New(resp)
	if err != nil {
		return nil, &answerError{err}
	}
	return answer, nil
}

// answerError is a call's answer that does not encode.
type answerError struct{ err error }

func (e *answerError) Error() string { return "inspect: answer: " + e.err.Error() }

// Exit asks a process of the node to exit, with a reason that is not one
// of proc's own.
func (in *Inspector) Exit(ctx context.Context, req *inspectv1.ExitRequest) (*inspectv1.ExitResponse, error) {
	n, pid, err := in.target(req.GetTarget())
	if err != nil {
		return nil, err
	}
	reason := cmp.Or(req.GetReason(), reasonKilled)
	switch {
	case slices.Contains(reserved, reason):
		return nil, status.Errorf(codes.InvalidArgument, "inspect: %q is a reason of proc's own", reason)
	case len(reason) > maxText:
		return nil, status.Errorf(codes.InvalidArgument, "inspect: a reason of %d bytes, over %d", len(reason), maxText)
	}
	a := &inspectv1.Action{Method: "exit", Target: pid.Proto(), Reason: clip(reason)}
	return &inspectv1.ExitResponse{}, in.act(ctx, a, func(ctx context.Context) error { return n.Exit(ctx, pid, reason) })
}

// target is the node and the PID of the process of it a Send or an Exit is
// for, once actions are allowed and the process found.
func (in *Inspector) target(t *inspectv1.Target) (*proc.Node, proc.PID, error) {
	if !in.actions {
		return nil, proc.PID{}, status.Error(codes.PermissionDenied, "inspect: this node allows no actions (AllowActions)")
	}
	n := in.node.Load()
	p, err := find(n, t)
	return n, p.PID, err
}

// body is what a request carries, decoded.
func body(a *anypb.Any) (proto.Message, error) {
	m, err := a.UnmarshalNew() // none is an empty type URL
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "inspect: body: %v", err)
	}
	return m, nil
}

// act runs an action with a ctx that tells its caller, logs it and adds it to
// the events, with its caller and how it ended, and returns how it failed as a
// status.
func (in *Inspector) act(ctx context.Context, a *inspectv1.Action, run func(context.Context) error) error {
	ctx, a.Caller = in.told(ctx)
	n := in.node.Load()
	if !in.events.beginAction(n) {
		return errNodeStopped
	}
	defer in.events.endAction(n)
	err := run(ctx)
	if err != nil {
		a.Error = clip(err.Error())
	}
	in.log.LogAttrs(ctx, slog.LevelInfo, "inspect: action",
		slog.String("method", a.GetMethod()), slog.String("caller", a.GetCaller()),
		slog.String("target", proc.PIDFromProto(a.GetTarget()).String()), slog.String("type", a.GetType()),
		slog.String("reason", a.GetReason()), slog.String("error", a.GetError()))
	in.events.add(inspectv1.EventKind_EVENT_KIND_ACTION, &inspectv1.Event{Kind: &inspectv1.Event_Action{Action: a}})
	if err != nil {
		return actionStatus(err)
	}
	return nil
}

// told is ctx for what a client's request sends a process, which it tells the
// caller, and the caller.
func (in *Inspector) told(ctx context.Context) (context.Context, string) {
	caller := clip(in.callerOf(ctx))
	return proc.WithMetadata(ctx, proc.Metadata{CallerKey: caller}), caller
}

// callerOf is who asked: as the console names them, over a console's stream,
// or else as WithCaller reads them.
func (in *Inspector) callerOf(ctx context.Context) string {
	if c, ok := ctx.Value(consoleCaller{}).(string); ok {
		return c
	}
	return in.caller(ctx)
}

// clip is s as text, cut to maxText bytes.
func clip(s string) string {
	valid := text(s[:min(len(s), maxText)])
	if len(s) <= maxText && len(valid) <= maxText {
		return valid
	}
	n := min(len(valid), maxText)
	for n < len(valid) && !utf8.RuneStart(valid[n]) {
		n--
	}
	return strings.Clone(valid[:n])
}

// actionStatus is how an action that failed reads over gRPC. A handler's
// answer that is an error keeps its text, the handler's own, as Unknown; it
// is looked at first, since errors.Is matches a RemoteError by its text.
func actionStatus(err error) error {
	if re, ok := errors.AsType[*proc.RemoteError](err); ok {
		return status.Error(codes.Unknown, re.Msg)
	}
	if ae, ok := errors.AsType[*answerError](err); ok {
		return status.Error(codes.Internal, ae.Error())
	}
	switch {
	case errors.Is(err, proc.ErrNoProc):
		return status.Errorf(codes.NotFound, "inspect: %v", err)
	case errors.Is(err, proc.ErrType):
		return status.Errorf(codes.InvalidArgument, "inspect: %v", err)
	case errors.Is(err, proc.ErrMailboxFull):
		return status.Errorf(codes.ResourceExhausted, "inspect: %v", err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.Errorf(status.FromContextError(err).Code(), "inspect: %v", err)
	}
	return status.Errorf(codes.Unavailable, "inspect: %v", err)
}
